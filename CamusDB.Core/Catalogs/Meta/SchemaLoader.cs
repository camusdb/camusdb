
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using CamusDB.Core.Storage.Kv;

using CamusDB.Core.Catalogs.Editions;

namespace CamusDB.Core.Catalogs.Meta;

/// <summary>
/// Rebuilds a database's in-memory schema from its persisted metadata on open. Runs once per open
/// and shares nothing with the DDL write path except the key builders.
///
/// <para><b>Tables load before views, and the order is required.</b> A view records the ids of the
/// relations it depends on, and those must already be in the map when the view is decoded. A view
/// is only ever a consumer of tables and of earlier views, never the reverse, so this single
/// ordering is sufficient — there is no dependency sort.</para>
///
/// <para><b>Loading replaces every <c>TableSchema</c> instance</b>, so any open table descriptor
/// that captured the old references is stale. <see cref="LoadMetaAsync"/> clears the descriptor
/// cache on entry <i>and</i> in its <c>finally</c>, because a partial load leaves the same hazard
/// as a complete one.</para>
///
/// <para><b>The absence of the version key means a fresh database, not a corrupt one.</b> There is
/// no legacy single-blob fallback to read; backwards compatibility with that format is
/// deliberately not supported. Treating a missing key as an error would make every new database
/// fail to open.</para>
/// </summary>
internal static class SchemaLoader
{
    /// <summary>
    /// Loads <c>Schema.Tables</c> and <c>SystemSchema</c> from Kahuna KV into the
    /// in-memory descriptor.
    /// </summary>
    internal static async Task LoadMetaAsync(DatabaseDescriptor database, ILogger<ICamusDB> logger)
    {
        // Reloading metadata replaces TableSchema instances. Any open table
        // descriptors that captured the old references must be rebuilt.
        database.TableDescriptors.Clear();

        try
        {
            SchemaSnapshot snapshot = await LoadSnapshotAsync(database).ConfigureAwait(false);

            if (snapshot.HasPersistedSchema)
            {
                database.Schema.SchemaVersion = snapshot.SchemaVersion;
                database.Schema.Tables = snapshot.Tables;
                database.Schema.Views = snapshot.Views;
                database.Schema.Sequences = snapshot.Sequences;
                database.Schema.ExtensionCatalog.Publish(snapshot.Extensions, snapshot.SchemaVersion);
                database.Schema.PublishInlineCode(snapshot.Functions, snapshot.SchemaVersion, snapshot.Procedures);
                InstallPendingChangeSet(database.Schema, snapshot);
                database.Schema.Editions = snapshot.Editions;
            }

            // Both maps were replaced wholesale above, so the id index has to be built from them
            // here: after this point readers resolve relation references through it and must never
            // walk the maps themselves.
            database.Schema.RebuildRelationNameIndex();
            database.Schema.RebuildSequenceIdIndex();

            // Seed the Raft schema fence from the on-disk version so HeadSchemaVersion ≥
            // SchemaVersion holds immediately after a load or reopen.  Without this, the fence
            // starts at 0 each session and HeadSchemaVersion != SchemaVersion would incorrectly
            // appear true for any database that has had prior DDL, breaking the branch stability
            // gate and any other check that compares the two fields after a process restart.
            database.ObserveSchemaEntryHead(database.Schema.SchemaVersion);

            if (snapshot.System is not null)
                database.SystemSchema = snapshot.System;

            // Populate TableSchema.Indexes in-memory for any table that still carries
            // its indexes only in the legacy SystemSchema blob. The migration is in-memory
            // here; the next index DDL write will persist the updated TableSchema to KV via
            // PersistSchemaTableAsync (which includes Indexes via WithoutHistory).
            MigrateIndexesFromSystemSchema(database);

            // Built after the index migration, because a foreign key resolves its parent and backing
            // indexes. A constraint that no longer resolves is logged and left unenforced; it must
            // never stop the database from opening.
            ForeignKeyGraph foreignKeys = database.Schema.RebuildForeignKeyGraph();
            foreach (string unresolved in foreignKeys.Unresolved)
                Log.LogForeignKeyUnresolved(logger, database.Name, unresolved);

            Log.LogSchemaLoaded(logger, database.Schema.Tables.Count, database.SystemSchema.Indexes.Count);
        }
        finally
        {
            database.TableDescriptors.Clear();
        }
    }

    /// <summary>
    /// Restores the pending change set that the checkpoint recorded, or clears it when there is none, so a
    /// reopen keeps refusing other schema changes until the change set is published or aborted. A replay of
    /// the pending entry after this finds the same change set and does nothing.
    /// </summary>
    internal static void InstallPendingChangeSet(Schema schema, SchemaSnapshot snapshot)
    {
        if (snapshot.PendingChangeSetRecord is not { Length: > 0 } record)
        {
            schema.PendingChangeSet = null;
            return;
        }

        SchemaChangeLogEntry pending = SchemaChangeLogEntryCodec.Decode(record);
        ChangeSetDeltaApplier.RecordPending(schema, pending);
    }

    /// <summary>
    /// Reads only the persisted schema version key. This is the cheap probe the freshness
    /// reconciler runs before it pays for a full snapshot load: one KV read that answers
    /// "did the durable checkpoint move past what this node has in memory". Returns null when
    /// the key is absent, which means a fresh database that never persisted schema.
    /// <para><paramref name="cancellationToken"/> reaches the transaction start, the read and the
    /// rollback. Without a leader for the partition it addresses, the start retries for minutes; the
    /// token is how a stopping node ends the wait. A rollback cut by the token leaves the session to
    /// the coordinator's reaper.</para>
    /// </summary>
    internal static async Task<long?> TryReadPersistedVersionAsync(
        DatabaseDescriptor database, CancellationToken cancellationToken = default)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite,
            cancellationToken: cancellationToken
        ).ConfigureAwait(false);

        try
        {
            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) =
                await database.Kahuna.Kahuna.LocateAndTryGetValue(
                    tx.TransactionId, MetaKeys.VersionKey(database.Id), -1,
                    HLCTimestamp.Zero,
                    KeyValueDurability.Persistent, cancellationToken
                ).ConfigureAwait(false);
            KahunaRetryPolicy.ThrowIfReadRefused(type);

            if (type != KeyValueResponseType.Get || entry?.Value is null)
                return null;

            return MetaJsonSerializer.DeserializeCompat(entry.Value, MetaJsonContext.Default.Int64);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Reads the database's persisted schema — version, tables, views and system blob — without
    /// touching the descriptor. <see cref="LoadMetaAsync"/> installs the result on a fresh
    /// descriptor; <see cref="SchemaFreshnessReconciler"/> installs it on a live one, under the
    /// schema lock, only when the persisted version is ahead of memory.
    /// <para>The reads use the zero-identity transaction (latest committed value per key), not a
    /// server session. A session buys nothing here — this path writes nothing and reads no
    /// uncommitted state of its own — and it costs correctness: a transactional read snapshots
    /// every key it touches, and if any of those keys is committed again before the meta-bucket
    /// scan reaches it (a concurrent DDL bumping the version key it just read), Kahuna answers the
    /// page with <c>Aborted</c> and the whole load fails. The per-key read-committed view is the
    /// same either way; the version fence in the caller handles a load that straddles a schema
    /// change.</para>
    /// <para><paramref name="cancellationToken"/> reaches every KV read, which waits for a partition
    /// leader; a cancelled load throws and returns nothing.</para>
    /// </summary>
    internal static async Task<SchemaSnapshot> LoadSnapshotAsync(
        DatabaseDescriptor database, CancellationToken cancellationToken = default)
    {
        KvTransaction tx = KvTransaction.CreateReadOnly();

        {
            IKahuna kahuna = database.Kahuna.Kahuna;
            SchemaSnapshot snapshot = new();

            (KeyValueResponseType schemaType, ReadOnlyKeyValueEntry? schemaEntry) =
                await ReadSnapshotKeyAsync(kahuna, tx, MetaKeys.VersionKey(database.Id), database.Name, cancellationToken).ConfigureAwait(false);

            // A database with persisted schema has a version key. Absent ⟹ a fresh database with an
            // empty schema (version 0, no tables) — there is no legacy single-blob fallback to read
            // (backwards compatibility is intentionally not supported).
            if (schemaType == KeyValueResponseType.Get && schemaEntry?.Value is not null)
            {
                snapshot.HasPersistedSchema = true;
                snapshot.SchemaVersion = MetaJsonSerializer.DeserializeCompat(schemaEntry.Value, MetaJsonContext.Default.Int64);
                snapshot.Tables = await LoadTablesAsync(database, tx, cancellationToken).ConfigureAwait(false);

                // Views load after tables so a view's recorded dependency ids can be checked against
                // relations that are already in the map; a view is only ever a consumer of tables and
                // of earlier views, never the reverse, so this one ordering is sufficient.
                // Views and sequences come out of one scan. A sequence depends on nothing and
                // nothing decodes against it, so it needs no ordering of its own — and a third
                // pass over the bucket would add a scan to every database open for a family most
                // databases do not have.
                (snapshot.Views, snapshot.Sequences, snapshot.Extensions, snapshot.Functions, snapshot.Procedures, snapshot.PendingChangeSetRecord, snapshot.Editions) = await LoadViewsAndSequencesAsync(database, tx, cancellationToken).ConfigureAwait(false);
            }

            (KeyValueResponseType systemType, ReadOnlyKeyValueEntry? systemEntry) =
                await ReadSnapshotKeyAsync(kahuna, tx, MetaKeys.SystemKey(database.Id), database.Name, cancellationToken).ConfigureAwait(false);

            if (systemType == KeyValueResponseType.Get && systemEntry?.Value is not null)
                snapshot.System = MetaJsonSerializer.DeserializeCompat(systemEntry.Value, MetaJsonContext.Default.SystemSchema);

            return snapshot;
        }
    }

    /// <summary>
    /// Reads one key of the schema snapshot and refuses every answer that is not a verdict on the key.
    /// A partition with no leader answers <c>MustRetry</c>, and a load that read that answer as an absent
    /// version key would publish an empty schema for a database that has tables: every statement then
    /// fails with "table doesn't exist" while the rows are intact, and a later CREATE TABLE would see no
    /// conflict. Only <c>DoesNotExist</c> means a fresh database. Anything else is the retryable code, so
    /// the open fails and a later statement loads the schema again.
    /// </summary>
    private static async Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> ReadSnapshotKeyAsync(
        IKahuna kahuna, KvTransaction tx, string key, string databaseName, CancellationToken cancellationToken)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await KahunaRetryPolicy.RetryOnMustRetry(
            () => kahuna.LocateAndTryGetValue(
                tx.TransactionId, key, -1,
                HLCTimestamp.Zero,
                KeyValueDurability.Persistent, cancellationToken).AsTask(),
            cancellationToken).ConfigureAwait(false);

        if (type is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist)
            return (type, entry);

        throw new CamusDBException(
            CamusDBErrorCodes.TransactionMustRetry,
            $"The schema of database '{databaseName}' could not be read from Kahuna ({type}) — retry the statement from BeginAsync.");
    }

    private static async Task<Dictionary<string, TableSchema>> LoadTablesAsync(
        DatabaseDescriptor database, KvTransaction tx, CancellationToken cancellationToken)
    {
        Dictionary<string, TableSchema> tables = new(StringComparer.OrdinalIgnoreCase);
        IKahuna kahuna = database.Kahuna.Kahuna;
        string tableKeyPrefix = MetaKeys.TableKeyPrefix(database.Id);

        string versionKey = MetaKeys.VersionKey(database.Id);
        bool sawVersionKey = false;

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in kahuna.LocateAndScanRange(
            tx.TransactionId,
            MetaKeys.MetaBucketPrefix(database.Id),
            null, true,
            null, true,
            512,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            cancellationToken).ConfigureAwait(false))
        {
            if (string.Equals(key, versionKey, StringComparison.Ordinal))
                sawVersionKey = true;

            if (!key.StartsWith(tableKeyPrefix, StringComparison.Ordinal) || entry.Value is null)
                continue;

            TableSchema table = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.TableSchema);
            ValidateLoadedTable(table, key);
            table.SchemaHistory = null;
            SchemaHistoryStore.ConfigureSchemaHistoryLoader(database, table);
            ConstraintDeltaApplier.ParseCheckConstraintAsts(table);
            tables[table.Name!] = table;
        }

        RequireCompleteMetaScan(database, sawVersionKey, "tables");

        return tables;
    }

    /// <summary>
    /// Fails a metadata scan that cannot have reached the end of the bucket.
    ///
    /// <para>The caller has already read <c>{dbId}/meta/version</c> with a point read that reported
    /// success, so that key exists. It lives in the same bucket this scan walks, and it sorts after
    /// every <c>table:</c> key, so a scan that reached the tables must also have yielded it. Not
    /// seeing it means the scan ended early — and an early end is indistinguishable from an empty
    /// range at the enumerable's surface, which is how a node once loaded a schema at a real version
    /// holding no tables at all and then re-persisted that emptiness over the shared checkpoint.</para>
    ///
    /// <para>The check is one ordinal comparison per scanned key and needs nothing persisted. It is
    /// complete for tables. Views sort after the version key, so a scan that dies partway through
    /// them still passes this check; that gap needs the scan itself to report failure.</para>
    /// </summary>
    private static void RequireCompleteMetaScan(DatabaseDescriptor database, bool sawVersionKey, string what)
    {
        if (sawVersionKey)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Metadata scan for database '{database.Name}' ended before reaching the schema version key, " +
            $"so the {what} it returned are incomplete. The schema was not loaded; retry the open."
        );
    }

    /// <summary>
    /// Loads every persisted <see cref="ViewSchema"/> and <see cref="SequenceSchema"/> for the
    /// database, each keyed by name, from one pass over the metadata bucket.
    /// </summary>
    /// <remarks>
    /// Shares the single <c>{dbId}/meta</c> bucket scan pattern with <see cref="LoadTablesAsync"/>
    /// and filters on each family's key prefix, which is why both families must use ':' rather
    /// than '/' as their sub-field separator — a '/' would scatter them into per-object buckets
    /// this scan cannot reach.
    ///
    /// <para>Both are read in one pass rather than two because neither depends on the other, and a
    /// pass costs a full walk of the bucket on every database open.</para>
    /// </remarks>
    private static async Task<(
        Dictionary<string, ViewSchema> Views,
        Dictionary<string, SequenceSchema> Sequences,
        Dictionary<string, ExtensionDefinition> Extensions,
        Dictionary<string, InlineFunctionDefinition> Functions,
        Dictionary<string, InlineProcedureDefinition> Procedures,
        byte[]? PendingChangeSetRecord,
        SchemaEditions? Editions)>
        LoadViewsAndSequencesAsync(DatabaseDescriptor database, KvTransaction tx, CancellationToken cancellationToken)
    {
        Dictionary<string, ViewSchema> views = new(StringComparer.OrdinalIgnoreCase);
        Dictionary<string, SequenceSchema> sequences = new(StringComparer.OrdinalIgnoreCase);
        Dictionary<string, ExtensionDefinition> extensions = new(StringComparer.OrdinalIgnoreCase);
        Dictionary<string, InlineFunctionDefinition> functions = new(StringComparer.OrdinalIgnoreCase);
        Dictionary<string, InlineProcedureDefinition> procedures = new(StringComparer.OrdinalIgnoreCase);

        IKahuna kahuna = database.Kahuna.Kahuna;
        string viewKeyPrefix = MetaKeys.ViewKeyPrefix(database.Id);
        string sequenceKeyPrefix = MetaKeys.SequenceKeyPrefix(database.Id);
        string extensionKeyPrefix = MetaKeys.ExtensionKeyPrefix(database.Id);
        string functionKeyPrefix = MetaKeys.FunctionKeyPrefix(database.Id);
        string procedureKeyPrefix = MetaKeys.ProcedureKeyPrefix(database.Id);
        string changeSetKeyPrefix = MetaKeys.ChangeSetKeyPrefix(database.Id);
        string editionKeyPrefix = MetaKeys.EditionKeyPrefix(database.Id);
        byte[]? pendingChangeSetRecord = null;
        List<EditionRecord>? editionRecords = null;

        string versionKey = MetaKeys.VersionKey(database.Id);
        bool sawVersionKey = false;

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in kahuna.LocateAndScanRange(
            tx.TransactionId,
            MetaKeys.MetaBucketPrefix(database.Id),
            null, true,
            null, true,
            512,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            cancellationToken).ConfigureAwait(false))
        {
            if (string.Equals(key, versionKey, StringComparison.Ordinal))
                sawVersionKey = true;

            if (entry.Value is null)
                continue;

            if (key.StartsWith(viewKeyPrefix, StringComparison.Ordinal))
            {
                ViewSchema view = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.ViewSchema);

                if (string.IsNullOrWhiteSpace(view.Name) || string.IsNullOrWhiteSpace(view.Id))
                    throw new CamusDBException(
                        CamusDBErrorCodes.SystemSpaceCorrupt,
                        $"View meta key '{key}' decoded without a name or id");

                views[view.Name!] = view;
                continue;
            }

            // An installed extension's record: metadata only, the code is on the node's disk. Read in
            // the same pass for the same reason sequences are: most databases have none, and a third
            // pass would cost every open a walk of the bucket.
            if (key.StartsWith(extensionKeyPrefix, StringComparison.Ordinal))
            {
                ExtensionDefinition extension = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.ExtensionDefinition);

                if (string.IsNullOrWhiteSpace(extension.Name) || string.IsNullOrWhiteSpace(extension.Version))
                    throw new CamusDBException(
                        CamusDBErrorCodes.SystemSpaceCorrupt,
                        $"Extension meta key '{key}' decoded without a name or version");

                extensions[extension.Name] = extension;
                continue;
            }

            // An inline function's record: the source text only. Read in the same pass, for the same
            // reason: most databases have none. Nothing is compiled at load; a function is compiled at
            // its first call.
            if (key.StartsWith(functionKeyPrefix, StringComparison.Ordinal))
            {
                InlineFunctionDefinition function = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.InlineFunctionDefinition);

                if (string.IsNullOrWhiteSpace(function.Name))
                    throw new CamusDBException(
                        CamusDBErrorCodes.SystemSpaceCorrupt,
                        $"Function meta key '{key}' decoded without a name");

                functions[function.Name] = function;
                continue;
            }

            // An inline procedure's record, with the same rules: source text only, compiled at its first CALL.
            if (key.StartsWith(procedureKeyPrefix, StringComparison.Ordinal))
            {
                InlineProcedureDefinition procedure = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.InlineProcedureDefinition);

                if (string.IsNullOrWhiteSpace(procedure.Name))
                    throw new CamusDBException(
                        CamusDBErrorCodes.SystemSpaceCorrupt,
                        $"Procedure meta key '{key}' decoded without a name");

                procedures[procedure.Name] = procedure;
                continue;
            }

            // An edition record. Most databases have none; a database that ran a migration has one for each
            // edition, the baseline included. The keys sort before the version key, so the completeness check
            // below covers them.
            if (key.StartsWith(editionKeyPrefix, StringComparison.Ordinal))
            {
                EditionRecord record = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.EditionRecord);

                if (string.IsNullOrWhiteSpace(record.Name))
                    throw new CamusDBException(
                        CamusDBErrorCodes.SystemSpaceCorrupt,
                        $"Edition meta key '{key}' decoded without a name");

                (editionRecords ??= []).Add(record);
                continue;
            }

            // The pending change set of a committing transaction. At most one exists, because the
            // schema apply refuses a second while one is pending; the checkpoint of its publish or abort
            // deletes it.
            if (key.StartsWith(changeSetKeyPrefix, StringComparison.Ordinal))
            {
                pendingChangeSetRecord = entry.Value;
                continue;
            }

            if (!key.StartsWith(sequenceKeyPrefix, StringComparison.Ordinal))
                continue;


            // The catalog record only. The counter behind it lives in Kahuna's reserved sequencer
            // namespace and is deliberately not read at open: that is a routed round trip per
            // sequence, for a number no caller has asked for yet — and the number it would give is
            // a reserved ceiling rather than a value anyone was issued.
            SequenceSchema sequence = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.SequenceSchema);

            if (string.IsNullOrWhiteSpace(sequence.Name) || string.IsNullOrWhiteSpace(sequence.Id))
                throw new CamusDBException(
                    CamusDBErrorCodes.SystemSpaceCorrupt,
                    $"Sequence meta key '{key}' decoded without a name or id");

            sequences[sequence.Name!] = sequence;
        }

        RequireCompleteMetaScan(database, sawVersionKey, "views, sequences, extensions, functions and procedures");

        return (views, sequences, extensions, functions, procedures, pendingChangeSetRecord,
            editionRecords is null ? null : new SchemaEditions(editionRecords));

    }

    /// <summary>
    /// For every table whose <see cref="TableSchema.Indexes"/> is still null
    /// (i.e. stored only in the legacy <c>SystemSchema</c> blob), populate it in-memory from
    /// <c>database.SystemSchema.Indexes</c>. The result is used immediately by
    /// <c>TableOpener</c> so the table opens correctly; the next index DDL write will persist
    /// the populated <c>Indexes</c> list to the table's KV entry via
    /// <c>PersistSchemaTableAsync</c>.
    /// </summary>
    internal static void MigrateIndexesFromSystemSchema(DatabaseDescriptor database)
    {
        if (database.SystemSchema.Indexes.Count == 0)
            return;

        foreach (TableSchema table in database.Schema.Tables.Values)
        {
            if (table.Indexes is not null && table.Indexes.Count > 0)
                continue;

            List<TableIndexSchema>? migrated = null;

            foreach (DatabaseIndexObject sysIndex in database.SystemSchema.Indexes.Values)
            {
                if (sysIndex.TableId != table.Id)
                    continue;

                migrated ??= [];
                migrated.Add(new TableIndexSchema(
                    sysIndex.Id,
                    sysIndex.Name,
                    sysIndex.ColumnIds,
                    sysIndex.Type,
                    sysIndex.State,
                    sysIndex.StartOffset
                ));
            }

            if (migrated is not null)
                table.Indexes = migrated;
        }
    }

    internal static SchemaCheckpoint LoadSchemaCheckpoint(ReadOnlySpan<byte> buffer)
    {
        string json = MetaJsonSerializer.DecodeJsonTextCompat(buffer);

        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;

        if (
            root.ValueKind == JsonValueKind.Object &&
            root.TryGetProperty(nameof(SchemaCheckpoint.FormatVersion), out JsonElement formatVersion) &&
            formatVersion.ValueKind == JsonValueKind.Number &&
            root.TryGetProperty(nameof(SchemaCheckpoint.Tables), out _)
        )
        {
            SchemaCheckpoint checkpoint = JsonSerializer.Deserialize(json, MetaJsonContext.Default.SchemaCheckpoint) ?? new();
            // JSON deserialization builds an ordinal-comparer dictionary; rebuild it with a
            // case-insensitive comparer so loaded table names match SQL identifiers case-insensitively.
            checkpoint.Tables = ToCaseInsensitiveTables(checkpoint.Tables);
            return checkpoint;
        }

        Dictionary<string, TableSchema> tables = ToCaseInsensitiveTables(
            JsonSerializer.Deserialize(json, MetaJsonContext.Default.DictionaryStringTableSchema));

        return new()
        {
            FormatVersion = 1,
            SchemaVersion = MaxTableVersion(tables),
            Tables = tables
        };
    }

    /// <summary>
    /// Rebuilds a table dictionary with a case-insensitive comparer. JSON deserialization always
    /// produces an ordinal-comparer dictionary, so any table set loaded from a KV checkpoint must
    /// be re-keyed here to match the case-insensitive lookup semantics of <see cref="Schema.Tables"/>.
    /// </summary>
    private static Dictionary<string, TableSchema> ToCaseInsensitiveTables(Dictionary<string, TableSchema>? tables)
    {
        if (tables is null)
            return new(StringComparer.OrdinalIgnoreCase);

        return new(tables, StringComparer.OrdinalIgnoreCase);
    }

    private static long MaxTableVersion(Dictionary<string, TableSchema> tables)
    {
        long maxVersion = 0;

        foreach (TableSchema table in tables.Values)
            maxVersion = Math.Max(maxVersion, table.Version);

        return maxVersion;
    }

    private static void ValidateLoadedTable(TableSchema table, string sourceKey)
    {
        if (string.IsNullOrWhiteSpace(table.Id))
            throw new CamusDBException(
                CamusDBErrorCodes.SystemSpaceCorrupt,
                $"Corrupt schema table metadata at '{sourceKey}': table id is required"
            );

        if (string.IsNullOrWhiteSpace(table.Name))
            throw new CamusDBException(
                CamusDBErrorCodes.SystemSpaceCorrupt,
                $"Corrupt schema table metadata at '{sourceKey}': table name is required"
            );
    }
}
