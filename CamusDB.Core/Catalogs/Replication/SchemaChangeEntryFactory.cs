
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

using CamusDB.Core.CommandsExecutor.Controllers.DDL;

namespace CamusDB.Core.Catalogs.Replication;

/// <summary>
/// Builds the <see cref="SchemaChangeLogEntry"/> for every DDL operation the engine can propose.
/// Gathering them here makes the set of proposable deltas readable in one place; they used to be
/// interleaved with the code that replicates them.
///
/// <para><b>Everything an entry needs is resolved here and frozen into the payload.</b> A follower
/// applying the entry — including one replaying it from the log long afterwards — must reach the
/// same result without reading anything else. Anything left to be looked up at apply time is a
/// value two nodes can disagree about.</para>
///
/// <para><b>The table id arrives from the caller and is carried verbatim.</b> The proposer allocates
/// it from the persistent sequence before building the entry, so every node applies the same id. A
/// follower must never generate one: two nodes generating independently would each be internally
/// consistent and mutually wrong.</para>
///
/// <para><b>A CREATE TABLE folds its inline indexes, CHECK constraints and foreign keys into the one
/// delta.</b>
/// Creating a table is therefore exactly one schema version, not one per constraint — which matters
/// because each version costs a replication round-trip and an ack gate.</para>
///
/// <para>This class is pure: it builds an entry and returns it. It replicates nothing and persists
/// nothing.</para>
/// </summary>
internal static class SchemaChangeEntryFactory
{
    /// <summary>
    /// Builds the one <c>CreateTable</c> delta for <paramref name="ticket"/>: its columns, inline
    /// indexes, CHECK constraints and foreign keys, with every id generated here. The caller holds
    /// <c>Schema.Semaphore</c>, because a foreign key resolves its parent from the live schema.
    /// </summary>
    /// <param name="foreignKeyState">
    /// The state each foreign key is born in: <c>Public</c> on a standalone node, <c>WriteOnly</c> in a
    /// cluster until the validation pass publishes it.
    /// </param>
    internal static SchemaChangeLogEntry CreateTableEntry(
        DatabaseDescriptor database,
        CreateTableTicket ticket,
        KvTransaction tx,
        string tableId,
        SchemaElementState foreignKeyState = SchemaElementState.Public)
    {
        SchemaColumnPayload[] columns = [.. ticket.Columns.Select(column =>
        {
            SchemaColumnPayload payload = SchemaColumnPayload.FromColumnInfo(column);
            payload.Id = string.IsNullOrEmpty(column.PreservedId) ? ObjectIdGenerator.Generate().ToString() : column.PreservedId;
            return payload;
        })];

        // Fold inline PRIMARY KEY / UNIQUE / INDEX constraints into this single CreateTable delta so
        // creating a table is exactly one schema version. The table is empty, so each index is born
        // at Public with nothing to backfill. Index ids and column ids are generated here and carried
        // in the payload so every node applies identical definitions.
        TableIndexSchema[]? indexes = BuildInlineIndexes(ticket, columns, database.Options);

        // Fold CHECK constraints declared in the CREATE TABLE into the same single delta so the
        // table is created with its constraints already in place.
        CheckConstraintSchema[]? checkConstraints = BuildInlineCheckConstraints(ticket);

        // Foreign keys ride the same delta, with any index a constraint needs for its parent-side
        // probe appended to the index list, so no second step can leave a constraint without it.
        (ForeignKeySchema[]? foreignKeys, indexes) = ForeignKeyDefinitionBuilder.Build(
            database.Schema, ticket, tableId, columns, indexes, foreignKeyState, database.Options);

        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            // An adopting create has its own op, so an older node that cannot apply it stops at the
            // entry instead of creating the view empty; see SchemaOp.CreatePopulatedMaterializedView.
            Op = string.IsNullOrEmpty(ticket.AdoptStagingTableId) ? SchemaOp.CreateTable : SchemaOp.CreatePopulatedMaterializedView,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaCreateTablePayload
            {
                TableId = tableId,
                TableName = ticket.TableName,
                Columns = columns,
                Indexes = indexes,
                CheckConstraints = checkConstraints,
                ForeignKeys = foreignKeys,
                Comment = ticket.Comment,
                Kind = ticket.Kind,
                ViewDefinition = ticket.ViewDefinition,
                // True only when the creation adopts rows already loaded (WITH DATA): the view is then
                // born holding them. Otherwise it is created holding nothing, and says so.
                IsPopulated = ticket.AdoptStagingTableId is not null,
                AdoptStagingTableId = ticket.AdoptStagingTableId,
                RefreshedAt = ticket.RefreshedAt,
                Settings = ticket.Settings is null
                    ? null
                    : new Dictionary<string, string>(ticket.Settings, StringComparer.Ordinal),
                ApplyPreconditions = true,
            })
        };
    }

    internal static SchemaChangeLogEntry AlterTableEntry(DatabaseDescriptor database, AlterColumnTicket ticket, KvTransaction tx)
    {
        if (ticket.Operation == AlterTableOperation.RenameColumn)
        {
            return new()
            {
                Ts = tx.TransactionId,
                Database = database.Id,
                FromVersion = database.Schema.SchemaVersion,
                ToVersion = database.Schema.SchemaVersion + 1,
                Op = SchemaOp.RenameColumn,
                Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaRenamePayload
                {
                    TableName = ticket.TableName,
                    Kind = SchemaRenameKind.Column,
                    ElementName = ticket.Column.Name,
                    NewName = ticket.NewName ?? throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "NewName is required for RenameColumn")
                })
            };
        }

        SchemaOp op = ticket.Operation switch
        {
            AlterTableOperation.AddColumn => SchemaOp.AddColumn,
            AlterTableOperation.DropColumn => SchemaOp.DropColumn,
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Unknown alter table operation '{ticket.Operation}'")
        };

        SchemaColumnPayload column = SchemaColumnPayload.FromColumnInfo(ticket.Column);
        if (op == SchemaOp.AddColumn)
            column.Id = ObjectIdGenerator.Generate().ToString();

        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = op,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaAlterColumnPayload
            {
                TableName = ticket.TableName,
                Column = column
            })
        };
    }

    /// <param name="purge">
    /// For a drop without retention outside a transaction: the storage id and the index ids whose data a
    /// background purge removes, recorded in the payload so the checkpoint can write the purge record. Null
    /// otherwise; see <see cref="SchemaDropTablePayload.PurgeStorageId"/>.
    /// </param>
    internal static SchemaChangeLogEntry DropTableEntry(
        DatabaseDescriptor database, string tableName, string tableId, KvTransaction tx, bool deferred,
        DroppedTableData? purge = null)
    {
        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropTable,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropTablePayload
            {
                TableName = tableName,
                Deferred = deferred,
                ExpectedTableId = tableId,
                PurgeStorageId = purge?.StorageId,
                PurgeIndexIds = purge is null ? null : [.. purge.IndexIds],
                PurgeSequenceIds = purge is null ? null : [.. purge.SequenceIds],
            })
        };
    }

    internal static SchemaChangeLogEntry RenameTableEntry(
        DatabaseDescriptor database,
        RenameTableTicket ticket,
        KvTransaction tx,
        Dictionary<string, ViewDefinition>? dependentViews)
    {
        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.RenameTable,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaRenamePayload
            {
                TableName = ticket.TableName,
                Kind = SchemaRenameKind.Table,
                NewName = ticket.NewName,
                DependentViewDefinitions = dependentViews,
                ApplyPreconditions = true
            })
        };
    }

    internal static SchemaChangeLogEntry RelinkTableEntry(DatabaseDescriptor database, OrphanTableRecord orphan, string newName, KvTransaction tx)
    {
        TableSchema src = orphan.Schema;

        SchemaColumnPayload[] columns = [.. (src.Columns ?? []).Select(c => new SchemaColumnPayload
        {
            Id = c.Id,
            Name = c.Name,
            Type = c.Type,
            NotNull = c.NotNull,
            DefaultValue = c.DefaultValue,
            DefaultFunction = c.DefaultFunction,
            DefaultSequenceId = c.DefaultSequenceId,
            IdentityAlways = c.IdentityAlways,
            State = c.State,
            MaxLength = c.MaxLength,
            IntegerBits = c.IntegerBits,
            ArrayElementType = c.ArrayElementType,
            NotNullConstraintName = c.NotNullConstraintName,
            Comment = c.Comment,
            Storage = c.Storage,
            UsingExpression = c.UsingExpression,
        })];

        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.RelinkTable,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaRelinkTablePayload
            {
                // Preserve the original id so the reattached table's store reads the retained rows/indexes.
                TableId = orphan.TableId,
                TableName = newName,
                // Preserve the schema version so rows keep decoding under the version they were written.
                Version = src.Version,
                Columns = columns,
                // The foreign keys stay behind (below), so an index the engine created for one would
                // name an owner that does not exist. It is kept as an ordinary index under a name SQL
                // can write: it still serves queries, SHOW CREATE TABLE output replays, DROP INDEX can
                // name it, and an ADD CONSTRAINT that follows can reuse it.
                //
                // Only Public indexes come back. An index in another state belongs to a staged CREATE INDEX
                // or DROP INDEX that was cut short, and the drop of the table deleted the job that would
                // have finished it: the index would keep its name taken and its writes paid with nobody to
                // read it or remove it. Its entries stay in the table's key space, which the table's last
                // purge reclaims (the key-space catalog names every index id), and the drop of the table
                // already wrote the purge record of an unfinished DROP INDEX.
                Indexes = PublicIndexesWithoutOwner(src.Indexes, database.Options.MaxIdentifierLength),
                CheckConstraints = src.CheckConstraints is { Count: > 0 } ? [.. src.CheckConstraints] : null,
                // Foreign keys are deliberately not relinked. While the table was dropped, no
                // parent-side check could see its rows, so the parents they reference may be gone.
                // The user adds the constraints again, and that path validates the rows.
                // Preserve table settings (e.g. the auto-analyze opt-out) across deferred drop + relink.
                Settings = src.Settings is { Count: > 0 } ? new Dictionary<string, string>(src.Settings, StringComparer.Ordinal) : null,
                // Preserve the table comment too, so a relinked table comes back documented.
                Comment = src.Comment,
                // A materialized view must come back as one. Without these it would relink as an
                // ordinary table: writable, no longer refreshable, and — because a refreshed
                // materialized view's rows live under a key-space that is not its id — pointed at an
                // empty key-space, so it would also read as empty while its rows sat untouched.
                StorageId = src.StorageId,
                Kind = src.Kind,
                ViewDefinition = src.ViewDefinition,
                IsPopulated = src.IsPopulated,
                RefreshedAt = src.RefreshedAt,
            })
        };
    }

    /// <summary>
    /// The <c>Public</c> indexes of a relinked table, without their owner constraint; null when there
    /// are none. An index the engine created for a foreign key (named with
    /// <see cref="ForeignKeyDefinitionBuilder.OwnedIndexPrefix"/>) is renamed to a name SQL can write,
    /// because the lexer does not accept <c>~</c> in a quoted name: under its old name SHOW CREATE TABLE
    /// would print DDL that does not parse, and DROP INDEX could not name it. Runs on the proposer only;
    /// the new names travel in the payload, so every node applies the same ones.
    /// </summary>
    private static TableIndexSchema[]? PublicIndexesWithoutOwner(List<TableIndexSchema>? indexes, int maxIdentifierLength)
    {
        if (indexes is not { Count: > 0 })
            return null;

        HashSet<string> takenNames = new(indexes.Count, StringComparer.OrdinalIgnoreCase);
        foreach (TableIndexSchema index in indexes)
            takenNames.Add(index.Name);

        List<TableIndexSchema> kept = new(indexes.Count);
        foreach (TableIndexSchema index in indexes)
        {
            if (index.State != SchemaElementState.Public)
                continue;

            // An index without an Id keys its entries by name (KvId), so only an index with an Id
            // can be renamed. Every index created for a foreign key has one.
            string name = index.Name;
            if (index.Id is not null && name.StartsWith(ForeignKeyDefinitionBuilder.OwnedIndexPrefix, StringComparison.Ordinal))
            {
                name = ReleasedIndexName(name[ForeignKeyDefinitionBuilder.OwnedIndexPrefix.Length..], takenNames, maxIdentifierLength);
                takenNames.Add(name);
            }

            kept.Add(Released(index, name));
        }

        return kept.Count > 0 ? [.. kept] : null;
    }

    /// <summary>
    /// <c>{constraint}_idx</c>, or <c>{constraint}_idx{n}</c> when that name is taken, cut to fit
    /// <paramref name="maxIdentifierLength"/> so DROP INDEX accepts it. A constraint name holds only
    /// letters, digits and <c>_</c>, so the result is a plain identifier.
    /// </summary>
    internal static string ReleasedIndexName(string constraintName, IReadOnlySet<string> takenNames, int maxIdentifierLength)
    {
        for (int attempt = 1; ; attempt++)
        {
            string suffix = attempt == 1 ? "_idx" : "_idx" + attempt.ToString(System.Globalization.CultureInfo.InvariantCulture);
            string stem = constraintName;

            if (maxIdentifierLength > 0 && stem.Length + suffix.Length > maxIdentifierLength)
                stem = stem[..Math.Max(0, maxIdentifierLength - suffix.Length)];

            string candidate = stem + suffix;
            if (!takenNames.Contains(candidate))
                return candidate;
        }
    }

    private static TableIndexSchema Released(TableIndexSchema index, string name) =>
        index.OwnerConstraintId is null && string.Equals(index.Name, name, StringComparison.Ordinal)
            ? index
            : new TableIndexSchema(
                index.Id,
                name,
                index.ColumnIds,
                index.Type,
                index.State,
                index.StartOffset,
                columnDirections: index.ColumnDirections,
                includeColumnIds: index.IncludeColumnIds,
                comment: index.Comment,
                ownerConstraintId: null,
                keyExpressions: index.KeyExpressions);

    internal static SchemaChangeLogEntry AddIndexEntry(
        DatabaseDescriptor database,
        AlterIndexTicket ticket,
        TableDescriptor table,
        KvTransaction tx
    )
    {
        // The completed index lives in table.Schema.Indexes (written by TableIndexAdder).
        TableIndexSchema? indexSchema = table.Schema.Indexes?.FirstOrDefault(ix => string.Equals(ix.Name, ticket.IndexName, StringComparison.OrdinalIgnoreCase))
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Index '{ticket.IndexName}' not found in table schema after local apply — cannot build replication entry"
            );

        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.AddIndex,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaIndexPayload
            {
                TableName = ticket.TableName,
                IndexName = ticket.IndexName,
                Index = indexSchema
            })
        };
    }

    internal static SchemaChangeLogEntry DropIndexEntry(
        DatabaseDescriptor database,
        AlterIndexTicket ticket,
        KvTransaction tx
    )
    {
        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropIndex,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaIndexPayload
            {
                TableName = ticket.TableName,
                IndexName = ticket.IndexName
            })
        };
    }

    /// <summary>
    /// Translates a CREATE TABLE ticket's inline constraints into fully-resolved index definitions
    /// (Public state, generated index id, column ids resolved against <paramref name="columns"/>).
    /// Mirrors the validation the standalone AddIndex path performs (column existence, duplicate
    /// index name) since those constraints no longer flow through it.
    /// <para>
    /// Column names and index names ignore letter case here, as they do in <c>CREATE INDEX</c>, in
    /// <see cref="CamusDB.Core.CommandsValidator.Validators.CreateTableValidator"/> and in the table's index
    /// dictionary. <c>KEY k (V)</c> on a column <c>v</c> resolves to that column. Two inline indexes
    /// whose names differ only in letter case are refused, because the table can keep only one of them.
    /// The delta carries column ids, so every node applies the same result.
    /// </para>
    /// </summary>
    internal static TableIndexSchema[]? BuildInlineIndexes(CreateTableTicket ticket, SchemaColumnPayload[] columns, CamusDBOptions options)
    {
        if (ticket.Constraints.Length == 0)
            return null;

        // The validator refuses two columns whose names differ only in letter case, so no name is lost here.
        Dictionary<string, string> columnIdByName = new(columns.Length, StringComparer.OrdinalIgnoreCase);
        foreach (SchemaColumnPayload column in columns)
            columnIdByName[column.Name] = column.Id!;

        List<TableIndexSchema> indexes = new(ticket.Constraints.Length);
        HashSet<string> seenNames = new(StringComparer.OrdinalIgnoreCase);

        foreach (ConstraintInfo constraint in ticket.Constraints)
        {
            if (!seenNames.Add(constraint.Name))
            {
                string msg = constraint.Type == ConstraintType.PrimaryKey
                    ? $"Primary key already exists on table '{ticket.TableName}'"
                    : $"Index '{constraint.Name}' already exists on table '{ticket.TableName}'";
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, msg);
            }

            IndexType indexType = constraint.Type switch
            {
                ConstraintType.PrimaryKey => IndexType.Unique,
                ConstraintType.IndexUnique => IndexType.Unique,
                ConstraintType.IndexMulti => IndexType.Multi,
                ConstraintType.IndexInverted => IndexType.Inverted,
                _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Unknown constraint: " + constraint.Type)
            };

            // Combined key+include column ceiling (mirrors the standalone/cluster add path). A covering
            // index duplicates every included value into each entry, so its column count is bounded.
            int maxIndexColumns = options.MaxIndexColumns;
            if (maxIndexColumns > 0)
            {
                int totalColumns = constraint.Columns.Length + constraint.IncludeColumns.Length;
                if (totalColumns > maxIndexColumns)
                    throw new CamusDBException(
                        CamusDBErrorCodes.SchemaLimitExceeded,
                        $"Index '{constraint.Name}' spans {totalColumns} columns ({constraint.Columns.Length} key + {constraint.IncludeColumns.Length} INCLUDE), exceeding the maximum of {maxIndexColumns}");
            }

            IndexColumnOrder.RejectDescendingOnUnsupportedType(
                constraint.Columns,
                constraint.Name,
                name =>
                {
                    foreach (SchemaColumnPayload column in columns)
                        if (string.Equals(column.Name, name, StringComparison.OrdinalIgnoreCase))
                            return column.Type;
                    return null;
                });

            string[] columnIds = new string[constraint.Columns.Length];
            for (int i = 0; i < constraint.Columns.Length; i++)
            {
                // An expression position is resolved below, with the other expressions.
                if (constraint.Columns[i].IsExpression)
                    continue;

                string columnName = constraint.Columns[i].Name;
                if (!columnIdByName.TryGetValue(columnName, out string? columnId))
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        $"Column '{columnName}' does not exist on table '{ticket.TableName}'");
                columnIds[i] = columnId;
            }

            // An inline KEY / UNIQUE KEY may hold expressions, because SHOW CREATE TABLE prints an
            // expression index that way. The table is new and empty, so nothing is backfilled.
            IndexKeyExpression[]? keyExpressions = null;
            if (Array.Exists(constraint.Columns, static c => c.IsExpression))
            {
                if (indexType is not (IndexType.Unique or IndexType.Multi) || constraint.Type == ConstraintType.PrimaryKey)
                    throw IndexExpressionBinder.Refused(constraint.Name, "only an ordered secondary index can have an expression key");

                IndexExpressionColumn[] binderColumns = new IndexExpressionColumn[columns.Length];
                for (int i = 0; i < columns.Length; i++)
                    binderColumns[i] = new IndexExpressionColumn(columns[i].Id!, columns[i].Name, columns[i].Type, columns[i].ArrayElementType, IsPublic: true);

                ResolvedIndexKey key = IndexExpressionBinder.Resolve(ticket.TableName, constraint.Name, constraint.Columns, binderColumns);
                TableIndexAdder.RejectDescendingExpressions(constraint.Name, constraint.Columns, key.Expressions!);
                columnIds = key.ColumnIds;
                keyExpressions = key.KeyExpressions;
            }

            string[]? includeColumnIds = ResolveInlineIncludeColumnIds(ticket, constraint, columnIdByName);

            indexes.Add(new TableIndexSchema(
                ObjectIdGenerator.Generate().ToString(),
                constraint.Name,
                columnIds,
                indexType,
                SchemaElementState.Public,
                startOffset: null,
                columnDirections: IndexColumnOrder.Extract(constraint.Columns),
                includeColumnIds: includeColumnIds,
                comment: constraint.Comment,
                keyExpressions: keyExpressions
            ));
        }

        return [.. indexes];
    }

    /// <summary>
    /// Resolves and validates the stored/payload (INCLUDE) columns of an inline covering-index
    /// constraint declared in CREATE TABLE: each must exist, must not duplicate another include column,
    /// and must not also be a key column of the same index. Returns their column ids in declared order,
    /// or null when the constraint has no INCLUDE clause. (Column public-state is not checked here
    /// because every column in a fresh CREATE TABLE is public.) Names ignore letter case, so
    /// <c>KEY k (v) INCLUDE (V)</c> and <c>INCLUDE (w, W)</c> are refused.
    /// </summary>
    internal static string[]? ResolveInlineIncludeColumnIds(
        CreateTableTicket ticket,
        ConstraintInfo constraint,
        Dictionary<string, string> columnIdByName)
    {
        if (constraint.IncludeColumns.Length == 0)
            return null;

        HashSet<string> keyColumns = new(StringComparer.OrdinalIgnoreCase);
        foreach (ColumnIndexInfo keyColumn in constraint.Columns)
            keyColumns.Add(keyColumn.Name);

        HashSet<string> seen = new(StringComparer.OrdinalIgnoreCase);
        string[] includeColumnIds = new string[constraint.IncludeColumns.Length];

        for (int i = 0; i < constraint.IncludeColumns.Length; i++)
        {
            string includeName = constraint.IncludeColumns[i];

            if (!seen.Add(includeName))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Duplicate INCLUDE column '{includeName}' on index '{constraint.Name}'");

            if (keyColumns.Contains(includeName))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column '{includeName}' is already indexed as a key column of index '{constraint.Name}'");

            if (!columnIdByName.TryGetValue(includeName, out string? columnId))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"INCLUDE column '{includeName}' does not exist on table '{ticket.TableName}'");

            includeColumnIds[i] = columnId;
        }

        return includeColumnIds;
    }

    /// <summary>
    /// Converts the <see cref="CheckConstraintInfo"/> array on the ticket into a
    /// <see cref="CheckConstraintSchema"/> array suitable for inclusion in the
    /// <see cref="SchemaCreateTablePayload"/>. Returns null when the ticket has no check constraints
    /// (backward-compatible: absent in old payloads → treated as no checks).
    /// The <c>ParsedCondition</c> field is not included; it is rebuilt at apply time.
    /// </summary>
    internal static CheckConstraintSchema[]? BuildInlineCheckConstraints(CreateTableTicket ticket)
    {
        if (ticket.CheckConstraints.Length == 0)
            return null;

        return [.. ticket.CheckConstraints.Select(cc => new CheckConstraintSchema
        {
            Name = cc.Name,
            Expression = cc.Expression,
            ReferencedColumns = cc.ReferencedColumns
        })];
    }

    /// <summary>
    /// Builds the column payload for a staged <c>AddColumn</c> delta: every field the ticket carries,
    /// plus a fresh column id and the caller's starting <see cref="SchemaElementState"/>. The staged
    /// cluster path and the single-node path must produce identical columns, so both derive the
    /// payload from <see cref="SchemaColumnPayload.FromColumnInfo"/> rather than listing fields.
    /// </summary>
    internal static SchemaColumnPayload SchemaColumnPayloadWithState(ColumnInfo column, SchemaElementState initialState)
    {
        SchemaColumnPayload payload = SchemaColumnPayload.FromColumnInfo(column);
        payload.Id = ObjectIdGenerator.Generate().ToString();
        payload.State = initialState;
        return payload;
    }

    // ── Element-level deltas ───────────────────────────────────────────────
    //
    // Each of these carries the same envelope: the database id, the current version, the next
    // version, the operation, and a serialized payload. They are written out one by one rather than
    // folded into a single generic builder, because the payload of each is the part that matters and
    // a generic envelope hides it behind a type parameter. The caller holds Schema.Semaphore while
    // it calls one of these, which is why reading Schema.SchemaVersion here is safe.

    /// <summary>Adds a column already staged in <paramref name="initialState"/> rather than Public.</summary>
    internal static SchemaChangeLogEntry AddColumnInStateEntry(
        DatabaseDescriptor database, string tableName, ColumnInfo column, SchemaElementState initialState)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.AddColumn,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaAlterColumnPayload
            {
                TableName = tableName,
                // Built through FromColumnInfo, never field by field: a hand-copied list silently
                // drops whatever it forgets, and MaxLength / ArrayElementType / Comment were all
                // lost here while the single-node path kept them. Only Id and State are ours.
                Column = SchemaColumnPayloadWithState(column, initialState)
            })
        };
    }

    /// <summary>Moves one element along the Absent -> DeleteOnly -> WriteOnly -> Public ladder.</summary>
    internal static SchemaChangeLogEntry ElementStateEntry(
        DatabaseDescriptor database, string tableName, string elementName,
        SchemaElementState targetState, SchemaElementKind elementKind)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetElementState,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaElementStatePayload
            {
                TableName = tableName,
                ElementName = elementName,
                State = targetState,
                ElementKind = elementKind,
            })
        };
    }

    /// <summary>Adds an index already staged in <paramref name="initialState"/> rather than Public.</summary>
    internal static SchemaChangeLogEntry AddIndexInStateEntry(
        DatabaseDescriptor database, string tableName, IndexBuildInfo indexBuildInfo, SchemaElementState initialState)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.AddIndex,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaIndexPayload
            {
                TableName = tableName,
                IndexName = indexBuildInfo.IndexName,
                Index = new TableIndexSchema(
                    id: indexBuildInfo.IndexId,
                    name: indexBuildInfo.IndexName,
                    columnIds: indexBuildInfo.ColumnIds,
                    type: indexBuildInfo.IndexType,
                    state: initialState,
                    startOffset: null,
                    columnDirections: indexBuildInfo.ColumnDirections,
                    includeColumnIds: indexBuildInfo.IncludeColumnIds,
                    keyExpressions: indexBuildInfo.KeyExpressions
                )
            })
        };
    }

    /// <summary>
    /// Drops an index by name. Distinct from <see cref="DropIndexEntry"/>, which takes an
    /// <c>AlterIndexTicket</c> and a transaction; this one serves the staged coordinator path, which
    /// has neither.
    /// </summary>
    internal static SchemaChangeLogEntry DropIndexByNameEntry(
        DatabaseDescriptor database, string tableName, string indexName)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropIndex,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaIndexPayload
            {
                TableName = tableName,
                IndexName = indexName
            })
        };
    }

    internal static SchemaChangeLogEntry SetTableSettingsEntry(
        DatabaseDescriptor database, string tableName,
        IReadOnlyDictionary<string, string> settings, IReadOnlyCollection<string>? removedKeys)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetTableSettings,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetTableSettingsPayload
            {
                TableName = tableName,
                Settings = new Dictionary<string, string>(settings, StringComparer.Ordinal),
                RemovedKeys = removedKeys is null ? [] : [.. removedKeys]
            })
        };
    }

    internal static SchemaChangeLogEntry SetCommentEntry(
        DatabaseDescriptor database, string tableName, CommentTarget target,
        string? elementName, string? comment)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetComment,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetCommentPayload
            {
                TableName = tableName,
                Target = target,
                ElementName = elementName,
                Comment = comment
            })
        };
    }

    internal static SchemaChangeLogEntry AddCheckConstraintEntry(
        DatabaseDescriptor database, string tableName, string constraintName,
        string expression, string[] referencedColumns)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.AddCheckConstraint,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaCheckConstraintPayload
            {
                TableName = tableName,
                ConstraintName = constraintName,
                Expression = expression,
                ReferencedColumns = referencedColumns
            })
        };
    }

    /// <summary>
    /// Adds a foreign key in <c>WriteOnly</c> to an existing table. <paramref name="claimedIndexId"/> names
    /// an index the statement built for the constraint, which the apply then marks as owned by it.
    /// </summary>
    internal static SchemaChangeLogEntry AddForeignKeyEntry(
        DatabaseDescriptor database, TableSchema table, ForeignKeySchema foreignKey, string? claimedIndexId)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.AddForeignKey,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaAddForeignKeyPayload
            {
                TableName = table.Name!,
                TableId = table.Id!,
                ForeignKey = foreignKey,
                ClaimedIndexId = claimedIndexId
            })
        };
    }

    /// <summary>Adds a row trigger, already resolved by the proposer, to an existing table.</summary>
    internal static SchemaChangeLogEntry CreateTriggerEntry(DatabaseDescriptor database, TableSchema table, TriggerDefinition trigger)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.CreateTrigger,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaCreateTriggerPayload
            {
                TableName = table.Name!,
                TableId = table.Id!,
                Trigger = trigger
            })
        };
    }

    /// <summary>Installs an extension: the complete record the proposer built from its loaded build.</summary>
    internal static SchemaChangeLogEntry CreateExtensionEntry(DatabaseDescriptor database, ExtensionDefinition extension)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.CreateExtension,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaExtensionPayload { Extension = extension })
        };
    }

    /// <summary>Moves an installed extension from <paramref name="fromVersion"/> to the record's version.</summary>
    internal static SchemaChangeLogEntry UpdateExtensionEntry(DatabaseDescriptor database, ExtensionDefinition extension, string fromVersion)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.UpdateExtension,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaExtensionPayload { Extension = extension, FromVersion = fromVersion })
        };
    }

    /// <summary>Removes an installed extension, identified by the record the proposer saw.</summary>
    internal static SchemaChangeLogEntry DropExtensionEntry(DatabaseDescriptor database, ExtensionDefinition extension)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropExtension,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropExtensionPayload
            {
                ExtensionName = extension.Name,
                Version = extension.Version,
                InstalledAt = extension.InstalledAt
            })
        };
    }

    /// <summary>Adds an inline function: the complete record the proposer built and compiled.</summary>
    internal static SchemaChangeLogEntry CreateFunctionEntry(DatabaseDescriptor database, InlineFunctionDefinition function)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.CreateFunction,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaFunctionPayload { Function = function })
        };
    }

    /// <summary>Replaces the record of an inline function that is at <paramref name="fromGeneration"/>.</summary>
    internal static SchemaChangeLogEntry ReplaceFunctionEntry(DatabaseDescriptor database, InlineFunctionDefinition function, long fromGeneration)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.ReplaceFunction,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaFunctionPayload { Function = function, FromGeneration = fromGeneration })
        };
    }

    /// <summary>Removes an inline function, identified by the record the proposer saw.</summary>
    internal static SchemaChangeLogEntry DropFunctionEntry(DatabaseDescriptor database, InlineFunctionDefinition function)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropFunction,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropFunctionPayload
            {
                FunctionName = function.Name,
                CreatedAt = function.CreatedAt
            })
        };
    }

    /// <summary>Gives an inline function to another owner.</summary>
    internal static SchemaChangeLogEntry SetFunctionOwnerEntry(
        DatabaseDescriptor database, InlineFunctionDefinition function, string? owner, string? ownerId, HLCTimestamp updatedAt)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetFunctionOwner,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetFunctionOwnerPayload
            {
                FunctionName = function.Name,
                CreatedAt = function.CreatedAt,
                Owner = owner,
                OwnerId = ownerId,
                UpdatedAt = updatedAt
            })
        };
    }

    /// <summary>Adds an inline procedure: the complete record the proposer built and compiled.</summary>
    internal static SchemaChangeLogEntry CreateProcedureEntry(DatabaseDescriptor database, InlineProcedureDefinition procedure)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.CreateProcedure,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaProcedurePayload { Procedure = procedure })
        };
    }

    /// <summary>Replaces the record of an inline procedure that is at <paramref name="fromGeneration"/>.</summary>
    internal static SchemaChangeLogEntry ReplaceProcedureEntry(DatabaseDescriptor database, InlineProcedureDefinition procedure, long fromGeneration)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.ReplaceProcedure,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaProcedurePayload { Procedure = procedure, FromGeneration = fromGeneration })
        };
    }

    /// <summary>Removes an inline procedure, identified by the record the proposer saw.</summary>
    internal static SchemaChangeLogEntry DropProcedureEntry(DatabaseDescriptor database, InlineProcedureDefinition procedure)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropProcedure,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropProcedurePayload
            {
                ProcedureName = procedure.Name,
                CreatedAt = procedure.CreatedAt
            })
        };
    }

    /// <summary>Gives an inline procedure to another owner.</summary>
    internal static SchemaChangeLogEntry SetProcedureOwnerEntry(
        DatabaseDescriptor database, InlineProcedureDefinition procedure, string? owner, string? ownerId, HLCTimestamp updatedAt)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetProcedureOwner,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetProcedureOwnerPayload
            {
                ProcedureName = procedure.Name,
                CreatedAt = procedure.CreatedAt,
                Owner = owner,
                OwnerId = ownerId,
                UpdatedAt = updatedAt
            })
        };
    }

    /// <summary>
    /// Changes whether every user may execute a routine. <paramref name="op"/> is the operation for the kind
    /// of the routine, and <paramref name="createdAt"/> the creation time of the record the proposer saw.
    /// </summary>
    internal static SchemaChangeLogEntry SetPublicExecuteEntry(
        DatabaseDescriptor database, SchemaOp op, string name, HLCTimestamp createdAt, bool publicExecute, HLCTimestamp updatedAt)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = op,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetPublicExecutePayload
            {
                Name = name,
                CreatedAt = createdAt,
                PublicExecute = publicExecute,
                UpdatedAt = updatedAt
            })
        };
    }

    /// <summary>Removes a row trigger from a table, by name.</summary>

    internal static SchemaChangeLogEntry DropTriggerEntry(DatabaseDescriptor database, TableSchema table, string triggerName)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropTrigger,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropTriggerPayload
            {
                TableName = table.Name!,
                TableId = table.Id!,
                TriggerName = triggerName
            })
        };
    }

    /// <summary>
    /// Drops a CHECK constraint. The payload carries an empty expression and no referenced columns:
    /// a drop is identified by name alone, and repeating the expression would invite a reader to
    /// match on it.
    /// </summary>
    internal static SchemaChangeLogEntry DropCheckConstraintEntry(
        DatabaseDescriptor database, string tableName, string constraintName)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropCheckConstraint,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaCheckConstraintPayload
            {
                TableName = tableName,
                ConstraintName = constraintName,
                Expression = "",
                ReferencedColumns = []
            })
        };
    }

    internal static SchemaChangeLogEntry SetColumnStorageEntry(
        DatabaseDescriptor database, string tableName, string columnName, ColumnStorageStrategy storage)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetColumnStorage,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetColumnStoragePayload
            {
                TableName = tableName,
                ColumnName = columnName,
                Storage = storage
            })
        };
    }

    internal static SchemaChangeLogEntry SetColumnUsingEntry(
        DatabaseDescriptor database, string tableName, string columnId, ColumnUsingExpression? expression)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetColumnUsing,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaColumnUsingPayload
            {
                TableName = tableName,
                ColumnId = columnId,
                Expression = expression
            })
        };
    }

    internal static SchemaChangeLogEntry SetColumnNotNullEntry(
        DatabaseDescriptor database, string tableName, string columnName,
        bool notNull, string? constraintName)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetColumnNotNull,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetColumnNotNullPayload
            {
                TableName = tableName,
                ColumnName = columnName,
                NotNull = notNull,
                ConstraintName = constraintName
            })
        };
    }

    // ── Relation-rename, view and truncate deltas ──────────────────────────

    /// <summary>Renames one index. The timestamp comes from the caller's DDL transaction.</summary>
    internal static SchemaChangeLogEntry RenameIndexEntry(
        DatabaseDescriptor database, AlterIndexTicket ticket, string newName, KvTransaction tx)
    {
        return new()
        {
            Ts = tx.TransactionId,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.RenameIndex,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaRenamePayload
            {
                TableName = ticket.TableName,
                Kind = SchemaRenameKind.Index,
                ElementName = ticket.IndexName,
                NewName = newName
            })
        };
    }

    /// <summary>
    /// Creates a view, or replaces an existing one. The two are the same delta shape under different
    /// operations, so they share a builder and differ only in <paramref name="replace"/>.
    /// </summary>
    internal static SchemaChangeLogEntry CreateViewEntry(
        DatabaseDescriptor database, string viewId, string viewName,
        ViewDefinition definition, string? comment, bool replace, long? expectedGeneration = null)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = replace ? SchemaOp.ReplaceView : SchemaOp.CreateView,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaViewPayload
            {
                ViewId = viewId,
                ViewName = viewName,
                Definition = definition,
                Comment = comment,
                ExpectedGeneration = replace ? expectedGeneration : null,
                ValidateDependencies = true,
            })
        };
    }

    internal static SchemaChangeLogEntry DropViewEntry(DatabaseDescriptor database, string viewName, string? expectedViewId = null)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropView,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropViewPayload
            {
                ViewName = viewName,
                ExpectedViewId = expectedViewId,
                RequireNoDependents = true,
            })
        };
    }

    /// <summary>
    /// Renames a view. <paramref name="dependentViews"/> carries the rewritten bodies of the views
    /// that read this one, in the same delta: a rename that landed without them would leave those
    /// bodies resolving a name that no longer exists.
    /// </summary>
    internal static SchemaChangeLogEntry RenameViewEntry(
        DatabaseDescriptor database, string viewName, string newName,
        Dictionary<string, ViewDefinition>? dependentViews)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.RenameView,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaRenamePayload
            {
                TableName = viewName,
                Kind = SchemaRenameKind.View,
                NewName = newName,
                DependentViewDefinitions = dependentViews
            })
        };
    }

    /// <summary>
    /// Creates a user sequence. <paramref name="sequenceId"/> is allocated by the proposer and
    /// carried verbatim so every node records the same id — which is also the name the Kahuna
    /// counter will be created under.
    /// </summary>
    internal static SchemaChangeLogEntry CreateSequenceEntry(DatabaseDescriptor database, SequenceSchema sequence)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.CreateSequence,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSequencePayload
            {
                SequenceId = sequence.Id,
                SequenceName = sequence.Name ?? "",
                StartValue = sequence.StartValue,
                Increment = sequence.Increment,
                MinValue = sequence.MinValue,
                MaxValue = sequence.MaxValue,
                CacheSize = sequence.CacheSize,
                OwnedByTableId = sequence.OwnedByTableId,
                Comment = sequence.Comment
            })
        };
    }

    internal static SchemaChangeLogEntry DropSequenceEntry(DatabaseDescriptor database, string sequenceName, string? sequenceId)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.DropSequence,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropSequencePayload
            {
                SequenceName = sequenceName,
                SequenceId = sequenceId
            })
        };
    }

    internal static SchemaChangeLogEntry RenameSequenceEntry(DatabaseDescriptor database, string sequenceName, string newName)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.RenameSequence,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaRenamePayload
            {
                TableName = sequenceName,
                Kind = SchemaRenameKind.Sequence,
                NewName = newName
            })
        };
    }

    /// <summary>
    /// Records a change to a sequence's parameters or ownership. The payload carries only the
    /// fields the statement named, keyed by the sequence's immutable id so a concurrent rename
    /// cannot send the change to a different sequence.
    /// </summary>
    internal static SchemaChangeLogEntry AlterSequenceEntry(DatabaseDescriptor database, SchemaAlterSequencePayload payload)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.AlterSequence,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(payload)
        };
    }

    internal static SchemaChangeLogEntry SetViewDefinitionEntry(
        DatabaseDescriptor database, string viewName, ViewDefinition definition,
        long? expectedGeneration, bool setComment, string? comment)
    {
        return new()
        {
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetViewDefinition,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetViewDefinitionPayload
            {
                ViewName = viewName,
                Definition = definition,
                ExpectedGeneration = expectedGeneration,
                SetComment = setComment,
                Comment = comment,
            })
        };
    }

    /// <summary>
    /// Publishes a refreshed materialized view. <paramref name="expectedMetadataGeneration"/> is the
    /// compare-and-swap guard: a refresh that started against an older generation must not adopt its
    /// contents over a newer one.
    /// </summary>
    internal static SchemaChangeLogEntry SetMaterializedViewStateEntry(
        DatabaseDescriptor database, string tableId, bool isPopulated, HLCTimestamp? refreshedAt,
        string? swapToTableId, HLCTimestamp publishHlc, long? expectedMetadataGeneration)
    {
        return new()
        {
            Ts = publishHlc,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.SetMaterializedViewState,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaSetMatViewStatePayload
            {
                TableId = tableId,
                IsPopulated = isPopulated,
                RefreshedAt = refreshedAt,
                SwapToTableId = swapToTableId,
                ExpectedMetadataGeneration = expectedMetadataGeneration
            })
        };
    }

    /// <summary>
    /// Swaps a relation's contents for an empty generation. The expected storage id and contents
    /// generation are the compare-and-swap guard; the retired and new index id lists are resolved by
    /// the proposer and frozen here, so every node retires exactly the same key-spaces without
    /// reading anything.
    /// </summary>
    internal static SchemaChangeLogEntry TruncateTableEntry(
        DatabaseDescriptor database, string tableId, string tableName,
        string expectedStorageId, long expectedContentsGeneration, string newStorageId,
        HLCTimestamp contentsValidFrom, string[] retiredIndexIds, string[] newIndexIds)
    {
        return new()
        {
            Ts = contentsValidFrom,
            Database = database.Id,
            FromVersion = database.Schema.SchemaVersion,
            ToVersion = database.Schema.SchemaVersion + 1,
            Op = SchemaOp.TruncateTable,
            Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaTruncateTablePayload
            {
                TableId = tableId,
                TableName = tableName,
                ExpectedStorageId = expectedStorageId,
                ExpectedContentsGeneration = expectedContentsGeneration,
                NewStorageId = newStorageId,
                ContentsValidFrom = contentsValidFrom,
                RetiredIndexIds = retiredIndexIds,
                NewIndexIds = newIndexIds,
            })
        };
    }
}
