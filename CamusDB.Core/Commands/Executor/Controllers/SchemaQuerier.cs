
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Globalization;
using System.Text;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.Config;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics.Models;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// This controller allows querying the information_schema. The tables of the information_schema
/// are simulated from the internal structures.
/// </summary>
internal sealed class SchemaQuerier
{
    private readonly CatalogsManager catalogs;

    /// <summary>Configuration for this engine; injected, never ambient.</summary>
    private CamusDBOptions options;

    /// <summary>
    /// Swaps in a newly published configuration snapshot. Reference assignment is atomic and the
    /// record itself stays immutable; readers pin the field once at the top of an operation, so an
    /// in-flight operation keeps the snapshot it started with and a change takes effect at the
    /// next operation boundary.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    /// <param name="sequenceAllocator">
    /// The one binding to Kahuna's sequencer, used by <see cref="ShowSequences"/> to read each
    /// sequence's position. Held here rather than reached through the catalog because a sequence's
    /// counter is not a key the catalog can read.
    /// </param>
    public SchemaQuerier(
        CatalogsManager catalogsManager,
        Microsoft.Extensions.Logging.ILogger<ICamusDB> logger,
        CamusDBOptions options,
        Storage.Kv.SequenceAllocator sequenceAllocator)
    {
        ArgumentNullException.ThrowIfNull(sequenceAllocator);

        this.catalogs = catalogsManager;
        this.options = options;
        this.logger = logger;
        this.sequenceAllocator = sequenceAllocator;
    }

    private readonly Microsoft.Extensions.Logging.ILogger<ICamusDB> logger;

    private readonly Storage.Kv.SequenceAllocator sequenceAllocator;

    /// <summary>
    /// Lists the tables of <paramref name="database"/>, optionally narrowed by a LIKE
    /// <paramref name="pattern"/>.
    ///
    /// <para>When <paramref name="principal"/> is non-null (authentication is on) a table is listed
    /// only if the caller holds at least one privilege on it — a table id the caller has no grant for
    /// is omitted rather than rejected, so the statement never reveals the existence of a table the
    /// caller cannot touch. A null principal (authentication disabled) lists everything.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowTables(DatabaseDescriptor database, string? pattern = null, Principal? principal = null)
    {
        await Task.CompletedTask;

        foreach (KeyValuePair<string, TableSchema> table in database.Schema.Tables)
        {
            // Tables only. A materialized view is stored as a relation but is not one to a user, and
            // it has SHOW MATERIALIZED VIEWS of its own; a staging relation is engine bookkeeping that
            // exists for the duration of a refresh and answers to a name no client can even type.
            if (table.Value.IsMaterializedView || MaterializedViewNaming.IsStagingRelation(table.Key))
                continue;

            // A relation that an edition migration dropped keeps a hidden name until the migration ends.
            if (CamusDB.Core.Catalogs.Editions.EditionNames.IsHidden(table.Key))
                continue;

            if (pattern is not null && !LikeMatch(table.Key, pattern))
                continue;

            if (principal is not null && !principal.HasAnyPrivilege(database.Id, table.Value.Id))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "tables", new ColumnValue(ColumnType.String, table.Key) }
            });
        }
    }

    /// <summary>
    /// Lists the non-materialized views of <paramref name="database"/>, optionally narrowed by a
    /// LIKE <paramref name="pattern"/>. Materialized views are deliberately excluded — they are
    /// relations and have their own statement — matching how <c>SHOW TABLES</c> lists only tables.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowViews(
        DatabaseDescriptor database, string? pattern = null, Principal? principal = null)
    {
        await Task.CompletedTask;

        foreach (KeyValuePair<string, ViewSchema> view in database.Schema.Views)
        {
            // Omitted rather than refused, exactly as SHOW TABLES treats a table the caller cannot
            // reach: the name itself is the disclosure, so erroring would leak it just as well.
            if (!ViewAuthorization.IsVisible(database, view.Value, principal))
                continue;

            if (CamusDB.Core.Catalogs.Editions.EditionNames.IsHidden(view.Key))
                continue;

            if (pattern is not null && !LikeMatch(view.Key, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "views", new ColumnValue(ColumnType.String, view.Key) },
                // NULL for no comment and '' for an empty one, as SHOW SEQUENCES reports them.
                { "comment", view.Value.Comment is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, view.Value.Comment) },
            });
        }
    }

    /// <summary>
    /// Lists the database's sequences with their recorded parameters and, when one is owned, the
    /// column that owns it.
    /// </summary>
    /// <remarks>
    /// <para><b>No current value is reported.</b> The only number the sequencer can give is the
    /// reserved ceiling, which is an upper bound on what was issued rather than a value anyone
    /// received — after four draws on a fresh sequence it reads 1000. Reporting it as a listing
    /// column would also make one statement cost one routed call per sequence. Use
    /// <c>currval</c> for a value this transaction drew.</para>
    ///
    /// <para>The owning column is resolved by scanning the owner relation for the column whose
    /// default draws from this sequence, because that link — and not a stored column id — is what
    /// the schema records: a column id is minted while the <c>CREATE TABLE</c> delta applies, long
    /// after the sequence was created.</para>
    /// </remarks>
    internal async IAsyncEnumerable<QueryResultRow> ShowSequences(
        DatabaseDescriptor database, string? pattern = null,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        List<SequenceSchema> listed = [];

        foreach (KeyValuePair<string, SequenceSchema> entry in database.Schema.Sequences)
        {
            if ((pattern is null || LikeMatch(entry.Key, pattern)) && !IsOwnedByAnUnfinishedColumn(database, entry.Value)
                && !CamusDB.Core.Catalogs.Editions.EditionNames.IsHidden(entry.Key))
                listed.Add(entry.Value);
        }

        Dictionary<string, long?> positions =
            await ReadSequencePositionsAsync(database, listed, cancellationToken).ConfigureAwait(false);

        foreach (SequenceSchema sequence in listed)
        {
            positions.TryGetValue(sequence.Id!, out long? position);

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "sequence", new ColumnValue(ColumnType.String, sequence.Name!) },
                { "reserved_upto", position is { } upto ? new ColumnValue(ColumnType.Integer64, upto) : ColumnValue.Null },
                { "start_value", new ColumnValue(ColumnType.Integer64, sequence.StartValue) },
                { "increment", new ColumnValue(ColumnType.Integer64, sequence.Increment) },
                { "min_value", new ColumnValue(ColumnType.Integer64, sequence.MinValue) },
                { "max_value", sequence.MaxValue is { } max ? new ColumnValue(ColumnType.Integer64, max) : ColumnValue.Null },
                { "cache", new ColumnValue(ColumnType.Integer64, EffectiveCacheSize(database, sequence)) },
                { "owned_by", DescribeSequenceOwner(database, sequence) },
                { "comment", sequence.Comment is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, sequence.Comment) },
            });
        }
    }

    /// <summary>
    /// The block size actually in force for a sequence: its own, or the node-wide setting it
    /// follows when it has none of its own.
    /// </summary>
    /// <remarks>
    /// Reported as the effective number rather than as the recorded one, because the recorded one
    /// is null for most sequences and null tells an operator nothing about the behaviour they are
    /// getting. This is the number that decides how many values a restart abandons, so seeing
    /// "null" where the answer is "1000" hides the whole reason a sequence jumped.
    ///
    /// <para><c>SHOW CREATE SEQUENCE</c> still renders <c>CACHE</c> only when the sequence carries
    /// its own, so the distinction between pinned and inherited is not lost — it is just not what
    /// this column is for.</para>
    /// </remarks>
    private static long EffectiveCacheSize(DatabaseDescriptor database, SequenceSchema sequence)
        => sequence.CacheSize ?? database.Kahuna.Options.SequencerBlockSize;

    /// <summary>
    /// How many counters <see cref="ShowSequences"/> reads at once.
    /// </summary>
    /// <remarks>
    /// Each read is a routed call to the node that owns that sequence's partition, so a database
    /// with many sequences would otherwise turn one statement into one round trip after another.
    /// Bounded rather than unbounded because the listing must not become a burst of traffic
    /// proportional to how many sequences happen to exist.
    /// </remarks>
    private const int SequencePositionReadConcurrency = 8;

    /// <summary>
    /// Reads each listed sequence's reserved position, in bounded parallel batches.
    /// </summary>
    /// <remarks>
    /// <para>A sequence whose counter cannot be read is reported as NULL rather than failing the
    /// listing. Two cases reach it and both are ordinary: a sequence nothing has ever drawn from
    /// has no counter yet, and a partition between leaders answers nothing for the retry budget.
    /// Refusing to list a database's sequences because one of them is momentarily unreachable
    /// would be the wrong trade for an introspection statement.</para>
    /// </remarks>
    private async Task<Dictionary<string, long?>> ReadSequencePositionsAsync(
        DatabaseDescriptor database, List<SequenceSchema> sequences, CancellationToken cancellationToken)
    {
        Dictionary<string, long?> positions = new(sequences.Count, StringComparer.Ordinal);

        for (int offset = 0; offset < sequences.Count; offset += SequencePositionReadConcurrency)
        {
            int size = Math.Min(SequencePositionReadConcurrency, sequences.Count - offset);
            Task<long?>[] reads = new Task<long?>[size];

            for (int i = 0; i < size; i++)
            {
                string sequenceId = sequences[offset + i].Id!;
                reads[i] = ReadOnePositionAsync(database, sequenceId, cancellationToken);
            }

            long?[] read = await Task.WhenAll(reads).ConfigureAwait(false);

            for (int i = 0; i < size; i++)
                positions[sequences[offset + i].Id!] = read[i];
        }

        return positions;
    }

    private async Task<long?> ReadOnePositionAsync(
        DatabaseDescriptor database, string sequenceId, CancellationToken cancellationToken)
    {
        try
        {
            Storage.Kv.SequencePosition? position = await sequenceAllocator
                .ReadPositionAsync(database.Kahuna.Kahuna, database.Id, sequenceId, cancellationToken)
                .ConfigureAwait(false);

            // Nothing drawn yet reports nothing, not the counter's seed: the seed sits one
            // increment below the first value the sequence will issue, and showing it invites the
            // reader to take it for a value that was handed out.
            return position is { HasIssuedAValue: true } issued ? issued.ReservedCeiling : null;
        }
        catch (Exception ex)
        {
            Microsoft.Extensions.Logging.LoggerExtensions.LogWarning(
                logger,
                ex, "Could not read the position of sequence '{Sequence}' in database {Database} for SHOW SEQUENCES",
                sequenceId, database.Name);

            return null;
        }
    }

    /// <summary>
    /// Renders <c>SHOW CREATE SEQUENCE</c>: the statement that would recreate the sequence with the
    /// parameters it currently records.
    /// </summary>
    /// <remarks>
    /// The rendered statement carries <c>START WITH</c>, not the sequence's current position. A
    /// sequence's position is not reproducible — the only reading available is a reserved ceiling
    /// — and a rendered statement that claimed to restore it would be quietly wrong.
    /// </remarks>
    internal static string RenderCreateSequence(SequenceSchema sequence)
    {
        System.Text.StringBuilder builder = new();

        builder.Append("CREATE SEQUENCE ").Append(SqlIdentifier.Quote(sequence.Name!));
        builder.Append(" START WITH ").Append(sequence.StartValue);
        builder.Append(" INCREMENT BY ").Append(sequence.Increment);
        builder.Append(" MINVALUE ").Append(sequence.MinValue);

        if (sequence.MaxValue is { } max)
            builder.Append(" MAXVALUE ").Append(max);
        else
            builder.Append(" NO MAXVALUE");

        if (sequence.CacheSize is { } cache)
            builder.Append(" CACHE ").Append(cache);

        return builder.ToString();
    }

    /// <summary>
    /// The <c>table.column</c> an owned sequence belongs to, or NULL for a free-standing one.
    /// </summary>
    private static ColumnValue DescribeSequenceOwner(DatabaseDescriptor database, SequenceSchema sequence)
    {
        if (sequence.OwnedByTableId is not { Length: > 0 } ownerTableId)
            return ColumnValue.Null;

        foreach (TableSchema table in database.Schema.Tables.Values)
        {
            if (!string.Equals(table.Id, ownerTableId, StringComparison.Ordinal) || table.Columns is null)
                continue;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (string.Equals(column.DefaultSequenceId, sequence.Id, StringComparison.Ordinal))
                    return new ColumnValue(ColumnType.String, $"{table.Name}.{column.Name}");
            }

            // The relation is there but no column draws from the sequence any more — a dropped
            // column, or a deferred-dropped relation that is out of the live schema. Naming the
            // relation alone is still the honest answer.
            return new ColumnValue(ColumnType.String, table.Name!);
        }

        return new ColumnValue(ColumnType.String, ownerTableId);
    }

    /// <summary>
    /// True for the sequence of an identity column that a schema change still adds or removes. The column is
    /// not part of the table yet, and <c>SHOW CREATE TABLE</c> leaves it out, so a dump that listed its
    /// sequence would name a sequence that the restored table does not have.
    /// </summary>
    private static bool IsOwnedByAnUnfinishedColumn(DatabaseDescriptor database, SequenceSchema sequence)
    {
        if (sequence.OwnedByTableId is not { Length: > 0 } ownerTableId
            || !database.Schema.TryGetRelationNameById(ownerTableId, out string? ownerName)
            || !database.Schema.Tables.TryGetValue(ownerName, out TableSchema? owner))
            return false;

        TableColumnSchema? column = owner.Columns?.Find(c => string.Equals(c.DefaultSequenceId, sequence.Id, StringComparison.Ordinal));
        return column is not null && !SchemaElementStateRules.IsReadable(column);
    }

    /// <summary>
    /// Lists the materialized views, with the populated flag and the snapshot each one's contents are
    /// consistent as of. The timestamp is the refresh's <em>source read</em> HLC, not the wall time
    /// the refresh finished, because that is the value that answers "how stale is this".
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowMaterializedViews(
        DatabaseDescriptor database, string? pattern = null, Principal? principal = null)
    {
        await Task.CompletedTask;

        foreach (KeyValuePair<string, TableSchema> relation in database.Schema.Tables)
        {
            if (!relation.Value.IsMaterializedView || CamusDB.Core.Catalogs.Editions.EditionNames.IsHidden(relation.Key))
                continue;

            if (pattern is not null && !LikeMatch(relation.Key, pattern))
                continue;

            if (principal is not null && !principal.HasAnyPrivilege(database.Id, relation.Value.Id))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "materialized_views", new ColumnValue(ColumnType.String, relation.Key) },
                { "populated", new ColumnValue(ColumnType.Bool, relation.Value.IsPopulated) },
                {
                    "refreshed_at",
                    new ColumnValue(ColumnType.String, relation.Value.RefreshedAt?.ToString() ?? "")
                },
                { "comment", relation.Value.Comment is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, relation.Value.Comment) },
            });
        }
    }

    /// <summary>
    /// Renders <c>SHOW CREATE VIEW</c> from the stored normalized definition.
    /// </summary>
    /// <remarks>
    /// The output is the normalized body, not the text the user typed — a view is stored re-rendered
    /// so renames can rewrite it as a targeted AST edit. PostgreSQL's <c>pg_get_viewdef</c> behaves
    /// the same way for the same reason, so normalized output is expected rather than surprising.
    /// </remarks>
    internal async IAsyncEnumerable<QueryResultRow> ShowCreateView(Schema schema, string viewName, ViewSchema view)
    {
        await Task.CompletedTask;

        ViewDefinition definition = view.Definition
            ?? throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"View '{viewName}' has no stored definition");

        StringBuilder sql = new();
        sql.Append("CREATE VIEW `").Append(view.Name).Append('`');

        // The column list is emitted only when it renames something the body does not already
        // produce; echoing it unconditionally would add noise to every ordinary view.
        sql.Append(" AS ").Append(RenderStoredBody(schema, definition, view.Name ?? viewName));

        if (definition.CheckOption == CheckOptionKind.Local)
            sql.Append(" WITH LOCAL CHECK OPTION");
        else if (definition.CheckOption == CheckOptionKind.Cascaded)
            sql.Append(" WITH CASCADED CHECK OPTION");

        yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "view", new ColumnValue(ColumnType.String, view.Name ?? viewName) },
            { "create view", new ColumnValue(ColumnType.String, sql.ToString()) }
        });
    }

    /// <summary>
    /// Renders <c>SHOW CREATE MATERIALIZED VIEW</c> from the stored definition.
    /// </summary>
    /// <remarks>
    /// An unpopulated materialized view renders <c>WITH NO DATA</c> — not as decoration, but because
    /// that is the statement which reproduces it. Re-running the output of this statement has to give
    /// back the same object, and <c>WITH DATA</c> would give back a populated one.
    /// </remarks>
    internal async IAsyncEnumerable<QueryResultRow> ShowCreateMaterializedView(Schema schema, TableSchema view)
    {
        await Task.CompletedTask;

        ViewDefinition definition = view.ViewDefinition
            ?? throw new CamusDBException(
                CamusDBErrorCodes.SystemSpaceCorrupt, $"Materialized view '{view.Name}' has no stored definition");

        StringBuilder sql = new();
        sql.Append("CREATE MATERIALIZED VIEW `").Append(view.Name).Append("` AS ")
           .Append(RenderStoredBody(schema, definition, view.Name ?? ""));

        if (!view.IsPopulated)
            sql.Append(" WITH NO DATA");

        yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "materialized_view", new ColumnValue(ColumnType.String, view.Name ?? "") },
            { "create materialized view", new ColumnValue(ColumnType.String, sql.ToString()) }
        });
    }

    /// <summary>
    /// The stored body as a user should read it: relation references resolved to the names those
    /// relations currently answer to.
    /// </summary>
    /// <remarks>
    /// <para>A body binds its sources by immutable id, so the stored text is not printable as-is —
    /// a name is presentation, produced here. This is why no second, pre-rendered copy of the body
    /// is kept: one authoritative form that renders on the way out cannot drift from itself, and
    /// two copies is exactly the hazard binding by id exists to remove.</para>
    ///
    /// <para>Costs a parse and a re-render per statement, which is acceptable for <c>SHOW</c> and
    /// happens only for a body that actually carries a reference — a body written before ids were
    /// stored is returned untouched, character for character.</para>
    /// </remarks>
    private static string RenderStoredBody(Schema schema, ViewDefinition definition, string viewName)
    {
        if (!DDL.StoredBodyBinder.MayContainReferences(definition.Sql))
            return definition.Sql;

        NodeAst body = SQLParserProcessor.Parse(definition.Sql);

        return DDL.ViewBodyRenderer.RenderSelect(
            DDL.StoredBodyBinder.ResolveStoredForm(schema, body, viewName));
    }

    /// <summary>
    /// <c>SHOW COLUMNS FROM &lt;view&gt;</c>, answered from the view's frozen column list.
    /// </summary>
    /// <remarks>
    /// Deliberately the stored list rather than a re-derivation of the body: the stored list is what
    /// the view actually publishes, and re-deriving would report a shape that a base-table column add
    /// had since widened — the exact drift freezing the shape exists to prevent.
    ///
    /// <para>The same six columns as the table form, so a client can consume either without
    /// branching. <c>Null</c>, <c>Key</c>, <c>Default</c> and <c>Extra</c> are blank because a view
    /// column has none of them: nullability, keys and defaults belong to the base table, and
    /// reporting the base table's would describe a constraint that does not apply to reads through
    /// the view.</para>
    /// </remarks>
    internal async IAsyncEnumerable<QueryResultRow> ShowViewColumns(ViewSchema view)
    {
        await Task.CompletedTask;

        foreach (ViewColumnSchema column in view.Definition?.Columns ?? [])
        {
            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "Field", new ColumnValue(ColumnType.String, column.Name) },
                { "Type", new ColumnValue(ColumnType.String, column.Type.ToString().ToLowerInvariant()) },
                { "Null", new ColumnValue(ColumnType.String, "") },
                { "Key", new ColumnValue(ColumnType.String, "") },
                { "Default", new ColumnValue(ColumnType.String, "") },
                { "Extra", new ColumnValue(ColumnType.String, "") },
            });
        }
    }

    /// <summary>
    /// <c>SHOW COLUMNS FROM &lt;table&gt;</c>: one row per readable column, in the MySQL shape
    /// Field/Type/Null/Key/Default/Extra. The shape is a wire contract and does not change.
    ///
    /// <para>A column that draws from a sequence is reported the way MySQL reports an
    /// auto-increment column. A <c>DEFAULT(nextval('s'))</c> column shows <c>nextval('s')</c> in
    /// <c>Default</c>, naming the sequence by its current name. An identity column (<c>serial</c>,
    /// <c>GENERATED … AS IDENTITY</c>) shows its <c>GENERATED … AS IDENTITY</c> clause in
    /// <c>Extra</c> and keeps <c>Default</c> at <c>NULL</c>: its sequence is owned by the column and
    /// cannot be named in a default, so showing it there would invite a <c>DEFAULT</c> that is
    /// refused.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowColumns(DatabaseDescriptor database, TableDescriptor table)
    {
        await Task.CompletedTask;

        foreach (TableColumnSchema column in table.Schema.Columns!)
        {
            if (!SchemaElementStateRules.IsReadable(column))
                continue;

            SequenceDefaultKind sequenceKind = ResolveSequenceDefault(database, table, column, out string? sequenceName);

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "Field", new ColumnValue(ColumnType.String, column.Name) },
                { "Type", new ColumnValue(ColumnType.String, GetSQLType(column)) },
                { "Null", new ColumnValue(ColumnType.String, column.NotNull ? "NO" : "YES") },
                { "Key", new ColumnValue(ColumnType.String, IsPrimary(column.Name, table.Indexes) ? "PRI" : "") },
                { "Default", sequenceKind == SequenceDefaultKind.NextVal
                    ? new ColumnValue(ColumnType.String, RenderNextValCall(sequenceName!))
                    : GetDefaultValue(table, column) },
                { "Extra", new ColumnValue(ColumnType.String, RenderIdentityClause(sequenceKind)) },
            });
        }
    }

    /// <summary>How a column's value is drawn from a sequence, as far as rendering is concerned.</summary>
    private enum SequenceDefaultKind
    {
        /// <summary>The column draws from no sequence, or from one that no longer exists.</summary>
        None,

        /// <summary><c>DEFAULT(nextval('…'))</c> on a free-standing sequence.</summary>
        NextVal,

        /// <summary><c>GENERATED BY DEFAULT AS IDENTITY</c>, which is also what <c>serial</c> declares.</summary>
        IdentityByDefault,

        /// <summary><c>GENERATED ALWAYS AS IDENTITY</c>.</summary>
        IdentityAlways,
    }

    /// <summary>
    /// Classifies a column's sequence-backed default and resolves the sequence's current name.
    ///
    /// <para>The column stores the sequence's immutable id, never its name, so a renamed sequence
    /// still resolves; the name is looked up here, at render time. An identity column is told apart
    /// from a plain <c>DEFAULT(nextval(…))</c> by ownership: CREATE TABLE and ADD COLUMN give an
    /// identity column a sequence owned by its relation, and refuse a <c>nextval</c> default on any
    /// owned sequence, so a column whose sequence this relation owns is that sequence's identity
    /// column. <see cref="TableColumnSchema.IdentityAlways"/> then picks the spelling.</para>
    ///
    /// <para>A sequence id that resolves to nothing renders as no default at all. Nothing should
    /// leave a column in that state, and failing the whole SHOW for it would hide every other
    /// column of the table.</para>
    /// </summary>
    private static SequenceDefaultKind ResolveSequenceDefault(
        DatabaseDescriptor database, TableDescriptor table, TableColumnSchema column, out string? sequenceName)
    {
        sequenceName = null;

        if (column.DefaultSequenceId is not { Length: > 0 } sequenceId)
            return SequenceDefaultKind.None;

        SequenceSchema? sequence = database.Schema.FindSequenceById(sequenceId);
        if (sequence?.Name is not { Length: > 0 } name)
            return SequenceDefaultKind.None;

        sequenceName = name;

        if (column.IdentityAlways)
            return SequenceDefaultKind.IdentityAlways;

        return string.Equals(sequence.OwnedByTableId, table.Id, StringComparison.Ordinal)
            ? SequenceDefaultKind.IdentityByDefault
            : SequenceDefaultKind.NextVal;
    }

    /// <summary>
    /// <c>nextval('&lt;name&gt;')</c> with the name rendered as a re-parseable string literal, so a
    /// name holding a quote or a control character reads back as the same name.
    /// </summary>
    private static string RenderNextValCall(string sequenceName) => "nextval(" + RenderStringLiteral(sequenceName) + ")";

    /// <summary>The <c>GENERATED … AS IDENTITY</c> clause for an identity column, or an empty string.</summary>
    private static string RenderIdentityClause(SequenceDefaultKind kind) => kind switch
    {
        SequenceDefaultKind.IdentityAlways => "GENERATED ALWAYS AS IDENTITY",
        SequenceDefaultKind.IdentityByDefault => "GENERATED BY DEFAULT AS IDENTITY",
        _ => "",
    };

    private static bool IsPrimary(string name, Dictionary<string, TableIndexSchema> indexes)
    {
        foreach (KeyValuePair<string, TableIndexSchema> kv in indexes)
        {
            if (kv.Key == CamusDBConstants.PrimaryKeyInternalName && kv.Value.Columns.Contains(name))
                return true;
        }
        return false;
    }

    /// <summary>
    /// The <c>Default</c> cell of <c>SHOW COLUMNS</c>. A scalar shows its value as text. An array shows
    /// its <c>ARRAY[…]</c> literal, the form <c>SHOW CREATE TABLE</c> prints, because the elements of a
    /// bare list of values would not tell a string from a number.
    /// </summary>
    private static ColumnValue GetDefaultValue(TableDescriptor table, TableColumnSchema column)
    {
        if (column.DefaultFunction is not null)
            return new ColumnValue(ColumnType.String, column.DefaultFunction + "()");

        if (column.DefaultValue is null)
            return new ColumnValue(ColumnType.String, "NULL");

        return column.DefaultValue.Type switch
        {
            ColumnType.Null => new ColumnValue(ColumnType.String, "NULL"),
            ColumnType.Id => new ColumnValue(ColumnType.String, column.DefaultValue.StrValue!),
            ColumnType.String => new ColumnValue(ColumnType.String, column.DefaultValue.StrValue!),
            ColumnType.Bool => new ColumnValue(ColumnType.String, column.DefaultValue.BoolValue.ToString()),
            ColumnType.Integer64 => new ColumnValue(ColumnType.String, column.DefaultValue.LongValue.ToString(CultureInfo.InvariantCulture)),
            ColumnType.Float64 => new ColumnValue(ColumnType.String, column.DefaultValue.FloatValue.ToString(CultureInfo.InvariantCulture)),
            ColumnType.Float32 => new ColumnValue(ColumnType.String, ((float)column.DefaultValue.FloatValue).ToString(CultureInfo.InvariantCulture)),
            // Date/DateTime render as their ISO-8601 form (yyyy-MM-dd / round-trip "o").
            ColumnType.Date or ColumnType.DateTime => new ColumnValue(ColumnType.String, column.DefaultValue.IsoValue!),
            // Bytes render as an X'…' hex-string literal, matching the SQL bytes-literal syntax.
            // (A bare 0x… form would read back as an integer literal, not bytes.)
            ColumnType.Bytes => new ColumnValue(ColumnType.String, SqlStringLiteral.QuoteBytes(column.DefaultValue.BytesValue ?? [])),
            ColumnType.Uuid => new ColumnValue(ColumnType.String, column.DefaultValue.UuidValue!),
            ColumnType.Numeric => new ColumnValue(ColumnType.String, column.DefaultValue.NumericValue!),
            ColumnType.Jsonb => new ColumnValue(ColumnType.String, column.DefaultValue.JsonValue!),
            ColumnType.Array => new ColumnValue(ColumnType.String,
                RenderDefaultLiteral(column.DefaultValue) ?? throw UnrenderableDefault(table, column)),
            _ => throw UnrenderableDefault(table, column),
        };
    }

    /// <summary>
    /// The error for a stored default that has no SQL form. A table created before
    /// <c>ValidatorBase.ValidateColumnDefault</c> compared the type of a default with the column type
    /// can hold one, such as an interval default on a string column. The statement the user sent is
    /// valid, so the code is an internal one, and the message names the column to look at.
    /// </summary>
    private static CamusDBException UnrenderableDefault(TableDescriptor table, TableColumnSchema column) =>
        new(CamusDBErrorCodes.InvalidInternalOperation,
            $"Cannot render the DEFAULT of column '{column.Name}' in table '{table.Name}': " +
            $"a stored value of type {column.DefaultValue?.Type} has no SQL literal form");


    /// <summary>
    /// Renders an index's key columns with their sort direction, for the inline <c>KEY</c> clause of
    /// <c>SHOW CREATE TABLE</c>.
    ///
    /// <para><c>ASC</c> is omitted and <c>DESC</c> is written, which is what <c>CREATE INDEX</c>
    /// accepts and what an ascending index rendered before mixed-direction indexes existed. Omitting
    /// the default keeps the output of every all-ascending table byte-identical to what it was, so a
    /// caller diffing DDL across versions sees a change only where one really exists.</para>
    /// </summary>
    private static string RenderIndexColumns(TableIndexSchema index, string separator, bool backquote)
    {
        StringBuilder sb = new();

        for (int i = 0; i < index.Columns.Length; i++)
        {
            if (i > 0)
                sb.Append(separator);

            // An expression key part prints in parentheses, as CREATE INDEX takes it; its text names
            // the columns by their current names, so a rename shows up here.
            if (index.ExpressionAt(i) is { } expression)
                sb.Append('(').Append(expression.Sql).Append(')');
            else if (backquote)
                sb.Append('`').Append(index.Columns[i]).Append('`');
            else
                sb.Append(index.Columns[i]);

            if (index.DirectionAt(i) == OrderType.Descending)
                sb.Append(" DESC");
        }

        return sb.ToString();
    }

    /// <summary>
    /// The per-column sort directions of an index as a comma-separated list positionally aligned with
    /// the <c>Columns</c> field of <c>SHOW INDEXES</c>. Every position is written, including
    /// <c>ASC</c>, so a consumer can zip the two lists without having to know the default.
    /// </summary>
    private static string RenderIndexDirections(TableIndexSchema index)
    {
        StringBuilder sb = new();

        for (int i = 0; i < index.Columns.Length; i++)
        {
            if (i > 0)
                sb.Append(',');

            sb.Append(index.DirectionAt(i) == OrderType.Descending ? "DESC" : "ASC");
        }

        return sb.ToString();
    }

    private static string[] DisplayColumns(TableIndexSchema index)
    {
        if (!index.HasExpressions)
            return index.Columns;

        string[] names = new string[index.Columns.Length];
        for (int i = 0; i < names.Length; i++)
            names[i] = IndexKeyRows.DisplayName(index, i);

        return names;
    }

    internal async IAsyncEnumerable<QueryResultRow> ShowIndexes(TableDescriptor table)
    {
        await Task.CompletedTask;

        foreach (KeyValuePair<string, TableIndexSchema> index in table.AllIndexes)
        {
            if (!SchemaElementStateRules.IsReadableIndex(table.Schema, index.Value))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "Table", new ColumnValue(ColumnType.String, table.Name) },
                { "Non_unique", new ColumnValue(ColumnType.String, index.Value.Type == IndexType.Unique ? "0" : "1") },
                { "Key_name", new ColumnValue(ColumnType.String, index.Key) },
                // An expression position is written as (expr), which may hold commas: a consumer that
                // rebuilds an expression index reads Key instead.
                { "Columns", new ColumnValue(ColumnType.String, string.Join(",", DisplayColumns(index.Value))) },
                { "Include", new ColumnValue(ColumnType.String, string.Join(",", index.Value.IncludeColumns)) },
                { "Index_type", new ColumnValue(ColumnType.String, index.Value.Type == IndexType.Inverted ? "GIN" : "ORDERED") },
                // Directions is a parallel list to Columns, not part of it: a consumer splits Columns
                // on ',' and treats each element as an identifier, so folding "a DESC" into that field
                // would hand it a name it cannot quote.
                { "Directions", new ColumnValue(ColumnType.String, RenderIndexDirections(index.Value)) },
                // NULL for an index with no comment, "" for COMMENT ... IS '': the two are different
                // states, and a tool that rebuilds indexes from this listing can keep an empty one
                // only if it can tell them apart. The primary key never carries a comment.
                { "Comment", index.Value.Comment is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, index.Value.Comment) },
                { "Key", new ColumnValue(ColumnType.String, RenderIndexColumns(index.Value, ", ", backquote: true)) }
            });
        }
    }

    /// <summary>
    /// Renders <c>SHOW STATISTICS FOR &lt;table&gt;</c> from a snapshot the caller already took.
    ///
    /// <para>The snapshot is passed in rather than fetched here so this class keeps its narrow
    /// dependencies (catalogs and options) and the statistics read stays where it can be awaited
    /// before the first row is yielded — a failure surfaces as a statement error rather than
    /// mid-stream.</para>
    ///
    /// <para>The <c>table</c> row is emitted even when <paramref name="view"/> is null. A table that
    /// has never been written to or analyzed genuinely has no statistics, and an all-NULL row says
    /// so; returning no rows at all would be indistinguishable from a filter that matched nothing.</para>
    ///
    /// <para>Schema elements still being built (a column or index not yet public) are skipped, for
    /// the same reason <see cref="ShowColumns"/> and <see cref="ShowIndexes"/> skip them: an element
    /// no query can use yet must not become visible through a side channel.</para>
    ///
    /// <para><c>last_analyzed</c> renders the physical component of the recorded HLC as UTC
    /// ISO-8601, not the raw <c>HLC(n:l:c)</c> form. The value answers "how old are these
    /// statistics?", which a reader judges against wall-clock time; the logical component carries
    /// no meaning for that question. It is a display-only rendering — nothing consumes it as a
    /// timestamp the way <c>fork_timestamp</c> is consumed, which is why that column stays HLC.</para>
    ///
    /// <para><c>min_value</c> and <c>max_value</c> are values stored in the table. With
    /// <paramref name="showBounds"/> false they are NULL: the caller opened the table on <c>MONITOR</c>
    /// alone and may not read its rows. The counts stay, as for a reader of the row count of a
    /// table.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowStatistics(TableDescriptor table, TableStatisticsView? view, bool showBounds = true)
    {
        await Task.CompletedTask;

        ColumnValue tableName = new(ColumnType.String, table.Name);
        ColumnValue lastAnalyzed = view is null || view.LastAnalyzedAt.IsNull()
            ? ColumnValue.Null
            : new ColumnValue(ColumnType.String, IsoFromUnixMs(view.LastAnalyzedAt.L));
        ColumnValue staleMutations = view is null
            ? ColumnValue.Null
            : new ColumnValue(ColumnType.Integer64, view.MutationsSinceAnalyze);

        yield return StatisticsRow(
            tableName, "table", ColumnValue.Null,
            estimatedRows: OptionalCount(view?.RowCount),
            distinctCount: ColumnValue.Null,
            minValue: ColumnValue.Null,
            maxValue: ColumnValue.Null,
            histogramBuckets: ColumnValue.Null,
            lastAnalyzed, staleMutations);

        if (view is null)
            yield break;

        foreach (TableColumnSchema column in table.Schema.Columns!)
        {
            if (!SchemaElementStateRules.IsReadable(column))
                continue;

            bool hasMinMax = view.ColumnStats.TryGetValue(column.Name, out ColumnMinMax? minMax);
            bool hasNdv = view.ColumnNdv.TryGetValue(column.Name, out long ndv);
            bool hasHistogram = view.Histograms.TryGetValue(column.Name, out ColumnHistogram? histogram);

            // A column nothing has been observed for produces no row: an all-NULL row per column
            // would bury the columns that do carry estimates.
            if (!hasMinMax && !hasNdv && !hasHistogram)
                continue;

            yield return StatisticsRow(
                tableName, "column", new ColumnValue(ColumnType.String, column.Name),
                estimatedRows: ColumnValue.Null,
                distinctCount: hasNdv ? new ColumnValue(ColumnType.Integer64, ndv) : ColumnValue.Null,
                minValue: showBounds ? RenderBound(minMax?.Min) : ColumnValue.Null,
                maxValue: showBounds ? RenderBound(minMax?.Max) : ColumnValue.Null,
                histogramBuckets: hasHistogram
                    ? new ColumnValue(ColumnType.Integer64, histogram!.Buckets.Count)
                    : ColumnValue.Null,
                lastAnalyzed, staleMutations);
        }

        foreach (string signature in view.KeyNdv.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            yield return StatisticsRow(
                tableName, "key", new ColumnValue(ColumnType.String, signature),
                estimatedRows: ColumnValue.Null,
                distinctCount: new ColumnValue(ColumnType.Integer64, view.KeyNdv[signature]),
                minValue: ColumnValue.Null,
                maxValue: ColumnValue.Null,
                histogramBuckets: ColumnValue.Null,
                lastAnalyzed, staleMutations);
        }

        foreach (KeyValuePair<string, TableIndexSchema> index in table.Indexes.OrderBy(static i => i.Key, StringComparer.Ordinal))
        {
            if (!SchemaElementStateRules.IsReadableIndex(table.Schema, index.Value))
                continue;

            yield return StatisticsRow(
                tableName, "index", new ColumnValue(ColumnType.String, index.Key),
                estimatedRows: view.IndexEntryCounts.TryGetValue(index.Key, out long entries)
                    ? OptionalCount(entries)
                    : ColumnValue.Null,
                distinctCount: ColumnValue.Null,
                minValue: ColumnValue.Null,
                maxValue: ColumnValue.Null,
                histogramBuckets: ColumnValue.Null,
                lastAnalyzed, staleMutations);
        }
    }

    private static QueryResultRow StatisticsRow(
        ColumnValue table,
        string kind,
        ColumnValue target,
        ColumnValue estimatedRows,
        ColumnValue distinctCount,
        ColumnValue minValue,
        ColumnValue maxValue,
        ColumnValue histogramBuckets,
        ColumnValue lastAnalyzed,
        ColumnValue staleMutations)
        => new(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "table", table },
            { "kind", new ColumnValue(ColumnType.String, kind) },
            { "target", target },
            { "estimated_rows", estimatedRows },
            { "distinct_count", distinctCount },
            { "min_value", minValue },
            { "max_value", maxValue },
            { "histogram_buckets", histogramBuckets },
            { "last_analyzed", lastAnalyzed },
            { "stale_mutations", staleMutations },
        });

    /// <summary>A negative or absent count means "never recorded", which renders as NULL, not as a number.</summary>
    private static ColumnValue OptionalCount(long? count)
        => count is null || count < 0 ? ColumnValue.Null : new ColumnValue(ColumnType.Integer64, count.Value);

    /// <summary>
    /// Renders a statistics bound as the SQL literal that would have produced it, reusing
    /// <see cref="ColumnValue"/>'s own formatters for dates and UUIDs so this never drifts from how
    /// the same value prints elsewhere.
    ///
    /// <para>Types with no ordering (<c>Bool</c>) and types whose payload a bound does not carry
    /// (<c>Bytes</c>, arrays) render as NULL: min/max is only tracked for ordered scalars, so a
    /// bound of those types holds no value to show.</para>
    /// </summary>
    private static ColumnValue RenderBound(ScalarBound? bound)
    {
        if (bound is null)
            return ColumnValue.Null;

        return bound.Type switch
        {
            ColumnType.Integer64 => new ColumnValue(ColumnType.String, bound.LongValue.ToString(CultureInfo.InvariantCulture)),
            ColumnType.Float64 => new ColumnValue(ColumnType.String, bound.FloatValue.ToString(CultureInfo.InvariantCulture)),
            ColumnType.Float32 => new ColumnValue(ColumnType.String, ((float)bound.FloatValue).ToString(CultureInfo.InvariantCulture)),
            ColumnType.String or ColumnType.Id => bound.StrValue is null
                ? ColumnValue.Null
                : new ColumnValue(ColumnType.String, bound.StrValue),
            ColumnType.Date or ColumnType.DateTime => new ColumnValue(
                ColumnType.String, new ColumnValue(bound.Type, bound.LongValue).IsoValue!),
            ColumnType.Uuid => new ColumnValue(
                ColumnType.String, new ColumnValue(ColumnType.Uuid, bound.UuidHigh, bound.LongValue).UuidValue!),
            ColumnType.Numeric => new ColumnValue(
                ColumnType.String, new ColumnValue(ColumnType.Numeric, bound.UuidHigh, bound.LongValue).NumericValue!),
            _ => ColumnValue.Null,
        };
    }

    /// <summary>
    /// Renders the table's <c>CREATE TABLE</c> DDL.
    ///
    /// <para><paramref name="includeSecondaryIndexes"/> is false for
    /// <c>SHOW CREATE TABLE … WITHOUT INDEXES</c>. The primary key is rendered either way: it is part
    /// of the table definition and cannot be created by a later <c>CREATE INDEX</c>. A caller asking
    /// for the index-free form is taking responsibility for creating the secondary indexes itself —
    /// a dump that wants the rows loaded before the indexes are built is the case this exists for —
    /// so the DDL it gets back no longer round-trips the table on its own.</para>
    ///
    /// <para>Foreign keys render in both forms. A deferred load must still get its constraints: a
    /// dump that left them out would recreate the table without them and report no error. An index
    /// that a constraint owns is never rendered, because the constraint creates it again. See
    /// <see cref="RenderForeignKey"/>.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowCreateTable(DatabaseDescriptor database, TableDescriptor table, bool includeSecondaryIndexes = true)
    {
        await Task.CompletedTask;

        StringBuilder createTableSql = new();

        createTableSql.Append("CREATE TABLE `" + table.Name + "` (");

        var columns = table.Schema.Columns!;

        int i = 0;
        foreach (TableColumnSchema column in columns)
        {
            if (!SchemaElementStateRules.IsReadable(column))
                continue;

            createTableSql.Append(' ');
            createTableSql.Append('`');
            createTableSql.Append(column.Name);
            createTableSql.Append('`');
            createTableSql.Append(' ');
            createTableSql.Append(GetSQLType(column));
            createTableSql.Append(' ');
            createTableSql.Append(GetSQLConstraint(column));
            createTableSql.Append(GetSQLDefault(database, table, column));
            createTableSql.Append(GetSQLStorage(column));
            createTableSql.Append(GetSQLComment(column.Comment));
            createTableSql.Append(',');
            i++;
        }

        foreach (KeyValuePair<string, TableIndexSchema> kv in table.AllIndexes)
        {
            if (!SchemaElementStateRules.IsReadableIndex(table.Schema, kv.Value))
                continue;

            if (!includeSecondaryIndexes && kv.Key != CamusDBConstants.PrimaryKeyInternalName)
                continue;

            // The constraint that owns the index renders below and builds the index again.
            if (kv.Value.OwnerConstraintId is not null)
                continue;

            string cols = RenderIndexColumns(kv.Value, ", ", backquote: true);

            // Covering indexes render their stored/payload columns as a trailing INCLUDE (...) clause,
            // matching the CREATE INDEX syntax so SHOW CREATE TABLE round-trips through re-parse.
            string include = kv.Value.IncludeColumns.Length > 0
                ? " INCLUDE (" + string.Join(", ", kv.Value.IncludeColumns.Select(c => "`" + c + "`")) + ")"
                : "";

            // The PRIMARY KEY line has no inline COMMENT form to round-trip through, which is why
            // COMMENT ON INDEX rejects the primary index outright.
            string indexComment = GetSQLComment(kv.Value.Comment);

            if (kv.Key == CamusDBConstants.PrimaryKeyInternalName)
                createTableSql.Append(" PRIMARY KEY (" + cols + "),");
            else if (kv.Value.Type == IndexType.Unique)
                createTableSql.Append(" UNIQUE KEY `" + kv.Key + "` (" + cols + ")" + include + indexComment + ",");
            else if (kv.Value.Type == IndexType.Inverted)
                createTableSql.Append(" INVERTED INDEX `" + kv.Key + "` (" + cols + ")" + indexComment + ",");
            else
                createTableSql.Append(" KEY `" + kv.Key + "` (" + cols + ")" + include + indexComment + ",");
        }

        if (table.Schema.CheckConstraints is { Count: > 0 } checks)
        {
            foreach (CheckConstraintSchema cc in checks)
                createTableSql.Append($" CONSTRAINT `{cc.Name}` CHECK ({cc.Expression}),");
        }

        if (table.Schema.ForeignKeys is { Count: > 0 } foreignKeys)
        {
            ForeignKeyPlan[] plans = database.Schema.ForeignKeysOf(table.Schema).ChildPlansOf(table.Id!);

            foreach (ForeignKeySchema foreignKey in foreignKeys)
            {
                if (RenderForeignKey(database.Schema, plans, foreignKey) is { } clause)
                    createTableSql.Append(' ').Append(clause).Append(',');
            }
        }

        // Remove trailing comma and close
        if (createTableSql[^1] == ',')
            createTableSql.Length--;

        createTableSql.Append(')');
        createTableSql.Append(GetSQLComment(table.Schema.Comment));
        createTableSql.Append(GetSQLSettings(table.Schema.Settings));
        createTableSql.Append(';');

        yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "Table", new ColumnValue(ColumnType.String, table.Name) },
            { "Create Table", new ColumnValue(ColumnType.String, createTableSql.ToString()) }
        });
    }

    /// <summary>
    /// Renders one foreign key as a table constraint clause, or returns null when it must not be
    /// rendered.
    ///
    /// <para>The constraint stores ids only. Every name comes from the published foreign-key graph,
    /// which is rebuilt on each schema change, so the clause shows the current names after a rename
    /// of the parent table or of a column. A constraint that is not Public is not part of the table
    /// yet, and one whose ids do not resolve is not enforced; neither renders. <c>ON DELETE</c> and
    /// <c>ON UPDATE</c> are written only when the action is not the default, <c>NO ACTION</c>.</para>
    /// </summary>
    private static string? RenderForeignKey(Schema schema, ForeignKeyPlan[] plans, ForeignKeySchema foreignKey)
    {
        if (foreignKey.State != SchemaElementState.Public)
            return null;

        ForeignKeyPlan? plan = null;
        foreach (ForeignKeyPlan candidate in plans)
        {
            if (string.Equals(candidate.Constraint.Id, foreignKey.Id, StringComparison.Ordinal))
            {
                plan = candidate;
                break;
            }
        }

        if (plan is null || !plan.IsResolved || !schema.TryGetRelationNameById(foreignKey.ReferencedTableId, out string? parentName))
            return null;

        StringBuilder sb = new();

        sb.Append("CONSTRAINT `").Append(foreignKey.Name).Append("` FOREIGN KEY (");
        AppendQuotedList(sb, plan.ChildColumnNames);
        sb.Append(") REFERENCES `").Append(parentName).Append("` (");
        AppendQuotedList(sb, plan.ParentColumnNames);
        sb.Append(')');

        if (foreignKey.OnDelete != ForeignKeyAction.NoAction)
            sb.Append(" ON DELETE ").Append(RenderForeignKeyAction(foreignKey.OnDelete));

        if (foreignKey.OnUpdate != ForeignKeyAction.NoAction)
            sb.Append(" ON UPDATE ").Append(RenderForeignKeyAction(foreignKey.OnUpdate));

        return sb.ToString();
    }

    private static void AppendQuotedList(StringBuilder sb, string[] names)
    {
        for (int i = 0; i < names.Length; i++)
        {
            if (i > 0)
                sb.Append(", ");

            sb.Append('`').Append(names[i]).Append('`');
        }
    }

    private static string RenderForeignKeyAction(ForeignKeyAction action) => action switch
    {
        ForeignKeyAction.Restrict => "RESTRICT",
        ForeignKeyAction.Cascade => "CASCADE",
        ForeignKeyAction.SetNull => "SET NULL",
        ForeignKeyAction.SetDefault => "SET DEFAULT",
        _ => "NO ACTION",
    };

    /// <summary>
    /// One row describing the current database. <paramref name="comment"/> comes from the registry
    /// entry (the descriptor does not carry it). Unlike <see cref="ShowCreateTable"/>, this surface
    /// cannot distinguish an unset comment from an empty one — both render as an empty string,
    /// because the row shape is fixed and every column is a plain String value.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowDatabase(DatabaseDescriptor database, string? comment = null)
    {
        await Task.CompletedTask;

        yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "database", new ColumnValue(ColumnType.String, database.Name) },
            { "comment", new ColumnValue(ColumnType.String, comment ?? "") }
        });
    }

    /// <summary>
    /// Returns one row per stored grant for <paramref name="user"/>: the display object
    /// (<c>*.*</c> / <c>db.*</c> / <c>db.table</c>) and the comma-joined privilege names. These are the
    /// grants as stored, not the effective (broader-scope-expanded) set. A user with no grants yields
    /// no rows. A grant that <paramref name="isDroppedRoutine"/> selects shows <see cref="DroppedRoutinePrivileges"/>.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowGrants(string user, IReadOnlyList<GrantRecord> grants, Func<GrantRecord, bool>? isDroppedRoutine = null)
    {
        await Task.CompletedTask;

        foreach (GrantRecord grant in grants)
        {
            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "user", new ColumnValue(ColumnType.String, user) },
                { "object", new ColumnValue(ColumnType.String, grant.Scope.DisplayObject()) },
                { "privileges", new ColumnValue(ColumnType.String, PrivilegesText(grant, isDroppedRoutine)) }
            });
        }
    }

    /// <summary>
    /// What <c>SHOW GRANTS</c> shows as the privileges of a grant of <c>EXECUTE</c> on a routine that was dropped,
    /// or dropped and created again. The grant gives nothing. <c>GRANT</c> does not accept this text, so a tool
    /// that copies the grants back cannot give the access to a new routine of the same name by mistake.
    /// <c>REVOKE EXECUTE ON ... FROM</c> the user removes it.
    /// </summary>
    internal const string DroppedRoutinePrivileges = "EXECUTE (routine dropped)";

    private static string PrivilegesText(GrantRecord grant, Func<GrantRecord, bool>? isDroppedRoutine) =>
        isDroppedRoutine is not null && isDroppedRoutine(grant) ? DroppedRoutinePrivileges : PrivilegeText.Format(grant.Privileges);

    /// <summary>
    /// Returns one row per routine of a database that every user may execute, for
    /// <c>SHOW GRANTS FOR PUBLIC</c>, in the columns of <see cref="ShowGrants"/>.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowPublicGrants(IReadOnlyList<PublicExecuteGrant> grants)
    {
        await Task.CompletedTask;

        foreach (PublicExecuteGrant grant in grants)
        {
            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "user", new ColumnValue(ColumnType.String, ExecutableRoutine.Public) },
                { "object", new ColumnValue(ColumnType.String, grant.Scope.DisplayObject()) },
                { "privileges", new ColumnValue(ColumnType.String, grant.FunctionsOnly ? "EXECUTE (functions only)" : "EXECUTE") }
            });
        }
    }

    /// <summary>
    /// Returns one row per account in <paramref name="snapshot"/>, optionally narrowed by a LIKE
    /// <paramref name="pattern"/> on the account name. Rows come out in the snapshot's own order, which
    /// is the normalized name ascending.
    ///
    /// <para>The snapshot is a parameter rather than something read here, so this class keeps no handle
    /// on the authentication catalog. It is also why the listing is unfiltered by caller: the statement
    /// is refused outright to anyone but a superuser, so there is no per-caller visibility to apply the
    /// way <see cref="ShowDatabases"/> does.</para>
    ///
    /// <para><c>id</c> is null on an account written before account ids existed. It is emitted as a
    /// real NULL rather than an empty string, so "no id recorded" stays distinguishable from an id that
    /// happens to be empty.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowUsers(AuthCatalogSnapshot snapshot, string? pattern = null)
    {
        await Task.CompletedTask;

        foreach (AuthCatalogEntry entry in snapshot.Entries)
        {
            if (pattern is not null && !LikeMatch(entry.User.Name, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "user",         new ColumnValue(ColumnType.String, entry.User.Name) },
                { "id",           entry.User.Id is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, entry.User.Id) },
                { "superuser",    new ColumnValue(ColumnType.Bool, entry.User.IsSuperuser) },
                { "has_password", new ColumnValue(ColumnType.Bool, entry.User.Credential is not null) },
                { "grants",       new ColumnValue(ColumnType.Integer64, entry.Grants.Count) },
                { "created_at",   new ColumnValue(ColumnType.String, IsoFromUtc(entry.User.CreatedAt)) },
            });
        }
    }

    /// <summary>
    /// Returns every stored grant of every account in <paramref name="snapshot"/>, in the same three
    /// columns <see cref="ShowGrants"/> emits, ordered by account name then by grant scope.
    ///
    /// <para>An account with no grants contributes no row. That is deliberate and is why
    /// <c>SHOW USERS</c> exists alongside this: an account's existence is that statement's subject, and
    /// a grant listing that invented a placeholder row for one would be lying about a grant.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowAllGrants(AuthCatalogSnapshot snapshot, Func<GrantRecord, bool>? isDroppedRoutine = null)
    {
        await Task.CompletedTask;

        foreach (AuthCatalogEntry entry in snapshot.Entries)
        {
            foreach (GrantRecord grant in entry.Grants)
            {
                yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
                {
                    { "user",       new ColumnValue(ColumnType.String, grant.User) },
                    { "object",     new ColumnValue(ColumnType.String, grant.Scope.DisplayObject()) },
                    { "privileges", new ColumnValue(ColumnType.String, PrivilegesText(grant, isDroppedRoutine)) }
                });
            }
        }
    }

    /// <summary>
    /// Returns one row per transitive descendant of <paramref name="target"/> found in
    /// <paramref name="allEntries"/>: depth 1 = direct children, 2 = grandchildren, etc.
    /// An entry is a descendant when <paramref name="target"/>'s id appears in its
    /// <see cref="DatabaseRegistryEntry.Ancestors"/> list. Rows are ordered depth-ascending then
    /// database-name ascending.
    ///
    /// <para>When <paramref name="principal"/> is non-null (authentication is on) a descendant is listed
    /// only if the caller holds a grant reaching into it, and the <c>parent</c> column is blanked when
    /// the parent database itself is not visible — a branch the caller may use must not disclose the
    /// name of one it may not. Depths stay relative to <paramref name="target"/> in the real tree, so a
    /// filtered-out intermediate branch leaves a gap in the depth sequence rather than renumbering the
    /// rows around it.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowBranches(
        IReadOnlyList<DatabaseRegistryEntry> allEntries,
        DatabaseRegistryEntry target,
        Principal? principal = null)
    {
        await Task.CompletedTask;

        // Build id→name map for resolving parent names.
        Dictionary<string, string> idToName = new(allEntries.Count, StringComparer.Ordinal);
        foreach (DatabaseRegistryEntry e in allEntries)
            idToName[e.Id] = e.Name;

        // Collect (depth, entry) for every entry that descends from target.
        List<(int depth, DatabaseRegistryEntry entry)> descendants = new();
        foreach (DatabaseRegistryEntry e in allEntries)
        {
            for (int i = 0; i < e.Ancestors.Count; i++)
            {
                if (e.Ancestors[i].DatabaseId == target.Id)
                {
                    descendants.Add((i + 1, e));
                    break;
                }
            }
        }

        descendants.Sort((a, b) =>
        {
            int d = a.depth.CompareTo(b.depth);
            return d != 0 ? d : string.Compare(a.entry.Name, b.entry.Name, StringComparison.Ordinal);
        });

        foreach ((int depth, DatabaseRegistryEntry e) in descendants)
        {
            if (principal is not null && !principal.CanSeeDatabase(e.Id))
                continue;

            string parentName = e.Ancestors.Count > 0 && idToName.TryGetValue(e.Ancestors[0].DatabaseId, out string? pn)
                && (principal is null || principal.CanSeeDatabase(e.Ancestors[0].DatabaseId))
                ? pn : "";
            string forkTs = e.Ancestors.Count > 0
                ? e.Ancestors[0].ForkTimestamp.ToString()
                : "";

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "database",       new ColumnValue(ColumnType.String, e.Name) },
                { "id",             new ColumnValue(ColumnType.String, e.Id) },
                { "depth",          new ColumnValue(ColumnType.Integer64, depth) },
                { "parent",         new ColumnValue(ColumnType.String, parentName) },
                { "fork_timestamp", new ColumnValue(ColumnType.String, forkTs) },
            });
        }
    }

    /// <summary>
    /// Returns one row per entry in <paramref name="target"/>'s
    /// <see cref="DatabaseRegistryEntry.Ancestors"/> list, ordered by depth ascending (nearest parent
    /// first). A root database (no ancestors) returns an empty result set. Ancestor names are
    /// resolved from the id-to-name map built from <paramref name="allEntries"/>.
    ///
    /// <para>When <paramref name="principal"/> is non-null (authentication is on) an ancestor is listed
    /// only if the caller holds a grant reaching into it. Both the name and the id are withheld for a
    /// filtered ancestor — the id is a usable handle (<c>CREATE DATABASE … RELINK TO</c>), so the row is
    /// dropped whole rather than blanked. Depth remains the true position in the chain, which is why a
    /// filtered ancestor shows up as a gap in the sequence.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowAncestors(
        DatabaseRegistryEntry target,
        IReadOnlyList<DatabaseRegistryEntry> allEntries,
        Principal? principal = null)
    {
        await Task.CompletedTask;

        Dictionary<string, string> idToName = new(allEntries.Count, StringComparer.Ordinal);
        foreach (DatabaseRegistryEntry e in allEntries)
            idToName[e.Id] = e.Name;

        for (int i = 0; i < target.Ancestors.Count; i++)
        {
            DatabaseBranchAncestor anc = target.Ancestors[i];

            if (principal is not null && !principal.CanSeeDatabase(anc.DatabaseId))
                continue;

            idToName.TryGetValue(anc.DatabaseId, out string? ancestorName);

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "database",       new ColumnValue(ColumnType.String, ancestorName ?? anc.DatabaseId) },
                { "id",             new ColumnValue(ColumnType.String, anc.DatabaseId) },
                { "depth",          new ColumnValue(ColumnType.Integer64, i + 1) },
                { "fork_timestamp", new ColumnValue(ColumnType.String, anc.ForkTimestamp.ToString()) },
            });
        }
    }

    /// <summary>
    /// Lists the registered databases, optionally narrowed by a LIKE <paramref name="pattern"/>.
    ///
    /// <para>When <paramref name="principal"/> is non-null (authentication is on) a database is listed
    /// only if the caller holds a grant reaching into it — global, on the database, or on any single
    /// table inside it (see <see cref="Principal.CanSeeDatabase"/>). A caller with no grants sees an
    /// empty list instead of an error, so the statement does not disclose the names of databases it
    /// filtered out. A null principal (authentication disabled) lists everything.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowDatabases(IReadOnlyList<DatabaseRegistryEntry> entries, string? pattern = null, Principal? principal = null)
    {
        await Task.CompletedTask;

        foreach (DatabaseRegistryEntry entry in entries)
        {
            if (pattern is not null && !LikeMatch(entry.Name, pattern))
                continue;

            if (principal is not null && !principal.CanSeeDatabase(entry.Id))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "Database", new ColumnValue(ColumnType.String, entry.Name) }
            });
        }
    }

    /// <summary>
    /// Rows of <c>SHOW DATABASE ALIASES</c>, sorted by database and alias. An alias is listed under the current name
    /// of its database, from <paramref name="entries"/>, and only when <paramref name="principal"/> can see that
    /// database: an alias names a database as much as its name does. An alias whose database is no longer
    /// registered resolves to nothing and is not listed.
    /// </summary>
    internal static async IAsyncEnumerable<QueryResultRow> ShowDatabaseAliases(
        IReadOnlyList<DatabaseAliasRecord> aliases, IReadOnlyList<DatabaseRegistryEntry> entries, Principal? principal)
    {
        await Task.CompletedTask;

        Dictionary<string, string> nameById = new(entries.Count, StringComparer.Ordinal);
        foreach (DatabaseRegistryEntry entry in entries)
            nameById[entry.Id] = entry.Name;

        List<(string Database, DatabaseAliasRecord Alias)> listed = new(aliases.Count);
        foreach (DatabaseAliasRecord alias in aliases)
        {
            if (!nameById.TryGetValue(alias.DatabaseId, out string? database))
                continue;

            if (principal is not null && !principal.CanSeeDatabase(alias.DatabaseId))
                continue;

            listed.Add((database, alias));
        }

        listed.Sort(static (a, b) =>
        {
            int byDatabase = string.Compare(a.Database, b.Database, StringComparison.OrdinalIgnoreCase);
            return byDatabase != 0 ? byDatabase : string.Compare(a.Alias.Alias, b.Alias.Alias, StringComparison.OrdinalIgnoreCase);
        });

        foreach ((string database, DatabaseAliasRecord alias) in listed)
        {
            Dictionary<string, ColumnValue> row = new(StringComparer.OrdinalIgnoreCase)
            {
                { "alias",      new ColumnValue(ColumnType.String, alias.Alias) },
                { "database",   new ColumnValue(ColumnType.String, database) },
                { "created_at", new ColumnValue(ColumnType.String, IsoFromUnixMs(alias.CreatedAt.L)) },
                { "deadline",   new ColumnValue(ColumnType.String, alias.Deadline.IsNull() ? "never" : IsoFromUnixMs(alias.Deadline.L)) },
            };

            yield return new QueryResultRow(default, row);
        }
    }

    /// <summary>
    /// Lists root databases that were dropped but retained as recoverable orphans. Backing data comes
    /// from the registry (scanned by the caller, since <see cref="SchemaQuerier"/> has no registry
    /// handle), mirroring <see cref="ShowDatabases"/>. Each row is the orphan's id (to feed
    /// <c>CREATE DATABASE ... RELINK TO</c>), its former name, drop time, and reclamation deadline.
    /// A non-null <paramref name="principal"/> sees only the orphans of databases it holds a grant on.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowOrphanDatabases(
        IReadOnlyList<OrphanDatabaseRecord> orphans, Principal? principal)
    {
        await Task.CompletedTask;

        foreach (OrphanDatabaseRecord orphan in orphans)
        {
            // Filtered by the same test SHOW DATABASES uses, applied to the dropped database's id. A
            // dropped database's name is as much a disclosure as a live one's, and an unfiltered list
            // would name every database ever dropped to any authenticated caller.
            if (principal is not null && !principal.CanSeeDatabase(orphan.Id))
                continue;

            yield return OrphanRow(orphan.Id, kind: "", orphan.FormerName, orphan.DroppedAt);
        }
    }

    /// <summary>
    /// Reports the embedded Kommander/Kahuna metrics observed by this process, optionally narrowed by a
    /// LIKE <paramref name="pattern"/> on the metric name.
    ///
    /// <para>Node-local by construction: the meters belong to this process, so the rows describe
    /// <paramref name="node"/> alone and are never gathered from peers. A null
    /// <paramref name="collector"/> — metric collection turned off by configuration — contributes no
    /// meter rows rather than raising, so a script polling a fleet gets the same shape from every node
    /// whether or not that node has collection enabled.</para>
    ///
    /// <para><paramref name="engineCounters"/> carries counters the engine maintains itself rather than
    /// through a meter — the row-level TTL sweep's totals, for instance. They are merged into the same
    /// ordering as the meter rows (by source, then metric, then tags) so the output stays sorted, and
    /// they follow the same all-or-nothing rule as everything else: with collection disabled the
    /// statement reports nothing at all, so a script polling a fleet sees one consistent shape rather
    /// than a partial result that looks like a node with no activity.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowEngineStats(
        EngineMetricsCollector? collector,
        string? pattern,
        string node,
        IReadOnlyList<EngineMetricRow>? engineCounters = null)
    {
        await Task.CompletedTask;

        if (collector is null)
            yield break;

        ColumnValue nodeValue = new(ColumnType.String, node);

        List<EngineMetricRow> rows = [.. collector.Snapshot()];

        if (engineCounters is { Count: > 0 })
        {
            rows.AddRange(engineCounters);
            rows.Sort(static (a, b) =>
            {
                int cmp = string.CompareOrdinal(a.Source, b.Source);
                if (cmp != 0)
                    return cmp;

                cmp = string.CompareOrdinal(a.Metric, b.Metric);
                return cmp != 0 ? cmp : string.CompareOrdinal(a.Tags, b.Tags);
            });
        }

        foreach (EngineMetricRow metric in rows)
        {
            if (pattern is not null && !LikeMatch(metric.Metric, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "node",   nodeValue },
                { "source", new ColumnValue(ColumnType.String, metric.Source) },
                { "metric", new ColumnValue(ColumnType.String, metric.Metric) },
                { "tags",   new ColumnValue(ColumnType.String, metric.Tags) },
                { "kind",   new ColumnValue(ColumnType.String, metric.Kind.ToString().ToLowerInvariant()) },
                { "count",  new ColumnValue(ColumnType.Integer64, metric.Count) },
                { "total",  Float(metric.Total) },
                { "min",    Float(metric.Min) },
                { "max",    Float(metric.Max) },
                { "last",   Float(metric.Last) },
            });
        }
    }

    /// <summary>
    /// Reports the statements this node recorded in its slow query log, newest first, optionally
    /// narrowed by a LIKE <paramref name="pattern"/> on the recorded SQL text.
    ///
    /// <para>Newest first without an ORDER BY, because that is the question the statement is asked:
    /// an operator runs it to see what just happened. <c>seq</c> is there for the follow-up question
    /// — a gap between two readings counts the entries the ring overwrote in between, which is the
    /// only signal that the log is too small for the threshold in force.</para>
    ///
    /// <para>A null <paramref name="log"/> — the log never enabled on this engine — contributes no rows
    /// rather than raising, matching <see cref="ShowEngineStats"/>: a script polling a fleet gets the
    /// same shape from every node whether or not that node has the log on.</para>
    ///
    /// <para>Node-local. The entries describe the statements this process served and are never
    /// gathered from peers, so a cluster is inspected one node at a time — which is the point, since
    /// an operator running this is usually asking why <em>this</em> node is slow.</para>
    ///
    /// <para>The text of the statement of another user is masked for a <paramref name="viewer"/> that may
    /// not read it (<see cref="ActivityViewer.TextFor"/>), and the LIKE pattern matches the masked text,
    /// so the pattern cannot test for a value that the mask hides.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowSlowQueries(SlowQueryLog? log, string? pattern, ActivityViewer viewer)
    {
        await Task.CompletedTask;

        if (log is null)
            yield break;

        foreach (SlowQueryEntry entry in log.Snapshot())
        {
            // The entry keeps the user name and no user id, so ownership is decided by name.
            string sql = viewer.TextFor(entry.Sql, entry.User, ownerId: null);

            if (pattern is not null && !LikeMatch(sql, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "seq",           new ColumnValue(ColumnType.Integer64, entry.Sequence) },
                // ISO-8601 with a UTC marker, so the value stays unambiguous when it is copied out of
                // a terminal into an incident timeline written in another zone.
                { "started_at",    new ColumnValue(ColumnType.String, entry.StartedAt.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture)) },
                { "duration_ms",   new ColumnValue(ColumnType.Float64, entry.DurationMs) },
                { "database",      new ColumnValue(ColumnType.String, entry.Database) },
                { "user",          entry.User is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, entry.User) },
                { "kind",          new ColumnValue(ColumnType.String, entry.Kind) },
                { "rows_returned", new ColumnValue(ColumnType.Integer64, entry.RowsReturned) },
                { "rows_read",     new ColumnValue(ColumnType.Integer64, entry.RowsRead) },
                { "full_scan",     ColumnValue.FromBool(entry.FullScan) },
                { "spilled",       ColumnValue.FromBool(entry.Spilled) },
                { "outcome",       new ColumnValue(ColumnType.String, entry.Outcome.ToString().ToLowerInvariant()) },
                { "error_code",    entry.ErrorCode is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, entry.ErrorCode) },
                { "truncated",     ColumnValue.FromBool(entry.SqlTruncated) },
                { "sql",           new ColumnValue(ColumnType.String, sql) },
            });
        }
    }

    /// <summary>
    /// Renders <c>SHOW STATEMENT STATS</c>: one row per statement shape this node has recorded, sorted
    /// by the coefficient of variation, highest first, so a statement whose duration has two regimes
    /// — a plan that flips, a cache that is sometimes cold — is at the top.
    ///
    /// <para>The additive columns are running totals since the shape was first seen. A reader takes two
    /// readings and subtracts them; <c>sum_sq_ms</c> is there so the variance of that window can be
    /// derived too. The mean, the standard deviation and <c>cv</c> are derived from the totals at read
    /// time and describe the whole life of the shape.</para>
    ///
    /// <para>A null <paramref name="stats"/> — the feature never enabled on this engine — contributes no
    /// rows, matching <see cref="ShowSlowQueries"/>, so a script polling a fleet gets one shape from
    /// every node.</para>
    ///
    /// <para>The sample text keeps the literals of whoever ran the shape first, and no owner is kept for
    /// it. A <paramref name="viewer"/> that does not see every row as written (a holder of
    /// <c>MONITOR</c> who is not a superuser) gets each sample masked, and the LIKE pattern matches the
    /// masked text.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowStatementStats(StatementStatsTable? stats, string node, string? pattern, ActivityViewer viewer)
    {
        await Task.CompletedTask;

        if (stats is null)
            yield break;

        List<StatementStatsSnapshot> rows = stats.Snapshot();
        rows.Sort(static (a, b) =>
        {
            int byCv = b.Cv.CompareTo(a.Cv);
            return byCv != 0 ? byCv : b.TotalMs.CompareTo(a.TotalMs);
        });

        foreach (StatementStatsSnapshot row in rows)
        {
            string sampleSql = viewer.SeesAll ? row.SampleSql : SqlLiteralMasker.Apply(row.SampleSql);

            if (pattern is not null && !LikeMatch(sampleSql, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "node",          new ColumnValue(ColumnType.String, node) },
                { "database",      new ColumnValue(ColumnType.String, row.Database) },
                { "shape_id",      new ColumnValue(ColumnType.String, row.ShapeId) },
                { "kind",          new ColumnValue(ColumnType.String, row.Kind) },
                { "sample_sql",    new ColumnValue(ColumnType.String, sampleSql) },
                { "calls",         new ColumnValue(ColumnType.Integer64, row.Calls) },
                { "errors",        new ColumnValue(ColumnType.Integer64, row.Errors) },
                { "total_ms",      new ColumnValue(ColumnType.Float64, row.TotalMs) },
                { "sum_sq_ms",     new ColumnValue(ColumnType.Float64, row.SumSqMs) },
                { "min_ms",        new ColumnValue(ColumnType.Float64, row.MinMs) },
                { "max_ms",        new ColumnValue(ColumnType.Float64, row.MaxMs) },
                { "mean_ms",       new ColumnValue(ColumnType.Float64, row.MeanMs) },
                { "stddev_ms",     new ColumnValue(ColumnType.Float64, row.StddevMs) },
                { "cv",            new ColumnValue(ColumnType.Float64, row.Cv) },
                { "rows_read",     new ColumnValue(ColumnType.Integer64, row.RowsRead) },
                { "rows_returned", new ColumnValue(ColumnType.Integer64, row.RowsReturned) },
                { "full_scans",    new ColumnValue(ColumnType.Integer64, row.FullScans) },
                { "spills",        new ColumnValue(ColumnType.Integer64, row.Spills) },
                { "retries",       new ColumnValue(ColumnType.Integer64, row.Retries) },
                { "plan_changes",  new ColumnValue(ColumnType.Integer64, row.PlanChanges) },
                { "last_plan",     row.LastPlan == 0 ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.LastPlan.ToString("x16", CultureInfo.InvariantCulture)) },
                { "first_seen_at", new ColumnValue(ColumnType.String, FormatUtc(row.FirstSeenAt)) },
                { "last_seen_at",  new ColumnValue(ColumnType.String, FormatUtc(row.LastSeenAt)) },
            });
        }
    }

    /// <summary>
    /// Renders <c>SHOW INDEX USAGE</c>: one row per readable index of every table of
    /// <paramref name="database"/>, or of <paramref name="onlyTable"/>, with this node's counts.
    ///
    /// <para><b>Every index has a row, including one with nothing counted.</b> A zero row is the answer
    /// the statement exists to give. The list comes from the catalog, not from the open tables, so a
    /// table this node never opened still lists its indexes — with zero reads, which is true: a read
    /// opens the table — and inspecting the database makes no table resident.</para>
    ///
    /// <para>An index in the middle of a backfill is left out, as <c>SHOW INDEXES</c> leaves it out:
    /// it takes writes and cannot be read yet, and listing it would make every new index look like an
    /// unused one.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowIndexUsage(
        DatabaseDescriptor database, IndexUsageRegistry registry, string node, string? onlyTable)
    {
        await Task.CompletedTask;

        foreach ((string table, TableSchema schema, TableIndexSchema index) in ListedIndexes(database, onlyTable))
        {
            IndexUsageCounters? counters = registry.Find(database.Id, schema.Id ?? "")?.Find(index.KvId);

            yield return new QueryResultRow(default, IndexUsageColumns(
                node, database.Name, table, index,
                counters?.Reads ?? 0, counters?.ConstraintReads ?? 0, counters?.EntriesRead ?? 0, counters?.Writes ?? 0,
                counters?.LastReadAt, counters?.TrackedSince ?? registry.StartedAtUtc));
        }
    }

    /// <summary>
    /// Renders <c>SHOW CLUSTER INDEX USAGE</c>: one row per node that did not answer, then for each index
    /// of <see cref="ShowIndexUsage"/> one row per node that did.
    ///
    /// <para>The index list is this node's catalog for every node, also for a node that never opened the
    /// table. Such a node has no counter for the index, and its row has zero counts since the node
    /// started, as in the node-local statement.</para>
    ///
    /// <para>The error rows come first and do not depend on the table filter, because a list without them
    /// would look complete.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowClusterIndexUsage(
        DatabaseDescriptor database, List<NodeAnswer<NodeIndexUsage>> answers, string? onlyTable)
    {
        await Task.CompletedTask;

        List<(string Node, NodeIndexUsage Usage, Dictionary<(string TableId, string IndexId), IndexUsageCount> Counts)> answered = new(answers.Count);

        foreach (NodeAnswer<NodeIndexUsage> answer in answers)
        {
            if (answer.Value is { } usage)
            {
                Dictionary<(string, string), IndexUsageCount> counts = new(usage.Counts.Count);
                foreach (IndexUsageCount count in usage.Counts)
                    counts[(count.TableId, count.IndexId)] = count;

                answered.Add((answer.Node, usage, counts));
                continue;
            }

            Dictionary<string, ColumnValue> error = new(StringComparer.OrdinalIgnoreCase);
            foreach (DerivedColumnSchema column in DerivedTableSchemaBuilder.ShowClusterIndexUsageSchema)
                error[column.Name] = ColumnValue.Null;

            error["node"] = new ColumnValue(ColumnType.String, answer.Node);
            error["error"] = new ColumnValue(ColumnType.String, answer.Error ?? "");
            yield return new QueryResultRow(default, error);
        }

        foreach ((string table, TableSchema schema, TableIndexSchema index) in ListedIndexes(database, onlyTable))
        {
            foreach ((string node, NodeIndexUsage usage, Dictionary<(string, string), IndexUsageCount> counts) in answered)
            {
                counts.TryGetValue((schema.Id ?? "", index.KvId), out IndexUsageCount? count);

                Dictionary<string, ColumnValue> row = IndexUsageColumns(
                    node, database.Name, table, index,
                    count?.Reads ?? 0, count?.ConstraintReads ?? 0, count?.EntriesRead ?? 0, count?.Writes ?? 0,
                    count?.LastReadAt, count?.TrackedSince ?? usage.StartedAt);

                row["counting"] = ColumnValue.FromBool(usage.Counting);
                row["error"] = ColumnValue.Null;
                yield return new QueryResultRow(default, row);
            }
        }
    }

    /// <summary>
    /// The indexes both index usage statements list, in catalog order: the readable ones of every table
    /// but the staging relation of a materialized view refresh.
    /// </summary>
    private static IEnumerable<(string Table, TableSchema Schema, TableIndexSchema Index)> ListedIndexes(DatabaseDescriptor database, string? onlyTable)
    {
        foreach (KeyValuePair<string, TableSchema> table in database.Schema.Tables)
        {
            if (onlyTable is not null && !string.Equals(table.Key, onlyTable, StringComparison.OrdinalIgnoreCase))
                continue;

            // A hidden name is not a name that a user gave; the same table is listed under its own name.
            if (CamusDB.Core.Catalogs.Editions.EditionNames.IsHidden(table.Key))
                continue;

            if (MaterializedViewNaming.IsStagingRelation(table.Key) || table.Value.Indexes is not { Count: > 0 } live)
                continue;

            foreach (TableIndexSchema index in live)
            {
                if (SchemaElementStateRules.IsReadable(index))
                    yield return (table.Key, table.Value, index);
            }
        }
    }

    /// <summary>The columns both index usage statements have.</summary>
    private static Dictionary<string, ColumnValue> IndexUsageColumns(
        string node, string database, string table, TableIndexSchema index,
        long reads, long constraintReads, long entriesRead, long writes, DateTime? lastRead, DateTime trackedSince)
        => new(StringComparer.OrdinalIgnoreCase)
        {
            { "node",             new ColumnValue(ColumnType.String, node) },
            { "database",         new ColumnValue(ColumnType.String, database) },
            { "table",            new ColumnValue(ColumnType.String, table) },
            { "index",            new ColumnValue(ColumnType.String, index.Name) },
            { "unique",           ColumnValue.FromBool(index.Type == IndexType.Unique || index.Name == CamusDBConstants.PrimaryKeyInternalName) },
            { "reads",            new ColumnValue(ColumnType.Integer64, reads) },
            { "constraint_reads", new ColumnValue(ColumnType.Integer64, constraintReads) },
            { "entries_read",     new ColumnValue(ColumnType.Integer64, entriesRead) },
            { "last_read_at",     lastRead is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, FormatUtc(lastRead.Value)) },
            { "writes",           new ColumnValue(ColumnType.Integer64, writes) },
            { "tracked_since",    new ColumnValue(ColumnType.String, FormatUtc(trackedSince)) },
        };

    /// <summary>ISO-8601 UTC with milliseconds, the format every diagnostic statement uses.</summary>
    private static string FormatUtc(DateTime value)
        => value.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture);

    /// <summary>
    /// Renders the rows of <c>SHOW [CLUSTER] QUERIES</c>, optionally narrowed by a LIKE
    /// <paramref name="pattern"/> on the statement text. The rows arrive already filtered to what the
    /// caller may see and already redacted; see <see cref="QueryActivityService"/>.
    ///
    /// <para>An error row — a peer that did not answer — always passes the pattern, because hiding
    /// it would make a partial answer look complete.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowQueries(IReadOnlyList<QueryActivityRow> rows, string? pattern)
    {
        await Task.CompletedTask;

        foreach (QueryActivityRow row in rows)
        {
            if (row.Error is not null)
            {
                yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
                {
                    { "query_id", ColumnValue.Null }, { "node", new ColumnValue(ColumnType.String, row.Node) },
                    { "connection_id", ColumnValue.Null }, { "client_address", ColumnValue.Null },
                    { "transport", ColumnValue.Null }, { "user_name", ColumnValue.Null },
                    { "database_name", ColumnValue.Null }, { "transaction_id", ColumnValue.Null },
                    { "isolation", ColumnValue.Null }, { "kind", ColumnValue.Null }, { "phase", ColumnValue.Null },
                    { "started_at", ColumnValue.Null }, { "elapsed_ms", ColumnValue.Null },
                    { "rows_returned", ColumnValue.Null }, { "cancellable", ColumnValue.Null },
                    { "cancel_requested", ColumnValue.Null }, { "sql", ColumnValue.Null },
                    { "error", new ColumnValue(ColumnType.String, row.Error) },
                });
                continue;
            }

            if (pattern is not null && !LikeMatch(row.Sql, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "query_id",         new ColumnValue(ColumnType.String, row.QueryId) },
                { "node",             new ColumnValue(ColumnType.String, row.Node) },
                { "connection_id",    Text(row.ConnectionId) },
                { "client_address",   Text(row.ClientAddress) },
                { "transport",        new ColumnValue(ColumnType.String, row.Transport) },
                { "user_name",        Text(row.UserName) },
                { "database_name",    new ColumnValue(ColumnType.String, row.Database) },
                { "transaction_id",   Text(row.TransactionId) },
                { "isolation",        Text(row.Isolation) },
                { "kind",             new ColumnValue(ColumnType.String, row.Kind) },
                { "phase",            new ColumnValue(ColumnType.String, row.Phase) },
                { "started_at",       new ColumnValue(ColumnType.String, row.StartedAt.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture)) },
                { "elapsed_ms",       new ColumnValue(ColumnType.Float64, row.ElapsedMs) },
                { "rows_returned",    new ColumnValue(ColumnType.Integer64, row.RowsReturned) },
                { "cancellable",      ColumnValue.FromBool(row.Cancellable) },
                { "cancel_requested", ColumnValue.FromBool(row.CancelRequested) },
                { "sql",              new ColumnValue(ColumnType.String, row.Sql) },
                { "error",            ColumnValue.Null },
            });
        }
    }

    /// <summary>
    /// Renders the rows of <c>SHOW [CLUSTER] TRANSACTIONS</c>. The rows arrive already filtered to what
    /// the caller may see and with their SQL already redacted; see <see cref="QueryActivityService"/>.
    /// An error row keeps only <c>node</c> and <c>error</c>.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowTransactions(IReadOnlyList<TransactionActivityRow> rows)
    {
        await Task.CompletedTask;

        foreach (TransactionActivityRow row in rows)
        {
            bool error = row.Error is not null;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "transaction_id", error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.TransactionId) },
                { "node",           new ColumnValue(ColumnType.String, row.Node) },
                { "database_name",  error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.Database) },
                { "user_name",      Text(row.UserName) },
                { "client_address", Text(row.ClientAddress) },
                { "transport",      error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.Transport) },
                { "isolation",      error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.Isolation) },
                { "locking",        error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.Locking) },
                { "mode",           error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.Mode) },
                { "started_at",     error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.StartedAt.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture)) },
                { "age_ms",         error ? ColumnValue.Null : new ColumnValue(ColumnType.Float64, row.AgeMs) },
                { "idle_ms",        error ? ColumnValue.Null : new ColumnValue(ColumnType.Float64, row.IdleMs) },
                { "state",          error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.State) },
                { "query_id",       Text(row.QueryId) },
                { "last_sql",       Text(row.LastSql) },
                { "modified_keys",  error ? ColumnValue.Null : new ColumnValue(ColumnType.Integer64, (long)row.ModifiedKeys) },
                { "holds_ddl_lock", error ? ColumnValue.Null : ColumnValue.FromBool(row.HoldsDdlLock) },
                { "error",          Text(row.Error) },
            });
        }
    }

    /// <summary>
    /// Renders the rows of <c>SHOW [CLUSTER] CONNECTIONS</c>. The rows arrive already filtered to
    /// what the caller may see.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowConnections(IReadOnlyList<ConnectionActivityRow> rows)
    {
        await Task.CompletedTask;

        foreach (ConnectionActivityRow row in rows)
        {
            bool error = row.Error is not null;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "connection_id",  error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.ConnectionId) },
                { "node",           new ColumnValue(ColumnType.String, row.Node) },
                { "client_address", Text(row.ClientAddress) },
                { "protocol",       Text(row.Protocol) },
                { "kind",           error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.Kind) },
                { "user_name",      Text(row.UserName) },
                { "opened_at",      error ? ColumnValue.Null : new ColumnValue(ColumnType.String, row.OpenedAt.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture)) },
                { "age_ms",         error ? ColumnValue.Null : new ColumnValue(ColumnType.Float64, row.AgeMs) },
                { "idle_ms",        error ? ColumnValue.Null : new ColumnValue(ColumnType.Float64, row.IdleMs) },
                { "requests",       error ? ColumnValue.Null : new ColumnValue(ColumnType.Integer64, row.Requests) },
                { "active_queries", error ? ColumnValue.Null : new ColumnValue(ColumnType.Integer64, (long)row.ActiveQueries) },
                { "open_streams",   error ? ColumnValue.Null : new ColumnValue(ColumnType.Integer64, (long)row.OpenStreams) },
                { "error",          Text(row.Error) },
            });
        }
    }

    /// <summary>
    /// Reports the configuration this engine is running, optionally narrowed by a LIKE
    /// <paramref name="pattern"/> on the variable name.
    ///
    /// <para>The rows come from <paramref name="options"/> — the instance the engine was constructed
    /// with — and not from re-reading the configuration file. That distinction is the point of the
    /// statement: a value overridden by an environment variable or a command-line flag after the file
    /// was read differs from what the file says, and it is the resolved value the engine actually
    /// obeys. Secrets are masked by <see cref="ConfigVariableCatalog"/> before they reach here.</para>
    ///
    /// <para>Node-local: it describes the node that served the statement and is never gathered from
    /// peers, because nodes in a cluster can legitimately be configured differently and answering
    /// from the leader would hide exactly the drift an operator is looking for.</para>
    ///
    /// <para><paramref name="isClusterMode"/> selects the mode defaults, and
    /// <paramref name="runningKahuna"/> holds the <c>kahuna.*</c> values the node runs with. See
    /// <see cref="ConfigVariableCatalog.Describe(CamusDBOptions, bool, Kahuna.EmbeddedKahunaOptions?)"/>.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowVariables(
        CamusDBOptions options,
        bool isClusterMode,
        Kahuna.EmbeddedKahunaOptions? runningKahuna,
        string? pattern)
    {
        await Task.CompletedTask;

        foreach (ConfigVariable variable in ConfigVariableCatalog.Describe(options, isClusterMode, runningKahuna))
        {
            if (pattern is not null && !LikeMatch(variable.Name, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "variable",   new ColumnValue(ColumnType.String, variable.Name) },
                { "value",      Text(variable.Value) },
                { "type",       new ColumnValue(ColumnType.String, variable.Type) },
                { "default",    Text(variable.Default) },
                { "source",     new ColumnValue(ColumnType.String, SourceLabel(variable.Source)) },
                { "mutability", new ColumnValue(ColumnType.String, MutabilityLabel(variable.Mutability)) },
                { "scope",      new ColumnValue(ColumnType.String, ScopeLabel(variable.Scope)) },
            });
        }
    }

    /// <summary>
    /// Lists the extension builds this node loaded and, given the current database's installed records
    /// and their resolution on this node, marks the installed build and adds a row for each installed
    /// extension this node cannot run. See <c>DerivedTableSchemaBuilder.ShowExtensionsSchema</c>.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowExtensions(
        Extensions.ExtensionRegistry extensions,
        IReadOnlyDictionary<string, ExtensionDefinition>? installed,
        Extensions.InstalledExtensionSet? resolved)
    {
        await Task.CompletedTask;

        foreach (Extensions.LoadedExtension extension in extensions.Extensions)
        {
            bool isInstalled = resolved is not null
                && resolved.Bound.TryGetValue(extension.Name, out Extensions.LoadedExtension? bound)
                && ReferenceEquals(bound, extension);

            yield return ExtensionRow(
                extension.Name, extension.Version, isInstalled ? "installed" : "available",
                Text(extension.Path), extension.Sha256,
                Text(extension.Trust == Extensions.ExtensionTrust.Safe ? "safe" : "unsafe"),
                extension.Requires, extension.Functions, extension.Triggers, extension.Procedures,
                extension.Aggregates, extension.TableFunctions, Text(string.Join("; ", extension.Signatures)),
                Text(extension.DependenciesSha256));
        }

        if (installed is null || resolved is null)
            yield break;

        foreach (string name in resolved.Missing.Keys)
        {
            if (!installed.TryGetValue(name, out ExtensionDefinition? record))
                continue;

            yield return ExtensionRow(
                record.Name, record.Version, "missing", ColumnValue.Null, record.Sha256, ColumnValue.Null,
                record.Requires,
                Members(record, ExtensionMemberKind.Function),
                Members(record, ExtensionMemberKind.Trigger),
                Members(record, ExtensionMemberKind.Procedure),
                Members(record, ExtensionMemberKind.Aggregate),
                Members(record, ExtensionMemberKind.TableFunction),
                ColumnValue.Null,
                record.DependenciesSha256.Length == 0 ? ColumnValue.Null : Text(record.DependenciesSha256));
        }
    }

    private static List<string> Members(ExtensionDefinition record, ExtensionMemberKind kind) =>
        record.Members.Where(m => m.Kind == kind).Select(m => m.Name).ToList();

    /// <summary>
    /// Lists the inline functions of a database with what this node did with each, then the compiled
    /// code of dropped or replaced functions of this database that is still in memory. See
    /// <c>DerivedTableSchemaBuilder.ShowFunctionsSchema</c>. Node-local in its last column: each node
    /// compiles a function at its own first call.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowFunctions(
        DatabaseDescriptor database, Extensions.Inline.InlineFunctionSet bound, Extensions.Inline.InlineFunctionRuntime? runtime)
    {
        await Task.CompletedTask;

        foreach (InlineFunctionDefinition function in database.Schema.Functions.Values.OrderBy(f => f.Name, StringComparer.OrdinalIgnoreCase))
        {
            System.Text.StringBuilder arguments = new();
            Extensions.Inline.InlineFunctionSignature.AppendParameters(arguments, function.Parameters);

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "name",          new ColumnValue(ColumnType.String, function.Name) },
                { "arguments",     new ColumnValue(ColumnType.String, arguments.ToString()) },
                { "returns",       new ColumnValue(ColumnType.String, Extensions.Inline.InlineFunctionSignature.SqlTypeName(function.ReturnType, function.ReturnElementType)) },
                { "null_input",    new ColumnValue(ColumnType.String, function.NullInput == InlineFunctionNullInput.Called ? "called" : "returns null") },
                { "language",      new ColumnValue(ColumnType.String, function.Language) },
                { "owner",         Text(function.Owner) },
                { "generation",    new ColumnValue(ColumnType.Integer64, function.Generation) },
                { "source_sha256", new ColumnValue(ColumnType.String, function.SourceSha256) },
                { "rule_revision", new ColumnValue(ColumnType.Integer64, function.RuleRevision) },
                { "state",         new ColumnValue(ColumnType.String, bound.Find(function.Name)?.CompileState ?? "not compiled") },
            });
        }

        if (runtime is null)
            yield break;

        string prefix = database.Name + ".";

        foreach (string label in runtime.Unloading(procedures: false))
        {
            if (!label.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "name",          new ColumnValue(ColumnType.String, label[prefix.Length..]) },
                { "arguments",     ColumnValue.Null },
                { "returns",       ColumnValue.Null },
                { "null_input",    ColumnValue.Null },
                { "language",      ColumnValue.Null },
                { "owner",         ColumnValue.Null },
                { "generation",    ColumnValue.Null },
                { "source_sha256", ColumnValue.Null },
                { "rule_revision", ColumnValue.Null },
                { "state",         new ColumnValue(ColumnType.String, "unloading") },
            });
        }
    }


    /// <summary>
    /// Lists the procedures that <c>CALL</c> can run in a database: the inline procedures and the procedures of
    /// the installed extensions, then the code of dropped or replaced inline procedures that is still in
    /// memory. See <c>DerivedTableSchemaBuilder.ShowProceduresSchema</c>. The last column is node-local: each
    /// node compiles a procedure at its own first <c>CALL</c>.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowProcedures(DatabaseDescriptor database, Extensions.Inline.InlineFunctionRuntime? runtime)
    {
        await Task.CompletedTask;

        // One read of the schema, so the records and their states belong together.
        Schema schema = database.Schema;
        List<(string Name, QueryResultRow Row)> rows = [];

        foreach (InlineProcedureDefinition procedure in schema.Procedures.Values)
        {
            System.Text.StringBuilder arguments = new();
            Extensions.Inline.InlineFunctionSignature.AppendParameters(arguments, procedure.Parameters);

            rows.Add((procedure.Name, new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "name",          new ColumnValue(ColumnType.String, procedure.Name) },
                { "arguments",     new ColumnValue(ColumnType.String, arguments.ToString()) },
                { "form",          new ColumnValue(ColumnType.String, procedure.Language) },
                { "extension",     ColumnValue.Null },
                { "owner",         Text(procedure.Owner) },
                { "generation",    new ColumnValue(ColumnType.Integer64, procedure.Generation) },
                { "source_sha256", new ColumnValue(ColumnType.String, procedure.SourceSha256) },
                { "rule_revision", new ColumnValue(ColumnType.Integer64, procedure.RuleRevision) },
                { "created_at",    new ColumnValue(ColumnType.String, IsoFromUnixMs(procedure.CreatedAt.L)) },
                { "state",         new ColumnValue(ColumnType.String, schema.ProcedureCatalog.CompileStateOf(procedure)) },
            })));
        }

        foreach (ExtensionDefinition extension in schema.Extensions.Values)
        {
            foreach (string name in Members(extension, ExtensionMemberKind.Procedure))
                rows.Add((name, ProcedureNameRow(name, form: "extension", extension.Name, state: null)));
        }

        foreach ((_, QueryResultRow row) in rows.OrderBy(r => r.Name, StringComparer.OrdinalIgnoreCase))
            yield return row;

        if (runtime is null)
            yield break;

        string prefix = database.Name + ".";

        foreach (string label in runtime.Unloading(procedures: true))
        {
            if (label.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                yield return ProcedureNameRow(label[prefix.Length..], form: null, extension: null, state: "unloading");
        }
    }

    /// <summary>A row of <c>SHOW PROCEDURES</c> that describes no inline record: every column that comes from one is NULL.</summary>
    private static QueryResultRow ProcedureNameRow(string name, string? form, string? extension, string? state) =>
        new(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "name",          new ColumnValue(ColumnType.String, name) },
            { "arguments",     ColumnValue.Null },
            { "form",          Text(form) },
            { "extension",     Text(extension) },
            { "owner",         ColumnValue.Null },
            { "generation",    ColumnValue.Null },
            { "source_sha256", ColumnValue.Null },
            { "rule_revision", ColumnValue.Null },
            { "created_at",    ColumnValue.Null },
            { "state",         Text(state) },
        });

    /// <summary>
    /// Lists the row triggers of a database, or of one table, in both forms. See
    /// <c>DerivedTableSchemaBuilder.ShowTriggersSchema</c>. A table of the list is a plain table;
    /// a view never has triggers. Replicated metadata only, so every node lists the same rows.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowTriggers(DatabaseDescriptor database, string? tableName)
    {
        await Task.CompletedTask;

        if (tableName is not null && !database.Schema.Tables.ContainsKey(tableName))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{tableName}' does not exist");

        foreach (TableSchema table in database.Schema.Tables.Values.OrderBy(t => t.Name, StringComparer.OrdinalIgnoreCase))
        {
            if (tableName is not null && !string.Equals(table.Name, tableName, StringComparison.OrdinalIgnoreCase))
                continue;

            if (table.Triggers is not { } triggers || CamusDB.Core.Catalogs.Editions.EditionNames.IsHidden(table.Name))
                continue;

            foreach (TriggerDefinition trigger in triggers)
            {
                bool inline = trigger.IsInline;

                yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
                {
                    { "name",          new ColumnValue(ColumnType.String, trigger.Name) },
                    { "table",         new ColumnValue(ColumnType.String, table.Name) },
                    { "timing",        new ColumnValue(ColumnType.String, trigger.Timing == TriggerFireTiming.Before ? "BEFORE" : "AFTER") },
                    { "events",        new ColumnValue(ColumnType.String, Extensions.TriggerStatementRenderer.Events(trigger.Events)) },
                    { "form",          new ColumnValue(ColumnType.String, inline ? trigger.Language : "extension") },
                    { "type_name",     inline ? ColumnValue.Null : Text(trigger.TypeName) },
                    { "extension",     inline ? ColumnValue.Null : Text(trigger.ExtensionName) },
                    { "owner",         inline ? Text(trigger.Owner) : ColumnValue.Null },
                    { "source_sha256", inline ? Text(trigger.SourceSha256) : ColumnValue.Null },
                    { "created_at",    new ColumnValue(ColumnType.String, IsoFromUnixMs(trigger.CreatedAt.L)) },
                });
            }
        }
    }

    private static QueryResultRow ExtensionRow(
        string name, string version, string status, ColumnValue path, string sha256, ColumnValue trust,
        IEnumerable<string> requires, IEnumerable<string> functions, IEnumerable<string> triggers, IEnumerable<string> procedures,
        IEnumerable<string> aggregates, IEnumerable<string> tableFunctions, ColumnValue signatures, ColumnValue dependenciesSha256) =>
        new(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "name",       new ColumnValue(ColumnType.String, name) },
            { "version",    new ColumnValue(ColumnType.String, version) },
            { "status",     new ColumnValue(ColumnType.String, status) },
            { "path",       path },
            { "sha256",     new ColumnValue(ColumnType.String, sha256) },
            { "trust",      trust },
            { "requires",   new ColumnValue(ColumnType.String, string.Join(",", requires)) },
            { "functions",  new ColumnValue(ColumnType.String, string.Join(",", functions)) },
            { "triggers",   new ColumnValue(ColumnType.String, string.Join(",", triggers)) },
            { "procedures", new ColumnValue(ColumnType.String, string.Join(",", procedures)) },
            { "aggregates", new ColumnValue(ColumnType.String, string.Join(",", aggregates)) },
            { "table_functions", new ColumnValue(ColumnType.String, string.Join(",", tableFunctions)) },
            { "signatures", signatures },
            { "dependencies_sha256", dependenciesSha256 },
        });

    /// <summary>
    /// Lists the runtime cluster-settings overlay: the entries <c>SET CLUSTER SETTING</c> put in
    /// force fleet-wide and no <c>RESET</c> has dropped. Values are the stored scalar text, so a
    /// row pastes straight back into a <c>SET</c> statement or a configuration file.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowClusterSettings(
        IReadOnlyList<(string Key, string Value)> entries, string? pattern)
    {
        await Task.CompletedTask;

        foreach ((string key, string value) in entries)
        {
            if (pattern is not null && !LikeMatch(key, pattern))
                continue;

            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "setting", new ColumnValue(ColumnType.String, key) },
                { "value",   new ColumnValue(ColumnType.String, value) },
            });
        }
    }

    /// <summary>Spells a mutability class the way an operator reads it: can this change live or not.</summary>
    private static string MutabilityLabel(ConfigMutability mutability)
        => mutability == ConfigMutability.Runtime ? "runtime" : "restart";

    /// <summary>Spells a scope the way an operator reads it: must the fleet agree, or is it per-node.</summary>
    private static string ScopeLabel(ConfigScope scope)
        => scope == ConfigScope.Cluster ? "cluster" : "node";

    /// <summary>Renders an optional string, an unset setting becoming SQL NULL rather than empty.</summary>
    private static ColumnValue Text(string? value)
        => value is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, value);

    /// <summary>
    /// Spells a provenance layer the way an operator names it, rather than leaking the CLR enum
    /// spelling (<c>ConfigFile</c>, <c>CommandLine</c>) into the result set.
    /// </summary>
    private static string SourceLabel(ConfigValueSource source) => source switch
    {
        ConfigValueSource.ConfigFile => "config",
        ConfigValueSource.Environment => "env",
        ConfigValueSource.CommandLine => "cli",
        // A replicated cluster setting overrode every local layer for this key — the row an
        // operator needs to be self-explanatory on a node whose behavior contradicts its own YAML.
        ConfigValueSource.Cluster => "cluster",
        _ => "default",
    };

    /// <summary>Renders an optional metric component, absent components becoming SQL NULL.</summary>
    private static ColumnValue Float(double? value)
        => value is null ? ColumnValue.Null : new ColumnValue(ColumnType.Float64, value.Value);

    /// <summary>
    /// Lists the schema editions of <paramref name="database"/>, the newest first, the implicit baseline included.
    /// <c>is_default</c> marks the edition that a request with no edition uses. <c>last_error</c> is the error
    /// that stopped the lifecycle job of the edition, if any. <c>previous_refused_at</c> is the time at which the
    /// deadline of the edition closed the previous edition to requests, or NULL.
    ///
    /// <para>The use columns come from <paramref name="use"/>, the counts of every node that answered. Each node counts
    /// only while a migration is live, and a restart of a node sets its counts to zero. <c>requests</c> counts the
    /// statements that named the edition. <c>unnamed_requests</c> counts the statements that named no edition during
    /// the migration that created the edition: those clients change edition at the completion.
    /// <c>unanswered_nodes</c> is the number of nodes whose counts are missing.</para>
    /// </summary>
    internal static IEnumerable<QueryResultRow> ShowEditions(DatabaseDescriptor database, CamusDB.Core.Catalogs.Editions.ClusterEditionUse use)
    {
        CamusDB.Core.Catalogs.Editions.SchemaEditions editions = database.SharedSchema.Editions ?? CamusDB.Core.Catalogs.Editions.SchemaEditions.Baseline;
        long defaultNumber = editions.Migrating is { State: CamusDB.Core.Catalogs.Editions.EditionState.Completing } completing
            ? completing.Number
            : editions.Current.Number;

        // The newest edition first: the operator reads the live migration and its parent at the top.
        List<CamusDB.Core.Catalogs.Editions.EditionRecord> listed = [.. editions.Listed];
        listed.Sort(static (a, b) => b.Number.CompareTo(a.Number));

        foreach (CamusDB.Core.Catalogs.Editions.EditionRecord record in listed)
        {
            string? parent = record.ParentNumber is { } parentNumber ? editions.Find(parentNumber)?.Name : null;

            Dictionary<string, ColumnValue> row = new(StringComparer.OrdinalIgnoreCase)
            {
                { "number",           new ColumnValue(ColumnType.Integer64, record.Number) },
                { "name",             new ColumnValue(ColumnType.String, record.Name) },
                { "state",            new ColumnValue(ColumnType.String, record.State.ToString()) },
                { "parent",           parent is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, parent) },
                { "created_at",       new ColumnValue(ColumnType.String, IsoFromUnixMs(record.CreatedAt.L)) },
                { "state_changed_at", new ColumnValue(ColumnType.String, IsoFromUnixMs(record.StateChangedAt.L)) },
                { "deadline",         record.Deadline.IsNull() ? ColumnValue.Null : new ColumnValue(ColumnType.String, IsoFromUnixMs(record.Deadline.L)) },
                { "previous_refused_at", record.PreviousRefusedAt.IsNull() ? ColumnValue.Null : new ColumnValue(ColumnType.String, IsoFromUnixMs(record.PreviousRefusedAt.L)) },
                { "is_default",       new ColumnValue(ColumnType.Bool, record.Number == defaultNumber) },
                { "last_error",       record.LastError is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, record.LastError) },
                { "requests",         new ColumnValue(ColumnType.Integer64, use.Named(record.Number).Requests) },
                { "last_request_at",  UseTime(use.Named(record.Number).LastMs) },
                { "unnamed_requests", new ColumnValue(ColumnType.Integer64, use.Unnamed(record.Number).Requests) },
                { "last_unnamed_request_at", UseTime(use.Unnamed(record.Number).LastMs) },
                { "unanswered_nodes", new ColumnValue(ColumnType.Integer64, use.UnansweredNodes) },
            };

            yield return new QueryResultRow(default, row);
        }
    }

    /// <summary>
    /// Lists the changes of the live migration that creates the edition <paramref name="name"/>, one row for each,
    /// with what a rollback does to it. A rollback drops what the migration created, with its data: the operator reads
    /// that in <c>on_rollback</c> before the rollback. An edition with no live migration has no rows.
    ///
    /// <para><c>object</c> is the relation, or the table of a column, under its name in the new edition. A relation or
    /// a column that the migration dropped keeps a hidden name until the completion, so its row gives the name of the
    /// previous edition in <c>name</c>. <c>column_expression</c> rows give the <c>USING</c> and <c>DOWN USING</c>
    /// expressions that the writes compute during the migration.</para>
    /// </summary>
    internal static async Task<List<QueryResultRow>> ShowEditionAsync(DatabaseDescriptor database, string name)
    {
        // The rows come from one generation of the catalog: an apply changes the maps of the schema in place under
        // this lock, so a cursor that read them row by row could mix two generations or fail on a changed map.
        Schema schema = database.SharedSchema;
        await schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            return [.. ShowEdition(schema, database.Name, name)];
        }
        finally
        {
            schema.ReleaseLock();
        }
    }

    private static IEnumerable<QueryResultRow> ShowEdition(Schema schema, string databaseName, string name)
    {
        CamusDB.Core.Catalogs.Editions.SchemaEditions editions = schema.Editions ?? CamusDB.Core.Catalogs.Editions.SchemaEditions.Baseline;
        CamusDB.Core.Catalogs.Editions.EditionRecord record = editions.Find(name)
            ?? throw new CamusDBException(CamusDBErrorCodes.EditionNotSelectable, $"Edition '{name}' does not exist in database '{databaseName}'");

        if (record.Migration is not { } migration)
            yield break;

        Dictionary<string, (string Kind, string Name)> relations = new(StringComparer.Ordinal);
        Dictionary<string, TableSchema> tablesById = new(StringComparer.Ordinal);

        foreach (TableSchema table in schema.Tables.Values)
        {
            relations[table.Id!] = ("table", table.Name ?? "");
            tablesById[table.Id!] = table;
        }

        foreach (ViewSchema view in schema.Views.Values)
            relations[view.Id!] = ("view", view.Name ?? "");

        foreach (SequenceSchema sequence in schema.Sequences.Values)
            relations[sequence.Id!] = ("sequence", sequence.Name ?? "");

        foreach (CamusDB.Core.Catalogs.Editions.EditionRenamedRelation renamed in migration.RenamedRelations)
        {
            (string kind, string current) = relations.GetValueOrDefault(renamed.Id, (renamed.Kind.ToString().ToLowerInvariant(), ""));

            if (CamusDB.Core.Catalogs.Editions.EditionNames.IsRetiredName(current))
                yield return EditionChangeRow($"dropped_{kind}", renamed.PreviousName, renamed.PreviousName, renamed.PreviousName,
                    "The previous edition still reads it; the completion drops it", "restored");
            else
                yield return EditionChangeRow($"renamed_{kind}", current, current, renamed.PreviousName, null, $"renamed back to '{renamed.PreviousName}'");
        }

        foreach (string id in migration.IntroducedIds)
        {
            if (relations.TryGetValue(id, out (string Kind, string Name) created))
                yield return EditionChangeRow($"created_{created.Kind}", created.Name, created.Name, null,
                    "The previous edition does not see it", created.Kind == "table" ? "dropped, with its rows" : "dropped");
        }

        foreach (CamusDB.Core.Catalogs.Editions.EditionRenamedColumn renamed in migration.RenamedColumns)
        {
            if (!tablesById.TryGetValue(renamed.TableId, out TableSchema? table) || FindColumnById(table, renamed.ColumnId) is not { } column)
                continue;

            string tableName = TableDisplayName(table, migration);

            if (CamusDB.Core.Catalogs.Editions.EditionNames.IsRetiredColumnName(column.Name))
                yield return EditionChangeRow("dropped_column", tableName, renamed.PreviousName, renamed.PreviousName,
                    "The previous edition still reads it, and writes keep it; the completion drops it", "restored");
            else
                yield return EditionChangeRow("renamed_column", tableName, column.Name, renamed.PreviousName, null, $"renamed back to '{renamed.PreviousName}'");
        }

        foreach (CamusDB.Core.Catalogs.Editions.EditionRenamedIndex renamed in migration.RenamedIndexes)
        {
            if (!tablesById.TryGetValue(renamed.TableId, out TableSchema? table)
                || table.Indexes?.Find(i => string.Equals(i.Id, renamed.IndexId, StringComparison.Ordinal)) is not { } index)
                continue;

            string tableName = TableDisplayName(table, migration);

            if (CamusDB.Core.Catalogs.Editions.EditionNames.IsRetiredIndexName(index.Name))
                yield return EditionChangeRow("replaced_index", tableName, renamed.PreviousName, renamed.PreviousName,
                    "A copy over the new column has its name; the previous edition still reads it, and the completion drops it", "restored");
            else if (CamusDB.Core.Catalogs.Editions.EditionNames.IsReplacementIndexName(renamed.PreviousName))
                yield return EditionChangeRow("copied_index", tableName, index.Name, null,
                    "Built over the new column of a type change; the previous edition does not see it", "dropped");
            else
                yield return EditionChangeRow("renamed_index", tableName, index.Name, renamed.PreviousName, null, $"renamed back to '{renamed.PreviousName}'");
        }

        foreach (CamusDB.Core.Catalogs.Editions.EditionIntroducedColumn added in migration.IntroducedColumns)
        {
            if (!tablesById.TryGetValue(added.TableId, out TableSchema? table) || FindColumnById(table, added.ColumnId) is not { } column)
                continue;

            yield return EditionChangeRow("added_column", TableDisplayName(table, migration), column.Name, null,
                "The previous edition does not see it", "dropped, with its values");
        }

        foreach (TableSchema table in schema.Tables.Values)
        {
            if (table.Columns is null)
                continue;

            // One migration is live at a time, so every column expression belongs to it.
            foreach (TableColumnSchema column in table.Columns)
            {
                if (column.UsingExpression is not { } expression)
                    continue;

                string keyword = expression.Direction == ColumnUsingDirection.Down ? "DOWN USING" : "USING";
                yield return EditionChangeRow("column_expression", TableDisplayName(table, migration), expression.ColumnName, null,
                    $"{keyword} ({ExpressionWithNames(expression.Sql, table, migration)})", "removed");
            }
        }
    }

    /// <summary>
    /// The stored SQL of a column expression with each column id token (<see cref="StoredColumnRef"/>) in a column
    /// position replaced by the name of the column: its name in the new edition, or in the previous edition for a
    /// column that the migration dropped. A string literal that looks like a token stays as it is.
    /// </summary>
    private static string ExpressionWithNames(string sql, TableSchema table, CamusDB.Core.Catalogs.Editions.EditionMigration migration)
    {
        string? NameOf(string columnId)
        {
            if (FindColumnById(table, columnId) is not { } column)
                return null;

            if (!CamusDB.Core.Catalogs.Editions.EditionNames.IsRetiredColumnName(column.Name))
                return column.Name;

            foreach (CamusDB.Core.Catalogs.Editions.EditionRenamedColumn renamed in migration.RenamedColumns)
            {
                if (string.Equals(renamed.ColumnId, column.Id, StringComparison.Ordinal))
                    return renamed.PreviousName;
            }

            return column.Name;
        }

        try
        {
            return DDL.IndexExpressionBinder.RenderWithNames(sql, NameOf);
        }
        catch (CamusDBException)
        {
            // A stored expression always parses; the raw text is still a useful display.
            return sql;
        }
    }

    private static TableColumnSchema? FindColumnById(TableSchema table, string columnId)
    {
        foreach (TableColumnSchema column in table.Columns ?? [])
        {
            if (string.Equals(column.Id, columnId, StringComparison.Ordinal))
                return column;
        }

        return null;
    }

    /// <summary>The name of a table in the new edition, or in the previous edition when the migration dropped it.</summary>
    private static string TableDisplayName(TableSchema table, CamusDB.Core.Catalogs.Editions.EditionMigration migration)
    {
        if (!CamusDB.Core.Catalogs.Editions.EditionNames.IsRetiredName(table.Name))
            return table.Name ?? "";

        foreach (CamusDB.Core.Catalogs.Editions.EditionRenamedRelation renamed in migration.RenamedRelations)
        {
            if (string.Equals(renamed.Id, table.Id, StringComparison.Ordinal))
                return renamed.PreviousName;
        }

        return table.Name ?? "";
    }

    private static QueryResultRow EditionChangeRow(string kind, string objectName, string name, string? previousName, string? detail, string onRollback)
    {
        Dictionary<string, ColumnValue> row = new(StringComparer.OrdinalIgnoreCase)
        {
            { "kind",          new ColumnValue(ColumnType.String, kind) },
            { "object",        new ColumnValue(ColumnType.String, objectName) },
            { "name",          new ColumnValue(ColumnType.String, name) },
            { "previous_name", previousName is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, previousName) },
            { "detail",        detail is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, detail) },
            { "on_rollback",   new ColumnValue(ColumnType.String, onRollback) },
        };

        return new QueryResultRow(default, row);
    }

    private static ColumnValue UseTime(long unixMs) =>
        unixMs <= 0 ? ColumnValue.Null : new ColumnValue(ColumnType.String, IsoFromUnixMs(unixMs));

    /// <summary>
    /// Lists tables in <paramref name="database"/> that were dropped but retained as recoverable
    /// orphans (scanned from the per-database meta namespace). Each row is the orphan's table id (to
    /// feed <c>CREATE TABLE ... RELINK TO</c>), its former name, drop time, and reclamation deadline.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowOrphanTables(DatabaseDescriptor database)
    {
        foreach (OrphanTableRecord orphan in await catalogs.LoadTableOrphansAsync(database).ConfigureAwait(false))
        {
            // A materialized view's replaced contents are derived data that a refresh rebuilds, and
            // their former name is the live view's, so they are not offered as a dropped table.
            if (orphan.ReplacedMaterializedViewContents)
                continue;

            string kind = orphan.Kind == OrphanKind.RetiredContents ? "retired contents" : "dropped table";
            yield return OrphanRow(orphan.TableId, kind, orphan.FormerName, orphan.DroppedAt);
        }
    }

    /// <summary>
    /// Builds one <c>SHOW ORPHAN …</c> row. Timestamps are rendered as UTC ISO-8601
    /// (<c>yyyy-MM-ddTHH:mm:ss.fffZ</c>) from the HLC's physical component (Unix epoch milliseconds).
    /// <c>expires_at</c> is the advisory reclamation deadline (<c>DroppedAt + OrphanRetentionMs</c>), or
    /// the literal <c>"never"</c> when automatic reclamation is disabled
    /// (<see cref="CamusDBOptions.OrphanRetentionMs"/> &lt;= 0).
    /// </summary>
    private QueryResultRow OrphanRow(string id, string kind, string formerName, HLCTimestamp droppedAt)
    {
        long retentionMs = options.OrphanRetentionMs;
        string expiresAt = retentionMs > 0 ? IsoFromUnixMs(droppedAt.L + retentionMs) : "never";

        Dictionary<string, ColumnValue> row = new(StringComparer.OrdinalIgnoreCase)
        {
            { "id",          new ColumnValue(ColumnType.String, id) },
            { "former_name", new ColumnValue(ColumnType.String, formerName) },
            { "dropped_at",  new ColumnValue(ColumnType.String, IsoFromUnixMs(droppedAt.L)) },
            { "expires_at",  new ColumnValue(ColumnType.String, expiresAt) },
        };

        // Only the table listing distinguishes kinds; a database is always a dropped database.
        if (kind.Length > 0)
            row["kind"] = new ColumnValue(ColumnType.String, kind);

        return new QueryResultRow(default, row);
    }

    /// <summary>
    /// Formats a UTC <see cref="DateTime"/> as ISO-8601 with millisecond precision — the same shape
    /// <see cref="IsoFromUnixMs"/> produces, so every timestamp column of every SHOW statement reads
    /// alike whether its source is a clock reading or an HLC.
    /// </summary>
    private static string IsoFromUtc(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Utc).ToString("yyyy-MM-ddTHH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);

    /// <summary>
    /// Formats Unix-epoch milliseconds (the HLC physical component) as UTC ISO-8601 with millisecond precision. A value
    /// outside the range of a date (before year 1 or after year 9999) renders as its millisecond number: a stored
    /// value, such as the deadline of an alias written before that range was checked, must not make a SHOW statement
    /// fail.
    /// </summary>
    private static string IsoFromUnixMs(long unixMs)
    {
        if (unixMs < MinUnixMs || unixMs > MaxUnixMs)
            return unixMs.ToString(CultureInfo.InvariantCulture);

        return DateTimeOffset.FromUnixTimeMilliseconds(unixMs).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
    }

    private static readonly long MinUnixMs = DateTimeOffset.MinValue.ToUnixTimeMilliseconds();

    private static readonly long MaxUnixMs = DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

    /// <summary>The pattern of every SHOW statement. Matching is case-sensitive, as in <c>LIKE</c>.</summary>
    private static bool LikeMatch(string value, string pattern) =>
        Functions.LikeMatcher.Matches(value, pattern, ignoreCase: false);

    /// <summary>
    /// Renders a column's type as re-parseable CREATE TABLE syntax. Strings and bytes carry their
    /// explicit <c>MaxLength</c> as <c>STRING(n)</c> / <c>BYTES(n)</c>, and render bare when no size
    /// was declared; arrays render as <c>ARRAY(element)</c>.
    ///
    /// <para>The size is not cosmetic: the write path enforces <c>MaxLength</c>, and a missing size
    /// means the default ceiling (<see cref="CamusDBConstants.DefaultStringMaxLength"/> /
    /// <see cref="CamusDBConstants.DefaultBytesMaxLength"/>). Dropping it here would make DDL taken from
    /// <c>SHOW CREATE TABLE</c> — a logical dump, a schema comparison — re-create the column with a
    /// different limit. <c>MaxLength</c> on any other type is ignored by enforcement, so it is not
    /// rendered.</para>
    ///
    /// <para>A declared integer width renders for the same reason: <c>SMALLINT</c> and <c>INT</c>
    /// re-create the range check, and a column with no width stays <c>INT64</c>.</para>
    /// </summary>
    private static string GetSQLType(TableColumnSchema column)
    {
        return column.Type switch
        {
            ColumnType.String or ColumnType.Bytes when column.MaxLength is int n
                => $"{ScalarSQLType(column.Type)}({n.ToString(CultureInfo.InvariantCulture)})",
            ColumnType.Array when column.IntegerBits is int bits => $"ARRAY({IntegerSQLType(bits)})",
            ColumnType.Array => $"ARRAY({ScalarSQLType(column.ArrayElementType ?? ColumnType.Null)})",
            ColumnType.Integer64 when column.IntegerBits is int bits => IntegerSQLType(bits),
            _ => ScalarSQLType(column.Type),
        };
    }

    /// <summary>SQL keyword for a declared integer width.</summary>
    private static string IntegerSQLType(int bits) => bits == IntegerWidth.SmallIntBits ? "SMALLINT" : "INT";

    /// <summary>
    /// SQL keyword for a scalar (non-sized, non-array) type. Used directly for scalar columns and
    /// for the element type of an <c>ARRAY(...)</c>.
    /// </summary>
    private static string ScalarSQLType(ColumnType type)
    {
        return type switch
        {
            ColumnType.String => "STRING",
            ColumnType.Id => "OID",
            ColumnType.Integer64 => "INT64",
            ColumnType.Float64 => "FLOAT64",
            ColumnType.Float32 => "FLOAT32",
            ColumnType.Bool => "BOOL",
            ColumnType.Bytes => "BYTES",
            ColumnType.Date => "DATE",
            ColumnType.DateTime => "DATETIME",
            ColumnType.Uuid => "UUID",
            ColumnType.Numeric => "NUMERIC",
            ColumnType.Jsonb => "JSONB",
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Cannot render SQL type for: " + type),
        };
    }

    private static string GetSQLConstraint(TableColumnSchema column)
    {
        if (column.NotNull)
        {
            if (column.NotNullConstraintName is not null)
                return $"CONSTRAINT `{column.NotNullConstraintName}` NOT NULL";
            return "NOT NULL";
        }

        return "NULL";
    }

    /// <summary>
    /// Renders a <c>STORAGE &lt;strategy&gt;</c> clause for a column whose strategy was set explicitly,
    /// or an empty string. A column that never had one stays unrendered, so the DDL of a table created
    /// before strategies existed is unchanged; an explicit <c>EXTENDED</c> is rendered, because the
    /// user wrote it.
    /// </summary>
    private static string GetSQLStorage(TableColumnSchema column)
        => column.Storage is { } storage ? " STORAGE " + ColumnStorageStrategies.ToSql(storage) : "";

    /// <summary>
    /// Renders a trailing <c>COMMENT '…'</c> clause, or an empty string when
    /// <paramref name="comment"/> is null.
    ///
    /// <para>The null check is what keeps <c>IS NULL</c> and <c>IS ''</c> observably different: an
    /// absent comment emits no clause at all, while an empty one emits <c>COMMENT ''</c>. The text is
    /// escaped so the emitted DDL re-parses to the identical comment — the round-trip through the
    /// extended CREATE TABLE grammar depends on it.</para>
    /// </summary>
    private static string GetSQLComment(string? comment)
        => comment is null ? "" : " COMMENT " + RenderStringLiteral(comment);

    /// <summary>
    /// Renders a table's storage parameters as a trailing <c>SET (key = value, ...)</c> clause, or an
    /// empty string when the table sets none. Without this, a table's TTL configuration and
    /// auto-analyze opt-out are invisible to the one statement users reach for to see how a table is
    /// defined — and a configuration that cannot be seen cannot be reviewed.
    ///
    /// <para>Keys are rendered in a stable ordinal order so the output is deterministic across nodes and
    /// reopens (the settings bag has no inherent order). Values render in the literal form the parser
    /// accepts for that key — booleans and integers bare, everything else as a quoted string — so the
    /// rendered statement re-parses and re-creates the same table.</para>
    ///
    /// <para><b>Engine-owned parameters are omitted.</b> The derived <c>ttl</c> marker describes state
    /// the engine maintains, and the settings grammar rejects it from a user. Emitting it would produce
    /// output that fails when replayed — worse than omitting it, because the marker is reconstructed
    /// from the expiration column anyway, so a replay of this statement arrives at the same state.</para>
    /// </summary>
    private static string GetSQLSettings(IReadOnlyDictionary<string, string>? settings)
    {
        if (settings is null || settings.Count == 0)
            return "";

        List<string> keys = [.. settings.Keys
            .Where(static k => !TableSettings.IsEngineOwned(k))
            .OrderBy(static k => k, StringComparer.Ordinal)];

        if (keys.Count == 0)
            return "";

        StringBuilder builder = new(" WITH (");
        bool first = true;

        foreach (string key in keys)
        {
            if (!first)
                builder.Append(", ");
            first = false;

            string value = settings[key];
            builder.Append(key);
            builder.Append(" = ");
            builder.Append(IsBareLiteral(value) ? value : RenderStringLiteral(value));
        }

        return builder.Append(')').ToString();
    }

    // A value the grammar accepts unquoted: a boolean keyword or a non-negative integer.
    private static bool IsBareLiteral(string value)
    {
        if (string.Equals(value, "true", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(value, "false", StringComparison.OrdinalIgnoreCase))
            return true;

        if (value.Length == 0)
            return false;

        foreach (char c in value)
        {
            if (!char.IsAsciiDigit(c))
                return false;
        }

        return true;
    }

    /// <summary>
    /// Renders the trailing <c>DEFAULT(...)</c> clause for a column definition in
    /// <see cref="ShowCreateTable"/>, or an empty string when the column has no default. A per-row
    /// function default (e.g. <c>gen_id</c>, <c>gen_uuid_v7</c>) round-trips as
    /// <c>DEFAULT(gen_id())</c>; a constant default is emitted as a re-parseable SQL literal so the
    /// rendered <c>CREATE TABLE</c> re-creates the same default when executed.
    ///
    /// <para>A sequence-backed column renders as what declared it. A <c>nextval</c> default renders
    /// as <c>DEFAULT(nextval('&lt;current name&gt;'))</c>; an identity column renders as
    /// <c>GENERATED ALWAYS AS IDENTITY</c> or <c>GENERATED BY DEFAULT AS IDENTITY</c> (a
    /// <c>serial</c> column is the latter). The identity clause carries no sequence name: replaying
    /// the statement creates a new owned sequence named <c>{table}_{column}_seq</c>, as the original
    /// declaration did, and the clause follows the column's <c>NOT NULL</c>, which the grammar accepts
    /// in any order. A dump replays this statement, so leaving either out would restore the table
    /// without the default.</para>
    /// </summary>
    private static string GetSQLDefault(DatabaseDescriptor database, TableDescriptor table, TableColumnSchema column)
    {
        switch (ResolveSequenceDefault(database, table, column, out string? sequenceName))
        {
            case SequenceDefaultKind.NextVal:
                return " DEFAULT(" + RenderNextValCall(sequenceName!) + ")";

            case SequenceDefaultKind.IdentityAlways:
            case SequenceDefaultKind.IdentityByDefault:
                return " " + RenderIdentityClause(column.IdentityAlways
                    ? SequenceDefaultKind.IdentityAlways
                    : SequenceDefaultKind.IdentityByDefault);
        }

        if (column.DefaultFunction is not null)
            return $" DEFAULT({column.DefaultFunction}())";

        if (column.DefaultValue is null || column.DefaultValue.Type == ColumnType.Null)
            return "";

        string literal = RenderDefaultLiteral(column.DefaultValue) ?? throw UnrenderableDefault(table, column);
        return $" DEFAULT({literal})";
    }

    /// <summary>
    /// The SQL literal of a stored default value, in a form that reads back as the same value in the
    /// column when <c>SHOW CREATE TABLE</c> is replayed, as a logical dump does. A date, datetime, uuid
    /// or id renders as a string, which the column type converts from. NUMERIC and JSONB render as
    /// typed literals. Returns null for a type that has no literal form here.
    ///
    /// <para>An array renders as <c>ARRAY[…]</c> with each element in its own form, and the column
    /// converts the elements to its element type. A non-finite float renders as a string, which a float
    /// column converts. Inside an array it renders as a <c>CAST</c> of that string, because the
    /// elements of <c>ARRAY[…]</c> need a common type and a string has none with a number.</para>
    /// </summary>
    private static string? RenderDefaultLiteral(ColumnValue d, bool arrayElement = false) => d.Type switch
    {
        ColumnType.Null => "NULL",
        ColumnType.String => RenderStringLiteral(d.StrValue!),
        ColumnType.Id => "'" + d.StrValue! + "'",
        ColumnType.Uuid => "'" + d.UuidValue! + "'",
        ColumnType.Bool => d.BoolValue ? "true" : "false",
        ColumnType.Integer64 => d.LongValue.ToString(CultureInfo.InvariantCulture),
        ColumnType.Float64 => RenderFloatDefault(d.FloatValue, float32: false, arrayElement),
        ColumnType.Float32 => RenderFloatDefault(d.FloatValue, float32: true, arrayElement),
        ColumnType.Date or ColumnType.DateTime => "'" + d.IsoValue! + "'",
        ColumnType.Bytes => SqlStringLiteral.QuoteBytes(d.BytesValue ?? []),
        // The typed literal, so the rendered DDL reads the default back exactly, never through a float.
        ColumnType.Numeric => "NUMERIC '" + d.NumericValue! + "'",
        // The typed literal, so the default parses back as a document, not as a string.
        ColumnType.Jsonb => "JSONB " + SqlStringLiteral.Quote(d.JsonValue!),
        ColumnType.Array when !arrayElement => RenderArrayDefault(d),
        _ => null,
    };

    private static string? RenderArrayDefault(ColumnValue array)
    {
        IReadOnlyList<ColumnValue> elements = array.ArrayValues ?? [];
        StringBuilder sb = new("ARRAY[");

        for (int i = 0; i < elements.Count; i++)
        {
            if (RenderDefaultLiteral(elements[i], arrayElement: true) is not { } element)
                return null;

            if (i > 0)
                sb.Append(", ");

            sb.Append(element);
        }

        return sb.Append(']').ToString();
    }

    // 'Infinity', '-Infinity' and 'NaN' have no numeric token. A bare Infinity would read back as a
    // column name.
    private static string RenderFloatDefault(double value, bool float32, bool arrayElement)
    {
        string text = float32
            ? ((float)value).ToString(CultureInfo.InvariantCulture)
            : value.ToString(CultureInfo.InvariantCulture);

        if (double.IsFinite(value))
            return RenderFloatLiteral(text);

        string quoted = "'" + text + "'";
        return arrayElement ? $"CAST({quoted} AS {(float32 ? "FLOAT32" : "FLOAT64")})" : quoted;
    }

    /// <summary>
    /// Renders a string value as a re-parseable single-quoted SQL string literal. Delegates to
    /// <see cref="SqlStringLiteral.Quote"/> so that every value round-trips — including one holding
    /// control characters, a trailing backslash, or both quote characters.
    /// </summary>
    private static string RenderStringLiteral(string value) => SqlStringLiteral.Quote(value);

    /// <summary>
    /// Keeps a rendered float default a float literal. The shortest round-trip text drops the point
    /// from a whole number (<c>5</c>, <c>-0</c>), and the parser reads that text as an INT64. For
    /// <c>5</c> the column type converts it back without loss, but the integer <c>-0</c> is
    /// <c>0</c>: a <c>FLOAT</c> default of <c>-0.0</c> came back as <c>0</c> when a dump replayed the
    /// DDL. A text that already has a point or an exponent stays as it is, and so does a text that
    /// does not end in a digit (<c>NaN</c>, <c>Infinity</c>).
    /// </summary>
    private static string RenderFloatLiteral(string text) =>
        text.AsSpan().IndexOfAny(".Ee") >= 0 || !char.IsAsciiDigit(text[^1]) ? text : text + ".0";

    /// <summary>
    /// Renders <c>SHOW RANGES</c> / <c>SHOW RANGE</c> from spans the caller already resolved.
    ///
    /// <para>The resolved result is passed in rather than read here, for the same reason
    /// <see cref="ShowStatistics"/> takes its snapshot as a parameter: this class keeps its narrow
    /// dependencies — it acquires no storage or Kahuna dependency — and the placement read stays
    /// where it can be awaited before the first row is yielded, so a failure surfaces as a statement
    /// error rather than mid-result.</para>
    ///
    /// <para>Rows come out in the span order the placement carries, which is the ascending ordinal
    /// key order Kahuna's router binary-searches. The <c>span</c> ordinal is the position within the
    /// full key space, so the single-span <c>FOR ROW</c> form reports which span of how many it
    /// found rather than always reporting 1.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowRanges(Queries.ShowRangesResult ranges)
    {
        await Task.CompletedTask;

        ColumnValue relation = new(ColumnType.String, ranges.Relation);
        ColumnValue keySpace = new(ColumnType.String, ranges.KeySpace);
        ColumnValue routing = new(ColumnType.String, ranges.IsKeyRange ? "key_range" : "hash");
        ColumnValue probeKey = ranges.ProbeKey is null
            ? ColumnValue.Null
            : new ColumnValue(ColumnType.String, ranges.ProbeKey);

        foreach (Queries.ShowRangesSpan span in ranges.Spans)
        {
            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
            {
                { "relation",        relation },
                { "key_space",       keySpace },
                { "routing",         routing },
                { "span",            new ColumnValue(ColumnType.Integer64, span.Ordinal) },
                { "start_key",       OptionalString(span.DecodedStartKey) },
                { "end_key",         OptionalString(span.DecodedEndKey) },
                { "raw_start_key",   OptionalString(span.Placement.StartKey) },
                { "raw_end_key",     OptionalString(span.Placement.EndKey) },
                { "partition_id",    new ColumnValue(ColumnType.Integer64, span.Placement.PartitionId) },
                { "generation",      new ColumnValue(ColumnType.Integer64, span.Placement.Generation) },
                // Null leader means unknown, never "leaderless": leadership here is a local belief.
                { "leader",          OptionalString(span.Placement.LeaderEndpoint) },
                { "leader_is_local", new ColumnValue(ColumnType.Bool, span.Placement.LeaderIsLocal) },
                { "hosted_locally",  new ColumnValue(ColumnType.Bool, span.Placement.HostedLocally) },
                // Empty means legacy full replication — every roster node hosts the partition — not
                // "no replicas". Rendered as an empty string rather than NULL so the two stay
                // distinguishable from a column that was never populated.
                { "replicas",        new ColumnValue(ColumnType.String, string.Join(",", span.Placement.ReplicaEndpoints)) },
                { "probe_key",       probeKey },
            });
        }
    }

    private static ColumnValue OptionalString(string? value) =>
        value is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, value);

    /// <summary>
    /// Turns the partition rows that <see cref="Queries.ShowPartitionsReader"/> read into result rows,
    /// in the order the reader gives (the system partition first, then ascending id).
    ///
    /// <para>Node-local: <paramref name="node"/> labels every row with the endpoint of the node that
    /// answers, the same rule as <see cref="ShowEngineStats"/>. The values are that node's view.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowPartitions(IReadOnlyList<Queries.ShowPartitionsRow> rows, string node)
    {
        await Task.CompletedTask;

        ColumnValue nodeValue = new(ColumnType.String, node);
        ColumnValue systemKind = new(ColumnType.String, "system");
        ColumnValue dataKind = new(ColumnType.String, "data");

        foreach (Queries.ShowPartitionsRow partition in rows)
        {
            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(24, StringComparer.OrdinalIgnoreCase)
            {
                { "node",               nodeValue },
                { "partition_id",       new ColumnValue(ColumnType.Integer64, (long)partition.PartitionId) },
                { "kind",               partition.IsSystem ? systemKind : dataKind },
                { "state",              new ColumnValue(ColumnType.String, partition.State) },
                { "routing",            OptionalString(partition.Routing) },
                { "hash_start",         OptionalLong(partition.HashStart) },
                { "hash_end",           OptionalLong(partition.HashEnd) },
                { "generation",         OptionalLong(partition.Generation) },
                // Null leader means unknown, never "leaderless": leadership here is a local belief.
                { "leader",             OptionalString(partition.Leader) },
                { "leader_source",      OptionalString(partition.LeaderSource) },
                { "leader_is_local",    new ColumnValue(ColumnType.Bool, partition.LeaderIsLocal) },
                { "hosted_locally",     new ColumnValue(ColumnType.Bool, partition.HostedLocally) },
                { "term",               OptionalLong(partition.Term) },
                { "commit_index",       OptionalLong(partition.CommitIndex) },
                { "replication_factor", OptionalLong(partition.ReplicationFactor) },
                // Empty means legacy full replication, not "no replicas". An empty string, not NULL,
                // as in SHOW RANGES.
                { "voters",             new ColumnValue(ColumnType.String, partition.Voters) },
                { "learners",           new ColumnValue(ColumnType.String, partition.Learners) },
                { "removing",           new ColumnValue(ColumnType.String, partition.Removing) },
                { "awaiting_placement", new ColumnValue(ColumnType.Bool, partition.AwaitingPlacement) },
                { "log_ops_per_sec",    Float(partition.LogOpsPerSecond) },
                { "wal_queue_depth",    OptionalLong(partition.WalQueueDepth) },
                { "commit_wait_ms",     Float(partition.CommitWaitMs) },
                { "max_follower_lag",   OptionalLong(partition.MaxFollowerLag) },
                { "stalled_followers",  OptionalLong(partition.StalledFollowers) },
            });
        }
    }

    /// <summary>
    /// Turns the roster entries that <see cref="Queries.ShowClusterMembersReader"/> read into result
    /// rows, in roster order.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ShowClusterMembers(IReadOnlyList<Queries.ShowClusterMembersRow> rows)
    {
        await Task.CompletedTask;

        foreach (Queries.ShowClusterMembersRow member in rows)
        {
            yield return new QueryResultRow(default, new Dictionary<string, ColumnValue>(4, StringComparer.OrdinalIgnoreCase)
            {
                { "node_id",        OptionalLong(member.NodeId) },
                { "endpoint",       new ColumnValue(ColumnType.String, member.Endpoint) },
                { "role",           new ColumnValue(ColumnType.String, member.Role) },
                { "joined_version", new ColumnValue(ColumnType.Integer64, member.JoinedVersion) },
            });
        }
    }

    private static ColumnValue OptionalLong(long? value) =>
        value is null ? ColumnValue.Null : new ColumnValue(ColumnType.Integer64, value.Value);
}
