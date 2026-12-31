
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;

namespace CamusDB.Core.CommandsExecutor.Models.Queries;

/// <summary>
/// Resolves column references against bound query sources for validation and row lookup.
/// </summary>
public sealed class QueryRowNameResolver : IExpressionTypeRecorder
{
    private readonly IReadOnlyList<BoundTableSource> sources;

    private readonly IReadOnlyList<BoundDerivedTableSource> derivedSources;

    private readonly Dictionary<string, BoundTableSource> aliasToSource;

    private readonly Dictionary<string, BoundDerivedTableSource> aliasToDerived;

    private readonly Dictionary<string, List<string>> columnNameToAliases;

    /// <summary>
    /// Memoizes the pure mapping from an identifier to its resolved row-lookup key. The result is a
    /// function only of this resolver's fixed sources and the identifier text, both constant for the
    /// life of the query, yet <see cref="ResolveRowLookupKey"/> is invoked once per scanned row per
    /// identifier occurrence on the hot predicate path — recomputing it re-runs the qualified split,
    /// the linear column scan, and key formatting on every row. Caching successful resolutions
    /// collapses all of that to one dictionary probe. Only successes are stored: the three failure
    /// modes throw, so a repeated bad identifier must re-throw the same exception rather than read a
    /// cached result. Safe as a plain <see cref="Dictionary{TKey,TValue}"/> because of a two-phase
    /// life cycle: while the resolver belongs to a single binding pass it is touched by one thread
    /// only, and once <see cref="FreezeForSharedReuse"/> marks it shared the dictionary is never
    /// written again — concurrent executions then read it lock-free.
    /// </summary>
    private readonly Dictionary<string, string> lookupKeyMemo = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// True once this resolver is published for reuse across concurrent executions of a cached
    /// statement. From that point the memo dictionary is read-only: an identifier that was not
    /// resolved during binding is recomputed on every call instead of being stored, because a
    /// concurrent write to a plain dictionary would corrupt it. Binding resolves every identifier
    /// the statement references, so in practice every post-freeze lookup hits the memo.
    /// </summary>
    private bool frozen;

    /// <summary>
    /// The result type of each CASE, COALESCE, IFNULL and IF node of the bound statement, recorded by
    /// <see cref="Controllers.Queries.ConditionalResultTypes.CheckQuery"/> while the statement binds.
    /// It lives here, on the binding, and not on the node: the parse cache shares one tree between
    /// executions on other schemas, where a column in the expression can have another type. Keyed by
    /// node identity. Null until the first record, so a statement without such an expression pays one
    /// null check per evaluation. Written only before <see cref="FreezeForSharedReuse"/>, as the memo
    /// above is, so concurrent executions read it lock-free.
    /// </summary>
    private Dictionary<SQLParser.NodeAst, ExpressionType>? conditionalResultTypes;

    /// <summary>
    /// The element type of each <c>ARRAY[…]</c> node of the bound statement, recorded while the
    /// statement binds (<see cref="Controllers.Queries.ArrayLiteralTypes"/>). It is kept here, and not on
    /// the node, for the same reason as <see cref="conditionalResultTypes"/>. The type can be partial:
    /// an element whose type only its value shows is combined in when the array is evaluated. It is a
    /// separate map because it holds the type of an element, and the map above holds the type of the
    /// node itself.
    /// </summary>
    private Dictionary<SQLParser.NodeAst, ExpressionType>? arrayElementTypes;

    public QueryRowNameResolver(
        IReadOnlyList<BoundTableSource> sources,
        IReadOnlyList<BoundDerivedTableSource>? derivedSources = null)
    {
        this.sources = sources;
        this.derivedSources = derivedSources ?? Array.Empty<BoundDerivedTableSource>();
        aliasToSource = new Dictionary<string, BoundTableSource>(StringComparer.OrdinalIgnoreCase);
        aliasToDerived = new Dictionary<string, BoundDerivedTableSource>(StringComparer.OrdinalIgnoreCase);
        columnNameToAliases = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);

        RegisterSources(sources, this.derivedSources);
    }

    /// <summary>
    /// A resolver for a nested query that can read an outer query. A bare name or an alias resolves to
    /// the nearest query that has it, so a column that both queries have is not ambiguous, as in
    /// PostgreSQL. <paramref name="sources"/> and <paramref name="derivedSources"/> hold the nested
    /// query's sources first and then the outer sources, and the first
    /// <paramref name="nestedSourceCount"/> and <paramref name="nestedDerivedCount"/> belong to the nested
    /// query. Row keys are always qualified, because more than one source is in scope.
    ///
    /// <para>An outer source whose alias the nested query also declares is hidden for a qualified name,
    /// but not for a bare one: in <c>FROM r x WHERE EXISTS (SELECT 1 FROM r2 x WHERE s = 'a')</c> the
    /// name <c>x.s</c> reads the inner <c>x</c>, and the bare <c>s</c>, which <c>r2</c> does not have,
    /// reads the outer <c>x</c>. Its row key is <c>x.s</c> too, which the inner row does not hold.</para>
    /// </summary>
    internal QueryRowNameResolver(
        IReadOnlyList<BoundTableSource> sources,
        IReadOnlyList<BoundDerivedTableSource> derivedSources,
        int nestedSourceCount,
        int nestedDerivedCount)
    {
        this.sources = sources;
        this.derivedSources = derivedSources;
        aliasToSource = new Dictionary<string, BoundTableSource>(StringComparer.OrdinalIgnoreCase);
        aliasToDerived = new Dictionary<string, BoundDerivedTableSource>(StringComparer.OrdinalIgnoreCase);
        columnNameToAliases = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);

        RegisterSources(sources.Take(nestedSourceCount), derivedSources.Take(nestedDerivedCount));

        HashSet<string> nestedNames = new(columnNameToAliases.Keys, StringComparer.OrdinalIgnoreCase);
        HashSet<string> nestedAliases = new(aliasToSource.Keys.Concat(aliasToDerived.Keys), StringComparer.OrdinalIgnoreCase);

        foreach (BoundTableSource source in sources.Skip(nestedSourceCount))
        {
            if (!nestedAliases.Contains(source.Alias) && !aliasToSource.TryAdd(source.Alias, source))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Duplicate alias '{source.Alias}'");

            foreach (TableColumnSchema column in source.Layout.Columns ?? [])
                if (SchemaElementStateRules.IsReadable(column) && !nestedNames.Contains(column.Name))
                    RegisterColumnAlias(column.Name, source.Alias);
        }

        foreach (BoundDerivedTableSource source in derivedSources.Skip(nestedDerivedCount))
        {
            if (!nestedAliases.Contains(source.Alias) && !aliasToDerived.TryAdd(source.Alias, source))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Duplicate alias '{source.Alias}'");

            foreach (DerivedColumnSchema column in source.Columns)
                if (!nestedNames.Contains(column.Name))
                    RegisterColumnAlias(column.Name, source.Alias);
        }
    }

    /// <summary>
    /// True for a resolver of <see cref="ForRowKeys"/>. It has no sources, and each name is its own row key.
    /// </summary>
    private readonly bool namesAreRowKeys;

    private QueryRowNameResolver()
        : this([]) => namesAreRowKeys = true;

    /// <summary>
    /// A resolver for a tree that reads a row by the names the tree holds, such as an expression over
    /// aggregates whose aggregate calls are placeholders
    /// (<see cref="Controllers.Queries.QueryAggregateExtractor"/>). No table has a placeholder as a column,
    /// so the resolver of the query would refuse it. This one exists to carry the types that the binding
    /// recorded, because the rewritten tree has nodes of its own.
    /// </summary>
    internal static QueryRowNameResolver ForRowKeys() => new();

    private void RegisterSources(IEnumerable<BoundTableSource> tables, IEnumerable<BoundDerivedTableSource> derived)
    {
        foreach (BoundTableSource source in tables)
        {
            if (!aliasToSource.TryAdd(source.Alias, source))
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Duplicate alias '{source.Alias}'");
            }

            foreach (TableColumnSchema column in source.Layout.Columns ?? [])
            {
                if (!SchemaElementStateRules.IsReadable(column))
                    continue;

                RegisterColumnAlias(column.Name, source.Alias);
            }
        }

        foreach (BoundDerivedTableSource source in derived)
        {
            if (!aliasToDerived.TryAdd(source.Alias, source))
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Duplicate alias '{source.Alias}'");
            }

            foreach (DerivedColumnSchema column in source.Columns)
                RegisterColumnAlias(column.Name, source.Alias);
        }
    }

    /// <summary>
    /// Validates that a column reference exists and is not ambiguous. Used during binding.
    /// </summary>
    public void ValidateColumnReference(string identifier)
    {
        _ = ResolveRowLookupKey(identifier);
    }

    /// <summary>
    /// Maps a parsed column reference to the dictionary key used when reading a row.
    /// Single base-table scans store unqualified keys; joins and derived-table execution use
    /// qualified keys per <see cref="BoundRow"/>.
    /// </summary>
    public string ResolveRowLookupKey(string identifier)
    {
        if (lookupKeyMemo.TryGetValue(identifier, out string? cachedKey))
            return cachedKey;

        if (namesAreRowKeys)
            return identifier;

        string lookupKey = TrySplitQualified(identifier, out string alias, out string columnName)
            ? ResolveQualifiedColumn(alias, columnName, identifier)
            : ResolveUnqualifiedColumn(columnName: identifier);

        // Cache successes only. The failure modes above throw before reaching here, so a repeated
        // bad identifier keeps re-throwing the same exception instead of returning a stale result.
        // A frozen resolver is shared by concurrent executions, so it must not write to the memo;
        // it returns the recomputed key instead.
        if (!frozen)
            lookupKeyMemo[identifier] = lookupKey;
        return lookupKey;
    }

    /// <summary>
    /// The alias of the one source that a bare column name reads, by the rule of
    /// <see cref="ResolveRowLookupKey"/>. False when no source has the column or more than one has it;
    /// <see cref="ResolveRowLookupKey"/> throws for those names.
    ///
    /// <para><see cref="Controllers.Queries.JoinPredicateQualifier"/> uses the alias to write
    /// <c>alias.column</c> in place of the bare name, so the join planner reads the source of a
    /// column from its text.</para>
    /// </summary>
    internal bool TryGetBareColumnOwner(string columnName, out string alias)
    {
        if (columnNameToAliases.TryGetValue(columnName, out List<string>? aliases) && aliases.Count == 1)
        {
            alias = aliases[0];
            return true;
        }

        alias = "";
        return false;
    }

    /// <summary>
    /// Marks this resolver as shared: from now on the lookup memo is read-only. Call it after binding
    /// has resolved every identifier the statement references, and before another thread gets the
    /// resolver: the bound-query cache, whose internal lock makes the memo contents visible to every
    /// later reader, or the range readers of a table scan, which start after the call. A second call
    /// does nothing.
    /// </summary>
    internal void FreezeForSharedReuse() => frozen = true;

    /// <summary>
    /// Records the result type of a conditional node while the statement binds. Ignored once the
    /// resolver is frozen, since a frozen resolver is shared and must not be written.
    /// </summary>
    internal void RecordConditionalResultType(SQLParser.NodeAst node, ExpressionType resultType)
    {
        if (frozen)
            return;

        (conditionalResultTypes ??= new(ReferenceEqualityComparer.Instance))[node] = resultType;
    }

    /// <summary>
    /// True when the binding recorded a type for any node of the statement. A query fragment of such a
    /// statement needs a peer that reads types (<see cref="QueryFragmentRequest.FormatVersionFor"/>).
    /// </summary>
    internal bool HasExpressionTypes => conditionalResultTypes is not null || arrayElementTypes is not null;

    /// <summary>The result type the binding recorded for <paramref name="node"/>, if any.</summary>
    internal bool TryGetConditionalResultType(SQLParser.NodeAst node, out ExpressionType resultType)
    {
        if (conditionalResultTypes is { } recorded && recorded.TryGetValue(node, out resultType))
            return true;

        resultType = default;
        return false;
    }

    /// <summary>
    /// Records the element type of an <c>ARRAY[…]</c> node while the statement binds. Ignored once the
    /// resolver is frozen, since a frozen resolver is shared and must not be written.
    /// </summary>
    internal void RecordArrayElementType(SQLParser.NodeAst node, ExpressionType elementType)
    {
        if (frozen)
            return;

        (arrayElementTypes ??= new(ReferenceEqualityComparer.Instance))[node] = elementType;
    }

    void IExpressionTypeRecorder.RecordConditionalResultType(SQLParser.NodeAst node, ExpressionType resultType) =>
        RecordConditionalResultType(node, resultType);

    void IExpressionTypeRecorder.RecordArrayElementType(SQLParser.NodeAst node, ExpressionType elementType) =>
        RecordArrayElementType(node, elementType);

    /// <summary>The element type the binding recorded for the <c>ARRAY[…]</c> node <paramref name="node"/>, if any.</summary>
    internal bool TryGetArrayElementType(SQLParser.NodeAst node, out ExpressionType elementType)
    {
        if (arrayElementTypes is { } recorded && recorded.TryGetValue(node, out elementType))
            return true;

        elementType = default;
        return false;
    }

    public static string FormatQualifiedKey(string alias, string columnName) =>
        $"{alias}.{columnName}";

    private string ResolveQualifiedColumn(string alias, string columnName, string originalIdentifier)
    {
        if (aliasToSource.TryGetValue(alias, out BoundTableSource? source))
        {
            if (!SourceHasColumn(source, columnName))
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.UnknownColumn,
                    $"Unknown column: {originalIdentifier}");
            }

            return QualifiedLookupKey(columnName, originalIdentifier);
        }

        if (aliasToDerived.TryGetValue(alias, out BoundDerivedTableSource? derived))
        {
            // A derived column can keep its cell under a key that is not its name (a * over a join
            // keeps the qualified key of the source column), so the key comes from the column.
            string rowKey = derived.RowKeyOf(columnName, originalIdentifier);

            return UsesQualifiedRowKeys() ? FormatQualifiedKey(alias, rowKey) : rowKey;
        }

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"Unknown alias '{alias}'");
    }

    /// <summary>
    /// Lookup key for an already-qualified <c>alias.column</c> reference. When the query uses
    /// qualified row keys, the incoming identifier is already the <c>alias.column</c> form, so it is
    /// returned as-is instead of rebuilding an equal string via <see cref="FormatQualifiedKey"/>.
    /// The returned key is consumed against case-insensitive row dictionaries, so any difference in
    /// case between the SQL text and the schema's stored column name resolves correctly. A single
    /// base table stores bare column keys, so it returns the already-split column name.
    /// </summary>
    private string QualifiedLookupKey(string columnName, string originalIdentifier) =>
        UsesQualifiedRowKeys() ? originalIdentifier : columnName;

    private string ResolveUnqualifiedColumn(string columnName)
    {
        if (!columnNameToAliases.TryGetValue(columnName, out List<string>? aliases) || aliases.Count == 0)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.UnknownColumn,
                $"Unknown column: {columnName}");
        }

        if (aliases.Count > 1)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Ambiguous column: {columnName}");
        }

        string alias = aliases[0];

        if (!aliasToSource.ContainsKey(alias) && aliasToDerived.TryGetValue(alias, out BoundDerivedTableSource? derived))
            return FormatLookupKey(alias, derived.RowKeyOf(columnName, columnName));

        return FormatLookupKey(alias, columnName);
    }

    private string FormatLookupKey(string alias, string columnName)
    {
        if (UsesQualifiedRowKeys())
            return FormatQualifiedKey(alias, columnName);

        return columnName;
    }

    /// <summary>
    /// Whether row dictionaries use qualified alias.column keys for this query shape.
    /// </summary>
    internal bool UsesQualifiedRowKeys()
    {
        if (sources.Count == 1 && derivedSources.Count == 0)
            return false;

        if (sources.Count == 0 && derivedSources.Count == 1)
            return false;

        return true;
    }

    private void RegisterColumnAlias(string columnName, string alias)
    {
        if (!columnNameToAliases.TryGetValue(columnName, out List<string>? aliases))
            columnNameToAliases[columnName] = aliases = new();

        aliases.Add(alias);
    }

    private static bool SourceHasColumn(BoundTableSource source, string columnName)
    {
        foreach (TableColumnSchema column in source.Layout.Columns ?? [])
        {
            if (string.Equals(column.Name, columnName, StringComparison.OrdinalIgnoreCase) && SchemaElementStateRules.IsReadable(column))
                return true;
        }

        return false;
    }

    private static bool TrySplitQualified(string identifier, out string alias, out string columnName)
    {
        int dotIndex = identifier.IndexOf('.');

        if (dotIndex <= 0 || dotIndex >= identifier.Length - 1)
        {
            alias = "";
            columnName = identifier;
            return false;
        }

        alias = identifier[..dotIndex];
        columnName = identifier[(dotIndex + 1)..];
        return true;
    }
}
