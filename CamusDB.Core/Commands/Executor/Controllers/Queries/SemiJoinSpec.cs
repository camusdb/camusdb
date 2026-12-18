/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// A semi or anti join lifted out of a top-level conjunct of a WHERE: <c>x IN (SELECT c FROM t …)</c>
/// and <c>x NOT IN (…)</c> by <see cref="SemiJoinAnalyzer"/>, and a correlated <c>EXISTS</c> or
/// <c>NOT EXISTS</c> with at least one equality key by <see cref="ExistsSubqueryPreparer"/>. The
/// conjunct is removed from the WHERE, and the planner puts a
/// <see cref="CamusDB.Core.CommandsExecutor.Models.Plans.SemiJoinNode"/> above the plan of the outer
/// query: above the scan of a single-table query, above the join tree of a join.
///
/// <para>A spec holds no state of an execution: the executor keeps the hash table, the spill files and
/// the facts about the inner side in locals, and the resolvers are frozen. A statement with specs is
/// never stored in the bound-query cache.</para>
/// </summary>
/// <param name="Mode">The kind; see <see cref="SemiJoinMode"/> for the NULL rules.</param>
/// <param name="InnerTable">The one table the subquery reads.</param>
/// <param name="Keys">The equality keys, at least one: an outer column and the inner column equal to it.</param>
/// <param name="InnerIndex">
/// A readable index whose first key column is the inner column of the one key
/// (<see cref="SemiJoinAnalyzer.CanProbe"/>), or null. It makes the index lookup method possible; the
/// planner chooses between it and the hash method by cost.
/// </param>
/// <param name="InnerFilter">The conjuncts of the subquery's WHERE that read only the inner table, or null.</param>
/// <param name="InnerResolver">
/// The name scope of the inner SELECT alone: its one table under its alias. <see cref="InnerFilter"/>
/// evaluates with it against the decoded inner row, which is keyed by bare column names. Frozen.
/// </param>
/// <param name="InnerRequiredColumns">
/// The inner columns a read decodes: the key columns, and every column that the filter and the
/// residual condition read, as bare names.
/// </param>
/// <param name="InnerKeyNotNull">
/// True when no inner key can be NULL (each inner key column is NOT NULL), so
/// <see cref="SemiJoinMode.NullAwareAnti"/> skips the search for a NULL inner key.
/// </param>
/// <param name="Residual">
/// The conjuncts of an EXISTS body's WHERE that read both the inner and the outer row, tested for each
/// pair whose keys match; null when there are none. IN and NOT IN have none.
/// </param>
/// <param name="OuterColumns">
/// Every outer column the node reads: the key columns and the outer columns of the residual. The
/// scan of the outer query must decode them, because the conjunct that read them left the WHERE.
/// </param>
public sealed record SemiJoinSpec(
    SemiJoinMode Mode,
    TableDescriptor InnerTable,
    IReadOnlyList<SemiJoinKey> Keys,
    TableIndexSchema? InnerIndex,
    NodeAst? InnerFilter,
    QueryRowNameResolver InnerResolver,
    IReadOnlySet<string> InnerRequiredColumns,
    bool InnerKeyNotNull,
    SemiJoinResidual? Residual,
    IReadOnlyList<SemiJoinOuterColumn> OuterColumns)
{
    /// <summary>
    /// True when the inner table of the subquery carries <c>@{FORCE_INDEX=...}</c> naming
    /// <see cref="InnerIndex"/>: the node then runs as an index lookup whatever the cost model says.
    /// </summary>
    public bool InnerIndexForced { get; init; }

    /// <summary>
    /// The layout of <see cref="InnerTable"/> that the names of the subquery were resolved against
    /// (<see cref="BoundTableSource.Layout"/>). The executor decodes the inner rows with it.
    /// </summary>
    internal TableLayout InnerLayout { get; init; } = InnerTable.Schema.Layout;

    /// <summary>
    /// The key of an outer row for each key of the spec: the bare column name in the row of a
    /// single-table query, <c>{alias}.{column}</c> in the row of a join.
    /// </summary>
    public string[] OuterRowKeys(bool qualified)
    {
        string[] keys = new string[Keys.Count];

        for (int i = 0; i < keys.Length; i++)
            keys[i] = Keys[i].Outer.RowKey(qualified);

        return keys;
    }

    /// <summary>The inner key columns, as bare names, in the order of <see cref="Keys"/>.</summary>
    public string[] InnerKeyColumns()
    {
        string[] columns = new string[Keys.Count];

        for (int i = 0; i < columns.Length; i++)
            columns[i] = Keys[i].InnerColumn;

        return columns;
    }
}

/// <summary>One equality key of a <see cref="SemiJoinSpec"/>: <c>outer = inner</c>.</summary>
/// <param name="Outer">The outer column.</param>
/// <param name="InnerColumn">The inner column, as a bare name.</param>
/// <param name="OuterTable">The table of the outer column. The cost model reads its statistics.</param>
public sealed record SemiJoinKey(SemiJoinOuterColumn Outer, string InnerColumn, TableDescriptor OuterTable);

/// <summary>
/// A column of the outer query that a semi or anti join reads.
/// </summary>
/// <param name="Alias">
/// The alias of the outer table that holds it. Null only for the outer table of a single-table
/// query, whose rows use bare names. A spec for a join always carries the alias.
/// </param>
/// <param name="Column">The column, as a bare name.</param>
public sealed record SemiJoinOuterColumn(string? Alias, string Column)
{
    /// <summary>The key of the column in an outer row: bare in a single-table row, qualified in a join row.</summary>
    public string RowKey(bool qualified) =>
        qualified && Alias is not null ? QueryRowNameResolver.FormatQualifiedKey(Alias, Column) : Column;
}

/// <summary>
/// The residual condition of a lifted EXISTS: the conjuncts that read both the inner and the outer
/// row. It evaluates against the row <see cref="CorrelatedRowMerger.MergeForEvaluation"/> builds, with
/// the resolver of the fast EXISTS form, so a name resolves to the inner query first, as it did on the
/// per-row path.
/// </summary>
/// <param name="Condition">The conjuncts, joined with AND.</param>
/// <param name="RowNames">The combined resolver: the inner source first, then the outer sources. Frozen.</param>
/// <param name="InnerSource">The bound inner table, which names the inner half of the merged row.</param>
/// <param name="OuterSources">The bound tables of the outer query.</param>
/// <param name="OuterDerivedSources">The bound derived tables of the outer query.</param>
public sealed record SemiJoinResidual(
    NodeAst Condition,
    QueryRowNameResolver RowNames,
    BoundTableSource InnerSource,
    IReadOnlyList<BoundTableSource> OuterSources,
    IReadOnlyList<BoundDerivedTableSource> OuterDerivedSources);
