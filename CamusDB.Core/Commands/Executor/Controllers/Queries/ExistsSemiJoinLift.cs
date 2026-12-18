/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Turns a correlated <c>EXISTS</c> or <c>NOT EXISTS</c> conjunct of a WHERE into a
/// <see cref="SemiJoinSpec"/>, so it runs as a semi or anti join with one read of the inner table
/// instead of one read for each outer row. <see cref="ExistsSubqueryPreparer"/> calls it with the body
/// already prepared in the fast form (<see cref="CorrelatedExistsScan"/>): one inner table, only FROM
/// and WHERE decide the answer, no subquery in the WHERE.
///
/// <para>The conjuncts of the body's WHERE split into three parts:
/// <list type="bullet">
/// <item>equality keys <c>inner.c = outer.k</c>, both sides bare column names, with the same declared
/// type: a key compares as a hash key, which equals only a value of the same type;</item>
/// <item>a filter that reads only the inner table (and parameters), applied when the inner table is
/// read;</item>
/// <item>a residual condition that reads the outer row, tested for each pair whose keys match. A key
/// candidate whose types differ stays here, where it compares by the rule of <c>=</c>.</item>
/// </list>
/// A body with no equality key keeps the per-row path. So does one whose outer names reach a derived
/// table of the outer query, because the row keys of a derived table differ from its column names.</para>
///
/// <para>A name is outer when <see cref="SubqueryScopeAnalyzer"/> found it outer: a name both queries
/// have is the inner column, by the scope rule of SQL.</para>
/// </summary>
internal static class ExistsSemiJoinLift
{
    /// <summary>
    /// The spec for <paramref name="scan"/>, or null when the body has no equality key or an outer name
    /// is not a column of an outer base table.
    /// </summary>
    /// <param name="scan">The body in the fast form.</param>
    /// <param name="negated">True for <c>NOT EXISTS</c>.</param>
    /// <param name="outerReferences">The texts of the body's names that resolve to the outer query.</param>
    public static SemiJoinSpec? TryBuild(CorrelatedExistsScan scan, bool negated, IReadOnlySet<string> outerReferences)
    {
        if (scan.InnerWhere is null || scan.InnerBound.Sources.Count != 1 || scan.InnerBound.DerivedSources.Count != 0)
            return null;

        // The body runs for each outer row, so a volatile function gives a new value for each pair of
        // rows. A join evaluates the inner filter once for each inner row, so it would change the answer.
        if (ScalarFunctionEvaluator.ContainsVolatileFunction(scan.InnerWhere))
            return null;

        BoundTableSource innerSource = scan.InnerBound.Sources[0];
        TableDescriptor innerTable = innerSource.Table;
        QueryRowNameResolver innerResolver = new([innerSource]);

        List<NodeAst> conjuncts = [];
        ExpressionChains.Flatten(scan.InnerWhere, NodeType.ExprAnd, conjuncts);

        List<SemiJoinKey> keys = [];
        List<NodeAst> filter = [];
        List<NodeAst> residual = [];
        HashSet<string> innerRequired = new(StringComparer.OrdinalIgnoreCase);
        List<SemiJoinOuterColumn> outerColumns = [];
        HashSet<string> references = new(StringComparer.Ordinal);

        foreach (NodeAst conjunct in conjuncts)
        {
            references.Clear();
            QueryExpressionWalker.CollectColumnReferences(conjunct, references);

            bool readsOuter = false;

            foreach (string reference in references)
            {
                if (outerReferences.Contains(reference))
                {
                    readsOuter = true;
                    continue;
                }

                // Every other name is an inner column, which the read of the inner table must decode.
                if (!TryInnerColumn(innerResolver, reference, out string innerColumn))
                    return null;

                innerRequired.Add(innerColumn);
            }

            if (!readsOuter)
            {
                filter.Add(conjunct);
                continue;
            }

            foreach (string reference in references)
            {
                if (!outerReferences.Contains(reference))
                    continue;

                SemiJoinOuterColumn? outer = ResolveOuter(reference, scan.OuterSources, scan.OuterDerivedSources, out _);
                if (outer is null)
                    return null;

                AddOnce(outerColumns, outer);
            }

            if (TryKey(conjunct, innerResolver, innerTable, outerReferences, scan, out SemiJoinKey? key))
            {
                keys.Add(key!);
                continue;
            }

            residual.Add(conjunct);
        }

        if (keys.Count == 0)
            return null;

        string? forcedIndex = innerSource.Source.ForcedIndexName;
        TableIndexSchema? innerIndex = null;

        if (keys.Count == 1)
        {
            if (!SemiJoinAnalyzer.TryInnerIndex(innerTable, keys[0].InnerColumn, forcedIndex, out innerIndex))
                return null;
        }
        else if (forcedIndex is not null)
        {
            // A lookup probes the first key column of an index with one value, so a hint over a body
            // with more keys keeps the per-row path.
            return null;
        }

        bool innerKeyNotNull = true;
        foreach (SemiJoinKey key in keys)
            innerKeyNotNull &= SemiJoinAnalyzer.IsColumnNotNull(innerTable, key.InnerColumn);

        SemiJoinResidual? residualCondition = residual.Count == 0
            ? null
            : new SemiJoinResidual(
                ExpressionChains.Combine(NodeType.ExprAnd, residual)!,
                scan.RowNames,
                innerSource,
                scan.OuterSources,
                scan.OuterDerivedSources);

        innerResolver.FreezeForSharedReuse();

        return new SemiJoinSpec(
            negated ? SemiJoinMode.Anti : SemiJoinMode.Semi,
            innerTable,
            keys,
            innerIndex,
            ExpressionChains.Combine(NodeType.ExprAnd, filter),
            innerResolver,
            innerRequired,
            innerKeyNotNull,
            residualCondition,
            outerColumns)
        {
            InnerIndexForced = forcedIndex is not null,
            InnerLayout = innerSource.Layout,
        };
    }

    /// <summary>
    /// True when <paramref name="conjunct"/> is <c>inner.c = outer.k</c> (either order) with two bare
    /// column names of the same declared type.
    /// </summary>
    private static bool TryKey(
        NodeAst conjunct,
        QueryRowNameResolver innerResolver,
        TableDescriptor innerTable,
        IReadOnlySet<string> outerReferences,
        CorrelatedExistsScan scan,
        out SemiJoinKey? key)
    {
        key = null;

        if (conjunct.nodeType != NodeType.ExprEquals
            || conjunct.leftAst is not { nodeType: NodeType.Identifier, yytext: string left }
            || conjunct.rightAst is not { nodeType: NodeType.Identifier, yytext: string right })
            return false;

        bool leftOuter = outerReferences.Contains(left);
        bool rightOuter = outerReferences.Contains(right);

        if (leftOuter == rightOuter)
            return false;

        string innerName = leftOuter ? right : left;
        string outerName = leftOuter ? left : right;

        if (!TryInnerColumn(innerResolver, innerName, out string innerColumn))
            return false;

        SemiJoinOuterColumn? outer = ResolveOuter(outerName, scan.OuterSources, scan.OuterDerivedSources, out TableDescriptor? outerTable);
        if (outer is null || outerTable is null)
            return false;

        ColumnType? innerType = SemiJoinAnalyzer.ColumnTypeOf(innerTable, innerColumn);
        ColumnType? outerType = SemiJoinAnalyzer.ColumnTypeOf(outerTable, outer.Column);

        if (innerType is null || outerType is null || innerType != outerType)
            return false;

        key = new SemiJoinKey(outer, innerColumn, outerTable);
        return true;
    }

    private static bool TryInnerColumn(QueryRowNameResolver innerResolver, string reference, out string column)
    {
        try
        {
            column = innerResolver.ResolveRowLookupKey(reference);
            return true;
        }
        catch (CamusDBException)
        {
            column = "";
            return false;
        }
    }

    /// <summary>
    /// The outer base-table column that <paramref name="reference"/> names: a qualified name by its alias,
    /// a bare name by the one outer source that has the column. Null when it names a column of a derived
    /// table, or no single column.
    /// </summary>
    private static SemiJoinOuterColumn? ResolveOuter(
        string reference,
        IReadOnlyList<BoundTableSource> outerTables,
        IReadOnlyList<BoundDerivedTableSource> outerDerived,
        out TableDescriptor? table)
    {
        table = null;

        int dot = reference.LastIndexOf('.');
        string? qualifier = dot > 0 ? reference[..dot] : null;
        string column = dot > 0 ? reference[(dot + 1)..] : reference;

        SemiJoinOuterColumn? found = null;

        foreach (BoundTableSource source in outerTables)
        {
            if (qualifier is not null && !source.Alias.Equals(qualifier, StringComparison.OrdinalIgnoreCase))
                continue;

            if (SemiJoinAnalyzer.ColumnTypeOf(source.Table, column) is null)
                continue;

            if (found is not null)
                return null;

            found = new SemiJoinOuterColumn(source.Alias, column);
            table = source.Table;
        }

        foreach (BoundDerivedTableSource source in outerDerived)
        {
            if (qualifier is not null && !source.Alias.Equals(qualifier, StringComparison.OrdinalIgnoreCase))
                continue;

            foreach (DerivedColumnSchema derivedColumn in source.Columns)
            {
                if (derivedColumn.Name.Equals(column, StringComparison.OrdinalIgnoreCase))
                    return null;
            }
        }

        return found;
    }

    private static void AddOnce(List<SemiJoinOuterColumn> columns, SemiJoinOuterColumn column)
    {
        foreach (SemiJoinOuterColumn existing in columns)
        {
            if (string.Equals(existing.Alias, column.Alias, StringComparison.OrdinalIgnoreCase)
                && existing.Column.Equals(column.Column, StringComparison.OrdinalIgnoreCase))
                return;
        }

        columns.Add(column);
    }
}
