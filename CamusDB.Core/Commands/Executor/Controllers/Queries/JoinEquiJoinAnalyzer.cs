
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Detects equi-join patterns in join ON clauses for index-nested-loop and
/// hash/merge join. <c>TryMatch</c> requires an index; <see cref="TryExtractEquiKeys"/>
/// does not.
///
/// <para>Both sides of a key must have the same declared type. The hash table, the merge order and
/// the index key all treat two values of different types as unequal, but the evaluator does not:
/// INT64 equals NUMERIC exactly, INT64 equals FLOAT64 by value, and a STRING operand converts to a
/// UUID or an object id. A mixed pair taken as a key would drop the matches the evaluator finds, so
/// such a conjunct is not a key; the join keeps it in the ON predicate and the nested loop evaluates
/// it. When a type cannot be resolved (a derived column typed NULL), the pair is kept as a key, as
/// before.</para>
/// </summary>
internal static class JoinEquiJoinAnalyzer
{
    /// <summary>
    /// Extracts every equi-key pair from <paramref name="onPredicate"/>: <c>left.col = right.col</c>,
    /// and an equality whose sides are expressions of one side each (<see cref="TryMatchExpressionConjunct"/>),
    /// without requiring an index on the right side. Used by hash join and merge join.
    /// </summary>
    public static bool TryExtractEquiKeys(
        BoundJoinRightSource rightSource,
        NodeAst onPredicate,
        BoundSelectQuery bound,
        out IReadOnlyList<JoinEquiKeyPair> keyPairs)
    {
        List<JoinEquiKeyPair> pairs = [];
        List<NodeAst> conjuncts = [];
        PredicateAnalyzer.CollectAndConjuncts(onPredicate, conjuncts);

        HashSet<string>? leftAliases = null;

        foreach (NodeAst conjunct in conjuncts)
        {
            if (TryMatchHashJoinConjunct(conjunct, rightSource, bound, out JoinEquiKeyPair? pair))
            {
                pairs.Add(pair);
                continue;
            }

            leftAliases ??= JoinSideExpressions.LeftAliases(bound, rightSource.Alias);

            if (TryMatchExpressionConjunct(conjunct, rightSource, bound, leftAliases, pairs.Count, out pair))
                pairs.Add(pair);
        }

        keyPairs = pairs;
        return pairs.Count > 0;
    }

    /// <summary>
    /// Matches <c>f(left…) = g(right…)</c>, in either order, where each side is a column or an
    /// expression, one side reads only the left row and the other only the right row
    /// (<see cref="JoinSideExpressions.IsLeftOnly"/>, <see cref="JoinSideExpressions.IsRightOnly"/>, with
    /// no parameters), at least one side is an expression, and each side reads at least one column. A
    /// pair of two columns is the job of <see cref="TryMatchHashJoinConjunct"/>. The static type of an
    /// expression must be known, and the two sides must agree by the rule a column pair follows
    /// (<see cref="KeyTypesAgree"/>). Only the hash join computes such a key; see
    /// <see cref="JoinKeyExpressionList"/>.
    /// </summary>
    private static bool TryMatchExpressionConjunct(
        NodeAst conjunct,
        BoundJoinRightSource rightSource,
        BoundSelectQuery bound,
        HashSet<string> leftAliases,
        int position,
        out JoinEquiKeyPair pair)
    {
        pair = null!;

        if (conjunct.nodeType != NodeType.ExprEquals || conjunct.leftAst is null || conjunct.rightAst is null)
            return false;

        if (conjunct.leftAst.nodeType == NodeType.Identifier && conjunct.rightAst.nodeType == NodeType.Identifier)
            return false;

        if (TryMatchExpressionOrientation(conjunct.leftAst, conjunct.rightAst, rightSource, bound, leftAliases, position, out pair))
            return true;

        return TryMatchExpressionOrientation(conjunct.rightAst, conjunct.leftAst, rightSource, bound, leftAliases, position, out pair);
    }

    private static bool TryMatchExpressionOrientation(
        NodeAst leftSide,
        NodeAst rightSide,
        BoundJoinRightSource rightSource,
        BoundSelectQuery bound,
        HashSet<string> leftAliases,
        int position,
        out JoinEquiKeyPair pair)
    {
        pair = null!;

        // The left term.
        string leftKey;
        NodeAst? leftExpression = null;
        ColumnType? leftType;

        if (leftSide.nodeType == NodeType.Identifier)
        {
            if (leftSide.yytext is null || !TryResolveLeftLookupColumnByAlias(leftSide.yytext, rightSource.Alias, bound, out leftKey))
                return false;

            leftType = LeftColumnType(leftKey, bound);
        }
        else
        {
            if (!JoinSideExpressions.IsLeftOnly(leftSide, leftAliases, allowParameters: false)
                || !JoinSideExpressions.ReadsAColumn(leftSide))
                return false;

            if (StaticType(leftSide, bound) is not { } type)
                return false;

            leftKey = JoinKeyExpressionList.PlaceholderName(position);
            leftExpression = leftSide;
            leftType = type;
        }

        // The right term.
        string rightKey;
        NodeAst? rightExpression = null;
        IReadOnlyDictionary<string, string>? rightNames = null;
        ColumnType? rightType;

        if (rightSide.nodeType == NodeType.Identifier)
        {
            if (rightSide.yytext is null
                || !TrySplitQualified(rightSide.yytext, out string rightAlias, out string rightColumn)
                || !string.Equals(rightAlias, rightSource.Alias, StringComparison.OrdinalIgnoreCase)
                || !rightSource.HasColumn(rightColumn))
                return false;

            rightType = RightColumnType(rightSource, rightColumn);
            rightKey = rightColumn;

            if (rightSource.Derived is { } derivedRight && !derivedRight.TryGetRowKey(rightColumn, out rightKey))
                return false;
        }
        else
        {
            if (!JoinSideExpressions.IsRightOnly(rightSide, rightSource, out Dictionary<string, string> names)
                || names.Count == 0)
                return false;

            if (StaticType(rightSide, bound) is not { } type)
                return false;

            rightKey = JoinKeyExpressionList.PlaceholderName(position);
            rightExpression = rightSide;
            rightNames = names;
            rightType = type;
        }

        if (leftType == ColumnType.Array || rightType == ColumnType.Array)
            return false;

        ColumnType? keyType = rightType is { } knownRight && knownRight != ColumnType.Null ? knownRight : leftType;

        if (leftType is { } l && l != ColumnType.Null && keyType is { } k && k != ColumnType.Null && l != k)
            return false;

        pair = new JoinEquiKeyPair(leftKey, rightKey, leftExpression, rightExpression, rightNames, keyType);
        return true;
    }

    /// <summary>The static type of a key expression, or null when the statement does not show it.</summary>
    private static ColumnType? StaticType(NodeAst expression, BoundSelectQuery bound)
    {
        ExpressionType? type = ConditionalResultTypes.TypeOf(
            expression,
            ConditionalResultTypes.LookupFor(bound, excludeOutputAliases: false),
            ConditionalResultTypes.CallTyping.BuiltIn);

        return type is { } known && known.Type != ColumnType.Null ? known.Type : null;
    }

    private static bool TryMatchHashJoinConjunct(
        NodeAst conjunct,
        BoundJoinRightSource rightSource,
        BoundSelectQuery bound,
        out JoinEquiKeyPair pair)
    {
        pair = null!;

        if (conjunct.nodeType != NodeType.ExprEquals) return false;
        if (conjunct.leftAst?.nodeType != NodeType.Identifier || conjunct.leftAst.yytext is null) return false;
        if (conjunct.rightAst?.nodeType != NodeType.Identifier || conjunct.rightAst.yytext is null) return false;

        // Try both orientations: either conjunct side might be the build (right) key.
        if (TryMatchHashJoinOrientation(conjunct.leftAst.yytext, conjunct.rightAst.yytext, rightSource, bound, out pair))
            return true;

        return TryMatchHashJoinOrientation(conjunct.rightAst.yytext, conjunct.leftAst.yytext, rightSource, bound, out pair);
    }

    // rightId: should resolve to the build (right) source; leftId: should resolve to a probe (left) source.
    private static bool TryMatchHashJoinOrientation(
        string rightId,
        string leftId,
        BoundJoinRightSource rightSource,
        BoundSelectQuery bound,
        out JoinEquiKeyPair pair)
    {
        pair = null!;

        if (!TrySplitQualified(rightId, out string rightAlias, out string rightColumn)) return false;
        if (!string.Equals(rightAlias, rightSource.Alias, StringComparison.OrdinalIgnoreCase)) return false;
        if (!rightSource.HasColumn(rightColumn)) return false;

        // Arrays are not hashable by value (GetHashCode has no per-element hashing for arrays).
        // Exclude array-typed columns from hash-join equi-keys so the join falls back to
        // nested-loop rather than building a single-bucket hash table and degrading to O(n·m).
        if (rightSource.Table is not null && IsArrayColumn(rightSource.Table, rightColumn))
            return false;

        if (!TryResolveLeftLookupColumnByAlias(leftId, rightSource.Alias, bound, out string leftLookup))
            return false;

        if (!KeyTypesAgree(leftLookup, RightColumnType(rightSource, rightColumn), bound))
            return false;

        // The build side reads the key from its own rows. A derived table keeps a cell under its row
        // key, which differs from the column name for a * over a join.
        string rightKey = rightColumn;

        if (rightSource.Derived is { } derivedRight && !derivedRight.TryGetRowKey(rightColumn, out rightKey))
            return false;

        pair = new JoinEquiKeyPair(leftLookup, rightKey);
        return true;
    }

    // Resolves the qualified lookup key for the probe (left) side given the right alias to exclude.
    private static bool TryResolveLeftLookupColumnByAlias(
        string identifier,
        string rightAlias,
        BoundSelectQuery bound,
        out string leftLookupColumn)
    {
        leftLookupColumn = "";

        if (TrySplitQualified(identifier, out string alias, out string columnName))
        {
            if (string.Equals(alias, rightAlias, StringComparison.OrdinalIgnoreCase)) return false;

            foreach (BoundTableSource source in bound.Sources)
            {
                if (source.Alias != alias) continue;
                if (!SourceHasColumn(source, columnName)) return false;
                leftLookupColumn = QueryRowNameResolver.FormatQualifiedKey(alias, columnName);
                return true;
            }

            foreach (BoundDerivedTableSource source in bound.DerivedSources)
            {
                if (source.Alias != alias) continue;
                if (!source.TryGetRowKey(columnName, out string rowKey)) return false;
                leftLookupColumn = QueryRowNameResolver.FormatQualifiedKey(alias, rowKey);
                return true;
            }

            return false;
        }

        leftLookupColumn = bound.RowNames.ResolveRowLookupKey(identifier);
        if (leftLookupColumn.StartsWith($"{rightAlias}.", StringComparison.OrdinalIgnoreCase)) return false;
        return true;
    }

    /// <summary>
    /// Finds the index probe into <paramref name="rightSource"/> that the join equalities of
    /// <paramref name="onPredicate"/> can drive, with no constants and no statistics: the form for a
    /// caller that has the predicate alone. See the full form for the rules.
    /// </summary>
    public static bool TryMatch(
        BoundTableSource rightSource,
        NodeAst onPredicate,
        BoundSelectQuery bound,
        out JoinEquiJoinIndexMatch match) =>
        TryMatch(rightSource, onPredicate, bound, rightFilter: null, parameters: null, database: null, stats: null, out match);

    /// <summary>
    /// Finds the index probe into <paramref name="rightSource"/> that the join can run for each left row:
    /// the index and the value of each leading key column the probe binds. A column is bound by a join
    /// equality of <paramref name="onPredicate"/>, or by an equality with a constant in
    /// <paramref name="onPredicate"/> or in <paramref name="rightFilter"/>, the filter pushed to the right
    /// table. <see cref="JoinIndexProbeSelector"/> holds the rules of the choice.
    ///
    /// <para>Every predicate stays where it is, so the join still evaluates it: the probe narrows the
    /// rows read and decides no match. The filter of the right side of a left outer join holds only
    /// predicates the planner may apply before the join, so its constants are as safe as those of the
    /// <c>ON</c>.</para>
    /// </summary>
    public static bool TryMatch(
        BoundTableSource rightSource,
        NodeAst onPredicate,
        BoundSelectQuery bound,
        NodeAst? rightFilter,
        Dictionary<string, ColumnValue>? parameters,
        DatabaseDescriptor? database,
        StatisticsManager? stats,
        out JoinEquiJoinIndexMatch match)
    {
        List<NodeAst> conjuncts = [];
        PredicateAnalyzer.CollectAndConjuncts(onPredicate, conjuncts);

        List<IndexProbeKeyPart> bindings = new(conjuncts.Count);

        foreach (NodeAst conjunct in conjuncts)
        {
            if (TryMatchProbeEquality(conjunct, rightSource, bound, out IndexProbeKeyPart binding))
                bindings.Add(binding);
        }

        // A probe needs a join equality, and a constant extends a key of two or more columns only.
        if (bindings.Count > 0 && JoinIndexProbeSelector.HasMultiColumnIndex(rightSource.Table))
        {
            JoinIndexProbeSelector.CollectConstants(rightSource, rightFilter, parameters, bindings);
            JoinIndexProbeSelector.CollectConstants(rightSource, onPredicate, parameters, bindings);
        }

        return JoinIndexProbeSelector.TrySelect(rightSource, bindings, database, stats, out match);
    }

    /// <summary>
    /// Matches one conjunct <c>right.col = left.col</c>, in either order, that can bind a key column of an
    /// index probe: the two columns resolve to the two sides of the join and their types agree
    /// (<see cref="KeyTypesAgree"/>). It does not look at the indexes.
    /// </summary>
    internal static bool TryMatchProbeEquality(
        NodeAst conjunct,
        BoundTableSource rightSource,
        BoundSelectQuery bound,
        out IndexProbeKeyPart binding)
    {
        binding = default;

        if (conjunct.nodeType != NodeType.ExprEquals)
            return false;

        if (conjunct.leftAst?.nodeType != NodeType.Identifier || conjunct.leftAst.yytext is null)
            return false;

        if (conjunct.rightAst?.nodeType != NodeType.Identifier || conjunct.rightAst.yytext is null)
            return false;

        return TryMatchProbeOrientation(conjunct.leftAst.yytext, conjunct.rightAst.yytext, rightSource, bound, out binding)
            || TryMatchProbeOrientation(conjunct.rightAst.yytext, conjunct.leftAst.yytext, rightSource, bound, out binding);
    }

    private static bool TryMatchProbeOrientation(
        string rightIdentifier,
        string leftIdentifier,
        BoundTableSource rightSource,
        BoundSelectQuery bound,
        out IndexProbeKeyPart binding)
    {
        binding = default;

        if (!TryResolveRightColumn(rightIdentifier, rightSource, out string rightColumnName))
            return false;

        if (!TryResolveLeftLookupColumn(leftIdentifier, rightSource, bound, out string leftLookupColumn))
            return false;

        if (!KeyTypesAgree(leftLookupColumn, TableColumnType(rightSource, rightColumnName), bound))
            return false;

        binding = IndexProbeKeyPart.FromLeft(rightColumnName, leftLookupColumn);
        return true;
    }

    private static bool TryResolveRightColumn(
        string identifier,
        BoundTableSource rightSource,
        out string columnName)
    {
        columnName = "";

        if (!TrySplitQualified(identifier, out string alias, out string column))
            return false;

        if (!string.Equals(alias, rightSource.Alias, StringComparison.OrdinalIgnoreCase))
            return false;

        columnName = column;
        return SourceHasColumn(rightSource, columnName);
    }

    private static bool TryResolveLeftLookupColumn(
        string identifier,
        BoundTableSource rightSource,
        BoundSelectQuery bound,
        out string leftLookupColumn)
    {
        leftLookupColumn = "";

        if (TrySplitQualified(identifier, out string alias, out string columnName))
        {
            if (string.Equals(alias, rightSource.Alias, StringComparison.OrdinalIgnoreCase))
                return false;

            foreach (BoundTableSource source in bound.Sources)
            {
                if (!string.Equals(source.Alias, alias, StringComparison.OrdinalIgnoreCase))
                    continue;

                if (!SourceHasColumn(source, columnName))
                    return false;

                leftLookupColumn = QueryRowNameResolver.FormatQualifiedKey(alias, columnName);
                return true;
            }

            foreach (BoundDerivedTableSource source in bound.DerivedSources)
            {
                if (!string.Equals(source.Alias, alias, StringComparison.OrdinalIgnoreCase))
                    continue;

                if (!source.TryGetRowKey(columnName, out string rowKey))
                    return false;

                leftLookupColumn = QueryRowNameResolver.FormatQualifiedKey(alias, rowKey);
                return true;
            }

            return false;
        }

        leftLookupColumn = bound.RowNames.ResolveRowLookupKey(identifier);

        if (leftLookupColumn.StartsWith($"{rightSource.Alias}.", StringComparison.OrdinalIgnoreCase))
            return false;

        return true;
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

    /// <summary>
    /// Returns true when <paramref name="columnName"/> in <paramref name="table"/> has type
    /// <see cref="ColumnType.Array"/>.
    ///
    /// Arrays are excluded from equi-keys: an array column cannot be indexed, so it has no index
    /// strategy, and an array join key is rare enough that the nested loop is the simple, safe
    /// choice. The join falls back to the nested loop through the normal non-equi path.
    /// </summary>
    private static bool IsArrayColumn(BoundTableSource tableSource, string columnName)
    {
        foreach (TableColumnSchema col in tableSource.Layout.Columns ?? [])
        {
            if (string.Equals(col.Name, columnName, StringComparison.OrdinalIgnoreCase) && SchemaElementStateRules.IsReadable(col))
                return col.Type == ColumnType.Array;
        }

        return false;
    }

    /// <summary>
    /// True unless both key columns have a known declared type and the two types differ. See the
    /// class summary for why a mixed pair must not become a hash, merge or index key.
    ///
    /// <para>An array on either side is never a key. Two array columns share
    /// <see cref="ColumnType.Array"/> even when their element types differ, and only the evaluator
    /// refuses that pair (see <see cref="ComparisonTypeRule"/>); a hash table would call the two
    /// arrays unequal and return no rows with no error. <see cref="IsArrayColumn"/> covers a table
    /// column on the build side; this check also covers a derived column and the probe side.</para>
    /// </summary>
    private static bool KeyTypesAgree(string leftLookupColumn, ColumnType? rightType, BoundSelectQuery bound)
    {
        if (rightType == ColumnType.Array)
            return false;

        ColumnType? leftType = LeftColumnType(leftLookupColumn, bound);
        if (leftType == ColumnType.Array)
            return false;

        if (rightType is not { } right || right == ColumnType.Null)
            return true;

        if (leftType is not { } left || left == ColumnType.Null)
            return true;

        return left == right;
    }

    /// <summary>The declared type of a left lookup key (<c>alias.column</c>), or null when it is unknown.</summary>
    private static ColumnType? LeftColumnType(string leftLookupColumn, BoundSelectQuery bound)
    {
        if (!TrySplitQualified(leftLookupColumn, out string alias, out string columnName))
            return null;

        foreach (BoundTableSource source in bound.Sources)
        {
            if (string.Equals(source.Alias, alias, StringComparison.OrdinalIgnoreCase))
                return TableColumnType(source, columnName);
        }

        foreach (BoundDerivedTableSource source in bound.DerivedSources)
        {
            if (string.Equals(source.Alias, alias, StringComparison.OrdinalIgnoreCase))
                return source.HasColumn(columnName) ? source.GetColumnType(columnName) : null;
        }

        return null;
    }

    private static ColumnType? RightColumnType(BoundJoinRightSource rightSource, string columnName)
    {
        if (rightSource.Table is not null)
            return TableColumnType(rightSource.Table, columnName);

        return rightSource.Derived!.HasColumn(columnName) ? rightSource.Derived.GetColumnType(columnName) : null;
    }

    private static ColumnType? TableColumnType(BoundTableSource source, string columnName)
    {
        foreach (TableColumnSchema column in source.Layout.Columns ?? [])
        {
            if (string.Equals(column.Name, columnName, StringComparison.OrdinalIgnoreCase) && SchemaElementStateRules.IsReadable(column))
                return column.Type;
        }

        return null;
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
