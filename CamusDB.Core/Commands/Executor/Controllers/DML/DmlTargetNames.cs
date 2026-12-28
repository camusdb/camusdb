/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.DML;

/// <summary>
/// Resolves the names of an UPDATE or a DELETE that has no alias and no relation list, where the name of
/// the target table qualifies its columns: <c>UPDATE accounts SET … WHERE accounts.id = 2</c>.
/// </summary>
/// <remarks>
/// <para>Such a statement has one relation, and its rows hold bare column names. The locate scan, the
/// planner, the check of each locked row and the SET values read the names without a resolver. This stage
/// writes <c>accounts.id</c> as <c>id</c> before the ticket is built, so all of them read the same name,
/// and the plan is the plan of the bare name: <c>accounts.id = 2</c> is a primary key lookup.</para>
///
/// <para>A statement with an alias or a relation list has a resolver of its own, see
/// <see cref="JoinedDmlExecutor"/>, and this stage returns it unchanged. There the alias qualifies the
/// target and the table name does not.</para>
///
/// <para>A name inside a subquery stays as written: the subquery binds it, with the target as its outer
/// query. This stage runs before the subqueries are prepared, because a prepared subquery is registered by
/// its node, and this stage makes a new node for <c>accounts.id IN (SELECT …)</c>.</para>
/// </remarks>
internal static class DmlTargetNames
{
    /// <summary>
    /// Returns <paramref name="ast"/> with each <c>target.column</c> of its SET values and its WHERE written
    /// as <c>column</c>, and every qualified name of those clauses as the statement wrote it. The names are
    /// null when there are none, and the tree is then the same instance. The caller gives the names to
    /// <see cref="RequireKnown"/> after it opens the table. The tree of the caller is never changed: the
    /// parse cache shares it.
    /// </summary>
    internal static (NodeAst Ast, IReadOnlyList<string>? QualifiedNames) Resolve(NodeAst ast)
    {
        if (ast.nodeType is not (NodeType.Update or NodeType.Delete) || DmlJoinSlots.IsJoined(ast))
            return (ast, null);

        List<NodeAst> references = [];

        if (ast.nodeType == NodeType.Update)
        {
            List<(string Column, NodeAst Value)> assignments = [];
            SQLExecutorUpdateCreator.GetUpdateItemList(ast.rightAst!, assignments);

            foreach ((string _, NodeAst value) in assignments)
                QueryExpressionWalker.CollectColumnReferenceNodes(value, references);
        }

        if ((ast.nodeType == NodeType.Update ? ast.extendedOne : ast.rightAst) is { } where)
            QueryExpressionWalker.CollectColumnReferenceNodes(where, references);

        string target = ast.leftAst!.yytext!;
        List<string>? qualifiedNames = null;
        Dictionary<NodeAst, NodeAst>? replacements = null;

        foreach (NodeAst reference in references)
        {
            string name = reference.yytext!;

            if (!JoinSideExpressions.TrySplitQualified(name, out string qualifier, out string column))
                continue;

            (qualifiedNames ??= []).Add(name);

            if (!string.Equals(qualifier, target, StringComparison.OrdinalIgnoreCase))
                continue;

            replacements ??= new Dictionary<NodeAst, NodeAst>(ReferenceEqualityComparer.Instance);
            replacements[reference] = new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, column);
        }

        return (replacements is null ? ast : NodeAstWalk.Replace(ast, replacements), qualifiedNames);
    }

    /// <summary>
    /// Refuses a qualified name whose qualifier is not <paramref name="target"/>, or whose column the table
    /// does not have, with the errors of a SELECT. The check does not read a row, so the error is the same
    /// when no row matches.
    /// </summary>
    /// <param name="table">
    /// The table as the current attempt opened it. The open waits for a schema change that this node has not
    /// applied yet, so a column that another node added a moment ago is not unknown here.
    /// </param>
    /// <param name="qualifiedNames">The names that <see cref="Resolve"/> returned.</param>
    internal static void RequireKnown(TableDescriptor table, string target, IReadOnlyList<string>? qualifiedNames)
    {
        if (qualifiedNames is null)
            return;

        foreach (string name in qualifiedNames)
        {
            JoinSideExpressions.TrySplitQualified(name, out string qualifier, out string column);

            if (!string.Equals(qualifier, target, StringComparison.OrdinalIgnoreCase))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Unknown alias '{qualifier}'");

            if (!HasReadableColumn(table.Schema, column))
                throw new CamusDBException(CamusDBErrorCodes.UnknownColumn, $"Unknown column: {name}");
        }
    }

    private static bool HasReadableColumn(TableSchema schema, string name)
    {
        foreach (TableColumnSchema column in schema.Columns ?? [])
        {
            if (SchemaElementStateRules.IsReadable(column) && string.Equals(column.Name, name, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }
}
