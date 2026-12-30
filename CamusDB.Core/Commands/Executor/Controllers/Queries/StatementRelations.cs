/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Auth;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// The relations that one <c>SELECT</c> names, at any depth: in each <c>FROM</c>, join, derived table, <c>WITH</c>
/// query, set operation branch, <c>LATERAL</c> and subquery, and in the body of each view.
///
/// <para><b>Purpose.</b> The result cache answers a statement with no bind, and the bind is where the privileges are
/// checked. <see cref="OpenAsync"/> opens the same relations as the bind and makes the same checks, so a user who
/// lost a privilege gets the same error from the cache as from a run. It also gives the cache the tables for the key
/// and for the fence of the entry, and the index of each index hint for the key (<see cref="ResolveIndexHints"/>).</para>
///
/// <para><b>Rights of a view.</b> A view is read with the rights of the principal that reads it, and its body with the
/// rights of its owner. The caller needs no privilege on the tables behind a view, and a view inside a view is
/// checked against the owner of the outer one. A table that the statement names directly is checked against the
/// caller, also when a view reads it too.</para>
///
/// <para><b>A function of the tree.</b> <see cref="Of"/> reads the tree alone, so its result can be kept with the
/// tree. It lists a name once for each set of rights, in the order of the tree. That order is fixed for one tree, so
/// the opened tables can go in a key by position. The walk is iterative: a list is as deep as it is long.</para>
/// </summary>
internal sealed class StatementRelations
{
    /// <summary>The rights of the principal that runs the statement.</summary>
    private const int CallerScope = 0;

    /// <summary>
    /// One relation to open in <paramref name="Scope"/>, or a view to check in <paramref name="Scope"/> whose body
    /// reads in <paramref name="BodyScope"/>.
    /// </summary>
    private readonly record struct Item(int Scope, string? Relation, NodeAst? View, int BodyScope);

    private readonly record struct Frame(NodeAst Node, int Scope, bool IsRelation);

    private readonly List<Item> items = [];

    /// <summary>
    /// The name of each index hint, in the order of the tree, with the position of its table in the result of
    /// <see cref="OpenAsync"/>.
    /// </summary>
    private readonly List<(int Table, string Index)> indexHints = [];

    private int scopes = 1;

    private StatementRelations() { }

    /// <summary>Lists the relations of <paramref name="tree"/>, whose views are expanded.</summary>
    internal static StatementRelations Of(NodeAst tree)
    {
        StatementRelations relations = new();
        Dictionary<(int Scope, string Name), int> listed = new(RelationNames);
        Stack<Frame> pending = new();
        pending.Push(new Frame(tree, CallerScope, IsRelation: false));

        while (pending.TryPop(out Frame frame))
        {
            NodeAst node = frame.Node;
            int scope = frame.Scope;

            switch (node.nodeType)
            {
                case NodeType.TableReference:
                    Add(node.leftAst?.yytext, scope, node.extendedOne);
                    continue;

                case NodeType.Identifier when frame.IsRelation:
                    Add(node.yytext, scope);
                    continue;

                case NodeType.IdentifierWithOpts when frame.IsRelation:
                    Add(node.leftAst?.yytext, scope, node);
                    continue;

                // The work table of a recursive query reads the rows of the query itself.
                case NodeType.WorkTableReference:
                case NodeType.CacheHint:
                    continue;

                case NodeType.DerivedTableReference:
                    if (node.extendedTwo is not null)
                    {
                        int bodyScope = relations.scopes++;
                        relations.items.Add(new Item(scope, Relation: null, node, bodyScope));
                        scope = bodyScope;
                    }

                    if (node.leftAst is { } query)
                        pending.Push(new Frame(query, scope, IsRelation: false));

                    continue;
            }

            bool joins = node.nodeType is NodeType.Join or NodeType.CommaJoin or NodeType.CommaJoinTableList;

            // Pushed from the last slot to the first, so the walk meets the first slot first.
            Push(node.extendedSeven, scope);
            Push(node.extendedSix, scope);
            Push(node.extendedFive, scope);
            Push(node.extendedFour, scope);
            Push(node.extendedThree, scope);
            Push(node.extendedTwo, scope);
            Push(node.extendedOne, scope);
            Push(node.rightAst, scope, joins || node.nodeType == NodeType.Select);
            Push(node.leftAst, scope, joins);
        }

        return relations;

        void Add(string? name, int scope, NodeAst? hint = null)
        {
            if (name is null)
                return;

            // Only the relations are listed here, so the count is the position of the next opened table.
            if (!listed.TryGetValue((scope, name), out int position))
            {
                position = listed.Count;
                listed.Add((scope, name), position);
                relations.items.Add(new Item(scope, name, View: null, BodyScope: scope));
            }

            if (hint is not null && SelectQueryCreator.GetForcedIndex(hint) is { } index)
                relations.indexHints.Add((position, index));
        }

        void Push(NodeAst? child, int scope, bool isRelation = false)
        {
            if (child is not null)
                pending.Push(new Frame(child, scope, isRelation));
        }
    }

    private static readonly IEqualityComparer<(int Scope, string Name)> RelationNames =
        EqualityComparer<(int Scope, string Name)>.Create(
            static (a, b) => a.Scope == b.Scope && string.Equals(a.Name, b.Name, StringComparison.OrdinalIgnoreCase),
            static item => HashCode.Combine(item.Scope, StringComparer.OrdinalIgnoreCase.GetHashCode(item.Name)));

    /// <summary>
    /// Opens each relation with the rights that the bind opens it with, and pins its schema version in
    /// <paramref name="tx"/>. Throws what the bind throws for a missing relation or a missing privilege. Returns the
    /// tables in the order of the tree; one table can occur more than once.
    /// </summary>
    internal async ValueTask<List<TableDescriptor>> OpenAsync(DatabaseDescriptor database, QueryBinder binder, KvTransaction tx)
    {
        List<TableDescriptor> tables = new(items.Count);

        // The owner whose rights each scope has. Null is the rights of the caller.
        Principal?[] owners = new Principal?[scopes];

        foreach (Item item in items)
        {
            if (item.View is { } view)
            {
                owners[item.BodyScope] = await EnterViewAsync(database, binder, view, owners[item.Scope]).ConfigureAwait(false);
                continue;
            }

            TableDescriptor table = await OpenAsAsync(database, binder, item.Relation!, owners[item.Scope]).ConfigureAwait(false);
            SelectStatementExecutor.PinSchemaVersion(database, table, tx);
            tables.Add(table);
        }

        return tables;
    }

    /// <summary>
    /// Returns the index that each <c>FORCE_INDEX</c> hint of the statement finds in <paramref name="tables"/>, the
    /// result of <see cref="OpenAsync"/>, in the order of the tree. Null in the list is a hint that finds no index
    /// that can be read. Returns null when the statement has no index hint.
    ///
    /// <para>The run resolves the hint in the planner, and a hit has no planner. A new, dropped or renamed index does
    /// not change the version of its table, so the key of the cache must hold this result. A hint whose name stops to
    /// resolve is then a miss, and the run gives its own error.</para>
    /// </summary>
    internal string?[]? ResolveIndexHints(List<TableDescriptor> tables)
    {
        if (indexHints.Count == 0)
            return null;

        string?[] resolved = new string?[indexHints.Count];

        for (int i = 0; i < resolved.Length; i++)
        {
            (int position, string name) = indexHints[i];
            TableDescriptor table = tables[position];

            if (table.Indexes.TryGetValue(name, out TableIndexSchema? index) && SchemaElementStateRules.IsReadableIndex(table.Schema, index))
                resolved[i] = index.KvId;
        }

        return resolved;
    }

    private static async ValueTask<TableDescriptor> OpenAsAsync(DatabaseDescriptor database, QueryBinder binder, string relation, Principal? owner)
    {
        using QueryBinder.OwnerScope _ = new(owner);
        return await binder.OpenForReadAsync(database, relation).ConfigureAwait(false);
    }

    /// <summary>
    /// Checks that the reader of <paramref name="view"/> may read it and that its owner may call the functions of
    /// its body. Returns the principal whose rights the body has.
    /// </summary>
    private static async ValueTask<Principal?> EnterViewAsync(DatabaseDescriptor database, QueryBinder binder, NodeAst view, Principal? reader)
    {
        using QueryBinder.OwnerScope _ = new(reader);

        NodeAst identity = view.extendedTwo!;
        string alias = view.rightAst?.yytext ?? "";

        if (identity.rightAst?.yytext is { } viewId)
            ViewAuthorization.RequireReadOnBehalfOfScope(database, identity.rightAst.leftAst?.yytext ?? alias, viewId);

        // A view with no owner reads with the rights of its reader.
        Principal? owner = await binder.ResolveOwnerAsync(identity.leftAst?.yytext, identity.yytext, alias).ConfigureAwait(false) ?? reader;

        using QueryBinder.OwnerScope __ = new(owner);
        RoutineAuthorization.RequireCalls(database, view.leftAst);

        return owner;
    }
}
