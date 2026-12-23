
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// Executes <c>CREATE [OR REPLACE] VIEW</c> and <c>DROP VIEW</c>.
///
/// <para>The body is <b>bound but never executed</b>: binding resolves every referenced relation,
/// column and function and produces the output schema without opening a cursor, so a bad view body
/// is rejected at <c>CREATE</c> time — where the author can fix it — rather than at some later
/// reader's first <c>SELECT</c>.</para>
/// </summary>
internal sealed class ViewCreator
{
    /// <summary>
    /// Test-only seam: invoked with the view's name after a <c>CREATE [OR REPLACE] VIEW</c> or
    /// <c>DROP VIEW</c> has done its checks and before it proposes, so a test can commit competing DDL
    /// exactly inside the window a race between two statements occupies — deterministically, without
    /// threads or sleeps. Null in production.
    /// </summary>
    internal static Func<string, Task>? BeforeProposeForTesting { get; set; }

    /// <summary>
    /// Creates or replaces a view. Returns false only when a create lost a race it was allowed to
    /// lose; every other failure raises.
    /// </summary>
    internal async Task<bool> CreateAsync(
        CommandExecutor executor,
        CatalogsManager catalogs,
        Task<DatabaseRegistry> registryTask,
        DatabaseDescriptor database,
        NodeAst ast,
        ExecuteSQLTicket ticket,
        bool replace)
    {
        string viewName = ast.leftAst!.yytext!;
        NodeAst bodyAst = ast.rightAst!;
        NodeAst? columnAliasList = ast.extendedOne;
        CheckOptionKind checkOption = ParseCheckOption(ast.yytext);

        // A name held by a table or materialized view is refused before the body is bound: binding
        // takes read locks on the body's sources, which a statement that cannot succeed should not do.
        if (!replace)
            database.Schema.RequireRelationNameAvailable(viewName);
        else if (!CatalogsManager.ViewExists(database, viewName) && database.Schema.Tables.ContainsKey(viewName))
            throw new CamusDBException(
                CamusDBErrorCodes.TableAlreadyExists,
                $"'{viewName}' is a table, not a view; CREATE OR REPLACE VIEW cannot replace it");

        // The view a replace starts from, copied under the schema lock. The owner, the authorization,
        // the shape check and the cycle check below all read this copy, and its generation travels
        // with the replace, so a change another statement commits after the copy makes the apply
        // refuse the replace.
        ViewSchema? existing = replace
            ? await CaptureViewAsync(database, viewName).ConfigureAwait(false)
            : null;

        // A stored body is evaluated once per reader, an unbounded number of times, so a sequence
        // call in one cannot be counted before it runs — and the count is what lets the engine
        // reserve values in bulk instead of one round trip per row. Refused at CREATE, where the
        // author can fix it, rather than at some later reader's first SELECT.
        RequireNoSequenceCall(bodyAst, "a view body");

        // Expanding views inside the body first means a view over a view stores a body that names the
        // inner view (so the dependency is recorded and a later replace of the inner view is seen),
        // while binding still resolves through to real relations.
        ViewDefinition definition = await BuildDefinitionAsync(
            executor, database, bodyAst, ticket, columnAliasList, checkOption).ConfigureAwait(false);

        ViewDefinitionLimits.Require(database.Options, viewName, definition);

        // A check option is a promise about writes through the view, so, as in PostgreSQL, only a view
        // that can be written through may make it. This checks the view's own body only, as
        // PostgreSQL does: when the body reads another view, only that view's column names are read
        // here, and an inner view that cannot be written through is refused at the first write. A
        // check of the whole chain here could not hold anyway, since a later replace of the inner view
        // can make it unwritable.
        if (checkOption != CheckOptionKind.None)
        {
            try
            {
                DML.ViewUpdatability.Analyze(
                    database.Schema, viewName, new ViewSchema { Name = viewName, Definition = definition }, SQLParserProcessor.Parse);
            }
            catch (CamusDBException notUpdatable) when (notUpdatable.Code == CamusDBErrorCodes.ViewNotUpdatable)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.ViewNotUpdatable,
                    $"WITH CHECK OPTION is supported only on views that can be written through. {notUpdatable.Message}");
            }
        }

        if (existing is not null)
        {
            // A replace rewrites an existing view's body; it does not re-create the object, so it must
            // not re-own it. Letting the replacing caller become owner would make CREATE OR REPLACE a
            // way to seize a definer's-rights view and run its body with one's own privileges instead.
            definition.Owner = existing.Definition!.Owner;
            definition.OwnerId = existing.Definition.OwnerId;

            // Replacing an existing view rewrites what every reader of it sees, so it needs authority
            // over that view — the CreateTable privilege this statement mapped to is about creating a
            // new object, and by itself would let any creator overwrite anyone's view.
            ViewAuthorization.Require(database, viewName, existing, Privilege.Alter);

            ViewShapeComparer.RequireCompatible(viewName, existing.Definition, definition);
            ViewDependencyGraph.RequireAcyclic(database.Schema, existing.Id!, viewName, definition);

            if (BeforeProposeForTesting is { } beforeReplace)
                await beforeReplace(viewName).ConfigureAwait(false);

            await catalogs.CreateViewAsync(
                database, existing.Id!, viewName, definition, existing.Comment, replace: true,
                expectedGeneration: existing.Generation).ConfigureAwait(false);

            return true;
        }

        // Allocated before the delta so every node applies the id the proposer chose, exactly as
        // table creation does. Views share the table-id sequence, so a view and a table can never
        // collide in the meta keyspace.
        DatabaseRegistry registry = await registryTask.ConfigureAwait(false);
        string viewId = await registry.AllocateTableIdAsync().ConfigureAwait(false);

        ViewDependencyGraph.RequireAcyclic(database.Schema, viewId, viewName, definition);

        if (BeforeProposeForTesting is { } beforeCreate)
            await beforeCreate(viewName).ConfigureAwait(false);

        await catalogs.CreateViewAsync(
            database, viewId, viewName, definition, comment: null, replace: false).ConfigureAwait(false);

        return true;
    }

    /// <summary>
    /// Drops one or more views, honoring <c>CASCADE</c>/<c>RESTRICT</c>.
    /// </summary>
    /// <remarks>
    /// A cascading drop removes dependents <b>before</b> their dependency, so no intermediate state
    /// — on this node or any other applying the log — ever contains a view whose source is already
    /// gone. Each drop is its own replicated delta, which means a failure part-way through leaves the
    /// remaining views intact rather than half-applied; that is the recoverable failure mode, and it
    /// is why the order matters rather than being incidental.
    /// </remarks>
    internal async Task<bool> DropAsync(
        CommandExecutor executor,
        CatalogsManager catalogs,
        Task<DatabaseRegistry> registryTask,
        DatabaseDescriptor database,
        NodeAst ast,
        bool ifExists,
        ILogger<ICamusDB> logger)
    {
        List<string> names = [];
        FlattenNames(ast.leftAst!, names);

        bool cascade = string.Equals(ast.yytext, "cascade", StringComparison.Ordinal);
        bool droppedAny = false;

        foreach (string name in names)
        {
            if (!CatalogsManager.ViewExists(database, name))
            {
                if (ifExists)
                    continue;

                // A materialized view is dropped by DROP MATERIALIZED VIEW; saying so beats
                // "does not exist" when the object is plainly there.
                if (database.Schema.Tables.TryGetValue(name, out TableSchema? relation))
                    throw new CamusDBException(
                        CamusDBErrorCodes.ViewDoesntExist,
                        relation.IsMaterializedView
                            ? $"'{name}' is a materialized view; use DROP MATERIALIZED VIEW"
                            : $"'{name}' is a table, not a view; use DROP TABLE");

                throw new CamusDBException(CamusDBErrorCodes.ViewDoesntExist, $"View '{name}' does not exist");
            }

            ViewSchema dropped = database.Schema.Views[name];

            // Nothing else checks this. A drop opens no relation, so the per-table chokepoint never
            // sees it, and without an explicit check any authenticated caller could drop any view.
            ViewAuthorization.Require(database, name, dropped, Privilege.Drop);

            string viewId = dropped.Id!;
            List<string> dependents = ViewDependencyGraph.DirectDependentsOfView(database.Schema, viewId);
            dependents.Sort(StringComparer.OrdinalIgnoreCase);

            if (dependents.Count > 0 && !cascade)
                throw new CamusDBException(
                    CamusDBErrorCodes.DependentObjectsExist,
                    $"Cannot drop view '{name}' because other objects depend on it: " +
                    $"{string.Join(", ", dependents)}. Use DROP VIEW ... CASCADE to drop them too.");

            // CASCADE is not an escape from authorization: it drops objects the caller did not name,
            // so each one is checked on its own, and all of them before any goes. A materialized view
            // that reads this view is a dependent too, and is dropped by its own path.
            if (cascade)
            {
                List<DependentRelationDropper.Dependent> plan = DependentRelationDropper.PlanTransitiveDependents(database, viewId);

                // Every materialized view the cascade reaches is fenced before anything is dropped,
                // so a running refresh of one of them refuses the statement while the cascade is whole.
                RefreshFenceSet fences = await RefreshFenceSet.AcquireAsync(
                    await registryTask.ConfigureAwait(false),
                    database,
                    DependentRelationDropper.MaterializedViewsIn(plan)).ConfigureAwait(false);

                await using (fences.ConfigureAwait(false))
                    await DependentRelationDropper.DropPlannedAsync(executor, catalogs, database, plan, logger).ConfigureAwait(false);
            }

            if (BeforeProposeForTesting is { } beforeDrop)
                await beforeDrop(name).ConfigureAwait(false);

            // Carries the id, and is refused at apply while anything still reads the view: a dependent
            // created after the check above — or after the cascade listed what to drop first — must
            // not be left reading a view that is gone.
            await catalogs.DropViewAsync(database, name, expectedViewId: viewId).ConfigureAwait(false);
            droppedAny = true;
        }

        return droppedAny;
    }

    /// <summary>
    /// Binds the body and turns it into a storable definition. Split out so <c>CREATE MATERIALIZED
    /// VIEW</c> can reuse the identical derivation — the two statements differ in what they do with
    /// the result, not in how the body is understood.
    /// </summary>
    internal static async Task<ViewDefinition> BuildDefinitionAsync(
        CommandExecutor executor,
        DatabaseDescriptor database,
        NodeAst bodyAst,
        ExecuteSQLTicket ticket,
        NodeAst? columnAliasList,
        CheckOptionKind checkOption)
    {
        // The stored body lists the columns of each t.*, as it does for a *: the bind and the stored text
        // must both read the written-out list, or they disagree about the number of columns.
        bodyAst = await executor.ExpandQualifiedStarsAsync(database, bodyAst).ConfigureAwait(false);

        await using SelectRowSource source = await executor
            .BuildViewSourceAsync(database, bodyAst, ticket).ConfigureAwait(false);

        return ViewDefinitionBuilder.Build(
            database.Schema,
            bodyAst,
            source.Projections,
            source.Columns,
            columnAliasList,
            checkOption,
            // Null when authentication is off, in which case no base-relation check applies anyway.
            owner: ticket.Principal?.UserName,
            ownerId: ticket.Principal?.UserId,
            setOperation: source.SetOperation);
    }

    /// <summary>
    /// Refuses a sequence call inside a definition that is stored and replayed.
    /// </summary>
    /// <remarks>
    /// Shared by the view body and the materialized-view body. The same rule applies to a
    /// <c>CHECK</c> condition, which is refused where check constraints are built.
    /// </remarks>
    internal static void RequireNoSequenceCall(NodeAst? ast, string what)
    {
        if (!Functions.SequenceStatementBinder.ContainsSequenceCall(ast))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.SequenceCallNotAllowedHere,
            $"A sequence function cannot be used in {what}: the definition is stored and evaluated " +
            "once per reader, so the engine cannot bound how many values it would draw.");
    }

    /// <summary>
    /// Copies a view's id, name, generation, definition and comment in one step under the schema
    /// lock. Returns null when no view has the name.
    /// </summary>
    /// <remarks>
    /// Schema apply changes a live <see cref="ViewSchema"/> in place under the same lock. Reading its
    /// fields one at a time without the lock can mix two versions of the view, for example an owner
    /// read before an <c>ALTER VIEW … OWNER TO</c> applied and a generation read after it. A replace
    /// built from that mix would pass the generation check and put the old owner back.
    /// </remarks>
    private static async Task<ViewSchema?> CaptureViewAsync(DatabaseDescriptor database, string viewName)
    {
        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (!database.Schema.Views.TryGetValue(viewName, out ViewSchema? live) || live.Definition is null)
                return null;

            return new ViewSchema
            {
                Id = live.Id,
                Name = live.Name,
                Definition = live.Definition.Copy(),
                Generation = live.Generation,
                Comment = live.Comment,
            };
        }
        finally
        {
            database.Schema.ReleaseLock();
        }
    }

    private static CheckOptionKind ParseCheckOption(string? text) => text switch
    {
        "local" => CheckOptionKind.Local,
        "cascaded" => CheckOptionKind.Cascaded,
        _ => CheckOptionKind.None,
    };

    private static void FlattenNames(NodeAst node, List<string> into)
    {
        if (node.nodeType == NodeType.IdentifierList)
        {
            if (node.leftAst is not null) FlattenNames(node.leftAst, into);
            if (node.rightAst is not null) FlattenNames(node.rightAst, into);
            return;
        }

        if (node.yytext is not null)
            into.Add(node.yytext);
    }
}
