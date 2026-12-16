/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Core.SQLParser;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// Runs <c>CREATE [OR REPLACE] PROCEDURE ... LANGUAGE csharp</c>, <c>DROP PROCEDURE [IF EXISTS]</c> and
/// <c>ALTER PROCEDURE ... OWNER TO</c>: builds the procedure record from the statement, compiles the body to
/// check it, and proposes the replicated delta through <see cref="CatalogsManager"/>. The steps and their
/// order are those of <see cref="FunctionDdlService"/>: the proposing node compiles before it takes a lock,
/// the log carries source, and every node compiles the body again at its first <c>CALL</c>.
///
/// <para><b>One name space.</b> A procedure cannot take the name of a built-in function, an aggregate, a
/// table function, an inline function, or a member of an extension that this node loads or the database
/// installed, a procedure included. The built-in part is checked here, against this build. The replicated
/// part is checked under the schema lock and again in the apply, which orders it against a concurrent
/// <c>CREATE FUNCTION</c> or <c>CREATE EXTENSION</c>.</para>
///
/// <para><b>Privileges.</b> The statement authorizer requires the <c>CREATE</c> privilege on the database for
/// <c>CREATE PROCEDURE</c>. Replacing, dropping and giving away a procedure need its owner or a superuser,
/// checked under the schema lock against the record the statement changes. The creator owns a new procedure,
/// and its SQL runs with the owner's rights. A replace keeps the owner, so a superuser who replaces a body
/// does not raise the rights it runs with. <c>OWNER TO</c> another user gives the body that user's rights, so
/// it needs a superuser; see <see cref="Auth.StatementAuthorizer.RequireMayActAsNewOwner"/>.</para>
///
/// <para><b>Dependents.</b> Nothing in the schema can call a procedure, so a drop and a replace have nothing
/// to check. The other direction is in <see cref="FunctionDdlService"/>: a function that a procedure body
/// calls cannot be dropped, and its types cannot change. A body that compiled against a function which
/// changed before the proposal is compiled again, under the DDL semaphore that the function DDL also takes,
/// so a procedure is never created over a function that is gone.</para>
///
/// <para><b>Older builds.</b> A node of a build without inline procedures stops at their schema changes. The
/// dispatcher calls <see cref="RequirePeersKnowAsync"/> before each of these statements takes a lock, and the
/// commit of a transaction asks again.</para>
/// </summary>
internal sealed class ProcedureDdlService
{
    private readonly CatalogsManager catalogs;

    private readonly Auth.StatementAuthorizer authorizer;

    private readonly InlineDefinitionDdl inlineDdl;

    public ProcedureDdlService(CatalogsManager catalogs, Auth.StatementAuthorizer authorizer, InlineDefinitionDdl inlineDdl)
    {
        this.catalogs = catalogs;
        this.authorizer = authorizer;
        this.inlineDdl = inlineDdl;
    }

    /// <summary>
    /// Refuses a statement on an inline procedure with <see cref="CamusDBErrorCodes.NodeBuildTooOld"/> while a node that
    /// answers runs an older build that cannot apply its schema change (<see cref="SchemaOpsPeerGate"/>). Does nothing
    /// for any other statement, and nothing in standalone mode.
    ///
    /// <para>Call it before the statement opens a private schema or takes the DDL lock, as the probe can take up to
    /// its timeout. It therefore reads the shared schema. A procedure that only the caller's open transaction has is
    /// not found here, and the commit of that transaction asks the nodes.</para>
    ///
    /// <para>A statement that proposes nothing passes and gives its own answer: a drop or an owner change of a
    /// procedure that does not exist, and a create on a node that does not accept it. A caller who does not own the
    /// procedure gets the privilege error, which names no node.</para>
    /// </summary>
    public async Task RequirePeersKnowAsync(DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket)
    {
        // The highest op the statement can propose: CREATE OR REPLACE creates a procedure that does not exist.
        (SchemaOp Op, string Verb, string Action)? change = ast.nodeType switch
        {
            NodeType.CreateProcedure => (SchemaOp.CreateProcedure, "CREATE PROCEDURE", "create"),
            NodeType.CreateOrReplaceProcedure => (SchemaOp.ReplaceProcedure, "CREATE OR REPLACE PROCEDURE", "replace"),
            NodeType.DropProcedure => (SchemaOp.DropProcedure, "DROP PROCEDURE", "drop"),
            NodeType.AlterProcedureOwnerTo => (SchemaOp.SetProcedureOwner, "ALTER PROCEDURE", "change the owner of"),
            _ => null,
        };

        if (change is not { } proposed || !database.Kahuna.IsClusterMode)
            return;

        string name = InlineDefinitionDdl.RequireName(ast, "procedure");
        bool creates = proposed.Op is SchemaOp.CreateProcedure or SchemaOp.ReplaceProcedure;

        if (creates && !inlineDdl.RequireRuntime().ProceduresEnabled)
            return;

        if (proposed.Op != SchemaOp.CreateProcedure)
        {
            // The ownership below is read from the record, so a node whose schema lease ran out reloads it first.
            await Auth.RoutineAuthorization.RequireSchemaLeaseAsync(database, catalogs).ConfigureAwait(false);

            if (database.Schema.Procedures.TryGetValue(name, out InlineProcedureDefinition? existing))
                authorizer.RequireProcedureOwnership(database, existing, ticket, proposed.Action);
            else if (!creates)
                return;
        }

        await SchemaOpsPeerGate.RequirePeersKnowAsync(database.Kahuna, proposed.Op, nodes =>
            $"{proposed.Verb} {database.Name}.{name} cannot run while these nodes run an older build that cannot apply it: " +
            $"{nodes}. Upgrade them, then run the statement again").ConfigureAwait(false);
    }

    public async Task CreateAsync(DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket)
    {
        InlineFunctionRuntime runtime = inlineDdl.RequireRuntime();

        if (!runtime.ProceduresEnabled)
            throw new CamusDBException(
                CamusDBErrorCodes.InlineFunctionsDisabled,
                "CREATE PROCEDURE is not enabled on this node; set inline_procedures_enabled to true on every node and restart them");

        bool replace = ast.nodeType == NodeType.CreateOrReplaceProcedure;
        InlineProcedureDefinition procedure = BuildRecord(ast, ticket);

        RequireNameFree(procedure.Name);

        await inlineDdl.RequireSchemaLeaderAsync(database, "CREATE PROCEDURE").ConfigureAwait(false);

        // After the checks that refuse without a compile, before the compile, which is the cost the limit
        // bounds. A body that fails to compile costs the same.
        inlineDdl.Limiter.Admit(database.Options, ticket.Principal, replace ? "CREATE OR REPLACE PROCEDURE" : "CREATE PROCEDURE");

        // Before any lock: the compile takes milliseconds to seconds. It also finds the functions the body
        // needs, so nothing below parses the body.
        InlineProcedureReferences references = runtime.ValidateProcedure(procedure, database.Schema.Functions, ticket.CancellationToken);

        await InlineDefinitionDdl.InDdlGateAsync(database, async () =>
        {
            // A function the body calls can change while the body compiles with no lock. The function DDL
            // takes this gate too, so the functions read here stay until the proposal applied. Only a change
            // in that short time makes this second compile run.
            if (!references.FitsIn(database.Schema.Functions))
                references = runtime.ValidateProcedure(procedure, database.Schema.Functions, ticket.CancellationToken);

            references.WriteTo(procedure);

            // A call makes this check again for the owner. Here it gives the author the error at once.
            Auth.RoutineAuthorization.RequireFunctions(database, procedure.CalledFunctions, ticket.Principal);

            await catalogs.CreateOrReplaceProcedureAsync(
                database,
                procedure,
                replace,
                checkNew: schema =>
                {
                    InlineProcedureDeltaApplier.RequireNameFree(schema, procedure.Name);

                    if (runtime.MaxFunctionsPerDatabase > 0 && schema.Procedures.Count >= runtime.MaxFunctionsPerDatabase)
                        throw new CamusDBException(
                            CamusDBErrorCodes.SchemaLimitExceeded,
                            $"Database '{database.Name}' would exceed the maximum of {runtime.MaxFunctionsPerDatabase} inline procedures per database (max_inline_functions_per_database)");
                },
                checkReplace: existing => authorizer.RequireProcedureOwnership(database, existing, ticket, "replace")).ConfigureAwait(false);
        }).ConfigureAwait(false);
    }

    public async Task DropAsync(DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket)
    {
        string name = InlineDefinitionDdl.RequireName(ast, "procedure");
        bool ifExists = ast.yytext == "if exists";

        await inlineDdl.RequireSchemaLeaderAsync(database, "DROP PROCEDURE").ConfigureAwait(false);

        if (!database.Schema.Procedures.ContainsKey(name))
        {
            // A procedure of an extension exists and this statement cannot drop it, so IF EXISTS does not
            // hide that.
            RefuseExtensionProcedure(database, name, "drop");

            if (ifExists)
                return;
        }

        try
        {
            await InlineDefinitionDdl.InDdlGateAsync(database, () => catalogs.DropProcedureAsync(
                database, name,
                existing => authorizer.RequireProcedureOwnership(database, existing, ticket, "drop"))).ConfigureAwait(false);
        }
        catch (CamusDBException exception) when (ifExists && exception.Code == CamusDBErrorCodes.ProcedureNotFound)
        {
            // A concurrent DROP PROCEDURE removed it between the check above and the proposal.
        }
    }

    public async Task AlterOwnerAsync(DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket)
    {
        string name = InlineDefinitionDdl.RequireName(ast, "procedure");
        string newOwnerName = ast.rightAst!.yytext!;

        await inlineDdl.RequireSchemaLeaderAsync(database, "ALTER PROCEDURE").ConfigureAwait(false);

        if (!database.Schema.Procedures.ContainsKey(name))
            RefuseExtensionProcedure(database, name, "change the owner of");

        (string owner, string? ownerId) = await inlineDdl.ResolveNewOwnerAsync(newOwnerName, "procedure").ConfigureAwait(false);
        HLCTimestamp now = inlineDdl.Now();

        ExecutableRoutine? routine = ExecutableRoutine.Find(database.Schema, GrantScopeKind.Procedure, name);

        await inlineDdl.ChangeOwnerAsync(database, routine, ownerId, ticket, () =>
            InlineDefinitionDdl.InDdlGateAsync(database, () => catalogs.SetProcedureOwnerAsync(
                database, name, owner, ownerId, now,
                existing =>
                {
                    authorizer.RequireProcedureOwnership(database, existing, ticket, "change the owner of");
                    authorizer.RequireMayActAsNewOwner(ownerId, ticket, existing.Name);
                }))).ConfigureAwait(false);
    }

    /// <summary>
    /// Builds the record of the procedure the statement defines. Checks the shape of the statement: a plain
    /// name, the one supported language, and parameter types from the accepted set. The compiler checks the
    /// body and the parameter names.
    /// </summary>
    private InlineProcedureDefinition BuildRecord(NodeAst ast, ExecuteSQLTicket ticket)
    {
        string name = InlineDefinitionDdl.RequireName(ast, "procedure");
        InlineDefinitionDdl.RequireCSharp(ast.extendedThree?.yytext ?? "", "CREATE PROCEDURE");

        string source = ast.extendedTwo?.yytext ?? "";
        HLCTimestamp now = inlineDdl.Now();

        return new InlineProcedureDefinition
        {
            Name = name,
            Parameters = InlineDefinitionDdl.ReadParameters(ast.rightAst, "Procedure", name),
            Language = InlineFunctionDefinition.CSharp,
            Source = source,
            SourceSha256 = InlineFunctionRuntime.SourceHash(source),
            LanguageVersion = InlineFunctionRuntime.LanguageVersion,
            RuleRevision = InlineFunctionAllowList.Revision,
            // Null when authentication is off. Such a procedure has no rights to run SQL with once
            // authentication is on; a superuser then gives it an owner.
            Owner = ticket.Principal?.UserName,
            OwnerId = ticket.Principal?.UserId,
            CreatedAt = now,
            UpdatedAt = now,
        };
    }

    /// <summary>Refuses a name that this build gives a meaning of its own, or that a procedure of an extension this node loads has.</summary>
    private void RequireNameFree(string name)
    {
        string? taken = inlineDdl.FindBuiltInMeaning(name)
            ?? (inlineDdl.FindExtensionProcedure(name) is { } extension ? $"a procedure of the extension '{extension}'" : null);

        if (taken is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.ProcedureAlreadyExists,
                $"Cannot create procedure '{name}': the name is already {taken}. Functions and procedures of every kind share one name space");
    }

    /// <summary>Refuses to <paramref name="action"/> a procedure that an installed extension defines, and names the extension.</summary>
    private static void RefuseExtensionProcedure(DatabaseDescriptor database, string name, string action)
    {
        if (InlineProcedureDeltaApplier.ExtensionThatDefinesProcedure(database.Schema, name) is { } extension)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Cannot {action} procedure '{name}': the installed extension '{extension.Name}' defines it");
    }
}
