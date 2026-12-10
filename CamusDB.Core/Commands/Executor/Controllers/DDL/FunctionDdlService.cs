/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Extensions;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Core.SQLParser;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// Runs <c>CREATE [OR REPLACE] FUNCTION ... LANGUAGE csharp</c>, <c>DROP FUNCTION [IF EXISTS]</c> and
/// <c>ALTER FUNCTION ... OWNER TO</c>: builds the function record from the statement, compiles the
/// body to check it, and proposes the replicated delta through <see cref="CatalogsManager"/>.
///
/// <para><b>The proposer compiles; the log carries source.</b> <c>CREATE FUNCTION</c> compiles the
/// body on this node, all the way to bound code, before it takes any lock. A body that the compiler
/// or the allowed list refuses therefore never reaches the schema log, and the author gets the
/// diagnostics in the response. The delta carries the source text and its hash. Every node, this one
/// included, compiles the function again at its first call.</para>
///
/// <para><b>One name space.</b> A function cannot take the name of a built-in function, an aggregate,
/// a table function, an inline procedure, or a member of an extension that this node loads or the database installed. The
/// built-in part is checked here, against this build; the installed part is checked under the schema
/// lock and again in the replicated apply, which orders it against a concurrent
/// <c>CREATE EXTENSION</c>.</para>
///
/// <para><b>Privileges.</b> The statement authorizer requires the <c>CREATE</c> privilege on the
/// database for <c>CREATE FUNCTION</c>. Replacing, dropping and giving away a function need its owner
/// or a superuser, and that check runs here, under the schema lock, against the record the statement
/// changes: a replace changes what every view and CHECK that calls the function means. The creator
/// owns a new function; a replace keeps the owner.</para>
///
/// <para><b>Dependents.</b> <c>DROP FUNCTION</c>, and a replace that changes the parameter types or the
/// result type, are refused while a column default, a CHECK constraint, a view, a materialized view or
/// the body of an inline trigger or procedure calls the function. A replace that keeps the signature but changes
/// what the function computes (its body, its parameter names or its NULL rule) is refused while a
/// CHECK constraint calls it: the owner of a function needs no right on the table, and a new body such
/// as <c>return true;</c> would turn the table's constraint off for every later write, while the rows
/// already stored were only checked against the old body. Drop the constraint, replace the function
/// and add the constraint again, which checks the stored rows. Defaults, views and materialized views
/// see the new body at their next evaluation.</para>
///
/// <para><b>Runs on the schema leader</b>, under the database's DDL semaphore, like extension, view
/// and sequence DDL. Inside a transaction with a private schema it runs on any node, and only that
/// transaction calls the function before the commit.</para>
///
/// <para><b>Rate.</b> <c>CREATE [OR REPLACE] FUNCTION</c> counts against the caller's limit of
/// statements that compile inline C# (<see cref="InlineDefinitionRateLimiter"/>), right before the
/// compile.</para>
/// </summary>
internal sealed class FunctionDdlService
{
    private readonly CatalogsManager catalogs;

    private readonly SqlParserCache sqlParserCache;

    private readonly Auth.StatementAuthorizer authorizer;

    private readonly InlineDefinitionDdl inlineDdl;

    public FunctionDdlService(
        CatalogsManager catalogs, SqlParserCache sqlParserCache, Auth.StatementAuthorizer authorizer, InlineDefinitionDdl inlineDdl)
    {
        this.catalogs = catalogs;
        this.sqlParserCache = sqlParserCache;
        this.authorizer = authorizer;
        this.inlineDdl = inlineDdl;
    }

    public async Task CreateAsync(DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket)
    {
        InlineFunctionRuntime runtime = inlineDdl.RequireRuntime();

        if (!runtime.Enabled)
            throw new CamusDBException(
                CamusDBErrorCodes.InlineFunctionsDisabled,
                "CREATE FUNCTION is not enabled on this node; set inline_functions_enabled to true on every node and restart them");

        bool replace = ast.nodeType == NodeType.CreateOrReplaceFunction;
        InlineFunctionDefinition function = BuildRecord(ast, ticket);

        if (inlineDdl.FindBuiltInMeaning(function.Name) is { } taken)
            throw new CamusDBException(
                CamusDBErrorCodes.FunctionAlreadyExists,
                $"Cannot create function '{function.Name}': the name is already {taken}. Functions of every kind share one name space");

        await inlineDdl.RequireSchemaLeaderAsync(database, "CREATE FUNCTION").ConfigureAwait(false);

        // After the checks that refuse without a compile, before the compile: the compile here and the
        // one on every node at the next call are the cost the limit bounds, and a body that fails to
        // compile costs the same.
        inlineDdl.Limiter.Admit(database.Options, ticket.Principal, replace ? "CREATE OR REPLACE FUNCTION" : "CREATE FUNCTION");

        // Before any lock: the compile takes milliseconds to seconds, and a refused body must not
        // have held the schema of the database for that time.
        runtime.Validate(function, ticket.CancellationToken);

        await InlineDefinitionDdl.InDdlGateAsync(database, () => catalogs.CreateOrReplaceFunctionAsync(
            database,
            function,
            replace,
            checkNew: schema =>
            {
                InlineFunctionDeltaApplier.RequireNameFreeOfProcedures(schema, function.Name);

                if (InlineFunctionDeltaApplier.ExtensionThatDefines(schema, function.Name) is { } extension)
                    throw new CamusDBException(
                        CamusDBErrorCodes.FunctionAlreadyExists,
                        $"Cannot create function '{function.Name}': the installed extension '{extension.Name}' defines a function of that name");

                if (runtime.MaxFunctionsPerDatabase > 0 && schema.Functions.Count >= runtime.MaxFunctionsPerDatabase)
                    throw new CamusDBException(
                        CamusDBErrorCodes.SchemaLimitExceeded,
                        $"Database '{database.Name}' would exceed the maximum of {runtime.MaxFunctionsPerDatabase} inline functions per database (max_inline_functions_per_database)");
            },
            checkReplace: (schema, existing, next) =>
            {
                authorizer.RequireFunctionOwnership(database, existing, ticket, "replace");

                if (existing.HasSameSignature(next))
                {
                    if (existing.HasSameMeaning(next))
                        return;

                    List<string> checks = ExtensionDependencyFinder.FindCheckCallers(schema, existing.Name);

                    if (checks.Count > 0)
                        throw new CamusDBException(
                            CamusDBErrorCodes.FunctionHasDependents,
                            $"Cannot change the body of function '{existing.Name}' because these CHECK constraints call it: {string.Join(", ", checks)}; " +
                            "drop each constraint, replace the function, then add the constraint again, which checks the stored rows");

                    return;
                }

                List<string> dependents = ExtensionDependencyFinder.FindCallers(schema, existing.Name, Parse);

                if (dependents.Count > 0)
                    throw new CamusDBException(
                        CamusDBErrorCodes.FunctionHasDependents,
                        $"Cannot change the parameter types or the result type of function '{existing.Name}' " +
                        $"({InlineFunctionSignature.Describe(existing)}) because these objects call it: {string.Join(", ", dependents)}");
            })).ConfigureAwait(false);
    }

    public async Task DropAsync(DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket)
    {
        string name = InlineDefinitionDdl.RequireName(ast, "function");
        bool ifExists = ast.yytext == "if exists";

        await inlineDdl.RequireSchemaLeaderAsync(database, "DROP FUNCTION").ConfigureAwait(false);

        // IF EXISTS only forgives a function that does not exist. Ownership and dependents still refuse.
        if (ifExists && !database.Schema.Functions.ContainsKey(name))
            return;

        try
        {
            await InlineDefinitionDdl.InDdlGateAsync(database, () => catalogs.DropFunctionAsync(database, name, (schema, existing) =>
            {
                authorizer.RequireFunctionOwnership(database, existing, ticket, "drop");

                List<string> dependents = ExtensionDependencyFinder.FindCallers(schema, existing.Name, Parse);

                if (dependents.Count > 0)
                    throw new CamusDBException(
                        CamusDBErrorCodes.FunctionHasDependents,
                        $"Cannot drop function '{existing.Name}' because these objects call it: {string.Join(", ", dependents)}");
            })).ConfigureAwait(false);
        }
        catch (CamusDBException exception) when (ifExists && exception.Code == CamusDBErrorCodes.FunctionNotFound)
        {
            // A concurrent DROP FUNCTION removed it between the check above and the proposal.
        }
    }

    public async Task AlterOwnerAsync(DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket)
    {
        string name = InlineDefinitionDdl.RequireName(ast, "function");
        string newOwnerName = ast.rightAst!.yytext!;

        await inlineDdl.RequireSchemaLeaderAsync(database, "ALTER FUNCTION").ConfigureAwait(false);

        (string owner, string? ownerId) = await inlineDdl.ResolveNewOwnerAsync(newOwnerName, "function").ConfigureAwait(false);

        HLCTimestamp now = inlineDdl.Now();

        ExecutableRoutine? routine = ExecutableRoutine.Find(database.Schema, GrantScopeKind.Function, name);

        await inlineDdl.ChangeOwnerAsync(database, routine, ownerId, ticket, () =>
            InlineDefinitionDdl.InDdlGateAsync(database, () => catalogs.SetFunctionOwnerAsync(
                database, name, owner, ownerId, now,
                (_, existing) => authorizer.RequireFunctionOwnership(database, existing, ticket, "change the owner of")))).ConfigureAwait(false);
    }

    // ─── The record ──────────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Builds the record of the function the statement defines. Checks the shape of the statement:
    /// a plain name, the one supported language, and parameter and result types from the accepted
    /// set. The compiler checks the body and the parameter names.
    /// </summary>
    private InlineFunctionDefinition BuildRecord(NodeAst ast, ExecuteSQLTicket ticket)
    {
        string name = InlineDefinitionDdl.RequireName(ast, "function");
        InlineDefinitionDdl.RequireCSharp(ast.extendedThree?.yytext ?? "", "CREATE FUNCTION");

        (ColumnType returnType, ColumnType? returnElement) = InlineDefinitionDdl.ReadType(ast.extendedOne!, "Function", name, "the result");

        List<InlineFunctionParameter> parameters = InlineDefinitionDdl.ReadParameters(ast.rightAst, "Function", name);

        string source = ast.extendedTwo?.yytext ?? "";
        HLCTimestamp now = inlineDdl.Now();

        // Null when authentication is off; then no ownership check applies either.
        Principal? principal = ticket.Principal;

        return new InlineFunctionDefinition
        {
            Name = name,
            Parameters = parameters,
            ReturnType = returnType,
            ReturnElementType = returnElement,
            NullInput = ast.yytext == "called" ? InlineFunctionNullInput.Called : InlineFunctionNullInput.ReturnsNull,
            Language = InlineFunctionDefinition.CSharp,
            Source = source,
            SourceSha256 = InlineFunctionRuntime.SourceHash(source),
            LanguageVersion = InlineFunctionRuntime.LanguageVersion,
            RuleRevision = InlineFunctionAllowList.Revision,
            Owner = principal?.UserName,
            OwnerId = principal?.UserId,
            CreatedAt = now,
            UpdatedAt = now,
        };
    }

    private NodeAst Parse(string sql) => SQLParserProcessor.Parse(sql, sqlParserCache);
}
