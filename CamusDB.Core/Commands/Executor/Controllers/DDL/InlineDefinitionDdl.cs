/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Extensions;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Core.SQLParser;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// What the DDL of inline functions (<see cref="FunctionDdlService"/>) and of inline procedures
/// (<see cref="ProcedureDdlService"/>) have in common: how a parameter list, a type and a name are read from
/// the statement, which names this build already uses, who can become an owner, and where and under which
/// lock the proposal runs. One copy, so the two kinds of definition accept the same types and names.
/// </summary>
internal sealed class InlineDefinitionDdl
{
    private readonly ExecutorContext context;

    private readonly CamusDB.Core.Auth.AuthService? authService;

    public InlineDefinitionDdl(ExecutorContext context, CamusDB.Core.Auth.AuthService? authService, InlineDefinitionRateLimiter limiter)
    {
        this.context = context;
        this.authService = authService;
        Limiter = limiter;
    }

    /// <summary>The count of the statements that compile inline C#, one per engine for every kind of body.</summary>
    public InlineDefinitionRateLimiter Limiter { get; }

    /// <summary>The runtime that compiles inline bodies; refuses the statement on an engine that has none.</summary>
    public InlineFunctionRuntime RequireRuntime() =>
        context.ExtensionScopes.InlineFunctions
            ?? throw new CamusDBException(CamusDBErrorCodes.InlineFunctionsDisabled, "This engine was built without support for inline functions");

    /// <summary>Refuses a <c>LANGUAGE</c> other than the one supported language.</summary>
    public static void RequireCSharp(string language, string statement)
    {
        if (!string.Equals(language, InlineFunctionDefinition.CSharp, StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Language '{language}' is not supported for {statement}; the only language is {InlineFunctionDefinition.CSharp}");
    }

    /// <summary>The name in <c>leftAst</c>, which must be a plain identifier. <paramref name="kind"/> is "function" or "procedure".</summary>
    public static string RequireName(NodeAst ast, string kind)
    {
        string? name = ast.leftAst?.yytext;

        if (!InlineFunctionSignature.IsPlainName(name))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Invalid {kind} name '{name}': a {kind} name is a plain identifier (a letter or underscore, then letters, digits and underscores)");

        return name!;
    }

    /// <summary>
    /// The parameters of the statement, in order. The compiler checks the names; this checks the types.
    /// <paramref name="label"/> is "Function" or "Procedure", the first word of a refusal.
    /// </summary>
    public static List<InlineFunctionParameter> ReadParameters(NodeAst? list, string label, string name)
    {
        List<InlineFunctionParameter> parameters = [];

        // The parameter list is left-deep: unwind it with a loop, last parameter first.
        for (NodeAst? node = list; node is not null;)
        {
            NodeAst parameter = node.nodeType == NodeType.FunctionParameterList ? node.rightAst! : node;
            string parameterName = parameter.leftAst!.yytext ?? "";
            (ColumnType type, ColumnType? element) = ReadType(parameter.rightAst!, label, name, $"parameter '{parameterName}'");

            parameters.Add(new InlineFunctionParameter { Name = parameterName, Type = type, ElementType = element });
            node = node.nodeType == NodeType.FunctionParameterList ? node.leftAst : null;
        }

        parameters.Reverse();
        return parameters;
    }

    /// <summary>Reads one SQL type and refuses a type that an inline body cannot take or return.</summary>
    public static (ColumnType Type, ColumnType? Element) ReadType(NodeAst node, string label, string name, string what)
    {
        (ColumnType Type, ColumnType? Element)? read = node.nodeType switch
        {
            NodeType.TypeInteger64 => (ColumnType.Integer64, null),
            NodeType.TypeFloat64 => (ColumnType.Float64, null),
            NodeType.TypeFloat32 => (ColumnType.Float32, null),
            NodeType.TypeBool => (ColumnType.Bool, null),
            NodeType.TypeString => (ColumnType.String, null),
            NodeType.TypeUuid => (ColumnType.Uuid, null),
            NodeType.TypeBytes => (ColumnType.Bytes, null),
            NodeType.TypeDateTime => (ColumnType.DateTime, null),
            NodeType.TypeNumeric => (ColumnType.Numeric, null),
            NodeType.TypeArray when node.leftAst is { nodeType: not NodeType.TypeArray } element && ReadType(element, label, name, what) is { Element: null } scalar =>
                (ColumnType.Array, scalar.Type),
            _ => null,
        };

        if (read is not { } type || !InlineFunctionSignature.IsAccepted(type.Type, type.Element))
            throw new CamusDBException(
                CamusDBErrorCodes.InlineFunctionRefused,
                $"{label} '{name}' is refused: the type of {what} is not accepted; the accepted types are {InlineFunctionSignature.AcceptedTypes}");

        return type;
    }

    /// <summary>
    /// What <paramref name="name"/> already means in this build, or null when it is free: a built-in scalar
    /// function, a reserved aggregate name, a built-in table function, or a function of an extension this
    /// node loads (installed in the database or not: a later <c>CREATE EXTENSION</c> must not find its name
    /// taken).
    /// </summary>
    public string? FindBuiltInMeaning(string name)
    {
        string lowered = name.ToLowerInvariant();

        if (ScalarFunctionEvaluator.IsBuiltInScalarFunction(lowered))
            return "a built-in function";

        if (Queries.AggregateFunctionCatalog.IsReservedName(lowered))
            return "an aggregate";

        if (TableFunctionRegistry.IsBuiltInTableFunction(lowered))
            return "a built-in table function";

        foreach (LoadedExtension extension in context.Extensions.Extensions)
        {
            if (extension.DefinesCallable(lowered))
                return $"a function of the extension '{extension.Name}'";
        }

        return null;
    }

    /// <summary>The name of the extension this node loads that defines a procedure called <paramref name="name"/>, or null.</summary>
    public string? FindExtensionProcedure(string name)
    {
        foreach (LoadedExtension extension in context.Extensions.Extensions)
        {
            foreach (string procedure in extension.Procedures)
            {
                if (string.Equals(procedure, name, StringComparison.OrdinalIgnoreCase))
                    return extension.Name;
            }
        }

        return null;
    }

    /// <summary>
    /// The name and id to record for a new owner. The owner must exist now, with an id: the ownership check
    /// compares ids, so a name alone would leave an object that only a superuser can change. With no auth
    /// service there are no users to check, and the name is kept as it is.
    /// </summary>
    public async Task<(string Owner, string? OwnerId)> ResolveNewOwnerAsync(string newOwnerName, string kind)
    {
        if (authService is null)
            return (newOwnerName, null);

        UserRecord? newOwner = await authService.TryGetUserAsync(newOwnerName).ConfigureAwait(false);

        if (newOwner is null || string.IsNullOrEmpty(newOwner.Id))
            throw new CamusDBException(
                CamusDBErrorCodes.UserDoesNotExist,
                $"User '{newOwnerName}' does not exist, or predates user ids and cannot own a {kind}");

        return (newOwner.Name, newOwner.Id);
    }

    /// <summary>
    /// Runs <paramref name="change"/>, the schema change of <c>OWNER TO</c>, under the owner fence of the routine,
    /// so that no grant of the former owner commits after it. In a DDL transaction the fence is a part of
    /// <paramref name="ticket"/>'s transaction. With no auth service, or for a routine that does not exist, it
    /// runs the change only: there is nobody to fence, or the change refuses the statement.
    /// </summary>
    public async Task ChangeOwnerAsync(
        DatabaseDescriptor database, ExecutableRoutine? routine, string? newOwnerId, Models.Tickets.ExecuteSQLTicket ticket, Func<Task> change)
    {
        if (authService is null || routine is null)
        {
            await change().ConfigureAwait(false);
            return;
        }

        Transactions.KvTransaction? transaction =
            Catalogs.Transactional.TransactionSchemaScope.OverlayFor(database) is not null ? ticket.TxnState : null;

        await authService.ChangeRoutineOwnerAsync(routine.Value.ToScope(database), newOwnerId, transaction, change).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs a proposal under the database's DDL semaphore, as the table DDL does, so the dependency
    /// check of a drop or a replace and a concurrent <c>CREATE TABLE</c>, <c>CREATE VIEW</c> or
    /// <c>CREATE PROCEDURE</c> that calls the function are not built against the same schema.
    /// </summary>
    public static async Task InDdlGateAsync(DatabaseDescriptor database, Func<Task> proposal)
    {
        await database.SchemaDdlSemaphore.WaitAsync().ConfigureAwait(false);
        try
        {
            await proposal().ConfigureAwait(false);
        }
        finally
        {
            database.SchemaDdlSemaphore.Release();
        }
    }

    /// <summary>
    /// Refuses the statement on a node that does not lead the database's schema log. Inside a transaction
    /// with a private schema it runs on any node: its delta joins the change set, which reaches the schema
    /// leader at the commit, and the commit refuses a change set whose base schema moved.
    /// </summary>
    public async Task RequireSchemaLeaderAsync(DatabaseDescriptor database, string statement)
    {
        if (!context.IsClusterMode || TransactionSchemaScope.OverlayFor(database) is not null)
            return;

        if (await database.Kahuna.AmISchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false))
            return;

        string leader = await database.Kahuna.WaitForSchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false);
        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"{statement} must be executed by schema leader '{leader}' for database '{database.Name}'");
    }

    /// <summary>The time to record for a change: the cluster clock, or zero on an engine with no node.</summary>
    public HLCTimestamp Now() =>
        context.SharedNode is { } node
            ? node.Raft.HybridLogicalClock.SendOrLocalEvent(node.Raft.GetLocalNodeId())
            : default;
}
