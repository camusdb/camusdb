/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.SQLParser;

namespace CamusDB.App.Services;

/// <summary>The row-returning entry point that received a statement. It decides which alternative a refusal names.</summary>
internal enum QueryEndpoint
{
    /// <summary><c>/execute-sql-query</c> and <c>/execute-sql-query-stream</c>.</summary>
    Rest,

    /// <summary>The gRPC call <c>ExecuteQuery</c>.</summary>
    GrpcCall,

    /// <summary>A <c>QUERY</c> op on a gRPC <c>BatchExecute</c> stream.</summary>
    GrpcBatch,
}

/// <summary>
/// Refuses a statement that returns no rows on a row-returning entry point, with an error that names the
/// statement and the entry point that runs it.
///
/// <para>A transport asks this after it parses the statement and before it opens a database or begins a
/// transaction. A later check gives an error about the wrong thing: <c>CANCEL QUERY</c> needs no database,
/// and without this check the client is told that the database name is missing.</para>
///
/// <para>The REST and gRPC transports share this class, so they refuse the same statements with the same
/// code. <see cref="StatementScope.RunsOnQueryPath"/> holds the list of the statements that pass.</para>
/// </summary>
internal static class QueryEndpointRule
{
    /// <summary>
    /// The command name of a statement that the query endpoints refuse, such as <c>CANCEL QUERY</c> or
    /// <c>CREATE TABLE</c>; null for a statement they run. A prepared statement stores the answer, because
    /// its executions have no syntax tree.
    /// </summary>
    internal static string? RefusedCommand(NodeAst ast)
    {
        if (StatementScope.RunsOnQueryPath(ast))
            return null;

        if (ReadOnlyStatementRule.WriteStatementName(ast) is { } write)
            return write;

        return StatementScope.IsDatabaseScopedMutation(ast.nodeType)
            ? StatementScope.ServerLevelCommandName(ast.nodeType)
            : ReadOnlyStatementRule.CommandName(ast.nodeType);
    }

    /// <summary>
    /// Returns at once when <paramref name="refusedCommand"/> is null. Otherwise throws the refusal, after it
    /// ends the explicit transaction that the request names, as any failed statement does. A statement that
    /// runs beside the transaction (<see cref="StatementScope.RunsBesideOpenTransaction"/>) leaves it open.
    /// </summary>
    /// <param name="refusedCommand">The answer of <see cref="RefusedCommand"/> for the statement.</param>
    /// <param name="txnIdPT">The physical part of the transaction id of the request, or 0 when it names none.</param>
    /// <param name="txnIdCounter">The counter part of the transaction id of the request.</param>
    internal static ValueTask EnforceAsync(
        string? refusedCommand, NodeType rootType, QueryEndpoint endpoint,
        HttpTransactionCoordinator transactions, long txnIdPT, uint txnIdCounter) =>
        refusedCommand is null
            ? ValueTask.CompletedTask
            : RefuseAsync(refusedCommand, rootType, endpoint, transactions, txnIdPT, txnIdCounter);

    private static async ValueTask RefuseAsync(
        string command, NodeType rootType, QueryEndpoint endpoint,
        HttpTransactionCoordinator transactions, long txnIdPT, uint txnIdCounter)
    {
        // The query endpoints run a write that has a RETURNING list, so the message says what is missing.
        string statement = StatementScope.CanReturnWrittenRows(rootType) ? command + " without RETURNING" : command;

        CamusDBException refusal = new(
            CamusDBErrorCodes.InvalidInput,
            $"{statement} returns no rows, so a query endpoint cannot run it. Use {Alternative(rootType, endpoint)} instead.");

        if (!StatementScope.RunsBesideOpenTransaction(rootType))
            await transactions.RollbackAfterFailedRequestAsync(txnIdPT, txnIdCounter, refusal).ConfigureAwait(false);

        throw refusal;
    }

    /// <summary>
    /// What the client uses in place of the query endpoint. No SQL endpoint runs <c>BEGIN</c>, <c>COMMIT</c> or
    /// <c>ROLLBACK</c>: each transport has a call of its own for them.
    /// </summary>
    private static string Alternative(NodeType rootType, QueryEndpoint endpoint) => (endpoint, rootType) switch
    {
        (QueryEndpoint.Rest, NodeType.Begin) => "/start-transaction",
        (QueryEndpoint.Rest, NodeType.Commit) => "/commit-transaction",
        (QueryEndpoint.Rest, NodeType.Rollback) => "/rollback-transaction",
        (QueryEndpoint.Rest, _) => "/execute-sql-non-query",
        (QueryEndpoint.GrpcCall, NodeType.Begin) => "StartTransaction",
        (QueryEndpoint.GrpcCall, NodeType.Commit) => "CommitTransaction",
        (QueryEndpoint.GrpcCall, NodeType.Rollback) => "RollbackTransaction",
        (QueryEndpoint.GrpcCall, _) => "ExecuteNonQuery",
        (_, NodeType.Begin) => "a START op",
        (_, NodeType.Commit) => "a COMMIT op",
        (_, NodeType.Rollback) => "a ROLLBACK op",
        _ => "a NON_QUERY op",
    };
}
