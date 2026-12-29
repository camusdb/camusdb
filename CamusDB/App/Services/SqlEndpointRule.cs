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

/// <summary>The transport that received a statement. It decides how a refusal names the entry points.</summary>
internal enum SqlTransport
{
    /// <summary>The REST endpoints, such as <c>/execute-sql-query</c>.</summary>
    Rest,

    /// <summary>The gRPC calls of one statement, such as <c>ExecuteQuery</c>.</summary>
    GrpcCall,

    /// <summary>An op on a gRPC <c>BatchExecute</c> stream. It has a query op and a non-query op, and none for DDL.</summary>
    GrpcBatch,
}

/// <summary>
/// Refuses a statement on an entry point that does not run it, with an error that names the statement and the
/// entry point to use. There are three kinds of entry point: query, non-query and DDL.
///
/// <para>A transport asks this after it parses the statement and before it opens a database or begins a
/// transaction. A later check gives an error about the wrong thing: <c>CANCEL QUERY</c> and
/// <c>SHOW QUERIES</c> need no database, and without this check the client is told that the database name is
/// missing.</para>
///
/// <para>The REST and gRPC transports share this class, so they refuse the same statements with the same
/// code. <see cref="StatementScope"/> holds the lists: <see cref="StatementScope.RunsOnQueryPath"/>,
/// <see cref="StatementScope.RunsOnNonQueryPath"/> and <see cref="StatementScope.RunsOnDdlPath"/>.</para>
/// </summary>
internal static class SqlEndpointRule
{
    /// <summary>
    /// The command name of a statement that the query endpoints refuse, such as <c>CANCEL QUERY</c> or
    /// <c>CREATE TABLE</c>; null for a statement they run. A prepared statement stores the answer, because
    /// its executions have no syntax tree. The non-query endpoints need no stored answer: the root node type is
    /// enough for them.
    /// </summary>
    internal static string? RefusedCommand(NodeAst ast) =>
        StatementScope.RunsOnQueryPath(ast) ? null : CommandName(ast);

    /// <summary>The refusal of a query endpoint, or null when it runs the statement.</summary>
    /// <param name="refusedCommand">The answer of <see cref="RefusedCommand"/> for the statement.</param>
    internal static CamusDBException? QueryRefusal(string? refusedCommand, NodeType rootType, SqlTransport transport)
    {
        if (refusedCommand is null)
            return null;

        // The query endpoints run a write that has a RETURNING list, so the message says what is missing.
        string statement = StatementScope.CanReturnWrittenRows(rootType) ? refusedCommand + " without RETURNING" : refusedCommand;

        return Refusal(
            $"{statement} returns no rows", "a query endpoint", TransactionCall(rootType, transport) ?? NonQueryEndpoint(transport));
    }

    /// <summary>The refusal of a non-query endpoint, or null when it runs the statement.</summary>
    internal static CamusDBException? NonQueryRefusal(NodeType rootType, SqlTransport transport)
    {
        if (StatementScope.RunsOnNonQueryPath(rootType))
            return null;

        return TransactionCall(rootType, transport) is { } call
            ? Refusal($"{ReadOnlyStatementRule.CommandName(rootType)} is a transaction command", NonQueryEndpoint(transport), call)
            : Refusal($"{QueryVerb(rootType)} returns rows", NonQueryEndpoint(transport), QueryEndpoint(transport));
    }

    /// <summary>The refusal of a DDL endpoint, or null when it runs the statement.</summary>
    internal static CamusDBException? DdlRefusal(NodeAst ast, SqlTransport transport)
    {
        if (StatementScope.RunsOnDdlPath(ast.nodeType))
            return null;

        string endpoint = transport == SqlTransport.Rest ? "/execute-sql-ddl" : "ExecuteDdl";

        if (TransactionCall(ast.nodeType, transport) is { } call)
            return Refusal($"{CommandName(ast)} is a transaction command", endpoint, call);

        return StatementScope.ReturnsRows(ast.nodeType)
            ? Refusal($"{QueryVerb(ast.nodeType)} is not a DDL statement", endpoint, QueryEndpoint(transport))
            : Refusal($"{CommandName(ast)} is not a DDL statement", endpoint, NonQueryEndpoint(transport));
    }

    /// <summary>
    /// Returns at once when <paramref name="refusal"/> is null. Otherwise throws it, after it ends the explicit
    /// transaction that the request names, as any failed statement does. A statement that runs beside the
    /// transaction (<see cref="StatementScope.RunsBesideOpenTransaction"/>) leaves it open.
    ///
    /// <para>When that transaction is unknown, was killed, or is being committed or rolled back, the error that says
    /// so is thrown instead. The client of a killed transaction learns on its next statement that its writes are
    /// gone, also when that statement is on the wrong entry point.</para>
    /// </summary>
    /// <param name="txnIdPT">The physical part of the transaction id of the request, or 0 when it names none.</param>
    /// <param name="txnIdCounter">The counter part of the transaction id of the request.</param>
    internal static ValueTask EnforceAsync(
        CamusDBException? refusal, NodeType rootType, HttpTransactionCoordinator transactions, long txnIdPT, uint txnIdCounter) =>
        refusal is null
            ? ValueTask.CompletedTask
            : RefuseAsync(refusal, rootType, transactions, txnIdPT, txnIdCounter);

    private static async ValueTask RefuseAsync(
        CamusDBException refusal, NodeType rootType, HttpTransactionCoordinator transactions, long txnIdPT, uint txnIdCounter)
    {
        if (txnIdPT > 0 && !StatementScope.RunsBesideOpenTransaction(rootType))
        {
            // Throws the error of a transaction that takes no more statements.
            _ = transactions.GetState(txnIdPT, txnIdCounter);
            await transactions.RollbackAfterFailedRequestAsync(txnIdPT, txnIdCounter, refusal).ConfigureAwait(false);
        }

        throw refusal;
    }

    private static CamusDBException Refusal(string reason, string endpoint, string alternative) =>
        new(CamusDBErrorCodes.InvalidInput, $"{reason}, so {endpoint} cannot run it. Use {alternative} instead.");

    /// <summary>The command name of a statement that returns no rows, as the client wrote it.</summary>
    private static string CommandName(NodeAst ast)
    {
        if (ReadOnlyStatementRule.WriteStatementName(ast) is { } write)
            return write;

        return StatementScope.IsDatabaseScopedMutation(ast.nodeType)
            ? StatementScope.ServerLevelCommandName(ast.nodeType)
            : ReadOnlyStatementRule.CommandName(ast.nodeType);
    }

    /// <summary>The verb of a statement of <see cref="StatementScope.ReturnsRows(NodeType)"/>: SELECT, SHOW, EXPLAIN or ANALYZE.</summary>
    private static string QueryVerb(NodeType rootType)
    {
        string name = ReadOnlyStatementRule.CommandName(rootType);
        int space = name.IndexOf(' ');
        return space < 0 ? name : name[..space];
    }

    private static string QueryEndpoint(SqlTransport transport) => transport switch
    {
        SqlTransport.Rest => "/execute-sql-query",
        SqlTransport.GrpcCall => "ExecuteQuery",
        _ => "a QUERY op",
    };

    private static string NonQueryEndpoint(SqlTransport transport) => transport switch
    {
        SqlTransport.Rest => "/execute-sql-non-query",
        SqlTransport.GrpcCall => "ExecuteNonQuery",
        _ => "a NON_QUERY op",
    };

    /// <summary>
    /// The call that does the work of <c>BEGIN</c>, <c>COMMIT</c> or <c>ROLLBACK</c>, which no SQL entry point
    /// runs; null for every other statement.
    /// </summary>
    private static string? TransactionCall(NodeType rootType, SqlTransport transport) => (transport, rootType) switch
    {
        (SqlTransport.Rest, NodeType.Begin) => "/start-transaction",
        (SqlTransport.Rest, NodeType.Commit) => "/commit-transaction",
        (SqlTransport.Rest, NodeType.Rollback) => "/rollback-transaction",
        (SqlTransport.GrpcCall, NodeType.Begin) => "StartTransaction",
        (SqlTransport.GrpcCall, NodeType.Commit) => "CommitTransaction",
        (SqlTransport.GrpcCall, NodeType.Rollback) => "RollbackTransaction",
        (_, NodeType.Begin) => "a START op",
        (_, NodeType.Commit) => "a COMMIT op",
        (_, NodeType.Rollback) => "a ROLLBACK op",
        _ => null,
    };
}
