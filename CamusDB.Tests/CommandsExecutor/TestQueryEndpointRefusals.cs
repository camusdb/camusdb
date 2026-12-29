/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A statement that returns no rows, sent to a query entry point: the two REST query endpoints, the gRPC call
/// and the gRPC batch op. The refusal names the statement and the entry point that runs it, with or without a
/// database in the request, and it is an error of the client.
///
/// <para>Before, the answer depended on the request: "DatabaseName is required" without a database, also for
/// <c>CANCEL QUERY</c>, which needs none, and "Unknown query AST stmt" with HTTP 500 with one.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestQueryEndpointRefusals : SqlEndpointFixture
{
    /// <summary>Each entry point that answers with rows.</summary>
    private static readonly Transport[] QueryTransports =
        [Transport.RestQuery, Transport.RestQueryStream, Transport.GrpcQuery, Transport.GrpcBatchQuery];

    /// <summary>One statement that the query entry points refuse, and the name its refusal gives it.</summary>
    private sealed record Refused(string Command, string Sql);

    /// <summary>
    /// A statement of each family. The refusal comes before the statement runs, so the objects they name need
    /// not exist.
    /// </summary>
    private static IEnumerable<Refused> RefusedStatements() =>
    [
        new("CANCEL QUERY", "CANCEL QUERY '1-999999'"),
        new("KILL TRANSACTION", "KILL TRANSACTION '1-999999'"),
        new("FLUSH PRIVILEGES", "FLUSH PRIVILEGES"),
        new("FLUSH SESSIONS", "FLUSH SESSIONS"),
        new("SET CLUSTER SETTING", "SET CLUSTER SETTING query_result_cache_max_entries = 1"),
        new("CREATE USER", "CREATE USER qe_user IDENTIFIED BY 'qe-password-1'"),
        new("GRANT", "GRANT SELECT ON d.* TO qe_user"),
        new("CREATE DATABASE", "CREATE DATABASE qe_never_made"),
        new("ALTER DATABASE ... DROP ALIAS", "ALTER DATABASE d DROP ALIAS old_name"),
        new("BEGIN EDITION", "BEGIN EDITION 'v1'"),
        new("INSERT without RETURNING", "INSERT INTO t (id, n) VALUES (9, 9)"),
        new("INSERT without RETURNING", "INSERT INTO t (id, n) SELECT id + 10, n FROM t"),
        new("UPSERT without RETURNING", "UPSERT INTO t (id, n) VALUES (1, 9)"),
        new("UPDATE without RETURNING", "UPDATE t SET n = 9 WHERE id = 1"),
        new("DELETE without RETURNING", "DELETE FROM t WHERE id = 1"),
        new("DELETE without RETURNING", "WITH old AS (SELECT id FROM t) DELETE FROM t WHERE id IN (SELECT id FROM old)"),
        new("CREATE TABLE", "CREATE TABLE never_made (id INT64 PRIMARY KEY)"),
        new("CREATE TABLE", "CREATE TABLE never_made AS SELECT id FROM t"),
        new("TRUNCATE TABLE", "TRUNCATE TABLE t"),
        new("CREATE INDEX", "CREATE INDEX never_made ON t (n)"),
        new("CREATE VIEW", "CREATE OR REPLACE VIEW never_made AS SELECT id FROM t"),
        new("REFRESH MATERIALIZED VIEW", "REFRESH MATERIALIZED VIEW never_made"),
        new("COMMENT", "COMMENT ON TABLE t IS 'note'"),
        new("CALL", "CALL never_made()"),
        new("EVICT CACHE", "EVICT CACHE ALL"),
    ];

    /// <summary>The entry point that a refusal names for a statement that is not a transaction command.</summary>
    private static string NonQueryEndpoint(Transport transport) => transport switch
    {
        Transport.GrpcQuery => "ExecuteNonQuery",
        Transport.GrpcBatchQuery => "a NON_QUERY op",
        _ => "/execute-sql-non-query",
    };

    private static void AssertRefused(Answer answer, string statement, string alternative, string sql = "") =>
        AssertInvalidInput(answer, $"{statement} returns no rows, so a query endpoint cannot run it. Use {alternative} instead.", sql);

    // ─── Refused statements ───────────────────────────────────────────────────

    /// <summary>One test for all the statements of a transport, because each test creates a database.</summary>
    [Test]
    public async Task AStatementWithoutRows_IsRefusedByName_WithAndWithoutADatabase([ValueSource(nameof(QueryTransports))] Transport transport)
    {
        foreach (Refused refused in RefusedStatements())
        {
            AssertRefused(await Send(transport, refused.Sql, database), refused.Command, NonQueryEndpoint(transport), refused.Sql);
            AssertRefused(await Send(transport, refused.Sql, ""), refused.Command, NonQueryEndpoint(transport), refused.Sql + " (no database)");
        }

        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows(), "the refused statements changed nothing");
    }

    /// <summary>No SQL endpoint runs these three, so the refusal names the call that does their work.</summary>
    [TestCase(Transport.RestQuery, "/start-transaction", "/commit-transaction", "/rollback-transaction")]
    [TestCase(Transport.RestQueryStream, "/start-transaction", "/commit-transaction", "/rollback-transaction")]
    [TestCase(Transport.GrpcQuery, "StartTransaction", "CommitTransaction", "RollbackTransaction")]
    [TestCase(Transport.GrpcBatchQuery, "a START op", "a COMMIT op", "a ROLLBACK op")]
    public async Task ATransactionCommand_NamesTheCallThatDoesIt(Transport transport, string begin, string commit, string rollback)
    {
        AssertRefused(await Send(transport, "BEGIN", database), "BEGIN", begin);
        AssertRefused(await Send(transport, "COMMIT", database), "COMMIT", commit);
        AssertRefused(await Send(transport, "ROLLBACK", ""), "ROLLBACK", rollback);
    }

    /// <summary>An execution of a prepared statement has no syntax tree, so the answer comes from the stored statement.</summary>
    [TestCase("CANCEL QUERY @id", "CANCEL QUERY")]
    [TestCase("UPSERT INTO t (id, n) VALUES (1, @id)", "UPSERT without RETURNING")]
    public async Task APreparedStatementWithoutRows_IsRefusedByName(string sql, string statement)
    {
        AssertRefused(await SendRestPrepared(Transport.RestQuery, sql), statement, "/execute-sql-non-query");
        AssertRefused(await SendRestPrepared(Transport.RestQueryStream, sql), statement, "/execute-sql-non-query");
        AssertRefused(await SendBatchPrepared(BatchStatementKind.Query, sql), statement, "a NON_QUERY op");
        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows());
    }

    // ─── In an open transaction ───────────────────────────────────────────────

    /// <summary>A refused statement is a failed statement of the transaction, so the write before it is not stored.</summary>
    [Test]
    public async Task ARefusedWrite_EndsTheOpenTransaction([ValueSource(nameof(QueryTransports))] Transport transport)
    {
        TxnHandle handle = await Begin();
        await RunNonQuery("UPDATE t SET n = n + 10 WHERE id = 1", handle);

        AssertRefused(await Send(transport, "UPDATE t SET n = 0 WHERE id = 1", database, handle), "UPDATE without RETURNING", NonQueryEndpoint(transport));

        Assert.ThrowsAsync<global::Grpc.Core.RpcException>(() => grpc.CommitTransaction(handle, new TestServerCallContext()));
        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows());
        Assert.AreEqual(0, coordinator.OpenExplicitCount, "the transaction gave its slot back");
    }

    /// <summary>
    /// A cancel, a kill and a flush run beside the transaction, so their failure does not end it on the
    /// endpoints that run them. Sending one to the wrong endpoint does not end it either.
    /// </summary>
    [Test]
    public async Task ARefusedStatementThatRunsBesideTheTransaction_LeavesItOpen([ValueSource(nameof(QueryTransports))] Transport transport)
    {
        TxnHandle handle = await Begin();
        await RunNonQuery("UPDATE t SET n = n + 10 WHERE id = 1", handle);

        AssertRefused(await Send(transport, "CANCEL QUERY '1-999999'", database, handle), "CANCEL QUERY", NonQueryEndpoint(transport));
        AssertRefused(await Send(transport, "KILL TRANSACTION '1-999999'", database, handle), "KILL TRANSACTION", NonQueryEndpoint(transport));
        AssertRefused(await Send(transport, "FLUSH SESSIONS", database, handle), "FLUSH SESSIONS", NonQueryEndpoint(transport));

        await grpc.CommitTransaction(handle, new TestServerCallContext());
        CollectionAssert.AreEqual(new[] { (1L, 15L) }, await Rows());
    }

    [Test]
    public async Task ATransactionThatTakesNoMoreStatements_ReportsItsOwnError([ValueSource(nameof(QueryTransports))] Transport transport) =>
        await AssertTheErrorOfTheTransactionComesFirst(transport, "UPDATE t SET n = 0 WHERE id = 1");

    // ─── Statements that the query entry points run ───────────────────────────

    /// <summary>
    /// The refusal must not catch a statement that these entry points run: a write with a RETURNING list, and
    /// SET TRANSACTION, which returns no rows and which a client can send to either kind of entry point.
    /// </summary>
    [Test]
    public async Task AStatementThatTheQueryEntryPointsRun_StillRuns([ValueSource(nameof(QueryTransports))] Transport transport)
    {
        string[] statements =
        [
            "SELECT id FROM t", "SELECT id FROM t FOR UPDATE", "EXPLAIN SELECT id FROM t", "SHOW TABLES", "SHOW GRANTS FOR PUBLIC", "ANALYZE t",
            "UPDATE t SET n = 5 WHERE id = 1 RETURNING id", "WITH a AS (SELECT 1 AS x) UPDATE t SET n = 5 WHERE id = 1 RETURNING id",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        ];

        foreach (string sql in statements)
        {
            Answer answer = await Send(transport, sql, database);
            Assert.IsNull(answer.Code, $"{sql}: {answer.Message}");
        }
    }

    [Test]
    public async Task SetTransaction_RunsInAnOpenTransaction([ValueSource(nameof(QueryTransports))] Transport transport)
    {
        TxnHandle handle = await Begin();

        Answer answer = await Send(transport, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", database, handle);
        Assert.IsNull(answer.Code, answer.Message);

        await RunNonQuery("UPDATE t SET n = 6 WHERE id = 1", handle);
        await grpc.CommitTransaction(handle, new TestServerCallContext());
        CollectionAssert.AreEqual(new[] { (1L, 6L) }, await Rows());
    }

    /// <summary>A server-level query needs no database, and a database query without one still says so.</summary>
    [Test]
    public async Task AQueryWithoutADatabase_KeepsItsAnswer([ValueSource(nameof(QueryTransports))] Transport transport)
    {
        Answer serverLevel = await Send(transport, "SHOW QUERIES", "");
        Assert.IsNull(serverLevel.Code, serverLevel.Message);

        Answer select = await Send(transport, "SELECT id FROM t", "");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, select.Code);
        StringAssert.Contains("DatabaseName is required", select.Message);
    }

    // ─── The list against the engine ──────────────────────────────────────────

    /// <summary>
    /// The query dispatch of the engine has no branch for a statement that the transports refuse. If it gains
    /// one, <see cref="StatementScope.RunsOnQueryPath"/> must list the statement, or no client can reach it.
    /// </summary>
    [Test]
    public async Task TheEngineHasNoQueryBranch_ForARefusedStatement()
    {
        foreach (Refused refused in RefusedStatements())
        {
            KvTransaction tx = await coordinator.StartAsync(database);
            try
            {
                CamusDBException unknown = Assert.ThrowsAsync<CamusDBException>(
                    () => executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, database, refused.Sql, parameters: null)), refused.Sql)!;
                Assert.AreEqual(CamusDBErrorCodes.InvalidAstStmt, unknown.Code, $"{refused.Sql}: {unknown.Message}");
            }
            finally
            {
                await coordinator.RollbackIfNotCompletedAsync(tx);
            }
        }
    }
}
