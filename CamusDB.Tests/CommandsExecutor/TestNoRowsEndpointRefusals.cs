/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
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
/// A statement sent to a non-query or DDL entry point that does not run it. The refusal names the statement and the
/// entry point that runs it, with or without a database in the request, and it is an error of the client.
///
/// <para>Before, the answer depended on the request: "DatabaseName is required to start a transaction" without a
/// database, also for <c>SHOW QUERIES</c>, which needs none, and "Unknown non-query AST stmt" or "Unknown DDL AST
/// stmt" with HTTP 500 with one.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestNoRowsEndpointRefusals : SqlEndpointFixture
{
    private static readonly Transport[] NonQueryTransports = [Transport.RestNonQuery, Transport.GrpcNonQuery, Transport.GrpcBatchNonQuery];

    private static readonly Transport[] DdlTransports = [Transport.RestDdl, Transport.GrpcDdl];

    private static readonly Transport[] NoRowsTransports = [.. NonQueryTransports, .. DdlTransports];

    /// <summary>A statement of each form that returns rows, and the name its refusal gives it.</summary>
    private static readonly (string Command, string Sql)[] Queries =
    [
        ("SELECT", "SELECT id FROM t"),
        ("SELECT", "SELECT 1"),
        ("SELECT", "SELECT id FROM t FOR UPDATE"),
        ("SELECT", "WITH a AS (SELECT id FROM t) SELECT id FROM a"),
        ("EXPLAIN", "EXPLAIN SELECT id FROM t"),
        ("EXPLAIN", "EXPLAIN (ANALYZE) SELECT id FROM t"),
        ("ANALYZE", "ANALYZE t"),
        ("SHOW", "SHOW TABLES"),
        ("SHOW", "SHOW CREATE TABLE t"),
        ("SHOW", "SHOW DATABASES"),
        ("SHOW", "SHOW QUERIES"),
        ("SHOW", "SHOW CLUSTER QUERIES"),
        ("SHOW", "SHOW GRANTS FOR PUBLIC"),
    ];

    /// <summary>The statements that a non-query entry point runs and a DDL entry point does not.</summary>
    private static readonly (string Command, string Sql)[] NonQueryOnly =
    [
        ("INSERT", "INSERT INTO t (id, n) VALUES (9, 9)"),
        ("INSERT", "INSERT INTO t (id, n) VALUES (9, 9) RETURNING id"),
        ("INSERT", "INSERT INTO t (id, n) SELECT id + 10, n FROM t"),
        ("UPSERT", "UPSERT INTO t (id, n) VALUES (1, 9)"),
        ("UPDATE", "UPDATE t SET n = 9 WHERE id = 1"),
        ("UPDATE", "WITH a AS (SELECT 1 AS x) UPDATE t SET n = 9 WHERE id = 1"),
        ("DELETE", "DELETE FROM t WHERE id = 1"),
        ("CALL", "CALL never_made()"),
        ("EVICT CACHE", "EVICT CACHE ALL"),
        ("EVICT CACHE", "EVICT CACHE 'never_made'"),
        ("SET TRANSACTION", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        ("SET TRANSACTION", "SET TRANSACTION LOCKING OPTIMISTIC"),
        ("SET TRANSACTION", "SET TRANSACTION PRIORITY LOW"),
    ];

    /// <summary>
    /// Statements that both kinds of entry point run: schema DDL, the forms that are not in
    /// <see cref="StatementScope.IsSchemaDdl"/>, and server-level statements. Each runs on a new database, in this
    /// order, and drops what it makes, so a second pass gives the same answers.
    /// </summary>
    private static readonly string[] RunOnBoth =
    [
        "CREATE TABLE made (id INT64 PRIMARY KEY, n INT64)",
        "CREATE INDEX made_n ON made (n)",
        "ALTER TABLE made ADD COLUMN s STRING",
        "COMMENT ON TABLE made IS 'note'",
        "COMMENT ON COLUMN made.n IS 'note'",
        "CREATE TABLE copied AS SELECT id, n FROM t",
        "TRUNCATE TABLE copied",
        "CREATE VIEW seen AS SELECT id FROM t",
        "DROP VIEW seen",
        "CREATE MATERIALIZED VIEW stored AS SELECT id FROM t",
        "REFRESH MATERIALIZED VIEW stored",
        "DROP MATERIALIZED VIEW stored",
        "CREATE SEQUENCE counted",
        "DROP SEQUENCE counted",
        "DROP TABLE copied",
        "DROP TABLE made",
        "FLUSH PRIVILEGES",
        "FLUSH SESSIONS",
    ];

    private static bool IsDdl(Transport transport) => transport is Transport.RestDdl or Transport.GrpcDdl;

    /// <summary>The name of the entry point in its refusal.</summary>
    private static string Name(Transport transport) => transport switch
    {
        Transport.RestNonQuery => "/execute-sql-non-query",
        Transport.GrpcNonQuery => "ExecuteNonQuery",
        Transport.GrpcBatchNonQuery => "a NON_QUERY op",
        Transport.RestDdl => "/execute-sql-ddl",
        _ => "ExecuteDdl",
    };

    private static string QueryEndpoint(Transport transport) => transport switch
    {
        Transport.RestNonQuery or Transport.RestDdl => "/execute-sql-query",
        Transport.GrpcBatchNonQuery => "a QUERY op",
        _ => "ExecuteQuery",
    };

    private static void AssertRefused(Answer answer, Transport transport, string reason, string alternative, string sql) =>
        AssertInvalidInput(answer, $"{reason}, so {Name(transport)} cannot run it. Use {alternative} instead.", sql);

    // ─── Refused statements ───────────────────────────────────────────────────

    /// <summary>One test for all the statements of a transport, because each test creates a database.</summary>
    [Test]
    public async Task AQuery_IsRefusedByName_WithAndWithoutADatabase([ValueSource(nameof(NoRowsTransports))] Transport transport)
    {
        foreach ((string command, string sql) in Queries)
        {
            string reason = command + (IsDdl(transport) ? " is not a DDL statement" : " returns rows");

            AssertRefused(await Send(transport, sql, database), transport, reason, QueryEndpoint(transport), sql);
            AssertRefused(await Send(transport, sql, ""), transport, reason, QueryEndpoint(transport), sql + " (no database)");
        }
    }

    /// <summary>The non-query endpoint also answers with the rows of a RETURNING list, so it is the alternative for every write.</summary>
    [Test]
    public async Task AStatementThatIsNotDdl_IsRefusedByName_OnADdlEndpoint([ValueSource(nameof(DdlTransports))] Transport transport)
    {
        string alternative = transport == Transport.RestDdl ? "/execute-sql-non-query" : "ExecuteNonQuery";

        foreach ((string command, string sql) in NonQueryOnly)
        {
            AssertRefused(await Send(transport, sql, database), transport, command + " is not a DDL statement", alternative, sql);
            AssertRefused(await Send(transport, sql, ""), transport, command + " is not a DDL statement", alternative, sql + " (no database)");
        }

        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows(), "the refused statements changed nothing");
    }

    /// <summary>No SQL endpoint runs these three, so the refusal names the call that does their work.</summary>
    [TestCase(Transport.RestNonQuery, "/start-transaction", "/commit-transaction", "/rollback-transaction")]
    [TestCase(Transport.RestDdl, "/start-transaction", "/commit-transaction", "/rollback-transaction")]
    [TestCase(Transport.GrpcNonQuery, "StartTransaction", "CommitTransaction", "RollbackTransaction")]
    [TestCase(Transport.GrpcDdl, "StartTransaction", "CommitTransaction", "RollbackTransaction")]
    [TestCase(Transport.GrpcBatchNonQuery, "a START op", "a COMMIT op", "a ROLLBACK op")]
    public async Task ATransactionCommand_NamesTheCallThatDoesIt(Transport transport, string begin, string commit, string rollback)
    {
        AssertRefused(await Send(transport, "BEGIN", database), transport, "BEGIN is a transaction command", begin, "BEGIN");
        AssertRefused(await Send(transport, "COMMIT", database), transport, "COMMIT is a transaction command", commit, "COMMIT");
        AssertRefused(await Send(transport, "ROLLBACK", ""), transport, "ROLLBACK is a transaction command", rollback, "ROLLBACK");
    }

    /// <summary>An execution of a prepared statement has no syntax tree, so the answer comes from the stored root node type.</summary>
    [TestCase("SELECT id FROM t WHERE id = @id", "SELECT")]
    [TestCase("SHOW RANGE FROM TABLE t FOR ROW (@id)", "SHOW")]
    public async Task APreparedQuery_IsRefusedByName_OnANonQueryEndpoint(string sql, string command)
    {
        AssertRefused(
            await SendRestPrepared(Transport.RestNonQuery, sql), Transport.RestNonQuery, command + " returns rows", "/execute-sql-query", sql);
        AssertRefused(
            await SendBatchPrepared(BatchStatementKind.NonQuery, sql), Transport.GrpcBatchNonQuery, command + " returns rows", "a QUERY op", sql);
    }

    /// <summary>A refused statement is a failed statement of the transaction, so the write before it is not stored.</summary>
    [Test]
    public async Task ARefusedStatement_EndsTheOpenTransaction([ValueSource(nameof(NoRowsTransports))] Transport transport)
    {
        TxnHandle handle = await Begin();
        await RunNonQuery("UPDATE t SET n = n + 10 WHERE id = 1", handle);

        Answer answer = await Send(transport, "SELECT id FROM t", database, handle);
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, answer.Code, answer.Message);

        Assert.ThrowsAsync<global::Grpc.Core.RpcException>(() => grpc.CommitTransaction(handle, new TestServerCallContext()));
        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows());
        Assert.AreEqual(0, coordinator.OpenExplicitCount, "the transaction gave its slot back");
    }

    [Test]
    public async Task ATransactionThatTakesNoMoreStatements_ReportsItsOwnError([ValueSource(nameof(NoRowsTransports))] Transport transport) =>
        await AssertTheErrorOfTheTransactionComesFirst(transport, "SELECT id FROM t");

    // ─── Statements that these entry points run ───────────────────────────────

    [Test]
    public async Task AStatementThatBothKindsRun_StillRuns([ValueSource(nameof(NoRowsTransports))] Transport transport)
    {
        foreach (string sql in RunOnBoth)
        {
            Answer answer = await Send(transport, sql, database);
            Assert.IsNull(answer.Code, $"{sql}: {answer.Message}");
        }
    }

    /// <summary>
    /// A write with a RETURNING list returns rows, and a non-query endpoint sends them beside the count.
    /// SET TRANSACTION runs on the query endpoints too.
    /// </summary>
    [Test]
    public async Task AWriteOrSetTransaction_StillRuns_OnANonQueryEndpoint([ValueSource(nameof(NonQueryTransports))] Transport transport)
    {
        string[] statements =
        [
            "INSERT INTO t (id, n) VALUES (2, 6)", "INSERT INTO t (id, n) VALUES (3, 7) RETURNING id",
            "UPSERT INTO t (id, n) VALUES (3, 8) RETURNING n", "UPDATE t SET n = 9 WHERE id = 3 RETURNING n",
            "WITH a AS (SELECT 2 AS x) DELETE FROM t WHERE id IN (SELECT x FROM a) RETURNING id",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "EVICT CACHE ALL",
        ];

        foreach (string sql in statements)
        {
            Answer answer = await Send(transport, sql, database);
            Assert.IsNull(answer.Code, $"{sql}: {answer.Message}");
        }

        CollectionAssert.AreEqual(new[] { (1L, 5L), (3L, 9L) }, await Rows());
    }

    /// <summary>A server-level statement needs no database, and a schema statement without one still says so.</summary>
    [Test]
    public async Task AStatementWithoutADatabase_KeepsItsAnswer([ValueSource(nameof(NoRowsTransports))] Transport transport)
    {
        Answer serverLevel = await Send(transport, "FLUSH SESSIONS", "");
        Assert.IsNull(serverLevel.Code, serverLevel.Message);

        Answer create = await Send(transport, "CREATE TABLE made (id INT64 PRIMARY KEY)", "");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, create.Code);
        StringAssert.Contains("DatabaseName is required", create.Message);
    }

    // ─── The lists against the engine ─────────────────────────────────────────

    /// <summary>
    /// The transports refuse exactly the statements for which the dispatch of the engine has no branch. A statement
    /// that is refused although the engine runs it reaches no client. One that is missing from the list gets the
    /// "Unknown … AST stmt" error of the engine.
    ///
    /// <para>The objects of most statements do not exist, so a statement that has a branch fails there with another
    /// error, or runs.</para>
    /// </summary>
    [Test]
    public async Task TheRefusedStatements_AreTheOnesThatTheEngineDoesNotKnow()
    {
        string[] others =
        [
            "BEGIN", "COMMIT", "ROLLBACK",
            "CANCEL QUERY '1-999999'", "KILL TRANSACTION '1-999999'", "GRANT SELECT ON never_made.* TO never_made",
            "DROP USER never_made", "DROP DATABASE never_made", "ALTER DATABASE never_made DROP ALIAS old_name",
            "COMMENT ON DATABASE never_made IS 'note'", "RESET CLUSTER SETTING query_result_cache_max_entries",
            "ALTER TABLE never_made RENAME TO other", "DROP INDEX never_made ON t", "DROP TRIGGER never_made ON t",
            "DROP EXTENSION never_made", "DROP FUNCTION never_made", "ALTER SEQUENCE never_made RENAME TO other",
            "BEGIN EDITION 'v1'",
        ];

        List<string> wrong = [];

        foreach (string sql in Queries.Select(q => q.Sql).Concat(NonQueryOnly.Select(n => n.Sql)).Concat(RunOnBoth).Concat(others))
        {
            NodeType root = SQLParserProcessor.Parse(sql).nodeType;

            if (await IsUnknown(sql, ddl: false) == StatementScope.RunsOnNonQueryPath(root))
                wrong.Add($"non-query: {sql}");

            if (await IsUnknown(sql, ddl: true) == StatementScope.RunsOnDdlPath(root))
                wrong.Add($"DDL: {sql}");
        }

        Assert.IsEmpty(wrong, "The lists of StatementScope and the dispatch of the engine disagree on: " + string.Join("; ", wrong));
    }

    /// <summary>Sends the statement to the engine, past the rule of the transports. True when the engine has no branch for it.</summary>
    private async Task<bool> IsUnknown(string sql, bool ddl)
    {
        KvTransaction tx = await coordinator.StartAsync(database);
        try
        {
            ExecuteSQLTicket ticket = new(tx, database, sql, parameters: null);

            if (ddl)
                await executor.ExecuteDDLSQL(ticket);
            else
                await executor.ExecuteNonSQLQuery(ticket);

            return false;
        }
        catch (CamusDBException failure)
        {
            return failure.Code == CamusDBErrorCodes.InvalidAstStmt && failure.Message.Contains("AST stmt: ");
        }
        finally
        {
            await coordinator.RollbackIfNotCompletedAsync(tx);
        }
    }
}
