/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using Kommander.System;

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>POST /v1/cluster/leave</c> on a standalone node. The node's Raft roster holds two phantom
/// witnesses that let a lone node elect itself, and consensus counts them as voters, so consensus
/// alone would commit the removal. After that commit the node reports <c>NotMember</c>, no write
/// commits, and a restart does not bring it back. The route must refuse before consensus is asked.
///
/// <para>The test drives the controller on the per-test node, which is built in standalone mode,
/// and checks the refusal, the unchanged roster, readiness, and a write that commits afterward.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestClusterLeaveStandalone : BaseTest
{
    /// <summary>A loopback caller with authentication off: the route's own guard lets it through.</summary>
    private ClusterController Controller(CommandExecutor executor)
    {
        DefaultHttpContext http = new();
        http.Request.IsHttps = true;
        http.Connection.RemoteIpAddress = IPAddress.Loopback;

        return new ClusterController(executor, new HttpTransactionCoordinator(executor), logger, Options, TestNode!)
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    private static async Task RunAsync(DatabaseDescriptor database, CommandExecutor executor, string db, string sql, bool ddl = false)
    {
        KvTransaction txn = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: txn, database: db, sql: sql, parameters: null);

        if (ddl)
            await executor.ExecuteDDLSQL(ticket);
        else
            await executor.ExecuteNonSQLQuery(ticket);

        await database.Transactions.CommitAsync(txn);
    }

    [Test]
    public async Task Leave_OnAStandaloneNode_IsRefusedAndTheNodeKeepsCommittingWrites()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await RunAsync(database, executor, db, "CREATE TABLE events (id int64 primary key, note string)", ddl: true);
        await RunAsync(database, executor, db, "INSERT INTO events (id, note) VALUES (1, 'before')");

        Assert.That(TestNode!.IsClusterMode, Is.False, "the per-test node runs in standalone mode");

        string local = TestNode.Raft.GetLocalEndpoint();
        ClusterMembership before = TestNode.Raft.GetMembership();

        JsonResult result = await Controller(executor).Leave();
        ClusterLeaveResponse body = (ClusterLeaveResponse)result.Value!;

        Assert.That(result.StatusCode, Is.EqualTo(StatusCodes.Status409Conflict), body.Reason);
        Assert.That(body.Left, Is.False);
        Assert.That(body.Drained, Is.False);
        Assert.That(body.Outcome, Is.EqualTo("RefusedInsufficientVoters"));
        Assert.That(body.Retryable, Is.False, "the refusal is permanent; a caller must not retry it");
        Assert.That(body.Reason, Does.Contain("standalone"));
        Assert.That(body.MembershipVersion, Is.EqualTo(before.MembershipVersion));

        // The roster did not change, and the node is still a voting member of it.
        ClusterMembership after = TestNode.Raft.GetMembership();
        Assert.That(after.MembershipVersion, Is.EqualTo(before.MembershipVersion), "no roster change was committed");
        Assert.That(after.Members.Any(m => m.Endpoint == local && m.Role == ClusterMemberRole.Voter), Is.True,
            "the node is still a voter in the roster");
        Assert.That(TestNode.Raft.LocalRole, Is.EqualTo(ClusterMemberRole.Voter));

        JsonResult health = await Controller(executor).GetHealth();
        Assert.That(health.StatusCode, Is.EqualTo(StatusCodes.Status200OK), "the node still reports ready");

        // A node that had left would hang here: nothing can commit once it is out of its own roster.
        await RunAsync(database, executor, db, "INSERT INTO events (id, note) VALUES (2, 'after')")
            .WaitAsync(TimeSpan.FromSeconds(10));

        KvTransaction read = await database.Transactions.BeginAsync();
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: read, database: db, sql: "SELECT COUNT(*) AS total FROM events", parameters: null));

        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(read);

        Assert.That(rows.Count, Is.EqualTo(1));
        Assert.That(rows[0].Row["total"].LongValue, Is.EqualTo(2L), "the write after the refused leave committed");
    }
}
