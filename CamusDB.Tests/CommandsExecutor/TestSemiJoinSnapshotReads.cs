/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The inner side of a semi or anti join reads through the statement's transaction, as every other leaf
/// does. Under Read Committed each statement reads the latest commit and takes no lock. A read-only
/// snapshot, and a read <c>AS OF SYSTEM TIME</c>, read every table of the statement at one timestamp, the
/// inner table included, and take no lock. The Serializable read-write locks are covered by
/// <see cref="TestJoinSerializableLocks"/>.
///
/// <para>Each case changes only the inner table: it deletes <c>ref</c> row 3 and inserts <c>ref</c> row
/// (105, target 7). A reader that ignored its snapshot and read the latest inner rows would return the
/// changed count. The readers without an inner filter answer a non-unique index probe from the index
/// entry alone, so the entry visibility of the snapshot is covered as well as the row visibility.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestSemiJoinSnapshotReads : SharedNodeBaseTest
{
    private const int Rows = 20;

    private const string TargetIndex = "ref_target";

    /// <summary>A reader, the node kind it plans as, and its row count before and after the inner change.</summary>
    public sealed record Reader(string Name, string Sql, string Kind, int Before, int After)
    {
        public override string ToString() => Name;
    }

    /// <summary>The readers; <c>{0}</c> takes the index hint and <c>{1}</c> the AS OF SYSTEM TIME clause.</summary>
    private static readonly Reader[] Readers =
    [
        new("In", "SELECT v FROM reg{1} WHERE k IN (SELECT target FROM ref{0})", "semi-join", Rows, Rows - 1),
        new("InWithFilter", "SELECT v FROM reg{1} WHERE k IN (SELECT target FROM ref{0} WHERE k < 100)", "semi-join", Rows, Rows - 1),
        new("NotIn", "SELECT v FROM reg{1} WHERE k NOT IN (SELECT target FROM ref{0})", "anti-join", 0, 1),
        new("NotInWithFilter", "SELECT v FROM reg{1} WHERE k NOT IN (SELECT target FROM ref{0} WHERE k >= 100)", "anti-join", Rows, Rows - 1),
        new("Exists", "SELECT v FROM reg r{1} WHERE EXISTS (SELECT 1 FROM ref j{0} WHERE j.target = r.k)", "semi-join", Rows, Rows - 1),
        new("ExistsWithFilter", "SELECT v FROM reg r{1} WHERE EXISTS (SELECT 1 FROM ref j{0} WHERE j.target = r.k AND j.k < 100)", "semi-join", Rows, Rows - 1),
        new("NotExists", "SELECT v FROM reg r{1} WHERE NOT EXISTS (SELECT 1 FROM ref j{0} WHERE j.target = r.k)", "anti-join", 0, 1),
        new("NotExistsWithFilter", "SELECT v FROM reg r{1} WHERE NOT EXISTS (SELECT 1 FROM ref j{0} WHERE j.target = r.k AND j.k >= 100)", "anti-join", Rows, Rows - 1),
    ];

    public static IEnumerable<TestCaseData> Cases()
    {
        foreach (Reader reader in Readers)
        {
            yield return new TestCaseData(reader, false).SetArgDisplayNames(reader.Name, "Hash");
            yield return new TestCaseData(reader, true).SetArgDisplayNames(reader.Name, "Index");
        }
    }

    private sealed record Fixture(string DbName, DatabaseDescriptor Database, CommandExecutor Executor);

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false };

    /// <summary>Register rows 0..19 (v = 100 + k) and one reference row for each (target = k); with an index on <c>ref.target</c> when asked.</summary>
    private async Task<Fixture> Setup(bool withIndex)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        Fixture fixture = new(dbname, database, executor);

        await NonQuery(fixture, "CREATE TABLE reg (k INT64 PRIMARY KEY, v INT64 NOT NULL)");
        await NonQuery(fixture, "CREATE TABLE ref (k INT64 PRIMARY KEY, target INT64 NOT NULL)");
        if (withIndex)
            await NonQuery(fixture, $"CREATE INDEX {TargetIndex} ON ref (target)");

        KvTransaction txn = await database.Transactions.BeginAsync();
        for (int k = 0; k < Rows; k++)
        {
            await Write(fixture, txn, $"INSERT INTO reg (k, v) VALUES ({k}, {100 + k})");
            await Write(fixture, txn, $"INSERT INTO ref (k, target) VALUES ({k}, {k})");
        }
        await database.Transactions.CommitAsync(txn);

        return fixture;
    }

    private static Task Write(Fixture fixture, KvTransaction txn, string sql)
        => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txn, fixture.DbName, sql, null));

    private static async Task NonQuery(Fixture fixture, string sql)
    {
        KvTransaction txn = await fixture.Database.Transactions.BeginAsync();
        await Write(fixture, txn, sql);
        await fixture.Database.Transactions.CommitAsync(txn);
    }

    /// <summary>Changes only the inner table, in a transaction of its own, and commits it. A reader must not hold it back.</summary>
    private static async Task ChangeTheInnerTable(Fixture fixture)
    {
        KvTransaction writer = await fixture.Database.Transactions.BeginAsync();
        await Write(fixture, writer, "DELETE FROM ref WHERE k = 3");
        await Write(fixture, writer, "INSERT INTO ref (k, target) VALUES (105, 7)");
        await fixture.Database.Transactions.CommitAsync(writer);
    }

    private static async Task<List<QueryResultRow>> Run(Fixture fixture, string sql, KvTransaction txn)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await fixture.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: txn, database: fixture.DbName, sql: sql, parameters: null));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        return rows;
    }

    private static string Sql(Reader reader, bool throughIndex, string asOf = "")
        => string.Format(reader.Sql, throughIndex ? $"@{{FORCE_INDEX={TargetIndex}}}" : "", asOf);

    /// <summary>Asserts that <paramref name="sql"/> plans the semi or anti join by the expected method, so a case cannot pass on the per-row path.</summary>
    private static async Task AssertPlan(Fixture fixture, Reader reader, bool throughIndex, string sql, KvTransaction txn)
    {
        string plan = string.Join("\n", (await Run(fixture, "EXPLAIN " + sql, txn))
            .Select(r => string.Join(" ", r.Row.Values.Select(v => v.StrValue ?? ""))));

        Assert.That(plan, Does.Contain($"{(throughIndex ? "index" : "hash")}-{reader.Kind}"), sql);
    }

    private static void AssertNoInnerLock(KvTransaction txn, KvTableStore inner, string because)
    {
        Assert.That(txn.GetAcquiredRangeLocks(), Is.Empty, because);
        Assert.That(txn.CountPointLocksForBucket(inner.RowKeySpace), Is.Zero, because);
    }

    [TestCaseSource(nameof(Cases))]
    public async Task ReadCommitted_EachStatementSeesTheLatestInnerCommit_AndTakesNoLock(Reader reader, bool throughIndex)
    {
        Fixture fixture = await Setup(throughIndex);
        KvTableStore inner = (await fixture.Executor.OpenTable(new OpenTableTicket(fixture.DbName, "ref"))).Store;
        string sql = Sql(reader, throughIndex);

        KvTransaction readCommitted = await fixture.Database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        await AssertPlan(fixture, reader, throughIndex, sql, readCommitted);

        Assert.That((await Run(fixture, sql, readCommitted)).Count, Is.EqualTo(reader.Before), sql);
        AssertNoInnerLock(readCommitted, inner, "Read Committed takes no lock on the inner side of a semi or anti join");

        // The reader holds no lock, so the writer commits while the reader is still open.
        await ChangeTheInnerTable(fixture);

        Assert.That((await Run(fixture, sql, readCommitted)).Count, Is.EqualTo(reader.After),
            "the next statement of a Read Committed transaction reads the latest commit of the inner table");
        AssertNoInnerLock(readCommitted, inner, "Read Committed takes no lock on the inner side of a semi or anti join");

        await fixture.Database.Transactions.CommitAsync(readCommitted);
    }

    [TestCaseSource(nameof(Cases))]
    public async Task ReadOnlySnapshot_ReadsTheInnerSideAtItsTimestamp_AndTakesNoLock(Reader reader, bool throughIndex)
    {
        Fixture fixture = await Setup(throughIndex);
        KvTableStore inner = (await fixture.Executor.OpenTable(new OpenTableTicket(fixture.DbName, "ref"))).Store;
        string sql = Sql(reader, throughIndex);

        // An explicit read-only transaction, and the snapshot of an autocommit read, both taken before the write.
        KvTransaction snapshot = await fixture.Database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        Assert.That((await Run(fixture, sql, snapshot)).Count, Is.EqualTo(reader.Before), sql);
        KvTransaction autocommit = fixture.Database.Transactions.BeginReadOnly();

        await ChangeTheInnerTable(fixture);

        await AssertPlan(fixture, reader, throughIndex, sql, snapshot);
        Assert.That((await Run(fixture, sql, snapshot)).Count, Is.EqualTo(reader.Before),
            "a read-only transaction reads the inner table at its snapshot, not at the latest commit");
        AssertNoInnerLock(snapshot, inner, "a read-only snapshot takes no lock on the inner side of a semi or anti join");
        await fixture.Database.Transactions.CommitAsync(snapshot);

        Assert.That((await Run(fixture, sql, autocommit)).Count, Is.EqualTo(reader.Before),
            "an autocommit read reads the inner table at the snapshot it was given");

        Assert.That((await Run(fixture, sql, fixture.Database.Transactions.BeginReadOnly())).Count, Is.EqualTo(reader.After),
            "a snapshot taken after the write sees it");
    }

    [TestCaseSource(nameof(Cases))]
    public async Task AsOfSystemTime_ReadsTheInnerSideAtTheSnapshot(Reader reader, bool throughIndex)
    {
        Fixture fixture = await Setup(throughIndex);

        await Task.Delay(60);
        long snapshotMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await Task.Delay(60);

        await ChangeTheInnerTable(fixture);

        string asOf = Sql(reader, throughIndex, $" AS OF SYSTEM TIME {snapshotMs}");
        await AssertPlan(fixture, reader, throughIndex, asOf, KvTransaction.CreateReadOnly());

        Assert.That((await Run(fixture, asOf, KvTransaction.CreateReadOnly())).Count, Is.EqualTo(reader.Before),
            "AS OF SYSTEM TIME reads the inner table at the snapshot of the statement");
        Assert.That((await Run(fixture, Sql(reader, throughIndex), KvTransaction.CreateReadOnly())).Count, Is.EqualTo(reader.After),
            "the same reader without the clause reads the latest commit");
    }
}
