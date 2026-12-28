
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A peer evaluates an expression of a query fragment as the coordinator does. The peer has the row and
/// the expression only, so the expression must carry the row key of each column name and the result type
/// of each expression that returns one of several inputs.
///
/// <para>Each test runs its statements while the table has one range, where no fragment exists, and keeps
/// the results. After the split, every node must give the same results. A peer that fails is not
/// visible in a result, because the coordinator then reads the span itself, so the tests also assert
/// that fragments ran and that no span fell back.</para>
/// </summary>
[TestFixture]
public sealed class TestClusterFragmentExpressions
{
    private const int RowCount = 200;

    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    private InProcessSchemaCluster cluster = null!;

    private string db = null!;

    private List<string> readingIds = null!;

    /// <summary>The broadcast join fragments that <see cref="AssertSameResultsAfterSplitAsync"/> saw.</summary>
    private int broadcastFragments;

    /// <summary>
    /// Creates <c>readings</c> (200 rows) and <c>buckets</c> (3 rows). In each row of <c>readings</c>
    /// exactly one of <c>whole</c> (Integer64) and <c>ratio</c> (Float64) is NULL, so an expression that
    /// combines them has a value of one type in half of the rows and of the other type in the rest.
    /// </summary>
    [SetUp]
    public async Task SetUpCluster()
    {
        cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, partitions: 2,
            loggerFactory: sharedLoggerFactory, logger: logger,
            options: CamusDBOptions.Default with
            {
                KeyRangeShardingEnabled = true,
                DistributedQueryExecutionEnabled = true,
            });

        db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        await CreateTableAsync("readings",
        [
            new ColumnInfo("id", ColumnType.Id),
            new ColumnInfo("num", ColumnType.Integer64, notNull: true),
            new ColumnInfo("whole", ColumnType.Integer64),
            new ColumnInfo("ratio", ColumnType.Float64),
            new ColumnInfo("bucket", ColumnType.Integer64, notNull: true),
            new ColumnInfo("order", ColumnType.Integer64, notNull: true),
        ]);
        await cluster.WaitForSchemaConvergenceAsync(db, version: 1);

        await CreateTableAsync("buckets",
        [
            new ColumnInfo("id", ColumnType.Id),
            new ColumnInfo("bucket", ColumnType.Integer64, notNull: true),
            new ColumnInfo("whole", ColumnType.Integer64),
            new ColumnInfo("ratio", ColumnType.Float64),
        ]);
        await cluster.WaitForSchemaConvergenceAsync(db, version: 2);

        InProcessSchemaCluster.Node writer = cluster.Nodes[0];
        Core.Transactions.KvTransaction tx = await writer.Database!.Transactions.BeginAsync();
        readingIds = new(RowCount);

        for (int i = 0; i < RowCount; i++)
        {
            string id = ObjectIdGenerator.Generate().ToString();
            readingIds.Add(id);

            await writer.Executor.Insert(new InsertTicket(tx, db, "readings", new() { new() {
                { "id", new(ColumnType.Id, id) },
                { "num", new(ColumnType.Integer64, (long)i) },
                { "whole", i % 2 == 0 ? new(ColumnType.Integer64, (long)i) : ColumnValue.Null },
                { "ratio", i % 2 == 0 ? ColumnValue.Null : new(ColumnType.Float64, i * 0.5) },
                { "bucket", new(ColumnType.Integer64, (long)(i % 4)) },
                { "order", new(ColumnType.Integer64, (long)(i % 3)) },
            }}));
        }

        for (int i = 0; i < 3; i++)
        {
            await writer.Executor.Insert(new InsertTicket(tx, db, "buckets", new() { new() {
                { "id", new(ColumnType.Id, ObjectIdGenerator.Generate().ToString()) },
                { "bucket", new(ColumnType.Integer64, (long)i) },
                { "whole", i == 1 ? ColumnValue.Null : new(ColumnType.Integer64, 49L) },
                { "ratio", i == 1 ? new(ColumnType.Float64, 12.5) : ColumnValue.Null },
            }}));
        }

        await writer.Database.Transactions.CommitAsync(tx);
    }

    [TearDown]
    public async Task TearDownCluster() => await cluster.DisposeAsync();

    /// <summary>
    /// A column name can have the alias or the table name as its qualifier, can be quoted, and can differ
    /// from the schema in letter case. A decoded row keys its cells by the bare column name.
    /// </summary>
    [Test]
    public async Task ColumnNames_ResolveOnAPeer_AsOnTheCoordinator()
    {
        string[] fragmented =
        [
            "SELECT COUNT(*) AS c FROM readings WHERE num >= 50 AND num < 150",
            "SELECT COUNT(*) AS c FROM readings r WHERE r.num >= 50 AND r.num < 150",
            "SELECT COUNT(*) AS c FROM readings WHERE readings.num >= 50 AND readings.num < 150",
            "SELECT SUM(r.num) AS s FROM readings r",
            "SELECT MAX(r.num) AS m FROM readings r",
            "SELECT bucket, COUNT(*) AS c FROM readings r WHERE r.num >= 50 GROUP BY bucket",
            "SELECT bucket, AVG(r.num) AS a, SUM(r.whole) AS s FROM readings r GROUP BY bucket",
            "SELECT r.id, r.num FROM readings r WHERE r.num >= 50 AND r.num < 150",
            "SELECT r.id FROM readings r WHERE r.num IN (1, 60, 120, 170) OR length(CAST(r.num AS string)) = 1",
            "SELECT COUNT(*) FROM readings r WHERE r.num >= 50",
            "SELECT r.bucket, SUM(r.num) AS s FROM readings r WHERE r.num >= 20 GROUP BY r.bucket ORDER BY s DESC LIMIT 2",
            "SELECT r.bucket, COUNT(*) AS c FROM readings r GROUP BY r.bucket",
            "SELECT r.bucket, r.`order`, AVG(r.num) AS a FROM readings r GROUP BY r.bucket, r.`order` ORDER BY r.bucket",
            "SELECT COUNT(*) AS c FROM readings r WHERE r.`order` = 1",
            "SELECT COUNT(*) AS c FROM readings `select` WHERE `select`.`order` = 1",
            "SELECT `order`, SUM(`order`) AS s FROM readings GROUP BY `order`",
            "SELECT COUNT(*) AS c FROM readings WHERE NUM >= 50",
            "SELECT BUCKET, SUM(NUM) AS s FROM readings GROUP BY BUCKET",
            "SELECT ID, NUM FROM readings WHERE NUM >= 50",
            "SELECT COUNT(*) AS c FROM readings R WHERE r.Num >= 50",
            "SELECT COUNT(*) AS c FROM (SELECT r.num AS n FROM readings r WHERE r.num >= 50) d WHERE d.n < 150",
            "SELECT COUNT(*) AS c FROM readings r WHERE r.bucket IN (SELECT b.bucket FROM buckets b) AND r.num >= 50",
        ];

        Dictionary<string, string> refused = new()
        {
            ["SELECT COUNT(*) AS c FROM readings r WHERE x.num >= 50"] = CamusDBErrorCodes.InvalidInput,
            ["SELECT COUNT(*) AS c FROM readings r WHERE readings.num >= 50"] = CamusDBErrorCodes.InvalidInput,
            ["SELECT COUNT(*) AS c FROM readings r WHERE r.nope >= 50"] = CamusDBErrorCodes.UnknownColumn,
        };

        await AssertSameResultsAfterSplitAsync(fragmented);

        foreach ((string sql, string code) in refused)
        {
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                CamusDBException refusal = Assert.CatchAsync<CamusDBException>(
                    async () => await ClusterStatements.QueryAsync(node, db, sql), $"node {node.Index}: {sql}")!;
                Assert.AreEqual(code, refusal.Code, $"node {node.Index}: {sql}: {refusal.Message}");
            }
        }
    }

    /// <summary>
    /// A row fragment sends the rows that pass the filter only. EXPLAIN (ANALYZE) must then show the span
    /// as remote, which it does not when the peer refuses the filter and the coordinator reads the span.
    /// </summary>
    [Test]
    public async Task QualifiedFilter_OfARowFragment_IsEvaluatedByThePeer()
    {
        await SplitReadingsAtMedianAsync();

        bool sawRemoteSpan = false;

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            cluster.FragmentTransport!.ResetExecuted();

            List<Dictionary<string, ColumnValue>> plan = await ClusterStatements.QueryAsync(node, db,
                "EXPLAIN (ANALYZE) SELECT r.id, r.num FROM readings r WHERE r.num >= 95 AND r.num < 105");

            List<string> spans = plan
                .Where(row => row["node"].StrValue == "gather-span")
                .Select(row => row["detail"].StrValue!)
                .ToList();

            Assert.AreEqual(2, spans.Count, $"node {node.Index}: one row for each span");
            Assert.IsFalse(spans.Any(span => span.Contains("mode=remote-fallback")), $"node {node.Index}: {string.Join(" | ", spans)}");

            if (!spans.Any(span => span.Contains("mode=remote,")))
                continue;

            sawRemoteSpan = true;
            Assert.That(cluster.FragmentTransport.RowsReturned, Is.InRange(1L, 10L),
                $"node {node.Index}: the peer must send the rows that pass the filter, and no other row");
        }

        Assert.IsTrue(sawRemoteSpan, "No node leads both spans for every node, so one span must be remote");
    }

    /// <summary>
    /// A CASE, a COALESCE and an ARRAY[…] have one result type, which comes from the declared types of
    /// their inputs. The value of one row does not show it: <c>COALESCE(whole, ratio) / 4</c> divides
    /// floats also in a row where <c>ratio</c> is NULL. An integer division there gives another result.
    /// </summary>
    [Test]
    public async Task ResultTypes_AreTheDeclaredOnes_OnAPeer()
    {
        await AssertSameResultsAfterSplitAsync(
        [
            "SELECT COUNT(*) AS c FROM readings WHERE COALESCE(whole, ratio) / 4 > 12.1",
            "SELECT id FROM readings WHERE COALESCE(whole, ratio) / 4 > 12.1",
            "SELECT id FROM readings r WHERE COALESCE(r.whole, r.ratio) / 4 > 12.1",
            "SELECT id FROM readings WHERE CASE WHEN num > 3 THEN whole ELSE ratio END / 4 > 12.1",
            "SELECT id FROM readings WHERE ARRAY[whole, ratio][1] / 4 > 12.1",
            "SELECT SUM(COALESCE(whole, ratio) / 4) AS s FROM readings",
            "SELECT MAX(COALESCE(whole, ratio)) AS m FROM readings",
            "SELECT bucket, AVG(CASE WHEN num > 3 THEN whole ELSE ratio END / 4) AS a FROM readings GROUP BY bucket",
            "SELECT bucket, SUM(COALESCE(r.whole, COALESCE(r.ratio, 1)) / 4) AS s FROM readings r GROUP BY bucket",
        ]);
    }

    /// <summary>
    /// An expression over an aggregate has the type that the statement shows, also over the rows that a
    /// peer sends. The coordinator evaluates it, with the types that the binding recorded for it, and the
    /// peer evaluates the filter with the types in the fragment. <c>MAX(whole)</c> is NULL over the odd
    /// numbers, so only the declared types show that the division there is a float division.
    /// </summary>
    [Test]
    public async Task AnExpressionOverAnAggregate_HasTheDeclaredType_OverASplitTable()
    {
        await AssertSameResultsAfterSplitAsync(
        [
            "SELECT COALESCE(MAX(whole), MAX(ratio), 1) / 4 AS x FROM readings WHERE COALESCE(whole, ratio) / 4 > 12.1",
            "SELECT bucket, COALESCE(MAX(whole), 7, MAX(ratio)) / 4 AS x FROM readings r WHERE r.num > 3 GROUP BY bucket",
            "SELECT bucket, CASE WHEN COUNT(*) > 0 THEN 7 ELSE MAX(ratio) END / 4 AS x FROM readings r WHERE r.num > 3 GROUP BY bucket",
            "SELECT bucket FROM readings r WHERE r.num > 3 GROUP BY bucket HAVING COALESCE(MAX(whole), 7, MAX(ratio)) / 4 < 1.8",
        ]);
    }

    /// <summary>
    /// A broadcast join sends its ON predicate and the filter of its probe side. Both can hold a result
    /// type, and the ON predicate can take it from the columns of the build side, which the peer of the
    /// probe side does not know.
    /// </summary>
    [Test]
    public async Task ResultTypes_AreTheDeclaredOnes_InABroadcastJoin()
    {
        await AssertSameResultsAfterSplitAsync(
        [
            "SELECT r.id FROM readings r JOIN buckets b ON b.bucket = r.bucket WHERE COALESCE(r.whole, r.ratio) / 4 > 12.1",
            "SELECT r.id FROM readings r JOIN buckets b ON b.bucket = r.bucket AND COALESCE(b.whole, b.ratio) / 4 < 12.2",
            "SELECT r.id FROM readings r JOIN buckets b ON b.bucket = r.bucket AND r.num / 4.0 > COALESCE(b.whole, b.ratio) / 4",
        ]);

        Assert.Greater(broadcastFragments, 0, "The joins must run as broadcast fragments");
    }

    /// <summary>
    /// A peer on an older build ignores a result type and gives other values without an error. A fragment
    /// with a result type therefore has a format version that such a peer refuses, and the coordinator
    /// reads that span itself. A fragment without one keeps the version that such a peer serves.
    /// </summary>
    [Test]
    public async Task PeerOnAnOlderBuild_ServesOnlyFragmentsWithoutResultTypes()
    {
        const string typed = "SELECT COUNT(*) AS c FROM readings r WHERE COALESCE(r.whole, r.ratio) / 4 > 12.1";
        const string untyped = "SELECT COUNT(*) AS c FROM readings r WHERE r.num >= 50";

        string expectedTyped = await RunAsync(cluster.Nodes[0], typed);
        string expectedUntyped = await RunAsync(cluster.Nodes[0], untyped);

        await SplitReadingsAtMedianAsync();

        cluster.FragmentTransport!.BeforeExecute = request => request.FormatVersion == 1
            ? Task.CompletedTask
            : throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Unsupported query-fragment format version");

        long before = await FallbacksAsync();

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(expectedUntyped, await RunAsync(node, untyped), $"node {node.Index}");

        Assert.AreEqual(before, await FallbacksAsync(), "The older peer serves a fragment without a result type");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(expectedTyped, await RunAsync(node, typed), $"node {node.Index}");

        Assert.Greater(await FallbacksAsync(), before, "The older peer must refuse a fragment with a result type");
    }

    /// <summary>
    /// Runs each statement on one node, splits the table, and then runs each statement on every node.
    /// Every result must be equal to the first one, each statement must have run a fragment, and no
    /// fragment may have failed.
    /// </summary>
    private async Task AssertSameResultsAfterSplitAsync(string[] statements)
    {
        InProcessSchemaCluster.RecordingFragmentTransport transport = cluster.FragmentTransport!;
        Dictionary<string, string> expected = [];
        transport.ResetExecuted();

        foreach (string sql in statements)
            expected[sql] = await RunAsync(cluster.Nodes[0], sql);

        Assert.AreEqual(0, transport.ExecutedCount, "A table with one range has no fragment");

        await SplitReadingsAtMedianAsync();

        List<string> failures = [];
        long fallbacks = await FallbacksAsync();

        foreach (string sql in statements)
        {
            transport.ResetExecuted();

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                string actual = await RunAsync(node, sql);

                if (actual != expected[sql])
                    failures.Add($"node {node.Index}: {sql}\n    expected {Shorten(expected[sql])}\n    actual   {Shorten(actual)}");
            }

            if (transport.ExecutedCount == 0)
                failures.Add($"no fragment ran: {sql}");

            broadcastFragments += transport.ExecutedJoinCount;

            long fallbacksNow = await FallbacksAsync();

            if (fallbacksNow != fallbacks)
                failures.Add($"{fallbacksNow - fallbacks} fragments failed: {sql}");

            fallbacks = fallbacksNow;
        }

        Assert.IsEmpty(failures, string.Join("\n", failures));
    }

    private static string Shorten(string text) => text.Length <= 200 ? text : text[..200] + "…";

    /// <summary>The rows of <paramref name="sql"/> as text, in one order for every plan, or the error.</summary>
    private async Task<string> RunAsync(InProcessSchemaCluster.Node node, string sql)
    {
        try
        {
            List<Dictionary<string, ColumnValue>> rows = await ClusterStatements.QueryAsync(node, db, sql);

            return $"{rows.Count} rows: " + string.Join("; ", rows
                .Select(row => string.Join(",", row.Select(cell => $"{cell.Key}={Text(cell.Value)}")))
                .Order(StringComparer.Ordinal));
        }
        catch (Exception ex)
        {
            return "error: " + ex.Message;
        }
    }

    private static string Text(ColumnValue value) => value.Type switch
    {
        ColumnType.Null => "NULL",
        ColumnType.Integer64 => value.LongValue.ToString(CultureInfo.InvariantCulture),
        ColumnType.Float64 => value.FloatValue.ToString("R", CultureInfo.InvariantCulture) + "f",
        ColumnType.Id => value.StrValue!,
        _ => throw new InvalidOperationException($"A statement returned an unexpected {value.Type}"),
    };

    private async Task<long> FallbacksAsync()
    {
        long total = 0;

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            List<Dictionary<string, ColumnValue>> rows = await ClusterStatements.QueryAsync(node, db,
                "SHOW ENGINE STATS LIKE 'distributed.fragment_fallbacks'");
            total += rows.Sum(row => row.Values.Where(v => v.Type == ColumnType.Integer64).Sum(v => v.LongValue));
        }

        return total;
    }

    private Task CreateTableAsync(string name, ColumnInfo[] columns) =>
        cluster.RunOnSchemaLeaderAsync(db, leader => leader.Executor.CreateTable(new CreateTableTicket(
            databaseName: db,
            tableName: name,
            columns: columns,
            constraints: [new ConstraintInfo(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
            ifNotExists: false)).WaitAsync(TimeSpan.FromSeconds(20)));

    /// <summary>
    /// Splits the rows of <c>readings</c> in two halves and waits until every node knows both ranges and
    /// their leaders. Only the leader of the range map commits a split; the other nodes refuse it.
    /// </summary>
    private async Task SplitReadingsAtMedianAsync()
    {
        TableDescriptor table = await cluster.Nodes[0].Database!.TableDescriptors["readings"];
        string keySpace = table.Store.RowKeySpace;
        string splitKey = table.Store.RowPointKey(ObjectId.ToValue(readingIds.Order(StringComparer.Ordinal).ElementAt(RowCount / 2)));
        bool split = false;

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            split = (await node.Kahuna.Kahuna.SplitRangeAtKeyWithOutcomeAsync(keySpace, splitKey, CancellationToken.None)).Success;

            if (split)
                break;
        }

        Assert.IsTrue(split, "One node must commit the split");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            TablePlacement placement = node.Kahuna.GetPlacement(keySpace);

            for (int attempt = 0; attempt < 50 && !IsSplit(placement); attempt++)
            {
                await Task.Delay(200);
                node.Kahuna.InvalidatePlacement(keySpace);
                placement = node.Kahuna.GetPlacement(keySpace);
            }

            Assert.IsTrue(IsSplit(placement), $"node {node.Index} must know both ranges and their leaders");
        }

        static bool IsSplit(TablePlacement placement) =>
            placement.IsKeyRange && placement.Spans.Count == 2 && placement.Spans.All(span => span.LeaderEndpoint is not null);
    }
}
