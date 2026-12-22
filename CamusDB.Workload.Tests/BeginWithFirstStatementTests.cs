/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data;
using System.Data.Common;
using CamusDB.Client;
using CamusDB.Workload.Cli;
using CamusDB.Workload.Client;
using CamusDB.Workload.Results;
using Npgsql;
using NUnit.Framework;

namespace CamusDB.Workload.Tests;

/// <summary>
/// <c>--begin-with-first-statement</c>: which runs accept it, what a transaction's <c>BEGIN</c> is counted
/// as, and how the manifest and the comparison record it. The pipelined send itself needs a server and is
/// exercised by live runs.
/// </summary>
[TestFixture]
public sealed class BeginWithFirstStatementTests
{
    private static RunOptions Run(string backend, Action<RunOptions>? change = null)
    {
        RunOptions o = new()
        {
            Endpoint = "localhost", Database = "wl", Backend = backend, Output = "out", Workload = "bank",
            Locking = "optimistic", Isolation = "serializable", Mode = "closed", Workers = 8, Connections = 8,
            MaxInFlight = 4096, ScanProbeInterval = "off", TxnMode = "explicit", Protocol = "grpc",
            BeginWithFirstStatement = true,
        };
        change?.Invoke(o);
        return o;
    }

    [Test]
    public void TheTransactionalShapesAcceptIt()
    {
        foreach (string shape in new[] { "accounts", "bank", "fanout", "tpcc" })
        {
            Assert.That(BackendSupport.RunError(Run("camus", o => o.Workload = shape), DatabaseBackend.Camus), Is.Null, shape);
            Assert.That(BackendSupport.RunError(Run("postgres", o => o.Workload = shape), DatabaseBackend.Postgres), Is.Null, shape);
        }
    }

    [Test]
    public void RunsWhereItCannotTakeEffectAreRefused()
    {
        Assert.That(BackendSupport.RunError(Run("camus", o => o.Workload = "tpch"), DatabaseBackend.Camus),
            Does.Contain("--begin-with-first-statement applies to"));
        Assert.That(BackendSupport.RunError(Run("camus", o => o.Workload = "append"), DatabaseBackend.Camus),
            Does.Contain("--begin-with-first-statement applies to"));
        Assert.That(BackendSupport.RunError(Run("camus", o => o.Pipeline = true), DatabaseBackend.Camus),
            Does.Contain("adds nothing to --pipeline"));
        Assert.That(BackendSupport.RunError(Run("camus", o => o.Protocol = "rest"), DatabaseBackend.Camus),
            Does.Contain("needs --protocol grpc"));
        Assert.That(BackendSupport.RunError(Run("camus", o => { o.Workload = "tpch"; o.BeginWithFirstStatement = false; }), DatabaseBackend.Camus),
            Is.Null, "off, the flag constrains nothing");
    }

    [Test]
    public async Task ADeferredCamusBeginCostsNoExchangeOfItsOwn()
    {
        // A DeferBegin transaction sends nothing from BeginTransaction, so this needs no server.
        await using CamusConnection conn = new(new CamusConnectionStringBuilder("Endpoint=http://127.0.0.1:1;Database=x"));
        CamusTransaction tx = await conn.BeginTransactionAsync(new CamusTransactionOptions { DeferBegin = true });
        Assert.That(tx.IsStarted, Is.False);

        Assert.That(DeferredBegin.For(conn, tx, enabled: true).BeginExchanges, Is.EqualTo(0), "BEGIN rides the first statement");
        Assert.That(DeferredBegin.For(conn, tx, enabled: false).BeginExchanges, Is.EqualTo(1), "a plain command sends BEGIN on its own");
    }

    [Test]
    public void APostgresBeginNeverCostsAnExchange()
    {
        NpgsqlConnection conn = new();
        Assert.That(DeferredBegin.For(conn, new StubTransaction(conn), enabled: true).BeginExchanges, Is.EqualTo(0));
        Assert.That(DeferredBegin.For(conn, new StubTransaction(conn), enabled: false).BeginExchanges, Is.EqualTo(0));
    }

    [Test]
    public void TheManifestRecordsItAndAnOldManifestReadsFalse()
    {
        RunManifest manifest = Manifest(begin: true);
        string json = System.Text.Json.JsonSerializer.Serialize(manifest);
        Assert.That(System.Text.Json.JsonSerializer.Deserialize<RunManifest>(json)!.BeginWithFirstStatement, Is.True);

        using System.Text.Json.JsonDocument doc = System.Text.Json.JsonDocument.Parse(json);
        Dictionary<string, System.Text.Json.JsonElement> fields = doc.RootElement.EnumerateObject()
            .Where(p => p.Name != nameof(RunManifest.BeginWithFirstStatement))
            .ToDictionary(p => p.Name, p => p.Value.Clone());
        RunManifest old = System.Text.Json.JsonSerializer.Deserialize<RunManifest>(System.Text.Json.JsonSerializer.Serialize(fields))!;
        Assert.That(old.BeginWithFirstStatement, Is.False);
    }

    [Test]
    public void AComparisonShowsTheDifferenceWithoutBlocking()
    {
        RunBundle plain = new("a", Manifest(begin: false), Summary(), null);
        RunBundle piggybacked = new("b", Manifest(begin: true), Summary(), null);

        ComparisonResult result = RunComparison.Compare(plain, piggybacked);
        Assert.That(result.Comparable, Is.True);
        Assert.That(result.Differences.Select(d => d.Name), Does.Contain("begin-with-first-statement"));
    }

    private static RunManifest Manifest(bool begin) => new(
        ToolVersion: "1.0.0", GitCommit: "abc", Endpoint: "e", Database: "wl", Protocol: "grpc",
        Mode: "closed", Seed: 1847, Rows: 1000, PayloadBytes: 256, Tables: 1, WorkloadKind: "bank",
        Workers: 8, Connections: 8, TargetOps: 0, ReadPercent: 50, WritePercent: 50,
        WritesPerTransaction: 2, Locking: "Optimistic", Isolation: "Serializable", NoAutoPrepare: false,
        RequestTimeoutSeconds: null, RoutingMode: null, RoutingNodes: null,
        ExpectFaults: false, SchemaFingerprint: "fp", StartedAtUtc: "2026-12-22T00:00:00Z", Runtime: "10.0", Os: "test",
        ProcessorCount: 8, ClientPackageVersion: "CamusDB.Client 0.21.6", BeginWithFirstStatement: begin);

    private static RunSummary Summary()
    {
        Metrics.RunMetrics m = new(writesPerTransaction: 1);
        m.MarkOffered();
        m.MarkStarted();
        m.RecordResult(Operations.OperationResult.ReadOk(), 1.0);
        return RunSummary.Build(m, mode: "closed", targetOps: 0, measuredSeconds: 10);
    }

    /// <summary>A transaction object for a connection that never opens; only its type matters here.</summary>
    private sealed class StubTransaction(DbConnection connection) : DbTransaction
    {
        public override IsolationLevel IsolationLevel => IsolationLevel.Serializable;

        protected override DbConnection DbConnection => connection;

        public override void Commit() { }

        public override void Rollback() { }
    }
}
