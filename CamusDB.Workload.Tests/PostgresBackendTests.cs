/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data;
using CamusDB.Client;
using CamusDB.Workload.Cli;
using CamusDB.Workload.Client;
using CamusDB.Workload.Metrics;
using CamusDB.Workload.Operations;
using CamusDB.Workload.Results;
using CamusDB.Workload.Tpcc;
using CamusDB.Workload.Tpch;
using CamusDB.Workload.Workload;
using Npgsql;
using NpgsqlTypes;
using NUnit.Framework;

namespace CamusDB.Workload.Tests;

/// <summary>
/// The parts of the postgres backend that decide what a run measures without a server: how a
/// PostgreSQL error is counted, how the shapes' DDL is rewritten, how the connection string is built,
/// and which options are refused. Each of these, if wrong, makes a CockroachDB run differ from a
/// CamusDB run in a way its numbers do not show.
/// </summary>
[TestFixture]
public sealed class PostgresBackendTests
{
    private static PostgresException Pg(string sqlState) => new("test", "ERROR", "ERROR", sqlState);

    // ---- error classification ----

    [Test]
    public void SerializationFailureIsARetryableConflict()
    {
        (OperationStatus status, string code) = ErrorClassifier.Classify(Pg(PostgresErrorCodes.SerializationFailure));
        Assert.That(status, Is.EqualTo(OperationStatus.Conflict));
        Assert.That(code, Is.EqualTo("PG40001"));
    }

    [Test]
    public void SerializationFailureOnCommitIsADefiniteAbort()
    {
        // CockroachDB answers a failed commit validation with 40001: the transaction did not commit.
        (OperationStatus status, _) = ErrorClassifier.Classify(Pg(PostgresErrorCodes.SerializationFailure), commitSubmitted: true);
        Assert.That(status, Is.EqualTo(OperationStatus.Conflict));
    }

    [Test]
    public void AmbiguousResultOnCommitIsIndeterminate()
    {
        // 40003 is CockroachDB's "result is ambiguous": the commit may have applied.
        Assert.That(ErrorClassifier.Classify(Pg(PostgresErrorCodes.StatementCompletionUnknown), commitSubmitted: true).Status,
            Is.EqualTo(OperationStatus.Indeterminate));
        Assert.That(ErrorClassifier.Classify(Pg(PostgresErrorCodes.StatementCompletionUnknown), commitSubmitted: false).Status,
            Is.EqualTo(OperationStatus.Transient));
    }

    [Test]
    public void ConnectionLossStatesAreTransientAndIndeterminateOnCommit()
    {
        foreach (string state in new[] { PostgresErrorCodes.ConnectionFailure, PostgresErrorCodes.AdminShutdown, PostgresErrorCodes.QueryCanceled })
        {
            Assert.That(ErrorClassifier.Classify(Pg(state)).Status, Is.EqualTo(OperationStatus.Transient), state);
            Assert.That(ErrorClassifier.Classify(Pg(state), commitSubmitted: true).Status, Is.EqualTo(OperationStatus.Indeterminate), state);
        }
    }

    [Test]
    public void TooManyConnectionsIsTransientButNeverIndeterminate()
    {
        // A refused session never ran the commit.
        Assert.That(ErrorClassifier.Classify(Pg(PostgresErrorCodes.TooManyConnections), commitSubmitted: true).Status,
            Is.EqualTo(OperationStatus.Transient));
    }

    [Test]
    public void OtherServerErrorsAreDomainErrorsAndStayDefiniteOnCommit()
    {
        Assert.That(ErrorClassifier.Classify(Pg(PostgresErrorCodes.UndefinedColumn)), Is.EqualTo((OperationStatus.DomainError, "PG42703")));
        Assert.That(ErrorClassifier.Classify(Pg(PostgresErrorCodes.UndefinedColumn), commitSubmitted: true).Status,
            Is.EqualTo(OperationStatus.DomainError));
    }

    [Test]
    public void DriverIoFailureIsTransientAndIndeterminateOnCommit()
    {
        NpgsqlException io = new("Exception while reading from stream", new IOException("connection reset"));
        Assert.That(ErrorClassifier.Classify(io), Is.EqualTo((OperationStatus.Transient, "PG_TRANSPORT")));
        Assert.That(ErrorClassifier.Classify(io, commitSubmitted: true).Status, Is.EqualTo(OperationStatus.Indeterminate));

        NpgsqlException timeout = new("Exception while reading from stream", new TimeoutException());
        Assert.That(ErrorClassifier.Classify(timeout).Code, Is.EqualTo("PG_TIMEOUT"));
    }

    [Test]
    public void IdempotentReadsRetryTransientPostgresFailures()
    {
        Assert.That(ErrorClassifier.IsRetryableForIdempotentRead(Pg(PostgresErrorCodes.CannotConnectNow)), Is.True);
        Assert.That(ErrorClassifier.IsRetryableForIdempotentRead(new NpgsqlException("refused", new IOException())), Is.True);
        Assert.That(ErrorClassifier.IsRetryableForIdempotentRead(Pg(PostgresErrorCodes.InvalidCatalogName)), Is.False,
            "a database that does not exist will not appear by retrying");
    }

    [Test]
    public void SetupPredicatesRecognizePostgresStates()
    {
        Assert.That(ErrorClassifier.IsDuplicateKey(Pg(PostgresErrorCodes.UniqueViolation)), Is.True);
        Assert.That(ErrorClassifier.IsMissingTable(Pg(PostgresErrorCodes.UndefinedTable)), Is.True);
        Assert.That(ErrorClassifier.IsAlreadyExists(Pg(PostgresErrorCodes.DuplicateTable)), Is.True);
        Assert.That(ErrorClassifier.IsAlreadyExists(Pg(PostgresErrorCodes.DuplicateDatabase)), Is.True);
        Assert.That(ErrorClassifier.IsAlreadyExists(Pg(PostgresErrorCodes.UndefinedTable)), Is.False);
        Assert.That(ErrorClassifier.IsMissingTable(new CamusException("CADB0011", "Table 'x' doesn't exist")), Is.True);
    }

    // ---- DDL dialect ----

    [Test]
    public void AccountsDdlUsesPostgresTypes()
    {
        string ddl = DbSql.ToPostgresDdl(Dataset.CreateTableSqlFor("accounts"));

        Assert.That(ddl, Does.Contain("id TEXT PRIMARY KEY"));
        Assert.That(ddl, Does.Contain("owner BIGINT NOT NULL"));
        Assert.That(ddl, Does.Contain("payload TEXT NOT NULL"));
        Assert.That(ddl, Does.Not.Match(@"\b(INT64|STRING|OID)\b"));
    }

    [Test]
    public void DdlRewriteLeavesIdentifiersThatContainATypeName()
    {
        Assert.That(DbSql.ToPostgresDdl("CREATE TABLE oid_map (stringy INT64, payload STRING)"),
            Is.EqualTo("CREATE TABLE oid_map (stringy BIGINT, payload TEXT)"));
        Assert.That(DbSql.ToPostgresDdl("CREATE INDEX t_owner ON t (owner)"), Is.EqualTo("CREATE INDEX t_owner ON t (owner)"));
    }

    [Test]
    public void BenchmarkSchemasCarryNoCamusOnlyTypeAfterTheRewrite()
    {
        foreach ((string sql, _) in TpccSchema.Ddl)
            Assert.That(DbSql.ToPostgresDdl(sql), Does.Not.Match(@"\b(INT64|STRING|OID)\b"), sql);
        foreach ((string sql, _) in TpchSchema.Ddl)
            Assert.That(DbSql.ToPostgresDdl(sql), Does.Not.Match(@"\b(INT64|STRING|OID)\b"), sql);
    }

    [Test]
    public void AnalyzeStatementFollowsTheBackend()
    {
        Assert.That(new NpgsqlConnection().AnalyzeStatement("item"), Is.EqualTo("ANALYZE item"));
        Assert.That(new CamusConnection(new CamusConnectionStringBuilder("Endpoint=http://127.0.0.1:1;Database=x")).AnalyzeStatement("item"),
            Is.EqualTo("ANALYZE TABLE item"));
    }

    // ---- parameters and isolation ----

    [Test]
    public void ColumnTypesMapToPostgresTypes()
    {
        Assert.That(DbSql.PostgresType(ColumnType.Id), Is.EqualTo(NpgsqlDbType.Text));
        Assert.That(DbSql.PostgresType(ColumnType.Integer64), Is.EqualTo(NpgsqlDbType.Bigint));
        Assert.That(DbSql.PostgresType(ColumnType.Numeric), Is.EqualTo(NpgsqlDbType.Numeric));
        Assert.That(DbSql.PostgresType(ColumnType.String), Is.EqualTo(NpgsqlDbType.Text));
        Assert.Throws<NotSupportedException>(() => DbSql.PostgresType(ColumnType.Array));
    }

    [Test]
    public void BindAddsATypedNpgsqlParameter()
    {
        using NpgsqlCommand cmd = new();
        cmd.Bind("@id", ColumnType.Id, "abc");
        cmd.Bind("@n", ColumnType.Null, null);

        Assert.That(cmd.Parameters["@id"].NpgsqlDbType, Is.EqualTo(NpgsqlDbType.Text));
        Assert.That(cmd.Parameters["@id"].Value, Is.EqualTo("abc"));
        Assert.That(cmd.Parameters["@n"].Value, Is.EqualTo(DBNull.Value));
    }

    [Test]
    public void IsolationLevelsMapOneToOne()
    {
        Assert.That(DbSql.PostgresIsolation(CamusIsolationLevel.ReadCommitted), Is.EqualTo(IsolationLevel.ReadCommitted));
        Assert.That(DbSql.PostgresIsolation(CamusIsolationLevel.Serializable), Is.EqualTo(IsolationLevel.Serializable));
        Assert.That(DbSql.PostgresIsolation(null), Is.EqualTo(IsolationLevel.Unspecified));
        Assert.That(PostgresConnections.IsolationName(CamusIsolationLevel.ReadCommitted), Is.EqualTo("read committed"));
    }

    [Test]
    public void BeginCostsNoRoundTripOnPostgres()
    {
        Assert.That(new NpgsqlConnection().BeginExchanges(), Is.EqualTo(0));
    }

    // ---- reading aggregates ----

    private static DataTableReader OneCell(Type type, object value)
    {
        DataTable table = new();
        table.Columns.Add("v", type);
        table.Rows.Add(value);
        DataTableReader reader = table.CreateDataReader();
        reader.Read();
        return reader;
    }

    [Test]
    public void ExactIntegerReadAcceptsAWholeDecimal()
    {
        // SUM of a BIGINT column is NUMERIC on PostgreSQL.
        using DataTableReader whole = OneCell(typeof(decimal), 1234567890123m);
        Assert.That(whole.GetInt64Exact(0), Is.EqualTo(1234567890123L));

        using DataTableReader integer = OneCell(typeof(long), 42L);
        Assert.That(integer.GetInt64Exact(0), Is.EqualTo(42L));
    }

    [Test]
    public void ExactIntegerReadRefusesAFraction()
    {
        using DataTableReader fraction = OneCell(typeof(decimal), 12.5m);
        Assert.Throws<InvalidCastException>(() => fraction.GetInt64Exact(0));
    }

    [Test]
    public void PortableCellsUseTheSameKindsAsCamusCells()
    {
        using DataTableReader integer = OneCell(typeof(long), 7L);
        Assert.That(TpchOperation.PortableCellOf(integer, 0), Is.EqualTo(TpchCell.Integer(7)));

        using DataTableReader exact = OneCell(typeof(decimal), 1.50m);
        Assert.That(TpchOperation.PortableCellOf(exact, 0).Kind, Is.EqualTo(TpchCellKind.Exact));

        using DataTableReader date = OneCell(typeof(DateTime), new DateTime(1998, 9, 2));
        Assert.That(TpchOperation.PortableCellOf(date, 0), Is.EqualTo(TpchCell.String("1998-09-02")));

        using DataTableReader missing = OneCell(typeof(long), DBNull.Value);
        Assert.That(TpchOperation.PortableCellOf(missing, 0), Is.EqualTo(TpchCell.Null));
    }

    // ---- endpoints and connection strings ----

    [Test]
    public void EndpointsGetTheCockroachPortByDefault()
    {
        Assert.That(PostgresConnections.ParseHosts("localhost"), Is.EqualTo(new[] { "localhost:26257" }));
        Assert.That(PostgresConnections.ParseHosts("postgresql://a:5432, b ,c:1/db"), Is.EqualTo(new[] { "a:5432", "b:26257", "c:1" }));
        Assert.Throws<ArgumentException>(() => PostgresConnections.ParseHosts(" , "));
    }

    [Test]
    public void ConnectionStringMatchesTheCamusClientDefaults()
    {
        NpgsqlConnectionStringBuilder cs = new(PostgresConnections.ConnectionString(
            "n1,n2:26258", "wl", ConnectionSettings.Default with { Backend = DatabaseBackend.Postgres }, maxPoolSize: 64));

        Assert.That(cs.Host, Is.EqualTo("n1:26257,n2:26258"));
        Assert.That(cs.Database, Is.EqualTo("wl"));
        Assert.That(cs.Username, Is.EqualTo("root"));
        Assert.That(cs.CommandTimeout, Is.EqualTo(PostgresConnections.DefaultCommandTimeoutSeconds));
        Assert.That(cs.MaxAutoPrepare, Is.EqualTo(PostgresConnections.DefaultMaxAutoPrepare));
        Assert.That(cs.Pooling, Is.True);
        Assert.That(cs.MaxPoolSize, Is.EqualTo(32), "two hosts share the pool of 64");
        Assert.That(cs.LoadBalanceHosts, Is.True);
    }

    [Test]
    public void ConnectionStringHonorsTheSharedOptions()
    {
        ConnectionSettings settings = new(NoAutoPrepare: true, RequestTimeoutSeconds: 30,
            ConnectionOptions: "Username=bench;Command Timeout=5;", Backend: DatabaseBackend.Postgres);
        NpgsqlConnectionStringBuilder cs = new(PostgresConnections.ConnectionString("h", "wl", settings, maxPoolSize: null));

        Assert.That(cs.MaxAutoPrepare, Is.EqualTo(0));
        Assert.That(cs.Pooling, Is.False, "setup connections stay out of the measured pool");
        Assert.That(cs.Username, Is.EqualTo("bench"), "--connection-options overrides a default");
        Assert.That(cs.CommandTimeout, Is.EqualTo(5), "--connection-options is applied last");
        Assert.That(cs.LoadBalanceHosts, Is.False);
    }

    [Test]
    public void DescribeDropsThePassword()
    {
        string described = PostgresConnections.Describe("Host=h;Username=u;Password=secret");
        Assert.That(described, Does.Not.Contain("secret"));
    }

    // ---- options ----

    private static RunOptions PostgresRun(Action<RunOptions>? change = null)
    {
        RunOptions o = new()
        {
            Endpoint = "localhost", Database = "wl", Backend = "postgres", Output = "out", Workload = "accounts",
            Locking = "optimistic", Isolation = "read_committed", Mode = "closed", Workers = 64, Connections = 8,
            MaxInFlight = 4096, ScanProbeInterval = "off", TxnMode = "explicit",
        };
        change?.Invoke(o);
        return o;
    }

    [Test]
    public void BackendNamesParse()
    {
        Assert.That(BackendSupport.Parse(PostgresRun(o => o.Backend = "CockroachDB"), out DatabaseBackend pg), Is.Null);
        Assert.That(pg, Is.EqualTo(DatabaseBackend.Postgres));
        Assert.That(BackendSupport.Parse(PostgresRun(o => o.Backend = "camus"), out DatabaseBackend camus), Is.Null);
        Assert.That(camus, Is.EqualTo(DatabaseBackend.Camus));
        Assert.That(BackendSupport.Parse(PostgresRun(o => o.Backend = "mysql"), out _), Does.Contain("--backend"));
    }

    [Test]
    public void PostgresRunsTheSharedShapes()
    {
        foreach (string shape in BackendSupport.PostgresRunShapes)
            Assert.That(BackendSupport.RunError(PostgresRun(o => { o.Workload = shape; o.Isolation = "serializable"; }), DatabaseBackend.Postgres), Is.Null, shape);
    }

    [Test]
    public void PostgresRunsTransfersAtSerializableOnly()
    {
        foreach (string shape in new[] { "bank", "fanout" })
        {
            string? error = BackendSupport.RunError(PostgresRun(o => o.Workload = shape), DatabaseBackend.Postgres);
            Assert.That(error, Does.Contain("--isolation serializable").And.Contain("lost update"), shape);
            Assert.That(BackendSupport.RunError(PostgresRun(o => { o.Workload = shape; o.Isolation = "Serializable"; }), DatabaseBackend.Postgres), Is.Null, shape);
        }

        // Shapes whose checked invariant uses relative updates stay correct at read committed.
        foreach (string shape in new[] { "accounts", "tpcc", "tpch" })
            Assert.That(BackendSupport.RunError(PostgresRun(o => o.Workload = shape), DatabaseBackend.Postgres), Is.Null, shape);

        Assert.That(BackendSupport.RunError(PostgresRun(o => o.Workload = "bank"), DatabaseBackend.Camus), Is.Null,
            "CamusDB's read committed validates the rows a transfer read");
    }

    [Test]
    public void PostgresRefusesCamusOnlyOptions()
    {
        (string Name, Action<RunOptions> Change)[] refused =
        [
            ("append", o => o.Workload = "append"),
            ("tokens", o => o.Workload = "tokens"),
            ("pipeline", o => o.Pipeline = true),
            ("pessimistic", o => o.Locking = "pessimistic"),
            ("scan probe", o => o.ScanProbeInterval = "5s"),
            ("node endpoint", o => o.NodeEndpoints = ["http://n1:5095"]),
            ("round-trip profile", o => o.ClientRoundTripProfile = true),
            ("rest", o => o.Protocol = "rest"),
            ("routing", o => o.RoutingMode = "Learned"),
        ];
        foreach ((string name, Action<RunOptions> change) in refused)
            Assert.That(BackendSupport.RunError(PostgresRun(change), DatabaseBackend.Postgres), Is.Not.Null, name);
    }

    [Test]
    public void CamusBackendRefusesNothingHere()
    {
        Assert.That(BackendSupport.RunError(PostgresRun(o => { o.Workload = "append"; o.Pipeline = true; }), DatabaseBackend.Camus), Is.Null);
    }

    [Test]
    public void PoolHoldsAConnectionPerOperationInFlight()
    {
        Assert.That(BackendSupport.PostgresPoolSize(PostgresRun()), Is.EqualTo(64));
        Assert.That(BackendSupport.PostgresPoolSize(PostgresRun(o => o.Connections = 100)), Is.EqualTo(100));
        Assert.That(BackendSupport.PostgresPoolSize(PostgresRun(o => o.Mode = "open")), Is.EqualTo(BackendSupport.OpenLoopPoolCeiling));
        Assert.That(BackendSupport.PostgresPoolSize(PostgresRun(o => { o.Mode = "open"; o.MaxInFlight = 32; })), Is.EqualTo(32));
    }

    // ---- comparison ----

    private static RunManifest Manifest(string backend, string client) => new(
        ToolVersion: "1.0.0", GitCommit: "abc", Endpoint: "e", Database: "wl", Protocol: "grpc",
        Mode: "closed", Seed: 1847, Rows: 1000, PayloadBytes: 256, Tables: 1, WorkloadKind: "bank",
        Workers: 64, Connections: 64, TargetOps: 0, ReadPercent: 0, WritePercent: 100,
        WritesPerTransaction: 2, Locking: "Optimistic", Isolation: "Serializable", NoAutoPrepare: false,
        RequestTimeoutSeconds: null, RoutingMode: null, RoutingNodes: null,
        ExpectFaults: false, SchemaFingerprint: "fp", StartedAtUtc: "2026-12-22T00:00:00Z", Runtime: "10.0", Os: "test",
        ProcessorCount: 8, ClientPackageVersion: client, Backend: backend);

    private static RunSummary Summary()
    {
        RunMetrics m = new(writesPerTransaction: 1);
        m.MarkOffered();
        m.MarkStarted();
        m.RecordResult(OperationResult.ReadOk(), 1.0);
        return RunSummary.Build(m, mode: "closed", targetOps: 0, measuredSeconds: 10);
    }

    [Test]
    public void CrossBackendComparisonIsBlockedUntilAllowed()
    {
        RunBundle camus = new("a", Manifest("camus", "CamusDB.Client 0.21.6"), Summary(), null);
        RunBundle cockroach = new("b", Manifest("postgres", "Npgsql 11.0.0"), Summary(), null);

        ComparisonResult blocked = RunComparison.Compare(camus, cockroach);
        Assert.That(blocked.Comparable, Is.False);
        Assert.That(blocked.Blockers.Select(b => b.Name), Does.Contain("backend"));

        ComparisonResult allowed = RunComparison.Compare(camus, cockroach, waive: ["backend", "client-package"]);
        Assert.That(allowed.Blockers.Select(b => b.Name), Does.Not.Contain("backend"));
    }

    [Test]
    public void AFailedCorrectnessCheckFailsTheGates()
    {
        RunCorrectness lostUpdate = new(false, "SUM(balance) changed from 10 to 11 (delta 1)");
        RunBundle cockroach = new("b", Manifest("postgres", "Npgsql 11.0.0"), Summary(), null, lostUpdate);
        RunBundle camus = new("a", Manifest("camus", "CamusDB.Client 0.21.6"), Summary(), null, new RunCorrectness(true, null));
        string[] waive = ["backend", "client-package"];

        ComparisonResult baselineFailed = RunComparison.Compare(cockroach, camus, waive: waive);
        Assert.That(baselineFailed.Comparable, Is.True);
        Assert.That(baselineFailed.GatesPassed, Is.False);
        Assert.That(baselineFailed.GateFailures.Single(), Does.Contain("baseline run failed its correctness check").And.Contain("delta 1"));
        Assert.That(RunComparison.Render(cockroach, camus, baselineFailed), Does.Contain("correctness FAIL").And.Contain("correctness PASS"));

        ComparisonResult candidateFailed = RunComparison.Compare(camus, cockroach, waive: waive);
        Assert.That(candidateFailed.GateFailures.Single(), Does.Contain("candidate run failed its correctness check"));

        Assert.That(RunComparison.Compare(camus, camus).GatesPassed, Is.True, "both runs correct");
        RunBundle noVerdict = new("c", Manifest("camus", "CamusDB.Client 0.21.6"), Summary(), null);
        Assert.That(RunComparison.Compare(noVerdict, noVerdict).GatesPassed, Is.True, "a run without reconciliation.json is not judged");
    }

    [Test]
    public void CorrectnessIsReadFromReconciliationJson()
    {
        Assert.That(RunBundle.ReadCorrectness("""{"Failures":["a lost update","second"],"Passed":false}"""),
            Is.EqualTo(new RunCorrectness(false, "a lost update")));
        Assert.That(RunBundle.ReadCorrectness("""{"Failures":[],"Passed":true}"""), Is.EqualTo(new RunCorrectness(true, null)));
        Assert.That(RunBundle.ReadCorrectness("""{"Failures":[]}"""), Is.Null, "no verdict recorded");
    }

    [Test]
    public void MissingFactsOnAPostgresRunAsksForAManualCheck()
    {
        RunBundle cockroach = new("b", Manifest("postgres", "Npgsql 11.0.0"), Summary(), null);
        RunBundle camus = new("a", Manifest("camus", "CamusDB.Client 0.21.6"), Summary(), null);

        string postgresSide = RunComparison.Compare(cockroach, camus, waive: ["backend", "client-package"]).Warnings.Single();
        Assert.That(postgresSide, Does.Contain("baseline ran against the postgres backend"));
        Assert.That(postgresSide, Does.Not.Contain("--node-endpoint"), "the postgres backend refuses --node-endpoint");

        string camusSide = RunComparison.Compare(camus, camus).Warnings.Single();
        Assert.That(camusSide, Does.Contain("--node-endpoint"));
    }

    [Test]
    public void ManifestWithoutABackendReadsAsCamus()
    {
        string json = System.Text.Json.JsonSerializer.Serialize(Manifest("camus", "c"));
        using System.Text.Json.JsonDocument doc = System.Text.Json.JsonDocument.Parse(json);
        Dictionary<string, System.Text.Json.JsonElement> fields = doc.RootElement.EnumerateObject()
            .Where(p => !p.Name.Equals("Backend", StringComparison.OrdinalIgnoreCase))
            .ToDictionary(p => p.Name, p => p.Value.Clone());

        RunManifest read = System.Text.Json.JsonSerializer.Deserialize<RunManifest>(System.Text.Json.JsonSerializer.Serialize(fields))!;
        Assert.That(read.Backend, Is.EqualTo("camus"));
    }
}
