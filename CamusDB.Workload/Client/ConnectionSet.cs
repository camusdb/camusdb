/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data.Common;
using System.Diagnostics;
using System.Threading;
using CamusDB.Client;
using Npgsql;

namespace CamusDB.Workload.Client;

/// <summary>
/// Owns the client-side transport for a run, on either backend (<see cref="DatabaseBackend"/>).
///
/// <para><b>CamusDB.</b> The gRPC client multiplexes over a small, fixed stream pool per
/// <see cref="CamusConnection"/> (not tunable via the connection string), so to widen client
/// concurrency past that pool the driver opens several connections and spreads workers across them —
/// otherwise the measured throughput knee could reflect a client-side head-of-line limit rather than
/// the server. Reads and writes use separate connection sets: reads run on connections whose default
/// transaction mode is <c>ReadOnly</c> (genuine read-only autocommit — one round trip, no write lock),
/// while writes drive explicit read/write transactions under the run's configured isolation/locking.</para>
///
/// <para><b>PostgreSQL.</b> One Npgsql data source holds a pool of physical connections. A connection
/// runs one statement at a time, so every operation leases one for its duration
/// (<see cref="LeaseReadAsync"/>, <see cref="LeaseWriteAsync"/>) and the pool is sized to the number of
/// operations in flight. Reads run as autocommit statements, writes as explicit transactions at the
/// run's isolation level; there is no separate read set because a PostgreSQL connection has no default
/// transaction mode to give it.</para>
///
/// <para>The shapes that need CamusDB-only features (pipelined frames, the Elle and token shapes) take
/// a connection with <see cref="NextRead"/> or <see cref="NextWrite"/>, which exist only on the CamusDB
/// backend; the CLI refuses those shapes on the postgres backend before any connection opens.</para>
/// </summary>
public sealed class ConnectionSet : IAsyncDisposable
{
    private readonly CamusConnection[] _readConnections;
    private readonly CamusConnection[] _writeConnections;
    private readonly NpgsqlDataSource? _postgres;
    private readonly int _postgresPoolSize;
    private int _readCursor = -1;
    private int _writeCursor = -1;

    private ConnectionSet(CamusConnection[] readConnections, CamusConnection[] writeConnections)
    {
        _readConnections = readConnections;
        _writeConnections = writeConnections;
    }

    private ConnectionSet(NpgsqlDataSource postgres, int poolSize)
    {
        _readConnections = [];
        _writeConnections = [];
        _postgres = postgres;
        _postgresPoolSize = poolSize;
    }

    public DatabaseBackend Backend => _postgres is null ? DatabaseBackend.Camus : DatabaseBackend.Postgres;

    /// <summary>Client connections the run can use at once: the CamusDB connections, or the PostgreSQL pool size.</summary>
    public int ConnectionCount => _postgres is null ? _readConnections.Length + _writeConnections.Length : _postgresPoolSize;

    /// <summary>
    /// Opens the run's connections. On CamusDB, <paramref name="connections"/> read connections and
    /// <paramref name="connections"/> write connections against the same endpoint: reads default to
    /// read-only; writes carry the settings' isolation/locking plus ReadWrite so autocommit and
    /// explicit transactions share the shape. On PostgreSQL, a pool of at most
    /// <paramref name="connections"/> physical connections; one is opened here so an unreachable
    /// server fails the run before its warm-up rather than inside it.
    /// </summary>
    public static async Task<ConnectionSet> OpenAsync(
        string endpoint, string database, string protocol, int connections,
        ConnectionSettings settings, CancellationToken ct)
    {
        if (connections < 1)
            connections = 1;

        if (settings.Backend == DatabaseBackend.Postgres)
        {
            NpgsqlDataSource source = NpgsqlDataSource.Create(
                PostgresConnections.ConnectionString(endpoint, database, settings, maxPoolSize: connections));
            try
            {
                NpgsqlConnection first = source.CreateConnection();
                await using (first.ConfigureAwait(false))
                    await OpenWithRetryAsync(first, ct).ConfigureAwait(false);
            }
            catch
            {
                await source.DisposeAsync().ConfigureAwait(false);
                throw;
            }
            return new ConnectionSet(source, connections);
        }

        CamusConnection[] reads = new CamusConnection[connections];
        CamusConnection[] writes = new CamusConnection[connections];

        string suffix = settings.CommonSuffix();
        string readCs = $"Endpoint={endpoint};Database={database};Protocol={protocol};TransactionMode=ReadOnly{suffix}";
        string writeCs = $"Endpoint={endpoint};Database={database};Protocol={protocol};" +
                         $"IsolationLevel={settings.IsolationLevel};TransactionMode=ReadWrite;Locking={settings.Locking}{suffix}";

        for (int i = 0; i < connections; i++)
        {
            reads[i] = new CamusConnection(new CamusConnectionStringBuilder(readCs));
            await OpenWithRetryAsync(reads[i], ct).ConfigureAwait(false);
            writes[i] = new CamusConnection(new CamusConnectionStringBuilder(writeCs));
            await OpenWithRetryAsync(writes[i], ct).ConfigureAwait(false);
        }

        return new ConnectionSet(reads, writes);
    }

    /// <summary>
    /// Opens one connection, riding out a transport transient rather than failing the run.
    ///
    /// <para>This is setup, not measurement: it happens before the measured window and its cost is
    /// wall clock only. A run opens dozens of connections in a row immediately after seeding, which
    /// is when the cluster is least likely to answer promptly — a single unlucky open would otherwise
    /// end the run with a bare cancellation, after the seed had already succeeded.</para>
    /// </summary>
    private static async Task OpenWithRetryAsync(DbConnection connection, CancellationToken ct)
    {
        long startedAt = Stopwatch.GetTimestamp();
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await connection.OpenAsync(ct).ConfigureAwait(false);
                return;
            }
            catch (Exception ex)
            {
                // Opening a connection changes nothing, so it retries on the same permissive bar as an
                // idempotent read: a transport failure that arrives carrying a server code is still
                // worth another attempt while the budget lasts.
                bool retryable = Operations.ErrorClassifier.IsRetryableForIdempotentRead(ex);
                if (!retryable || Stopwatch.GetElapsedTime(startedAt) >= OpenBudget || ct.IsCancellationRequested)
                    throw;

                await Task.Delay(Math.Min(250 * attempt, 2000), ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>How long one connection open keeps retrying a transport transient before giving up.</summary>
    private static readonly TimeSpan OpenBudget = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Opens a single connection for setup/reconciliation work (schema, seeding, verification), on the
    /// settings' backend. Only the settings' common suffix applies on CamusDB — setup transactions keep
    /// the client defaults. On PostgreSQL the connection is unpooled: it is held for the whole step and
    /// closed on dispose.
    /// </summary>
    public static async Task<DbConnection> OpenSingleAsync(
        string endpoint, string database, string protocol, ConnectionSettings settings, CancellationToken ct)
    {
        if (settings.Backend != DatabaseBackend.Postgres)
            return await OpenCamusSingleAsync(endpoint, database, protocol, settings, ct).ConfigureAwait(false);

        NpgsqlConnection conn = new(PostgresConnections.ConnectionString(endpoint, database, settings, maxPoolSize: null));
        try
        {
            await OpenWithRetryAsync(conn, ct).ConfigureAwait(false);
        }
        catch
        {
            await conn.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        return conn;
    }

    /// <summary>
    /// Opens a single CamusDB connection, for the setup of the shapes that only run on CamusDB and take
    /// its connection type.
    /// </summary>
    public static async Task<CamusConnection> OpenCamusSingleAsync(
        string endpoint, string database, string protocol, ConnectionSettings settings, CancellationToken ct)
    {
        string cs = $"Endpoint={endpoint};Database={database};Protocol={protocol}{settings.CommonSuffix()}";
        CamusConnection conn = new(new CamusConnectionStringBuilder(cs));
        await OpenWithRetryAsync(conn, ct).ConfigureAwait(false);
        return conn;
    }

    /// <summary>
    /// Opens the read-only connection the in-window scan probe uses against one gateway. Routing is
    /// forced off so the aggregate runs on the gateway it was sent to — the probe's whole point is a
    /// per-gateway answer, and learned routing would quietly move it elsewhere — and the request
    /// deadline is the probe's own (<see cref="ConnectionSettings.RequestTimeoutSeconds"/> of
    /// <paramref name="settings"/>), since a scan under load takes seconds where a point read takes
    /// milliseconds.
    /// </summary>
    public static async Task<CamusConnection> OpenProbeAsync(
        string endpoint, string database, string protocol, ConnectionSettings settings, CancellationToken ct)
    {
        ConnectionSettings pinned = settings with { RoutingMode = "Off", RoutingNodes = null };
        string cs = $"Endpoint={endpoint};Database={database};Protocol={protocol};TransactionMode=ReadOnly{pinned.CommonSuffix()}";
        CamusConnection conn = new(new CamusConnectionStringBuilder(cs));
        await OpenWithRetryAsync(conn, ct).ConfigureAwait(false);
        return conn;
    }

    /// <summary>
    /// Makes sure the workload database exists before a connection to it is opened. Only PostgreSQL
    /// needs this step: a PostgreSQL connection must name a database that exists, while CamusDB creates
    /// the database through the open connection (<c>Dataset.EnsureSchemaAsync</c>).
    /// </summary>
    public static Task EnsureDatabaseAsync(string endpoint, string database, ConnectionSettings settings, CancellationToken ct)
        => settings.Backend == DatabaseBackend.Postgres
            ? PostgresConnections.EnsureDatabaseAsync(endpoint, database, settings, ct)
            : Task.CompletedTask;

    /// <summary>Drops the workload database and everything in it, on the settings' backend.</summary>
    public static async Task DropDatabaseAsync(
        string endpoint, string database, string protocol, ConnectionSettings settings, CancellationToken ct)
    {
        if (settings.Backend == DatabaseBackend.Postgres)
        {
            await PostgresConnections.DropDatabaseAsync(endpoint, database, settings, ct).ConfigureAwait(false);
            return;
        }

        await using CamusConnection conn = await OpenCamusSingleAsync(endpoint, database, protocol, settings, ct).ConfigureAwait(false);
        await conn.DropDatabaseAsync(database, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The connection a read operation runs on. CamusDB: the next read connection by rotation, shared
    /// and never closed by the lease. PostgreSQL: a pooled connection, returned when the lease is
    /// disposed. A PostgreSQL lease can fail like a statement can (the pool opens a physical connection
    /// on demand), so callers acquire it inside the try that classifies their errors.
    /// </summary>
    public ValueTask<DbLease> LeaseReadAsync(CancellationToken ct)
        => _postgres is null ? new ValueTask<DbLease>(new DbLease(NextRead(), owned: false)) : LeasePostgresAsync(ct);

    /// <summary>The connection a write operation runs on; see <see cref="LeaseReadAsync"/>.</summary>
    public ValueTask<DbLease> LeaseWriteAsync(CancellationToken ct)
        => _postgres is null ? new ValueTask<DbLease>(new DbLease(NextWrite(), owned: false)) : LeasePostgresAsync(ct);

    private async ValueTask<DbLease> LeasePostgresAsync(CancellationToken ct)
        => new(await _postgres!.OpenConnectionAsync(ct).ConfigureAwait(false), owned: true);

    /// <summary>The next CamusDB read connection by rotation. CamusDB backend only.</summary>
    public CamusConnection NextRead()
    {
        if (_readConnections.Length == 0)
            throw new InvalidOperationException("this shape needs a CamusDB connection; it does not run on the postgres backend");
        return _readConnections[(uint)Interlocked.Increment(ref _readCursor) % _readConnections.Length];
    }

    /// <summary>The next CamusDB write connection by rotation. CamusDB backend only.</summary>
    public CamusConnection NextWrite()
    {
        if (_writeConnections.Length == 0)
            throw new InvalidOperationException("this shape needs a CamusDB connection; it does not run on the postgres backend");
        return _writeConnections[(uint)Interlocked.Increment(ref _writeCursor) % _writeConnections.Length];
    }

    public async ValueTask DisposeAsync()
    {
        foreach (CamusConnection c in _readConnections)
            await c.DisposeAsync().ConfigureAwait(false);
        foreach (CamusConnection c in _writeConnections)
            await c.DisposeAsync().ConfigureAwait(false);
        if (_postgres is not null)
            await _postgres.DisposeAsync().ConfigureAwait(false);
    }
}
