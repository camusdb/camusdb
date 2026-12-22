/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data.Common;
using System.Globalization;
using CamusDB.Client;
using CamusDB.Workload.Operations;
using Npgsql;

namespace CamusDB.Workload.Client;

/// <summary>
/// Builds the Npgsql connections of the postgres backend from the same CLI options a CamusDB run
/// takes, with defaults chosen so the two clients are configured alike.
///
/// <para><b>Endpoints.</b> <c>--endpoint</c> is a comma-separated list of <c>host:port</c>, optionally
/// written as <c>postgresql://host:port</c>. The port defaults to 26257, CockroachDB's SQL port. With
/// more than one host, new physical connections are spread across them, the way the CamusDB client
/// rotates over its endpoint pool.</para>
///
/// <para><b>Matching defaults.</b> The per-statement deadline is <c>--request-timeout</c>, or 10 seconds,
/// the CamusDB client's own default (Npgsql's is 30). Statements are prepared automatically after
/// their second use, like the CamusDB client's auto-prepare, and <c>--no-auto-prepare</c> turns that
/// off on both. The user is <c>root</c>, CockroachDB's default. <c>--connection-options</c> is parsed
/// last as Npgsql connection-string pairs, so any of these can be overridden, and is recorded in the
/// manifest.</para>
///
/// <para><b>Pool size.</b> A PostgreSQL connection runs one statement at a time, so the pool must be as
/// large as the number of operations in flight or the run measures the pool's queue. The caller sizes it
/// (see <see cref="ConnectionSet.OpenAsync"/>). With several hosts the size is the total over all of
/// them, divided evenly, because Npgsql applies its limit to each host's pool.</para>
/// </summary>
public static class PostgresConnections
{
    /// <summary>The port of an endpoint that names none: CockroachDB's SQL port.</summary>
    public const int DefaultPort = 26257;

    /// <summary>The per-statement deadline when <c>--request-timeout</c> is not given, matching the CamusDB client.</summary>
    public const int DefaultCommandTimeoutSeconds = 10;

    /// <summary>How many statements one physical connection keeps prepared.</summary>
    public const int DefaultMaxAutoPrepare = 256;

    /// <summary>
    /// The database an administrative connection opens to create or drop the workload database. A
    /// PostgreSQL connection must name a database that exists, and both PostgreSQL and CockroachDB
    /// create one called <c>postgres</c>.
    /// </summary>
    public const string AdminDatabase = "postgres";

    private const string DefaultUser = "root";

    /// <summary>Retries of an administrative statement that failed for a reason that clears on its own.</summary>
    private const int MaxAdminAttempts = 40;

    /// <summary>The <c>host:port</c> list of an endpoint option, in order, with a default port filled in.</summary>
    public static IReadOnlyList<string> ParseHosts(string endpoint)
    {
        List<string> hosts = new();
        foreach (string raw in endpoint.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            string host = raw;
            int scheme = host.IndexOf("://", StringComparison.Ordinal);
            if (scheme >= 0)
                host = host[(scheme + 3)..];
            int path = host.IndexOf('/');
            if (path >= 0)
                host = host[..path];
            if (host.Length == 0)
                continue;
            if (!host.Contains(':'))
                host = string.Create(CultureInfo.InvariantCulture, $"{host}:{DefaultPort}");
            hosts.Add(host);
        }

        if (hosts.Count == 0)
            throw new ArgumentException($"--endpoint names no host (got '{endpoint}').", nameof(endpoint));
        return hosts;
    }

    /// <summary>
    /// The connection string for <paramref name="database"/>. <paramref name="maxPoolSize"/> null means
    /// an unpooled connection, which setup and verification use: they hold one connection for a while
    /// and must not take a slot from the measured pool.
    /// </summary>
    public static string ConnectionString(string endpoint, string database, ConnectionSettings settings, int? maxPoolSize)
    {
        IReadOnlyList<string> hosts = ParseHosts(endpoint);
        NpgsqlConnectionStringBuilder builder = new()
        {
            Host = string.Join(',', hosts),
            Database = database,
            Username = DefaultUser,
            ApplicationName = "camusdb-workload",
            Pooling = maxPoolSize is not null,
            CommandTimeout = settings.RequestTimeoutSeconds is > 0 ? settings.RequestTimeoutSeconds.Value : DefaultCommandTimeoutSeconds,
            MaxAutoPrepare = settings.NoAutoPrepare ? 0 : DefaultMaxAutoPrepare,
            AutoPrepareMinUsages = 2,
            // An operation leaves no session state behind: its isolation level is per transaction.
            NoResetOnClose = true,
            LoadBalanceHosts = hosts.Count > 1,
        };
        if (maxPoolSize is int size)
        {
            // With several hosts Npgsql keeps one pool per host and applies Max Pool Size to each, so the
            // limit is divided between them: the run holds about `size` sessions in total, spread evenly,
            // instead of up to `size` on every node.
            builder.MaxPoolSize = Math.Max(1, (Math.Max(1, size) + hosts.Count - 1) / hosts.Count);
            builder.MinPoolSize = 0;
        }

        if (string.IsNullOrWhiteSpace(settings.ConnectionOptions))
            return builder.ConnectionString;

        // Parsed after the defaults, so a pair named here replaces the default of the same key.
        NpgsqlConnectionStringBuilder overridden = new(builder.ConnectionString + ";" + settings.ConnectionOptions.Trim().Trim(';'));
        return overridden.ConnectionString;
    }

    /// <summary>
    /// The connection string with any password removed, for <c>manifest.json</c>: it records the pool
    /// size, timeouts and auto-prepare the run used, which a comparison has to know.
    /// </summary>
    public static string Describe(string connectionString)
    {
        NpgsqlConnectionStringBuilder builder = new(connectionString) { Password = null };
        return builder.ConnectionString;
    }

    /// <summary>
    /// Creates the workload database when it does not exist. A database that already exists is
    /// success, so <c>init</c> stays idempotent; the statement is retried while the server is starting.
    /// </summary>
    public static async Task EnsureDatabaseAsync(string endpoint, string database, ConnectionSettings settings, CancellationToken ct)
    {
        await RunAdminAsync(endpoint, settings, async admin =>
        {
            try
            {
                using NpgsqlCommand create = new($"CREATE DATABASE {QuoteIdentifier(database)}", admin);
                await create.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (PostgresException e) when (e.SqlState == PostgresErrorCodes.DuplicateDatabase)
            {
            }
        }, $"database {database}", ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops the workload database and everything in it. CockroachDB needs <c>CASCADE</c> for a database
    /// that still holds tables, and PostgreSQL has no such clause, so a syntax error retries without it.
    /// </summary>
    public static async Task DropDatabaseAsync(string endpoint, string database, ConnectionSettings settings, CancellationToken ct)
    {
        await RunAdminAsync(endpoint, settings, async admin =>
        {
            try
            {
                using NpgsqlCommand drop = new($"DROP DATABASE IF EXISTS {QuoteIdentifier(database)} CASCADE", admin);
                await drop.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (PostgresException e) when (e.SqlState == PostgresErrorCodes.SyntaxError)
            {
                using NpgsqlCommand drop = new($"DROP DATABASE IF EXISTS {QuoteIdentifier(database)}", admin);
                await drop.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }, $"the drop of database {database}", ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The isolation level the server gives a transaction that asks for <paramref name="requested"/>,
    /// as <c>SHOW transaction_isolation</c> spells it (<c>read committed</c>, <c>serializable</c>).
    ///
    /// <para>CockroachDB runs a <c>READ COMMITTED</c> transaction as <c>SERIALIZABLE</c> when the
    /// cluster setting <c>sql.txn.read_committed_isolation.enabled</c> is off, and reports nothing but a
    /// notice. A run that believed it measured read committed would then compare serializable
    /// CockroachDB against read committed CamusDB, so the run checks once, before it starts.</para>
    /// </summary>
    public static async Task<string> EffectiveIsolationAsync(DbConnection conn, CamusIsolationLevel requested, CancellationToken ct)
    {
        await using DbTransaction tx = await conn.BeginTransactionAsync(DbSql.PostgresIsolation(requested), ct).ConfigureAwait(false);
        using DbCommand show = conn.CreateCommand();
        show.Transaction = tx;
        show.CommandText = "SHOW transaction_isolation";
        string level = Convert.ToString(await show.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture) ?? "";
        await tx.RollbackAsync(ct).ConfigureAwait(false);
        return level.Trim().ToLowerInvariant();
    }

    /// <summary>The spelling <c>SHOW transaction_isolation</c> uses for a level.</summary>
    public static string IsolationName(CamusIsolationLevel level)
        => level == CamusIsolationLevel.Serializable ? "serializable" : "read committed";

    /// <summary>The npgsql assembly and version, for the manifest's client package field.</summary>
    public static string DriverVersion()
    {
        System.Reflection.Assembly assembly = typeof(NpgsqlConnection).Assembly;
        string version = System.Reflection.CustomAttributeExtensions
            .GetCustomAttribute<System.Reflection.AssemblyInformationalVersionAttribute>(assembly)?.InformationalVersion
            ?? assembly.GetName().Version?.ToString()
            ?? "unknown";
        return $"{assembly.GetName().Name} {version}";
    }

    private static string QuoteIdentifier(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";

    /// <summary>
    /// Runs one administrative step on a fresh connection to <see cref="AdminDatabase"/>, retrying a
    /// failure that clears on its own (a node still starting, a dropped connection). The steps are
    /// idempotent, so a retry after an answer was lost is safe.
    /// </summary>
    private static async Task RunAdminAsync(
        string endpoint, ConnectionSettings settings, Func<NpgsqlConnection, Task> step, string what, CancellationToken ct)
    {
        string cs = ConnectionString(endpoint, AdminDatabase, settings, maxPoolSize: null);
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await using NpgsqlConnection admin = new(cs);
                await admin.OpenAsync(ct).ConfigureAwait(false);
                await step(admin).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                if (!ErrorClassifier.IsRetryableForIdempotentSetup(ex) || attempt >= MaxAdminAttempts)
                    throw new InvalidOperationException(
                        $"could not complete {what} after {attempt} attempt(s): {ex.GetType().Name}: {ex.Message}", ex);
                await Task.Delay(Math.Min(250 * attempt, 2000), ct).ConfigureAwait(false);
            }
        }
    }
}
