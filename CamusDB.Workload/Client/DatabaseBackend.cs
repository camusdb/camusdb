/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Workload.Client;

/// <summary>
/// The database a run drives, and so the driver it drives it with. The shapes send the same SQL text
/// and the same transactions to either backend; only the connection, the parameter binding, the error
/// codes and the column types of the DDL differ. That is what makes a run against CamusDB comparable
/// with a run against a PostgreSQL-compatible database.
/// </summary>
public enum DatabaseBackend
{
    /// <summary>CamusDB through <c>CamusDB.Client</c>: shared, multiplexed connections over gRPC or REST.</summary>
    Camus,

    /// <summary>
    /// A PostgreSQL-compatible database (CockroachDB is the target) through Npgsql. A PostgreSQL
    /// connection carries one statement at a time, so every operation leases a connection from a pool
    /// for its whole duration (see <see cref="DbLease"/>).
    /// </summary>
    Postgres,
}

/// <summary>CLI spelling of <see cref="DatabaseBackend"/>.</summary>
public static class DatabaseBackends
{
    public static bool TryParse(string? value, out DatabaseBackend backend)
    {
        switch ((value ?? "").Trim().ToLowerInvariant())
        {
            case "camus":
            case "camusdb":
                backend = DatabaseBackend.Camus;
                return true;
            case "postgres":
            case "postgresql":
            case "cockroach":
            case "cockroachdb":
                backend = DatabaseBackend.Postgres;
                return true;
            default:
                backend = DatabaseBackend.Camus;
                return false;
        }
    }

    /// <summary>The name written to <c>manifest.json</c>.</summary>
    public static string Name(DatabaseBackend backend) => backend switch
    {
        DatabaseBackend.Postgres => "postgres",
        _ => "camus",
    };
}
