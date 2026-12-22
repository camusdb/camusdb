/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data;
using System.Data.Common;
using System.Text.RegularExpressions;
using CamusDB.Client;
using Npgsql;
using NpgsqlTypes;

namespace CamusDB.Workload.Client;

/// <summary>
/// The few operations whose spelling differs between the two backends, as extension methods on the
/// ADO.NET base types. Everything else — executing a command, reading a row, committing — goes
/// through <see cref="DbCommand"/>, <see cref="DbDataReader"/> and <see cref="DbTransaction"/>
/// directly: both drivers override those async members, so the CamusDB path runs exactly the code it
/// ran when the shapes held <see cref="CamusConnection"/> and <see cref="CamusCommand"/>.
///
/// <para>The backend is read from the connection's type, so a shape never needs to be told which
/// database it is talking to. The SQL text of every DML statement and query is the same on both
/// backends; only DDL column types are rewritten (<see cref="ToPostgresDdl"/>).</para>
///
/// <para>Transaction options are written in CamusDB's vocabulary
/// (<see cref="CamusTransactionOptions"/>) and mapped for PostgreSQL by <see cref="BeginAsync"/>.
/// The mapping keeps the isolation level and drops what PostgreSQL has no per-transaction equivalent
/// for; the CLI refuses the settings that would make that a silent difference.</para>
/// </summary>
public static partial class DbSql
{
    /// <summary>True for a CamusDB connection; every other connection is the postgres backend.</summary>
    public static bool IsCamus(this DbConnection conn) => conn is CamusConnection;

    /// <summary>A command that may write. On CamusDB this is <see cref="CamusConnection.CreateCamusCommand"/>.</summary>
    public static DbCommand WriteCommand(this DbConnection conn, string sql)
    {
        if (conn is CamusConnection camus)
            return camus.CreateCamusCommand(sql);

        DbCommand cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return cmd;
    }

    /// <summary>A command that only reads. On CamusDB this is <see cref="CamusConnection.CreateSelectCommand"/>.</summary>
    public static DbCommand ReadCommand(this DbConnection conn, string sql)
    {
        if (conn is CamusConnection camus)
            return camus.CreateSelectCommand(sql);

        DbCommand cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return cmd;
    }

    /// <summary>
    /// Begins a transaction. On CamusDB a null <paramref name="options"/> is the connection's defaults,
    /// as <c>BeginTransactionAsync(ct)</c> is.
    ///
    /// <para>On PostgreSQL only the isolation level is sent. <see cref="CamusTransactionOptions.Mode"/>
    /// is not: the driver has no access mode on <c>BEGIN</c>, and a separate <c>SET TRANSACTION READ
    /// ONLY</c> would cost a round trip the read-only shapes do not pay on CamusDB; those transactions
    /// only read either way. <see cref="CamusTransactionOptions.Locking"/> has no PostgreSQL equivalent,
    /// and the CLI refuses pessimistic locking on that backend. <see cref="CamusTransactionOptions.DeferBegin"/>
    /// is what the driver always does: it sends <c>BEGIN</c> with the first statement.</para>
    /// </summary>
    public static async Task<DbTransaction> BeginAsync(
        this DbConnection conn, CamusTransactionOptions? options, CancellationToken ct)
    {
        if (conn is CamusConnection camus)
            return await camus.BeginTransactionAsync(options, ct).ConfigureAwait(false);

        return await conn.BeginTransactionAsync(PostgresIsolation(options?.IsolationLevel), ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Round trips a <c>BEGIN</c> costs on this connection: one on CamusDB, none on PostgreSQL, where
    /// the driver sends it ahead of the first statement. The shapes count it into
    /// <see cref="Operations.OperationResult.Exchanges"/>, which must report what the client did.
    /// </summary>
    public static int BeginExchanges(this DbConnection conn) => conn is CamusConnection ? 1 : 0;

    /// <summary>The PostgreSQL isolation level for a CamusDB one; unspecified means the server default.</summary>
    public static IsolationLevel PostgresIsolation(CamusIsolationLevel? level) => level switch
    {
        CamusIsolationLevel.ReadCommitted => IsolationLevel.ReadCommitted,
        CamusIsolationLevel.Serializable => IsolationLevel.Serializable,
        _ => IsolationLevel.Unspecified,
    };

    /// <summary>
    /// Adds a parameter with a CamusDB column type. On PostgreSQL the type maps to the matching
    /// <see cref="NpgsqlDbType"/>; an object id is text there, because the postgres backend stores the
    /// dataset's ids as text (see <see cref="ToPostgresDdl"/>).
    /// </summary>
    public static void Bind(this DbCommand cmd, string name, ColumnType type, object? value)
    {
        if (cmd is CamusCommand camus)
        {
            camus.Parameters.Add(name, type, value);
            return;
        }

        if (cmd is NpgsqlCommand pg)
        {
            NpgsqlParameter parameter = type == ColumnType.Null
                ? new NpgsqlParameter(name, DBNull.Value)
                : new NpgsqlParameter(name, PostgresType(type)) { Value = value ?? DBNull.Value };
            pg.Parameters.Add(parameter);
            return;
        }

        throw new NotSupportedException($"no parameter binding for a {cmd.GetType().Name}");
    }

    /// <summary>The Npgsql type for a CamusDB column type. Arrays are never bound by the shapes.</summary>
    public static NpgsqlDbType PostgresType(ColumnType type) => type switch
    {
        ColumnType.Id => NpgsqlDbType.Text,
        ColumnType.Integer64 => NpgsqlDbType.Bigint,
        ColumnType.String => NpgsqlDbType.Text,
        ColumnType.Bool => NpgsqlDbType.Boolean,
        ColumnType.Float64 => NpgsqlDbType.Double,
        ColumnType.Float32 => NpgsqlDbType.Real,
        ColumnType.Bytes => NpgsqlDbType.Bytea,
        ColumnType.Date => NpgsqlDbType.Date,
        ColumnType.DateTime => NpgsqlDbType.TimestampTz,
        ColumnType.Uuid => NpgsqlDbType.Uuid,
        ColumnType.Numeric => NpgsqlDbType.Numeric,
        ColumnType.Jsonb => NpgsqlDbType.Jsonb,
        _ => throw new NotSupportedException($"no PostgreSQL type for the CamusDB column type {type}"),
    };

    /// <summary>
    /// Runs one DDL statement written in CamusDB's dialect. CamusDB serves DDL on its own endpoint
    /// (<see cref="CamusCommand.ExecuteDDLAsync(CancellationToken)"/>); PostgreSQL runs the rewritten
    /// statement as an ordinary one.
    /// </summary>
    public static async Task ExecuteDdlAsync(this DbConnection conn, string camusDdl, CancellationToken ct)
    {
        if (conn is CamusConnection camus)
        {
            using CamusCommand ddl = camus.CreateCamusCommand(camusDdl);
            await ddl.ExecuteDDLAsync(ct).ConfigureAwait(false);
            return;
        }

        using DbCommand cmd = conn.CreateCommand();
        cmd.CommandText = ToPostgresDdl(camusDdl);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Rewrites the column types of a CamusDB DDL statement for PostgreSQL: <c>INT64</c> becomes
    /// <c>BIGINT</c>, <c>STRING</c> becomes <c>TEXT</c>, and <c>OID</c> becomes <c>TEXT</c>.
    ///
    /// <para>CamusDB's <c>OID</c> is a 24-hex-character object id. PostgreSQL's <c>OID</c> is an
    /// unrelated 32-bit integer, so keeping the name would create the wrong column. Text holds the same
    /// 24 characters, and they sort the same way. <c>NUMERIC</c> and <c>DATE</c> are the same type on both.
    /// Only whole words are replaced; no table or column of the shapes has one of these names.</para>
    /// </summary>
    public static string ToPostgresDdl(string camusDdl) => DdlTypeWord().Replace(camusDdl, m => m.Value.ToUpperInvariant() switch
    {
        "INT64" => "BIGINT",
        _ => "TEXT",
    });

    [GeneratedRegex(@"\b(INT64|STRING|OID)\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex DdlTypeWord();

    /// <summary>
    /// Reads an integer cell that is an aggregate on one backend and a column on the other. On CamusDB
    /// it is <see cref="DbDataReader.GetInt64"/>. On PostgreSQL <c>SUM</c> of a <c>BIGINT</c> column is
    /// <c>NUMERIC</c>, so the cell is read as whatever the driver returns and converted; a fraction
    /// or a value outside the <see cref="long"/> range throws instead of being rounded, because the
    /// callers compare these sums for equality.
    /// </summary>
    public static long GetInt64Exact(this DbDataReader reader, int ordinal)
    {
        if (reader is CamusDataReader)
            return reader.GetInt64(ordinal);

        return reader.GetValue(ordinal) switch
        {
            long l => l,
            int i => i,
            short s => s,
            decimal d when decimal.Truncate(d) == d => decimal.ToInt64(d),
            System.Numerics.BigInteger b => (long)b,
            object other => throw new InvalidCastException(
                $"expected an integer in column {ordinal}, got {other} ({other.GetType().Name})"),
        };
    }

    /// <summary>The statement that collects statistics for one table: <c>ANALYZE TABLE t</c> on CamusDB,
    /// <c>ANALYZE t</c> on PostgreSQL.</summary>
    public static string AnalyzeStatement(this DbConnection conn, string table)
        => conn is CamusConnection ? $"ANALYZE TABLE {table}" : $"ANALYZE {table}";
}
