/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using Npgsql;

namespace CamusDB.Workload.Operations;

/// <summary>
/// Maps a thrown exception to a bounded <see cref="OperationStatus"/> plus a stable error code. The
/// conflict codes (lock conflict, must-retry, lifetime-exceeded) are the ones that, in the
/// non-conflicting baseline, invalidate a run; transport faults surface as <c>Transient</c> and are
/// reported separately because retry time still counts toward user-visible latency but does not mean
/// the workload contended for data.
///
/// <para>The postgres backend's errors map onto the same classes, so both backends' runs are counted
/// alike. A server error carries a SQLSTATE and is reported as <c>PG</c> plus that code
/// (<c>PG40001</c>): <c>40001</c> and <c>40P01</c> are retryable conflicts, as CamusDB's must-retry
/// is; connection, shutdown and cancellation states are transient; and <c>40003</c>, CockroachDB's
/// "result is ambiguous", is the outcome-unknown answer that makes a submitted commit indeterminate.
/// An <see cref="NpgsqlException"/> that is not a <see cref="PostgresException"/> never reached a
/// server verdict (an I/O error, a timeout, a refused connection).</para>
/// </summary>
public static class ErrorClassifier
{
    // Retryable serializable/optimistic conflict codes surfaced by the server.
    private const string LockConflict = "CADB0502";
    private const string MustRetry = "CADB0504";
    private const string LifetimeExceeded = "CADB0505";
    private const string DuplicateKey = "CADB0300";

    /// <summary>
    /// Classifies a write-path failure with knowledge of whether the commit request had already been
    /// submitted. A <see cref="CamusException"/> that carries a server error code is a server verdict —
    /// the server answered, so the transaction definitely aborted (conflict/domain error) even when the
    /// answer arrived during the commit round trip. Any other failure after commit submission
    /// (cancellation, transport drop, timeout, unexpected client fault) means no verdict was received:
    /// the commit may have durably applied before the failure, so the outcome is
    /// <see cref="OperationStatus.Indeterminate"/> rather than a definite abort. Failures before commit
    /// submission keep their ordinary classification — no commit was requested, so nothing can have
    /// landed.
    ///
    /// <para>The gRPC client does not always turn a transport failure into a plain transport exception:
    /// a deadline that expires, or a node that goes away, during the commit round trip can surface as a
    /// <see cref="CamusException"/> whose <see cref="CamusException.Code"/> is empty. That is not a
    /// verdict — nothing answered — so it must widen the ambiguity, not close it. Reading it as a
    /// definite abort tells the per-row attribution that the transfer applied nothing, and a commit that
    /// did land then looks exactly like a leaked write; the check would report the harness's own
    /// misreading as an engine defect.</para>
    /// </summary>
    public static (OperationStatus Status, string Code) Classify(Exception ex, bool commitSubmitted)
    {
        (OperationStatus status, string code) = Classify(ex);
        if (!commitSubmitted)
            return (status, code);
        // A PostgreSQL error is the server's answer, except for the states that say the outcome is
        // unknown or that the connection went away under the commit.
        if (ex is PostgresException pg)
            return PostgresCarriesNoVerdict(pg.SqlState) ? (OperationStatus.Indeterminate, code) : (status, code);
        // The driver could not connect to the endpoint at all, so the commit request was never sent:
        // a definite non-commit even mid-finalize, and the one transport failure that is never
        // indeterminate. The client raises it only for connect-level failures (refused, no route,
        // connect timeout), never for a call that was sent and then lost.
        if (ex is CamusException unreachable && unreachable.Code == CamusClientErrorCodes.EndpointUnreachable)
            return (status, code);
        if (ex is not CamusException camus || CarriesNoVerdict(camus))
            return (OperationStatus.Indeterminate, code);
        return (status, code);
    }

    // Server codes that, on a submitted commit, report that the outcome is UNAVAILABLE rather than a
    // decision. CADB0501 (TransactionAlreadyCompleted) is raised when the coordinator session is gone and
    // the durable outcome could not be read back; CADB0509 (TransactionFinalizeUnresolved) is the
    // commit-outcome-not-yet-known signal by construction. A transaction reported under either can have
    // committed durably — treating it as a definite non-commit tells the per-row attribution the transfer
    // applied nothing, and a commit that did land then reads as a leaked write. All must widen the
    // ambiguity, not close it.
    private const string TransactionAlreadyCompleted = "CADB0501";
    private const string FinalizeUnresolved = "CADB0509";

    // CADB0000 is not a verdict either: the server stamps it on any UNEXPECTED exception that escaped
    // to the RPC boundary, and the gRPC client fabricates the same code for a trailer-less transport
    // failure (a node that died mid-call). Neither shape says anything about the transaction's outcome.
    // In the split-nemesis fault soak, transfers whose commit had durably applied were answered CADB0000
    // when the coordinator's node was SIGKILLed, and counting the code as a definite abort reported the
    // engine's committed writes as leaks.
    private const string InternalUnmapped = "CADB0000";

    /// <summary>
    /// True when a message names a connection that was cut under a call in flight: the response
    /// stream ended before its answer, the socket was reset, the request was aborted, or the call
    /// could not be started on a connection that was going away. The list mirrors
    /// <c>CamusEndpointHealth.IndicatesEndpointDown</c> in the client. Such a call was sent and may
    /// have run, so on the write path it carries no verdict, and for an idempotent request it is worth
    /// another attempt.
    ///
    /// <para>The nightly append-placement run of 2026-10-12 lost its setup to one of these: the node
    /// that held a <c>CREATE TABLE</c> was killed mid-call, the client reported "Error starting gRPC
    /// call ... The response ended prematurely (ResponseEnded)" under CADB0000, no shape list matched
    /// it, and the workload gave up after one attempt of a forty-attempt budget.</para>
    /// </summary>
    private static bool IsConnectionCut(string message)
        => message.Contains("response ended prematurely", StringComparison.OrdinalIgnoreCase)
            || message.Contains("ResponseEnded", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Error starting gRPC call", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Error reading next message", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Error writing", StringComparison.OrdinalIgnoreCase)
            || message.Contains("request was aborted", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Connection reset", StringComparison.OrdinalIgnoreCase)
            || message.Contains("connection was closed", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Every message shape that says the transport, not the server, failed: the connect-level shapes,
    /// the deadline shapes, and the mid-flight cuts of <see cref="IsConnectionCut"/>. Shared by the two
    /// idempotent-retry predicates, which read the shape whatever code rode along with it.
    /// </summary>
    private static bool LooksLikeTransportFailure(string message)
        => message.Contains("subchannel", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Error connecting", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Connection refused", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Unavailable", StringComparison.OrdinalIgnoreCase)
            || message.Contains("deadline", StringComparison.OrdinalIgnoreCase)
            || IsConnectionCut(message);

    /// <summary>
    /// True when a <see cref="CamusException"/> reports that the commit outcome is unavailable rather than a
    /// server decision. Three shapes qualify: a transport failure that came back with no error code and a
    /// message naming a gRPC transport condition (deadline / unavailable / cancelled); an explicit
    /// "outcome unavailable / unresolved" server code (CADB0501 / CADB0509), whose own contract is that the
    /// commit may already have committed; and the generic internal code (CADB0000), which marks an
    /// unexpected exception or a fabricated transport verdict, never a transaction decision. A plain empty
    /// code alone is not enough for the transport case — real server errors whose code the wire dropped did
    /// carry a verdict — which is why the codeless branch also requires the transport-condition message.
    /// </summary>
    private static bool CarriesNoVerdict(CamusException camus)
    {
        if (camus.Code is TransactionAlreadyCompleted or FinalizeUnresolved or InternalUnmapped)
            return true;

        if (!string.IsNullOrEmpty(camus.Code))
            return false;

        string message = camus.Message;
        return message.Contains("DeadlineExceeded", StringComparison.OrdinalIgnoreCase)
            || message.Contains("deadline", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Unavailable", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Cancelled", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Canceled", StringComparison.OrdinalIgnoreCase)
            || IsConnectionCut(message);
    }

    /// <summary>
    /// A client exception that reports a transport failure rather than a server verdict: the
    /// connection could not be established or was torn down.
    ///
    /// <para>Only consulted when the exception carries <b>no server error code</b>, the same guard
    /// <see cref="CarriesNoVerdict"/> uses. A coded exception is the server's answer and is never
    /// reinterpreted from its message text.</para>
    ///
    /// <para>This matters beyond bookkeeping. A transport failure is retryable and a domain error is
    /// not, so misclassifying one ended a post-run reconciliation after six seconds of a
    /// ten-minute budget — reporting "could not verify" for a cluster that was merely restarting a
    /// killed node. It also inflates the domain-error count under a fault, burying real domain errors
    /// among tens of thousands of connection failures.</para>
    /// </summary>
    private static bool IsTransportFailure(CamusException camus)
    {
        if (!string.IsNullOrEmpty(camus.Code))
            return false;

        string message = camus.Message;
        return message.Contains("subchannel", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Error connecting", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Connection refused", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Unavailable", StringComparison.OrdinalIgnoreCase)
            || message.Contains("DeadlineExceeded", StringComparison.OrdinalIgnoreCase)
            || IsConnectionCut(message);
    }

    /// <summary>
    /// Whether an <b>idempotent read</b> should be retried after this exception.
    ///
    /// <para>Deliberately more permissive than <see cref="Classify"/>, and used only by post-run
    /// reconciliation. Reconciliation issues <c>SUM</c>, <c>COUNT</c> and a row scan; re-running one
    /// cannot change the database, so the caution that governs the write path does not apply. The
    /// measured run keeps <see cref="Classify"/> untouched.</para>
    ///
    /// <para>The case that forced this: a query against a node still restarting from an injected kill
    /// fails as <c>Error connecting to subchannel</c> carrying code <c>CADB0000</c>. That code is a
    /// domain error for a write and must stay one — the server stamps it on genuine unexpected
    /// exceptions too — but for a read it is worth another attempt. Classifying it by message alone
    /// inside <see cref="Classify"/> was tried and rejected: it would reinterpret a coded server
    /// verdict from its text, and it would disturb the ambiguity band that the loss detection depends
    /// on.</para>
    ///
    /// <para>The retry budget remains the bound. A permanently broken cluster still costs the full
    /// budget and still reports "could not verify" — honest, where abandoning after zero seconds and
    /// reporting the same thing was not.</para>
    /// </summary>
    public static bool IsRetryableForIdempotentRead(Exception ex)
    {
        if (Classify(ex).Status is OperationStatus.Conflict or OperationStatus.Transient)
            return true;

        // Transport shape, whatever code rode along with it.
        return LooksLikeTransportFailure(ex.Message);
    }

    /// <summary>
    /// Whether an <b>idempotent setup statement</b> should be retried after this exception. Setup DDL
    /// is idempotent by construction: <c>Dataset.EnsureDdlAsync</c> reads "already exists" as success,
    /// so a <c>CREATE</c> that ran before its answer was lost costs nothing to send again, and the
    /// client pool has by then marked the dead endpoint, so the retry goes elsewhere. Same
    /// permissiveness as <see cref="IsRetryableForIdempotentRead"/>, for the same reason, and never
    /// consulted on the measured path.
    /// </summary>
    public static bool IsRetryableForIdempotentSetup(Exception ex)
        => IsRetryableForIdempotentRead(ex);

    /// <summary>
    /// One clause naming why an idempotent read failed, for the reconciliation give-up message. The
    /// three shapes a reader has to tell apart: the client's per-request deadline expired (the
    /// aggregate is slower than the deadline — a live cluster, a slow scan), the endpoint could not be
    /// reached (a node that is down or restarting), or the server answered with a verdict (its code
    /// leads). <paramref name="lastAttempt"/> is how long the failing attempt ran, which for a deadline
    /// is the deadline itself.
    /// </summary>
    public static string DescribeReadFailure(Exception ex, TimeSpan lastAttempt)
    {
        string detail = $"{ex.GetType().Name}: {ex.Message}";

        if (ex is PostgresException pg)
        {
            if (pg.SqlState == PostgresErrorCodes.QueryCanceled)
                return $"the request exceeded the per-statement deadline after {lastAttempt.TotalSeconds:F1}s " +
                       "(the aggregate is slower than the deadline; the cluster answered other requests) — " + detail;
            return $"the server answered {pg.SqlState} — {pg.MessageText}";
        }

        if (ex is NpgsqlException npgsql)
        {
            if (npgsql.InnerException is TimeoutException)
                return $"the request exceeded the per-statement deadline after {lastAttempt.TotalSeconds:F1}s " +
                       "(the aggregate is slower than the deadline; the cluster answered other requests) — " + detail;
            return $"the endpoint could not be reached (connection refused / no route / transport dropped) — {detail}";
        }

        if (ex is CamusException camus)
        {
            if (!string.IsNullOrEmpty(camus.Code) && camus.Code != InternalUnmapped && camus.Code != CamusClientErrorCodes.EndpointUnreachable)
                return $"the server answered {camus.Code} — {camus.Message}";
            if (camus.Message.Contains("deadline", StringComparison.OrdinalIgnoreCase))
                return $"the request exceeded the client's per-request deadline after {lastAttempt.TotalSeconds:F1}s " +
                       "(the aggregate is slower than the deadline; the cluster answered other requests) — " + detail;
            if (IsTransportFailure(camus) || camus.Code == InternalUnmapped || camus.Code == CamusClientErrorCodes.EndpointUnreachable)
                return $"the endpoint could not be reached (connection refused / no route / transport dropped) — {detail}";
            return detail;
        }

        if (ex is OperationCanceledException or TimeoutException)
            return $"the request exceeded the client's per-request deadline after {lastAttempt.TotalSeconds:F1}s " +
                   "(the aggregate is slower than the deadline; the cluster answered other requests) — " + detail;

        if (ex is IOException or System.Net.Sockets.SocketException)
            return $"the endpoint could not be reached (connection refused / no route / transport dropped) — {detail}";

        return detail;
    }

    /// <summary>A bounded, single-line rendering of an exception for the error artifact's samples:
    /// the type and the first 200 characters of its message. Never used for classification.</summary>
    public static string MessageOf(Exception ex)
    {
        string text = (ex.Message ?? "").Replace('\n', ' ').Replace('\r', ' ');
        if (text.Length > 200)
            text = text[..200] + "…";
        return ex is CamusException or PostgresException ? text : $"{ex.GetType().Name}: {text}";
    }

    /// <summary>
    /// True when an exception is CamusDB's duplicate-unique-key error (CADB0300), or PostgreSQL's
    /// unique violation (23505). The gRPC client does not always carry the server code across the
    /// wire, so the message is checked when the code is absent. What a duplicate means is the
    /// operation's call: a seed batch reads it as "already in", the token and append shapes as a race
    /// that a fresh attempt resolves.
    /// </summary>
    public static bool IsDuplicateKey(Exception ex) =>
        ex is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation }
        || (ex is CamusException camus
            && (camus.Code == DuplicateKey || camus.Message.Contains("Duplicate entry", StringComparison.OrdinalIgnoreCase)));

    /// <summary>True when an exception says a table does not exist: CamusDB's CADB0011 or PostgreSQL's 42P01.</summary>
    public static bool IsMissingTable(Exception ex)
    {
        if (ex is PostgresException pg)
            return pg.SqlState == PostgresErrorCodes.UndefinedTable;
        if (ex is not CamusException camus)
            return false;
        if (camus.Code == "CADB0011")
            return true;
        return camus.Message.Contains("doesn't exist", StringComparison.OrdinalIgnoreCase)
            && camus.Message.Contains("Table", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// True when a DDL failed because the object already exists. On CamusDB a table reports CADB0013 and
    /// a database CADB0012; a duplicate index arrives as CADB0400 with an "already exists" message, so
    /// the message is checked too — the gRPC client does not always carry the code. On PostgreSQL a
    /// table or index reports 42P07, a database 42P04 and another object 42710.
    /// </summary>
    public static bool IsAlreadyExists(Exception ex)
    {
        if (ex is PostgresException pg)
            return pg.SqlState is PostgresErrorCodes.DuplicateTable or PostgresErrorCodes.DuplicateDatabase
                or PostgresErrorCodes.DuplicateObject;
        if (ex is not CamusException camus)
            return false;
        if (camus.Code is "CADB0012" or "CADB0013")
            return true;
        return camus.Message.Contains("already exists", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>A retryable PostgreSQL conflict: a serialization failure, a deadlock, or a lock wait that timed out.</summary>
    private static bool IsPostgresConflict(string sqlState)
        => sqlState is PostgresErrorCodes.SerializationFailure or PostgresErrorCodes.DeadlockDetected
            or PostgresErrorCodes.LockNotAvailable;

    /// <summary>
    /// A PostgreSQL state that reports trouble reaching an answer rather than an answer: an unknown
    /// statement outcome (40003), a connection exception (class 08), a server shutting down or starting
    /// (57P01–57P03), a statement canceled by its deadline (57014), or no connection slot (53300).
    /// </summary>
    private static bool IsPostgresTransient(string sqlState)
        => sqlState == PostgresErrorCodes.StatementCompletionUnknown
            || sqlState.StartsWith("08", StringComparison.Ordinal)
            || sqlState.StartsWith("57P0", StringComparison.Ordinal)
            || sqlState == PostgresErrorCodes.QueryCanceled
            || sqlState == PostgresErrorCodes.TooManyConnections;

    /// <summary>
    /// True when a PostgreSQL error raised by a submitted commit leaves the outcome unknown: every
    /// transient state does, because each one can arrive after the commit applied. A conflict or a
    /// domain error from <c>COMMIT</c> is a definite abort.
    /// </summary>
    private static bool PostgresCarriesNoVerdict(string sqlState)
        => sqlState != PostgresErrorCodes.TooManyConnections && IsPostgresTransient(sqlState);

    public static (OperationStatus Status, string Code) Classify(Exception ex)
    {
        if (ex is PostgresException pg)
        {
            string pgCode = "PG" + pg.SqlState;
            if (IsPostgresConflict(pg.SqlState))
                return (OperationStatus.Conflict, pgCode);
            if (IsPostgresTransient(pg.SqlState))
                return (OperationStatus.Transient, pgCode);
            return (OperationStatus.DomainError, pgCode);
        }

        if (ex is NpgsqlException npgsql)
        {
            // No server verdict. A full pool and a statement past its deadline both surface with a
            // timeout inside; the pool is named apart because it means the client, not the server,
            // was the limit.
            if (npgsql.Message.Contains("connection pool has been exhausted", StringComparison.OrdinalIgnoreCase))
                return (OperationStatus.Transient, "PG_POOL_EXHAUSTED");
            return (OperationStatus.Transient, npgsql.InnerException is TimeoutException ? "PG_TIMEOUT" : "PG_TRANSPORT");
        }

        if (ex is CamusException camus)
        {
            string code = string.IsNullOrEmpty(camus.Code) ? "CADB_UNKNOWN" : camus.Code;
            if (code is LockConflict or MustRetry or LifetimeExceeded || SerializableRetryHelper.IsRetryable(camus))
                return (OperationStatus.Conflict, code);
            if (code == CamusClientErrorCodes.EndpointUnreachable || IsTransportFailure(camus))
                return (OperationStatus.Transient, code);
            return (OperationStatus.DomainError, code);
        }

        if (ex is OperationCanceledException)
            return (OperationStatus.Transient, "CANCELED");

        if (ex is IOException or TimeoutException or System.Net.Sockets.SocketException)
            return (OperationStatus.Transient, ex.GetType().Name);

        return (OperationStatus.InternalError, ex.GetType().Name);
    }
}
