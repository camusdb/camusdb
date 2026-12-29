
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using CamusDB.App.Models;
using CamusDB.App.Services;
using Kahuna.Shared.KeyValue;

namespace CamusDB.App.Controllers;

public abstract class CommandsController : ControllerBase
{
    protected readonly CommandExecutor executor;

    protected readonly HttpTransactionCoordinator transactions;

    protected readonly ILogger<ICamusDB> logger;

    protected readonly JsonSerializerOptions jsonOptions;

    /// <summary>Configuration for the engine this controller serves; injected, never ambient.</summary>
    protected readonly CamusDBOptions options;

    public CommandsController(CommandExecutor executor, HttpTransactionCoordinator transactions, ILogger<ICamusDB> logger, CamusDBOptions options)
    {
        this.executor = executor;
        this.transactions = transactions;
        this.logger = logger;
        this.options = options;

        this.jsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            TypeInfoResolver = RequestJsonTypes.Resolver,

            // A float parameter or typed-row value can be ±infinity or NaN, legal float64 values that
            // JSON has no number for: a request sends them as "Infinity", "-Infinity" or "NaN", and a
            // response writes them the same way. Finite numbers do not change.
            NumberHandling = System.Text.Json.Serialization.JsonNumberHandling.AllowNamedFloatingPointLiterals,
        };
    }

    /// <summary>
    /// Refuses a credential-bearing request over a plaintext connection when authentication is enabled
    /// and <see cref="CamusDBOptions.RequireTlsWhenAuthEnabled"/> is set, so a bearer token or password
    /// is never accepted in the clear. A loopback peer is exempted for single-host development. A no-op
    /// when auth or the TLS requirement is off.
    /// </summary>
    protected void EnsureSecureTransport()
    {
        if (!options.AuthenticationEnabled || !options.RequireTlsWhenAuthEnabled)
            return;

        if (Request.IsHttps)
            return;

        System.Net.IPAddress? remote = HttpContext.Connection.RemoteIpAddress;
        if (remote is not null && System.Net.IPAddress.IsLoopback(remote))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InsecureTransport,
            "Authentication is enabled and requires a TLS (HTTPS) connection");
    }

    /// <summary>
    /// Logs a failed command at a level that matches who caused it — see
    /// <see cref="CommandFailureLog"/> for the classification and why client mistakes must not land
    /// in the operator's error stream.
    /// </summary>
    protected void LogCommandFailure(CamusDBException e) => CommandFailureLog.LogFailure(logger, e);

    /// <summary>
    /// The house code every controller reports for a failure the engine did not classify.
    /// </summary>
    protected const string UnclassifiedErrorCode = "CA0000";

    /// <summary>
    /// The client error for a request body that does not parse as the request JSON, so the client gets
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> and the place in the body, and not an internal
    /// error. One case is an escaped half of a surrogate pair in a string, which the JSON reader
    /// refuses. The message is built from the position only: the text of the exception can name an
    /// engine type, and a converter can put a value in it.
    /// </summary>
    protected static CamusDBException InvalidRequestBody(JsonException e)
    {
        string path = string.IsNullOrEmpty(e.Path) ? "" : $" at {e.Path}";
        string place = e.LineNumber is { } line && e.BytePositionInLine is { } position
            ? $" (line {line + 1}, byte {position + 1})"
            : "";

        return new CamusDBException(CamusDBErrorCodes.InvalidInput, $"The request body is not valid JSON{path}{place}.");
    }

    /// <summary>
    /// Parses a request body that the controller already read. Every controller parses its body through
    /// this method or <see cref="ReadBodyAsync{T}"/>, so a malformed body gets
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> and HTTP 400 on every endpoint, and one warning in
    /// the log. A raw <see cref="JsonException"/> reaches the generic catch of the controller, which
    /// answers HTTP 500 and logs a stack trace at error level. The <see cref="JsonException"/> of a
    /// request converter becomes the same client error.
    /// </summary>
    protected T? ParseBody<T>(string body)
    {
        try
        {
            return JsonSerializer.Deserialize<T>(body, jsonOptions);
        }
        catch (JsonException e)
        {
            throw InvalidRequestBody(e);
        }
    }

    /// <summary>
    /// Reads and parses the request body stream, with the same client error as
    /// <see cref="ParseBody{T}"/>. An empty body is a <see cref="JsonException"/>, so it gets that error
    /// too. A controller that accepts an empty body reads the text first and calls
    /// <see cref="ParseBody{T}"/> only when the text is not blank.
    /// </summary>
    protected async ValueTask<T?> ReadBodyAsync<T>(CancellationToken cancellationToken)
    {
        try
        {
            return await JsonSerializer.DeserializeAsync<T>(Request.Body, jsonOptions, cancellationToken).ConfigureAwait(false);
        }
        catch (JsonException e)
        {
            throw InvalidRequestBody(e);
        }
    }

    /// <summary>
    /// Logs an unclassified exception in full and returns the message to send the client instead.
    ///
    /// <para><b>Why the real message must not travel.</b> An exception that reached a controller's
    /// generic catch was not shaped for a caller: its text routinely carries file paths, KV key names,
    /// or internal state. A <see cref="CamusDBException"/> is different — those messages are the domain
    /// error surface that clients branch on — so this is only for the unclassified case, and callers
    /// must keep passing a domain error's own message through.</para>
    ///
    /// <para>The returned text carries the request's trace identifier, which is also on the logged
    /// line. That is what keeps the answer useful: the caller reports an opaque id, and the operator
    /// greps for it and finds the stack trace. Reusing <c>TraceIdentifier</c> rather than minting a
    /// second identifier means the id also matches the one the error page shows.</para>
    /// </summary>
    protected string LogUnclassifiedFailure(Exception e)
    {
        string requestId = HttpContext.TraceIdentifier;

        logger.LogError(
            "Unhandled failure on {Path} [{RequestId}]: {Name}: {Message}\n{StackTrace}",
            Request.Path.Value, requestId, e.GetType().Name, e.Message, e.StackTrace);

        return $"An internal error occurred. Reference: {requestId}";
    }

    /// <summary>
    /// True when the client of this request is gone. An <see cref="OperationCanceledException"/> is then
    /// the cancel that its disconnect caused, and not a failure of the node.
    /// </summary>
    protected bool ClientClosedRequest => HttpContext.RequestAborted.IsCancellationRequested;

    /// <summary>
    /// Records that the request ended because its client closed it, and returns the message of the
    /// response. The level is debug: a disconnect is ordinary traffic, and at error level one client that
    /// times out often would fill the operator's log. The response itself has no reader; its status 499 is
    /// for the access log.
    /// </summary>
    protected string LogClientClosedRequest()
    {
        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebug("The client closed the request on {Path} [{RequestId}]", Request.Path.Value, HttpContext.TraceIdentifier);

        return "The client closed the request";
    }

    /// <summary>
    /// Resolves the authenticated principal for the current request from the <c>Authorization: Bearer</c>
    /// header. Returns <c>null</c> when <see cref="CamusDBOptions.AuthenticationEnabled"/> is off (no auth
    /// in force). When on, a missing/invalid/expired token throws
    /// <see cref="CamusDBErrorCodes.AuthenticationFailed"/> (HTTP 401) — the engine gate then never sees
    /// a null principal while auth is enabled.
    /// </summary>
    protected async Task<Principal?> ResolveRequestPrincipalAsync()
    {
        if (!options.AuthenticationEnabled)
            return null;

        // The transport-wide AuthenticationMiddleware already authenticated the request and stashed the
        // principal — reuse it rather than resolving the token a second time.
        if (HttpContext.Items.TryGetValue("camus.principal", out object? stashed) && stashed is Principal cached)
            return cached;

        EnsureSecureTransport();

        string authorization = Request.Headers.Authorization.ToString();
        string? bearer = authorization.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase)
            ? authorization["Bearer ".Length..].Trim()
            : null;

        return await executor.ResolvePrincipalAsync(bearer).ConfigureAwait(false);
    }

    /// <summary>
    /// Resumes the explicit transaction the request names, or begins the transaction of an autocommit
    /// statement. <c>NewTransaction</c> is true when the caller must finalize the transaction itself.
    ///
    /// <para>The caller disposes <c>Statement</c> when the statement ends, its rows included. On a
    /// resumed transaction it keeps the idle reaper away while the statement runs. On a transaction
    /// begun here it is the default value, because the request owns that transaction.</para>
    /// </summary>
    protected async Task<(bool NewTransaction, KvTransaction Tx, RunningStatement Statement)> BeginOrResumeAsync(
        string? databaseName,
        long txnIdPT,
        uint txnIdCounter,
        bool readOnly = false,
        CamusIsolationLevel? isolationLevel = null,
        CamusTransactionMode? transactionMode = null,
        KeyValueTransactionLocking? locking = null,
        TransactionPriority? priority = null,
        CancellationToken cancellationToken = default)
    {
        if (txnIdPT > 0)
        {
            RunningStatement statement = transactions.EnterStatement(txnIdPT, txnIdCounter);
            return (false, statement.Transaction, statement);
        }

        if (string.IsNullOrEmpty(databaseName))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "DatabaseName is required to start a transaction");

        // A read-only query gets the zero-identity snapshot: no LocateAndStartTransaction /
        // LocateAndCommitTransaction round trips to Kahuna, and nothing to finalize, so it is not
        // reported as a new transaction.
        if (readOnly)
            return (false, await transactions.BeginReadOnlyAsync(databaseName).ConfigureAwait(false), default);

        KvTransaction tx = await transactions.StartAsync(
            databaseName, isolationLevel, transactionMode, locking, priority: priority,
            cancellationToken: cancellationToken).ConfigureAwait(false);
        return (true, tx, default);
    }

    /// <summary>
    /// Parses the optional <c>IsolationLevel</c>, <c>TransactionMode</c>, <c>Locking</c> and
    /// <c>Priority</c> string fields from a request into their typed enum equivalents. A null or
    /// absent field resolves to <c>null</c> so the server default applies
    /// (<see cref="CamusDBOptions.DefaultIsolationLevel"/>, <see cref="CamusTransactionMode.ReadWrite"/>,
    /// <see cref="CamusDBOptions.DefaultTransactionLocking"/>,
    /// <see cref="CamusDBOptions.DefaultTransactionPriority"/>).
    /// A present-but-unrecognised value for any field throws <see cref="CamusDBException"/> with
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> — the fields validate identically, and
    /// consistently with the dedicated <c>/start-transaction</c> endpoint, rather than silently
    /// falling back to the default on a typo.
    ///
    /// <para>Note this rejects an unknown <c>priority</c> where the Kahuna server would normalize an
    /// unknown one to <c>Normal</c>. The server normalizes because it receives raw ordinals from
    /// peers of unknown version; here the value is a name supplied by our own client, so an
    /// unrecognised one is a typo the caller wants reported.</para>
    /// </summary>
    protected static (CamusIsolationLevel? level, CamusTransactionMode? mode, KeyValueTransactionLocking? locking, TransactionPriority? priority) ParseRequestLevelMode(
        ExecuteSQLRequest request)
    {
        CamusIsolationLevel? level = ParseEnumField<CamusIsolationLevel>(request.IsolationLevel, "isolation level");
        CamusTransactionMode? mode = ParseEnumField<CamusTransactionMode>(request.TransactionMode, "transaction mode");
        KeyValueTransactionLocking? locking = ParseEnumField<KeyValueTransactionLocking>(request.Locking, "locking mode");
        TransactionPriority? priority = ParseEnumField<TransactionPriority>(request.Priority, "priority");

        return (level, mode, locking, priority);
    }

    /// <summary>
    /// Parses an optional request enum string field: <c>null</c>/absent yields <c>null</c> (use the
    /// server default); any present value must be a defined member of <typeparamref name="TEnum"/>
    /// (case-insensitive) or a <see cref="CamusDBErrorCodes.InvalidInput"/> is thrown. <see cref="Enum.IsDefined"/>
    /// is required because <see cref="Enum.TryParse{TEnum}(string, bool, out TEnum)"/> also accepts
    /// out-of-range numeric strings (e.g. <c>"5"</c>), which are not valid values.
    /// </summary>
    private static TEnum? ParseEnumField<TEnum>(string? value, string fieldName) where TEnum : struct, Enum
    {
        if (value is null)
            return null;

        if (!Enum.TryParse(value, ignoreCase: true, out TEnum parsed) || !Enum.IsDefined(parsed))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Unknown {fieldName}: {value}");

        return parsed;
    }
}
