
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Grpc.Core;
using CamusDB.Core;

namespace CamusDB.App.Grpc;

/// <summary>
/// Maps <see cref="CamusDBException"/> domain codes to gRPC <see cref="StatusCode"/> values and
/// surfaces the CamusDB error code + message in trailing metadata so callers can distinguish the
/// full retryable family:
///   ABORTED + CADB0502/0504/0505 → replay from a fresh BEGIN.
///   ABORTED + CADB0509           → retry the SAME commit/rollback on the SAME handle.
/// An error that says when to retry also carries the <c>camus-retry-after-ms</c> trailer.
/// No stack trace is ever sent over the wire.
/// </summary>
public static class GrpcErrorMapper
{
    private const string MetaCode    = "camus-error-code";
    private const string MetaMessage = "camus-error-message";

    /// <summary>
    /// The trailer that carries <see cref="CamusDBException.RetryAfter"/> in whole milliseconds, rounded
    /// up. Absent when the server gives no time. A client that holds a refusal for this long does not
    /// send requests that the server would refuse again.
    /// </summary>
    internal const string MetaRetryAfterMs = "camus-retry-after-ms";

    /// <summary>
    /// Converts a <see cref="CamusDBException"/> to an <see cref="RpcException"/> whose
    /// <see cref="StatusCode"/> mirrors the HTTP-status mapping and whose trailing metadata
    /// carries the domain <paramref name="code"/> and <paramref name="message"/>.
    /// </summary>
    public static RpcException ToRpcException(CamusDBException ex)
    {
        StatusCode grpcStatus = GetGrpcStatus(ex.Code);
        Metadata trailers = BuildTrailers(ex.Code, ex.Message);

        if (ex.RetryAfter is { } retryAfter && retryAfter > TimeSpan.Zero)
            trailers.Add(MetaRetryAfterMs, ((long)Math.Ceiling(retryAfter.TotalMilliseconds)).ToString(System.Globalization.CultureInfo.InvariantCulture));

        return new RpcException(new Status(grpcStatus, ex.Message), trailers);
    }

    /// <summary>
    /// Wraps an unexpected (non-<see cref="CamusDBException"/>) exception as an
    /// <see cref="StatusCode.Internal"/> RPC error without leaking a stack trace.
    /// </summary>
    public static RpcException ToRpcException(Exception ex)
    {
        Metadata trailers = BuildTrailers("CADB0000", ex.Message);
        return new RpcException(new Status(StatusCode.Internal, "Internal server error"), trailers);
    }

    // ─── Status mapping ───────────────────────────────────────────────────────

    /// <summary>
    /// Maps a CamusDB error code to the appropriate gRPC <see cref="StatusCode"/>.
    /// The retryable family (ABORTED) is intentionally broad; the <c>camus-error-code</c> trailer
    /// disambiguates replay-from-BEGIN vs retry-same-finalize for callers that need to distinguish.
    /// </summary>
    public static StatusCode GetGrpcStatus(string code) => code switch
    {
        // Client input errors → INVALID_ARGUMENT
        CamusDBErrorCodes.InvalidInput     => StatusCode.InvalidArgument,
        CamusDBErrorCodes.SqlSyntaxError   => StatusCode.InvalidArgument,
        CamusDBErrorCodes.InvalidAstStmt   => StatusCode.InvalidArgument,
        CamusDBErrorCodes.UnknownColumn    => StatusCode.InvalidArgument,
        CamusDBErrorCodes.UnknownType      => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ValueTooLong     => StatusCode.InvalidArgument,
        CamusDBErrorCodes.SchemaLimitExceeded => StatusCode.InvalidArgument,
        CamusDBErrorCodes.StatementTooDeeplyNested => StatusCode.InvalidArgument,
        CamusDBErrorCodes.InvalidJsonText => StatusCode.InvalidArgument,
        CamusDBErrorCodes.JsonNestingTooDeep => StatusCode.InvalidArgument,
        CamusDBErrorCodes.JsonbValueTooLarge => StatusCode.InvalidArgument,
        CamusDBErrorCodes.InvalidIndexExpression => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ColumnStorageNotApplicable => StatusCode.InvalidArgument,
        CamusDBErrorCodes.NotNullViolation => StatusCode.InvalidArgument,
        CamusDBErrorCodes.CheckConstraintViolation => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ComputedColumnValueInvalid => StatusCode.InvalidArgument,
        CamusDBErrorCodes.InvalidForeignKeyDefinition => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ForeignKeyCycle => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ExtensionFunctionFailed => StatusCode.InvalidArgument,
        CamusDBErrorCodes.InlineFunctionCompileFailed => StatusCode.InvalidArgument,
        CamusDBErrorCodes.InlineFunctionRefused => StatusCode.InvalidArgument,
        CamusDBErrorCodes.TriggerTypeNotFound => StatusCode.InvalidArgument,
        CamusDBErrorCodes.TriggerTypeAmbiguous => StatusCode.InvalidArgument,
        CamusDBErrorCodes.TriggerTypeInvalid => StatusCode.InvalidArgument,
        CamusDBErrorCodes.TriggerTargetInvalid => StatusCode.InvalidArgument,
        CamusDBErrorCodes.TriggerFailed => StatusCode.InvalidArgument,
        CamusDBErrorCodes.TriggerRowMappingInvalid => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ExtensionNestingTooDeep => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ExtensionStatementRefused => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ProcedureFailed => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ExtensionCaughtSqlError => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ExtensionNotAvailable => StatusCode.InvalidArgument,
        CamusDBErrorCodes.ExtensionRequirementMissing => StatusCode.InvalidArgument,
        CamusDBErrorCodes.DatabaseNameReserved => StatusCode.InvalidArgument,

        // A NUMERIC, Integer64 or float value outside the type's range, as Spanner reports it.
        CamusDBErrorCodes.NumericValueOutOfRange => StatusCode.OutOfRange,
        CamusDBErrorCodes.IntegerValueOutOfRange => StatusCode.OutOfRange,
        CamusDBErrorCodes.FloatValueOutOfRange => StatusCode.OutOfRange,
        CamusDBErrorCodes.ExtensionValueOutOfRange => StatusCode.OutOfRange,

        // Not found
        CamusDBErrorCodes.DatabaseDoesntExist => StatusCode.NotFound,
        CamusDBErrorCodes.TableDoesntExist    => StatusCode.NotFound,
        CamusDBErrorCodes.IndexDoesntExist    => StatusCode.NotFound,
        CamusDBErrorCodes.UnknownKey          => StatusCode.NotFound,
        CamusDBErrorCodes.OrphanNotFound      => StatusCode.NotFound,
        CamusDBErrorCodes.QueryNotFound       => StatusCode.NotFound,
        CamusDBErrorCodes.TriggerNotFound     => StatusCode.NotFound,
        CamusDBErrorCodes.ProcedureNotFound   => StatusCode.NotFound,
        CamusDBErrorCodes.ExtensionNotInstalled => StatusCode.NotFound,
        CamusDBErrorCodes.FunctionNotFound => StatusCode.NotFound,

        // Already exists
        CamusDBErrorCodes.DuplicateUniqueKeyValue => StatusCode.AlreadyExists,
        CamusDBErrorCodes.DuplicatePrimaryKey     => StatusCode.AlreadyExists,
        CamusDBErrorCodes.DatabaseAlreadyExists   => StatusCode.AlreadyExists,
        CamusDBErrorCodes.TableAlreadyExists      => StatusCode.AlreadyExists,
        CamusDBErrorCodes.TriggerAlreadyExists    => StatusCode.AlreadyExists,
        CamusDBErrorCodes.ExtensionAlreadyInstalled => StatusCode.AlreadyExists,
        CamusDBErrorCodes.FunctionAlreadyExists => StatusCode.AlreadyExists,
        CamusDBErrorCodes.ProcedureAlreadyExists => StatusCode.AlreadyExists,
        CamusDBErrorCodes.EditionAlreadyExists => StatusCode.AlreadyExists,


        // Failed precondition (non-retryable transaction state)
        CamusDBErrorCodes.TransactionAlreadyCompleted => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.DatabaseHasLiveDescendants  => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.AnalyzeRequiresNoPendingWrites => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.StatementNotAllowedInTransaction => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.EditionNotSelectable => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.EditionMigrationActive => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.EditionPreviousRefused => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.EditionInUse => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.SnapshotPrecedesContentsGeneration => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.SnapshotPrecedesBranchFork => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.QueryNotCancellable => StatusCode.FailedPrecondition,

        // CANCEL QUERY stopped the statement. CANCELLED is what gRPC names this, and the trailer code
        // tells it apart from a call the client itself cancelled.
        CamusDBErrorCodes.QueryCancelled => StatusCode.Cancelled,

        // The node that may own the statement did not answer; the same cancel can be tried again.
        CamusDBErrorCodes.QueryOwnerUnreachable => StatusCode.Unavailable,

        // KILL TRANSACTION ended the transaction. It is not in the retryable ABORTED family: the
        // client must decide whether to run the work again.
        CamusDBErrorCodes.TransactionKilled => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.TransactionNotFound => StatusCode.NotFound,
        CamusDBErrorCodes.TransactionOwnerUnreachable => StatusCode.Unavailable,

        // The kill is in effect, and its rollback waits for a running statement to end or is still in
        // progress. DEADLINE_EXCEEDED is gRPC's name for an operation that did not complete in time and
        // may still complete.
        CamusDBErrorCodes.TransactionKillPending => StatusCode.DeadlineExceeded,

        // The kill fenced the transaction, but its rollback failed on the server.
        CamusDBErrorCodes.TransactionKillRollbackFailed => StatusCode.Internal,

        // The trigger's extension is missing here or differs from the one it was created with; a
        // node that deploys the right file can run the same statement.
        CamusDBErrorCodes.TriggerBindingMismatch => StatusCode.Unavailable,
        CamusDBErrorCodes.ExtensionNotLoadedOnNode => StatusCode.Unavailable,

        // This node could not compile the function's source; another node can run the statement.
        CamusDBErrorCodes.InlineFunctionUnavailableOnNode => StatusCode.Unavailable,
        CamusDBErrorCodes.TriggerOwnerMissing => StatusCode.PermissionDenied,
        CamusDBErrorCodes.ProcedureOwnerMissing => StatusCode.PermissionDenied,

        // Refused because of what the data or the schema holds right now, not because of the
        // statement text: the same statement succeeds once the dependent rows or objects are gone.
        CamusDBErrorCodes.ForeignKeyViolation      => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.ForeignKeyRestrictDelete => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.ForeignKeyRestrictUpdate => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.DependentObjectsExist    => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.TransactionRollbackOnly  => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.TriggerMutationConflict  => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.ExtensionMemberConflict  => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.ExtensionHasDependents   => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.FunctionHasDependents    => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.InlineFunctionsDisabled  => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.ExtensionClusterMismatch => StatusCode.FailedPrecondition,
        CamusDBErrorCodes.NodeBuildTooOld          => StatusCode.FailedPrecondition,

        // The statement is valid, but the transaction it ran in is read-only.
        CamusDBErrorCodes.ReadOnlyTransaction      => StatusCode.FailedPrecondition,

        // The configuration that a SET CLUSTER SETTING value would produce is not valid. The check runs
        // on the result, so a rule between two settings depends on the current value of the other one.
        CamusDBErrorCodes.InvalidConfig            => StatusCode.FailedPrecondition,

        // Retryable transaction conflicts → ABORTED (trailer code disambiguates)
        CamusDBErrorCodes.TransactionConflict        => StatusCode.Aborted,
        CamusDBErrorCodes.TransactionMustRetry       => StatusCode.Aborted,
        CamusDBErrorCodes.TransactionLifetimeExceeded => StatusCode.Aborted,
        CamusDBErrorCodes.TransactionFinalizeUnresolved => StatusCode.Aborted,

        // FOR UPDATE NOWAIT met a held row. ABORTED because the transaction ended; the trailer code
        // tells the client this one is not retried for it.
        CamusDBErrorCodes.LockNotAvailable => StatusCode.Aborted,

        // Resource exhaustion (permanent for this operation)
        CamusDBErrorCodes.TransactionMutationLimitExceeded => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.ReturningResultTooLarge           => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.TriggerQueueTooLarge              => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.SpillStorageUnavailable           => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.SpillLimitExceeded                => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.TooManyAuthAttempts               => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.InsufficientDiskSpace             => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.ResultSetTooLarge                 => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.RecursiveQueryLimitExceeded       => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.TableFunctionRowLimitExceeded     => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.StatementTimeout                  => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.ViewComplexityLimitExceeded       => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.ConcurrencyLimitExceeded          => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.InlineFunctionBudgetExceeded      => StatusCode.ResourceExhausted,
        CamusDBErrorCodes.InlineDefinitionRateExceeded      => StatusCode.ResourceExhausted,

        CamusDBErrorCodes.StatementTooLarge                 => StatusCode.InvalidArgument,
        CamusDBErrorCodes.TooManyTablesInStatement          => StatusCode.InvalidArgument,

        // The node's store is damaged. Not retryable, and not an ordinary internal error: a client must
        // not read it as an empty result or as a transient failure.
        CamusDBErrorCodes.StorageCorrupted => StatusCode.DataLoss,

        // The read timestamp is older than the history the store keeps. A retry at the same timestamp
        // fails again, so this is not Aborted: only a new transaction, at a newer timestamp, can succeed.
        CamusDBErrorCodes.SnapshotTooOld => StatusCode.FailedPrecondition,

        // Authentication / authorization
        CamusDBErrorCodes.AuthenticationFailed   => StatusCode.Unauthenticated,
        CamusDBErrorCodes.InsufficientPrivilege  => StatusCode.PermissionDenied,

        _ => StatusCode.Internal,
    };

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static Metadata BuildTrailers(string code, string message)
    {
        Metadata trailers = new();
        trailers.Add(MetaCode, code);
        trailers.Add(MetaMessage, message);
        return trailers;
    }
}
