
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core;

public static class CamusDBErrorCodes
{
    public const string DatabaseDoesntExist = "CADB0010";
    public const string TableDoesntExist = "CADB0011";
    public const string DatabaseAlreadyExists = "CADB0012";
    public const string TableAlreadyExists = "CADB0013";
    public const string SystemSpaceCorrupt = "CADB0014";
    public const string TableCorrupt = "CADB0015";
    public const string IndexDoesntExist = "CADB0016";
    public const string InvalidIndexLayout = "CADB0017";
    public const string DatabaseNameReserved = "CADB0018";

    /// <summary>
    /// Standalone mode: the database directory exists with a <c>creating.lock</c> sentinel but
    /// without a <c>kv/</c> sub-directory, indicating the process crashed after
    /// <c>RegisterAsync</c> committed but before <c>DatabaseCreator.Create</c> finished.
    /// The database is recoverable — drop it and recreate it.
    /// </summary>
    public const string DatabaseCreationIncomplete = "CADB0019";

    public const string InvalidPageOffset = "CADB00297";

    public const string InvalidInternalOperation = "CADB0099";
    public const string InvalidPageChecksum = "CADB0098";
    public const string InvalidPageLength = "CADB0097";
    public const string InvalidInformationSchema = "CADB0096";

    public const string InvalidInput = "CADB0400";
    public const string UnknownType = "CADB0401";
    public const string DuplicatePrimaryKey = "CADB0402";
    public const string DuplicateColumn = "CADB0403";
    public const string UnknownColumn = "CADB0404";
    public const string UnknownKey = "CADB0405";
    public const string SqlSyntaxError = "CADB0406";
    public const string InvalidAstStmt = "CADB0407";

    /// <summary>
    /// An <c>AS OF SYSTEM TIME</c> clause could not be honored: the value is malformed (bad duration
    /// or timestamp, or a function other than <c>follower_read_timestamp()</c>), resolves to a future or
    /// pre-epoch instant, or the statement is not an autocommit
    /// read-only SELECT (time-travel is rejected inside an explicit or promoted transaction, which
    /// already holds a live Kahuna session pinned to its own read snapshot). A permanent caller
    /// mistake — maps to HTTP 400.
    /// </summary>
    public const string InvalidAsOfSystemTime = "CADB0409";

    /// <summary>
    /// A schema operation would exceed a configured limit (identifier length, columns per table,
    /// indexes per table, or tables per database). The limit and offending value are named in the
    /// exception message. <c>&lt;= 0</c> values in <see cref="CamusDBConfig"/> disable the
    /// corresponding check.
    /// </summary>
    public const string SchemaLimitExceeded = "CADB0408";

    /// <summary>
    /// A Bytes value was used where a packed float32 vector was required, but its byte count is not a
    /// whole number of 4-byte elements. Raised instead of flooring the dimension, because a floored
    /// value would satisfy a constraint written for the shorter width and let a corrupt payload
    /// through. A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string MalformedVector = "CADB0410";

    /// <summary>
    /// Two vector operands of a distance function have different dimensions. The message names both.
    /// Comparing them by truncating to the shorter one would return a plausible ranking from
    /// mismatched data, so the operation is refused. A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string VectorDimensionMismatch = "CADB0411";

    /// <summary>
    /// A vector element is not a usable number: NaN or an infinity anywhere in the payload, or a
    /// zero magnitude where the metric divides by it (cosine). Reported rather than returned as NaN,
    /// because a NaN escapes into the sort and orders rows arbitrarily without any error surfacing.
    /// A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string InvalidVectorValue = "CADB0412";

    /// <summary>
    /// A statement nests deeper than the engine can evaluate safely: an expression, a list or a
    /// subquery chain whose parse tree exceeds the limit that <c>StatementDepthGuard</c> enforces.
    /// Refused when the statement is parsed, before any walker recurses over it, because a stack
    /// overflow cannot be caught and would end the server process instead of failing the one
    /// statement. Long OR and AND chains, IN lists and ARRAY literals do not count against the limit
    /// at their full length — the parser rebalances them. A permanent caller mistake: rewrite the
    /// statement with less nesting. Maps to HTTP 400.
    /// </summary>
    public const string StatementTooDeeplyNested = "CADB0413";

    /// <summary>
    /// A column storage strategy (<c>STORAGE PLAIN | MAIN | EXTERNAL | EXTENDED</c>) was given for a
    /// column whose type has no variable-length payload. Only <c>string</c>, <c>bytes</c>, <c>jsonb</c>
    /// and array columns can be compressed or moved out of the row, so a strategy on any other type would be a
    /// setting with no effect. A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string ColumnStorageNotApplicable = "CADB0414";

    /// <summary>
    /// A foreign-key definition cannot be accepted: the column counts or types of the two sides do not
    /// match, the referenced columns are not exactly the key of a unique index or the primary key, a
    /// side is a view or a materialized view, or the referenced table is in another database. A
    /// permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string InvalidForeignKeyDefinition = "CADB0415";

    /// <summary>
    /// Adding the foreign key would close a cycle of references through two or more tables. CamusDB
    /// refuses such cycles, which PostgreSQL permits; a table that references itself is allowed. A
    /// permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string ForeignKeyCycle = "CADB0416";

    /// <summary>
    /// A NUMERIC value or result is outside the range of the type, ±99999999999999999999999999999.999999999
    /// (precision 38, scale 9): a literal, a cast, a stored value or the result of arithmetic or SUM. The
    /// value is never truncated or wrapped. A permanent caller mistake — maps to HTTP 400 and to gRPC
    /// <c>OUT_OF_RANGE</c>, the status Spanner gives for the same overflow.
    /// </summary>
    public const string NumericValueOutOfRange = "CADB0417";

    /// <summary>
    /// Text given for a <c>jsonb</c> value is not a JSON document that the type can store: invalid
    /// JSON, a string with a <c>\u0000</c> escape or a lone surrogate (PostgreSQL refuses both), or a
    /// number whose exponent or digit count is past the PostgreSQL <c>numeric</c> limits. Raised by a
    /// cast, a typed literal, a write into a <c>jsonb</c> column and a <c>jsonb</c> parameter. A
    /// permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string InvalidJsonText = "CADB0418";

    /// <summary>
    /// A <c>jsonb</c> document nests objects and arrays deeper than
    /// <c>JsonbLimits.MaxNestingDepth</c>. Refused when the document is parsed or built, before any
    /// walk recurses over it, because a stack overflow cannot be caught and would end the server
    /// process. A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string JsonNestingTooDeep = "CADB0419";

    /// <summary>
    /// An Integer64 (<c>int64</c>) value or result is outside the 64-bit signed range
    /// [-9223372036854775808, 9223372036854775807]: the result of <c>+</c>, <c>-</c>, <c>*</c>,
    /// <c>/</c> or unary minus, the total of <c>SUM</c> (plain, grouped or windowed), an integer
    /// literal, or a conversion to <c>int64</c> (<c>CAST</c>, <c>abs</c>, a string or a
    /// <c>jsonb</c> number). The value is never wrapped, so a statement that overflows stores nothing
    /// and returns nothing. PostgreSQL reports the same condition as <c>bigint out of range</c>
    /// (SQLSTATE 22003). A permanent caller mistake — maps to HTTP 400 and to gRPC
    /// <c>OUT_OF_RANGE</c>, as <see cref="NumericValueOutOfRange"/> does.
    /// </summary>
    public const string IntegerValueOutOfRange = "CADB0420";

    /// <summary>
    /// A float (<c>float64</c> or <c>float32</c>) result from finite inputs is outside the range of
    /// its type. An <em>overflow</em> is a result too large to hold, which IEEE arithmetic would make
    /// infinity: <c>1e308 * 10</c>, <c>pow(10, 400)</c>, the literal <c>1e400</c>, a <c>SUM</c> past
    /// the range, or a <c>float64</c> past the <c>float32</c> range written to a <c>float32</c>
    /// column. An <em>underflow</em> is a nonzero result too small to hold, which IEEE arithmetic would
    /// make zero: <c>1e-300 * 1e-300</c> or the literal <c>1e-400</c>. A subnormal result is not an
    /// underflow, because it is a stored, nonzero value. The value <c>'Infinity'</c>,
    /// <c>'-Infinity'</c> or <c>'NaN'</c> written on purpose is legal and is not this error. This is
    /// the PostgreSQL rule, which reports <c>value out of range: overflow</c> or <c>underflow</c>
    /// (SQLSTATE 22003). A permanent caller mistake — maps to HTTP 400 and to gRPC
    /// <c>OUT_OF_RANGE</c>, as <see cref="IntegerValueOutOfRange"/> does.
    /// </summary>
    public const string FloatValueOutOfRange = "CADB0421";

    /// <summary>
    /// A <c>jsonb</c> value that a statement builds would be larger than
    /// <c>JsonbLimits.MaxDocumentBytes</c>, the PostgreSQL limit for one document. Today the
    /// aggregates <c>jsonb_agg</c> and <c>jsonb_object_agg</c> raise it, when the values that one
    /// group collects pass the limit. The check runs as the rows arrive, so one large group fails its
    /// statement before it can fill the managed heap. PostgreSQL reports <c>total size of jsonb array
    /// elements exceeds the maximum</c> (SQLSTATE 54000). A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string JsonbValueTooLarge = "CADB0422";

    /// <summary>
    /// A CREATE INDEX names a key expression that an index cannot hold. An index stores the value of its
    /// expression in each entry, so the expression must give the same value for the same row every time
    /// it runs: it may call only the immutable built-in functions, may read only public columns of the
    /// table, and may not hold a subquery, an aggregate, a window function, a parameter or DEFAULT. Its
    /// result type must be known before a row is read, and must have an ordered key encoding (jsonb, an
    /// array and an interval have none). The same code reports an expression whose value, when a row is
    /// written, has another type than the one the index declared. PostgreSQL reports
    /// <c>functions in index expression must be marked IMMUTABLE</c> (SQLSTATE 42P17). A permanent
    /// caller mistake — maps to HTTP 400 and gRPC <c>INVALID_ARGUMENT</c>.
    /// </summary>
    public const string InvalidIndexExpression = "CADB0423";

    public const string DuplicateUniqueKeyValue = "CADB0300";
    public const string NotNullViolation = "CADB0301";
    public const string ValueTooLong = "CADB0302";

    /// <summary>
    /// A row was rejected because it evaluates to <c>false</c> against a named CHECK constraint.
    /// The exception message includes the constraint name. Maps to HTTP 400.
    /// </summary>
    public const string CheckConstraintViolation = "CADB0303";

    /// <summary>
    /// A child row references a parent key that does not exist: an INSERT, or an UPDATE of a
    /// referencing column, left a row whose non-NULL foreign-key columns match no row of the
    /// referenced table. Also raised when <c>ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY</c> finds such
    /// a row already in the table. The message names the constraint, both tables and the key. The
    /// outcome depends on the current data, not on the statement text, so it maps to HTTP 409.
    /// </summary>
    public const string ForeignKeyViolation = "CADB0304";

    /// <summary>
    /// A DELETE removed a parent row that child rows still reference, under a foreign key whose
    /// <c>ON DELETE</c> action is <c>NO ACTION</c> or <c>RESTRICT</c>. The message names the constraint,
    /// the child table and the key. Maps to HTTP 409.
    /// </summary>
    public const string ForeignKeyRestrictDelete = "CADB0305";

    /// <summary>
    /// An UPDATE changed a referenced parent key that child rows still reference, under a foreign key
    /// whose <c>ON UPDATE</c> action is <c>NO ACTION</c> or <c>RESTRICT</c>. The message names the
    /// constraint, the child table and the old key. Maps to HTTP 409.
    /// </summary>
    public const string ForeignKeyRestrictUpdate = "CADB0306";
    
    public const string TransactionAlreadyCompleted = "CADB0501";
    public const string TransactionConflict = "CADB0502";
    public const string SchemaCatchingUp = "CADB0503";

    /// <summary>
    /// A <b>pre-write</b> transient signal: an operation could not be routed or a lock could not be
    /// taken before any data was written — a leader flip/partition move during start
    /// (<c>MustRetry</c> after the bounded start retries) or a lock-wait deadline / write conflict in
    /// the storage layer. No write was applied, so the transaction is safe to replay from scratch.
    /// Unlike <see cref="TransactionAlreadyCompleted"/>, this is transient — the caller should retry
    /// the entire operation from BeginAsync.
    ///
    /// <para><b>Not</b> raised for a commit/rollback whose outcome is unknown — that is the
    /// non-terminal <see cref="TransactionFinalizeUnresolved"/> (CADB0509), which must be retried on
    /// the <em>same</em> handle rather than replayed, because the write may already have committed.</para>
    ///
    /// Retry boundary: the executor auto-retries the schema-catch-up fence (<see
    /// cref="SchemaCatchingUp"/>, CADB0503) inside ExecuteNonSQLQuery because the fence fires
    /// before any write and the same transaction is still usable. CADB0504 is auto-retried by
    /// <see cref="SerializableRetryHelper"/> for autocommit statements by replaying from a fresh
    /// BeginAsync — safe precisely because nothing was written when it is raised.
    /// </summary>
    public const string TransactionMustRetry = "CADB0504";

    /// <summary>
    /// A Serializable+ReadWrite transaction exceeded <see cref="CamusDBOptions.MaxSerializableTransactionLifetimeMs"/>
    /// while still holding range locks. The transaction has been invalidated to prevent the range
    /// locks from expiring while the transaction is still considered live (which would silently
    /// break the serializable guarantee). The caller must roll back and retry from BeginAsync.
    /// </summary>
    public const string TransactionLifetimeExceeded = "CADB0505";

    /// <summary>
    /// A read-write transaction exceeded <see cref="CamusDBOptions.MaxMutationsPerTransaction"/>.
    /// Permanent (non-retryable): the transaction must be split into smaller batches. Mirrors
    /// Cloud Spanner's "too many mutations" rejection. One CamusDB mutation = one row-blob
    /// write/delete or one secondary-index entry write/delete.
    /// </summary>
    public const string TransactionMutationLimitExceeded = "CADB0506";

    /// <summary>
    /// Spill-to-disk is required (the operator exceeded the in-memory row threshold) but the
    /// temp store is unavailable — either the spill root directory could not be created or a
    /// spill file could not be opened. The query cannot proceed without spill storage; the
    /// caller must either free disk space / fix permissions and retry, or run the query on a
    /// node where spill storage is accessible.
    ///
    /// This error is non-retryable by <see cref="SerializableRetryHelper"/>: disk-space /
    /// permission failures do not resolve on their own.
    /// </summary>
    public const string SpillStorageUnavailable = "CADB0507";

    /// <summary>
    /// Dropped database has one or more live branch descendants still registered in the database
    /// registry. Dropping it would release its snapshot-floor hold, invalidating the frozen views
    /// of those branches. Drop all descendant branches first, then drop this database.
    /// </summary>
    public const string DatabaseHasLiveDescendants = "CADB0508";

    /// <summary>
    /// A commit or rollback returned the coordinator's non-terminal <c>MustRetry</c> after the
    /// bounded same-handle finalize retries were exhausted: the final outcome is not known yet (a
    /// leadership flip mid-finalize, a drain still in progress, or a durable decision not yet marked
    /// Completed). The transaction is left in <see cref="Transactions.KvTransactionStatus.Finalizing"/>
    /// — <b>not</b> rolled back — and stays tracked with its handle valid.
    ///
    /// <para>The caller must retry the <em>same</em> commit/rollback on the <em>same</em> transaction
    /// (an explicit client re-issues COMMIT/ROLLBACK for the same id). It must <b>never</b> re-run the
    /// business operation from a fresh BeginAsync: the write may already have committed server-side, so
    /// replaying it could double-apply. For this reason CADB0509 is deliberately excluded from
    /// <see cref="SerializableRetryHelper"/>'s replay-from-BEGIN set. An abandoned finalizing session is
    /// bounded by the Kahuna session timeout as the ultimate backstop.</para>
    /// </summary>
    public const string TransactionFinalizeUnresolved = "CADB0509";

    /// <summary>
    /// A <c>RELINK</c> or orphan-purge target id has no orphan record: the database/table was never
    /// dropped under that id, or its orphan was already reclaimed by the garbage collector (retention
    /// window elapsed). A permanent caller mistake — maps to HTTP 404.
    /// </summary>
    public const string OrphanNotFound = "CADB0510";

    /// <summary>
    /// A <c>COMMENT ON</c> (or inline <c>COMMENT</c>) text exceeds
    /// <see cref="CamusDBConstants.MaxCommentLength"/>. The bound keeps the replicated schema blob from
    /// growing without limit, since comments ride the per-table metadata. A permanent caller mistake
    /// — maps to HTTP 400.
    /// </summary>
    public const string CommentTooLong = "CADB0511";

    /// <summary>
    /// <c>CREATE USER</c> (without <c>IF NOT EXISTS</c>) named a user that already exists. A permanent
    /// caller mistake — maps to HTTP 409.
    /// </summary>
    public const string UserAlreadyExists = "CADB0512";

    /// <summary>
    /// <c>ALTER USER</c> / <c>DROP USER</c> / <c>GRANT</c> / <c>REVOKE</c> named a user that does not
    /// exist. GRANT never implicitly creates a user. Maps to HTTP 404.
    /// </summary>
    public const string UserDoesNotExist = "CADB0513";

    /// <summary>
    /// <c>IDENTIFIED WITH &lt;plugin&gt;</c> named an authentication plugin CamusDB does not support.
    /// Only <c>sha256_password</c> is accepted today. A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string UnsupportedAuthPlugin = "CADB0514";

    /// <summary>
    /// A <c>GRANT</c>/<c>REVOKE</c> named a privilege that is not valid (unknown token, or not
    /// applicable to the object scope). A permanent caller mistake — maps to HTTP 400.
    /// </summary>
    public const string InvalidPrivilege = "CADB0515";

    /// <summary>
    /// Authentication failed: no/invalid/expired bearer token, unknown user, wrong password, or a
    /// disabled account. Deliberately indistinguishable across those causes to avoid account
    /// enumeration. Maps to HTTP 401.
    /// </summary>
    public const string AuthenticationFailed = "CADB0516";

    /// <summary>
    /// The caller is authenticated but lacks the privilege the statement requires. Also the answer when the
    /// SQL of an inline trigger or procedure needs a privilege that its owner lacks; the message then names
    /// the trigger or procedure, and the owner. Maps to HTTP 403.
    /// </summary>
    public const string InsufficientPrivilege = "CADB0517";

    /// <summary>
    /// Too many authentication attempts (login rate limit / global KDF saturation). Maps to HTTP 429.
    /// </summary>
    public const string TooManyAuthAttempts = "CADB0518";

    /// <summary>
    /// A credential-bearing request arrived over a plaintext (non-TLS) connection while authentication
    /// is enabled and TLS is required. Refused so a token/password is never accepted in the clear.
    /// Maps to HTTP 400.
    /// </summary>
    public const string InsecureTransport = "CADB0519";

    /// <summary>
    /// The prepared statement handle named by the request is not registered on this node: it was
    /// closed, it expired after sitting idle, it was prepared on a different node or on a different
    /// gRPC stream, or it belongs to a different principal.
    ///
    /// <para>This is <b>not</b> a fatal error and does not indicate a broken client. Handles are
    /// deliberately node-local and session-scoped, so an unknown handle is a routine event after an
    /// idle period, a server restart, a stream rebuild, or a request that a load balancer sent to
    /// another node. The correct client response is to prepare the statement again and replay the
    /// execution once.</para>
    ///
    /// <para>Existence and ownership failures share this one code and message on purpose: a distinct
    /// "not yours" error would let a caller probe which handles exist. Maps to HTTP 404.</para>
    /// </summary>
    public const string UnknownPreparedStatement = "CADB0520";

    /// <summary>
    /// The caller holds more live prepared statements than the configured cap allows.
    ///
    /// <para>Deliberately a refusal rather than an eviction: silently dropping the least recently
    /// used handle would make a correct client's next execution fail at an unpredictable moment, so
    /// the server refuses the new registration and asks the caller to close what it no longer needs.
    /// Maps to HTTP 429.</para>
    /// </summary>
    public const string PreparedStatementLimitExceeded = "CADB0521";

    /// <summary>
    /// <c>ANALYZE</c> was issued on a transaction that has already written rows it has not committed.
    ///
    /// <para>ANALYZE deliberately scans under its own read-only snapshot so the statistics it
    /// publishes globally describe committed data only. That snapshot cannot read past the caller's
    /// own unresolved write intents: a snapshot read waits for an intent whose commit timestamp is
    /// still undetermined, and here only the caller could resolve it — but the caller is blocked
    /// waiting for ANALYZE. Refusing is the honest outcome; the alternative is a stall that lasts
    /// until the storage layer reaps the transaction.</para>
    ///
    /// <para>Permanent for this transaction, not transient: commit or roll back first, then run
    /// ANALYZE. Maps to HTTP 400.</para>
    /// </summary>
    public const string AnalyzeRequiresNoPendingWrites = "CADB0522";

    /// <summary>The named view or materialized view does not exist. Maps to HTTP 404.</summary>
    public const string ViewDoesntExist = "CADB0523";

    /// <summary>
    /// The name is already taken by a view or a materialized view. A name taken by an ordinary table
    /// still raises <see cref="TableAlreadyExists"/>, so the error names the kind of object actually
    /// in the way. Maps to HTTP 409.
    /// </summary>
    public const string ViewAlreadyExists = "CADB0524";

    /// <summary>
    /// DML was issued against a view that is not auto-updatable, or against a materialized view.
    ///
    /// <para>CamusDB has neither rules nor <c>INSTEAD OF</c> triggers, so unlike PostgreSQL there is
    /// no escape hatch that makes such a view writable — the refusal is final rather than an
    /// invitation to define one. The message therefore names the specific rule that was violated
    /// (aggregates, GROUP BY, a join, …), because that is the only actionable part. Maps to HTTP 400.</para>
    /// </summary>
    public const string ViewNotUpdatable = "CADB0525";

    /// <summary>
    /// An <c>UPDATE</c> or <c>INSERT</c> through an otherwise-updatable view targeted a column that
    /// is computed rather than a direct base-column reference, so there is no base column to write.
    /// Maps to HTTP 400.
    /// </summary>
    public const string ViewColumnNotUpdatable = "CADB0526";

    /// <summary>
    /// A row written through a view with <c>WITH CHECK OPTION</c> does not satisfy the view's
    /// predicate — the write would have produced a row the view itself cannot see. Evaluated with
    /// the same three-valued logic as a CHECK constraint, so a predicate returning NULL passes.
    /// Maps to HTTP 400.
    /// </summary>
    public const string ViewCheckOptionViolated = "CADB0527";

    /// <summary>
    /// A view's dependencies form a cycle. Detected at DDL time by walking the stored dependency
    /// ids, which is why the runtime expansion-depth cap is a backstop rather than the defense.
    /// Maps to HTTP 400.
    /// </summary>
    public const string ViewRecursionDetected = "CADB0528";

    /// <summary>
    /// <c>CREATE OR REPLACE VIEW</c> tried to change the view's existing column names, types, or
    /// order. Only appending columns is allowed.
    ///
    /// <para>This is not pedantry: a dependent view, a cached plan, or a client's positional column
    /// mapping all bind to the view's shape, and silently changing it would change their meaning
    /// with no statement having been issued against them. Drop and recreate to change the shape.
    /// Maps to HTTP 400.</para>
    /// </summary>
    public const string CannotChangeViewShape = "CADB0529";

    /// <summary>
    /// A <c>DROP</c> would have orphaned an object that depends on the target, and the statement did
    /// not say <c>CASCADE</c>. The message lists the dependents. Maps to HTTP 409.
    /// </summary>
    public const string DependentObjectsExist = "CADB0530";

    /// <summary>
    /// A materialized view created <c>WITH NO DATA</c> (and never refreshed) was read.
    ///
    /// <para>Deliberately an error rather than an empty result: an empty result would make a
    /// forgotten <c>REFRESH</c> indistinguishable from a correct empty answer. Maps to HTTP 400.</para>
    /// </summary>
    public const string MaterializedViewNotPopulated = "CADB0531";

    /// <summary>
    /// A <c>REFRESH</c> of this materialized view is already running.
    ///
    /// <para>Refused rather than queued: refresh builds a new relation and swaps it in, so two
    /// concurrent refreshes would both succeed and the later swap would silently discard the
    /// earlier one's work — including, if the two read at different snapshots, the newer data.
    /// Maps to HTTP 409.</para>
    /// </summary>
    public const string RefreshAlreadyInProgress = "CADB0532";

    /// <summary>
    /// A statement CamusDB parses but has not implemented.
    ///
    /// <para>Distinct from a syntax error on purpose: the statement is well-formed and will one day
    /// do what it says, so the message names the missing capability and, where one exists, the form
    /// that works today. Silently accepting it as a synonym for a near-enough behavior would be
    /// worse than refusing — the caller would believe it got what it asked for. Maps to HTTP 501.</para>
    /// </summary>
    public const string FeatureNotSupported = "CADB0533";

    /// <summary>
    /// An operation that derives a new definition from one it read found that definition changed
    /// underneath it, and refused to publish over the change.
    ///
    /// <para>Retryable: the operation lost a race, nothing was applied, and running it again against
    /// the current definition is the correct response. Maps to HTTP 409.</para>
    /// </summary>
    public const string ConcurrentSchemaChange = "CADB0534";

    /// <summary>
    /// A monotonic counter (the database id, the table id, or the registry generation stamp) could not be
    /// reached: the Raft partition owning it reported no confirmed leader for the whole bounded retry
    /// window — a node still joining, an election in flight, or leadership moving while the request was
    /// being forwarded.
    ///
    /// <para>Deliberately not <see cref="SystemSpaceCorrupt"/>: nothing was allocated, nothing was
    /// written, and the system keyspace is intact — the counter was merely unreachable for a moment.
    /// Re-issuing the statement is the correct response, so it maps to HTTP 503 rather than 500.</para>
    /// </summary>
    public const string SequenceUnavailable = "CADB0535";

    /// <summary>
    /// A write was refused by the node's disk-space admission gate: free space on the data
    /// directory's volume is below <see cref="CamusDBOptions.MinFreeDiskBytes"/>. Refusal happens
    /// before any mutation reaches the storage engine, which keeps flushes and the WAL out of a
    /// hard ENOSPC failure and leaves headroom to persist what is already buffered.
    ///
    /// <para>DDL that writes rows or index entries is refused too, such as <c>CREATE INDEX</c> on a
    /// table with rows and <c>CREATE TABLE AS</c>, and leaves no partial object. Reads keep working, and
    /// so does DDL that writes only schema keys: an operator must be able to
    /// <c>DROP TABLE</c>/<c>DROP DATABASE</c> to recover space. Retryable only
    /// after space is freed on this node (or the threshold is lowered at runtime), so it maps to
    /// HTTP 507 (Insufficient Storage) rather than a generic 503.</para>
    ///
    /// <para>A query that spills to disk gets the same code when a spill write would take the
    /// volume below the same watermark. The statement fails and its spill files are deleted.</para>
    /// </summary>
    public const string InsufficientDiskSpace = "CADB0536";

    /// <summary>
    /// An <c>AS OF SYSTEM TIME</c> read named a point in time before the table's current contents
    /// generation began.
    ///
    /// <para><c>TRUNCATE</c> replaces the key-space a relation's rows live in and records the
    /// timestamp the new key-space became valid. A live schema can locate only the current
    /// key-space, so a snapshot from before that cut has nowhere to read the old rows from.
    /// Returning an empty result instead would be indistinguishable from a correct empty answer,
    /// which is the failure this code exists to prevent. Maps to HTTP 400.</para>
    /// </summary>
    public const string SnapshotPrecedesContentsGeneration = "CADB0537";

    /// <summary>
    /// A statement that owns its own internal transaction was issued inside an explicit,
    /// caller-owned transaction.
    ///
    /// <para>Two statements are in this class today. <c>TRUNCATE</c> commits a replicated schema
    /// entry, and <c>ALTER TABLE ... REWRITE STORAGE</c> commits its row batches in transactions of
    /// its own. Neither can be rolled back by a later <c>ROLLBACK</c> of the caller's transaction —
    /// so accepting them there would promise rollback semantics the engine cannot honor. Commit or
    /// roll back first, then run the statement. Maps to HTTP 400.</para>
    /// </summary>
    public const string StatementNotAllowedInTransaction = "CADB0538";

    /// <summary>
    /// A branch database lost the snapshot-floor hold that pins its ancestor's MVCC history at the
    /// fork point, so inherited rows may already be reclaimed.
    ///
    /// <para>A hold's protection ends when the hold is removed from Kahuna's replicated registry:
    /// an explicit release, or the reaper's purge of a hold whose lease lapsed without renewal (a
    /// bare lapse alone is recoverable — a registered hold constrains reclamation even while
    /// lapsed, and the next renew revives it, including after downtime longer than the lease
    /// inside the reaper's startup grace window). After removal, revision reclamation may trim
    /// the pinned history, and an ancestor read at the fork timestamp can silently miss rows — an
    /// empty result indistinguishable from a correct empty answer. The engine therefore fails
    /// closed: every read or write that would consult the branch's ancestry is refused with this
    /// code instead of returning a possibly incomplete result. The state is permanent for the
    /// branch — re-acquiring at the old timestamp cannot bring reclaimed history back. Recreate
    /// the branch from the parent. Maps to HTTP 410 (the frozen view is gone).</para>
    /// </summary>
    public const string BranchSnapshotProtectionLost = "CADB0539";

    /// <summary>
    /// A stored large value could not be read back: an LZ4 payload failed to decompress, a
    /// decompressed payload did not have the recorded length, or an out-of-line value was missing or
    /// did not match the checksum its row recorded after every retry. A concurrent update can make
    /// one read see a new value beside an old row, and that case is retried before this code is
    /// raised, so the code means damaged data, not a race. Maps to HTTP 500.
    /// </summary>
    public const string LargeValueCorrupt = "CADB0540";

    /// <summary>
    /// A decoder read a cell that still holds an out-of-line pointer or a compressed payload. The
    /// store resolves every cell a query needs before the row reaches a decoder, so this code means
    /// a read path passed a narrower column set to the store than it then decoded. It is an engine
    /// defect, raised loudly so the pointer bytes never reach a result. Maps to HTTP 500.
    /// </summary>
    public const string LargeValueNotResolved = "CADB0541";

    /// <summary>
    /// A name given to <c>CREATE SEQUENCE</c> is already taken by a sequence, a table or a view.
    /// Sequences share one namespace with relations, as they do in PostgreSQL. Maps to HTTP 409.
    /// </summary>
    public const string SequenceAlreadyExists = "CADB0542";

    /// <summary>The named sequence does not exist. Maps to HTTP 404.</summary>
    public const string SequenceDoesntExist = "CADB0543";

    /// <summary>
    /// The sequence has no value left to issue: the next value would pass its <c>MAXVALUE</c>, or
    /// would overflow a 64-bit integer.
    ///
    /// <para>Permanent until the sequence is restarted or its maximum is raised, so it is the
    /// caller's to act on rather than something to retry. Maps to HTTP 400.</para>
    /// </summary>
    public const string SequenceExhausted = "CADB0544";

    /// <summary>
    /// A sequence definition cannot hold: a non-positive <c>INCREMENT</c>, a <c>CACHE</c> below 1, a
    /// <c>MAXVALUE</c> below <c>MINVALUE</c>, or a <c>START</c> outside the two. Rejected before any
    /// schema mutation. Maps to HTTP 400.
    /// </summary>
    public const string InvalidSequenceDefinition = "CADB0545";

    /// <summary>
    /// <c>currval</c> or <c>lastval</c> was called before the current transaction drew a value from
    /// the sequence it names.
    ///
    /// <para>Both read values this transaction obtained, and only this transaction — a value another
    /// caller drew is not an answer, and returning the sequence's reserved ceiling would be a number
    /// nobody was issued. Maps to HTTP 400.</para>
    /// </summary>
    public const string SequenceValueNotYetDefined = "CADB0546";

    /// <summary>
    /// <c>nextval</c> or <c>setval</c> was written somewhere the engine cannot bound how many values
    /// the call would consume — a <c>WHERE</c> clause, an aggregate, a subquery, a stored view body,
    /// a <c>CHECK</c> condition, or a <c>SELECT</c> over a relation.
    ///
    /// <para>The count has to be known before the statement runs, because the values are reserved in
    /// one round trip rather than one per row. Refused rather than evaluated an unpredictable number
    /// of times. Maps to HTTP 400.</para>
    /// </summary>
    public const string SequenceCallNotAllowedHere = "CADB0547";

    /// <summary>
    /// A sequence could not be dropped, or renamed out from under something that needs it: it is
    /// owned by an identity column, or a column default draws from it. Drop the owner or the
    /// default first. Maps to HTTP 409.
    /// </summary>
    public const string SequenceInUse = "CADB0548";

    /// <summary>
    /// A spill write would take the total bytes of live spill files on this node past
    /// <see cref="CamusDBOptions.SpillMaxTotalBytes"/>. The limit is shared by every query that
    /// spills at the same time, and it keeps spill files from filling the volume the storage engine
    /// needs. The statement fails and its spill files are deleted; nothing it wrote is kept.
    ///
    /// <para>It can succeed later, when other queries release their spill files, so it maps to HTTP
    /// 507 (Insufficient Storage) like <see cref="InsufficientDiskSpace"/>. It is not retried
    /// automatically by <see cref="SerializableRetryHelper"/>: the same statement on the same node
    /// usually needs the same space again.</para>
    /// </summary>
    public const string SpillLimitExceeded = "CADB0549";

    /// <summary>
    /// The RETURNING rows of an INSERT, UPDATE or DELETE do not fit in one reply of a transport that sends
    /// them all at once — the gRPC <c>ExecuteNonQuery</c> reply and a non-query batch op — because
    /// the reply would be larger than a client receives by default.
    ///
    /// <para>The check runs before the commit, so the statement is rolled back and nothing it
    /// wrote is kept: a client is never told a committed write failed. Send the statement to
    /// <c>ExecuteQuery</c>, which streams the rows, or set <c>discard_returning_rows</c> to receive
    /// the count only. Maps to HTTP 400.</para>
    /// </summary>
    public const string ReturningResultTooLarge = "CADB0550";

    /// <summary>
    /// <c>CANCEL QUERY</c> named an id that no running statement holds: the statement already
    /// ended, the id is mistyped, or the statement belongs to another user and the caller is not a
    /// superuser. The last case reports the same code on purpose, so the answer does not tell a user
    /// which ids other users' statements hold. Maps to HTTP 404.
    /// </summary>
    public const string QueryNotFound = "CADB0551";

    /// <summary>
    /// <c>CANCEL QUERY</c> named a statement that a cancel cannot stop: a write, or schema DDL. A
    /// write ignores the cancel token once its first mutation lands and runs to its commit or its
    /// rollback, so reporting the cancel as done would be false. Maps to HTTP 409.
    /// </summary>
    public const string QueryNotCancellable = "CADB0552";

    /// <summary>
    /// <c>CANCEL QUERY</c> named a statement on a peer node that did not answer in time, so it is not
    /// known whether the statement was cancelled. Maps to HTTP 503.
    /// </summary>
    public const string QueryOwnerUnreachable = "CADB0553";

    /// <summary>
    /// The statement stopped because <c>CANCEL QUERY</c> named it. The client is still connected, so
    /// it receives this error instead of the bare cancellation a disconnect produces. Rows the client
    /// read before the cancel were real; no write was undone, because only reads can be cancelled.
    /// Maps to HTTP 409.
    /// </summary>
    public const string QueryCancelled = "CADB0554";

    /// <summary>
    /// A <c>SELECT … FOR UPDATE NOWAIT</c> found a row that another transaction holds locked, and the
    /// caller asked not to wait. Only NOWAIT raises it: the default policy reports the same situation as
    /// <see cref="TransactionConflict"/>, and SKIP LOCKED leaves the row out instead.
    ///
    /// <para>At Serializable, a row that another Serializable transaction has only read is locked too,
    /// and so is a unique index entry that another transaction inserts or deletes. A range lock that a
    /// scan cannot get is still <see cref="TransactionConflict"/>.</para>
    ///
    /// <para>It is deliberately <b>not</b> in the automatic retry set of
    /// <c>SerializableRetryHelper</c>: a retry is a wait, and the caller asked not to wait. The failure
    /// ends the transaction, because there are no savepoints to roll back to. A transient holder (an
    /// intent that waits for replication or settlement) is not a held lock and never raises this code;
    /// that short wait still runs. Maps to HTTP 409 and gRPC <c>ABORTED</c>.</para>
    /// </summary>
    public const string LockNotAvailable = "CADB0555";

    /// <summary>
    /// The result of a statement sent to a buffered transport (<c>/execute-sql-query</c>, <c>/query</c>,
    /// or the RETURNING rows a stream endpoint collects before its commit) is larger than
    /// <see cref="CamusDBOptions.MaxBufferedResultRows"/> rows or
    /// <see cref="CamusDBOptions.MaxBufferedResultBytes"/> estimated bytes. The transport keeps the
    /// whole result in memory before it sends it, so the node refuses the result rather than risk an
    /// out-of-memory crash.
    ///
    /// <para>The refusal comes before the commit, so the statement's transaction is rolled back and
    /// nothing it wrote is kept. Use a streaming transport (<c>/execute-sql-query-stream</c> or the gRPC
    /// query stream), or page the result with <c>LIMIT</c>. Not retryable as is. Maps to HTTP 400 and
    /// gRPC <c>RESOURCE_EXHAUSTED</c>.</para>
    ///
    /// <para>A query that a trigger or a procedure sends through its SQL session has the same bound, on every
    /// transport. The statement that fired the trigger or called the procedure fails.</para>
    /// </summary>
    public const string ResultSetTooLarge = "CADB0556";

    /// <summary>
    /// An inline SQL statement is longer than <see cref="CamusDBOptions.MaxStatementBytes"/> UTF-8
    /// bytes. The check runs before the parse. Bind large values as parameters, which are not parsed,
    /// or split the statement. Not retryable as is. Maps to HTTP 413 and gRPC
    /// <c>INVALID_ARGUMENT</c>.
    /// </summary>
    public const string StatementTooLarge = "CADB0557";

    /// <summary>
    /// The node refused new work because a per-node concurrency cap is reached: the open explicit
    /// transactions (<see cref="CamusDBOptions.MaxOpenExplicitTransactions"/>) or the concurrent
    /// cluster activity fan-outs (<see cref="CamusDBOptions.ClusterActivityMaxConcurrentFanOuts"/>).
    /// Nothing ran. The caller may retry after a back-off, when other work ended. Maps to HTTP 503 and
    /// gRPC <c>RESOURCE_EXHAUSTED</c>.
    /// </summary>
    public const string ConcurrencyLimitExceeded = "CADB0558";

    /// <summary>
    /// Stored <c>jsonb</c> bytes do not decode: an unknown format version, a truncated item or a CBOR
    /// form the encoder never writes. The encoder validates every document, so this means damage or a
    /// value written by a newer build. The statement fails; no partial document is returned. Maps to
    /// HTTP 500.
    /// </summary>
    public const string JsonbValueCorrupt = "CADB0559";

    /// <summary>
    /// A recursive CTE (<c>WITH RECURSIVE</c>) went past one of its limits: more steps of its recursive
    /// term made rows than <see cref="CamusDBOptions.MaxRecursiveCteIterations"/> allows, or the CTE made
    /// more rows than <see cref="CamusDBOptions.MaxRecursiveCteRows"/> allows. Without the limits, a
    /// recursion with no end runs until the disk is full, because a statement has no time limit by default. The
    /// message names the setting. Add a condition that ends the recursion, use UNION in place of UNION
    /// ALL to drop the rows already returned (that ends a walk over a cycle), or raise the setting. Not
    /// retryable as is. Maps to HTTP 400 and gRPC <c>RESOURCE_EXHAUSTED</c>.
    /// </summary>
    public const string RecursiveQueryLimitExceeded = "CADB0560";

    /// <summary>
    /// One read of a function in <c>FROM</c>, such as <c>generate_series</c>, made more rows than
    /// <see cref="CamusDBOptions.MaxTableFunctionRows"/> allows. The count includes the rows that a filter
    /// then dropped. Without the limit, one short statement over a huge series runs for hours, because a
    /// statement has no time limit by default. The message names the function and the setting. Narrow the
    /// arguments, add a <c>LIMIT</c> that stops the read before the limit, or raise the setting. Not
    /// retryable as is. Maps to HTTP 400 and gRPC <c>RESOURCE_EXHAUSTED</c>.
    /// </summary>
    public const string TableFunctionRowLimitExceeded = "CADB0561";

    /// <summary>
    /// The statement ran longer than <see cref="CamusDBOptions.StatementTimeoutMs"/> allows and was
    /// stopped. A read stops wherever it is (a scan, a join, a lock wait, a fragment on a peer); a write
    /// stops at the start of the next row it reads or writes, or inside the inline function call or
    /// trigger it runs. Either way the statement fails like any other failed statement: an explicit
    /// transaction is marked rollback-only, and an autocommit statement is rolled back, so nothing it
    /// wrote is kept. Rows a read returned before the deadline were real. Make the statement cheaper,
    /// split it, or raise the setting. Not retryable as is. Maps to HTTP 400 and gRPC
    /// <c>RESOURCE_EXHAUSTED</c>.
    /// </summary>
    public const string StatementTimeout = "CADB0562";

    /// <summary>
    /// A view definition, or the expansion of the views one statement reads, is larger than the
    /// <c>max_view_*</c> settings allow. A view references other views by name, and expanding a shallow
    /// graph whose every level reads the one below twice doubles the work at each level, so a user who
    /// may create views could otherwise make a later query cost unbounded CPU and memory. The message
    /// names the setting. Simplify the view, or raise the setting. Not retryable as is. Maps to HTTP 400
    /// and gRPC <c>RESOURCE_EXHAUSTED</c>.
    /// </summary>
    public const string ViewComplexityLimitExceeded = "CADB0563";

    /// <summary>
    /// The statement reads more relations than <see cref="CamusDBOptions.MaxTablesPerStatement"/>
    /// allows. The count covers every join, subquery, derived table, CTE and view body of the
    /// statement, after view expansion. Refused before the statement is bound or planned, so nothing
    /// ran. Split the statement or raise the setting. Not retryable as is. Maps to HTTP 400 and gRPC
    /// <c>INVALID_ARGUMENT</c>.
    /// </summary>
    public const string TooManyTablesInStatement = "CADB0564";

    /// <summary>
    /// <c>KILL TRANSACTION</c> ended this transaction. The transaction is rolled back, or is rolled back
    /// as soon as its running statement ends, and accepts no further statement and no commit. A
    /// <c>ROLLBACK</c> of it succeeds. The client must begin a new transaction; replaying the same work
    /// at once can meet the same operator again, so it is not retried for the client. Maps to HTTP 409
    /// and gRPC <c>FAILED_PRECONDITION</c>.
    /// </summary>
    public const string TransactionKilled = "CADB0565";

    /// <summary>
    /// <c>KILL TRANSACTION</c> named an id that no open explicit transaction holds: the transaction
    /// already ended, the id is mistyped, or the transaction belongs to another user and the caller is
    /// not a superuser. The last case reports the same code on purpose, as <see cref="QueryNotFound"/>
    /// does. Maps to HTTP 404.
    /// </summary>
    public const string TransactionNotFound = "CADB0566";

    /// <summary>
    /// <c>KILL TRANSACTION</c> named a transaction on a peer node that did not answer in time, so the
    /// transaction may still be open. The same kill can be sent again. Maps to HTTP 503.
    /// </summary>
    public const string TransactionOwnerUnreachable = "CADB0567";

    /// <summary>
    /// <c>KILL TRANSACTION</c> fenced the transaction, so it runs no further statement and cannot commit,
    /// but its rollback had not ended when the kill stopped waiting: a statement of it still ran, or the
    /// rollback itself was still in progress. The rollback runs, and the locks are released, when that
    /// statement ends (a read stops at its next row, and a write stops at its next write) or when the
    /// rollback completes. The same kill can be sent again to learn how the rollback ended. Maps to HTTP
    /// 409 and gRPC <c>DEADLINE_EXCEEDED</c>.
    /// </summary>
    public const string TransactionKillPending = "CADB0568";

    /// <summary>
    /// <c>KILL TRANSACTION</c> fenced the transaction, but its rollback failed. The transaction accepts
    /// no further statement and no commit, and the host no longer tracks it; the storage node releases
    /// what the rollback did not when the transaction's session there expires. The same kill sent again
    /// reports this code again, never success, because the release was not confirmed. Maps to HTTP 500
    /// and gRPC <c>INTERNAL</c>.
    /// </summary>
    public const string TransactionKillRollbackFailed = "CADB0569";

    /// <summary>
    /// A configuration value is not valid: a key the reader does not know, a value out of range, or a
    /// rule between two settings that the result breaks. Startup reads the configuration and stops the
    /// node on this code, before any request arrives. At runtime, <c>SET CLUSTER SETTING</c> raises it
    /// for a value that the caller sent, so it maps to HTTP 400 and gRPC <c>FailedPrecondition</c>,
    /// and it is logged as a warning.
    ///
    /// <para>Do not raise it on a request path for a fault of this node's configuration that the caller
    /// cannot fix. Use <see cref="InvalidInternalOperation"/>, which maps to HTTP 500, so that the
    /// operator sees an error and a load balancer can take the node out of service.</para>
    /// </summary>
    public const string InvalidConfig = "CADB0600";

    /// <summary>
    /// A backup/PITR operation was requested but the node has no backup directory configured
    /// (<c>kahuna.backup_dir</c> is unset). Backups are opt-in; set the directory and restart to enable
    /// them. Maps to HTTP 503 — the capability is unavailable on this node, not a caller mistake.
    /// </summary>
    public const string BackupNotConfigured = "CADB0700";

    /// <summary>
    /// A backup chain could not be resolved or validated: it does not start at a full backup, has a gap
    /// or a broken parent link, or contains a cycle. A restore refuses loudly rather than reconstruct a
    /// state that never existed. A permanent caller/data mistake — maps to HTTP 422.
    /// </summary>
    public const string BackupChainInvalid = "CADB0701";

    /// <summary>
    /// An incremental backup was requested but its parent has fallen below the retention floor (too old
    /// to still be in the WAL), so a contiguous increment is impossible. The caller must take a fresh
    /// full backup instead. Maps to HTTP 409.
    /// </summary>
    public const string BackupNeedsFullBackup = "CADB0702";

    /// <summary>
    /// A restore requested a point in time outside the recoverable window: in the future, or older than
    /// <c>now - </c><see cref="CamusDBOptions.PitrWindowSeconds"/>. The window is the upper bound on
    /// recoverability; actual reach is further limited by which backups survive in the chain. A
    /// permanent caller mistake — maps to HTTP 422.
    /// </summary>
    public const string RestorePointOutOfWindow = "CADB0703";

    /// <summary>
    /// A restore failed while copying the base image or replaying WAL (I/O error, corrupt artifact, or
    /// an unexpected engine failure). The partially written target directory should be discarded. Maps
    /// to HTTP 500.
    /// </summary>
    public const string RestoreFailed = "CADB0704";

    /// <summary>The parent backup named by an incremental request does not exist. Maps to HTTP 404.</summary>
    public const string BackupParentMissing = "CADB0705";

    /// <summary>
    /// A backup artifact is missing, truncated, extra, duplicated, or fails its recorded digest. The
    /// engine refuses to restore rather than reconstruct a state that never existed. Maps to HTTP 422.
    /// </summary>
    public const string BackupCorruptArtifact = "CADB0706";

    /// <summary>
    /// The restore destination already exists or overlaps a protected path (the live data root, its
    /// kv/wal, the backup root, or another job's target). Restore into a fresh directory. Maps to 409.
    /// </summary>
    public const string RestoreTargetConflict = "CADB0707";

    /// <summary>
    /// The backend cannot produce an exact as-of checkpoint at the requested cut, so a full backup with
    /// a proven base cut cannot be taken. The engine fails closed rather than publish an image that
    /// over-includes post-cut state. Maps to HTTP 409.
    /// </summary>
    public const string BackupExactCheckpointUnavailable = "CADB0708";

    /// <summary>
    /// A backup artifact/manifest is in a legacy or unsupported format and was not upgraded. Maps to 422.
    /// </summary>
    public const string BackupUnsupportedFormat = "CADB0709";

    /// <summary>
    /// A backup/restore operation lost partition leadership mid-flight; it applied nothing durable and
    /// the caller may retry. Transient — maps to HTTP 503.
    /// </summary>
    public const string BackupRetryableLeadershipLoss = "CADB070A";

    /// <summary>A backup/restore operation was cancelled by the caller. Maps to HTTP 499.</summary>
    public const string BackupCancelled = "CADB070B";

    /// <summary>
    /// Restore is not permitted on this node: no server-owned restore root is configured and the
    /// unconfined opt-in is off. Set <c>kahuna.restore_root</c> to a directory restore destinations must
    /// live under, then retry. Maps to HTTP 403.
    /// </summary>
    public const string RemoteRestoreDisabled = "CADB070C";

    /// <summary>
    /// The cluster topology (partition map or membership) changed during a coordinated backup, so the
    /// captured partition set is not one consistent snapshot; the backup was aborted and nothing
    /// published. Transient — retry once the topology is stable. Maps to HTTP 503.
    /// </summary>
    public const string BackupTopologyChanged = "CADB070D";

    /// <summary>
    /// A coordinated (cluster-wide) backup was requested on a node that does not lead the backup meta
    /// partition, so it cannot own the backup. Retry against the current coordinator node. Maps to
    /// HTTP 421 (Misdirected Request).
    /// </summary>
    public const string BackupNotCoordinator = "CADB070E";

    /// <summary>
    /// The configured backup or restore root is unsafe (a symlink/reparse point, or group/world-writable
    /// on POSIX), so backups are refused before anything is written. Restrict the directory to the
    /// server's user and retry. A server misconfiguration — maps to HTTP 500. The directory is examined
    /// at the start of each backup, restore and garbage-collection pass. A node whose backup directory
    /// is unsafe at start does not start: <see cref="Config.BackupDirectoryStartupCheck"/> reports this
    /// code with the directory and its mode.
    /// </summary>
    public const string BackupInsecureRoot = "CADB070F";

    /// <summary>
    /// A joining node configured with <c>pitr_bootstrap_from</c> could not seed itself from the backup
    /// chain, so it refused to start: the data directory does not hold a restored image, its WAL is not
    /// empty, or the chain could not be resolved and replayed. The message names the cause. Starting
    /// anyway would either join with a store whose log does not describe it or join at index 0 and be
    /// re-seeded by snapshot. Copy a fresh restored data root into place and start again. A startup
    /// failure, never returned to an API caller.
    /// </summary>
    public const string PitrBootstrapFailed = "CADB0710";

    // ─── C# extensions (CADB08xx) ─────────────────────────────────────────────
    // Codes CADB0800-CADB0808 are startup failures: the engine refuses to construct, so they never
    // reach an API caller. The rest are statement errors.

    /// <summary>
    /// An extension path in <c>extension_assemblies</c> or <c>unsafe_extension_assemblies</c> is
    /// relative, or is listed in both. A relative path changes meaning with the working directory, so
    /// only absolute paths are accepted. A startup failure.
    /// </summary>
    public const string ExtensionPathInvalid = "CADB0800";

    /// <summary>A configured extension assembly file does not exist. A startup failure.</summary>
    public const string ExtensionFileNotFound = "CADB0801";

    /// <summary>
    /// A configured extension file is not a .NET assembly, or the runtime could not load it. A
    /// startup failure.
    /// </summary>
    public const string ExtensionNotAnAssembly = "CADB0802";

    /// <summary>
    /// An extension was compiled against a newer <c>CamusDB.Extensions.Abstractions</c> than this server
    /// carries: a newer major version, or a newer minor version while the major is 0. A startup failure.
    /// </summary>
    public const string ExtensionContractMismatch = "CADB0803";

    /// <summary>
    /// Two configured extension assemblies declare the same extension name and version in their
    /// manifests. A node loads one build of each version. A startup failure.
    /// </summary>
    public const string ExtensionDuplicateAssembly = "CADB0804";

    /// <summary>
    /// An extension function name collides with a built-in function, a table function or an
    /// aggregate, or one extension defines a member name twice. Shadowing a built-in is never allowed.
    /// Two extensions that share a member name both load; <c>CREATE EXTENSION</c> refuses to install
    /// both in one database (<see cref="ExtensionMemberConflict"/>). A startup failure.
    /// </summary>
    public const string ExtensionDuplicateMember = "CADB0805";

    /// <summary>
    /// A SAFE extension assembly failed the static metadata check. The message lists every finding.
    /// Move the path to <c>unsafe_extension_assemblies</c> only after a review. A startup failure.
    /// </summary>
    public const string ExtensionVerificationFailed = "CADB0806";

    /// <summary>
    /// At run time, a SAFE extension asked its load context for an assembly that is not on the SAFE
    /// allow-list. The load context throws instead of falling back to the default context, which would
    /// hand the extension the whole framework.
    /// </summary>
    public const string ExtensionAssemblyRefused = "CADB0807";

    /// <summary>
    /// An extension member has a shape the server cannot bind: a function parameter or return type
    /// outside the value mapping, or a trigger or procedure type without a public parameterless
    /// constructor. A startup failure.
    /// </summary>
    public const string ExtensionInvalidSignature = "CADB0808";

    /// <summary>
    /// An extension function threw. The message carries the function name and the exception message.
    /// The statement ends. Maps to HTTP 400.
    /// </summary>
    public const string ExtensionFunctionFailed = "CADB0809";

    /// <summary>
    /// A NUMERIC value does not fit the <c>decimal</c> an extension member receives, or a
    /// <c>decimal</c> an extension returned does not fit NUMERIC. Values are never truncated. Maps to
    /// HTTP 400.
    /// </summary>
    public const string ExtensionValueOutOfRange = "CADB0810";

    /// <summary><c>CREATE TRIGGER</c> named a type that no loaded extension defines. Maps to HTTP 400.</summary>
    public const string TriggerTypeNotFound = "CADB0811";

    /// <summary>
    /// <c>CREATE TRIGGER</c> named a type that two loaded extensions define. Maps to HTTP 400.
    /// </summary>
    public const string TriggerTypeAmbiguous = "CADB0812";

    /// <summary>
    /// <c>CREATE TRIGGER</c> named a type that does not implement the trigger interface or has no
    /// public parameterless constructor. Maps to HTTP 400.
    /// </summary>
    public const string TriggerTypeInvalid = "CADB0813";

    /// <summary>The table already has a trigger with this name. Maps to HTTP 409.</summary>
    public const string TriggerAlreadyExists = "CADB0814";

    /// <summary><c>DROP TRIGGER</c> named a trigger the table does not have. Maps to HTTP 404.</summary>
    public const string TriggerNotFound = "CADB0815";

    /// <summary>
    /// A trigger can be created only on a plain table, not on a view or a materialized view. Maps to
    /// HTTP 400.
    /// </summary>
    public const string TriggerTargetInvalid = "CADB0816";

    /// <summary>
    /// DML on a table with a trigger whose extension this node does not load, or loads with a
    /// different SHA-256 than the trigger recorded when it was created. Every node must deploy the same
    /// extension files; running a different version would fire different code on different nodes.
    /// Maps to HTTP 503: the statement can succeed on a node that deploys the right file.
    /// </summary>
    public const string TriggerBindingMismatch = "CADB0817";

    /// <summary>
    /// A trigger threw. The message carries the trigger name and the exception message. The statement
    /// ends and nothing it wrote persists. Maps to HTTP 400.
    /// </summary>
    public const string TriggerFailed = "CADB0818";

    /// <summary>
    /// Triggers and procedures nested SQL deeper than the fixed limit of 16 levels, for example a
    /// trigger whose own write fires it again. Maps to HTTP 400.
    /// </summary>
    public const string ExtensionNestingTooDeep = "CADB0819";

    /// <summary>
    /// A trigger or a procedure tried to run a statement its SQL session does not accept: anything
    /// other than SELECT, INSERT, UPDATE or DELETE. Maps to HTTP 400.
    /// </summary>
    public const string ExtensionStatementRefused = "CADB0820";

    /// <summary>
    /// A statement named a procedure that the database does not have: no <c>CREATE PROCEDURE</c> defined it,
    /// and no extension installed in the database does. Maps to HTTP 404.
    /// </summary>
    public const string ProcedureNotFound = "CADB0821";

    /// <summary>
    /// A procedure threw. The message carries the procedure name and the exception message. Everything
    /// the <c>CALL</c> wrote rolls back. Maps to HTTP 400.
    /// </summary>
    public const string ProcedureFailed = "CADB0822";

    /// <summary>
    /// A trigger or a procedure caught an error from its own SQL session and returned normally. A text that
    /// does not parse and a statement the session refuses count as errors of the session. There
    /// are no savepoints, so the failed statement's partial writes cannot be undone alone: the statement
    /// that called the extension fails, and its transaction can only roll back. Maps to HTTP 400.
    /// </summary>
    public const string ExtensionCaughtSqlError = "CADB0823";

    /// <summary>
    /// A statement on a transaction that an earlier failed statement aborted, or the commit of such a
    /// transaction. This is PostgreSQL's rule: any failed statement inside an explicit transaction
    /// marks it rollback-only, every later statement is refused, and a commit rolls it back and reports
    /// this code. The rule does not depend on whether the failed statement staged a write (a
    /// transactional Kahuna batch stages every key or none, so a duplicate key in a multi-row INSERT
    /// stages nothing, while a foreign-key check refused after the row writes leaves intents behind),
    /// because a client cannot tell the two apart. The message names the statement that aborted the
    /// transaction. Maps to HTTP 409.
    /// </summary>
    public const string TransactionRollbackOnly = "CADB0824";

    /// <summary>
    /// A BEFORE trigger's SQL changed or deleted a row that the statement that fired the trigger had
    /// already read and was about to write. The statement would write from a stale image of that row,
    /// so it fails instead. Maps to HTTP 409.
    /// </summary>
    public const string TriggerMutationConflict = "CADB0825";

    /// <summary>
    /// The rows a statement keeps for its AFTER triggers exceed the byte budget
    /// (<c>spill_threshold_bytes</c>). The queue is held in memory until the statement's last write, so it
    /// is bounded instead of growing with the statement. Write fewer rows per statement, or raise the
    /// budget. Maps to HTTP 400.
    /// </summary>
    public const string TriggerQueueTooLarge = "CADB0826";

    /// <summary>
    /// An extension assembly has no <c>[assembly: CamusExtension]</c> manifest, or its manifest has a
    /// name that is not a plain identifier, a version that is not SemVer, or an invalid
    /// <c>Requires</c> entry. A startup failure.
    /// </summary>
    public const string ExtensionManifestInvalid = "CADB0827";

    /// <summary>
    /// <c>CREATE EXTENSION</c> or <c>ALTER EXTENSION ... UPDATE</c> names an extension, or a version of
    /// one, that the node running the statement does not load. Deploy the file and list it in
    /// <c>extension_assemblies</c> first. Maps to HTTP 400.
    /// </summary>
    public const string ExtensionNotAvailable = "CADB0828";

    /// <summary><c>CREATE EXTENSION</c> names an extension already installed in the database. Maps to HTTP 409.</summary>
    public const string ExtensionAlreadyInstalled = "CADB0829";

    /// <summary>
    /// <c>ALTER</c> or <c>DROP EXTENSION</c> names an extension that is not installed in the database,
    /// or <c>CREATE TRIGGER</c> names a type whose extension is loaded but not installed there. Maps
    /// to HTTP 404.
    /// </summary>
    public const string ExtensionNotInstalled = "CADB0830";

    /// <summary>
    /// <c>CREATE</c> or <c>ALTER EXTENSION</c> needs an extension that its manifest's <c>Requires</c>
    /// lists and that is not installed in the database. Install the required extension first. Maps
    /// to HTTP 400.
    /// </summary>
    public const string ExtensionRequirementMissing = "CADB0831";

    /// <summary>
    /// <c>CREATE</c> or <c>ALTER EXTENSION</c> would install a function or a procedure whose name a
    /// different installed extension already defines. Names resolve per database, so two installed
    /// extensions cannot share one. Maps to HTTP 409.
    /// </summary>
    public const string ExtensionMemberConflict = "CADB0832";

    /// <summary>
    /// <c>DROP EXTENSION</c> is refused while another installed extension requires it, or while a
    /// column default, a CHECK constraint, a view, a materialized view or a trigger uses one of its
    /// members; <c>ALTER EXTENSION ... UPDATE</c> is refused when the target version lacks a member
    /// such an object uses. The message lists the dependent objects. Maps to HTTP 409.
    /// </summary>
    public const string ExtensionHasDependents = "CADB0833";

    /// <summary>
    /// A statement uses a member of an extension that is installed in the database, but this node
    /// does not load the installed build: no assembly with that extension name and version, or one
    /// whose SHA-256 differs from the installed record. Deploy the same file on every node. The node
    /// still serves every statement that does not use the extension. Maps to HTTP 503.
    /// </summary>
    public const string ExtensionNotLoadedOnNode = "CADB0834";

    /// <summary>
    /// In cluster mode, <c>CREATE</c> or <c>ALTER EXTENSION ... UPDATE</c> is refused because a live
    /// node does not load the target build (the same name, version and SHA-256). The message names
    /// the nodes. Deploy the file there and restart them, then run the statement again. Maps to HTTP
    /// 409.
    /// </summary>
    public const string ExtensionClusterMismatch = "CADB0835";

    /// <summary>
    /// A typed trigger's row class (<c>ICamusTrigger&lt;TRow&gt;</c>) does not fit the table: a property
    /// maps to a column the table lacks, a property's type cannot hold its column's values, or the
    /// class itself cannot be a row class. <c>CREATE TRIGGER</c> refuses with it, and so does the first
    /// DML on a node when the mapping no longer holds there (after an extension update, for example).
    /// The message lists every problem. Maps to HTTP 400.
    /// </summary>
    public const string TriggerRowMappingInvalid = "CADB0836";

    /// <summary>
    /// A node refused an operation because its key-value store is damaged: a checksum did not match, or
    /// a file is not what the manifest records. Kahuna answers <c>StorageCorrupt</c> and the node stops
    /// serving from that store. It is not retryable, unlike <see cref="TransactionMustRetry"/>: the same
    /// node gives the same answer until an operator repairs or replaces the store. A statement that got
    /// this error did not read a complete result, so it must not be treated as "no rows". Maps to HTTP 500
    /// and gRPC <c>DataLoss</c>.
    /// </summary>
    public const string StorageCorrupted = "CADB0837";

    /// <summary>
    /// The body of an inline function (<c>CREATE FUNCTION ... LANGUAGE csharp</c>) does not compile:
    /// the C# compiler reported errors, or the compile ran longer than
    /// <see cref="CamusDBOptions.InlineFunctionCompileTimeoutMs"/>. The message lists the compiler's
    /// diagnostics with their position in the body. Only the author of the statement gets them. Maps to
    /// HTTP 400.
    /// </summary>
    public const string InlineFunctionCompileFailed = "CADB0838";

    /// <summary>
    /// The body of an inline function, trigger or procedure uses a language form, a type or a member that it
    /// may not use, or its signature names a type or a parameter name that is not accepted. The message
    /// lists every finding with its position in the body. Maps to HTTP 400.
    /// </summary>
    public const string InlineFunctionRefused = "CADB0839";

    /// <summary>
    /// A call of an inline function or procedure, or a fire of an inline trigger, went over one of its budgets and was stopped: the time of one call
    /// (<see cref="CamusDBOptions.InlineFunctionCallTimeoutMs"/>), the memory it may allocate
    /// (<see cref="CamusDBOptions.InlineFunctionAllocationLimitBytes"/>), the size of one array
    /// (<see cref="CamusDBOptions.InlineFunctionArrayLimit"/>), the depth of its own calls, or the
    /// memory of the process. The statement fails and the node goes on. Maps to HTTP 400.
    /// </summary>
    public const string InlineFunctionBudgetExceeded = "CADB0840";

    /// <summary>
    /// A statement that creates an inline C# body was refused because its setting is off on this node, or
    /// because this build of the server has no compiler (the browser build). The settings are
    /// <see cref="CamusDBOptions.InlineFunctionsEnabled"/>, <see cref="CamusDBOptions.InlineTriggersEnabled"/>
    /// and <see cref="CamusDBOptions.InlineProceduresEnabled"/>. What exists still runs. Maps to HTTP 400.
    /// </summary>
    public const string InlineFunctionsDisabled = "CADB0841";

    /// <summary>
    /// <c>CREATE FUNCTION</c> names a function that exists (use <c>CREATE OR REPLACE</c>), or a name
    /// that a built-in function, an aggregate, a table function, an inline procedure or a member of an
    /// installed extension has. Functions of every kind share one name space. Maps to HTTP 409.
    /// </summary>
    public const string FunctionAlreadyExists = "CADB0842";

    /// <summary>
    /// <c>DROP FUNCTION</c>, <c>ALTER FUNCTION</c> or <c>SHOW CREATE FUNCTION</c> names an inline
    /// function that the database does not have. A call of a name that no function has keeps its own
    /// error. Maps to HTTP 404.
    /// </summary>
    public const string FunctionNotFound = "CADB0843";

    /// <summary>
    /// <c>DROP FUNCTION</c>, or a <c>CREATE OR REPLACE FUNCTION</c> that changes the parameter types or
    /// the result type, was refused because a column default, a CHECK constraint, a view, a
    /// materialized view, or the body of an inline trigger or procedure calls the function; or a replace that keeps
    /// the types but changes the body was refused because a CHECK constraint calls the function. The
    /// message lists them. Maps to HTTP 409.
    /// </summary>
    public const string FunctionHasDependents = "CADB0844";

    /// <summary>
    /// A statement used an inline function, trigger or procedure that this node cannot run: the node compiles the source
    /// itself, at the first call, and that compile failed here. The usual cause is a node on
    /// an older build, whose rules refuse a member the proposing node accepted. The message carries the
    /// reason. Other nodes are not affected, so the statement can run on one of them. The owner fixes it
    /// for every node: a new body for a function or a procedure (<c>CREATE OR REPLACE</c>), a new trigger for a
    /// trigger. A compile that ran out of time gives this code too, as on a busy host; the node then compiles
    /// again by itself at the first use after 30 seconds. Maps to HTTP 503.
    /// </summary>
    public const string InlineFunctionUnavailableOnNode = "CADB0845";

    /// <summary>
    /// The SQL of an inline trigger body runs with the rights of the user who created the trigger, and
    /// that user no longer exists, or the trigger has no owner because it was created while
    /// authentication was off. The statement that fired the trigger fails closed: nothing may run with
    /// rights nobody holds, and a trigger with no owner never borrows the writer's rights. Drop the
    /// trigger, or create it again under a current user. Maps to HTTP 403.
    /// </summary>
    public const string TriggerOwnerMissing = "CADB0846";

    /// <summary>
    /// A read at a snapshot timestamp was refused because the timestamp is older than the revision
    /// history the store still keeps. Revision retention removed history that the read could need, and
    /// no snapshot hold protected it, so Kahuna answers <c>SnapshotTooOld</c> instead of an absent key or
    /// an older value. The statement did not read a complete result, so it must not be treated as "no
    /// rows". The engine does not retry it, because a read at the same timestamp fails again. A new
    /// transaction reads at a newer timestamp and can succeed. An <c>AS OF SYSTEM TIME</c> read must use
    /// a timestamp inside the retention age (<c>kahuna.persistent_revision_retention_age_seconds</c>,
    /// which defaults to the PITR window). Maps to HTTP 409 and gRPC <c>FailedPrecondition</c>.
    /// </summary>
    public const string SnapshotTooOld = "CADB0847";

    /// <summary>
    /// A user ran more statements that compile inline C# than
    /// <c>max_inline_definitions_per_user_per_minute</c> allows: <c>CREATE [OR REPLACE] FUNCTION ...
    /// LANGUAGE csharp</c>, <c>CREATE [OR REPLACE] PROCEDURE ... LANGUAGE csharp</c> and <c>CREATE TRIGGER
    /// ... LANGUAGE csharp</c>. Each one compiles the body on the node that runs it, and every node compiles a
    /// changed function, trigger or procedure again, so the limit bounds how often one user can start that
    /// work. The statement did nothing; the message says when it can run again. Superusers are not limited.
    /// Maps to HTTP 429 and gRPC <c>RESOURCE_EXHAUSTED</c>.
    /// </summary>
    public const string InlineDefinitionRateExceeded = "CADB0848";

    /// <summary>
    /// A statement that changes data or schema ran in a read-only transaction. A transaction is
    /// read-only when it was started with the <c>ReadOnly</c> transaction mode, or after
    /// <c>SET TRANSACTION … READ ONLY</c>. This is PostgreSQL's <c>read_only_sql_transaction</c>
    /// (SQLSTATE 25006). Two groups of statements are refused:
    /// <list type="bullet">
    ///   <item>Statements that write rows: <c>INSERT</c> (with or without <c>ON CONFLICT</c>),
    ///   <c>UPSERT</c>, <c>INSERT … SELECT</c>, <c>UPDATE</c>, <c>DELETE</c>, and
    ///   <c>CREATE TABLE … AS</c>.</item>
    ///   <item>Statements that change state outside the transaction, which a rollback cannot undo:
    ///   schema DDL, <c>COMMENT ON</c>, <c>REFRESH MATERIALIZED VIEW</c>, <c>nextval()</c> and
    ///   <c>setval()</c>. These are refused only when the client asked for the read-only mode; the
    ///   snapshot that the server picks for an autocommit <c>SELECT</c> allows them.</item>
    /// </list>
    /// The statement is refused before it changes anything. As with any failed statement in an
    /// explicit transaction, the transaction can then only roll back
    /// (<see cref="TransactionRollbackOnly"/>). Maps to HTTP 400 and gRPC <c>FailedPrecondition</c>.
    /// </summary>
    public const string ReadOnlyTransaction = "CADB0849";

    /// <summary>
    /// A read in a branch database named a snapshot older than the fork of the branch.
    ///
    /// <para>A branch reads its own keys at the snapshot and each ancestor at the fork timestamp of
    /// that ancestor. The branch has no keys from before its fork, so a snapshot before the fork would
    /// return the rows the source held at the fork, which is a later point than the one the statement
    /// named. The statement is refused before it reads a row. A snapshot at or after the fork is
    /// allowed. To read the earlier state, run the read in the source database at that time. Maps to
    /// HTTP 400 and gRPC <c>FailedPrecondition</c>.</para>
    /// </summary>
    public const string SnapshotPrecedesBranchFork = "CADB0850";

    /// <summary>
    /// <c>CREATE PROCEDURE</c> names a procedure that exists (use <c>CREATE OR REPLACE</c>), or a name that a
    /// built-in function, an inline function, or a function, an aggregate, a table function or a procedure of
    /// an installed extension has. Inline procedures share one name space with all of them. Maps to HTTP 409
    /// and gRPC <c>ALREADY_EXISTS</c>.
    /// </summary>
    public const string ProcedureAlreadyExists = "CADB0851";

    /// <summary>
    /// The SQL of an inline procedure runs with the rights of the procedure's owner, and that user no longer
    /// exists, or the procedure has no owner because it was created while authentication was off. The
    /// <c>CALL</c> fails closed: a superuser who calls the procedure does not lend it their rights. A
    /// superuser can give the procedure a new owner with <c>ALTER PROCEDURE … OWNER TO</c>. Maps to HTTP 403
    /// and gRPC <c>PERMISSION_DENIED</c>.
    /// </summary>
    public const string ProcedureOwnerMissing = "CADB0852";

    /// <summary>
    /// A request names a schema edition that it cannot use: the edition does not exist, its migration is
    /// still starting, it was retired by a later edition, or it was rolled back. The message names the
    /// edition, its state, the time of its last state change and the current edition. Maps to HTTP 409 and
    /// gRPC <c>FAILED_PRECONDITION</c>: the request is valid, and the database is not in a state that
    /// accepts it.
    /// </summary>
    public const string EditionNotSelectable = "CADB0853";

    /// <summary>
    /// <c>BEGIN EDITION</c> names an edition that the database has or had. An edition name is never used
    /// again, so a client that still names a retired edition gets an error and not a different schema.
    /// Maps to HTTP 409 and gRPC <c>ALREADY_EXISTS</c>.
    /// </summary>
    public const string EditionAlreadyExists = "CADB0854";

    /// <summary>
    /// The statement needs no live migration, or a migration in another state: <c>BEGIN EDITION</c> while
    /// another migration is live, an ordinary schema change of a relation that the live migration changed,
    /// or a <c>COMPLETE</c> or <c>ROLLBACK</c> of an edition in the wrong state. Maps to HTTP 409 and gRPC
    /// <c>FAILED_PRECONDITION</c>.
    /// </summary>
    public const string EditionMigrationActive = "CADB0855";

    /// <summary>
    /// In cluster mode, a schema change is refused before it is proposed, because a node that answers runs an
    /// older build that cannot apply it. Such a node stops at a change it does not know and applies no later
    /// schema change of the database until it is upgraded. Today this guards <c>GRANT</c> and
    /// <c>REVOKE EXECUTE</c> for <c>PUBLIC</c>, and <c>CREATE</c>, <c>CREATE OR REPLACE</c>, <c>DROP</c> and
    /// <c>ALTER … OWNER TO</c> of an inline procedure, each as a statement and at the <c>COMMIT</c> of a transaction
    /// that holds one, and <c>BEGIN EDITION</c>, at the statement and at the <c>COMMIT</c> of its block. <c>BEGIN EDITION</c> is
    /// also refused while a node does not answer, because that node can run any build. The message names the
    /// nodes. Upgrade them, or bring them back, then run the statement again. Maps to HTTP 409 and gRPC
    /// <c>FAILED_PRECONDITION</c>.
    /// </summary>
    public const string NodeBuildTooOld = "CADB0856";

    /// <summary>
    /// During a schema edition migration, a write could not compute the <c>USING</c> or <c>DOWN USING</c>
    /// expression of a column that the edition of the write does not see: the expression failed (a division by
    /// zero, a failed cast), or its value breaks a rule of the column (its type, NOT NULL, a length bound or an
    /// integer width). The message names the clause, the edition, the table and the column, and for a failed
    /// expression the inner error. Also a request with no edition that gives a value to such a column through the
    /// new name of a renamed table: it writes as the previous edition, which computes the column. The write changes
    /// nothing. While the edition block that added the column is not committed, such a write stores NULL and
    /// succeeds; then the <c>COMMIT</c> of the block fails with this code and rolls the block back, and its message
    /// gives the failure of the write. Maps to HTTP 400 and gRPC <c>INVALID_ARGUMENT</c>: the values of the row are
    /// the cause.
    /// </summary>
    public const string ComputedColumnValueInvalid = "CADB0857";

    /// <summary>
    /// The deadline of an active schema edition passed, so the previous edition takes no requests: a request that
    /// names it, and a request with no edition, which uses the previous edition until the completion. The message
    /// names the two editions and the deadline. Select the new edition (<c>database@edition</c>), or give the
    /// edition a new deadline with <c>ALTER DATABASE … ALTER EDITION … SET (DEADLINE = …)</c>, which opens the
    /// previous edition again, or complete or roll back the edition. <c>SHOW EDITIONS</c> and the lifecycle
    /// statements still run with the database name alone, and an open transaction can still commit or roll back.
    /// Maps to HTTP 409 and gRPC <c>FAILED_PRECONDITION</c>.
    /// </summary>
    public const string EditionPreviousRefused = "CADB0858";

    /// <summary>
    /// <c>ALTER DATABASE … COMPLETE EDITION</c> found recent use of the previous edition: a statement that named it,
    /// or a statement that named no edition, in the last <c>edition_recent_use_ms</c> on any node, or a node that did
    /// not answer, so its use is not known. Those clients use the new edition after the completion. The message gives
    /// the counts and the time of the last statement. Move the clients, wait, or add <c>FORCE</c> to complete anyway.
    /// Maps to HTTP 409 and gRPC <c>FAILED_PRECONDITION</c>.
    /// </summary>
    public const string EditionInUse = "CADB0859";

    /// <summary>
    /// Returns the HTTP status that a REST endpoint sends for <paramref name="code"/>. A caller mistake
    /// maps to a 4xx status, a retryable conflict maps to 409, and a fault of the server maps to a 5xx
    /// status. A code with no entry maps to 500, so a new code is a server fault until it gets an
    /// entry.
    ///
    /// <para>Load balancers, proxies and HTTP retry middleware read only the status. A 500 tells them
    /// that the node failed: a load balancer can take a healthy node out of service during contention,
    /// and retry middleware can send a syntax error again. A client error or a conflict must therefore
    /// never fall through to 500. Clients still decide what to do from the code, because several codes
    /// share one status.</para>
    ///
    /// <para>Keep this map in step with <c>GrpcErrorMapper.GetGrpcStatus</c>: a code that gRPC reports
    /// as a caller error gets a 4xx status here. A code that some paths raise for a caller mistake and
    /// other paths raise for an internal fault, such as <see cref="UnknownType"/> or
    /// <see cref="TransactionAlreadyCompleted"/>, stays at 500, because a 4xx status for an internal
    /// fault hides it from the operator.</para>
    ///
    /// <para><see cref="DatabaseDoesntExist"/> is also the answer for a database the caller holds no
    /// grant on, so the two cases must keep one status: a different one would tell the caller that the
    /// name is registered.</para>
    /// </summary>
    public static int GetHttpStatus(string code) => code switch
    {
        InvalidInput => 400,
        DuplicateColumn => 400,
        SqlSyntaxError => 400,
        UnknownColumn => 400,
        NotNullViolation => 400,
        ValueTooLong => 400,
        SchemaLimitExceeded => 400,
        InvalidIndexExpression => 400,
        DatabaseNameReserved => 400,
        InvalidConfig => 400,
        DatabaseDoesntExist => 404,
        TableDoesntExist => 404,
        IndexDoesntExist => 404,
        UnknownKey => 404,
        DuplicateUniqueKeyValue => 409,
        DuplicatePrimaryKey => 409,
        DatabaseHasLiveDescendants => 409,

        // A retryable conflict: run the transaction again from BEGIN. 409 and not 503, because 503
        // tells a load balancer that the node is unavailable, and these codes come from contention.
        TransactionConflict => 409,
        TransactionMustRetry => 409,
        TransactionLifetimeExceeded => 409,

        BackupNotConfigured => 503,
        BackupChainInvalid => 422,
        BackupNeedsFullBackup => 409,
        RestorePointOutOfWindow => 422,
        BackupParentMissing => 404,
        BackupCorruptArtifact => 422,
        RestoreTargetConflict => 409,
        BackupExactCheckpointUnavailable => 409,
        BackupUnsupportedFormat => 422,
        BackupRetryableLeadershipLoss => 503,
        BackupCancelled => 499,
        RemoteRestoreDisabled => 403,
        BackupTopologyChanged => 503,
        BackupNotCoordinator => 421,
        BackupInsecureRoot => 500,
        TransactionMutationLimitExceeded => 400,
        AnalyzeRequiresNoPendingWrites => 400,
        CheckConstraintViolation => 400,
        ForeignKeyViolation => 409,
        ForeignKeyRestrictDelete => 409,
        ForeignKeyRestrictUpdate => 409,
        InvalidForeignKeyDefinition => 400,
        ForeignKeyCycle => 400,
        NumericValueOutOfRange => 400,
        IntegerValueOutOfRange => 400,
        FloatValueOutOfRange => 400,
        InvalidJsonText => 400,
        JsonNestingTooDeep => 400,
        JsonbValueTooLarge => 400,
        MalformedVector => 400,
        VectorDimensionMismatch => 400,
        InvalidVectorValue => 400,
        StatementTooDeeplyNested => 400,
        ColumnStorageNotApplicable => 400,
        InvalidAsOfSystemTime => 400,
        CommentTooLong => 400,
        UnsupportedAuthPlugin => 400,
        InvalidPrivilege => 400,
        InsecureTransport => 400,
        AuthenticationFailed => 401,
        InsufficientPrivilege => 403,
        OrphanNotFound => 404,
        UserDoesNotExist => 404,
        UnknownPreparedStatement => 404,
        ViewDoesntExist => 404,
        ViewNotUpdatable => 400,
        ViewColumnNotUpdatable => 400,
        ViewCheckOptionViolated => 400,
        ViewRecursionDetected => 400,
        CannotChangeViewShape => 400,
        MaterializedViewNotPopulated => 400,
        ViewAlreadyExists => 409,
        DependentObjectsExist => 409,
        RefreshAlreadyInProgress => 409,
        FeatureNotSupported => 501,
        ConcurrentSchemaChange => 409,
        SequenceUnavailable => 503,
        SequenceAlreadyExists => 409,
        SequenceDoesntExist => 404,
        SequenceExhausted => 400,
        InvalidSequenceDefinition => 400,
        SequenceValueNotYetDefined => 400,
        SequenceCallNotAllowedHere => 400,
        SequenceInUse => 409,
        InsufficientDiskSpace => 507,
        SpillLimitExceeded => 507,
        ReturningResultTooLarge => 400,
        ResultSetTooLarge => 400,
        RecursiveQueryLimitExceeded => 400,
        TableFunctionRowLimitExceeded => 400,
        StatementTimeout => 400,
        ViewComplexityLimitExceeded => 400,
        TooManyTablesInStatement => 400,
        StatementTooLarge => 413,
        ConcurrencyLimitExceeded => 503,
        QueryNotFound => 404,
        QueryNotCancellable => 409,
        QueryOwnerUnreachable => 503,
        QueryCancelled => 409,
        TransactionKilled => 409,
        TransactionNotFound => 404,
        TransactionOwnerUnreachable => 503,
        TransactionKillPending => 409,
        TransactionKillRollbackFailed => 500,
        LockNotAvailable => 409,
        SnapshotPrecedesContentsGeneration => 400,
        StatementNotAllowedInTransaction => 400,
        BranchSnapshotProtectionLost => 410,
        PreparedStatementLimitExceeded => 429,
        DatabaseAlreadyExists => 409,
        TableAlreadyExists => 409,
        UserAlreadyExists => 409,
        TooManyAuthAttempts => 429,
        ExtensionFunctionFailed => 400,
        ExtensionValueOutOfRange => 400,
        ExtensionAssemblyRefused => 500,
        TriggerTypeNotFound => 400,
        TriggerTypeAmbiguous => 400,
        TriggerTypeInvalid => 400,
        TriggerAlreadyExists => 409,
        TriggerNotFound => 404,
        TriggerTargetInvalid => 400,
        TriggerBindingMismatch => 503,
        TriggerFailed => 400,
        ExtensionNestingTooDeep => 400,
        ExtensionStatementRefused => 400,
        ProcedureNotFound => 404,
        ProcedureFailed => 400,
        ExtensionCaughtSqlError => 400,
        TransactionRollbackOnly => 409,
        TriggerMutationConflict => 409,
        TriggerQueueTooLarge => 400,
        ExtensionNotAvailable => 400,
        ExtensionAlreadyInstalled => 409,
        ExtensionNotInstalled => 404,
        ExtensionRequirementMissing => 400,
        ExtensionMemberConflict => 409,
        ExtensionHasDependents => 409,
        ExtensionNotLoadedOnNode => 503,
        ExtensionClusterMismatch => 409,
        TriggerRowMappingInvalid => 400,
        InlineFunctionCompileFailed => 400,
        InlineFunctionRefused => 400,
        InlineFunctionBudgetExceeded => 400,
        InlineFunctionsDisabled => 400,
        FunctionAlreadyExists => 409,
        FunctionNotFound => 404,
        FunctionHasDependents => 409,
        InlineFunctionUnavailableOnNode => 503,
        TriggerOwnerMissing => 403,
        SnapshotTooOld => 409,
        InlineDefinitionRateExceeded => 429,
        ReadOnlyTransaction => 400,
        SnapshotPrecedesBranchFork => 400,
        ProcedureAlreadyExists => 409,
        ProcedureOwnerMissing => 403,
        EditionNotSelectable => 409,
        EditionAlreadyExists => 409,
        EditionMigrationActive => 409,
        NodeBuildTooOld => 409,
        ComputedColumnValueInvalid => 400,
        EditionPreviousRefused => 409,
        EditionInUse => 409,
        _ => 500

    };
}
