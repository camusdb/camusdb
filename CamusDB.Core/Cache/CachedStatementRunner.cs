/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// Runs one <c>SELECT</c> that has a <c>{cache=name}</c> hint: returns its rows from the result cache, or runs it and
/// stores its rows. The result of the whole statement is the entry, so the shape of the statement does not matter: a
/// join, a derived table, a <c>WITH</c> query, a set operation, a view and a subquery all use this class.
///
/// <para><b>Which reads can use the cache.</b> Only the autocommit <c>SELECT</c>, which reads the current committed
/// state. The server makes its transaction for that one statement, with no Kahuna identity. A statement of an explicit
/// transaction reads live at every isolation level, also when the transaction is read-only. So does a statement that
/// calls a volatile function or reads the past (<see cref="ResultCacheEligibility"/>).</para>
///
/// <para><b>Privileges.</b> The bind checks them, and a hit has no bind. The relations and the views of the statement
/// are therefore opened and checked before each probe (<see cref="StatementRelations"/>), with the same error.</para>
///
/// <para><b>The key.</b> Everything that decides the rows: the whole statement tree with its views expanded, the typed
/// parameters, the id, schema version and contents generation of each relation in the order of the tree, the index
/// that each index hint finds, the stamp of the installed functions, and the options of the hint. The shape id is not
/// in it, because it leaves the literals out.</para>
///
/// <para><b>A miss.</b> The bind already runs the uncorrelated subqueries and gives their values to the plan. The
/// capture of the dependencies therefore begins before the bind and ends with the last row
/// (<see cref="MissCursor"/>). An autocommit statement takes a new snapshot first. The one it has can be older than a
/// commit that is already fenced, and the entry would be refused for that commit.</para>
///
/// <para><b>Writes of other nodes.</b> A miss asks for a watch on each table before it takes the snapshot
/// (<see cref="IQueryResultCache.WatchTablesAsync"/>). From then on a write of another node evicts the entry too.</para>
///
/// <para><b>An attempt that is dropped.</b> <c>ConsistentSelectCursor</c> runs a statement again when a schema change
/// ran across it. Each attempt has its own instance of this class. A dropped attempt stores nothing and releases its
/// single flight, and the next one writes every field of the metadata again.</para>
///
/// <para><b>Single flight.</b> Callers with one key wait for the first of them, for a limited time. They get a signal
/// and never its rows: a write can commit between the store and the signal, so a caller that wakes makes the same
/// probe as every other reader.</para>
/// </summary>
internal sealed class CachedStatementRunner
{
    private readonly DatabaseDescriptor database;

    private readonly NodeAst tree;

    private readonly HintedStatement statement;

    private readonly ExecuteSQLTicket ticket;

    private readonly KvTransaction tx;

    private readonly QueryBinder binder;

    private readonly CamusDBOptions options;

    /// <summary>
    /// Runs the statement with no cache and gives its output columns to the holder before it returns the rows.
    /// </summary>
    private readonly Func<QuerySchemaHolder?, Task<IAsyncEnumerable<QueryResultRow>>> runLive;

    /// <summary>The outcome of the statement, for the response; or null when the caller does not report it.</summary>
    internal CacheMetadataHolder? Metadata { get; init; }

    /// <summary>The output columns of the statement, for the response; or null when the caller does not need them.</summary>
    internal QuerySchemaHolder? Columns { get; init; }

    /// <summary>True for <c>SELECT … FOR UPDATE</c>. A hit would return rows that it did not lock.</summary>
    internal bool LocksRows { get; init; }

    /// <summary>
    /// True when the server took the snapshot of the transaction for this statement alone, so a miss can move it. An
    /// earlier statement of the same transaction can have an open cursor, which reads at the snapshot to its end.
    /// </summary>
    internal bool OwnsSnapshot { get; init; }

    /// <summary>
    /// Answers whether the attempt that this instance runs met a schema change, so its rows must not be stored; or
    /// null for a statement that runs once.
    /// </summary>
    internal Func<bool>? AttemptIsDropped { get; init; }

    /// <summary>True when a probe found an entry that was out of date, and removed it.</summary>
    private bool foundStaleEntry;

    internal CachedStatementRunner(
        DatabaseDescriptor database, NodeAst tree, HintedStatement statement, ExecuteSQLTicket ticket, QueryBinder binder,
        CamusDBOptions options, Func<QuerySchemaHolder?, Task<IAsyncEnumerable<QueryResultRow>>> runLive)
    {
        this.database = database;
        this.tree = tree;
        this.statement = statement;
        this.ticket = ticket;
        this.binder = binder;
        this.options = options;
        this.runLive = runLive;
        tx = ticket.TxnState;
    }

    private CacheHintOptions Hint => statement.Hint;

    /// <summary>Returns the rows of the statement, from the cache or from a run.</summary>
    internal async Task<IAsyncEnumerable<QueryResultRow>> RunAsync()
    {
        if (FindBypassReason() is var bypass and not QueryCacheBypassReason.None)
            return await BypassAsync(bypass).ConfigureAwait(false);

        IQueryResultCache cache = database.Cache!;
        CancellationToken ct = ticket.CancellationToken;

        List<TableDescriptor> tables = await statement.Relations.OpenAsync(database, binder, tx).ConfigureAwait(false);
        string fingerprint = FingerprintOf(tables);

        if (await ProbeAsync(cache, fingerprint, ct).ConfigureAwait(false) is { } hit)
            return Serve(hit);

        // The validation of a strict entry compares commit times with the snapshot of its rows. A read of the latest
        // values has no snapshot, so an entry made from it is never valid.
        if (Hint.IsStrict && tx.QueryReadView.Timestamp.IsNull())
            return await BypassAsync(QueryCacheBypassReason.None).ConfigureAwait(false);

        SingleFlightSlot flight = cache.EnterSingleFlight(fingerprint);

        if (!flight.IsOwner)
        {
            if (await flight.WaitAsync(options.QueryResultCacheSingleFlightWaitMs, ct).ConfigureAwait(false)
                && await ProbeAsync(cache, fingerprint, ct).ConfigureAwait(false) is { } shared)
                return Serve(shared);

            // A wait that ended with no signal can mean a cursor that nobody reads and nobody closes.
            flight = cache.TakeOverSingleFlight(flight);
        }

        try
        {
            return await RunMissAsync(cache, fingerprint, tables, flight).ConfigureAwait(false);
        }
        catch
        {
            cache.ExitSingleFlight(flight, published: false);
            throw;
        }
    }

    private QueryCacheBypassReason FindBypassReason()
    {
        if (ResultCacheEligibility.BypassReasonOf(tree) is var reason and not QueryCacheBypassReason.None)
            return reason;

        // A server-made transaction for one SELECT has no Kahuna transaction. An explicit transaction has one, also
        // when it is read-only.
        if (LocksRows || !tx.IsReadOnly || tx.TransactionId != HLCTimestamp.Zero)
            return QueryCacheBypassReason.InTransaction;

        return database.Cache is null ? QueryCacheBypassReason.CacheDisabled : QueryCacheBypassReason.None;
    }

    private Task<IAsyncEnumerable<QueryResultRow>> BypassAsync(QueryCacheBypassReason reason)
    {
        Report(QueryCacheStatus.Bypass, reason);
        return runLive(Columns);
    }

    private string FingerprintOf(List<TableDescriptor> tables)
    {
        List<(string TableId, int SchemaVersion, long ContentsGeneration)> relations = new(tables.Count);

        foreach (TableDescriptor table in tables)
            relations.Add((table.Id, table.Schema.Version, table.Schema.ContentsGeneration));

        return ResultFingerprintBuilder.Build(
            database.Id, Hint.CacheName, statement.ValueHash, ticket.Parameters, relations, Hint, database.Schema.CallableStamp,
            statement.Relations.ResolveIndexHints(tables));
    }

    /// <summary>
    /// Returns the entry of <paramref name="fingerprint"/> when it can still be served. Removes it when it cannot, so
    /// the next reader does not check it again. A strict entry is compared with the stored keys. Any other entry is
    /// compared with the schema of this node: this finds the entry of a run that stored it after a schema change
    /// removed the older ones.
    /// </summary>
    private async ValueTask<CachedQueryResult?> ProbeAsync(IQueryResultCache cache, string fingerprint, CancellationToken ct)
    {
        if (await cache.TryGetWithDepsAsync(database.Id, Hint.CacheName, fingerprint, ct).ConfigureAwait(false) is not { } entry)
            return null;

        bool valid = entry.Result.HintIsStrict
            ? await StrictValidator.ValidateAsync(entry.Result, entry.Deps, database, database.Kahuna.Kahuna, ct).ConfigureAwait(false)
            : StrictValidator.SchemaDepsCurrent(entry.Deps, database);

        if (valid)
            return entry.Result;

        cache.InvalidateEntry(database.Id, Hint.CacheName, fingerprint);
        foundStaleEntry = true;
        return null;
    }

    private IAsyncEnumerable<QueryResultRow> Serve(CachedQueryResult entry)
    {
        Columns?.Schema = entry.Columns ?? [];

        Report(QueryCacheStatus.Hit, QueryCacheBypassReason.None, entry);
        return entry.Rows.ToAsyncEnumerable();
    }

    private async ValueTask<IAsyncEnumerable<QueryResultRow>> RunMissAsync(
        IQueryResultCache cache, string fingerprint, List<TableDescriptor> tables, SingleFlightSlot flight)
    {
        // Before the snapshot, because the watch of a table reports nothing that this node applied before it.
        await cache.WatchTablesAsync(database.Id, RowKeySpacesOf(tables), ticket.CancellationToken).ConfigureAwait(false);

        if (OwnsSnapshot)
            database.Transactions.RefreshStatementLocalSnapshot(tx, database.SchemaSnapshotFloor);

        HLCTimestamp snapshot = tx.QueryReadView.Timestamp;
        QueryDependencyCollector collector = new(cache.PublishGate, snapshot, options, Hint.IsStrict);

        // Each read takes the fence of its table. The tables that the statement names take it here, before the run,
        // so a write that is in progress is found while there is still no work to waste on an entry.
        foreach (TableDescriptor table in tables)
            collector.TouchTable(table.Store);

        // EVICT CACHE is a write to the markers of the database, so it also refuses the result of a run that began
        // before it.
        collector.TouchTable(MetaKeys.CacheEvictionKeyPrefix(database.Id));

        if (collector.SawWriteInProgress)
        {
            cache.ExitSingleFlight(flight, published: false);
            return await BypassAsync(QueryCacheBypassReason.InFlightWrite).ConfigureAwait(false);
        }

        tx.BeginDependencyCapture(collector);

        try
        {
            QuerySchemaHolder columns = Columns ?? new QuerySchemaHolder();
            IAsyncEnumerable<QueryResultRow> rows = await runLive(columns).ConfigureAwait(false);

            CachedQueryResult pending = new(
                Hint.CacheName, database.Id, Rows: [], fingerprint, CachedAt: snapshot, QueryCacheStatus.Miss,
                Hint.TtlMs, Hint.IsStrict, Columns: columns.Schema);

            return new MissCursor(this, cache, collector, flight, pending, rows);
        }
        catch
        {
            tx.EndDependencyCapture(collector);
            throw;
        }
    }

    private static List<string> RowKeySpacesOf(List<TableDescriptor> tables)
    {
        List<string> keyspaces = new(tables.Count);

        foreach (TableDescriptor table in tables)
            keyspaces.Add(table.Store.RowKeySpace);

        return keyspaces;
    }

    private void Report(QueryCacheStatus status, QueryCacheBypassReason reason, CachedQueryResult? served = null)
    {
        Metadata?.Set(
            Hint.CacheName, status, reason, served?.CachedAt,
            served is { CreatedAtMs: not 0 } ? Environment.TickCount64 - served.CreatedAtMs : null,
            served?.SeesEveryWrite);

        ServerDiagnostics.RecordQueryCache(CacheMetadataHolder.ToStatusString(status), CacheMetadataHolder.ToBypassReasonString(reason));
    }

    /// <summary>
    /// The rows of a miss. After the last row it stores the entry, releases the single flight and reports the outcome.
    /// It is read once.
    ///
    /// <para><b>A cursor that nobody reads.</b> The capture and the single flight begin when the statement is planned,
    /// before the caller has the cursor. An attempt that is dropped before its first row is never read, so its owner
    /// calls <see cref="DisposeAsync"/>, which ends both and stores nothing. A caller that does neither, for example
    /// after a failed write of the response header, leaves the flight until the next waiter takes it over
    /// (<see cref="IQueryResultCache.TakeOverSingleFlight"/>).</para>
    /// </summary>
    private sealed class MissCursor(
        CachedStatementRunner runner, IQueryResultCache cache, QueryDependencyCollector collector, SingleFlightSlot flight,
        CachedQueryResult pending, IAsyncEnumerable<QueryResultRow> rows) : IAsyncEnumerable<QueryResultRow>, IAsyncDisposable
    {
        private int ended;

        public async IAsyncEnumerator<QueryResultRow> GetAsyncEnumerator(CancellationToken cancellationToken = default)
        {
            CachedQueryRunner drain = new(cache, pending, collector, runner.options, cancellationToken);

            try
            {
                await foreach (QueryResultRow row in drain.DrainAsync(rows).ConfigureAwait(false))
                    yield return row;
            }
            finally
            {
                await EndAsync(drain).ConfigureAwait(false);
            }
        }

        public ValueTask DisposeAsync() => EndAsync(drain: null);

        private async ValueTask EndAsync(CachedQueryRunner? drain)
        {
            if (Interlocked.Exchange(ref ended, 1) != 0)
                return;

            bool published = false;

            try
            {
                runner.tx.EndDependencyCapture(collector);

                // The attempt that follows a dropped one stores the entry and reports the outcome.
                if (drain is null || runner.AttemptIsDropped is { } isDropped && isDropped())
                    return;

                (QueryCacheStatus status, QueryCacheBypassReason reason) = await drain.FinalizeAsync().ConfigureAwait(false);
                published = status == QueryCacheStatus.Miss;

                // An entry that was out of date is reported as such also when the new rows were not stored. Bypass
                // means that the run did not end, so no result was served.
                if (runner.foundStaleEntry && status != QueryCacheStatus.Bypass)
                    status = QueryCacheStatus.StaleRevalidated;

                runner.Report(status, reason);
            }
            finally
            {
                cache.ExitSingleFlight(flight, published);
            }
        }
    }
}
