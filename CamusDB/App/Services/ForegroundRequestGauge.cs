
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.AspNetCore.Http;

namespace CamusDB.App.Services;

/// <summary>
/// Counts in-flight foreground SQL/API requests. This is the load signal for background work
/// (auto-analyze and the row-level TTL sweep).
///
/// <para>It counts each request to a data endpoint for its full lifetime, including result streaming,
/// whether the request runs in an explicit transaction, in an autocommit one, or in none. It is the whole
/// signal: the transactions of <see cref="HttpTransactionCoordinator"/> must not be added to it, because a
/// write or a statement of an explicit transaction would then count twice. An explicit transaction
/// between two statements is not counted. It uses no CPU and no disk.</para>
/// </summary>
public sealed class ForegroundRequestGauge
{
    private int inFlight;

    /// <summary>Number of foreground data requests currently executing on this node.</summary>
    public int InFlight => Volatile.Read(ref inFlight);

    internal void Increment() => Interlocked.Increment(ref inFlight);
    internal void Decrement() => Interlocked.Decrement(ref inFlight);
}

/// <summary>
/// Middleware that maintains <see cref="ForegroundRequestGauge"/> for the duration of each request to
/// a data endpoint: paths beginning <c>/execute</c>, e.g. <c>/execute-sql-query</c>, and the endpoints of
/// <see cref="DataPaths"/>. Non-data requests (Razor pages, static assets, health checks) are ignored so
/// the gauge reflects DB load rather than incidental HTTP traffic.
/// </summary>
public sealed class ForegroundRequestGaugeMiddleware
{
    /// <summary>The data endpoints whose path does not begin with <c>/execute</c>.</summary>
    private static readonly PathString[] DataPaths =
    [
        "/insert", "/update", "/delete", "/query", "/query-by-id",
        "/start-transaction", "/commit-transaction", "/rollback-transaction",
    ];

    private readonly RequestDelegate next;
    private readonly ForegroundRequestGauge gauge;

    public ForegroundRequestGaugeMiddleware(RequestDelegate next, ForegroundRequestGauge gauge)
    {
        this.next = next;
        this.gauge = gauge;
    }

    public async Task Invoke(HttpContext context)
    {
        if (!IsDataRequest(context.Request.Path))
        {
            await next(context).ConfigureAwait(false);
            return;
        }

        gauge.Increment();
        try
        {
            await next(context).ConfigureAwait(false);
        }
        finally
        {
            gauge.Decrement();
        }
    }

    private static bool IsDataRequest(PathString path)
    {
        if (path.Value is string value && value.StartsWith("/execute", StringComparison.OrdinalIgnoreCase))
            return true;

        foreach (PathString dataPath in DataPaths)
        {
            // Compares whole segments, so "/query" does not match "/query-by-id".
            if (path.StartsWithSegments(dataPath, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }
}
