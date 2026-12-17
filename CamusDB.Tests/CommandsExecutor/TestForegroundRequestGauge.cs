/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Threading.Tasks;

using CamusDB.App.Services;
using Microsoft.AspNetCore.Http;
using NUnit.Framework;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>The load signal of the background work counts each HTTP data request, and counts it once.</summary>
[TestFixture]
public sealed class TestForegroundRequestGauge
{
    private static async Task<(int During, int After)> CountAsync(string path)
    {
        ForegroundRequestGauge gauge = new();
        int during = -1;

        ForegroundRequestGaugeMiddleware middleware = new(
            _ =>
            {
                during = gauge.InFlight;
                return Task.CompletedTask;
            },
            gauge);

        DefaultHttpContext context = new();
        context.Request.Path = path;
        await middleware.Invoke(context);

        return (during, gauge.InFlight);
    }

    [TestCase("/execute-sql-query")]
    [TestCase("/execute-sql-query-stream")]
    [TestCase("/execute-sql-non-query")]
    [TestCase("/execute-sql-ddl")]
    [TestCase("/insert")]
    [TestCase("/INSERT/")]
    [TestCase("/update")]
    [TestCase("/delete")]
    [TestCase("/query")]
    [TestCase("/query-by-id")]
    [TestCase("/start-transaction")]
    [TestCase("/commit-transaction")]
    [TestCase("/rollback-transaction")]
    public async Task DataRequestCountsOnceWhileItRuns(string path) =>
        Assert.That(await CountAsync(path), Is.EqualTo((1, 0)));

    [TestCase("/")]
    [TestCase("/health")]
    [TestCase("/login")]
    [TestCase("/inserted")]
    [TestCase("/v1/cluster/health")]
    public async Task OtherRequestDoesNotCount(string path) =>
        Assert.That(await CountAsync(path), Is.EqualTo((0, 0)));
}
