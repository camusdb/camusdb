/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.Extensions.Inline;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// A node whose first compile of a stored body does not stop at the time limit, as on a host with a CPU
/// spike at the first fire after a restart. The statements fail while the compile cannot end, and they work
/// again afterwards with no restart and no DDL. The compile is held by a test hook in the compile thread, at
/// a place where the compiler does not look at its cancelled token.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestInlineCompileRetry : InlineFunctionTestBase
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => base.ConfigureOptions(defaults) with
    {
        InlineFunctionCompileTimeoutMs = 5_000,
        InlineFunctionCompileConcurrency = 2,
    };

    [TestCase(
        "CREATE TRIGGER slow ON posts BEFORE INSERT LANGUAGE csharp AS $$ NEW!.price = 42; $$",
        "INSERT INTO posts (id) VALUES (1)",
        TestName = "ATriggerWhoseCompileDidNotStop_FiresAgain_WithNoRestart")]
    [TestCase(
        "CREATE FUNCTION slow(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n + 1; $$",
        "INSERT INTO posts (id, price) VALUES (1, slow(41))",
        TestName = "AFunctionWhoseCompileDidNotStop_RunsAgain_WithNoRestart")]
    [TestCase(
        "CREATE PROCEDURE slow() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"INSERT INTO posts (id, price) VALUES (1, 42)\"); $$",
        "CALL slow()",
        TestName = "AProcedureWhoseCompileDidNotStop_RunsAgain_WithNoRestart")]
    public async Task ACompileThatDidNotStop_IsTriedAgain(string create, string use)
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, db, "CREATE TABLE posts (id INT64 PRIMARY KEY, price INT64)");
        await ExecDdl(executor, db, "CREATE TABLE other_rows (id INT64 PRIMARY KEY)");

        // All DDL comes before the failure: a new function changes what a trigger is compiled against, and
        // the trigger would then compile again for that reason.
        await ExecDdl(executor, db, "CREATE FUNCTION other(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n * 2; $$");
        await ExecDdl(executor, db, create);

        InlineFunctionCompiler compiler = executor.InlineFunctions.CompilerForTesting;
        executor.InlineFunctions.BusyRetryMsForTesting = 0; // each use after a failure tries again

        using ManualResetEventSlim gate = new(false);
        int compiles = 0;

        compiler.CompileStageForTesting = name =>
        {
            if (name == "slow" && Interlocked.Increment(ref compiles) == 1)
                gate.Wait(60_000);
        };

        try
        {
            CamusDBException first = Assert.ThrowsAsync<CamusDBException>(() => ExecNonQuery(executor, db, use))!;
            Assert.AreEqual(CamusDBErrorCodes.InlineFunctionUnavailableOnNode, first.Code, first.Message);
            StringAssert.Contains("the compiler did not stop", first.Message);
            Assert.AreEqual(1, compiler.AbandonedCompilations);

            // The first compile still runs. The next try fails at once and leaves the other slot free.
            CamusDBException second = Assert.ThrowsAsync<CamusDBException>(() => ExecNonQuery(executor, db, use))!;
            Assert.AreEqual(CamusDBErrorCodes.InlineFunctionUnavailableOnNode, second.Code, second.Message);
            StringAssert.Contains("still runs", second.Message);
            Assert.AreEqual(1, Volatile.Read(ref compiles));

            await ExecNonQuery(executor, db, "INSERT INTO other_rows (id) VALUES (other(4))");
            Assert.AreEqual(8, await Number(executor, db, "SELECT id FROM other_rows"));

            Assert.AreEqual(0, await Number(executor, db, "SELECT COUNT(*) FROM posts"), "the failed statements wrote nothing");
        }
        finally
        {
            gate.Set();
        }

        await UntilItRuns(() => ExecNonQuery(executor, db, use));

        Assert.AreEqual(42, await Number(executor, db, "SELECT price FROM posts WHERE id = 1"));
        Assert.AreEqual(2, Volatile.Read(ref compiles), "the second compile ended well");
        Assert.AreEqual(1, compiler.AbandonedCompilations);
    }

    /// <summary>Runs the statement until this node can run the body: the thread of the first compile needs a moment to end.</summary>
    private static async Task UntilItRuns(Func<Task> statement)
    {
        Stopwatch watch = Stopwatch.StartNew();

        while (true)
        {
            try
            {
                await statement();
                return;
            }
            catch (CamusDBException failed) when (failed.Code == CamusDBErrorCodes.InlineFunctionUnavailableOnNode && watch.ElapsedMilliseconds < 30_000)
            {
                await Task.Delay(20);
            }
        }
    }
}
