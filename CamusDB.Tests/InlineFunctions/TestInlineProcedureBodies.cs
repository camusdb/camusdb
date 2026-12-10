/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Extensions;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// The pipeline of an inline procedure body with no database: the check of <c>CREATE PROCEDURE</c>
/// (<see cref="InlineFunctionRuntime.ValidateProcedure"/>), then compile, load and run through
/// <see cref="InlineFunctionRuntime.AcquireProcedure"/> and <see cref="InlineFunctionRuntime.RunProcedureAsync"/>,
/// against a fake session. What the body can do, what it cannot do, and the budgets with <c>await</c> in the
/// body. Each run is on a thread with a 1.5 MB stack, the smallest stack a pool thread of the server has, so
/// a recursion must end as a budget error there and not end the process.
/// </summary>
[TestFixture]
public sealed class TestInlineProcedureBodies
{
    private const int TimeoutMs = 200;

    private InlineFunctionRuntime runtime = null!;

    /// <summary>A runtime where only the memory or the stack can end a run, also on a slow machine.</summary>
    private InlineFunctionRuntime budgetRuntime = null!;

    [OneTimeSetUp]
    public void CreateRuntimes()
    {
        runtime = new InlineFunctionRuntime(WithTimeout(TimeoutMs), logger: null);
        budgetRuntime = new InlineFunctionRuntime(WithTimeout(60_000), logger: null);
    }

    private static CamusDBOptions WithTimeout(int callTimeoutMs) => CamusDBOptions.Default with
    {
        InlineProceduresEnabled = true,
        InlineFunctionCallTimeoutMs = callTimeoutMs,
        InlineFunctionAllocationLimitBytes = 4 * 1024 * 1024,
        InlineFunctionArrayLimit = 10_000,
    };

    [OneTimeTearDown]
    public void DisposeRuntimes()
    {
        runtime.Dispose();
        budgetRuntime.Dispose();
    }

    private static InlineFunctionDefinition Function(string name, ColumnType returns) => new()
    {
        Name = name,
        Source = "return default;",
        SourceSha256 = InlineFunctionRuntime.SourceHash("return default;"),
        ReturnType = returns,
        Parameters = [new InlineFunctionParameter { Name = "s", Type = ColumnType.String }],
        LanguageVersion = InlineFunctionRuntime.LanguageVersion,
        RuleRevision = InlineFunctionAllowList.Revision,
    };

    /// <summary>The functions of the database: <c>slugify(s STRING) RETURNS STRING</c>, and one with the name of a class.</summary>
    private static readonly Dictionary<string, InlineFunctionDefinition> Functions = new(StringComparer.OrdinalIgnoreCase)
    {
        ["slugify"] = Function("slugify", ColumnType.String),
        ["Math"] = Function("Math", ColumnType.Integer64),
    };

    /// <summary>The procedure <c>pr(id INT64, title STRING)</c> with the body given.</summary>
    private static InlineProcedureDefinition Record(string body) => new()
    {
        Name = "pr",
        Source = body,
        SourceSha256 = InlineFunctionRuntime.SourceHash(body),
        Parameters =
        [
            new InlineFunctionParameter { Name = "id", Type = ColumnType.Integer64 },
            new InlineFunctionParameter { Name = "title", Type = ColumnType.String },
        ],
        LanguageVersion = InlineFunctionRuntime.LanguageVersion,
        RuleRevision = InlineFunctionAllowList.Revision,
    };

    /// <summary>The compile input of the body, with the functions that the check of <c>CREATE PROCEDURE</c> found.</summary>
    private InlineProcedureSource Source(string body, Dictionary<string, InlineFunctionDefinition>? functions = null) =>
        InlineProcedureSource.For(Record(body), References(body, functions).Functions);

    private InlineProcedureReferences References(string body, Dictionary<string, InlineFunctionDefinition>? functions = null) =>
        runtime.ValidateProcedure(Record(body), functions ?? Functions, default);

    /// <summary>The error <c>CREATE PROCEDURE</c> gives for <paramref name="body"/>.</summary>
    private CamusDBException Refusal(string body) => Assert.Catch<CamusDBException>(() => References(body))!;

    /// <summary>Runs <paramref name="body"/> once on a 1.5 MB thread, as a <c>CALL</c> does after the bind. Throws what the run throws.</summary>
    private FakeSession Run(string body, long? id = 1, string? title = "a", FakeSession? session = null, InlineFunctionRuntime? on = null)
    {
        InlineFunctionRuntime runtime = on ?? this.runtime;
        InlineProcedureSource source = Source(body);
        InlineFunctionUnit unit = runtime.AcquireProcedure(source, "probe.pr");

        try
        {
            if (unit.Procedure is null)
                throw unit.Failure!;

            Func<object?[], object?>[] stubs = source.Functions.Select<InlineFunctionDefinition, Func<object?[], object?>>(_ => args => "slug:" + (string?)args[0]).ToArray();
            FakeSession sql = session ?? new FakeSession();
            Exception? failure = null;

            Thread thread = new(() =>
            {
                try
                {
                    runtime.RunProcedureAsync(unit.Procedure, stubs, "pr", [id, title], sql).GetAwaiter().GetResult();
                }
                catch (Exception ex)
                {
                    failure = ex;
                }
            }, maxStackSize: 1536 * 1024);

            thread.Start();
            thread.Join();

            if (failure is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();

            return sql;
        }
        finally
        {
            runtime.Release(unit, "probe.pr");
        }
    }

    /// <summary>Runs a body that gives one value to the session, and returns the value.</summary>
    private object? Value(string expression, long? id = 1, string? title = "a") =>
        Run($"await Sql.Set(\"v\", {expression}).ExecuteAsync(\"INSERT INTO x (v) VALUES (@v)\");", id, title).Parameters.Single()["v"];

    private void Stopped(string body, string reason, FakeSession? session = null, InlineFunctionRuntime? on = null)
    {
        CamusDBException stopped = Assert.Throws<CamusDBException>(() => Run(body, session: session, on: on))!;

        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionBudgetExceeded, stopped.Code, stopped.Message);
        StringAssert.Contains("Procedure 'pr'", stopped.Message);
        StringAssert.Contains(reason, stopped.Message);
    }

    // ── accepted bodies ───────────────────────────────────────────────────────

    [Test]
    public void TheBody_SeesItsParametersTheNameAndTheFunctionsItCalls()
    {
        Assert.AreEqual("2:slug:T/pr", Value("$\"{id}:{slugify(title)}/{ProcedureName}\"", 2, "T"));
        Assert.AreEqual("-:-", Value("(id?.ToString() ?? \"-\") + \":\" + (title ?? \"-\")", null, null));
        Assert.AreEqual(3L, Value("Math.Abs(id!.Value)", -3), "a function with the name of a class that the body uses does not hide the class");
    }

    [Test]
    public void AParameter_IsALocal_ThatTheBodyCanChange()
    {
        FakeSession sql = Run("id = (id ?? 0) + 1; title = null; await Sql.Set(\"i\", id).Set(\"t\", title).ExecuteAsync(\"DELETE FROM x\");", 4, "x");
        Assert.AreEqual(5L, sql.Parameters.Single()["i"]);
        Assert.IsNull(sql.Parameters.Single()["t"]);
    }

    [Test]
    public void ABodyWithNoAwait_AndAnEmptyBody_Run()
    {
        Assert.IsEmpty(Run("if (id > 5) return; id++;").Statements);
        Assert.IsEmpty(Run("").Statements);
    }

    [Test]
    public void TheClockAndANewGuid_AreAllowed()
    {
        Assert.IsInstanceOf<DateTime>(Value("DateTime.UtcNow"));
        Assert.IsInstanceOf<Guid>(Value("Guid.NewGuid()"));
    }

    [Test]
    public void ALoopWithAnAwait_AndALocalFunction_Run()
    {
        FakeSession sql = Run(
            "string Name(long n) => title + n;\n" +
            "for (long i = 0; i < 3; i++)\n" +
            "    await Sql.Set(\"n\", Name(i)).ExecuteAsync(\"INSERT INTO x (n) VALUES (@n)\");",
            session: new FakeSession { Yield = true });

        CollectionAssert.AreEqual(new[] { "a0", "a1", "a2" }, sql.Parameters.Select(p => p["n"]).ToArray());
    }

    [Test]
    public void AThrow_ComesOutAsItIs()
    {
        ArgumentException thrown = Assert.Throws<ArgumentException>(() => Run("if (id < 0) throw new ArgumentException(\"negative\");", -1))!;
        Assert.AreEqual("negative", thrown.Message);
    }

    // ── refusals ──────────────────────────────────────────────────────────────

    [TestCase("await Task.Delay(1);")]
    [TestCase("await Task.Run(() => 1);")]
    [TestCase("Func<Task> f = async () => await Sql.ExecuteAsync(\"DELETE FROM x\"); await f();")]
    [TestCase("async Task F() { await Sql.ExecuteAsync(\"DELETE FROM x\"); } await F();")]
    [TestCase("System.IO.File.Delete(\"x\");")]
    [TestCase("Environment.Exit(1);")]
    [TestCase("new System.Threading.Thread(() => { }).Start();")]
    [TestCase("var h = id!.Value.GetHashCode();")]
    [TestCase("__camus_frame.Suspend();")]
    [TestCase("__camus_functions[0](new object?[] { \"x\" });")]
    [TestCase("return 1;")]
    [TestCase("} public static void Extra() {")]
    [TestCase("Body(1, \"x\");")]
    [TestCase("var row = NEW;")]
    [TestCase("var c = Context.Sql;")]
    public void ARefusedBody_IsRefused(string body)
    {
        CamusDBException refused = Refusal(body);
        TestContext.Out.WriteLine(refused.Message);
        Assert.That(refused.Code, Is.EqualTo(CamusDBErrorCodes.InlineFunctionRefused).Or.EqualTo(CamusDBErrorCodes.InlineFunctionCompileFailed), refused.Message);
    }

    // The SQL runs with the owner's rights and an argument comes from the caller, so a value joined into
    // the SQL text would let the caller run SQL as the owner.
    [TestCase("await Sql.ExecuteAsync(\"UPDATE cfg SET v = '\" + title + \"' WHERE k = 1\");")]
    [TestCase("await Sql.QueryAsync($\"SELECT id FROM posts WHERE title = '{title}'\");")]
    [TestCase("string text = \"DELETE FROM x\"; await Sql.ExecuteAsync(text);")]
    [TestCase("await Sql.ExecuteAsync(title!);")]
    public void ASqlTextThatIsNotAConstant_IsRefused(string body)
    {
        CamusDBException refused = Refusal(body);
        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionRefused, refused.Code, refused.Message);
        StringAssert.Contains("must be a constant text", refused.Message);
    }

    // The engine waits for the body. A statement whose task the body dropped could still use the transaction
    // after the CALL ended.
    [TestCase("Sql.ExecuteAsync(\"DELETE FROM x\");")]
    [TestCase("_ = Sql.QueryAsync(\"SELECT 1\");")]
    [TestCase("var task = Sql.QueryAsync(\"SELECT 1\");")]
    [TestCase("var task = Sql.Set(\"id\", id).ExecuteAsync(\"DELETE FROM x WHERE id = @id\"); await task;")]
    [TestCase("var tasks = new List<Task<long>>(); tasks.Add(Sql.ExecuteAsync(\"DELETE FROM x\"));")]
    [TestCase("Func<Task<long>> run = () => Sql.ExecuteAsync(\"DELETE FROM x\"); await run();")]
    [TestCase("await (id > 1 ? Sql.ExecuteAsync(\"DELETE FROM x\") : Sql.ExecuteAsync(\"DELETE FROM y\"));")]
    public void ASqlStatementThatIsNotAwaitedWhereItStarts_IsRefused(string body)
    {
        CamusDBException refused = Refusal(body);
        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionRefused, refused.Code, refused.Message);
        StringAssert.Contains("must be awaited where it is called", refused.Message);
    }

    [Test]
    public void AnAwaitInsideAnExpression_IsAccepted()
    {
        FakeSession sql = Run(
            "if ((await Sql.QueryAsync(\"SELECT a FROM x\")).Count == 0)\n" +
            "    id = await Sql.ExecuteAsync(\"DELETE FROM x\") + (await Sql.ExecuteAsync(\"DELETE FROM y\"));\n" +
            "foreach (var row in await Sql.QueryAsync(\"SELECT b FROM x\")) id++;",
            session: new FakeSession { Yield = true });

        Assert.AreEqual(4, sql.Statements.Count);
    }

    // ── budgets ───────────────────────────────────────────────────────────────

    [TestCase("while (true) { }")]
    [TestCase("while (true) { try { long.Parse(\"x\"); } catch { } }")]
    [TestCase("await Sql.ExecuteAsync(\"DELETE FROM x\"); while (true) { }")]
    public void ALoop_IsStopped(string body) =>
        // The time or, for the loop that throws, the memory of the exceptions.
        Stopped(body, "was stopped: one call", new FakeSession { Yield = true });

    [Test]
    public void ARecursion_IsStopped_OnASmallStack() =>
        Stopped("long Deeper(long x) => Deeper(x + 1) + 1; id = Deeper(1);", "nested too deeply", on: budgetRuntime);

    [TestCase("")]
    [TestCase("await Sql.ExecuteAsync(\"DELETE FROM x\"); ")]
    public void AnAllocationLoop_IsStopped_AlsoAfterAnAwait(string before) =>
        Stopped(before + "var l = new List<string>(); while (true) l.Add(new string(new char[1000]));",
            "inline_function_allocation_limit_bytes", new FakeSession { Yield = true }, budgetRuntime);

    [Test]
    public void ALargeArray_IsCheckedBeforeItIsAllocated() =>
        Stopped("var a = new byte[id!.Value * 100000];", "inline_function_array_limit");

    [Test]
    public void TheTimeOfASessionCall_IsNotCharged()
    {
        // Each statement takes longer than the whole budget of the body.
        FakeSession slow = new() { DelayMs = TimeoutMs * 2 };
        Run("await Sql.ExecuteAsync(\"DELETE FROM x\"); await Sql.ExecuteAsync(\"DELETE FROM y\");", session: slow);
        Assert.AreEqual(2, slow.Statements.Count);
    }

    // ── units ─────────────────────────────────────────────────────────────────

    [Test]
    public void TheUnit_DependsOnTheFunctionsTheBodyCalls_AndOnNoOthers()
    {
        InlineProcedureSource plain = Source("id++;");
        InlineProcedureSource calls = Source("title = slugify(title);");

        CollectionAssert.IsEmpty(plain.Functions);
        CollectionAssert.AreEqual(new[] { "slugify" }, calls.Functions.Select(f => f.Name).ToArray());

        Dictionary<string, InlineFunctionDefinition> changed = new(StringComparer.OrdinalIgnoreCase) { ["slugify"] = Function("slugify", ColumnType.Integer64) };

        Assert.AreEqual(InlineProcedureWrapper.UnitKey(plain), InlineProcedureWrapper.UnitKey(Source("id++;", changed)));
        Assert.AreNotEqual(
            InlineProcedureWrapper.UnitKey(Source("var s = slugify(title);")), InlineProcedureWrapper.UnitKey(Source("var s = slugify(title);", changed)));
    }

    // ── the functions a body needs ────────────────────────────────────────────

    [Test]
    public void TheReferences_FitWhileTheFunctionsKeepTheirNamesAndTypes()
    {
        InlineProcedureReferences calls = References("title = slugify(title);");

        static Dictionary<string, InlineFunctionDefinition> Only(params InlineFunctionDefinition[] functions) =>
            functions.ToDictionary(function => function.Name, StringComparer.OrdinalIgnoreCase);

        InlineFunctionDefinition newBody = Function("slugify", ColumnType.String);
        newBody.Source = "return s;";

        Assert.IsTrue(calls.FitsIn(Functions));
        Assert.IsTrue(calls.FitsIn(Only(newBody)), "the body of the function is not part of the code");
        Assert.IsFalse(calls.FitsIn(Only(Function("slugify", ColumnType.Integer64))));
        Assert.IsFalse(calls.FitsIn(Only(Function("Slugify", ColumnType.String))), "C# is case-sensitive");
        Assert.IsFalse(calls.FitsIn(Only()));
        Assert.IsTrue(References("id++;").FitsIn(Only()));
    }

    [Test]
    public void TheReferences_NameTheFunctionsInTheSqlOfTheBody()
    {
        InlineProcedureReferences found = References(
            "var rows = await Sql.QueryAsync(\"SELECT Helper(a), (SELECT max(nested(c)) FROM y) FROM x\" +\n" +
            "    \" WHERE geo.Near(a) ORDER BY lower(b)\");\n" +
            "await Sql.ExecuteAsync(\"UPDATE x SET a = helper(a), b = other(@b) WHERE a = 1\");\n" +
            "await Sql.QueryAsync(\"SELECT broken( FROM\");\n" +
            "title = \"SELECT not_sql(1)\";");

        CollectionAssert.AreEqual(new[] { "geo.near", "helper", "lower", "max", "nested", "other" }, found.SqlFunctions);
        CollectionAssert.IsEmpty(found.Functions);
    }

    [Test]
    public void ABodyOverTheSizeLimit_IsRefusedBeforeTheCompilerReadsIt()
    {
        using InlineFunctionRuntime small = new(WithTimeout(TimeoutMs) with { InlineFunctionSourceLimitBytes = 200 }, logger: null);

        // The functions of the body are found on the compile thread, so no compile means no parse.
        string body = "title = slugify(title); // " + new string('x', 300);
        long before = small.Compilations;
        CamusDBException refused = Assert.Throws<CamusDBException>(() => small.ValidateProcedure(Record(body), Functions, default))!;
        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionRefused, refused.Code);
        StringAssert.Contains("inline_function_source_limit_bytes", refused.Message);
        Assert.AreEqual(before, small.Compilations);
    }

    private sealed class FakeSession : ISqlSession
    {
        public List<string> Statements { get; } = [];

        public List<IReadOnlyDictionary<string, object?>> Parameters { get; } = [];

        /// <summary>Continue on a pool thread, as a statement that waits for storage does.</summary>
        public bool Yield { get; init; }

        public int DelayMs { get; init; }

        public async Task<long> ExecuteAsync(string sql, IReadOnlyDictionary<string, object?>? parameters = null)
        {
            Statements.Add(sql);

            if (parameters is not null)
                Parameters.Add(parameters);

            if (DelayMs > 0)
                await Task.Delay(DelayMs);
            else if (Yield)
                await Task.Run(() => { });

            return 1;
        }

        public async Task<IReadOnlyList<IRow>> QueryAsync(string sql, IReadOnlyDictionary<string, object?>? parameters = null)
        {
            await ExecuteAsync(sql, parameters);
            return [];
        }
    }
}
