/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Globalization;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Extensions;
using CamusDB.Extensions.Inline;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Extensions.Inline;

/// <summary>
/// A compile that failed for a reason that can pass: no compile slot was free in time, the compile ran
/// over its time limit, or an earlier compile of the same source that ran over the limit has not ended.
/// A compile that does not stop at the limit is in this group too, because a busy host can cause that
/// with any body. A node remembers this failure for a short time only
/// (<see cref="InlineFunctionRuntime.BusyRetryMs"/>) and then compiles again.
/// </summary>
internal sealed class InlineFunctionCompileBusyException(string message)
    : CamusDBException(CamusDBErrorCodes.InlineFunctionCompileFailed, message);

/// <summary>
/// The static <c>Run</c> method of a compiled trigger class (see <see cref="InlineTriggerWrapper"/>):
/// the context of the row event, the budget object of this fire, the typed session, and one delegate
/// per inline function of the database, in the order of the unit's source.
/// </summary>
internal delegate Task InlineTriggerRunner(
    CamusDB.Extensions.ITriggerContext context, TriggerBudget frame, InlineSqlSession sql, Func<object?[], object?>[] functions);

/// <summary>
/// The static <c>Run</c> method of a compiled procedure class (see <see cref="InlineProcedureWrapper"/>): the
/// name of the procedure, the converted arguments, the budget object of this call, the typed session, and one
/// delegate per function the body calls, in the order of the unit's source.
/// </summary>
internal delegate Task InlineProcedureRunner(
    string procedureName, object?[] arguments, TriggerBudget frame, InlineSqlSession sql, Func<object?[], object?>[] functions);

/// <summary>
/// The compiled code of one inline function, trigger or procedure source on this engine, shared by every
/// record that compiles to it (see the <c>UnitKey</c> of <c>InlineFunctionCompiler</c>,
/// <c>InlineTriggerWrapper</c> and <c>InlineProcedureWrapper</c>) and counted by them.
/// </summary>
internal sealed class InlineFunctionUnit(string key)
{
    /// <summary>The identity of the source this unit was compiled from.</summary>
    public string Key { get; } = key;

    /// <summary>The adapter over the compiled method, without the budgets. Null until the compile ended well.</summary>
    public ScalarFunctionEvaluatorDelegate? Evaluator { get; set; }

    /// <summary>The compiled runner of a trigger unit; null for the other kinds and until the compile ended well.</summary>
    public InlineTriggerRunner? Trigger { get; set; }

    /// <summary>The compiled runner of a procedure unit; null for the other kinds and until the compile ended well.</summary>
    public InlineProcedureRunner? Procedure { get; set; }

    /// <summary>True when the unit has code: a function evaluator, a trigger runner or a procedure runner.</summary>
    public bool IsBuilt => Evaluator is not null || Trigger is not null || Procedure is not null;

    /// <summary>Why this node cannot run the source. Kept, so the node compiles a bad source once.</summary>
    public CamusDBException? Failure { get; set; }

    /// <summary>
    /// For a failure that can pass (<see cref="InlineFunctionCompileBusyException"/>): the tick count
    /// from which the next call compiles again. Zero for a failure that the source itself causes.
    /// </summary>
    public long RetryAt { get; set; }

    /// <summary>How many bindings hold this unit. Guarded by the runtime's unit table.</summary>
    public int References { get; set; }

    /// <summary>The load context of the code; an <see cref="IDisposable"/>-free handle the runtime unloads.</summary>
    public object? Context { get; set; }
}

/// <summary>
/// What one engine needs to run inline SQL functions: the settings it was built with, the compiler,
/// and the compiled units. One instance per <c>CommandExecutor</c>, created in its constructor, so
/// two engines in one process (tests, the in-process cluster) share nothing.
///
/// <para><b>Settings are latched.</b> The budgets of a call, the compile limits and the on/off switch
/// are read once, here. Every one is restart-class; a compiled function's adapter keeps the budgets it
/// was built with.</para>
///
/// <para><b>Units.</b> A unit is compiled at the first call of a function that needs it, under the
/// unit's own lock, so two statements that call a new function at the same time compile it once. A
/// unit lives while a binding of a published function record holds it. When the last one lets go
/// (<c>DROP FUNCTION</c>, <c>CREATE OR REPLACE</c>, the database closes) the runtime removes the unit
/// and asks its load context to unload. The runtime then only watches the context through a weak
/// reference: the code leaves the process when the last statement that still runs it ends and the
/// garbage collector runs, and <see cref="Unloading"/> reports it until then.</para>
///
/// <para><b>The guard around a call</b> (<see cref="Guard"/>) starts the budgets, makes the thread's
/// culture invariant, and turns a budget exception into
/// <see cref="CamusDBErrorCodes.InlineFunctionBudgetExceeded"/>. The culture is set only when the
/// thread is not invariant already; the server host always is. The guard throws that error after
/// its <c>catch</c> block ended, from its own frame: a call that was stopped for its stack depth
/// has little stack left where the exception was thrown, and a <c>catch</c> block runs there.</para>
/// </summary>
internal sealed class InlineFunctionRuntime : IDisposable
{
    /// <summary>How long a node waits before it compiles again after a compile that ran out of time.</summary>
    internal const int BusyRetryMs = 30_000;

    private readonly ILogger? logger;

    private readonly Dictionary<string, InlineFunctionUnit> units = new(StringComparer.Ordinal);

    private readonly List<(string Label, bool IsProcedure, WeakReference Context)> unloading = [];

    private readonly int callTimeoutMs;

    private readonly long allocationLimitBytes;

    private readonly int arrayLimit;

#if !CAMUSDB_BROWSER
    private readonly InlineFunctionCompiler compiler;

    private volatile bool disposed;

    private int busyRetryMs = BusyRetryMs;
#endif

    public InlineFunctionRuntime(CamusDBOptions options, ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.logger = logger;

        Enabled = options.InlineFunctionsEnabled;
        TriggersEnabled = options.InlineTriggersEnabled;
        ProceduresEnabled = options.InlineProceduresEnabled;
        MaxFunctionsPerDatabase = options.MaxInlineFunctionsPerDatabase;
        callTimeoutMs = options.InlineFunctionCallTimeoutMs;
        allocationLimitBytes = options.InlineFunctionAllocationLimitBytes;
        arrayLimit = options.InlineFunctionArrayLimit;

#if !CAMUSDB_BROWSER
        compiler = new InlineFunctionCompiler(
            options.InlineFunctionSourceLimitBytes,
            options.InlineFunctionCompileTimeoutMs,
            options.InlineFunctionCompileConcurrency,
            options.InlineFunctionArrayLimit,
            logger);

        if (Enabled || TriggersEnabled || ProceduresEnabled)
            _ = Task.Run(Warm);

#endif
    }

    /// <summary>True when this engine accepts <c>CREATE FUNCTION</c>. Functions that exist run either way.</summary>
    public bool Enabled { get; }

    /// <summary>Whether <c>CREATE TRIGGER … LANGUAGE csharp</c> is accepted on this engine (<c>inline_triggers_enabled</c>).</summary>
    public bool TriggersEnabled { get; }

    /// <summary>Whether <c>CREATE PROCEDURE … LANGUAGE csharp</c> is accepted on this engine (<c>inline_procedures_enabled</c>). Procedures that exist run either way.</summary>
    public bool ProceduresEnabled { get; }

    /// <summary>
    /// The most inline functions one database may hold, and separately the most inline procedures; zero or
    /// less for no limit.
    /// </summary>
    public int MaxFunctionsPerDatabase { get; }

    /// <summary>The C# language version a new function record is stamped with.</summary>
    public static string LanguageVersion =>
#if CAMUSDB_BROWSER
        "";
#else
        InlineFunctionCompiler.LanguageName;
#endif

    /// <summary>
    /// How many compiles of functions, triggers and procedures this engine ran. For tests and diagnostics. The
    /// warm-up compile at start is not counted, so the count does not change in the background.
    /// </summary>
    public long Compilations =>
#if CAMUSDB_BROWSER
        0;
#else
        compiler.Compilations;
#endif

    /// <summary>The most compiles that ran at the same time on this engine.</summary>
    public int PeakConcurrentCompilations =>
#if CAMUSDB_BROWSER
        0;
#else
        compiler.PeakConcurrentCompilations;
#endif

#if !CAMUSDB_BROWSER
    /// <summary>Test-only access to the compiler, for its compile stage hook and its count of left compiles.</summary>
    internal InlineFunctionCompiler CompilerForTesting => compiler;

    /// <summary>Test-only: a short wait before a new compile, so a test sees it without <see cref="BusyRetryMs"/>.</summary>
    internal int BusyRetryMsForTesting
    {
        get => busyRetryMs;
        set => busyRetryMs = value;
    }
#endif

    /// <summary>The lowercase hex SHA-256 of a body, as a function record stores it.</summary>
    public static string SourceHash(string source) =>
        Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(source)));

    /// <summary>
    /// Compiles <paramref name="function"/> all the way to bound code and throws what a refusal or a
    /// compiler error throws. <c>CREATE FUNCTION</c> calls it on the proposing node before it takes the
    /// schema lock, so a body that does not compile never reaches the schema log. The code is unloaded
    /// again: every node, this one too, compiles a function at its first call.
    /// </summary>
    public void Validate(InlineFunctionDefinition function, CancellationToken cancellation)
    {
#if CAMUSDB_BROWSER
        throw NoCompiler();
#else
        CompiledInlineFunction compiled = compiler.Compile(function, cancellation);

        try
        {
            Bind(compiled);
        }
        finally
        {
            compiled.Context.Unload();
        }
#endif
    }

    /// <summary>
    /// Compiles and binds a trigger body and unloads it again, as <see cref="Validate"/> does for a
    /// function. <c>CREATE TRIGGER … LANGUAGE csharp</c> calls it on the proposing node. Returns the inline
    /// functions that the body uses, as the compiler bound them, so that the DDL can check <c>EXECUTE</c> on them.
    /// The body must await each SQL statement where it starts, a rule that the compile of a stored body at its
    /// first fire does not apply (<see cref="InlineUnitPlan.AwaitStatements"/>).
    /// </summary>
    public IReadOnlyList<InlineFunctionDefinition> ValidateTrigger(InlineTriggerSource source, CancellationToken cancellation)
    {
#if CAMUSDB_BROWSER
        throw NoCompiler();
#else
        HashSet<string> stubs = new(StringComparer.Ordinal);
        CompiledInlineFunction compiled = compiler.CompileTrigger(source, cancellation, stubs, newBody: true);

        try
        {
            BindTrigger(compiled);
            return [.. source.Functions.Where(function => stubs.Contains(function.Name))];
        }
        finally
        {
            compiled.Context.Unload();
        }
#endif
    }

    /// <summary>
    /// Compiles and binds the body of a new procedure and unloads it again, as <see cref="Validate"/> does for
    /// a function. <c>CREATE PROCEDURE</c> calls it on the proposing node. Returns the functions that the body
    /// needs, which the same compile found among <paramref name="functions"/> and in the SQL of the body.
    /// </summary>
    public InlineProcedureReferences ValidateProcedure(
        InlineProcedureDefinition procedure, IReadOnlyDictionary<string, InlineFunctionDefinition> functions, CancellationToken cancellation)
    {
#if CAMUSDB_BROWSER
        throw NoCompiler();
#else
        CompiledInlineFunction compiled = compiler.CompileNewProcedure(procedure, functions, out InlineProcedureReferences references, cancellation);

        try
        {
            compiled.Method.CreateDelegate<InlineProcedureRunner>();
            return references;
        }
        finally
        {
            compiled.Context.Unload();
        }
#endif
    }

    /// <summary>
    /// Takes a reference on the unit of a trigger body, and compiles it when this is the first one; the
    /// same contract as <see cref="Acquire"/>. The unit is keyed by the body, the table's columns and the
    /// functions of the database, so a schema change or a new function makes a new unit.
    /// </summary>
    internal InlineFunctionUnit AcquireTrigger(InlineTriggerSource source, string label)
    {
#if CAMUSDB_BROWSER
        return new InlineFunctionUnit("") { Failure = NoCompiler() };
#else
        return AcquireBody(InlineTriggerWrapper.UnitKey(source), unit => BuildTrigger(unit, source, label));
#endif
    }

    /// <summary>
    /// Takes a reference on the unit of a procedure body, and compiles it when this is the first one; the
    /// same contract as <see cref="Acquire"/>. The unit is keyed by the parameters, the body and the
    /// signatures of the functions the body calls.
    /// </summary>
    internal InlineFunctionUnit AcquireProcedure(InlineProcedureSource source, string label)
    {
#if CAMUSDB_BROWSER
        return new InlineFunctionUnit("") { Failure = NoCompiler() };
#else
        return AcquireBody(InlineProcedureWrapper.UnitKey(source), unit => BuildProcedure(unit, source, label));
#endif
    }

#if !CAMUSDB_BROWSER
    /// <summary>
    /// Takes a reference on the unit <paramref name="key"/> of a trigger or a procedure, and runs
    /// <paramref name="build"/> when the unit has no code yet or when a failure that can pass is old enough.
    /// Under the unit's lock, so statements that need a new unit at the same time compile it once.
    /// </summary>
    private InlineFunctionUnit AcquireBody(string key, Action<InlineFunctionUnit> build)
    {
        InlineFunctionUnit unit;

        lock (units)
        {
            if (!units.TryGetValue(key, out unit!))
                units[key] = unit = new InlineFunctionUnit(key);

            unit.References++;
        }

        if (!unit.IsBuilt)
        {
            lock (unit)
            {
                if (!unit.IsBuilt && (unit.Failure is null || (unit.RetryAt != 0 && Environment.TickCount64 >= unit.RetryAt)))
                    build(unit);
            }
        }

        return unit;
    }
#endif

    /// <summary>
    /// Takes a reference on the unit of <paramref name="function"/>, and compiles it when this is the
    /// first one. A compile error does not throw here: the unit carries it
    /// (<see cref="InlineFunctionUnit.Failure"/>), so the caller reports it for each call and the node
    /// compiles the bad source once. The caller gives the reference back with <see cref="Release"/>.
    /// </summary>
    internal InlineFunctionUnit Acquire(InlineFunctionDefinition function, string label)
    {
#if CAMUSDB_BROWSER
        return new InlineFunctionUnit("") { Failure = NoCompiler() };
#else
        string key = InlineFunctionCompiler.UnitKey(function);
        InlineFunctionUnit unit;

        lock (units)
        {
            if (!units.TryGetValue(key, out unit!))
                units[key] = unit = new InlineFunctionUnit(key);

            unit.References++;
        }

        EnsureBuilt(unit, function, label);
        return unit;
#endif
    }

    /// <summary>
    /// Compiles <paramref name="unit"/> when it has no code yet: at its first use, and again after a
    /// failure that can pass once <see cref="BusyRetryMs"/> went by. Under the unit's lock, so
    /// statements that call a new function at the same time compile it once.
    /// </summary>
    internal void EnsureBuilt(InlineFunctionUnit unit, InlineFunctionDefinition function, string label)
    {
#if !CAMUSDB_BROWSER
        if (unit.Evaluator is not null)
            return;

        lock (unit)
        {
            if (unit.Evaluator is not null)
                return;

            if (unit.Failure is null || (unit.RetryAt != 0 && Environment.TickCount64 >= unit.RetryAt))
                Build(unit, function, label);
        }
#endif
    }

    /// <summary>
    /// Gives back a reference from <see cref="Acquire"/>. The last one removes the unit and starts the
    /// unload of its code.
    /// </summary>
    internal void Release(InlineFunctionUnit unit, string label)
    {
#if !CAMUSDB_BROWSER
        InlineFunctionLoadContext? context;

        lock (units)
        {
            if (--unit.References > 0)
                return;

            if (units.TryGetValue(unit.Key, out InlineFunctionUnit? current) && ReferenceEquals(current, unit))
                units.Remove(unit.Key);

            context = unit.Context as InlineFunctionLoadContext;
            unit.Context = null;

            if (context is not null)
                unloading.Add((label, unit.Procedure is not null, new WeakReference(context)));
        }

        // Asks, does not force: the code stays until the last delegate into it is gone.
        context?.Unload();
#endif
    }

    /// <summary>
    /// The labels (<c>database.function</c>) of the units this engine asked to unload whose code is
    /// still in memory. A unit leaves the list when the garbage collector has taken its load context.
    /// </summary>
    /// <param name="procedures">True for the procedures only, false for the other kinds only, null for all.</param>
    public IReadOnlyList<string> Unloading(bool? procedures = null)
    {
        lock (units)
        {
            unloading.RemoveAll(entry => !entry.Context.IsAlive);

            if (unloading.Count == 0)
                return [];

            List<string> labels = new(unloading.Count);

            foreach ((string label, bool isProcedure, _) in unloading)
            {
                if (procedures is null || procedures == isProcedure)
                    labels.Add(label);
            }

            return labels;
        }
    }

    /// <summary>
    /// Wraps the adapter of a compiled function with what every call needs: the budgets, an invariant
    /// culture, and the error for an exhausted budget. The limits are the ones this engine was built
    /// with.
    /// </summary>
    internal ScalarFunctionEvaluatorDelegate Guard(ScalarFunctionEvaluatorDelegate inner)
    {
        int timeout = callTimeoutMs;
        long allocation = allocationLimitBytes;
        int array = arrayLimit;

        return (calledName, arguments) =>
        {
            // The call gets the smaller of its own budget and the time its statement has left
            // (statement_timeout_ms), so a call that runs when the time is up stops at the statement's
            // deadline. A statement calls a function once per row, so the budget of one call alone
            // does not bound the statement. Checked before the culture is pinned: it can throw, and
            // only the try below puts the culture back.
            StatementDeadline? statement = StatementDeadline.Current;
            int callTimeout = StatementBoundTimeout(timeout, statement);

            CultureInfo culture = CultureInfo.CurrentCulture;
            CultureInfo uiCulture = CultureInfo.CurrentUICulture;

            // The server host is invariant, so this write happens in other hosts only. A body that
            // formats a number or reads an exception message then gives the same text everywhere.
            bool pinned = culture.Name.Length != 0 || uiCulture.Name.Length != 0;

            if (pinned)
            {
                CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
                CultureInfo.CurrentUICulture = CultureInfo.InvariantCulture;
            }

            // The scalar evaluator carries no cancellation token, so the deadline is what ends a call
            // of a cancelled statement.
            long deadline = callTimeout > 0 ? Environment.TickCount64 + callTimeout : long.MaxValue;
            CallBudgetFrame frame = CallBudget.Enter(callTimeout, allocation, array, CancellationToken.None);

            // A catch block runs on top of the stack of the frame that threw, and the runtime gives
            // that stack back only when the block ends. Each block below keeps the cause and ends; the
            // error is thrown after the try, from the frame of this method. A throw inside a block
            // would be one more exception to handle on a stack that a recursion has filled.
            Exception stopped;

            try
            {
                // The frame of the body is taken before its first budget check can run. This check
                // leaves room for it: the limits on the body's types keep one frame far under what
                // the runtime calls sufficient.
                System.Runtime.CompilerServices.RuntimeHelpers.EnsureSufficientExecutionStack();

                return inner(calledName, arguments);
            }
            catch (InsufficientExecutionStackException deep)
            {
                stopped = deep;
            }
            catch (CamusDBException failed) when (failed.InnerException is { } cause and not OperationCanceledException && CallBudget.IsBudgetException(cause))
            {
                stopped = cause;
            }
            catch (CamusDBException failed) when (failed.InnerException is System.Text.RegularExpressions.RegexMatchTimeoutException && Environment.TickCount64 >= deadline)
            {
                // The match had the time the call had left as its timeout, and used all of it.
                stopped = new CallBudgetExceededException(CallBudgetKind.Time, failed.Message);
            }
            finally
            {
                CallBudget.Exit(frame);

                if (pinned)
                {
                    CultureInfo.CurrentCulture = culture;
                    CultureInfo.CurrentUICulture = uiCulture;
                }
            }

            if (stopped is CallBudgetExceededException { Kind: CallBudgetKind.Time } && statement is { IsExpired: true })
                throw statement.Exceeded();

            throw BudgetExceeded(calledName, stopped, timeout, allocation);
        };
    }

    /// <summary>
    /// The time limit of one call or one trigger fire: the smaller of its own limit and the time its
    /// statement has left. Fails the statement when no time is left, before the body runs.
    /// </summary>
    /// <param name="timeoutMs">The limit of one call; zero or less for none.</param>
    /// <param name="statement">The deadline of the statement that makes the call, or null when it has none.</param>
    /// <returns>The limit to give the call; zero or less for none.</returns>
    internal static int StatementBoundTimeout(int timeoutMs, StatementDeadline? statement)
    {
        if (statement is null)
            return timeoutMs;

        long remaining = statement.RemainingMs;

        if (remaining <= 0)
            throw statement.Exceeded();

        if (timeoutMs > 0 && timeoutMs <= remaining)
            return timeoutMs;

        return (int)Math.Min(remaining, int.MaxValue);
    }

    private static CamusDBException BudgetExceeded(string function, Exception cause, int timeoutMs, long allocationBytes) =>
        BudgetExceeded("Function", function, cause, timeoutMs, allocationBytes);

    private static CamusDBException BudgetExceeded(string label, string name, Exception cause, int timeoutMs, long allocationBytes)
    {
        string reason = cause switch
        {
            CallBudgetExceededException { Kind: CallBudgetKind.Time } =>
                $"one call ran longer than {timeoutMs} ms (inline_function_call_timeout_ms)",
            CallBudgetExceededException { Kind: CallBudgetKind.Allocation } =>
                $"one call allocated more than {allocationBytes} bytes (inline_function_allocation_limit_bytes)",
            CallBudgetExceededException { Kind: CallBudgetKind.ArrayLength } exceeded =>
                exceeded.Message + " (inline_function_array_limit)",
            InsufficientExecutionStackException => "its calls are nested too deeply for the stack",
            OutOfMemoryException => "the node could not give the call the memory it asked for",
            _ => cause.Message,
        };

        return new CamusDBException(CamusDBErrorCodes.InlineFunctionBudgetExceeded, $"{label} '{name}' was stopped: {reason}", cause);
    }

#if !CAMUSDB_BROWSER
    private void Build(InlineFunctionUnit unit, InlineFunctionDefinition function, string label)
    {
        try
        {
            CompiledInlineFunction compiled = compiler.Compile(function, CancellationToken.None);

            try
            {
                unit.Evaluator = Bind(compiled);
                unit.Context = compiled.Context;
                unit.Failure = null;
                unit.RetryAt = 0;
            }
            catch
            {
                compiled.Context.Unload();
                throw;
            }
        }
        catch (InlineFunctionCompileBusyException busy)
        {
            // Remembered for a short time: a call for each row must not start a compile for each row.
            unit.Failure = Unavailable(function, busy.Message);
            unit.RetryAt = Environment.TickCount64 + busyRetryMs;
        }
        catch (CamusDBException refused)
        {
            unit.RetryAt = 0;
            unit.Failure = Unavailable(function, refused.Message);


            logger?.LogError(
                "Inline function {Function} cannot run on this node: {Reason}. Statements that call it fail here until its owner replaces or drops it",
                label, refused.Message);
        }
        catch (Exception unexpected)
        {
            unit.RetryAt = 0;
            unit.Failure = Unavailable(function, unexpected.Message);
            logger?.LogError(unexpected, "Inline function {Function} cannot run on this node", label);
        }
    }

    /// <summary>
    /// Binds the compiled method through the binder of extension functions, so an inline function has
    /// the same value mapping and the same NULL rules as a function from an extension. The attribute is
    /// made here and is not in the compiled code; the binder reads only the method's signature from the
    /// code.
    /// </summary>
    private static ScalarFunctionEvaluatorDelegate Bind(CompiledInlineFunction compiled) =>
        ExtensionFunctionBinder.Bind(compiled.Method, new CamusFunctionAttribute("inline")).Evaluator;

    private static InlineTriggerRunner BindTrigger(CompiledInlineFunction compiled) =>
        compiled.Method.CreateDelegate<InlineTriggerRunner>();

    private void BuildTrigger(InlineFunctionUnit unit, InlineTriggerSource source, string label) => BuildBody(
        unit,
        () => compiler.CompileTrigger(source, CancellationToken.None),
        compiled => unit.Trigger = BindTrigger(compiled),
        reason => TriggerUnavailable(source, reason),
        "trigger", label, "Statements that write the table fail here until the trigger is dropped or created again");

    private void BuildProcedure(InlineFunctionUnit unit, InlineProcedureSource source, string label) => BuildBody(
        unit,
        () => compiler.CompileProcedure(source, CancellationToken.None),
        compiled => unit.Procedure = compiled.Method.CreateDelegate<InlineProcedureRunner>(),
        reason => ProcedureUnavailable(source.Name, reason),
        "procedure", label, "A CALL of it fails here until its owner replaces or drops it");

    /// <summary>
    /// Compiles a trigger or procedure unit and keeps the code or the reason why there is none. Runs under
    /// the unit's lock. <paramref name="effect"/> tells the operator what stops working on this node.
    /// </summary>
    private void BuildBody(
        InlineFunctionUnit unit,
        Func<CompiledInlineFunction> compile,
        Action<CompiledInlineFunction> bind,
        Func<string, CamusDBException> unavailable,
        string kind,
        string label,
        string effect)
    {
        try
        {
            CompiledInlineFunction compiled = compile();

            try
            {
                bind(compiled);
                unit.Context = compiled.Context;
                unit.Failure = null;
                unit.RetryAt = 0;
            }
            catch
            {
                compiled.Context.Unload();
                throw;
            }
        }
        catch (InlineFunctionCompileBusyException busy)
        {
            unit.Failure = unavailable(busy.Message);
            unit.RetryAt = Environment.TickCount64 + busyRetryMs;
        }
        catch (CamusDBException refused)
        {
            unit.RetryAt = 0;
            unit.Failure = unavailable(refused.Message);
            logger?.LogError("Inline {Kind} {Name} cannot run on this node: {Reason}. {Effect}", kind, label, refused.Message, effect);
        }
        catch (Exception unexpected)
        {
            unit.RetryAt = 0;
            unit.Failure = unavailable(unexpected.Message);
            logger?.LogError(unexpected, "Inline {Kind} {Name} cannot run on this node. {Effect}", kind, label, effect);
        }
    }

    private static CamusDBException ProcedureUnavailable(string name, string reason) =>
        new(CamusDBErrorCodes.InlineFunctionUnavailableOnNode,
            $"Procedure '{name}' cannot run on this node: {reason}. " +
            "Its owner can replace it with CREATE OR REPLACE PROCEDURE, or drop it");

    private static CamusDBException TriggerUnavailable(InlineTriggerSource source, string reason) =>
        new(CamusDBErrorCodes.InlineFunctionUnavailableOnNode,
            $"Trigger '{source.Name}' on table '{source.TableName}' cannot fire on this node: {reason}. " +
            "Drop it, or create it again with a body this node accepts");

    /// <summary>
    /// Wraps the runner of a trigger unit with what every fire needs; see <see cref="RunBodyAsync"/>.
    /// </summary>
    internal Func<CamusDB.Extensions.ITriggerContext, CamusDB.Extensions.ISqlSession, Task> GuardTrigger(
        InlineTriggerRunner runner, Func<object?[], object?>[] functions, string triggerName) =>
        (context, session) => RunBodyAsync(
            (runner, context, functions),
            static (fire, frame, sql) => fire.runner(fire.context, frame, sql, fire.functions),
            session, "Trigger", triggerName);

    /// <summary>
    /// Runs a procedure unit once with what every call needs; see <see cref="RunBodyAsync"/>.
    /// </summary>
    /// <param name="functions">The delegates of this call into the functions that the body calls (<see cref="FunctionStubs"/>).</param>
    /// <param name="arguments">The converted arguments (<see cref="ProcedureArguments"/>).</param>
    /// <param name="session">The session that the engine built with the rights of the procedure's owner.</param>
    internal Task RunProcedureAsync(
        InlineProcedureRunner runner, Func<object?[], object?>[] functions, string procedureName, object?[] arguments, CamusDB.Extensions.ISqlSession session) =>
        RunBodyAsync(
            (runner, procedureName, arguments, functions),
            static (call, frame, sql) => call.runner(call.procedureName, call.arguments, frame, sql, call.functions),
            session, "Procedure", procedureName);

    /// <summary>
    /// Runs a trigger or procedure body once with what every run needs: the budget object, the typed
    /// session over the session the engine built with the body's rights, the invariant culture, a stack
    /// check before the body's frame is taken, and the error for an exhausted budget.
    /// </summary>
    /// <param name="state">What <paramref name="body"/> needs, passed along so that a run allocates no closure.</param>
    private async Task RunBodyAsync<TState>(
        TState state, Func<TState, TriggerBudget, InlineSqlSession, Task> body, CamusDB.Extensions.ISqlSession session, string label, string name)
    {
        int timeout = callTimeoutMs;

        // A run never goes past the deadline of its statement (statement_timeout_ms), and does not start
        // once that has passed: a statement fires a trigger once per row, so the budget of one fire alone
        // does not bound the statement. Checked before the culture is pinned, which only the try below
        // puts back.
        StatementDeadline? statement = StatementDeadline.Current;
        statement?.ThrowIfExpired();

        CultureInfo culture = CultureInfo.CurrentCulture;
        CultureInfo uiCulture = CultureInfo.CurrentUICulture;
        bool pinned = culture.Name.Length != 0 || uiCulture.Name.Length != 0;

        if (pinned)
        {
            CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
            CultureInfo.CurrentUICulture = CultureInfo.InvariantCulture;
        }

        long statementDeadline = statement?.DeadlineTicks ?? long.MaxValue;
        TriggerBudget frame = new(timeout, allocationLimitBytes, arrayLimit, statementDeadline);
        long deadline = Math.Min(timeout > 0 ? Environment.TickCount64 + timeout : long.MaxValue, statementDeadline);

        // As in Guard: a catch block keeps the cause and ends, and the error is thrown after the try.
        Exception stopped;

        try
        {
            System.Runtime.CompilerServices.RuntimeHelpers.EnsureSufficientExecutionStack();
            await body(state, frame, new InlineSqlSession(session, frame)).ConfigureAwait(false);
            return;
        }
        catch (Exception failed) when (failed is not OperationCanceledException and not CamusDBException && CallBudget.IsBudgetException(failed))
        {
            stopped = failed;
        }
        catch (System.Text.RegularExpressions.RegexMatchTimeoutException timedOut) when (Environment.TickCount64 >= deadline)
        {
            stopped = new CallBudgetExceededException(CallBudgetKind.Time, timedOut.Message);
        }
        finally
        {
            if (pinned)
            {
                CultureInfo.CurrentCulture = culture;
                CultureInfo.CurrentUICulture = uiCulture;
            }
        }

        if (stopped is CallBudgetExceededException { Kind: CallBudgetKind.Time } && statement is { IsExpired: true })
            throw statement.Exceeded();

        throw BudgetExceeded(label, name, stopped, timeout, allocationLimitBytes);
    }

    /// <summary>
    /// The arguments of one <c>CALL</c> as the boxed CLR values the body declares: <c>null</c> for NULL, and
    /// otherwise the value in the type of its parameter, under the conversion rules of an inline function
    /// call. The caller has checked the count.
    /// </summary>
    internal static object?[] ProcedureArguments(InlineProcedureDefinition procedure, IReadOnlyList<ColumnValue> values)
    {
        object?[] arguments = new object?[values.Count];

        for (int i = 0; i < arguments.Length; i++)
        {
            InlineFunctionParameter parameter = procedure.Parameters[i];

            try
            {
                arguments[i] = ToClr(values[i], parameter.Type, parameter.ElementType, procedure.Name);
            }
            catch (CamusDBException wrong) when (wrong.Code == CamusDBErrorCodes.InvalidInput)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Procedure '{procedure.Name}' expects argument {i + 1} ({parameter.Name}) of type " +
                    $"{InlineFunctionSignature.SqlTypeName(parameter.Type, parameter.ElementType)} but received {values[i].Type}");
            }
        }

        return arguments;
    }

    /// <summary>
    /// The delegates a trigger or procedure unit calls its function stubs through, one per function of
    /// <paramref name="functions"/> in that order: each maps the CLR arguments to values, calls the
    /// function through its own evaluator (with the function's NULL rule and budget), and maps the
    /// result back to the CLR type the stub declares.
    /// </summary>
    internal static Func<object?[], object?>[] FunctionStubs(IReadOnlyList<InlineFunctionDefinition> functions, InlineFunctionSet set)
    {
        Func<object?[], object?>[] stubs = new Func<object?[], object?>[functions.Count];

        for (int i = 0; i < stubs.Length; i++)
        {
            InlineFunctionDefinition function = functions[i];
            ColumnType returnType = function.ReturnType;
            ColumnType? elementType = function.ReturnElementType;
            string name = function.Name;

            if (!set.TryGetFunction(name, out ScalarFunctionDescriptor descriptor))
            {
                stubs[i] = _ => throw new CamusDBException(CamusDBErrorCodes.FunctionNotFound, $"Function '{name}' does not exist any more");
                continue;
            }

            ScalarFunctionEvaluatorDelegate evaluator = descriptor.Evaluator;

            stubs[i] = arguments =>
            {
                ColumnValue[] values = new ColumnValue[arguments.Length];

                for (int a = 0; a < values.Length; a++)
                    values[a] = ExtensionValueMapping.FromObject(arguments[a]);

                return ToClr(evaluator(name, values), returnType, elementType, name);
            };
        }

        return stubs;
    }

    /// <summary>The boxed CLR value of <paramref name="value"/>, in the nullable form a stub or a body declares for the SQL type.</summary>
    private static object? ToClr(ColumnValue value, ColumnType type, ColumnType? elementType, string function)
    {
        if (value.Type == ColumnType.Null)
            return null;

        return type switch
        {
            ColumnType.Integer64 => ExtensionValueMapping.ToNullableInt64(value, function, 0),
            ColumnType.Float64 => ExtensionValueMapping.ToNullableDouble(value, function, 0),
            ColumnType.Float32 => ExtensionValueMapping.ToNullableSingle(value, function, 0),
            ColumnType.Bool => ExtensionValueMapping.ToNullableBoolean(value, function, 0),
            ColumnType.String => ExtensionValueMapping.ToNullableString(value, function, 0),
            ColumnType.Uuid => ExtensionValueMapping.ToNullableGuid(value, function, 0),
            ColumnType.Bytes => ExtensionValueMapping.ToNullableBytes(value, function, 0),
            ColumnType.DateTime => ExtensionValueMapping.ToNullableDateTime(value, function, 0),
            ColumnType.Numeric => ExtensionValueMapping.ToNullableDecimal(value, function, 0),
            ColumnType.Array => elementType switch
            {
                ColumnType.Integer64 => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableInt64, nullElements: true),
                ColumnType.Float64 => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableDouble, nullElements: true),
                ColumnType.Float32 => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableSingle, nullElements: true),
                ColumnType.Bool => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableBoolean, nullElements: true),
                ColumnType.String => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableString, nullElements: true),
                ColumnType.Uuid => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableGuid, nullElements: true),
                ColumnType.DateTime => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableDateTime, nullElements: true),
                ColumnType.Numeric => ExtensionValueMapping.ToNullableList(value, function, 0, ExtensionValueMapping.ToNullableDecimal, nullElements: true),
                _ => null,
            },
            _ => null,
        };
    }


    private static CamusDBException Unavailable(InlineFunctionDefinition function, string reason) =>
        new(CamusDBErrorCodes.InlineFunctionUnavailableOnNode,
            $"Function '{function.Name}' cannot run on this node: {reason}. " +
            (function.RuleRevision != InlineFunctionAllowList.Revision
                ? $"It was accepted under rule revision {function.RuleRevision}, and this node has revision {InlineFunctionAllowList.Revision}. "
                : "") +
            "Its owner can replace it with CREATE OR REPLACE FUNCTION, or drop it");

    /// <summary>
    /// Compiles one small function and drops it, so the first statement after a start does not pay for
    /// loading the compiler (about half a second). Runs once, on a pool thread, when inline functions
    /// are on. A failure only means the first statement pays instead.
    /// </summary>
    private void Warm()
    {
        if (disposed)
            return;

        try
        {
            compiler.WarmUp(
                new InlineFunctionDefinition
                {
                    Name = "warm",
                    Parameters = [new InlineFunctionParameter { Name = "s", Type = ColumnType.String }],
                    ReturnType = ColumnType.String,
                    Source = "var parts = new List<string>(); foreach (var c in s) parts.Add($\"{c}\"); return string.Join(\"-\", parts.Select(p => p.Trim()));",
                },
                CancellationToken.None);
        }
        catch (Exception failed) when (failed is CamusDBException or ObjectDisposedException)
        {
            logger?.LogDebug(failed, "The warm-up compile for inline functions did not finish");
        }
    }
#else
    private static CamusDBException NoCompiler() =>
        new(CamusDBErrorCodes.InlineFunctionsDisabled, "Inline functions are not available in this build of the server: it has no C# compiler");
#endif

    public void Dispose()
    {
#if !CAMUSDB_BROWSER
        disposed = true;

        List<InlineFunctionLoadContext> contexts = [];

        lock (units)
        {
            foreach (InlineFunctionUnit unit in units.Values)
            {
                if (unit.Context is InlineFunctionLoadContext context)
                    contexts.Add(context);

                unit.Context = null;
            }

            units.Clear();
        }

        foreach (InlineFunctionLoadContext context in contexts)
            context.Unload();
#endif
    }
}
