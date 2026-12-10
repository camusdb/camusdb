/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics.CodeAnalysis;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Extensions;

namespace CamusDB.Core.Extensions.Inline;

/// <summary>
/// One inline procedure as one <c>CALL</c> sees it: the record, and the inline functions of the same schema
/// version. See <see cref="InlineProcedureCatalog.TryCapture"/>.
/// </summary>
/// <param name="Record">The procedure.</param>
/// <param name="Functions">The functions of that version, bound for this engine. Empty when the body calls none.</param>
internal sealed record InlineProcedureCapture(InlineProcedureDefinition Record, InlineFunctionSet Functions);

/// <summary>
/// The inline procedures of one database: the replicated records (<see cref="Procedures"/>) and the
/// bindings that run them on this node (<see cref="Bind"/>). One instance belongs to one <c>Schema</c> and
/// is never replaced. A transaction with a private schema has its own instance, so the body it compiles is
/// not visible to other transactions and is given back when the transaction ends.
///
/// <para><b>Apart from the functions.</b> <see cref="InlineFunctionCatalog"/> holds what an expression can
/// call. A procedure runs SQL and has side effects, so it is in a catalog that no expression lookup reads.
/// For the same reason it has no part in <c>Schema.CallableStamp</c>: no cached plan or result holds work
/// that a procedure did.</para>
///
/// <para><b>Published snapshots.</b> The schema apply replaces the whole map (<see cref="Publish"/>) under
/// the schema lock. A record is never changed after it is published.</para>
///
/// <para><b>A CALL runs one schema version.</b> A transaction can replace a procedure and drop a function that
/// only the old body calls. A <c>CALL</c> that read the old body and then the new functions could not compile
/// that body. So <see cref="TryCapture"/> reads the record and the functions together, under a lock that the
/// two catalogs share and that a change of both maps holds (<c>Schema.PublishInlineCode</c>).</para>
///
/// <para><b>A binding holds no function.</b> The cached binding is the compiled body alone. Each <c>CALL</c>
/// passes it delegates into the functions of its own capture. A procedure that nobody calls therefore keeps
/// no code of a function that was replaced or dropped.</para>
///
/// <para><b>No compile under the lock.</b> <see cref="Publish"/> runs in the schema apply, which is part of
/// the commit pipeline, so it must not wait for a compile. <see cref="Bind"/> compiles with no lock of this
/// class held and installs the result afterwards. Calls that bind the same record at the same time share
/// one compile, because the runtime keeps one unit per source.</para>
/// </summary>
/// <param name="functions">The function catalog of the same schema.</param>
internal sealed class InlineProcedureCatalog(InlineFunctionCatalog functions) : IDisposable
{
    private static readonly IReadOnlyDictionary<string, InlineProcedureDefinition> None =
        new Dictionary<string, InlineProcedureDefinition>(StringComparer.OrdinalIgnoreCase);

    /// <summary>The lock of both catalogs; see <see cref="InlineFunctionCatalog.Gate"/>.</summary>
    private readonly object gate = functions.Gate;

    /// <summary>The current binding of each procedure that was called on this node. Guarded by <see cref="gate"/>.</summary>
    private readonly Dictionary<string, InlineProcedureBinding> bindings = new(StringComparer.OrdinalIgnoreCase);

    private volatile IReadOnlyDictionary<string, InlineProcedureDefinition> procedures = None;

    /// <summary>Set by <see cref="Dispose"/>, under <see cref="gate"/>.</summary>
    private bool disposed;

    /// <summary>The procedure records keyed by name (case-insensitive). An immutable snapshot.</summary>
    public IReadOnlyDictionary<string, InlineProcedureDefinition> Procedures => procedures;

    /// <summary>
    /// Replaces the procedure records. Called by the schema apply (under the schema lock) and by the schema
    /// load. The map must not be changed after it is published. The bindings of the records that changed or
    /// went away give their code back now, so a dropped procedure does not stay loaded until a next call.
    /// </summary>
    public void Publish(IReadOnlyDictionary<string, InlineProcedureDefinition> next)
    {
        List<InlineProcedureBinding>? retired = null;

        lock (gate)
        {
            procedures = next;

            foreach (InlineProcedureBinding binding in bindings.Values)
            {
                if (!IsPublished(binding.Record))
                    (retired ??= []).Add(binding);
            }

            if (retired is not null)
            {
                foreach (InlineProcedureBinding binding in retired)
                    bindings.Remove(binding.Record.Name);
            }
        }

        RetireAll(retired);
    }

    /// <summary>
    /// The procedure called <paramref name="name"/> with the inline functions of the same schema version, for
    /// one <c>CALL</c>. The call uses this one answer to the end: a schema change that applies later does not
    /// change what it runs. The bound functions stay callable after a publish retired them.
    /// </summary>
    /// <param name="runtime">The engine to bind the functions for, or null when this engine runs no inline code.</param>
    public bool TryCapture(string name, InlineFunctionRuntime? runtime, string? databaseName, [NotNullWhen(true)] out InlineProcedureCapture? capture)
    {
        capture = null;

        if (!procedures.ContainsKey(name))
            return false;

        lock (gate)
        {
            if (!procedures.TryGetValue(name, out InlineProcedureDefinition? record))
                return false;

            capture = new InlineProcedureCapture(
                record,
                runtime is null || record.CalledFunctions.Count == 0 ? InlineFunctionSet.Empty : functions.Resolve(runtime, databaseName));

            return true;
        }
    }

    /// <summary>
    /// The binding that runs the procedure of <paramref name="call"/> on this node, compiled at the first call
    /// and kept. It is made again when the record, the engine or the types of a function that the body calls
    /// changed, or when a compile that can pass at a later time failed (see
    /// <see cref="InlineProcedureBinding.Matches"/>).
    ///
    /// <para>A call that resolved its record before a concurrent <c>DROP</c> or <c>REPLACE</c> applied still
    /// runs with that record. Its binding is not kept, because nothing would retire it.</para>
    /// </summary>
    public InlineProcedureBinding Bind(InlineProcedureCapture call, InlineFunctionRuntime runtime, string? databaseName)
    {
        InlineProcedureDefinition record = call.Record;

        lock (gate)
        {
            if (bindings.TryGetValue(record.Name, out InlineProcedureBinding? cached) && cached.Matches(call, runtime))
                return cached;
        }

        InlineProcedureBinding next = InlineProcedureBinding.Create(call, runtime, databaseName);
        InlineProcedureBinding? retired = null;

        lock (gate)
        {
            if (disposed || !IsPublished(record))
                retired = next;
            else
            {
                bindings.TryGetValue(record.Name, out retired);
                bindings[record.Name] = next;
            }
        }

        // After the new binding took its reference on the unit. A change that does not touch the source
        // then keeps the code, instead of unloading it and compiling it again.
        retired?.Retire();
        return next;
    }

    /// <summary>
    /// What this node has done with the procedure, for <c>SHOW PROCEDURES</c>: <c>not compiled</c> before the
    /// first call, <c>compiled</c>, or <c>failed</c> with the reason.
    /// </summary>
    public string CompileStateOf(InlineProcedureDefinition record)
    {
        lock (gate)
        {
            if (!bindings.TryGetValue(record.Name, out InlineProcedureBinding? binding) || !ReferenceEquals(binding.Record, record))
                return "not compiled";

            return binding.Failure is { } failure ? "failed: " + failure.Message : "compiled";
        }
    }

    /// <summary>
    /// Retires every binding, so the engine can unload their code. Called when the database closes, and when
    /// a transaction with a private schema ends, for the catalog of that schema.
    /// </summary>
    public void Dispose()
    {
        List<InlineProcedureBinding> retired;

        lock (gate)
        {
            disposed = true;
            retired = [.. bindings.Values];
            bindings.Clear();
        }

        RetireAll(retired);
    }

    private bool IsPublished(InlineProcedureDefinition record) =>
        procedures.TryGetValue(record.Name, out InlineProcedureDefinition? current) && ReferenceEquals(current, record);

    private static void RetireAll(List<InlineProcedureBinding>? retired)
    {
        if (retired is null)
            return;

        foreach (InlineProcedureBinding binding in retired)
            binding.Retire();
    }
}

/// <summary>
/// One inline procedure record on one engine: the compiled body and the reference on its unit, or the reason
/// why this node cannot run it. It holds the signatures of the functions that the body calls, and neither their
/// code nor their source; see <see cref="InlineProcedureCatalog"/>.
/// </summary>
internal sealed class InlineProcedureBinding
{
    private readonly InlineFunctionRuntime runtime;

    /// <summary>The functions that the code has a method for, in name order, with their signatures only.</summary>
    private readonly IReadOnlyList<InlineFunctionDefinition> functions;

    private readonly string label;

    private readonly InlineProcedureRunner? runner;

    /// <summary>For a failure that can pass, the tick count from which a call compiles again; otherwise 0.</summary>
    private readonly long retryAt;

    private InlineFunctionUnit? unit;

    private InlineProcedureBinding(
        InlineProcedureDefinition record,
        InlineFunctionRuntime runtime,
        IReadOnlyList<InlineFunctionDefinition> functions,
        string label,
        InlineFunctionUnit? unit,
        InlineProcedureRunner? runner,
        CamusDBException? failure,
        long retryAt)
    {
        Record = record;
        Failure = failure;
        this.runtime = runtime;
        this.functions = functions;
        this.label = label;
        this.unit = unit;
        this.runner = runner;
        this.retryAt = retryAt;
    }

    /// <summary>The record this binding runs.</summary>
    public InlineProcedureDefinition Record { get; }

    /// <summary>Why this node cannot run the procedure, or null when it can.</summary>
    public CamusDBException? Failure { get; }

    /// <summary>
    /// Runs the body once with the functions of the call, the converted arguments
    /// (<see cref="InlineFunctionRuntime.ProcedureArguments"/>) and the session that has the rights of the
    /// owner. Throws the reason when this node cannot run it.
    /// </summary>
    public Task RunAsync(InlineFunctionSet set, object?[] arguments, ISqlSession session)
    {
#if !CAMUSDB_BROWSER
        if (runner is not null)
            return runtime.RunProcedureAsync(runner, InlineFunctionRuntime.FunctionStubs(functions, set), Record.Name, arguments, session);
#endif

        // A new exception for each call: the kept one is shared between statements.
        throw new CamusDBException(Failure!.Code, Failure.Message);
    }

    /// <summary>
    /// True when the binding fits the call: the same record on the same engine, and functions with the
    /// signatures that the code was compiled with. A function with a new body and the same types fits, because
    /// the code calls it through a delegate of the call.
    /// </summary>
    internal bool Matches(InlineProcedureCapture call, InlineFunctionRuntime engine) =>
        ReferenceEquals(Record, call.Record)
        && ReferenceEquals(runtime, engine)
        && HasSignaturesOf(call)
        && (retryAt == 0 || Environment.TickCount64 < retryAt);

    private bool HasSignaturesOf(InlineProcedureCapture call)
    {
        int next = 0;

        foreach (string name in Record.CalledFunctions)
        {
            if (Find(call.Functions, name) is not { } function)
                continue;

            if (next == functions.Count || !string.Equals(functions[next].Name, name, StringComparison.Ordinal) || !functions[next].HasSameSignature(function))
                return false;

            next++;
        }

        return next == functions.Count;
    }

    /// <summary>The signatures of the functions that the body of <paramref name="call"/> calls, in name order.</summary>
    private static List<InlineFunctionDefinition> SignaturesOf(InlineProcedureCapture call)
    {
        List<InlineFunctionDefinition> signatures = new(call.Record.CalledFunctions.Count);

        foreach (string name in call.Record.CalledFunctions)
        {
            if (Find(call.Functions, name) is { } function)
                signatures.Add(function.SignatureOnly());
        }

        return signatures;
    }

    /// <summary>
    /// The function called exactly <paramref name="name"/>, or null. <c>DROP FUNCTION</c> refuses while a body
    /// calls the function, so null means a schema that was changed around that check. The body then does not
    /// compile, and the <c>CALL</c> reports the name.
    /// </summary>
    private static InlineFunctionDefinition? Find(InlineFunctionSet set, string name) =>
        set.Find(name)?.Record is { } function && string.Equals(function.Name, name, StringComparison.Ordinal) ? function : null;

    internal static InlineProcedureBinding Create(InlineProcedureCapture call, InlineFunctionRuntime runtime, string? databaseName)
    {
        InlineProcedureDefinition record = call.Record;
        List<InlineFunctionDefinition> functions = SignaturesOf(call);
        string label = (databaseName ?? "") + "." + record.Name;

#if CAMUSDB_BROWSER
        return new InlineProcedureBinding(
            record, runtime, functions, label, unit: null, runner: null,
            new CamusDBException(
                CamusDBErrorCodes.InlineFunctionUnavailableOnNode,
                $"Procedure '{record.Name}' cannot run in this build of the server: it has no C# compiler"),
            retryAt: 0);
#else
        InlineFunctionUnit unit = runtime.AcquireProcedure(InlineProcedureSource.For(record, functions), label);

        if (unit.Procedure is { } runner)
            return new InlineProcedureBinding(record, runtime, functions, label, unit, runner, failure: null, retryAt: 0);

        CamusDBException failure = unit.Failure
            ?? new CamusDBException(CamusDBErrorCodes.InlineFunctionUnavailableOnNode, $"Procedure '{record.Name}' has no compiled code on this node");
        long retryAt = unit.RetryAt;

        // A failed binding keeps the reason and no reference on the unit.
        runtime.Release(unit, label);
        return new InlineProcedureBinding(record, runtime, functions, label, unit: null, runner: null, failure, retryAt);
#endif
    }

    /// <summary>
    /// Gives the compiled code back, once. A call that still runs is not affected: the delegate it holds keeps
    /// the code loaded until it ends.
    /// </summary>
    internal void Retire()
    {
        if (Interlocked.Exchange(ref unit, null) is { } held)
            runtime.Release(held, label);
    }
}
