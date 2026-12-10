/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Runtime.CompilerServices;
using System.Threading;

namespace CamusDB.Extensions.Inline;

/// <summary>
/// The budgets of one run of a body that can await: one fire of an inline trigger, or one <c>CALL</c> of
/// an inline procedure. The same checks as <see cref="CallBudget"/>, kept in an object that the server's
/// rewrite passes to every check instead of a thread-static slot. The text below says "trigger" and "fire"
/// for both.
///
/// <para><b>Why an object and not the thread-static slot.</b> A trigger body can <c>await</c> the
/// SQL it runs, and the thread that continues after the await is not always the thread that
/// started. A thread-static slot would be the budget of another call or none at all. The rewrite
/// gives the body a field that holds this object and makes every tick, array creation and regex
/// timeout a call on it; lambdas and local functions in the body reach it through the object they
/// belong to.</para>
///
/// <para><b>Allocation across an await.</b> The runtime counts allocated bytes per thread, so the
/// count is correct only for one thread between two points. The session that runs the body's SQL is
/// server code: it calls <see cref="Suspend"/> before the statement and <see cref="Resume"/> just
/// before it returns to the body, which banks the bytes used so far and takes a new baseline on the
/// current thread. A tick that runs on another thread than the one of the last baseline takes a new
/// baseline too, so a continuation that changes threads outside a session call loses at most the
/// bytes between the change and the next tick, never the bytes before it.</para>
///
/// <para><b>Time across an await.</b> The time budget is for the body's own work. The time a
/// statement takes inside the session is added to the deadline on <see cref="Resume"/>, so a slow
/// statement is bounded by its own limits and not by the trigger's, and a body that runs SQL in a
/// loop meets the transaction's mutation limit, not this one.</para>
///
/// <para><b>The statement's deadline is not extended.</b> The statement that fired the trigger can
/// have a time limit of its own. The body never runs past it, whatever time its SQL took: the
/// deadline of the body is capped by it when the fire starts and again on each
/// <see cref="Resume"/>.</para>
///
/// <para><b>A failed check stops the fire for good</b>, as in <see cref="CallBudget"/>: the first
/// failed check records its exception, every later tick throws it again, and the <c>finally</c>
/// blocks of the body do nothing while <see cref="Stopped"/> is true.</para>
/// </summary>
public sealed class TriggerBudget
{
    private readonly long allocationLimit;

    private readonly int arrayLimit;

    /// <summary>The deadline of the statement that fired the trigger; <see cref="long.MaxValue"/> for none.</summary>
    private readonly long statementDeadline;

    private long deadline;

    private long allocationBase;

    /// <summary>Bytes banked by earlier segments of the body, between suspensions and thread changes.</summary>
    private long allocationBanked;

    private int threadId;

    private long suspendedAt;

    /// <summary>The exception of the first budget check that failed in this fire, or null.</summary>
    private Exception? stop;

    /// <param name="timeoutMilliseconds">The time the body's own work may take; 0 or less for no limit.</param>
    /// <param name="allocationLimitBytes">The managed bytes the body may allocate; 0 or less for no limit.</param>
    /// <param name="arrayLimit">The most elements of an array the body creates; 0 or less for no limit.</param>
    public TriggerBudget(int timeoutMilliseconds, long allocationLimitBytes, int arrayLimit)
        : this(timeoutMilliseconds, allocationLimitBytes, arrayLimit, long.MaxValue)
    {
    }

    /// <param name="timeoutMilliseconds">The time the body's own work may take; 0 or less for no limit.</param>
    /// <param name="allocationLimitBytes">The managed bytes the body may allocate; 0 or less for no limit.</param>
    /// <param name="arrayLimit">The most elements of an array the body creates; 0 or less for no limit.</param>
    /// <param name="statementDeadline">
    /// The <see cref="Environment.TickCount64"/> value the body never runs past: the deadline of the
    /// statement that fired it. <see cref="long.MaxValue"/> for none.
    /// </param>
    public TriggerBudget(int timeoutMilliseconds, long allocationLimitBytes, int arrayLimit, long statementDeadline)
    {
        this.statementDeadline = statementDeadline;
        deadline = Math.Min(
            timeoutMilliseconds > 0 ? Environment.TickCount64 + timeoutMilliseconds : long.MaxValue,
            statementDeadline);
        allocationLimit = allocationLimitBytes > 0 ? allocationLimitBytes : long.MaxValue;
        this.arrayLimit = arrayLimit > 0 ? arrayLimit : int.MaxValue;
        allocationBase = GC.GetAllocatedBytesForCurrentThread();
        threadId = Environment.CurrentManagedThreadId;
    }

    /// <summary>The bytes the body allocated so far, on this thread and banked from earlier segments.</summary>
    private long Allocated
    {
        get
        {
            if (threadId != Environment.CurrentManagedThreadId)
            {
                // Another thread continues the body: its counter has no relation to the baseline.
                allocationBase = GC.GetAllocatedBytesForCurrentThread();
                threadId = Environment.CurrentManagedThreadId;
            }

            return allocationBanked + GC.GetAllocatedBytesForCurrentThread() - allocationBase;
        }
    }

    /// <summary>
    /// True after a budget check of this fire failed. The compiled body reads it at the start of every
    /// <c>finally</c> block and does nothing there when it is true.
    /// </summary>
    public bool Stopped => stop is not null;

    /// <summary>
    /// The exception of the first failed check of this fire. The compiled body throws it after a
    /// <c>try</c> statement whose <c>finally</c> block cannot end, where control arrives only when
    /// that block was skipped.
    /// </summary>
    public Exception StopCause() =>
        stop ?? new InvalidOperationException("An inline body skipped a finally block with no stopped budget.");

    /// <summary>
    /// The check at the start of every loop pass, lambda, local function, <c>catch</c> block and
    /// <c>finally</c> block of the body.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Tick()
    {
        // An exception thrown inside a filter is dropped, so the body meets the first failure again here.
        if (stop is not null)
            ThrowAgain(stop);

        if (Environment.TickCount64 > deadline)
            ThrowTime();

        if (Allocated > allocationLimit)
            ThrowAllocation(allocationLimit);

        if (!RuntimeHelpers.TryEnsureSufficientExecutionStack())
            ThrowStack();
    }

    /// <summary>Called by the server's session before it runs a statement for the body.</summary>
    public void Suspend()
    {
        allocationBanked = Allocated;
        suspendedAt = Environment.TickCount64;
    }

    /// <summary>Called by the server's session just before it returns to the body.</summary>
    public void Resume()
    {
        allocationBase = GC.GetAllocatedBytesForCurrentThread();
        threadId = Environment.CurrentManagedThreadId;

        if (deadline != long.MaxValue && suspendedAt != 0)
            deadline = Math.Min(deadline + Math.Max(0, Environment.TickCount64 - suspendedAt), statementDeadline);

        suspendedAt = 0;
    }

    /// <summary>The same as <see cref="NewArray{T}(int)"/> for a size that is a <c>long</c> or a <c>uint</c>.</summary>
    public T[] NewArray<T>(long length)
    {
        if (length > int.MaxValue)
            return NewArray<T>(int.MaxValue);

        return NewArray<T>(length < int.MinValue ? -1 : (int)length);
    }

    /// <summary>The same as <see cref="NewArray{T}(int)"/> for a size that is a <c>ulong</c>.</summary>
    public T[] NewArray<T>(ulong length) => NewArray<T>(length > int.MaxValue ? int.MaxValue : (int)length);

    /// <summary>The replacement of <c>new T[length]</c> in a body: refuses a length over the array limit or the memory left.</summary>
    public T[] NewArray<T>(int length)
    {
        if (length < 0)
            throw new OverflowException("Arithmetic operation resulted in an overflow.");

        if (length > arrayLimit)
            throw Stop(new CallBudgetExceededException(
                CallBudgetKind.ArrayLength,
                $"an array of {length} elements is larger than the limit of {arrayLimit} elements"));

        if (Allocated + (long)length * Unsafe.SizeOf<T>() > allocationLimit)
            ThrowAllocation(allocationLimit);

        return new T[length];
    }

    /// <summary>The match timeout a body asked for, cut to the time the body has left.</summary>
    public TimeSpan RegexTimeout(TimeSpan requested)
    {
        if (requested <= TimeSpan.Zero || deadline == long.MaxValue)
            return requested;

        long left = deadline - Environment.TickCount64;

        if (left <= 0)
            ThrowTime();

        TimeSpan limit = TimeSpan.FromMilliseconds(left);
        return requested < limit ? requested : limit;
    }

    /// <summary>
    /// Records <paramref name="cause"/> as the reason this fire stops, unless an earlier check recorded
    /// one, and returns it for the caller to throw.
    /// </summary>
    private Exception Stop(Exception cause)
    {
        stop ??= cause;
        return cause;
    }

    private void ThrowStack() => throw Stop(new InsufficientExecutionStackException());

    private static void ThrowAgain(Exception stop) => throw stop;

    private void ThrowTime() =>
        throw Stop(new CallBudgetExceededException(CallBudgetKind.Time, "the body ran longer than its time limit"));

    private void ThrowAllocation(long limit) =>
        throw Stop(new CallBudgetExceededException(
            CallBudgetKind.Allocation, $"the body allocated more than its memory limit of {limit} bytes"));
}
