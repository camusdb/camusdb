
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.CommandsExecutor.Controllers.Functions;

/// <summary>
/// A set-returning function that can stand as a relation in <c>FROM</c> (see
/// <see cref="TableFunctionRegistry"/>). It produces one output column, or several when it declares
/// <see cref="OutputColumns"/> (as <c>jsonb_each</c> does: <c>key</c> and <c>value</c>).
///
/// <para><b>Contract.</b> <see cref="Generate"/> must be lazy: the caller pulls one value at a time and
/// may stop at any point (a <c>LIMIT</c>, a cancelled statement), so an implementation must never
/// build its whole output first. It must also be pure — a function of its arguments only — because the
/// leaf scanner calls it again, from the start, each time a join re-reads its input. A function that
/// cannot be pure (an extension function declared volatile) says so with <see cref="IsVolatile"/>.</para>
///
/// <para>Built-ins live in <see cref="TableFunctionRegistry"/>; a C# extension adds its own through the
/// extensions installed in the statement's database.</para>
/// </summary>
internal abstract class TableFunction
{
    /// <summary>The canonical lower-case name. With no alias, it names the relation and its column.</summary>
    public abstract string Name { get; }

    public abstract int MinArguments { get; }

    public abstract int MaxArguments { get; }

    /// <summary>
    /// The declared type of the output column, which the binder reports before any row exists. A function
    /// with more than one variant (see <see cref="ForArgumentTypes"/>) gives the type of the variant that
    /// runs when no argument type selects another.
    /// </summary>
    public abstract ColumnType OutputType { get; }

    /// <summary>
    /// The variant of this function that runs a call whose arguments have the static types
    /// <paramref name="argumentTypes"/>, as PostgreSQL picks an overload. <c>generate_series</c> has two:
    /// an integer series, and a timestamp series when an argument is a timestamp, a date or an interval.
    /// <see cref="ColumnType.Null"/> stands for an argument whose type the statement does not show, such
    /// as a NULL or a bare parameter. The default is this function.
    ///
    /// <para>The binder calls it and declares the column with the <see cref="OutputType"/> of the result,
    /// so the choice depends on the statement only, never on parameter values, and a cached binding stays
    /// valid. The leaf scan and the planner find the same variant again from that declared type through
    /// <see cref="ForOutputType"/>, so <c>ForOutputType(ForArgumentTypes(t).OutputType)</c> must return
    /// <c>ForArgumentTypes(t)</c>.</para>
    /// </summary>
    public virtual TableFunction ForArgumentTypes(ReadOnlySpan<ColumnType> argumentTypes) => this;

    /// <summary>
    /// The variant whose output column has the type <paramref name="outputType"/> that the binder declared
    /// (see <see cref="ForArgumentTypes"/>). The default is this function.
    /// </summary>
    public virtual TableFunction ForOutputType(ColumnType outputType) => this;

    /// <summary>The element type of an array output column, or null for a scalar output.</summary>
    public virtual ColumnType? OutputElementType => null;

    /// <summary>
    /// The output column's name when the call has no column alias, or null to name it after the
    /// relation (the function name, or its alias), as <c>generate_series</c> does.
    /// </summary>
    public virtual string? DefaultColumnName => null;

    /// <summary>
    /// True when <see cref="Generate"/> can yield other values for the same arguments, which breaks the
    /// purity rule above. The leaf scan then keeps the output for the statement after the first read,
    /// so every re-read sees the same rows, and the statement never uses the result cache.
    /// </summary>
    public virtual bool IsVolatile => false;

    /// <summary>How many values the leaf scan pulls between two cancellation checks.</summary>
    public virtual int CancellationCheckInterval => 1024;

    /// <summary>
    /// Yields the output values for already-evaluated <paramref name="arguments"/>. Argument errors
    /// are raised when the first value is pulled, before any value is yielded.
    /// </summary>
    public abstract IEnumerable<ColumnValue> Generate(IReadOnlyList<ColumnValue> arguments);

    /// <summary>
    /// The names and types of the output columns of a function with more than one, in order; null for
    /// a one-column function, whose column follows <see cref="OutputType"/> and the naming rule of
    /// <see cref="DefaultColumnName"/>. A column alias list renames them from the left.
    /// </summary>
    public virtual IReadOnlyList<(string Name, ColumnType Type)>? OutputColumns => null;

    /// <summary>
    /// Yields one array of values per output row, one value per output column. The default wraps
    /// <see cref="Generate"/> for a one-column function; a function with <see cref="OutputColumns"/>
    /// overrides it. The same laziness and purity rules apply.
    /// </summary>
    public virtual IEnumerable<ColumnValue[]> GenerateRows(IReadOnlyList<ColumnValue> arguments)
    {
        foreach (ColumnValue value in Generate(arguments))
            yield return [value];
    }

    /// <summary>
    /// The exact number of values <see cref="Generate"/> would yield, or null when the arguments do
    /// not determine it without an error (a wrong type, an invalid step). The planner uses it as the
    /// row estimate of the leaf.
    /// </summary>
    public abstract long? CountRows(IReadOnlyList<ColumnValue> arguments);
}
