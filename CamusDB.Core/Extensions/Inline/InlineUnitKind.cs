/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Extensions.Inline;

/// <summary>
/// The shapes of inline C# that the server compiles. They share the pipeline and differ in what the
/// body sees. A function body gets its parameters and returns one value. A trigger body gets the row of
/// the event and a SQL session. A procedure body gets its parameters and a SQL session. The last two can
/// await that session; see <see cref="InlineUnitKinds.RunsSql"/>.
/// </summary>
internal enum InlineUnitKind
{
    Function,

    Trigger,

    Procedure,
}

/// <summary>The one property of a unit kind that decides most branches of the pipeline.</summary>
internal static class InlineUnitKinds
{
    /// <summary>
    /// True for a body that runs SQL through a session: a trigger and a procedure. Such a body is an
    /// <c>async</c> instance method of a class the server writes, and the members of that class are what it
    /// sees by name. Its budget is an object in a field of the class, because the code after an <c>await</c>
    /// can run on another thread. A function body is a static method with a budget in a thread-static slot,
    /// and can neither await nor run SQL.
    /// </summary>
    public static bool RunsSql(this InlineUnitKind kind) => kind is InlineUnitKind.Trigger or InlineUnitKind.Procedure;
}
