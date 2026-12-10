/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;

namespace CamusDB.Core.Extensions.Inline;

/// <summary>
/// Everything the compiler needs to build one inline procedure unit: the parameters, the body, and the
/// inline functions the body calls. A unit is keyed by all of it.
///
/// <para><b>Only the functions the body names.</b> A method for every function of the database would make
/// each new function part of the code of every procedure. All of them would then compile again after each
/// <c>CREATE FUNCTION</c>, and a function with the name of a .NET type (<c>Math</c>) would stop the bodies
/// that use that type from compiling. A user who can create functions could break the procedures of other
/// users that way.</para>
/// </summary>
internal sealed class InlineProcedureSource
{
    /// <summary>The procedure name, for messages. The body reads the name at run time, so it is not part of the code.</summary>
    public required string Name { get; init; }

    /// <summary>The parameters, in call order.</summary>
    public required IReadOnlyList<InlineFunctionParameter> Parameters { get; init; }

    /// <summary>The language of the body.</summary>
    public required string Language { get; init; }

    /// <summary>The C# language version the record was created with; empty for a record that has none.</summary>
    public required string LanguageVersion { get; init; }

    /// <summary>The C# body.</summary>
    public required string Source { get; init; }

    /// <summary>
    /// The inline functions that the body calls, in name order; each becomes a method of the generated class.
    /// Only their signatures are part of the code, because a method calls its function through a delegate.
    /// </summary>
    public required IReadOnlyList<InlineFunctionDefinition> Functions { get; init; }

    /// <summary>The compile input of <paramref name="procedure"/> with the functions given.</summary>
    public static InlineProcedureSource For(InlineProcedureDefinition procedure, IReadOnlyList<InlineFunctionDefinition> functions) => new()
    {
        Name = procedure.Name,
        Parameters = procedure.Parameters,
        Language = procedure.Language,
        LanguageVersion = procedure.LanguageVersion,
        Source = procedure.Source,
        Functions = functions,
    };
}

/// <summary>
/// The functions that a procedure body needs, found once by the compile of <c>CREATE PROCEDURE</c>. The DDL
/// writes them into the record (<see cref="InlineProcedureDefinition.CalledFunctions"/> and
/// <see cref="InlineProcedureDefinition.SqlFunctions"/>), so no later reader parses the body.
/// </summary>
/// <param name="Functions">The inline functions that the body calls as methods, in name order, as they were at the compile.</param>
/// <param name="SqlFunctions">The names that the SQL of the body calls as functions, in lower case and sorted.</param>
internal sealed record InlineProcedureReferences(IReadOnlyList<InlineFunctionDefinition> Functions, IReadOnlyList<string> SqlFunctions)
{
    /// <summary>
    /// True when the body also compiles against <paramref name="functions"/>: each function it calls is still
    /// there, with the same parameter types and result type. The body compiles with no lock held, so the DDL
    /// asks this again under the lock that the function DDL takes too.
    /// </summary>
    public bool FitsIn(IReadOnlyDictionary<string, InlineFunctionDefinition> functions)
    {
        foreach (InlineFunctionDefinition function in Functions)
        {
            if (!functions.TryGetValue(function.Name, out InlineFunctionDefinition? current) ||
                !string.Equals(current.Name, function.Name, StringComparison.Ordinal) ||
                !current.HasSameSignature(function))
                return false;
        }

        return true;
    }

    /// <summary>Writes the references into a record that is not published yet.</summary>
    public void WriteTo(InlineProcedureDefinition procedure)
    {
        procedure.CalledFunctions = [.. Functions.Select(function => function.Name)];
        procedure.SqlFunctions = [.. SqlFunctions];
    }
}
