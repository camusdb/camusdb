/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

#if !CAMUSDB_BROWSER

using System.Text;
using CamusDB.Core.Catalogs.Models;
using Microsoft.CodeAnalysis.CSharp;

namespace CamusDB.Core.Extensions.Inline;

/// <summary>
/// Writes the methods through which the body of a trigger or a procedure calls the inline functions of
/// the database: one private method per function, named as the function, so the body calls
/// <c>slugify(title)</c>. Each method goes through a delegate of the engine
/// (<see cref="InlineFunctionRuntime.FunctionStubs"/>), which applies the function's own NULL rule and
/// budget. The delegates sit in an array field with the reserved prefix, which the body cannot name.
/// </summary>
internal static class InlineFunctionStubs
{
    /// <summary>The field of the generated class that holds one delegate per function, in the order of the source.</summary>
    public const string DelegatesField = InlineFunctionSyntaxChecker.ReservedPrefix + "_functions";

    /// <summary>
    /// The C# spelling of a property or stub name: a reserved keyword (<c>class</c>, <c>event</c>)
    /// gets a verbatim <c>@</c>, so the body writes <c>NEW.@class</c>. A contextual keyword
    /// (<c>value</c>, <c>var</c>) is a valid name as it is.
    /// </summary>
    public static string MemberName(string name) =>
        SyntaxFacts.GetKeywordKind(name) != SyntaxKind.None ? "@" + name : name;

    /// <summary>
    /// Appends what the stubs of <paramref name="functions"/> add to the identity of a unit: each name and
    /// signature. The body of a function is not part of it, because the stub calls the function through a
    /// delegate.
    /// </summary>
    public static void AppendKey(StringBuilder text, IReadOnlyList<InlineFunctionDefinition> functions)
    {
        foreach (InlineFunctionDefinition function in functions)
        {
            text.Append(function.Name).Append('(');
            InlineFunctionSignature.AppendParameters(text, function.Parameters);
            text.Append("):").Append((int)function.ReturnType).Append(':').Append(function.ReturnElementType is { } r ? (int)r : -1)
                .Append(':').Append(function.NullInput == InlineFunctionNullInput.Called ? "called" : "strict").Append('\n');
        }
    }

    /// <summary>
    /// Appends the stub of each function whose name <paramref name="isMemberName"/> accepts. The others get
    /// no stub, because a member of the generated class has that name; the body reaches them through SQL.
    /// </summary>
    public static void Append(StringBuilder text, IReadOnlyList<InlineFunctionDefinition> functions, Func<string, bool> isMemberName)
    {
        for (int i = 0; i < functions.Count; i++)
        {
            if (isMemberName(functions[i].Name))
                AppendStub(text, functions[i], i);
        }
    }

    /// <summary>
    /// <c>private string? slugify(string? s) => (string?)functions[0](new object?[] { s });</c>. The
    /// parameters have the nullable CLR types of the function's SQL types; the engine's delegate maps
    /// the values and applies the function's own NULL rule and budget.
    /// </summary>
    private static void AppendStub(StringBuilder text, InlineFunctionDefinition function, int index)
    {
        string result = InlineFunctionSignature.CSharpTypeName(function.ReturnType, function.ReturnElementType, nullable: true);

        text.Append("\n        private ").Append(result).Append(' ').Append(MemberName(function.Name)).Append('(');

        for (int i = 0; i < function.Parameters.Count; i++)
        {
            InlineFunctionParameter parameter = function.Parameters[i];
            text.Append(i > 0 ? ", " : "")
                .Append(InlineFunctionSignature.CSharpTypeName(parameter.Type, parameter.ElementType, nullable: true))
                .Append(" p").Append(i);
        }

        text.Append(") => (").Append(result).Append(')').Append(DelegatesField).Append('[').Append(index).Append("](new object?[] { ");

        for (int i = 0; i < function.Parameters.Count; i++)
            text.Append(i > 0 ? ", " : "").Append('p').Append(i);

        text.Append(" });\n");
    }
}

#endif
