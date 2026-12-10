/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

#if !CAMUSDB_BROWSER

using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using CamusDB.Core.Catalogs.Models;
using Microsoft.CodeAnalysis.CSharp;

namespace CamusDB.Core.Extensions.Inline;

/// <summary>
/// Writes the class that holds a procedure body. The body is an async instance method whose parameters are
/// the parameters of the procedure, each with the nullable CLR type of its SQL type. The instance holds the
/// rest of what the body sees by name:
/// <list type="bullet">
/// <item><c>Sql</c>: the typed session, which runs with the rights of the procedure's owner.</item>
/// <item><c>ProcedureName</c>: the name of the procedure.</item>
/// <item>One private method per inline function that the body calls (<see cref="InlineFunctionStubs"/>).</item>
/// </list>
/// <para>The same rules as <see cref="InlineTriggerWrapper"/>: the budget object and the delegate array sit
/// in fields with the reserved prefix, the body can declare no member, and so every member of the class
/// apart from <c>Body</c> and <c>Run</c> is the server's.</para>
///
/// <para><c>Run</c> takes the arguments as an array of boxed values, because the engine binds every
/// procedure through one delegate type. The casts in <c>Run</c> are the server's code. The engine converts
/// each argument to the declared type first (<see cref="InlineFunctionRuntime.ProcedureArguments"/>), so
/// they do not fail.</para>
/// </summary>
internal static class InlineProcedureWrapper
{
    public const string TypePrefix = "Pr_";

    private const string SqlMember = "Sql";

    private const string NameMember = "ProcedureName";

    /// <summary>
    /// The identity of a procedure unit: the parameters, the body, the language version, the rule revision
    /// and the signatures of the functions the body calls. Two procedures with the same key share a unit.
    /// </summary>
    public static string UnitKey(InlineProcedureSource source)
    {
        StringBuilder text = new(source.Source.Length + 256);
        text.Append("procedure\n").Append(InlineFunctionCompiler.LanguageName).Append('\n');
        text.Append(InlineFunctionAllowList.Revision.ToString(CultureInfo.InvariantCulture)).Append('\n');

        foreach (InlineFunctionParameter parameter in source.Parameters)
            text.Append(parameter.Name).Append(' ').Append(InlineFunctionSignature.SqlTypeName(parameter.Type, parameter.ElementType)).Append('\n');

        text.Append("--\n");
        InlineFunctionStubs.AppendKey(text, source.Functions);
        text.Append("--\n").Append(source.Source);

        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text.ToString())));
    }

    /// <summary>
    /// Why <paramref name="name"/> cannot be the name of a parameter, or null when it can be. The general
    /// rules for a C# parameter name are the compiler's (<c>InlineFunctionCompiler</c>); these come from the
    /// class around the body.
    /// </summary>
    public static string? RefuseParameterName(string name) => name switch
    {
        SqlMember or NameMember => $"the body sees '{name}' as a member of its class",
        "await" => "the body is an asynchronous method, where 'await' is a keyword",
        _ => null,
    };

    /// <summary>
    /// True when a function can have a method in the class. <c>nameof</c> is left out because C# reads
    /// <c>nameof(x)</c> as a call of a method with that name when one exists.
    /// </summary>
    public static bool IsStubName(string name) =>
        SyntaxFacts.IsValidIdentifier(name) && !name.StartsWith(InlineFunctionSyntaxChecker.ReservedPrefix, StringComparison.Ordinal) &&
        name is not (SqlMember or NameMember or "Body" or "Run" or "nameof" or "await");

    public static string Source(InlineProcedureSource source, string unit)
    {
        string type = TypePrefix + unit;
        StringBuilder text = new(1024);

        text.Append("using System;\nusing System.Collections.Generic;\nusing System.Globalization;\nusing System.Linq;\n");
        text.Append("using System.Text;\nusing System.Text.RegularExpressions;\nusing System.Threading.Tasks;\n");
        text.Append("using CamusDB.Extensions;\nusing CamusDB.Extensions.Inline;\n\n");
        text.Append("namespace CamusDB.Inline\n{\n    public sealed class ").Append(type).Append("\n    {\n");

        text.Append("        private readonly string ").Append(NameMember).Append(";\n");
        text.Append("        private readonly InlineSqlSession ").Append(SqlMember).Append(";\n");
        text.Append("        private readonly TriggerBudget ").Append(InlineFunctionBudgetRewriter.FrameField).Append(";\n");
        text.Append("        private readonly Func<object?[], object?>[] ").Append(InlineFunctionStubs.DelegatesField).Append(";\n\n");

        text.Append("        private ").Append(type).Append("(string name, TriggerBudget frame, InlineSqlSession sql, Func<object?[], object?>[] functions)\n        {\n");
        text.Append("            ").Append(NameMember).Append(" = name;\n            ").Append(SqlMember).Append(" = sql;\n");
        text.Append("            ").Append(InlineFunctionBudgetRewriter.FrameField).Append(" = frame;\n");
        text.Append("            ").Append(InlineFunctionStubs.DelegatesField).Append(" = functions;\n        }\n\n");

        text.Append("        public static Task Run(string name, object?[] arguments, TriggerBudget frame, InlineSqlSession sql, Func<object?[], object?>[] functions) =>\n");
        text.Append("            new ").Append(type).Append("(name, frame, sql, functions).Body(");

        for (int i = 0; i < source.Parameters.Count; i++)
            text.Append(i > 0 ? ", " : "").Append('(').Append(ClrType(source.Parameters[i])).Append(")arguments[").Append(i).Append(']');

        text.Append(");\n\n        private async Task Body(");

        for (int i = 0; i < source.Parameters.Count; i++)
            text.Append(i > 0 ? ", " : "").Append(ClrType(source.Parameters[i])).Append(' ').Append(source.Parameters[i].Name);

        text.Append(")\n        {\n        }\n");

        InlineFunctionStubs.Append(text, source.Functions, IsStubName);

        text.Append("    }\n}\n");
        return text.ToString();
    }

    private static string ClrType(InlineFunctionParameter parameter) =>
        InlineFunctionSignature.CSharpTypeName(parameter.Type, parameter.ElementType, nullable: true);
}

#endif
