/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

#if !CAMUSDB_BROWSER

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.SQLParser;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace CamusDB.Core.Extensions.Inline;

/// <summary>
/// Finds the functions that a new procedure body needs, while the compiler checks the body. One instance
/// belongs to one compile of <c>CREATE PROCEDURE</c>.
///
/// <para><b>On the compile thread.</b> The C# parse and the SQL parses are the cost of a body that a user
/// wrote. The compile thread runs them after the source size check, in a compile slot and under the compile
/// time limit. A body cannot declare a <c>const string</c>, so its SQL texts together are no longer than the
/// body. The DDL then uses the result and parses nothing while it holds a lock.</para>
///
/// <para><b>Two kinds of calls.</b> A call in C# (<c>slugify(title)</c>) needs a method in the class around
/// the body, so it is found before the first compile (<see cref="Wrap"/>). A call in SQL
/// (<c>Sql.QueryAsync("SELECT slugify(title) FROM posts")</c>) is found after the symbol check, which makes
/// sure that each SQL text is a constant and reports the texts (<see cref="ReadSql"/>).</para>
/// </summary>
/// <param name="procedure">The record of the new procedure.</param>
/// <param name="functions">The inline functions of the database.</param>
internal sealed class InlineProcedureReferenceReader(
    InlineProcedureDefinition procedure, IReadOnlyDictionary<string, InlineFunctionDefinition> functions)
{
    private IReadOnlyList<InlineFunctionDefinition> called = [];

    private IReadOnlyList<string> sqlFunctions = [];

    /// <summary>The result. Complete when the compile ended without an error.</summary>
    public InlineProcedureReferences References => new(called, sqlFunctions);

    /// <summary>Finds the functions that the parsed <paramref name="body"/> calls, and writes the class for them.</summary>
    public string Wrap(BlockSyntax body, string unit)
    {
        called = CalledFunctions(body);
        return InlineProcedureWrapper.Source(InlineProcedureSource.For(procedure, called), unit);
    }

    /// <summary>
    /// Reads the function names from the SQL texts of the body. A text that does not parse gives no name: each
    /// run of it fails, with or without the functions. A name that SQL calls in a <c>FROM</c> clause counts too.
    /// </summary>
    public void ReadSql(IReadOnlyCollection<string> texts, CancellationToken cancellation)
    {
        SortedSet<string> names = new(StringComparer.Ordinal);

        foreach (string text in texts)
        {
            cancellation.ThrowIfCancellationRequested();

            NodeAst statement;

            try
            {
                statement = SQLParserProcessor.Parse(text);
            }
            catch (CamusDBException)
            {
                continue;
            }

            NodeAstWalk.Any(statement, node =>
            {
                if (node.nodeType is NodeType.ExprFuncCall or NodeType.TableFunctionReference && node.leftAst?.yytext is { Length: > 0 } name)
                    names.Add(name.ToLowerInvariant());

                return false;
            });
        }

        sqlFunctions = [.. names];
    }

    private List<InlineFunctionDefinition> CalledFunctions(BlockSyntax body)
    {
        List<InlineFunctionDefinition> found = [];

        if (functions.Count == 0)
            return found;

        foreach (string name in InlineBodyReferences.CalledNames(body))
        {
            // The map finds a name in any case, and C# does not. The name of a parameter hides a function of
            // that name everywhere in the body.
            if (functions.TryGetValue(name, out InlineFunctionDefinition? function) &&
                string.Equals(function.Name, name, StringComparison.Ordinal) &&
                InlineProcedureWrapper.IsStubName(name) &&
                !procedure.Parameters.Exists(parameter => string.Equals(parameter.Name, name, StringComparison.Ordinal)))
                found.Add(function);
        }

        found.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name));
        return found;
    }
}

#endif
