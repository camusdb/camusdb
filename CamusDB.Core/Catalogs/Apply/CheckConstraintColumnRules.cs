/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.Catalogs.Apply;

/// <summary>
/// Keeps CHECK constraints consistent with the columns they read when a column is renamed or dropped.
///
/// <para>A CHECK stores its condition as SQL text and its columns by name
/// (<see cref="CheckConstraintSchema"/>), so a column change has to rewrite the constraint too. A
/// condition that still names a column the table no longer has passes every row: the evaluator reads a
/// missing column as NULL, and a NULL condition passes. <c>SHOW CREATE TABLE</c> still prints such a
/// constraint, and its text no longer replays.</para>
///
/// <para>A column reference here is what <c>CREATE TABLE</c> and <c>ADD CONSTRAINT</c> validated as one:
/// every identifier of the condition except the name of a called function and the target type of a
/// CAST.</para>
///
/// <para>The methods called from a delta apply are deterministic: every node parses the same stored
/// text and renders the same result, so every node holds the same constraint after the apply. They never
/// change a published constraint in place. DML reads <see cref="TableSchema.CheckConstraints"/> without
/// the schema lock, and the proposer's dry run applies to a clone that shares the constraint objects
/// with the live schema.</para>
/// </summary>
internal static class CheckConstraintColumnRules
{
    /// <summary>
    /// Refuses to drop a column that a CHECK constraint reads, with an error that names the
    /// constraint. Called by the DDL service before the drop changes anything, as for an index column.
    /// </summary>
    internal static void RequireColumnNotInCheck(TableSchema table, string columnName)
    {
        if (table.CheckConstraints is not { Count: > 0 } checks)
            return;

        foreach (CheckConstraintSchema check in checks)
        {
            if (Reads(check, columnName))
                throw new CamusDBException(
                    CamusDBErrorCodes.DependentObjectsExist,
                    $"Cannot drop column '{table.Name}.{columnName}': CHECK constraint '{check.Name}' reads it. Drop the constraint first");
        }
    }

    /// <summary>
    /// The constraints of <paramref name="checks"/> that do not read <paramref name="columnName"/>, or
    /// <see langword="null"/> when every constraint is kept.
    ///
    /// <para>Used by the DROP COLUMN apply. The DDL service refuses such a drop first
    /// (<see cref="RequireColumnNotInCheck"/>), so this matters only for an entry that reaches the log
    /// without that check: one proposed by an older node, or one that raced an ADD CONSTRAINT. The
    /// constraint goes with the column, as in PostgreSQL. Enforcement does not change, because a
    /// condition over a missing column passes every row, and the stored schema stays replayable.</para>
    /// </summary>
    internal static List<CheckConstraintSchema>? WithoutChecksReading(List<CheckConstraintSchema>? checks, string columnName)
    {
        if (checks is not { Count: > 0 })
            return null;

        List<CheckConstraintSchema>? kept = null;

        for (int i = 0; i < checks.Count; i++)
        {
            CheckConstraintSchema check = checks[i];

            if (Reads(check, columnName))
            {
                if (kept is null)
                {
                    kept = new(checks.Count - 1);
                    for (int j = 0; j < i; j++)
                        kept.Add(checks[j]);
                }

                continue;
            }

            kept?.Add(check);
        }

        return kept;
    }

    /// <summary>
    /// The constraints of <paramref name="checks"/> with every reference to <paramref name="oldName"/>
    /// renamed to <paramref name="newName"/>, or <see langword="null"/> when no constraint reads the
    /// column. A constraint that reads it is replaced by a new object with a new expression text, new
    /// referenced columns and a parsed condition built from that text, so it matches what a reload
    /// produces.
    ///
    /// <para>Runs before the rename changes anything: a condition that cannot be rendered throws here and
    /// leaves the table as it was.</para>
    /// </summary>
    internal static List<CheckConstraintSchema>? WithColumnRenamed(List<CheckConstraintSchema>? checks, string oldName, string newName) =>
        WithColumnsRenamed(checks, new Dictionary<string, string>(1, StringComparer.OrdinalIgnoreCase) { [oldName] = newName });

    /// <summary>
    /// The constraints of <paramref name="checks"/> with each column reference that is a key of
    /// <paramref name="renames"/> changed to the value of that key, in one pass. One pass lets two columns
    /// swap names: a rename of <c>a</c> to <c>b</c> and of <c>b</c> to <c>a</c> does not merge the two
    /// references. Gives <see langword="null"/> when no constraint reads a renamed column. The keys of
    /// <paramref name="renames"/> must compare without regard to letter case, as a column lookup does.
    ///
    /// <para>The view of a previous schema edition uses this to give the constraints of a copied table the
    /// previous names of its columns (<see cref="Editions.EditionView"/>).</para>
    /// </summary>
    internal static List<CheckConstraintSchema>? WithColumnsRenamed(List<CheckConstraintSchema>? checks, IReadOnlyDictionary<string, string> renames)
    {
        if (checks is not { Count: > 0 } || renames.Count == 0)
            return null;

        List<CheckConstraintSchema>? renamed = null;

        for (int i = 0; i < checks.Count; i++)
        {
            CheckConstraintSchema check = checks[i];
            NodeAst? condition = Parse(check);

            Dictionary<NodeAst, NodeAst>? replacements = condition is null ? null : ReplacementsFor(condition, renames);
            if (replacements is null)
            {
                renamed?.Add(check);
                continue;
            }

            if (renamed is null)
            {
                renamed = new(checks.Count);
                for (int j = 0; j < i; j++)
                    renamed.Add(checks[j]);
            }

            string expression = CheckConditionRenderer.Render(NodeAstWalk.Replace(condition!, replacements));

            renamed.Add(new CheckConstraintSchema
            {
                Name = check.Name,
                Expression = expression,
                ReferencedColumns = RenameReferenced(check.ReferencedColumns, renames),
                ParsedCondition = SQLParserProcessor.ParseCondition(expression),
            });
        }

        return renamed;
    }

    /// <summary>
    /// A new identifier node for each column reference of <paramref name="condition"/> that
    /// <paramref name="renames"/> renames, or <see langword="null"/> when there is none.
    /// </summary>
    private static Dictionary<NodeAst, NodeAst>? ReplacementsFor(NodeAst condition, IReadOnlyDictionary<string, string> renames)
    {
        Dictionary<NodeAst, NodeAst>? replacements = null;

        foreach (NodeAst reference in ColumnReferences(condition))
        {
            if (reference.yytext is null || !renames.TryGetValue(reference.yytext, out string? newName))
                continue;

            replacements ??= new(ReferenceEqualityComparer.Instance);
            replacements[reference] = Identifier(RenderName(newName));
        }

        return replacements;
    }

    /// <summary>True when the condition of <paramref name="check"/> reads <paramref name="columnName"/>.</summary>
    private static bool Reads(CheckConstraintSchema check, string columnName)
    {
        NodeAst? condition = check.ParsedCondition ?? Parse(check);
        return condition is not null && ReferencesTo(condition, columnName).Count > 0;
    }

    /// <summary>
    /// A fresh parse of the stored text. The rename rewrites from the text, never from the cached tree,
    /// so every node starts from the same input.
    /// </summary>
    private static NodeAst? Parse(CheckConstraintSchema check) =>
        string.IsNullOrEmpty(check.Expression) ? null : SQLParserProcessor.ParseCondition(check.Expression);

    /// <summary>
    /// The identifier nodes of <paramref name="condition"/> that reference <paramref name="columnName"/>,
    /// compared case-insensitively as a column lookup is.
    /// </summary>
    private static List<NodeAst> ReferencesTo(NodeAst condition, string columnName)
    {
        List<NodeAst> found = [];

        foreach (NodeAst reference in ColumnReferences(condition))
        {
            if (string.Equals(reference.yytext, columnName, StringComparison.OrdinalIgnoreCase))
                found.Add(reference);
        }

        return found;
    }

    /// <summary>
    /// Every column reference of <paramref name="condition"/>: each identifier node except the name of a
    /// called function and the target type of a CAST. Iterative, because an operator chain is a deep
    /// left-recursive tree.
    /// </summary>
    private static List<NodeAst> ColumnReferences(NodeAst condition)
    {
        List<NodeAst> found = [];
        Stack<NodeAst> pending = new();
        pending.Push(condition);

        while (pending.TryPop(out NodeAst? node))
        {
            switch (node.nodeType)
            {
                case NodeType.Identifier:
                    found.Add(node);
                    continue;

                // The left child is the function name.
                case NodeType.ExprFuncCall:
                    PushIfAny(pending, node.rightAst);
                    continue;

                // The right child is the target type.
                case NodeType.ExprCast:
                    PushIfAny(pending, node.leftAst);
                    continue;
            }

            PushIfAny(pending, node.leftAst);
            PushIfAny(pending, node.rightAst);
            PushIfAny(pending, node.extendedOne);
            PushIfAny(pending, node.extendedTwo);
            PushIfAny(pending, node.extendedThree);
            PushIfAny(pending, node.extendedFour);
            PushIfAny(pending, node.extendedFive);
        }

        return found;
    }

    private static void PushIfAny(Stack<NodeAst> pending, NodeAst? node)
    {
        if (node is not null)
            pending.Push(node);
    }

    private static string[] RenameReferenced(string[] referenced, IReadOnlyDictionary<string, string> renames)
    {
        string[] result = new string[referenced.Length];

        for (int i = 0; i < referenced.Length; i++)
            result[i] = renames.TryGetValue(referenced[i], out string? newName) ? newName : referenced[i];

        return result;
    }

    /// <summary>
    /// The text of a column name in a condition. A name that parses back as the same bare identifier is
    /// written plain, so <c>CHECK (b &gt; 0)</c> reads as the user would write it. Any other name, such
    /// as a keyword (<c>value</c>, <c>true</c>), is written in backquotes, which the parser reads as an
    /// identifier.
    /// </summary>
    private static string RenderName(string name)
    {
        try
        {
            NodeAst parsed = SQLParserProcessor.ParseCondition(name);
            if (parsed.nodeType == NodeType.Identifier && string.Equals(parsed.yytext, name, StringComparison.Ordinal))
                return name;
        }
        catch (CamusDBException)
        {
            // Not a bare identifier: quoted below.
        }

        return "`" + name + "`";
    }

    private static NodeAst Identifier(string text) =>
        new(NodeType.Identifier, null, null, null, null, null, null, null, text);
}
