
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Renders a scalar-expression AST back to SQL text that <b>re-parses to the same expression</b>.
///
/// <para>This is deliberately distinct from <c>PlanRenderer.RenderExpr</c>, which targets
/// human-readable EXPLAIN output and is intentionally lossy — it drops parentheses (so precedence
/// drifts on re-parse) and collapses IN-lists to <c>(...)</c>. Everything
/// rendered here is persisted as text and re-parsed on every node, so a lossy render would silently
/// mean something other than what the user wrote.</para>
///
/// <para><b>Fidelity strategy:</b> parenthesize every <em>compound</em> sub-expression when it
/// appears as an operand, so the parser's precedence can never regroup it (<c>(a OR b) AND c</c>
/// stays grouped, and <c>a OR b AND c</c> renders <c>a OR (b AND c)</c>). Atomic and self-delimiting
/// operands — identifiers, literals, function calls, CAST, CASE — are left unwrapped, so a simple
/// <c>price &gt; 0</c> renders unchanged.</para>
///
/// <para>Any node this class cannot represent faithfully raises rather than emitting an
/// approximation. Subclasses widen what is representable by overriding
/// <see cref="TryRenderExtension"/> — that is how <c>ViewBodyRenderer</c> adds subqueries and full
/// SELECT statements without this class having to know about them, and how
/// <see cref="CheckConditionRenderer"/> stays deliberately narrow (a CHECK may not contain a
/// subquery).</para>
/// </summary>
internal class SqlAstRenderer
{
    /// <summary>Renders one expression to SQL text.</summary>
    public string Render(NodeAst expr)
    {
        StringBuilder sb = new();
        RenderNode(sb, expr);
        return sb.ToString();
    }

    /// <summary>
    /// Hook for node types this base class does not represent. Returns false — the base behavior —
    /// to signal "genuinely unrepresentable", which makes <see cref="RenderNode"/> raise.
    /// </summary>
    protected virtual bool TryRenderExtension(StringBuilder sb, NodeAst expr) => false;

    /// <summary>
    /// The error raised for a node that cannot be rendered. Overridden so each caller's rejection
    /// names the construct the <i>user</i> wrote (a CHECK constraint, a view body) rather than an
    /// internal node type they have no way to act on.
    /// </summary>
    protected virtual CamusDBException Unsupported(NodeAst expr) => new(
        CamusDBErrorCodes.InvalidInput,
        $"Expression cannot be represented as SQL text ({expr.nodeType})");

    /// <summary>
    /// The text of a column, table or alias name, qualified or not. The tree holds a name without its
    /// backquotes, so every name must be written through this method: a name that is a keyword would
    /// otherwise parse back as the keyword. A function name goes through <see cref="FunctionNameText"/>.
    /// </summary>
    protected virtual string NameText(string name) => SqlIdentifier.Quote(name);

    /// <summary>
    /// The text of a function name in a call. The grammar takes backquotes in the qualified form only
    /// (<c>geo.`order`(x)</c>), so an unqualified name is always a plain word and is written as it is.
    /// </summary>
    private static string FunctionNameText(string name) => name.Contains('.') ? SqlIdentifier.Quote(name) : name;

    /// <summary>
    /// True for nodes that are self-delimiting as an operand and never need wrapping parentheses:
    /// leaves (identifiers, literals) and constructs that carry their own bracketing (function
    /// calls, CAST, CASE, <c>ARRAY[…]</c>, and a parenthesized subquery). A subscript counts too:
    /// the postfix <c>[…]</c> binds tighter than every operator, so <c>a[1] + 1</c> re-parses as
    /// <c>(a[1]) + 1</c>.
    /// </summary>
    protected virtual bool IsAtomic(NodeAst e) => e.nodeType is
        NodeType.Identifier or NodeType.Integer or NodeType.Float or NodeType.Bool or
        NodeType.Null or NodeType.String or NodeType.ObjectIdLiteral or
        NodeType.ExprFuncCall or NodeType.ExprCast or NodeType.ExprCase or
        NodeType.ArrayLiteral or NodeType.ExprSubscript or
        NodeType.Placeholder or NodeType.ExprWindowCall;

    /// <summary>Renders <paramref name="e"/> as an operand, wrapping compound expressions in parens.</summary>
    protected void RenderOperand(StringBuilder sb, NodeAst e)
    {
        if (IsAtomic(e))
        {
            RenderNode(sb, e);
            return;
        }

        sb.Append('(');
        RenderNode(sb, e);
        sb.Append(')');
    }

    protected void RenderNode(StringBuilder sb, NodeAst expr)
    {
        switch (expr.nodeType)
        {
            // ── leaves ───────────────────────────────────────────────────────────
            case NodeType.Identifier:
                sb.Append(NameText(expr.yytext ?? throw Unsupported(expr)));
                return;

            case NodeType.Integer:
            case NodeType.Float:
            case NodeType.Bool:
            case NodeType.ObjectIdLiteral:
            case NodeType.BytesLiteral:
            case NodeType.Placeholder:
                sb.Append(expr.yytext ?? throw Unsupported(expr));
                return;

            case NodeType.Null:
                sb.Append("NULL");
                return;

            case NodeType.FollowerReadTimestamp:
                sb.Append(AsOfSystemTimeCall.FollowerReadTimestamp).Append("()");
                return;

            case NodeType.String:
                // yytext carries the source form including its outer quotes; decode it and re-emit in
                // the canonical single-quoted form so it re-lexes to the same string.
                sb.Append(SqlStringLiteral.Quote(SqlStringLiteral.Decode(expr.yytext ?? "")));
                return;

            // ── comparisons ─────────────────────────────────────────────────────
            case NodeType.ExprEquals:            RenderBinary(sb, expr, "="); return;
            case NodeType.ExprNotEquals:         RenderBinary(sb, expr, "<>"); return;
            case NodeType.ExprLessThan:          RenderBinary(sb, expr, "<"); return;
            case NodeType.ExprGreaterThan:       RenderBinary(sb, expr, ">"); return;
            case NodeType.ExprLessEqualsThan:    RenderBinary(sb, expr, "<="); return;
            case NodeType.ExprGreaterEqualsThan: RenderBinary(sb, expr, ">="); return;

            // IS NOT DISTINCT FROM is NOT over this node, and renders as NOT (a IS DISTINCT FROM b).
            case NodeType.ExprIsDistinctFrom:    RenderBinary(sb, expr, "IS DISTINCT FROM"); return;

            // ── boolean combinators ─────────────────────────────────────────────
            case NodeType.ExprAnd: RenderBinary(sb, expr, "AND"); return;
            case NodeType.ExprOr:  RenderBinary(sb, expr, "OR"); return;

            case NodeType.ExprNot:
                sb.Append("NOT ");
                RenderOperand(sb, expr.leftAst!);
                return;

            // A numeric literal operand is always parenthesised: it can itself be negative, and
            // `--5` would re-lex as a line comment.
            case NodeType.ExprNegate:
                sb.Append('-');
                if (expr.leftAst!.nodeType is NodeType.Integer or NodeType.Float)
                {
                    sb.Append('(');
                    RenderNode(sb, expr.leftAst);
                    sb.Append(')');
                }
                else
                    RenderOperand(sb, expr.leftAst);
                return;

            // ── arithmetic ──────────────────────────────────────────────────────
            case NodeType.ExprAdd:  RenderBinary(sb, expr, "+"); return;
            case NodeType.ExprSub:  RenderBinary(sb, expr, "-"); return;
            case NodeType.ExprMult: RenderBinary(sb, expr, "*"); return;
            case NodeType.ExprDiv:  RenderBinary(sb, expr, "/"); return;

            // ── concatenation and bitwise ───────────────────────────────────────
            case NodeType.ExprConcat:     RenderBinary(sb, expr, "||"); return;
            case NodeType.ExprBitAnd:     RenderBinary(sb, expr, "&");  return;
            case NodeType.ExprBitOr:      RenderBinary(sb, expr, "|");  return;
            case NodeType.ExprBitXor:     RenderBinary(sb, expr, "#");  return;
            case NodeType.ExprShiftLeft:  RenderBinary(sb, expr, "<<"); return;
            case NodeType.ExprShiftRight: RenderBinary(sb, expr, ">>"); return;

            // Prefix `~` is bitwise NOT only where an operand starts, and it always does here.
            case NodeType.ExprBitNot:
                sb.Append('~');
                RenderOperand(sb, expr.leftAst!);
                return;

            // ── string matching ─────────────────────────────────────────────────
            case NodeType.ExprLike:  RenderBinary(sb, expr, "LIKE"); return;
            case NodeType.ExprILike: RenderBinary(sb, expr, "ILIKE"); return;

            // ── regex matching ──────────────────────────────────────────────────
            case NodeType.ExprRegexMatch:      RenderBinary(sb, expr, "~");   return;
            case NodeType.ExprRegexMatchCi:    RenderBinary(sb, expr, "~*");  return;
            case NodeType.ExprRegexNotMatch:   RenderBinary(sb, expr, "!~");  return;
            case NodeType.ExprRegexNotMatchCi: RenderBinary(sb, expr, "!~*"); return;

            // ── null tests ──────────────────────────────────────────────────────
            case NodeType.ExprIsNull:
                RenderOperand(sb, expr.leftAst!);
                sb.Append(" IS NULL");
                return;

            case NodeType.ExprIsNotNull:
                RenderOperand(sb, expr.leftAst!);
                sb.Append(" IS NOT NULL");
                return;

            // ── truth tests ─────────────────────────────────────────────────────
            case NodeType.ExprIsTrue:
            case NodeType.ExprIsNotTrue:
            case NodeType.ExprIsFalse:
            case NodeType.ExprIsNotFalse:
                RenderOperand(sb, expr.leftAst!);
                sb.Append(' ').Append(BooleanTruthTest.Describe(expr.nodeType));
                return;

            // ── BETWEEN ─────────────────────────────────────────────────────────
            case NodeType.ExprBetween:
                RenderOperand(sb, expr.leftAst!);
                sb.Append(" BETWEEN ");
                RenderOperand(sb, expr.extendedOne!);
                sb.Append(" AND ");
                RenderOperand(sb, expr.extendedTwo!);
                return;

            // ── IN / NOT IN membership (literal value lists) ────────────────────
            case NodeType.ExprInMembership:
                RenderInList(sb, expr, negated: false);
                return;

            case NodeType.ExprNotInMembership:
                RenderInList(sb, expr, negated: true);
                return;

            // ── ordered quantified comparison (x < ANY (…), x = ALL (…), …) ─────
            // The right operand is always wrapped in the quantifier's own parentheses, so it needs
            // no operand parentheses of its own: `ANY (a + b)` and `ANY ((SELECT …))` both re-parse
            // as one argument of the quantifier call.
            case NodeType.ExprQuantifiedComparison:
                RenderOperand(sb, expr.leftAst!);
                sb.Append(' ')
                  .Append(QuantifiedComparison.OperatorText(QuantifiedComparison.OperatorOf(expr)))
                  .Append(' ')
                  .Append(QuantifiedComparison.QuantifierOf(expr))
                  .Append(" (");
                RenderNode(sb, expr.rightAst ?? throw Unsupported(expr));
                sb.Append(')');
                return;

            // ── function call ───────────────────────────────────────────────────
            case NodeType.ExprFuncCall:
                // extract('year', x) prints in the standard EXTRACT(year FROM x) form; both re-parse
                // to this same node. A field that is not a plain word prints as a string literal,
                // which the grammar also accepts there.
                if (ExtractCall.TryDeconstruct(expr, out string extractField, out NodeAst extractSource))
                {
                    sb.Append("EXTRACT(");
                    if (SqlIdentifier.IsBareWord(extractField))
                        sb.Append(extractField);
                    else
                        sb.Append(SqlStringLiteral.Quote(extractField));
                    sb.Append(" FROM ");
                    RenderNode(sb, extractSource);
                    sb.Append(')');
                    return;
                }

                sb.Append(FunctionNameText(expr.leftAst?.yytext ?? throw Unsupported(expr))).Append('(');
                if (expr.rightAst is not null)
                {
                    // COUNT(*) keeps its star; every other call renders its argument list.
                    if (expr.rightAst.nodeType == NodeType.ExprAllFields)
                        sb.Append('*');
                    else
                        RenderArgList(sb, expr.rightAst);
                }
                sb.Append(')');
                return;

            // ── Window call: fn(args) OVER (PARTITION BY … ORDER BY … frame) ────
            case NodeType.ExprWindowCall:
                RenderNode(sb, expr.leftAst!);
                sb.Append(" OVER (");
                RenderWindowSpec(sb, expr.rightAst);
                sb.Append(')');
                return;

            // ── CAST ────────────────────────────────────────────────────────────
            case NodeType.ExprCast:
                sb.Append("CAST(");
                RenderNode(sb, expr.leftAst!);
                sb.Append(" AS ").Append(RenderCastType(expr.rightAst!)).Append(')');
                return;

            // ── ARRAY[…] and subscripts ─────────────────────────────────────────
            case NodeType.ArrayLiteral:
                sb.Append("ARRAY[");
                if (expr.leftAst is not null)
                    RenderArgList(sb, expr.leftAst);
                sb.Append(']');
                return;

            case NodeType.ExprSubscript:
                RenderOperand(sb, expr.leftAst!);
                sb.Append('[');
                RenderNode(sb, expr.rightAst!);
                sb.Append(']');
                return;

            // ── CASE … WHEN … THEN … [ELSE …] END ───────────────────────────────
            // Self-delimiting: the WHEN/THEN/ELSE/END keywords bound each sub-expression, so no
            // operand needs wrapping parens for a faithful re-parse.
            case NodeType.ExprCase when ConditionalResultTypesIsIf(expr):
                // IF(cond, a, b): the parser builds it as a searched CASE with one WHEN, marked "IF".
                // The commas bound each argument, as in a function call.
                sb.Append("IF(");
                RenderNode(sb, expr.rightAst!.leftAst!);
                sb.Append(", ");
                RenderNode(sb, expr.rightAst.rightAst!);
                sb.Append(", ");
                RenderNode(sb, expr.extendedOne!);
                sb.Append(')');
                return;

            case NodeType.ExprCase:
                sb.Append("CASE");
                if (expr.leftAst is not null) // simple-CASE operand
                {
                    sb.Append(' ');
                    RenderNode(sb, expr.leftAst);
                }

                foreach (NodeAst clause in CamusDB.Core.CommandsExecutor.Controllers.DML.SQLExecutorBaseCreator
                             .EnumerateWhenClauses(expr.rightAst!))
                {
                    sb.Append(" WHEN ");
                    RenderNode(sb, clause.leftAst!);
                    sb.Append(" THEN ");
                    RenderNode(sb, clause.rightAst!);
                }

                if (expr.extendedOne is not null) // ELSE result
                {
                    sb.Append(" ELSE ");
                    RenderNode(sb, expr.extendedOne);
                }

                sb.Append(" END");
                return;

            default:
                if (TryRenderExtension(sb, expr))
                    return;

                throw Unsupported(expr);
        }
    }

    private void RenderBinary(StringBuilder sb, NodeAst expr, string op)
    {
        RenderOperand(sb, expr.leftAst!);
        sb.Append(' ').Append(op).Append(' ');
        RenderOperand(sb, expr.rightAst!);
    }

    private void RenderInList(StringBuilder sb, NodeAst expr, bool negated)
    {
        RenderOperand(sb, expr.leftAst!);
        sb.Append(negated ? " NOT IN (" : " IN (");
        RenderArgList(sb, expr.rightAst ?? throw Unsupported(expr));
        sb.Append(')');
    }

    /// <summary>
    /// Renders a comma-separated list from an <c>ExprList</c> tree (an IN list or ARRAY elements) or
    /// an <c>ExprArgumentList</c> tree (the arguments of a call with two or more of them). Both are
    /// left-deep chains of the same shape; a nested call keeps its own list under its
    /// <c>ExprFuncCall</c>, so flattening never merges two calls' arguments.
    /// </summary>
    protected void RenderArgList(StringBuilder sb, NodeAst list)
    {
        bool first = true;
        RenderArgListInner(sb, list, ref first);
    }

    private void RenderArgListInner(StringBuilder sb, NodeAst node, ref bool first)
    {
        if (node.nodeType is NodeType.ExprList or NodeType.ExprArgumentList)
        {
            if (node.leftAst is not null) RenderArgListInner(sb, node.leftAst, ref first);
            if (node.rightAst is not null) RenderArgListInner(sb, node.rightAst, ref first);
            return;
        }

        if (!first) sb.Append(", ");
        first = false;
        RenderNode(sb, node);
    }

    /// <summary>
    /// Renders a CAST target type node to a keyword that re-parses to the same target. An
    /// unmappable target raises so the caller rejects the statement.
    /// </summary>
    protected string RenderCastType(NodeAst typeNode) => CastTypeText(typeNode) ?? throw Unsupported(typeNode);

    /// <summary>
    /// The text of a CAST target type node, or null when the node has none. Identifier targets are
    /// emitted verbatim, and sentinel type nodes use their canonical spelling. A sized target keeps
    /// its size: <c>string(5)</c> cuts the value, so the stored text of a view, a default or an index
    /// expression would return other values if it printed plain <c>string</c>. Index matching
    /// compares this text too, so the size also keeps a <c>string(5)</c> filter off an index on
    /// plain <c>CAST(x AS string)</c>. EXPLAIN uses the same text.
    /// </summary>
    internal static string? CastTypeText(NodeAst typeNode) => typeNode.nodeType switch
    {
        NodeType.Identifier      => typeNode.yytext,
        NodeType.TypeString      => "string",
        NodeType.TypeStringSized => typeNode.yytext is { } size ? $"string({size})" : null,
        NodeType.TypeInteger64   => "int64",
        NodeType.TypeInteger16   => "smallint",
        NodeType.TypeInteger32   => "int",
        NodeType.TypeFloat64     => "float64",
        NodeType.TypeFloat32     => "float32",
        NodeType.TypeBool        => "bool",
        NodeType.TypeObjectId    => "object_id",
        NodeType.TypeDate        => "date",
        NodeType.TypeDateTime    => "datetime",
        NodeType.TypeBytes       => "bytes",
        NodeType.TypeBytesSized  => typeNode.yytext is { } size ? $"bytes({size})" : null,
        NodeType.TypeUuid        => "uuid",
        NodeType.TypeNumeric     => "numeric",
        NodeType.TypeJsonb       => "jsonb",
        _ => null,
    };

    /// <summary>
    /// Renders the inside of <c>OVER (…)</c>. A frame always prints in the <c>BETWEEN … AND …</c> form
    /// when it has an end, and in the one-bound form otherwise, so the text re-parses to the same node.
    /// </summary>
    private void RenderWindowSpec(StringBuilder sb, NodeAst? spec)
    {
        if (spec is null)
            return;

        bool needsSpace = false;

        if (spec.leftAst is { } partition)
        {
            List<NodeAst> expressions = [];
            ExpressionChains.Flatten(partition, NodeType.ExprList, expressions);

            sb.Append("PARTITION BY ");
            for (int i = 0; i < expressions.Count; i++)
            {
                if (i > 0)
                    sb.Append(", ");
                RenderNode(sb, expressions[i]);
            }

            needsSpace = true;
        }

        if (spec.rightAst is { } order)
        {
            List<NodeAst> items = [];
            ExpressionChains.Flatten(order, NodeType.IdentifierList, items);

            if (needsSpace)
                sb.Append(' ');

            sb.Append("ORDER BY ");
            for (int i = 0; i < items.Count; i++)
            {
                if (i > 0)
                    sb.Append(", ");

                NodeAst item = items[i];

                if (item.nodeType is NodeType.SortAsc or NodeType.SortDesc)
                {
                    RenderNode(sb, item.leftAst!);
                    sb.Append(item.nodeType == NodeType.SortAsc ? " ASC" : " DESC");
                }
                else
                {
                    RenderNode(sb, item);
                }
            }

            needsSpace = true;
        }

        if (spec.extendedOne is { } frame)
        {
            if (needsSpace)
                sb.Append(' ');

            sb.Append(frame.yytext == WindowAst.Range ? "RANGE " : "ROWS ");

            if (frame.rightAst is { } end)
            {
                sb.Append("BETWEEN ");
                RenderFrameBound(sb, frame.leftAst!);
                sb.Append(" AND ");
                RenderFrameBound(sb, end);
            }
            else
            {
                RenderFrameBound(sb, frame.leftAst!);
            }
        }
    }

    private void RenderFrameBound(StringBuilder sb, NodeAst bound)
    {
        if (bound.leftAst is { } offset)
        {
            RenderNode(sb, offset);
            sb.Append(' ');
        }

        sb.Append(bound.yytext!.ToUpperInvariant());
    }

    private static bool ConditionalResultTypesIsIf(NodeAst expr) =>
        CamusDB.Core.CommandsExecutor.Controllers.Queries.ConditionalResultTypes.IsIf(expr)
        && expr.rightAst?.nodeType == NodeType.ExprCaseWhen
        && expr.extendedOne is not null;
}
