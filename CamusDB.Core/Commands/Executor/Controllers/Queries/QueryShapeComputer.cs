/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers;
using System.IO.Hashing;
using System.Text;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Computes a stable, literal-independent query-shape identifier for plan-cache hooks.
///
/// The shape ID is derived from the logical structure of a <see cref="SelectQuery"/> — column
/// names, operators, clause presence, and join topology — with all literal and parameter
/// values replaced by a generic "?" placeholder. Two queries that differ only in constant
/// values (<c>WHERE id = 1</c> vs <c>WHERE id = 2</c>) produce the same shape; queries that
/// reference different columns or use different operators produce different shapes.
///
/// The ID is the 16-hex-character (64-bit) XxHash64 digest of the canonical form. XxHash is
/// non-cryptographic, which is appropriate here: the ID keys a local plan cache, not a security
/// boundary, so only a low accidental-collision probability is required. The exhaustive canonical
/// form above (every child slot rendered) is what prevents structurally distinct queries from
/// sharing a shape; the hash only guards against digest collisions.
/// </summary>
internal static class QueryShapeComputer
{
    public static string Compute(SelectQuery query)
    {
        var sb = new StringBuilder(256);
        AppendQuery(query, sb);
        return HashHex16(sb.ToString());
    }

    private static void AppendQuery(SelectQuery q, StringBuilder sb)
    {
        if (q.IsDistinct)
            sb.Append("DISTINCT ");

        AppendSource(q.Source, sb);
        sb.Append(" SELECT ");

        foreach (ProjectionItem p in q.Projections)
        {
            AppendExpr(p.Expression, sb);
            sb.Append(',');
        }

        if (q.Where is not null)
        {
            sb.Append(" WHERE ");
            AppendExpr(q.Where.Expression, sb);
        }

        if (q.GroupBy is { Count: > 0 })
        {
            sb.Append(" GROUP_BY ");
            foreach (NodeAst e in q.GroupBy)
            {
                AppendExpr(e, sb);
                sb.Append(',');
            }
        }

        if (q.Having is not null)
        {
            sb.Append(" HAVING ");
            AppendExpr(q.Having.Expression, sb);
        }

        if (q.OrderBy is { Count: > 0 })
        {
            sb.Append(" ORDER_BY ");
            foreach (OrderByItem o in q.OrderBy)
            {
                // The ORDER BY of a set operation keeps its positions unresolved (see
                // SelectQueryCreator), so a position is structure there, not a literal value.
                if (o.Expression.nodeType == NodeType.Integer && q.Source is DerivedTableSource { SetOperation: not null })
                    sb.Append('#').Append(o.Expression.yytext);
                else
                    AppendExpr(o.Expression, sb);
                sb.Append(o.Direction == OrderType.Ascending ? " ASC," : " DESC,");
            }
        }

        if (q.Limit is not null)
            sb.Append(" LIMIT");

        if (q.Offset is not null)
            sb.Append(" OFFSET");
    }

    private static void AppendSource(QuerySource source, StringBuilder sb)
    {
        switch (source)
        {
            case TableSource ts:
                sb.Append("TABLE:").Append(ts.TableName);
                if (ts.Alias is not null)
                    sb.Append(" AS ").Append(ts.Alias);
                if (ts.ForcedIndexName is not null)
                    sb.Append(" FORCE_INDEX:").Append(ts.ForcedIndexName);
                break;

            case JoinSource js:
                // The kind is part of the shape: a left outer and an inner join over the same text
                // plan differently and must never share a plan-cache entry.
                AppendSource(js.Left, sb);
                sb.Append(js.Kind == JoinKind.LeftOuter ? " LEFT_OUTER_JOIN " : " INNER_JOIN ");
                AppendSource(js.Right, sb);
                sb.Append(" ON ");
                AppendExpr(js.OnPredicate, sb);
                break;

            case TableFunctionSource tf:
                // Arguments are literal-abstracted like any expression, so generate_series(1, 3) and
                // generate_series(1, 10) share one shape, as WHERE id = 1 and WHERE id = 2 do.
                sb.Append("FUNCTION:").Append(tf.FunctionName).Append('(');
                for (int i = 0; i < tf.Arguments.Count; i++)
                {
                    if (i > 0)
                        sb.Append(',');
                    AppendExpr(tf.Arguments[i], sb);
                }
                sb.Append(") COLUMN ").Append(string.Join(',', tf.ColumnNames));
                break;

            case DerivedTableSource dt:
                sb.Append("DERIVED(");
                AppendQuery(dt.Query, sb);
                sb.Append(") AS ").Append(dt.Alias);

                // A windowed SELECT's calls live on its derived table, not in either query: two
                // statements that differ only in a direction or a frame must not share a shape.
                if (dt.Windows is { } windows)
                {
                    sb.Append(" WINDOWS(");
                    foreach (WindowFunctionCall window in windows)
                    {
                        AppendExpr(window.Call, sb);
                        sb.Append(',');
                    }
                    sb.Append(')');
                }
                break;

            case SetOperationSource so:
                // Without this arm the default writes the type name only, so two set operations over
                // different operands would share a shape, and a cached plan of one would serve the other.
                sb.Append("SET_OPERATION:").Append(so.OperatorText);

                // A recursive UNION runs its right operand once per step, so it never shares a shape
                // with a plain UNION over the same operands.
                if (so.WorkTable is { } recursion)
                    sb.Append(" RECURSIVE:").Append(recursion.Name);

                sb.Append(" LEFT(");
                AppendQuery(so.Left, sb);
                sb.Append(") RIGHT(");
                AppendQuery(so.Right, sb);
                sb.Append(')');
                break;

            case WorkTableSource wt:
                sb.Append("WORK_TABLE:").Append(wt.Table.Name);
                break;

            default:
                sb.Append(source.GetType().Name);
                break;
        }
    }

    // Walks an AST node, abstracting literal values to "?" and keeping structure intact.
    private static void AppendExpr(NodeAst expr, StringBuilder sb)
    {
        switch (expr.nodeType)
        {
            // Literal / parameter values → abstract to a single placeholder.
            case NodeType.Integer:
            case NodeType.Float:
            case NodeType.String:
            case NodeType.Bool:
            case NodeType.Null:
            case NodeType.ObjectIdLiteral:
            case NodeType.Placeholder:
                sb.Append('?');
                return;

            case NodeType.Identifier:
                sb.Append(expr.yytext);
                return;

            case NodeType.ExprAllFields:
                sb.Append('*');
                return;

            case NodeType.ExprAlias:
                AppendExpr(expr.leftAst!, sb);
                sb.Append(" AS ");
                // Alias name is part of shape (it affects column naming, not selectivity).
                sb.Append(expr.yytext ?? (expr.rightAst is not null ? RenderAlias(expr.rightAst) : "?"));
                return;

            case NodeType.ExprFuncCall:
                sb.Append(expr.leftAst?.yytext ?? "?").Append('(');
                if (expr.rightAst is null || expr.rightAst.nodeType == NodeType.ExprAllFields)
                    sb.Append('*');
                else
                    AppendExpr(expr.rightAst, sb);
                sb.Append(')');
                return;

            default:
                // For all binary/unary structural nodes emit type + recursive children.
                // All seven child slots are covered so no two structurally distinct nodes
                // can collapse to the same canonical string (shape-collision safety).
                // The facts that EXPLAIN (ANALYZE) keeps about an IN subquery are left out: they are no
                // part of the query, and the id it prints must be the id of the statement.
                sb.Append(expr.nodeType).Append('(');
                if (expr.leftAst      is not null) AppendExpr(expr.leftAst,      sb);
                if (expr.rightAst     is not null) { sb.Append(','); AppendExpr(expr.rightAst,     sb); }
                if (expr.extendedOne  is not null) { sb.Append(','); AppendExpr(expr.extendedOne,  sb); }
                if (expr.extendedTwo  is not null) { sb.Append(','); AppendExpr(expr.extendedTwo,  sb); }
                if (expr.extendedThree is not null && SubqueryListFacts.Of(expr) is not { Ran: true }) { sb.Append(','); AppendExpr(expr.extendedThree, sb); }
                if (expr.extendedFour  is not null) { sb.Append(','); AppendExpr(expr.extendedFour,  sb); }
                if (expr.extendedFive  is not null) { sb.Append(','); AppendExpr(expr.extendedFive,  sb); }
                sb.Append(')');
                return;
        }
    }

    private static string RenderAlias(NodeAst ast) => ast.yytext ?? ast.nodeType.ToString();

    // Canonical query shapes are typically well under 1 KiB; keep those off the heap entirely
    // and only rent a pooled buffer for the rare oversized statement.
    private const int StackEncodeThreshold = 1024;

    private static string HashHex16(string canonical)
    {
        // XxHash64 produces 8 bytes → exactly 16 lowercase hex characters, matching the
        // historical 64-bit shape-ID width without the truncation the SHA-256 path needed.
        int byteCount = Encoding.UTF8.GetByteCount(canonical);

        byte[]? rented = byteCount > StackEncodeThreshold ? ArrayPool<byte>.Shared.Rent(byteCount) : null;
        try
        {
            Span<byte> input = rented is not null ? rented.AsSpan(0, byteCount) : stackalloc byte[byteCount];
            Encoding.UTF8.GetBytes(canonical, input);

            Span<byte> hash = stackalloc byte[8];
            XxHash64.Hash(input, hash);
            return Convert.ToHexStringLower(hash);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
