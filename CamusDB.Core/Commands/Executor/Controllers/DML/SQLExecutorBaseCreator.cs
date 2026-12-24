
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using System.Text;
using System.Globalization;
using System.Runtime.CompilerServices;

namespace CamusDB.Core.CommandsExecutor.Controllers.DML;

internal abstract class SQLExecutorBaseCreator
{
    /// <summary>
    /// Per-string-literal cache of its decoded UTF-8 bytes, so the byte-native string-equality fast path
    /// encodes each literal at most once per query rather than once per scanned row. Keyed by the literal
    /// AST node's identity via a weak table, so a parsed query being GC'd drops its cached bytes too.
    /// </summary>
    private static readonly ConditionalWeakTable<NodeAst, byte[]> Utf8LiteralCache = new();

    /// <summary>
    /// Per-literal-node cache of the evaluated <see cref="ColumnValue"/>, so a literal in a WHERE or
    /// projection expression is parsed and allocated once per query instead of once per scanned row —
    /// a filter like <c>status = 'active' AND age &gt; 30</c> would otherwise decode a string and
    /// allocate two <see cref="ColumnValue"/>s for every row. Safe because literal AST nodes are
    /// immutable and their value is a pure function of <c>yytext</c>, and <see cref="ColumnValue"/> is
    /// immutable so one instance can back every row. Keyed weakly like <see cref="Utf8LiteralCache"/>
    /// so a parsed query being GC'd drops its cached values. Only successful evaluations are cached —
    /// a malformed literal keeps throwing on every evaluation, unchanged. An array literal is cached
    /// only when every element is itself a constant literal (<see cref="IsConstantArrayElementList"/>):
    /// an element may otherwise reference a row column, or a bind placeholder whose value changes
    /// between executions of the same cached tree.
    /// </summary>
    private static readonly ConditionalWeakTable<NodeAst, ColumnValue> LiteralValueCache = new();

    private static ColumnValue CacheLiteralValue(NodeAst expr, ColumnValue value)
    {
        // Thread-safe under concurrent executions of a shared cached AST; a benign race stores
        // whichever identical instance wins last.
        LiteralValueCache.AddOrUpdate(expr, value);
        return value;
    }

    internal static void GetIdentifierList(NodeAst orderByAst, List<string> identifierList)
    {
        if (orderByAst.nodeType == NodeType.Identifier)
        {
            identifierList.Add(orderByAst.yytext ?? "");
            return;
        }

        if (orderByAst.nodeType == NodeType.IdentifierList)
        {            
            if (orderByAst.leftAst is not null)
                GetIdentifierList(orderByAst.leftAst, identifierList);

            if (orderByAst.rightAst is not null)
                GetIdentifierList(orderByAst.rightAst, identifierList);

            return;
        }

        throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Invalid order by clause");
    }

    /// <summary>
    /// Evaluates an expression AST against a row, resolving column identifiers via the
    /// <paramref name="row"/> dictionary. When <paramref name="queryRow"/> is non-null the
    /// <see cref="NodeType.Identifier"/> branch bypasses the <see cref="IReadOnlyDictionary{TKey,TValue}"/>
    /// adapter and reads <see cref="QueryRow.Values"/> by ordinal through
    /// <see cref="RowLayout.IndexOf"/>, avoiding virtual dispatch on the interface call.
    /// All other expression types are unaffected — only the column-reference lookup differs
    /// between the two paths, keeping a single shared implementation body.
    /// </summary>
    /// <summary>
    /// Evaluates one comparison operator with SQL three-valued logic: a NULL operand makes the
    /// result UNKNOWN (a Null-typed value), never true or false. Without this guard the operator
    /// would fall through to <see cref="CompareValues"/>, whose NULL rule is an <em>ordering</em>
    /// rule (NULL sorts first), so <c>NULL &lt; 10</c> and <c>NULL != 10</c> evaluated to true and a
    /// <c>WHERE b &lt; 10</c> returned the NULL rows. The WHERE filter treats UNKNOWN as "row
    /// excluded"; <c>NOT</c>, <c>AND</c>, <c>OR</c> and <c>CASE</c> propagate it. CHECK constraints
    /// (<see cref="CheckEvaluator"/>) apply the same rule on their own path.
    /// <para>Two non-NULL values with no comparison rule (<see cref="ComparisonTypeRule"/>) are an
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> error for every operator, <c>=</c> and
    /// <c>&lt;&gt;</c> included. NULLIF and <c>= ANY</c> compare through here and inherit it.</para>
    /// </summary>
    internal static ColumnValue EvalComparison(NodeType op, ColumnValue left, ColumnValue right)
    {
        if (left.Type == ColumnType.Null || right.Type == ColumnType.Null)
            return ColumnValue.Null;

        // A pair with no comparison rule is an error for equality too (ComparisonTypeRule): a silent
        // FALSE made `DELETE ... WHERE text_col = int_col` succeed and delete nothing.
        if (!TryCompareValues(left, right, out int cmp))
            throw NoComparisonRule(op, left, right);

        return op switch
        {
            NodeType.ExprEquals => ColumnValue.FromBool(cmp == 0),
            NodeType.ExprNotEquals => ColumnValue.FromBool(cmp != 0),
            NodeType.ExprLessThan => ColumnValue.FromBool(cmp < 0),
            NodeType.ExprGreaterThan => ColumnValue.FromBool(cmp > 0),
            NodeType.ExprLessEqualsThan => ColumnValue.FromBool(cmp <= 0),
            NodeType.ExprGreaterEqualsThan => ColumnValue.FromBool(cmp >= 0),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Not a comparison operator: {op}"),
        };
    }

    /// <summary>
    /// <c>left IS DISTINCT FROM right</c>: NULL counts as a value, so the result is never UNKNOWN. Two
    /// NULLs are not distinct, a NULL and a value are distinct, and two values are distinct when
    /// <c>&lt;&gt;</c> would say so. Two values go through the comparison of <see cref="EvalComparison"/>,
    /// so the coercions and the error for a pair with no comparison rule are those of <c>&lt;&gt;</c>. A
    /// NULL operand skips the comparison, as in PostgreSQL. <c>IS NOT DISTINCT FROM</c> is NOT over
    /// this result. Every evaluator calls this one method (WHERE, HAVING, CHECK, projection), so they
    /// agree on the NULL cases.
    /// </summary>
    internal static ColumnValue EvalIsDistinctFrom(ColumnValue left, ColumnValue right)
    {
        bool leftIsNull = left.Type == ColumnType.Null;
        bool rightIsNull = right.Type == ColumnType.Null;

        if (leftIsNull || rightIsNull)
            return ColumnValue.FromBool(leftIsNull != rightIsNull);

        if (!TryCompareValues(left, right, out int cmp))
            throw NoComparisonRule(NodeType.ExprIsDistinctFrom, left, right);

        return ColumnValue.FromBool(cmp != 0);
    }

    /// <summary>
    /// Three-valued AND: false if either side is false, UNKNOWN if either side is UNKNOWN, else true.
    /// Shared with <see cref="Queries.QueryFilterer"/> so the async predicate walker and this
    /// evaluator never disagree on a NULL operand. A non-boolean, non-NULL operand is a user error.
    /// </summary>
    internal static ColumnValue EvalAnd(ColumnValue left, ColumnValue right)
    {
        RequireBooleanOrNull(left, right, "AND");

        if (left.Type == ColumnType.Bool && !left.BoolValue)
            return ColumnValue.False;

        if (right.Type == ColumnType.Bool && !right.BoolValue)
            return ColumnValue.False;

        if (left.Type == ColumnType.Null || right.Type == ColumnType.Null)
            return ColumnValue.Null;

        return ColumnValue.True;
    }

    /// <summary>
    /// Three-valued OR: true if either side is true, UNKNOWN if either side is UNKNOWN, else false.
    /// See <see cref="EvalAnd"/>.
    /// </summary>
    internal static ColumnValue EvalOr(ColumnValue left, ColumnValue right)
    {
        RequireBooleanOrNull(left, right, "OR");

        if (left.Type == ColumnType.Bool && left.BoolValue)
            return ColumnValue.True;

        if (right.Type == ColumnType.Bool && right.BoolValue)
            return ColumnValue.True;

        if (left.Type == ColumnType.Null || right.Type == ColumnType.Null)
            return ColumnValue.Null;

        return ColumnValue.False;
    }

    private static void RequireBooleanOrNull(ColumnValue left, ColumnValue right, string op)
    {
        if (left.Type is not (ColumnType.Bool or ColumnType.Null) || right.Type is not (ColumnType.Bool or ColumnType.Null))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"No matching signature for operator {op} for argument types: {left.Type}, {right.Type}");
    }

    /// <summary>
    /// Orders two values for a filter/predicate comparison, reconciling a bare string literal against
    /// a <see cref="ColumnType.Uuid"/> or <see cref="ColumnType.Id"/> operand by parsing/normalizing
    /// the string to that type. This lets <c>WHERE uuid_col = '…'</c> / <c>WHERE id = '…'</c> (and
    /// range comparisons) work without an explicit CAST, and — for Id — normalizes the literal to the
    /// canonical lowercase 24-hex form so it matches the stored value regardless of input casing.
    /// A date against a datetime, or a string against either, compares by
    /// <see cref="TemporalComparison"/>, where a string that does not parse is an error.
    ///
    /// <para>A pair of different types with no conversion rule (a Uuid and an Id, an integer and a
    /// string) cannot be compared, so any comparison on it, equality included, is a
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> error that names both types
    /// (<see cref="ComparisonTypeRule"/>). <see cref="EvalComparison"/>, the simple CASE and IN
    /// membership (<see cref="MixedNumericComparison.EqualsForMembership"/>) all raise it, so
    /// <c>x IN (a)</c> and <c>x = a</c> always agree. <see cref="ColumnValue.CompareTo"/> throws a raw
    /// <see cref="ArgumentException"/> for such a pair, and it must never reach a caller.</para>
    /// </summary>
    private static int CompareValues(ColumnValue left, ColumnValue right, NodeType op)
    {
        if (TryCompareValues(left, right, out int cmp))
            return cmp;

        throw NoComparisonRule(op, left, right);
    }

    private static CamusDBException NoComparisonRule(NodeType op, ColumnValue left, ColumnValue right) =>
        ComparisonTypeRule.NoRule(ComparisonSymbol(op), left, right);

    /// <summary>
    /// Orders two values as <see cref="CompareValues"/> does, and returns false instead of throwing
    /// when the two types have no comparison rule (<see cref="ComparisonTypeRule.HasRule"/> is false
    /// exactly then); the caller raises the error with its own operator name. A String operand that
    /// is not a valid Uuid or Id is not such a case: it can equal no value of that type, so it gets a
    /// fixed non-zero order.
    /// </summary>
    private static bool TryCompareValues(ColumnValue left, ColumnValue right, out int cmp)
    {
        // Mixed integer/float operands (e.g. `price > 0` where price is Float64 and 0 is an integer
        // literal) compare numerically by widening both to double; ColumnValue.CompareTo rejects the
        // cross-type comparison. One shared rule, so IN membership, CHECK constraints and the
        // planner's index bounds all agree with this comparison.
        if (MixedNumericComparison.TryCompare(left, right, out cmp))
            return true;

        // A date against a datetime, or a string against either, compares as that temporal type.
        // A string that does not parse is an error here, not a non-match (see TemporalComparison).
        if (TemporalComparison.TryCompare(left, right, out cmp))
            return true;

        // Coercion is best-effort. If a String operand is not a valid Uuid/Id it can equal no such
        // value, so return a deterministic non-zero ordering rather than throwing — and never call
        // ColumnValue.CompareTo with mismatched types (it throws on Uuid/Id vs String). IN
        // membership applies the same rule, so `x IN (a)` and `x = a` always agree.
        if (StringOperandCoercion.TryAlign(ref left, ref right) == StringOperandCoercion.Alignment.Malformed)
        {
            cmp = left.Type == ColumnType.String ? -1 : 1;
            return true;
        }

        // Two arrays share ColumnType.Array, but their elements compare with one same-type
        // CompareTo, so different element types have no rule (see ComparisonTypeRule).
        if (left.Type != right.Type
            || (left.Type == ColumnType.Array && !ComparisonTypeRule.ArrayElementTypesAgree(left.ArrayElementType, right.ArrayElementType)))
        {
            cmp = 0;
            return false;
        }

        cmp = left.CompareTo(right);
        return true;
    }

    internal static string ComparisonSymbol(NodeType op) => op switch
    {
        NodeType.ExprEquals => "=",
        NodeType.ExprNotEquals => "<>",
        NodeType.ExprLessThan => "<",
        NodeType.ExprGreaterThan => ">",
        NodeType.ExprLessEqualsThan => "<=",
        NodeType.ExprGreaterEqualsThan => ">=",
        NodeType.ExprBetween => "BETWEEN",
        NodeType.ExprIsDistinctFrom => "IS DISTINCT FROM",
        _ => op.ToString(),
    };


    /// <summary>
    /// Attempts the byte-native equality fast path for an <c>=</c>/<c>&lt;&gt;</c> node of the shape
    /// <c>stringColumn = 'literal'</c> (either operand order). Succeeds only when one operand is a plain
    /// column identifier resolving to a non-NULL <see cref="ColumnType.String"/> cell that
    /// <paramref name="queryRow"/> can hand back as a borrowed UTF-8 slice, and the other is a string
    /// literal. On success <paramref name="equal"/> is whether the two UTF-8 byte sequences match — which
    /// is identical to <see cref="CompareValues"/> reporting 0 for two strings — and no managed
    /// <see cref="string"/> is materialized for the row's cell. Returns <see langword="false"/> for every
    /// other shape (non-string column, NULL, both-identifier, non-string literal, eager/slot row), and the
    /// caller falls back to the ordinary <see cref="ColumnValue"/> comparison.
    /// </summary>
    private static bool TryUtf8StringEquality(NodeAst expr, QueryRowNameResolver? rowNameResolver, QueryRow queryRow, out bool equal)
    {
        equal = false;

        NodeAst left = expr.leftAst!;
        NodeAst right = expr.rightAst!;

        NodeAst? identifier = null, literal = null;
        if (left.nodeType == NodeType.Identifier && right.nodeType == NodeType.String) { identifier = left; literal = right; }
        else if (right.nodeType == NodeType.Identifier && left.nodeType == NodeType.String) { identifier = right; literal = left; }

        if (identifier is null || literal is null)
            return false;

        string lookupKey = rowNameResolver?.ResolveRowLookupKey(identifier.yytext!) ?? identifier.yytext!;
        int ordinal = queryRow.Layout.IndexOf(lookupKey);
        if (ordinal < 0)
            return false;

        if (!queryRow.TryGetUtf8(ordinal, out ReadOnlySpan<byte> rowUtf8))
            return false;

        byte[] literalUtf8 = Utf8LiteralCache.GetValue(literal, static node => Encoding.UTF8.GetBytes(UnquoteStringLiteral(node.yytext!)));
        equal = rowUtf8.SequenceEqual(literalUtf8);
        return true;
    }

    /// <summary>
    /// Applies <c>+ - * /</c> to two numeric operands using SQL-style numeric promotion: the wider
    /// operand type wins, so <c>Integer64 op Integer64</c> is the only combination that stays integral
    /// (division there truncates, and a result outside the int64 range, such as
    /// <c>long.MinValue / -1</c>, is <see cref="CamusDBErrorCodes.IntegerValueOutOfRange"/> through
    /// <see cref="Int64Math"/>, never a wrapped value), any <see cref="ColumnType.Float64"/> operand promotes both sides
    /// to double, and a <see cref="ColumnType.Float32"/> operand mixed with Integer64 yields Float32.
    /// A <see cref="ColumnType.Numeric"/> operand with an Integer64 or NUMERIC one computes exactly in
    /// <see cref="NumericMath"/> (multiplication and division round half away from zero to nine digits,
    /// a result past the range is <see cref="CamusDBErrorCodes.NumericValueOutOfRange"/>); with a float
    /// it computes in double and gives Float64, as Spanner does. The result type always equals
    /// <see cref="MixedNumericComparison.ArithmeticResultType"/>, which static typing uses too.
    /// Float32 results are rounded through <c>float</c> before being carried in the double-backed
    /// <see cref="ColumnValue.FloatValue"/>, so a Float32 expression never reports precision the type
    /// cannot hold. A float result that overflows to ±infinity or underflows to zero from finite,
    /// nonzero operands is <see cref="CamusDBErrorCodes.FloatValueOutOfRange"/> through
    /// <see cref="FloatMath"/>, the PostgreSQL rule; an infinite or NaN operand gives the IEEE result
    /// (<c>'Infinity' + 1</c> is infinity). Non-numeric operands are rejected rather than silently
    /// coerced — mixed-type comparison lives in <see cref="CompareValues"/>, which has different
    /// (ordering) semantics. Division by a zero of any type raises an error instead of yielding IEEE
    /// infinity/NaN. The exceptions to the numeric rule are dates, datetimes and intervals
    /// (<c>date ± int64</c>, <c>datetime ± interval</c>, <c>datetime - datetime</c>, <c>interval * n</c>
    /// and the rest of the PostgreSQL table), through <see cref="TemporalArithmetic"/>.
    /// <para>A NULL operand gives NULL, as in <c>mod</c> and standard SQL. The NULL check runs before
    /// the type check, because NULL is not numeric and the type check would otherwise turn every NULL
    /// row into a query error. It also runs before the division-by-zero check, so <c>NULL / 0</c> is
    /// NULL, as in PostgreSQL.</para>
    /// </summary>
    private static ColumnValue EvalArithmetic(NodeType op, ColumnValue left, ColumnValue right)
    {
        if (left.Type == ColumnType.Null || right.Type == ColumnType.Null)
            return ColumnValue.Null;

        // `jsonb - text | integer | text[]` removes keys or an element; it is not arithmetic.
        if (op == NodeType.ExprSub && left.Type == ColumnType.Jsonb)
            return JsonbScalarFunctions.Delete(left, right);

        // `date ± int64` and `date - date` count days.
        if (TemporalArithmetic.TemporalResultType(op, left.Type, right.Type) is not null)
            return TemporalArithmetic.Evaluate(op, left, right);

        if (MixedNumericComparison.ArithmeticResultType(left.Type, right.Type) is not { } resultType)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"No matching signature for operator {ArithmeticSymbol(op)} for argument types: {left.Type}, {right.Type}"
            );

        if (resultType == ColumnType.Numeric)
        {
            Int128 l = MixedNumericComparison.ToNumericUnscaled(left);
            Int128 r = MixedNumericComparison.ToNumericUnscaled(right);

            return ColumnValue.FromNumeric(op switch
            {
                NodeType.ExprAdd => NumericMath.Add(l, r),
                NodeType.ExprSub => NumericMath.Subtract(l, r),
                NodeType.ExprMult => NumericMath.Multiply(l, r),
                _ => NumericMath.Divide(l, r),
            });
        }

        if (left.Type == ColumnType.Integer64 && right.Type == ColumnType.Integer64)
        {
            long l = left.LongValue, r = right.LongValue;

            if (op == NodeType.ExprDiv && r == 0)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, NumericMath.DivisionByZeroMessage);

            // Checked: a result outside the int64 range is an error, never a wrapped value.
            long integerResult = op switch
            {
                NodeType.ExprAdd => Int64Math.Add(l, r),
                NodeType.ExprSub => Int64Math.Subtract(l, r),
                NodeType.ExprMult => Int64Math.Multiply(l, r),
                _ => Int64Math.Divide(l, r)
            };

            return new ColumnValue(ColumnType.Integer64, integerResult);
        }

        // A Float64 operand (or a NUMERIC beside a float) forces double precision; otherwise a Float32
        // operand (possibly against an Integer64) keeps the narrower single-precision result type.
        double dl = left.Type == ColumnType.Float32 ? left.FloatValue : MixedNumericComparison.ToDouble(left);
        double dr = right.Type == ColumnType.Float32 ? right.FloatValue : MixedNumericComparison.ToDouble(right);

        if (op == NodeType.ExprDiv && dr == 0.0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, NumericMath.DivisionByZeroMessage);

        // Checked: an overflow or an underflow from finite operands is an error, never ±infinity or 0.
        double result = op switch
        {
            NodeType.ExprAdd => FloatMath.Add(dl, dr),
            NodeType.ExprSub => FloatMath.Subtract(dl, dr),
            NodeType.ExprMult => FloatMath.Multiply(dl, dr),
            _ => FloatMath.Divide(dl, dr)
        };

        // A Float32 result past the single-precision range is an overflow too: 3e38 + 3e38 is finite
        // as a double but not as a float.
        return new ColumnValue(resultType, resultType == ColumnType.Float32 ? FloatMath.NarrowToSingle(result) : result);
    }

    /// <summary>
    /// Applies unary minus. NULL gives NULL, the same rule as <see cref="EvalArithmetic"/>. The
    /// result keeps the operand's numeric type. Negating <see cref="long.MinValue"/> has no Integer64
    /// result, so it is <see cref="CamusDBErrorCodes.IntegerValueOutOfRange"/> rather than a silent
    /// wrap to itself — the same choice <c>abs</c> makes.
    /// </summary>
    internal static ColumnValue EvalNegate(ColumnValue value)
    {
        switch (value.Type)
        {
            case ColumnType.Null:
                return ColumnValue.Null;

            case ColumnType.Integer64:
                return new ColumnValue(ColumnType.Integer64, Int64Math.Negate(value.LongValue));

            case ColumnType.Float64:
                return new ColumnValue(ColumnType.Float64, -value.FloatValue);

            case ColumnType.Float32:
                return new ColumnValue(ColumnType.Float32, (float)-value.FloatValue);

            case ColumnType.Numeric:
                // The range is symmetric, so a negated NUMERIC always fits.
                return ColumnValue.FromNumeric(NumericMath.Negate(value.NumericUnscaled));

            // Each part changes sign; a part at its minimum is "interval out of range".
            case ColumnType.Interval:
                return TemporalArithmetic.Negate(value);

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"No matching signature for unary operator - for argument type: {value.Type}");
        }
    }

    internal static string ArithmeticSymbol(NodeType op) => op switch
    {
        NodeType.ExprAdd => "+",
        NodeType.ExprSub => "-",
        NodeType.ExprMult => "*",
        _ => "/"
    };

    /// <summary>
    /// Decodes a string-literal token (<see cref="NodeType.String"/> <c>yytext</c>) into its value.
    /// Delegates to <see cref="SqlStringLiteral.Decode"/>, which owns the dialect's escape rules and
    /// is the exact inverse of <see cref="SqlStringLiteral.Quote"/>.
    /// </summary>
    internal static string UnquoteStringLiteral(string raw) => SqlStringLiteral.Decode(raw);

    /// <summary>
    /// Evaluates an <c>ARRAY[…]</c> literal. Its element type is the common type of its elements,
    /// decided from the statement where it can be, and every element is converted to it
    /// (<see cref="ArrayLiteralTypes.Build"/>). An empty <c>ARRAY[]</c> carries
    /// <see cref="ColumnType.Null"/> as its element type, meaning "not yet known"; the coercion applied
    /// against the target column adopts the declared element type. Nested arrays are rejected because
    /// <see cref="ColumnValue"/> models exactly one element type and cannot represent them.
    /// </summary>
    private static ColumnValue EvalArrayLiteral(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        if (LiteralValueCache.TryGetValue(expr, out ColumnValue? cached))
            return cached;

        List<ColumnValue> elements = new();
        CollectArrayElements(expr.leftAst, row, parameters, rowNameResolver, queryRow, elements);

        ColumnValue array = ArrayLiteralTypes.Build(expr, elements, rowNameResolver);

        // A constant list such as ARRAY['paid', 'shipped'] is otherwise rebuilt for every row it
        // is evaluated against.
        return IsConstantArrayElementList(expr.leftAst) ? CacheLiteralValue(expr, array) : array;
    }

    /// <summary>
    /// True when an array literal's element list holds only constant literals, so its value is the
    /// same for every row and every execution. Placeholders are not constant: a cached statement tree
    /// is shared by executions that bind different values.
    /// </summary>
    private static bool IsConstantArrayElementList(NodeAst? node)
    {
        while (node is not null && node.nodeType == NodeType.ExprList)
        {
            if (!IsConstantArrayElementList(node.rightAst))
                return false;

            node = node.leftAst;
        }

        return node is null || node.nodeType is
            NodeType.Integer or NodeType.Float or NodeType.String or NodeType.Bool or
            NodeType.Null or NodeType.BytesLiteral or NodeType.ObjectIdLiteral;
    }

    /// <summary>
    /// Flattens the left-leaning <see cref="NodeType.ExprList"/> tree the grammar builds for an array
    /// literal into evaluated elements, in source order. An element is any expression, so each one
    /// is evaluated with the caller's row-name resolver and row: without them a qualified column
    /// (<c>t.n</c>) or a column of a joined row would not resolve inside the brackets, although it
    /// resolves one level up.
    /// </summary>
    private static void CollectArrayElements(
        NodeAst? node,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow,
        List<ColumnValue> elements)
    {
        if (node is null)
            return;

        if (node.nodeType == NodeType.ExprList)
        {
            CollectArrayElements(node.leftAst, row, parameters, rowNameResolver, queryRow, elements);
            CollectArrayElements(node.rightAst, row, parameters, rowNameResolver, queryRow, elements);
            return;
        }

        elements.Add(EvalExpr(node, row, parameters, rowNameResolver, queryRow));
    }

    /// <summary>
    /// Evaluates one expression node against a row. This is the per-row interpreter: every WHERE
    /// term, projection, UPDATE assignment and CHECK expression reaches it once per node per row.
    ///
    /// <para><b>Keep this method a thin dispatcher.</b> It recurses once per level of expression
    /// nesting, and the JIT gives a method one frame big enough for the locals of <em>every</em> case
    /// in it. When the case bodies lived here the frame was about 1.7 KB, so <c>a + 0 + 0 …</c> with
    /// fewer than 900 terms — a 3 KiB statement — overflowed the stack, and a stack overflow ends the
    /// process. Each case therefore calls a helper that owns its locals, its string formatting and its
    /// throw, and a new case must follow the same pattern. The expression depth the whole engine
    /// accepts is bounded by <see cref="StatementDepthGuard"/>, whose limit assumes this frame stays
    /// small.</para>
    /// </summary>
    public static ColumnValue EvalExpr(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver = null,
        QueryRow? queryRow = null)
    {
        switch (expr.nodeType)
        {
            case NodeType.Integer:
                return EvalIntegerLiteral(expr);

            case NodeType.Float:
                return EvalFloatLiteral(expr);

            case NodeType.String:
                return EvalStringLiteral(expr);

            case NodeType.BytesLiteral:
                return EvalBytesLiteral(expr);

            case NodeType.ArrayLiteral:
                return EvalArrayLiteral(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.Bool:
                return EvalBoolLiteral(expr);

            case NodeType.Null:
                return ColumnValue.Null;

            case NodeType.ObjectIdLiteral:
                return EvalObjectIdLiteral(expr);

            case NodeType.Identifier:
                return EvalIdentifier(expr, row, rowNameResolver, queryRow);

            case NodeType.Placeholder:
                return EvalPlaceholder(expr, parameters);

            case NodeType.ExprEquals:
            case NodeType.ExprNotEquals:
            case NodeType.ExprLessThan:
            case NodeType.ExprGreaterThan:
            case NodeType.ExprLessEqualsThan:
            case NodeType.ExprGreaterEqualsThan:
                return EvalComparisonNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprIsDistinctFrom:
                return EvalIsDistinctFrom(
                    EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow),
                    EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow));

            case NodeType.ExprBetween:
                return EvalBetweenNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprOr:
            case NodeType.ExprAnd:
                return EvalLogicalNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprNot:
                return EvalNotNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprAdd:
            case NodeType.ExprSub:
            case NodeType.ExprMult:
            case NodeType.ExprDiv:
                return EvalArithmeticNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprNegate:
                return EvalNegate(EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow));

            case NodeType.ExprConcat:
                return ConcatAndBitwiseOperators.Concat(
                    EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow),
                    EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow));

            case NodeType.ExprBitAnd:
            case NodeType.ExprBitOr:
            case NodeType.ExprBitXor:
            case NodeType.ExprShiftLeft:
            case NodeType.ExprShiftRight:
                return ConcatAndBitwiseOperators.Bitwise(
                    expr.nodeType,
                    EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow),
                    EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow));

            case NodeType.ExprBitNot:
                return ConcatAndBitwiseOperators.BitNot(EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow));

            case NodeType.ExprFuncCall:
                // Called directly rather than through a helper: a nested call re-enters this method
                // once per level, so every frame on that cycle is paid once per level. The static
                // lambda pins the 4-param (IReadOnlyDictionary) overload because the optional
                // queryRow param makes the method group ambiguous for delegate conversion. Column refs
                // inside function arguments therefore go through the IReadOnlyDictionary adapter
                // rather than the ordinal fast path. This is correctness-neutral (QueryRow implements
                // the interface) but leaves a small per-argument hashing cost on the table. Reaching
                // the ordinal path here would mean adding queryRow to EvaluateExpressionDelegate,
                // which changes the signature every scalar function implements — a wider refactor
                // than the saving justifies on its own.
                //
                // A nested call is the costliest level of this recursion (the evaluator, the argument
                // list and the delegate each add a frame), so it checks its stack headroom: a call is
                // already expensive, and the check turns an overflow into a statement error.
                StatementDepthGuard.EnsureStackHeadroom();
                ColumnValue called = ScalarFunctionEvaluator.Evaluate(expr, row, parameters, rowNameResolver,
                    static (e, r, p, rnr) => EvalExpr(e, r, p, rnr));

                // COALESCE, IFNULL and NVL check the types of their argument values themselves. A NULL
                // argument hides the declared type of its column, so a type the statement check recorded
                // (from the column types) widens the result too: COALESCE(int_col, float_col) is FLOAT64
                // also in a row where float_col is NULL.
                if (called.Type != ColumnType.Null
                    && ConditionalResultTypes.TryGetRecordedResultType(expr, rowNameResolver, out ExpressionType recorded))
                {
                    if (!ResultTypeRule.TryCombine(recorded, ExpressionType.Of(called), out ExpressionType combined))
                        throw ResultTypeRule.NoCommonType(ConditionalResultTypes.ConstructName(expr), recorded, ExpressionType.Of(called));

                    return ResultTypeRule.Widen(called, combined.Type);
                }

                return called;

            case NodeType.ExprCast:
                return EvalCastNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprSubscript:
                return EvalSubscriptNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprCase:
                return EvalCaseNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprIsNull:
            case NodeType.ExprIsNotNull:
            case NodeType.ExprIsTrue:
            case NodeType.ExprIsNotTrue:
            case NodeType.ExprIsFalse:
            case NodeType.ExprIsNotFalse:
                return EvalTruthTestNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprLike:
            case NodeType.ExprILike:
            case NodeType.ExprRegexMatch:
            case NodeType.ExprRegexMatchCi:
            case NodeType.ExprRegexNotMatch:
            case NodeType.ExprRegexNotMatchCi:
                return EvalPatternMatchNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprInMembership:
            case NodeType.ExprNotInMembership:
                return EvalMembershipNode(expr, row, parameters, rowNameResolver, queryRow);

            case NodeType.ExprQuantifiedComparison:
                // A correlated subquery operand ran for this row before the evaluation, see CorrelatedSubqueryValues.
                if (CorrelatedSubqueryValues.TryRead(expr, parameters, out ColumnValue quantified))
                    return quantified;

                return EvalQuantifiedComparisonNode(expr, row, parameters, rowNameResolver, queryRow);

            default:
                // A correlated subquery ran for this row before the evaluation, see CorrelatedSubqueryValues.
                if (CorrelatedSubqueryValues.TryRead(expr, parameters, out ColumnValue correlated))
                    return correlated;

                throw UnevaluableExpression(expr.nodeType);
        }
    }

    private static ColumnValue EvalIntegerLiteral(NodeAst expr)
    {
        if (LiteralValueCache.TryGetValue(expr, out ColumnValue? cached))
            return cached;

        if (!long.TryParse(expr.yytext!, NumberStyles.Integer, CultureInfo.InvariantCulture, out long longValue))
        {
            // A decimal digit string that does not parse is a value past the int64 range: it is
            // refused as out of range, never stored as a wrapped or truncated value. Any other text
            // (the lexer also passes a 0x hex form) is not an int64 literal at all.
            if (Int64Math.IsDecimalIntegerText(expr.yytext))
                throw Int64Math.OutOfRange("Invalid Int64: " + expr.yytext! + " is outside the int64 range");

            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid Int64: " + expr.yytext!);
        }

        return CacheLiteralValue(expr, new ColumnValue(ColumnType.Integer64, longValue));
    }

    private static ColumnValue EvalFloatLiteral(NodeAst expr)
    {
        if (LiteralValueCache.TryGetValue(expr, out ColumnValue? cached))
            return cached;

        // A literal past the float64 range is an error, as in PostgreSQL. It never becomes ±infinity
        // (1e400) or zero (1e-400); a subnormal literal (4e-320) is a value and is kept.
        switch (FloatMath.TryParseFloat64(expr.yytext, out double doubleValue))
        {
            case FloatMath.ParseStatus.Ok:
                break;

            case FloatMath.ParseStatus.Overflow:
                throw FloatMath.OutOfRange("Float64 overflow: the literal " + expr.yytext! + " is outside the float64 range");

            case FloatMath.ParseStatus.Underflow:
                throw FloatMath.OutOfRange("Float64 underflow: the literal " + expr.yytext! + " is a nonzero value too small for float64");

            default:
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid Float64: " + expr.yytext!);
        }

        // The text goes with the value, so a NUMERIC target converts the literal exactly (see FloatLiteralText).
        ColumnValue literal = FloatLiteralText.Remember(new ColumnValue(ColumnType.Float64, doubleValue), expr.yytext!);
        return CacheLiteralValue(expr, literal);
    }

    private static ColumnValue EvalStringLiteral(NodeAst expr)
    {
        if (LiteralValueCache.TryGetValue(expr, out ColumnValue? cached))
            return cached;

        return CacheLiteralValue(expr, new ColumnValue(ColumnType.String, UnquoteStringLiteral(expr.yytext!)));
    }

    private static ColumnValue EvalBytesLiteral(NodeAst expr)
    {
        // The cached instance's byte[] is shared across rows; consumers treat ColumnValue
        // payloads as read-only (encode paths copy bytes out), same as the string case.
        if (LiteralValueCache.TryGetValue(expr, out ColumnValue? cached))
            return cached;

        return CacheLiteralValue(expr, new ColumnValue(SqlStringLiteral.DecodeBytes(expr.yytext!)));
    }

    private static ColumnValue EvalBoolLiteral(NodeAst expr)
    {
        if (!bool.TryParse(expr.yytext!, out bool boolValue))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid Bool: " + expr.yytext!);

        return ColumnValue.FromBool(boolValue);
    }

    private static ColumnValue EvalObjectIdLiteral(NodeAst expr)
    {
        if (LiteralValueCache.TryGetValue(expr, out ColumnValue? cached))
            return cached;

        if (string.IsNullOrEmpty(expr.yytext))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid ObjectId literal");

        return CacheLiteralValue(expr, new ColumnValue(ColumnType.Id, expr.yytext));
    }

    private static ColumnValue EvalIdentifier(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        string lookupKey = rowNameResolver?.ResolveRowLookupKey(expr.yytext!) ?? expr.yytext!;

        // Ordinal fast path: when the caller supplies a QueryRow directly, bypass the
        // IReadOnlyDictionary adapter and read the cell by ordinal without virtual dispatch.
        // Uses GetColumnValue (per-cell), not Values, so evaluating a predicate against a
        // slot-backed row materializes only the columns the expression references — a row
        // rejected by a WHERE clause never materializes its projection cells.
        // Falls through to the dictionary path for any key not found in the layout
        // (e.g. a parameter alias or a column absent from this row's schema version).
        if (queryRow is not null)
        {
            int ordinal = queryRow.Layout.IndexOf(lookupKey);
            if (ordinal >= 0)
                return queryRow.GetColumnValue(ordinal);
        }

        if (row.TryGetValue(lookupKey, out ColumnValue? columnValue))
            return columnValue;

        throw new CamusDBException(CamusDBErrorCodes.UnknownColumn, "Unknown column: " + expr.yytext!);
    }

    private static ColumnValue EvalPlaceholder(NodeAst expr, Dictionary<string, ColumnValue>? parameters)
    {
        if (parameters is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Missing placeholders to replace: " + expr.yytext!);

        if (parameters.TryGetValue(expr.yytext!, out ColumnValue? columnValue))
            return columnValue;

        throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Unknown placeholder: " + expr.yytext!);
    }

    private static ColumnValue EvalComparisonNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        // Byte-native fast path for `stringColumn = 'literal'` against a borrowed row: compares
        // the row's stored UTF-8 slice to the literal's UTF-8 bytes without materializing the
        // row's string. Byte equality is exactly string equality, so this matches CompareValues.
        if (expr.nodeType is NodeType.ExprEquals or NodeType.ExprNotEquals
            && queryRow is { IsBorrowedBacked: true }
            && TryUtf8StringEquality(expr, rowNameResolver, queryRow, out bool eq))
        {
            return ColumnValue.FromBool(expr.nodeType == NodeType.ExprEquals ? eq : !eq);
        }

        ColumnValue leftValue = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);
        ColumnValue rightValue = EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow);

        return EvalComparison(expr.nodeType, leftValue, rightValue);
    }

    private static ColumnValue EvalBetweenNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue subject = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);
        ColumnValue low = EvalExpr(expr.extendedOne!, row, parameters, rowNameResolver, queryRow);
        ColumnValue high = EvalExpr(expr.extendedTwo!, row, parameters, rowNameResolver, queryRow);

        // Same three-valued rule as EvalComparison and CheckEvaluator's BETWEEN: a NULL operand
        // makes the result UNKNOWN, never false. Returning false here made NOT (x BETWEEN …)
        // true for NULL rows, which the WHERE filter then returned.
        if (subject.Type == ColumnType.Null || low.Type == ColumnType.Null || high.Type == ColumnType.Null)
            return ColumnValue.Null;

        return ColumnValue.FromBool(
            CompareValues(subject, low, NodeType.ExprBetween) >= 0
            && CompareValues(subject, high, NodeType.ExprBetween) <= 0);
    }

    private static ColumnValue EvalLogicalNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue leftValue = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);
        ColumnValue rightValue = EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow);

        return expr.nodeType == NodeType.ExprOr
            ? EvalOr(leftValue, rightValue)
            : EvalAnd(leftValue, rightValue);
    }

    private static ColumnValue EvalNotNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue value = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);

        // Three-valued logic: NOT NULL is NULL (unknown), which the predicate filter
        // treats as non-matching.
        if (value.Type == ColumnType.Null)
            return ColumnValue.Null;

        if (value.Type != ColumnType.Bool)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"No matching signature for operator NOT for argument type: {value.Type}");

        return ColumnValue.FromBool(!value.BoolValue);
    }

    private static ColumnValue EvalArithmeticNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue leftValue = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);
        ColumnValue rightValue = EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow);

        return EvalArithmetic(expr.nodeType, leftValue, rightValue);
    }

    private static ColumnValue EvalCastNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue input = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);
        return CastScalarFunctions.CastExpression("cast", input, expr.rightAst!);
    }

    /// <summary>
    /// Evaluates <c>array[index]</c> with PostgreSQL's rules: the index counts from 1, and an index
    /// outside the array gives NULL rather than an error, as does a NULL array or a NULL index. Only
    /// the operand types are errors — subscripting a non-array, or indexing with a non-integer — since
    /// those are mistakes in the statement, not properties of one row's data.
    /// </summary>
    private static ColumnValue EvalSubscriptNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue array = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);
        ColumnValue index = EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow);

        if (array.Type != ColumnType.Array && array.Type != ColumnType.Null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Cannot subscript a value of type {array.Type}; only an array can be subscripted");

        if (index.Type != ColumnType.Integer64 && index.Type != ColumnType.Null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"An array subscript must be an integer, got {index.Type}");

        if (array.Type == ColumnType.Null || index.Type == ColumnType.Null)
            return ColumnValue.Null;

        IReadOnlyList<ColumnValue> elements = array.ArrayValues!;
        long position = index.LongValue;

        return position >= 1 && position <= elements.Count
            ? elements[(int)(position - 1)]
            : ColumnValue.Null;
    }

    private static ColumnValue EvalCaseNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        // Simple CASE evaluates its operand once; each WHEN then tests operand = value.
        // Searched CASE has no operand and each WHEN is a boolean condition. Either way the
        // FIRST matching branch wins and later branches are never evaluated — a later branch
        // may reference a column only valid under a different WHEN, so evaluating it eagerly
        // could raise a spurious error.
        ColumnValue? operand = expr.leftAst is null
            ? null
            : EvalExpr(expr.leftAst, row, parameters, rowNameResolver, queryRow);

        // The clause array is built at the first evaluation of this node and reused for each row.
        NodeAst[] clauses = NodeShapes.WhenClausesOf(expr);

        for (int i = 0; i < clauses.Length; i++)
        {
            NodeAst clause = clauses[i];
            bool matched;
            if (operand is null)
            {
                ColumnValue cond = EvalExpr(clause.leftAst!, row, parameters, rowNameResolver, queryRow);

                // Only TRUE matches; FALSE and NULL/UNKNOWN skip, consistent with how the
                // WHERE evaluator treats a NULL predicate as non-matching.
                if (cond.Type == ColumnType.Null)
                    matched = false;
                else if (cond.Type != ColumnType.Bool)
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        ConditionalResultTypes.IsIf(expr)
                            ? $"No matching signature for IF condition; expected Bool, got: {cond.Type}"
                            : $"No matching signature for CASE WHEN condition; expected Bool, got: {cond.Type}");
                else
                    matched = cond.BoolValue;
            }
            else
            {
                ColumnValue value = EvalExpr(clause.leftAst!, row, parameters, rowNameResolver, queryRow);

                // operand = value with normal equality; a NULL on either side is UNKNOWN → no match.
                // A pair of types with no comparison rule is an error, as for `=`.
                if (operand.Type == ColumnType.Null || value.Type == ColumnType.Null)
                    matched = false;
                else if (TryCompareValues(operand, value, out int cmp))
                    matched = cmp == 0;
                else
                    throw ComparisonTypeRule.NoRule("CASE", operand, value);
            }

            if (matched)
                return ConditionalResultTypes.Apply(expr, EvalExpr(clause.rightAst!, row, parameters, rowNameResolver, queryRow), rowNameResolver);
        }

        // No WHEN matched: the ELSE result, or typed NULL when ELSE is omitted.
        return expr.extendedOne is null
            ? ColumnValue.Null
            : ConditionalResultTypes.Apply(expr, EvalExpr(expr.extendedOne, row, parameters, rowNameResolver, queryRow), rowNameResolver);
    }

    private static ColumnValue EvalTruthTestNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue columnValue = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);

        return expr.nodeType switch
        {
            NodeType.ExprIsNull => ColumnValue.FromBool(columnValue.Type == ColumnType.Null),
            NodeType.ExprIsNotNull => ColumnValue.FromBool(columnValue.Type != ColumnType.Null),
            _ => ColumnValue.FromBool(BooleanTruthTest.Evaluate(expr.nodeType, columnValue)),
        };
    }

    /// <summary>
    /// Evaluates <c>LIKE</c>, <c>ILIKE</c> and the four regex match operators.
    /// A NULL subject or pattern makes the result UNKNOWN (<see cref="ColumnValue.Null"/>) — the
    /// same rule as <see cref="EvalComparison"/>. The NULL check must precede the String type check:
    /// before it did, any pattern predicate over a nullable column raised a type error as soon as
    /// the scan reached a NULL row. The negated regex forms follow the same rule, so <c>NULL !~ p</c>
    /// is UNKNOWN, not TRUE. A non-NULL, non-String operand is still a type error.
    /// </summary>
    private static ColumnValue EvalPatternMatchNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue leftValue = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);
        ColumnValue rightValue = EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow);

        if (leftValue.Type == ColumnType.Null || rightValue.Type == ColumnType.Null)
            return ColumnValue.Null;

        switch (expr.nodeType)
        {
            case NodeType.ExprLike:
                if (leftValue.Type != ColumnType.String || rightValue.Type != ColumnType.String)
                    throw new CamusDBException(CamusDBErrorCodes.InvalidAstStmt, $"No matching signature for operator LIKE for argument types: {leftValue.Type}, {rightValue.Type}");

                return ColumnValue.FromBool(Functions.LikeMatcher.Matches(leftValue.StrValue!, rightValue.StrValue!, ignoreCase: false));

            case NodeType.ExprILike:
                if (leftValue.Type != ColumnType.String || rightValue.Type != ColumnType.String)
                    throw new CamusDBException(CamusDBErrorCodes.InvalidAstStmt, $"No matching signature for operator ILIKE for argument types: {leftValue.Type}, {rightValue.Type}");

                return ColumnValue.FromBool(Functions.LikeMatcher.Matches(leftValue.StrValue!, rightValue.StrValue!, ignoreCase: true));

            default:
                {
                    if (leftValue.Type != ColumnType.String || rightValue.Type != ColumnType.String)
                        throw new CamusDBException(CamusDBErrorCodes.InvalidAstStmt,
                            $"No matching signature for operator ~ for argument types: {leftValue.Type}, {rightValue.Type}");

                    bool ci = expr.nodeType is NodeType.ExprRegexMatchCi or NodeType.ExprRegexNotMatchCi;
                    bool negate = expr.nodeType is NodeType.ExprRegexNotMatch or NodeType.ExprRegexNotMatchCi;
                    bool matched = Functions.RegexMatcher.IsMatch(leftValue.StrValue!, rightValue.StrValue!, ci);
                    return ColumnValue.FromBool(negate ? !matched : matched);
                }
        }
    }

    private static ColumnValue EvalMembershipNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue leftValue = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);

        // UNKNOWN comes back as a NULL value, never as FALSE: NOT (x IN (…)) and a CHECK must see it.
        // The items read the same row as the tested value, because an item may name a column.
        return SubqueryValueListAst.EvaluateMembership(leftValue, expr, row, parameters, rowNameResolver, queryRow);
    }

    /// <summary>
    /// Evaluates an ordered quantified comparison (<c>x &lt; ANY (…)</c>, <c>x = ALL (…)</c>, …).
    /// The right operand takes one of two forms. For an <c>ARRAY[…]</c> literal, an array column or
    /// an array parameter it is an ordinary expression that must give an array. For a
    /// <c>(SELECT …)</c> the subquery rewrite already replaced it with a
    /// <see cref="NodeType.ExprValueSet"/>, which holds the values the subquery returned and is not
    /// evaluated as an expression. Reaching this method with an unresolved subquery is impossible —
    /// the rewrite runs first and the node would fail the array type check here.
    /// </summary>
    private static ColumnValue EvalQuantifiedComparisonNode(
        NodeAst expr,
        IReadOnlyDictionary<string, ColumnValue> row,
        Dictionary<string, ColumnValue>? parameters,
        QueryRowNameResolver? rowNameResolver,
        QueryRow? queryRow)
    {
        ColumnValue leftValue = EvalExpr(expr.leftAst!, row, parameters, rowNameResolver, queryRow);

        // A set of values a rewrite step read from a subquery is not an expression and has no value
        // of its own, so it must not go through EvalExpr.
        if (QuantifiedComparisonEvaluator.HasValueSet(expr))
            return QuantifiedComparisonEvaluator.EvaluateOverValueSet(expr, leftValue);

        ColumnValue rightValue = EvalExpr(expr.rightAst!, row, parameters, rowNameResolver, queryRow);

        return QuantifiedComparisonEvaluator.Evaluate(expr, leftValue, rightValue);
    }

    /// <summary>
    /// The error for a node <see cref="EvalExpr"/> cannot evaluate: a subquery form that a rewrite
    /// step must have replaced first, or an unknown node type. Returned rather than thrown so the
    /// dispatcher's frame carries no message formatting.
    /// </summary>
    internal static CamusDBException UnevaluableExpression(NodeType nodeType) => nodeType switch
    {
        // A window call is replaced by its result column when a SELECT is created. One that reaches a
        // per-row evaluator sits where SQL allows none: UPDATE SET, INSERT VALUES, a CHECK, an index
        // expression. That is the caller's error, not the engine's.
        NodeType.ExprWindowCall => new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            "Window functions are only allowed in the select list and ORDER BY of a query"),

        NodeType.ExprScalarSubquery => new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            "Scalar subquery must be resolved before expression evaluation"),

        NodeType.ExprInSubquery => new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            "IN subquery must be resolved before expression evaluation"),

        NodeType.ExprNotInSubquery => new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            "NOT IN subquery must be resolved before expression evaluation"),

        NodeType.ExprExistsSubquery => new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            "EXISTS subquery must be resolved before expression evaluation"),

        NodeType.ExprExistsCorrelated => new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            "Correlated EXISTS subquery must be evaluated by the query filter"),

        _ => new CamusDBException(CamusDBErrorCodes.UnknownType, $"ERROR {nodeType}"),
    };

    /// <summary>
    /// The WHEN clauses of a CASE WHEN list, as <see cref="NodeType.ExprCaseWhen"/> nodes in source
    /// order. <see cref="NodeShapes.BuildWhenClauses"/> defines the order. This builds a new array on
    /// each call, so the row evaluator reads the cached array of <see cref="NodeShapes.WhenClausesOf"/>
    /// instead.
    /// </summary>
    internal static IReadOnlyList<NodeAst> EnumerateWhenClauses(NodeAst whenList) =>
        NodeShapes.BuildWhenClauses(whenList);

    protected static void GetColumnConstraintList(NodeAst constraintsList, List<(ColumnConstraintType, ColumnValue?)> constraintTypes)
    {
        if (constraintsList.nodeType == NodeType.ConstraintNotNull)
        {
            constraintTypes.Add((ColumnConstraintType.NotNull, null));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintNotNullNamed)
        {
            // Carry the user-supplied constraint name as the ColumnValue so callers can thread it
            // into ColumnInfo.NotNullConstraintName.
            constraintTypes.Add((ColumnConstraintType.NotNull, new ColumnValue(ColumnType.String, constraintsList.yytext!)));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintNull)
        {
            constraintTypes.Add((ColumnConstraintType.Null, null));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintPrimaryKey)
        {
            constraintTypes.Add((ColumnConstraintType.PrimaryKey, null));
            constraintTypes.Add((ColumnConstraintType.NotNull, null));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintUnique)
        {
            constraintTypes.Add((ColumnConstraintType.Unique, null));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintDefault)
        {
            NodeAst defaultExpr = constraintsList.leftAst!;

            // A volatile default (e.g. gen_uuid_v7()) must be evaluated per inserted row, not once
            // at DDL time — otherwise every defaulted row would share one value. Store the function
            // name so the insert path can call it per row. Only a bare zero-argument volatile call is
            // supported; any richer volatile expression is rejected rather than silently frozen to a
            // constant. Non-volatile defaults (literals, deterministic calls) stay pre-evaluated.
            // DEFAULT nextval('s') names a sequence rather than a function to call per row: the
            // value comes from a run the insert path reserves in bulk, so the column stores the
            // sequence's immutable id and not a call. Matched before the generic volatile arm,
            // which would otherwise reject it for taking an argument.
            // An aggregate (a built-in, or an extension aggregate installed in the database) has no
            // rows to fold in a default; say so instead of letting the scalar evaluator call it unknown.
            if (Queries.QueryExpressionClassifier.ContainsAggregate(defaultExpr))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                    "A column DEFAULT cannot contain an aggregate function");

            RequireDefaultExpressionShape(defaultExpr);

            if (TryReadNextValDefault(defaultExpr, out string? defaultSequenceName))
            {
                constraintTypes.Add((ColumnConstraintType.DefaultSequence,
                    new ColumnValue(ColumnType.String, defaultSequenceName!)));
                return;
            }

            if (ScalarFunctionEvaluator.ContainsVolatileFunction(defaultExpr))
            {
                // A session function (current_user() and friends) is volatile too, but it reports the
                // session that runs the statement — there is none when the insert path applies the
                // stored default, so say that rather than let it fall into the generic message below.
                if (defaultExpr.nodeType == NodeType.ExprFuncCall
                    && defaultExpr.leftAst?.yytext is string sessionFunctionName
                    && ScalarFunctionEvaluator.IsSessionScopedFunction(sessionFunctionName.ToLowerInvariant()))
                {
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        $"Function '{sessionFunctionName.ToLowerInvariant()}' cannot be used as a column default");
                }

                if (defaultExpr.nodeType == NodeType.ExprFuncCall
                    && defaultExpr.rightAst is null
                    && defaultExpr.leftAst?.yytext is string functionName
                    && ScalarFunctionEvaluator.TryResolveVolatileNullary(functionName.ToLowerInvariant(), out _))
                {
                    constraintTypes.Add((ColumnConstraintType.DefaultFunction,
                        new ColumnValue(ColumnType.String, functionName.ToLowerInvariant())));
                }
                else
                {
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        "A volatile function default must be one zero-argument function call and nothing else, " +
                        "e.g. DEFAULT(gen_uuid_v7()) or DEFAULT(nextval('seq')). " +
                        "An operator or another function around a volatile call is not supported");
                }
            }
            else
            {
                constraintTypes.Add((ColumnConstraintType.Default,
                    EvalExpr(defaultExpr, new Dictionary<string, ColumnValue>(), null)));
            }
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintIdentityAlways)
        {
            constraintTypes.Add((ColumnConstraintType.Identity, new ColumnValue(ColumnType.String, "always")));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintIdentityByDefault)
        {
            constraintTypes.Add((ColumnConstraintType.Identity, new ColumnValue(ColumnType.String, "bydefault")));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintCheck)
        {
            // The column-level check is collected straight from the AST by
            // SQLExecutorCreateTableCreator.CollectCheckConstraints (which desugars it to a named
            // table-level check); this arm only needs to consume the node so it isn't treated as
            // an unknown constraint. Nothing here reads the value back.
            constraintTypes.Add((ColumnConstraintType.Check, null));
            return;
        }

        // A column-level REFERENCES and its clauses are read straight from the AST by
        // ForeignKeyAstReader, which pairs each clause with the REFERENCES before it. They are listed
        // here so a caller can see that the column declares a foreign key; the reference carries no
        // value, and a clause carries its kind:value text.
        if (constraintsList.nodeType == NodeType.ConstraintForeignKey)
        {
            constraintTypes.Add((ColumnConstraintType.ForeignKey, null));
            return;
        }

        if (constraintsList.nodeType == NodeType.ForeignKeyOption)
        {
            constraintTypes.Add((ColumnConstraintType.ForeignKey, new ColumnValue(ColumnType.String, constraintsList.yytext ?? "")));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintStorage)
        {
            constraintTypes.Add((ColumnConstraintType.Storage, new ColumnValue(ColumnType.String, constraintsList.yytext ?? "")));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintUsing)
        {
            constraintTypes.Add((ColumnConstraintType.Using, null));
            return;
        }

        if (constraintsList.nodeType == NodeType.ConstraintComment)
        {
            constraintTypes.Add((ColumnConstraintType.Comment,
                new ColumnValue(ColumnType.String, UnquoteStringLiteral(constraintsList.leftAst?.yytext ?? ""))));
            return;
        }

        if (constraintsList.nodeType == NodeType.CreateTableFieldConstraintList)
        {
            if (constraintsList.leftAst != null)
                GetColumnConstraintList(constraintsList.leftAst, constraintTypes);

            if (constraintsList.rightAst != null)
                GetColumnConstraintList(constraintsList.rightAst, constraintTypes);

            return;
        }

        throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Invalid constraint type found: " + constraintsList.nodeType);
    }

    protected static ColumnValue? GetDefaultFromConstraints(List<(ColumnConstraintType type, ColumnValue? value)> constraintTypes)
    {
        foreach ((ColumnConstraintType type, ColumnValue? value) in constraintTypes)
        {
            if (type == ColumnConstraintType.Default)
                return value;
        }

        return null;
    }

    /// <summary>
    /// Returns the name of the volatile nullary function to evaluate per inserted row for a
    /// <c>DEFAULT(fn())</c> column default, or null when the default is a constant or absent.
    /// The name is carried in a String <see cref="ColumnValue"/> by <see cref="GetColumnConstraintList"/>.
    /// </summary>
    protected static string? GetDefaultFunctionFromConstraints(List<(ColumnConstraintType type, ColumnValue? value)> constraintTypes)
    {
        foreach ((ColumnConstraintType type, ColumnValue? value) in constraintTypes)
        {
            if (type == ColumnConstraintType.DefaultFunction)
                return value?.StrValue;
        }

        return null;
    }

    /// <summary>
    /// Recognises <c>DEFAULT nextval('&lt;name&gt;')</c> and reads the sequence's name out of it.
    /// </summary>
    /// <remarks>
    /// The name must be a string literal. A computed name could name a different sequence on every
    /// row, and the insert path has to know which sequence a statement draws from before the
    /// statement runs — that is what lets it reserve the whole run in one call.
    /// </remarks>
    private static bool TryReadNextValDefault(NodeAst defaultExpr, out string? sequenceName)
    {
        sequenceName = null;

        if (defaultExpr.nodeType != NodeType.ExprFuncCall
            || defaultExpr.leftAst?.yytext is not { Length: > 0 } functionName
            || !string.Equals(functionName, "nextval", StringComparison.OrdinalIgnoreCase))
            return false;

        NodeAst? argument = defaultExpr.rightAst;

        if (argument is null || argument.nodeType == NodeType.ExprList || argument.nodeType != NodeType.String
            || argument.yytext is not { Length: > 0 } literal)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "DEFAULT nextval(...) takes exactly one argument: the sequence's name as a string literal");

        sequenceName = SqlStringLiteral.Decode(literal);
        return true;
    }

    /// <summary>
    /// Refuses a column default that holds something only a statement can supply. A default is
    /// evaluated with no row and no statement around it: once when the DDL runs, or once for each
    /// inserted row for a volatile call. So it cannot read a column, run a subquery or a window
    /// function, take a parameter, or use the DEFAULT keyword or <c>*</c>. Without this check the
    /// evaluator would report an unknown column or an internal node type instead of the rule.
    /// </summary>
    /// <remarks>
    /// The walk skips a function name and a CAST target type: both are identifier nodes that name no
    /// column. A subquery is refused at its own node, so the walk never enters a nested SELECT. The
    /// walk is iterative because the grammar admits any expression here, and its depth is bounded only
    /// by the statement depth limit.
    /// </remarks>
    private static void RequireDefaultExpressionShape(NodeAst defaultExpr)
    {
        Stack<NodeAst> pending = new();
        pending.Push(defaultExpr);

        while (pending.TryPop(out NodeAst? node))
        {
            switch (node.nodeType)
            {
                case NodeType.Identifier:
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        $"A column DEFAULT cannot reference a column ('{node.yytext}'). " +
                        "A default is built from literals and function calls, e.g. DEFAULT (0) or DEFAULT (1 + 2)");

                case NodeType.ExprScalarSubquery:
                case NodeType.ExprInSubquery:
                case NodeType.ExprNotInSubquery:
                case NodeType.ExprExistsSubquery:
                case NodeType.ExprExistsCorrelated:
                case NodeType.Select:
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        "A column DEFAULT cannot contain a subquery");

                case NodeType.ExprWindowCall:
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        "A column DEFAULT cannot contain a window function");

                case NodeType.Placeholder:
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        $"A column DEFAULT cannot contain a parameter ({node.yytext})");

                case NodeType.ExprDefault:
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        "A column DEFAULT cannot contain the DEFAULT keyword");

                case NodeType.ExprAllFields:
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        "A column DEFAULT cannot contain *");

                case NodeType.ExprFuncCall:
                    if (node.rightAst is not null)
                        pending.Push(node.rightAst);
                    continue;

                case NodeType.ExprCast:
                    if (node.leftAst is not null)
                        pending.Push(node.leftAst);
                    continue;
            }

            PushIfPresent(pending, node.leftAst);
            PushIfPresent(pending, node.rightAst);
            PushIfPresent(pending, node.extendedOne);
            PushIfPresent(pending, node.extendedTwo);
            PushIfPresent(pending, node.extendedThree);
            PushIfPresent(pending, node.extendedFour);
            PushIfPresent(pending, node.extendedFive);
            PushIfPresent(pending, node.extendedSix);
            PushIfPresent(pending, node.extendedSeven);
        }

        static void PushIfPresent(Stack<NodeAst> pending, NodeAst? child)
        {
            if (child is not null)
                pending.Push(child);
        }
    }

    /// <summary>
    /// Returns the name of the sequence a <c>DEFAULT nextval('…')</c> column default draws from,
    /// or null when the default is not a sequence.
    /// </summary>
    protected static string? GetDefaultSequenceNameFromConstraints(List<(ColumnConstraintType type, ColumnValue? value)> constraintTypes)
    {
        foreach ((ColumnConstraintType type, ColumnValue? value) in constraintTypes)
        {
            if (type == ColumnConstraintType.DefaultSequence)
                return value?.StrValue;
        }

        return null;
    }

    /// <summary>
    /// Returns the identity kind declared on a column, or null when it is not an identity column.
    /// </summary>
    protected static ColumnIdentityKind? GetIdentityFromConstraints(List<(ColumnConstraintType type, ColumnValue? value)> constraintTypes)
    {
        foreach ((ColumnConstraintType type, ColumnValue? value) in constraintTypes)
        {
            if (type == ColumnConstraintType.Identity)
                return string.Equals(value?.StrValue, "always", StringComparison.Ordinal)
                    ? ColumnIdentityKind.Always
                    : ColumnIdentityKind.ByDefault;
        }

        return null;
    }

    /// <summary>
    /// A column that draws from a sequence must be able to hold what the sequence issues, which is
    /// a 64-bit integer. Checked at DDL time so the mismatch is reported where the author can fix
    /// it, rather than as a coercion failure on the first insert. <c>CREATE TABLE</c> and
    /// <c>ALTER TABLE … ADD COLUMN</c> both call it.
    /// </summary>
    protected static void RequireIdentityColumnIsInteger(ColumnType columnType, string columnName)
    {
        if (columnType == ColumnType.Integer64)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"Column '{columnName}' is {columnType}, but a sequence issues int64 values. " +
            "Declare the column int64, or use SERIAL.");
    }

    /// <summary>
    /// Returns the user-supplied NOT NULL constraint name when the column was declared with
    /// <c>CONSTRAINT name NOT NULL</c> (carried as a String <see cref="ColumnValue"/> by
    /// <see cref="GetColumnConstraintList"/>), or null for bare <c>NOT NULL</c>.
    /// </summary>
    protected static string? GetNotNullConstraintNameFromConstraints(List<(ColumnConstraintType type, ColumnValue? value)> constraintTypes)
    {
        foreach ((ColumnConstraintType type, ColumnValue? value) in constraintTypes)
        {
            if (type == ColumnConstraintType.NotNull && value?.StrValue is { Length: > 0 } name)
                return name;
        }

        return null;
    }

    /// <summary>
    /// Returns the storage strategy declared inline with <c>STORAGE &lt;strategy&gt;</c>, or null when
    /// none was declared. Rejects a strategy on a column type with no variable-length value with
    /// <see cref="CamusDBErrorCodes.ColumnStorageNotApplicable"/>, so a strategy that could never apply
    /// is not silently kept.
    /// </summary>
    protected static ColumnStorageStrategy? GetStorageFromConstraints(
        List<(ColumnConstraintType type, ColumnValue? value)> constraintTypes, ColumnType columnType, string columnName)
    {
        foreach ((ColumnConstraintType type, ColumnValue? value) in constraintTypes)
        {
            if (type != ColumnConstraintType.Storage)
                continue;

            ColumnStorageStrategy strategy = ColumnStorageStrategies.Parse(value?.StrValue ?? "");
            if (!TableColumnSchema.SupportsStorageStrategy(columnType))
                throw new CamusDBException(
                    CamusDBErrorCodes.ColumnStorageNotApplicable,
                    $"Column '{columnName}' of type {columnType} has no variable-length value, so it cannot take a storage strategy");

            return strategy;
        }

        return null;
    }

    /// <summary>
    /// Returns the inline column comment when the column was declared with <c>COMMENT '…'</c>, or
    /// null when no comment clause was present. An empty declared comment returns <c>""</c>, not
    /// null — the two are different states downstream, so this must not collapse them.
    /// </summary>
    protected static string? GetCommentFromConstraints(List<(ColumnConstraintType type, ColumnValue? value)> constraintTypes)
    {
        foreach ((ColumnConstraintType type, ColumnValue? value) in constraintTypes)
        {
            if (type == ColumnConstraintType.Comment)
                return value?.StrValue ?? "";
        }

        return null;
    }

    /// <summary>
    /// Validates that a <c>DEFAULT(fn())</c> function is a supported zero-argument volatile function
    /// whose return type matches the column's declared type (e.g. <c>gen_uuid_v7</c> → <c>uuid</c>),
    /// or is a date for a datetime column, which the insert path widens to midnight UTC.
    /// Throws <c>InvalidInput</c> otherwise. Called at DDL time so a bad default fails at CREATE/ALTER,
    /// not at insert.
    /// </summary>
    /// <summary>
    /// Converts a constant <c>DEFAULT</c> to its column type, as an <c>INSERT</c> converts a value, so
    /// the column stores the default in its own type. A read of a row written before the column was
    /// added returns the stored default without converting it. An array default converts element by
    /// element, so <c>ARRAY['2026-01-01']</c> on an <c>array(date)</c> column is stored as dates.
    ///
    /// <para>An array whose elements have no implicit conversion to the element type is returned
    /// unchanged. <c>ValidatorBase.ValidateColumnDefault</c> then refuses it with a message that names
    /// the column, and that check also covers the HTTP and gRPC paths, which do not come through
    /// here.</para>
    /// </summary>
    protected static ColumnValue CoerceDefaultToColumnType(ColumnValue value, ColumnType columnType, ColumnType? arrayElementType)
    {
        if (columnType == ColumnType.Array && arrayElementType is { } target && value.Type == ColumnType.Array)
        {
            foreach (ColumnValue element in value.ArrayValues ?? [])
            {
                if (element.Type != ColumnType.Null && element.Type != target
                    && !CastScalarFunctions.HasImplicitConversion(element.Type, target))
                    return value;
            }
        }

        return CastScalarFunctions.CoerceToColumnType(value, columnType, arrayElementType);
    }

    protected static void ValidateDefaultFunctionType(string functionName, ColumnType columnType, string columnName)
    {
        if (!ScalarFunctionEvaluator.TryResolveVolatileNullary(functionName, out ColumnType returnType))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                $"DEFAULT function '{functionName}()' on column '{columnName}' is not a supported zero-argument volatile function");

        // A date widens to a datetime on assignment (CastScalarFunctions.CoerceToColumnType), and the
        // insert path coerces a function default the same way, so CURRENT_DATE() fits a datetime column.
        bool widens = returnType == ColumnType.Date && columnType == ColumnType.DateTime;

        if (returnType != columnType && !widens)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                $"DEFAULT function '{functionName}()' returns {returnType} but column '{columnName}' is {columnType}");
    }
}
