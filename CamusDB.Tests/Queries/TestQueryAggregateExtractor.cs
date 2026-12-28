
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using NUnit.Framework;

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.Queries;

/// <summary>
/// Unit tests for QueryAggregateExtractor. Tests verify:
///   - correct aggregate extraction and placeholder assignment
///   - deduplication of structurally identical aggregates
///   - the rewritten tree evaluates to the expected value when placeholders are resolved
///   - non-aggregate expressions pass through unchanged
/// </summary>
[TestFixture]
public class TestQueryAggregateExtractor
{
    // ── AST helpers ──────────────────────────────────────────────────────────

    private static NodeAst Ident(string name) =>
        new(NodeType.Identifier, null, null, null, null, null, null, null, name);

    private static NodeAst IntLit(long v) =>
        new(NodeType.Integer, null, null, null, null, null, null, null, v.ToString());

    private static NodeAst FloatLit(double v) =>
        new(NodeType.Float, null, null, null, null, null, null, null, v.ToString(System.Globalization.CultureInfo.InvariantCulture));

    private static NodeAst FuncCall(string name, NodeAst? args = null) =>
        new(NodeType.ExprFuncCall, Ident(name), args, null, null, null, null, null, null);

    private static NodeAst ArgList(NodeAst left, NodeAst right) =>
        new(NodeType.ExprArgumentList, left, right, null, null, null, null, null, null);

    private static NodeAst Alias(NodeAst expr, string alias) =>
        new(NodeType.ExprAlias, expr, Ident(alias), null, null, null, null, null, null);

    private static NodeAst Add(NodeAst l, NodeAst r) =>
        new(NodeType.ExprAdd, l, r, null, null, null, null, null, null);

    private static NodeAst Div(NodeAst l, NodeAst r) =>
        new(NodeType.ExprDiv, l, r, null, null, null, null, null, null);

    private static NodeAst Equals(NodeAst l, NodeAst r) =>
        new(NodeType.ExprEquals, l, r, null, null, null, null, null, null);

    // BETWEEN: leftAst=column, extendedOne=lo, extendedTwo=hi
    private static NodeAst Between(NodeAst col, NodeAst lo, NodeAst hi) =>
        new(NodeType.ExprBetween, col, null, lo, hi, null, null, null, null);

    // Evaluates the rewritten tree against a synthetic row of placeholder→value.
    private static ColumnValue Eval(NodeAst rewritten, Dictionary<string, ColumnValue> row) =>
        SqlExecutor.EvalExpr(rewritten, row, parameters: null);

    // ── Basic extraction ──────────────────────────────────────────────────────

    [Test]
    public void Extract_BareSum_ProducesOneEntry()
    {
        // SUM(x) — bare aggregate; IsCompoundAggregateProjection is false, but Extract
        // still works (returns one aggregate, rewritten tree is just the placeholder).
        NodeAst ast = FuncCall("sum", Ident("x"));

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(1, aggregates.Count);
        Assert.AreEqual("sum", aggregates[0].AggregateNode.leftAst!.yytext);
        Assert.AreEqual(NodeType.Identifier, rewritten.nodeType);
        Assert.AreEqual(aggregates[0].Placeholder, rewritten.yytext);
    }

    [Test]
    public void Extract_PlainIdentifier_ProducesNoAggregates_RewrittenUnchanged()
    {
        NodeAst ast = Ident("year");

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(0, aggregates.Count);
        Assert.AreEqual(NodeType.Identifier, rewritten.nodeType);
        Assert.AreEqual("year", rewritten.yytext);
    }

    [Test]
    public void Extract_Literal_ProducesNoAggregates()
    {
        NodeAst ast = IntLit(42);

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(0, aggregates.Count);
        Assert.AreEqual(NodeType.Integer, rewritten.nodeType);
    }

    // ── COALESCE(SUM(x), 0) ──────────────────────────────────────────────────

    [Test]
    public void Extract_CoalesceOfSum_ProducesOneAggregate()
    {
        // COALESCE(SUM(x), 0)
        NodeAst sumX = FuncCall("sum", Ident("x"));
        NodeAst ast = FuncCall("coalesce", ArgList(sumX, IntLit(0)));

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(1, aggregates.Count);
        Assert.AreEqual("sum", aggregates[0].AggregateNode.leftAst!.yytext);

        // The rewritten tree must be COALESCE(placeholder, 0).
        Assert.AreEqual(NodeType.ExprFuncCall, rewritten.nodeType);
        Assert.AreEqual("coalesce", rewritten.leftAst!.yytext);

        // First arg of the argument list is the placeholder identifier.
        NodeAst firstArg = rewritten.rightAst!; // ExprArgumentList
        Assert.AreEqual(NodeType.ExprArgumentList, firstArg.nodeType);
        Assert.AreEqual(NodeType.Identifier, firstArg.leftAst!.nodeType);
        Assert.AreEqual(aggregates[0].Placeholder, firstArg.leftAst.yytext);
    }

    [Test]
    public void Extract_CoalesceOfSum_EvaluatesCorrectly_NonNull()
    {
        NodeAst sumX = FuncCall("sum", Ident("x"));
        NodeAst ast = FuncCall("coalesce", ArgList(sumX, IntLit(0)));
        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        // Simulate: SUM finalized to 42.
        Dictionary<string, ColumnValue> syntheticRow = new()
        {
            { aggregates[0].Placeholder, new ColumnValue(ColumnType.Integer64, 42L) }
        };

        ColumnValue result = Eval(rewritten, syntheticRow);
        Assert.AreEqual(42L, result.LongValue);
    }

    [Test]
    public void Extract_CoalesceOfSum_EvaluatesCorrectly_NullToZero()
    {
        // Empty-set SUM returns NULL; COALESCE must yield 0.
        NodeAst sumX = FuncCall("sum", Ident("x"));
        NodeAst ast = FuncCall("coalesce", ArgList(sumX, IntLit(0)));
        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Dictionary<string, ColumnValue> syntheticRow = new()
        {
            { aggregates[0].Placeholder, ColumnValue.Null }
        };

        ColumnValue result = Eval(rewritten, syntheticRow);
        Assert.AreEqual(ColumnType.Integer64, result.Type);
        Assert.AreEqual(0L, result.LongValue);
    }

    // ── SUM(x) + 1 ──────────────────────────────────────────────────────────

    [Test]
    public void Extract_SumPlusOne_EvaluatesCorrectly()
    {
        // SUM(x) + 1
        NodeAst ast = Add(FuncCall("sum", Ident("x")), IntLit(1));
        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(1, aggregates.Count);
        Assert.AreEqual(NodeType.ExprAdd, rewritten.nodeType);

        Dictionary<string, ColumnValue> syntheticRow = new()
        {
            { aggregates[0].Placeholder, new ColumnValue(ColumnType.Integer64, 10L) }
        };

        ColumnValue result = Eval(rewritten, syntheticRow);
        Assert.AreEqual(11L, result.LongValue);
    }

    // ── SUM(a) / SUM(b) — two distinct aggregates ────────────────────────────

    [Test]
    public void Extract_SumDivSum_TwoDistinctAggregates()
    {
        // SUM(a) / SUM(b) — different columns → two separate accumulators.
        NodeAst ast = Div(FuncCall("sum", Ident("a")), FuncCall("sum", Ident("b")));
        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(2, aggregates.Count);
        Assert.AreNotEqual(aggregates[0].Placeholder, aggregates[1].Placeholder);
        Assert.AreEqual(NodeType.ExprDiv, rewritten.nodeType);
    }

    [Test]
    public void Extract_SumDivSum_EvaluatesCorrectly()
    {
        NodeAst ast = Div(FuncCall("sum", Ident("a")), FuncCall("sum", Ident("b")));
        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        // SUM(a)=10, SUM(b)=4 → 10/4=2 (integer truncation)
        Dictionary<string, ColumnValue> syntheticRow = new()
        {
            { aggregates[0].Placeholder, new ColumnValue(ColumnType.Integer64, 10L) },
            { aggregates[1].Placeholder, new ColumnValue(ColumnType.Integer64, 4L) },
        };

        ColumnValue result = Eval(rewritten, syntheticRow);
        Assert.AreEqual(ColumnType.Integer64, result.Type);
        Assert.AreEqual(2L, result.LongValue);
    }

    // ── Deduplication: SUM(x) / SUM(x) ──────────────────────────────────────

    [Test]
    public void Extract_SumXDivSumX_DeduplicatesToOneAccumulator()
    {
        // SUM(x) / SUM(x) — identical aggregate nodes → one placeholder, one accumulator.
        NodeAst sumX1 = FuncCall("sum", Ident("x"));
        NodeAst sumX2 = FuncCall("sum", Ident("x"));
        NodeAst ast = Div(sumX1, sumX2);

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(1, aggregates.Count, "identical aggregates must share one accumulator");

        // Both sides of the division must reference the same placeholder.
        Assert.AreEqual(NodeType.ExprDiv, rewritten.nodeType);
        Assert.AreEqual(NodeType.Identifier, rewritten.leftAst!.nodeType);
        Assert.AreEqual(NodeType.Identifier, rewritten.rightAst!.nodeType);
        Assert.AreEqual(rewritten.leftAst.yytext, rewritten.rightAst.yytext);
    }

    [Test]
    public void Extract_SumXDivSumX_EvaluatesCorrectly()
    {
        NodeAst sumX1 = FuncCall("sum", Ident("x"));
        NodeAst sumX2 = FuncCall("sum", Ident("x"));
        NodeAst ast = Div(sumX1, sumX2);
        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Dictionary<string, ColumnValue> syntheticRow = new()
        {
            { aggregates[0].Placeholder, new ColumnValue(ColumnType.Integer64, 7L) }
        };

        ColumnValue result = Eval(rewritten, syntheticRow);
        Assert.AreEqual(1L, result.LongValue); // 7/7 = 1
    }

    // ── Alias wrapping is preserved ───────────────────────────────────────────

    [Test]
    public void Extract_AliasedSum_PreservesAliasAndExtractsInner()
    {
        // SUM(x) AS total
        NodeAst ast = Alias(FuncCall("sum", Ident("x")), "total");

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        // The alias wrapper must be preserved; the inner expression becomes a placeholder.
        Assert.AreEqual(1, aggregates.Count);
        Assert.AreEqual(NodeType.ExprAlias, rewritten.nodeType);
        Assert.AreEqual(NodeType.Identifier, rewritten.leftAst!.nodeType);
        Assert.AreEqual(aggregates[0].Placeholder, rewritten.leftAst.yytext);
    }

    // ── Case-distinct column names are NOT deduplicated ──────────────────────

    [Test]
    public void Extract_SumColAMinusSumCola_TwoAccumulators()
    {
        // SUM(colA) - SUM(cola): colA and cola are distinct columns in a case-sensitive engine.
        // They must NOT be deduplicated, otherwise both placeholders resolve to the same sum
        // and the subtraction always returns 0 regardless of the real column values.
        NodeAst ast = new(NodeType.ExprSub,
            FuncCall("sum", Ident("colA")),
            FuncCall("sum", Ident("cola")),
            null, null, null, null, null, null);

        var (aggregates, _) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(2, aggregates.Count,
            "SUM(colA) and SUM(cola) reference distinct columns and must use separate accumulators");
        Assert.AreNotEqual(aggregates[0].Placeholder, aggregates[1].Placeholder);
    }

    // ── Placeholder collision guard ───────────────────────────────────────────

    [Test]
    public void Extract_PlaceholderPrefix_IsNotValidSqlIdentifier()
    {
        NodeAst ast = FuncCall("sum", Ident("x"));
        var (aggregates, _) = QueryAggregateExtractor.Extract(ast);

        // The first character of the placeholder must not be a letter, digit, or underscore
        // so it cannot be produced by the SQL lexer (identifier = [a-zA-Z_][a-zA-Z0-9_]*).
        char first = aggregates[0].Placeholder[0];
        Assert.IsFalse(char.IsLetterOrDigit(first) || first == '_',
            $"Placeholder '{aggregates[0].Placeholder}' starts with a lexable char '{first}'");
    }

    // ── BETWEEN-bounds dedup correctness ─────────────────────────────────────

    [Test]
    public void Extract_MaxBetweenDifferentBounds_ProducesTwoAccumulators()
    {
        // MAX(amount BETWEEN 10 AND 20) = MAX(amount BETWEEN 30 AND 40)
        // The two MAX nodes differ only in their BETWEEN bounds (extendedOne/extendedTwo).
        // They must NOT be deduplicated — each needs its own accumulator.
        NodeAst max1 = FuncCall("max", Between(Ident("amount"), IntLit(10), IntLit(20)));
        NodeAst max2 = FuncCall("max", Between(Ident("amount"), IntLit(30), IntLit(40)));
        NodeAst ast = Equals(max1, max2);

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(2, aggregates.Count,
            "aggregates differing only in BETWEEN bounds must get distinct accumulators");
        Assert.AreNotEqual(aggregates[0].Placeholder, aggregates[1].Placeholder);

        // The rewritten tree must be (placeholder0 = placeholder1), not (placeholder0 = placeholder0).
        Assert.AreEqual(NodeType.ExprEquals, rewritten.nodeType);
        Assert.AreEqual(NodeType.Identifier, rewritten.leftAst!.nodeType);
        Assert.AreEqual(NodeType.Identifier, rewritten.rightAst!.nodeType);
        Assert.AreNotEqual(rewritten.leftAst.yytext, rewritten.rightAst.yytext,
            "rewritten placeholders must be distinct when the aggregates differ in extended fields");
    }

    [Test]
    public void Extract_MaxBetweenDifferentBounds_EvaluatesCorrectly_ReturnsFalse()
    {
        // With amount=15: MAX(15 BETWEEN 10 AND 20) = true (1), MAX(15 BETWEEN 30 AND 40) = false (0).
        // The comparison 1 = 0 must evaluate to false (0), not true.
        // Before the fix, the two MAXes shared one accumulator so both sides resolved to the same
        // value and the comparison was always forced to true.
        NodeAst max1 = FuncCall("max", Between(Ident("amount"), IntLit(10), IntLit(20)));
        NodeAst max2 = FuncCall("max", Between(Ident("amount"), IntLit(30), IntLit(40)));
        NodeAst ast = Equals(max1, max2);

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);
        Assert.AreEqual(2, aggregates.Count);

        // Simulate: MAX(amount BETWEEN 10 AND 20) = 1 (true), MAX(amount BETWEEN 30 AND 40) = 0 (false)
        Dictionary<string, ColumnValue> syntheticRow = new()
        {
            { aggregates[0].Placeholder, new ColumnValue(ColumnType.Integer64, 1L) },
            { aggregates[1].Placeholder, new ColumnValue(ColumnType.Integer64, 0L) },
        };

        ColumnValue result = Eval(rewritten, syntheticRow);
        Assert.AreEqual(0L, result.LongValue,
            "MAX(x BETWEEN 10 AND 20) = MAX(x BETWEEN 30 AND 40) must be false (0) when the ranges differ");
    }

    [Test]
    public void Extract_SumXDivSumX_StillDeduplicates_AfterFix()
    {
        // Regression: SUM(x)/SUM(x) must still share one accumulator after the fix
        // (AreEquivalent correctly identifies them as identical because all fields match).
        NodeAst sumX1 = FuncCall("sum", Ident("x"));
        NodeAst sumX2 = FuncCall("sum", Ident("x"));
        NodeAst ast = Div(sumX1, sumX2);

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(ast);

        Assert.AreEqual(1, aggregates.Count, "SUM(x)/SUM(x) must still share one accumulator");

        // Both operands must reference the same placeholder.
        Assert.AreEqual(rewritten.leftAst!.yytext, rewritten.rightAst!.yytext);

        // Verify evaluation: with SUM(x)=5, the result must be 5/5 = 1, not 5/5 via two separate sums.
        Dictionary<string, ColumnValue> syntheticRow = new()
        {
            { aggregates[0].Placeholder, new ColumnValue(ColumnType.Integer64, 5L) }
        };
        ColumnValue result = Eval(rewritten, syntheticRow);
        Assert.AreEqual(1L, result.LongValue, "5/5 must equal 1 when dedup correctly shares one accumulator");
    }

    // ── Types that the binding recorded ──────────────────────────────────────

    [Test]
    public void Extract_CopiesTheRecordedTypes_ToTheNodesThatReplaceTheOriginals()
    {
        // COALESCE(MAX(d), '2026-02-01') inside an array: a type on the call and an element type on the array.
        NodeAst array = SQLParserProcessor.Parse("SELECT ARRAY[COALESCE(MAX(d), '2026-02-01')] FROM t").leftAst!;
        NodeAst coalesce = array.leftAst!;
        Assert.AreEqual((NodeType.ArrayLiteral, NodeType.ExprFuncCall), (array.nodeType, coalesce.nodeType));

        QueryRowNameResolver types = new([]);
        types.RecordConditionalResultType(coalesce, new ExpressionType(ColumnType.Date));
        types.RecordArrayElementType(array, new ExpressionType(ColumnType.Date));

        var (aggregates, rewritten) = QueryAggregateExtractor.Extract(array, types, out QueryRowNameResolver? rewrittenTypes);

        Assert.AreNotSame(coalesce, rewritten.leftAst);
        Assert.IsTrue(rewrittenTypes!.TryGetConditionalResultType(rewritten.leftAst!, out ExpressionType result));
        Assert.AreEqual(ColumnType.Date, result.Type);
        Assert.IsTrue(rewrittenTypes.TryGetArrayElementType(rewritten, out ExpressionType element));
        Assert.AreEqual(ColumnType.Date, element.Type);

        // The resolver reads a row by the names in the tree, and a placeholder is one of them.
        Assert.AreEqual(aggregates[0].Placeholder, rewrittenTypes.ResolveRowLookupKey(aggregates[0].Placeholder));
        Assert.AreEqual("t.d", rewrittenTypes.ResolveRowLookupKey("t.d"));

        ColumnValue value = CamusDB.Core.CommandsExecutor.Controllers.SqlExecutor.EvalExpr(
            rewritten, new Dictionary<string, ColumnValue> { { aggregates[0].Placeholder, ColumnValue.Null } }, null, rewrittenTypes);
        Assert.AreEqual((ColumnType.Date, "2026-02-01"), (value.ArrayValues![0].Type, value.ArrayValues[0].IsoValue));
    }

    [Test]
    public void Extract_WithNoRecordedType_GivesNoResolver()
    {
        NodeAst sum = Add(FuncCall("sum", Ident("x")), IntLit(1));

        _ = QueryAggregateExtractor.Extract(sum, new QueryRowNameResolver([]), out QueryRowNameResolver? unrecorded);
        Assert.IsNull(unrecorded);

        _ = QueryAggregateExtractor.Extract(sum, types: null, out QueryRowNameResolver? unbound);
        Assert.IsNull(unbound);
    }
}
