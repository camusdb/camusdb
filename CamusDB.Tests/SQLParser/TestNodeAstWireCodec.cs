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
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.SQLParser;

/// <summary>
/// The AST wire codec must round-trip real parser output structurally intact — node types,
/// literal text, and child positions — because a fragment's remote filter evaluation runs on
/// the deserialized tree. A drift here would silently change which rows a remote span keeps.
/// </summary>
public sealed class TestNodeAstWireCodec
{
    private static void AssertStructurallyEqual(NodeAst? expected, NodeAst? actual, string path)
    {
        if (expected is null || actual is null)
        {
            Assert.AreEqual(expected is null, actual is null, $"Null mismatch at {path}");
            return;
        }

        Assert.AreEqual(expected.nodeType, actual.nodeType, $"nodeType at {path}");
        Assert.AreEqual(expected.yytext, actual.yytext, $"yytext at {path}");

        AssertStructurallyEqual(expected.leftAst, actual.leftAst, path + ".left");
        AssertStructurallyEqual(expected.rightAst, actual.rightAst, path + ".right");
        AssertStructurallyEqual(expected.extendedOne, actual.extendedOne, path + ".e1");
        AssertStructurallyEqual(expected.extendedTwo, actual.extendedTwo, path + ".e2");
        AssertStructurallyEqual(expected.extendedThree, actual.extendedThree, path + ".e3");
        AssertStructurallyEqual(expected.extendedFour, actual.extendedFour, path + ".e4");
        AssertStructurallyEqual(expected.extendedFive, actual.extendedFive, path + ".e5");
        AssertStructurallyEqual(expected.extendedSix, actual.extendedSix, path + ".e6");
        AssertStructurallyEqual(expected.extendedSeven, actual.extendedSeven, path + ".e7");
    }

    [Test]
    public void RoundTrip_ParsedWhereClause_IsStructurallyIdentical()
    {
        NodeAst select = SQLParserProcessor.Parse(
            "SELECT id, num FROM readings WHERE (num >= 100 AND num < 250) OR name = 'a''b' AND enabled = TRUE");

        Assert.IsNotNull(select.extendedOne, "Parsed SELECT must carry a WHERE clause");
        NodeAst where = select.extendedOne!;

        string json = NodeAstWireCodec.Serialize(where);
        NodeAst restored = NodeAstWireCodec.Deserialize(json);

        AssertStructurallyEqual(where, restored, "where");

        // Serialization is deterministic: a second pass over the restored tree is identical.
        Assert.AreEqual(json, NodeAstWireCodec.Serialize(restored));
    }

    /// <summary>
    /// An ordered quantified comparison keeps its operator in <c>extendedOne</c> and its quantifier
    /// word in <c>yytext</c>. Neither is a child the structural walk would notice if it were
    /// dropped silently, and a peer that lost either would fold with the wrong operator or the
    /// wrong quantifier and keep the wrong rows — so both are asserted by value here.
    /// </summary>
    [Test]
    public void RoundTrip_QuantifiedComparison_KeepsOperatorAndQuantifier()
    {
        NodeAst select = SQLParserProcessor.Parse(
            "SELECT id FROM readings WHERE num >= ALL (ARRAY[1, 2])");

        NodeAst where = select.extendedOne!;

        Assert.AreEqual(NodeType.ExprQuantifiedComparison, where.nodeType);

        NodeAst restored = NodeAstWireCodec.Deserialize(NodeAstWireCodec.Serialize(where));

        AssertStructurallyEqual(where, restored, "where");
        Assert.AreEqual(NodeType.ExprGreaterEqualsThan, QuantifiedComparison.OperatorOf(restored));
        Assert.AreEqual("ALL", QuantifiedComparison.QuantifierOf(restored));
        Assert.IsTrue(QuantifiedComparison.IsAll(restored));
    }

    [Test]
    public void RoundTrip_LeafAndUnicodeText_Survive()
    {
        NodeAst leaf = NodeAst.FromLong(-42);
        AssertStructurallyEqual(leaf, NodeAstWireCodec.Deserialize(NodeAstWireCodec.Serialize(leaf)), "leaf");

        NodeAst unicode = new(
            NodeType.String, null, null, null, null, null, null, null, "café — 数据库 'quoted'");
        AssertStructurallyEqual(unicode, NodeAstWireCodec.Deserialize(NodeAstWireCodec.Serialize(unicode)), "unicode");
    }

    /// <summary>
    /// The evaluator of the peer has no binding, so it reads the result type from the tree it received.
    /// <c>COALESCE(2, NULL) / 4</c> stands for two columns, of which the Float64 one is NULL in this row:
    /// the recorded type makes it a float division, and the value alone makes it an integer division.
    /// </summary>
    [Test]
    public void ResultTypesOfTheBinding_ReachTheEvaluatorOfThePeer()
    {
        NodeAst division = SQLParserProcessor.Parse("SELECT id FROM readings WHERE COALESCE(2, NULL) / 4 = 0.5").extendedOne!.leftAst!;
        QueryRowNameResolver binding = new([]);
        binding.RecordConditionalResultType(division.leftAst!, new ExpressionType(ColumnType.Float64));

        ColumnValue typed = Evaluate(NodeAstWireCodec.Deserialize(NodeAstWireCodec.Serialize(division, binding)));
        Assert.AreEqual(ColumnType.Float64, typed.Type);
        Assert.AreEqual(0.5, typed.FloatValue);

        ColumnValue untyped = Evaluate(NodeAstWireCodec.Deserialize(NodeAstWireCodec.Serialize(division)));
        Assert.AreEqual(ColumnType.Integer64, untyped.Type, "A tree written without the binding has no type to read");
    }

    /// <summary>The recorded type of an <c>ARRAY[…]</c> node is the type of its elements.</summary>
    [Test]
    public void ElementTypeOfTheBinding_ReachesTheEvaluatorOfThePeer()
    {
        NodeAst array = SQLParserProcessor.Parse("SELECT id FROM readings WHERE ARRAY[2, NULL] = ARRAY[1]").extendedOne!.leftAst!;
        Assert.AreEqual(NodeType.ArrayLiteral, array.nodeType);

        QueryRowNameResolver binding = new([]);
        binding.RecordArrayElementType(array, new ExpressionType(ColumnType.Float64));

        Assert.AreEqual(ColumnType.Float64, Evaluate(NodeAstWireCodec.Deserialize(NodeAstWireCodec.Serialize(array, binding))).ArrayElementType);
        Assert.AreEqual(ColumnType.Integer64, Evaluate(NodeAstWireCodec.Deserialize(NodeAstWireCodec.Serialize(array))).ArrayElementType);
    }

    /// <summary>
    /// Only a statement with a recorded type needs a peer that reads types. Every other statement keeps
    /// the format that a peer on an older build serves.
    /// </summary>
    [Test]
    public void FormatVersion_IsNewOnlyForAStatementWithRecordedTypes()
    {
        QueryRowNameResolver binding = new([]);

        Assert.AreEqual(1, QueryFragmentRequest.FormatVersionFor(null));
        Assert.AreEqual(1, QueryFragmentRequest.FormatVersionFor(binding));

        binding.RecordArrayElementType(new NodeAst(NodeType.ArrayLiteral, null, null, null, null, null, null, null, null), new ExpressionType(ColumnType.Integer64));

        Assert.AreEqual(QueryFragmentRequest.CurrentFormatVersion, QueryFragmentRequest.FormatVersionFor(binding));
    }

    private static ColumnValue Evaluate(NodeAst expression) =>
        SqlExecutor.EvalExpr(expression, new Dictionary<string, ColumnValue>(), null);
}
