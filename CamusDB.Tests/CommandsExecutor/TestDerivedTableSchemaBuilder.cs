
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Globalization;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Unit tests for <see cref="DerivedTableSchemaBuilder"/> column-type inference. These assert the
/// <b>declared</b> <see cref="DerivedColumnSchema.Type"/> a subquery-in-FROM exposes to the outer
/// query — which is what binding, planning and EXPLAIN consume. This is distinct from the runtime
/// <c>ColumnValue.Type</c> of a result row (that flows through from the inner evaluator regardless
/// of the declared schema), so an end-to-end value assertion cannot exercise this path: these tests
/// drive <see cref="DerivedTableSchemaBuilder.Build"/> directly and fail if compound-aggregate type
/// inference regresses.
/// </summary>
[TestFixture]
public class TestDerivedTableSchemaBuilder
{
    // ── AST helpers (mirror the grammar's node shapes) ───────────────────────

    private static NodeAst Ident(string name) =>
        new(NodeType.Identifier, null, null, null, null, null, null, null, name);

    private static NodeAst IntLit(long v) =>
        new(NodeType.Integer, null, null, null, null, null, null, null, v.ToString(CultureInfo.InvariantCulture));

    private static NodeAst FloatLit(double v) =>
        new(NodeType.Float, null, null, null, null, null, null, null, v.ToString(CultureInfo.InvariantCulture));

    private static NodeAst FuncCall(string name, NodeAst? args = null) =>
        new(NodeType.ExprFuncCall, Ident(name), args, null, null, null, null, null, null);

    private static NodeAst ArgList(NodeAst left, NodeAst right) =>
        new(NodeType.ExprArgumentList, left, right, null, null, null, null, null, null);

    private static NodeAst Add(NodeAst l, NodeAst r) =>
        new(NodeType.ExprAdd, l, r, null, null, null, null, null, null);

    private static NodeAst Div(NodeAst l, NodeAst r) =>
        new(NodeType.ExprDiv, l, r, null, null, null, null, null, null);

    // ── Bound-source scaffolding ─────────────────────────────────────────────

    private static BoundTableSource MakeSalesSource()
    {
        List<TableColumnSchema> columns =
        [
            new TableColumnSchema("col0", "amount",  ColumnType.Integer64, false, null),
            new TableColumnSchema("col1", "qty",     ColumnType.Integer64, false, null),
            new TableColumnSchema("col2", "famount", ColumnType.Float64,   false, null),
            new TableColumnSchema("col3", "label",   ColumnType.String,    false, null),
        ];

        TableSchema schema = new() { Id = "sales", Name = "sales", Columns = columns, Version = 0 };
        TableDescriptor table = new(schema.Id!, schema.Name!, schema, store: null!);
        return new BoundTableSource(new TableSource("sales", "sales"), table, "sales");
    }

    /// <summary>
    /// Runs <see cref="DerivedTableSchemaBuilder.Build"/> over a single-projection inner query
    /// <c>SELECT &lt;projection&gt; AS v FROM sales</c> and returns the inferred column type.
    /// </summary>
    private static ColumnType InferDerivedColumnType(NodeAst projectionExpr)
    {
        BoundTableSource sales = MakeSalesSource();
        SelectQuery inner = new(
            Source: new TableSource("sales", "sales"),
            Projections: [new ProjectionItem(projectionExpr, "v")]);
        BoundSelectQuery bound = new(inner, [sales], new QueryRowNameResolver([sales]));

        IReadOnlyList<DerivedColumnSchema> columns = DerivedTableSchemaBuilder.Build(inner, bound);

        Assert.AreEqual(1, columns.Count);
        return columns[0].Type;
    }

    // ── Expressions over an aggregate ─────────────────────────────────────────

    [Test]
    public void Coalesce_OfIntegerSum_TypedInteger64()
    {
        // COALESCE(SUM(amount), 0) — the type of the aggregate reaches the function around it.
        NodeAst expr = FuncCall("coalesce", ArgList(FuncCall("sum", Ident("amount")), IntLit(0)));
        Assert.AreEqual(ColumnType.Integer64, InferDerivedColumnType(expr));
    }

    [Test]
    public void Coalesce_OfFloatSum_TypedFloat64()
    {
        // COALESCE(SUM(famount), 0.0) — proves inference is type-driven, not hardcoded to Integer64.
        NodeAst expr = FuncCall("coalesce", ArgList(FuncCall("sum", Ident("famount")), FloatLit(0.0)));
        Assert.AreEqual(ColumnType.Float64, InferDerivedColumnType(expr));
    }

    [Test]
    public void SumPlusOne_ArithmeticTopped_TypedInteger64()
    {
        // SUM(amount) + 1 — the arithmetic rule reads the type of the aggregate.
        NodeAst expr = Add(FuncCall("sum", Ident("amount")), IntLit(1));
        Assert.AreEqual(ColumnType.Integer64, InferDerivedColumnType(expr));
    }

    [Test]
    public void SumDivSum_ArithmeticTopped_TypedInteger64()
    {
        // SUM(amount) / SUM(qty) — ExprDiv top, both operands bare aggregates over Integer64 columns.
        NodeAst expr = Div(FuncCall("sum", Ident("amount")), FuncCall("sum", Ident("qty")));
        Assert.AreEqual(ColumnType.Integer64, InferDerivedColumnType(expr));
    }

    [Test]
    public void FloatSumDivIntegerSum_WidensToFloat64()
    {
        // SUM(famount) / SUM(qty) — mixed Float64/Integer64 operands widen to Float64.
        NodeAst expr = Div(FuncCall("sum", Ident("famount")), FuncCall("sum", Ident("qty")));
        Assert.AreEqual(ColumnType.Float64, InferDerivedColumnType(expr));
    }

    [Test]
    public void NestedCoalesce_ResolvesRecursively_TypedInteger64()
    {
        // COALESCE(COALESCE(SUM(amount), 0), 0) — inner compound resolved via InferType delegation.
        NodeAst inner = FuncCall("coalesce", ArgList(FuncCall("sum", Ident("amount")), IntLit(0)));
        NodeAst expr = FuncCall("coalesce", ArgList(inner, IntLit(0)));
        Assert.AreEqual(ColumnType.Integer64, InferDerivedColumnType(expr));
    }

    /// <summary>
    /// The node around an aggregate decides the type, by the same rules as over a column. Arithmetic over an
    /// operand of no numeric type keeps a numeric hint, because a SUM beside an operator returns a number.
    /// </summary>
    [TestCase("COUNT(*) > 0", ColumnType.Bool)]
    [TestCase("MAX(amount) IS NULL", ColumnType.Bool)]
    [TestCase("NOT (SUM(amount) > 0)", ColumnType.Bool)]
    [TestCase("CAST(SUM(amount) AS STRING)", ColumnType.String)]
    [TestCase("MAX(label) || 'x'", ColumnType.String)]
    [TestCase("-SUM(famount)", ColumnType.Float64)]
    [TestCase("ARRAY[MAX(amount), 1]", ColumnType.Array)]
    [TestCase("CASE WHEN COUNT(*) > 0 THEN 'some' ELSE 'none' END", ColumnType.String)]
    [TestCase("CASE WHEN COUNT(*) > 0 THEN MAX(famount) END", ColumnType.Float64)]
    [TestCase("SUM(label) + 1", ColumnType.Integer64)]
    [TestCase("SUM(label) + 0.5", ColumnType.Float64)]
    public void ExpressionsOverAnAggregate_DeclareTheTypeOfTheirNode(string expression, ColumnType expected)
    {
        NodeAst select = SQLParserProcessor.Parse($"SELECT {expression} AS v FROM sales");

        Assert.AreEqual(expected, InferDerivedColumnType(select.leftAst!), expression);
    }

    // ── Expressions with no aggregate ─────────────────────────────────────────

    [Test]
    public void BareSum_TypedFromArgument()
    {
        Assert.AreEqual(ColumnType.Integer64, InferDerivedColumnType(FuncCall("sum", Ident("amount"))));
    }

    [Test]
    public void PlainColumn_TypedFromSchema()
    {
        Assert.AreEqual(ColumnType.String, InferDerivedColumnType(Ident("label")));
    }

    // ── Join-projected identifier typing ──────────────────────────────────────
    // A multi-source (join) query keys its row dictionary by the qualified alias.column form, so the
    // resolver hands ResolveColumnType a qualified lookup key (e.g. "s.usersid"). Matching that only
    // against the bare column.Name misses every join-projected column and mis-declares it String —
    // which corrupts the wire contract for non-self-describing types (uuid, bytes). These assert the
    // declared type is the true column type for both alias-qualified and (unambiguous) bare projections.

    /// <summary>
    /// Builds a two-source join <c>SELECT &lt;projection&gt; AS v FROM user_stats AS s INNER JOIN users AS u ON …</c>
    /// and returns the inferred declared type of the single projected column. The join gives the resolver
    /// two sources, so it produces qualified <c>alias.column</c> lookup keys — the shape that regressed.
    /// </summary>
    private static ColumnType InferJoinColumnType(NodeAst projectionExpr)
    {
        List<TableColumnSchema> statsColumns =
        [
            new TableColumnSchema("col0", "usersid", ColumnType.Uuid,      false, null),
            new TableColumnSchema("col1", "payload", ColumnType.Bytes,     false, null),
            new TableColumnSchema("col2", "score",   ColumnType.Integer64, false, null),
        ];
        TableSchema statsSchema = new() { Id = "user_stats", Name = "user_stats", Columns = statsColumns, Version = 0 };
        TableDescriptor statsTable = new(statsSchema.Id!, statsSchema.Name!, statsSchema, store: null!);
        BoundTableSource s = new(new TableSource("user_stats", "s"), statsTable, "s");

        List<TableColumnSchema> usersColumns =
        [
            new TableColumnSchema("col0", "id", ColumnType.Uuid, false, null),
        ];
        TableSchema usersSchema = new() { Id = "users", Name = "users", Columns = usersColumns, Version = 0 };
        TableDescriptor usersTable = new(usersSchema.Id!, usersSchema.Name!, usersSchema, store: null!);
        BoundTableSource u = new(new TableSource("users", "u"), usersTable, "u");

        JoinSource join = new(
            new TableSource("user_stats", "s"),
            new TableSource("users", "u"),
            JoinKind.Inner,
            Ident("unused"));

        SelectQuery inner = new(
            Source: join,
            Projections: [new ProjectionItem(projectionExpr, "v")]);
        BoundSelectQuery bound = new(inner, [s, u], new QueryRowNameResolver([s, u]));

        IReadOnlyList<DerivedColumnSchema> columns = DerivedTableSchemaBuilder.Build(inner, bound);

        Assert.AreEqual(1, columns.Count);
        return columns[0].Type;
    }

    [Test]
    public void JoinProjectedUuid_AliasQualified_TypedUuid()
    {
        // s.usersid through a join — resolver key is "s.usersid"; must not fall through to String.
        Assert.AreEqual(ColumnType.Uuid, InferJoinColumnType(Ident("s.usersid")));
    }

    [Test]
    public void JoinProjectedUuid_OtherSource_TypedUuid()
    {
        // u.id from the right source — proves the alias is resolved against the correct source.
        Assert.AreEqual(ColumnType.Uuid, InferJoinColumnType(Ident("u.id")));
    }

    [Test]
    public void JoinProjectedBytes_AliasQualified_TypedBytes()
    {
        // Bytes is the other non-self-describing wire form; must survive a join projection.
        Assert.AreEqual(ColumnType.Bytes, InferJoinColumnType(Ident("s.payload")));
    }

    [Test]
    public void JoinProjectedInteger_AliasQualified_TypedInteger64()
    {
        // A self-describing type is mis-declared all the same before the fix; assert the general case.
        Assert.AreEqual(ColumnType.Integer64, InferJoinColumnType(Ident("s.score")));
    }

    [Test]
    public void JoinProjectedUuid_UnqualifiedButUnambiguous_TypedUuid()
    {
        // Bare "usersid" is unambiguous (only in user_stats), but the resolver still qualifies it to
        // "s.usersid" for the join — the case an originalIdentifier-based split would miss.
        Assert.AreEqual(ColumnType.Uuid, InferJoinColumnType(Ident("usersid")));
    }
    /// <summary>
    /// Every expression whose value is a Boolean or NULL declares a Bool column. Each projection is
    /// parsed from SQL, so the test uses the node shapes the grammar really builds.
    /// </summary>
    [TestCase("amount > 0")]
    [TestCase("amount = qty")]
    [TestCase("amount <> qty")]
    [TestCase("amount <= 3")]
    [TestCase("amount BETWEEN 1 AND 5")]
    [TestCase("amount > 0 AND qty > 0")]
    [TestCase("amount > 0 OR qty > 0")]
    [TestCase("NOT (amount > 0)")]
    [TestCase("label IS NULL")]
    [TestCase("label IS NOT NULL")]
    [TestCase("(amount > 0) IS TRUE")]
    [TestCase("label LIKE 'a%'")]
    [TestCase("label ILIKE 'a%'")]
    [TestCase("label ~ 'a'")]
    [TestCase("amount IN (1, 2, 3)")]
    [TestCase("amount NOT IN (1, 2, 3)")]
    [TestCase("true")]
    public void BooleanExpressionsDeclareBool(string expression)
    {
        NodeAst select = SQLParserProcessor.Parse($"SELECT {expression} AS v FROM sales");

        Assert.AreEqual(ColumnType.Bool, InferDerivedColumnType(select.leftAst!), expression);
    }

    /// <summary>The Boolean rule does not reach expressions of other types.</summary>
    [TestCase("amount + 1", ColumnType.Integer64)]
    [TestCase("label", ColumnType.String)]
    [TestCase("CASE WHEN amount > 0 THEN 'pos' ELSE 'neg' END", ColumnType.String)]
    public void NonBooleanExpressionsKeepTheirType(string expression, ColumnType expected)
    {
        NodeAst select = SQLParserProcessor.Parse($"SELECT {expression} AS v FROM sales");

        Assert.AreEqual(expected, InferDerivedColumnType(select.leftAst!), expression);
    }
}
