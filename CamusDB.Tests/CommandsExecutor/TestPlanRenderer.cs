
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Unit tests for <see cref="PlanRenderer"/> — verifies exact plan-string output for all acceptance
/// criteria specified for the query planner.
///
/// Scope note: these tests exercise SelectQueryCreator → QueryTicketAdapter → QueryPlanner.GetPlan →
/// PlanRenderer only. That path intentionally skips the QueryBinder's column-existence validation, so
/// queries that reference columns absent from the fixture schema (e.g. "role" in GROUP BY / ORDER BY
/// tests — the robots table has no such column) are accepted here but would be rejected in a fully
/// bound end-to-end flow. Do not treat these as end-to-end coverage of column resolution or schema
/// validation; see TestExecuteSqlSelect for that.
/// </summary>
public sealed class TestPlanRenderer
{
    private static QueryPlannerTestContext? context;
    private readonly QueryPlanner queryPlanner = new(CamusDBOptions.Default);

    [OneTimeSetUp]
    public void OneTimeSetUp() => context = QueryPlannerTestContext.Create();

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (context is not null)
        {
            await context.DisposeAsync().ConfigureAwait(false);
            context = null;
        }
    }

    private static QueryTicket Ticket(string sql, Dictionary<string, ColumnValue>? parameters = null)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);
        Assert.AreEqual(NodeType.Select, ast.nodeType);
        SelectQuery query = new SelectQueryCreator().CreateSelectQuery(ast);

        ExecuteSQLTicket executeTicket = new(
            txnState: context!.Txn,
            database: QueryPlannerTestContext.DatabaseName,
            sql: sql,
            parameters: parameters);

        return QueryTicketAdapter.ToQueryTicket(query, executeTicket);
    }

    private QueryPlan Plan(string sql, Dictionary<string, ColumnValue>? parameters = null) =>
        queryPlanner.GetPlan(context!.Database, context.Table, Ticket(sql, parameters));

    // ── full table scan ────────────────────────────────────────────────────

    [Test]
    public void Render_FullTableScan()
    {
        QueryPlan plan = Plan("SELECT * FROM robots");
        string rendered = PlanRenderer.Render(plan);
        Assert.AreEqual("table-scan(table=robots)", rendered);
    }

    // ── forced-index full scan ─────────────────────────────────────────────

    [Test]
    public void Render_ForcedIndexScan()
    {
        QueryPlan plan = Plan("SELECT id FROM robots@{FORCE_INDEX=year_idx}");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("table-scan(table=robots, forced-index=year_idx)"));
        Assert.That(rendered, Does.Contain("project"));
    }

    // ── equality index lookup ──────────────────────────────────────────────

    [Test]
    public void Render_IndexLookup()
    {
        QueryPlan plan = Plan(
            "SELECT * FROM robots WHERE id = @id",
            new() { { "@id", new ColumnValue(ColumnType.Id, QueryPlannerTestContext.SampleRowId) } });

        string rendered = PlanRenderer.Render(plan);
        Assert.AreEqual($"index-lookup(index={CamusDBConstants.PrimaryKeyInternalName}, key={QueryPlannerTestContext.SampleRowId})", rendered);
    }

    // ── range index scan ───────────────────────────────────────────────────

    [Test]
    public void Render_IndexRangeScan_BoundedRange()
    {
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year >= 2001 AND year < 2005");
        string rendered = PlanRenderer.Render(plan);
        Assert.AreEqual("index-range-scan(index=year_idx, from>=2001, to<2005)", rendered);
    }

    [Test]
    public void Render_IndexRangeScan_EqualityAsSingletonRange()
    {
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year = 2000");
        string rendered = PlanRenderer.Render(plan);
        // Equality on a non-unique index becomes [2000, 2001)
        Assert.That(rendered, Does.StartWith("index-range-scan(index=year_idx,"));
        Assert.That(rendered, Does.Contain("from>=2000"));
        Assert.That(rendered, Does.Contain("to<2001"));
    }

    [Test]
    public void Render_IndexRangeScan_LowerBoundOnly()
    {
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year > 2020");
        string rendered = PlanRenderer.Render(plan);
        Assert.AreEqual("index-range-scan(index=year_idx, from>2020)", rendered);
    }

    // ── scan + filter ──────────────────────────────────────────────────────

    [Test]
    public void Render_ScanPlusFilter()
    {
        // An OR over two columns: no index answers it. (An OR chain of equalities on one column
        // is an IN list and seeks the index.)
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year = 2000 OR name = 'x'");
        string rendered = PlanRenderer.Render(plan);
        StringAssert.StartsWith("filter(", rendered);
        Assert.That(rendered, Does.Contain("table-scan(table=robots)"));
    }

    // ── aggregate ─────────────────────────────────────────────────────────

    [Test]
    public void Render_GlobalAggregate_CountStar()
    {
        QueryPlan plan = Plan("SELECT COUNT(*) FROM robots");
        string rendered = PlanRenderer.Render(plan);
        // plan = project > aggregate > table-scan
        Assert.That(rendered, Does.Contain("aggregate(aggs=[count(*)])"));
        Assert.That(rendered, Does.Contain("table-scan(table=robots)"));
    }

    [Test]
    public void Render_GroupedAggregate()
    {
        QueryPlan plan = Plan("SELECT role, COUNT(*) AS cnt FROM robots GROUP BY role ORDER BY role");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("aggregate(group=[role], aggs=[count(*)])"));
        Assert.That(rendered, Does.Contain("sort(role ASC)"));
    }

    // ── sort ───────────────────────────────────────────────────────────────

    [Test]
    public void Render_SortNode_MultiColumn()
    {
        // year, name ORDER BY: year_idx is used but name requires a separate sort
        QueryPlan plan = Plan("SELECT * FROM robots ORDER BY year, name");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("sort(year ASC, name ASC)"));
    }

    [Test]
    public void Render_SortNodeDesc()
    {
        // Descending ORDER BY cannot be satisfied by an ascending index, so SortNode is emitted.
        QueryPlan plan = Plan("SELECT * FROM robots ORDER BY year DESC");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("sort(year DESC)"));
    }

    [Test]
    public void Render_SortNode_ExpressionKeysShowTheExpression()
    {
        // An expression key prints the expression, not its node type name (ExprAdd) or a short
        // call label (lower(…)). A column key beside it still prints its column name.
        QueryPlan plan = Plan("SELECT * FROM robots ORDER BY year + 1 DESC, -year, lower(name), name");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("sort(year + 1 DESC, -year ASC, lower(name) ASC, name ASC)"));
        Assert.That(rendered, Does.Not.Contain("ExprAdd"));
        Assert.That(rendered, Does.Not.Contain("ExprNegate"));
    }

    // ── limit ─────────────────────────────────────────────────────────────

    [Test]
    public void Render_LimitOnly()
    {
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year = 2000 OR year = 2001 ORDER BY name LIMIT 10");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("limit(10)"));
    }

    [Test]
    public void Render_LimitWithOffset()
    {
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year = 2000 OR year = 2001 ORDER BY name LIMIT 10 OFFSET 5");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("limit(10 offset 5)"));
    }

    // ── distinct ──────────────────────────────────────────────────────────

    [Test]
    public void Render_Distinct()
    {
        QueryPlan plan = Plan("SELECT DISTINCT enabled FROM robots ORDER BY enabled LIMIT 2");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("distinct"));
    }

    // ── having-filter ─────────────────────────────────────────────────────

    [Test]
    public void Render_HavingFilter()
    {
        QueryPlan plan = Plan(
            "SELECT role, COUNT(*) AS cnt FROM robots GROUP BY role HAVING cnt > 0 ORDER BY role");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("having-filter("));
    }

    // ── project ───────────────────────────────────────────────────────────

    [Test]
    public void Render_ProjectNode()
    {
        QueryPlan plan = Plan("SELECT id, name FROM robots WHERE year = 2000");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Contain("project"));
        Assert.That(rendered, Does.Contain("index-range-scan(index=year_idx,"));
    }

    // ── sort elision (no SortNode emitted) ────────────────────────────────

    [Test]
    public void Render_SortElision_NoSortNodeInString()
    {
        // ORDER BY year on year_idx should elide the sort
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year >= 2020 ORDER BY year LIMIT 5");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Not.Contain("sort("));
        Assert.That(rendered, Does.Contain("index-range-scan(index=year_idx,"));
        Assert.That(rendered, Does.Contain("limit(5)"));
    }

    // ── includeRequiredColumns flag ────────────────────────────────────────

    [Test]
    public void Render_IncludeRequiredColumns()
    {
        QueryPlan plan = Plan("SELECT id FROM robots");
        string rendered = PlanRenderer.Render(plan, includeRequiredColumns: true);
        Assert.That(rendered, Does.Contain("cols=[id]"));
    }

    [Test]
    public void Render_ExcludeRequiredColumnsByDefault()
    {
        QueryPlan plan = Plan("SELECT id FROM robots");
        string rendered = PlanRenderer.Render(plan);
        Assert.That(rendered, Does.Not.Contain("cols="));
    }

    // ── determinism ───────────────────────────────────────────────────────

    [Test]
    public void Render_IsDeterministic()
    {
        QueryPlan plan = Plan("SELECT * FROM robots WHERE year >= 2001 AND year < 2005");
        string first = PlanRenderer.Render(plan);
        string second = PlanRenderer.Render(plan);
        Assert.AreEqual(first, second);
    }

    // ── no execution-behavior change: existing planner tests ──────────────

    [Test]
    public void Render_DoesNotAlterPlanSteps()
    {
        QueryPlan plan = Plan("SELECT COUNT(*) FROM robots");
        _ = PlanRenderer.Render(plan);
        // Steps must still be intact
        Assert.IsTrue(plan.Steps.Count > 0);
        Assert.IsNotNull(plan.Root);
    }

    // ── join plans (hand-constructed) ─────────────────────────────────────

    /// <summary>
    /// Verifies NestedLoopJoinNode rendering: join node appears first (parent), left scan below it,
    /// and the right alias is embedded in the join detail. The child wiring is:
    ///   NestedLoopJoinNode.Input  = left PhysicalPlanNode
    ///   NestedLoopJoinNode.RightSource = alias/table for the right side (scanned inline at runtime)
    /// </summary>
    [Test]
    public void Render_NestedLoopJoin_ParentBeforeChild()
    {
        // Build two minimal table sources reusing the robots descriptor with different aliases.
        TableDescriptor leftTable = context!.Table;
        TableDescriptor rightTable = context.Table;   // same schema, aliased differently

        BoundTableSource leftSource = new(
            new TableSource("robots", "r"),
            leftTable,
            "r");

        BoundTableSource rightTableSource = new(
            new TableSource("posts", "p"),
            rightTable,
            "p");

        BoundJoinRightSource rightSource = BoundJoinRightSource.FromTable(rightTableSource);

        // ON p.user_id = r.id
        NodeAst onPredicate = new(
            NodeType.ExprEquals,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "p.user_id"),
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "r.id"),
            null, null, null, null, null, null);

        PhysicalPlanNode leftScan = new TableScanNode(TableScanSource.PrimaryRows)
        {
            BoundSource = leftSource,
        };

        NestedLoopJoinNode joinNode = new(leftScan, rightSource, onPredicate);

        QueryPlan plan = BuildJoinPlan(joinNode, leftTable);
        string rendered = PlanRenderer.Render(plan);

        // Parent (join) line must come BEFORE child (scan) line.
        int joinPos = rendered.IndexOf("nested-loop-join(", StringComparison.Ordinal);
        int scanPos = rendered.IndexOf("table-scan(", StringComparison.Ordinal);
        Assert.Greater(joinPos, -1, "Expected nested-loop-join in output");
        Assert.Greater(scanPos, -1, "Expected table-scan in output");
        Assert.Less(joinPos, scanPos, "Join node must appear before its left child");

        // Join detail includes the ON predicate and right alias.
        Assert.That(rendered, Does.Contain("on=p.user_id = r.id"));
        Assert.That(rendered, Does.Contain("right=p"));

        // Left child is the left table scan.
        Assert.That(rendered, Does.Contain("table-scan(table=robots)"));
    }

    [Test]
    public void Render_NestedLoopJoin_ExactString()
    {
        BoundTableSource rightTableSource = new(
            new TableSource("posts", "p"),
            context!.Table,
            "p");

        BoundJoinRightSource rightSource = BoundJoinRightSource.FromTable(rightTableSource);

        NodeAst onPredicate = new(
            NodeType.ExprEquals,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "p.user_id"),
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "r.id"),
            null, null, null, null, null, null);

        BoundTableSource leftSource = new(
            new TableSource("robots", "r"),
            context.Table,
            "r");

        PhysicalPlanNode leftScan = new TableScanNode(TableScanSource.PrimaryRows)
        {
            BoundSource = leftSource,
        };

        NestedLoopJoinNode joinNode = new(leftScan, rightSource, onPredicate);
        QueryPlan plan = BuildJoinPlan(joinNode, context.Table);

        string rendered = PlanRenderer.Render(plan);
        string expected =
            "nested-loop-join(on=p.user_id = r.id, right=p)\n" +
            "  table-scan(table=robots)";

        Assert.AreEqual(expected, rendered);
    }

    /// <summary>
    /// Verifies IndexNestedLoopJoinNode rendering: the index name, left lookup column,
    /// and right index column all appear in the detail. The child wiring is:
    ///   IndexNestedLoopJoinNode.Input = left PhysicalPlanNode
    ///   Index / LeftLookupColumn / RightIndexColumn describe the index probe on the right side.
    /// </summary>
    [Test]
    public void Render_IndexNestedLoopJoin_ExactString()
    {
        TableIndexSchema probeIndex = new("user_id_idx", ["user_id"], IndexType.Multi);

        BoundTableSource rightTableSource = new(
            new TableSource("posts", "p"),
            context!.Table,
            "p");

        NodeAst onPredicate = new(
            NodeType.ExprEquals,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "p.user_id"),
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "r.id"),
            null, null, null, null, null, null);

        BoundTableSource leftSource = new(
            new TableSource("robots", "r"),
            context.Table,
            "r");

        PhysicalPlanNode leftScan = new TableScanNode(TableScanSource.PrimaryRows)
        {
            BoundSource = leftSource,
        };

        IndexNestedLoopJoinNode joinNode = new(
            leftScan,
            rightTableSource,
            onPredicate,
            probeIndex,
            leftLookupColumn: "r.id",
            rightIndexColumn: "p.user_id");

        QueryPlan plan = BuildJoinPlan(joinNode, context.Table);

        string rendered = PlanRenderer.Render(plan);
        string expected =
            "index-nested-loop-join(on=p.user_id = r.id, index=user_id_idx, left=r.id, right=p.user_id)\n" +
            "  table-scan(table=robots)";

        Assert.AreEqual(expected, rendered);
    }

    [Test]
    public void Render_IndexNestedLoopJoin_ParentBeforeChild()
    {
        TableIndexSchema probeIndex = new("year_idx", ["year"], IndexType.Multi);

        BoundTableSource rightTableSource = new(
            new TableSource("posts", "p"),
            context!.Table,
            "p");

        NodeAst onPredicate = new(
            NodeType.ExprEquals,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "p.year"),
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "r.year"),
            null, null, null, null, null, null);

        BoundTableSource leftSource = new(
            new TableSource("robots", "r"),
            context.Table,
            "r");

        PhysicalPlanNode leftScan = new TableScanNode(TableScanSource.PrimaryRows)
        {
            BoundSource = leftSource,
        };

        IndexNestedLoopJoinNode joinNode = new(
            leftScan,
            rightTableSource,
            onPredicate,
            probeIndex,
            leftLookupColumn: "r.year",
            rightIndexColumn: "p.year");

        QueryPlan plan = BuildJoinPlan(joinNode, context.Table);
        string rendered = PlanRenderer.Render(plan);

        int joinPos = rendered.IndexOf("index-nested-loop-join(", StringComparison.Ordinal);
        int scanPos = rendered.IndexOf("table-scan(", StringComparison.Ordinal);
        Assert.Greater(joinPos, -1, "Expected index-nested-loop-join in output");
        Assert.Greater(scanPos, -1, "Expected table-scan in output");
        Assert.Less(joinPos, scanPos, "Join node must appear before its left child");
    }

    [Test]
    public void Render_NestedLoopJoin_WithRightExecutionFilter()
    {
        BoundTableSource rightTableSource = new(
            new TableSource("posts", "p"),
            context!.Table,
            "p");

        BoundJoinRightSource rightSource = BoundJoinRightSource.FromTable(rightTableSource);

        NodeAst onPredicate = new(
            NodeType.ExprEquals,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "p.user_id"),
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "r.id"),
            null, null, null, null, null, null);

        // pushed-down right-side predicate: p.published = true
        NodeAst rightFilter = new(
            NodeType.ExprEquals,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "p.published"),
            new NodeAst(NodeType.Bool, null, null, null, null, null, null, null, "true"),
            null, null, null, null, null, null);

        BoundTableSource leftSource = new(
            new TableSource("robots", "r"),
            context.Table,
            "r");

        PhysicalPlanNode leftScan = new TableScanNode(TableScanSource.PrimaryRows)
        {
            BoundSource = leftSource,
        };

        NestedLoopJoinNode joinNode = new(leftScan, rightSource, onPredicate)
        {
            RightExecutionFilter = rightFilter,
        };

        QueryPlan plan = BuildJoinPlan(joinNode, context.Table);
        string rendered = PlanRenderer.Render(plan);

        string expected =
            "nested-loop-join(on=p.user_id = r.id, right=p, right-filter=p.published = true)\n" +
            "  table-scan(table=robots)";

        Assert.AreEqual(expected, rendered);
    }

    // ── hash join build side ──────────────────────────────────────────────

    private static BoundTableSource Source(string table, string alias) =>
        new(new TableSource(table, alias), context!.Table, alias);

    private static NodeAst Equality(string left, string right) => new(
        NodeType.ExprEquals,
        new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, left),
        new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, right),
        null, null, null, null, null, null);

    /// <summary>The hash-join line of a plan whose root joins <paramref name="left"/> with reviews <c>r</c>.</summary>
    private string HashJoinLine(PhysicalPlanNode left, HashJoinBuildSide buildSide, bool rightFilter = true)
    {
        HashJoinNode join = new(left, BoundJoinRightSource.FromTable(Source("reviews", "r")), Equality("p.id", "r.product_id"), ["p.id"], ["product_id"])
        {
            BuildSide = buildSide,
            BuildExecutionFilter = rightFilter ? Equality("r.stars", "r.top") : null,
        };

        string rendered = PlanRenderer.Render(BuildJoinPlan(join, context!.Table));
        return rendered.Split('\n')[0];
    }

    private static TableScanNode Scan(string table, string alias) =>
        new(TableScanSource.PrimaryRows) { BoundSource = Source(table, alias) };

    /// <summary>
    /// A left build names its left input, whatever scan reads the one table of that input. The alias
    /// of the right table <c>r</c> is the probe and must not print as the build.
    /// </summary>
    [Test]
    public void Render_HashJoinLeftBuild_OverASingleTable_NamesItsAlias()
    {
        TableIndexSchema index = new("products_brand_idx", ["brand_id"], IndexType.Multi);
        CompositeColumnValue bound = new([new ColumnValue(ColumnType.Integer64, 7)]);

        PhysicalPlanNode range = new IndexRangeScanNode(index, bound, true, bound, true) { BoundSource = Source("products", "p") };
        PhysicalPlanNode inList = new IndexInListScanNode(index, "brand_id", [new ColumnValue(ColumnType.Integer64, 7)]) { BoundSource = Source("products", "p") };
        PhysicalPlanNode forced = new TableScanNode(TableScanSource.ForcedIndex, index) { BoundSource = Source("products", "p") };
        PhysicalPlanNode sorted = new SortNode(Scan("products", "p"));
        PhysicalPlanNode filtered = new FilterNode(Equality("p.id", "p.brand_id"), range);

        const string expected = "hash-join(on=p.id=product_id, build=p, probe-filter=r.stars = r.top)";

        Assert.AreEqual(expected, HashJoinLine(Scan("products", "p"), HashJoinBuildSide.Left), "table scan");
        Assert.AreEqual(expected, HashJoinLine(range, HashJoinBuildSide.Left), "index range scan");
        Assert.AreEqual(expected, HashJoinLine(inList, HashJoinBuildSide.Left), "IN-list scan");
        Assert.AreEqual(expected, HashJoinLine(forced, HashJoinBuildSide.Left), "forced index scan");
        Assert.AreEqual(expected, HashJoinLine(sorted, HashJoinBuildSide.Left), "sort over a scan");
        Assert.AreEqual(expected, HashJoinLine(filtered, HashJoinBuildSide.Left), "filter over an index range scan");
    }

    /// <summary>
    /// A left build over a join subtree names the tables of the subtree in join order, for each join
    /// operator the subtree can hold.
    /// </summary>
    [Test]
    public void Render_HashJoinLeftBuild_OverAJoinSubtree_NamesItsTablesInJoinOrder()
    {
        TableIndexSchema index = new("products_brand_idx", ["brand_id"], IndexType.Multi);
        NodeAst on = Equality("b.id", "p.brand_id");
        BoundJoinRightSource products = BoundJoinRightSource.FromTable(Source("products", "p"));

        PhysicalPlanNode indexLoop = new IndexNestedLoopJoinNode(Scan("brands", "b"), Source("products", "p"), on, index, "b.id", "brand_id");
        PhysicalPlanNode nestedLoop = new NestedLoopJoinNode(Scan("brands", "b"), products, on);
        PhysicalPlanNode hash = new HashJoinNode(Scan("brands", "b"), products, on, ["b.id"], ["brand_id"]);
        PhysicalPlanNode merge = new MergeJoinNode(Scan("brands", "b"), products, on, ["b.id"], ["brand_id"]);

        const string expected = "hash-join(on=p.id=product_id, build=(b, p), probe-filter=r.stars = r.top)";

        Assert.AreEqual(expected, HashJoinLine(indexLoop, HashJoinBuildSide.Left), "index nested-loop join");
        Assert.AreEqual(expected, HashJoinLine(nestedLoop, HashJoinBuildSide.Left), "nested-loop join");
        Assert.AreEqual(expected, HashJoinLine(hash, HashJoinBuildSide.Left), "hash join");
        Assert.AreEqual(expected, HashJoinLine(merge, HashJoinBuildSide.Left), "merge join");

        // Three tables: a join over the join above, with a sort between the two.
        PhysicalPlanNode three = new NestedLoopJoinNode(
            new SortNode(indexLoop), BoundJoinRightSource.FromTable(Source("categories", "c")), Equality("p.category_id", "c.id"));

        Assert.AreEqual(
            "hash-join(on=p.id=product_id, build=(b, p, c), probe-filter=r.stars = r.top)",
            HashJoinLine(three, HashJoinBuildSide.Left));
    }

    /// <summary>A right build names the right table, whatever the left input is.</summary>
    [Test]
    public void Render_HashJoinRightBuild_NamesTheRightTable()
    {
        TableIndexSchema index = new("products_brand_idx", ["brand_id"], IndexType.Multi);
        PhysicalPlanNode subtree = new IndexNestedLoopJoinNode(
            Scan("brands", "b"), Source("products", "p"), Equality("b.id", "p.brand_id"), index, "b.id", "brand_id");

        Assert.AreEqual(
            "hash-join(on=p.id=product_id, build=r, build-filter=r.stars = r.top)",
            HashJoinLine(subtree, HashJoinBuildSide.Right));
        Assert.AreEqual(
            "hash-join(on=p.id=product_id, build=r)",
            HashJoinLine(Scan("products", "p"), HashJoinBuildSide.Right, rightFilter: false));
    }

    /// <summary>
    /// A left input that names no table prints <c>build=left</c>. The alias of the right table is the
    /// probe, so it is never the fallback.
    /// </summary>
    [Test]
    public void Render_HashJoinLeftBuild_OverAnInputWithNoTable_PrintsLeft()
    {
        PhysicalPlanNode unbound = new TableScanNode(TableScanSource.PrimaryRows);

        Assert.AreEqual(
            "hash-join(on=p.id=product_id, build=left, probe-filter=r.stars = r.top)",
            HashJoinLine(unbound, HashJoinBuildSide.Left));
    }

    // ── expression grouping ───────────────────────────────────────────────

    // The rendered text must read as the expression the tree holds. The tree has no parentheses
    // (grouping is its shape), so an operand that binds more loosely than its operator is wrapped;
    // one that binds at least as tightly stays bare, so a plain conjunct chain is unchanged.
    [TestCase("a = 1 AND (b = 2 OR c = 3)", "a = 1 AND (b = 2 OR c = 3)")]
    [TestCase("(a = 1 OR b = 2) AND c = 3", "(a = 1 OR b = 2) AND c = 3")]
    [TestCase("a = 1 OR b = 2 AND c = 3", "a = 1 OR b = 2 AND c = 3")]
    [TestCase("a = 1 AND b = 2 AND c = 3", "a = 1 AND b = 2 AND c = 3")]
    [TestCase("NOT (a = 1 AND b = 2)", "NOT (a = 1 AND b = 2)")]
    [TestCase("NOT a LIKE 'x%'", "NOT a LIKE 'x%'")]
    [TestCase("NOT a LIKE 'x%' AND (a LIKE 'y%' OR a LIKE 'z%')", "NOT a LIKE 'x%' AND (a LIKE 'y%' OR a LIKE 'z%')")]
    [TestCase("(a + b) * c > 1", "(a + b) * c > 1")]
    [TestCase("a + b * c > 1", "a + b * c > 1")]
    [TestCase("a - (b - c) > 1", "a - (b - c) > 1")]
    [TestCase("a - b - c > 1", "a - b - c > 1")]
    [TestCase("(a + b) IS NULL", "(a + b) IS NULL")]
    [TestCase("a BETWEEN 1 AND 2", "a BETWEEN 1 AND 2")]
    [TestCase("a IS DISTINCT FROM b", "a IS DISTINCT FROM b")]
    [TestCase("a IS NOT DISTINCT FROM b", "NOT a IS DISTINCT FROM b")]
    [TestCase("a + 1 IS DISTINCT FROM b", "a + 1 IS DISTINCT FROM b")]
    [TestCase("(a = 1) IS DISTINCT FROM (b = 2)", "a = 1 IS DISTINCT FROM (b = 2)")]
    [TestCase("a IS DISTINCT FROM b AND (c = 1 OR d = 2)", "a IS DISTINCT FROM b AND (c = 1 OR d = 2)")]
    public void RenderExpr_ParenthesizesLooserOperands(string condition, string expected)
    {
        string rendered = PlanRenderer.RenderExpr(SQLParserProcessor.ParseCondition(condition));
        Assert.AreEqual(expected, rendered);

        // The rendered text parses back to a tree that renders the same: the grouping survived.
        string again = PlanRenderer.RenderExpr(SQLParserProcessor.ParseCondition(rendered));
        Assert.AreEqual(rendered, again);
    }

    // ── helper ────────────────────────────────────────────────────────────

    private QueryPlan BuildJoinPlan(PhysicalPlanNode root, TableDescriptor table)
    {
        // Build a minimal ticket (no WHERE / GROUP BY / ORDER BY) so the renderer
        // context is valid without needing a full SQL parse.
        QueryTicket ticket = new(
            txnState: context!.Txn,
            databaseName: QueryPlannerTestContext.DatabaseName,
            tableName: table.Name,
            index: null,
            projection: null,
            filters: null,
            where: null,
            orderBy: null,
            limit: null,
            offset: null,
            parameters: null);

        QueryPlan plan = new(context.Database, table, ticket)
        {
            Root = root,
        };

        return plan;
    }
}
