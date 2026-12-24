/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The index an index nested-loop join probes and the key columns it binds, from the join predicate, the
/// pushed right filter and the indexes of the right table, with no statistics. The right table is
/// <c>r (a, b, c, d, s)</c>; <c>a</c> and <c>b</c> are NOT NULL, <c>s</c> is a string and the others are
/// integers. Each expected probe reads <c>index: column=value, …</c>.
/// </summary>
[TestFixture]
internal sealed class TestJoinIndexProbeSelector
{
    private static TableIndexSchema Multi(string name, params string[] columns) => new(name, columns, IndexType.Multi);

    private static TableIndexSchema Unique(string name, params string[] columns) => new(name, columns, IndexType.Unique);

    private static BoundTableSource Source(string alias, string? forced, params TableIndexSchema[] indexes)
    {
        TableSchema schema = new()
        {
            Id = alias,
            Name = alias,
            Version = 0,
            Columns =
            [
                new TableColumnSchema("1", "a", ColumnType.Integer64, notNull: true, null),
                new TableColumnSchema("2", "b", ColumnType.Integer64, notNull: true, null),
                new TableColumnSchema("3", "c", ColumnType.Integer64, notNull: false, null),
                new TableColumnSchema("4", "d", ColumnType.Integer64, notNull: false, null),
                new TableColumnSchema("5", "s", ColumnType.String, notNull: false, null),
            ],
        };

        TableDescriptor table = new(schema.Id, schema.Name, schema, store: null!);
        foreach (TableIndexSchema index in indexes)
            table.Indexes[index.Name] = index;

        return new BoundTableSource(new TableSource(alias, alias, forced), table, alias);
    }

    /// <summary>The probe selected for <c>l JOIN r ON on</c> with <paramref name="filter"/> pushed to r, or null.</summary>
    private static string? Probe(string on, string? filter, string? forced, params TableIndexSchema[] indexes)
    {
        List<BoundTableSource> sources = [Source("l", null), Source("r", forced, indexes)];
        SelectQuery query = new SelectQueryCreator().CreateSelectQuery(SQLParserProcessor.Parse($"SELECT l.a FROM l JOIN r ON {on}"));
        BoundSelectQuery bound = new(query, sources, new QueryRowNameResolver(sources));
        NodeAst? rightFilter = filter is null
            ? null
            : new SelectQueryCreator().CreateSelectQuery(SQLParserProcessor.Parse($"SELECT r.a FROM r WHERE {filter}")).Where?.Expression;
        Dictionary<string, ColumnValue> parameters = new()
        {
            ["@p"] = new ColumnValue(ColumnType.Integer64, 42),
            ["@n"] = ColumnValue.Null,
        };

        if (!JoinEquiJoinAnalyzer.TryMatch(sources[1], ((JoinSource)query.Source).OnPredicate, bound, rightFilter, parameters, null, null, out JoinEquiJoinIndexMatch match))
            return null;

        return $"{match.Index.Name}: " + string.Join(", ", match.KeyParts.Select(p =>
            $"{p.RightColumn}={p.LeftLookupColumn ?? (p.Constant!.Type == ColumnType.String ? $"'{p.Constant.StrValue}'" : p.Constant.LongValue.ToString())}"))
            + (match.UseUniqueLookup ? " (point)" : "");
    }

    [Test]
    public void LeadingColumns_AreBoundAsFarAsTheyGo()
    {
        TableIndexSchema index = Multi("i", "a", "b", "c");

        Assert.That(Probe("r.a = l.a", null, null, index), Is.EqualTo("i: a=l.a"));
        Assert.That(Probe("l.b = r.b AND r.a = l.a", null, null, index), Is.EqualTo("i: a=l.a, b=l.b"), "the key order decides, not the ON order");
        Assert.That(Probe("r.a = l.a AND r.b = l.b AND r.c = l.d", null, null, index), Is.EqualTo("i: a=l.a, b=l.b, c=l.d"));
        Assert.That(Probe("r.a = l.a AND r.c = l.c", null, null, index), Is.EqualTo("i: a=l.a"), "a gap in the key ends the probe");
        Assert.That(Probe("r.b = l.b AND r.c = l.c", null, null, index), Is.Null, "the first key column is not bound");
        Assert.That(Probe("r.a > l.a", null, null, index), Is.Null);
    }

    [Test]
    public void Constants_BindAKeyColumn_FromTheFilterAndFromTheOn()
    {
        TableIndexSchema index = Multi("i", "a", "b", "c");

        Assert.That(Probe("r.b = l.b", "r.a = 7", null, index), Is.EqualTo("i: a=7, b=l.b"));
        Assert.That(Probe("r.b = l.b AND r.a = 7", null, null, index), Is.EqualTo("i: a=7, b=l.b"));
        Assert.That(Probe("r.b = l.b", "7 = r.a", null, index), Is.EqualTo("i: a=7, b=l.b"));
        Assert.That(Probe("r.b = l.b", "r.a = @p AND r.c = 3", null, index), Is.EqualTo("i: a=42, b=l.b, c=3"));
        Assert.That(Probe("r.a = l.a", "r.a = 7", null, index), Is.EqualTo("i: a=l.a"), "the join equality wins");
        Assert.That(Probe("r.c = l.c", "r.s = 'x'", null, Multi("i", "s", "c")), Is.EqualTo("i: s='x', c=l.c"));
    }

    [Test]
    public void Constants_ThatCannotAddressAKey_AreLeftOut()
    {
        TableIndexSchema index = Multi("i", "a", "b");

        Assert.That(Probe("r.b = l.b", "r.a = @n", null, index), Is.Null, "a NULL parameter");
        Assert.That(Probe("r.b = l.b", "r.a = 7 OR r.b = 1", null, index), Is.Null, "a disjunction fixes no column");
        Assert.That(Probe("r.b = l.b", "r.a >= 7", null, index), Is.Null);
        Assert.That(Probe("r.b = l.b", "r.a = 7.5", null, index), Is.Null, "no integer key equals 7.5");
        Assert.That(Probe("r.a = 7 AND r.b = 2 AND r.d = l.d", null, null, index), Is.Null, "constants only: each probe would read the same rows");
    }

    [Test]
    public void KeyTypes_MustAgree_ForEachBoundColumn()
    {
        Assert.That(Probe("r.a = l.a AND r.s = l.b", null, null, Multi("i", "a", "s")), Is.EqualTo("i: a=l.a"));
        Assert.That(Probe("r.s = l.b", null, null, Multi("i", "s", "a")), Is.Null);
    }

    [Test]
    public void UniquePrefix_RequiresNotNullOnTheLaterColumns()
    {
        Assert.That(Probe("r.a = l.a", null, null, Unique("u", "a", "b")), Is.EqualTo("u: a=l.a"));
        Assert.That(Probe("r.a = l.a", null, null, Unique("u", "a", "c")), Is.Null, "the index has no entry for a row with a NULL in c");
        Assert.That(Probe("r.a = l.a AND r.c = l.c", null, null, Unique("u", "a", "c")), Is.EqualTo("u: a=l.a, c=l.c (point)"), "no NULL matches a full key");
        Assert.That(Probe("r.c = l.c", null, null, Unique("u", "c", "a")), Is.EqualTo("u: c=l.c"), "a NULL in the bound column matches nothing");
        Assert.That(Probe("r.a = l.a", null, "u", Unique("u", "a", "c")), Is.Null, "a hint does not change which rows the index holds");
    }

    [Test]
    public void IndexesThatMissRows_AreNotProbed()
    {
        TableIndexSchema building = new("w", ["a", "b"], IndexType.Multi, SchemaElementState.WriteOnly);
        TableIndexSchema expression = new("e", ["a", "b"], IndexType.Multi, expressions: [null, null]);

        Assert.That(Probe("r.a = l.a", null, null, building), Is.Null);
        Assert.That(Probe("r.a = l.a", null, "w", building), Is.Null);
        Assert.That(expression.HasExpressions, Is.True);
        Assert.That(Probe("r.a = l.a", null, null, expression), Is.Null);
        Assert.That(Probe("r.a = l.a", null, null, building, Multi("i", "a")), Is.EqualTo("i: a=l.a"));
    }

    [Test]
    public void Preference_PointLookup_ThenBoundColumns_ThenUnique_ThenNarrowest_ThenOnOrder()
    {
        const string on = "r.c = l.c AND r.a = l.a AND r.b = l.b";

        Assert.That(Probe(on, null, null, Multi("i", "a", "b", "c"), Unique("u", "a")), Is.EqualTo("u: a=l.a (point)"), "one row at most");
        Assert.That(Probe(on, null, null, Unique("u2", "a", "b"), Unique("u1", "b")), Is.EqualTo("u1: b=l.b (point)"), "the narrower full key");
        Assert.That(Probe(on, null, null, Multi("i1", "c"), Multi("i2", "a", "b")), Is.EqualTo("i2: a=l.a, b=l.b"), "more bound columns");
        Assert.That(Probe("r.a = l.a", null, null, Multi("i", "a"), Unique("u", "a", "b")), Is.EqualTo("u: a=l.a"), "a unique index at the same number of bound columns");
        Assert.That(Probe("r.a = l.a", null, null, Multi("wide", "a", "c", "d"), Multi("narrow", "a", "d")), Is.EqualTo("narrow: a=l.a"));
        Assert.That(Probe("r.b = l.b AND r.a = l.a", null, null, Multi("ia", "a"), Multi("ib", "b")), Is.EqualTo("ib: b=l.b"), "the first equality of the ON");
    }

    [Test]
    public void Hint_SelectsItsIndex_WhenTheJoinCanProbeIt()
    {
        TableIndexSchema[] indexes = [Unique("u", "a"), Multi("i", "b", "c"), Multi("j", "c")];
        const string on = "r.a = l.a AND r.b = l.b";

        Assert.That(Probe(on, null, "i", indexes), Is.EqualTo("i: b=l.b"));
        Assert.That(Probe(on, null, "j", indexes), Is.EqualTo("u: a=l.a (point)"), "c is not bound, so the hint has no effect here");
        Assert.That(Probe(on, null, "missing", indexes), Is.EqualTo("u: a=l.a (point)"));
    }

    /// <summary>
    /// A probe that leaves out a join equality pays for the pairs it rejects. Without the equality both
    /// joins form the same pairs, so the price does not count them.
    /// </summary>
    [Test]
    public void StepCost_CountsTheRejectedPairs_OfAnEqualityOutsideTheProbeKey()
    {
        IndexLookupProfile covered = new(PointLookup: false, MatchesPerProbe: 1_000, LeftKeyDistinct: 3, LeftTableRows: 1_500);
        IndexLookupProfile residual = covered with { ResidualEquality = true };

        Assert.That(CostEstimator.IndexLookupJoinStepCost(1_500, residual) - CostEstimator.IndexLookupJoinStepCost(1_500, covered),
            Is.EqualTo(1_500 * 999 * CostEstimator.NestedLoopPairWeight).Within(1e-6));
        Assert.That(CostEstimator.PrefersHashOverIndexLookup(1_500, 3_000, 3_000, covered), Is.False);
        Assert.That(CostEstimator.PrefersHashOverIndexLookup(1_500, 3_000, 3_000, residual), Is.True);

        IndexLookupProfile oneMatch = residual with { MatchesPerProbe = 1 };
        Assert.That(CostEstimator.IndexLookupJoinStepCost(1_500, oneMatch),
            Is.EqualTo(CostEstimator.IndexLookupJoinStepCost(1_500, oneMatch with { ResidualEquality = false })), "one row for each probe is at most one pair");
    }
}
