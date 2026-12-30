/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Cache;
using CamusDB.SqlFuzz.Tests.Generator;
using CamusDB.SqlFuzz.Tests.Printing;
using CamusDB.SqlFuzz.Tests.Runner;
using CamusDB.SqlFuzz.Tests.Shrinking;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.SqlFuzz.Tests.Oracles;

/// <summary>
/// Puts a <c>{cache=…}</c> hint on one table of a SELECT. The hint applies to the whole statement at any place, so
/// each place must give the same rows. The places are the tables of the FROM, of each branch of a set operation, and
/// of the subqueries in the select list, the WHERE and the HAVING. A table with an index hint takes no cache hint.
/// </summary>
internal sealed class CacheHintPlacer
{
    private readonly string hint;

    private readonly int position;

    private int seen;

    private CacheHintPlacer(string hint, int position)
    {
        this.hint = hint;
        this.position = position;
    }

    /// <summary>The count of tables of <paramref name="select"/> that can take the hint.</summary>
    public static int CountPlaces(SelectStmt select)
    {
        CacheHintPlacer counter = new("", position: -1);
        counter.Select(select);
        return counter.seen;
    }

    /// <summary><paramref name="select"/> with <paramref name="hint"/> on the table at <paramref name="position"/>.</summary>
    public static SelectStmt Place(SelectStmt select, string hint, int position) => new CacheHintPlacer(hint, position).Select(select);

    private SelectStmt Select(SelectStmt select) => select with
    {
        From = From(select.From),
        Items = select.Items.Select(i => i with { Expr = Subqueries(i.Expr) }).ToList(),
        Where = select.Where is null ? null : Subqueries(select.Where),
        Having = select.Having is null ? null : Subqueries(select.Having),
        SetOp = select.SetOp is null ? null : select.SetOp with { Right = Select(select.SetOp.Right) },
    };

    private FromItem From(FromItem from) => from switch
    {
        TableRef { IndexHint: null } table => seen++ == position ? table with { CacheHint = hint } : table,
        JoinFrom join => join with { Left = From(join.Left), Right = (TableRef)From(join.Right) },
        _ => from,
    };

    private Expr Subqueries(Expr expression) => ExprWalker.Rewrite(expression, node => node switch
    {
        ExistsExpr exists => exists with { Subquery = Select(exists.Subquery) },
        InSubqueryExpr test => test with { Subquery = Select(test.Subquery) },
        _ => null,
    });
}

/// <summary>A query of a <see cref="ResultCacheCheck"/> and the place of its cache hint (see <see cref="CacheHintPlacer"/>).</summary>
internal sealed record CachedQuery(SelectStmt Query, int HintPlace);

/// <summary>
/// The rows of a hinted SELECT are the rows of the same SELECT with no hint. The check sends each query without the
/// hint, then two times with it, then runs a write, and repeats this for each write. All queries use one cache name,
/// so two statements that share a cache key are found too. The second hinted read must be a hit, because nothing else
/// runs (<see cref="CachedReadRule.LacksHit"/> has the one exception).
///
/// <para>The writes go through the engine that has the cache, or, with <see cref="OtherEngine"/>, through the engine
/// under test, which stands for another node: it cannot evict an entry. The hint is then strict, because only a
/// strict entry shows such a write at once.</para>
/// </summary>
internal sealed class ResultCacheCheck(IReadOnlyList<CachedQuery> queries, IReadOnlyList<Statement> writes, bool strict, bool otherEngine) : OracleCheck
{
    /// <summary>The engine with the cache. The limits are high, so a wide or a large result is stored too.</summary>
    public static ArmSpec CacheArm { get; } = new("result-cache",
        o => o with
        {
            QueryResultCacheEnabled = true,
            QueryResultCacheDefaultTtlMs = 3_600_000,
            QueryResultCacheMaxBytes = 1L << 30,
            QueryResultCacheMaxEntryBytes = 1L << 26,
            QueryResultCacheMaxEntryRows = 1_000_000,
            QueryResultCacheMaxDeps = 100_000,
            QueryResultCacheMaxPointDeps = 100_000,
        },
        "QueryResultCacheEnabled = true, QueryResultCacheDefaultTtlMs = 3_600_000, QueryResultCacheMaxBytes = 1L << 30, "
        + "QueryResultCacheMaxEntryBytes = 1L << 26, QueryResultCacheMaxEntryRows = 1_000_000, "
        + "QueryResultCacheMaxDeps = 100_000, QueryResultCacheMaxPointDeps = 100_000");

    public IReadOnlyList<CachedQuery> Queries => queries;

    public IReadOnlyList<Statement> Writes => writes;

    public bool OtherEngine => otherEngine;

    /// <summary>The status of each hinted read of the last run.</summary>
    public List<QueryCacheStatus> Statuses { get; } = [];

    public override ArmSpec Arm => CacheArm;

    public override OracleKind Oracle => OracleKind.ResultCache;

    public override string Variant => "cache:" + (otherEngine ? "other-engine:strict" : strict ? "strict" : "plain");

    private SelectStmt Hinted(CachedQuery query) => CacheHintPlacer.Place(query.Query, strict ? "c, strict" : "c", query.HintPlace);

    public override async Task<CheckResult> RunAsync(CheckContext context)
    {
        Statuses.Clear();

        if (queries.Any(q => q.HintPlace >= CacheHintPlacer.CountPlaces(q.Query)))
            return CheckResult.Skip("no table of a query takes the cache hint");

        IStatementExecutor cached = await context.ArmAsync(CacheArm).ConfigureAwait(false);

        for (int step = 0; step <= writes.Count; step++)
        {
            foreach (CachedQuery query in queries)
            {
                if (await CompareAsync(context, cached, query, step).ConfigureAwait(false) is { } problem)
                    return problem;
            }

            if (step < writes.Count)
            {
                StatementOutcome write = await context.WriteAsync(otherEngine ? context.Engine : cached, writes[step]).ConfigureAwait(false);

                if (ErrorClassifier.Classify(write) == ErrorVerdict.Finding)
                    return CheckResult.FromBadOutcome(write);
            }
        }

        return CheckResult.Pass;
    }

    private async Task<CheckResult?> CompareAsync(CheckContext context, IStatementExecutor cached, CachedQuery query, int step)
    {
        StatementOutcome plain = await context.QueryAsync(cached, query.Query).ConfigureAwait(false);

        if (ErrorClassifier.Classify(plain) == ErrorVerdict.Finding)
            return CheckResult.FromBadOutcome(plain);

        SelectStmt hinted = Hinted(query);

        for (int run = 0; run < 2; run++)
        {
            StatementOutcome outcome = await context.QueryAsync(cached, hinted).ConfigureAwait(false);

            if (outcome.Cache is { } cache)
                Statuses.Add(cache.Status);

            (string Kind, string Detail)? problem = CachedReadRule.Problem(
                Rows(plain), plain.ErrorCode, Rows(outcome), outcome.ErrorCode, outcome.Cache?.ToString() ?? "no cache",
                lacksHit: run == 1 && (outcome.Cache is not { } used || CachedReadRule.LacksHit(used.Status, used.Reason)));

            if (problem is { } found)
                return CheckResult.Fail($"{Variant}:{found.Kind}", $"{found.Detail}\n  after {step} write(s), hinted read {run + 1}: {outcome}\n  in: {outcome.Sql}");
        }

        return null;
    }

    private static SqlFuzzRows? Rows(StatementOutcome outcome) => outcome.Kind == OutcomeKind.Rows ? EngineSession.ToRows(outcome) : null;

    public override IEnumerable<OracleCheck> Simplify()
    {
        for (int i = 0; i < queries.Count && queries.Count > 1; i++)
            yield return new ResultCacheCheck(queries.Where((_, j) => j != i).ToList(), writes, strict, otherEngine);

        for (int i = 0; i < writes.Count; i++)
            yield return new ResultCacheCheck(queries, writes.Where((_, j) => j != i).ToList(), strict, otherEngine);

        for (int i = 0; i < queries.Count; i++)
        {
            foreach (SelectStmt simpler in Simpler(queries[i].Query))
            {
                int places = CacheHintPlacer.CountPlaces(simpler);

                if (places == 0)
                    continue;

                List<CachedQuery> changed = queries.ToList();
                changed[i] = new CachedQuery(simpler, Math.Min(queries[i].HintPlace, places - 1));
                yield return new ResultCacheCheck(changed, writes, strict, otherEngine);
            }
        }
    }

    private static IEnumerable<SelectStmt> Simpler(SelectStmt query)
    {
        if (query.SetOp is not null)
            yield return query with { SetOp = null };
        if (query.Where is not null)
        {
            yield return query with { Where = null };
            foreach (Expr where in ExprShrinker.Candidates(query.Where))
                yield return query with { Where = where };
        }
        if (query.CteTables is not null)
            yield return query with { CteTables = null };
        if (query.LateralJoins)
            yield return query with { LateralJoins = false };
        if (query.Items.Count > 1 && query.SetOp is null)
            for (int i = 0; i < query.Items.Count; i++)
                yield return query with { Items = query.Items.Where((_, j) => j != i).ToList() };
        foreach (FromItem from in FromShrinker.Candidates(query.From, keepJoin: false))
            yield return query with { From = from };
    }

    public override IEnumerable<string> Describe(ISqlPrinter printer)
    {
        foreach (CachedQuery query in queries)
        {
            yield return $"[arm {CacheArm.Name}] {printer.Print(query.Query)}";
            yield return $"[arm {CacheArm.Name}, two times] {printer.Print(Hinted(query))}";
        }

        foreach (Statement write in writes)
            yield return $"[{(otherEngine ? "engine under test" : "arm " + CacheArm.Name)}, then all reads again] {printer.Print(write)}";
    }

    public override void WriteTest(TestWriter writer, ISqlPrinter printer)
    {
        string arm = writer.Arm(CacheArm);

        for (int step = 0; step <= writes.Count; step++)
        {
            foreach (CachedQuery query in queries)
                writer.Line($"await {arm}.AssertCachedRead({TestWriter.Literal(printer.Print(query.Query))},\n            {TestWriter.Literal(printer.Print(Hinted(query)))});");

            if (step < writes.Count)
                writer.Line($"await {(otherEngine ? "db" : arm)}.Write({TestWriter.Literal(printer.Print(writes[step]))});");
        }
    }
}

/// <summary>
/// Makes result-cache checks: a query, variants of it that differ in one part, sometimes a query of its own, and up to
/// three writes. A round sends its writes either through the engine with the cache or through the other engine. In a
/// round of the second kind a plain entry can be out of date by design, so every hint of that round is strict.
/// </summary>
internal sealed class ResultCacheOracle : IOracle
{
    public OracleKind Kind => OracleKind.ResultCache;

    /// <summary>How often each status came with a hinted read.</summary>
    public Dictionary<QueryCacheStatus, long> Statuses { get; } = [];

    public async Task RunRoundAsync(RoundContext round)
    {
        StatementGenerator generator = round.Generator;
        FuzzRandom random = generator.Random;
        bool otherEngine = random.Chance(0.3);

        for (int i = 0; i < round.CheckCount && !round.ShouldStop; i++)
        {
            List<CachedQuery> queries = [];
            SelectStmt query = generator.GenerateSelect(SelectOptions.Any);
            Add(query);

            for (int v = random.Between(1, 2); v > 0; v--)
                Add(QueryVariation.Of(query, generator));

            if (random.Chance(0.3))
                Add(generator.GenerateSelect(SelectOptions.Any));

            List<Statement> writes = Enumerable.Range(0, random.Between(0, 3)).Select(_ => generator.GenerateWrite()).ToList();

            if (queries.Count == 0)
                continue;

            ResultCacheCheck check = new(queries, writes, strict: otherEngine || random.Chance(0.3), otherEngine);
            CheckResult result = await round.RunAsync(check).ConfigureAwait(false);

            foreach (QueryCacheStatus status in check.Statuses)
                Statuses[status] = Statuses.GetValueOrDefault(status) + 1;

            // The writes of a failed check are not in the history, so a later finding of this round would not replay.
            if (result.Status == CheckStatus.Fail)
                return;

            void Add(SelectStmt? candidate)
            {
                if (candidate is not null && CacheHintPlacer.CountPlaces(candidate) is > 0 and int places)
                    queries.Add(new CachedQuery(candidate, random.Next(places)));
            }
        }
    }
}

/// <summary>
/// Makes a query that differs from another one in one part: a literal at any depth, the limit, the offset, an output
/// name, DISTINCT, a sort direction, the kind of the set operation, or the WHERE. Two such queries have different
/// answers and nearly the same text, which is what a cache key that lacks a part of the statement confuses.
/// </summary>
internal static class QueryVariation
{
    /// <summary>The variant, or null when the part that was chosen does not exist in <paramref name="query"/>.</summary>
    public static SelectStmt? Of(SelectStmt query, StatementGenerator generator)
    {
        FuzzRandom random = generator.Random;

        switch (random.Next(10))
        {
            case 0:
                return query.Limit is { } limit ? query with { Limit = limit + 1 } : null;
            case 1:
                return query.Limit is not null ? query with { Offset = (query.Offset ?? 0) + 1 } : null;
            case 2:
                return query.Items is [{ Alias: not null } first, ..]
                    ? query with { Items = [first with { Alias = "renamed" }, .. query.Items.Skip(1)] }
                    : null;
            case 3:
                return query is { OrderBy: null, GroupBy: null, Items.Count: > 0 } && !query.Items.Any(i => i.Expr is WindowExpr)
                    ? query with { Distinct = !query.Distinct }
                    : null;
            case 4:
                return query.OrderBy is [var order, ..] ? query with { OrderBy = [order with { Descending = !order.Descending }, .. query.OrderBy.Skip(1)] } : null;
            case 5:
                return query.SetOp is { } setOp
                    ? query with { SetOp = setOp with { Kind = setOp.Kind == SetOpKind.UnionAll ? SetOpKind.Except : SetOpKind.UnionAll } }
                    : null;
            case 6:
                return query.Where is not null ? query with { Where = null } : null;
            default:
                return WithOtherLiteral(query, generator);
        }
    }

    private static SelectStmt? WithOtherLiteral(SelectStmt query, StatementGenerator generator)
    {
        int count = ExprWalker.Nodes(query).Count(IsLiteral);

        if (count == 0)
            return null;

        int position = generator.Random.Next(count);
        int seen = 0;

        return Select(query);

        SelectStmt Select(SelectStmt select) => select with
        {
            Items = select.Items.Select(i => i with { Expr = Change(i.Expr) }).ToList(),
            Where = select.Where is null ? null : Change(select.Where),
            Having = select.Having is null ? null : Change(select.Having),
            SetOp = select.SetOp is null ? null : select.SetOp with { Right = Select(select.SetOp.Right) },
        };

        Expr Change(Expr expression) => ExprWalker.Rewrite(expression, node => node switch
        {
            LiteralExpr literal when IsLiteral(literal) => seen++ == position
                ? new LiteralExpr(generator.Expressions.Values.Next(literal.Type, nullable: false, boundaries: false))
                : literal,
            ExistsExpr exists => exists with { Subquery = Select(exists.Subquery) },
            InSubqueryExpr test => test with { Value = Change(test.Value), Subquery = Select(test.Subquery) },
            _ => null,
        });
    }

    private static bool IsLiteral(object node) => node is LiteralExpr { Value.IsNull: false };
}
