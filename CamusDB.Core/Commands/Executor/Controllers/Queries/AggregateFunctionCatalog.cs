/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Frozen;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Extensions;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// The one place that knows which function names are aggregates and what the engine may do with each:
/// the built-ins the query pipeline computes (<c>count</c>, <c>sum</c>, <c>avg</c>, <c>min</c>,
/// <c>max</c>), the names the engine reserves as aggregates, and the aggregates of the C# extensions
/// installed in the statement's database. The classifier, the aggregator, the planner's decomposition
/// and partial-aggregation rules, CHECK validation and result-type inference all ask here instead of
/// keeping their own name lists.
///
/// <para><b>Built-ins keep their fast paths.</b> A built-in keeps its own
/// <see cref="QueryAggregationType"/>, so its accumulator and the single-aggregate fast paths are
/// unchanged. An extension aggregate is <see cref="QueryAggregationType.Extension"/>, and the
/// aggregator runs it through the general workspace with one state object per group.</para>
///
/// <para><b>Extension names resolve per statement.</b> Like a scalar extension function, an extension
/// aggregate resolves through the ambient <see cref="ExtensionFunctionScope"/>: the extensions installed
/// in the database the statement runs on, as this engine loaded them. A flow with no scope sees
/// built-ins only. Built-in lookups never read the scope, and a process that never loaded an extension
/// never reads it at all (<see cref="ExtensionRegistry.AnyLoaded"/>).</para>
///
/// <para><b>Built-in state aggregates.</b> <c>jsonb_agg</c> and <c>jsonb_object_agg</c> (and their
/// <c>json_*</c> spellings) are built-ins that run on the extension path: their kind is
/// <see cref="QueryAggregationType.Extension"/> and <see cref="ResolveStateAggregate"/> returns their
/// state object, but they need no loaded extension and their names are reserved
/// (<see cref="JsonbAggregates"/>).</para>
///
/// <para><b>Never shipped.</b> <see cref="IsDecomposable"/> and <see cref="IsPartialMergeable"/> answer
/// for built-ins only. An extension aggregate therefore always runs on the node that runs the statement,
/// over the gathered rows: its state has no wire form, and a peer could run another build.</para>
/// </summary>
internal static class AggregateFunctionCatalog
{
    private static readonly FrozenDictionary<string, QueryAggregationType> BuiltIns =
        new Dictionary<string, QueryAggregationType>(StringComparer.OrdinalIgnoreCase)
        {
            ["count"] = QueryAggregationType.Count,
            ["sum"] = QueryAggregationType.Sum,
            ["avg"] = QueryAggregationType.Average,
            ["min"] = QueryAggregationType.Min,
            ["max"] = QueryAggregationType.Max,
        }.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Names that some part of the engine treats as aggregates without computing them in the query
    /// pipeline (the CHECK validator refuses them). An extension may not define a member under one of
    /// them, because a call would never reach the member.
    /// </summary>
    private static readonly FrozenSet<string> ReservedOnly =
        new[] { "count_distinct", "group_concat", "string_agg", "array_agg" }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);

    /// <summary>Built-ins whose per-partition results merge by re-aggregation, for the local-plus-merge split.</summary>
    private static readonly FrozenSet<string> Decomposable =
        new[] { "count", "sum", "min", "max" }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);

    /// <summary>Built-ins that the per-span partial aggregation below a gather can compute (AVG as a SUM and COUNT pair).</summary>
    private static readonly FrozenSet<string> PartialMergeable =
        new[] { "count", "sum", "min", "max", "avg" }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);

    /// <summary>The built-in aggregates that run on the state-object path (see the class summary).</summary>
    private static readonly FrozenDictionary<string, ExtensionAggregate> BuiltInStateAggregates =
        JsonbAggregates.All().ToFrozenDictionary(a => a.Name, StringComparer.OrdinalIgnoreCase);

    /// <summary>True for a built-in aggregate the query pipeline computes.</summary>
    public static bool IsBuiltIn(string name) => BuiltIns.ContainsKey(name);

    /// <summary>
    /// True when a call to <paramref name="name"/> is an aggregate in this flow: a built-in, or an
    /// aggregate of an extension installed in the statement's database (bound on this node or not).
    /// </summary>
    public static bool IsAggregate(string name) => BuiltIns.ContainsKey(name) || IsStateAggregate(name);

    /// <summary>
    /// True when <paramref name="name"/> runs on the state-object path: a built-in state aggregate or
    /// an aggregate of an extension installed in the statement's database.
    /// </summary>
    public static bool IsStateAggregate(string name) => BuiltInStateAggregates.ContainsKey(name) || IsExtensionAggregate(name);

    /// <summary>True when <paramref name="name"/> is an aggregate of an extension installed in the statement's database.</summary>
    public static bool IsExtensionAggregate(string name) =>
        ExtensionRegistry.AnyLoaded && (ExtensionFunctionScope.CurrentInstalled?.HasAggregate(name) ?? false);

    /// <summary>
    /// Every name the engine treats as an aggregate whatever the flow: the built-ins and the reserved
    /// names. The extension loader refuses a member under one of them.
    /// </summary>
    public static bool IsReservedName(string name) =>
        BuiltIns.ContainsKey(name) || BuiltInStateAggregates.ContainsKey(name) || ReservedOnly.Contains(name);

    /// <summary>
    /// True when a CHECK constraint or a column DEFAULT must refuse a call to <paramref name="name"/> as
    /// an aggregate: a reserved name, or an extension aggregate installed in the statement's database.
    /// </summary>
    public static bool IsRefusedOutsideAggregation(string name) => IsReservedName(name) || IsExtensionAggregate(name);

    /// <summary>The accumulator kind of a call: a built-in's own kind, <see cref="QueryAggregationType.Extension"/>, or None.</summary>
    public static QueryAggregationType GetAggregationType(string name)
    {
        if (BuiltIns.TryGetValue(name, out QueryAggregationType type))
            return type;

        return IsStateAggregate(name) ? QueryAggregationType.Extension : QueryAggregationType.None;
    }

    /// <summary>
    /// The state aggregate <paramref name="name"/> names: a built-in state aggregate, or an extension
    /// aggregate. Throws <see cref="CamusDBErrorCodes.ExtensionNotLoadedOnNode"/> when an extension
    /// aggregate is installed but this node does not load its build, and "function not found" when
    /// nothing defines it.
    /// </summary>
    public static ExtensionAggregate ResolveStateAggregate(string name)
    {
        if (BuiltInStateAggregates.TryGetValue(name, out ExtensionAggregate? builtIn))
            return builtIn;

        if (ExtensionFunctionScope.CurrentInstalled is { } installed && installed.TryGetAggregate(name, out ExtensionAggregate aggregate))
            return aggregate;

        throw new CamusDBException(CamusDBErrorCodes.InvalidAstStmt, "Function not found '" + name + "'");
    }

    /// <summary>
    /// The type that a call of the aggregate <paramref name="name"/> returns for every group that has a
    /// value, or null when the statement does not show it. <see cref="ConditionalResultTypes"/> reads it to
    /// type a conditional over an aggregate before any row is read, such as
    /// <c>COALESCE(MAX(d), '2026-02-01')</c>. It must agree with the accumulators of
    /// <see cref="QueryAggregator"/>: a SUM keeps the type of its input, an average is NUMERIC only over
    /// NUMERIC values, and MIN and MAX return one of their inputs.
    /// </summary>
    /// <param name="argument">The static type of the only argument, or null when it is not known or the
    /// call does not have exactly one.</param>
    /// <param name="builtInOnly">True to type a built-in only, for a type that outlives the statement or is
    /// shared between databases (<see cref="Functions.ScalarFunctionEvaluator.DeclaredResultType"/>).</param>
    public static ExpressionType? DeclaredResultType(string name, ExpressionType? argument, bool builtInOnly)
    {
        if (!BuiltIns.TryGetValue(name, out QueryAggregationType kind))
            return DeclaredStateResultType(name, builtInOnly);

        if (kind == QueryAggregationType.Count)
            return new ExpressionType(ColumnType.Integer64);

        if (argument is not { } input)
            return null;

        // Every value is NULL, and so is the result.
        if (input.Type == ColumnType.Null)
            return ExpressionType.Null;

        return kind switch
        {
            // The result is a value of the group, also when the argument is a literal.
            QueryAggregationType.Min or QueryAggregationType.Max => input with { IsStringLiteral = false },
            QueryAggregationType.Sum when input.Type is ColumnType.Integer64 or ColumnType.Float64 or ColumnType.Numeric => new ExpressionType(input.Type),
            QueryAggregationType.Average when input.Type == ColumnType.Numeric => new ExpressionType(ColumnType.Numeric),
            QueryAggregationType.Average when input.Type is ColumnType.Integer64 or ColumnType.Float64 => new ExpressionType(ColumnType.Float64),
            _ => null,
        };
    }

    // The return type of the Finish method. An extension that this node does not load gives no type; the
    // call reports that error when the query is analyzed.
    private static ExpressionType? DeclaredStateResultType(string name, bool builtInOnly)
    {
        if (!BuiltInStateAggregates.TryGetValue(name, out ExtensionAggregate? aggregate))
        {
            if (builtInOnly || !IsExtensionAggregate(name))
                return null;

            try
            {
                aggregate = ResolveStateAggregate(name);
            }
            catch (CamusDBException)
            {
                return null;
            }
        }

        if (aggregate.ReturnType != ColumnType.Array)
            return new ExpressionType(aggregate.ReturnType);

        return aggregate.ReturnElementType is { } element ? new ExpressionType(ColumnType.Array, element) : null;
    }

    /// <summary>True for a built-in whose per-partition results merge by re-aggregation (COUNT, SUM, MIN, MAX).</summary>
    public static bool IsDecomposable(string? name) => name is not null && Decomposable.Contains(name);

    /// <summary>True for a built-in the per-span partial aggregation can compute (COUNT, SUM, MIN, MAX, AVG).</summary>
    public static bool IsPartialMergeable(string? name) => name is not null && PartialMergeable.Contains(name);
}
