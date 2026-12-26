/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>A kind of catalog object that can depend on a column. See <see cref="EditionColumnDependents"/>.</summary>
internal enum ColumnDependentKind
{
    /// <summary>The primary key: its key is the row id of every row.</summary>
    PrimaryKey,

    /// <summary>An ordered secondary index that reads the column as a key, an INCLUDE column or in an expression.</summary>
    Index,

    /// <summary>A GIN index over the column.</summary>
    InvertedIndex,

    /// <summary>An index that a constraint owns: the backing index of a foreign key or of a UNIQUE constraint.</summary>
    ConstraintIndex,

    /// <summary>A foreign key that uses the column, as a referencing or as a referenced column.</summary>
    ForeignKey,

    /// <summary>A CHECK constraint whose condition reads the column.</summary>
    Check,

    /// <summary>A view whose body reads the column.</summary>
    View,

    /// <summary>A materialized view whose body reads the column.</summary>
    MaterializedView,

    /// <summary>A trigger that maps the column to a row property, or whose C# body names it.</summary>
    Trigger,

    /// <summary>The row-level TTL setting of the table, which names its column.</summary>
    RowTtl,

    /// <summary>The <c>USING</c> or <c>DOWN USING</c> expression of another column, which reads the column.</summary>
    ColumnExpression,
}

/// <summary>What <c>ALTER COLUMN … TYPE</c> in an edition block does with a dependent of the column it changes.</summary>
internal enum ColumnDependentRule
{
    /// <summary>The statement is refused, and the reason names the dependent.</summary>
    Refuse,

    /// <summary>
    /// The block builds a copy that reads the new column. The previous edition keeps the original, the new edition
    /// sees the copy under the same name, and the completion drops the original.
    /// </summary>
    CopyOnNewColumn,

    /// <summary>
    /// The dependent reads the column by name, and each edition gives the name to its own column of the pair, so the
    /// dependent reads the column of the edition that runs it. Nothing is copied.
    /// </summary>
    FollowsName,

    /// <summary>
    /// The dependent reads the column by id. A request of the new edition reads the new column in place of the old
    /// one, and the completion moves the stored reference to the new column.
    /// </summary>
    FollowsEdition,
}

/// <summary>One dependent of a column: its kind, its name, the rule for it and, for a refused one, the reason.</summary>
internal sealed record ColumnDependent(ColumnDependentKind Kind, string Name, ColumnDependentRule Rule, string? Reason = null)
{
    /// <summary>The dependent with the rule <see cref="ColumnDependentRule.Refuse"/> and <paramref name="reason"/>.</summary>
    internal ColumnDependent Refused(string reason) => this with { Rule = ColumnDependentRule.Refuse, Reason = reason };
}

/// <summary>
/// The dependents of a column that <c>ALTER COLUMN … TYPE</c> or <c>SET NOT NULL … USING</c> changes in an edition block,
/// with the rule for each. The statement adds a new column and the completion drops the old one, so each dependent of
/// the old column must move to the new column, read the column of each edition, or refuse the statement before any
/// work. The type change calls <see cref="List"/> before it adds the column and builds the copies of the
/// <see cref="ColumnDependentRule.CopyOnNewColumn"/> dependents; the completion and the rollback find the copies and the
/// originals by their names (<see cref="EditionNames"/>).
///
/// <para>A kind of dependent has one rule (<see cref="RuleOf"/>). A dependent of a kind that the rule accepts can still
/// be refused for its own reason: an index that also reads another column that the block changed, a CHECK that does not
/// type for the new column type.</para>
///
/// <para>A new kind of catalog object that can name a column must get a <see cref="ColumnDependentKind"/>, a rule and a
/// place in <see cref="List"/>. <c>TestEditionColumnDependents</c> fails for a catalog member that it does not
/// classify.</para>
/// </summary>
internal static class EditionColumnDependents
{
    /// <summary>The rule for each kind of dependent. A new kind without a rule fails to compile.</summary>
#pragma warning disable CS8524 // A named member without an arm must stay a compile error, so the unnamed values are left out.
    internal static ColumnDependentRule RuleOf(ColumnDependentKind kind) => kind switch
    {
        ColumnDependentKind.PrimaryKey => ColumnDependentRule.Refuse,
        ColumnDependentKind.Index => ColumnDependentRule.CopyOnNewColumn,
        ColumnDependentKind.InvertedIndex => ColumnDependentRule.Refuse,
        ColumnDependentKind.ConstraintIndex => ColumnDependentRule.Refuse,
        ColumnDependentKind.ForeignKey => ColumnDependentRule.Refuse,
        ColumnDependentKind.Check => ColumnDependentRule.FollowsName,
        ColumnDependentKind.View => ColumnDependentRule.FollowsEdition,
        ColumnDependentKind.MaterializedView => ColumnDependentRule.Refuse,
        ColumnDependentKind.Trigger => ColumnDependentRule.Refuse,
        ColumnDependentKind.RowTtl => ColumnDependentRule.Refuse,
        ColumnDependentKind.ColumnExpression => ColumnDependentRule.Refuse,
    };
#pragma warning restore CS8524

    /// <summary>
    /// The dependents of <paramref name="column"/> of <paramref name="table"/> for a type change to
    /// <paramref name="newType"/>, each with its rule. <paramref name="changedColumns"/> holds the ids of the columns
    /// that the block added or changed already: a dependent that also reads one of them is refused, because its copy
    /// would read the new column of one change and the old column of another.
    /// </summary>
    internal static List<ColumnDependent> List(
        Schema schema, TableSchema table, TableColumnSchema column, ExpressionType newType, IReadOnlySet<string> changedColumns)
    {
        List<ColumnDependent> found = [];

        // Before the indexes: the backing index of a foreign key would name the index and hide the constraint.
        AddForeignKeys(schema, table, column, found);
        AddIndexes(table, column, changedColumns, found);
        AddChecks(table, column, newType, changedColumns, found);
        AddViews(schema, column, found);
        AddTriggers(table, column, found);

        if (table.Settings is { } settings
            && settings.TryGetValue(TableSettings.TtlExpirationExpressionKey, out string? ttlColumn)
            && string.Equals(ttlColumn, column.Name, StringComparison.OrdinalIgnoreCase))
            found.Add(new ColumnDependent(ColumnDependentKind.RowTtl, "ttl", ColumnDependentRule.Refuse, "the column is the row-level TTL column of the table"));

        foreach (TableColumnSchema other in table.Columns ?? [])
        {
            if (other.UsingExpression is { } expression && !ReferenceEquals(other, column) && Array.IndexOf(expression.ColumnIds, column.Id) >= 0)
                found.Add(new ColumnDependent(ColumnDependentKind.ColumnExpression, other.Name, ColumnDependentRule.Refuse,
                    $"the {expression.Clause} expression of column '{expression.ColumnName}' reads it"));
        }

        return found;
    }

    /// <summary>The indexes of <paramref name="table"/> that <paramref name="column"/> is part of, with their rules.</summary>
    private static void AddIndexes(TableSchema table, TableColumnSchema column, IReadOnlySet<string> changedColumns, List<ColumnDependent> found)
    {
        foreach (TableIndexSchema index in table.Indexes ?? [])
        {
            if (!Reads(index, column.Id))
                continue;

            if (string.Equals(index.Name, CamusDBConstants.PrimaryKeyInternalName, StringComparison.Ordinal))
            {
                found.Add(new ColumnDependent(ColumnDependentKind.PrimaryKey, index.Name, ColumnDependentRule.Refuse, "the column is part of the primary key"));
                continue;
            }

            if (index.Type == IndexType.Inverted)
            {
                found.Add(new ColumnDependent(ColumnDependentKind.InvertedIndex, index.Name, ColumnDependentRule.Refuse,
                    $"the GIN index '{index.Name}' reads it; drop the index first"));
                continue;
            }

            if (index.OwnerConstraintId is not null
                || table.ForeignKeys?.Exists(f => string.Equals(f.BackingIndexId, index.KvId, StringComparison.Ordinal)) == true)
            {
                found.Add(new ColumnDependent(ColumnDependentKind.ConstraintIndex, index.Name, ColumnDependentRule.Refuse,
                    $"the index '{index.Name}' backs a constraint; drop the constraint first"));
                continue;
            }

            ColumnDependent dependent = new(ColumnDependentKind.Index, index.Name, RuleOf(ColumnDependentKind.Index));

            if (index.State != SchemaElementState.Public)
                dependent = dependent.Refused($"the index '{index.Name}' is being built or dropped");
            else if (string.IsNullOrEmpty(index.Id))
                dependent = dependent.Refused($"the index '{index.Name}' stores its entries under its name, so it cannot take a hidden name; " +
                    "drop it and create it again first");
            else if (EditionNames.IsHidden(index.Name))
                dependent = dependent.Refused($"the index '{index.Name}' was changed in this edition block");
            else if (ReadsOtherChanged(index, column.Id, changedColumns) is { } other)
                dependent = dependent.Refused($"the index '{index.Name}' also reads column id '{other}', which this edition block added or changed; " +
                    "drop the index first");

            found.Add(dependent);
        }
    }

    /// <summary>
    /// The build of the copy of <paramref name="index"/> over the new column <paramref name="replacement"/> of a type
    /// change of <paramref name="old"/>. The copy has a new id and the hidden name
    /// <see cref="EditionNames.ReplacementIndexName"/>, reads the new column at each place where the index reads the old
    /// one, and keeps the kind, the key order and the other columns of the index. An expression key part is typed again
    /// for the new column (<see cref="IndexExpressionBinder.PrepareCopy"/>). A key that the new type cannot hold is
    /// refused as for a new index.
    /// </summary>
    /// <param name="table">The table that the copy is built on: its column names name the key columns of the build.</param>
    /// <param name="newEditionColumns">
    /// The columns as the new edition sees them, with <paramref name="replacement"/> under the name of the old column.
    /// </param>
    internal static IndexBuildInfo CopyOf(
        TableSchema table, TableIndexSchema index, TableColumnSchema old, IndexExpressionColumn replacement, IReadOnlyList<IndexExpressionColumn> newEditionColumns)
    {
        string name = EditionNames.ReplacementIndexName(index.Id!);
        Dictionary<string, string> map = new(1, StringComparer.Ordinal) { [old.Id] = replacement.Id };

        string NameOf(string columnId)
        {
            if (string.Equals(columnId, replacement.Id, StringComparison.Ordinal))
                return table.Columns?.Find(c => string.Equals(c.Id, columnId, StringComparison.Ordinal))?.Name ?? replacement.Name;

            return table.Columns?.Find(c => string.Equals(c.Id, columnId, StringComparison.Ordinal))?.Name
                ?? throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Index '{index.Name}' reads column id '{columnId}', which table '{table.Name}' does not have");
        }

        string[] keyIds = index.ColumnIds ?? [];
        string[] columnIds = new string[keyIds.Length];
        string[] columnNames = new string[keyIds.Length];
        IndexKeyExpression[]? keyExpressions = null;

        if (index.KeyExpressions is { Length: > 0 } expressions)
        {
            keyExpressions = new IndexKeyExpression[expressions.Length];
            for (int i = 0; i < expressions.Length; i++)
                keyExpressions[i] = IndexExpressionBinder.PrepareCopy(table.Name ?? "", name, expressions[i], map, newEditionColumns);
        }

        for (int i = 0; i < keyIds.Length; i++)
        {
            string id = keyIds[i];

            if (string.Equals(id, IndexKeyExpression.ColumnIdMarker, StringComparison.Ordinal))
            {
                IndexKeyExpression expression = Array.Find(keyExpressions ?? [], e => e.Position == i)
                    ?? throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Index '{index.Name}' has no expression at key position {i}");

                columnIds[i] = id;
                columnNames[i] = IndexExpressionBinder.KeyNameOf(expression.Sql, expression.Type);
                continue;
            }

            if (string.Equals(id, old.Id, StringComparison.Ordinal))
            {
                if (replacement.Type == ColumnType.Jsonb)
                    throw KeyEncoder.JsonbKeyColumn(old.Name);

                if (replacement.Type == ColumnType.Array)
                    throw KeyEncoder.ArrayKeyColumn(old.Name);

                if (index.ColumnDirections is { } directions && i < directions.Length && directions[i] == OrderType.Descending)
                    IndexColumnOrder.RejectDescendingOnUnsupportedType([new ColumnIndexInfo(old.Name, OrderType.Descending)], index.Name, _ => replacement.Type);

                id = replacement.Id;
            }

            columnIds[i] = id;
            columnNames[i] = NameOf(id);
        }

        string[]? includeIds = null;
        string[]? includeNames = null;

        if (index.IncludeColumnIds is { Length: > 0 } included)
        {
            includeIds = new string[included.Length];
            includeNames = new string[included.Length];

            for (int i = 0; i < included.Length; i++)
            {
                includeIds[i] = map.TryGetValue(included[i], out string? mapped) ? mapped : included[i];
                includeNames[i] = NameOf(includeIds[i]);
            }
        }

        return new IndexBuildInfo(
            ObjectIdGenerator.Generate().ToString(), name, columnIds, columnNames, index.Type, index.ColumnDirections,
            IncludeColumnIds: includeIds, IncludeColumnNames: includeNames, KeyExpressions: keyExpressions);
    }

    /// <summary>
    /// Where the stored view body <paramref name="sql"/> reads a value that <paramref name="matches"/> selects, by the
    /// last part of a column reference: the positions of the output columns that return it with no change (a bare
    /// reference, with or without an alias), and whether the body also reads it in any other place (an expression, a
    /// predicate, a join, a grouping, an order, a subquery). A body that is a set operation reads it in another place
    /// whenever it reads it at all: its rows do not come from one select list.
    ///
    /// <para>The match is by name, so a column of another relation with the same name counts too. A caller uses this
    /// for a refusal, where a false match refuses a statement that could run, and never the other way.</para>
    /// </summary>
    internal static (List<int> PlainOutputs, bool OtherUse) ViewUses(string sql, Func<string, bool> matches)
    {
        NodeAst body = SQLParserProcessor.Parse(sql);

        List<NodeAst> references = [];
        HashSet<NodeAst> notColumns = new(ReferenceEqualityComparer.Instance);
        NodeAstWalk.Any(body, node =>
        {
            if (NodeAstWalk.FunctionOrTypeName(node) is { } name)
                notColumns.Add(name);

            if (node.nodeType == NodeType.Identifier && node.yytext is { } text && matches(LastPart(text)))
                references.Add(node);
            return false;
        });
        references.RemoveAll(notColumns.Contains);

        List<int> plain = [];
        if (references.Count == 0)
            return (plain, false);

        if (SetOperationAst.IsSetOperationSelect(body) || body.nodeType != NodeType.Select || body.leftAst is null)
            return (plain, true);

        // The select list is a left-deep list, so a loop reaches each item without recursion.
        List<NodeAst> projections = [];
        Stack<NodeAst> pending = new();
        pending.Push(body.leftAst);
        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();
            if (node.nodeType == NodeType.IdentifierList)
            {
                if (node.rightAst is not null) pending.Push(node.rightAst);
                if (node.leftAst is not null) pending.Push(node.leftAst);
                continue;
            }

            projections.Add(node);
        }

        HashSet<NodeAst> plainReferences = new(ReferenceEqualityComparer.Instance);
        for (int i = 0; i < projections.Count; i++)
        {
            NodeAst item = projections[i];
            NodeAst? reference = item.nodeType == NodeType.ExprAlias ? item.leftAst : item;

            if (reference is not null && references.Exists(r => ReferenceEquals(r, reference)))
            {
                plain.Add(i);
                plainReferences.Add(reference);
            }
        }

        return (plain, references.Exists(r => !plainReferences.Contains(r)));

        static string LastPart(string text)
        {
            int dot = text.LastIndexOf('.');
            return dot < 0 ? text : text[(dot + 1)..];
        }
    }

    /// <summary>True when <paramref name="index"/> reads the column <paramref name="columnId"/>: as a key, an INCLUDE column or in an expression.</summary>
    internal static bool Reads(TableIndexSchema index, string columnId)
    {
        if (index.ColumnIds is { } keys && Array.IndexOf(keys, columnId) >= 0)
            return true;

        if (index.IncludeColumnIds is { } included && Array.IndexOf(included, columnId) >= 0)
            return true;

        foreach (IndexKeyExpression expression in index.KeyExpressions ?? [])
        {
            if (Array.IndexOf(expression.ColumnIds, columnId) >= 0)
                return true;
        }

        return false;
    }

    private static string? ReadsOtherChanged(TableIndexSchema index, string columnId, IReadOnlySet<string> changedColumns)
    {
        foreach (string changed in changedColumns)
        {
            if (!string.Equals(changed, columnId, StringComparison.Ordinal) && Reads(index, changed))
                return changed;
        }

        return null;
    }

    private static void AddForeignKeys(Schema schema, TableSchema table, TableColumnSchema column, List<ColumnDependent> found)
    {
        foreach (ForeignKeySchema foreignKey in table.ForeignKeys ?? [])
        {
            if (Array.IndexOf(foreignKey.ColumnIds, column.Id) >= 0)
                found.Add(new ColumnDependent(ColumnDependentKind.ForeignKey, foreignKey.Name, ColumnDependentRule.Refuse,
                    $"foreign key '{foreignKey.Name}' uses it"));
        }

        if (table.Id is null)
            return;

        foreach (ForeignKeyPlan plan in schema.ForeignKeys.ParentPlansOf(table.Id))
        {
            if (Array.IndexOf(plan.Constraint.ReferencedColumnIds, column.Id) >= 0)
                found.Add(new ColumnDependent(ColumnDependentKind.ForeignKey, plan.Constraint.Name, ColumnDependentRule.Refuse,
                    $"foreign key '{plan.Constraint.Name}' of another table references it"));
        }
    }

    /// <summary>
    /// The CHECK constraints that read <paramref name="column"/>. A CHECK reads the column by name, and the new column
    /// takes the name in the new edition, so the condition must type with the new column type: it is checked here with
    /// the types of the table and <paramref name="newType"/> for the column. Each value that a write or the fill computes
    /// for the other column of the pair is checked against it too (<see cref="ComputedColumns"/>).
    /// </summary>
    private static void AddChecks(TableSchema table, TableColumnSchema column, ExpressionType newType, IReadOnlySet<string> changedColumns, List<ColumnDependent> found)
    {
        foreach (CheckConstraintSchema check in table.CheckConstraints ?? [])
        {
            if (!CheckConstraintColumnRules.Reads(check, column.Name))
                continue;

            ColumnDependent dependent = new(ColumnDependentKind.Check, check.Name, RuleOf(ColumnDependentKind.Check));

            foreach (TableColumnSchema other in table.Columns ?? [])
            {
                if (!ReferenceEquals(other, column) && changedColumns.Contains(other.Id) && CheckConstraintColumnRules.Reads(check, other.Name))
                {
                    dependent = dependent.Refused($"CHECK constraint '{check.Name}' also reads column '{other.Name}', which this edition block added or changed; " +
                        "drop the constraint first");
                    break;
                }
            }

            if (dependent.Rule != ColumnDependentRule.Refuse)
            {
                NodeAst condition = check.ParsedCondition ?? SQLParserProcessor.ParseCondition(check.Expression);

                ConditionalResultTypes.ColumnTypeLookup lookup = name =>
                {
                    if (string.Equals(name, column.Name, StringComparison.OrdinalIgnoreCase))
                        return newType;

                    TableColumnSchema? other = table.Columns?.Find(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase));
                    return other is null ? null : new ExpressionType(other.Type, other.ArrayElementType ?? ColumnType.Null);
                };

                try
                {
                    ConditionalResultTypes.Check(condition, lookup, recorder: null, allowAggregates: false);
                }
                catch (CamusDBException e)
                {
                    dependent = dependent.Refused($"CHECK constraint '{check.Name}' reads the column, and its condition does not hold for the new type: {e.Message}; " +
                        "drop the constraint first");
                }
            }

            found.Add(dependent);
        }
    }

    /// <summary>
    /// The views and materialized views that read <paramref name="column"/>. A body that holds the id token of the
    /// column reads the new column in a request of the new edition (<see cref="StoredBodyColumns"/>), and the
    /// completion moves the body to the new column. A body that names the column in its text, from before bodies named
    /// columns by id, is refused. A materialized view holds the values of one column only, and is refused.
    /// </summary>
    private static void AddViews(Schema schema, TableColumnSchema column, List<ColumnDependent> found)
    {
        foreach (string dependent in ViewDependencyGraph.DependentsOfColumn(schema, column.Id))
        {
            if (schema.Tables.TryGetValue(dependent, out TableSchema? relation) && relation.IsMaterializedView)
            {
                found.Add(new ColumnDependent(ColumnDependentKind.MaterializedView, dependent, ColumnDependentRule.Refuse,
                    $"materialized view '{dependent}' reads it; drop the materialized view first"));
                continue;
            }

            if (!schema.Views.TryGetValue(dependent, out ViewSchema? view))
                continue;

            // A body that names the column in its text blocks the rename of the old column
            // (ViewDependencyMaintainer.RequireNoDependentViewsOnColumn).
            bool byId = view.Definition?.Sql?.Contains(StoredColumnRef.Format(column.Id), StringComparison.OrdinalIgnoreCase) == true;
            found.Add(byId
                ? new ColumnDependent(ColumnDependentKind.View, dependent, RuleOf(ColumnDependentKind.View))
                : new ColumnDependent(ColumnDependentKind.View, dependent, ColumnDependentRule.Refuse,
                    $"view '{dependent}' names the column in its text; replace the view first, so that its body names the column by id"));
        }
    }

    private static void AddTriggers(TableSchema table, TableColumnSchema column, List<ColumnDependent> found)
    {
        foreach (TriggerDefinition trigger in table.Triggers ?? [])
        {
            if (trigger.RowColumns is { } mapped && mapped.Contains(column.Name, StringComparer.OrdinalIgnoreCase))
                found.Add(new ColumnDependent(ColumnDependentKind.Trigger, trigger.Name, ColumnDependentRule.Refuse,
                    $"typed trigger '{trigger.Name}' maps it to a row property; drop the trigger first"));
            else if (trigger.IsInline && InlineBodyReferences.NamesColumn(trigger.Source, column.Name))
                found.Add(new ColumnDependent(ColumnDependentKind.Trigger, trigger.Name, ColumnDependentRule.Refuse,
                    $"the C# body of trigger '{trigger.Name}' names it; drop the trigger first"));
        }
    }
}
