/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Tests.Catalogs;

/// <summary>
/// The dependents of a column that a type change in an edition block finds (<see cref="EditionColumnDependents"/>), and
/// a guard that each member of the catalog models that can name a column has a place in that list.
/// </summary>
public sealed class TestEditionColumnDependents
{
    /// <summary>
    /// Each public member of the catalog models, with how a type change of a column handles it. A member that is not
    /// here fails <see cref="EveryCatalogMember_IsClassified"/>: decide whether it can name a column, add it to
    /// <see cref="EditionColumnDependents.List"/> when it can, and add it here.
    /// </summary>
    private static readonly Dictionary<string, string> Classified = new(StringComparer.Ordinal)
    {
        ["TableSchema.Id"] = "names no column",
        ["TableSchema.Name"] = "names no column",
        ["TableSchema.StorageId"] = "names no column",
        ["TableSchema.EffectiveStorageId"] = "names no column",
        ["TableSchema.ContentsGeneration"] = "names no column",
        ["TableSchema.ContentsValidFrom"] = "names no column",
        ["TableSchema.MetadataGeneration"] = "names no column",
        ["TableSchema.Kind"] = "names no column",
        ["TableSchema.IsMaterializedView"] = "names no column",
        ["TableSchema.IsPopulated"] = "names no column",
        ["TableSchema.RefreshedAt"] = "names no column",
        ["TableSchema.AutoStatsCollectionEnabled"] = "names no column",
        ["TableSchema.WriteShapeChangedAt"] = "names no column",
        ["TableSchema.Comment"] = "names no column",
        ["TableSchema.SchemaHistoryLoader"] = "past layouts: the new column is a new id",
        ["TableSchema.SchemaHistory"] = "past layouts: the new column is a new id",
        ["TableSchema.Version"] = "names no column",
        ["TableSchema.Columns"] = "ColumnExpression: the USING expressions of other columns",
        ["TableSchema.Indexes"] = "PrimaryKey, Index, InvertedIndex, ConstraintIndex",
        ["TableSchema.CheckConstraints"] = "Check",
        ["TableSchema.ForeignKeys"] = "ForeignKey",
        ["TableSchema.Triggers"] = "Trigger",
        ["TableSchema.Settings"] = "RowTtl",
        ["TableSchema.ViewDefinition"] = "MaterializedView, through the view dependency graph",

        ["TableColumnSchema.Id"] = "the new column has a new id",
        ["TableColumnSchema.Name"] = "the new column takes the name",
        ["TableColumnSchema.Type"] = "the change",
        ["TableColumnSchema.ArrayElementType"] = "the change",
        ["TableColumnSchema.MaxLength"] = "the change",
        ["TableColumnSchema.IntegerBits"] = "the change",
        ["TableColumnSchema.NotNull"] = "carried, or set by SET NOT NULL",
        ["TableColumnSchema.NotNullConstraintName"] = "carried",
        ["TableColumnSchema.DefaultValue"] = "converted to the new type",
        ["TableColumnSchema.DefaultFunction"] = "refused",
        ["TableColumnSchema.DefaultSequenceId"] = "refused",
        ["TableColumnSchema.IdentityAlways"] = "refused",
        ["TableColumnSchema.Comment"] = "carried",
        ["TableColumnSchema.Storage"] = "carried, or refused for a type that cannot hold it",
        ["TableColumnSchema.EffectiveStorage"] = "follows Storage",
        ["TableColumnSchema.State"] = "names no column",
        ["TableColumnSchema.UsingExpression"] = "ColumnExpression",

        ["TableIndexSchema.Id"] = "the copy has a new id",
        ["TableIndexSchema.Name"] = "the copy takes the name",
        ["TableIndexSchema.KvId"] = "follows Id",
        ["TableIndexSchema.Type"] = "carried; Inverted refused",
        ["TableIndexSchema.State"] = "refused unless Public",
        ["TableIndexSchema.StartOffset"] = "names no column",
        ["TableIndexSchema.Comment"] = "carried",
        ["TableIndexSchema.OwnerConstraintId"] = "ConstraintIndex",
        ["TableIndexSchema.Columns"] = "copied with the new column",
        ["TableIndexSchema.ColumnIds"] = "copied with the new column",
        ["TableIndexSchema.ColumnDirections"] = "carried",
        ["TableIndexSchema.IncludeColumns"] = "copied with the new column",
        ["TableIndexSchema.IncludeColumnIds"] = "copied with the new column",
        ["TableIndexSchema.HasIncludeColumns"] = "follows IncludeColumns",
        ["TableIndexSchema.KeyExpressions"] = "copied with the new column, typed again",
        ["TableIndexSchema.Expressions"] = "bound again at open",
        ["TableIndexSchema.HasExpressions"] = "follows KeyExpressions",

        ["ViewDefinition.Sql"] = "View: the id token moves at the completion",
        ["ViewDefinition.Columns"] = "View: the type of a plain column moves at the completion",
        ["ViewDefinition.DependsOnColumnIds"] = "View: moves at the completion",
        ["ViewDefinition.DependsOnTableIds"] = "names no column",
        ["ViewDefinition.DependsOnViewIds"] = "names no column",
        ["ViewDefinition.CheckOption"] = "names no column",
        ["ViewDefinition.Owner"] = "names no column",
        ["ViewDefinition.OwnerId"] = "names no column",

        ["TriggerDefinition.RowColumns"] = "Trigger",
        ["TriggerDefinition.Source"] = "Trigger: an inline body that names the column",
        ["TriggerDefinition.SourceSha256"] = "follows Source",
        ["TriggerDefinition.IsInline"] = "follows Source",
        ["TriggerDefinition.Name"] = "names no column",
        ["TriggerDefinition.CreatedAt"] = "names no column",
        ["TriggerDefinition.Events"] = "names no column",
        ["TriggerDefinition.ExtensionName"] = "names no column",
        ["TriggerDefinition.Language"] = "names no column",
        ["TriggerDefinition.LanguageVersion"] = "names no column",
        ["TriggerDefinition.Owner"] = "names no column",
        ["TriggerDefinition.OwnerId"] = "names no column",
        ["TriggerDefinition.RuleRevision"] = "names no column",
        ["TriggerDefinition.Timing"] = "names no column",
        ["TriggerDefinition.TypeName"] = "names no column",
    };

    [Test]
    public void EveryCatalogMember_IsClassified()
    {
        Type[] models = [typeof(TableSchema), typeof(TableColumnSchema), typeof(TableIndexSchema), typeof(ViewDefinition), typeof(TriggerDefinition)];

        List<string> missing = [];

        foreach (Type model in models)
        {
            foreach (PropertyInfo property in model.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly))
            {
                string key = model.Name + "." + property.Name;
                if (!Classified.ContainsKey(key))
                    missing.Add(key);
            }
        }

        Assert.IsEmpty(missing, "Classify each member for a type change in an edition block (EditionColumnDependents): " + string.Join(", ", missing));
    }

    [Test]
    public void EveryKind_HasARule()
    {
        foreach (ColumnDependentKind kind in Enum.GetValues<ColumnDependentKind>())
            Assert.DoesNotThrow(() => EditionColumnDependents.RuleOf(kind));
    }

    /// <summary>The dependents that the scenario tests cannot set up cheaply: a trigger, the TTL column and another expression.</summary>
    [Test]
    public void List_RefusesATrigger_TheTtlColumn_AndAnotherExpression()
    {
        TableColumnSchema amount = new("c1", "amount", ColumnType.Integer64, notNull: false, defaultValue: null);
        TableColumnSchema doubled = new("c2", "doubled", ColumnType.Integer64, notNull: false, defaultValue: null,
            usingExpression: new ColumnUsingExpression("__camus_col_c1 * 2", ColumnType.Integer64, ["c1"], ColumnUsingDirection.Up, "base", "doubled"));

        TableSchema table = new()
        {
            Id = "t1",
            Name = "orders",
            Columns = [amount, doubled],
            Triggers =
            [
                new TriggerDefinition { Name = "typed", RowColumns = ["amount"] },
                new TriggerDefinition { Name = "inline", Source = "NEW!.amount = 1;" },
            ],
            Settings = new Dictionary<string, string> { [TableSettings.TtlExpirationExpressionKey] = "amount" },
        };

        Schema schema = new();
        schema.Tables["orders"] = table;

        List<ColumnDependent> found = EditionColumnDependents.List(
            schema, table, amount, new ExpressionType(ColumnType.String), new HashSet<string>(StringComparer.Ordinal));

        Assert.That(found.Select(d => (d.Kind, d.Name)), Is.EquivalentTo(new[]
        {
            (ColumnDependentKind.Trigger, "typed"),
            (ColumnDependentKind.Trigger, "inline"),
            (ColumnDependentKind.RowTtl, "ttl"),
            (ColumnDependentKind.ColumnExpression, "doubled"),
        }));

        Assert.That(found, Has.All.Matches<ColumnDependent>(d => d.Rule == ColumnDependentRule.Refuse && d.Reason is { Length: > 0 }));
    }
}
