/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Tests.Catalogs;

/// <summary>
/// Statements, descriptor builds and checkpoint writes read <see cref="TableSchema.Indexes"/> without
/// the schema lock. A schema change publishes a new index list and never edits one a reader can hold,
/// so a held list neither throws on iteration nor loses or changes an entry.
/// </summary>
[TestFixture]
public sealed class TestTableSchemaIndexList
{
    private const string Table = "robots";

    private const string PrimaryKeyId = "pk-id";
    private const string RenamedId = "renamed-id";
    private const string CommentedId = "commented-id";
    private const string StableId = "stable-id";
    private const string ChurnId = "churn-id";

    private static readonly string[] KeptIds = [PrimaryKeyId, RenamedId, CommentedId, StableId];

    private static TableIndexSchema Index(string id, string name, SchemaElementState state = SchemaElementState.Public)
        => new(id, name, ["name-col"], IndexType.Multi, state);

    private static Schema SchemaWithTable()
    {
        List<TableColumnSchema> columns =
        [
            new("id-col", "id", ColumnType.Id, true, null),
            new("name-col", "name", ColumnType.String, false, null),
        ];

        Schema schema = new();
        schema.Tables[Table] = new()
        {
            Id = "1",
            Name = Table,
            Version = 0,
            Columns = columns,
            SchemaHistory = [new() { Version = 0, Columns = columns }],
            Indexes =
            [
                new(PrimaryKeyId, "~pk", ["id-col"], IndexType.Unique, SchemaElementState.Public),
                Index(RenamedId, "ix_a"),
                Index(CommentedId, "ix_commented"),
                Index(StableId, "ix_stable"),
            ]
        };

        return schema;
    }

    private static SchemaRenamePayload RenameIndex(string from, string to)
        => new() { TableName = Table, Kind = SchemaRenameKind.Index, ElementName = from, NewName = to };

    private static SchemaSetCommentPayload IndexComment(string index, string comment)
        => new() { TableName = Table, Target = CommentTarget.Index, ElementName = index, Comment = comment };

    private static SchemaElementStatePayload IndexState(string index, SchemaElementState state)
        => new() { TableName = Table, ElementName = index, State = state, ElementKind = SchemaElementKind.Index };

    private static SchemaIndexPayload AddIndex(TableIndexSchema index)
        => new() { TableName = Table, IndexName = index.Name, Index = index };

    [Test]
    public void AListTakenBeforeAnIndexRenameKeepsTheOldName()
    {
        Schema schema = SchemaWithTable();
        TableSchema table = schema.Tables[Table];
        List<TableIndexSchema> held = table.Indexes!;

        IndexDeltaApplier.ApplyRenameIndex(schema, RenameIndex("ix_a", "ix_b"));

        Assert.That(held[1].Name, Is.EqualTo("ix_a"));
        Assert.That(table.Indexes, Is.Not.SameAs(held));
        Assert.That(table.Indexes![1].Name, Is.EqualTo("ix_b"));
        Assert.That(table.Indexes[1].Id, Is.EqualTo(RenamedId));
    }

    [Test]
    public void AListTakenBeforeAnIndexStateStepOrCommentKeepsItsEntries()
    {
        Schema schema = SchemaWithTable();
        TableSchema table = schema.Tables[Table];

        IndexDeltaApplier.ApplyAddIndex(schema, AddIndex(Index(ChurnId, "ix_churn", SchemaElementState.DeleteOnly)));
        List<TableIndexSchema> held = table.Indexes!;

        ElementStateApplier.ApplyIndexElementState(table, IndexState("ix_churn", SchemaElementState.WriteOnly));
        TableDeltaApplier.ApplySetComment(schema, IndexComment("ix_commented", "by name"));
        ElementStateApplier.ApplyIndexElementState(table, IndexState("ix_churn", SchemaElementState.DeleteOnly));
        ElementStateApplier.ApplyIndexElementState(table, IndexState("ix_churn", SchemaElementState.Absent));

        Assert.That(held, Has.Count.EqualTo(5));
        Assert.That(held[4].State, Is.EqualTo(SchemaElementState.DeleteOnly));
        Assert.That(held[2].Comment, Is.Null);

        Assert.That(table.Indexes, Has.Count.EqualTo(4));
        Assert.That(table.Indexes!.Find(ix => ix.Id == ChurnId), Is.Null);
        Assert.That(table.Indexes[2].Comment, Is.EqualTo("by name"));
    }

    /// <summary>
    /// Two writers that hold different locks add an index each at the same time. Publishing by
    /// compare-and-swap keeps both.
    /// </summary>
    [Test]
    public async Task ConcurrentAddsKeepEveryIndex()
    {
        TableSchema table = SchemaWithTable().Tables[Table];

        const int perWriter = 2_000;
        using Barrier start = new(2);

        Task Writer(string prefix) => Task.Run(() =>
        {
            start.SignalAndWait();
            for (int i = 0; i < perWriter; i++)
                table.AddIndex(Index($"{prefix}-{i}", $"{prefix}_{i}"));
        });

        await Task.WhenAll(Writer("left"), Writer("right"));

        Assert.That(table.Indexes, Has.Count.EqualTo(KeptIds.Length + 2 * perWriter));
    }

    /// <summary>
    /// One thread renames an index back and forth, comments another, steps a third through its states
    /// until it is removed, and re-delivers the add of a fourth. Readers iterate the list without a lock
    /// and look up the indexes that are never removed. Iterating must never throw, a lookup must never
    /// miss, and a held list must keep the entries it had.
    /// </summary>
    [Test]
    public async Task ReadersKeepTheIndexesTheyTookWhileIndexesChange()
    {
        Schema schema = SchemaWithTable();
        TableSchema table = schema.Tables[Table];
        TableIndexSchema stable = table.Indexes!.Find(ix => ix.Id == StableId)!;

        const int cycles = 3_000;
        long changed = 0;
        long missed = 0;
        long reads = 0;
        using CancellationTokenSource stop = new();

        Task[] readers = new Task[4];
        for (int r = 0; r < readers.Length; r++)
        {
            readers[r] = Task.Run(() =>
            {
                long done = 0;
                TableIndexSchema[] seen = new TableIndexSchema[16];

                while (!stop.IsCancellationRequested)
                {
                    List<TableIndexSchema> indexes = table.Indexes!;

                    int count = 0;
                    foreach (TableIndexSchema index in indexes)
                        seen[count++] = index;

                    foreach (string id in KeptIds)
                    {
                        if (indexes.Find(ix => ix.Id == id) is null)
                            Interlocked.Increment(ref missed);
                    }

                    for (int pass = 0; pass < 4; pass++)
                    {
                        int i = 0;
                        foreach (TableIndexSchema index in indexes)
                        {
                            if (i >= count || !ReferenceEquals(index, seen[i]))
                                Interlocked.Increment(ref changed);
                            i++;
                        }

                        if (i != count)
                            Interlocked.Increment(ref changed);
                    }

                    done++;
                }

                Interlocked.Add(ref reads, done);
            });
        }

        for (int i = 0; i < cycles; i++)
        {
            IndexDeltaApplier.ApplyRenameIndex(schema, (i & 1) == 0 ? RenameIndex("ix_a", "ix_b") : RenameIndex("ix_b", "ix_a"));
            TableDeltaApplier.ApplySetComment(schema, IndexComment("ix_commented", $"comment {i}"));

            // The churned index is added after the stable one, then the add of the stable one is
            // delivered again, which moves it behind the churned one. Removing the churned index then
            // shifts the stable one.
            IndexDeltaApplier.ApplyAddIndex(schema, AddIndex(Index(ChurnId, "ix_churn", SchemaElementState.DeleteOnly)));
            IndexDeltaApplier.ApplyAddIndex(schema, AddIndex(stable));
            ElementStateApplier.ApplyIndexElementState(table, IndexState("ix_churn", SchemaElementState.WriteOnly));
            ElementStateApplier.ApplyIndexElementState(table, IndexState("ix_churn", SchemaElementState.DeleteOnly));
            ElementStateApplier.ApplyIndexElementState(table, IndexState("ix_churn", SchemaElementState.Absent));
        }

        await stop.CancelAsync();

        // A reader that saw "Collection was modified" fails the test here.
        await Task.WhenAll(readers);

        Assert.That(table.Indexes, Has.Count.EqualTo(KeptIds.Length));
        Assert.That(table.Indexes!.Find(ix => ix.Id == RenamedId)!.Name, Is.EqualTo("ix_a"));
        Assert.That(Interlocked.Read(ref reads), Is.GreaterThan(0));
        Assert.That(Interlocked.Read(ref missed), Is.EqualTo(0), "a lookup missed an index that stays in the list");
        Assert.That(Interlocked.Read(ref changed), Is.EqualTo(0), "an index list changed while a reader held it");
    }
}
