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
using System.Threading.Tasks;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The store refuses the cache entry of a statement that reads something it did not record. Without the check,
/// a read path that forgets its record stores rows that no write to its table evicts.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestUnrecordedReadCheck : ResultCacheStatementTest
{
    /// <summary>One read method of the store, and the kind of key space it reads.</summary>
    public sealed record StoreRead(string Method, ReadKind Kind, Func<TableDescriptor, KvTransaction, ObjectIdValue, Task> Run)
    {
        public override string ToString() => Method;
    }

    public enum ReadKind { RowsById, RowRange, Index }

    private static readonly CompositeColumnValue Key = new([new ColumnValue(ColumnType.String, "r1")]);

    private static readonly ColumnType[] KeyTypes = [ColumnType.String];

    private static string PrimaryKey(TableDescriptor table) => table.ReadablePrimaryKey!.KvId;

    private static async Task Drain<T>(IAsyncEnumerable<T> source)
    {
        int rows = 0;
        await foreach (T _ in source)
            rows++;

        Assert.That(rows, Is.EqualTo(1));
    }

    private static readonly StoreRead[] Reads =
    [
        new(nameof(KvTableStore.GetRow), ReadKind.RowsById, async (t, tx, id) => Assert.That(await t.Store.GetRow(tx, id), Is.Not.Null)),
        new(nameof(KvTableStore.GetRowsBatch), ReadKind.RowsById, (t, tx, id) => t.Store.GetRowsBatch(tx, [id])),
        new(nameof(KvTableStore.GetRowsBatchForRead), ReadKind.RowsById, (t, tx, id) => t.Store.GetRowsBatchForRead(tx, [id])),
        new(nameof(KvTableStore.GetRowsBatchLockedForMutation), ReadKind.RowsById, (t, tx, id) => t.Store.GetRowsBatchLockedForMutation(tx, [id])),
        new(nameof(KvTableStore.ScanRows), ReadKind.RowRange, (t, tx, _) => Drain(t.Store.ScanRows(tx))),
        new(nameof(KvTableStore.LookupUnique), ReadKind.Index, async (t, tx, id) => Assert.That(await t.Store.LookupUnique(tx, PrimaryKey(t), Key), Is.EqualTo(id))),
        new(nameof(KvTableStore.LookupUniqueCovering), ReadKind.Index, (t, tx, _) => t.Store.LookupUniqueCovering(tx, PrimaryKey(t), Key)),
        new(nameof(KvTableStore.LookupUniqueManyAsync), ReadKind.Index, (t, tx, _) => t.Store.LookupUniqueManyAsync(tx, PrimaryKey(t), [Key])),
        new(nameof(KvTableStore.LookupUniqueRowIdsAsync), ReadKind.Index, (t, tx, _) => t.Store.LookupUniqueRowIdsAsync(tx, PrimaryKey(t), [Key])),
        new(nameof(KvTableStore.IndexPrefixExistsAsync), ReadKind.Index, (t, tx, _) => t.Store.IndexPrefixExistsAsync(tx, PrimaryKey(t), KeyTypes, Key, unique: true)),
        new(nameof(KvTableStore.ScanIndex), ReadKind.Index, (t, tx, _) => Drain(t.Store.ScanIndex(tx, PrimaryKey(t), KeyTypes, null, null, unique: true))),
        new(nameof(KvTableStore.ScanIndexEquality), ReadKind.Index, (t, tx, _) => Drain(t.Store.ScanIndexEquality(tx, PrimaryKey(t), KeyTypes, Key, 10, unique: true))),
        new(nameof(KvTableStore.ScanIndexEqualityManyAsync), ReadKind.Index, (t, tx, _) => t.Store.ScanIndexEqualityManyAsync(tx, PrimaryKey(t), KeyTypes, [Key], 10, unique: true)),
    ];

    private static async Task<ObjectIdValue> RowIdOf(DatabaseDescriptor database, TableDescriptor table) =>
        (await table.Store.LookupUnique(database.Transactions.BeginReadOnly(), PrimaryKey(table), Key))!.Value;

    private (KvTransaction Tx, QueryDependencyCollector Collector) Capture(DatabaseDescriptor database, bool strict = false)
    {
        KvTransaction tx = database.Transactions.BeginReadOnly();
        QueryDependencyCollector collector = new(Cache.PublishGate, tx.ReadTimestamp, database.Options, strict);
        tx.BeginDependencyCapture(collector);

        return (tx, collector);
    }

    [TestCaseSource(nameof(Reads))]
    public async Task AReadWithNoRecord_RefusesTheEntry(StoreRead read)
    {
        (_, DatabaseDescriptor database, _) = await CreateOrders();
        TableDescriptor refunds = await database.TableDescriptors["refunds"];
        ObjectIdValue rowId = await RowIdOf(database, refunds);
        string index = PrimaryKey(refunds);

        string? expected = read.Kind == ReadKind.Index ? refunds.Store.IndexKeySpace(index) : refunds.Store.RowKeySpace;

        // A fence alone is no record. The plan names the inner table of a semi join, and takes its fence, before
        // the join reads it.
        (KvTransaction tx, QueryDependencyCollector collector) = Capture(database);
        collector.TouchTable(refunds.Store);
        await read.Run(refunds, tx, rowId);
        Assert.That(collector.UnrecordedRead, Is.EqualTo(expected));
        Assert.That(collector.Seal(out _, out _), Is.EqualTo(QueryCacheBypassReason.UnrecordedRead));

        // The records of another table, and the other key space of this one, do not count.
        (tx, collector) = Capture(database);
        TableDescriptor orders = await database.TableDescriptors["orders"];
        collector.RecordRows(orders.Store);
        collector.RecordSchema(orders, 0);

        if (read.Kind == ReadKind.Index)
            collector.RecordRows(refunds.Store);
        else
            collector.RecordIndex(refunds.Store, index);

        if (read.Kind != ReadKind.RowsById)
            collector.RecordSchema(refunds, 0);

        await read.Run(refunds, tx, rowId);
        Assert.That(collector.UnrecordedRead, Is.EqualTo(expected));
    }

    [TestCaseSource(nameof(Reads))]
    public async Task ARecordedRead_KeepsTheEntry(StoreRead read)
    {
        (_, DatabaseDescriptor database, _) = await CreateOrders();
        TableDescriptor refunds = await database.TableDescriptors["refunds"];
        ObjectIdValue rowId = await RowIdOf(database, refunds);

        (KvTransaction tx, QueryDependencyCollector collector) = Capture(database);

        if (read.Kind == ReadKind.RowRange)
            collector.RecordRows(refunds.Store);
        else
            collector.RecordIndex(refunds.Store, PrimaryKey(refunds));

        collector.RecordSchema(refunds, 0);
        await read.Run(refunds, tx, rowId);

        Assert.That(collector.UnrecordedRead, Is.Null);
        Assert.That(collector.Seal(out _, out _), Is.EqualTo(QueryCacheBypassReason.None));
    }

    /// <summary>
    /// The check of a strict entry reads the intervals that are recorded for an index, and no other key of it. A read
    /// method that records none would leave its keys out of the check as soon as another read records one.
    /// </summary>
    [TestCaseSource(nameof(Reads))]
    public async Task AnIndexRead_RecordsTheKeysThatItAskedFor(StoreRead read)
    {
        if (read.Kind != ReadKind.Index)
            return;

        (_, DatabaseDescriptor database, _) = await CreateOrders();
        TableDescriptor refunds = await database.TableDescriptors["refunds"];
        string index = refunds.Store.IndexKeySpace(PrimaryKey(refunds));
        (KvTransaction tx, QueryDependencyCollector collector) = Capture(database, strict: true);

        collector.RecordIndex(refunds.Store, PrimaryKey(refunds));
        await read.Run(refunds, tx, await RowIdOf(database, refunds));

        KeyInterval interval = collector.Build().IndexReads[index].Single();
        string key = $"{index}/{KeyEncoder.Encode(Key)}";
        bool coversTheKey = string.CompareOrdinal(interval.Start ?? "", key) <= 0
            && (interval.End is null || string.CompareOrdinal(key, interval.End) <= 0);

        Assert.That(coversTheKey, Is.True, $"{interval} against {key}");
    }

    /// <summary>
    /// A new read method of the store must be in the list above, so that it gets the check. The methods that
    /// take a lock first belong to writes, and no statement with a collector writes.
    /// </summary>
    [Test]
    public void EveryReadMethodOfTheStore_IsInTheList()
    {
        string[] readers = typeof(KvTableStore)
            .GetMethods(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly)
            .Where(method => !method.IsPrivate
                && method.GetParameters().FirstOrDefault()?.ParameterType == typeof(KvTransaction)
                && new[] { "Get", "Scan", "Lookup", "Index", "Read", "Find", "Count" }.Any(verb => method.Name.StartsWith(verb, StringComparison.Ordinal)))
            .Select(method => method.Name)
            .Distinct()
            .ToArray();

        Assert.That(readers, Is.EquivalentTo(Reads.Select(read => read.Method)));
    }

    /// <summary>A statement that passed a cap drops its records and is refused for the cap.</summary>
    [Test]
    public async Task AfterACapIsPassed_TheReasonIsTheCap()
    {
        (_, DatabaseDescriptor database, _) = await CreateOrders();
        TableDescriptor refunds = await database.TableDescriptors["refunds"];
        KvTransaction tx = database.Transactions.BeginReadOnly();
        QueryDependencyCollector collector = new(Cache.PublishGate, tx.ReadTimestamp, database.Options with { QueryResultCacheMaxRanges = 1 });
        tx.BeginDependencyCapture(collector);

        collector.RecordRows((await database.TableDescriptors["orders"]).Store);
        collector.RecordRows(refunds.Store);
        collector.RecordSchema(refunds, 0);
        await Drain(refunds.Store.ScanRows(tx));

        Assert.That(collector.Seal(out _, out _), Is.EqualTo(QueryCacheBypassReason.DependencyLimitExceeded));
    }

    /// <summary>
    /// The planner reads the rows of a small table to price a join order. That read decides no row, so it is no
    /// dependency and does not refuse the entry.
    /// </summary>
    [Test]
    public async Task AReadThatOnlyPricesAPlan_NeedsNoRecord()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase(Options with { CostBasedJoinOrderEnabled = true, PlanCacheEnabled = false });

        await Write(dbname, database, executor, "CREATE TABLE kinds (id INT64 PRIMARY KEY, kind STRING)");
        await Write(dbname, database, executor, "CREATE TABLE titles (id INT64 PRIMARY KEY, kind_id INT64)");
        await Ddl(dbname, database, executor, "CREATE INDEX titles_kind ON titles (kind_id)");
        await Write(dbname, database, executor, "INSERT INTO kinds (id, kind) VALUES (1, 'kind 1'), (2, 'kind 2'), (3, 'kind 3')");
        await Write(dbname, database, executor, "INSERT INTO titles (id, kind_id) VALUES "
            + string.Join(", ", Enumerable.Range(1, 60).Select(id => $"({id}, {id % 3 + 1})")));
        await Select(dbname, database, executor, "ANALYZE kinds");
        await Select(dbname, database, executor, "ANALYZE titles");

        const string join = "SELECT t.id FROM kinds k, titles t WHERE k.id = t.kind_id AND k.kind = 'kind 1'";

        foreach (string sql in new[] { join, $"SELECT d.id FROM ({join}) AS d", $"SELECT id FROM kinds WHERE id < (SELECT COUNT(*) FROM ({join}) AS d)" })
        {
            (string rows, QueryCacheStatus status, QueryDependencyCollector collector) = await Keep(dbname, database, executor, sql);

            Assert.That(collector.UnrecordedRead, Is.Null, sql);
            Assert.That(status, Is.EqualTo(QueryCacheStatus.Miss), sql);
            Assert.That(rows, Is.Not.Empty, sql);
        }
    }

    /// <summary>
    /// A cursor with no hint is open when a cached statement of the same transaction starts, and it goes on
    /// before the cached one ends. Its reads look like reads of the cached statement. The rows are right, and the
    /// response names the reason that they were not stored.
    /// </summary>
    [Test]
    public async Task ACursorThatWasOpenBefore_RefusesTheEntryAndChangesNoRow()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(Options with { IndexScanFetchBatchSize = 1 });
        await Ddl(dbname, database, executor, "CREATE INDEX orders_amount ON orders (amount)");
        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r2', 'c')");

        const string first = "SELECT id, amount FROM orders@{FORCE_INDEX=orders_amount} WHERE amount >= 1 ORDER BY amount";
        const string second = "SELECT id FROM refunds {cache=c}";

        KvTransaction tx = database.Transactions.BeginReadOnly();
        CacheMetadataHolder meta = new();
        (_, IAsyncEnumerable<QueryResultRow> firstCursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, first, null));

        List<string> ids = [];
        await using (IAsyncEnumerator<QueryResultRow> outer = firstCursor.GetAsyncEnumerator())
        {
            Assert.That(await outer.MoveNextAsync(), Is.True);
            ids.Add(outer.Current.Row["id"].StrValue!);

            (_, IAsyncEnumerable<QueryResultRow> secondCursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, second, null), meta);

            await foreach (QueryResultRow row in secondCursor)
            {
                ids.Add(row.Row["id"].StrValue!);

                if (await outer.MoveNextAsync())
                    ids.Add(outer.Current.Row["id"].StrValue!);
            }
        }

        Assert.That(ids, Is.EquivalentTo(new[] { "a", "b", "c", "r1", "r2" }));
        Assert.That(meta.Status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
        Assert.That(CacheMetadataHolder.ToBypassReasonString(meta.BypassReason), Is.EqualTo("unrecorded-read"));

        Assert.That((await Select(dbname, database, executor, second)).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await Select(dbname, database, executor, second)).Status, Is.EqualTo(QueryCacheStatus.Hit));
    }
}
