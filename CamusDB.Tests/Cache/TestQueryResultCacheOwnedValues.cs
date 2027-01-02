/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The rows of an entry belong to the cache. Code that embeds the engine can write to the arrays of a value that it
/// passed as a parameter or got in a row, and no later hit may show that.
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test.
[NonParallelizable]
public sealed class TestQueryResultCacheOwnedValues : ResultCacheStatementTest
{
    private const string Sql = "SELECT @x AS res FROM orders {cache=b, strict} WHERE id = 'a'";

    private static ColumnValue Bytes(byte value) => new([value, 7]);

    private static ColumnValue Json(byte value) => ColumnValue.FromJsonbCell([1, value]);

    /// <summary>A value of each type that holds an array, made from one byte.</summary>
    private static ColumnValue ValueOf(string type, byte content) => type switch
    {
        "bytes" => Bytes(content),
        "jsonb" => Json(content),
        "array" => ColumnValue.FromArray(ColumnType.Bytes, [Bytes(content), ColumnValue.Null]),
        _ => ColumnValue.FromArray(ColumnType.Integer64, new List<ColumnValue> { new(ColumnType.Integer64, content) }),
    };

    /// <summary>Writes another content into the arrays of <paramref name="value"/>.</summary>
    private static void Overwrite(ColumnValue value)
    {
        if (value.BytesValue is { } bytes)
            bytes[^1] = 9;

        if (value.ArrayValues is not { } elements)
            return;

        foreach (ColumnValue element in elements)
            Overwrite(element);

        if (elements is IList<ColumnValue> { IsReadOnly: false } list)
            list[0] = ColumnValue.Null;
    }

    [Test]
    public async Task AWriteToTheArraysOfAValue_DoesNotChangeTheEntry(
        [Values("bytes", "jsonb", "array", "list")] string type, [Values("parameter", "row of the miss", "row of a hit")] string target)
    {
        (string dbname, _, CommandExecutor executor) = await CreateOrders();
        string expected = Render(new(default, new Dictionary<string, ColumnValue> { ["res"] = ValueOf(type, 1) }));

        ColumnValue parameter = ValueOf(type, 1);
        ColumnValue miss = await ReadAsync(parameter, QueryCacheStatus.Miss);
        Overwrite(target == "parameter" ? parameter : target == "row of the miss" ? miss : await ReadAsync(ValueOf(type, 1), QueryCacheStatus.Hit));

        ColumnValue hit = await ReadAsync(ValueOf(type, 1), QueryCacheStatus.Hit);
        Assert.That(Render(new(default, new Dictionary<string, ColumnValue> { ["res"] = hit })), Is.EqualTo(expected));

        async Task<ColumnValue> ReadAsync(ColumnValue x, QueryCacheStatus status)
        {
            CacheMetadataHolder meta = new();
            DatabaseDescriptor database = await executor.OpenDatabase(dbname);
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(database.Transactions.BeginReadOnly(), dbname, Sql, new() { ["@x"] = x }), meta);
            QueryResultRow row = (await cursor.ToListAsync()).Single();
            Assert.That(meta.Status, Is.EqualTo(status));
            return row.Row["res"];
        }
    }

    [Test]
    public async Task ARowWithNoArray_IsReturnedWithNoCopy()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT id, amount FROM orders {cache=b} ORDER BY id";
        await Select(dbname, database, executor, sql);

        Assert.That((await RowsAsync()).Zip(await RowsAsync()).All(pair => ReferenceEquals(pair.First.Row, pair.Second.Row)), Is.True);

        async Task<List<QueryResultRow>> RowsAsync()
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(database.Transactions.BeginReadOnly(), dbname, sql, null), new CacheMetadataHolder());
            return await cursor.ToListAsync();
        }
    }
}
