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

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The columns that draw their default from a sequence, after <c>CREATE TABLE … RELINK TO</c>. A dropped
/// table keeps its id, so its identity column draws from the sequence that the drop retained. A column whose
/// sequence was dropped meanwhile, or belongs to another table, comes back without its default, and the
/// statement says so.
///
/// <para>Runs on a standalone engine and in cluster mode, where the relink reaches the columns through the
/// payload of the replicated schema log.</para>
/// </summary>
[TestFixture(false)]
[TestFixture(true)]
[NonParallelizable]
internal sealed class TestRelinkSequenceDefaults : BaseTest
{
    private readonly bool clusterMode;

    public TestRelinkSequenceDefaults(bool clusterMode) => this.clusterMode = clusterMode;

    protected override int NodeInitialPartitions => clusterMode ? 4 : 1;

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
        => new(new CommandValidator(options), new CatalogsManager(logger), logger, options,
               sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: clusterMode);

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// <summary>Runs one DDL statement and returns its warning.</summary>
    private static async Task<string?> Ddl(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            ExecuteDDLSQLResult result = await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));
            await database.Transactions.CommitAsync(tx);
            return result.Warning;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Dml(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<Dictionary<string, ColumnValue>>> Query(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

            List<Dictionary<string, ColumnValue>> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));

            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>The value of column <c>n</c> in the row <paramref name="id"/>.</summary>
    private static async Task<ColumnValue> N(CommandExecutor executor, string db, string table, long id)
        => (await Query(executor, db, $"SELECT n FROM {table} WHERE id = {id}")).Single()["n"];

    private static string IdOf(DatabaseDescriptor database, string table) => database.Schema.Tables[table].Id!;

    /// <summary>What <c>SHOW SEQUENCES</c> names as the owner of <paramref name="sequence"/>.</summary>
    private static async Task<string?> OwnerOf(CommandExecutor executor, string db, string sequence)
        => (await Query(executor, db, $"SHOW SEQUENCES LIKE '{sequence}'")).Single()["owned_by"].StrValue;

    private static async Task<string> CreateStatementOf(CommandExecutor executor, string db, string table)
        => string.Join(' ', (await Query(executor, db, $"SHOW CREATE TABLE {table}")).Single().Values.Select(v => v.StrValue));

    // -----------------------------------------------------------------------
    // A dropped table
    // -----------------------------------------------------------------------

    [TestCase("int64 GENERATED ALWAYS AS IDENTITY", "GENERATED ALWAYS AS IDENTITY")]
    [TestCase("int64 GENERATED BY DEFAULT AS IDENTITY", "GENERATED BY DEFAULT AS IDENTITY")]
    [TestCase("serial", "GENERATED BY DEFAULT AS IDENTITY")]
    public async Task ARelinkedTable_KeepsItsIdentityColumn(string declaration, string shown)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, $"CREATE TABLE t (id int64 PRIMARY KEY, n {declaration})");
        await Dml(executor, db, "INSERT INTO t (id) VALUES (1), (2)");
        long last = (await N(executor, db, "t", 2)).LongValue;

        string tableId = IdOf(database, "t");
        await Ddl(executor, db, "DROP TABLE t");
        string? warning = await Ddl(executor, db, $"CREATE TABLE back RELINK TO '{tableId}'");

        Assert.IsNull(warning, "nothing was left out of the restored table");
        Assert.AreEqual("back.n", await OwnerOf(executor, db, "t_n_seq"));
        Assert.That(await CreateStatementOf(executor, db, "back"), Does.Contain(shown));

        await Dml(executor, db, "INSERT INTO back (id) VALUES (3)");
        long afterRelink = (await N(executor, db, "back", 3)).LongValue;
        Assert.That(afterRelink, Is.GreaterThan(last), "the column draws from the sequence that the drop retained");

        // The schema that a reopen reads is the one the relink persisted.
        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        await Dml(executor, db, "INSERT INTO back (id) VALUES (4)");
        Assert.That((await N(executor, db, "back", 4)).LongValue, Is.GreaterThan(afterRelink));
    }

    [Test]
    public async Task ARelinkedAlwaysColumn_StillRefusesASuppliedValue()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, "CREATE TABLE t (id int64 PRIMARY KEY, n int64 GENERATED ALWAYS AS IDENTITY)");
        string tableId = IdOf(database, "t");
        await Ddl(executor, db, "DROP TABLE t");
        await Ddl(executor, db, $"CREATE TABLE back RELINK TO '{tableId}'");

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() => Dml(executor, db, "INSERT INTO back (id, n) VALUES (1, 50)"))!;
        Assert.That(refused.Message, Does.Contain("GENERATED ALWAYS AS IDENTITY"));
    }

    /// <summary>The drop commits with a change set, which writes the orphan record in its own checkpoint.</summary>
    [Test]
    public async Task ATableDroppedInsideATransaction_KeepsItsIdentityColumn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, "CREATE TABLE t (id int64 PRIMARY KEY, n serial)");
        await Dml(executor, db, "INSERT INTO t (id) VALUES (1)");
        long last = (await N(executor, db, "t", 1)).LongValue;
        string tableId = IdOf(database, "t");

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "DROP TABLE t", null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.IsNull(await Ddl(executor, db, $"CREATE TABLE back RELINK TO '{tableId}'"));
        await Dml(executor, db, "INSERT INTO back (id) VALUES (2)");

        Assert.That((await N(executor, db, "back", 2)).LongValue, Is.GreaterThan(last));
    }

    [TestCase("DROP TABLE back FORCE")]
    [TestCase("ALTER TABLE back DROP COLUMN n")]
    public async Task TheSequenceOfARelinkedTable_GoesWithItsColumn(string drop)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, "CREATE TABLE t (id int64 PRIMARY KEY, n serial)");
        string tableId = IdOf(database, "t");
        await Ddl(executor, db, "DROP TABLE t");
        await Ddl(executor, db, $"CREATE TABLE back RELINK TO '{tableId}'");
        Assert.IsTrue(database.Schema.Sequences.ContainsKey("t_n_seq"));

        await Ddl(executor, db, drop);

        Assert.IsFalse(database.Schema.Sequences.ContainsKey("t_n_seq"));
    }

    // -----------------------------------------------------------------------
    // A free-standing sequence
    // -----------------------------------------------------------------------

    [Test]
    public async Task ADefaultOnAFreeStandingSequence_StillDraws()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, "CREATE SEQUENCE s START WITH 100");
        await Ddl(executor, db, "CREATE TABLE t (id int64 PRIMARY KEY, n int64 DEFAULT(nextval('s')))");
        await Dml(executor, db, "INSERT INTO t (id) VALUES (1)");
        long last = (await N(executor, db, "t", 1)).LongValue;

        string tableId = IdOf(database, "t");
        await Ddl(executor, db, "DROP TABLE t");
        Assert.IsNull(await Ddl(executor, db, $"CREATE TABLE back RELINK TO '{tableId}'"));

        Assert.That(await CreateStatementOf(executor, db, "back"), Does.Contain("nextval('s')"));
        await Dml(executor, db, "INSERT INTO back (id) VALUES (2)");
        Assert.That((await N(executor, db, "back", 2)).LongValue, Is.GreaterThan(last));

        CamusDBException inUse = Assert.ThrowsAsync<CamusDBException>(() => Ddl(executor, db, "DROP SEQUENCE s"))!;
        Assert.AreEqual(CamusDBErrorCodes.SequenceInUse, inUse.Code, "the restored default counts as a use of the sequence");
    }

    /// <summary>
    /// Only a live table keeps a free-standing sequence from being dropped, so the sequence can go while the
    /// table is an orphan. No statement can change the default of an existing column, so a default that names
    /// the missing sequence would make every insert that omits the column fail for good.
    /// </summary>
    [Test]
    public async Task ADefaultWhoseSequenceWasDropped_IsLeftOutAndNamedInTheWarning()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, "CREATE SEQUENCE s");
        await Ddl(executor, db, "CREATE TABLE t (id int64 PRIMARY KEY, n int64 DEFAULT(nextval('s')), kept serial)");
        string tableId = IdOf(database, "t");
        await Ddl(executor, db, "DROP TABLE t");
        await Ddl(executor, db, "DROP SEQUENCE s");

        // A sequence with the same name is another sequence.
        await Ddl(executor, db, "CREATE SEQUENCE s START WITH 500");

        string? warning = await Ddl(executor, db, $"CREATE TABLE back RELINK TO '{tableId}'");

        Assert.That(warning, Does.Contain("(n)"), "the warning names the column that lost its default, and no other");
        Assert.That(await CreateStatementOf(executor, db, "back"), Does.Not.Contain("nextval"));

        await Dml(executor, db, "INSERT INTO back (id) VALUES (1)");
        Assert.AreEqual(ColumnType.Null, (await N(executor, db, "back", 1)).Type);

        await Dml(executor, db, "INSERT INTO back (id, n) VALUES (2, 9)");
        Assert.AreEqual(9, (await N(executor, db, "back", 2)).LongValue);
    }

    // -----------------------------------------------------------------------
    // Contents that a TRUNCATE retired
    // -----------------------------------------------------------------------

    /// <summary>
    /// The recovered table is a new relation, and the identity sequence belongs to the truncated table, which is
    /// still live and takes the sequence with it when it is dropped.
    /// </summary>
    [TestCase("int64 GENERATED ALWAYS AS IDENTITY")]
    [TestCase("serial")]
    public async Task ATableFromRetiredContents_DoesNotDrawFromTheSequenceOfTheTruncatedTable(string declaration)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, "CREATE SEQUENCE shared");
        await Ddl(executor, db, $"CREATE TABLE t (id int64 PRIMARY KEY, n {declaration}, m int64 DEFAULT(nextval('shared')))");
        await Dml(executor, db, "INSERT INTO t (id) VALUES (1)");
        string tableId = IdOf(database, "t");

        await Ddl(executor, db, "TRUNCATE TABLE t");
        string? warning = await Ddl(executor, db, $"CREATE TABLE back RELINK TO '{OrphanTableRecord.RetiredContentsId(tableId)}'");

        Assert.That(warning, Does.Contain("(n)"));
        Assert.AreEqual("t.n", await OwnerOf(executor, db, "t_n_seq"), "the truncated table keeps its sequence");
        Assert.That(await CreateStatementOf(executor, db, "back"), Does.Not.Contain("IDENTITY"));

        // The truncated table takes its sequence with it. The recovered table does not depend on it.
        await Ddl(executor, db, "DROP TABLE t FORCE");

        await Dml(executor, db, "INSERT INTO back (id, n) VALUES (2, 41)");
        Assert.AreEqual(41, (await N(executor, db, "back", 2)).LongValue, "the column takes a supplied value");
        Assert.AreEqual(ColumnType.Integer64, (await Query(executor, db, "SELECT m FROM back WHERE id = 2")).Single()["m"].Type,
            "a default on a free-standing sequence is kept");
    }

    // -----------------------------------------------------------------------
    // A branch
    // -----------------------------------------------------------------------

    /// <summary>
    /// A branch inherits the orphan records of its parent, and a copy of each sequence with a counter of its own.
    /// </summary>
    [Test]
    public async Task ABranch_RelinksATableThatItsParentDropped_WithItsIdentityColumn()
    {
        // Both names are written into the SQL text, so both need a letter prefix.
        CommandExecutor executor = CreateCommandExecutor();
        string root = "r" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: root, ifNotExists: false));
        TrackDatabase(root, executor);

        await Ddl(executor, root, "CREATE TABLE t (id int64 PRIMARY KEY, n serial)");
        await Dml(executor, root, "INSERT INTO t (id) VALUES (1), (2)");
        long last = (await N(executor, root, "t", 2)).LongValue;
        string tableId = IdOf(database, "t");
        await Ddl(executor, root, "DROP TABLE t");

        string branch = "b" + Guid.NewGuid().ToString("n");
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, root, $"CREATE DATABASE {branch} BRANCH FROM {root}", null));
        TrackDatabase(branch, executor);

        Assert.IsNull(await Ddl(executor, branch, $"CREATE TABLE back RELINK TO '{tableId}'"));
        Assert.AreEqual("back.n", await OwnerOf(executor, branch, "t_n_seq"));

        await Dml(executor, branch, "INSERT INTO back (id) VALUES (3)");
        Assert.That((await N(executor, branch, "back", 3)).LongValue, Is.GreaterThan(last), "above the values of the inherited rows");
    }

    // -----------------------------------------------------------------------
    // Every property
    // -----------------------------------------------------------------------

    /// <summary>
    /// A relink builds each column again from a payload, so a property that the payload or the apply does not
    /// pass is lost with no error. This sets every property of a column and compares each one after the relink.
    /// The check that no property has its default value makes a new property fail here until it is added.
    /// </summary>
    [Test]
    public async Task ARelink_KeepsEveryPropertyOfAColumn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, db, "CREATE SEQUENCE s");

        TableColumnSchema column = new(
            id: "c1",
            name: "n",
            type: ColumnType.Array,
            notNull: true,
            defaultValue: new ColumnValue(ColumnType.Integer64, 7),
            state: SchemaElementState.WriteOnly,
            maxLength: 12,
            arrayElementType: ColumnType.Integer64,
            defaultFunction: "gen_id",
            notNullConstraintName: "n_required",
            comment: "a comment",
            storage: ColumnStorageStrategy.Plain,
            defaultSequenceId: database.Schema.Sequences["s"].Id,
            identityAlways: true,
            integerBits: 16,
            usingExpression: new ColumnUsingExpression("1", ColumnType.Integer64, ["c0"], ColumnUsingDirection.Down, "e", "n", "c0"));

        OrphanTableRecord orphan = new()
        {
            TableId = "zz9",
            FormerName = "t",
            Schema = new TableSchema { Id = "zz9", Name = "t", Version = 3, Columns = [column] }
        };

        KvTransaction tx = await database.Transactions.BeginAsync();
        TableColumnSchema restored;
        try
        {
            restored = (await executor.Catalogs.RelinkTable(database, orphan, "back", tx)).Columns!.Single();
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        foreach (PropertyInfo property in typeof(TableColumnSchema).GetProperties(BindingFlags.Public | BindingFlags.Instance))
        {
            object? expected = property.GetValue(column);
            object? unset = property.PropertyType.IsValueType ? Activator.CreateInstance(property.PropertyType) : null;

            Assert.AreNotEqual(unset, expected, $"give {property.Name} a value in this test");
            Assert.AreEqual(System.Text.Json.JsonSerializer.Serialize(expected), System.Text.Json.JsonSerializer.Serialize(property.GetValue(restored)),
                $"the relink lost {property.Name}");
        }
    }
}
