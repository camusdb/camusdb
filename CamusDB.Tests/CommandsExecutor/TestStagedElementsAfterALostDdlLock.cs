/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A transaction stages an element on a table other transactions write (a constraint, an index or a
/// column), and then loses the DDL lock of the database, as it does when its node stops for longer than the
/// lease. The element is in the shared schema and its owner did not commit. These tests cover what the next
/// holder of the lock does with it, and what the first transaction can still do when it ends.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestStagedElementsAfterALostDdlLock : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = true, CoordinatorJobSweepIntervalMs = 0 };

    private static async Task<KvTransaction> BeginSessionAsync(KvTransactionsManager transactions)
    {
        KvTransaction tx = await transactions.BeginAsync();
        tx.MarkSessionOwned();
        return tx;
    }

    private static Task Ddl(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));

    private static Task Write(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

    private static async Task ExecuteOutsideAsync(CommandExecutor executor, DatabaseDescriptor database, string sql, bool ddl)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            if (ddl)
                await Ddl(executor, tx, database.Name, sql);
            else
                await Write(executor, tx, database.Name, sql);

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<int> CountMetaKeysAsync(DatabaseDescriptor database, string prefix)
    {
        int count = 0;
        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, MetaKeys.MetaBucketPrefix(database.Id), null, true, null, true, 256,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (entry.Value is not null && key.StartsWith(prefix, StringComparison.Ordinal))
                count++;
        }

        return count;
    }

    private static Task<int> CountJobRecordsAsync(DatabaseDescriptor database) =>
        CountMetaKeysAsync(database, MetaKeys.CoordinatorKeyPrefix(database.Id));

    private static Task<int> CountDecisionKeysAsync(DatabaseDescriptor database) =>
        CountMetaKeysAsync(database, MetaKeys.ChangeSetDecisionKey(database.Id, ""));

    private static async Task CreateParentAndChildAsync(CommandExecutor executor, DatabaseDescriptor database)
    {
        await ExecuteOutsideAsync(executor, database, "CREATE TABLE parents (id int64 PRIMARY KEY)", ddl: true);
        await ExecuteOutsideAsync(executor, database, "INSERT INTO parents (id) VALUES (1), (2)", ddl: false);
        await ExecuteOutsideAsync(executor, database, "CREATE TABLE children (id int64 PRIMARY KEY, parent_id int64, v int64 NULL)", ddl: true);
        await ExecuteOutsideAsync(executor, database, "INSERT INTO children (id, parent_id, v) VALUES (10, 1, 5)", ddl: false);
    }

    private static string StageSql(SchemaElementKind kind) => kind switch
    {
        SchemaElementKind.Check => "ALTER TABLE children ADD CONSTRAINT v_positive CHECK (v > 0)",
        SchemaElementKind.NotNull => "ALTER TABLE children ALTER COLUMN v SET NOT NULL",
        SchemaElementKind.Index => "CREATE INDEX children_v ON children (v)",
        SchemaElementKind.Column => "ALTER TABLE children ADD COLUMN w int64 DEFAULT (7)",
        _ => "ALTER TABLE children ADD CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES parents (id)",
    };

    private static bool ElementExists(DatabaseDescriptor database, SchemaElementKind kind)
    {
        TableSchema table = database.Schema.Tables["children"];

        return kind switch
        {
            SchemaElementKind.Check => table.CheckConstraints?.Exists(c => c.Name == "v_positive") == true,
            SchemaElementKind.NotNull => table.Columns!.Single(c => c.Name == "v").NotNull,
            SchemaElementKind.Index => table.Indexes?.Exists(i => i.Name == "children_v" && i.State == SchemaElementState.Public) == true,
            SchemaElementKind.Column => table.Columns!.Exists(c => c.Name == "w" && c.State == SchemaElementState.Public),
            _ => table.ForeignKeys?.Exists(f => f.Name == "fk_children_parent" && f.State == SchemaElementState.Public) == true,
        };
    }

    /// <summary>A row that the constraint of <paramref name="kind"/> refuses, with the code of the refusal; null for a kind that refuses no row.</summary>
    private static (string Sql, string Code)? RowTheElementRefuses(SchemaElementKind kind) => kind switch
    {
        SchemaElementKind.Check => ("INSERT INTO children (id, parent_id, v) VALUES (11, 1, -1)", CamusDBErrorCodes.CheckConstraintViolation),
        SchemaElementKind.NotNull => ("INSERT INTO children (id, parent_id, v) VALUES (11, 1, NULL)", CamusDBErrorCodes.NotNullViolation),
        SchemaElementKind.ForeignKey => ("INSERT INTO children (id, parent_id, v) VALUES (11, 99, 5)", CamusDBErrorCodes.ForeignKeyViolation),
        _ => null,
    };

    private static async Task AssertEnforcedAsync(CommandExecutor executor, DatabaseDescriptor database, SchemaElementKind kind, string because)
    {
        Assert.IsTrue(ElementExists(database, kind), because);

        if (RowTheElementRefuses(kind) is not { } refusedRow)
            return;

        CamusDBException? refusal = Assert.ThrowsAsync<CamusDBException>(
            () => ExecuteOutsideAsync(executor, database, refusedRow.Sql, ddl: false), because);

        Assert.AreEqual(refusedRow.Code, refusal!.Code, because);
    }

    private static Task LoseDdlLockAsync(KvTransaction tx) =>
        ((TransactionSchemaOverlay)tx.SchemaChanges!).ReleaseDdlLockForTestsAsync();

    /// <summary>
    /// The first transaction stages an element and loses the DDL lock. Another transaction then adds the same
    /// element and commits. The first one ends after that, by a COMMIT that must be refused or by a ROLLBACK,
    /// and a sweep works on the record it read while the first transaction was open. The committed element
    /// must stay in force through all of it.
    /// </summary>
    [TestCase(SchemaElementKind.NotNull, false)]
    [TestCase(SchemaElementKind.NotNull, true)]
    [TestCase(SchemaElementKind.Check, false)]
    [TestCase(SchemaElementKind.Check, true)]
    [TestCase(SchemaElementKind.ForeignKey, false)]
    [TestCase(SchemaElementKind.ForeignKey, true)]
    [TestCase(SchemaElementKind.Index, false)]
    [TestCase(SchemaElementKind.Column, false)]
    public async Task ElementCommittedByAnotherTransaction_Stays_WhenTheOwnerThatLostTheDdlLockEnds(SchemaElementKind kind, bool firstCommits)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        KvTransaction first = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, first, dbname, StageSql(kind));

        List<PersistedCoordinatorJob> readBySweep = await executor.Catalogs.LoadCoordinatorJobsAsync(database);
        Assert.IsNotEmpty(readBySweep);

        await LoseDdlLockAsync(first);

        KvTransaction second = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, second, dbname, StageSql(kind));
        await database.Transactions.CommitAsync(second);

        await AssertEnforcedAsync(executor, database, kind, "the second transaction committed the element");

        if (firstCommits)
        {
            CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => database.Transactions.CommitAsync(first));
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code);
        }
        else
        {
            await database.Transactions.RollbackAsync(first);
        }

        await AssertEnforcedAsync(executor, database, kind, "the end of the first transaction leaves the committed element");

        foreach (PersistedCoordinatorJob job in readBySweep)
            await executor.ResumeCoordinatorForTests.ResumeOwnedJobAsync(database, job, job.TableName);

        await AssertEnforcedAsync(executor, database, kind, "a sweep that read the first transaction's record leaves the committed element");

        Assert.AreEqual(0, await CountJobRecordsAsync(database), "no job record is left");
        Assert.AreEqual(0, await CountDecisionKeysAsync(database), "no decision key is left");
    }

    /// <summary>
    /// The same element added by one statement outside a transaction, after the owner of the staged one lost
    /// the DDL lock. The statement answers success, so its element must stay when the first transaction rolls
    /// back.
    /// </summary>
    [TestCase(SchemaElementKind.NotNull)]
    [TestCase(SchemaElementKind.Check)]
    [TestCase(SchemaElementKind.ForeignKey)]
    public async Task ElementAddedByAStatementOutsideATransaction_Stays_WhenTheOwnerThatLostTheDdlLockRollsBack(SchemaElementKind kind)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        KvTransaction first = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, first, dbname, StageSql(kind));
        await LoseDdlLockAsync(first);

        await ExecuteOutsideAsync(executor, database, StageSql(kind), ddl: true);
        await AssertEnforcedAsync(executor, database, kind, "the statement added the element");

        await database.Transactions.RollbackAsync(first);

        await AssertEnforcedAsync(executor, database, kind, "the rollback of the first transaction leaves the element of the statement");
        Assert.AreEqual(0, await CountJobRecordsAsync(database), "no job record is left");
        Assert.AreEqual(0, await CountDecisionKeysAsync(database), "no decision key is left");
    }

    /// <summary>
    /// Nobody took the DDL lock after the owner lost it. Its rollback takes the lock again and removes the
    /// element before it answers.
    /// </summary>
    [TestCase(SchemaElementKind.NotNull)]
    [TestCase(SchemaElementKind.Check)]
    [TestCase(SchemaElementKind.ForeignKey)]
    [TestCase(SchemaElementKind.Index)]
    [TestCase(SchemaElementKind.Column)]
    public async Task Rollback_OfAnOwnerThatLostTheDdlLock_RemovesItsElement_WhenTheLockIsFree(SchemaElementKind kind)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        KvTransaction first = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, first, dbname, StageSql(kind));
        await LoseDdlLockAsync(first);

        await database.Transactions.RollbackAsync(first);

        TableSchema table = database.Schema.Tables["children"];
        Assert.IsFalse(table.Columns!.Single(c => c.Name == "v").NotNull);
        Assert.IsFalse(table.CheckConstraints?.Exists(c => c.Name == "v_positive") == true);
        Assert.IsFalse(table.ForeignKeys?.Exists(f => f.Name == "fk_children_parent") == true);
        Assert.IsFalse(table.Indexes?.Exists(i => i.Name == "children_v") == true);
        Assert.IsFalse(table.Columns!.Exists(c => c.Name == "w"));

        Assert.AreEqual(0, await CountJobRecordsAsync(database), "no job record is left");
        Assert.AreEqual(0, await CountDecisionKeysAsync(database), "no decision key is left");

        if (RowTheElementRefuses(kind) is { } row)
            await ExecuteOutsideAsync(executor, database, row.Sql.Replace("99", "2"), ddl: false);
    }

    /// <summary>
    /// The next holder of the DDL lock staged the same element and is still open when the first transaction
    /// rolls back. The rollback must leave the element and the record of the open transaction, which then
    /// commits.
    /// </summary>
    [TestCase(SchemaElementKind.NotNull)]
    [TestCase(SchemaElementKind.Check)]
    [TestCase(SchemaElementKind.ForeignKey)]
    public async Task Rollback_OfAnOwnerThatLostTheDdlLock_LeavesTheElementTheNextHolderStaged(SchemaElementKind kind)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        KvTransaction first = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, first, dbname, StageSql(kind));
        await LoseDdlLockAsync(first);

        KvTransaction second = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, second, dbname, StageSql(kind));

        await database.Transactions.RollbackAsync(first);

        Assert.AreEqual(1, (await executor.Catalogs.LoadCoordinatorJobsAsync(database)).Count(j => j.ElementKind == kind), "the record of the open transaction stays");

        await database.Transactions.CommitAsync(second);

        await AssertEnforcedAsync(executor, database, kind, "the second transaction committed the element");
        Assert.AreEqual(0, await CountJobRecordsAsync(database), "no job record is left");
        Assert.AreEqual(0, await CountDecisionKeysAsync(database), "no decision key is left");
    }

    /// <summary>
    /// The read that a holder of the DDL lock makes before it reads the schema returns the records that name
    /// an owner, and nothing else of the meta bucket: no table, no record of a statement outside a
    /// transaction, and no record at all once the owner committed.
    /// </summary>
    [Test]
    public async Task OwnedJobRecords_AreReadWithoutTheRestOfTheMetaBucket()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        Assert.IsEmpty(await executor.Catalogs.LoadOwnedCoordinatorJobsAsync(database));

        await executor.Catalogs.PersistCoordinatorJobAsync(database, new PersistedCoordinatorJob
        {
            TableName = "parents",
            TableId = database.Schema.Tables["parents"].Id!,
            ElementName = "left_by_a_statement",
            TargetState = SchemaElementState.Public,
            ElementKind = SchemaElementKind.Check,
        });

        KvTransaction tx = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, tx, dbname, StageSql(SchemaElementKind.Check));
        await Ddl(executor, tx, dbname, "ALTER TABLE parents ADD CONSTRAINT id_positive CHECK (id > 0)");

        string owner = ((TransactionSchemaOverlay)tx.SchemaChanges!).ChangeSetId;

        List<PersistedCoordinatorJob> all = await executor.Catalogs.LoadCoordinatorJobsAsync(database);
        List<PersistedCoordinatorJob> owned = await executor.Catalogs.LoadOwnedCoordinatorJobsAsync(database);

        CollectionAssert.AreEquivalent(
            all.Where(j => j.OwnerChangeSetId is not null).Select(j => j.ElementName),
            owned.Select(j => j.ElementName));
        Assert.AreEqual(2, owned.Count, "one CHECK on each table");
        Assert.IsTrue(owned.All(j => j.OwnerChangeSetId == owner));
        Assert.IsTrue(all.Exists(j => j.ElementName == "left_by_a_statement"), "the record of the statement is in the bucket");

        await database.Transactions.CommitAsync(tx);

        Assert.IsEmpty(await executor.Catalogs.LoadOwnedCoordinatorJobsAsync(database));
    }

    /// <summary>
    /// A schema statement outside a transaction can run beside a DDL transaction that took the lock from the
    /// statements of its node. It is asked for the lock only when a record exists, and when it does not hold
    /// the lock it leaves the element of the open transaction, which then commits.
    /// </summary>
    [Test]
    public async Task StatementThatDoesNotHoldTheDdlLock_LeavesTheElementOfTheOpenTransaction()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        int asked = 0;
        Task<bool> NotTheHolder()
        {
            asked++;
            return Task.FromResult(false);
        }

        Assert.IsTrue(await executor.ResumeCoordinatorForTests.SettleAbandonedOwnedJobsAsync(database, NotTheHolder));
        Assert.AreEqual(0, asked, "with no record the lock is not asked for");

        KvTransaction tx = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, tx, dbname, StageSql(SchemaElementKind.NotNull));

        Assert.IsTrue(await executor.ResumeCoordinatorForTests.SettleAbandonedOwnedJobsAsync(database, NotTheHolder));
        Assert.AreEqual(1, asked);
        Assert.IsTrue(ElementExists(database, SchemaElementKind.NotNull), "the element of the open transaction stays");

        await database.Transactions.CommitAsync(tx);

        await AssertEnforcedAsync(executor, database, SchemaElementKind.NotNull, "the transaction committed its element");
        Assert.AreEqual(0, await CountJobRecordsAsync(database), "no job record is left");
        Assert.AreEqual(0, await CountDecisionKeysAsync(database), "no decision key is left");
    }

    /// <summary>
    /// A transaction that lost the DDL lock and whose element the next holder removed cannot stage another
    /// element and commit: its commit is refused, and what it staged after the loss is removed.
    /// </summary>
    [Test]
    public async Task Commit_OfAnOwnerWhoseElementTheNextHolderRemoved_IsRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        KvTransaction first = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, first, dbname, StageSql(SchemaElementKind.NotNull));
        await LoseDdlLockAsync(first);

        // The next holder changes another table, so nothing of its own stands in for the first one's element.
        KvTransaction second = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, second, dbname, "CREATE TABLE other (id int64 PRIMARY KEY)");
        await database.Transactions.CommitAsync(second);

        Assert.IsFalse(database.Schema.Tables["children"].Columns!.Single(c => c.Name == "v").NotNull, "the next holder removed the element of the transaction that lost the lock");

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => database.Transactions.CommitAsync(first));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code);

        await ExecuteOutsideAsync(executor, database, "INSERT INTO children (id, parent_id, v) VALUES (11, 1, NULL)", ddl: false);

        Assert.AreEqual(0, await CountJobRecordsAsync(database), "no job record is left");
        Assert.AreEqual(0, await CountDecisionKeysAsync(database), "no decision key is left");
    }

    /// <summary>
    /// A transaction that lost the DDL lock before it staged anything cannot stage an element on a shared
    /// table: the next holder of the lock already looked for leftovers, so an element staged now would stay
    /// in force under it. The statement is refused before it writes a job record or changes the shared
    /// schema, and the next transaction adds the element as its own.
    /// </summary>
    [TestCase(SchemaElementKind.NotNull)]
    [TestCase(SchemaElementKind.Check)]
    [TestCase(SchemaElementKind.ForeignKey)]
    [TestCase(SchemaElementKind.Index)]
    [TestCase(SchemaElementKind.Column)]
    public async Task StagingStatement_OfATransactionThatLostTheDdlLock_IsRefused_AndChangesNothing(SchemaElementKind kind)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        // A table of its own gives the transaction the DDL lock without a staged element.
        KvTransaction first = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, first, dbname, "CREATE TABLE scratch (id int64 PRIMARY KEY)");
        await LoseDdlLockAsync(first);

        long versionBefore = database.SharedSchema.SchemaVersion;

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => Ddl(executor, first, dbname, StageSql(kind)));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code);

        Assert.AreEqual(versionBefore, database.SharedSchema.SchemaVersion, "the refused statement proposed nothing to the shared schema");
        Assert.AreEqual(0, await CountJobRecordsAsync(database), "the refused statement wrote no job record");

        await database.Transactions.RollbackAsync(first);

        KvTransaction second = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, second, dbname, StageSql(kind));
        await database.Transactions.CommitAsync(second);

        await AssertEnforcedAsync(executor, database, kind, "the next transaction committed the element");

        Assert.AreEqual(0, await CountJobRecordsAsync(database), "no job record is left");
        Assert.AreEqual(0, await CountDecisionKeysAsync(database), "no decision key is left");
    }

    private static async Task ProposeNotNullAsAStagedStepAsync(
        CommandExecutor executor, DatabaseDescriptor database, TransactionSchemaOverlay owner, bool notNull)
    {
        TransactionSchemaScope.EnterStagedSteps(owner);
        await executor.Catalogs.ReplicateSetColumnNotNullAsync(database, "children", "v", notNull, constraintName: null);
    }

    /// <summary>
    /// A staged change takes several steps, and a transaction can lose the DDL lock between two of them. Each
    /// step is a delta proposed to the shared schema, and each is refused once the lock is lost. The same
    /// delta is accepted while the transaction holds the lock.
    /// </summary>
    [Test]
    public async Task StagedStep_ProposedAfterTheTransactionLostTheDdlLock_IsRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateParentAndChildAsync(executor, database);

        KvTransaction first = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, first, dbname, "CREATE TABLE scratch (id int64 PRIMARY KEY)");
        TransactionSchemaOverlay overlay = (TransactionSchemaOverlay)first.SchemaChanges!;

        await ProposeNotNullAsAStagedStepAsync(executor, database, overlay, notNull: true);
        Assert.IsTrue(database.SharedSchema.Tables["children"].Columns!.Single(c => c.Name == "v").NotNull, "a step of the lock's holder reaches the shared schema");

        await ProposeNotNullAsAStagedStepAsync(executor, database, overlay, notNull: false);
        long versionBefore = database.SharedSchema.SchemaVersion;

        await LoseDdlLockAsync(first);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(
            () => ProposeNotNullAsAStagedStepAsync(executor, database, overlay, notNull: true));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code);

        Assert.AreEqual(versionBefore, database.SharedSchema.SchemaVersion, "the refused step did not reach the shared schema");
        Assert.IsFalse(database.SharedSchema.Tables["children"].Columns!.Single(c => c.Name == "v").NotNull);

        await database.Transactions.RollbackAsync(first);
    }
}
