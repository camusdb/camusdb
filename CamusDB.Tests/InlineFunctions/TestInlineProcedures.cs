/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Extensions;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// Inline C# procedures on a single node, through SQL: <c>CREATE PROCEDURE ... LANGUAGE csharp</c> and
/// <c>CALL</c>, the arguments, the body's SQL in the statement's transaction, the calls of inline functions,
/// the one name space, the setting, the limits, the life of the compiled code, a reload, and the
/// <c>SHOW</c> statements.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestInlineProcedures : InlineFunctionTestBase
{
    private const string Transfer =
        "CREATE PROCEDURE transfer(source STRING, target STRING, amount INT64) LANGUAGE csharp AS $$\n" +
        "    if (amount is not > 0)\n" +
        "        throw new ArgumentException(\"the amount must be positive\");\n" +
        "    await Sql.Set(\"n\", source).Set(\"a\", amount).ExecuteAsync(\"UPDATE accounts SET balance = balance - @a WHERE name = @n\");\n" +
        "    await Sql.Set(\"n\", target).Set(\"a\", amount).ExecuteAsync(\"UPDATE accounts SET balance = balance + @a WHERE name = @n\");\n" +
        "    var rows = await Sql.Set(\"n\", source).QueryAsync(\"SELECT balance FROM accounts WHERE name = @n\");\n" +
        "    if (rows.Count == 1 && rows[0].GetInt64(\"balance\") < 0)\n" +
        "        throw new InvalidOperationException(\"insufficient funds in \" + source);\n" +
        "$$";

    private const string Log = "CREATE TABLE log (id OID PRIMARY KEY DEFAULT (gen_id()), line STRING)";

    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> Start(CamusDBOptions? options = null)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = options is null ? await CreateDatabase() : await CreateDatabase(options);
        await ExecDdl(executor, db, "CREATE TABLE accounts (name STRING PRIMARY KEY, balance INT64)");
        await ExecDdl(executor, db, Log);
        await ExecNonQuery(executor, db, "INSERT INTO accounts (name, balance) VALUES ('alice', 100), ('bob', 10)");
        return (db, database, executor);
    }

    private static Task<long> Balance(CommandExecutor executor, string db, string name) =>
        Number(executor, db, $"SELECT balance FROM accounts WHERE name = '{name}'");

    private static async Task<List<string>> Lines(CommandExecutor executor, string db) =>
        (await ExecQuery(executor, db, "SELECT line FROM log")).Select(row => row["line"].StrValue!).OrderBy(x => x, StringComparer.Ordinal).ToList();

    private static async Task<Dictionary<string, ColumnValue>?> Shown(CommandExecutor executor, string db, string name) =>
        (await ExecQuery(executor, db, "SHOW PROCEDURES")).SingleOrDefault(row => row["name"].StrValue == name && row["form"].Type != ColumnType.Null);

    private static CamusDBException Fails(Func<Task> action) => Assert.ThrowsAsync<CamusDBException>(async () => await action())!;

    /// <summary>A procedure that writes one line to the table <c>log</c>: the C# expression of the line, given.</summary>
    private static string Writer(string name, string parameters, string line) =>
        $"CREATE OR REPLACE PROCEDURE {name}({parameters}) LANGUAGE csharp AS $$ await Sql.Set(\"line\", {line}).ExecuteAsync(\"INSERT INTO log (line) VALUES (@line)\"); $$";

    // ── CALL ──────────────────────────────────────────────────────────────────

    [Test]
    public async Task CreateCallAndDrop()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Transfer);

        InlineProcedureDefinition record = database.Schema.Procedures["TRANSFER"];
        Assert.AreEqual("transfer", record.Name);
        Assert.AreEqual(64, record.SourceSha256.Length);
        Assert.AreEqual(0, record.Generation);
        Assert.IsNull(record.OwnerId, "authentication is off");

        Assert.AreEqual(2, await ExecNonQuery(executor, db, "CALL transfer('alice', 'bob', 30)"), "the CALL reports the rows its SQL changed");
        Assert.AreEqual(70, await Balance(executor, db, "alice"));
        Assert.AreEqual(40, await Balance(executor, db, "bob"));

        // A name in any case, parameters, and an expression as an argument.
        await ExecNonQuery(executor, db, "CALL Transfer(@from, 'bob', 5 * 2)", new() { ["@from"] = new ColumnValue(ColumnType.String, "alice") });
        Assert.AreEqual(60, await Balance(executor, db, "alice"));

        await ExecDdl(executor, db, "DROP PROCEDURE transfer");
        Assert.IsEmpty(database.Schema.Procedures);

        CamusDBException gone = Fails(() => ExecNonQuery(executor, db, "CALL transfer('alice', 'bob', 1)"));
        Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, gone.Code);
        StringAssert.Contains("'transfer'", gone.Message);

        Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, await Code(() => ExecDdl(executor, db, "DROP PROCEDURE transfer")));
        await ExecDdl(executor, db, "DROP PROCEDURE IF EXISTS transfer");
    }

    [Test]
    public async Task AThrow_FailsTheCall_AndRollsItsSqlBack()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Transfer);

        CamusDBException failed = Fails(() => ExecNonQuery(executor, db, "CALL transfer('alice', 'bob', 500)"));
        Assert.AreEqual(CamusDBErrorCodes.ProcedureFailed, failed.Code);
        StringAssert.Contains("'transfer'", failed.Message);
        StringAssert.Contains("insufficient funds in alice", failed.Message);

        Assert.AreEqual(100, await Balance(executor, db, "alice"), "both UPDATEs roll back with the CALL");
        Assert.AreEqual(10, await Balance(executor, db, "bob"));
    }

    [Test]
    public async Task AnErrorOfTheBodysSql_KeepsItsCode_AndACaughtOneStillFailsTheCall()
    {
        (string db, _, CommandExecutor executor) = await Start();

        await ExecDdl(executor, db, "CREATE PROCEDURE again() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"INSERT INTO accounts (name, balance) VALUES ('alice', 1)\"); $$");
        Assert.AreEqual(CamusDBErrorCodes.DuplicateUniqueKeyValue, await Code(() => ExecNonQuery(executor, db, "CALL again()")));

        await ExecDdl(executor, db,
            "CREATE PROCEDURE swallow() LANGUAGE csharp AS $$\n" +
            "    await Sql.ExecuteAsync(\"INSERT INTO log (line) VALUES ('before')\");\n" +
            "    try { await Sql.ExecuteAsync(\"INSERT INTO accounts (name, balance) VALUES ('alice', 1)\"); }\n" +
            "    catch (Exception) { }\n" +
            "$$");

        Assert.AreEqual(CamusDBErrorCodes.ExtensionCaughtSqlError, await Code(() => ExecNonQuery(executor, db, "CALL swallow()")));
        Assert.IsEmpty(await Lines(executor, db));
    }

    // A text that does not parse and a statement the session refuses end the work of the body as a failed
    // statement does: the writes before them belong to work that did not complete.
    [TestCase("await Sql.QueryAsync(\"SELECT (\")", CamusDBErrorCodes.SqlSyntaxError)]
    [TestCase("await Sql.ExecuteAsync(\"SELEKT 1\")", CamusDBErrorCodes.SqlSyntaxError)]
    [TestCase("await Sql.QueryAsync(\"DELETE FROM accounts WHERE name = 'bob'\")", CamusDBErrorCodes.ExtensionStatementRefused)]
    [TestCase("await Sql.ExecuteAsync(\"SELECT 1\")", CamusDBErrorCodes.ExtensionStatementRefused)]
    [TestCase("await Sql.ExecuteAsync(\"DROP TABLE accounts\")", CamusDBErrorCodes.ExtensionStatementRefused)]
    [TestCase("await Sql.ExecuteAsync(\"\")", CamusDBErrorCodes.ExtensionStatementRefused)]
    public async Task AStatementThatCannotRun_RollsTheEarlierWritesBack_AlsoWhenTheBodyCatchesTheError(string statement, string code)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        const string before = "await Sql.ExecuteAsync(\"INSERT INTO log (line) VALUES ('before')\"); ";

        await ExecDdl(executor, db, $"CREATE PROCEDURE plain() LANGUAGE csharp AS $$ {before}{statement}; $$");
        await ExecDdl(executor, db, $"CREATE PROCEDURE swallow() LANGUAGE csharp AS $$ {before}try {{ {statement}; }} catch (Exception) {{ }} $$");

        Assert.AreEqual(code, await Code(() => ExecNonQuery(executor, db, "CALL plain()")), "the error keeps its code");
        Assert.AreEqual(CamusDBErrorCodes.ExtensionCaughtSqlError, await Code(() => ExecNonQuery(executor, db, "CALL swallow()")));
        Assert.IsEmpty(await Lines(executor, db));

        // In a transaction of the client, the write of the body is staged. The transaction cannot commit it.
        KvTransaction tx = await database.Transactions.BeginAsync();
        Assert.AreEqual(CamusDBErrorCodes.ExtensionCaughtSqlError, await Code(() => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "CALL swallow()", null))));
        Assert.CatchAsync<CamusDBException>(() => database.Transactions.CommitAsync(tx));
        Assert.IsEmpty(await Lines(executor, db));
    }

    [TestCase(5, 0L, "max_buffered_result_rows")]
    [TestCase(0, 600L, "max_buffered_result_bytes")]
    public async Task AQueryOfABody_IsBounded_LikeABufferedResponse(int rows, long bytes, string setting)
    {
        (string db, _, CommandExecutor executor) = await Start(Options with { MaxBufferedResultRows = rows, MaxBufferedResultBytes = bytes });

        for (int i = 0; i < 8; i++)
            await ExecNonQuery(executor, db, $"INSERT INTO log (line) VALUES ('{new string('x', 60)}{i}')");

        const string write = "await Sql.ExecuteAsync(\"INSERT INTO accounts (name, balance) VALUES ('carol', 1)\"); ";
        await ExecDdl(executor, db, $"CREATE PROCEDURE few() LANGUAGE csharp AS $$ {write}var lines = await Sql.QueryAsync(\"SELECT line FROM log LIMIT 1\"); $$");
        await ExecDdl(executor, db, $"CREATE PROCEDURE many() LANGUAGE csharp AS $$ {write}var lines = await Sql.QueryAsync(\"SELECT line FROM log\"); $$");

        CamusDBException large = Fails(() => ExecNonQuery(executor, db, "CALL many()"));
        Assert.AreEqual(CamusDBErrorCodes.ResultSetTooLarge, large.Code);
        StringAssert.Contains(setting, large.Message);
        Assert.AreEqual(2, await Number(executor, db, "SELECT count(*) FROM accounts"), "the INSERT before the query rolls back");

        await ExecNonQuery(executor, db, "CALL few()");
        Assert.AreEqual(3, await Number(executor, db, "SELECT count(*) FROM accounts"));
    }

    [Test]
    public async Task TheSql_RunsInTheTransactionOfTheCall()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Transfer);

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "INSERT INTO accounts (name, balance) VALUES ('carol', 50)", null));
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "CALL transfer('carol', 'bob', 20)", null));

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT balance FROM accounts WHERE name = 'carol'", null));
        Assert.AreEqual(30, (await cursor.ToListAsync()).Single().Row["balance"].LongValue, "the body read and changed the row that the transaction wrote");

        await database.Transactions.RollbackAsync(tx);
        Assert.AreEqual(10, await Balance(executor, db, "bob"));
    }

    [Test]
    public async Task ABodyCannotCallAProcedure_NorRunDdl()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("inner_p", "", "\"inner\""));
        await ExecDdl(executor, db, "CREATE PROCEDURE outer_p() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"CALL inner_p()\"); $$");
        await ExecDdl(executor, db, "CREATE PROCEDURE ddl_p() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"DROP TABLE log\"); $$");

        Assert.ThrowsAsync<CamusDBException>(() => ExecNonQuery(executor, db, "CALL outer_p()"));
        Assert.ThrowsAsync<CamusDBException>(() => ExecNonQuery(executor, db, "CALL ddl_p()"));
        Assert.IsEmpty(await Lines(executor, db));
    }

    // ── arguments ─────────────────────────────────────────────────────────────

    [Test]
    public async Task AWrongArgumentCountOrType_IsRefused_BeforeTheBodyRuns()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("two", "a INT64, b STRING", "a + b"));
        long compiled = executor.InlineFunctions.Compilations;

        foreach (string call in new[] { "CALL two()", "CALL two(1)", "CALL two(1, 'x', 2)" })
        {
            CamusDBException count = Fails(() => ExecNonQuery(executor, db, call));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, count.Code, call);
            StringAssert.Contains("expects 2 argument(s)", count.Message);
        }

        // The count decides alone: no argument is evaluated.
        CamusDBException surplus = Fails(() => ExecNonQuery(executor, db, "CALL two(1, 'x', no_such_function(1))"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, surplus.Code, surplus.Message);
        StringAssert.Contains("expects 2 argument(s) but received 3", surplus.Message);

        CamusDBException type = Fails(() => ExecNonQuery(executor, db, "CALL two('x', 'y')"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, type.Code);
        StringAssert.Contains("argument 1 (a)", type.Message);

        Assert.AreEqual(compiled, executor.InlineFunctions.Compilations, "a refused call compiles nothing");
        Assert.IsEmpty(await Lines(executor, db));

        await ExecNonQuery(executor, db, "CALL two(1, 'x')");
        CollectionAssert.AreEqual(new[] { "1x" }, await Lines(executor, db));
    }

    [Test]
    public async Task EachParameter_IsANullableLocal_AndNullArrivesAsNull()
    {
        (string db, _, CommandExecutor executor) = await Start();

        await ExecDdl(executor, db, Writer("kinds",
            "s STRING, n INT64, f FLOAT64, b BOOL, d DATETIME, u UUID, xs ARRAY(INT64)",
            "string.Join(\"|\", s ?? \"-\", n?.ToString() ?? \"-\", f?.ToString(CultureInfo.InvariantCulture) ?? \"-\", b?.ToString() ?? \"-\", " +
            "d?.Year.ToString() ?? \"-\", u is null ? \"-\" : \"uuid\", xs is null ? \"-\" : string.Join(\",\", xs.Select(x => x?.ToString() ?? \"null\")))"));

        await ExecNonQuery(executor, db, "CALL kinds(NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
        await ExecNonQuery(executor, db,
            "CALL kinds('a', 2, 3, true, CAST('2024-05-06T07:08:09Z' AS DATETIME), CAST('00000000-0000-0000-0000-000000000001' AS UUID), ARRAY[1, NULL, 3])");

        CollectionAssert.AreEqual(new[] { "-|-|-|-|-|-|-", "a|2|3|True|2024|uuid|1,null,3" }, await Lines(executor, db),
            "an integer argument of a FLOAT64 parameter converts as in a function call");
    }

    // ── functions in a body ───────────────────────────────────────────────────

    [Test]
    public async Task ABodyCallsAnInlineFunction_AndAReplaceOfItTakesEffectAtTheNextCall()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Slugify);
        await ExecDdl(executor, db, Writer("note", "title STRING", "slugify(title) + \"/\" + ProcedureName"));

        await ExecNonQuery(executor, db, "CALL note('A B')");
        CollectionAssert.AreEqual(new[] { "a-b/note" }, await Lines(executor, db));
        long compiled = executor.InlineFunctions.Compilations;

        await ExecDdl(executor, db, "CREATE OR REPLACE FUNCTION slugify(s STRING) RETURNS STRING LANGUAGE csharp AS $$ return \"v2:\" + s; $$");
        await ExecNonQuery(executor, db, "CALL note('A B')");
        CollectionAssert.AreEqual(new[] { "a-b/note", "v2:A B/note" }, await Lines(executor, db));

        // The compile of CREATE OR REPLACE, and the one of the new function at its first call. The
        // procedure has the same source and the same signatures, so its code stays.
        Assert.AreEqual(compiled + 2, executor.InlineFunctions.Compilations, "the procedure is not compiled again");
    }

    [Test]
    public async Task DropFunction_ThatABodyCalls_IsRefused_AndSoIsAChangeOfItsTypes()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Slugify);
        await ExecDdl(executor, db, Writer("note", "title STRING", "slugify(title)"));

        CamusDBException dropped = Fails(() => ExecDdl(executor, db, "DROP FUNCTION slugify"));
        Assert.AreEqual(CamusDBErrorCodes.FunctionHasDependents, dropped.Code);
        StringAssert.Contains("procedure note", dropped.Message);

        Assert.AreEqual(CamusDBErrorCodes.FunctionHasDependents, await Code(() => ExecDdl(executor, db,
            "CREATE OR REPLACE FUNCTION slugify(s STRING) RETURNS INT64 LANGUAGE csharp AS $$ return s.Length; $$")));

        await ExecNonQuery(executor, db, "CALL note('A B')");
        CollectionAssert.AreEqual(new[] { "a-b" }, await Lines(executor, db));

        // A body that does not name the function leaves it free.
        await ExecDdl(executor, db, Writer("note", "title STRING", "title"));
        await ExecDdl(executor, db, "DROP FUNCTION slugify");
        await ExecNonQuery(executor, db, "CALL note('A B')");
        CollectionAssert.AreEqual(new[] { "A B", "a-b" }, await Lines(executor, db));
    }

    [Test]
    public async Task AFunctionThatOnlyTheSqlOfABodyCalls_CannotBeDropped_NorChangeItsTypes()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, "CREATE FUNCTION helper(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n + 1; $$");
        await ExecDdl(executor, db,
            "CREATE PROCEDURE note() LANGUAGE csharp AS $$\n" +
            "    var rows = await Sql.QueryAsync(\"SELECT Helper(1) AS n\");\n" +
            "    await Sql.Set(\"line\", rows[0].GetInt64(\"n\").ToString()).ExecuteAsync(\"INSERT INTO log (line) VALUES (@line)\");\n" +
            "$$");

        await ExecNonQuery(executor, db, "CALL note()");

        // After a reload too: the record names the function.
        foreach (CommandExecutor engine in new[] { executor, CreateCommandExecutor() })
        {
            CamusDBException dropped = Fails(() => ExecDdl(engine, db, "DROP FUNCTION helper"));
            Assert.AreEqual(CamusDBErrorCodes.FunctionHasDependents, dropped.Code);
            Assert.AreEqual(1, dropped.Message.Split("procedure note").Length - 1, dropped.Message);
        }

        Assert.AreEqual(CamusDBErrorCodes.FunctionHasDependents, await Code(() => ExecDdl(executor, db,
            "CREATE OR REPLACE FUNCTION helper(s STRING) RETURNS INT64 LANGUAGE csharp AS $$ return s.Length; $$")));

        await ExecDdl(executor, db, "CREATE OR REPLACE FUNCTION helper(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n + 10; $$");
        await ExecNonQuery(executor, db, "CALL note()");
        CollectionAssert.AreEqual(new[] { "11", "2" }, await Lines(executor, db));

        await ExecDdl(executor, db, Writer("note", "", "\"none\""));
        await ExecDdl(executor, db, "DROP FUNCTION helper");
        Assert.IsEmpty(database.Schema.Functions);
    }

    [Test]
    public async Task AFunctionThatIsCreatedAfterTheProcedure_IsADependencyOfItsSql()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, "CREATE PROCEDURE note() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"INSERT INTO log (line) VALUES (later('x'))\"); $$");
        Assert.ThrowsAsync<CamusDBException>(() => ExecNonQuery(executor, db, "CALL note()"));

        await ExecDdl(executor, db, "CREATE FUNCTION later(s STRING) RETURNS STRING LANGUAGE csharp AS $$ return s + s; $$");
        await ExecNonQuery(executor, db, "CALL note()");
        CollectionAssert.AreEqual(new[] { "xx" }, await Lines(executor, db));
        Assert.AreEqual(CamusDBErrorCodes.FunctionHasDependents, await Code(() => ExecDdl(executor, db, "DROP FUNCTION later")));
    }

    [Test]
    public async Task AnExtension_WithAFunctionThatTheSqlOfABodyCalls_CannotBeDropped()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabaseWithGood(WithExtensions("Fixture.Good"));
        await ExecDdl(executor, db, "CREATE PROCEDURE note() LANGUAGE csharp AS $$ var rows = await Sql.QueryAsync(\"SELECT fx_add(1, 2)\"); $$");

        CamusDBException refused = Fails(() => ExecDdl(executor, db, "DROP EXTENSION good"));
        StringAssert.Contains("procedure note", refused.Message);

        await ExecDdl(executor, db, "DROP PROCEDURE note");
        await ExecDdl(executor, db, "DROP EXTENSION good");
    }

    /// <summary>
    /// The check of <c>DROP FUNCTION</c> runs under the schema lock, so it reads the names that the record of a
    /// procedure holds and not the body.
    /// </summary>
    [Test]
    public void TheDependencyCheck_ReadsTheRecord_AndNotTheBody()
    {
        Schema schema = new();
        schema.ProcedureCatalog.Publish(new Dictionary<string, InlineProcedureDefinition>(StringComparer.OrdinalIgnoreCase)
        {
            ["by_code"] = new() { Name = "by_code", Source = "}} no C#", CalledFunctions = ["slugify"] },
            ["by_sql"] = new() { Name = "by_sql", Source = "}} no C#", SqlFunctions = ["slugify"] },
            ["by_both"] = new() { Name = "by_both", Source = "}} no C#", CalledFunctions = ["slugify"], SqlFunctions = ["slugify"] },
            ["by_none"] = new() { Name = "by_none", Source = "var s = slugify(\"a\");" },
        });

        List<string> callers = ExtensionDependencyFinder.FindCallers(schema, "Slugify", _ => throw new InvalidOperationException("nothing to parse"));
        CollectionAssert.AreEquivalent(new[] { "procedure by_code", "procedure by_sql", "procedure by_both" }, callers);
    }

    [Test]
    public async Task AFunctionWithTheNameOfAClassOrAParameter_DoesNotChangeABody()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("note", "title STRING", "Math.Abs(-3) + title"));
        await ExecNonQuery(executor, db, "CALL note('a')");

        // C# is case-sensitive: the body names the class Math, and no function of the body is called so.
        await ExecDdl(executor, db, "CREATE FUNCTION Math(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n; $$");
        await ExecDdl(executor, db, "CREATE FUNCTION title(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n; $$");

        await ExecNonQuery(executor, db, "CALL note('b')");
        CollectionAssert.AreEqual(new[] { "3a", "3b" }, await Lines(executor, db));

        await ExecDdl(executor, db, "DROP FUNCTION title");
    }

    [Test]
    public async Task ADropOfAFunction_RacingACreateThatCallsIt_NeverLeavesADanglingCall()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Slugify);

        for (int i = 0; i < 12; i++)
        {
            string name = "note" + i;

            // The compile of the procedure takes longer than the drop. A short wait in some of the rounds
            // puts the drop at different points of it.
            Task create = ExecDdl(executor, db, Writer(name, "title STRING", $"slugify(title) + {i}"));

            if (i % 3 > 0)
                await Task.Delay(i);

            Task drop = ExecDdl(executor, db, "DROP FUNCTION slugify");

            try { await create; } catch (CamusDBException) { }
            try { await drop; } catch (CamusDBException) { }

            bool dropped = !database.Schema.Functions.ContainsKey("slugify");
            bool created = database.Schema.Procedures.ContainsKey(name);

            Assert.IsFalse(dropped && created, $"round {i}: the function was dropped while procedure {name} calls it");

            if (created)
                await ExecDdl(executor, db, "DROP PROCEDURE " + name);

            if (dropped)
                await ExecDdl(executor, db, Slugify);
        }
    }

    // ── CREATE OR REPLACE ─────────────────────────────────────────────────────

    [Test]
    public async Task CreateOrReplace_ChangesTheBodyAndTheParameters_AndKeepsTheProcedure()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("note", "", "\"one\""));
        InlineProcedureDefinition first = database.Schema.Procedures["note"];

        Assert.AreEqual(CamusDBErrorCodes.ProcedureAlreadyExists, await Code(() => ExecDdl(executor, db,
            "CREATE PROCEDURE note() LANGUAGE csharp AS $$ return; $$")));
        Assert.AreEqual(409, CamusDBErrorCodes.GetHttpStatus(CamusDBErrorCodes.ProcedureAlreadyExists));

        await ExecNonQuery(executor, db, "CALL note()");
        await ExecDdl(executor, db, Writer("note", "n INT64", "\"two\" + n"));

        InlineProcedureDefinition second = database.Schema.Procedures["note"];
        Assert.AreEqual(first.CreatedAt, second.CreatedAt, "it is the same procedure");
        Assert.AreEqual(1, second.Generation);

        // Nothing in the schema can call a procedure, so the parameters can change.
        await ExecNonQuery(executor, db, "CALL note(5)");
        CollectionAssert.AreEqual(new[] { "one", "two5" }, await Lines(executor, db));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, await Code(() => ExecNonQuery(executor, db, "CALL note()")));
    }

    [Test]
    public async Task ARefusedBody_NeverReachesTheSchema()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        long version = database.Schema.SchemaVersion;

        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionRefused, await Code(() => ExecDdl(executor, db,
            "CREATE PROCEDURE p() LANGUAGE csharp AS $$ System.IO.File.Delete(\"x\"); $$")));
        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionCompileFailed, await Code(() => ExecDdl(executor, db,
            "CREATE PROCEDURE p() LANGUAGE csharp AS $$ return 1; $$")), "a procedure returns nothing");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, await Code(() => ExecDdl(executor, db,
            "CREATE PROCEDURE p() LANGUAGE plpgsql AS $$ BEGIN END $$")));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, await Code(() => ExecDdl(executor, db,
            "CREATE PROCEDURE a.b() LANGUAGE csharp AS $$ return; $$")), "a procedure name is a plain identifier");

        foreach (string parameters in new[] { "Sql STRING", "ProcedureName STRING", "await STRING", "a INT64, a STRING", "class STRING" })
        {
            CamusDBException name = Fails(() => ExecDdl(executor, db, $"CREATE PROCEDURE p({parameters}) LANGUAGE csharp AS $$ return; $$"));
            TestContext.Out.WriteLine(name.Message);
            Assert.AreEqual(CamusDBErrorCodes.InlineFunctionRefused, name.Code, parameters);
        }

        Assert.AreEqual(version, database.Schema.SchemaVersion, "a refused body proposes nothing");
        Assert.IsEmpty(database.Schema.Procedures);
    }

    // ── one name space ────────────────────────────────────────────────────────

    [Test]
    public async Task OneNameSpace_WithBuiltInsFunctionsAndExtensions()
    {
        (string db, _, CommandExecutor executor) = await Start(WithExtensions("Fixture.Good"));
        await ExecDdl(executor, db, Slugify);

        // fx_transfer and fx_slugify are members of an extension that this node loads and no database installed.
        foreach (string taken in new[] { "upper", "count", "generate_series", "nextval", "slugify", "SLUGIFY", "fx_slugify", "fx_transfer" })
        {
            CamusDBException collision = Fails(() => ExecDdl(executor, db, $"CREATE PROCEDURE {taken}() LANGUAGE csharp AS $$ return; $$"));
            Assert.AreEqual(CamusDBErrorCodes.ProcedureAlreadyExists, collision.Code, taken);
        }

        await ExecDdl(executor, db, Writer("note", "", "\"x\""));

        CamusDBException function = Fails(() => ExecDdl(executor, db, "CREATE FUNCTION Note() RETURNS INT64 LANGUAGE csharp AS $$ return 1; $$"));
        Assert.AreEqual(CamusDBErrorCodes.FunctionAlreadyExists, function.Code);
        StringAssert.Contains("procedure", function.Message);

        // An expression never reaches a procedure.
        StringAssert.Contains("Function not found", Fails(() => ExecQuery(executor, db, "SELECT note()")).Message);
        Assert.IsEmpty(await Lines(executor, db));
    }

    [Test]
    public async Task AnExtension_CannotBringANameAnInlineProcedureHas()
    {
        // The engine that creates the procedures loads no extension. The other engine, on the same storage,
        // loads it and tries to install it. The rule holds over the replicated records.
        (string db, _, CommandExecutor plain) = await Start();
        CommandExecutor withGood = CreateCommandExecutor(WithExtensions("Fixture.Good"));

        foreach (string member in new[] { "fx_slugify", "fx_transfer" })
        {
            await ExecDdl(withGood, db, "DROP PROCEDURE IF EXISTS fx_slugify");
            await ExecDdl(plain, db, $"CREATE PROCEDURE {member}() LANGUAGE csharp AS $$ return; $$");
            withGood = CreateCommandExecutor(WithExtensions("Fixture.Good"));

            CamusDBException conflict = Fails(() => ExecDdl(withGood, db, "CREATE EXTENSION good"));
            Assert.AreEqual(CamusDBErrorCodes.ExtensionMemberConflict, conflict.Code, member);
            StringAssert.Contains(member, conflict.Message);
        }

        await ExecDdl(withGood, db, "DROP PROCEDURE fx_transfer");
        await ExecDdl(withGood, db, "CREATE EXTENSION good");
        await ExecNonQuery(withGood, db, "CALL fx_transfer('alice', 'bob', 1)");
        Assert.AreEqual(99, await Balance(withGood, db, "alice"));
    }

    [Test]
    public async Task AProcedureOfAnExtension_CannotBeDroppedReplacedOrShownAsASource()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabaseWithGood(WithExtensions("Fixture.Good"));

        foreach (string sql in new[] { "DROP PROCEDURE fx_noop", "DROP PROCEDURE IF EXISTS fx_noop", "ALTER PROCEDURE fx_noop OWNER TO someone" })
        {
            CamusDBException refused = Fails(() => ExecDdl(executor, db, sql));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused.Code, sql);
            StringAssert.Contains("extension 'good'", refused.Message);
        }

        Assert.AreEqual(CamusDBErrorCodes.ProcedureAlreadyExists, await Code(() => ExecDdl(executor, db,
            "CREATE OR REPLACE PROCEDURE fx_noop() LANGUAGE csharp AS $$ return; $$")));

        CamusDBException shown = Fails(() => ExecQuery(executor, db, "SHOW CREATE PROCEDURE fx_noop"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, shown.Code);
        StringAssert.Contains("extension 'good'", shown.Message);

        Assert.AreEqual(0, await ExecNonQuery(executor, db, "CALL fx_noop()"));
    }

    // ── limits and the setting ────────────────────────────────────────────────

    [Test]
    public async Task ACallOverItsBudget_IsStopped_AndTheNextCallRuns()
    {
        (string db, _, CommandExecutor executor) = await Start(Options with { InlineFunctionCallTimeoutMs = 100 });

        await ExecDdl(executor, db,
            "CREATE PROCEDURE spin(n INT64) LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"INSERT INTO log (line) VALUES ('x')\"); while (n > 0) { } $$");

        CamusDBException stopped = Fails(() => ExecNonQuery(executor, db, "CALL spin(1)"));
        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionBudgetExceeded, stopped.Code);
        StringAssert.Contains("Procedure 'spin'", stopped.Message);
        Assert.IsEmpty(await Lines(executor, db), "the row rolls back with the CALL");

        Assert.AreEqual(1, await ExecNonQuery(executor, db, "CALL spin(0)"));
    }

    [Test]
    public async Task TheSettingOff_RefusesCreate_AndAnExistingProcedureStillRunsAfterAReload()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Transfer);

        CommandExecutor off = CreateCommandExecutor(Options with { InlineFunctionsEnabled = false, InlineTriggersEnabled = false, InlineProceduresEnabled = false });
        await ExecNonQuery(off, db, "CALL transfer('alice', 'bob', 1)");
        Assert.AreEqual(99, await Balance(off, db, "alice"));

        foreach (string create in new[] { "CREATE", "CREATE OR REPLACE" })
        {
            CamusDBException disabled = Fails(() => ExecDdl(off, db, create + " PROCEDURE transfer() LANGUAGE csharp AS $$ return; $$"));
            Assert.AreEqual(CamusDBErrorCodes.InlineFunctionsDisabled, disabled.Code);
            StringAssert.Contains("inline_procedures_enabled", disabled.Message);
        }

        // A drop needs no compiler.
        await ExecDdl(off, db, "DROP PROCEDURE transfer");
    }

    [Test]
    public async Task TheSettingOfFunctions_DoesNotEnableProcedures()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase(CamusDBOptions.Default with { InlineFunctionsEnabled = true, InlineTriggersEnabled = true });

        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionsDisabled, await Code(() => ExecDdl(executor, db,
            "CREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$")));

        (string other, _, CommandExecutor procedures) = await CreateDatabase(CamusDBOptions.Default with { InlineProceduresEnabled = true });
        await ExecDdl(procedures, other, "CREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$");
        await ExecNonQuery(procedures, other, "CALL p()");
        Assert.AreEqual(CamusDBErrorCodes.InlineFunctionsDisabled, await Code(() => ExecDdl(procedures, other, Slugify)));
    }

    [Test]
    public async Task TheNumberOfProceduresInADatabase_IsLimited_ApartFromTheFunctions()
    {
        (string db, _, CommandExecutor executor) = await Start(Options with { MaxInlineFunctionsPerDatabase = 1 });
        await ExecDdl(executor, db, Slugify);
        await ExecDdl(executor, db, Writer("one", "", "\"1\""));

        CamusDBException full = Fails(() => ExecDdl(executor, db, Writer("two", "", "\"2\"")));
        Assert.AreEqual(CamusDBErrorCodes.SchemaLimitExceeded, full.Code);
        StringAssert.Contains("max_inline_functions_per_database", full.Message);

        // A replace is not one more procedure.
        await ExecDdl(executor, db, Writer("one", "", "\"11\""));
    }

    // ── the life of the compiled code ─────────────────────────────────────────

    [Test]
    public async Task ANodeCompilesAtTheFirstCall_AndKeepsTheCode()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("note", "", "\"a\""));
        long created = executor.InlineFunctions.Compilations;
        Assert.AreEqual("not compiled", (await Shown(executor, db, "note"))!["state"].StrValue, "CREATE compiles to check the body, and keeps nothing");

        await ExecNonQuery(executor, db, "CALL note()");
        await ExecNonQuery(executor, db, "CALL note()");
        Assert.AreEqual(created + 1, executor.InlineFunctions.Compilations, "the second call reuses the code");
        Assert.AreEqual("compiled", (await Shown(executor, db, "note"))!["state"].StrValue);

        // Another procedure has no effect on this one.
        await ExecDdl(executor, db, Writer("other", "", "\"b\""));
        await ExecNonQuery(executor, db, "CALL note()");
        Assert.AreEqual(created + 2, executor.InlineFunctions.Compilations, "only the check of the new body compiled");
    }

    [Test]
    public async Task CallsAtTheSameTime_ShareOneCompile()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("note", "n INT64", "\"n\" + n"));
        long created = executor.InlineFunctions.Compilations;

        await Task.WhenAll(Enumerable.Range(0, 8).Select(i => Task.Run(() => ExecNonQuery(executor, db, $"CALL note({i})"))));

        Assert.AreEqual(created + 1, executor.InlineFunctions.Compilations);
        Assert.AreEqual(8, (await Lines(executor, db)).Count);
    }

    /// <summary>
    /// A drop, a replace and the close of the database each give the code back: the runtime stops to list it
    /// as loaded, and the garbage collector takes its load context.
    /// </summary>
    [TestCase("DROP PROCEDURE note")]
    [TestCase("CREATE OR REPLACE PROCEDURE note() LANGUAGE csharp AS $$ return; $$")]
    [TestCase(null)]
    public async Task TheCode_LeavesTheProcess_AfterADropAReplaceOrAClose(string? statement)
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("note", "", "\"a\""));
        WeakReference code = await CallAndWatch(executor, db);
        Assert.IsTrue(code.IsAlive);

        if (statement is null)
            await executor.CloseDatabase(new CloseDatabaseTicket(db));
        else
            await ExecDdl(executor, db, statement);

        for (int i = 0; i < 50 && code.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(20);
        }

        Assert.IsFalse(code.IsAlive, "the load context is collected");
        CollectionAssert.IsEmpty(executor.InlineFunctions.Unloading(procedures: true));
        CollectionAssert.AreEqual(new[] { "a" }, await Lines(executor, db));
    }

    /// <summary>
    /// The code of a function that was replaced leaves the process while a procedure that called it stays
    /// loaded and nobody calls it again.
    /// </summary>
    [Test]
    public async Task AnIdleProcedure_KeepsNoCodeOfAReplacedFunction()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Slugify);
        await ExecDdl(executor, db, Writer("note", "title STRING", "slugify(title)"));
        await ExecNonQuery(executor, db, "CALL note('A B')");

        await ExecDdl(executor, db, "CREATE OR REPLACE FUNCTION slugify(s STRING) RETURNS STRING LANGUAGE csharp AS $$ return \"v2:\" + s; $$");

        for (int i = 0; i < 50 && executor.InlineFunctions.Unloading(procedures: false).Any(); i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(20);
        }

        Assert.AreEqual("slugify", (await ExecQuery(executor, db, "SHOW FUNCTIONS")).Single()["name"].StrValue, "no row of old code that is still loaded");
        Assert.AreEqual("compiled", (await Shown(executor, db, "note"))!["state"].StrValue, "the procedure kept its own code");

        await ExecNonQuery(executor, db, "CALL note('A B')");
        CollectionAssert.AreEqual(new[] { "a-b", "v2:A B" }, await Lines(executor, db));
    }

    /// <summary>Calls the procedure, and returns a weak reference to the load context that its class is in.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference> CallAndWatch(CommandExecutor executor, string db)
    {
        List<System.Runtime.Loader.AssemblyLoadContext> before = InlineContexts().ToList();
        await ExecNonQuery(executor, db, "CALL note()");
        return new WeakReference(InlineContexts().Single(c => !before.Contains(c)));
    }

    private static IEnumerable<System.Runtime.Loader.AssemblyLoadContext> InlineContexts() =>
        System.Runtime.Loader.AssemblyLoadContext.All.Where(c => c is InlineFunctionLoadContext);

    // ── persistence ───────────────────────────────────────────────────────────

    [Test]
    public async Task Procedures_SurviveAReload()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Transfer);

        CommandExecutor reloaded = CreateCommandExecutor();
        Assert.AreEqual("not compiled", (await Shown(reloaded, db, "transfer"))!["state"].StrValue, "the load compiles nothing");
        await ExecNonQuery(reloaded, db, "CALL transfer('alice', 'bob', 1)");
        Assert.AreEqual(99, await Balance(reloaded, db, "alice"), "the create was persisted");

        await ExecDdl(executor, db, "CREATE OR REPLACE PROCEDURE transfer() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"UPDATE accounts SET balance = 0 WHERE name = 'alice'\"); $$");
        reloaded = CreateCommandExecutor();
        Assert.AreEqual(1, (await Shown(reloaded, db, "transfer"))!["generation"].LongValue);
        await ExecNonQuery(reloaded, db, "CALL transfer()");
        Assert.AreEqual(0, await Balance(reloaded, db, "alice"), "the replace was persisted");

        await ExecDdl(executor, db, "DROP PROCEDURE transfer");
        reloaded = CreateCommandExecutor();
        Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, await Code(() => ExecNonQuery(reloaded, db, "CALL transfer()")));
    }

    [Test]
    public async Task AProcedureBelongsToOneDatabase()
    {
        (string db, _, CommandExecutor executor) = await Start();
        (string other, _, _) = await CreateDatabaseWith(executor);
        await ExecDdl(executor, db, Writer("note", "", "\"a\""));

        Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, await Code(() => ExecNonQuery(executor, other, "CALL note()")));
        Assert.IsEmpty(await ExecQuery(executor, other, "SHOW PROCEDURES"));
    }

    [Test]
    public async Task DroppingTheDatabase_RemovesItsProcedureRecords()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Transfer);

        string prefix = MetaKeys.ProcedureKeyPrefix(database.Id);
        Assert.AreEqual(1, await CountKeys(database, prefix), "the record is in the meta bucket of the database");

        await executor.DropDatabase(new DropDatabaseTicket(db, ifExists: false, force: true));
        Assert.AreEqual(0, await CountKeys(database, prefix));
    }

    private async Task<int> CountKeys(DatabaseDescriptor database, string prefix)
    {
        int count = 0;

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in TestNode!.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, MetaKeys.MetaBucketPrefix(database.Id), null, true, null, true, 512,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, default))
        {
            if (entry.Value is not null && key.StartsWith(prefix, StringComparison.Ordinal))
                count++;
        }

        return count;
    }

    [Test]
    public async Task ADeltaDeliveredTwice_ChangesNothing()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("note", "", "\"a\""));

        InlineProcedureDefinition record = database.Schema.Procedures["note"];

        // The same record again is the same delta again: no error, no new record.
        InlineProcedureDeltaApplier.ApplyCreateProcedure(database.Schema, new SchemaProcedurePayload { Procedure = record });
        Assert.AreSame(record, database.Schema.Procedures["note"]);

        // A drop for a procedure with another creation time is a drop of another procedure.
        InlineProcedureDeltaApplier.ApplyDropProcedure(
            database.Schema, new SchemaDropProcedurePayload { ProcedureName = "note", CreatedAt = new HLCTimestamp(1, record.CreatedAt.L + 999, 7) });
        Assert.IsTrue(database.Schema.Procedures.ContainsKey("note"));

        // A replace proposed against a generation that is no longer current is a no-op.
        InlineProcedureDefinition stale = new()
        {
            Name = "note", Source = "return;", SourceSha256 = "x", CreatedAt = record.CreatedAt, Generation = 6,
        };

        InlineProcedureDeltaApplier.ApplyReplaceProcedure(database.Schema, new SchemaProcedurePayload { Procedure = stale, FromGeneration = 5 });
        Assert.AreSame(record, database.Schema.Procedures["note"]);

        await ExecNonQuery(executor, db, "CALL note()");
        CollectionAssert.AreEqual(new[] { "a" }, await Lines(executor, db));
    }

    // ── SHOW ──────────────────────────────────────────────────────────────────

    [Test]
    public async Task ShowProcedures_AndShowCreateProcedure_RoundTrip()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabaseWithGood(WithExtensions("Fixture.Good"));
        (string copy, _, _) = await CreateDatabaseWith(executor);
        await ExecDdl(executor, db, Log);
        await ExecDdl(executor, copy, Log);

        // A body that holds the plain dollar quote, a semicolon, quotes and a line break.
        const string body = " string quote = \"$$\";\n    await Sql.Set(\"l\", s + quote + ';' + '\\'' + n).ExecuteAsync(\"INSERT INTO log (line) VALUES (@l)\"); ";
        await ExecDdl(executor, db, "CREATE PROCEDURE a_odd(s STRING, n INT64) LANGUAGE csharp AS $body$" + body + "$body$");

        List<Dictionary<string, ColumnValue>> all = await ExecQuery(executor, db, "SHOW PROCEDURES");
        CollectionAssert.AreEqual(new[] { "a_odd", "fx_noop", "fx_swallow", "fx_transfer" }, all.Select(r => r["name"].StrValue).ToArray());

        Dictionary<string, ColumnValue> inline = all[0];
        Assert.AreEqual("s STRING, n INT64", inline["arguments"].StrValue);
        Assert.AreEqual("csharp", inline["form"].StrValue);
        Assert.AreEqual(ColumnType.Null, inline["extension"].Type);
        Assert.AreEqual(ColumnType.Null, inline["owner"].Type);
        Assert.AreEqual(0, inline["generation"].LongValue);
        Assert.AreEqual(64, inline["source_sha256"].StrValue!.Length);
        Assert.AreEqual("not compiled", inline["state"].StrValue);

        Dictionary<string, ColumnValue> dll = all[3];
        Assert.AreEqual("extension", dll["form"].StrValue);
        Assert.AreEqual("good", dll["extension"].StrValue);
        Assert.AreEqual(ColumnType.Null, dll["source_sha256"].Type);

        Dictionary<string, ColumnValue> shown = (await ExecQuery(executor, db, "SHOW CREATE PROCEDURE a_odd")).Single();
        Assert.AreEqual("a_odd", shown["procedure"].StrValue);
        string create = shown["create procedure"].StrValue!;
        StringAssert.DoesNotContain("AS $$", create, "a body with $$ needs a tagged quote");
        StringAssert.Contains(body, create, "the body is shown exactly as written");

        // The statement SHOW CREATE gives creates the same procedure elsewhere.
        await ExecDdl(executor, copy, create);
        await ExecNonQuery(executor, copy, "CALL a_odd('a', 5)");
        CollectionAssert.AreEqual(new[] { "a$$;'5" }, await Lines(executor, copy));
        Assert.AreEqual(create, (await ExecQuery(executor, copy, "SHOW CREATE PROCEDURE a_odd")).Single()["create procedure"].StrValue);

        Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, await Code(() => ExecQuery(executor, db, "SHOW CREATE PROCEDURE nope")));
    }

    [Test]
    public async Task AQuotedKeyword_IsANameForEveryStatement()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, "CREATE PROCEDURE `order`(line STRING) LANGUAGE csharp AS $$ await Sql.Set(\"l\", line + ProcedureName).ExecuteAsync(\"INSERT INTO log (line) VALUES (@l)\"); $$");

        await ExecNonQuery(executor, db, "CALL `order`('a ')");
        await ExecNonQuery(executor, db, "CALL `ORDER`('b ')");
        CollectionAssert.AreEqual(new[] { "a order", "b order" }, await Lines(executor, db));

        string create = (await ExecQuery(executor, db, "SHOW CREATE PROCEDURE `order`")).Single()["create procedure"].StrValue!;
        await ExecDdl(executor, db, "DROP PROCEDURE `order`");
        Assert.IsEmpty(database.Schema.Procedures);

        await ExecDdl(executor, db, create);
        await ExecNonQuery(executor, db, "CALL `order`('c ')");
        Assert.AreEqual(3, (await Lines(executor, db)).Count);
    }

    [Test]
    public async Task ADroppedProcedureThatIsStillLoaded_IsListedWithTheProcedures_AndNotWithTheFunctions()
    {
        (string db, _, CommandExecutor executor) = await Start();
        await ExecDdl(executor, db, Writer("note", "", "\"a\""));
        await ExecNonQuery(executor, db, "CALL note()");

        // A reference to the load context keeps the code in the process.
        List<System.Runtime.Loader.AssemblyLoadContext> held = InlineContexts().ToList();
        await ExecDdl(executor, db, "DROP PROCEDURE note");

        Dictionary<string, ColumnValue> row = (await ExecQuery(executor, db, "SHOW PROCEDURES")).Single();
        Assert.AreEqual("note", row["name"].StrValue);
        Assert.AreEqual("unloading", row["state"].StrValue);
        Assert.AreEqual(ColumnType.Null, row["form"].Type);
        Assert.IsEmpty(await ExecQuery(executor, db, "SHOW FUNCTIONS"));

        GC.KeepAlive(held);
    }
}
