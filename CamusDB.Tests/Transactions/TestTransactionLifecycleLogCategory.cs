/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;
using CamusDB.Tests.CommandsExecutor;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// The per-transaction "committed" / "rolled back" Debug lines go to their own logger category, so a
/// host can keep the rest of the engine's Debug output without one line per transaction.
///
/// <para>The engine-level case drives the real path the host uses — a <see cref="CommandExecutor"/>
/// given a transaction logger, which hands it to every database it opens — so a break anywhere in
/// that wiring sends the lines back to the main logger and fails here. The manager-level case pins the
/// fallback: a caller that supplies no dedicated logger still gets the lines on its main logger.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestTransactionLifecycleLogCategory : BaseTest
{
    private CapturingLogger<ICamusDB> mainLogger = null!;

    private CapturingLogger<KvTransactionsManager> transactionLogger = null!;

    [SetUp]
    public void CreateLoggers()
    {
        mainLogger = new();
        transactionLogger = new();
    }

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(mainLogger);
        return new(validator, catalogsManager, mainLogger, options,
                   sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false,
                   transactionLogger: transactionLogger);
    }

    [Test]
    public async Task CommitAndRollbackLinesGoToTheTransactionLogger()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        DatabaseDescriptor database = await executor.OpenDatabase(db);

        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, "CREATE TABLE t (id int64 PRIMARY KEY NOT NULL, v string NULL)", null));
        await database.Transactions.CommitAsync(ddl);

        KvTransaction committed = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(committed, db, "INSERT INTO t (id, v) VALUES (1, 'a')", null));
        await database.Transactions.CommitAsync(committed);

        KvTransaction rolledBack = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(rolledBack, db, "INSERT INTO t (id, v) VALUES (2, 'b')", null));
        await database.Transactions.RollbackAsync(rolledBack);

        Assert.That(transactionLogger.Messages,
            Has.Some.StartsWith($"Transaction committed: tx={committed.UniqueId} in "));
        Assert.That(transactionLogger.Messages,
            Has.Some.StartsWith($"Transaction rolled back: tx={rolledBack.UniqueId} in "));

        Assert.That(mainLogger.Messages.Where(IsLifecycleLine), Is.Empty,
            "a commit or rollback line reached the main logger, so the engine did not hand its databases the transaction logger");
    }

    [Test]
    public async Task WithoutATransactionLoggerTheLinesStayOnTheMainLogger()
    {
        using KvTransactionsManager manager = new(TestNode!.Kahuna, Options, logger: mainLogger);

        KvTransaction committed = await manager.BeginAsync();
        await manager.CommitAsync(committed);

        KvTransaction rolledBack = await manager.BeginAsync();
        await manager.RollbackAsync(rolledBack);

        Assert.That(mainLogger.Messages, Has.Some.StartsWith($"Transaction committed: tx={committed.UniqueId} in "));
        Assert.That(mainLogger.Messages, Has.Some.StartsWith($"Transaction rolled back: tx={rolledBack.UniqueId} in "));
        Assert.That(transactionLogger.Messages, Is.Empty);
    }

    private static bool IsLifecycleLine(string message) =>
        message.StartsWith("Transaction committed: tx=", StringComparison.Ordinal) ||
        message.StartsWith("Transaction rolled back: tx=", StringComparison.Ordinal);

    /// <summary>Records every formatted message at every level, for asserting where a line was sent.</summary>
    private sealed class CapturingLogger<T> : ILogger<T>
    {
        private readonly List<string> messages = [];

        public IReadOnlyList<string> Messages
        {
            get
            {
                lock (messages)
                    return messages.ToArray();
            }
        }

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            lock (messages)
                messages.Add(formatter(state, exception));
        }

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }
}
