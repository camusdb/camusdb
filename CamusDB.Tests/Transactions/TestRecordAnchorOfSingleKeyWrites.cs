/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// A transaction keeps the record anchor that Kahuna answers with each registered write, so a commit sent
/// after the node of its session is lost reaches the transaction's record and gets an outcome. The paths
/// that write one key at a time (schema meta keys, the registry, the auth catalog, table statistics) read
/// only the type of the answer. A transaction that wrote through those paths alone, as a schema
/// transaction does at its commit, had no anchor until its close answered.
/// </summary>
[TestFixture]
public sealed class TestRecordAnchorOfSingleKeyWrites
{
    /// <summary>
    /// Wraps a real node. The close of a session answers <c>MustRetry</c> when <see cref="CloseAnswers"/> is
    /// false, as it does when the node of the session cannot be reached, so the close gives the transaction no
    /// anchor. Keeps the handle of the last commit request.
    /// </summary>
    private sealed class ClosedLateKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        internal bool CloseAnswers = true;

        internal TransactionHandle? CommitHandle;

        public override Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(
            string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken) =>
            CloseAnswers
                ? base.LocateAndCloseTransaction(coordinatorKey, transactionId, cancellationToken)
                : Task.FromResult<(KeyValueResponseType, TransactionWorkingSet?)>((KeyValueResponseType.MustRetry, null));

        public override Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            CommitHandle = handle;
            return base.LocateAndCommitTransaction(handle, cancellationToken);
        }
    }

    private static async Task<(EmbeddedKahuna node, ClosedLateKahuna kahuna, KvTransactionsManager mgr)> CreateAsync(string tag)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tag}/warmup", CancellationToken.None);

        ClosedLateKahuna kahuna = new(node.Kahuna);

        return (node, kahuna, new KvTransactionsManager(kahuna, CamusDBOptions.Default with { TransactionFinalizeRetryBudgetMs = 0 }));
    }

    private static Task<KvTransaction> BeginAsync(KvTransactionsManager mgr) =>
        mgr.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);

    private static async Task<string?> ReadAsync(IKahuna kahuna, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None);

        return type == KeyValueResponseType.Get && entry?.Value is { } value ? Encoding.UTF8.GetString(value) : null;
    }

    [Test]
    [NonParallelizable]
    public async Task AMetaKeyWrite_GivesTheTransactionItsRecordAnchor_BeforeAnyClose()
    {
        (EmbeddedKahuna node, ClosedLateKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("RA-01");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        const string key = "ra01/meta/table:1";

        KvTransaction tx = await BeginAsync(mgr);
        Assert.IsNull(tx.RecordAnchorKey);

        await MetaKeyWriter.WriteMetaKey(kahuna, tx, key, "one"u8.ToArray());

        Assert.AreEqual(key, tx.RecordAnchorKey);
        Assert.AreEqual(key, tx.Handle.RecordAnchorKey);

        await mgr.RollbackAsync(tx);
    }

    [Test]
    [NonParallelizable]
    public async Task AMetaKeyDelete_GivesTheTransactionItsRecordAnchor_BeforeAnyClose()
    {
        (EmbeddedKahuna node, ClosedLateKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("RA-02");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        const string key = "ra02/meta/table:1";

        KvTransaction seed = await BeginAsync(mgr);
        await MetaKeyWriter.WriteMetaKey(kahuna, seed, key, "one"u8.ToArray());
        await mgr.CommitAsync(seed);

        KvTransaction tx = await BeginAsync(mgr);
        await MetaKeyWriter.DeleteMetaKey(kahuna, tx, key);

        Assert.AreEqual(key, tx.RecordAnchorKey);

        await mgr.CommitAsync(tx);
        Assert.IsNull(await ReadAsync(kahuna, key));
    }

    /// <summary>
    /// The shape of a schema transaction at its commit: its only persistent writes are meta keys, and the
    /// close of its session gets no answer. The commit request carries the anchor of the first meta key, so
    /// a coordinator that lost the session can answer it from the record.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ATransactionThatWroteOnlyMetaKeys_CommitsWithARecordAnchor_WhenItsCloseGetsNoAnswer()
    {
        (EmbeddedKahuna node, ClosedLateKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("RA-03");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        const string first = "ra03/meta/ddlcommit:c1";
        const string second = "ra03/meta/history:1:2";

        KvTransaction tx = await BeginAsync(mgr);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, first, "committed"u8.ToArray());
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, second, "layout"u8.ToArray());

        kahuna.CloseAnswers = false;

        await mgr.CommitAsync(tx);

        Assert.AreEqual(KvTransactionStatus.Committed, tx.Status);
        Assert.IsNotNull(kahuna.CommitHandle);
        Assert.AreEqual(first, kahuna.CommitHandle!.Value.RecordAnchorKey, "the commit request carries no record anchor");

        Assert.AreEqual("committed", await ReadAsync(kahuna, first));
        Assert.AreEqual("layout", await ReadAsync(kahuna, second));
    }
}
