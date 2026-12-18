/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using Kahuna.Server.KeyValues.Transactions.Data;
using Kommander.Time;

using CamusDB.Core.Diagnostics;

namespace CamusDB.Tests.Diagnostics;

/// <summary>
/// The id that <c>SHOW TRANSACTIONS</c> gives a storage session with no client node, the database it names,
/// and the rule that decides when a session has lost its client node.
/// </summary>
[TestFixture]
public sealed class TestStorageSessionActivityIds
{
    private const string Prefix = "abcd012345";

    [Test]
    public void SessionId_RoundTrips_AndIsNotATransactionId()
    {
        HLCTimestamp session = new(-7, 1_766_000_000_123L, 4_000_000_000u);

        string id = QueryActivityService.SessionIdOf(Prefix, session);

        Assert.That(id, Does.StartWith(Prefix + "-s"));
        Assert.That(QueryActivityService.TryParseSessionId(id, out HLCTimestamp parsed), Is.True);
        Assert.That(parsed, Is.EqualTo(session));
        Assert.That(QueryActivityService.TryParseTransactionId(id, out _, out _), Is.False);

        string transaction = QueryActivityService.TransactionIdOf(Prefix, new HLCTimestamp(1, 5, 6));
        Assert.That(QueryActivityService.TryParseSessionId(transaction, out _), Is.False);
    }

    [TestCase("")]
    [TestCase("abcd012345-s")]
    [TestCase("abcd012345-s1.2")]
    [TestCase("abcd012345-s1..3")]
    [TestCase("abcd012345-sx.2.3")]
    [TestCase("abcd012345-s1.-2.3")]
    public void SessionId_RefusesMalformedText(string id) =>
        Assert.That(QueryActivityService.TryParseSessionId(id, out _), Is.False);

    [TestCase("db7:A1|tx/0123abcd", "db7")]
    [TestCase("\u0001p/3/db7:A1|tx/0123abcd", "db7")]
    [TestCase("0123abcd", null)]
    [TestCase(":A1|tx/0123abcd", null)]
    [TestCase("db7|tx/0123abcd", null)]
    public void DatabaseId_IsReadFromAnAnchoredCoordinatorKey(string coordinatorKey, string? expected) =>
        Assert.That(QueryActivityService.DatabaseIdOfSession(coordinatorKey), Is.EqualTo(expected));

    [TestCase(10_000, 4_999, false)]
    [TestCase(10_000, 5_000, true)]
    [TestCase(0, 1_000_000, false)]
    public void SessionIsWithoutClient_AfterTwoMissedRenewals(int leaseMs, long silentMs, bool expected)
    {
        TransactionSessionInfo session = new(new HLCTimestamp(1, 2, 3), "k", "node-a:1", 60_000, leaseMs, silentMs, true);
        Assert.That(QueryActivityService.IsWithoutClient(session), Is.EqualTo(expected));
    }
}
