/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Editions;
using Kommander.Time;

namespace CamusDB.Tests.Catalogs;

/// <summary>
/// The size of the per-node use counters of the editions: the counters of an edition that the catalog forgot go when
/// the next edition creates its counter, and records that are older than the counters never remove one.
/// </summary>
[TestFixture]
internal sealed class TestEditionUseRegistry
{
    private static readonly HLCTimestamp At = new(1, 1_000_000, 0);

    private static SchemaEditions Editions(int count, int forgottenBelow)
    {
        List<EditionRecord> records = [];
        for (int i = 0; i < count; i++)
        {
            EditionState state = i == count - 1 ? EditionState.Active : i == count - 2 ? EditionState.Current : EditionState.Retired;
            records.Add(new EditionRecord
            {
                Number = i,
                Name = "v" + i,
                State = state,
                ParentNumber = i == 0 ? null : i - 1,
                CreatedAt = At,
                StateChangedAt = At,
                Forgotten = i < forgottenBelow,
            });
        }

        return new SchemaEditions(records);
    }

    [Test]
    public void ANewCounter_RemovesTheCountersOfForgottenEditions_Only()
    {
        EditionUseRegistry registry = new();

        // Counters for editions 0 to 4, created while none was forgotten.
        SchemaEditions early = Editions(6, forgottenBelow: 0);
        for (long number = 0; number < 5; number++)
        {
            registry.Record("db", number, migrationNumber: number + 1, atMs: 10, early);
            registry.Record("db", null, migrationNumber: number + 1, atMs: 10, early);
        }

        // The catalog forgets editions 0 to 2, and a later migration counts its first statement.
        SchemaEditions later = Editions(8, forgottenBelow: 3);
        registry.Record("db", 7, migrationNumber: 7, atMs: 20, later);

        NodeEditionUse use = registry.Snapshot("db");
        Assert.That(use.Named.Select(count => count.Number), Is.EqualTo(new long[] { 3, 4, 7 }));
        Assert.That(use.Unnamed.Select(count => count.Number), Is.EqualTo(new long[] { 3, 4, 5 }));

        // A statement that counts with records older than the newest edition does not remove its counter.
        registry.Record("db", 5, migrationNumber: 5, atMs: 30, early);
        Assert.That(registry.Snapshot("db").Named.Select(count => count.Number), Is.EqualTo(new long[] { 3, 4, 5, 7 }));
    }
}
