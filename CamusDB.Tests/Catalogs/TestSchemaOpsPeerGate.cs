/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor;

namespace CamusDB.Tests.Catalogs;

/// <summary>
/// The parts of <see cref="SchemaOpsPeerGate"/> that need no cluster: what this build answers, which ops the gate
/// guards, and how it reads a peer's answer. The cluster behavior is in <c>TestClusterExecutePrivilege</c>.
/// </summary>
[TestFixture]
public sealed class TestSchemaOpsPeerGate
{
    [Test]
    public void ThisBuild_AnswersTheHighestOpItDefines()
    {
        Assert.AreEqual(Enum.GetValues<SchemaOp>().Max(op => (int)op), SchemaOpsPeerGate.ThisBuild);
    }

    /// <summary>The ops that change what <c>PUBLIC</c> may execute are guarded, and no other.</summary>
    [Test]
    public void TheChangesForPublic_AreTheGuardedOps()
    {
        SchemaOp[] guarded = [.. Enum.GetValues<SchemaOp>().Where(SchemaOpsPeerGate.IsGuarded)];

        CollectionAssert.AreEquivalent(
            new[] { SchemaOp.SetExtensionPublicExecute, SchemaOp.SetFunctionPublicExecute, SchemaOp.SetProcedurePublicExecute },
            guarded);
    }

    [Test]
    public void HighestGuarded_OfAChangeSet()
    {
        Assert.IsNull(SchemaOpsPeerGate.HighestGuarded([Delta(SchemaOp.CreateFunction), Delta(SchemaOp.CreateTable)]));

        Assert.AreEqual(SchemaOp.SetProcedurePublicExecute, SchemaOpsPeerGate.HighestGuarded(
        [
            Delta(SchemaOp.CreateFunction), Delta(SchemaOp.SetFunctionPublicExecute),
            Delta(SchemaOp.CreateProcedure), Delta(SchemaOp.SetProcedurePublicExecute),
        ]));
    }

    /// <summary>A peer without the endpoint and a peer that knows fewer ops lack the op; a peer that does not answer is skipped.</summary>
    [Test]
    public void APeerLacksTheOp_WhenItAnswersWithALowerOpOrWithoutTheEndpoint()
    {
        int op = (int)SchemaOp.SetFunctionPublicExecute;

        Assert.IsTrue(SchemaOpsProbeAnswer.OldBuild.LacksOp(op));
        Assert.IsTrue(SchemaOpsProbeAnswer.Knows((int)SchemaOp.SetProcedureOwner).LacksOp(op));
        Assert.IsTrue(SchemaOpsProbeAnswer.Knows(op - 1).LacksOp(op));

        Assert.IsFalse(SchemaOpsProbeAnswer.Knows(op).LacksOp(op));
        Assert.IsFalse(SchemaOpsProbeAnswer.Knows(SchemaOpsPeerGate.ThisBuild + 5).LacksOp(op), "a newer build knows it");
        Assert.IsFalse(SchemaOpsProbeAnswer.Unreachable.LacksOp(op), "a peer that does not answer is skipped");
    }

    private static SchemaChangeLogEntry Delta(SchemaOp op) => new()
    {
        Database = "db",
        FromVersion = 1,
        ToVersion = 2,
        Op = op,
        Payload = [],
    };
}
