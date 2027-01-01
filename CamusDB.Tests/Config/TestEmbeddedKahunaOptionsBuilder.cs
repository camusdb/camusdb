
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.IO;
using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Config;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;
using Kahuna;

namespace CamusDB.Tests.Config;

[TestFixture]
public sealed class TestEmbeddedKahunaOptionsBuilder
{
    [Test]
    public void EmptyKahunaSection_ReproducesClusterBaseline()
    {
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            NodeName = "node-a",
            RaftNodeId = 2,
            RaftHost = "10.0.0.1",
            RaftPort = 7071,
            InitialPartitions = 3,
        };

        EmbeddedKahunaOptions expected = EmbeddedKahunaOptionsBuilder.ClusterBaseline(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.NodeName, Is.EqualTo(expected.NodeName));
        Assert.That(built.NodeId, Is.EqualTo(expected.NodeId));
        Assert.That(built.Host, Is.EqualTo(expected.Host));
        Assert.That(built.Port, Is.EqualTo(expected.Port));
        Assert.That(built.InitialPartitions, Is.EqualTo(expected.InitialPartitions));
        Assert.That(built.Storage, Is.EqualTo("rocksdb"));
        Assert.That(built.StorageRevision, Is.EqualTo(EmbeddedKahunaOptionsBuilder.CurrentStorageRevision));
        Assert.That(built.WalStorage, Is.EqualTo("rocksdb"));
        Assert.That(built.WalRevision, Is.EqualTo(EmbeddedKahunaOptionsBuilder.CurrentStorageRevision));
        Assert.That(built.StartElectionTimeout, Is.EqualTo(2000));
        Assert.That(built.EndElectionTimeout, Is.EqualTo(4000));
        Assert.That(built.StoragePath, Is.EqualTo(Path.Combine("/data/camus", "kv")));
        Assert.That(built.WalPath, Is.EqualTo(Path.Combine("/data/camus", "wal")));
    }

    [Test]
    public void EmptyKahunaSection_ReproducesStandaloneBaseline()
    {
        string dataPath = "/tmp/db-one";
        EmbeddedKahunaOptions expected = EmbeddedKahunaOptionsBuilder.StandaloneBaseline(dataPath);
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone(dataPath, new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(built.Storage, Is.EqualTo(expected.Storage));
        Assert.That(built.StorageRevision, Is.EqualTo(expected.StorageRevision));
        Assert.That(built.WalStorage, Is.EqualTo(expected.WalStorage));
        Assert.That(built.WalRevision, Is.EqualTo(expected.WalRevision));
        Assert.That(built.InitialPartitions, Is.EqualTo(1));
    }

    [Test]
    public void StandaloneRocksDbBaseline_EnablesSingleFsyncCommitByDefault()
    {
        // The single-fsync commit fast path is the recommended standalone default; Kahuna's own embedded
        // default is off, so CamusDB opts standalone in via the baseline. Group-commit linger stays opt-in.
        EmbeddedKahunaOptions built =
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/fsync-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(built.RaftWalSingleFsyncCommit, Is.True);
        Assert.That(built.RaftWalGroupCommitLingerMs, Is.EqualTo(0));
    }

    [Test]
    public void WalGroupCommitKnobs_OverrideStandaloneBaseline()
    {
        KahunaOptionsConfig kahuna = new()
        {
            WalGroupCommitLingerMs = 2,
            WalSingleFsyncCommit = false,
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/gc-db", kahuna, CamusDBOptions.Default);

        Assert.That(built.RaftWalGroupCommitLingerMs, Is.EqualTo(2));
        // An explicit config value wins over the baseline default (which enables single-fsync).
        Assert.That(built.RaftWalSingleFsyncCommit, Is.False);
    }

    [Test]
    public void ClusterBaseline_EnablesSingleFsyncCommitByDefault()
    {
        // Cluster mode was the only mode still on the two-fsync commit path — both standalone
        // baselines already opt in. Kahuna's own embedded default is off, so the baseline must state
        // the value: a future change to Kahuna's default must not silently move CamusDB's.
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.RaftWalSingleFsyncCommit, Is.True);
        Assert.That(built.RaftWalGroupCommitLingerMs, Is.EqualTo(0));
    }

    [Test]
    public void WalSingleFsyncCommitOff_OverridesClusterBaseline()
    {
        // The documented escape hatch: an explicit kahuna.wal_single_fsync_commit = false restores
        // the two-fsync commit path over the enabled cluster default.
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig { WalSingleFsyncCommit = false },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.RaftWalSingleFsyncCommit, Is.False);
    }

    [Test]
    public void NoWalShardKeys_LeaveEveryKnobNullOnEveryBaseline()
    {
        // Null is how Kahuna reads "leave Kommander's default for that field", and CamusDB has no
        // posture of its own on these eight: the default is tuned and measured in Kommander. If a
        // baseline ever states one, it must be a deliberate, measured choice — not a value that
        // arrived because the builder stopped distinguishing unset from zero.
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions[] baselines =
        [
            EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default),
            EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/shard-db", new KahunaOptionsConfig(), CamusDBOptions.Default),
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/shard-db", new KahunaOptionsConfig(), CamusDBOptions.Default),
        ];

        foreach (EmbeddedKahunaOptions built in baselines)
        {
            Assert.That(built.RaftWalShardWriteBufferSizeMb, Is.Null);
            Assert.That(built.RaftWalShardMinWriteBufferNumberToMerge, Is.Null);
            Assert.That(built.RaftWalShardMaxWriteBufferNumber, Is.Null);
            Assert.That(built.RaftWalShardLevel0FileNumCompactionTrigger, Is.Null);
            Assert.That(built.RaftWalShardLevel0SlowdownWritesTrigger, Is.Null);
            Assert.That(built.RaftWalShardLevel0StopWritesTrigger, Is.Null);
            Assert.That(built.RaftWalShardMaxBytesForLevelBaseMb, Is.Null);
            Assert.That(built.RaftWalShardUniversalCompaction, Is.Null);
        }
    }

    [Test]
    public void EveryWalShardKey_ReachesTheKahunaOptions()
    {
        // Non-default values throughout, so a knob mapped to the wrong Kahuna option cannot pass.
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Mode = "cluster",
            InitialPartitions = 3,
            Kahuna = new KahunaOptionsConfig
            {
                WalShardWriteBufferSizeMb = 32,
                WalShardMinWriteBufferNumberToMerge = 3,
                WalShardMaxWriteBufferNumber = 6,
                WalShardLevel0FileNumCompactionTrigger = 10,
                WalShardLevel0SlowdownWritesTrigger = 30,
                WalShardLevel0StopWritesTrigger = 50,
                WalShardMaxBytesForLevelBaseMb = 2048,
                WalShardUniversalCompaction = true,
            },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.RaftWalShardWriteBufferSizeMb, Is.EqualTo(32));
        Assert.That(built.RaftWalShardMinWriteBufferNumberToMerge, Is.EqualTo(3));
        Assert.That(built.RaftWalShardMaxWriteBufferNumber, Is.EqualTo(6));
        Assert.That(built.RaftWalShardLevel0FileNumCompactionTrigger, Is.EqualTo(10));
        Assert.That(built.RaftWalShardLevel0SlowdownWritesTrigger, Is.EqualTo(30));
        Assert.That(built.RaftWalShardLevel0StopWritesTrigger, Is.EqualTo(50));
        Assert.That(built.RaftWalShardMaxBytesForLevelBaseMb, Is.EqualTo(2048));
        Assert.That(built.RaftWalShardUniversalCompaction, Is.True);
    }

    [Test]
    public void AWalShardOverride_ReachesTheStandaloneBaselinesToo()
    {
        // Both standalone builders must carry the override as well. A knob honoured in cluster mode
        // and silently dropped in standalone is the exact failure this whole surface exists to close.
        KahunaOptionsConfig kahuna = new() { WalShardMaxBytesForLevelBaseMb = 2048 };

        Assert.That(
            EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/shard-db", kahuna, CamusDBOptions.Default)
                .RaftWalShardMaxBytesForLevelBaseMb,
            Is.EqualTo(2048));

        Assert.That(
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/shard-db", kahuna, CamusDBOptions.Default)
                .RaftWalShardMaxBytesForLevelBaseMb,
            Is.EqualTo(2048));
    }

    [Test]
    public void RecentHeartbeat_StaysBelowTheCadenceOnEveryBaseline()
    {
        // Kahuna 1.6.3 derives the de-dup window from the cadence (a quarter of it) while it is unset,
        // so no baseline states it. Before that, both defaults were 100 ms and Kommander refused to
        // construct the node — this asserts the relation the baselines depend on, not a literal.
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions sqlite =
            EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/hb-db", new KahunaOptionsConfig(), CamusDBOptions.Default);
        EmbeddedKahunaOptions rocks =
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/hb-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        foreach (EmbeddedKahunaOptions built in new[] { cluster, sqlite, rocks })
            Assert.That(built.RecentHeartbeat, Is.LessThan(built.HeartbeatInterval));
    }

    [Test]
    public void RecentHeartbeatMs_OverridesTheDerivedWindow()
    {
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig { HeartbeatIntervalMs = 200, RecentHeartbeatMs = 40 },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.HeartbeatInterval, Is.EqualTo(TimeSpan.FromMilliseconds(200)));
        Assert.That(built.RecentHeartbeat, Is.EqualTo(TimeSpan.FromMilliseconds(40)));
    }

    [Test]
    public void OnePhaseApplyTimeValidation_DefaultsOnOnBothBaselines()
    {
        // CamusDB turns the gate on: with the grouped key layout a single-row read-modify-write has one
        // participant partition and reads on the anchor, so it commits in one durable round. The value is
        // stated rather than inherited — Kahuna's own default is off — and the fence horizon it is judged
        // against stays at Kahuna's 600 s. A deployment carrying pre-ledger snapshots, or one mid rolling
        // upgrade across Kahuna versions, overrides it back to false; see OnePhaseApplyTimeValidation.
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions standalone =
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/one-phase-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(cluster.OnePhaseApplyTimeValidation, Is.True);
        Assert.That(standalone.OnePhaseApplyTimeValidation, Is.True);
        Assert.That(cluster.StagedBaseFenceRetentionMs, Is.EqualTo(600_000));
        Assert.That(standalone.StagedBaseFenceRetentionMs, Is.EqualTo(600_000));
    }

    [Test]
    public void OnePhaseApplyTimeValidation_FalseOverrideBeatsTheBaseline()
    {
        // The upgrade path depends on this: a cluster whose prepared-intent snapshots predate the ledger,
        // or one still running an older Kahuna on some node, sets the key to false and must actually get
        // false — a bool? override of "off" is a value, not an absent one.
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig { OnePhaseApplyTimeValidation = false },
        };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions standalone = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/one-phase-db",
            config.Kahuna,
            CamusDBOptions.Default);

        Assert.That(cluster.OnePhaseApplyTimeValidation, Is.False);
        Assert.That(standalone.OnePhaseApplyTimeValidation, Is.False);
    }

    [Test]
    public void OnePhaseApplyTimeValidation_OverridesBothBaselines()
    {
        // Both keys travel together: the fence horizon bounds the committed-head ledger the gate judges
        // against, so a run that turns the gate on states the horizon it is judged with.
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig
            {
                OnePhaseApplyTimeValidation = true,
                StagedBaseFenceRetentionMs = 900_000,
            },
        };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions standalone = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/one-phase-db",
            config.Kahuna,
            CamusDBOptions.Default);

        Assert.That(cluster.OnePhaseApplyTimeValidation, Is.True);
        Assert.That(cluster.StagedBaseFenceRetentionMs, Is.EqualTo(900_000));
        Assert.That(standalone.OnePhaseApplyTimeValidation, Is.True);
        Assert.That(standalone.StagedBaseFenceRetentionMs, Is.EqualTo(900_000));
    }

    // ── Materialize on resolve ───────────────────────────────────────────────

    [Test]
    public void DurableMaterializeOnResolve_UnsetDefaultsOnOnBothBaselines()
    {
        // The record shape passed two consecutive clean two-hour fault soaks on two released Kahuna
        // versions, so CamusDB's baselines turn it on. Kahuna's own default is on since 1.19.0; the
        // baselines state it so the shape does not depend on the pinned Kahuna version.
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions standalone =
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/materialize-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(new EmbeddedKahunaOptions().DurableMaterializeOnResolve, Is.True, "Kahuna's own default since 1.19.0");
        Assert.That(cluster.DurableMaterializeOnResolve, Is.True);
        Assert.That(standalone.DurableMaterializeOnResolve, Is.True);
    }

    [Test]
    public void DurableMaterializeOnResolve_OverridesBothBaselines()
    {
        // An explicit value must reach Kahuna on every baseline, and an explicit false must be a value too:
        // it is what a rolling upgrade from an older build pins until every node can install on a settle.
        ConfigDefinition on = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig { DurableMaterializeOnResolve = true },
        };
        ConfigDefinition off = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig { DurableMaterializeOnResolve = false },
        };

        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(on, CamusDBOptions.Default).DurableMaterializeOnResolve, Is.True);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/materialize-db", on.Kahuna, CamusDBOptions.Default).DurableMaterializeOnResolve, Is.True);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(off, CamusDBOptions.Default).DurableMaterializeOnResolve, Is.False);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/materialize-db", off.Kahuna, CamusDBOptions.Default).DurableMaterializeOnResolve, Is.False);
    }

    // ── Log entries per commit ───────────────────────────────────────────────

    [Test]
    public void CommitShapeSwitches_UnsetStayOffOnEveryBaseline()
    {
        // The bundle entry is read only by Kahuna.Core 1.19.0 or later, so no baseline turns it on for a
        // cluster that may still have an older node. The merged settles stay off with it until the shape
        // has run under faults.
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions standaloneRocksDb =
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/commit-shape-db", new KahunaOptionsConfig(), CamusDBOptions.Default);
        EmbeddedKahunaOptions standalone =
            EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/commit-shape-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        foreach (EmbeddedKahunaOptions options in new[] { cluster, standaloneRocksDb, standalone })
        {
            Assert.That(options.DurableMergeAdjacentSettles, Is.False);
            Assert.That(options.DurableOnePhaseBundleEntry, Is.False);
        }
    }

    [Test]
    public void DurableStagedCommit_UnsetIsOnInAClusterAndOffStandalone()
    {
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions standaloneRocksDb =
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/staged-commit-db", new KahunaOptionsConfig(), CamusDBOptions.Default);
        EmbeddedKahunaOptions standalone =
            EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/staged-commit-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(new EmbeddedKahunaOptions().DurableStagedCommit, Is.False, "Kahuna's own default; the cluster baseline states its value");
        Assert.That(cluster.DurableStagedCommit, Is.True);
        Assert.That(cluster.OnePhaseApplyTimeValidation, Is.True, "a commit takes one round only with this check on");
        Assert.That(standaloneRocksDb.DurableStagedCommit, Is.False);
        Assert.That(standalone.DurableStagedCommit, Is.False);
    }

    [Test]
    public void DurableStagedCommit_AnExplicitValueBeatsBothBaselines()
    {
        KahunaOptionsConfig on = new() { DurableStagedCommit = true };
        KahunaOptionsConfig off = new() { DurableStagedCommit = false };

        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(new ConfigDefinition { DataDir = "/data/camus", Kahuna = on }, CamusDBOptions.Default).DurableStagedCommit, Is.True);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/staged-commit-db", on, CamusDBOptions.Default).DurableStagedCommit, Is.True);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(new ConfigDefinition { DataDir = "/data/camus", Kahuna = off }, CamusDBOptions.Default).DurableStagedCommit, Is.False);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/staged-commit-db", off, CamusDBOptions.Default).DurableStagedCommit, Is.False);
    }

    [Test]
    public void CommitAdmissionLag_IsOffWhenUnsetAndFlowsThroughOnEveryBaseline()
    {
        foreach (Func<KahunaOptionsConfig, EmbeddedKahunaOptions> build in new Func<KahunaOptionsConfig, EmbeddedKahunaOptions>[]
        {
            kahuna => EmbeddedKahunaOptionsBuilder.BuildCluster(new ConfigDefinition { DataDir = "/data/camus", Kahuna = kahuna }, CamusDBOptions.Default),
            kahuna => EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/admission-lag-db", kahuna, CamusDBOptions.Default),
            kahuna => EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/admission-lag-db", kahuna, CamusDBOptions.Default),
        })
        {
            Assert.That(build(new KahunaOptionsConfig()).CommitAdmissionLagMs, Is.Zero,
                "a commit slower than the bound is refused, so no baseline may turn it on");
            Assert.That(build(new KahunaOptionsConfig { CommitAdmissionLagMs = 3_000 }).CommitAdmissionLagMs, Is.EqualTo(3_000));
        }
    }

    /// <summary>
    /// Only a cluster node gets the setting. Kahuna refuses to start with it on and no commit admission lag,
    /// and a standalone node is allowed to have neither.
    /// </summary>
    [Test]
    public void FollowerReads_ReachesAClusterNodeOnly()
    {
        ConfigDefinition config = new() { DataDir = "/data/camus", Kahuna = new KahunaOptionsConfig { CommitAdmissionLagMs = 5_000 } };
        CamusDBOptions on = CamusDBOptions.Default with { FollowerReadsEnabled = true };

        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default).FollowerReads, Is.False);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(config, on).FollowerReads, Is.True);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/follower-reads-db", new KahunaOptionsConfig(), on).FollowerReads, Is.False);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/follower-reads-db", new KahunaOptionsConfig(), on).FollowerReads, Is.False);
    }

    [Test]
    public void CommitShapeSwitches_FlowThroughOneAtATime()
    {
        // Each key reaches its own Kahuna option and leaves the others alone, on the cluster and on
        // the standalone baseline. An explicit false is a value too. The staged commit is stated in every
        // case, because its unset value differs between the two baselines.
        KahunaOptionsConfig mergeOnly = new() { DurableMergeAdjacentSettles = true, DurableStagedCommit = false };
        KahunaOptionsConfig bundleOnly = new() { DurableOnePhaseBundleEntry = true, DurableStagedCommit = false };
        KahunaOptionsConfig stagedOnly = new() { DurableStagedCommit = true };
        KahunaOptionsConfig allOff = new() { DurableMergeAdjacentSettles = false, DurableOnePhaseBundleEntry = false, DurableStagedCommit = false };

        foreach (Func<KahunaOptionsConfig, EmbeddedKahunaOptions> build in new Func<KahunaOptionsConfig, EmbeddedKahunaOptions>[]
        {
            kahuna => EmbeddedKahunaOptionsBuilder.BuildCluster(new ConfigDefinition { DataDir = "/data/camus", Kahuna = kahuna }, CamusDBOptions.Default),
            kahuna => EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/commit-shape-db", kahuna, CamusDBOptions.Default),
        })
        {
            Assert.That(build(mergeOnly).DurableMergeAdjacentSettles, Is.True);
            Assert.That(build(mergeOnly).DurableOnePhaseBundleEntry, Is.False);
            Assert.That(build(mergeOnly).DurableStagedCommit, Is.False);
            Assert.That(build(bundleOnly).DurableMergeAdjacentSettles, Is.False);
            Assert.That(build(bundleOnly).DurableOnePhaseBundleEntry, Is.True);
            Assert.That(build(bundleOnly).DurableStagedCommit, Is.False);
            Assert.That(build(stagedOnly).DurableMergeAdjacentSettles, Is.False);
            Assert.That(build(stagedOnly).DurableOnePhaseBundleEntry, Is.False);
            Assert.That(build(stagedOnly).DurableStagedCommit, Is.True);
            Assert.That(build(allOff).DurableMergeAdjacentSettles, Is.False);
            Assert.That(build(allOff).DurableOnePhaseBundleEntry, Is.False);
            Assert.That(build(allOff).DurableStagedCommit, Is.False);
        }
    }

    [Test]
    public void RevisionRetention_DefaultsToPitrWindowOnPersistentBaselines()
    {
        // With neither retention key set, persisted MVCC history is bounded by age, aligned with
        // the effective PITR window — otherwise every version of every row is kept forever and a
        // hot table's history (and the disk behind it) grows without bound.
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);
        EmbeddedKahunaOptions standalone =
            EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/retention-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(cluster.PersistentRevisionRetentionAge, Is.EqualTo(cluster.PitrWindow));
        Assert.That(cluster.PersistentRevisionRetentionCount, Is.EqualTo(0));
        Assert.That(standalone.PersistentRevisionRetentionAge, Is.EqualTo(standalone.PitrWindow));
        Assert.That(standalone.PersistentRevisionRetentionCount, Is.EqualTo(0));
    }

    [Test]
    public void RevisionRetention_TracksAnOverriddenPitrWindow()
    {
        // The alignment is decided after overrides, so raising the PITR window raises the
        // derived retention age with it — a restore inside the window always finds its revisions.
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig { PitrWindowSeconds = 7200 },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.PersistentRevisionRetentionAge, Is.EqualTo(TimeSpan.FromSeconds(7200)));
    }

    [Test]
    public void RevisionRetention_ExplicitKeysBeatTheDerivedDefault()
    {
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig
            {
                PersistentRevisionRetentionCount = 64,
                PersistentRevisionRetentionAgeSeconds = 7200,
                PitrWindowSeconds = 7200,
            },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.PersistentRevisionRetentionCount, Is.EqualTo(64));
        Assert.That(built.PersistentRevisionRetentionAge, Is.EqualTo(TimeSpan.FromSeconds(7200)));
    }

    [Test]
    public void RevisionRetention_ExplicitZeroAgeDisablesTheDerivedDefault()
    {
        // An explicit 0 is the operator's "never prune" opt-out; the builder must not replace it
        // with the PITR-aligned default.
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig { PersistentRevisionRetentionAgeSeconds = 0 },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.PersistentRevisionRetentionAge, Is.EqualTo(TimeSpan.Zero));
        Assert.That(built.PersistentRevisionRetentionCount, Is.EqualTo(0));
    }

    [Test]
    public void RevisionRetention_MemoryStorageStaysDisabled()
    {
        // The memory backend keeps no persisted revision rows, so the derived age bound is not
        // applied there — it would only announce pruning that can never happen.
        KahunaOptionsConfig kahuna = new() { Storage = "memory" };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/memory-db", kahuna, CamusDBOptions.Default);

        Assert.That(built.PersistentRevisionRetentionAge, Is.EqualTo(TimeSpan.Zero));
        Assert.That(built.PersistentRevisionRetentionCount, Is.EqualTo(0));
    }

    [Test]
    public void KahunaStorageRocksdb_OverridesStandaloneBaseline()
    {
        KahunaOptionsConfig kahuna = new() { Storage = "rocksdb" };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/rocksdb-db", kahuna, CamusDBOptions.Default);

        Assert.That(built.Storage, Is.EqualTo("rocksdb"));
        Assert.That(built.StoragePath, Is.EqualTo(Path.Combine("/tmp/rocksdb-db", "kv")));
    }

    [Test]
    public void KahunaElectionTimeouts_OverrideClusterBaseline()
    {
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig
            {
                StartElectionTimeoutMs = 1500,
                EndElectionTimeoutMs = 3500,
            },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.StartElectionTimeout, Is.EqualTo(1500));
        Assert.That(built.EndElectionTimeout, Is.EqualTo(3500));
    }

    [Test]
    public void EvictionAndCompactionKnobs_OverrideStandaloneBaseline()
    {
        KahunaOptionsConfig kahuna = new()
        {
            MaxEntriesPerActor = 20_000,
            MaxBytesPerActor = 128L * 1024 * 1024,
            CacheEntryTtlMs = 90_000,
            CacheEntriesToRemove = 250,
            CollectionIntervalMs = 15_000,
            CompactEveryOperations = 500,
            CompactNumberEntries = 32,
            MaxEntriesPerCompaction = 2_000,
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/evict-db", kahuna, CamusDBOptions.Default);

        Assert.That(built.MaxEntriesPerActor, Is.EqualTo(20_000));
        Assert.That(built.MaxBytesPerActor, Is.EqualTo(128L * 1024 * 1024));
        Assert.That(built.CacheEntryTtl, Is.EqualTo(TimeSpan.FromMilliseconds(90_000)));
        Assert.That(built.CacheEntriesToRemove, Is.EqualTo(250));
        Assert.That(built.CollectionInterval, Is.EqualTo(TimeSpan.FromMilliseconds(15_000)));
        Assert.That(built.CompactEveryOperations, Is.EqualTo(500));
        Assert.That(built.CompactNumberEntries, Is.EqualTo(32));
        Assert.That(built.MaxEntriesPerCompaction, Is.EqualTo(2_000));
    }

    [Test]
    public void UnsetEvictionKnobs_KeepKahunaDefaults()
    {
        // An empty kahuna section must not touch the eviction/compaction knobs; they inherit
        // Kahuna's own EmbeddedKahunaOptions defaults untouched.
        EmbeddedKahunaOptions defaults = new();
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/defaults-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(built.CacheEntryTtl, Is.EqualTo(defaults.CacheEntryTtl));
        Assert.That(built.CacheEntriesToRemove, Is.EqualTo(defaults.CacheEntriesToRemove));
        Assert.That(built.CollectionInterval, Is.EqualTo(defaults.CollectionInterval));
        Assert.That(built.CompactNumberEntries, Is.EqualTo(defaults.CompactNumberEntries));
        Assert.That(built.MaxEntriesPerCompaction, Is.EqualTo(defaults.MaxEntriesPerCompaction));
    }

    [Test]
    public void RocksDbWal_UnsetCompactionCadence_KeepsKahunaDefaults()
    {
        // Kommander 1.6.1 (via Kahuna 1.7.6) advances the Raft-log reclaim floor to the true floor on every
        // pass, so the temporary 100 / 100,000 cadence CamusDB shipped for Kommander 1.6.0 is gone: with a
        // RocksDB WAL and the keys unset, Kahuna's own defaults apply, exactly as on the SQLite WAL.
        EmbeddedKahunaOptions defaults = new();
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/cadence-db", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(built.WalStorage, Is.EqualTo("rocksdb"));
        Assert.That(built.CompactEveryOperations, Is.EqualTo(defaults.CompactEveryOperations));
        Assert.That(built.MaxEntriesPerCompaction, Is.EqualTo(defaults.MaxEntriesPerCompaction));
        Assert.That(built.CompactNumberEntries, Is.EqualTo(defaults.CompactNumberEntries));
    }

    [Test]
    public void RocksDbWal_ExplicitCompactionCadence_IsHonoured()
    {
        KahunaOptionsConfig kahuna = new() { CompactEveryOperations = 100, MaxEntriesPerCompaction = 100_000 };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/cadence-explicit-db", kahuna, CamusDBOptions.Default);

        Assert.That(built.CompactEveryOperations, Is.EqualTo(100));
        Assert.That(built.MaxEntriesPerCompaction, Is.EqualTo(100_000));
    }

    [Test]
    public void NonPositiveEvictionKnob_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { CacheEntryTtlMs = 0 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("cache_entry_ttl_ms"));
    }

    [Test]
    public void WindowAtOrAboveTheCadence_IsRejectedByName()
    {
        // Kommander refuses this pair when the node is constructed — a RaftException at startup — so the
        // effective pair is checked at config load and the operator is told which two keys disagree.
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { RecentHeartbeatMs = 100 }.Validate())!;

        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("recent_heartbeat_ms"));
        Assert.That(ex.Message, Does.Contain("heartbeat_interval_ms"));
    }

    [Test]
    public void LoweringOnlyTheCadence_IsAccepted_BecauseTheWindowIsDerived()
    {
        // The one-sided override that used to fail: the window tracks the cadence while it is unset.
        Assert.DoesNotThrow(() => new KahunaOptionsConfig { HeartbeatIntervalMs = 10 }.Validate());
    }

    // ── RocksDB shared memory ────────────────────────────────────────────────

    [Test]
    public void AllBaselines_HaveSharedMemoryEnabledByDefault()
    {
        string dataPath = "/tmp/shared-mem-test";
        ConfigDefinition config = new() { DataDir = dataPath };

        EmbeddedKahunaOptions standalone = EmbeddedKahunaOptionsBuilder.StandaloneBaseline(dataPath);
        EmbeddedKahunaOptions standaloneRocksDb = EmbeddedKahunaOptionsBuilder.StandaloneRocksDbBaseline(dataPath);
        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.ClusterBaseline(config, CamusDBOptions.Default);

        foreach (EmbeddedKahunaOptions opts in new[] { standalone, standaloneRocksDb, cluster })
        {
            Assert.That(opts.RocksDbSharedMemoryEnabled, Is.True);
            Assert.That(opts.StorageSharedCacheMb, Is.EqualTo(320));
            Assert.That(opts.StorageSharedMemtableBudgetMb, Is.EqualTo(128));
        }
    }

    // ── RocksDB direct reads ─────────────────────────────────────────────────

    [Test]
    public void RocksDbBaselines_DisableDirectReads_ByDefault()
    {
        // Kahuna's own default is direct I/O; CamusDB turns it off so a block-cache miss is served from
        // the page cache rather than queued on the device behind the Raft WAL's fsyncs (the leader
        // read stall measured in the 45-minute bank soaks).
        string dataPath = "/tmp/direct-reads-test";
        ConfigDefinition config = new() { DataDir = dataPath };

        Assert.That(EmbeddedKahunaOptionsBuilder.StandaloneRocksDbBaseline(dataPath).RocksDbDirectReads, Is.False);
        Assert.That(EmbeddedKahunaOptionsBuilder.ClusterBaseline(config, CamusDBOptions.Default).RocksDbDirectReads, Is.False);
        Assert.That(new EmbeddedKahunaOptions().RocksDbDirectReads, Is.True, "the Kahuna default this baseline deliberately departs from");
    }

    [Test]
    public void DirectReads_Override_FlowsThrough()
    {
        KahunaOptionsConfig on = new() { RocksdbDirectReads = true };
        KahunaOptionsConfig off = new() { RocksdbDirectReads = false };
        KahunaOptionsConfig unset = new();

        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/dr-on", on, CamusDBOptions.Default).RocksDbDirectReads, Is.True);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/dr-off", off, CamusDBOptions.Default).RocksDbDirectReads, Is.False);
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/dr-unset", unset, CamusDBOptions.Default).RocksDbDirectReads, Is.False);
    }

    [Test]
    public void WriteMaxInFlightBatches_Override_FlowsThrough_AndDefaultsToOne()
    {
        KahunaOptionsConfig two = new() { KeyValueWriteMaxInFlightBatchesPerPartition = 2 };
        KahunaOptionsConfig unset = new();

        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/if-2", two, CamusDBOptions.Default).KeyValueWriteMaxInFlightBatchesPerPartition, Is.EqualTo(2));
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/if-unset", unset, CamusDBOptions.Default).KeyValueWriteMaxInFlightBatchesPerPartition, Is.EqualTo(1),
            "Kahuna's default stays in force until the pipeline depth is qualified");
    }

    [Test]
    public void WriteLingerAndBatchItems_Override_FlowThrough()
    {
        KahunaOptionsConfig set = new() { KeyValueWriteLingerMs = 4, KeyValueWriteMaxBatchItems = 1024, KeyValueWritePostCompletionHoldMs = 2 };
        KahunaOptionsConfig unset = new();

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/lg-set", set, CamusDBOptions.Default);
        Assert.That(built.KeyValueWriteLingerMs, Is.EqualTo(4));
        Assert.That(built.KeyValueWriteMaxBatchItems, Is.EqualTo(1024));
        Assert.That(built.KeyValueWritePostCompletionHoldMs, Is.EqualTo(2));

        EmbeddedKahunaOptions defaults = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/lg-unset", unset, CamusDBOptions.Default);
        Assert.That(defaults.KeyValueWriteLingerMs, Is.EqualTo(EmbeddedKahunaOptionsBuilder.DefaultStandaloneKeyValueWriteLingerMs));
        Assert.That(defaults.KeyValueWriteMaxBatchItems, Is.EqualTo(new EmbeddedKahunaOptions().KeyValueWriteMaxBatchItems));
        Assert.That(defaults.KeyValueWritePostCompletionHoldMs, Is.EqualTo(EmbeddedKahunaOptionsBuilder.DefaultStandaloneKeyValueWritePostCompletionHoldMs));
    }

    [Test]
    public void WriteWakeSwitches_Override_FlowThrough()
    {
        // Both switches are on in every baseline, and an explicit false turns each one off.
        EmbeddedKahunaOptions defaults = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/wake-unset", new KahunaOptionsConfig(), CamusDBOptions.Default);
        Assert.That(defaults.KeyValueWritePreciseWake, Is.True);
        Assert.That(defaults.KeyValueWriteFillTargetTrigger, Is.True);

        KahunaOptionsConfig off = new() { KeyValueWritePreciseWake = false, KeyValueWriteFillTargetTrigger = false };
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/wake-off", off, CamusDBOptions.Default);
        Assert.That(built.KeyValueWritePreciseWake, Is.False);
        Assert.That(built.KeyValueWriteFillTargetTrigger, Is.False);

        // One switch set leaves the other at its baseline.
        KahunaOptionsConfig wakeOff = new() { KeyValueWritePreciseWake = false };
        EmbeddedKahunaOptions wakeOnly = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/wake-only", wakeOff, CamusDBOptions.Default);
        Assert.That(wakeOnly.KeyValueWritePreciseWake, Is.False);
        Assert.That(wakeOnly.KeyValueWriteFillTargetTrigger, Is.True);
    }

    // ── Post-completion hold ─────────────────────────────────────────────────

    [Test]
    public void ClusterBaseline_SendsTheNextBatchWhenOneCompletes_AndKeepsTheLinger_ByDefault()
    {
        // No hold after a batch, and Kahuna's linger before the first one. With both at 0 a write that
        // reaches an idle partition would leave alone, which costs a cluster more rounds.
        ConfigDefinition config = new() { DataDir = "/tmp/hold-test" };
        EmbeddedKahunaOptions cluster = EmbeddedKahunaOptionsBuilder.ClusterBaseline(config, CamusDBOptions.Default);

        Assert.That(cluster.KeyValueWritePostCompletionHoldMs, Is.EqualTo(0));
        Assert.That(cluster.KeyValueWriteLingerMs, Is.EqualTo(new EmbeddedKahunaOptions().KeyValueWriteLingerMs));
        Assert.That(cluster.KeyValueWriteLingerMs, Is.GreaterThan(0));
    }

    [Test]
    public void StandaloneBaselines_SendABatchAsSoonAsTheLogIsFree_ByDefault()
    {
        // One voter: a round is a local log write, so neither a hold after a batch nor a linger
        // before the first one is configured. Kahuna dispatches at once from idle only when both are 0.
        string dataPath = "/tmp/hold-test";
        EmbeddedKahunaOptions[] baselines =
        [
            EmbeddedKahunaOptionsBuilder.StandaloneBaseline(dataPath),
            EmbeddedKahunaOptionsBuilder.StandaloneRocksDbBaseline(dataPath),
        ];

        foreach (EmbeddedKahunaOptions baseline in baselines)
        {
            Assert.That(baseline.KeyValueWritePostCompletionHoldMs, Is.EqualTo(0));
            Assert.That(baseline.KeyValueWriteLingerMs, Is.EqualTo(0));
        }

        Assert.That(new EmbeddedKahunaOptions().KeyValueWriteLingerMs, Is.GreaterThan(0), "the Kahuna default these baselines depart from");
    }

    [Test]
    public void Baselines_EndTheHoldOnTheTimerThread_AndDispatchAFullBuffer_ByDefault()
    {
        // The hold ends at its deadline and a buffer that reaches the fill target leaves before it
        // ends, in every baseline. The fill trigger is off in Kahuna, so a baseline that dropped the
        // line would lose it without failing anything else.
        string dataPath = "/tmp/hold-switches-test";
        ConfigDefinition config = new() { DataDir = dataPath };

        EmbeddedKahunaOptions[] baselines =
        [
            EmbeddedKahunaOptionsBuilder.StandaloneBaseline(dataPath),
            EmbeddedKahunaOptionsBuilder.StandaloneRocksDbBaseline(dataPath),
            EmbeddedKahunaOptionsBuilder.ClusterBaseline(config, CamusDBOptions.Default),
        ];

        foreach (EmbeddedKahunaOptions baseline in baselines)
        {
            Assert.That(baseline.KeyValueWritePreciseWake, Is.True);
            Assert.That(baseline.KeyValueWriteFillTargetTrigger, Is.True);
        }

        Assert.That(new EmbeddedKahunaOptions().KeyValueWriteFillTargetTrigger, Is.False, "the Kahuna default this baseline departs from");
    }

    [Test]
    public void PostCompletionHold_ExplicitValue_WinsOverEitherBaseline()
    {
        // A cluster node that asks for a hold gets it.
        ConfigDefinition cluster = new() { DataDir = "/tmp/hold-cluster", Kahuna = new KahunaOptionsConfig { KeyValueWritePostCompletionHoldMs = 1 } };
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(cluster, CamusDBOptions.Default).KeyValueWritePostCompletionHoldMs, Is.EqualTo(1));

        // A standalone node that asks for a hold and a linger gets them.
        KahunaOptionsConfig held = new() { KeyValueWritePostCompletionHoldMs = 1, KeyValueWriteLingerMs = 1 };
        EmbeddedKahunaOptions standalone = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/hold-one", held, CamusDBOptions.Default);
        Assert.That(standalone.KeyValueWritePostCompletionHoldMs, Is.EqualTo(1));
        Assert.That(standalone.KeyValueWriteLingerMs, Is.EqualTo(1));
    }

    // ── Clock offset limit ───────────────────────────────────────────────────

    [Test]
    public void MaxClockOffset_ReachesTheNode_InEveryMode()
    {
        KahunaOptionsConfig kahuna = new() { RaftMaxClockOffsetMs = 30_000 };
        ConfigDefinition cluster = new() { DataDir = "/tmp/clock-limit", Kahuna = kahuna };

        Assert.That(EmbeddedKahunaOptionsBuilder.BuildCluster(cluster, CamusDBOptions.Default).RaftMaxClockOffset, Is.EqualTo(TimeSpan.FromSeconds(30)));
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/clock-limit", kahuna, CamusDBOptions.Default).RaftMaxClockOffset, Is.EqualTo(TimeSpan.FromSeconds(30)));

        // 0 turns the limit off, so it must reach the node as zero and not as an unset value.
        KahunaOptionsConfig off = new() { RaftMaxClockOffsetMs = 0 };
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/clock-off", off, CamusDBOptions.Default).RaftMaxClockOffset, Is.EqualTo(TimeSpan.Zero));

        // Unset leaves the choice to Kommander, whose limit is on.
        Assert.That(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/clock-unset", new KahunaOptionsConfig(), CamusDBOptions.Default).RaftMaxClockOffset, Is.Null);
        Assert.That(new Kommander.RaftConfiguration().MaxClockOffset, Is.GreaterThan(TimeSpan.FromMilliseconds(KahunaOptionsConfig.RaftRestoredClockLeadMs)));
    }

    [Test]
    public void SharedMemoryOff_Override_DisablesFlag()
    {
        KahunaOptionsConfig kahuna = new() { RocksdbSharedMemory = false };
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/sm-off", kahuna, CamusDBOptions.Default);

        Assert.That(built.RocksDbSharedMemoryEnabled, Is.False);
    }

    [Test]
    public void SharedMemoryBudgets_Override_FlowThrough()
    {
        KahunaOptionsConfig kahuna = new()
        {
            RocksdbSharedMemory = true,
            RocksdbSharedMemoryBudgetMb = 512,
            RocksdbSharedMemtableBudgetMb = 200,
        };
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/sm-budget", kahuna, CamusDBOptions.Default);

        Assert.That(built.RocksDbSharedMemoryEnabled, Is.True);
        Assert.That(built.StorageSharedCacheMb, Is.EqualTo(512));
        Assert.That(built.StorageSharedMemtableBudgetMb, Is.EqualTo(200));
    }

    [Test]
    public void UnsetSharedMemoryFields_SizeProportionallyToMachineMemory()
    {
        // Unset shared-memory knobs are sized against the memory the whole process may use (the
        // cgroup limit, else RAM — never the GC heap limit, since RocksDB memory is native) rather
        // than left at the fixed baseline: block cache = 10% of that, memtable budget = a quarter of
        // the cache, raised to the Raft log's flush unit (capped at half the cache) while the
        // flush-unit floor is gated on — it ships on since Kommander 1.6.6 (RaftWalFlushUnitFloorEnabled);
        // the expected value follows the gate. The exact small-container and heap-limit values are pinned in
        // TestMemoryProfile, which drives the sizing with synthetic sizes. The expected values are
        // recomputed here from the same input the builder reads, so the assertion holds on any machine.
        const long OneMb = 1024L * 1024;
        long totalRam = MachineMemory.ReadTotal().Bytes;
        Assume.That(totalRam, Is.GreaterThan(0), "memory-proportional sizing needs a known RAM size");

        int expectedBlockCacheMb = (int)(EmbeddedKahunaOptionsBuilder.ClampWithYieldingFloor(
            totalRam / 10, 320 * OneMb, 64 * OneMb, 2048 * OneMb) / OneMb);
        long flushUnitMb = EmbeddedKahunaOptionsBuilder.RaftLogFlushUnitHeadroomBytes(
            EmbeddedKahunaOptionsBuilder.StandaloneRocksDbBaseline("/tmp/sm-defaults")) / OneMb;
        int expectedMemtableMb = Math.Max(
            (int)EmbeddedKahunaOptionsBuilder.ClampWithYieldingFloor(expectedBlockCacheMb / 4, 128, 16, 1024),
            EmbeddedKahunaOptionsBuilder.RaftWalFlushUnitFloorEnabled ? (int)Math.Min(flushUnitMb, expectedBlockCacheMb / 2) : 0);

        KahunaOptionsConfig kahuna = new();
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/sm-defaults", kahuna, CamusDBOptions.Default);

        Assert.That(built.RocksDbSharedMemoryEnabled, Is.True);
        Assert.That(built.StorageSharedCacheMb, Is.EqualTo(expectedBlockCacheMb));
        Assert.That(built.StorageSharedMemtableBudgetMb, Is.EqualTo(expectedMemtableMb));

        // The derived pair must never invert, or the build-time cross-field check would reject its
        // own defaults on a machine whose RAM lands near a clamp boundary.
        Assert.That(built.StorageSharedMemtableBudgetMb, Is.LessThanOrEqualTo(built.StorageSharedCacheMb));
    }

    [Test]
    public void UnsetSharedMemoryFields_StayWithinSizingClamps()
    {
        // Guards the clamp bounds independently of the machine this runs on: even a very small
        // container keeps the degenerate 64/16 MB minimums, and a very large host must not hand
        // RocksDB more than the 2 GB / 1 GB ceiling — an unconfigured node usually shares a
        // developer workstation or a CI container with the rest of the toolchain, so the ceiling
        // matters more than the fraction. (The historic 320/128 MB floors yield below their
        // proportional share, so they are deliberately NOT lower bounds here.)
        KahunaOptionsConfig kahuna = new();
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/sm-clamps", kahuna, CamusDBOptions.Default);

        Assert.That(built.StorageSharedCacheMb, Is.InRange(64, 2048));
        Assert.That(built.StorageSharedMemtableBudgetMb, Is.InRange(16, 1024));

        // The KV actor caches are the other half of the default footprint; their bounds are the
        // 1 MiB degenerate per-actor floor and the 2 GiB per-actor ceiling.
        Assert.That(built.MaxBytesPerActor, Is.InRange(1024L * 1024, 2048L * 1024 * 1024));
    }

    [Test]
    public void ActorCacheFloor_BoundsTheLayerNotEachActor()
    {
        // The per-actor byte budget used to carry a 64 MB floor, which the actor count multiplied:
        // with one actor per CPU, a many-core machine claimed 64 MB x cores however little RAM it
        // had — 1 GB of a 4 GB container, four times the share the layer was meant to take. The
        // floor now bounds the layer as a whole, so raising the actor count splits a fixed budget
        // instead of growing it. From a 2 GiB heap one actor may cache four even shares, so the bound
        // of the caches together is four times the layer there.
        const long OneMb = 1024L * 1024;
        long totalRam = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        Assume.That(totalRam, Is.GreaterThan(0), "memory-proportional sizing needs a known RAM size");

        long expectedLayerBytes = Math.Max(totalRam / 16, 64L * OneMb);
        long boundBytes = expectedLayerBytes
            * (totalRam >= EmbeddedKahunaOptionsBuilder.ActorCacheSharesMinHeapBytes ? EmbeddedKahunaOptionsBuilder.ActorCacheSharesPerActor : 1);

        EmbeddedKahunaOptions few = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/actor-floor-few", new KahunaOptionsConfig { KeyValueWorkers = 4 }, CamusDBOptions.Default);

        EmbeddedKahunaOptions many = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/actor-floor-many", new KahunaOptionsConfig { KeyValueWorkers = 32 }, CamusDBOptions.Default);

        Assert.That(few.MaxBytesPerActor, Is.LessThanOrEqualTo(expectedLayerBytes));
        Assert.That(few.MaxBytesPerActor * 4, Is.LessThanOrEqualTo(boundBytes));

        // At 32 actors the caches may only exceed their bound through the 8 MB per-actor minimum, which
        // exists so an individual cache stays large enough to be worth having.
        Assert.That(many.MaxBytesPerActor * 32, Is.LessThanOrEqualTo(Math.Max(boundBytes, 32 * 8L * OneMb)));

        // More actors must never hand each actor more memory.
        Assert.That(many.MaxBytesPerActor, Is.LessThanOrEqualTo(few.MaxBytesPerActor));
    }

    [Test]
    public void ZeroSharedMemoryBudget_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { RocksdbSharedMemoryBudgetMb = 0 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("rocksdb_shared_memory_budget_mb"));
    }

    [Test]
    public void ZeroSharedMemtableBudget_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { RocksdbSharedMemtableBudgetMb = 0 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("rocksdb_shared_memtable_budget_mb"));
    }

    [Test]
    public void MemtableBudgetExceedsTotal_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig
            {
                RocksdbSharedMemoryBudgetMb = 128,
                RocksdbSharedMemtableBudgetMb = 256,
            }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("rocksdb_shared_memtable_budget_mb"));
        Assert.That(ex.Message, Does.Contain("rocksdb_shared_memory_budget_mb"));
    }

    [Test]
    public void BudgetsOmitted_IsValid()
    {
        // When budgets are omitted entirely, Validate() must not throw; baseline defaults apply.
        Assert.DoesNotThrow(() => new KahunaOptionsConfig { RocksdbSharedMemory = true }.Validate());
    }

    [Test]
    public void LoweringOnlyTotalBudget_ScalesTheMemtableDefaultWithIt()
    {
        // Only the total budget is overridden, to below the historic 128 MB memtable floor. The
        // derived memtable default follows the operator's total down instead of staying pinned at
        // 128 and inverting the pair — an inversion Kahuna would reject with a raw
        // ArgumentOutOfRangeException at node startup. With the shipped defaults (flush-unit floor
        // on since Kommander 1.6.6) the Raft log's 192 MiB unit lifts a quarter of the total (25) to
        // the half the floor may take: 50, never past it.
        KahunaOptionsConfig kahuna = new() { RocksdbSharedMemoryBudgetMb = 100 };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/sm-merge-total", kahuna, CamusDBOptions.Default);

        Assert.That(built.StorageSharedCacheMb, Is.EqualTo(100));
        Assert.That(built.StorageSharedMemtableBudgetMb, Is.EqualTo(50));

        // With the floor on, the Raft log's 192 MiB flush unit lifts it from a quarter of the total
        // (25) to the half the floor may take (50), never past it — still never inverting the pair.
        EmbeddedKahunaOptions floored = EmbeddedKahunaOptionsBuilder.StandaloneRocksDbBaseline("/tmp/sm-merge-total-floor");
        floored.StorageSharedCacheMb = 100;
        EmbeddedKahunaOptionsBuilder.ApplyMemoryProportionalDefaults(floored, kahuna, 4096L * 1024 * 1024, raftLogFlushUnitFloor: true);

        Assert.That(floored.StorageSharedCacheMb, Is.EqualTo(100));
        Assert.That(floored.StorageSharedMemtableBudgetMb, Is.EqualTo(50));
    }

    [Test]
    public void RaisingOnlyMemtableBudgetAboveTotalDefault_IsRejectedAtBuild()
    {
        // Symmetric to the above: only the memtable budget is overridden, past anything the total can be
        // defaulted to. The check runs on the pair the node is actually built with — after the sizing
        // defaults — and the total's ceiling is 2 GB however large the machine is, so 4 GB of memtable
        // inside it is inverted on every machine this can run on.
        KahunaOptionsConfig kahuna = new() { RocksdbSharedMemtableBudgetMb = 4096 };

        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/sm-merge-memtable", kahuna, CamusDBOptions.Default))!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
    }

    [Test]
    public void EffectiveBudgetInversion_OnNonRocksDbBaseline_IsRejectedAtBuild()
    {
        // The SQLite standalone baseline never builds the shared RocksDB bundle, but Kahuna validates the
        // cache and memtable pair on every engine and stops the node at boot when the memtable budget is
        // larger than a cache above 0. Only the memtable budget is overridden, and the sized total is at
        // most 2 GB on any machine, so 4 GB of memtable is inverted and the merge-time check must refuse
        // it with a config error first.
        KahunaOptionsConfig kahuna = new() { RocksdbSharedMemtableBudgetMb = 4096 };

        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/sm-merge-sqlite", kahuna, CamusDBOptions.Default))!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("rocksdb_shared_memtable_budget_mb"));
    }

    [Test]
    public void SharingDisabled_WithInvertedEffectiveBudgets_IsRejectedAtBuild()
    {
        // Sharing explicitly off: the bundle is never built, but Kahuna still validates the pair, so an
        // inverted effective pair would stop the node at boot. It is refused on the RocksDB baseline too.
        KahunaOptionsConfig kahuna = new() { RocksdbSharedMemory = false, RocksdbSharedMemtableBudgetMb = 4096 };

        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/sm-merge-off", kahuna, CamusDBOptions.Default))!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("rocksdb_shared_memtable_budget_mb"));
    }

    // ── Priority admission gate ──────────────────────────────────────────────────────────────────

    [Test]
    public void AdmissionGate_DefaultsToOff_WhenNoKnobsAreSet()
    {
        // The whole feature ships dark: with no configuration the ceiling stays at zero, so every
        // transaction is admitted immediately and priority is recorded but never gates.
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone(
            "/tmp/admission-default", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(built.MaxConcurrentSessions, Is.EqualTo(0));
        Assert.That(built.TransactionPriorityReservedSlots, Is.EqualTo(0));
    }

    [Test]
    public void AdmissionGateKnobs_ReachTheNodeOptions()
    {
        KahunaOptionsConfig kahuna = new()
        {
            MaxConcurrentSessions             = 8,
            TransactionPriorityReservedSlots  = 2,
            TransactionPriorityAgingThreshold = 30_000,
            TransactionPriorityMaxQueued      = 512,
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone(
            "/tmp/admission-set", kahuna, CamusDBOptions.Default);

        Assert.That(built.MaxConcurrentSessions, Is.EqualTo(8));
        Assert.That(built.TransactionPriorityReservedSlots, Is.EqualTo(2));
        Assert.That(built.TransactionPriorityAgingThreshold, Is.EqualTo(30_000));
        Assert.That(built.TransactionPriorityMaxQueued, Is.EqualTo(512));
    }

    [Test]
    public void ScriptTransactionCeiling_IsNeverConfigured()
    {
        // MaxConcurrentTransactions gates Kahuna's script-transaction path, which CamusDB never uses
        // (every transaction goes through LocateAndStartTransaction). It is deliberately not exposed,
        // so it must stay at the node default no matter what the session ceiling is set to.
        KahunaOptionsConfig kahuna = new() { MaxConcurrentSessions = 4 };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone(
            "/tmp/admission-script", kahuna, CamusDBOptions.Default);

        Assert.That(built.MaxConcurrentTransactions, Is.EqualTo(0));
    }

    // ── Transaction-timeout composition (session Timeout vs node MaxTransactionTimeout) ──────────

    /// <summary>
    /// Runs <paramref name="body"/> with the global serializable-lifetime static pinned to
    /// <paramref name="lifetimeMs"/>, restoring it afterward. The option builder derives the node's
    /// MaxTransactionTimeout from this static, so these tests must set it deterministically rather than
    /// inherit whatever a prior test left behind.
    /// </summary>
    /// <summary>
    /// Options whose serializable-transaction lifetime is <paramref name="lifetimeMs"/>. The builder
    /// derives the node's MaxTransactionTimeout from it and takes it as an argument, so a case states
    /// the lifetime it wants instead of assigning a global and restoring it afterwards.
    /// </summary>
    private static CamusDBOptions WithSerializableLifetime(int lifetimeMs)
        => CamusDBOptions.Default with { MaxSerializableTransactionLifetimeMs = lifetimeMs };

    [Test]
    public void MaxTransactionTimeout_DerivedFromSerializableLifetime_WhenUnset()
    {
        // The engine passes MaxSerializableTransactionLifetimeMs as each session's Timeout; the node cap
        // must be lifted to admit it, or Kahuna clamps the session to its 300 s default and reaps a long
        // transaction early. With no explicit override the builder derives the cap from the lifetime.
        CamusDBOptions lifetimeOptions = WithSerializableLifetime(1_800_000);

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/txto-derive", new KahunaOptionsConfig(), lifetimeOptions);
        Assert.That(built.MaxTransactionTimeout, Is.EqualTo(1_800_000));
    }

    [Test]
    public void ExplicitMaxTransactionTimeout_AboveLifetime_IsNotLowered()
    {
        // An operator who pins a cap larger than the lifetime keeps it; the derive step only ever raises
        // an unset/too-small cap, never lowers an explicit one.
        CamusDBOptions lifetimeOptions = WithSerializableLifetime(600_000);

        KahunaOptionsConfig kahuna = new() { MaxTransactionTimeoutMs = 900_000 };
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/txto-explicit", kahuna, lifetimeOptions);
        Assert.That(built.MaxTransactionTimeout, Is.EqualTo(900_000));    }

    [Test]
    public void NonPositiveLifetime_LeavesNodeMaxTimeoutAtDefault()
    {
        // A disabled lifetime cap (<= 0) means "no engine-imposed maximum", so the node keeps Kahuna's
        // own default MaxTransactionTimeout untouched.
        CamusDBOptions lifetimeOptions = WithSerializableLifetime(0);

        EmbeddedKahunaOptions defaults = new();
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandalone("/tmp/txto-disabled", new KahunaOptionsConfig(), lifetimeOptions);
        Assert.That(built.MaxTransactionTimeout, Is.EqualTo(defaults.MaxTransactionTimeout));
    }

    [Test]
    public void NonPositiveMaxTransactionTimeout_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { MaxTransactionTimeoutMs = 0 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("max_transaction_timeout_ms"));
    }

    [Test]
    public void DefaultTimeoutAboveMaxTimeout_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { DefaultTransactionTimeoutMs = 10_000, MaxTransactionTimeoutMs = 5_000 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("default_transaction_timeout_ms"));
        Assert.That(ex.Message, Does.Contain("max_transaction_timeout_ms"));
    }

    // ── ConfigDefinition cross-field composition (timeout cap + range-lock TTL) ───────────────────

    [Test]
    public void DefaultConfig_PassesCrossFieldValidation()
    {
        // Sanity: the shipped defaults (150 s TTL vs 60 s interval, 1 h lifetime, no explicit cap) are
        // internally consistent and must validate.
        Assert.DoesNotThrow(() => new ConfigDefinition().Validate());
    }

    [Test]
    public void ExplicitKahunaMaxTimeout_BelowSerializableLifetime_IsRejected()
    {
        ConfigDefinition config = new()
        {
            MaxSerializableTransactionLifetimeMs = 3_600_000,
            Kahuna = new KahunaOptionsConfig { MaxTransactionTimeoutMs = 100_000 },
        };

        CamusDBException ex = Assert.Throws<CamusDBException>(() => config.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("max_transaction_timeout_ms"));
        Assert.That(ex.Message, Does.Contain("max_serializable_transaction_lifetime_ms"));
    }

    [Test]
    public void RangeLockTtl_BelowTwiceCollectionInterval_IsRejected()
    {
        // TTL 100 s but the coordinator renews on the (default 60 s) collection tick: 100 s < 2x60 s, so
        // the lock could lapse before its first renewal.
        ConfigDefinition config = new() { RangeLockExpiresMs = 100_000 };

        CamusDBException ex = Assert.Throws<CamusDBException>(() => config.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("range_lock_expires_ms"));
        Assert.That(ex.Message, Does.Contain("collection interval"));
    }

    [Test]
    public void RangeLockTtl_BelowTwiceExplicitCollectionInterval_IsRejected()
    {
        // A raised collection interval must be honored by the cross-check: 150 s TTL < 2x90 s = 180 s.
        ConfigDefinition config = new()
        {
            RangeLockExpiresMs = 150_000,
            Kahuna = new KahunaOptionsConfig { CollectionIntervalMs = 90_000 },
        };

        CamusDBException ex = Assert.Throws<CamusDBException>(() => config.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("range_lock_expires_ms"));
    }

    [Test]
    public void RangeLockTtl_DisabledWithNonPositive_IsAccepted()
    {
        // A non-positive TTL disables client-side expiry (server-side renewal owns the lease), so the
        // renewal-margin cross-check is skipped.
        ConfigDefinition config = new() { RangeLockExpiresMs = 0 };
        Assert.DoesNotThrow(() => config.Validate());
    }

    // ── Age at which a coordinator-unknown transaction's holdings may be released ─────────────────

    [Test]
    public void AbandonedReleaseAge_DerivesFromTheSessionCeilingPlusGrace()
    {
        // Unset (0) means derive. The ceiling is the session-timeout clamp the node will enforce — here
        // raised from the engine's serializable lifetime — and the grace covers the two windows in which
        // a reaped session's work can still land.
        CamusDBOptions options = CamusDBOptions.Default with { MaxSerializableTransactionLifetimeMs = 600_000 };

        Assert.That(
            KahunaSessionLifetime.AbandonedReleaseAgeMs(options),
            Is.EqualTo(600_000 + KahunaSessionLifetime.CoordinatorReclaimGraceMs));
    }

    [Test]
    public void AbandonedReleaseAge_MirrorsAnExplicitNodeClamp()
    {
        // With the engine cap disabled the node's own clamp is what bounds a session, so the mirror must
        // follow the configured value rather than Kahuna's default.
        CamusDBOptions options = CamusDBOptions.Default with
        {
            MaxSerializableTransactionLifetimeMs = 0,
            Kahuna = new KahunaOptionsConfig { MaxTransactionTimeoutMs = 900_000 },
        };

        Assert.That(
            KahunaSessionLifetime.AbandonedReleaseAgeMs(options),
            Is.EqualTo(900_000 + KahunaSessionLifetime.CoordinatorReclaimGraceMs));
    }

    [Test]
    public void AbandonedReleaseAge_HonoursAnExplicitAgeAndTheDisabledValue()
    {
        Assert.That(
            KahunaSessionLifetime.AbandonedReleaseAgeMs(
                CamusDBOptions.Default with { AbandonedTransactionReleaseAfterMs = 120_000 }),
            Is.EqualTo(120_000));

        Assert.That(
            KahunaSessionLifetime.AbandonedReleaseAgeMs(
                CamusDBOptions.Default with { AbandonedTransactionReleaseAfterMs = -1 }),
            Is.Null,
            "a negative age disables the release entirely");
    }

    [Test]
    public void AbandonedReleaseAge_BelowSerializableLifetime_IsRejected()
    {
        // A session may live for the whole serializable lifetime, so an age under it could release the
        // holdings of a transaction that is still running.
        ConfigDefinition config = new()
        {
            MaxSerializableTransactionLifetimeMs = 3_600_000,
            AbandonedTransactionReleaseAfterMs = 60_000,
        };

        CamusDBException ex = Assert.Throws<CamusDBException>(() => config.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("abandoned_transaction_release_after_ms"));
        Assert.That(ex.Message, Does.Contain("max_serializable_transaction_lifetime_ms"));
    }

    [Test]
    public void AbandonedReleaseAge_DeriveAndDisableAreAccepted()
    {
        Assert.DoesNotThrow(() => new ConfigDefinition { AbandonedTransactionReleaseAfterMs = 0 }.Validate());
        Assert.DoesNotThrow(() => new ConfigDefinition { AbandonedTransactionReleaseAfterMs = -1 }.Validate());
    }

    // ── Partition placement + leader balancing ───────────────────────────────

    [Test]
    public void PlacementAndBalancerKnobs_OverrideClusterBaseline()
    {
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Kahuna = new KahunaOptionsConfig
            {
                ReplicationFactor = 3,
                Zone = "rack-a",
                EnablePlacementRebalancer = true,
                PlacementPassIntervalMs = 2_000,
                MaxReplicaMovesPerPass = 6,
                MaxConcurrentReplicaTransfers = 2,
                MaxConcurrentReplicaRepairs = 4,
                ReplicaCountDeadband = 0,
                DecommissionDrainTimeoutMs = 60_000,
                EnableLeaderBalancer = true,
                LeaderBalancerIntervalMs = 10_000,
                LeaderBalancerReportIntervalMs = 2_500,
                LeaderBalancerReportTtlMs = 12_000,
                MinLeaderStabilityMs = 3_000,
            },
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.ReplicationFactor, Is.EqualTo(3));
        Assert.That(built.Zone, Is.EqualTo("rack-a"));
        Assert.That(built.EnablePlacementRebalancer, Is.True);
        Assert.That(built.PlacementPassInterval, Is.EqualTo(TimeSpan.FromMilliseconds(2_000)));
        Assert.That(built.MaxReplicaMovesPerPass, Is.EqualTo(6));
        Assert.That(built.MaxConcurrentReplicaTransfers, Is.EqualTo(2));
        Assert.That(built.MaxConcurrentReplicaRepairs, Is.EqualTo(4));
        Assert.That(built.ReplicaCountDeadband, Is.EqualTo(0));
        Assert.That(built.DecommissionDrainTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(60_000)));
        Assert.That(built.EnableLeaderBalancer, Is.True);
        Assert.That(built.LeaderBalancerInterval, Is.EqualTo(TimeSpan.FromMilliseconds(10_000)));
        Assert.That(built.LeaderBalancerReportInterval, Is.EqualTo(TimeSpan.FromMilliseconds(2_500)));
        Assert.That(built.LeaderBalancerReportTtl, Is.EqualTo(TimeSpan.FromMilliseconds(12_000)));
        Assert.That(built.MinLeaderStability, Is.EqualTo(TimeSpan.FromMilliseconds(3_000)));
    }

    [Test]
    public void UnsetPlacementKnobs_KeepKahunaDefaults()
    {
        ConfigDefinition config = new() { DataDir = "/data/camus" };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.ReplicationFactor, Is.EqualTo(0), "full replication stays the default");
        Assert.That(built.Zone, Is.Null);
        Assert.That(built.EnablePlacementRebalancer, Is.False);
        Assert.That(built.PlacementPassInterval, Is.EqualTo(TimeSpan.FromSeconds(5)));
        Assert.That(built.MaxReplicaMovesPerPass, Is.EqualTo(4));
        Assert.That(built.MaxConcurrentReplicaTransfers, Is.EqualTo(1));
        Assert.That(built.MaxConcurrentReplicaRepairs, Is.EqualTo(3));
        Assert.That(built.ReplicaCountDeadband, Is.EqualTo(1));
        Assert.That(built.DecommissionDrainTimeout, Is.EqualTo(TimeSpan.FromMinutes(2)));
        Assert.That(built.EnableLeaderBalancer, Is.False);
        Assert.That(built.LeaderBalancerInterval, Is.EqualTo(TimeSpan.FromSeconds(30)));
    }

    [Test]
    public void NegativeReplicationFactor_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { ReplicationFactor = -1 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("replication_factor"));
    }

    [Test]
    public void BlankZone_IsRejected()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { Zone = "  " }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("zone"));
    }

    [Test]
    public void ReportTtlAtOrBelowReportInterval_IsRejected()
    {
        // The cross-check compares the EFFECTIVE pair: a TTL lowered below the default 5 s report
        // interval must be caught even when the interval key itself is untouched.
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { LeaderBalancerReportTtlMs = 4_000 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("leader_balancer_report_ttl_ms"));
    }

    [Test]
    public void JoinExisting_SeedsFlowFromPeers()
    {
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Mode = "cluster",
            JoinExisting = true,
            Peers = ["10.0.0.1:7070", "10.0.0.2:7072"],
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.JoinExistingSeeds, Is.EqualTo(new[] { "10.0.0.1:7070", "10.0.0.2:7072" }));
    }

    [Test]
    public void JoinExistingOff_LeavesSeedsNull()
    {
        ConfigDefinition config = new()
        {
            DataDir = "/data/camus",
            Mode = "cluster",
            Peers = ["10.0.0.1:7070"],
        };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.JoinExistingSeeds, Is.Null, "an ordinary boot must never be mistaken for a join");
    }

    [Test]
    public void NonPositivePlacementKnobs_AreRejected()
    {
        Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { PlacementPassIntervalMs = 0 }.Validate());
        Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { MaxReplicaMovesPerPass = 0 }.Validate());
        Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { MaxConcurrentReplicaTransfers = 0 }.Validate());
        Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { MaxConcurrentReplicaRepairs = 0 }.Validate());
        Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { ReplicaCountDeadband = -1 }.Validate());
        Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { DecommissionDrainTimeoutMs = 0 }.Validate());
        Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { MinLeaderStabilityMs = 0 }.Validate());
    }

    [Test]
    public void LoadSplitKnobs_MapToEmbeddedOptions()
    {
        KahunaOptionsConfig kahuna = new()
        {
            RangeSplitLoadThreshold = 250.5,
            RangeSplitLoadMinQueueDepth = 16,
            RangeSplitLoadMinCommitWaitMs = 12.5,
            RangeSplitLoadWindowMs = 20_000,
            RangeSplitLoadPollIntervalMs = 2_000,
            RangeSplitLoadImbalanceMax = 0.9,
            RangeSplitSettleWindowMs = 30_000,
            RangeSplitIndivisibleCooldownMs = 60_000,
            RangeMergeMinSize = 7,
            RangeMoveSettleTimeoutMs = 4_000,
            EnableLoadReports = true,
        };

        Assert.DoesNotThrow(() => kahuna.Validate());

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb("/tmp/load-split", kahuna, CamusDBOptions.Default);

        Assert.That(built.RangeSplitLoadThreshold, Is.EqualTo(250.5));
        Assert.That(built.RangeSplitLoadMinQueueDepth, Is.EqualTo(16));
        Assert.That(built.RangeSplitLoadMinCommitWaitMs, Is.EqualTo(12.5));
        Assert.That(built.RangeSplitLoadWindow, Is.EqualTo(TimeSpan.FromMilliseconds(20_000)));
        Assert.That(built.RangeSplitLoadPollInterval, Is.EqualTo(TimeSpan.FromMilliseconds(2_000)));
        Assert.That(built.RangeSplitLoadImbalanceMax, Is.EqualTo(0.9));
        Assert.That(built.RangeSplitSettleWindow, Is.EqualTo(TimeSpan.FromMilliseconds(30_000)));
        Assert.That(built.RangeSplitIndivisibleCooldown, Is.EqualTo(TimeSpan.FromMilliseconds(60_000)));
        Assert.That(built.RangeMergeMinSize, Is.EqualTo(7));
        Assert.That(built.RangeMoveSettleTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(4_000)));
        Assert.That(built.EnableLoadReports, Is.True);
    }

    [Test]
    public void UnsetLoadSplitKnobs_KeepKahunaDefaults()
    {
        // Every knob except the threshold inherits Kahuna's own default, so an operator who sets one
        // key does not silently re-tune the rest. The threshold itself is pinned to 0 in the CamusDB
        // baseline, so a deployment that asks for nothing gets no heat-based splitting.
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/load-split-defaults", new KahunaOptionsConfig(), CamusDBOptions.Default);

        Assert.That(built.RangeSplitLoadThreshold, Is.EqualTo(0), "auto-split must never arrive unasked");
        Assert.That(built.RangeSplitLoadMinQueueDepth, Is.EqualTo(8));
        Assert.That(built.RangeSplitLoadMinCommitWaitMs, Is.EqualTo(0));
        Assert.That(built.RangeSplitLoadWindow, Is.EqualTo(TimeSpan.FromSeconds(15)));
        Assert.That(built.RangeSplitLoadPollInterval, Is.EqualTo(TimeSpan.FromSeconds(5)));
        Assert.That(built.RangeSplitLoadImbalanceMax, Is.EqualTo(0.8));
        Assert.That(built.RangeSplitSettleWindow, Is.EqualTo(TimeSpan.FromSeconds(10)));
        Assert.That(built.RangeSplitIndivisibleCooldown, Is.EqualTo(TimeSpan.FromMinutes(5)));
        Assert.That(built.RangeMergeMinSize, Is.EqualTo(10));
        Assert.That(built.RangeMoveSettleTimeout, Is.EqualTo(TimeSpan.FromSeconds(10)),
            "the drain wait must inherit Kahuna's own default; a shorter one refuses every attempt under load");
        Assert.That(built.EnableLoadReports, Is.False);
    }

    [Test]
    public void ClusterBaseline_PinsLoadSplitOff()
    {
        ConfigDefinition config = new() { DataDir = "/data/camus", Mode = "cluster", InitialPartitions = 3 };

        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildCluster(config, CamusDBOptions.Default);

        Assert.That(built.RangeSplitLoadThreshold, Is.EqualTo(0));
        Assert.That(built.RangeSplitThreshold, Is.EqualTo(0));
    }

    [Test]
    public void NegativeMoveSettleTimeout_IsRejected()
    {
        // 0 is legitimate — it means "do not wait, refuse an attempt that meets an unsettled intent".
        Assert.DoesNotThrow(() => new KahunaOptionsConfig { RangeMoveSettleTimeoutMs = 0 }.Validate());

        Assert.That(
            Assert.Throws<CamusDBException>(
                () => new KahunaOptionsConfig { RangeMoveSettleTimeoutMs = -1 }.Validate())!.Message,
            Does.Contain("range_move_settle_timeout_ms"));
    }

    [Test]
    public void ScanPageRetryBudget_MapsValidatesAndKeepsTheDefault()
    {
        // Mapping: a configured budget reaches the embedded options.
        KahunaOptionsConfig kahuna = new() { ScanPageRetryBudgetMs = 4_000 };
        Assert.DoesNotThrow(() => kahuna.Validate());
        EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/scan-budget", kahuna, CamusDBOptions.Default);
        Assert.That(built.ScanPageRetryBudgetMs, Is.EqualTo(4_000));

        // Unset keeps Kahuna's default, which must sit below the shipped 10 s client command deadline —
        // a budget at or above the deadline raises the named scan error into a call the client has
        // already cancelled, so the diagnosis never reaches a caller.
        EmbeddedKahunaOptions defaults = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            "/tmp/scan-budget-default", new KahunaOptionsConfig(), CamusDBOptions.Default);
        Assert.That(defaults.ScanPageRetryBudgetMs, Is.EqualTo(5_000));
        Assert.That(defaults.ScanPageRetryBudgetMs, Is.LessThan(10_000),
            "the budget must fire below the default client command deadline or it is unobservable");

        // A non-positive budget would restore the unbounded silent retry loop the setting rules out.
        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { ScanPageRetryBudgetMs = 0 }.Validate())!.Message,
            Does.Contain("scan_page_retry_budget_ms"));
        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { ScanPageRetryBudgetMs = -1 }.Validate())!.Message,
            Does.Contain("scan_page_retry_budget_ms"));
    }

    [Test]
    public void NegativeLoadSplitKnobs_AreRejected()
    {
        CamusDBException threshold = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { RangeSplitLoadThreshold = -1 }.Validate())!;
        Assert.That(threshold.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(threshold.Message, Does.Contain("range_split_load_threshold"));

        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { RangeSplitLoadMinQueueDepth = -1 }.Validate())!.Message,
            Does.Contain("range_split_load_min_queue_depth"));

        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { RangeSplitLoadMinCommitWaitMs = -0.5 }.Validate())!.Message,
            Does.Contain("range_split_load_min_commit_wait_ms"));

        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { RangeSplitLoadWindowMs = 0 }.Validate())!.Message,
            Does.Contain("range_split_load_window_ms"));

        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { RangeSplitLoadPollIntervalMs = 0 }.Validate())!.Message,
            Does.Contain("range_split_load_poll_interval_ms"));

        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { RangeSplitIndivisibleCooldownMs = -1 }.Validate())!.Message,
            Does.Contain("range_split_indivisible_cooldown_ms"));

        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { RangeMergeMinSize = -1 }.Validate())!.Message,
            Does.Contain("range_merge_min_size"));
    }

    [Test]
    public void ImbalanceCeilingOutsideItsBand_IsRejected()
    {
        // At or below 0.5 no split can ever be accepted, because no split leaves less than half the
        // writes on its heavier child. Above 1.0 no split is ever refused, so a single hot key would
        // split its range again and again.
        foreach (double outOfBand in new[] { 0.5, 0.25, 1.01 })
        {
            CamusDBException ex = Assert.Throws<CamusDBException>(
                () => new KahunaOptionsConfig { RangeSplitLoadImbalanceMax = outOfBand }.Validate())!;
            Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
            Assert.That(ex.Message, Does.Contain("range_split_load_imbalance_max"));
        }

        Assert.DoesNotThrow(() => new KahunaOptionsConfig { RangeSplitLoadImbalanceMax = 1.0 }.Validate());
        Assert.DoesNotThrow(() => new KahunaOptionsConfig { RangeSplitLoadImbalanceMax = 0.51 }.Validate());
    }

    [Test]
    public void PollIntervalAtOrAboveTheLoadWindow_IsRejected()
    {
        CamusDBException both = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig
            {
                RangeSplitLoadWindowMs = 10_000,
                RangeSplitLoadPollIntervalMs = 10_000,
            }.Validate())!;
        Assert.That(both.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(both.Message, Does.Contain("range_split_load_poll_interval_ms"));
        Assert.That(both.Message, Does.Contain("range_split_load_window_ms"));

        // The cross-check compares the EFFECTIVE pair, so a window lowered below the default 5000 ms
        // poll interval is caught with the interval key untouched.
        CamusDBException oneSided = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { RangeSplitLoadWindowMs = 3_000 }.Validate())!;
        Assert.That(oneSided.Message, Does.Contain("range_split_load_poll_interval_ms"));
    }

    [Test]
    public void SettleWindowShorterThanLeaderStability_IsRejected()
    {
        // Kahuna raises an ArgumentException from the node constructor for this pair. Catching it
        // here turns a startup crash into a named configuration error.
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig
            {
                RangeSplitSettleWindowMs = 2_000,
                MinLeaderStabilityMs = 5_000,
            }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("range_split_settle_window_ms"));
        Assert.That(ex.Message, Does.Contain("min_leader_stability_ms"));

        // The default leader-stability window is 5000 ms, so a settle window below it must be caught
        // with the stability key untouched.
        Assert.That(
            Assert.Throws<CamusDBException>(() => new KahunaOptionsConfig { RangeSplitSettleWindowMs = 1_000 }.Validate())!.Message,
            Does.Contain("range_split_settle_window_ms"));

        // Equal is acceptable: Kahuna's own bound is >=, not >.
        Assert.DoesNotThrow(
            () => new KahunaOptionsConfig { RangeSplitSettleWindowMs = 5_000, MinLeaderStabilityMs = 5_000 }.Validate());
    }

    [Test]
    public void ZeroSettleWindow_IsRejected()
    {
        // Kahuna reads 0 as "no settle window". CamusDB does not accept it: a fresh child starts warm
        // from its inherited histogram, so an unsuppressed re-evaluation turns one hot range into a
        // split storm.
        CamusDBException ex = Assert.Throws<CamusDBException>(
            () => new KahunaOptionsConfig { RangeSplitSettleWindowMs = 0 }.Validate())!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidConfig));
        Assert.That(ex.Message, Does.Contain("range_split_settle_window_ms"));
    }
}
