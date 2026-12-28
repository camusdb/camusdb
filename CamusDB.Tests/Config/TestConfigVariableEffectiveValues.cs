/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;

using CamusDB.Core;
using CamusDB.Core.Config;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;
using Kahuna;

namespace CamusDB.Tests.Config;

/// <summary>
/// Covers the <c>value</c> and <c>default</c> columns of <c>SHOW VARIABLES</c> where they depend on
/// more than <see cref="CamusDBOptions.Default"/>: the defaults that depend on the node's mode, and
/// the <c>kahuna.*</c> rows, which come from the options the embedded node was built with.
///
/// <para>Non-parallelizable because the <c>data_dir</c> default reads <c>CAMUS_HOME</c>, which these
/// tests set to a temporary path so that the expected default does not depend on the machine.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestConfigVariableEffectiveValues
{
    private string? savedCamusHome;

    [SetUp]
    public void SetUp()
    {
        savedCamusHome = Environment.GetEnvironmentVariable("CAMUS_HOME");
        Environment.SetEnvironmentVariable("CAMUS_HOME", Path.Combine(Path.GetTempPath(), "camusdb-show-variables-test"));
    }

    [TearDown]
    public void TearDown() => Environment.SetEnvironmentVariable("CAMUS_HOME", savedCamusHome);

    private static Dictionary<string, ConfigVariable> Describe(
        CamusDBOptions options, bool isClusterMode = false, EmbeddedKahunaOptions? runningKahuna = null)
        => ConfigVariableCatalog.Describe(options, isClusterMode, runningKahuna)
            .ToDictionary(v => v.Name, StringComparer.Ordinal);

    // ── defaults that depend on the mode ──────────────────────────────────────

    /// <summary>
    /// The <c>data_dir</c> default is the location an unconfigured node uses, in both modes. The old
    /// default was <c>Data</c> under the working directory, which no node started from configuration
    /// uses.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public void DataDirDefaultIsTheUserDataLocation(bool isClusterMode)
    {
        ConfigVariable dataDir = Describe(CamusDBOptions.Default, isClusterMode)["data_dir"];

        Assert.AreEqual(ConfigLocator.DefaultDataDirectory(), dataDir.Default);
        Assert.AreEqual(Path.Combine(Path.GetTempPath(), "camusdb-show-variables-test", "data"), dataDir.Default);
    }

    [TestCase(false, "1")]
    [TestCase(true, "3")]
    public void InitialPartitionsDefaultFollowsTheMode(bool isClusterMode, string expected)
    {
        Assert.AreEqual(expected, Describe(CamusDBOptions.Default, isClusterMode)["initial_partitions"].Default);
    }

    /// <summary>
    /// The value column still reports what the engine runs with. Only the default follows the mode.
    /// </summary>
    [Test]
    public void ValueOfInitialPartitionsIsTheEnginesOwn()
    {
        ConfigVariable partitions = Describe(CamusDBOptions.Default with { ClusterPartitionCount = 5 }, isClusterMode: true)["initial_partitions"];

        Assert.AreEqual("5", partitions.Value);
        Assert.AreEqual("3", partitions.Default);
    }

    /// <summary>
    /// A setting whose default does not depend on the mode reports the same default as before.
    /// </summary>
    [Test]
    public void ModeIndependentDefaultsAreUnchanged()
    {
        Dictionary<string, ConfigVariable> standalone = Describe(CamusDBOptions.Default);

        Assert.AreEqual("true", standalone["spill_enabled"].Default);
        Assert.AreEqual("30000", standalone["ttl_span_lease_ms"].Default);
        Assert.AreEqual("serializable", standalone["default_isolation_level"].Default);
    }

    /// <summary>
    /// A server node gets its directory from the resolver. An empty <c>data_dir</c> must resolve to
    /// the user data location even when <see cref="ConfigResolver.ApplyEffectiveDefaults"/> did not
    /// run, and never to <c>Data</c> under the working directory.
    /// </summary>
    [Test]
    public void ResolverFallsBackToTheUserDataLocation()
    {
        CamusDBOptions resolved = ConfigResolver.Resolve(new ConfigDefinition { DataDir = "" });

        Assert.AreEqual(ConfigLocator.DefaultDataDirectory(), resolved.DataDirectory);
        Assert.AreNotEqual(Path.GetFullPath("Data"), resolved.DataDirectory);
    }

    // ── kahuna.* rows ─────────────────────────────────────────────────────────

    /// <summary>
    /// A standalone node with no <c>kahuna:</c> section, built the way the host builds it. Each key
    /// shows the value the node runs with, in both columns, and its source stays <c>default</c>.
    /// </summary>
    [Test]
    public void UnsetKahunaKeysShowTheValueTheNodeRunsWith()
    {
        CamusDBOptions options = CamusDBOptions.Default;
        EmbeddedKahunaOptions running = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            options.DataDirectory, new KahunaOptionsConfig(), options);

        Dictionary<string, ConfigVariable> rows = Describe(options, isClusterMode: false, running);

        ConfigVariable onePhase = rows["kahuna.one_phase_apply_time_validation"];
        Assert.AreEqual("true", onePhase.Value);
        Assert.AreEqual("true", onePhase.Default);
        Assert.AreEqual(ConfigValueSource.Default, onePhase.Source);

        ConfigVariable sessions = rows["kahuna.max_concurrent_sessions"];
        Assert.AreEqual("0", sessions.Value);
        Assert.AreEqual("0", sessions.Default);
        Assert.AreEqual(ConfigValueSource.Default, sessions.Source);

        Assert.AreEqual("rocksdb", rows["kahuna.storage"].Value);
        Assert.AreEqual("v2", rows["kahuna.storage_revision"].Value);

        // A duration renders in the unit of its key: 100 ms, not 00:00:00.1.
        Assert.AreEqual("100", rows["kahuna.heartbeat_interval_ms"].Value);

        // The engine field is null, so the node uses Kommander's default, which CamusDB does not carry.
        Assert.IsNull(rows["kahuna.raft_snapshot_max_pending_bytes"].Value);
        Assert.IsNull(rows["kahuna.raft_snapshot_max_pending_bytes"].Default);

        // Every row that is unset in the configuration has the same value and default.
        foreach (ConfigVariable row in rows.Values.Where(r => r.Name.StartsWith("kahuna.", StringComparison.Ordinal)))
            Assert.AreEqual(row.Default, row.Value, row.Name);
    }

    /// <summary>
    /// A set key shows the value the node runs with, which is the configured one, and keeps its
    /// configured source. Its default is still the baseline value.
    /// </summary>
    [Test]
    public void SetKahunaKeyShowsItsValueAndConfigSource()
    {
        CamusDBOptions options = CamusDBOptions.Default with
        {
            Kahuna = new KahunaOptionsConfig { MaxConcurrentSessions = 12, OnePhaseApplyTimeValidation = false },
            ValueSources = new Dictionary<string, ConfigValueSource>(StringComparer.OrdinalIgnoreCase)
            {
                ["kahuna.max_concurrent_sessions"] = ConfigValueSource.ConfigFile,
                ["kahuna.one_phase_apply_time_validation"] = ConfigValueSource.ConfigFile,
            },
        };

        EmbeddedKahunaOptions running = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(
            options.DataDirectory, options.Kahuna, options);

        Dictionary<string, ConfigVariable> rows = Describe(options, isClusterMode: false, running);

        Assert.AreEqual("12", rows["kahuna.max_concurrent_sessions"].Value);
        Assert.AreEqual("0", rows["kahuna.max_concurrent_sessions"].Default);
        Assert.AreEqual(ConfigValueSource.ConfigFile, rows["kahuna.max_concurrent_sessions"].Source);

        Assert.AreEqual("false", rows["kahuna.one_phase_apply_time_validation"].Value);
        Assert.AreEqual("true", rows["kahuna.one_phase_apply_time_validation"].Default);
        Assert.AreEqual(ConfigValueSource.ConfigFile, rows["kahuna.one_phase_apply_time_validation"].Source);
    }

    /// <summary>
    /// The value column reads the running node, so a node built with values that differ from the
    /// configuration shows the node's values.
    /// </summary>
    [Test]
    public void KahunaValuesComeFromTheRunningNode()
    {
        EmbeddedKahunaOptions running = new() { Storage = "memory", WalStorage = "memory", StartElectionTimeout = 150 };

        Dictionary<string, ConfigVariable> rows = Describe(CamusDBOptions.Default, isClusterMode: false, running);

        Assert.AreEqual("memory", rows["kahuna.storage"].Value);
        Assert.AreEqual("rocksdb", rows["kahuna.storage"].Default);
        Assert.AreEqual("150", rows["kahuna.start_election_timeout_ms"].Value);
    }

    /// <summary>
    /// Without a running node the values are built from the configuration the same way the host
    /// builds them, so an unset key still shows the baseline value and not NULL.
    /// </summary>
    [Test]
    public void WithoutARunningNodeKahunaValuesAreBuiltFromTheConfiguration()
    {
        Dictionary<string, ConfigVariable> rows = Describe(CamusDBOptions.Default);

        Assert.AreEqual("true", rows["kahuna.one_phase_apply_time_validation"].Value);
        Assert.AreEqual("0", rows["kahuna.max_concurrent_sessions"].Value);
    }

    /// <summary>
    /// The cluster baseline differs from the standalone one, and the default column follows the mode.
    /// </summary>
    [Test]
    public void KahunaDefaultsFollowTheModeBaseline()
    {
        Assert.AreEqual("500", Describe(CamusDBOptions.Default, isClusterMode: false)["kahuna.start_election_timeout_ms"].Default);
        Assert.AreEqual("2000", Describe(CamusDBOptions.Default, isClusterMode: true)["kahuna.start_election_timeout_ms"].Default);

        Assert.AreEqual("true", Describe(CamusDBOptions.Default, isClusterMode: true)["kahuna.one_phase_apply_time_validation"].Default);

        Assert.AreEqual("false", Describe(CamusDBOptions.Default, isClusterMode: false)["kahuna.durable_staged_commit"].Default);
        Assert.AreEqual("true", Describe(CamusDBOptions.Default, isClusterMode: true)["kahuna.durable_staged_commit"].Default);

        Assert.AreEqual("0", Describe(CamusDBOptions.Default, isClusterMode: true)["kahuna.commit_admission_lag_ms"].Default);
    }

    /// <summary>
    /// Some <c>kahuna.*</c> defaults depend on other settings of the node. The default is computed with
    /// the node's own options, so an unset key shows the same value and default.
    /// </summary>
    [Test]
    public void KahunaDefaultsUseTheNodesOwnOptions()
    {
        CamusDBOptions options = CamusDBOptions.Default with { MaxSerializableTransactionLifetimeMs = 7_200_000 };

        ConfigVariable timeout = Describe(options)["kahuna.max_transaction_timeout_ms"];

        Assert.AreEqual("7200000", timeout.Value);
        Assert.AreEqual("7200000", timeout.Default);
    }

    // ── the read-back map ─────────────────────────────────────────────────────

    /// <summary>
    /// Every <c>kahuna.*</c> key has a read-back entry, and no entry names a key that does not exist.
    /// </summary>
    [Test]
    public void EveryKahunaKeyHasAReadBackEntry()
    {
        HashSet<string> keys = KahunaSettings().Select(p => p.Name).ToHashSet(StringComparer.Ordinal);

        CollectionAssert.AreEquivalent(keys, KahunaConfigReadBack.Fields.Keys);
    }

    /// <summary>
    /// Every entry names a real property of <see cref="EmbeddedKahunaOptions"/>, which is the name
    /// <c>GET /v1/engine-settings</c> reports the value under.
    /// </summary>
    [Test]
    public void EveryReadBackEntryNamesARealEngineProperty()
    {
        HashSet<string> engineProperties = typeof(EmbeddedKahunaOptions)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Select(p => p.Name)
            .ToHashSet(StringComparer.Ordinal);

        foreach ((string key, KahunaSettingField field) in KahunaConfigReadBack.Fields)
            Assert.That(engineProperties, Does.Contain(field.EngineProperty), key);
    }

    /// <summary>
    /// The read-back of each key gives back the value <see cref="EmbeddedKahunaOptionsBuilder.ApplyOverrides"/>
    /// wrote for it, in the key's unit. Each key is set alone to two different values and must follow
    /// both: an entry that reads the wrong field, or converts with the wrong unit, cannot match both.
    /// </summary>
    [Test]
    public void EveryKahunaKeyReadsBackTheValueItWasSetTo()
    {
        List<string> failures = [];
        int index = 0;

        foreach (PropertyInfo property in KahunaSettings())
        {
            index++;

            foreach (object value in TwoValues(property, index))
            {
                KahunaOptionsConfig config = new();
                property.SetValue(config, value);

                // The environment reaches Solarium only on a node that runs Solarium.
                if (property.Name == nameof(KahunaOptionsConfig.SolariumEnvironment))
                    config.Storage = EmbeddedKahunaOptionsBuilder.SolariumEngine;

                EmbeddedKahunaOptions built = EmbeddedKahunaOptionsBuilder.BuildForMode(false, config, CamusDBOptions.Default);
                object? readBack = KahunaConfigReadBack.Read(built, property.Name);

                string expected = Convert.ToString(value, CultureInfo.InvariantCulture)!;
                string? actual = readBack is null ? null : Convert.ToString(readBack, CultureInfo.InvariantCulture);

                if (expected != actual)
                    failures.Add($"{property.Name}: set {expected}, read back {actual ?? "null"}");
            }
        }

        Assert.IsEmpty(failures, string.Join(Environment.NewLine, failures));
    }

    private static IEnumerable<PropertyInfo> KahunaSettings()
        => typeof(KahunaOptionsConfig)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.SetMethod is not null);

    /// <summary>
    /// Two different valid values for a key. Most keys take any value of their type. A few keys have
    /// a rule in <see cref="EmbeddedKahunaOptionsBuilder.ApplyOverrides"/> that would change the value,
    /// so they get values that satisfy it.
    /// </summary>
    private static object[] TwoValues(PropertyInfo property, int index)
    {
        Type type = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;

        switch (property.Name)
        {
            // Raised to the serializable transaction lifetime (3,600,000 ms by default) when lower.
            case nameof(KahunaOptionsConfig.MaxTransactionTimeoutMs):
                return [3_700_001, 3_800_003];

            // Must not exceed the shared cache, which the machine's memory sizes when it is not set.
            case nameof(KahunaOptionsConfig.RocksdbSharedMemtableBudgetMb):
                return [3, 5];

            // Must stay at or above the memtable budget the machine's memory sizes.
            case nameof(KahunaOptionsConfig.RocksdbSharedMemoryBudgetMb):
                return [50_001, 60_007];

            case nameof(KahunaOptionsConfig.Storage):
            case nameof(KahunaOptionsConfig.WalStorage):
                return ["memory", "sqlite"];

            case nameof(KahunaOptionsConfig.RaftLostAcknowledgedEntriesPolicy):
                return ["quarantine", "accept_and_log"];
        }

        if (type == typeof(bool))
            return [true, false];

        if (type == typeof(int))
            return [1_000 + index * 7, 2_000 + index * 11];

        if (type == typeof(long))
            return [9_000_000_000L + index, 8_000_000_000L + index];

        if (type == typeof(double))
            return [0.25 + index / 1000.0, 0.75 + index / 1000.0];

        if (type == typeof(string))
            return ["a-" + property.Name, "b-" + property.Name];

        throw new NotSupportedException($"No test values for {property.Name} of type {type.Name}");
    }
}
