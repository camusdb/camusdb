
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using CommandLine;

using CamusDB.Core;
using CamusDB.Core.Config;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

using Kahuna.Shared.KeyValue;

namespace CamusDB.Tests.Config;

/// <summary>
/// Merge-precedence tests for YAML / CLI resolution and the process-wide knobs it applies.
///
/// <para>Serial: two cases set and restore the <c>CAMUS_KEY_RANGE_SHARDING</c> environment variable to
/// prove it overrides the YAML. Environment variables are process-wide, so a concurrent fixture reading
/// one mid-assertion would see the other's value. Resolution itself is now pure — it returns options
/// rather than writing statics — so nothing else here needs isolating.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestConfigResolver
{
    [Test]
    public void YamlOnlyValueUsedWhenNoCliOverride()
    {
        ConfigDefinition config = new ConfigReader().Read("mode: cluster\nhttp_port: 6001");

        Assert.That(config.Mode, Is.EqualTo("cluster"));
        Assert.That(config.HttpPort, Is.EqualTo(6001));
    }

    [Test]
    public void CliOverridesYaml_IncludingClusterToStandalone()
    {
        ConfigDefinition config = new ConfigReader().Read("mode: cluster\nhttp_port: 6001");

        ConfigResolver.ApplyCliOverrides(config, new ConfigCliOverrides
        {
            Mode = "standalone",
            HttpPort = 5095,
        });

        Assert.That(config.Mode, Is.EqualTo("standalone"));
        Assert.That(config.HttpPort, Is.EqualTo(5095));
        Assert.That(config.IsClusterMode, Is.False);
    }

    [Test]
    public void CliDoesNotOverrideYamlWhenFlagOmitted()
    {
        ConfigDefinition config = new ConfigReader().Read("raft_host: db-host\nraft_port: 8080");

        ConfigResolver.ApplyCliOverrides(config, new ConfigCliOverrides
        {
            Mode = "standalone",
        });

        Assert.That(config.RaftHost, Is.EqualTo("db-host"));
        Assert.That(config.RaftPort, Is.EqualTo(8080));
    }

    [Test]
    public void GrpcPortFlagOverridesYaml()
    {
        ConfigDefinition config = new ConfigReader().Read("grpc_port: 6001");

        ConfigResolver.ApplyCliOverrides(config, ParseCli("--grpc-port", "7096"));

        Assert.That(config.GrpcPort, Is.EqualTo(7096));
        Assert.That(config.KeySources["grpc_port"], Is.EqualTo(ConfigValueSource.CommandLine));
    }

    [Test]
    public void OmittedGrpcPortFlagLeavesYamlValueIntact()
    {
        ConfigDefinition config = new ConfigReader().Read("grpc_port: 6001");

        ConfigResolver.ApplyCliOverrides(config, ParseCli("--http-port", "5095"));

        Assert.That(config.GrpcPort, Is.EqualTo(6001));
    }

    [Test]
    public void OutOfRangeGrpcPortFlagIsRejected()
    {
        // The file is validated before the flags apply; the host validates again afterwards, and that
        // second pass is what catches a bad port that arrived on the command line.
        ConfigDefinition config = new ConfigReader().Read("");

        ConfigResolver.ApplyCliOverrides(config, ParseCli("--grpc-port", "70000"));

        Assert.That(() => config.Validate(), Throws.Exception.With.Message.Contains("grpc_port"));
    }

    private static ConfigCliOverrides ParseCli(params string[] args)
    {
        CamusCommandLineOptions? opts = null;
        Parser.Default.ParseArguments<CamusCommandLineOptions>(args).WithParsed(o => opts = o);

        Assert.That(opts, Is.Not.Null, $"CLI failed to parse: {string.Join(' ', args)}");
        return opts!.ToOverrides();
    }

    [Test]
    public void Resolve_SetsDefaultIsolationLevelFromYaml()
    {

            ConfigDefinition config = new ConfigReader().Read("default_isolation_level: read_committed");
            CamusDBOptions resolved = ConfigResolver.Resolve(config);

            Assert.That(resolved.DefaultIsolationLevel, Is.EqualTo(CamusIsolationLevel.ReadCommitted));
    }

    [Test]
    public void Resolve_SetsDefaultTransactionLockingFromYaml()
    {

            ConfigDefinition config = new ConfigReader().Read("default_transaction_locking: optimistic");
            CamusDBOptions resolved = ConfigResolver.Resolve(config);

            Assert.That(resolved.DefaultTransactionLocking, Is.EqualTo(KeyValueTransactionLocking.Optimistic));
    }

    [Test]
    public void Resolve_SetsDefaultTransactionPriorityFromYaml()
    {
        ConfigDefinition config = new ConfigReader().Read("default_transaction_priority: background");
        CamusDBOptions resolved = ConfigResolver.Resolve(config);

        Assert.That(resolved.DefaultTransactionPriority, Is.EqualTo(TransactionPriority.Background));
    }

    [Test]
    public void Resolve_SetsTransactionAdmissionWaitFromYaml()
    {
        ConfigDefinition config = new ConfigReader().Read("transaction_admission_wait_ms: 1500");
        CamusDBOptions resolved = ConfigResolver.Resolve(config);

        Assert.That(resolved.TransactionAdmissionWaitMs, Is.EqualTo(1_500));
    }

    [Test]
    public void Resolve_SetsTransactionClientLeaseFromYaml()
    {
        Assert.That(ConfigResolver.Resolve(new ConfigReader().Read("transaction_client_lease_ms: 4000")).TransactionClientLeaseMs, Is.EqualTo(4_000));
        Assert.That(ConfigResolver.Resolve(new ConfigReader().Read("transaction_client_lease_ms: 0")).TransactionClientLeaseMs, Is.Zero);

        // Absent, the lease is on with its default, so a crashed node's transactions free their locks.
        Assert.That(ConfigResolver.Resolve(new ConfigReader().Read("default_isolation_level: serializable")).TransactionClientLeaseMs, Is.EqualTo(10_000));
    }

    [Test]
    public void TransactionAdmissionWait_DefaultsToZeroWhenKeyAbsent()
    {
        // Zero means "leave the node's own budget in force" — the engine imposes no door-wait of its
        // own unless an operator asks for one.
        ConfigDefinition config = new ConfigReader().Read("default_isolation_level: serializable");
        CamusDBOptions resolved = ConfigResolver.Resolve(config);

        Assert.That(resolved.TransactionAdmissionWaitMs, Is.Zero);
    }

    [Test]
    public void DefaultTransactionPriority_DefaultsToNormalWhenKeyAbsent()
    {
        ConfigDefinition config = new ConfigReader().Read("default_isolation_level: serializable");
        CamusDBOptions resolved = ConfigResolver.Resolve(config);

        Assert.That(resolved.DefaultTransactionPriority, Is.EqualTo(TransactionPriority.Normal));
    }

    [Test]
    public void DefaultTransactionLocking_DefaultsToPessimisticWhenKeyAbsent()
    {
        // No default_transaction_locking key present → the ConfigDefinition default resolves to Pessimistic.
        ConfigDefinition config = new ConfigReader().Read("default_isolation_level: serializable");
        Assert.That(config.ParseDefaultTransactionLocking(), Is.EqualTo(KeyValueTransactionLocking.Pessimistic));
    }

    [Test]
    public void Resolve_KeyRangeShardingFromYaml()
    {
        string? prevEnv = Environment.GetEnvironmentVariable("CAMUS_KEY_RANGE_SHARDING");
        try
        {
            Environment.SetEnvironmentVariable("CAMUS_KEY_RANGE_SHARDING", null);

            ConfigDefinition config = new ConfigReader().Read("key_range_sharding: true");
            CamusDBOptions resolved = ConfigResolver.Resolve(config);

            Assert.That(resolved.KeyRangeShardingEnabled, Is.True);
        }
        finally
        {
            Environment.SetEnvironmentVariable("CAMUS_KEY_RANGE_SHARDING", prevEnv);
        }
    }

    [Test]
    public void Resolve_EnvVarOverridesYamlKeyRangeSharding()
    {
        string? prevEnv = Environment.GetEnvironmentVariable("CAMUS_KEY_RANGE_SHARDING");
        try
        {
            Environment.SetEnvironmentVariable("CAMUS_KEY_RANGE_SHARDING", "1");

            ConfigDefinition config = new ConfigReader().Read("key_range_sharding: false");
            CamusDBOptions resolved = ConfigResolver.Resolve(config);

            Assert.That(resolved.KeyRangeShardingEnabled, Is.True);
        }
        finally
        {
            Environment.SetEnvironmentVariable("CAMUS_KEY_RANGE_SHARDING", prevEnv);
        }
    }

    [Test]
    public void Resolve_RegexKnobsRoundTrip()
    {

            string yml =
                "regex_match_timeout_ms: 500\n" +
                "regex_cache_max_entries: 64";

            ConfigDefinition config = new ConfigReader().Read(yml);
            CamusDBOptions resolved = ConfigResolver.Resolve(config);

            Assert.That(resolved.RegexMatchTimeoutMs, Is.EqualTo(500));
            Assert.That(resolved.RegexCacheMaxEntries, Is.EqualTo(64));
    }

    [Test]
    public void Resolve_InlineFunctionKnobsRoundTrip()
    {
        string yml =
            "inline_functions_enabled: true\n" +
            "inline_triggers_enabled: true\n" +
            "inline_procedures_enabled: true\n" +
            "inline_function_call_timeout_ms: 250\n" +
            "inline_function_allocation_limit_bytes: 8388608\n" +
            "inline_function_array_limit: 4096\n" +
            "inline_function_source_limit_bytes: 2048\n" +
            "inline_function_compile_timeout_ms: 3000\n" +
            "inline_function_compile_concurrency: 4\n" +
            "max_inline_functions_per_database: 12";

        CamusDBOptions resolved = ConfigResolver.Resolve(new ConfigReader().Read(yml));

        Assert.That(resolved.InlineFunctionsEnabled, Is.True);
        Assert.That(resolved.InlineTriggersEnabled, Is.True);
        Assert.That(resolved.InlineProceduresEnabled, Is.True);
        Assert.That(resolved.InlineFunctionCallTimeoutMs, Is.EqualTo(250));
        Assert.That(resolved.InlineFunctionAllocationLimitBytes, Is.EqualTo(8_388_608L));
        Assert.That(resolved.InlineFunctionArrayLimit, Is.EqualTo(4096));
        Assert.That(resolved.InlineFunctionSourceLimitBytes, Is.EqualTo(2048));
        Assert.That(resolved.InlineFunctionCompileTimeoutMs, Is.EqualTo(3000));
        Assert.That(resolved.InlineFunctionCompileConcurrency, Is.EqualTo(4));
        Assert.That(resolved.MaxInlineFunctionsPerDatabase, Is.EqualTo(12));
    }

    [TestCase("inline_function_source_limit_bytes")]
    [TestCase("inline_function_compile_timeout_ms")]
    [TestCase("inline_function_compile_concurrency")]
    public void InlineFunctionCompileLimit_NonPositive_Rejected(string key)
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(() => new ConfigReader().Read(key + ": 0"))!;
        Assert.That(ex.Message, Does.Contain(key));
    }

    [Test]
    public void RegexMatchTimeout_NonPositive_Rejected()

    {
        CamusDBException ex = Assert.Throws<CamusDBException>(() =>
            new ConfigReader().Read("regex_match_timeout_ms: 0"))!;
        Assert.That(ex.Message, Does.Contain("regex_match_timeout_ms"));
    }

    [Test]
    public void Resolve_LockKnobsRoundTrip()
    {

            // range_lock_expires_ms must clear the renewal-margin cross-check (>= 2x the 60 s default
            // collection interval), so use a valid value that still exercises the round-trip.
            string yml =
                "lock_wait_deadline_ms: 250\n" +
                "replication_wait_deadline_ms: 1500\n" +
                "lock_escalation_threshold: 12\n" +
                "range_lock_expires_ms: 150000";

            ConfigDefinition config = new ConfigReader().Read(yml);
            CamusDBOptions resolved = ConfigResolver.Resolve(config);

            Assert.That(resolved.LockWaitDeadlineMs, Is.EqualTo(250));
            Assert.That(resolved.ReplicationWaitDeadlineMs, Is.EqualTo(1500));
            Assert.That(resolved.LockEscalationThreshold, Is.EqualTo(12));
            Assert.That(resolved.RangeLockExpiresMs, Is.EqualTo(150_000));
    }

    [Test]
    [NonParallelizable]
    public async Task ReadCommittedYamlDefault_MakesNewTransactionsReadCommitted()
    {
        ConfigDefinition config = new ConfigReader().Read("default_isolation_level: read_committed");
        CamusDBOptions resolved = ConfigResolver.Resolve(config);

        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await using (node)
        {
            // The manager is built from the resolved options — that is the property under test: what
            // the YAML says must reach a transaction begun with no explicit level.
            KvTransactionsManager mgr = new(node.Kahuna, resolved);
            KvTransaction tx = await mgr.BeginAsync();
            Assert.That(tx.IsolationLevel, Is.EqualTo(CamusIsolationLevel.ReadCommitted));
            await mgr.RollbackAsync(tx);
        }
    }
}
