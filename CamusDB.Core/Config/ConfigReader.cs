
using System.Collections;
using CamusDB.Core.Config.Models;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;

namespace CamusDB.Core.Config;

public class ConfigReader
{
	public ConfigReader()
	{
        
    }

    /// <summary>
    /// Top-level YAML keys recognised by <see cref="ConfigDefinition"/> (underscored form).
    /// Any other root key is a typo or a stale option and is rejected, since YamlDotNet would
    /// otherwise silently drop it (e.g. a misspelled <c>htttp_port</c> would leave the real
    /// <c>http_port</c> at its default with no warning).
    /// </summary>
    internal static readonly HashSet<string> AllowedRootKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "data_dir",
        "mode",
        "memory_profile",
        "node_name",
        "raft_host",
        "raft_port",
        "initial_partitions",
        "peers",
        "http_peers",
        "extension_assemblies",
        "unsafe_extension_assemblies",
        "inline_functions_enabled",
        "inline_triggers_enabled",
        "inline_procedures_enabled",

        "inline_function_call_timeout_ms",
        "inline_function_allocation_limit_bytes",
        "inline_function_array_limit",
        "inline_function_source_limit_bytes",
        "inline_function_compile_timeout_ms",
        "inline_function_compile_concurrency",
        "max_inline_functions_per_database",
        "max_inline_definitions_per_user_per_minute",

        "join_existing",
        "pitr_bootstrap_from",
        "pitr_bootstrap_target_time_ms",
        "schema_ack_wait_timeout_ms",
        "schema_ack_live_node_lease_ms",
        "stats_flush_interval_ms",
        "stats_refresh_interval_ms",
        "stats_analyze_sample_rows",
        "stats_histogram_buckets",
        "stats_top_values",
        "stats_analyze_max_columns",
        "stats_plan_time_lookup_max_rows",
        "auto_analyze_enabled",
        "auto_analyze_check_interval_ms",
        "auto_analyze_fraction_stale_rows",
        "auto_analyze_min_stale_rows",
        "auto_analyze_max_concurrent",
        "auto_analyze_max_rows_per_second",
        "auto_analyze_histogram_sample_rows",
        "auto_analyze_hll_precision",
        "auto_analyze_load_pause_threshold",
        "auto_analyze_ownership_check_rows",
        "ttl_enabled",
        "ttl_default_job_cron",
        "ttl_default_select_batch_size",
        "ttl_default_delete_batch_size",
        "ttl_default_select_rate_limit",
        "ttl_default_delete_rate_limit",
        "ttl_spans_per_table",
        "ttl_max_concurrent_spans_per_node",
        "ttl_load_pause_threshold",
        "ttl_span_lease_ms",
        "ttl_span_lease_renew_interval_ms",
        "sql_parser_cache_ttl_seconds",
        "sql_parser_cache_max_entries",
        "sql_parser_cache_sweep_seconds",
        "sql_parser_cache_max_bytes",
        "cost_based_access_path_enabled",
        "cost_based_join_order_enabled",
        "plan_cache_enabled",
        "plan_cache_max_entries",
        "bound_query_cache_enabled",
        "regex_match_timeout_ms",
        "regex_cache_max_entries",
        "raft_node_id",
        "http_port",
        "https_port",
        "https_certificate",
        "http3_enabled",
        "raft_certificate",
        "grpc_certificate",
        "grpc_tls_enabled",
        "peer_tls_enabled",
        "raft_mutual_tls_enabled",
        "raft_peer_ca",
        "require_tls_when_auth_enabled",
        "grpc_enabled",
        "grpc_port",
        "grpc_batch_max_in_flight",
        "default_isolation_level",
        "default_transaction_locking",
        "default_transaction_priority",
        "transaction_admission_wait_ms",
        "range_lock_expires_ms",
        "max_serializable_transaction_lifetime_ms",
        "transaction_client_lease_ms",
        "transactional_ddl_enabled",
        "transactional_ddl_resolve_after_ms",
        "edition_max_deadline_ms",
        "edition_min_deadline_ms",
        "edition_deadline_check_interval_ms",
        "database_alias_check_interval_ms",
        "edition_recent_use_ms",
        "edition_history_limit",
        "transaction_finalize_retry_budget_ms",
        "sequence_retry_budget_ms",
        "transaction_idle_timeout_ms",
        "transaction_reaper_interval_ms",
        "abandoned_transaction_release_after_ms",
        "prepared_statement_idle_timeout_ms",
        "prepared_statement_sweep_interval_ms",
        "grpc_max_prepared_statements_per_stream",
        "rest_max_prepared_statements_per_principal",
        "rest_max_prepared_statements",
        "max_prepared_statement_bytes",
        "rest_max_prepared_statement_bytes",
        "rest_max_prepared_statement_bytes_per_principal",
        "grpc_max_prepared_statement_bytes_per_stream",
        "lock_escalation_threshold",
        "lock_wait_deadline_ms",
        "optimistic_intent_wait_ms",
        "write_key_wait_enabled",
        "serializable_optimistic_point_locks",
        "transaction_read_reuse_enabled",
        "replication_wait_deadline_ms",
        "key_range_sharding",
        "follower_reads_enabled",
        "distributed_query_execution",
        "max_identifier_length",
        "max_columns_per_table",
        "max_indexes_per_table",
        "max_tables_per_database",
        "max_databases",
        "max_statement_bytes",
        "max_buffered_result_rows",
        "max_buffered_result_bytes",
        "max_recursive_cte_iterations",
        "max_recursive_cte_rows",
        "max_table_function_rows",
        "max_tables_per_statement",
        "statement_timeout_ms",
        "max_open_explicit_transactions",
        "max_client_connections",
        "max_index_columns",
        "max_index_include_tuple_bytes",
        "max_mutations_per_transaction",
        "large_value_threshold_bytes",
        "large_value_compression_enabled",
        "large_value_compression_min_saving_percent",
        "large_value_rewrite_batch_rows",
        "large_value_resolve_batch_bytes",
        "min_free_disk_bytes",
        "max_view_expansion_depth",
        "max_view_definition_bytes",
        "max_view_definition_nodes",
        "max_view_output_columns",
        "max_view_direct_dependencies",
        "max_view_expanded_nodes",
        "max_view_expanded_relations",
        "materialized_view_refresh_chunk_rows",
        "materialized_view_refresh_enabled",
        "materialized_view_refresh_takeover_attempts",
        "materialized_view_refresh_hold_lease_ms",
        "branch_snapshot_hold_lease_ms",
        "snapshot_hold_retry_budget_ms",
        "spill_enabled",
        "spill_threshold_rows",
        "spill_threshold_bytes",
        "spill_merge_fan_in",
        "point_read_row_id_cache_enabled",
        "point_read_row_id_cache_max_entries",
        "query_result_cache_enabled",
        "query_result_cache_default_ttl_ms",
        "query_result_cache_max_entries",
        "query_result_cache_max_bytes",
        "query_result_cache_max_entry_bytes",
        "query_result_cache_max_entry_rows",
        "query_result_cache_max_deps",
        "query_result_cache_max_point_deps",
        "query_result_cache_max_ranges",
        "query_result_cache_singleflight_wait_ms",
        "query_result_cache_strict_validation_max_keys",
        "query_result_cache_sweep_interval_ms",
        "query_result_cache_cluster_eviction_enabled",
        "query_result_cache_watch_idle_close_ms",
        "query_result_cache_watch_open_timeout_ms",
        "orphan_retention_ms",
        "orphan_reclaim_interval_ms",
        "database_idle_eviction_ms",
        "schema_freshness_check_interval_ms",
        "coordinator_job_sweep_interval_ms",
        "unhosted_control_log_probe_interval_ms",
        "engine_metrics_enabled",
        "slow_query_log_enabled",
        "slow_query_log_threshold_ms",
        "slow_query_log_max_entries",
        "slow_query_log_max_sql_length",
        "statement_stats_enabled",
        "statement_stats_max_shapes",
        "index_usage_enabled",
        "query_activity_enabled",
        "query_activity_max_sql_length",
        "cluster_activity_peer_timeout_ms",
        "cluster_activity_max_concurrent_fan_outs",
        "dashboard_enabled",
        "dashboard_refresh_seconds",
        "query_tracing_enabled",
        "lock_tracing_enabled",
        "fence_lease_ms",
        "fence_lease_renew_interval_ms",
        "registry_generation_lease_ms",
        "keyspace_purge_batch_size",
        "index_scan_fetch_batch_size",
        "max_query_parallelism",
        "broadcast_join_max_build_rows",
        "hash_join_max_build_rows",
        "hash_join_max_build_bytes",
        "net_weight",
        "slot_backed_decode",
        "borrowed_decode",
        "spill_max_frame_bytes",
        "spill_max_total_bytes",
        "default_read_validation",
        "default_decision_durability",
        "password_hash_iterations",
        "login_kdf_max_concurrency",
        "login_max_attempts_per_minute",
        "login_max_attempts_per_source_per_minute",
        "login_rate_limit_max_entries",
        "session_reaper_interval_ms",
        "expired_session_retention_ms",
        "sql_routing_advice_enabled",
        "sql_routing_advice_ttl_ms",
        "authentication_cache_ttl",
        "authentication_cache_max_entries",
        "access_token_ttl",
        "kahuna",
        "diagnostics",
    };

    public ConfigDefinition Read(string yml)
    {
        List<string> providedKeys = [];
        ValidateUnknownKeys(yml, providedKeys);

        IDeserializer deserializer = new DeserializerBuilder()
            .WithNamingConvention(UnderscoredNamingConvention.Instance)
            .Build();

        ConfigDefinition config = deserializer.Deserialize<ConfigDefinition>(yml) ?? new ConfigDefinition();

        // Record what the document actually said, so a setting whose default depends on the rest of
        // the configuration can distinguish an explicit choice from an untouched default.
        //
        // The same keys are recorded as file-sourced for reporting. Root keys and the dotted sub-keys
        // of the nested sections are both recorded: a reader asking where kahuna.wal_sync_writes came
        // from wants the sub-key answered, not the section it happens to live under.
        foreach (string key in providedKeys)
        {
            if (!key.Contains('.'))
                config.ProvidedKeys.Add(key);

            config.RecordSource(key, ConfigValueSource.ConfigFile);
        }

        // Fail fast on a malformed config rather than producing confusing behaviour later
        // (e.g. a zero ack timeout that makes the two-version gate give up instantly, or
        // an http_peers list that silently disables the explicit forwarding map).
        config.Validate();

        return config;
    }

    /// <summary>
    /// Rejects root and nested keys that <see cref="ConfigDefinition"/> does not model, appending
    /// every key the document did provide to <paramref name="providedKeys"/> — root keys by name, and
    /// the keys of the nested sections in dotted <c>section.key</c> form.
    /// </summary>
    private static void ValidateUnknownKeys(string yml, List<string> providedKeys)
    {
        if (string.IsNullOrWhiteSpace(yml))
            return;

        IDeserializer raw = new DeserializerBuilder()
            .WithNamingConvention(UnderscoredNamingConvention.Instance)
            .Build();

        Dictionary<string, object>? root = raw.Deserialize<Dictionary<string, object>>(yml);
        if (root is null)
            return;

        foreach (string rootKey in root.Keys)
        {
            if (!AllowedRootKeys.Contains(rootKey))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidConfig,
                    $"Unknown config option '{rootKey}'; allowed keys: " +
                    string.Join(", ", AllowedRootKeys.OrderBy(k => k)));
        }

        providedKeys.AddRange(root.Keys);

        ValidateNestedKeys(root, "kahuna", KahunaOptionsConfig.AllowedYamlKeys, providedKeys);
        ValidateNestedKeys(root, "diagnostics", DiagnosticsConfig.AllowedYamlKeys, providedKeys);
    }

    private static void ValidateNestedKeys(
        Dictionary<string, object> root, string section, HashSet<string> allowedKeys, List<string> providedKeys)
    {
        if (!root.TryGetValue(section, out object? raw) || raw is null)
            return;

        if (raw is not IDictionary dict)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidConfig,
                $"'{section}' must be a mapping of option names to values");

        foreach (object key in dict.Keys)
        {
            string name = key.ToString() ?? "";
            if (!allowedKeys.Contains(name))
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidConfig,
                    $"Unknown '{section}' option '{name}'; allowed keys: " +
                    string.Join(", ", allowedKeys.OrderBy(k => k)));
            }

            providedKeys.Add($"{section}.{name}");
        }
    }
}
