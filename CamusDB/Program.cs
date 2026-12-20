
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Config;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.App.Services;
using CommandLine;
using CommandLine.Text;
using Kahuna;
using Kahuna.Server.Communication;
using Kahuna.Communication.External.Grpc;
using Kahuna.Server.Configuration;
using Kommander;
using Kommander.Communication.Grpc;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

// `camusdb init` writes a starter configuration and exits. Dispatched on the bare first argument
// rather than through CommandLineParser verbs: verbs would change how every existing server flag is
// parsed, and the server invocation must stay byte-for-byte compatible. Handled before the banner so
// the command's output is only the paths it wrote.
if (InitCommand.Matches(args))
    return InitCommand.Run(args);

// Parse CLI flags before anything is printed or created. `--help` and `--version` are requests for
// text, not for a node: CommandLineParser reports them as parse "errors" after writing the text
// itself, so without this the process would go on to start a server the user never asked for. Any
// other parse failure (an unknown or malformed flag) exits non-zero as well — starting on defaults
// would silently ignore what the operator asked for, which is worse than refusing.
// The help text is written here rather than by the parser so an explicit `--help` lands on stdout
// (where a pager or a redirect can see it) while a genuine usage error still goes to stderr.
Parser parser = new(settings => settings.HelpWriter = null);
ParserResult<CamusCommandLineOptions> optsResult = parser.ParseArguments<CamusCommandLineOptions>(args);

if (optsResult is NotParsed<CamusCommandLineOptions> notParsed)
{
    bool textOnlyRequest = notParsed.Errors.All(
        error => error.Tag is ErrorType.HelpRequestedError or ErrorType.HelpVerbRequestedError or ErrorType.VersionRequestedError);

    // `--version` prints only the name and version line. HelpText.AutoBuild with custom handlers
    // always renders the whole option list, which buries the version a script wants to read.
    if (textOnlyRequest && notParsed.Errors.All(error => error.Tag is ErrorType.VersionRequestedError))
    {
        Console.Out.WriteLine(HeadingInfo.Default);
        return 0;
    }

    HelpText helpText = HelpText.AutoBuild(
        optsResult,
        help =>
        {
            help.AddPostOptionsLine("Run 'camusdb' with no arguments to start a node, or 'camusdb init' to write");
            help.AddPostOptionsLine("a starter configuration file.");
            return HelpText.DefaultParsingErrorsHandler(optsResult, help);
        },
        example => example);

    (textOnlyRequest ? Console.Out : Console.Error).WriteLine(helpText);
    return textOnlyRequest ? 0 : 1;
}

CamusCommandLineOptions opts = optsResult.Value;

// A workstation-GC child relaunched by its parent inherits the parent's console, where the banner
// is already printed.
if (!WorkstationGcRelauncher.IsRelaunchedChild)
    StartupBanner.Print();

// Read and merge config before building the host so cluster-mode detection can gate DI service
// registration. The lookup is ordered and first-hit-wins (--config, CAMUS_CONFIG_PATH, the working
// directory, the user configuration directory, built-in defaults) — see ConfigLocator for why each
// step exists. Finding no file at all is normal for a freshly installed tool and is not an error.
(ConfigDefinition config, ConfigLocation configLocation) = ConfigLocator.Load(opts.ConfigPath);

// The boot-time YAML text, captured once so runtime cluster-setting changes re-resolve against the
// configuration this node actually started with. Re-reading the file at apply time would silently
// fold in any edits made since boot, turning a SET into a partial config reload nobody asked for.
string bootConfigYaml = configLocation.Path is null ? "" : File.ReadAllText(configLocation.Path);

// CLI > env > YAML > default — only explicitly provided flags override YAML.
ConfigResolver.ApplyCliOverrides(config, opts.ToOverrides());

// Settings whose default depends on the rest of the configuration (data directory, standalone
// partition count) are filled in only where the operator said nothing.
ConfigResolver.ApplyEffectiveDefaults(config);

config.Validate();

// The file was validated before the flags applied, so a peer that is this node's own address can
// only be seen now. See PeerListStartupCheck.
PeerListStartupCheck.Validate(config);

CamusDBOptions camusOptions = ConfigResolver.ApplyToCamusDBConfig(config);

// The dev profile also selects workstation GC, which only a fresh process can do: the runtime fixes
// the GC mode before Main. Decided here, once the profile is resolved from every layer and before
// anything is created on disk, so the parent leaves no state behind for the child to trip over.
if (WorkstationGcRelauncher.ShouldRelaunch(camusOptions.MemoryProfile, System.Runtime.GCSettings.IsServerGC, Environment.GetEnvironmentVariable))
{
    int? childExitCode = await WorkstationGcRelauncher.TryRunChildAsync(args);
    if (childExitCode is not null)
        return childExitCode.Value;
}

// Rebuilds the local layers (file text captured above, then CLI flags, then context-dependent
// defaults) as a fresh definition. The cluster-settings overlay is applied on top of this and the
// result re-validated and re-resolved, so a runtime change flows through the same chain a boot
// does and cluster-beats-local falls out of the ordering.
Func<ConfigDefinition> baseDefinitionFactory = () =>
{
    ConfigDefinition definition = new ConfigReader().Read(bootConfigYaml);
    ConfigResolver.ApplyCliOverrides(definition, opts.ToOverrides());
    ConfigResolver.ApplyEffectiveDefaults(definition);
    return definition;
};

// A layered lookup makes "which configuration is this node running?" unanswerable from the console
// unless the resolved source is stated, and that is the first question asked whenever a setting
// appears not to have taken effect. Printed before the host is built so it survives a later failure.
Console.WriteLine($"Configuration: {configLocation.Describe()}");
Console.WriteLine($"Data directory: {camusOptions.DataDirectory}");

// The small profile is worth stating together with the GC mode it ended up with. The caches are only
// half of the footprint: with server GC (one heap per core, the build default) the managed heap a burst
// grows is what dominates RSS, and it is not returned to the OS when the burst ends. The dev profile
// relaunches under workstation GC to avoid that, so a dev node still on server GC is either an explicit
// DOTNET_gcServer choice or a relaunch that could not happen, and the two need different advice.
if (camusOptions.MemoryProfile == MemoryProfile.Dev)
{
    if (!System.Runtime.GCSettings.IsServerGC)
        Console.WriteLine("Memory profile: dev (caches capped at ~96 MiB, workstation GC; not for production)");
    else
    {
        Console.WriteLine("Memory profile: dev (caches capped at ~96 MiB; not for production)");
        Console.WriteLine(WorkstationGcRelauncher.GcModeSetByEnvironment
            ? "  Server GC kept because DOTNET_gcServer is set in the environment."
            : "  For a smaller managed heap too, start with DOTNET_gcServer=0 in the environment.");
    }
}

Console.WriteLine();

// A backup directory other users can change stops the start here, with the directory, its mode and
// the repair command. Building the node applies the same rule with an exception that names none of
// them. See BackupDirectoryStartupCheck.
try
{
    BackupDirectoryStartupCheck.Validate(config.Kahuna.BackupDir);
}
catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.BackupInsecureRoot)
{
    Console.Error.WriteLine($"Startup failed: {ex.Code} BackupInsecureRoot: {ex.Message}");
    return 1;
}

Directory.CreateDirectory(camusOptions.DataDirectory);

// Authentication policy is resolved here, before anything is registered or the socket is bound, so no
// component can observe a half-configured policy and no request is served while the flag still holds
// its default. (The bootstrap superuser is seeded later, after StartAsync — it needs the shared node —
// and until it exists an auth-enabled server resolves no token and fails closed, which is safe.)
// Sourced from the environment / secret provider, never config.yml: a plaintext key or bootstrap
// password in config.yml would be a leak. The flag defaults off, so a deployment that sets nothing
// keeps today's unauthenticated behavior.
// These are applied after Resolve, so their provenance has to be recorded here rather than in the
// resolver: without it they would report as built-in defaults, which for a value the operator set in
// the environment is exactly the wrong answer.
// Factored into a function because it runs twice per lifetime kind: once here at boot, and again
// on every runtime cluster-setting re-resolution — the environment layer must survive a re-resolve
// or a SET would silently strip the node's auth policy.
Func<CamusDBOptions, CamusDBOptions> applyEnvironmentSecrets = resolved =>
{
    Dictionary<string, CamusDB.Core.Config.ConfigValueSource> valueSources =
        new(resolved.ValueSources, StringComparer.OrdinalIgnoreCase);

    void RecordIfSetFromEnvironment(string environmentVariable, string variableName)
    {
        if (Environment.GetEnvironmentVariable(environmentVariable) is not null)
            valueSources[variableName] = CamusDB.Core.Config.ConfigValueSource.Environment;
    }

    RecordIfSetFromEnvironment("CAMUSDB_AUTH_ENABLED", "authentication_enabled");
    RecordIfSetFromEnvironment("CAMUSDB_AUTH_TOKEN_KEY", "access_token_server_key");
    RecordIfSetFromEnvironment("CAMUSDB_BOOTSTRAP_USER", "bootstrap_superuser");
    RecordIfSetFromEnvironment("CAMUSDB_BOOTSTRAP_PASSWORD", "bootstrap_superuser_password");
    RecordIfSetFromEnvironment("CAMUSDB_NODE_SECRET", "node_secret");

    return resolved with
    {
        AuthenticationEnabled = string.Equals(
            Environment.GetEnvironmentVariable("CAMUSDB_AUTH_ENABLED"), "true", StringComparison.OrdinalIgnoreCase),
        AccessTokenServerKey =
            Environment.GetEnvironmentVariable("CAMUSDB_AUTH_TOKEN_KEY") ?? resolved.AccessTokenServerKey,
        BootstrapSuperuser =
            Environment.GetEnvironmentVariable("CAMUSDB_BOOTSTRAP_USER") ?? "",
        BootstrapSuperuserPassword =
            Environment.GetEnvironmentVariable("CAMUSDB_BOOTSTRAP_PASSWORD") ?? "",
        NodeSecret =
            Environment.GetEnvironmentVariable("CAMUSDB_NODE_SECRET") ?? "",
        ValueSources = valueSources,
    };
};

camusOptions = applyEnvironmentSecrets(camusOptions);

// Authentication arrives from the environment, so this is the first point where it can be checked
// against the cluster's peer authentication. See ClusterAuthenticationStartupCheck.
ClusterAuthenticationStartupCheck.Validate(config, camusOptions.AuthenticationEnabled);

// Loaded before the listeners bind, so an unreadable CA stops the node here rather than failing each
// peer handshake. Null when peers are not authenticated by certificate.
CamusDB.App.Middleware.RaftPeerTrust? raftPeerTrust = config.IsClusterMode && config.RaftMutualTlsEnabled
    ? CamusDB.App.Middleware.RaftPeerTrust.Load(config.RaftPeerCa, config.RaftPort)
    : null;

CamusDBConfig.SetAmbient(camusOptions);

// The swappable source of configuration snapshots. Seeded with the scrubbed record (the bootstrap
// password never enters the holder — the seeding path takes it from the local variable); every
// runtime cluster-setting change publishes a new record here, which fans out to the executor's
// controllers and keeps the ambient value in sync.
CamusDB.Core.Config.CamusDBOptionsHolder optionsHolder = new(camusOptions with { BootstrapSuperuserPassword = "" });

// Diagnostics are opt-in in both modes: enable the Core Meter/ActivitySource gate whenever the
// operator turned diagnostics on. When false, every ServerDiagnostics record helper
// short-circuits, so an unconfigured node emits nothing and pays no cost. A cluster node exports
// the same signals, including the kahuna.placement.* counters used to watch replica moves.
bool diagnosticsActive = config.Diagnostics.Enabled;
CamusDB.Core.Diagnostics.ServerDiagnostics.Enabled = diagnosticsActive;

// The per-stage query profile is a measurement aid, not an operating signal: it
// adds a few timestamps and counter updates to every query, so it stays off unless a measurement
// run asks for it, and it rides on the diagnostics exporter.
CamusDB.Core.Diagnostics.QueryStageProfile.Enabled =
    diagnosticsActive && Environment.GetEnvironmentVariable("CAMUS_QUERY_STAGE_PROFILE") == "1";

// Build the singleton query-result cache once, after config statics are set.
// When the feature is off we pass null (not NullQueryResultCache.Instance): every hot-path
// guard is `_cache is not null` / `database.Cache is { }`, so null short-circuits the whole
// cache/gate protocol on the read and write paths with zero overhead — which is what the
// KvTransactionsManager._cache contract ("null when disabled → gate calls skipped") assumes.
// QueryResultCache(sweepIntervalMs: 0) reads QueryResultCacheSweepIntervalMs from config.
IQueryResultCache? queryResultCache = camusOptions.QueryResultCacheEnabled
    ? new QueryResultCache(camusOptions, sweepIntervalMs: 0)
    : null;

// The content root must be the directory the application was deployed to, not the process working
// directory. They coincide in a repository checkout and in the container, but not for an installed
// global tool, where the working directory is wherever the user happened to run `camusdb` from —
// leaving the Razor UI serving 404s for every asset under wwwroot and silently dropping the log-level
// defaults in appsettings.json.
WebApplicationBuilder builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory,
});

builder.WebHost.ConfigureKestrel(kestrel =>
{
    // The client-facing listeners track their connections for SHOW CONNECTIONS, and find a client whose
    // host died by TCP keepalive. The Raft listener does neither: it serves peers only.
    kestrel.ListenAnyIP(config.HttpPort, o =>
    {
        CamusDB.App.Services.ClientConnectionKeepAlive.Use(o);
        CamusDB.App.Middleware.ClientActivityMiddleware.UseClientConnectionTracking(o);
    });
    // http3_enabled adds HTTP/3 to the HTTPS port only: HTTP/3 needs TLS. The web server binds QUIC
    // on the same port number over UDP and advertises it to TCP clients with an Alt-Svc header. Where
    // the host has no QUIC, it serves HTTP/1.1 and HTTP/2 only; Http3StartupChecks reports that.
    if (!string.IsNullOrEmpty(config.HttpsCertificate))
        kestrel.ListenAnyIP(config.HttpsPort, o =>
        {
            if (config.Http3Enabled)
                o.Protocols = HttpProtocols.Http1AndHttp2AndHttp3;
            CamusDB.App.Services.ClientConnectionKeepAlive.Use(o);
            CamusDB.App.Middleware.ClientActivityMiddleware.UseClientConnectionTracking(o);
            // QUIC on macOS needs an exportable private key; see HttpsCertificateLoader.
            if (config.Http3Enabled)
                o.UseHttps(CamusDB.App.HttpsCertificateLoader.LoadForQuic(
                    o.ApplicationServices.GetRequiredService<IHostEnvironment>().ContentRootPath, config.HttpsCertificate));
            else
                o.UseHttps(config.HttpsCertificate);
        });
    if (config.IsClusterMode)
    {
        // With mutual TLS on, this is the only listener that asks for a client certificate, and it
        // accepts only one that chains to raft_peer_ca. The authentication middleware relies on both.
        kestrel.ListenAnyIP(config.RaftPort, o =>
        {
            o.Protocols = HttpProtocols.Http2;
            // Lets a stopping node end its peers' streams once it has handed off its leadership.
            CamusDB.App.Services.PeerConnectionGate.Use(o);
            if (string.IsNullOrEmpty(config.RaftCertificate))
                return;

            if (raftPeerTrust is null)
                o.UseHttps(config.RaftCertificate);
            else
                o.UseHttps(config.RaftCertificate, password: null, raftPeerTrust.ConfigureListener);
        });
    }
    // Dedicated client-facing gRPC port — HTTP/2 only. Plaintext (h2c) is fine for local dev; set
    // grpc_certificate for TLS in exposed deployments. It falls back to raft_certificate so existing
    // configurations keep working, but the two are separate settings because the ports face different
    // networks: the Raft port is peer-only, while this one faces clients whose trust store must accept
    // whatever it presents. grpc_tls_enabled: false keeps this port plaintext regardless of either
    // certificate, for a node behind a TLS-terminating proxy or a run that measures TLS apart.
    if (config.GrpcEnabled)
    {
        string grpcCertificate = !config.GrpcTlsEnabled ? ""
            : !string.IsNullOrEmpty(config.GrpcCertificate)
                ? config.GrpcCertificate
                : config.RaftCertificate;

        kestrel.ListenAnyIP(config.GrpcPort, o =>
        {
            o.Protocols = HttpProtocols.Http2;
            CamusDB.App.Services.ClientConnectionKeepAlive.Use(o);
            CamusDB.App.Middleware.ClientActivityMiddleware.UseClientConnectionTracking(o);
            if (!string.IsNullOrEmpty(grpcCertificate))
                o.UseHttps(grpcCertificate);
        });
    }
});

builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(options =>
{
    options.SingleLine = true;
    options.TimestampFormat = "yyyy-MM-dd HH:mm:ss ";
});
builder.Logging.AddFilter("Kahuna", LogLevelResolver.FromEnvironment("CAMUS_LOG_LEVEL_KAHUNA") ?? LogLevel.Warning);
builder.Logging.AddFilter("Kommander", LogLevelResolver.FromEnvironment("CAMUS_LOG_LEVEL_KOMMANDER") ?? LogLevel.Warning);

// A client that disconnects or cancels mid-stream makes Kestrel abort the request stream, and the
// gRPC handler reports that as an informational "Error reading message" / "canceled" entry with a
// full IOException stack trace. Closing a connection is normal client behavior, not a server fault,
// so those entries are pure noise; raising the floor to Warning drops them while keeping genuine
// handler failures (logged at Error) visible.
builder.Logging.AddFilter("Grpc", LogLevelResolver.FromEnvironment("CAMUS_LOG_LEVEL_GRPC") ?? LogLevel.Warning);

// Everything without a more specific rule. Both calls are needed: the rule (null category) beats the
// "Default" entry from appsettings.json because it is registered later, while the minimum level is
// the floor consulted when no rule matches at all — setting only one of them leaves Debug/Trace
// filtered out. Applied last so an explicit per-category variable above still wins.
if (LogLevelResolver.FromEnvironment("CAMUS_LOG_LEVEL") is { } camusLogLevel)
{
    builder.Logging.SetMinimumLevel(camusLogLevel);
    builder.Logging.AddFilter(null, camusLogLevel);
}

// Escape hatch for any category the variables above do not name, e.g.
// CAMUS_LOG_FILTERS="Microsoft.AspNetCore=Debug,Kahuna.Server.KeyValues=Trace".
foreach ((string category, LogLevel level) in LogLevelResolver.ParseFilters(Environment.GetEnvironmentVariable("CAMUS_LOG_FILTERS")))
    builder.Logging.AddFilter(category, level);

// Add services to the container.
builder.Services.AddRazorPages();

// A float64 value can be ±infinity or NaN, which JSON has no number for. The default options throw
// while the response is written, so a row that holds one could not be read over HTTP. Named literals
// write "Infinity", "-Infinity" and "NaN", and read them in a request. Finite numbers do not change.
builder.Services.Configure<Microsoft.AspNetCore.Mvc.JsonOptions>(jsonOptions =>
    jsonOptions.JsonSerializerOptions.NumberHandling |= System.Text.Json.Serialization.JsonNumberHandling.AllowNamedFloatingPointLiterals);

if (config.IsClusterMode)
{
    // One raft-endpoint → HTTP base-URI resolver shared by every node-to-node channel
    // (schema DDL, cluster settings, query fragments). See PeerEndpointResolver for the
    // http_peers/uniform-port semantics; it used to live inline here, duplicated per channel.
    builder.Services.AddSingleton<CamusDB.Core.Config.PeerEndpointResolver>(services =>
        new CamusDB.Core.Config.PeerEndpointResolver(
            config.Peers, config.HttpPeers, config.HttpPort, config.PeerTlsEnabled,
            services.GetRequiredService<ILogger<ICamusDB>>()));

    builder.Services.AddSingleton<ISchemaDdlForwarder>(services =>
    {
        CamusDB.Core.Config.PeerEndpointResolver resolver =
            services.GetRequiredService<CamusDB.Core.Config.PeerEndpointResolver>();
        return new HttpSchemaDdlForwarder(
            new HttpClient(), resolver.Resolve, camusOptions.NodeSecret,
            services.GetRequiredService<ILogger<ICamusDB>>());
    });

    // Like the DDL forwarder, the settings forwarder attaches the node secret, without which an
    // auth-enabled receiving node refuses /internal/*.
    builder.Services.AddSingleton<CamusDB.Core.Config.IClusterSettingsForwarder>(services =>
    {
        CamusDB.Core.Config.PeerEndpointResolver resolver =
            services.GetRequiredService<CamusDB.Core.Config.PeerEndpointResolver>();
        return new HttpClusterSettingsForwarder(
            new HttpClient(), resolver.Resolve, camusOptions.NodeSecret,
            services.GetRequiredService<ILogger<ICamusDB>>());
    });

    // Query fragment channel: executes eligible span scans on the span's leader node.
    builder.Services.AddSingleton<IQueryFragmentTransport>(services =>
        new HttpQueryFragmentTransport(
            new HttpClient(),
            services.GetRequiredService<CamusDB.Core.Config.PeerEndpointResolver>(),
            camusOptions.NodeSecret));

    // Activity channel: the SHOW CLUSTER forms and the dashboard ask every peer for its own rows,
    // index counters and node stats, and a CANCEL QUERY for a peer's statement goes to that peer.
    builder.Services.AddSingleton<CamusDB.Core.Diagnostics.IClusterActivityTransport>(services =>
        new CamusDB.Core.Diagnostics.HttpClusterActivityTransport(
            new HttpClient(),
            services.GetRequiredService<CamusDB.Core.Config.PeerEndpointResolver>(),
            camusOptions.NodeSecret));

    builder.Services.AddSingleton<CommandExecutor>(services =>
        new CommandExecutor(
            services.GetRequiredService<CommandValidator>(),
            services.GetRequiredService<CatalogsManager>(),
            services.GetRequiredService<ILogger<ICamusDB>>(),
            services.GetRequiredService<CamusDBOptions>(),
            services.GetRequiredService<EmbeddedKahuna>(),
            services.GetRequiredService<ISchemaDdlForwarder>(),
            isClusterMode: true,
            cache: queryResultCache,
            optionsHolder: services.GetRequiredService<CamusDB.Core.Config.CamusDBOptionsHolder>(),
            clusterSettings: services.GetRequiredService<CamusDB.Core.Config.ClusterSettingsService>(),
            fragmentTransport: services.GetRequiredService<IQueryFragmentTransport>(),
            activityTransport: services.GetRequiredService<CamusDB.Core.Diagnostics.IClusterActivityTransport>(),
            transactionLogger: services.GetRequiredService<ILogger<CamusDB.Core.Transactions.KvTransactionsManager>>()
        ));
}
else
{
    builder.Services.AddSingleton<EmbeddedKahuna>(services =>
    {
        string dataPath = camusOptions.DataDirectory;
        ILoggerFactory loggerFactory = services.GetRequiredService<ILoggerFactory>();
        EmbeddedKahunaOptions options = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(dataPath, camusOptions.Kahuna, camusOptions);
        options.InitialPartitions = config.InitialPartitions;
        return new EmbeddedKahuna(options, loggerFactory);
    });

    builder.Services.AddSingleton<CommandExecutor>(services =>
        new CommandExecutor(
            services.GetRequiredService<CommandValidator>(),
            services.GetRequiredService<CatalogsManager>(),
            services.GetRequiredService<ILogger<ICamusDB>>(),
            services.GetRequiredService<CamusDBOptions>(),
            services.GetRequiredService<EmbeddedKahuna>(),
            isClusterMode: false,
            cache: queryResultCache,
            optionsHolder: services.GetRequiredService<CamusDB.Core.Config.CamusDBOptionsHolder>(),
            clusterSettings: services.GetRequiredService<CamusDB.Core.Config.ClusterSettingsService>(),
            transactionLogger: services.GetRequiredService<ILogger<CamusDB.Core.Transactions.KvTransactionsManager>>()
        ));
}

// The swappable holder is the source of truth for the current configuration snapshot; the
// CamusDBOptions registration below resolves from it per activation, so transient/per-request
// consumers (controllers, gRPC services, the auth middleware) always see the latest published
// snapshot while singletons keep the snapshot they were constructed with — restart-class by
// construction, exactly what their classification declares.
//
// The bootstrap password never enters the holder: it is a one-shot startup secret used to seed the
// first user, and the seeding path takes it from the startup local. No resolved component can
// retain it.
builder.Services.AddSingleton(optionsHolder);
builder.Services.AddTransient<CamusDBOptions>(services =>
    services.GetRequiredService<CamusDB.Core.Config.CamusDBOptionsHolder>().Current);

// Resolves advisory routing metadata for SQL responses. A singleton on purpose: emission and the
// advertised TTL are restart-class (latched at construction from the boot snapshot), and the
// resolver's short-TTL placement cache should be shared across requests.
builder.Services.AddSingleton<CamusDB.Core.Routing.StatementRoutingResolver>(services =>
    new CamusDB.Core.Routing.StatementRoutingResolver(
        services.GetRequiredService<CamusDB.Core.Config.CamusDBOptionsHolder>().Current));

// The cluster's routing mode, set once at boot by RoutingModeStartupCheck before the settings service
// publishes. Every resolve after that carries it, because the local layers alone cannot know it: an
// unset key_range_sharding follows the mode the cluster recorded when it was created.
bool? clusterKeyRangeSharding = null;

bool keyRangeShardingSetLocally =
    config.KeySources.TryGetValue("key_range_sharding", out CamusDB.Core.Config.ConfigValueSource keyRangeSource) &&
    keyRangeSource != CamusDB.Core.Config.ConfigValueSource.Default;

CamusDBOptions ApplyClusterRoutingMode(CamusDBOptions resolved)
{
    if (clusterKeyRangeSharding is not bool keyRange || keyRange == resolved.KeyRangeShardingEnabled)
        return resolved;

    // Only an unset key reaches here (a set one that disagrees refused the boot), so the value
    // comes from the cluster's record and is reported as a cluster value.
    Dictionary<string, CamusDB.Core.Config.ConfigValueSource> valueSources =
        new(resolved.ValueSources, StringComparer.OrdinalIgnoreCase)
        {
            ["key_range_sharding"] = CamusDB.Core.Config.ConfigValueSource.Cluster
        };

    return resolved with { KeyRangeShardingEnabled = keyRange, ValueSources = valueSources };
}

// Owns the replicated runtime-settings overlay: validates and proposes changes, applies committed
// changes from the settings log, persists the load-time checkpoint, and publishes merged snapshots
// through the holder. In standalone mode the same pipeline runs with no replication.
builder.Services.AddSingleton<CamusDB.Core.Config.ClusterSettingsService>(services =>
    new CamusDB.Core.Config.ClusterSettingsService(
        services.GetRequiredService<EmbeddedKahuna>(),
        services.GetRequiredService<CamusDB.Core.Config.CamusDBOptionsHolder>(),
        baseDefinitionFactory,
        postResolve: resolved => ApplyClusterRoutingMode(applyEnvironmentSecrets(resolved)) with { BootstrapSuperuserPassword = "" },
        isClusterMode: config.IsClusterMode,
        forwarder: services.GetService<CamusDB.Core.Config.IClusterSettingsForwarder>(),
        logger: services.GetRequiredService<ILogger<ICamusDB>>()));

builder.Services.AddSingleton<CommandValidator>();
builder.Services.AddSingleton<CatalogsManager>();

if (config.IsClusterMode)
    builder.Services.AddSingleton<DdlOperationIdCache>();

builder.Services.AddSingleton<HttpTransactionCoordinator>();
builder.Services.AddSingleton<CamusDB.App.Services.ForegroundRequestGauge>();

// Holds the statements REST clients prepared. Node-local by construction — a handle minted here is
// meaningless on another node, which is why clients must re-prepare on CADB0520.
builder.Services.AddSingleton<CamusDB.App.Services.PreparedStatementRegistry>();

// Opt-in OpenTelemetry export. Subscribes to the CamusDB.Server meter/activity
// source plus the embedded dependency meters ("Kahuna", "Kommander") and standard runtime/ASP.NET
// signals, so a workload run can attribute time to server handler, execution, commit, and the
// underlying KV/WAL/runtime layers. A run id supplied via CAMUS_DIAGNOSTICS_RUN_ID rides along as a
// resource attribute (never a per-request tag).
if (diagnosticsActive)
{
    string? diagnosticsRunId = Environment.GetEnvironmentVariable("CAMUS_DIAGNOSTICS_RUN_ID");

    builder.Services.AddOpenTelemetry()
        .ConfigureResource(resource =>
        {
            resource.AddService("camusdb", serviceVersion: "0.8.0");
            if (!string.IsNullOrWhiteSpace(diagnosticsRunId))
                resource.AddAttributes(new[] { new KeyValuePair<string, object>("camus.run_id", diagnosticsRunId) });
        })
        .WithMetrics(metrics =>
        {
            metrics.AddMeter(CamusDB.Core.Diagnostics.ServerDiagnostics.MeterName);
            if (CamusDB.Core.Diagnostics.QueryStageProfile.Enabled)
                metrics.AddMeter(CamusDB.Core.Diagnostics.QueryStageProfile.MeterName);
            metrics.AddMeter("Kahuna");
            metrics.AddMeter("Kommander");
            // Kommander publishes the raft.wal.* instruments that read the storage engine for RocksDbWAL only;
            // the Solarium WAL publishes the same names on its own meter, so a node on wal_storage: solarium
            // has no raft_wal_* gauges without it. Harmless when the WAL is RocksDB: the meter stays silent.
            metrics.AddMeter(Solarium.Kommander.SolariumWalMetrics.MeterName);
            metrics.AddAspNetCoreInstrumentation();
            if (config.Diagnostics.IncludeRuntimeMetrics)
                metrics.AddRuntimeInstrumentation();
            if (config.Diagnostics.PrometheusEnabled)
                metrics.AddPrometheusExporter();
            if (!string.IsNullOrWhiteSpace(config.Diagnostics.OtlpEndpoint))
                metrics.AddOtlpExporter(otlp => otlp.Endpoint = new Uri(config.Diagnostics.OtlpEndpoint!));
        })
        .WithTracing(tracing =>
        {
            tracing.AddSource(CamusDB.Core.Diagnostics.ServerDiagnostics.MeterName);
            tracing.SetSampler(new TraceIdRatioBasedSampler(config.Diagnostics.TraceSampleRatio));
            tracing.AddAspNetCoreInstrumentation();
            if (!string.IsNullOrWhiteSpace(config.Diagnostics.OtlpEndpoint))
                tracing.AddOtlpExporter(otlp => otlp.Endpoint = new Uri(config.Diagnostics.OtlpEndpoint!));
        });
}

// Reclaims abandoned explicit transactions (client opened one and never committed/rolled back) so
// their locks — renewed forever by the range-lock heartbeat — cannot be held indefinitely.
builder.Services.AddHostedService<AbandonedTransactionReaper>();
builder.Services.AddHostedService<ExpiredSessionReaper>();

// Drops prepared statements a REST client stopped using. A gRPC handle dies with its stream; a REST
// handle has no such event, so an idle timeout is what keeps abandoned ones from accumulating.
builder.Services.AddHostedService<PreparedStatementReaper>();

// Node stats (GetNodeStats, GET /v1/admin/stats, the dashboard's Overview): the sampler measures CPU,
// load, host memory and the engine's on-disk size on a background tick, and the collector answers from
// that plus the engine's shared data-volume monitor, so a call never probes more than the write gate
// already does.
builder.Services.AddSingleton<CamusDB.Core.Diagnostics.NodeResourceSampler>(services =>
    new CamusDB.Core.Diagnostics.NodeResourceSampler(
        CamusDB.Core.Diagnostics.NodeStoragePaths.From(camusOptions, services.GetRequiredService<EmbeddedKahuna>().Options),
        services.GetRequiredService<ILogger<CamusDB.Core.Diagnostics.NodeResourceSampler>>()));
builder.Services.AddSingleton<CamusDB.Core.Diagnostics.NodeStatsCollector>(services =>
    new CamusDB.Core.Diagnostics.NodeStatsCollector(
        services.GetRequiredService<CommandExecutor>(),
        services.GetRequiredService<EmbeddedKahuna>(),
        services.GetRequiredService<CamusDB.Core.Diagnostics.NodeResourceSampler>(),
        CamusDB.App.Controllers.VersionController.VersionOf(typeof(CamusDB.App.Controllers.VersionController).Assembly)));
builder.Services.AddHostedService<CamusDB.App.Services.NodeResourceSamplerService>();

if (config.IsClusterMode)
{
    // Kahuna 1.8.1: the node-only gRPC surfaces (MapGrpcKahunaRoutes) are guarded by the same trust policy
    // Raft applies; the gate must be registered or the route mapping fails at startup.
    builder.Services.AddNodeTransportGate();

    // A stopping node hands its partition leadership to its peers before the web server stops, so its
    // partitions do not sit leaderless for an election timeout, then ends the streams its peers hold
    // to it. See LeadershipHandoffService and PeerConnectionGate.
    builder.Services.AddSingleton<CamusDB.App.Services.PeerConnectionGate>();
    builder.Services.AddHostedService<CamusDB.App.Services.LeadershipHandoffService>();

    // The web server waits for its open requests before the graceful shutdown below can run, for up to
    // the host's shutdown timeout, 30 seconds by default: as long as the grace period a Kubernetes pod
    // gets by default. Peers never end their streams to a node, so before the gate above ended them
    // every stop waited the full 30 seconds and was killed before it closed its databases. 15 seconds
    // bounds the wait should anything else keep a request open, and leaves the graceful shutdown the
    // rest of the grace period: its steps have their own time limits, 15 s in all (see the end of
    // this file).
    builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(15));

    // The authentication middleware finds the peer policy here; its absence means peers are not
    // authenticated by certificate.
    if (raftPeerTrust is not null)
        builder.Services.AddSingleton(raftPeerTrust);

    builder.Services.AddSingleton<EmbeddedKahuna>(services =>
    {
        EmbeddedKahunaOptions options = EmbeddedKahunaOptionsBuilder.BuildCluster(config, camusOptions);

        // A node that seeds itself from a backup must find the restored image and an empty WAL before
        // it is built: building it opens both directories and erases the difference.
        if (config.PitrBootstrapLeafBackupId is not null)
            EmbeddedKahuna.EnsureDataRootReadyForBootstrap(options);

        ILoggerFactory loggerFactory = services.GetRequiredService<ILoggerFactory>();
        EmbeddedKahuna kahuna = EmbeddedKahuna.CreateCluster(options, config.Peers, loggerFactory);

        // Apply the validated schema two-version-gate tunables from config.
        kahuna.SchemaAckWaitTimeout = TimeSpan.FromMilliseconds(config.SchemaAckWaitTimeoutMs);
        kahuna.SchemaAckLiveNodeLease = config.SchemaAckLiveNodeLeaseMs == -1
            ? Timeout.InfiniteTimeSpan
            : TimeSpan.FromMilliseconds(config.SchemaAckLiveNodeLeaseMs);

        return kahuna;
    });

    // Expose Raft and Kahuna interfaces so gRPC services can resolve them via DI.
    builder.Services.AddSingleton<IRaft>(services =>
        services.GetRequiredService<EmbeddedKahuna>().Raft);

    builder.Services.AddSingleton<IKahuna>(services =>
        services.GetRequiredService<EmbeddedKahuna>().Kahuna);

    builder.Services.AddSingleton(new KahunaConfiguration());

    builder.Services.AddGrpc(options =>
        options.Interceptors.Add<CamusDB.App.Grpc.ForegroundRequestGaugeInterceptor>());
}

// In standalone mode AddGrpc() was not called by the cluster branch above; call it now so
// the client-facing CamusSqlService can be resolved in both modes. The Kestrel gRPC port is
// only bound when grpc_enabled is true, so the service is externally reachable only then.
if (!config.IsClusterMode)
    builder.Services.AddGrpc(options =>
    {
        options.Interceptors.Add<CamusDB.App.Grpc.ForegroundRequestGaugeInterceptor>();
        options.Interceptors.Add<CamusDB.App.Grpc.MetricsServerInterceptor>();
    });

// Thread-pool floor. The default of 1024 worker threads lets the pool grow without hill-climbing
// delay whenever work queues, which protects a node whose request path still blocks a worker
// somewhere, at the cost of running far more threads than cores under a saturating load (233-284
// workers on 16 hardware threads in the tmpfs bank runs, each hop paying a run-queue wait).
// CAMUS_THREADPOOL_MIN_THREADS overrides the worker floor so that trade can be measured; the
// completion-port floor stays at 512 either way, and the default is unchanged when the variable
// is absent or unparsable.
int minWorkerThreads = int.TryParse(Environment.GetEnvironmentVariable("CAMUS_THREADPOOL_MIN_THREADS"), out int configuredMinWorkers) && configuredMinWorkers > 0
    ? configuredMinWorkers
    : 1024;
ThreadPool.SetMinThreads(minWorkerThreads, 512);

WebApplication app = builder.Build();

// Warn early about every configuration that leaves key-range routing, or its automatic split
// policy, inert. Each of these states starts the node successfully and then does nothing the
// operator asked for, so nothing else would ever report them. See KeyRangeSplitStartupChecks for
// the individual causes and why each one is invisible without this.
foreach (string warning in KeyRangeSplitStartupChecks.Inspect(config, camusOptions))
    app.Logger.LogWarning("{KeyRangeSplitWarning}", warning);

// Same reasoning, different subject: a cluster whose peer traffic is plaintext starts and runs
// normally, and only an observer on the network can tell. See TransportSecurityStartupChecks.
foreach (string warning in TransportSecurityStartupChecks.Inspect(config))
    app.Logger.LogWarning("{TransportSecurityWarning}", warning);

// Same again for HTTP/3: a node that cannot serve it still starts and serves HTTP/1.1 and HTTP/2, so
// the operator who asked for it would not otherwise learn that it is off. The platform guard lets the
// analyzer accept the QUIC probe, which is only defined on these three systems.
bool quicSupported = (OperatingSystem.IsLinux() || OperatingSystem.IsMacOS() || OperatingSystem.IsWindows())
                     && System.Net.Quic.QuicListener.IsSupported;
foreach (string warning in Http3StartupChecks.Inspect(config, quicSupported))
    app.Logger.LogWarning("{Http3Warning}", warning);

// A node whose GC adapts its young generation to the load while the write aggregator runs short
// cycles starts and serves, and under load its leader can spend a tenth to a quarter of its time in
// collections. The build turns that GC mode off, so this reports a deployment that turned it back on.
foreach (string warning in GcStartupChecks.Inspect(camusOptions.Kahuna, config.IsClusterMode, System.Runtime.GCSettings.IsServerGC, GcStartupChecks.ReadDynamicAdaptationMode()))
    app.Logger.LogWarning("{GcWarning}", warning);

if (config.IsClusterMode)
{
    app.MapGrpcRaftRoutes();
    app.MapGrpcKahunaRoutes();
}

// Client-facing gRPC services (bound only when grpc_enabled; the port is only open then).
if (config.GrpcEnabled)
{
    app.MapGrpcService<CamusDB.App.Grpc.CamusSqlService>();
    app.MapGrpcService<CamusDB.App.Grpc.CamusRowsService>();
    app.MapGrpcService<CamusDB.App.Grpc.CamusAuthService>();
}

// Prometheus scrape endpoint (diagnostics + prometheus_enabled only). It exposes
// operational metadata; protect it or bind it to a trusted interface in production.
if (diagnosticsActive && config.Diagnostics.PrometheusEnabled)
    app.MapPrometheusScrapingEndpoint(config.Diagnostics.PrometheusPath);

// Configure the HTTP request pipeline.
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
    app.UseHsts();
}

// The HTTP port serves its requests in both modes and never redirects them to https_port. The
// redirect middleware sits in the shared pipeline, so it would also answer the plaintext gRPC port
// with 307s that gRPC clients do not follow. In cluster mode it would also break the node-to-node
// HTTP channels, which call http_port. With two TLS listeners it cannot tell which port to name and
// fails every request with a 500. Credentials sent over plaintext are refused by
// require_tls_when_auth_enabled, except from loopback.

// Before the static files, so the dashboard's script and stylesheet carry nosniff as well. It sets the
// page policy (CSP and framing) on the dashboard's pages and no-store on every dashboard route.
app.UseMiddleware<CamusDB.App.Middleware.SecurityHeadersMiddleware>();

app.UseStaticFiles();

// Track in-flight data requests so auto-analyze can back off when the node is busy with foreground
// SQL/API work (autocommit statements the explicit-transaction coordinator does not see).
app.UseMiddleware<CamusDB.App.Services.ForegroundRequestGaugeMiddleware>();

// Links each request to the client connection it arrived on, for SHOW CONNECTIONS and the origin
// columns of SHOW QUERIES. Before authentication, so a refused request still counts on its connection.
app.UseMiddleware<CamusDB.App.Middleware.ClientActivityMiddleware>();

// Transport-wide authentication: rejects unauthenticated requests to every data/DDL/transaction route
// (not just /execute-sql-*) when auth is enabled, and publishes the principal for per-table enforcement.
// Before that, it refuses requests another site's page sent through a browser (ForgedRequestGuard).
app.UseMiddleware<CamusDB.App.Middleware.AuthenticationMiddleware>();

app.MapControllers();

app.UseRouting();

app.UseAuthorization();

app.MapRazorPages();

// The node's startup proper. It can wait for as long as the cluster takes to elect leaders — the
// embedded Kahuna node keeps waiting through undecided election rounds rather than giving up, since
// a node that exits also withdraws the vote its peers may need — so the wait is bound to the host's
// shutdown: a stop signal that arrives meanwhile ends the start as a clean exit. Any other startup
// failure is logged as one and exits non-zero instead of escaping as an unhandled exception (and a
// crash dump) as if the process had faulted. That covers the host's own start, which builds the
// embedded node: a node that cannot be built (a store another process holds, a setting Kahuna
// refuses) ends the start the same way.
ILogger<ICamusDB> startupLogger = app.Services.GetRequiredService<ILogger<ICamusDB>>();
CancellationToken hostStopping = app.Lifetime.ApplicationStopping;

// Null until the node is built, so a start that fails before then has no node to stop.
EmbeddedKahuna? sharedNode = null;

// False until the host's own start returns. A host whose start failed is left as it is: its StopAsync
// throws when the start ended before the host listed its hosted services, and its disposal closes the
// databases, which waits for a node that never started. The process exits next, so only the log is
// flushed, because the console logger writes on its own thread.
bool hostStarted = false;

async Task StopHostAsync()
{
    if (hostStarted)
    {
        await app.StopAsync();
        return;
    }

    app.Services.GetRequiredService<ILoggerFactory>().Dispose();
}

try
{
    // Start Kestrel first so the gRPC Raft port is bound before the cluster node
    // begins leader election and tries to reach peers.
    await app.StartAsync();
    hostStarted = true;

    sharedNode = app.Services.GetRequiredService<EmbeddedKahuna>();

    if (config.IsClusterMode)
    {
        // Wire the ack transport so follower applies are delivered to the leader's tracker.
        ISchemaDdlForwarder ddlForwarder = app.Services.GetRequiredService<ISchemaDdlForwarder>();
        sharedNode.SetSchemaAckForwarder(ddlForwarder);
    }

    // A joining node configured with pitr_bootstrap_from seeds its store and WAL from the backup chain
    // now, before Raft reads the WAL, so it joins at the restored index and the leader sends only the
    // entries after it instead of a full snapshot.
    if (config.PitrBootstrapLeafBackupId is Guid pitrBootstrapLeaf)
        await sharedNode.BootstrapFromBackupAsync(pitrBootstrapLeaf, config.PitrBootstrapTargetTimeMs);

    await sharedNode.StartAsync(hostStopping);

    // Fix the routing mode before anything is built from the boot configuration: an explicit
    // key_range_sharding that disagrees with the cluster's record refuses the boot here, and an unset
    // one follows the record. See RoutingModeStartupCheck.
    clusterKeyRangeSharding = await CamusDB.Core.Config.RoutingModeStartupCheck.ResolveAsync(
        sharedNode, camusOptions.KeyRangeShardingEnabled, keyRangeShardingSetLocally, startupLogger, hostStopping);
    camusOptions = ApplyClusterRoutingMode(camusOptions);

    // Load the persisted cluster-settings overlay and publish the merged configuration NOW — after the
    // store is readable, before the executor below is resolved — so everything the executor constructs
    // (schedulers, caches, table stores) is built from the merged snapshot and never holds a boot-only
    // value. This is the whole boot-window hazard reduced to an ordering constraint.
    CamusDB.Core.Config.ClusterSettingsService clusterSettingsService =
        app.Services.GetRequiredService<CamusDB.Core.Config.ClusterSettingsService>();
    await clusterSettingsService.StartAsync();

    SpillFileManager.AcquireInstanceLock(camusOptions.DataDirectory);
    SpillFileManager.RunStartupSweep(camusOptions.DataDirectory);

    // Initialize DB system
    CamusStartup camus = new(
        app.Services.GetRequiredService<CommandExecutor>()
    );

    await camus.Initialize();

    // Seed the bootstrap superuser when auth is enabled and the catalog is empty; fail-closed (refuse to
    // start) if enabled with an empty catalog and no bootstrap secret. No-op when auth is disabled.
    //
    // The credentials are passed explicitly from this scope's unscrubbed copy: the CamusDBOptions in DI is
    // registered with the password blanked, so the executor cannot read it back off its injected options.
    await app.Services.GetRequiredService<CommandExecutor>().EnsureBootstrapSuperuserAsync(
        camusOptions.BootstrapSuperuser,
        camusOptions.BootstrapSuperuserPassword);
}
catch (OperationCanceledException) when (hostStopping.IsCancellationRequested)
{
    startupLogger.LogInformation("Shutdown requested before the node finished starting; exiting");

    SpillFileManager.ReleaseInstanceLock();
    if (sharedNode is not null)
        await sharedNode.DisposeAsync();
    await StopHostAsync();
    return 0;
}
catch (Exception ex)
{
    if (startupLogger.IsEnabled(LogLevel.Critical))
        startupLogger.LogCritical(ex, "Startup failed: {Message}", ex.Message);

    SpillFileManager.ReleaseInstanceLock();
    if (sharedNode is not null)
        await sharedNode.DisposeAsync();
    await StopHostAsync();
    return 1;
}

CommandExecutor commandExecutor = app.Services.GetRequiredService<CommandExecutor>();

// The bootstrap password was only needed to seed the first hash — drop it from process memory.
// Only this scope's copy still carries it: the holder was seeded scrubbed, and the settings
// service's boot publish already replaced the ambient value with the scrubbed merged snapshot
// (re-installing the boot record here would undo any overlay the cluster carries).
camusOptions = camusOptions with { BootstrapSuperuserPassword = "" };

// Give the background work (auto-analyze, row-level TTL) a foreground-load signal so it backs off under
// load: the data requests in progress. Open transactions are not added. A request that runs in one would
// count twice, and one that waits for its client uses no CPU or disk.
{
    CamusDB.App.Services.ForegroundRequestGauge requestGauge =
        app.Services.GetRequiredService<CamusDB.App.Services.ForegroundRequestGauge>();
    commandExecutor.ForegroundLoadProbe = () => requestGauge.InFlight;
}

try
{
    await app.WaitForShutdownAsync();
}
finally
{
    ILogger<ICamusDB> shutdownLogger = app.Services.GetRequiredService<ILogger<ICamusDB>>();
    shutdownLogger.LogInformation("Graceful shutdown started");

    SpillFileManager.ReleaseInstanceLock();

    // Each step below has a time limit, so a step that waits for something that never comes (a
    // partition leader on a node whose peers stopped first) cannot keep the process from exiting. Both
    // steps finish in well under a second on a healthy node. In cluster mode, together with the host's
    // 15 s shutdown timeout above, they fit the 30 s grace period a Kubernetes pod gets by default. A
    // step that is cut keeps running until the process exits; the storage and the Raft log recover
    // from that as they do from a crash.
    TimeSpan closeDatabasesLimit = TimeSpan.FromSeconds(10);
    TimeSpan stopNodeLimit = TimeSpan.FromSeconds(5);
    bool shutdownComplete = true;

    if (await FinishesWithinAsync(commandExecutor.DisposeAsync().AsTask(), closeDatabasesLimit))
    {
        shutdownLogger.LogInformation("Databases closed");

        if (queryResultCache is IDisposable disposableCache)
            disposableCache.Dispose();
    }
    else
    {
        shutdownComplete = false;
        shutdownLogger.LogError(
            "Closing the databases did not finish within {LimitSeconds} s; the step '{Step}' was still running. Stopping the node without waiting for it",
            closeDatabasesLimit.TotalSeconds, commandExecutor.ShutdownStep ?? "(none)");
    }

    if (await FinishesWithinAsync(app.Services.GetRequiredService<EmbeddedKahuna>().DisposeAsync().AsTask(), stopNodeLimit))
    {
        shutdownLogger.LogInformation("Node stopped");
    }
    else
    {
        shutdownComplete = false;
        shutdownLogger.LogError(
            "Stopping the node did not finish within {LimitSeconds} s; exiting without waiting for it",
            stopNodeLimit.TotalSeconds);
    }

    if (shutdownComplete)
        shutdownLogger.LogInformation("Graceful shutdown complete");
    else
        shutdownLogger.LogWarning("Graceful shutdown ended with a step cut by its time limit");
}

// A clean shutdown is exit code 0. The entry point returns a code because `camusdb init` exits
// early with a non-zero status when it refuses to overwrite an existing configuration. A shutdown
// with a step cut by its time limit also exits with 0: the stop was requested, and a non-zero code
// could make a restart policy start the node again.
return 0;

// True when the task finished within the limit; a task that fails within the limit rethrows.
static async Task<bool> FinishesWithinAsync(Task task, TimeSpan limit)
{
    try
    {
        await task.WaitAsync(limit);
        return true;
    }
    catch (TimeoutException) when (!task.IsCompleted)
    {
        return false;
    }
}
