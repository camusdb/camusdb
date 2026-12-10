
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Config;

namespace CamusDB;

/// <summary>
/// Implements <c>camusdb init</c>: writes a starter configuration to the user configuration
/// directory and creates the default data directory.
/// <para>
/// This is what makes an operator's settings safe from a repository checkout. The configuration
/// shipped in the repository is a long commented reference, not a starting point — it is a tracked
/// file, so editing it in place means a <c>git pull</c> can replace it, and its size makes it a poor
/// thing to diff. What <c>init</c> writes instead is a short file of active keys under the user's
/// home directory, which no checkout can reach.
/// </para>
/// <para>
/// Dispatched from a bare first argument rather than a CommandLineParser verb; see the call site in
/// <c>Program.cs</c> for why the server's flag parsing must stay untouched.
/// </para>
/// </summary>
internal static class InitCommand
{
    /// <summary>True when the process was invoked as <c>camusdb init [...]</c>.</summary>
    internal static bool Matches(string[] args)
        => args.Length > 0 && string.Equals(args[0], "init", StringComparison.OrdinalIgnoreCase);

    /// <summary>Runs the command against the process console. See <see cref="Run(string[], TextWriter, TextWriter)"/>.</summary>
    internal static int Run(string[] args) => Run(args, Console.Out, Console.Error);

    /// <summary>
    /// Writes the starter configuration. Returns the process exit code: non-zero when the target
    /// already exists and <c>--force</c> was not given, so a script cannot mistake a refusal for a
    /// successful write.
    /// <para>
    /// Every argument after <c>init</c> is checked before anything touches the disk. A help request
    /// (<c>--help</c>, <c>-h</c>, <c>-?</c>) prints the usage to <paramref name="output"/> and exits 0.
    /// Any argument other than <c>--force</c>, <c>-f</c> or a help request prints the usage to
    /// <paramref name="error"/> and exits 1, so a mistyped flag cannot write a configuration the
    /// operator did not ask for. An unknown argument wins over a help request, which matches how the
    /// server's own flag parsing treats <c>--help</c> next to a bad flag. Neither case writes a file
    /// or creates a directory.
    /// </para>
    /// <para>
    /// The writers are parameters so a test can capture the text without swapping the process-wide
    /// console.
    /// </para>
    /// </summary>
    internal static int Run(string[] args, TextWriter output, TextWriter error)
    {
        bool force = false;
        bool helpRequested = false;
        string? unknownArgument = null;

        // args[0] is the "init" verb that Matches dispatched on.
        for (int i = 1; i < args.Length; i++)
        {
            string arg = args[i];

            if (string.Equals(arg, "--force", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(arg, "-f", StringComparison.Ordinal))
                force = true;
            else if (string.Equals(arg, "--help", StringComparison.OrdinalIgnoreCase) ||
                     string.Equals(arg, "-h", StringComparison.Ordinal) ||
                     string.Equals(arg, "-?", StringComparison.Ordinal))
                helpRequested = true;
            else
                unknownArgument ??= arg;
        }

        string configPath = ConfigLocator.UserConfigPath();
        string dataDirectory = ConfigLocator.DefaultDataDirectory();

        if (unknownArgument is not null)
        {
            error.WriteLine($"camusdb init: unknown argument '{unknownArgument}'.");
            error.WriteLine();
            error.Write(Usage(configPath, dataDirectory));
            return 1;
        }

        if (helpRequested)
        {
            output.Write(Usage(configPath, dataDirectory));
            return 0;
        }

        if (File.Exists(configPath) && !force)
        {
            error.WriteLine($"{configPath} already exists. Re-run with --force to overwrite it.");
            return 1;
        }

        Directory.CreateDirectory(Path.GetDirectoryName(configPath)!);
        File.WriteAllText(configPath, Template(dataDirectory));
        Directory.CreateDirectory(dataDirectory);

        output.WriteLine($"Wrote {configPath}");
        output.WriteLine($"Created {dataDirectory}");
        output.WriteLine();
        output.WriteLine("Run 'camusdb' to start a node with this configuration.");
        output.WriteLine("The full set of options is documented at https://camusdb.github.io/docs/configuration/");

        return 0;
    }

    /// <summary>
    /// The usage text. It names the resolved target paths, so <c>--help</c> shows where the command
    /// would write under the current <c>CAMUS_HOME</c> and platform defaults.
    /// </summary>
    private static string Usage(string configPath, string dataDirectory) =>
        $"""
        Usage: camusdb init [--force]

        Writes a starter configuration file and creates the default data directory.

          Configuration file: {configPath}
          Data directory:     {dataDirectory}

        Options:
          -f, --force    Overwrite the configuration file if it already exists.
          -h, --help     Print this help and exit.

        """;

    /// <summary>
    /// The starter file: only keys an operator is likely to want on day one, each on one line, with
    /// the reference material left to the documentation rather than reproduced here.
    /// </summary>
    private static string Template(string dataDirectory) =>
        $"""
        # CamusDB configuration.
        #
        # This file is yours: CamusDB never rewrites it, and no repository checkout can replace it.
        # Only a handful of options appear below — every setting, with its defaults and rationale, is
        # documented at https://camusdb.github.io/docs/configuration/
        #
        # Precedence (highest wins): CLI flag > environment variable > this file > built-in default.

        # Where databases are stored. Back this up; it is the whole state of the node.
        data_dir: {dataDirectory}

        # standalone (single node) or cluster (Raft; requires node_name, raft_* and peers).
        mode: standalone

        # Client ports: the HTTP API and the gRPC endpoint.
        http_port: 5095
        grpc_port: 5096

        # Raft partitions. A standalone node wants 1: with one disk there is a single fsync target,
        # so a single partition makes every transaction single-participant and enables the one-phase
        # commit fast path. Raise this only for a cluster, where partitions map to distinct leaders.
        initial_partitions: 1

        # Cache sizing: prod sizes the caches from the machine's memory; dev pins them to ~96 MiB
        # for a node that shares a laptop with the application developed against it.
        # memory_profile: prod

        # Record statements slower than the threshold; read them with SHOW SLOW QUERIES.
        # slow_query_log_enabled: true
        # slow_query_log_threshold_ms: 1000

        # Serve the client ports over TLS (paths to PFX files).
        # https_certificate:
        # grpc_certificate:

        """;
}
