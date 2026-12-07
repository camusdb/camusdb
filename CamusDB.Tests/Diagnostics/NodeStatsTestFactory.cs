/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.Extensions.Logging.Abstractions;

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Tests.Diagnostics;

/// <summary>
/// Builds the node stats collector that a controller under test takes. The host samples on a
/// background service that tests do not run, so this takes one sample up front; without it CPU, load
/// and host memory are all reported as not sampled yet.
/// </summary>
internal static class NodeStatsTestFactory
{
    public const string Version = "test-version";

    public static NodeStatsCollector Create(CommandExecutor executor, EmbeddedKahuna node)
    {
        NodeResourceSampler sampler = new(NodeStoragePaths.From(executor.Options, node.Options), NullLogger.Instance);
        sampler.Sample();
        return new NodeStatsCollector(executor, node, sampler, Version);
    }
}
