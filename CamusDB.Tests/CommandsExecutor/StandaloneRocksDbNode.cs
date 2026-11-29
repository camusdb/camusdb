/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.Extensions.Logging;

using Kahuna;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// One standalone node on a RocksDB data directory, with its registry and its executor, for tests of a real
/// restart. A test disposes the node and starts a new one on the same directory: the new node loads the
/// schema checkpoint, replays the committed schema log from its WAL and writes the full checkpoint after the
/// replay, as a restarted process does. Disposal closes the executor, the registry and the Kahuna node, in
/// that order.
/// </summary>
internal sealed class StandaloneRocksDbNode : IAsyncDisposable
{
    private static readonly ILoggerFactory LoggerFactory =
        Microsoft.Extensions.Logging.LoggerFactory.Create(builder => builder.AddFilter("Camus", LogLevel.Warning));

    private readonly EmbeddedKahuna kahuna;
    private readonly DatabaseRegistry registry;

    private StandaloneRocksDbNode(EmbeddedKahuna kahuna, DatabaseRegistry registry, CommandExecutor executor)
    {
        this.kahuna = kahuna;
        this.registry = registry;
        Executor = executor;
    }

    public CommandExecutor Executor { get; }

    public static async Task<StandaloneRocksDbNode> StartAsync(string dataPath, CamusDBOptions options)
    {
        EmbeddedKahunaOptions kahunaOptions = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(dataPath, new KahunaOptionsConfig(), options);

        EmbeddedKahuna kahuna = new(kahunaOptions, LoggerFactory);
        await kahuna.StartAsync(CancellationToken.None);
        await kahuna.WaitForLeaderAsync("warmup", CancellationToken.None);

        DatabaseRegistry registry = await DatabaseRegistry.OpenAsync(kahuna, options);

        ILogger<ICamusDB> logger = LoggerFactory.CreateLogger<ICamusDB>();
        CommandExecutor executor = new(
            new CommandValidator(options), new CatalogsManager(logger), logger, options,
            sharedNode: kahuna, registry: registry, isClusterMode: false);

        return new StandaloneRocksDbNode(kahuna, registry, executor);
    }

    public async ValueTask DisposeAsync()
    {
        await Executor.DisposeAsync();
        await registry.DisposeAsync();
        await kahuna.DisposeAsync();
    }
}
