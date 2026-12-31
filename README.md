# CamusDB

[![Run Tests](https://github.com/camusdb/camusdb/actions/workflows/run-tests.yml/badge.svg)](https://github.com/camusdb/camusdb/actions/workflows/run-tests.yml)

CamusDB is an [MIT-licensed](LICENSE.txt) distributed SQL database built in C# on .NET.
It scales across servers and preserves strong consistency through node failures and network splits.

**Branch a database in one SQL statement, run C# extensions inside transactions, and roll out
schema changes while old and new versions of your app stay online.**

[Try in your browser](https://camusdb.github.io/playground/) · [Getting started](https://camusdb.github.io/docs/intro) · [Why CamusDB](http://camusdb.com/docs/why-camusdb/) · [Architecture](docs/architecture.md)

## Why choose CamusDB

- **Scale without rewriting queries.** Use the same [PostgreSQL-style SQL](docs/postgresql-differences.md)
  on one node or a cluster. CamusDB routes writes across nodes. Enable
  [Kubernetes autoscaling](http://camusdb.com/docs/kubernetes-operator/) to add or remove nodes as load changes.
- **Stay consistent through hardware failures and network splits.** With three replicas, two can
  keep committing writes if the third fails or loses contact. An isolated replica cannot commit.
  [Transactions](docs/transactions-locking-and-isolation.md) are serializable and strongly consistent
  by default, even across partitions.
- **Test migrations on real data.** Create a writable [database branch](docs/database-branching.md)
  without copying rows or changing the original.
- **Roll out schema changes gradually.** [Schema editions](docs/schema-editions.md) let old and new
  app versions use `orders.note` and `orders.delivery_note` for the same column.
- **Enforce shared rules in C#.** Write [functions, triggers, and procedures](docs/csharp-extensions.md)
  that run inside the database. An order and its audit entry can commit together.
- **Cache frequent queries in memory.** Opt into the [query cache](docs/query-result-cache.md) with
  `SELECT * FROM books {cache=library, strict}`. The `strict` option checks each hit against live data.
- **Undo mistakes.** [Read earlier row versions](docs/time-travel-reads.md) after a bad update.
  The default [drop recovery window](docs/recover-dropped-objects.md) is seven days for tables and
  databases. Drops on branches and `DROP ... FORCE` are permanent.
- **Back up live data.** Take [full and incremental backups](docs/backups-and-point-in-time-recovery.md)
  while writes continue. Restore to a point in time within the retention window.

## Try a database branch

Run these statements in the [playground](https://camusdb.github.io/playground/).

```sql
CREATE DATABASE staging BRANCH FROM playground;
SHOW BRANCHES FROM playground;
```

The result shows `staging` with `playground` as its parent. Reload the page to reset the sample data.

## Drivers and SQL consoles

Connect from [.NET](http://camusdb.com/docs/dotnet-driver/), [TypeScript and Node.js](http://camusdb.com/docs/typescript-connector/),
or [Python](http://camusdb.com/docs/python-driver/). Run SQL in the terminal with
[`camus-cli`](http://camusdb.com/docs/camus-cli/) or explore query plans in the
[Web Console](http://camusdb.com/docs/web-console/).

https://github.com/user-attachments/assets/1c1ccd0a-870c-4634-b249-8d1b3b94b7c9

<img width="809" height="503" alt="cli" src="https://github.com/user-attachments/assets/77b73c6f-a985-4fca-8f75-10de0b0c4358" />

<img width="808" height="507" alt="tui" src="https://github.com/user-attachments/assets/dcb65e29-cc3c-49fe-a2a8-07526400e99e" />

<img width="808" height="507" alt="webconsole-opt" src="https://github.com/user-attachments/assets/a9a29095-2c4b-42cd-933f-70caf79518ba" />

CamusDB is in active development. APIs and storage formats may change between releases.
Check the [upgrade guide](docs/logical-dump-and-reimport.md) before moving existing data.

## Run a local server

Start a standalone node with Docker. The `camus-data` volume keeps your data after the container stops.

```sh
docker run --rm \
  -p 127.0.0.1:5095:5095 -p 127.0.0.1:5096:5096 \
  -v camus-data:/data camusdb/camusdb:latest
```

You can also install the server with one of these commands and then run `camusdb`.

| Installation method | Command |
| --- | --- |
| Homebrew (macOS or Linux) | `brew install camusdb/tap/camusdb` |
| WinGet (Windows) | `winget install CamusDB.CamusDB` |
| .NET 10 or 11 SDK | `dotnet tool install --global CamusDB.Server` |

Open the [dashboard](http://localhost:5095/) to check the node, then follow the
[tutorial](https://camusdb.github.io/docs/intro#connect-with-the-sql-shell) to connect a SQL
client and create your first database. Applications can use HTTP/JSON on port `5095` or
[gRPC](docs/grpc-dotnet-client.md) on port `5096`.

**Authentication is off by default.** [Configure authentication](docs/sql-authentication.md)
before exposing the server to a network.

## Run from source

With the .NET 11 SDK and .NET 10 runtime installed, run `dotnet run --project CamusDB` from
the repository root. For a local three-node cluster, run `docker compose -f docker/local.yml up --build`
instead. See the [configuration reference](docs/configuration.md) for server settings.

## License

CamusDB is licensed under the [MIT license](LICENSE.txt).

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in CamusDB by you, shall be licensed as MIT, without any additional terms or conditions.
