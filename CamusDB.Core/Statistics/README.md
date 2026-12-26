# Statistics

Collects, persists, and exposes per-table statistics for the cost-based optimizer.

`StatisticsManager` is the central registry. `TableStatistics` holds a table's persisted snapshot:
row count, per-index entry counts, per-column min/max, equi-depth histograms with the most common
values of each column, per-column NULL shares, per-column and per-key-tuple NDV (number of distinct
values), plus the auto-analyze staleness fields
(`MutationsSinceAnalyze`, `LastAnalyzedAt`). Stats are advisory — the planner uses them as hints and
never relies on them for correctness — and are persisted to Kahuna under `{dbId}:stats:{tableId}`.

## How stats are produced

- **DML tracking.** `TrackInsert` / `TrackUpdate` / `TrackDelete` keep row count, index entry counts,
  and min/max live as rows change (called from both the ticket-based and SQL DML paths), and
  accumulate the `MutationsSinceAnalyze` counter that drives staleness.
- **`ANALYZE TABLE`** (`TableAnalyzer`) rebuilds histograms and NDV from a scan of the whole table. It
  is exact up to `stats_analyze_sample_rows` values per column, and bounded by a sample and a sketch past that.
- **The other nodes of a cluster.** Each node counts its own changes apart from the values it last saw in
  the stored blob (`TableCounters.cs`: `TableCounters`, `SyncedCounters`). A flush adds the changes to the
  blob under a lock and takes the merged totals over. A planner call on a copy older than
  `stats_refresh_interval_ms` starts one background read of the blob, which takes them over too.
- **Automatic background ANALYZE** refreshes stale tables on their own via `TableAnalyzer.AnalyzeBackgroundAsync`
  and `AutoAnalyzeScheduler`, using bounded sketches so peak memory doesn't scale with table size:
  - `HyperLogLog.cs` — dependency-free approximate distinct-count sketch (NDV).
  - `ReservoirSampler.cs` — fixed-capacity uniform sample (histogram input).
  - `DistinctCounter.cs` — exact distinct count up to a limit, then a sketch (manual `ANALYZE`).
  See [`docs/automatic-analyze.md`](../../docs/automatic-analyze.md) for the full design (staleness
  triggers, throttling, lock-free reads, atomic delta-safe publish, cluster ownership/fence, config).

## How stats are consumed

`CostEstimator` and `CardinalityEstimator` turn these into selectivity and row-count estimates for
access-path, join-algorithm, and join-order decisions. See [`docs/query-planner.md`](../../docs/query-planner.md).

## Key invariants

- Publication (`PublishAsync`) writes one complete generation in a single KV transaction and merges any
  DML committed during the scan, so persisted stats never end up a partial mix of old and new.
- Min/max is replaced by a fresh `ANALYZE` (to correct delete-drift); histograms/NDV are rebuilt
  wholesale; row/index counts become what the scan counted plus what committed while it ran.
- Only row tracking moves a node's own counters, and only the holder of the entry's flush lock replaces
  the synced part. A change that commits during a flush or a refresh is then neither lost nor counted twice.
- Counters are floored at zero where they are read or stored, and nowhere else. A node that deletes rows
  another node inserted has a change below zero, and a floor in between loses it.
- An entry of a dropped table, or one whose `ContentsGeneration` is not that of the blob, takes nothing
  over.
- A flush alone does not change the statistics generation that cached plans depend on. A newer `ANALYZE`
  does, and so does a row count that the other nodes moved by a factor of two.
