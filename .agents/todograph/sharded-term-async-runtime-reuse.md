---
id: sharded-term-async-runtime-reuse
description: "`sharded_term_async` built a tokio runtime per `run()`: ~810 µs of the ~920 µs 1K rows, a 10x dilution of every async-stage A/B — landed as a process-wide recycling cache"
status: done
priority: 2
type: task
tags: [streaming, bench, async]
created_at: 2026-12-09T10:53:01.166660956Z
updated_at: 2026-12-09T12:15:00Z
done_at: 2026-12-09T12:15:00Z
---
Attribution 2026-12-09 (temporary process-static `LazyLock<TokioPool>` + `.with_async_pool(TokioPool::new(POOL.handle().clone()))`, the `io_async` / `sync_fuse` pattern, reverted): `sharded_term_async` attaches no pool, so `StreamCtx::acquire_async` builds and drops a 32-worker runtime per `run()` (`core-types.md`: "a transient runtime is built per call"). The rows pay it inside the timed region: 1K `async1_cheap` 922 -> 91 µs, `async1_cpu` 921 -> 91 µs, `async1_ordered_cpu` 919 -> 91 µs, `async0_cheap` 969 -> 163 µs; 10K rows 2.05 -> ~1.5 ms; 100K rows unchanged (~15.9 ms). So ~810 µs of every small async row is runtime construction, and an async-stage effect of ~105 µs reads as +13 % instead of doubling the ~91 µs engine row (the 2026-12-09 async-division campaign had to state that dilution).

Next slice: land the pool reuse (it makes the async 1K/10K rows measure the engine) after resolving the pairing anomaly seen with it: the modified binary's cross-build replay compared a 90 µs candidate against a 24 µs replayed-baseline arm and non-monotone deltas across the four rows, while a manual `--bench <id>` child of the same binary read the expected 90 µs. Suspect the `--bench` replay child's pool lifecycle (or the first-iteration lazy build inside its probe); check before landing. Cross-check with the committed `perrun_setup` caliber (`299134f`): its `setup` phase starts after the runtime exists and cannot see this cost.

## 2026-12-09 resolution

Landed as the process-wide runtime cache (`crates/youpipe/src/runtime/tokio_cache.rs` on the shared `parked` LRU, `ComputePool::new`'s twin): `AsyncRuntime::build_default` parks the built runtime keyed by worker count (2 entries, `YOUPIPE_ASYNC_POOL_CACHE=0` opts out, `TokioPool::clear_cached_pools` joins the parked workers). The cache is a `OnceLock` static and therefore never dropped: parked workers stay in the scheduler's park primitive until process exit, where the OS tears them down with the process — no static destructor runs and tokio needs no shutdown hook for a parked runtime. Concurrent anonymous runs of one size share the runtime (the `with_async_pool` sharing semantics); caller-attached pools bypass the cache.

Readings (same-binary knob A/B, 2 rounds, one fresh process per side per round): 1K `async1_cheap` 900.3 -> 81.5 µs, `async1_cpu` 903.7 -> 82.5, `async1_ordered_cpu` 928.8 -> 81.5, `async0_cheap` 965.4 -> 191.9; 10K 2.02–2.06 ms -> 1.44–1.53 ms; 100K 16.2–18.6 -> 13.5–16.7 ms (the earlier "100K unchanged" prediction missed the per-run 32-thread build+join against a 16–19 ms row). Controls flat: `io_async_pure/*` (attaches its own static pool), `mixed_load/youpipe_stream_cpu`, `rayon_par_iter`, `tokio_spawn_blocking_cpu`.

The pairing anomaly was tourbillon's baseline resolution, not the engine: the history store is workspace-global and shared across linked worktrees, so `--compare latest` names the newest completed run of *any* bench target (another lane's run included) — a foreign target's plan shows up as `added`/`removed` rows, and a same-id run under different measurement flags silently degrades to `LoadedCrossSession`, whose pairing of stored batches against the candidate's fresh run produces impossible per-iteration numbers (a ~20 ms "baseline" for a 900 µs row here; the 24 µs arm before) and ignores `--worker-env`. A manual `--bench <id>` child has no baseline arm at all, so it read the engine number. Pin the baseline by fingerprint and keep the flags identical. `benches/sharded_term_async.rs` now carries the 10K transition size. Readings in [benchmarks/streaming.md](../../../docs/src/dev/benchmarks/streaming.md) "Default async runtime recycling".
