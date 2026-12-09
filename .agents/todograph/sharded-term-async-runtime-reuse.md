---
id: sharded-term-async-runtime-reuse
description: "`sharded_term_async` builds a tokio runtime per iteration: ~810 µs of the ~920 µs 1K rows, so async-stage A/Bs read through a 10x dilution"
status: open
priority: 2
type: task
tags: [streaming, bench, async]
created_at: 2026-12-09T10:53:01.166660956Z
updated_at: 2026-12-09T10:53:01.166660956Z
---
Attribution 2026-12-09 (temporary process-static `LazyLock<TokioPool>` + `.with_async_pool(TokioPool::new(POOL.handle().clone()))`, the `io_async` / `sync_fuse` pattern, reverted): `sharded_term_async` attaches no pool, so `StreamCtx::acquire_async` builds and drops a 32-worker runtime per `run()` (`core-types.md`: "a transient runtime is built per call"). The rows pay it inside the timed region: 1K `async1_cheap` 922 -> 91 µs, `async1_cpu` 921 -> 91 µs, `async1_ordered_cpu` 919 -> 91 µs, `async0_cheap` 969 -> 163 µs; 10K rows 2.05 -> ~1.5 ms; 100K rows unchanged (~15.9 ms). So ~810 µs of every small async row is runtime construction, and an async-stage effect of ~105 µs reads as +13 % instead of doubling the ~91 µs engine row (the 2026-12-09 async-division campaign had to state that dilution).

Next slice: land the pool reuse (it makes the async 1K/10K rows measure the engine) after resolving the pairing anomaly seen with it: the modified binary's cross-build replay compared a 90 µs candidate against a 24 µs replayed-baseline arm and non-monotone deltas across the four rows, while a manual `--bench <id>` child of the same binary read the expected 90 µs. Suspect the `--bench` replay child's pool lifecycle (or the first-iteration lazy build inside its probe); check before landing. Cross-check with the committed `perrun_setup` caliber (`299134f`): its `setup` phase starts after the runtime exists and cannot see this cost.
