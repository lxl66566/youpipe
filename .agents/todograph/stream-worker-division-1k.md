---
id: stream-worker-division-1k
description: "Streaming sync-stage default worker division is oversubscribed at small n: 1K wall is monotone-slower with more workers"
status: done
priority: 2
type: task
tags: [streaming, scheduler, small-batch]
created_at: 2026-12-09T05:58:40.915303244Z
updated_at: 2026-12-09T08:40:20.783794592Z
done_at: 2026-12-09T08:40:20.783794592Z
---
Fixed-cost attribution 2026-12-09 (`benchmarks/streaming.md` "Per-run fixed cost, 1K re-attribution"): with the streaming topology held fixed and only the granted worker count changed (`with_compute_workers` pin for one stage, `SyncStageOptions::workers` per stage for the fence chain), 1K items get slower with every added worker, at every per-item work level tested (0 / 100 / 1000 mul-add rounds):

- `single_unordered_cheap` 1K: w1 26-30 us, w2 22-27, w4 33-35, w8 57-65, w16 108, w30 194-211 (the bench default).
- fence chain 1K: w1 29, w2 33, w4 44, w8 66 us per stage (higher pins leave the pool lease and fall back to dedicated threads).
- the same roll at larger n: 10K cheap w1/w2 131/127 us vs w30 1.36 ms; 100K cheap w2 0.99 ms vs w30 12.2 ms.

The term is ~7 ns per granted worker per item (one claim-side ring-head CAS cadence per item split across the crowd), i.e. ~210 ns/item at 30 workers, which no realistic per-item cost amortizes at 1K - even a 100 ns/item stage prefers 4 workers (41 vs 200 us). Cross-process drift on these rows is +/-30 %, but the within-session monotonicity is unambiguous.

Not taken in the fixed-cost task because it is a default-policy change (the division also sets the topology) and that task's contract was setup only. Open questions before landing an n-aware cap: the rule's shape (`per_stage <= ceil(n/K)`, K~512 so it binds only below ~16K and the big rows are untouched), whether it must also consider per-item work (the twice-falsified cost-EMA family says no), and the bench gate (`sharded_term` 12 ids + `stream_pipeline/with_fence`, 5 per-id interleaved rounds).
## Landed 2026-12-09

Rule: an unpinned sync/expand stage gets `min(equal split of compute_workers, ceil(n / 512))` workers (`WORKER_ITEM_QUANTUM` / `item_worker_cap`, applied in `StageBudget::default_workers`). Explicit `SyncStageOptions::workers` / `with_compute_workers` pins take their workers off the budget before that division and are never capped. Inert above `512 x pool_threads` items (16K at the default 32-core pool), so the 100K rows keep the pool's division. The cap is the division, not a hint: ring capacities (`buffer_size(per_stage_parallelism)`), the sharded terminal's shard count, the per-worker claim share and the parking-lease reservation all follow the reduced topology. No runtime feedback (the cost-EMA family stays falsified); only `n`, which a collected `Vec`/slice input already carries.

A/B (cross-build replay interleave + confirmation draws, base `1100289`, 1K/10K/100K):

- 1K: every streaming shape wins -65..-86 % (`single_unordered_cheap` 201 -> 25.2 us, `with_fence` 146.6 -> 37.3 us, `fence_infra` 128 -> 38.1 us, `multi2/3` -66..-76 %); the `sync_fuse` split/merged gap shrinks because the populations no longer crowd.
- 10K (cap gives 20 instead of 31 workers): single-stage -33..-34 %, expand -12..-27 %; flat where the cap is inert (`multi2/3`, the 3-stage fence chain).
- 100K: flat on every resolvable row (`with_fence` -0.0 %, `fence_infra` +0.7 %, `multi2/3` -0.2..-1.2 %); rayon/tokio anchors flat.
- 100K single-stage sharded cells are unresolved by this harness: a base-vs-base placebo (identical binaries) reads -11..-40 % there, so they are recorded as `unresolved` rather than as wins/regressions.

Readings: `docs/src/dev/benchmarks/streaming.md` "Input-size-aware worker division"; rule: `docs/src/dev/streaming.md` "Default division", `docs/src/advanced/{pools,tuning}.md`. Bench: the 10K midpoint was added permanently to `sharded_term` / `async_vs_tokio` / `sync_fuse` (the tiers where the cap binds partially).