---
id: fused-filter-alloc-forensics
description: Fused filter collects allocate 47 (merge @10K) / 192 (owned wtc @100K) times per run; attribute them before optimizing
status: done
priority: 3
type: task
tags: [perf, fused]
created_at: 2026-12-09T04:13:52.141950106Z
updated_at: 2026-12-09T05:12:40.000000000Z
done_at: 2026-12-09T05:12:40.000000000Z
---
Current state: a counting global allocator (counter-only, own test binary) reads 3 per run for the borrowed index cores (`collect`/`sum`/`try_collect` at 100K: output `Slots` + chunk-job box + one unattributed) and 2 for `for_each`, but 47 for the merge-tree filter collect at 10K (32 leaves) and 192 for the owned wtc filter collect at 100K (128 leaves). The known per-run allocations in the wtc path are `meta` and `segs` (`wtc_compact`), i.e. 2 of the 4 non-input ones; the leaf-`Vec` and `pool.join` counts do not add up to the leaf count, so something in the merge/join side allocates O(leaves) more than expected.

Next slice: instrument by size class (bounded static size buckets, no allocating allocator hook) to split leaf `Vec`s, `Vec::extend` reallocs and join-job allocations; then fold the compaction offsets into `WtcLeafMeta` to drop the `Vec<WtcSeg>` and remove whatever the split attributes to this crate. Landing bar stays an A/B with a flat drift control; the absolute win is expected to be small, so bundle it with any filter-path change.
Landed: size-class attribution with a fixed static bucket array (an allocating hook deadlocks inside `GlobalAlloc`). Per run, steady state: merge tree @10K = 32 leaf `Vec`s + 15 internal `extend` reallocs = 47; @100K = 128 + 63 = 191 (+ the owned input `Vec`); wtc was `meta` + n-slot output (+ parallel-compaction destination) = 3/4 and is now 2/3; ctp = 4. The audit's "192 owned wtc @100K" is the owned merge tree, not wtc. `WtcLeafMeta` now carries the compaction destination (`dst`, filled in place by `wtc_compact`), so `Vec<WtcSeg>` is gone: one allocation lighter per wtc run, wall clock flat (kept as a structural simplification; readings in docs/src/dev/benchmarks/sync-fused.md "Per-run heap traffic"). Falsified: the merge tree's internal-node `extend` reallocs cannot be removed without a pre-counted shared buffer - that is exactly ctp/wtc - and the leaf `Vec`s are the geometry.
