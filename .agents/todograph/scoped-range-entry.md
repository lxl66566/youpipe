---
id: scoped-range-entry
description: "The scoped/borrowed engine has no generated-index entry (`pipe_range`'s twin): `s.pipe(0..n)` still fills its input `Vec` serially before the parallel phase"
status: done
priority: 2
type: task
tags: [perf, scope, fused]
created_at: 2026-12-09T04:11:37.321388246Z
updated_at: 2026-12-09T04:26:21.14365362Z
done_at: 2026-12-09T04:26:21.14365362Z
---
`PipelineScope::pipe` collects any `IntoIterator` into a `Vec` on the calling thread, so `scope(|s| s.pipe(0..n))` — the guide's recommended form for non-slice inputs — pays the serial iota fill the owned engine removed with `pipe_range` (`RangePipe`). Measured share of an owned range-input call at 1M/4M: 56–70 % (docs/src/dev/benchmarks/sync-fused.md, input materialization). `pipe_ref` is the zero-input-allocation form but only accepts `&[T]`.

Next slice: port the generation cores to the scoped builder (`s.pipe_range(range)`), reusing `fused_*_scoped`'s dispatch with the generated leaf; gate on the `sync_lightweight_input_materialize` caliber plus a scoped row.
Landed: `PipelineScope::pipe_range` -> `ScopedRangePipe` drives the owned generation cores (collect / for_each / filter-chain generation) plus a new generated reduce tree (`ReduceGenStrategy` / `par_reduce_gen_rec` for reduce/fold/sum/count/min/max) through the scoped `fused_*_range_scoped` dispatch, so no terminal allocates an input `Vec`. In-process `ab_pair` on `sync_lightweight_input_materialize`: -75.2 % / -79.4 % at 1M/4M (solo 591.6 -> 175.1 us, 4.66 -> 0.974 ms), fresh-process confirmation draw, drift controls flat. Allocation proof `tests/scope_range_alloc.rs`, equivalence `tests/scope_range.rs`; readings in docs/src/dev/benchmarks/sync-fused.md "Scoped twin", entries in core-types.md and guide/scope.md.