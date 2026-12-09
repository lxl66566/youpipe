---
id: borrowed-try-filter-collect
description: "`TryPipeRef::try_collect` ignores `filter_collect` (no by-ref try wtc core); the scoped builders honor it but lack a `with_filter_collect` setter"
status: done
priority: 2
type: task
tags: [api, scope, fused]
created_at: 2026-12-09T04:11:39.369785329Z
done_at: 2026-12-09T05:40:00.000000000Z
updated_at: 2026-12-09T05:40:00.000000000Z
---
`PipeRef::collect` / `Pipe::collect` / `TryPipe::try_collect` resolve `FilterCollectMode` (explicit mode > `YOUPIPE_FILTER_COLLECT` > the Auto length gate). The borrowed fallible filter collect (`TryPipeRef::try_collect` -> `join_fused_try_collect_by_ref`) has no variant dispatch at all: it always takes the merge tree and `TryPipeRef` has no `with_filter_collect`, so a `PipelineConfig { filter_collect: Wtc }` set through `with_config` is silently ignored. `ScopedPipe`/`ScopedTryPipe` do honor the field (`fused_filter_collect` / `fused_try_filter_collect`) but expose no setter — only `with_config`.

Next slice: port `fused_try_filter_collect_owned_wtc`'s single-pass core to the borrowed input (`&[E]`, `Err` leaf self-cleans through the guard), dispatch it in `fused_try_collect_by_ref`, and give `TryPipeRef`/`ScopedPipe`/`ScopedTryPipe` the same setter `Pipe`/`TryPipe`/`PipeRef` carry. Needs a borrowed-try A/B before the wtc face is exposed.
Landed: `fused_try_filter_collect_by_ref_wtc` / `write_filter_try_rec` port the owned single-pass core to the borrowed input (`Err` leaf unwinds through `WtcLeafGuard` and stores no meta, the driver walk drops the completed leaves' survivors), dispatched in `fused_try_collect_by_ref` through a new `SinglePassFilterCollectVariant` resolver (`resolve_single_pass_filter_collect_variant`: `Ctp` degrades, `Auto` keeps the merge tree). `with_filter_collect` landed on `TryPipeRef`, `ScopedPipe`, `ScopedTryPipe`, `ScopedRangePipe` and `RangePipe` - the builders whose terminals already read the field but had no setter. `tests/try_filter_wtc.rs` covers both compaction regimes plus the `Err`/panic drop accounting. A/B (same-binary knob, replay-interleaved, new id `try_collect/youpipe_try_filter`): 10K +8.35 % [±7.14] (wtc loses, as in the infallible grid) and 100K +0.12 % [±0.68] (tie), so Auto stays merge and wtc is opt-in; readings in docs/src/dev/benchmarks/sync-fused.md and the setter list in core-types.md.
