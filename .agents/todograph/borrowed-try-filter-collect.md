---
id: borrowed-try-filter-collect
description: "`TryPipeRef::try_collect` ignores `filter_collect` (no by-ref try wtc core); the scoped builders honor it but lack a `with_filter_collect` setter"
status: open
priority: 2
type: task
tags: [api, scope, fused]
created_at: 2026-12-09T04:11:39.369785329Z
updated_at: 2026-12-09T04:11:39.369785329Z
---
`PipeRef::collect` / `Pipe::collect` / `TryPipe::try_collect` resolve `FilterCollectMode` (explicit mode > `YOUPIPE_FILTER_COLLECT` > the Auto length gate). The borrowed fallible filter collect (`TryPipeRef::try_collect` -> `join_fused_try_collect_by_ref`) has no variant dispatch at all: it always takes the merge tree and `TryPipeRef` has no `with_filter_collect`, so a `PipelineConfig { filter_collect: Wtc }` set through `with_config` is silently ignored. `ScopedPipe`/`ScopedTryPipe` do honor the field (`fused_filter_collect` / `fused_try_filter_collect`) but expose no setter — only `with_config`.

Next slice: port `fused_try_filter_collect_owned_wtc`'s single-pass core to the borrowed input (`&[E]`, `Err` leaf self-cleans through the guard), dispatch it in `fused_try_collect_by_ref`, and give `TryPipeRef`/`ScopedPipe`/`ScopedTryPipe` the same setter `Pipe`/`TryPipe`/`PipeRef` carry. Needs a borrowed-try A/B before the wtc face is exposed.