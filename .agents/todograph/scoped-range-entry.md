---
id: scoped-range-entry
description: "The scoped/borrowed engine has no generated-index entry (`pipe_range`'s twin): `s.pipe(0..n)` still fills its input `Vec` serially before the parallel phase"
status: open
priority: 2
type: task
tags: [perf, scope, fused]
created_at: 2026-12-09T04:11:37.321388246Z
updated_at: 2026-12-09T04:11:37.321388246Z
---
`PipelineScope::pipe` collects any `IntoIterator` into a `Vec` on the calling thread, so `scope(|s| s.pipe(0..n))` — the guide's recommended form for non-slice inputs — pays the serial iota fill the owned engine removed with `pipe_range` (`RangePipe`). Measured share of an owned range-input call at 1M/4M: 56–70 % (docs/src/dev/benchmarks/sync-fused.md, input materialization). `pipe_ref` is the zero-input-allocation form but only accepts `&[T]`.

Next slice: port the generation cores to the scoped builder (`s.pipe_range(range)`), reusing `fused_*_scoped`'s dispatch with the generated leaf; gate on the `sync_lightweight_input_materialize` caliber plus a scoped row.