---
id: mixed-load-clone-share
description: mixed_load times its per-execution input clone in the body and reports no clone share; the row is not comparable to the pre-tourbillon criterion table
status: open
priority: 3
type: task
tags: [bench, tourbillon]
created_at: 2026-12-09T13:21:30.238635237Z
updated_at: 2026-12-09T13:21:30.238635237Z
---
`mixed_load/youpipe_stream_cpu` builds the input in the untimed setup but calls `stream(src.clone())` inside the routine, because the setup returns the keep-warm guard alongside the input. Tourbillon's `bench_with_setup` takes the input by reference and reports no clone share, so the per-run `memcpy` (8 KB at 1K, 800 KB at 100K) is inside the timed region unaccounted. The 2026-09-05 criterion table used `iter_batched(|| warm_clone(data), ...)`, which kept the same clone untimed, so the two eras differ in timed content on top of the fusion change.

Next slice: either split the guard out so the row can use `bench_with_setup_mut` (automatic clone share), or pin the clone's share of the 100K cell once and record it on the row.