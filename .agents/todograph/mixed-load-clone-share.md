---
id: mixed-load-clone-share
description: mixed_load times its per-execution input clone in the body and reports no clone share; the row is not comparable to the pre-tourbillon criterion table
status: done
priority: 3
type: task
tags: [bench, tourbillon]
created_at: 2026-12-09T13:21:30.238635237Z
updated_at: 2026-12-09T13:32:41.120398677Z
done_at: 2026-12-09T13:32:41.120398677Z
---
`mixed_load/youpipe_stream_cpu` builds the input in the untimed setup but calls `stream(src.clone())` inside the routine, because the setup returns the keep-warm guard alongside the input. Tourbillon's `bench_with_setup` takes the input by reference and reports no clone share, so the per-run `memcpy` (8 KB at 1K, 800 KB at 100K) is inside the timed region unaccounted. The 2026-09-05 criterion table used `iter_batched(|| warm_clone(data), ...)`, which kept the same clone untimed, so the two eras differ in timed content on top of the fusion change.

Next slice: either split the guard out so the row can use `bench_with_setup_mut` (automatic clone share), or pin the clone's share of the 100K cell once and record it on the row.

## 2026-12-09

Fixed, and the same defect class closed grid-wide.

Registration: `mixed_load/youpipe_stream_cpu` now registers through `bench_with_setup_mut`. The keep-warm guard cannot ride in the cloned input, so it moved into a local `WarmInput` field whose `Clone` carries the payload only (the guard arms the pool for the whole timed loop; re-arming it per iteration would time a declaration no run performs).

Measured clone share (same binary, four fresh `--no-resume` draws at the quick tier, pre-fix and fixed form in the same run, registration order swapped between the draw pairs): 0.58-0.63 % at 1K, 14.22-15.00 % at 100K. The engine-only caliber `estimate * (1 - share)` is therefore 11.3 us @1K and 70.0 us @100K against raw estimates of 11.37-11.70 and 79.78-86.20 us; the two forms' estimates agree to the id's own draw spread (the sign flips with registration order).

The same audit found two more rows of the class: `io_async_pure/youpipe_blocking` and `io_async_mixed/youpipe_mixed_blocking` (by-ref setup plus a body-side `stream(v.clone())`). Both are converted; their share is < 0.001 % (3.2/32 KB clone behind 20.7/222 ms of sleeps), so nothing about their reading changes.

Recorded in docs/src/dev/benchmarks/README.md "Measurement hygiene" ("Per-run setup in the timed region") with the before/after table; streaming.md "Mixed load" now names the reported share and the clone-free criterion caliber. Audit coverage: all 12 tourbillon targets, 246 ids.
