---
id: async-driver-fanout-geometry
description: Separate driver fan-out (32 vs 16 instant-future drivers) from SMT placement in the 2026-12-09 geometry probe
status: open
priority: 3
type: task
tags: [streaming, bench]
created_at: 2026-12-09T13:30:53.291812924Z
updated_at: 2026-12-09T13:30:53.291812924Z
---
Current state: the async stage's driver fan-out is `min(io_concurrency, runtime parallelism())` = 32 driver tasks at the default 32-worker runtime. On the 32-logical/16-physical SMT box this decides `sharded_term_async/async0_cheap` by more than the noise floor: @1K the per-process run median is 44-48 us when each driver has a physical core of its own (16 workers on 16 distinct cores) and a 44/46/241 us per-process lottery at 32 workers (streaming-forensics.md "`async0_cheap`: per-process CPU-geometry mode"); @10K the same probe reads 1436.9-1566.1 us at 32 drivers vs 754.8-770.4 us at 16 on 16 physical cores (below the recorded 1.46 ms fast edge).

Two things are confounded in that side and need a separating measurement before any default changes: thread placement (two CPU-bound threads per physical core vs one) and terminal-ring producer contention (32 senders CASing one MPSC sender cursor vs 16). The existing knobs do not separate them: `with_async_workers` moves both at once, `YOUPIPE_ASYNC_MUX=0` changes the admission shape instead. Next slice: a 4-side probe (`16/32 workers` x `pin 0-15 / pin 0-31`) reading the per-run distribution on `async0_cheap` at 1K and 10K, then a decision on whether a physical-core-aware default cap belongs on the driver fan-out at all. The `n`-aware cap is already falsified ("No input-size cap on the async stage concurrency"), so this is a machine-geometry question, not a load guess.