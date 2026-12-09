---
id: async-driver-fanout-geometry
description: "4-side probe read: no geometry default, 1K is a placement-independent lottery and 10K is driver-count paced"
status: done
priority: 3
type: task
tags: [streaming, bench]
created_at: 2026-12-09T13:30:53.291812924Z
updated_at: 2026-12-09T13:40:00Z
done_at: 2026-12-09T13:40:00Z
---
Resolved 2026-12-09 by the 4-side probe (16/32 fresh-process async workers x pin 0-15 / 0-31, plus `YOUPIPE_ASYNC_MUX` cells that move the driver count at a constant thread count). Harness: `convoy-probe --shape async0 --async-workers` (new knob, landed with this item), 300 runs per process, 15 draws per cell at 1K and 5 at 10K.

Readings (probe-local levels; full tables in `docs/src/dev/streaming-forensics.md` "`async0_cheap`: driver fan-out vs SMT placement, 4-side probe"):

- @1K no geometry separates. Every cell takes the ~40 us fast mode in 2-5 of 15 processes (median of process medians 94.5-111 us across all eight cells). The 2026-12-09 "placement is the lever at 1K" reading was 3-draw luck: the 16-worker/16-physical-core cell reads 2/15 here, and a 5-draw pre-run of another cell read 4/5 before its 15-draw pass read 2/15.
- @10K the driver count is the lever, placement is second order: 32 threads with 16 drivers 726-800 us vs 32 drivers 1014-1544 us (-30..-53 %); under 16 drivers the pin is worth -9 %, under 32 drivers -34 %. 16 threads with 32 drivers reads 883-1024 us against 698-791 us with 16 drivers, i.e. the driver count alone moves the cell.
- The cap is shape-specific: at 32 threads held, 32 -> 16 drivers wins `async0_cpu` -48 % @100K / -44 % @10K but costs `async1_cpu` +18 % @10K and @100K (`async2_cpu` flat); capping worker threads to the 16 physical cores reads the same bifurcation.

Verdict: no physical-core-aware default on `async_workers` or the driver fan-out (it would trade `async0`'s 2x for `async1_cpu`'s -18 % and moves nothing at 1K). Guidance landed in `docs/src/advanced/tuning.md` and `docs/src/advanced/pools.md`; the bench row's attribution and reading protocol updated in `docs/src/dev/benchmarks/streaming.md`.
