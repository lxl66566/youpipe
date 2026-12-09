---
id: graph-fanin-poll-double-walk
description: AsyncFanIn::poll_claim walks every open input twice (round() then the waker-armed scan); needs a deep-fan-in caliber before landing
status: done
priority: 3
type: task
tags: [graph, handoff]
created_at: 2026-12-09T03:58:10.508739377Z
updated_at: 2026-12-09T05:09:27.712Z
---
Current state: the 2026-12-09 landing removed the single-ring intake's duplicate walk (`RxIntake::poll_claim` probed `try_recv` and then the fork's `poll_item`, which opens with the same pop). The graph fan-in intake (`AsyncFanIn::poll_claim`, graph/async_exec.rs) carries the same shape at n inputs: `round()` walks every open input with `try_recv`, then the waker-armed scan walks them again with `poll_recv_cached` (`poll_item` re-pops). Measured increment at n=2 is 0.06 `try_recv` calls/item (~0.7 ns/item), two orders under the action floor (dead-ends.md, fan-in ready-bit entry) — hence not landed.

Next slice: the same single-walk refactor is worth one A/B the moment a deep-fan-in async caliber exists (n >= 8, where the extra sweep scales linearly to ~30 ns/item): drop `round()` from the poll path, keep it for `try_claim`, and gate on `graph_shapes/fanin_async_*` with a new n=8 id.

Result (2026-12-09): closed as falsified. The deep caliber now exists (`fanin_async8_{cpu,cheap}_graph`, 8 sources, @1K/@100K, plus the `graph-fanin8-async` hotpath twin). The single-walk refactor was implemented, A/B'd against the pre-change binary in two fresh processes — `fanin_async8_{cpu,cheap}_graph/100000` **+0.07 / −0.31 %**, then **−1.01 / −0.07 %**, drift controls flat — and reverted. Attribution: the pre-pass is worth **0.04 `try_recv` calls/item** at n=8 (1.53 → 1.49 calls/item; 1.05 at n=2, 1.00 at n=1) ≈ 0.2 % of the 255 ns/item row, because it returns at the first ready input and park episodes per item do not grow with the fan-in depth. The residual 0.5 calls/item over n=1 is the kept refill round (`try_claim`). Readings and mechanism in docs/src/dev/dead-ends.md and docs/src/dev/benchmarks/graph.md "Deep fan-in async caliber"; no further slice on this walk.
