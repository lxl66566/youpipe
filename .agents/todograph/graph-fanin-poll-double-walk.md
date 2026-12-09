---
id: graph-fanin-poll-double-walk
description: AsyncFanIn::poll_claim walks every open input twice (round() then the waker-armed scan); needs a deep-fan-in caliber before landing
status: open
priority: 3
type: task
tags: [graph, handoff]
created_at: 2026-12-09T03:58:10.508739377Z
updated_at: 2026-12-09T03:58:10.508739377Z
---
Current state: the 2026-12-09 landing removed the single-ring intake's duplicate walk (`RxIntake::poll_claim` probed `try_recv` and then the fork's `poll_item`, which opens with the same pop). The graph fan-in intake (`AsyncFanIn::poll_claim`, graph/async_exec.rs) carries the same shape at n inputs: `round()` walks every open input with `try_recv`, then the waker-armed scan walks them again with `poll_recv_cached` (`poll_item` re-pops). Measured increment at n=2 is 0.06 `try_recv` calls/item (~0.7 ns/item), two orders under the action floor (dead-ends.md, fan-in ready-bit entry) — hence not landed.

Next slice: the same single-walk refactor is worth one A/B the moment a deep-fan-in async caliber exists (n >= 8, where the extra sweep scales linearly to ~30 ns/item): drop `round()` from the poll path, keep it for `try_claim`, and gate on `graph_shapes/fanin_async_*` with a new n=8 id.