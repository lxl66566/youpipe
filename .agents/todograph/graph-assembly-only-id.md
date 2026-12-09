---
id: graph-assembly-only-id
description: "graph_shapes has no assembly-only id: per-run walk+dispatch is only readable as a share of a 145 us @1K row via a temporary run_graph probe"
status: open
priority: 2
type: task
tags: [bench, graph]
created_at: 2026-12-09T04:29:36.710318225Z
updated_at: 2026-12-09T04:29:36.710318225Z
---
Current state: every `graph_shapes` id mixes per-run assembly with the per-item data plane (a `chain` @1K run is ~145 us for 1K items), so an assembly lever's mass can only be read as a share of a row that also carries the data plane; the 2026-11-05 and 2026-12-09 attribution studies both needed a temporary `Instant` probe inside `run_graph` (removed after each study) to split the two.

Next slice: one assembly-only id pair in `graph_shapes` — the same topology driven with an empty source (zero items) vs a single item, per size-independent run — so the per-run walk + dispatch + drain cost is a directly measured row instead of a probe. Then re-read the standing "per-run assembly residual" levers (ring construction, per-worker sender/receiver set builds, `push_n`) against it before any further landing; today each of those is gated on 130-460 us @1K rows whose spread (4-6 %) is the same order as the levers.

Note: the empty-source shape must still spawn every worker (the pool jobs are the measured cost), so it must not short-circuit on an empty iterator.