---
id: graph-async-1k-placement
description: "A semantics-identical graph rebuild swings chain_async_*_graph/1000 by ~15 %, an order above the levers there: the async @1K rows need a placement-stable read"
status: open
priority: 3
type: task
tags: [graph, async, bench, layout]
created_at: 2026-12-09T13:34:08.637824731Z
updated_at: 2026-12-09T13:34:08.637824731Z
---
The input-size-aware division's gate ([benchmarks/graph.md](../../../docs/src/dev/benchmarks/graph.md) "Input-size-aware node division") reads `chain_async_{cpu,cheap}_graph/1000` +16…+18 % while the mechanism costs +1.3…+1.4 %. The same binary with the rule switched off through a temporary probe reads ~236 µs for the row against the parent build's 204 µs — identical semantics and topology — so the delta is `codegen-units = 1` source placement moving the async-path leaves, not the rule.

Why this is worth its own item: the async graph @1K family is the one every landing has to hand-wave (`fanin_async8_*`'s same-binary placebo is +23 %, the documented band is 12–69 %), and rulings on it now depend on which binary happened to be compiled. Candidate shapes, none tried: (a) measure these rows on a second binary built from reordered-but-identical sources as a placement control, so a landing can quote the band instead of a number; (b) pin the async graph rows to a stable structure (e.g. move the hot async leaves into a dedicated small module whose order is stable) — costs a one-time layout shift, no runtime change.

Evidence and protocol: the A/B, the probe and the drift controls are in that section of [benchmarks/graph.md](../../../docs/src/dev/benchmarks/graph.md); the stream family's same class is recorded in [benchmarks/streaming.md](../../../docs/src/dev/benchmarks/streaming.md) ("Re-run protocol", layout lottery).