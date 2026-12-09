---
id: graph-assembly-only-id
description: "graph_shapes lacked an assembly-only id: per-run walk+dispatch was only readable as a share of a 145 us @1K row via a temporary run_graph probe"
status: done
priority: 2
type: task
tags: [bench, graph]
created_at: 2026-12-09T04:29:36.710318225Z
updated_at: 2026-12-09T09:21:07.576Z
done_at: 2026-12-09T09:21:07.576Z
---
Current state: every `graph_shapes` id mixes per-run assembly with the per-item data plane (a `chain` @1K run is ~145 us for 1K items), so an assembly lever's mass can only be read as a share of a row that also carries the data plane; the 2026-11-05 and 2026-12-09 attribution studies both needed a temporary `Instant` probe inside `run_graph` (removed after each study) to split the two.

Next slice: one assembly-only id pair in `graph_shapes` — the same topology driven with an empty source (zero items) vs a single item, per size-independent run — so the per-run walk + dispatch + drain cost is a directly measured row instead of a probe. Then re-read the standing "per-run assembly residual" levers (ring construction, per-worker sender/receiver set builds, `push_n`) against it before any further landing; today each of those is gated on 130-460 us @1K rows whose spread (4-6 %) is the same order as the levers.

Note: the empty-source shape must still spawn every worker (the pool jobs are the measured cost), so it must not short-circuit on an empty iterator.

## 2026-12-09 resolution

`graph_shapes` now carries `assembly_empty_graph/0` and `assembly_one_graph/1` (the `chain_cpu` topology with zero and with one source item; every worker still spawns), and the docs row lives in [benchmarks/graph.md](../../../docs/src/dev/benchmarks/graph.md) "Assembly-only ids". Readings: `assembly_empty_graph/0` 44.6/45.6 µs, `assembly_one_graph/1` 44.5/46.8 µs, i.e. the @1K chain row (127–130 µs) is ~35 % per-run assembly and the ids' own spread (1–2 %) is one to two orders tighter than the rows the standing per-run levers were gated on.

The first re-read against the new ids (per-run ring construction): `YOUPIPE_GRAPH_RING_CACHE`, the falsified ring cache scoped to the graph engine's 3 edge rings per `chain` run. Same-binary replay interleave with the knob off vs on (`--precision 2 --min-samples 32 --max-time 20s --confirm-draws 1`, 32 pairs, fresh-process confirmation) reads `assembly_empty_graph/0` −4.33 % (confirm draw −5.68 %) and `assembly_one_graph/1` −4.57 % (confirm draw +0.26 %, that row's ±2 µs jitter), with the @1K graph arms −1.0…−4.3 % against a +0.9…+1.6 % session bias on the knob-identical stream arms and every @100K cell noise by mechanism. Landed default-on. The remaining per-run assembly is the injector-side `push_n` submission ("Per-run job dispatch attribution"), which is fork mechanism and not reachable from `graph/`.
