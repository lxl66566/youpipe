---
id: injector-batch-publish
description: "The injector push_n per-slot publish is not a measurable share of the graph @1K rows: the sound single-store publish read under the 2% floor and was reverted"
status: done
priority: 3
type: task
tags: [pool, graph]
created_at: 2026-12-09T04:29:34.487853871Z
updated_at: 2026-12-09T07:50:41.217802024Z
done_at: 2026-12-09T07:50:41.217802024Z
---
Closed 2026-12-09: the single-store publish is sound and measures under the floor. It was implemented, modeled and reverted; the analysis is in `docs/src/dev/dead-ends.md` "Single-store slot publish in the injector fork" and the readings in `docs/src/dev/benchmarks/graph.md` "Per-run job dispatch attribution".

Design that was verified sound: `Slot::write_and_publish` writes the value and publishes with one `store(WRITE, Release)`, and `Block::destroy` spins on the slot's `WRITE` bit before it marks `DESTROY`. The producer owns every bit of the state word because (a) a block serves exactly one lap, so a slot starts at 0 and is never reset, (b) a popper sets `READ` only after `wait_write` observed `WRITE`, and (c) the destroy scan's marking is now ordered after the same store. Without (c) the scan could mark a reserved-but-unpublished slot (segments of a block are reserved in one order, filled in another) and the publish would clobber the mark, leaking the block; the reverted `loom_models::destroy_is_ordered_after_an_unpublished_publish` model detects exactly that (it fails on the unguarded store, with the two writes losing each other in either direction).

Verdict: A/B `graph_shapes` @1K, replay-interleave `--compare <pre-change fingerprint> --no-resume`, 256-1024 pairs/id, high confidence, `.../stream` arms as same-binary drift controls: `chain_cpu/1000/graph` +1.47 %, `diamond_cpu_graph/1000` +1.90 % against `chain_cpu/1000/stream` -1.38 %, `diamond_cpu_stream/1000` -1.54 %, and every @1K control cell within +0.03..+0.20 %. Both arms ride the identical publish path, so the split sign is binary layout; nothing reaches the 2 % floor. The RMW on the `WRITE` flag is therefore not the dispatch mass, and the attribution's 3.4-5.9 us `push_n` share sits in the segment reserve, the block install and the cache-line hand-off to the draining workers (the fork's own contended-throughput caliber was not run).

Kept from the round: the `mpmc_push_n` loom model (`tests/loom.rs`), which covers `push_n`'s tail-CAS retry and first-block-install race under two producers -- coverage the single-producer `spsc_push_n` model never had. It needs `preemption_bound = 1`; the default budget does not finish this shape.

Reopen only with a caliber that resolves the remaining `push_n` members separately (a fork-local batch-submission microbenchmark, not a graph row), since the graph @1K rows cannot resolve a sub-2 % fork-side change.
