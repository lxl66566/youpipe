---
id: injector-batch-publish
description: Graph job submission is 4.4-8.6 us/run, 3.4-5.9 us of it the injector push_n per-slot publish; a single-store publish needs the block DESTROY protocol
status: open
priority: 3
type: task
tags: [pool, graph]
created_at: 2026-12-09T04:29:34.487853871Z
updated_at: 2026-12-09T04:29:34.487853871Z
---
Current state: the graph engine's per-run dispatch is already batched per node (4 `Registry::inject_batch` calls per `chain` run, one `push_n` + one wake scan each), and the attribution in `benchmarks/graph.md` "Per-run job dispatch attribution" puts 3.4-5.9 us/run of it in `push_n`'s per-slot publish: a `fetch_or(WRITE, Release)` per job slot (plus the cache-line hand-off to the draining workers). The graph side cannot batch it further; cross-node batching loses execution overlap (`dead-ends.md`, 2026-11-05).

Next slice (fork-side, `crates/youpipe-concurrent-queue`): a publish that writes the value and then sets the slot's WRITE bit with one release store instead of a locked RMW. It is only sound if the store cannot clobber a concurrent popper's READ/DESTROY bits, i.e. it needs a per-block writer-owned publish phase or a slot state layout that separates producer and consumer flags. Extend the fork's vendored-copy extension list in its manifest.

Gate: `graph_shapes` @1K rows against the `.../stream` drift controls (same-binary replay, `--compare <fp>`), plus the queue fork's own tests and the stream/mixed_load families (the injector serves every engine). Reopen only with that design; a graph-side representation change is falsified.