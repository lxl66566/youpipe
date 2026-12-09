---
id: stage-delivery-double-move
description: Sync worker delivery moves each output twice (mapped Vec then stage_batch into MaybeUninit); ~1 pointer-move pass/item recoverable
status: open
priority: 3
type: task
tags: [streaming, handoff]
created_at: 2026-12-09T03:58:01.37069582Z
updated_at: 2026-12-09T03:58:01.37069582Z
---
Current state: the sync stage/expand worker loop (`claim_map_deliver` / `claim_expand_deliver`, handoff/worker.rs) stages mapped outputs into the `mapped: Vec<O>` scratch, and `SendItem::send_batch` then copies that batch a second time into the `MaybeUninit` staging (`stage_batch`) before `flush_staged` moves it into the ring. The `MaybeUninit` split is load-bearing (the free-prefix/remainder bookkeeping exists once, in `flush_staged`), but the first `Vec<O>` pass is not: a delivery arm could stage straight into `MaybeUninit` slots.

Expected size: one pointer-move pass plus one scratch `Vec` per worker per run, i.e. ~1–2 ns/item on the sharded single-stage caliber (~127 ns/item @100K, `sharded_term/single_unordered_cheap/100000`). This crate is layout-sensitive (single codegen unit, `align-all-functions=6`), so a landing needs a replay-interleave A/B with the rayon/tokio drift rows in the pair set, not a source-read justification.

Next slice: read the asm of one worker monomorphization first — if the two passes do not fuse, prototype a `Delivery::send_staged(&mut [MaybeUninit<T>])`-shaped arm that the worker loop fills directly (the graph engine's `Broadcast`/`Unicast` would keep the current staging through the same method).