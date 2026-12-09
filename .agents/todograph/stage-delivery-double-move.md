---
id: stage-delivery-double-move
description: Sync worker delivery moves each output twice (mapped Vec then stage_batch into MaybeUninit); ~1 pointer-move pass/item recoverable
status: done
priority: 3
type: task
tags: [streaming, handoff]
created_at: 2026-12-09T03:58:01.37069582Z
updated_at: 2026-12-09T04:37:57.817861Z
done_at: 2026-12-09T04:37:57.817861Z
---
Current state: the sync stage/expand worker loop (`claim_map_deliver` / `claim_expand_deliver`, handoff/worker.rs) stages mapped outputs into the `mapped: Vec<O>` scratch, and `SendItem::send_batch` then copies that batch a second time into the `MaybeUninit` staging (`stage_batch`) before `flush_staged` moves it into the ring. The `MaybeUninit` split is load-bearing (the free-prefix/remainder bookkeeping exists once, in `flush_staged`), but the first `Vec<O>` pass is not: a delivery arm could stage straight into `MaybeUninit` slots.

Expected size: one pointer-move pass plus one scratch `Vec` per worker per run, i.e. ~1–2 ns/item on the sharded single-stage caliber (~127 ns/item @100K, `sharded_term/single_unordered_cheap/100000`). This crate is layout-sensitive (single codegen unit, `align-all-functions=6`), so a landing needs a replay-interleave A/B with the rayon/tokio drift rows in the pair set, not a source-read justification.

Next slice: read the asm of one worker monomorphization first — if the two passes do not fuse, prototype a `Delivery::send_staged(&mut [MaybeUninit<T>])`-shaped arm that the worker loop fills directly (the graph engine's `Broadcast`/`Unicast` would keep the current staging through the same method).

## 2026-12-09 resolution

The two passes are real and do not fuse, and the direct-staging arm is removed again: the ~1 ns/item (0.8 % of the ~123 ns/item `single_unordered_cheap/100000` caliber) it recovers sits under the 2 % action floor, and the 100K rows cannot resolve it at all — the same binary pair read `single_unordered_cheap/100000/sharded` −45.6 % in one replay-interleave draw and +66.9 % (fresh-process confirmed) in the next, i.e. the family's documented bimodal band. The worker-monomorphization asm (`spawn_stage_fanout` closure calling the out-of-line `stage_batch::<(u64,u64)>`), the prototype (`Delivery::send_staged`, `Staged` guard, `Broadcast` clone scratch), the A/B protocol with its flat rayon/tokio drift rows, and the revert (`6325d65`) are recorded in [docs/src/dev/dead-ends.md](../../../docs/src/dev/dead-ends.md). Reopening requires a caliber that resolves ~1 ns/item or a same-binary formulation of the two arms.
