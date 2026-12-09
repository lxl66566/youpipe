---
id: owned-entry-input-copy
description: Owned engine entries need an owned input per run; no borrowed streaming entry exists, so the owned rows can only report a clone share
status: open
priority: 3
type: task
tags: [bench, stream]
created_at: 2026-12-09T13:32:41.120398677Z
updated_at: 2026-12-09T13:38:49.000000000Z
---
`stream(items: IntoIterator)` eagerly collects its source (`items.into_iter().collect::<Vec<_>>()`), and an owning entry needs an owned input every run. The fused engine has a zero-copy borrowed entry (`pipe_ref(&[T])`); the streaming engine has none.

Bench consequence (found by the 2026-12-09 setup audit, `mixed-load-clone-share`): an owned tourbillon row can only measure `input copy + engine`, so the harness reports the copy's share (`clone_share_pct`) instead of a clone-free number: 0.6 % at 1K and 14.7 % at 100K on `mixed_load/youpipe_stream_cpu`. The pre-tourbillon criterion tables timed no copy at all (`iter_batched` setup), so every era comparison of an owned row carries that share.

Candidate: one borrowed streaming entry (`stream_ref(&[T])`, the streaming twin of `pipe_ref`) so the streaming family gets the same loan caliber the fused family has, and the owned rows keep documenting the owning API. Not a benchmark change: the registered shapes stay as they are.

## 2026-12-09: feasibility verdict — no borrowed entry is expressible on the current data plane

The shape (`stream_ref(&[T])`, items in flight as `&'env T`, terminals block until the run finishes) has to cross four layers that each impose `'static` today:

1. **Data plane.** The wrapper bounds every channel `T: Send + 'static` (`SendItem<T>: Clone + Send + 'static`, `channel<T: Send + 'static>` and the mpsc / sharded / async twins in `handoff/channel.rs`), and the vendored crossfire fork underneath bounds it again at the flavor level (`impl<T: 'static> Flavor for Array<T>`, every `mpmc` / `mpsc` constructor). Lifting it is a fork or upstream change, not a youpipe one: the fork has to stay diffable with its upstream.
2. **Stage typestate.** `StageSpawn<In: Send + Unpin + 'static>` (and `type Out: 'static`), the five spawn methods of each node type, the `StreamPipe<S, I, O, R, M>` struct and its ~40 builder methods, and the `StreamCtx` cores — 271 `'static` sites in `stream.rs` and ~75 in `handoff/`. Relaxing them puts `'env` on the public pipe type and on every stage signature, which also duplicates the builder surface (~40 methods over three `StreamMode`s): the owned `StreamPipe` cannot be made lifetime-generic without the same edit.
3. **Detached workers.** The feeder, the stage/expand workers and the fence forwarders are fire-and-forget pool jobs (`ComputePool::submit<F: FnOnce() + Send + 'static>`) or plain `std::thread::spawn` threads in dedicated mode. The fused engine's borrowed and `scope` support never crosses that boundary: `hybrid_dispatch` erases the lifetime through `unsafe JobRef::new` only because its driver blocks on a `CountLatch` until every chunk completed. A streaming worker holds its input for the whole run and parks on a channel, so the same erasure needs a per-run job-completion latch (the collector drain is not one) plus `std::thread::scope` for the fallback threads.
4. **Async stages.** Structurally excluded. `AsyncRuntime::spawn` requires `Future + Send + 'static` (tokio `Handle::spawn`), and the run's caller thread is the collector's `block_on`, so the M:N drivers must be spawned tasks: no `'env` closure or `'env` item can ride one. A borrowed builder would have to reject `.stage_async` / `.with_async_pool` at the type level.

The borrowed item type `<&'env T>` is unrepresentable on the current fork (layer 1), layer 4 alone rules out "the same stage coverage as `stream(..)`", and layers 2-3 are a scoped streaming runtime — a design change, not a wrapper.

**Premise correction.** `stream(Vec)` is already copy-free: `into_iter().collect::<Vec<_>>()` over `vec::IntoIter` reuses the allocation (counting allocator, 100K `u64`: 0 allocations), so an owning entry materializes only for non-`Vec` iterators. The 14.7 % on `mixed_load/youpipe_stream_cpu` is the harness's per-execution setup clone of `bench_with_setup_mut` — the owning entry needs an owned input every execution — not an engine-side copy.

**What that leaves.** Every pure-`.stage()` chain executes on the fused core (`fuse_exec` → `fused_pass_collect`), so the loan caliber for it is `pipe_ref`, not a streaming entry. The rows that measure real topology (sharded terminal, fences, expand, async) are exactly the ones that need the scoped runtime.

**Opening condition.** A non-`'static` payload in the crossfire fork (or upstream) first (layer 1); then a decision to build the scoped streaming runtime: lifetime-threaded `StageSpawn` / `StreamPipe` (layer 2), lifetime-erased detached jobs bounded by a per-run completion latch plus `std::thread::scope` (layer 3), and `.stage_async` excluded from the borrowed builder (layer 4). Until then the owned entries keep their reported clone share. Recorded in docs/src/dev/design.md ("Non-`'static` Lifetime Support") and docs/src/guide/stream.md ("Borrowing input data"), with the closed direction in docs/src/dev/dead-ends.md.
