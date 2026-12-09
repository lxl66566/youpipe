# Design Philosophy & Module Map


### Data-First

youpipe's public API is **data-first**: items enter the pipeline at the front
(`pipe(items)` / `pipe_ref(&items)` / `stream(items)` / `scope(|s| s.pipe(items))`),
stages chain via builder methods, and a single terminal call (`.collect()` /
`.run()`) executes the whole chain — mirroring `iter().map().collect()`, not
"define the pipeline, then feed data at the end".

**Two fused entry points, split by input shape** (mirroring rayon's
`into_par_iter` vs `par_iter`):

- `pipe(items)` — the *general* entry: any `IntoIterator` (ranges, generators,
  owned `Vec`s). Takes ownership; closures receive `T`; element bound
  `T: Send`.
- `pipe_ref(&items)` — the *borrowed* entry: `&[T]` only. Reads in place;
  closures receive `&T`; nothing is consumed, materialized, or freed; element
  bound `T: Sync`. The natural shape for read-only transforms over existing
  data (the dominant rayon `par_iter` use case) and the basis of the
  like-for-like "idiomatic vs idiomatic" bench rows.

### Compile-Time Pipeline Fusion

youpipe uses **generic nested types** for compile-time pipeline fusion — similar to the iterator `Map<Filter<Iter, F1>, F2>` pattern. When the user chains `.map().filter().map()`, there are no intermediate `Vec`s or virtual dispatch overhead:

```rust
pipe(0..1000)                // Pipe<Identity, i32, i32>
    .map(|x: i32| x + 1)     // Pipe<SyncMap<Identity, F1>, i32, i32>
    .filter(|x: &i32| *x > 0) // Pipe<Filter<SyncMap<...>, F2>, i32, i32>
    .map(|x: i32| x * 2)     // Pipe<SyncMap<Filter<...>, F3>, i32, i32>
    .collect()               // executes the chain → Vec<i32>
```

The compiler monomorphizes all stages into a single concrete `FusedStage::apply()` call with zero indirection.

### Streaming for the cases fusion can't cover

The fused `Pipe` is CPU-only and `'static`. For workloads that need
channel-connected stages, async IO, cancellation, fences, or 1-to-N expansion,
the data-first `stream(items)` builder assembles a `StreamPipe` whose stages are
linked by MPMC channels at `.run()` time. The two engines are deliberately
separate (work-stealing join vs channel handoff) — see the `StreamPipe`
section of [core-types.md](core-types.md#streampipe--streaming-multi-stage-pipeline).
The bridge goes both ways: a `stream()` chain of only plain `.stage()`s is
type-level-detected at `.run()` and executed as one composed pass on the
fused core (no channels, feeder, or collector) — see
[streaming.md](streaming.md#fused-pass-through-pure-sync-chains).

### Graph: runtime DAG orchestration

The third engine, `graph()` (`src/graph/`), generalizes the streaming
topology from a compile-time chain to a runtime DAG: nodes register with
`source` / `node` / `node_expand` / `node_async` / `sink`, `edge` connects
two `NodeHandle`s with a compile-time type check, and `run()` validates the
topology (cycles, dangling nodes, duplicate names/edges — errors name the
node) before starting it. Handles are stamped with their minting builder's
identity, so a handle passed to another builder's `edge`/terminal panics
with a builder-mismatch message instead of wiring the wrong node (ids are
per-builder indices). Producers deliver by **move** into their single
outgoing edge (no `Clone` bound; a second edge is a validation error) and the
`_broadcast` registrations opt into per-edge `Clone` at any out-degree;
terminals are side-effect `sink`s or `sink_collect` accumulators whose `Vec`s
the `run_collect` family returns (a single handle, or a tuple of up to four
for graphs with several collecting endpoints — one `Vec` each via the
`CollectSet` trait). It reuses both planes unchanged: the data
plane is the same crossfire MPMC channels (fan-out = one channel per outbound
edge, move or clone per registration; fan-in = fair round-robin over the
inbound edges, with the
blocking anchor parked on every open input at once — sync workers via crossfire
`Select` (reservation tokens), async drivers via a poll-all claim
(`AsyncFanIn::poll_claim`, slot-owned waker registration); a fan-in worker
parked on a single input deadlocks DAGs, see
`FanIn::anchor`), and the
scheduling faces are the same `ComputePool` (sync nodes) and `AsyncRuntime`
(async nodes, pull-based async sources). Edge capacity is resolved once at run
assembly from the topology: `max(buffer_size, producers × 4)` for a sync
consumer, and for one feeding an async node at that node's ring budget (8× its
in-flight bound) split across its in-edges — the edges are drained together at
that bound, not at the sync default (see
[benchmarks/graph.md](benchmarks/graph.md) "Async-fed edge rings"). Output delivery is batched
(`Broadcast::send_batch`, `YOUPIPE_GRAPH_TX_BATCH`): feeders and workers
stage each claim batch and every open edge takes one `try_send_batch` per
free run with a per-item blocking fallback — per-item output sends measured
2–3× slower on light items (see [benchmarks/graph.md](benchmarks/graph.md)).
The engines position as: `pipe` for
compile-time linear fusion, `stream` for runtime linear chains, `graph` for
runtime DAGs — linear workloads should stay on the cheaper engines; see the
[user guide](../guide/graph.md). Node workers default to an input-size-aware
budget split over the pool — an unpinned sync/expand node gets
`min(equal split, ceil(n / 512))` workers, where `n` is the sum of the
sources' lengths when they report one up front (`GraphPlan::source_items`;
an async or filtered source leaves `n` unknown and the equal split stands),
and `NodeOptions::workers` pins are never capped
([pools](../advanced/pools.md)). Blocked workers on a too-narrow pool fall
back to dedicated OS threads, which also makes nested runs (a `graph()`
inside a pool worker) deadlock-free.

### Non-`'static` Lifetime Support

The `scope()` API allows closures to borrow stack-local variables without `'static` bounds. The `'env` lifetime is threaded through `ScopedPipe` and the underlying `fused_collect_scoped` drives the same work-stealing core as `Pipe::collect`, which returns only after every spawned chunk finishes — `hybrid_dispatch`'s driver waits in `CountLatch::wait_spin`, the single-tree paths (filter chains; on-pool callers by default) inside `ComputePool::join` — guaranteeing borrowed references outlive the pool's access to them.

`pipe_ref` gets the same property without `scope`: the `'a` input borrow brands
every `PipeRef` closure, and the terminal blocks until every worker finishes —
borrowed inputs and captured stack locals are both covered.

The streaming engine has no borrowed entry, and the `'static` bounds are why (design study: todograph item `owned-entry-input-copy`). Its items cross bounded channels that are `'static` at both levels — youpipe's `SendItem<T>: Clone + Send + 'static` and the vendored crossfire fork's own `impl<T: 'static> Flavor for Array<T>` — into detached pool jobs (`ComputePool::submit` takes `FnOnce() + Send + 'static`) or dedicated OS threads, and its stage closures are `'static` for the same reason. The fused engine's lifetime erasure (`unsafe JobRef::new` inside `hybrid_dispatch`) is sound only because its driver blocks on a `CountLatch` until every chunk completed; a streaming worker holds its input for the whole run while parked on a channel, so the equivalent needs a lifecycle-bounded job layer (a per-run completion latch, plus `std::thread::scope` for the dedicated-thread fallback) and `'env` threaded through `StageSpawn`, every stage node and `StreamPipe` — a scoped streaming runtime. `.stage_async` is excluded outright: the M:N drivers are spawned runtime tasks (`Future + Send + 'static`) while the calling thread runs the collector, so no `'env` value can ride one. Consequence: pure `.stage()` chains are loan-capable through `pipe_ref` (they execute on the fused core by the pass-through), and every channel topology takes owned items.

### Async runtime

Async stages (`stage_async`) run on a pluggable [`AsyncRuntime`] backend.
**tokio is the only concrete backend today** (`tokio-runtime` feature, the
default; [`TokioPool`] wraps a `tokio::runtime::Handle`), but the runtime is
abstracted so the streaming code never calls tokio APIs directly. A future
non-tokio backend slots in as one more `AsyncRuntime` impl without touching
`stream.rs`.

`StreamPipe<S, I, O, R: AsyncRuntime = DefaultRuntime, M: StreamMode = Unordered>`
is generic over the backend so every `spawn` / `block_on` monomorphises to the
concrete type — zero virtual dispatch. Sync-only chains never instantiate `R`,
so the abstraction is free for them. Callers attach a managed runtime via
`.with_async_pool` (changing `R` to the pool's type) or let the pipeline draw
the backend's default runtime, which is recycled process-wide by worker count
(`AsyncRuntime::build_default`; see
[advanced/pools.md](../advanced/pools.md#tokiopool-the-async-runtime-is-recycled)).

The old `Handle::enter` TLS guard was dropped entirely: `Handle::spawn` needs
no current-runtime context, and a future backend whose context mechanism has no
RAII guard would not have been representable alongside it. The channel layer
(`crossfire`) keeps sync and async stages decoupled from the executor.

> **`block_on`'s `!Send` bound.** `collect_async` borrows crossfire's MPSC async
> receiver (`!Sync`), so its future is `!Send`; `block_on` therefore deliberately
> omits `F: Send` (tokio's `Handle::block_on` runs inline on the calling thread
> and matches). A backend driving `block_on` on another thread would have to
> reconcile this with the `!Send` collector future.

---

```
crates/youpipe/src/
├── builder/          # Strongly-typed data-first API + compile-time fusion + StreamPipe
│   ├── mod.rs        # Public re-exports
│   ├── config.rs     # PipelineConfig, Workload enum
│   ├── admission.rs  # ParkingLease + admit(): the pool parking-lease admission
│   │                 #   shared by the stream (resolve_admission) and graph
│   │                 #   (resolve_budget) runner cores, plus the shared
│   │                 #   n-aware division rule (item_worker_cap)
│   └── typed/        # Pipe / TryPipe / StreamPipe builder core
│       ├── mod.rs      # Re-exports
│       ├── fused.rs    # pipe(), Pipe<S,I,O>, TryPipe<S,I,O,E>, par_index_* core,
│       │               #   fused_collect_scoped (pub(crate) entry for scope)
│       ├── borrowed.rs # pipe_ref(), PipeRef / TryPipeRef; by-ref cores live in fused.rs
│       ├── stream.rs   # stream(), StreamPipe<S,I,O,R,M>, StageSpawn typestate chain
│       ├── traits.rs   # FusedStage / FusedTryStage / RangeOp / stage markers
│       │               #   (SyncMap / Filter / TryMap / MapErr / InfallibleChain)
│       └── slots.rs    # Slots<T> index-based zero-copy buffer
├── executor/
│   ├── compute/      # st3 work-stealing CPU thread pool
│   │   ├── mod.rs        # Re-exports, MAX_COMPUTE_WORKERS
│   │   ├── pool_cache.rs # `ComputePool::new` instantiation of the parked-handle cache
│   │   └── worker.rs     # ComputePool: Injector/Stealer/sleep counters wake/graceful shutdown/join
│   └── mod.rs
├── graph/            # Runtime DAG engine (graph()): builder, validation, per-node executors
├── handoff/          # Data transfer layer
│   ├── channel.rs    # MPMC + MPSC channels (crossfire wrapper: sync + async)
│   ├── closed_set.rs # ClosedSet closed-input marks shared by the sharded
│   │                 #   terminal and the graph fan-in
│   ├── forward.rs    # The bridge forward loops (forward_sync / forward_async /
│   │                 #   forward_async_to_sync) shared by both engines' bridges
│   ├── mux.rs        # The M:N async driver (MuxPlan + drive): async stages and
│   │                 #   graph async nodes multiplex io_concurrency in-flight
│   │                 #   futures over ≤ runtime-worker driver tasks
│   ├── ring_cache.rs # Per-run channel ring recycling (YOUPIPE_RING_CACHE,
│   │                 #   default off for the stream spawn walk — falsified on
│   │                 #   its target shapes; YOUPIPE_GRAPH_RING_CACHE, default
│   │                 #   on for the graph edge rings)
│   ├── sharded.rs    # Per-worker sharded terminal channel (sync default on)
│   ├── worker.rs     # The engine-agnostic claim → map/expand → deliver worker
│   │                 #   loops (claim_map_deliver / claim_expand_deliver,
│   │                 #   CancelCheck) + the Delivery output strategies
│   │                 #   (Unicast / Broadcast, blanket over SendItem) shared
│   │                 #   by the stream and graph worker bodies
│   └── mod.rs
├── runtime/          # Pluggable async-runtime backend for streaming .stage_async
│   ├── mod.rs        # AsyncRuntime trait, NoRuntime, DefaultRuntime alias
│   ├── tokio.rs      # TokioPool (tokio::runtime::Handle wrapper)
│   └── tokio_cache.rs # Process-wide recycling of the default-built runtimes
├── state/            # Ordered output & streaming execution
│   ├── reorder.rs    # ReorderBuffer<T> (bitmask slot array for restoring ordered output)
│   ├── fence.rs      # FenceBarrier<T> (configurable chunk_size barrier)
│   ├── stream.rs     # run_ordered_collect helper
│   └── mod.rs
├── scope/            # Non-'static lifetime support
│   ├── pipeline_scope.rs # scope(), PipelineScope, ScopedPipe (work-stealing, 'env closures)
│   └── mod.rs
├── sync/             # Synchronization primitives
│   └── cancel.rs     # CancellationToken (Arc<AtomicBool>)
├── parked.rs         # Process-wide LRU of parked handles: the shared acquire/clear
│                     #   protocol behind pool_cache.rs and runtime/tokio_cache.rs
├── pool/             # Rayon-style work-stealing scheduler core
│   ├── registry.rs   # Registry, WorkerThread, find_work, steal
│   ├── sleep.rs      # AtomicCounters sleep/wake governance
│   ├── sleep_mask.rs # SleepMask: fixed inline [AtomicU64; N] sleeping bitmask
│   ├── latch.rs      # CoreLatch / SpinLatch / LockLatch / CountLatch
│   ├── job.rs        # JobRef (type-erased), StackJob, HeapJob
│   ├── join.rs       # fork-join
│   ├── unwind.rs     # AbortIfPanic, halt/resume_unwinding
│   └── mod.rs
└── ...
```

Visibility note for the handoff wrapper: downgrading the visibility of a
type used in a public signature (`ShardedReceiver` / `FinalRx` /
`StageSpawn`) cascades into `private_interfaces` / `private_bounds` lint
errors, so a crate-internal module is the correct home for such types
(`handoff/mod.rs`).

The miri/loom-transparent primitive layer (former `src/util/`) lives in its
own workspace crate, `crates/youpipe-sys`:
`CachePadded<T>` plus the `Mutex`/`Condvar`/atomics/`thread_yield` shims that
switch backend by compilation context (parking_lot / miri-std / `--cfg loom`).
`pool/` and `handoff/` source their primitives from there.
`CachePadded` aligns to 128 B on x86_64/aarch64 (crossbeam-utils gating:
Intel's adjacent-line prefetcher fetches 64 B pairs, so 64 B padding still
false-shares at the prefetch-pair level; also keeps one strategy for every
padded line in the process, the vendored crossbeam queues included) and 64 B
elsewhere; loom drops the padding, miri keeps the 64 B floor.

---

### Adding a New Fused Stage

1. Define a stage struct implementing `StageMarker<T>` and `FusedStage<T>`
2. Add a builder method on `Pipe<S, I, O>` returning `Pipe<NewStage<S, ...>, I, NewO>`
3. In `FusedStage::apply()` (and `apply_pure` if the stage can't filter), compose `self.prev.apply(item)` with the new logic
