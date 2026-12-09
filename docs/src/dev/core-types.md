# Core Types & Execution Paths


### `Workload` — Per-Item Cost Distribution Hint

```rust
pub enum Workload {
    Balanced,               // default; adaptive oversplit (1× for small batches, 4× for large)
    Unbalanced,             // 64× oversplit (YOUPIPE_OVERSPLIT-overridable) for skewed tails
    Custom(NonZeroUsize),   // pin the oversplit factor manually
}
```

A hint about how skewed each item's wall-clock cost is **within a single
`pipe(..).collect()` / `for_each()` run** (not how items are spread across
streaming stages). It selects the fork/join oversplit factor
(`workload_oversplit`):

- `Balanced` (the default) — items cost roughly the same. Adaptive: when the
  batch is small enough that per-leaf work is sub-microsecond
  (`n / num_threads ≤ 1024`), it drops to `oversplit = 1` to avoid paying
  fork/join dispatch overhead for stealing slack it does not need; above that
  threshold it uses 4×.
- `Unbalanced` — a few items are far slower than the rest (skewed tail). Always
  uses 64× oversplit (runtime-tunable via the `YOUPIPE_OVERSPLIT` env var) so an
  idle worker can steal a slow sibling's remaining leaves, shrinking tail
  latency. Opt in only when the tail is genuinely uneven.
- `Custom(n)` — pin the oversplit factor regardless of batch size: full manual
  control for benchmarking or known-skew profiles outside the two presets
  (`1` = coarsest tree, `16` = very fine-grained stealing).

Do not confuse `Workload` (task-split **granularity**, same thread count) with
`Pipe::with_oversubscribe` (thread-count **multiplier** for blocking-IO sync
workloads) — see the `with_oversubscribe` doc for the factor guidance table.

**Scope.** Only the fused path (`pipe` / `scope` / `try_map`) consults this.
The streaming path (`stream(..)`) ignores it: streaming already load-balances
per-item skew through its MPMC channel + per-stage workers (a stalled worker
simply stops draining while peers keep consuming), and there is no fork/join
oversplit decision to tune. To control streaming tail latency, raise
`compute_workers` or pin a stage's `SyncStageOptions::workers`.

### `Slots<T>` — Index-Based Zero-Copy Buffers

```rust
pub(crate) struct Slots<T> {
    buf: Box<[UnsafeCell<MaybeUninit<T>>]>,
}
```

The parallel map/collect core never copies data between recursive levels. Two
`Slots` buffers are allocated once:

- input (`from_vec`): reinterprets the user's `Vec<T>` in place — items are
  not moved, only the allocation's type is reinterpreted.
- output (`uninit(n)`): a `with_capacity(n) + set_len(n)` box of
  uninitialized slots (no O(n) init loop).

`Slots` exposes `as_slice(start, end)` / `as_mut_slice(start, end)` to borrow a
range as a plain `&[T]` / `&mut [T]`, plus `drop_range` for panic cleanup. The
leaf loop pulls these slice views and runs `ptr::read` / `ptr::write` over them;
handing LLVM a normal slice reference (rather than `&Slots` with `UnsafeCell`
interior mutability) is what lets the auto-vectorizer prove the input and
output buffers are disjoint.

Recursive `join` splits the **index range** `[0, n)`, not the data. Each leaf
reads `input[i]`, applies the transform, writes `output[i]`. No `split_off`,
no `extend`, no per-level reallocation — this is the key difference from a
naïve recursive `Vec` split, and the reason the warm-input throughput is
competitive with rayon's pre-allocated `collect`.

Panic safety: leaves wrap their loop in `catch_unwind`; on panic, a leaf drops
exactly the slots it touched (`output[start..i)` written, `input[i+1..end)`
unread). Internal nodes propagate the first `Err` and drop the
already-completed sibling's output range. `MAY_FILTER = false` guarantees
written ranges have no holes, so `drop_range` is sound without per-slot
validity tracking. Miri (tree-borrows) passes on all paths.

The sibling cleanup only works because the tree recursion calls the
value-returning `join_captured` instead of plain `join`: `join` *resumes* a
captured panic straight through the caller's frame, which would skip the
internal-node match and leak every completed sibling's output (this exact
leak shipped for a while — it only reproduced on low-core-count machines,
where `chunk_splits >= 1` gives chunks real join trees inside them; a
32-core dev box keeps `chunk_splits == 0` and never enters the buggy path).
The one panic `join_captured` still lets escape — a self-run branch B, kept
un-caught on purpose because adding a `catch_unwind` on that hot path alone
regressed `sync_cpu_heavy/100K` by +33 % through codegen layout shifts — is
caught one level up by the recursion's unwind-only `SiblingGuard`, which
knows the inline side already completed and drops exactly that range.

The count-then-place filter collect (`YOUPIPE_FILTER_COLLECT=ctp`) reuses
the same pattern in its pass-2 place tree, with the cleanup unit mapped
from index ranges to *leaf* ranges: the count scan threads a prefix-sum
`bounds` array (trailing `total` sentinel) down the tree, so any leaf range
is one contiguous `Slots::drop_range` call. Its pass-1 count tree keeps
plain `join` — it owns no shared buffer (survivor temporaries drop inside
the leaf loop). The place leaf must also write through the guard's raw
pointer only: a slice-index write both drops the uninit slot's garbage bits
(SIGSEGV for `Drop` outputs) and is a foreign write that disables the
guard's derived tag under Tree Borrows, breaking the unwind cleanup.

### `Pipe<S, I, O>` — Data-First Fused Pipeline

`Pipe` is the data-first fused pipeline. Built by `pipe(items)`, it carries the
input `Vec<I>` inside the builder so the chain reads naturally left-to-right and
`.collect()` takes no arguments. Three generic parameters:

- `S`: The stage chain (nested `SyncMap` / `Filter` / `Identity`)
- `I`: The pipeline input type (fixed by `pipe()`)
- `O`: The current output type (the input to the next stage)

```rust
pub struct Pipe<S, I, O> {
    items: Vec<I>,
    stages: S,
    exec: ExecOptions,
    _marker: PhantomData<O>,
}
```

Every fused builder (`Pipe` / `TryPipe` / `RangePipe` / `PipeRef` /
`TryPipeRef` / `ScopedPipe` / `ScopedTryPipe` / `ScopedRangePipe`) carries its
execution tuning as one internal `ExecOptions { config, compute_pool,
oversubscribe }` field, moved wholesale through every `map`/`filter` rebuild,
with the five tuning
setters generated by one `exec_setters!` macro (`Pipe` keeps hand-written
canonical docs; the rest link to them) — adding a knob is a single-site
change instead of ~35 hand-copied methods, which once drifted into a
silently ignored `compute_workers` budget (todo #11, see
`test_resolve_exec_pool_precedence`).

`I` and `O` are separate type parameters so type-changing maps compile: the
input type `I` stays fixed while `O` tracks the latest transform's output, so
`.map(i32 -> String)` then `.map(String -> usize)` type-checks end to end.

Type transition chain (`I₀` = initial input):

| Method call           | Type change                                                                   |
| --------------------- | ----------------------------------------------------------------------------- |
| `pipe(items)`         | `Pipe<Identity, I₀, I₀>`                                                      |
| `.map(\|x\| f(x))`    | `Pipe<SyncMap<Identity, F>, I₀, O>`                                           |
| `.map(\|x\| g(x))`    | `Pipe<SyncMap<...>, I₀, N>` (output type changes)                             |
| `.filter(\|x\| p(x))` | `Pipe<Filter<...>, I₀, O>` (output unchanged)                                 |
| `.try_map(\|x\| …)`   | `TryPipe<TryMap<InfallibleChain<S, E>, F>, I₀, N, E>` (infallible → fallible) |

`ScopedPipe<'env, S, I, O>` mirrors this exactly with `'env` (non-`'static`)
closure bounds; `TryPipe<S, I, O, E>` adds the fixed error type `E` and exposes
`.try_map()` / `.map_err()` for further fallible chaining.

### `PipeRef<'a, S, T, O>` — Borrowed-Input Fused Pipeline

`pipe_ref(&data)` builds the borrowed counterpart of rayon's
`slice::par_iter()`: the input `&'a [T]` is read in place — never consumed,
materialized into a `Vec<&T>`, or freed inside the terminal — and items flow
through the chain as `&'a T` (closures destruct with `|&x|`).

```rust
pub fn pipe_ref<T: Sync>(items: &[T]) -> PipeRef<'_, Identity, T, &T>
//                                              element type   ^ current output = item type
```

| vs `pipe(items)`          | `pipe(items)`                | `pipe_ref(&items)` |
| ------------------------- | ---------------------------- | ------------------ |
| input                     | any `IntoIterator`           | `&[T]`             |
| item type in closures     | `T` (owned)                  | `&T` (borrowed)    |
| freed inside terminal     | input buffer (consumed)      | nothing            |
| element bound             | `T: Send` (items move)       | `T: Sync` (shared) |

Dispatch is shared with the owned core: `hybrid_dispatch` is generic over an
input handle (`IN = Slots<T>` owned, `IN = &'i [E]` borrowed — a reference *to*
the slice, so `'i` rides through `HybridStrategy`/`ChunkJob` and satisfies the
invariant `RangeOp<&'i E>` bound without transmutes). The borrowed leaves are
`par_index_*_leaf_by_ref`; panic cleanup is structurally halved — a borrowed
input is always init and never ours to drop, so only output-side guards remain
(`RefLeafGuard` / `TryRefLeafGuard`; `for_each` has no guard at all).

The `'a` borrow brands every closure, so closures may borrow additional
stack-local data without `scope` — the terminal blocks until every worker is
done (same soundness invariant as `ScopedPipe`). `TryPipeRef` is the fallible
counterpart (`E: 'static`, same erased-failure-slot caveat as
`ScopedTryPipe`).

Every filter-collect builder (`Pipe` / `TryPipe` / `PipeRef` / `TryPipeRef` /
`RangePipe` / `ScopedPipe` / `ScopedTryPipe` / `ScopedRangePipe`) carries
`with_filter_collect(FilterCollectMode)` (see the `collect` dispatch above):
the borrowed and scoped builders feed the same `self.exec.config.filter_collect`
field into their terminals, so a `PipelineConfig` mode reaches every filter
core. The borrowed fallible collect resolves it through the single-pass subset
(`Ctp` degrades) with `Auto` keeping the merge tree — the wtc core is opt-in
there (readings in [benchmarks/sync-fused.md](benchmarks/sync-fused.md)
"Fallible `try_map().try_collect()`").

### `RangePipe<S, O>` — Generated-Index Fused Pipeline

`pipe_range(0..n)` is the zero-materialization entry: the item at index `i`
IS the index, generated inside the leaves, so no input buffer ever exists
(`pipe(0..n)` pays a serial O(n) iota fill + buffer lifecycle on the calling
thread — 56–70 % of the whole owned call at 1 M/4 M; see
[benchmarks/sync-fused.md](benchmarks/sync-fused.md) "Input materialization"). Input type is fixed
to `usize`, which is also what lets the terminals dispatch to the generation
core statically (`S: FusedStage<usize, Output = O>`).

| vs `pipe(items)`            | `pipe(items)`             | `pipe_range(range)`          |
| --------------------------- | ------------------------- | ---------------------------- |
| input                       | any `IntoIterator`        | `Range<usize>`               |
| input buffer                | materialized `Vec`        | none (items generated)      |
| `filter` chains             | native paths              | native paths (gen-in-leaf filter cores) |
| `try_map`                   | native paths              | materializes at the builder call |
| `collect`/`for_each` (no filter) | `par_index_collect`  | `par_range_gen_collect`      |

Dispatch rides the same `hybrid_dispatch` with a third input handle — the
zero-sized `IN = ()` (the dispatcher only hands the input to strategy
leaves; the generation strategies ignore it). `RangeGenStrategy` /
`RangeGenSinkStrategy` are the `CollectStrategy` / `SinkStrategy` twins with
the input half elided: `par_range_gen_leaf`'s `GenLeafGuard` drops only the
partial output range on unwind (a generated item is never stored), and the
sink core has no guard at all. NT-store tiering is shared
(`nt_store_enabled::<R>` per whole-batch output size).

Filter chains generate inside the leaves too (todo #46): the merge tree and
wtc geometry of the owned filter cores is unchanged, but each leaf produces
its items (`filter_gen_leaf` / `write_filter_rec_gen`) instead of reading a
`Slots` input — the same elision means their unwind cleanup has no input
half at all, and `for_each` needs no separate core (`FusedSink` already
dispatches on `MAY_FILTER`). −55 % vs the old materialize-at-terminal
fallback at 1 M/4 M (see [benchmarks/sync-fused.md](benchmarks/sync-fused.md)
"Filter-chain generation").

`RangePipe` shares `Pipe`'s builder surface through the common `ExecOptions`
field + `exec_setters!` macro (see the `Pipe` section above);
`try_map` transitions into a `TryPipe` over the materialized indices.

`ScopedRangePipe` (`s.pipe_range(range)` inside a `scope`) is the scoped
twin: the same generation cores behind the `pub(crate) fused_*_range_scoped`
entries, with `'env` closure bounds and the full scoped terminal set. The
reduce terminals
needed a generated twin as well — `Pipe`'s reduce tree is input-driven, so
`ReduceGenStrategy` / `par_reduce_gen_rec` generate `base + i` inside the leaf
and keep the `ChunkSlots` publication protocol (one partial per chunk,
combined left-to-right by the driver). `try_map` materializes the indices here
too. −75/−79 % vs the materializing `s.pipe(0..n)` at 1 M/4 M
([benchmarks/sync-fused.md](benchmarks/sync-fused.md) "Scoped twin").

### `FusedStage` / `FusedTryStage` Traits — Zero-Dispatch Execution

```rust
pub trait FusedStage<T> {
    type Output;
    /// Whether the chain can drop items (contains a `Filter`).
    const MAY_FILTER: bool = false;
    fn apply(&self, item: T) -> Option<Self::Output>;
    /// Branch-free variant used by the index-based hot path; sound only when
    /// `MAY_FILTER == false` throughout the chain.
    fn apply_pure(&self, item: T) -> Self::Output;
}
```

- `SyncMap::apply()` → `self.prev.apply(item).map(|v| (self.f)(v))` (also overrides `apply_pure` to thread `prev.apply_pure`, no `Option`)
- `Filter::apply()` → `self.prev.apply(item).filter(|v| (self.f)(v))` (sets `MAY_FILTER = true`; never on the pure path)
- `Identity::apply()` → `Some(item)` (the `pipe()` seed)

`MAY_FILTER` is propagated through `SyncMap` from the preceding stage.
`.collect()` uses it as a compile-time switch: when `false`, the stage chain is
driven by the index-based `Slots` fast path via the `RangeOp` wrapper `FusedOp`
(output cardinality equals input cardinality, branch-free leaf loop); when
`true`, it falls back to the range-tree merge path (`fused_filter_collect`).
The `apply_pure` fast path is what keeps the leaf vectorizable — it never
constructs an `Option`.

`FusedTryStage` is the fallible counterpart (returns
`Result<Option<Output>, Error>`): `TryMap` threads `Result` via `?`,
`InfallibleChain` adapts an infallible `FusedStage` chain to `FusedTryStage` at
the `.try_map()` boundary, and `MapErr` converts the error type. Driven by
`fused_try_filter_collect` when the chain filters (fallible + filtering can't
assume fixed cardinality), or the index-based fast path otherwise.
`try_apply_pure` is the fallible mirror of `apply_pure`: each stage threads
`Result` through `prev.try_apply_pure(..)?` directly, so filterless chains
(the `try_collect` fast paths) never construct or match `Result<Option<_>, _>`
per level. Sound only while `MAY_FILTER == false` throughout — the `FusedTryOp`
construction sites gate it. The path is codegen-layout sensitive (the
`ErasedStrategy` note under `collect` applies); its layout canary is
`try_collect/youpipe_try_deep` (a 6-deep all-`try_map` chain, baseline in
[benchmarks/sync-fused.md](benchmarks/sync-fused.md)).

### `Pipe::collect()` / `TryPipe::try_collect()` — Execution

```rust
pub fn pipe<I, It>(items: It) -> Pipe<Identity, I, I>
impl<S, I, O> Pipe<S, I, O> {
    pub fn map<N>(...)  -> Pipe<SyncMap<S, ...>, I, N>
    pub fn filter(...)  -> Pipe<Filter<S, ...>, I, O>
    pub fn try_map<N, E>(...) -> TryPipe<TryMap<InfallibleChain<S, E>, ...>, I, N, E>
    pub fn with_compute_pool(pool: ComputePool) -> Self
    pub fn collect(self) -> Vec<O>
}
```

`.collect()` dispatches on `S::MAY_FILTER`:

- **`MAY_FILTER == false`** — the index-based fast path. Input + output `Slots` are allocated once, then the top-level dispatcher splits `[0, n)` into **`num_threads` contiguous chunks** stored in a single `Box<[ChunkJob]>` (one heap allocation for all chunks, not per-chunk `Box`es) and injects them in a single `inject_batch` (hybrid flat/tree dispatch — see `hybrid_dispatch`). Every pool worker pops a chunk on its first `find_work`, so all workers are busy from t≈0 — no fork/join ramp-up. Each chunk then recurses via `ComputePool::join` (the per-chunk tree uses distributed local deques + stealing, avoiding the single-injector MPMC contention that sank pure flat dispatch). Each leaf receives `&[T]` / `&mut [R]` slice views and runs the `RangeOp` (`FusedOp(stages)`) through `apply_pure` — branch-free and vectorizable. Workload selects the oversplit factor per [`Workload`](#workload--per-item-cost-distribution-hint).

  On-pool callers (a worker of the *same* pool — `pool.submit` tasks, stream stage closures, nested `scope`/`run()`) keep the single tree for every batch size by default. The hybrid path for large batches (`chunk_splits > 0`) is opt-in via `YOUPIPE_ONPOOL_HYBRID=1` (injector chunks) or `=2` (driver local deque): the dispatcher then hands `ComputePool::on_this_pool_owner` to `CountLatch::with_count`, whose `Stealing` variant waits through the work-stealing `wait_until` loop (parking, if at all, via the sleep module's latch protocol) instead of a condvar the caller's own pool would have to service. Small batches keep the single-tree shortcut even with the knob enabled — P concurrent nested small batches would otherwise flood the global injector (+430 % measured; see the regime comment in `hybrid_dispatch`). Knob A/B (same-binary, 5 interleaved rounds): a single nested large batch wins −3.5 % under level 1 (25/25) and level 2 removes a +2 % saturation lean, but the cross-session margin vs the tree flips sign, so the default stays always-tree (see scheduler.md "on-pool callers").

  The dispatcher is generic only over the item type: the per-terminal strategy (`CollectStrategy` / `SinkStrategy` / `TryStrategy`) crosses a type-erased `ErasedStrategy` boundary (three fn pointers + a context pointer). This is deliberate — a per-strategy monomorphized dispatcher measurably regressed the untouched collect path via codegen-layout shifts (+16…30 % at 10k–100k, A/B-measured), while the erased dispatcher compiles once and its ~`num_threads` indirect calls per run are far off the hot path.
- **`MAY_FILTER == true`** — `fused_filter_collect` claims disjoint ranges of a
  shared `Slots` input, each leaf filters into a per-leaf `Vec`, results merged
  by `extend`. (Replaced the old `Vec::split_off` tree — one allocation +
  memcpy per internal node — measured −6…−9 % at 100 k.) Per-run heap traffic
  is one `Vec` per leaf plus one `extend` reallocation per internal node (32
  leaves + 15 at 10 k, 128 + 63 at 100 k); the single-pass variants are O(1)
  (`meta` + output, plus the compaction destination for wtc) — see
  [benchmarks/sync-fused.md](benchmarks/sync-fused.md) "Per-run heap traffic".

`.try_collect()` dispatches on `S::MAY_FILTER`:

- **`MAY_FILTER == false`** — the index-based fast path (`par_index_try_collect`),
  mirroring `collect()`'s zero-allocation strategy and hybrid flat/tree dispatch
  (via the `TryStrategy` impl of `HybridStrategy`) but with `RangeTryOp` /
  `FusedTryOp` wrappers that short-circuit on `Err`. Each leaf's `TryLeafGuard`
  cleans up partial output on both panic (unwind) and error (explicit) paths.
  The first `Err(e)` lands in the shared failure slot (first writer wins;
  a panic outranks it, mirroring the tree path's unwind-through-match
  semantics). Measured (criterion, 32-core): −48 % @ 10 k, −17 % @ 100 k vs
  the previous single-tree path.
- **`MAY_FILTER == true`** — `fused_try_filter_collect`, the fallible
  counterpart of `fused_filter_collect` (shared `Slots` + range tree, per-leaf
  `Vec` merge), short-circuiting on the first `Err` and honouring `Filter`.
  Replaced the last `Vec::split_off` tree here: measured −18 % at 10 k /
  −20 % at 100 k on `try_collect/youpipe_try_filter_owned` (5 interleaved
  rounds, 32-core).

#### Empty batches — the terminal prologue

Every terminal over an empty batch returns its identity (`Vec::new()`, `None`, `0`, `init`, the empty `Sum`, `Ok(..)`) **before** resolving the exec pool. The pool is the scheduling substrate, so a batch with no items has nothing to schedule on; resolving it anyway acquires a transient pool through the process-wide recycling cache (`with_compute_workers` / `with_oversubscribe`), which a cold cache turns into spawning the whole thread population for zero items (13-worker probe: 401 µs → 80 ns, and the pool cache stays empty). `Pipe` / `PipeRef` / `ScopedPipe` / `RangePipe` all honour it; `tests/empty_batch_pool.rs` counts `ComputePool::clear_cached_pools()` across every terminal kind.

#### `hotpath::measure` — every terminal entry, plus the cores

The fused engine's profile frames come from `#[cfg_attr(feature = "hotpath", hotpath::measure)]` on exactly two tiers, never a third: **every terminal entry** in `builder/typed/fused.rs` (the owned / borrowed / scoped / scoped-range `fused_{collect,for_each,try_collect,reduce,fold,try_reduce,try_fold}` wrappers and the streaming pass-through pair `fused_pass_{collect,reduce}`) plus the **per-chunk cores** (`par_index_leaf[_by_ref]`, `par_index_collect[_by_ref]`, `par_reduce*`, the filter cores). Entry wrappers run once per pipeline call, so their guard cost lands on the run's fixed overhead and a profile shows one frame per terminal kind; the per-item closures carry none (the same guard on a per-item path inflates per-item cost ~2.6× — compare distributions, never absolute wall time; see [benchmarks/attribution.md](benchmarks/attribution.md)). Annotating only some terminal kinds biases attribution toward the instrumented ones: a profile with a `collect` frame and no `reduce` frame reads as if the reduce path were free.

#### `Pipe::for_each()` / `ScopedPipe::for_each()` — Side-Effect Terminal

```rust
impl<S, I, O> Pipe<S, I, O> {
    pub fn for_each<F>(self, f: F) where F: Fn(O) + Send + Sync + 'static;
}
impl<S, I, O> ScopedPipe<'_, S, I, O> {
    pub fn for_each<F>(self, f: F) where F: Fn(O) + Sync;
}
```

The counterpart of rayon's `par_iter().for_each(..)`. Allocates **no output
buffer** — the sink-only `par_for_each` core (`par_tree_rec` /
`par_for_each_leaf`) drives only an input `Slots<T>` through the same
recursive `ComputePool::join` tree as `collect`, but each leaf applies the
fused chain via `FusedSink(stages, f)` (the `SinkOp` wrapper) and discards
each result. This is the structural fix for pure-side-effect pipelines: a
`.map(f).collect::<Vec<()>>()` would otherwise pay for an `n`-slot output
buffer + `n` writes for data nobody reads.

**Hybrid dispatch.** `par_for_each` shares the exact same
`hybrid_dispatch` machinery as `collect` via the `SinkStrategy` impl of the
`HybridStrategy` trait — chunk-layout / inject / `CountLatch::wait_spin` /
panic-funnel code is written once and shared with `try_collect`'s
`TryStrategy` too (no vtable cost — see the `ErasedStrategy` note under
`collect`). On-pool callers take the single tree unless the
`YOUPIPE_ONPOOL_HYBRID` knob enables the hybrid path (see `collect` above).

Panic safety is the input-tail mirror of `LeafGuard`: each leaf's
`ForEachGuard` drops `input[pos+1..]` on unwind (item `pos` was consumed by
`op` and is gone), then `mem::forget`s on success. There is no output to
clean up. Filter stages are honoured — `SinkOp::consume` dispatches on the
compile-time `MAY_FILTER` constant, so the pure path stays branch-free for
chains without `Filter`.

#### Borrowed input: `s.pipe(&[T])`

`PipelineScope::pipe` accepts any `IntoIterator`, and `&[T]: IntoIterator<Item = &T>`
— so `s.pipe(&files)` yields `ScopedPipe<'env, _, &'env T, &'env T>` with no
clone of `T`. The only allocation is one `Vec<&T>` of `n` pointers (the
youpipe counterpart of rayon's `slice.par_iter()`). This is the right entry
point when `T` is expensive to clone (e.g. `PathBuf`, `String`) and the
pipeline only reads each item by reference. For zero input allocation, pass
indices: `s.pipe(0..slice.len()).for_each(|i| f(&slice[i]))`.

#### `with_compute_pool` — Oversubscription for Blocking IO

All three fused builders (`Pipe`, `TryPipe`, `ScopedPipe`) accept a custom
`ComputePool` via `.with_compute_pool(pool)`. When omitted, the pipeline runs
on the global pool (one thread per core).

The primary use case is **blocking-IO sync workloads** — e.g. file
encryption/decryption where each leaf does `read → crypto → write`. The global
pool's `num_cpus` threads cap blocking concurrency at the core count: when a
leaf blocks on a syscall, its core sits idle with no stealable work to fill the
gap (all remaining leaves are being processed by other blocked workers). This
is the "cores idle during IO stalls" regime where wall time exceeds rayon
despite youpipe's better per-CPU efficiency.

An oversubscribed pool (e.g. `ComputePool::new(num_cpus * 2)`) lets other
threads use those idle cores for CPU work while blocked threads wait — the same
technique tokio's `spawn_blocking` and `StreamPipe::with_compute_pool` use.
Benchmarked (`fused_oversubscribe`, 32-core): a mixed CPU+IO `for_each` over
1000 items (90% × 100µs IO, 10% × 2ms tail) ran ~1.8× faster with 2×
oversubscription than the global pool, soundly beating rayon's global pool.

`ComputePool` is cheap to clone (`Arc` + one atomic), so the pool can be
created once and reused across many `collect()` / `for_each()` calls — important
for tight loops where per-call pool construction (~ms) would dominate.

**Convenience: `with_oversubscribe(factor)`.** All three builders also accept
`.with_oversubscribe(factor)` — a one-liner that internally creates a pool
sized to `factor × num_cpus` at execution time. This is the shortest path for
one-shot blocking-IO pipelines:

```rust
pipe(files)
    .with_oversubscribe(2)   // ← factor × num_cpus threads
    .for_each(|f| { /* read → crypto → write */ });
```

The pool is **transient** — created at `.collect()` / `.for_each()` time and
dropped when the terminal returns. For repeated calls in a tight loop,
pre-create the pool and use `.with_compute_pool(pool.clone())` instead. If
both are set, `with_compute_pool` takes precedence.

**Do not** use oversubscription for pure-CPU workloads — extra threads beyond
the core count only add context-switch overhead and cache thrashing (measured
10–30 % regression on CPU benchmarks).

### `StreamPipe` — Streaming Multi-Stage Pipeline

For workloads that need channel-connected stages, async IO, cancellation,
fences, or 1-to-N expansion, `stream(items)` builds a `StreamPipe` whose stages
chain via builder methods and assemble a channel topology at `.run()` time:

```rust
stream(items)                       // StreamPipe<StreamStart, I, I>
    .stage(|x| f(x))                //   → SyncStage (compute pool workers)
    .ordered()                      // restore input order via ReorderBuffer
                                    //   (typestate; must precede .expand())
    .expand(|x| vec![...])          //   → ordered expansion: group payloads
    .fence(FenceMode::Chunked(k))   //   → FenceLink (batching barrier thread)
    .stage_async(|x| async { .. })  //   → AsyncStage (tokio tasks, M:N)
    .with_cancel(token)             // cooperative cancellation
    .run()                          // execute → Vec<O>
```

| Builder method        | Runtime topology                                                          |
| --------------------- | ------------------------------------------------------------------------- |
| `.stage(f)`           | `parallelism` compute-pool workers pull, apply `f`, forward               |
| `.stage_with(opts,f)` | same, with `opts.workers` / `opts.buffer` pinning that stage (`SyncStageOptions`) |
| `.expand(f)`          | 1-to-N. Unordered: per-item messages sharing the parent's `seq`. After `.ordered()`: one `(seq, Vec<N>)` group message per input (see below) |
| `.fence(mode)`        | dedicated forwarder thread batching between adjacent stages               |
| `.stage_async(f)`     | `io_concurrency` in-flight futures over ≤ runtime-worker driver tasks (M:N) |
| `.stage_async_with(o,f)` | same, with `o.io_concurrency` / `o.buffer` pinning that stage (`AsyncStageOptions`) |
| `.ordered()`          | feeder tags each item with `seq`; collector reorders via `ReorderBuffer`. Typestate (expand-free chains only) |
| `.with_cancel(token)` | feeder/workers/bridges check `is_cancelled()` per iteration               |
| `.for_each(f)`        | side-effect terminal: drains item-by-item, no output `Vec` materialised   |

The stage chain is a typestate (`SyncStage<FenceLink<SyncStage<StreamStart,…>>>`)
walked by the `StageSpawn` trait — `spawn` recurses inside-out (older stages
first) so the data-flow direction matches. The five channel-shape dispatch
methods are required (no defaults); each delegates to a factory-generic
core with an `OutChannel` / `AsyncOutChannel` choice (see streaming.md
"Spawn dispatch: channel factories"). `stage_budget()` reports the number
of compute-pool stages plus any `SyncStageOptions::workers` pins. `.run()`
then
enforces the liveness invariant `feeder(≤1) + Σ stage workers ≤ pool_threads`:
the feeder reserves its slot first, explicit pins are granted upstream-first
(clamped to what remains, one slot held back per not-yet-spawned sync stage),
and the rest is divided equally across unpinned stages — every sync stage
keeps ≥ 1 resident worker, preventing the "stage 1 fills the pool → stage 2
starves → deadlock" failure mode. When even 1 worker per sync stage does not
fit, or `run()` executes on a worker of the same pool (nested pipelines park
that worker in the collector for the whole run), the run switches to
dedicated-thread mode: stage workers and the feeder are plain OS threads and
the pool is left untouched. Per-stage `buffer` / `io_concurrency` pins
replace the global `buffer_size` (and its floor at the producing stage's
`workers × 4` slots) / `io_concurrency` for that stage only.

#### Options types split by stage kind (2026-10, ex-todo #6)

The former unified `StageOptions { workers, io_concurrency, buffer }` silently
ignored knobs that do not apply to a stage's kind (`workers` on async stages,
`io_concurrency` on sync ones, everything but `buffer` on fences). It is now
three types — `SyncStageOptions { workers, buffer }` (`.stage_with` /
`.expand_with` / `.expand_emit_with`), `AsyncStageOptions { io_concurrency,
buffer }` (`.stage_async_with`), `FenceOptions { buffer }` (`.fence_with`) —
so a cross-kind knob no longer compiles. The same change unified zero-value
semantics: every count/capacity setter (`StageOptions`-family, pipeline-level
`with_compute_workers` / `with_async_workers` / `buffer_size` /
`io_concurrency`, and all seven `with_oversubscribe` copies) previously
treated `0` as either silent-unpin or silent `max(1)`; they now panic at
build time via `PipelineConfig::require_nonzero` (`with_compute_workers`'
upper clamp to `MAX_COMPUTE_WORKERS` stays — that one is deliberate).

#### Ordered expansion — group payloads and the ordering typestate (2026-10, ex-todo #5)

`ordered` + `expand` used to be rejected at run time (the `has_expand`
walk): the per-item fan-out shares one seq across N channel messages while
the `ReorderBuffer` is single-item-per-seq. The 2026-10 design analysis
closed three constraints before implementation:

1. **Empty groups cannot carry a signal in any per-item tagging.** A
   `(seq, sub, end_of_group)` tag can only attach to a group's *last*
   entry; an empty expansion has no entry, so from the first empty group on
   the collector cannot advance the prefix flush — it degrades to
   buffering the whole remaining stream, and a fixed reorder window
   silently drops items.
2. **Multi-level expand needs the full path**: the global order of a
   two-level expand is `(seq, sub₁, sub₂)` lexicographic; a bounded tag
   loses `sub₁`.
3. **E0207**: `Fn(I, &mut Vec<N>)` does not constrain `N` in argument
   position — `N` must ride the node struct (`ExpandStage<Prev, F, N>`
   already did this).

The landed design carries **the group as the payload**: downstream of an
ordered expand every channel slot holds `(seq, Vec<N>)` — ONE message per
input item. One seq maps to exactly one message (an empty group is an
empty message, which still advances the collector), nested expands append
into the same output group (flattening — no sub-tag exists), and the
`ReorderBuffer` is reused as-is at group granularity, its
`emitted + dropped == n` accounting intact (`n` counts input items =
groups).

**Typestate, not a dual API.** Batched-vs-per-item changes channel *slot
types*, so the selector must be compile-time anyway; a parallel
`expand_ordered` method would leave the invalid `.expand()….ordered()`
shape alive as a runtime panic. `StreamPipe` gained a fifth defaulted,
sealed type parameter `M: StreamMode`:

- `Unordered` (default): today's path unchanged (per-item expand, no
  reorder). `.ordered()` here requires an expand-free chain (the sealed
  `ExpandFree` trait over the chain nodes), which turns
  `.expand()….ordered()` into a compile error at the `.ordered()` call —
  `has_expand` and the runtime assert are gone.
- `Ordered`: per-item payloads, ordered drains. `.expand()` builds
  `OrderedExpandStage` and moves the pipe to `Grouped`. Pure `.stage()`
  chains keep the fused pass-through (its output IS input order).
- `Grouped`: group payloads. `.stage()` / `.stage_async()` map groups
  elementwise (`GroupedStage` / `GroupedAsyncStage`), `.expand()` flattens
  (`GroupedExpandStage`), fences forward whole groups opaquely
  (`FenceLink` is payload-agnostic). The collector re-sequences groups
  then flattens (`FlatVecCollector` and friends); `run_checked`'s
  `emitted` counts flattened items exactly.

Generic noise stays flat for the common path: the parameter defaults to
`Unordered`, every unordered signature is unchanged, and the grouped nodes
reuse the per-message sync stage core (`spawn_stage_fanout`) and the async
consumer fan-out with element-adapted closures — no parallel worker loops
to drift.

Cost model (honest): the grouped channels carry one heap `Vec` per input
item (`Vec::new()` for an empty group allocates nothing) — the cost class
of the owned-`Vec` `expand` API — and buy one channel slot per input item
instead of one per output item. The unordered `expand_emit` keeps its
zero-alloc scratch shape. Cancel granularity is the group (the message IS
that stage's input item, matching the "current item completes" contract).

Canary: `expand_heavy/ordered_push` bench ids. Tests: the
`test_stream_ordered_expand*` family in `pipeline_integration` (empty
groups leading/consecutive/trailing/all-empty, nested flattening,
interleaved multi-worker ordering, downstream stage + fence,
`run_checked` cancellation with exact `emitted`, grouped async terminal)
plus the grouped blocks of `sharded_terminal(_async).rs`.

#### Async IO stages

`.stage_async()` is gated behind the `tokio-runtime` feature. It runs an IO
stage with up to **`io_concurrency` item futures in flight** on the
[`AsyncRuntime`] backend ([`TokioPool`] — a `tokio::runtime::Handle`
wrapper): `min(io_concurrency, parallelism)` driver tasks (one per runtime
worker thread at most), each multiplexing its share of the slots in a
`FuturesUnordered` (`handoff/mux.rs`, see
[streaming.md](streaming.md#async-stage-drivers-mn-multiplexing)). Each future
yields its thread back to the runtime while it awaits (e.g.
`tokio::time::sleep`, real network/disk IO), so concurrency is bounded by
`io_concurrency` — **not** by the thread count.

This is the right tool when IO waits actually yield. For work that _blocks_ the
OS thread (e.g. `std::thread::sleep`), a sync `.stage()` is preferable: a
blocking call inside an async task stalls a runtime worker and forfeits the M:N
advantage (blocking concurrency is then capped at the thread count).

A mixed sync-CPU + async-IO chain keeps the CPU stage on the sync compute pool
(rayon-style, sized to cores) and the IO stage on the async runtime; the two
overlap with the CPU stage's workers writing **directly** into the IO stage's
input channel — no bridge thread. The pools do not contend: CPU uses
`compute_workers` OS threads, IO uses `async_workers` OS threads multiplexing
`io_concurrency` in-flight futures.

Every sync→async edge uses crossfire's mixed-mode channel (`SyncSender` +
`AsyncReceiver` sharing one `mpmc::Array` — `bounded_blocking_async`).
`StageSpawn::spawn_for_async` lets each stage pick the channel kind that lets
its producers run with least friction: sync stages (sync / expand / fence)
override it so their ComputePool workers write the `SyncSender` directly
(backpressure parks the worker on `Full` — correct, since they're OS threads),
while the async drivers claim from the _same_ queue. One channel,
zero forwarding threads — for `stream(..).stage_async(..)` *and*
`stream(..).stage(cpu).stage_async(io)` alike.

Bridge threads survive only at **mode-conversion points** on the
`spawn_async_feeder` path (chains whose *first* stage is async), and each
conversion costs exactly one thread regardless of chain length:

- async → sync (`bridge_async_to_sync`, reached via `finalize_prev_rx`):
  every built-in stage's required `spawn_async_feeder` recurses through
  `prev.spawn_async_feeder(..)`, so the feeder's async channel stays async
  until the first stage that actually needs a sync receiver — `.stage_async(a)
  .stage(s).stage(t)` pays one bridge thread, not one per level. (A
  bridge-up-front-then-`spawn` shape would stack 3 bridge threads + an
  async→sync→async round-trip on that shape; the method is required rather
  than defaulted precisely so an impl cannot silently fall back to it.)
- sync → async (`bridge_final_rx_to_async`, the `FinalRx::Sync` arm): a
  trailing async stage fed by a sync stage, e.g. `..stage_async(f1).stage(f2)
  .stage_async(f3)`.

Keeping the blocking `send` off the tokio worker avoids the
"one thread is both async driver and blocking worker" anti-pattern: a
`SyncSender::send` inside a `tokio::spawn` task would park the runtime worker
under backpressure, stalling every other task on it (or deadlocking a
single-worker runtime — covered by the
`test_sync_to_async_does_not_stall_tokio_driver` regression test).

#### The feeder — inline, pool job, or dedicated thread

`feed_items` pushes the input into the first stage's channel. When
`items.len() ≤ buffer` it pushes inline from the calling thread (it can never
block on `Full`, so no deadlock). Beyond that, the push loop runs as **a job
on the compute pool** in pool mode — workers are long-lived, so the ~30-80 µs
spawn/join per run disappears while the effective thread count is unchanged
(one feeder alongside the stage workers); the feeder then **reserves one slot
in the pool's liveness budget** (see "Worker budget" below), so it is always
schedulable. In dedicated-thread mode the pool cannot be relied on at all, so
the feeder gets a **dedicated OS thread** instead. Both detached paths wrap
the loop in `catch_unwind` (an uncaught panic in a pool job aborts via the
worker's `AbortIfPanic`) and store the payload; `Feeder::finish` re-raises it
on the caller after the collect returns — the store precedes the sender drop
whose channel-close releases the collector, so the payload is always
observed.

A managed runtime may be attached via `.with_async_pool(...)` and reused across
runs; otherwise the run draws one from the backend's process-wide recycling
cache (`TokioPool`'s, keyed by `async_workers`): the first run of a size builds
it, later runs clone the handle and a finished run parks it instead of tearing
its threads down (see [advanced/pools.md](../advanced/pools.md#tokiopool-the-async-runtime-is-recycled)).

### `ScopedPipe` — Non-`'static` Pipeline

```rust
youpipe::scope(|s| {
    let factor = 10;
    s.pipe(0..100)                 // data-first, like pipe()
        .map(|x: i32| x * factor)  // borrows stack-local factor
        .collect()                 // → Vec<i32>
})
```

Mirrors `Pipe`'s compile-time-fused stage chain (`SyncMap` / `Filter` /
etc.) but with `'env` (non-`'static`) closure bounds; `s.pipe_range(range)`
(`ScopedRangePipe`, see the `RangePipe` section above) is the generated-index
entry for index-range inputs. `.collect()` drives the same work-stealing cores
as `Pipe::collect` (`par_index_collect` via
`hybrid_dispatch`; filter chains via the `fused_filter_collect` join tree)
— exposed via the `pub(crate) fused_collect_scoped` entry point — so the
soundness story rests on the driver's completion wait: it blocks in
`CountLatch::wait_spin` until the chunk counter reaches 0, and a
`ComputePool::join` tree (filter chains; on-pool callers by default) returns
only after both halves finish. Either way every `'env` reference captured by
a scoped closure outlives the pool's access to it. `.with_compute_pool(pool)`
is supported — the headline use case is oversubscribing threads for
blocking-IO workloads while still borrowing stack-local data (key caches,
lookup tables) by reference.
