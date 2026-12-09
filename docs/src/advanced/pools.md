# Pools and concurrency sizing

youpipe runs sync work on a `ComputePool` (work-stealing OS threads) and async work on an async runtime (`TokioPool` by default); size them per workload.

## Defaults

| Knob | Default |
| --- | --- |
| `compute_workers` | `available_parallelism` |
| `async_workers` | `available_parallelism` |
| sync-stage / graph sync-node workers (unpinned) | `min(ceil(n / 512), equal split of compute_workers)` |
| `io_concurrency` | 128 |
| `buffer_size` | 256 |
| `Workload` | `Balanced` |

Pools are capped at `MAX_COMPUTE_WORKERS = 511` (the scheduler's sleep
bitmask is 9 bits). Larger values are **silently clamped**, never rejected.

Both engines' default divisions are input-size aware: an unpinned sync/expand stage (stream) or sync/expand node (graph) gets at most one worker per 512 input items, i.e. `min(equal split of compute_workers, ceil(n / 512))`. A per-stage `SyncStageOptions::workers` / per-node `NodeOptions::workers` pin is never capped; `with_compute_workers` pins only the budget the division draws from, so an unpinned unit still gets `min(share, ceil(n / 512))`.

See [tuning](tuning.md#worker-budget-across-stages-streaming) for why (a
granted worker's ring contention is linear in the grant and unamortizable on
a small input). The graph engine reads `n` off its sources: each
`graph().source(..)` contributes its exact length when the iterator reports
one up front (`Vec`, slices, ranges) and the sum is the run's input size. A
source whose length is only known after it runs (`source_async`, a filtered
iterator) leaves `n` unknown, and that run keeps the pool's equal split.

Above 16K items the cap is inert and an unpinned stage gets its full equal
split, which is not always the right grant either: the same split costs a
cheap stage 5–9x its optimum and a ~1 µs stage 2x its optimum. Pin by
per-item cost there — `workers(2)` for cheap stages, `workers(16)` around
1 µs/item, the division for a few µs and up. Measured worker-count table:
[tuning](tuning.md#worker-budget-across-stages-streaming) and the source
readings in [dev/benchmarks](../dev/benchmarks/streaming.md#worker-count-curve-at-a-fixed-topology-and-the-policy-it-decides-2026-12-09).

Async stages have no such division: `io_concurrency` (default 128) is the
in-flight admission bound, and the driver fan-out is already
`min(io_concurrency, async_workers)`, so it spawns no per-item tasks and a
small input needs no cap. Capping it by input size was measured and rejected
([tuning](tuning.md#io_concurrency-mn-async-fan-out-streaming)). Capping it by
machine geometry (physical cores on an SMT box) was measured and rejected too:
the driver count only moves the feeder-fed async-only chain and costs the
sync-fed async stages ~18 %; pin it per chain instead
([tuning](tuning.md#io_concurrency-mn-async-fan-out-streaming)).

## ComputePool: create once, reuse

`ComputePool` is cheap to clone (`Arc` + one atomic). Pre-create it and share
it across runs — construction costs ~15 µs per worker (thread spawn +
priming), which dominates tight loops:

```rust
use youpipe::{ComputePool, prelude::*};

// Blocking IO in a sync .stage(): oversubscribe. The global pool has one
// thread per core, so each blocked thread idles its core; 512 threads fill
// the stall gaps. (512 clamps to 511 — immaterial.)
let pool = ComputePool::new(512);
let r = (0..1000).stream()
    .with_compute_pool(pool.clone()) // budget = the pool's worker count
    .stage(|x: u64| blocking_io(x))
    .run();
```

The fused path has the same knobs: `with_compute_pool`, plus two conveniences
— `.with_compute_workers(n)`, which runs the terminal on a pool of exactly
`n` threads whenever `n` differs from the machine default, and
`.with_oversubscribe(factor)`, which uses a `factor × compute_workers` pool
at terminal time. Both resolve through `ComputePool::new`, which **recycles**:
a dropped pool is parked (threads stay alive, idle) and the next call with
the same worker count reuses it, so one-shot pipelines sitting in loops no
longer pay per-run spawn/join costs.

Recycling rules:

* At most 4 recent worker counts stay parked; anything evicted joins its
  threads for real.
* `ComputePool::clear_cached_pools()` drops all parked pools, joining their
  threads — call it when the process must give the threads back (strict
  thread-count budgeting, teardown, tests). It returns the number of pools
  dropped.
* `new_pinned` pools are never cached: pinned workers hold scarce CPU
  placement and always join when the last handle drops. The global pool
  bypasses the cache too (process-lifetime already).
* In steady-state loops an explicit pre-created pool is still the best form:
  it keeps the pool alive under your control and documents intent; the cache
  is a safety net for one-shot call sites.

Factor guidance: CPU + fast IO → 1 (no benefit), CPU + slow disk IO → 2–3,
network/lock contention → 3–4, mostly IO → 4–8. Never oversubscribe pure-CPU
work — measured 10–30 % regression.

## Core pinning for tight batch loops (opt-in)

`ComputePool::new_pinned(n)` pins worker `i` to the i-th CPU the process is
allowed to run on (round-robin past the end when `n` exceeds the CPU count). A worker that parks between back-to-back batches then
always wakes on its own — idle, cache-warm — core instead of wherever CFS
places it (measured 7.6 cold-core migrations per iteration unpinned).

```rust
use youpipe::{ComputePool, prelude::*};

// Hot loop of large saturated batches: −4…−7 % vs the unpinned pool.
let num_cpus = std::thread::available_parallelism().unwrap().get();
let pool = ComputePool::new_pinned(num_cpus);
loop {
    let r: Vec<_> = pipe_ref(&batch).map(transform).with_compute_pool(pool.clone()).collect();
}
```

The regime matters — pinning trades away the scheduler's ability to steer a
woken thread to an idle CPU:

| Workload shape | Measured effect of pinning |
| --- | --- |
| back-to-back saturated batches (≥ ~1 ms of even work) | **−4…−7 %** |
| small/medium batches (driver participates, most workers parked) | +5…+22 % |
| streaming pipelines (stage workers park on channels) | **+17…+48 % — do not pin** |
| oversubscribed pools (> #CPUs threads) | meaningless (16+ threads per CPU) |

Use exactly one pinned, ≤-CPU-sized pool for fused batch terminals; never
share it with `stream` pipelines or run several pinned pools on overlapping
CPUs. `YOUPIPE_PIN_WORKERS=1` is the same-binary benchmarking knob (it pins
every pool in the process); the supported API is the constructor.

## Keep-warm hint for tight batch loops (opt-in)

`pool.keep_warm()` returns a scoped guard. While it is alive, a worker that
goes idle spins through a short self-tuning window (local queue + injector
polls) instead of parking, so the next batch's wake latency leaves the
critical path:

```rust
use youpipe::{ComputePool, prelude::*};

let pool = ComputePool::global();
let warm = pool.keep_warm();            // #[must_use]: hold it, don't drop
for batch in batches {                  // gaps of at most ~100 µs
    let r: Vec<_> = pipe_ref(&batch).map(transform).with_compute_pool(pool.clone()).collect();
}
drop(warm);                             // workers park per the default ladder
```

| Batch cadence through the pool | Measured effect of the hint |
| --- | --- |
| µs-scale batches, sub-100 µs gaps (1K-item fused terminals) | **−19 %** |
| ms-scale batch cadence, ≥100K-item batches | a real loss while the window is grown — do not declare |

The window is engine-fixed and adaptive: if batches stop arriving (or gaps
grow), park-latency feedback collapses it to pure parking within a few idle
episodes, so a too-broad scope costs bounded idle burn (~0.1 ms CPU per 10 s
idle with the guard leaked), never a hang or a permanent spin. Nesting is
refcounted (armed until the last guard drops). Orthogonal to the other spin
controls, silently and in both directions: an explicit `YOUPIPE_SPIN_ROUNDS`
keeps the ladder pinned (the declaration stays disarmed), and
`YOUPIPE_POOL_SPIN_BUDGET` already arms the same machinery (the declaration
is a no-op). No user-settable window — the shape, not a time parameter, is
the API (see [dev/scheduler](../dev/scheduler.md) "Caller-declared
keep-warm").

## Blocking IO: the numbers

Blocking work in a sync `.stage()` must oversubscribe, or waits serialize.
Blocking-IO scenario (500 items of ~1 ms sleeps, skewed tail, 32-core,
median of 5 interleaved rounds):

| Configuration | Wall time |
| --- | --- |
| youpipe, 512-thread pool | 8.65 ms |
| tokio `spawn_blocking` (512 threads) | 8.88 ms |
| youpipe, default 32 threads | 34.1 ms |

At 2000 items: 12.6 ms (512 threads) vs 122 ms (default). Correctly sized,
youpipe matches `spawn_blocking`; the failure mode is a pool-sizing problem,
not a framework one. Alternatively use `.stage_async()` when the wait can
`.await` ([tuning](tuning.md)).

## TokioPool: the async runtime is recycled

Without `with_async_pool`, each `.run()` takes the runtime from a
process-wide recycling cache keyed by `async_workers`: the first run of a
size builds the runtime, every later run clones the handle, and a finished
run parks its runtime instead of tearing down its threads. A 32-worker build
costs ~810 µs — most of a small async batch's wall clock — so this is what
makes the async 1K/10K rows measure the engine (100K rows were already
amortized).

Recycling rules:

* At most 2 recent worker counts stay parked; anything evicted drops its
  runtime for real.
* A parked runtime's worker threads stay alive (idle, parked — no CPU) until
  eviction, `TokioPool::clear_cached_pools()` (joins them, returns the count;
  call it for strict thread-count budgeting, teardown or tests), or process
  exit — where the OS tears them down with the process, exactly like today's
  abandoned tasks on `exit()`. No static destructor runs and tokio needs no
  shutdown hook for a parked runtime.
* `YOUPIPE_ASYNC_POOL_CACHE=0` disables the reuse (per-`run()` build).
* Concurrent anonymous runs of one size share the parked runtime — the same
  semantics as two callers attaching one pool via `with_async_pool`: the
  thread budget is shared, not multiplied.

An explicit pool is still the best form when the runtime's lifetime must be
under your control (e.g. you spawn your own tasks onto it):

```rust
use youpipe::prelude::*;

// build_default() sizes workers from available_parallelism(); TokioPool is
// cheap to clone (Arc'd runtime, duplicated Handle).
let pool = TokioPool::build_default().unwrap();
let r1 = batch_a.stream().with_async_pool(pool.clone())
    .stage_async(|x| async move { io(x).await })
    .run();
let r2 = batch_b.stream().with_async_pool(pool)
    .stage_async(|x| async move { io(x).await })
    .run();
```

`TokioPool::build(n)` pins the worker count and always builds (it bypasses
the cache); `TokioPool::new(handle)` wraps an externally-managed runtime (you
keep the `Runtime` alive). If runtime construction can fail and `.run()`'s
panic is unacceptable, use `.try_run()`; a failed build is never parked.

## Separate pools: CPU isolation from IO

Sync stages of a run share one `ComputePool`; async stages always run on the
async runtime, so CPU and IO are already on different executors. Add a
*further* split when a blocking-IO stage would otherwise monopolize the
global pool: give it a dedicated oversized `ComputePool` (as above) while
pure-CPU pipelines keep using the global pool — the blocking waits can no
longer starve unrelated CPU work.
