# Streaming pipelines

`stream` chains stages as separate units connected by bounded channels — for async IO, cancellation, fences, and 1-to-N expansion.

## Sync and async stages

```rust
use youpipe::prelude::*;

// Sync closures run on the compute pool; async futures run as M:N tasks on
// a tokio runtime (built lazily on the first `.run()`).
let r: Vec<u64> = (0..1000).stream()
    .stage(|x: u64| x + 1)                          // CPU stage
    .stage_async(|x: u64| async move { io(x).await }) // IO stage
    .run();
```

| Method | Runs on | Use for |
| --- | --- | --- |
| `.stage(f)` | work-stealing compute pool | sync CPU work |
| `.stage_async(f)` | tokio runtime, up to `io_concurrency` items in flight | IO whose waits `.await` (yield the thread) |

A stage's worker grant follows its per-item cost, not the input size, once the
input is large enough for the size-aware division to be inert (16K items and
up): a granted worker's claim cadence costs ~7 ns per item, so a cheap stage
on a channel-building chain is up to 8x faster pinned to two workers
(`.stage_with(SyncStageOptions::new().workers(2), f)`) while a stage doing
microseconds of work per item wants the crowd. Measured table and escape
hatch: [tuning](../advanced/tuning.md#worker-budget-across-stages-streaming).

Do not put thread-blocking work (`std::thread::sleep`, blocking file IO)
inside `.stage_async` — it stalls a runtime worker. Use `.stage()` with an
oversized pool instead ([pools](../advanced/pools.md)).

## Terminals and ordering

`.run()` (alias `.collect()`, matching [`pipe()`](pipe.md) chains) returns a
`Vec` in **completion order**; `.ordered()` restores input
order via a reorder pass. `.ordered()` is a typestate: call it anywhere on a
chain without `.expand()` (calling it after `.expand()` is a compile error —
see [Expansion and cancellation](#expansion-and-cancellation)). The reorder
window pre-sizes to the pipeline's
in-flight occupancy and grows on demand up to `next_pow2(n)` — correct for
any per-item latency skew, with memory proportional to the observed reorder
span (see [internals](../dev/streaming.md#ordered-output-statereorderrs)).
`with_reorder_window(nz)` pins a ceiling instead, trading counted drops
under pathological stragglers for a hard memory bound.
`.try_run()` returns `std::io::Result<Vec<O>>`
instead of panicking when the async runtime cannot be built. `.for_each(f)`
drains item-by-item on the calling thread with no output `Vec` — plain `&mut`
capture works, no atomics needed:

```rust
use youpipe::stream;

let mut total = 0u64;
stream(0..10_000).stage(|x: u64| x * 2).for_each(|x| total += x);
```

The aggregation terminals — `.reduce(op)` / `.fold(init, f, combine)` /
`.sum()` / `.count()` / `.min()` / `.max()` — combine outputs without an
output `Vec`, always in input order regardless of completion order (the
same contract as the [fused counterparts](pipe.md#aggregation-terminals-reduce--fold--sum--)).

**Fused pass-through.** When the chain is only `.stage()`s (no `expand` /
`fence` / `stage_async`, no `with_cancel`, no `with_compute_workers` or
per-stage `workers`/`buffer` pin), `.run()` detects it at the type level and
executes the composed chain on the fused core — the same engine `pipe()`
uses, with no channels or feeder at all. Consequences: no backpressure (peak
memory is input + output, not bounded by `buffer_size`), unordered output
becomes input order, and stage panics propagate to the caller instead of
aborting the process. `.ordered()` output is identical either way. Add any
streaming-only feature (a pin, `with_cancel`, a fence…) to opt back into the
channel topology.

## Borrowing input data

There is no borrowed streaming entry (`stream_ref`): `stream(..)` takes ownership of its items, and every item and stage closure is `Send + 'static` because stages are detached pool jobs (or dedicated OS threads) and `.stage_async` work runs as spawned runtime tasks.

For a chain of only plain `.stage()`s, use [`pipe_ref`](scope.md): such a chain executes on the fused core's pass-through, so `pipe_ref` already is its loan caliber. Chains with fences, expansion, cancellation or async stages take owned items (a `Vec` source is moved in without copying, any other iterator is collected once). The design study of a borrowed streaming entry — why it is a scoped streaming runtime rather than a wrapper, and what `.stage_async` forbids structurally — is in the [developer guide](../dev/design.md).

## Fences

By default, stages overlap: stage 2 starts consuming as soon as stage 1
produces. `.fence(mode)` controls exactly one adjacent stage boundary:

```rust
use std::num::NonZeroUsize;
use youpipe::prelude::*;

// Stage 2 receives items in batches of 64 while stage 1 keeps producing —
// use FenceMode::Barrier instead for a hard cut (drain stage 1 fully first).
let r: Vec<i32> = (0..1000).stream()
    .stage(|x: i32| x + 1)
    .fence(FenceMode::Chunked(NonZeroUsize::new(64).unwrap()))
    .stage(|x: i32| x * 2)
    .run();
```

`FenceMode::Barrier` maximizes isolation at the cost of overlap and peak
memory; `FenceMode::Chunked(k)` is the right default for mixed CPU/IO loads.
`fence_with(FenceOptions, mode)` pins the fence's output-channel capacity
via `FenceOptions::buffer` — a tight buffer pushes backpressure onto the
upstream stage sooner.

## Expansion and cancellation

`.expand(f)` is a 1-to-N stage (`Fn(O) -> Vec<N>`, like `flat_map`). Its
outputs travel as individual channel messages sharing the parent's sequence
tag, so `.ordered()` *after* `.expand()` is a compile error — no
re-sequencing can order one seq fanned out to N messages.

```rust
use youpipe::prelude::*;

let lines: Vec<String> = vec!["a b".into(), "c".into()];
// Each input yields zero or more outputs; expanded items inherit the
// parent's sequence tag.
let words: Vec<String> = lines.stream()
    .expand(|line: String| line.split_whitespace().map(String::from).collect())
    .run();
assert_eq!(words.len(), 3);
```

For **ordered** expansion call `.ordered()` *before* `.expand()` — the
whole expansion group of one input then travels as a single
`(seq, Vec<N>)` message (an empty expansion is an empty message, so empty
groups are correct; stages after it map groups elementwise; nested expands
flatten into one group). It costs one `Vec` per input item — the grouped
channels carry the allocation by design:

```rust
use youpipe::prelude::*;

let lines: Vec<String> = vec!["a b".into(), String::new(), "c".into()];
// Input order with an empty group in the middle: ["a", "b", "c"].
let words: Vec<String> = lines.stream()
    .ordered()
    .expand(|line: String| line.split_whitespace().map(String::from).collect())
    .run();
assert_eq!(words, ["a", "b", "c"]);
```

`.expand(f)` allocates one `Vec` per input item. For expand-heavy loads the
push-style `.expand_emit(|item, out| …)` appends outputs to a per-worker
scratch buffer that is cleared and reused across items — zero steady-state
allocation, same output semantics:

```rust
use youpipe::prelude::*;

let lines: Vec<String> = vec!["a b".into(), "c".into()];
let words: Vec<String> = lines.stream()
    .expand_emit(|line: String, out: &mut Vec<String>| {
        out.extend(line.split_whitespace().map(String::from));
    })
    .run();
assert_eq!(words.len(), 3);
```

`.with_cancel(token)` checks a [`CancellationToken`] in the feeder, every
stage worker, and every bridge, once per iteration. The item a worker is
currently processing completes; no new items are accepted after
`token.cancel()`. The default terminal then returns a **silently truncated**
output — the items that had crossed the channels, indistinguishable from a
run over a shorter input. `.run_checked()` (fallible twin: `.try_run_checked()`)
makes the truncation observable instead: it reports
`RunOutcome::Completed(Vec)` versus `RunOutcome::Cancelled { partial, emitted }`,
with `emitted` counting exactly the items that crossed before the stop (the
collector checks the token once after draining — no hot-path cost). With no
token attached the outcome is always `Completed`:

```rust
use youpipe::prelude::*;

let token = CancellationToken::new();
let outcome = (0..10_000).stream()
    .with_cancel(token.clone())
    .stage(|x: u32| expensive(x))
    .run_checked();
match outcome {
    RunOutcome::Completed(all) => { let _ = all; }       // all 10_000 items
    RunOutcome::Cancelled { partial, emitted } => {      // emitted < 10_000
        let _ = (partial, emitted);
    }
}
// From another thread: token.cancel() aborts the run early.
```

[`CancellationToken`]: https://docs.rs/youpipe/latest/youpipe/struct.CancellationToken.html
