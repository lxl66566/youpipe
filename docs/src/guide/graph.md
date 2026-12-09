# DAG pipelines

`graph()` builds runtime DAGs: fan-out broadcast, fan-in joins, multiple
sources and sinks, sync CPU nodes and async IO nodes mixed in one topology —
everything the linear [`stream()`](stream.md) chain cannot express.

## When to use which engine

- [`pipe()`](pipe.md) — linear CPU chains, fused at compile time. Fastest
  per item; no channels, no fan-out.
- [`stream()`](stream.md) — linear chains that need async IO, cancellation,
  fences or expansion. Stage topology is fixed by the call chain.
- `graph()` — **non-linear** topologies: the same data item feeding several
  consumers (broadcast), several producers feeding one node (join), more than
  one source or sink. Costs a runtime topology build + validation pass where
  `stream()` pays only the channel setup.

If the workload is expressible as a chain, keep it a chain. Reach for
`graph()` when the dataflow itself branches or merges.

## Quick start

```rust
use youpipe::{NodeHandle, graph};

let mut g = graph();
let src: NodeHandle<(), u32> = g.source("load", 0..10_000);        // iterator source
let cpu = g.node("hash", |x: u32| x.wrapping_mul(3));              // sync node
let exp = g.node_expand("split", |x: u32, out: &mut Vec<u32>| {
    out.push(x);
    out.push(x + 1);                                                 // 1-to-N node
});
let snk = g.sink("out", |x: u32| { /* side effect */ });             // sink, 1 worker
g.edge(src, cpu);
g.edge(cpu, exp).edge(exp, snk);
g.run();   // or g.try_run() -> io::Result<()>, g.run_checked() -> RunOutcome<()>
```

Nodes are values: `g.edge(from, to)` connects two `NodeHandle`s (they are
`Copy`) and type-checks at compile time — `from`'s output type must equal
`to`'s input type. A full diamond:

```rust
use youpipe::graph;

let mut g = graph();
let src = g.source_broadcast("load", 0..1_000u64); // clone to both branches
let a = g.node("double", |x: u64| x * 2);
let b = g.node("plus", |x: u64| x + 1_000);
let join = g.node("join", |x: u64| x); // fan-in
let snk = g.sink("out", |x: u64| { /* ... */ });
g.edge(src, a);
g.edge(src, b);            // fan-out: broadcast to both branches
g.edge(a, join);
g.edge(b, join);           // fan-in: fair round-robin over inbound edges
g.edge(join, snk);
g.run();
```

With the `tokio-runtime` feature, `g.node_async(..)` runs a node's future on
the async runtime (built lazily per `run()`, or shared via
`with_async_pool`), and `g.source_async("pull", || async move { .. })` is a
pull-based source: every call returns a future yielding `Some(item)` until
the stream ends with `None` (EOF). See [`examples/graph_diamond.rs`] for a
diamond mixing sync and async branches.

[`examples/graph_diamond.rs`]:
https://github.com/lxl66566/youpipe/blob/main/crates/youpipe/examples/graph_diamond.rs

## Collecting output

`g.sink_collect("out")` registers a sink that accumulates every item
reaching it; `g.run_collect(handle)` runs the graph and returns the `Vec` —
the engine's data outlet, no shared counters in user closures:

```rust
use youpipe::graph;

let mut g = graph();
let src = g.source("load", 0..1_000u64);
let double = g.node("double", |x: u64| x * 2);
let out = g.sink_collect("out");
g.edge(src, double).edge(double, out);
let items: Vec<u64> = g.run_collect(out);
assert_eq!(items.len(), 1_000);
```

Only a collect-sink handle fits `run_collect` (the handle's output type is
the `Collect` marker — side-effect `sink` handles are `NodeHandle<T, ()>`
and fail to compile there). A graph with several collecting endpoints passes
a tuple of handles (up to four) and receives one `Vec` per sink, tupled in
handle order:

```rust
# use youpipe::graph;
# let mut g = graph();
# let src = g.source_broadcast("load", 0..1_000u64);
# let a = g.node("a", |x: u64| x * 2);
# let b = g.node("b", |x: u64| x + 1);
# let out_a = g.sink_collect("out-a");
# let out_b = g.sink_collect("out-b");
# g.edge(src, a).edge(src, b);
# g.edge(a, out_a).edge(b, out_b);
let (evens, odds) = g.run_collect((out_a, out_b));
```

`try_run_collect` returns the async-runtime construction error instead of
panicking; `run_collect_checked` / `try_run_collect_checked` report
`Completed` vs `Cancelled` with the partial output and a real `emitted`
count (the combined total across the claimed sinks). Item order follows
delivery order (multi-worker upstreams interleave) — sort when order
matters. A graph containing a collect sink must run through a
`run_collect` variant claiming **every** collect handle: plain `run()`
panics instead of silently dropping the collected items, and so does a
`run_collect` that leaves a handle out.

Handles are single-builder: ids index the minting builder's tables, so a
handle passed to another builder's `edge` or terminal panics with a
builder-mismatch message instead of wiring the wrong node.

## Semantics

**Fan-out is opt-in broadcast.** By default every producer — `source`,
`source_async`, `node`, `node_expand`, `node_async` — delivers each item by
**move** to its single outgoing edge: no `Clone` bound on the item type, and
a second outgoing edge is a validation error at `run()`. The `_broadcast`
registrations (`source_broadcast`, `source_async_broadcast`,
`node_broadcast`, `node_expand_broadcast`, `node_async_broadcast`) clone
each item to every open outgoing edge instead: those require `T: Clone` and
accept any out-degree. For large broadcast payloads wrap them in `Arc<T>`
(one refcount bump per edge instead of a deep copy) or share `Arc<[T]>`/
bytes.

**Fan-in requires one element type.** A node with several inbound edges is
consumed fairly (round-robin) over those edges; all inbound edges must carry
the same item type. Flows with different payload types are joined by mapping
each branch into a common type first (e.g. an `enum`).

**No reordering.** There is no `ordered()` / fence / seq machinery: items
leave a node in completion order, and a join emits whatever its inbound edges
deliver next. Deterministic aggregation is the caller's job (counters,
`reduce`-style sinks, sort at the end).

**EOF.** A `source` ends when its iterator is exhausted; a `source_async`
ends the first time its future yields `None`. Nodes drain their inbound
edges and propagate closure downstream; `run()` returns once every sink has
seen every upstream close.

**Cancellation.** `with_cancel(token)` checks the
[`CancellationToken`](https://docs.rs/youpipe/latest/youpipe/struct.CancellationToken.html)
on every node between claim batches — the batched data plane checks once per
claim batch, so up to one batch per worker can still be accepted after
`token.cancel()`; per-item paths check per item. An accepted batch is mapped
and delivered in full: delivery never consults the token and parks on full
rings instead of dropping, so what a sink receives never depends on ring
pressure. `run()` returns promptly with the partial output
(your sinks keep whatever they already consumed). `run_checked()` reports the
difference instead: `RunOutcome::Completed(())` versus
`RunOutcome::Cancelled` — side-effect sinks keep no count, so its `emitted`
is always 0; a collect sink observed through `run_collect_checked` reports
the partial output with `emitted` counting every collected item (equal to
`partial.len()` for a single sink, the sum across a handle tuple).

**Panics.** The first node panic is re-raised in the `run()` caller's thread
with the original payload. `try_run()` returns `io::Error` only for runtime
construction failures — node panics still unwind.

**Validation.** `run()` checks the topology before starting and panics,
naming the offending node: cycles, a non-source node with no inbound edge, a
non-sink node with no outbound edge (its worker would exit after one batch
and truncate the upstream run), a move-only producer with more than one
outbound edge (use a `_broadcast` registration to fan out), a source with an
inbound edge, a sink with an outbound edge, duplicate node names, duplicate
edges. Type mismatches are already compile errors at `g.edge(..)`.

**Deadlock safety.** Node workers run on the compute pool by default, but a
pool too narrow to host every blocked worker automatically falls back to
dedicated OS threads — a 10-node graph on `with_compute_workers(2)`
completes. Nesting is safe too: running a `graph()` from inside a pool
worker (e.g. inside a `pipe().for_each` closure) does not deadlock the outer
pool.

## Tuning

Graph-level knobs (same semantics as the stream engine):

| Method | Effect |
| --- | --- |
| `with_compute_pool(pool)` | sync nodes run on this pool instead of the default |
| `with_compute_workers(n)` | pin the compute-worker budget divided across sync nodes |
| `with_buffer_size(n)` | capacity of every edge channel (backpressure); an edge into an async node keeps a share of that node's `8 × io_concurrency` budget |
| `with_cancel(token)` | attach a cancellation token |
| `with_async_pool(pool)` | reuse an `AsyncRuntime` pool across runs |
| `with_runtime(..)` | switch the `AsyncRuntime` backend type |

Every node method has a `_with` twin carrying the per-node options
(`node_with` / `node_expand_with` / `node_async_with` and their
`_broadcast` counterparts, the same split as the stream engine's `stage` /
`stage_with`) — most importantly the node's worker count. The default is
**automatic**: the pool budget is split across the graph's nodes (at least
one worker each). Pin a node's `workers` when you know better — e.g. 1 for
a cheap ordering-sensitive stage, several for the hot node of the graph;
async nodes' concurrency follows the stream engine's `io_concurrency`
budget.

For heavy items remember the broadcast clone: prefer `Arc` payloads on
fan-out (or `pipe`-style ownership when no fan-out is involved). Pool and
concurrency sizing guidance lives in [pools](../advanced/pools.md) and
[tuning](../advanced/tuning.md).
