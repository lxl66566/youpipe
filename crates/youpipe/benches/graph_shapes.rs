//! Graph-engine shape benches: DAG assembly cost vs the streaming engine,
//! plus the DAG-only shapes (diamond, two-source fan-in) against a
//! workload-equivalent serial stream chain.
//!
//! * `chain_*` — the strict A/B: a source → cpu → cpu → sink linear chain driven through `graph()`
//!   vs the identical closure chain through `stream()` (a never-fired cancel token forces the
//!   streaming topology, i.e. the same channel-hop data plane the graph engine rides on). The only
//!   delta is the assembly layer (runtime plan/validation, edge connectors, budget split), so this
//!   isolates the graph engine's per-run and per-item overhead against its closest sibling.
//! * `diamond_cpu_*` — `src → hash(cpu) → (fast cpu, slow cpu) → merge(bump) → sink` on the graph
//!   engine vs the workload-equivalent serial `stream` chain (3 cpu stages + 1 bump): same closure
//!   work per source item, but the graph fans the two cpu branches out to separate node populations
//!   and fair-merges them back (sink sees 2n items). This is a shape comparison, not an engine A/B
//!   — it reports what the DAG parallelism actually buys.
//! * `diamond_cheap_graph` / `fanin_cheap_graph` — graph-only infrastructure anchors: an
//!   all-pass-through diamond isolates the broadcast-clone + fair fan-in poll cost; two sources
//!   into one node (2n items total) isolates the fan-in poll alone. Compare against
//!   `chain_cheap_graph` for the added per-item cost of each shape.
//! * `fanin_async_*_graph` — graph-only async twin of `fanin_cheap_graph`: two `source_async`
//!   feeders into one `node_async` (default task fan-out), so the consumer population parks in
//!   `AsyncFanIn::anchor`'s any-of-N combinator on every empty-input gap — the regime the
//!   per-episode anchor allocation (todo #32) is visible in. `cpu` vs `cheap` pairs the
//!   channel/park-dominated read with the amortized one. `fanin_async8_*_graph` is the same shape
//!   with eight inputs: the intake walk over the node's input rings scales with the fan-in depth,
//!   so the deep id is the caliber for levers whose cost is per open input (the `round()` /
//!   waker-armed scan overlap, todograph `graph-fanin-poll-double-walk`).
//! * `fanout_async_*_graph` — graph-only async broadcast delivery: one `source_async` feeder into a
//!   `node_async_broadcast` feeding two sinks, so every item pays `AsyncBroadcast::deliver`'s k-1
//!   clones + k awaited `send_cached`s (k=2: one clone, two per-edge sends) with no fan-in poll in
//!   the shape — the async outlet path no other id reaches (the `fanin_async` ids are unicast).
//!   Items stay `u64` per family convention; the waker-slot send machinery, not the trivial clone,
//!   carries the cost. `cpu` vs `cheap` as above.
//! * `chain_async_{cpu,cheap}_graph` — the graph mirror of `sync_fuse`'s `async_pair_cpu_split`
//!   shape (two sync map nodes into an async node): the mixed-hop target of the backlog-scaled
//!   claim window (todo #43). Node `b`'s worker population shares one claim source against the
//!   mixed ring the async node drains slowly — the ring-head CAS rhythm `ClaimWindow` amortizes —
//!   while node `a` feeds a pure-sync ring and keeps the fixed share (the scope gate's both arms in
//!   one shape). `cpu` vs `cheap` pairs the amortized read with the channel-dominated one.
//! * `assembly_{empty,one}_graph` — assembly-only pair, no size axis: the `chain_cpu` topology
//!   driven with zero and with one source item. The body is the whole per-run assembly — plan walk,
//!   three edge rings, the spawn dispatch of all 32 pool jobs, the drain gate — so a per-run
//!   lever's mass reads directly instead of as a share of a 130+ µs @1K row. The empty source still
//!   spawns every worker (the feeder job and both node batches are dispatched before any of them
//!   runs; nothing short-circuits on an empty iterator), so the 32 jobs are part of the measured
//!   cost. `assembly_one` minus `assembly_empty` is one item's transit.
//!
//! The strict `chain_*` A/B is one interleaved `ab_pair` in the SAME binary
//! (graph = candidate, stream = baseline), so recompile layout noise cannot
//! leak into the verdict; the remaining graph-only anchors are solo rows:
//!
//! ```sh
//! cargo bench -p youpipe --bench graph_shapes -- chain_
//! ```

mod common;

use std::{
    hint::black_box as bb,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use tourbillon::RegistryBuilder;
use youpipe::{CancellationToken, graph, stream};

/// Per-item CPU cost of each cpu node, aligned with `mixed_load`'s
/// `youpipe_stream_cpu` anchor (50 mul-add rounds ≈ tens of ns).
const CPU_ITERS: u32 = 50;

/// Input count of the deep fan-in async ids: the per-open-input scan cost of
/// `AsyncFanIn::poll_claim` is what those ids exist to resolve.
const FANIN_DEEP_SOURCES: usize = 8;

fn cpu_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..CPU_ITERS {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

fn bump(x: u64) -> u64 {
    bb(x.wrapping_add(1))
}

/// Sink accumulator: fresh per run, summed after EOF (keeps the graph
/// output side-effect observable without returning anything from `run`).
fn run_chain_graph(v: Vec<u64>, cheap: bool) -> u64 {
    let total = Arc::new(AtomicU64::new(0));
    let acc = Arc::clone(&total);
    let mut g = graph();
    let src = g.source("src", v);
    let stage = move |x: u64| {
        if cheap {
            bump(x)
        } else {
            bb(cpu_work(x))
        }
    };
    let a = g.node("a", stage);
    let b = g.node("b", stage);
    let out = g.sink("out", move |x: u64| {
        acc.fetch_add(x, Ordering::Relaxed);
    });
    g.edge(src, a).edge(a, b).edge(b, out);
    g.run();
    total.load(Ordering::Relaxed)
}

fn run_chain_stream(v: Vec<u64>, cancel: &CancellationToken, cheap: bool) -> Vec<u64> {
    let stage = move |x: u64| {
        if cheap {
            bump(x)
        } else {
            bb(cpu_work(x))
        }
    };
    stream(v)
        .with_cancel(cancel.clone())
        .stage(stage)
        .stage(stage)
        .run()
}

/// `src → hash(cpu) → (fast cpu, slow cpu) → merge(bump) → sink`; the sink
/// sees 2n items. Per source item: 3× cpu + 1 bump + one clone per branch.
fn run_diamond_graph(v: Vec<u64>, cheap: bool) -> u64 {
    let total = Arc::new(AtomicU64::new(0));
    let acc = Arc::clone(&total);
    let stage = move |x: u64| {
        if cheap {
            bump(x)
        } else {
            bb(cpu_work(x))
        }
    };
    let mut g = graph();
    let src = g.source("src", v);
    let hash = g.node_broadcast("hash", stage);
    let fast = g.node("fast", stage);
    let slow = g.node("slow", stage);
    let merge = g.node("merge", bump);
    let out = g.sink("out", move |x: u64| {
        acc.fetch_add(x, Ordering::Relaxed);
    });
    g.edge(src, hash)
        .edge(hash, fast)
        .edge(hash, slow)
        .edge(fast, merge)
        .edge(slow, merge)
        .edge(merge, out);
    g.run();
    total.load(Ordering::Relaxed)
}

/// Serial workload equivalent of the diamond: 3× cpu + 1 bump per item.
fn run_diamond_stream(v: Vec<u64>, cancel: &CancellationToken, cheap: bool) -> Vec<u64> {
    let stage = move |x: u64| {
        if cheap {
            bump(x)
        } else {
            bb(cpu_work(x))
        }
    };
    stream(v)
        .with_cancel(cancel.clone())
        .stage(stage)
        .stage(stage)
        .stage(stage)
        .stage(bump)
        .run()
}

/// Two sources (n items each) fanned into one pass-through node: isolates
/// the fair fan-in poll with zero fan-out clone and zero closure work.
fn run_fanin_graph(v1: Vec<u64>, v2: Vec<u64>) -> u64 {
    let total = Arc::new(AtomicU64::new(0));
    let acc = Arc::clone(&total);
    let mut g = graph();
    let s1 = g.source("s1", v1);
    let s2 = g.source("s2", v2);
    let m = g.node("m", bump);
    let out = g.sink("out", move |x: u64| {
        acc.fetch_add(x, Ordering::Relaxed);
    });
    g.edge(s1, m).edge(s2, m).edge(m, out);
    g.run();
    total.load(Ordering::Relaxed)
}

/// One async source's item pull: the k-th call resolves the k-th item
/// (`None` past the end). `Fn` (not `FnMut`) + repeated calls force the
/// cursor through an `AtomicU64`; `ready` is the instant-return future
/// (the same shape `sharded_term_async` uses), so producer pacing comes
/// only from the ring's backpressure.
#[cfg(feature = "tokio-runtime")]
fn counter_source(
    v: Vec<u64>,
) -> impl Fn() -> std::future::Ready<Option<u64>> + Send + Sync + 'static {
    let items = Arc::new(v);
    let next = Arc::new(AtomicU64::new(0));
    move || {
        let k = usize::try_from(next.fetch_add(1, Ordering::Relaxed)).ok();
        std::future::ready(k.and_then(|k| items.get(k).copied()))
    }
}

/// One async source per element of `sources` (n items each), all fanned into
/// one async node: the async twin of [`run_fanin_graph`]'s fair fan-in. The
/// node's driver tasks (`min(io_concurrency, runtime workers)` by default —
/// `io_concurrency` per-slot tasks only under `YOUPIPE_ASYNC_MUX=0`) contend
/// for `sources.len()` rings, so woken drivers mostly find every input empty
/// and re-park in `AsyncFanIn::poll_claim`'s any-of-N poll — the park-heavy
/// regime the waker registration cost (todo #32) lives in, and the one whose
/// per-input scan cost grows with the input count. Each `g.run()` also lazily
/// builds the async runtime backend, a fixed cost the @1K rows carry on top of
/// the per-item path.
#[cfg(feature = "tokio-runtime")]
fn run_fanin_async_graph(sources: Vec<Vec<u64>>, cheap: bool) -> u64 {
    let total = Arc::new(AtomicU64::new(0));
    let acc = Arc::clone(&total);
    let mut g = graph();
    let m = g.node_async("m", move |x: u64| async move {
        if cheap {
            bump(x)
        } else {
            bb(cpu_work(x))
        }
    });
    for (k, v) in sources.into_iter().enumerate() {
        let s = g.source_async(format!("s{k}"), counter_source(v));
        g.edge(s, m);
    }
    let out = g.sink("out", move |x: u64| {
        acc.fetch_add(x, Ordering::Relaxed);
    });
    g.edge(m, out);
    g.run();
    total.load(Ordering::Relaxed)
}

/// `source → node(cpu) → node(cpu) → node_async(bump) → sink`: the graph
/// mirror of `sync_fuse`'s `async_pair_cpu_split` (two sync map stages into
/// an async stage). Node `b` feeds the mixed ring (`ClaimScope::AsyncFed`):
/// its workers claim from the source-`a` ring under a downstream the async
/// runtime drains slowly, so a ready backlog forms and the fixed share
/// costs one ring-head CAS per ~2 items at 30 workers — the face the
/// backlog-scaled claim window (todo #43) targets. Node `a` keeps the
/// fixed share (pure-sync output). Like the other async ids, each `g.run()`
/// lazily builds the async runtime backend, a fixed cost the @1K rows
/// carry.
#[cfg(feature = "tokio-runtime")]
fn run_chain_async_graph(v: Vec<u64>, cheap: bool) -> u64 {
    let total = Arc::new(AtomicU64::new(0));
    let acc = Arc::clone(&total);
    let stage = move |x: u64| {
        if cheap {
            bump(x)
        } else {
            bb(cpu_work(x))
        }
    };
    let mut g = graph();
    let src = g.source("src", v);
    let a = g.node("a", stage);
    let b = g.node("b", stage);
    let aout = g.node_async("aout", |x: u64| async move { x.wrapping_add(1) });
    let out = g.sink("out", move |x: u64| {
        acc.fetch_add(x, Ordering::Relaxed);
    });
    g.edge(src, a).edge(a, b).edge(b, aout).edge(aout, out);
    g.run();
    total.load(Ordering::Relaxed)
}

/// One async source into an async broadcast node feeding two sinks (2n
/// deliveries, n per sink): the fan-out twin of [`run_fanin_async_graph`],
/// isolating `AsyncBroadcast::deliver`'s unbatched per-item outlet cost —
/// k-1 clones + k awaited `send_cached`s, k=2 here — with no fan-in poll
/// in the shape. Items stay `u64` per family convention so the ids compare
/// against the diamond/fanin anchors; the per-edge send machinery, not the
/// trivial clone, carries the cost. Like the fan-in twin, each `g.run()`
/// lazily builds the async runtime backend, a fixed cost the @1K rows
/// carry on top of the per-item path.
#[cfg(feature = "tokio-runtime")]
fn run_fanout_async_graph(v: Vec<u64>, cheap: bool) -> u64 {
    let total = Arc::new(AtomicU64::new(0));
    let mut g = graph();
    let s = g.source_async("s", counter_source(v));
    let b = g.node_async_broadcast("b", move |x: u64| async move {
        if cheap {
            bump(x)
        } else {
            bb(cpu_work(x))
        }
    });
    g.edge(s, b);
    for name in ["out0", "out1"] {
        let acc = Arc::clone(&total);
        let out = g.sink(name, move |x: u64| {
            acc.fetch_add(x, Ordering::Relaxed);
        });
        g.edge(b, out);
    }
    g.run();
    total.load(Ordering::Relaxed)
}

#[cfg(feature = "tokio-runtime")]
fn fanin_async_setup(n: u64, sources: usize) -> impl FnOnce() -> Vec<Vec<u64>> + 'static {
    move || (0..sources).map(|_| (0..n).collect::<Vec<u64>>()).collect()
}

fn main() {
    common::init();
    // Never cancelled: `with_cancel` only forces the streaming topology on
    // the stream side, it must not change the work done.
    let cancel = CancellationToken::new();
    let mut builder = RegistryBuilder::new();
    for size in [1_000usize, 100_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();

        for (tag, cheap) in [("cpu", false), ("cheap", true)] {
            let stream_cancel = cancel.clone();
            // `graph` = graph assembly, `stream` = the identical closure chain
            // through `stream()`: the only delta is the assembly layer.
            builder = builder.ab_pair(common::elements(
                tourbillon::ab_pair_mut(
                    &common::id(&format!("graph_shapes/chain_{tag}"), size),
                    data,
                    move |v: Vec<u64>| {
                        bb(run_chain_graph(v, cheap));
                    },
                    move |v: Vec<u64>| {
                        bb(run_chain_stream(v, &stream_cancel, cheap));
                    },
                )
                .with_arm_names("graph", "stream"),
                n,
            ));
        }

        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("graph_shapes/diamond_cpu_graph", size),
                    data,
                    |v: Vec<u64>| {
                        bb(run_diamond_graph(v, false));
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("graph_shapes/diamond_cheap_graph", size),
                    data,
                    |v: Vec<u64>| {
                        bb(run_diamond_graph(v, true));
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("graph_shapes/fanin_cheap_graph", size),
                    move || ((0..n).collect::<Vec<u64>>(), (0..n).collect::<Vec<u64>>()),
                    |(v1, v2): (Vec<u64>, Vec<u64>)| {
                        bb(run_fanin_graph(v1, v2));
                    },
                ),
                n,
            ));

        #[cfg(feature = "tokio-runtime")]
        for (tag, cheap) in [("cpu", false), ("cheap", true)] {
            builder = builder
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(&format!("graph_shapes/chain_async_{tag}_graph"), size),
                        data,
                        move |v: Vec<u64>| {
                            bb(run_chain_async_graph(v, cheap));
                        },
                    ),
                    n,
                ))
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(&format!("graph_shapes/fanin_async_{tag}_graph"), size),
                        fanin_async_setup(n, 2),
                        move |sources: Vec<Vec<u64>>| {
                            bb(run_fanin_async_graph(sources, cheap));
                        },
                    ),
                    n,
                ))
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(&format!("graph_shapes/fanin_async8_{tag}_graph"), size),
                        fanin_async_setup(n, FANIN_DEEP_SOURCES),
                        move |sources: Vec<Vec<u64>>| {
                            bb(run_fanin_async_graph(sources, cheap));
                        },
                    ),
                    n,
                ))
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(&format!("graph_shapes/fanout_async_{tag}_graph"), size),
                        data,
                        move |v: Vec<u64>| {
                            bb(run_fanout_async_graph(v, cheap));
                        },
                    ),
                    n,
                ));
        }

        let stream_cancel = cancel.clone();
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("graph_shapes/diamond_cpu_stream", size),
                data,
                move |v: Vec<u64>| {
                    bb(run_diamond_stream(v, &stream_cancel, false));
                },
            ),
            n,
        ));
    }

    // Assembly-only rows (no size axis): the chain topology with zero and with
    // one source item, so the per-run cost is the measurement itself.
    builder = builder
        .bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("graph_shapes/assembly_empty_graph", 0),
                Vec::<u64>::new,
                |v: Vec<u64>| {
                    bb(run_chain_graph(v, false));
                },
            ),
            0,
        ))
        .bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("graph_shapes/assembly_one_graph", 1),
                || vec![0u64],
                |v: Vec<u64>| {
                    bb(run_chain_graph(v, false));
                },
            ),
            1,
        ));
    tourbillon::main_with(builder);
}
