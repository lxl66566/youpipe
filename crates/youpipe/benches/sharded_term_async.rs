//! Async sharded terminal fan-in A/B (evidence bench for todo #1 residual
//! (c)): the async terminal's driver tasks (`io_concurrency` in-flight items
//! multiplexed over at most one driver per runtime worker) → one output
//! channel → the sole async collector.
//!
//! The async terminal has no per-pipeline config tier, so the shape is
//! selected by `YOUPIPE_SHARDED_TERM_ASYNC=0/1` and the verdict is a
//! runtime-knob A/B over a stored run of the SAME binary:
//!
//! ```sh
//! YOUPIPE_SHARDED_TERM_ASYNC=0 cargo bench -p youpipe --bench sharded_term_async
//! cargo bench -p youpipe --bench sharded_term_async -- \
//!     --track-env YOUPIPE_SHARDED_TERM_ASYNC \
//!     --compare latest --worker-env YOUPIPE_SHARDED_TERM_ASYNC=1
//! ```
//!
//! The candidate worker gets the env override, the cached baseline replays
//! under the parent's environment, so the verdict isolates the channel shape.
//! `--track-env` folds the knob's value into the resume identity: without it a
//! stored result measured under one side would resume silently on the other.
//!
//! Shape selection avoids the known bistable convoy cells (todo #4,
//! streaming.md "Convoy collapse forensics"): two sync prefixes feeding
//! `stage_async` flip between fast and collapsed modes and would drown the
//! terminal signal. The immune references are used instead:
//!
//! * `async1_*` — ONE sync prefix (cheap or cpu) into `stage_async` with an instant-return future:
//!   the terminal is the async stage's output ring with one hot producer per driver task — the
//!   direct todo #1 (c) shape;
//! * `async1_ordered_*` — ordered variant (ReorderBuffer downstream of the shards);
//! * `async0_*` — async-only chain (mixed-mode feeder channel consumed directly):
//!   feeder-throughput-limited reference, expected knob-insensitive (control for leakage into
//!   non-terminal channels).
//!
//! `cheap` (x+1) is the channel-dominated read; `cpu` (50 mul-adds inside
//! the future) shows whether the effect survives realistic stages. Sizes are
//! 1K / 10K / 100K: the 10K size is the transition band where a per-run
//! fixed cost (e.g. the default async runtime build, `YOUPIPE_ASYNC_POOL_CACHE`)
//! is partially amortized.

mod common;

use std::{hint::black_box as bb, sync::LazyLock};

use tourbillon::RegistryBuilder;
use youpipe::{CancellationToken, stream};

fn cpu_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..50 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

fn bump(x: u64) -> u64 {
    bb(x.wrapping_add(1))
}

/// Never cancelled: `with_cancel` only forces the sync prefix off the fused
/// pass-through, it must not change the work done.
static CANCEL: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    for size in [1_000usize, 10_000, 100_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("sharded_term_async/async1_cheap", size),
                    data,
                    move |v: Vec<u64>| {
                        let r = stream(v)
                            .with_cancel(CANCEL.clone())
                            .stage(bump)
                            .stage_async(|x: u64| async move { bb(x.wrapping_add(1)) })
                            .run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("sharded_term_async/async1_cpu", size),
                    data,
                    move |v: Vec<u64>| {
                        let r = stream(v)
                            .with_cancel(CANCEL.clone())
                            .stage(|x: u64| bb(cpu_work(x)))
                            .stage_async(|x: u64| async move { bb(cpu_work(x)) })
                            .run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("sharded_term_async/async1_ordered_cpu", size),
                    data,
                    move |v: Vec<u64>| {
                        let r = stream(v)
                            .with_cancel(CANCEL.clone())
                            .stage(|x: u64| bb(cpu_work(x)))
                            .stage_async(|x: u64| async move { bb(cpu_work(x)) })
                            .ordered()
                            .run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("sharded_term_async/async0_cheap", size),
                    data,
                    move |v: Vec<u64>| {
                        let r = stream(v)
                            .stage_async(|x: u64| async move { bb(x.wrapping_add(1)) })
                            .run();
                        bb(r);
                    },
                ),
                n,
            ));
    }
    tourbillon::main_with(builder);
}
