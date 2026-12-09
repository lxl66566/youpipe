//! Adjacent-sync-stage fusion A/B (evidence bench for todo "streaming 相邻
//! sync stage 融合").
//!
//! Any non-sync link (expand / fence / async / cancel) forces the whole chain
//! onto the streaming topology, where adjacent `SyncStage`s each get their own
//! worker population joined by a channel hop. This bench measures what
//! manually composing adjacent sync closures into one stage would save:
//!
//! * `async_*` — `stage(f1).stage(f2).stage_async(g)` vs `stage(f2 ∘ f1).stage_async(g)` (3
//!   populations / 2 hops vs 2 / 1);
//! * `fence_*` — same but the non-sync link is `fence(Chunked(500))` + a trailing sync stage, so
//!   the *sync prefix is the workload* (the async tail of `async_*` is per-item ~1 µs and would
//!   mask the hop cost);
//! * `cancel_*` — `stage(f1).stage(f2).with_cancel(tok)` vs composed: pure sync chain forced onto
//!   streaming by the cancel token;
//! * `quad_*` — four sync stages (cancel shape) to show run-length scaling;
//! * `*_cheap` — pass-through closures: the infrastructure-dominated regime.
//!
//! Every shape is registered as one interleaved `ab_pair` in the SAME binary
//! (`split` vs `merged` arms), so recompile layout noise cannot leak into the
//! verdict:
//!
//! ```sh
//! cargo bench -p youpipe --bench sync_fuse
//! cargo bench -p youpipe --bench sync_fuse -- --list
//! ```

mod common;

use std::{hint::black_box as bb, num::NonZeroUsize, sync::LazyLock};

use tourbillon::RegistryBuilder;
use youpipe::{CancellationToken, FenceMode, TokioPool, stream};

/// Per-item CPU cost of each sync stage, aligned with `mixed_load`'s
/// `youpipe_stream_cpu` anchor (50 mul-add rounds ≈ tens of ns).
const CPU_ITERS: u32 = 50;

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

/// One async runtime for the whole bench process (rebuilt per `run()` it
/// would add ms-scale tokio construction noise to every iteration).
static POOL: LazyLock<TokioPool> = LazyLock::new(|| {
    let cpus = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
    TokioPool::build(cpus).expect("async runtime")
});

/// Never cancelled: `with_cancel` only forces the streaming topology (fused
/// pass-through declines), it must not change the work done.
static CANCEL: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

fn chunked() -> FenceMode {
    FenceMode::Chunked(NonZeroUsize::new(500).unwrap())
}

#[derive(Clone, Copy)]
enum Shape {
    AsyncPairCpu,
    FencePairCpu,
    CancelPairCpu,
    CancelPairCheap,
    FencePairCheap,
    CancelQuadCpu,
}

impl Shape {
    fn id(self) -> &'static str {
        match self {
            Self::AsyncPairCpu => "async_pair_cpu",
            Self::FencePairCpu => "fence_pair_cpu",
            Self::CancelPairCpu => "cancel_pair_cpu",
            Self::CancelPairCheap => "cancel_pair_cheap",
            Self::FencePairCheap => "fence_pair_cheap",
            Self::CancelQuadCpu => "cancel_quad_cpu",
        }
    }
}

const SHAPES: [Shape; 6] = [
    Shape::AsyncPairCpu,
    Shape::FencePairCpu,
    Shape::CancelPairCpu,
    Shape::CancelPairCheap,
    Shape::FencePairCheap,
    Shape::CancelQuadCpu,
];

/// `split` runs the adjacent sync stages as separate worker populations,
/// `merged` hand-composes them into one closure.
fn run(shape: Shape, v: Vec<u64>, split: bool) -> Vec<u64> {
    match shape {
        Shape::AsyncPairCpu => {
            let s = stream(v).with_async_pool(TokioPool::new(POOL.handle().clone()));
            if split {
                s.stage(|x: u64| bb(cpu_work(x)))
                    .stage(|x: u64| bb(cpu_work(x)))
                    .stage_async(|x: u64| async move { x.wrapping_add(1) })
                    .run()
            } else {
                s.stage(|x: u64| bb(cpu_work(cpu_work(x))))
                    .stage_async(|x: u64| async move { x.wrapping_add(1) })
                    .run()
            }
        },
        Shape::FencePairCpu => {
            if split {
                stream(v)
                    .stage(|x: u64| bb(cpu_work(x)))
                    .stage(|x: u64| bb(cpu_work(x)))
                    .fence(chunked())
                    .stage(bump)
                    .run()
            } else {
                stream(v)
                    .stage(|x: u64| bb(cpu_work(cpu_work(x))))
                    .fence(chunked())
                    .stage(bump)
                    .run()
            }
        },
        Shape::CancelPairCpu => {
            if split {
                stream(v)
                    .with_cancel(CANCEL.clone())
                    .stage(|x: u64| bb(cpu_work(x)))
                    .stage(|x: u64| bb(cpu_work(x)))
                    .run()
            } else {
                stream(v)
                    .with_cancel(CANCEL.clone())
                    .stage(|x: u64| bb(cpu_work(cpu_work(x))))
                    .run()
            }
        },
        Shape::CancelPairCheap => {
            if split {
                stream(v)
                    .with_cancel(CANCEL.clone())
                    .stage(bump)
                    .stage(bump)
                    .run()
            } else {
                stream(v)
                    .with_cancel(CANCEL.clone())
                    .stage(|x: u64| bump(bump(x)))
                    .run()
            }
        },
        Shape::FencePairCheap => {
            if split {
                stream(v)
                    .stage(bump)
                    .stage(bump)
                    .fence(chunked())
                    .stage(bump)
                    .run()
            } else {
                stream(v)
                    .stage(|x: u64| bump(bump(x)))
                    .fence(chunked())
                    .stage(bump)
                    .run()
            }
        },
        Shape::CancelQuadCpu => {
            if split {
                stream(v)
                    .with_cancel(CANCEL.clone())
                    .stage(|x: u64| bb(cpu_work(x)))
                    .stage(|x: u64| bb(cpu_work(x)))
                    .stage(|x: u64| bb(cpu_work(x)))
                    .stage(|x: u64| bb(cpu_work(x)))
                    .run()
            } else {
                stream(v)
                    .with_cancel(CANCEL.clone())
                    .stage(|x: u64| bb(cpu_work(cpu_work(cpu_work(cpu_work(x))))))
                    .run()
            }
        },
    }
}

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    for size in [1_000usize, 10_000, 100_000] {
        let n = size as u64;
        for shape in SHAPES {
            // `split` = separate worker populations, `merged` = hand-composed
            // closure.
            builder = builder.ab_pair(common::elements(
                tourbillon::ab_pair_mut(
                    &common::id(&format!("sync_fuse/{}", shape.id()), size),
                    move || (0..n).collect::<Vec<u64>>(),
                    move |v: Vec<u64>| {
                        bb(run(shape, v, true));
                    },
                    move |v: Vec<u64>| {
                        bb(run(shape, v, false));
                    },
                )
                .with_arm_names("split", "merged"),
                n,
            ));
        }

        // fence_infra: pass-through stages around a Chunked(500) fence,
        // no CPU work at all — a control anchor. It exists because the
        // step-1 A/B uncovered a bistable convoy pathology in this shape
        // (~2.3 µs/item, 226 ms @100K in the probe, vs ~0.36 µs for the
        // 3-stage fence chain): the canary keeps that mode observable for
        // whoever fixes it (see dev/dead-ends.md and todo).
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("sync_fuse/fence_infra", size),
                move || (0..n).collect::<Vec<u64>>(),
                |v: Vec<u64>| {
                    let r = stream(v).stage(bump).fence(chunked()).stage(bump).run();
                    bb(r);
                },
            ),
            n,
        ));
    }
    tourbillon::main_with(builder);
}
