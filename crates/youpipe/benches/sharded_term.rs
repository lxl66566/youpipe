//! Sharded terminal fan-in A/B (evidence bench for todo #1).
//!
//! Terminal topology under test: N terminal-stage workers → one output
//! channel → the sole collector. The `sharded` arm runs
//! `with_sharded_terminal(true)` (one SPSC ring per worker), the `shared` arm
//! the shared MPSC ring; both arms run in the SAME binary through an
//! interleaved `ab_pair`, so recompile layout noise cannot leak into the
//! verdict:
//!
//! ```sh
//! cargo bench -p youpipe --bench sharded_term -- single_
//! ```
//!
//! Every shape is forced onto the streaming topology by an inert
//! `with_cancel` token — pure sync chains otherwise take the fused
//! pass-through and never build a terminal channel at all.
//!
//! * `single_*` — one stage, the direct todo #1 shape (hotpath: engine paced at ~365 ns/item by the
//!   collector-side data plane);
//! * `multi2_*` — two stages (terminal fan-in behind one mid channel);
//! * `multi3_cpu` — three stages, two mid channels ahead of the terminal (todo #48 residual: the
//!   terminal-behind-mid-channel depth scan);
//! * `workers2_*` — `SyncStageOptions::workers(2)` small-terminal shape, the guard against
//!   per-shard fixed cost regressing low-worker pipelines;
//! * `expand_*` — expand terminal calibers (the depth scan's biggest winner family): `expand_cheap`
//!   is the original scan id (fanout 2); `expand_cpu` adds per-input CPU, `expand_f4_cheap`
//!   quadruples the fanout (burst-amplification axis), and `expand_ordered` rides the
//!   grouped-payload terminal (`.ordered().expand_emit` — one message per input, no message
//!   amplification) so the scoped-default boundary is measurable.
//!
//! `cheap` (x+1) is the primary read: with near-zero per-item CPU the channel handoff dominates and
//! the fan-in shape is directly visible; `cpu` (50 mul-adds) shows whether the effect survives
//! realistic stages; `heavy` (~1 µs/item) and `heavy4` (~4 µs/item) are the other end of the
//! worker-count trade, where the stage's own parallelism outweighs the per-worker transport
//! cadence.
//!
//! `YOUPIPE_BENCH_STAGE_WORKERS=w` pins the `single_unordered_*` rows' stage to `w` workers
//! instead of the default input-size-aware division, sampling the worker curve at a fixed topology
//! (the docs guidance in `advanced/tuning.md` "Worker budget across stages"). `31` is the equal
//! split a >16K run gets; `32` pins exceed the pool's lease once the feeder slot is reserved and
//! fall back to dedicated threads, so it is not a valid anchor:
//!
//! ```sh
//! for w in 1 2 4 8 16 24 31; do
//!   YOUPIPE_BENCH_STAGE_WORKERS=$w cargo bench -p youpipe --bench sharded_term -- \
//!     'single_unordered_' --track-env YOUPIPE_BENCH_STAGE_WORKERS \
//!     --no-resume --json /tmp/curve_w$w.json
//! done
//! ```

mod common;

use std::{hint::black_box as bb, sync::LazyLock};

use tourbillon::RegistryBuilder;
use youpipe::{CancellationToken, SyncStageOptions, stream};

/// Per-item CPU cost aligned with `mixed_load`'s `youpipe_stream_cpu` anchor
/// (50 mul-add rounds ≈ tens of ns).
fn cpu_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..50 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

/// Per-item CPU cost at the heavy end of the worker-count trade: 200x `cpu_work`, ~1 µs/item at
/// the folded recurrence's ~0.095 ns/iter (see "LLVM folds constant-iteration CPU work" in
/// `dev/benchmarks/attribution.md`).
fn heavy_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..10_000 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

/// 4x `heavy_work` (~4 µs/item): the grant-dominated end of the same trade.
fn heavy4_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..40_000 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

fn bump(x: u64) -> u64 {
    bb(x.wrapping_add(1))
}

/// `YOUPIPE_BENCH_STAGE_WORKERS`: worker pin for the `single_unordered_*` rows' stage, `None`
/// (unset or `0`) = the default division. Resolved once per process; `--track-env` keeps the draws
/// apart.
fn stage_options() -> SyncStageOptions {
    static PIN: LazyLock<Option<usize>> = LazyLock::new(|| {
        std::env::var("YOUPIPE_BENCH_STAGE_WORKERS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .filter(|&w| w > 0)
    });
    match *PIN {
        Some(w) => SyncStageOptions::new().workers(w),
        None => SyncStageOptions::new(),
    }
}

/// Never cancelled: `with_cancel` only forces the streaming topology (fused
/// pass-through declines), it must not change the work done.
static CANCEL: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

#[derive(Clone, Copy)]
enum Shape {
    SingleUnorderedCheap,
    SingleUnorderedCpu,
    SingleUnorderedHeavy,
    SingleUnorderedHeavy4,
    SingleOrderedCpu,
    Multi2Cpu,
    Multi2Cheap,
    Multi2OrderedCpu,
    Multi3Cpu,
    Workers2Cpu,
    ExpandCheap,
    ExpandCpu,
    ExpandF4Cheap,
    ExpandOrdered,
}

impl Shape {
    fn id(self) -> &'static str {
        match self {
            Self::SingleUnorderedCheap => "single_unordered_cheap",
            Self::SingleUnorderedCpu => "single_unordered_cpu",
            Self::SingleUnorderedHeavy => "single_unordered_heavy",
            Self::SingleUnorderedHeavy4 => "single_unordered_heavy4",
            Self::SingleOrderedCpu => "single_ordered_cpu",
            Self::Multi2Cpu => "multi2_cpu",
            Self::Multi2Cheap => "multi2_cheap",
            Self::Multi2OrderedCpu => "multi2_ordered_cpu",
            Self::Multi3Cpu => "multi3_cpu",
            Self::Workers2Cpu => "workers2_cpu",
            Self::ExpandCheap => "expand_cheap",
            Self::ExpandCpu => "expand_cpu",
            Self::ExpandF4Cheap => "expand_f4_cheap",
            Self::ExpandOrdered => "expand_ordered",
        }
    }
}

const SHAPES: [Shape; 14] = [
    Shape::SingleUnorderedCheap,
    Shape::SingleUnorderedCpu,
    Shape::SingleUnorderedHeavy,
    Shape::SingleUnorderedHeavy4,
    Shape::SingleOrderedCpu,
    Shape::Multi2Cpu,
    Shape::Multi2Cheap,
    Shape::Multi2OrderedCpu,
    Shape::Multi3Cpu,
    Shape::Workers2Cpu,
    Shape::ExpandCheap,
    Shape::ExpandCpu,
    Shape::ExpandF4Cheap,
    Shape::ExpandOrdered,
];

fn run(shape: Shape, v: Vec<u64>, sharded: bool) -> Vec<u64> {
    let s = stream(v)
        .with_cancel(CANCEL.clone())
        .with_sharded_terminal(sharded);
    match shape {
        Shape::SingleUnorderedCheap => s.stage_with(stage_options(), bump).run(),
        Shape::SingleUnorderedCpu => s
            .stage_with(stage_options(), |x: u64| bb(cpu_work(x)))
            .run(),
        Shape::SingleUnorderedHeavy => s
            .stage_with(stage_options(), |x: u64| bb(heavy_work(x)))
            .run(),
        Shape::SingleUnorderedHeavy4 => s
            .stage_with(stage_options(), |x: u64| bb(heavy4_work(x)))
            .run(),
        Shape::SingleOrderedCpu => s.stage(|x: u64| bb(cpu_work(x))).ordered().run(),
        Shape::Multi2Cpu => s.stage(|x: u64| bb(cpu_work(x))).stage(bump).run(),
        Shape::Multi2Cheap => s.stage(bump).stage(bump).run(),
        Shape::Multi2OrderedCpu => s
            .stage(|x: u64| bb(cpu_work(x)))
            .stage(bump)
            .ordered()
            .run(),
        Shape::Multi3Cpu => s
            .stage(|x: u64| bb(cpu_work(x)))
            .stage(|x: u64| bb(cpu_work(x)))
            .stage(bump)
            .run(),
        Shape::Workers2Cpu => s
            .stage_with(SyncStageOptions::new().workers(2), |x: u64| bb(cpu_work(x)))
            .run(),
        Shape::ExpandCheap => s
            .expand_emit(|x: u64, out: &mut Vec<u64>| {
                out.push(x);
                out.push(x.wrapping_add(1));
            })
            .run(),
        Shape::ExpandCpu => s
            .expand_emit(|x: u64, out: &mut Vec<u64>| {
                let y = bb(cpu_work(x));
                out.push(y);
                out.push(y.wrapping_add(1));
            })
            .run(),
        Shape::ExpandF4Cheap => s
            .expand_emit(|x: u64, out: &mut Vec<u64>| {
                for i in 0..4 {
                    out.push(x.wrapping_add(i));
                }
            })
            .run(),
        Shape::ExpandOrdered => s
            .ordered()
            .expand_emit(|x: u64, out: &mut Vec<u64>| {
                out.push(x);
                out.push(x.wrapping_add(1));
            })
            .run(),
    }
}

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    // 1K / 10K / 100K: the default stage division caps at one worker per 512
    // items, so 10K is the only tier where the cap binds partially.
    for size in [1_000usize, 10_000, 100_000] {
        let n = size as u64;
        for shape in SHAPES {
            // `sharded` = per-worker SPSC shards, `shared` = shared MPSC ring.
            builder = builder.ab_pair(common::elements(
                tourbillon::ab_pair_mut(
                    &common::id(&format!("sharded_term/{}", shape.id()), size),
                    move || (0..n).collect::<Vec<u64>>(),
                    move |v: Vec<u64>| {
                        bb(run(shape, v, true));
                    },
                    move |v: Vec<u64>| {
                        bb(run(shape, v, false));
                    },
                )
                .with_arm_names("sharded", "shared"),
                n,
            ));
        }
    }
    tourbillon::main_with(builder);
}
