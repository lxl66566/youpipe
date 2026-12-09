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
//! realistic stages.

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

fn bump(x: u64) -> u64 {
    bb(x.wrapping_add(1))
}

/// Never cancelled: `with_cancel` only forces the streaming topology (fused
/// pass-through declines), it must not change the work done.
static CANCEL: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

#[derive(Clone, Copy)]
enum Shape {
    SingleUnorderedCheap,
    SingleUnorderedCpu,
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

const SHAPES: [Shape; 12] = [
    Shape::SingleUnorderedCheap,
    Shape::SingleUnorderedCpu,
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
        Shape::SingleUnorderedCheap => s.stage(bump).run(),
        Shape::SingleUnorderedCpu => s.stage(|x: u64| bb(cpu_work(x))).run(),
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
