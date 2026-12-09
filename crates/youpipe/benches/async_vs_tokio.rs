//! Streaming-engine pipeline cost against a raw thread/kernel split.
//!
//! Shapes per size: unordered, ordered, two-stage, and a chunked fence
//! between two stages (see each id's docs below).

mod common;

use std::hint::black_box as bb;

use tourbillon::RegistryBuilder;
use youpipe::{FenceMode, stream};

fn cpu_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..100 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    // 1K / 100K anchors: spans the setup-dominated to channel-bandwidth-bound
    // regime (the 10K midpoint interpolates and was dropped to keep the full
    // suite fast). Above 100K the channel handoff cost is fully amortised and
    // the numbers stop surfacing new information.
    for size in [1_000usize, 10_000, 100_000] {
        let n = size as u64;
        // The streaming engine takes ownership, so the harness hands the body
        // a fresh clone per execution (`bench_with_setup_mut`): the clone is
        // part of the honest measurement and its share is reported by the
        // harness. A clone taken at one fixed address instead would measure
        // allocator/memcpy latency rather than the framework.
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("stream_pipeline/single_stage_unordered", size),
                    move || (0..n).collect::<Vec<u64>>(),
                    |v: Vec<u64>| {
                        let r = stream(v).stage(|x: u64| bb(cpu_work(x))).run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("stream_pipeline/single_stage_ordered", size),
                    move || (0..n).collect::<Vec<u64>>(),
                    |v: Vec<u64>| {
                        let r = stream(v).stage(|x: u64| bb(cpu_work(x))).ordered().run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("stream_pipeline/multi_stage_2", size),
                    move || (0..n).collect::<Vec<u64>>(),
                    |v: Vec<u64>| {
                        let r = stream(v)
                            .stage(|x: u64| bb(cpu_work(x)))
                            .stage(|x: u64| bb(x.wrapping_add(1)))
                            .run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("stream_pipeline/with_fence", size),
                    move || (0..n).collect::<Vec<u64>>(),
                    |v: Vec<u64>| {
                        let r = stream(v)
                            .stage(|x: u64| bb(cpu_work(x)))
                            .fence(FenceMode::Chunked(
                                std::num::NonZeroUsize::new(500).unwrap(),
                            ))
                            .stage(|x: u64| bb(x.wrapping_add(1)))
                            .run();
                        bb(r);
                    },
                ),
                n,
            ));
    }
    tourbillon::main_with(builder);
}
