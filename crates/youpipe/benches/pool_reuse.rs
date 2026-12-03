//! Per-run cost of the transient pools behind `with_compute_workers(n)` /
//! `with_oversubscribe(f)` versus a pre-created `with_compute_pool` handle.
//!
//! Every fused terminal with a non-default worker budget builds and tears
//! down an `ExecPool::Owned` pool inside the timed region; this group makes
//! that ~ms cost visible against the same run on a pre-created pool, across
//! small/large inputs (pool share shrinks monotonically as the batch grows).
//!
//! Variants per size (all on the same cheap per-item op so the framework +
//! pool lifecycle share dominates at small n):
//!   * `transient_workers8`  — `.with_compute_workers(8)` per call
//!   * `transient_oversub2`  — `.with_oversubscribe(2)` per call (64 threads on a 32-core host:
//!     worst case)
//!   * `prebuilt_pool8`      — one `ComputePool::new(8)`, reused via clone
//!   * `global_default`      — no worker override: the process-global pool
//!
//! The pool-recycling cache (see `ComputePool::new` docs) makes the transient
//! variants converge onto `prebuilt_pool8` when enabled.
//!
//! NOTE: this bench's own `prebuilt_pool8` setup pool participates in the
//! recycling cache (same worker count as `transient_workers8`) — identical
//! registries, so the two variants differ only in the builder call.

mod common;

use std::hint::black_box;

use tourbillon::RegistryBuilder;
use youpipe::ComputePool;

/// One LCG step: ~1 ns per item. The regime where per-run pool construction
/// dominates the terminal call — the case `with_compute_workers` users in
/// tight loops actually hit.
fn cheap(x: u64) -> u64 {
    x.wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407)
}

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    // 1K / 100K anchors: pool lifecycle dominates at 1K, its share has
    // vanished by 100K; the 10K midpoint interpolates monotonically.
    for size in [1_000usize, 100_000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id("pool_reuse/transient_workers8", size),
                    move || {
                        let r: Vec<u64> = youpipe::pipe(0..n)
                            .map(|x| black_box(cheap(x)))
                            .with_compute_workers(8)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id("pool_reuse/transient_oversub2", size),
                    move || {
                        let r: Vec<u64> = youpipe::pipe(0..n)
                            .map(|x| black_box(cheap(x)))
                            .with_oversubscribe(2)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("pool_reuse/prebuilt_pool8", size),
                    || ComputePool::new(8),
                    move |pool: &ComputePool| {
                        let r: Vec<u64> = youpipe::pipe(0..n)
                            .map(|x| black_box(cheap(x)))
                            .with_compute_pool(pool.clone())
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_fn(&common::id("pool_reuse/global_default", size), move || {
                    let r: Vec<u64> = youpipe::pipe(0..n).map(|x| black_box(cheap(x))).collect();
                    black_box(r);
                }),
                n,
            ));
    }
    tourbillon::main_with(builder);
}
