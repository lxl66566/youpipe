//! Expand-heavy microbenchmarks: fan-out × per-item cost × API shape.
//!
//! Purpose (expand alloc-cost question, closed; record in
//! tests/expand_alloc.rs): quantify the per-item `Vec` allocation
//! cost of the owned-buffer `expand` API against the push-style
//! `expand_emit` (per-worker reused scratch buffer). rayon's `flat_map`
//! (owned `Vec`) and `flat_map_iter` (lazy iterator) rows give the external
//! anchors — youpipe's push-style API is the structural counterpart of
//! `flat_map_iter`, the owned API of `flat_map`.
//!
//! Matrix: fan-out ∈ {4, 64} × cost ∈ {cheap, cpu} at one size anchor
//! (10 K inputs), plus an `ordered_push` cheap-cost row per fan-out — the
//! todo #5 grouped-payload canary. Throughput counts **output** elements so
//! the fan-out axis compares equal work per row.

mod common;

use std::hint::black_box as bb;

use rayon::prelude::*;
use tourbillon::RegistryBuilder;
use youpipe::stream;

const SIZE: usize = 10_000;

fn cheap(x: u64) -> u64 {
    x.wrapping_mul(3).wrapping_add(1)
}

fn cpu(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..100 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    // Every row receives its own clone of the shared input per execution: the
    // engine takes ownership and the rayon anchors then pay the same input
    // lifecycle, so the fan-out axes stay comparable. The clone is timed and
    // its share is reported by the harness.
    let data = || (0..SIZE as u64).collect::<Vec<u64>>();

    for fanout in [4u64, 64] {
        for (cost_label, f) in [("cheap", cheap as fn(u64) -> u64), ("cpu", cpu)] {
            let elements = SIZE as u64 * fanout;
            builder = builder
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(
                            &format!("expand_heavy/owned_vec/fanout={fanout}/cost={cost_label}"),
                            SIZE,
                        ),
                        data,
                        move |v: Vec<u64>| {
                            let r: Vec<u64> = stream(v)
                                .expand(move |x| {
                                    (0..fanout)
                                        .map(|i| f(x.wrapping_add(i)))
                                        .collect::<Vec<_>>()
                                })
                                .run();
                            bb(r);
                        },
                    ),
                    elements,
                ))
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(
                            &format!("expand_heavy/push_emit/fanout={fanout}/cost={cost_label}"),
                            SIZE,
                        ),
                        data,
                        move |v: Vec<u64>| {
                            let r: Vec<u64> = stream(v)
                                .expand_emit(move |x, out: &mut Vec<u64>| {
                                    for i in 0..fanout {
                                        out.push(f(x.wrapping_add(i)));
                                    }
                                })
                                .run();
                            bb(r);
                        },
                    ),
                    elements,
                ));

            // Ordered canary (todo #5): `.ordered().expand_emit` carries
            // each expansion group as one channel message (fresh `Vec` per
            // input item, ReorderBuffer re-sequencing at group granularity).
            // Cheap cost only — the point is a standing number for the
            // grouped path's shape, not the full cost matrix.
            if cost_label == "cheap" {
                builder = builder.bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(&format!("expand_heavy/ordered_push/fanout={fanout}"), SIZE),
                        data,
                        move |v: Vec<u64>| {
                            let r: Vec<u64> = stream(v)
                                .ordered()
                                .expand_emit(move |x, out: &mut Vec<u64>| {
                                    for i in 0..fanout {
                                        out.push(f(x.wrapping_add(i)));
                                    }
                                })
                                .run();
                            bb(r);
                        },
                    ),
                    elements,
                ));
            }

            builder = builder
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(
                            &format!(
                                "expand_heavy/rayon_flat_map/fanout={fanout}/cost={cost_label}"
                            ),
                            SIZE,
                        ),
                        data,
                        move |v: Vec<u64>| {
                            let r: Vec<u64> = v
                                .par_iter()
                                .flat_map(move |x| {
                                    (0..fanout)
                                        .map(|i| f(x.wrapping_add(i)))
                                        .collect::<Vec<_>>()
                                })
                                .collect();
                            bb(r);
                        },
                    ),
                    elements,
                ))
                .bench(common::elements(
                    tourbillon::bench_with_setup_mut(
                        &common::id(
                            &format!(
                                "expand_heavy/rayon_flat_map_iter/fanout={fanout}/\
                                 cost={cost_label}"
                            ),
                            SIZE,
                        ),
                        data,
                        move |v: Vec<u64>| {
                            let r: Vec<u64> = v
                                .par_iter()
                                .flat_map_iter(|&x| (0..fanout).map(move |i| f(x.wrapping_add(i))))
                                .collect();
                            bb(r);
                        },
                    ),
                    elements,
                ));
        }
    }
    tourbillon::main_with(builder);
}
