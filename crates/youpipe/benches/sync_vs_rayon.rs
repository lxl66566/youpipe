mod common;

use std::{hint::black_box, num::NonZeroUsize, sync::Arc};

use rayon::prelude::*;
use tourbillon::RegistryBuilder;

fn cpu_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..100 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

/// Survival-rate predicate shared by the selectivity rows.
type Pred = fn(&u64) -> bool;

#[allow(clippy::too_many_lines)]
fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();

    // Cross-library groups compare `pipe_ref(&data)` against rayon's
    // `par_iter`: both borrow the same warm slice, nothing is cloned or freed
    // inside the timed region — like-for-like without any input-lifecycle
    // alignment hacks. The `_cold` variant in `sync_lightweight` documents why
    // the owned `pipe(v)` caliber needs a cache-warming setup (see its
    // comment).

    // ── sync_cpu_heavy ──
    // 1K / 100K anchors: setup-dominated vs steady-state. The 10K midpoint
    // interpolates monotonically between them and was dropped to keep the full
    // suite fast.
    for size in [1_000usize, 100_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            .bench(common::elements(
                // todo #40 A/B gate: declare keep-warm only on the tight-gap
                // (µs-batch) cell; see common::keep_warm_hint.
                tourbillon::bench_with_setup(
                    &common::id("sync_cpu_heavy/youpipe_par_map", size),
                    move || (data(), common::keep_warm_hint(size == 1_000)),
                    |(data, _guard): &(Vec<u64>, Option<youpipe::KeepWarm>)| {
                        let r: Vec<u64> = youpipe::pipe_ref(data)
                            .map(|&x| black_box(cpu_work(x)))
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_cpu_heavy/rayon_par_iter", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Vec<u64> =
                            data.par_iter().map(|&x| black_box(cpu_work(x))).collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_cpu_heavy/sequential", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Vec<u64> = data.iter().map(|&x| black_box(cpu_work(x))).collect();
                        black_box(r);
                    },
                ),
                n,
            ));
    }

    // ── pipeline_fusion ──
    for size in [10_000usize, 100_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("pipeline_fusion/fused_3_stages", size),
                    data,
                    |data: &Vec<u64>| {
                        black_box(
                            youpipe::pipe_ref(data)
                                .map(|&x| x + 1u64)
                                .map(|x| x * 3)
                                .map(|x| x - 2)
                                .collect(),
                        );
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("pipeline_fusion/rayon_chain", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Vec<u64> = data
                            .par_iter()
                            .map(|&x| x + 1)
                            .map(|x| x * 3)
                            .map(|x| x - 2)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("pipeline_fusion/sequential_chain", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Vec<u64> = data
                            .iter()
                            .map(|&x| x + 1)
                            .map(|x| x * 3)
                            .map(|x| x - 2)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ));
    }

    // ── sync_lightweight ──
    // 10K / 1M anchors: hot-cache vs memory-bandwidth-bound. The 100K
    // midpoint sits in the page-cache/malloc regime that is most sensitive
    // to whole-group sequence artifacts (see the "100K measurement trap"
    // section in docs/benchmarks.md) and is covered by the isolated A/B
    // scripts instead.
    for size in [10_000usize, 1_000_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_lightweight/youpipe_par_map_borrowed", size),
                    data,
                    |data: &Vec<u64>| {
                        black_box(
                            youpipe::pipe_ref(data)
                                .map(|&x| black_box(x.wrapping_add(1)))
                                .collect(),
                        );
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_lightweight/rayon_par_iter", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Vec<u64> = data.par_iter().map(|&x| black_box(x + 1)).collect();
                        black_box(r);
                    },
                ),
                n,
            ));
    }

    // ── sync_lightweight_owned_cold ──
    // Owned-input caliber (`pipe(data.clone())`), deliberately in its **own
    // group**: it is a one-shot-cost documentation of the owning API (fresh
    // clone, cold from RAM — glibc's large `memcpy` uses non-temporal stores),
    // *not* comparable to the borrowed rows in `sync_lightweight`. Keeping it
    // in the same group invited cross-row comparisons in charts that the input
    // lifecycle (not the engine) dominates.
    for size in [10_000usize, 1_000_000] {
        let n = size as u64;
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id(
                    "sync_lightweight_owned_cold/youpipe_par_map_owned_cold",
                    size,
                ),
                move || (0..n).collect::<Vec<u64>>(),
                |data: Vec<u64>| {
                    black_box(
                        youpipe::pipe(data)
                            .map(|x| black_box(x.wrapping_add(1)))
                            .collect(),
                    );
                },
            ),
            n,
        ));
    }

    // ── sync_lightweight_input_materialize ──
    // Input-materialization caliber for the owning `pipe()` entry (todo perf
    // #9): a non-`Vec` input is materialized with a serial O(n) fill on the
    // driver thread before the parallel phase (`Vec` inputs ride std's
    // `vec::IntoIter` collect specialization for free). Rows, everything inside
    // the timed region:
    //
    // - `range_input` — `pipe(0..n)`: serial iota fill + parallel map + input free;
    // - `vec_input` — `pipe(v.clone())`: warm memcpy rebuild + parallel map + input free;
    // - `borrowed_floor` — `pipe_ref(&v)`: engine only, the reference for how much of `range_input`
    //   is input materialization rather than engine;
    // - `range_gen` — `pipe_range(0..n)`: the zero-materialization generation core (items generated
    //   in the leaves, no input buffer);
    // - `range_input_filter` / `range_gen_filter` — the filter-chain twins of the pair above
    //   (keep-50 %): materialized owned filter collect vs the generation filter core (todo #46);
    // - `rayon_filter` — rayon's own range filter collect, the family's drift anchor.
    //
    // 1M/4M (8/32 MB) avoid the 100K whole-group collapse regime; the sizes are
    // the anchors documented to stay clean at +-1% in-group.
    for size in [1_000_000usize, 4_000_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id("sync_lightweight_input_materialize/range_input", size),
                    move || {
                        let r: Vec<u64> = youpipe::pipe(0..n)
                            .map(|x| black_box(x.wrapping_add(1)))
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("sync_lightweight_input_materialize/vec_input", size),
                    data,
                    |data: Vec<u64>| {
                        let r: Vec<u64> = youpipe::pipe(data)
                            .map(|x| black_box(x.wrapping_add(1)))
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_lightweight_input_materialize/borrowed_floor", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Vec<u64> = youpipe::pipe_ref(data)
                            .map(|&x| black_box(x.wrapping_add(1)))
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            // The generation core (`pipe_range`): items generated in the
            // leaves, no input buffer. usize items (the generation core's
            // input type); same width as the u64 rows on this target.
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id("sync_lightweight_input_materialize/range_gen", size),
                    move || {
                        let r: Vec<u64> = youpipe::pipe_range(0..size)
                            .map(|x: usize| black_box((x as u64).wrapping_add(1)))
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            // Scoped twin of the pair above as one interleaved `ab_pair`
            // (`gen` = `s.pipe_range`, `input` = `s.pipe`): both arms run in
            // this process on the same range, so the pair ratio isolates the
            // materialization `ScopedPipe::pipe` pays without cross-process
            // drift.
            .ab_pair(common::elements(
                tourbillon::ab_pair(
                    &common::id("sync_lightweight_input_materialize/scope_range", size),
                    || (),
                    move |()| {
                        let r: Vec<u64> = youpipe::scope(|s| {
                            s.pipe_range(0..size)
                                .map(|x: usize| black_box((x as u64).wrapping_add(1)))
                                .collect()
                        });
                        black_box(r);
                    },
                    move |()| {
                        let r: Vec<u64> = youpipe::scope(|s| {
                            s.pipe(0..size)
                                .map(|x: usize| black_box((x as u64).wrapping_add(1)))
                                .collect()
                        });
                        black_box(r);
                    },
                )
                .with_arm_names("gen", "input"),
                n,
            ))
            // Filter-chain twins of the pair above (todo #46): same map + a
            // keep-50 % predicate, so `range_input_filter` − `range_gen_filter`
            // isolates the input materialization the gen filter core removed
            // (both sides pay the same predicate, survivor Vec and filter core;
            // landed −55 % @1M/4M, 25/25). `rayon_filter` anchors cross-session
            // drift.
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id(
                        "sync_lightweight_input_materialize/range_input_filter",
                        size,
                    ),
                    move || {
                        let r: Vec<u64> = youpipe::pipe(0..n)
                            .map(|x| black_box(x.wrapping_add(1)))
                            .filter(|x| x & 1 == 0)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id("sync_lightweight_input_materialize/range_gen_filter", size),
                    move || {
                        let r: Vec<u64> = youpipe::pipe_range(0..size)
                            .map(|x: usize| black_box((x as u64).wrapping_add(1)))
                            .filter(|x| x & 1 == 0)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id("sync_lightweight_input_materialize/rayon_filter", size),
                    move || {
                        let r: Vec<u64> = (0..n)
                            .into_par_iter()
                            .map(|x| black_box(x.wrapping_add(1)))
                            .filter(|x| x & 1 == 0)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ));
    }

    // ── try_collect ──
    for size in [10_000usize, 100_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            // youpipe try_collect (success path — index-based fast path,
            // MAY_FILTER == false)
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("try_collect/youpipe_try_map", size),
                    data,
                    |data: &Vec<u64>| {
                        black_box(
                            youpipe::pipe_ref(data)
                                .try_map(|&x| -> Result<u64, &'static str> { Ok(x + 1) })
                                .map(|x| x * 3)
                                .try_collect()
                                .unwrap(),
                        );
                    },
                ),
                n,
            ))
            // Dedicated layout canary for the per-item `try_apply_pure` codegen
            // (todo #15): a deep all-try, no-filter chain (MAY_FILTER == false, so
            // the index fast path threads `Result` through `try_apply_pure` at
            // every level) whose leaf loop is dominated by that Result plumbing,
            // so a codegen-layout regression in the pure path — the ErasedStrategy
            // record is ±16-30% from unrelated layout shifts — lands on a visible
            // row. `youpipe_try_map` above keeps the family's vs-rayon caliber;
            // this id is the protection row (baseline in benchmarks/sync-fused.md).
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("try_collect/youpipe_try_deep", size),
                    data,
                    |data: &Vec<u64>| {
                        black_box(
                            youpipe::pipe_ref(data)
                                .try_map(|&x| -> Result<u64, &'static str> { Ok(x + 1) })
                                .try_map(|x| -> Result<u64, &'static str> { Ok(x * 3) })
                                .try_map(|x| -> Result<u64, &'static str> { Ok(x ^ 0x5a) })
                                .try_map(|x| -> Result<u64, &'static str> { Ok(x.wrapping_add(7)) })
                                .try_map(|x| -> Result<u64, &'static str> { Ok(x.rotate_left(3)) })
                                .try_map(|x| -> Result<u64, &'static str> { Ok(x.wrapping_mul(5)) })
                                .try_collect()
                                .unwrap(),
                        );
                    },
                ),
                n,
            ))
            // Borrowed + filter caliber: the fallible twin of
            // `sync_filter/youpipe_filter_map` over a shared slice — routes to
            // the by-ref filter tree (`join_fused_try_collect_by_ref`) and its
            // wtc twin (`fused_try_filter_collect_by_ref_wtc`), the A/B row
            // for both. No input lifecycle on either side.
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("try_collect/youpipe_try_filter", size),
                    data,
                    |data: &Vec<u64>| {
                        black_box(
                            youpipe::pipe_ref(data)
                                .try_map(|&x| -> Result<u64, &'static str> { Ok(x + 1) })
                                .filter(|&x: &u64| x % 3 == 0)
                                .map(|x| x * 2)
                                .try_collect()
                                .unwrap(),
                        );
                    },
                ),
                n,
            ))
            // Owned + filter caliber: routes to the range-based filter tree
            // (`fused_try_filter_collect`). Owned input (like
            // `youpipe_filter_map_owned`): the clone is paid identically on
            // both sides of any A/B.
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("try_collect/youpipe_try_filter_owned", size),
                    data,
                    |data: Vec<u64>| {
                        black_box(
                            youpipe::pipe(data)
                                .try_map(|x: u64| -> Result<u64, &'static str> { Ok(x + 1) })
                                .filter(|&x: &u64| x % 3 == 0)
                                .map(|x| x * 2)
                                .try_collect()
                                .unwrap(),
                        );
                    },
                ),
                n,
            ))
            // rayon equivalent: Result-carrying chain collected into a Result —
            // the short-circuiting counterpart of youpipe's try_map/try_collect
            // (a plain map chain would give rayon a cheaper closure).
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("try_collect/rayon_try_map", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Result<Vec<u64>, &'static str> = data
                            .par_iter()
                            .map(|&x| -> Result<u64, &'static str> { Ok(x + 1) })
                            .map(|r| r.map(|x| x * 3))
                            .collect();
                        black_box(r.unwrap());
                    },
                ),
                n,
            ));
    }

    // ── sync_for_each ──
    // `for_each` exercises the sink-only hybrid dispatch path (`SinkStrategy`).
    // Mirrors the `sync_cpu_heavy` group but ends in `.for_each(..)` instead of
    // `.collect()`, so the comparison isolates the dispatch machinery (no
    // output buffer allocation / writes) and documents the ramp-up win from
    // sharing `hybrid_dispatch` with the collect path.
    // 1K / 100K anchors (10K midpoint dropped, same policy as the
    // `sync_cpu_heavy` group).
    for size in [1_000usize, 100_000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                // todo #40 A/B gate: declare keep-warm only on the tight-gap
                // (µs-batch) cell; see common::keep_warm_hint.
                tourbillon::bench_with_setup(
                    &common::id("sync_for_each/youpipe_cpu_heavy", size),
                    move || {
                        (
                            (0..n).collect::<Vec<u64>>(),
                            common::keep_warm_hint(size == 1_000),
                        )
                    },
                    |(data, _guard): &(Vec<u64>, Option<youpipe::KeepWarm>)| {
                        youpipe::pipe_ref(data)
                            .map(|&x| black_box(cpu_work(x)))
                            .for_each(|r| {
                                black_box(r);
                            });
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_for_each/rayon_cpu_heavy", size),
                    move || (0..n).collect::<Vec<u64>>(),
                    |data: &Vec<u64>| {
                        data.par_iter()
                            .map(|&x| black_box(cpu_work(x)))
                            .for_each(|r| {
                                black_box(r);
                            });
                    },
                ),
                n,
            ));
    }

    // ── sync_filter ──
    // Filter chains cannot use the index-based core (output cardinality is
    // unknown), so they exercise the merge path — historically a single
    // fork/join tree even for off-pool callers. Watch this group when touching
    // the filter dispatch (hybrid ramp-up for filter chains).
    // 1K / 100K anchors (10K midpoint dropped, same policy as the
    // `sync_cpu_heavy` group: the merge-tree cost is monotone in size).
    for size in [1_000usize, 100_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_filter/youpipe_filter_map", size),
                    data,
                    |data: &Vec<u64>| {
                        let r: Vec<u64> = youpipe::pipe_ref(data)
                            .map(|&x| x + 1)
                            .filter(|&x: &u64| x % 3 == 0)
                            .map(|x| x * 2)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            // Owned caliber: same chain over `pipe(data)`. The clone is
            // input-lifecycle cost paid identically on every side of an A/B; it
            // exercises the owned filter tree (`fused_filter_collect`), which is
            // a different implementation from the borrowed one.
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("sync_filter/youpipe_filter_map_owned", size),
                    data,
                    |data: Vec<u64>| {
                        let r: Vec<u64> = youpipe::pipe(data)
                            .map(|x| x + 1)
                            .filter(|&x: &u64| x % 3 == 0)
                            .map(|x| x * 2)
                            .collect();
                        black_box(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_filter/rayon_filter_map", size),
                    data,
                    |data: &Vec<u64>| {
                        black_box(
                            data.par_iter()
                                .map(|&x| x + 1)
                                .filter(|&x: &u64| x % 3 == 0)
                                .map(|x| x * 2)
                                .collect::<Vec<u64>>(),
                        );
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_filter/sequential", size),
                    data,
                    |data: &Vec<u64>| {
                        black_box(
                            data.iter()
                                .map(|&x| x + 1)
                                .filter(|&x: &u64| x % 3 == 0)
                                .map(|x| x * 2)
                                .collect::<Vec<u64>>(),
                        );
                    },
                ),
                n,
            ));
    }

    // ── filter_selectivity ──
    // Survival-rate shapes for the borrowed filter collect (the merge tree's
    // output-side cost scales with survivor count). Anchors the low/high ends
    // for selectivity-sensitive experiments (e.g. the count-then-place knob):
    // the keep50 midpoint interpolates between them and ~33% already exists
    // as `sync_filter`'s %3==0 row, so it was dropped from the grid. rayon
    // rows double as drift controls in same-binary knob A/Bs.
    for size in [10_000usize, 100_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        // (name, keep-rate) — `keep90` inverts the predicate so the chain
        // shape (map / filter / map) stays identical across rates.
        let shapes: [(&str, Pred); 2] = [
            ("keep10", |&x: &u64| x % 10 == 0),
            ("keep90", |&x: &u64| x % 10 != 0),
        ];
        for (name, keep) in shapes {
            builder = builder
                .bench(common::elements(
                    tourbillon::bench_with_setup(
                        &common::id(&format!("filter_selectivity/youpipe_{name}"), size),
                        data,
                        move |data: &Vec<u64>| {
                            let r: Vec<u64> = youpipe::pipe_ref(data)
                                .map(|&x| x + 1)
                                .filter(keep)
                                .map(|x| x * 2)
                                .collect();
                            black_box(r);
                        },
                    ),
                    n,
                ))
                .bench(common::elements(
                    tourbillon::bench_with_setup(
                        &common::id(&format!("filter_selectivity/rayon_{name}"), size),
                        data,
                        move |data: &Vec<u64>| {
                            black_box(
                                data.par_iter()
                                    .map(|&x| x + 1)
                                    .filter(keep)
                                    .map(|x| x * 2)
                                    .collect::<Vec<u64>>(),
                            );
                        },
                    ),
                    n,
                ));
        }
    }

    // ── sync_reduce ──
    // Reduce-terminal family: the `.map(f).sum()` shape (todo perf #3) across
    // borrowed/owned calibers, against rayon's `.map().sum()` and the old
    // materialize-then-sum path (`collect()` + serial fold) the reduce core
    // replaces. The map is the lightweight `x + 1` shape — where the removed
    // output-buffer cost dominates the story (cpu-heavy maps amortize it).
    // 1K / 1M anchors: setup-dominated vs memory-bandwidth-bound, mirroring
    // `sync_lightweight`'s span. The 10K/100K midpoints interpolate
    // monotonically (the old-vs-new gap only grows with size) and were
    // dropped to keep the full suite fast.
    for size in [1_000usize, 1_000_000] {
        let n = size as u64;
        let data = move || (0..n).collect::<Vec<u64>>();
        builder = builder
            // youpipe reduce core, borrowed input (warm slice — the
            // `sync_lightweight` caliber).
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_reduce/youpipe_sum_borrowed", size),
                    data,
                    |data: &Vec<u64>| {
                        let s: u64 = youpipe::pipe_ref(data)
                            .map(|&x| black_box(x.wrapping_add(1)))
                            .sum();
                        black_box(s);
                    },
                ),
                n,
            ))
            // youpipe reduce core, owned input (fresh clone — the owning-API
            // caliber; the clone is paid identically on every side of an A/B).
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("sync_reduce/youpipe_sum_owned", size),
                    data,
                    |data: Vec<u64>| {
                        let s: u64 = youpipe::pipe(data)
                            .map(|x| black_box(x.wrapping_add(1)))
                            .sum();
                        black_box(s);
                    },
                ),
                n,
            ))
            // The old path: materialize the whole output `Vec`, then fold it
            // serially — what `.sum()` used to require.
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_reduce/youpipe_collect_sum_borrowed", size),
                    data,
                    |data: &Vec<u64>| {
                        let v: Vec<u64> = youpipe::pipe_ref(data)
                            .map(|&x| black_box(x.wrapping_add(1)))
                            .collect();
                        let s: u64 = v.iter().sum();
                        black_box(s);
                    },
                ),
                n,
            ))
            // rayon cross-library anchor (doubles as the drift control).
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_reduce/rayon_sum", size),
                    data,
                    |data: &Vec<u64>| {
                        let s: u64 = data.par_iter().map(|&x| black_box(x.wrapping_add(1))).sum();
                        black_box(s);
                    },
                ),
                n,
            ))
            // sequential floor.
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_reduce/sequential_sum", size),
                    data,
                    |data: &Vec<u64>| {
                        let s: u64 = data.iter().map(|&x| black_box(x.wrapping_add(1))).sum();
                        black_box(s);
                    },
                ),
                n,
            ));
    }

    // ── sync_nested_on_pool ──
    // Nested fused terminals inside pool workers — the on-pool hybrid dispatch
    // path (`Stealing` latch: the calling worker drives the batch and waits by
    // stealing). Two regimes:
    //
    // - `nested_single`: one submitted job runs a nested `.collect()`; the other P-1 workers are
    //   idle/awake, so this isolates the batch ramp-up (how fast the pool distributes the injected
    //   chunks).
    // - `nested_saturated`: P concurrent submitted jobs each run a nested `.collect()` — every
    //   worker is a hybrid driver waiting on its own latch while stealing; the throughput regime
    //   for the stealing wait.
    //
    // The rayon rows run the same shape on a same-sized rayon pool
    // (`ThreadPool::spawn` + nested `par_iter`), the direct analogue of an
    // on-pool nested terminal.
    let threads = std::thread::available_parallelism().map_or(32, NonZeroUsize::get);
    for size in [1_000usize, 100_000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_nested_on_pool/youpipe_nested_single", size),
                    move || {
                        let pool = youpipe::ComputePool::new(threads);
                        (pool, Arc::new((0..n).collect::<Vec<u64>>()))
                    },
                    |(pool, data): &(youpipe::ComputePool, Arc<Vec<u64>>)| {
                        let (tx, rx) = std::sync::mpsc::channel();
                        let data = Arc::clone(data);
                        let p = pool.clone();
                        pool.submit(move || {
                            let r: Vec<u64> = youpipe::pipe_ref(data.as_slice())
                                .map(|&x| black_box(cpu_work(x)))
                                .with_compute_pool(p)
                                .collect();
                            tx.send(r).unwrap();
                        });
                        black_box(rx.recv().unwrap());
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_nested_on_pool/rayon_nested_single", size),
                    move || {
                        let pool = rayon::ThreadPoolBuilder::new()
                            .num_threads(threads)
                            .build()
                            .unwrap();
                        (pool, Arc::new((0..n).collect::<Vec<u64>>()))
                    },
                    |(pool, data): &(rayon::ThreadPool, Arc<Vec<u64>>)| {
                        let (tx, rx) = std::sync::mpsc::channel();
                        let data = Arc::clone(data);
                        pool.spawn(move || {
                            let r: Vec<u64> =
                                data.par_iter().map(|&x| black_box(cpu_work(x))).collect();
                            tx.send(r).unwrap();
                        });
                        black_box(rx.recv().unwrap());
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_nested_on_pool/youpipe_nested_saturated", size),
                    move || {
                        let pool = youpipe::ComputePool::new(threads);
                        (pool, Arc::new((0..n).collect::<Vec<u64>>()))
                    },
                    move |(pool, data): &(youpipe::ComputePool, Arc<Vec<u64>>)| {
                        let (tx, rx) = std::sync::mpsc::channel();
                        let jobs: Vec<_> = (0..threads)
                            .map(|_| {
                                let tx = tx.clone();
                                let data = Arc::clone(data);
                                let p = pool.clone();
                                move || {
                                    let r: Vec<u64> = youpipe::pipe_ref(data.as_slice())
                                        .map(|&x| black_box(cpu_work(x)))
                                        .with_compute_pool(p)
                                        .collect();
                                    tx.send(r).unwrap();
                                }
                            })
                            .collect();
                        pool.submit_batch(jobs);
                        drop(tx);
                        let mut last = Vec::new();
                        for _ in 0..threads {
                            last = rx.recv().unwrap();
                        }
                        black_box(last);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("sync_nested_on_pool/rayon_nested_saturated", size),
                    move || {
                        let pool = rayon::ThreadPoolBuilder::new()
                            .num_threads(threads)
                            .build()
                            .unwrap();
                        (pool, Arc::new((0..n).collect::<Vec<u64>>()))
                    },
                    move |(pool, data): &(rayon::ThreadPool, Arc<Vec<u64>>)| {
                        let (tx, rx) = std::sync::mpsc::channel();
                        for _ in 0..threads {
                            let tx = tx.clone();
                            let data = Arc::clone(data);
                            pool.spawn(move || {
                                let r: Vec<u64> =
                                    data.par_iter().map(|&x| black_box(cpu_work(x))).collect();
                                tx.send(r).unwrap();
                            });
                        }
                        drop(tx);
                        let mut last = Vec::new();
                        for _ in 0..threads {
                            last = rx.recv().unwrap();
                        }
                        black_box(last);
                    },
                ),
                n,
            ));
    }

    tourbillon::main_with(builder);
}
