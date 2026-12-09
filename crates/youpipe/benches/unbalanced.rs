mod common;

use std::{
    hint::black_box as bb,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use rayon::prelude::*;
use tourbillon::RegistryBuilder;
use youpipe::{ComputePool, Workload, pipe, pipe_ref, stream};

// ── Workload generators ──

/// CPU work with variable cost. `iterations` controls how much CPU time is
/// used. Min ~5 iterations, Max ~5000 iterations => 1000x spread.
/// The two task streams handed to the mixed `youpipe_stream` row.
type MixedTasks = (Vec<(u64, u32)>, Vec<(u64, u64)>);

fn cpu_work_variable(x: u64, iterations: u32) -> u64 {
    let mut r = x;
    for _ in 0..iterations {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

/// Simulated IO work: blocks for approximately `micros` microseconds.
///
/// Note: `thread::sleep` has a granularity of ~50 µs on Linux (CFS timer tick),
/// so `Duration::from_micros(1)` actually sleeps ~50 µs. This is **consistent**
/// across all frameworks (they all call the same `thread::sleep`), so relative
/// comparisons remain fair — but the absolute latency is higher than the
/// argument suggests.
fn io_work_variable(x: u64, micros: u64) -> u64 {
    if micros > 0 {
        std::thread::sleep(Duration::from_micros(micros));
    }
    x.wrapping_add(1)
}

/// Generate a skewed workload distribution: ~90% fast tasks, ~10% slow tasks.
/// Fast tasks: iterations/sleep at MIN level
/// Slow tasks: iterations/sleep at MAX level (100x+ the fast level)
/// This mimics real-world patterns where most items are quick but a few are
/// expensive.
fn generate_skewed_workload(size: usize) -> Vec<(u64, u32)> {
    let min_iters: u32 = 5;
    let max_iters: u32 = 5000; // 1000x spread
    let mut tasks = Vec::with_capacity(size);
    for i in 0..size {
        let is_slow = i % 10 == 0; // ~10% slow tasks
        let iters = if is_slow {
            max_iters
        } else {
            min_iters
        };
        tasks.push((i as u64, iters));
    }
    tasks
}

fn generate_skewed_io_workload(size: usize) -> Vec<(u64, u64)> {
    let min_micros: u64 = 1;
    let max_micros: u64 = 200; // 200x spread
    let mut tasks = Vec::with_capacity(size);
    for i in 0..size {
        let is_slow = i % 10 == 0;
        let micros = if is_slow {
            max_micros
        } else {
            min_micros
        };
        tasks.push((i as u64, micros));
    }
    tasks
}

/// Generate a log-uniform workload: task costs are uniformly distributed
/// on a log scale from min to max. This ensures fair, deterministic spread.
// The usize→f64 and f64→u32 conversions are inherently lossy but bounded:
// `size` is a bench batch size (≪ 2^53), and the exp() result is clamped
// into [min_iters, max_iters] right after the cast.
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn generate_log_uniform_workload(size: usize) -> Vec<(u64, u32)> {
    let min_iters: u32 = 5;
    let max_iters: u32 = 5000; // 1000x spread
    let mut tasks = Vec::with_capacity(size);
    for i in 0..size {
        // Deterministic: cycle through a range of iteration counts
        let t = i as f64 / size as f64;
        let log_min = f64::from(min_iters).ln();
        let log_max = f64::from(max_iters).ln();
        let iters = ((log_min + t * (log_max - log_min)).exp() as u32).max(min_iters);
        tasks.push((i as u64, iters));
    }
    tasks
}

// ── CPU unbalanced benchmarks ──

// ── Zstd-shaped workload helpers ──

/// Deterministic Box-Muller over an LCG — same construction as the /tmp repro
/// used during the 2026-09 experiment, so historical numbers remain
/// comparable. The seed is caller-supplied: heavy-tail results are
/// chunk-boundary lucky, so verdicts need the per-seed id grid below.
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn generate_lognormal_tasks(n: usize, sigma: f64, cap_bytes: f64, seed: u64) -> Vec<(u64, u32)> {
    const ITERS_PER_BYTE: usize = 32;
    let mut seed = seed;
    let mut next_f64 = || {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 11) as f64 / (1u64 << 53) as f64
    };
    (0..n)
        .map(|i| {
            let (u1, u2) = (next_f64().max(1e-12), next_f64());
            let z = (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos();
            let size = (9.0 + sigma * z).exp().clamp(256.0, cap_bytes) as usize;
            (i as u64, (size * ITERS_PER_BYTE) as u32)
        })
        .collect()
}

/// Historical repro seed — also the default of `ZSTD_SEED` on the example.
const ZSTD_SHAPE_SEED: u64 = 0x2545_f491_4f6c_dd1d;

/// Comma-separated env list (e.g. `ZSTD_SEEDS=1,2,3`). `None` when unset or
/// not fully parseable — a partially parsed list would silently shrink the
/// scan grid and produce empty A/B tables.
fn env_list<T: std::str::FromStr>(name: &str) -> Option<Vec<T>> {
    let list: Vec<T> = std::env::var(name)
        .ok()?
        .split(',')
        .map(|s| s.trim().parse())
        .collect::<Result<_, _>>()
        .ok()?;
    (!list.is_empty()).then_some(list)
}

#[allow(clippy::too_many_lines)]
fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();

    // ── CPU unbalanced: skewed (~90 % fast / ~10 % slow) ──
    //
    // 200 / 5000 anchors: tail-dominated vs work-contention regime.
    for size in [200, 5000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("cpu_unbalanced_skewed/youpipe_par_map", size),
                    move || generate_skewed_workload(size),
                    |tasks: &Vec<(u64, u32)>| {
                        let r = pipe_ref(tasks)
                            .with_workload(Workload::Unbalanced)
                            .map(|&(x, iters)| bb(cpu_work_variable(x, iters)))
                            .collect();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("cpu_unbalanced_skewed/rayon_par_iter", size),
                    move || generate_skewed_workload(size),
                    |tasks: &Vec<(u64, u32)>| {
                        let r: Vec<u64> = tasks
                            .par_iter()
                            .map(|&(x, iters)| bb(cpu_work_variable(x, iters)))
                            .collect();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("cpu_unbalanced_skewed/sequential", size),
                    move || generate_skewed_workload(size),
                    |tasks: &Vec<(u64, u32)>| {
                        let r: Vec<u64> = tasks
                            .iter()
                            .map(|&(x, iters)| bb(cpu_work_variable(x, iters)))
                            .collect();
                        bb(r);
                    },
                ),
                n,
            ));
    }

    // ── CPU unbalanced: log-uniform (same anchors) ──
    for size in [200, 5000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("cpu_unbalanced_log_uniform/youpipe_par_map", size),
                    move || generate_log_uniform_workload(size),
                    |tasks: &Vec<(u64, u32)>| {
                        let r = pipe_ref(tasks)
                            .with_workload(Workload::Unbalanced)
                            .map(|&(x, iters)| bb(cpu_work_variable(x, iters)))
                            .collect();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("cpu_unbalanced_log_uniform/rayon_par_iter", size),
                    move || generate_log_uniform_workload(size),
                    |tasks: &Vec<(u64, u32)>| {
                        let r: Vec<u64> = tasks
                            .par_iter()
                            .map(|&(x, iters)| bb(cpu_work_variable(x, iters)))
                            .collect();
                        bb(r);
                    },
                ),
                n,
            ));
    }

    // ── CPU unbalanced through the streaming engine (skewed tasks) ──
    for size in [200, 5000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("cpu_unbalanced_stream/youpipe_stream_unordered", size),
                    move || generate_skewed_workload(size),
                    |v: Vec<(u64, u32)>| {
                        let r = stream(v)
                            .stage(|(x, iters): (u64, u32)| bb(cpu_work_variable(x, iters)))
                            .run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("cpu_unbalanced_stream/youpipe_stream_ordered", size),
                    move || generate_skewed_workload(size),
                    |v: Vec<(u64, u32)>| {
                        let r = stream(v)
                            .stage(|(x, iters): (u64, u32)| bb(cpu_work_variable(x, iters)))
                            .ordered()
                            .run();
                        bb(r);
                    },
                ),
                n,
            ));
        let tasks = Arc::new(generate_skewed_workload(size));
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup(
                &common::id("cpu_unbalanced_stream/tokio_spawn_blocking", size),
                || tokio::runtime::Runtime::new().unwrap(),
                move |rt: &tokio::runtime::Runtime| {
                    rt.block_on(async {
                        let mut handles = Vec::with_capacity(tasks.len());
                        for &(x, iters) in tasks.iter() {
                            handles.push(tokio::task::spawn_blocking(move || {
                                bb(cpu_work_variable(x, iters))
                            }));
                        }
                        for h in handles {
                            bb(h.await.unwrap());
                        }
                    });
                },
            ),
            n,
        ));
    }

    // ── IO unbalanced (blocking sleeps) ──
    //
    // 100 / 1000 anchors (500 midpoint dropped — the sleep-bound regime
    // scales linearly, the midpoint adds ~10 s of wall time per variant).
    for size in [100, 1000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("io_unbalanced/youpipe_stream_unordered", size),
                    move || generate_skewed_io_workload(size),
                    |v: Vec<(u64, u64)>| {
                        let r = stream(v)
                            .stage(|(x, micros): (u64, u64)| bb(io_work_variable(x, micros)))
                            .run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup_mut(
                    &common::id("io_unbalanced/youpipe_stream_ordered", size),
                    move || generate_skewed_io_workload(size),
                    |v: Vec<(u64, u64)>| {
                        let r = stream(v)
                            .stage(|(x, micros): (u64, u64)| bb(io_work_variable(x, micros)))
                            .ordered()
                            .run();
                        bb(r);
                    },
                ),
                n,
            ));

        // Oversubscribed pool (512 threads, matching tokio's blocking pool
        // size): sleep-bound groups compare tokio_spawn_blocking's 512
        // threads against the default pool's n_cpus threads — without this
        // arm the comparison favours tokio by thread count alone.
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("io_unbalanced/youpipe_stream_oversub", size),
                move || (generate_skewed_io_workload(size), ComputePool::new(512)),
                |(v, pool): (Vec<(u64, u64)>, ComputePool)| {
                    let r = stream(v)
                        .with_compute_pool(pool)
                        .stage(|(x, micros): (u64, u64)| bb(io_work_variable(x, micros)))
                        .run();
                    bb(r);
                },
            ),
            n,
        ));

        let tasks = Arc::new(generate_skewed_io_workload(size));
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("io_unbalanced/tokio_spawn_blocking", size),
                    || tokio::runtime::Runtime::new().unwrap(),
                    move |rt: &tokio::runtime::Runtime| {
                        rt.block_on(async {
                            let mut handles = Vec::with_capacity(tasks.len());
                            for &(x, micros) in tasks.iter() {
                                handles.push(tokio::task::spawn_blocking(move || {
                                    bb(io_work_variable(x, micros))
                                }));
                            }
                            for h in handles {
                                bb(h.await.unwrap());
                            }
                        });
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("io_unbalanced/rayon_par_iter", size),
                    move || generate_skewed_io_workload(size),
                    |tasks: &Vec<(u64, u64)>| {
                        let r: Vec<u64> = tasks
                            .par_iter()
                            .map(|&(x, micros)| bb(io_work_variable(x, micros)))
                            .collect();
                        bb(r);
                    },
                ),
                n,
            ));
    }

    // ── Mixed CPU+IO unbalanced ──
    for size in [200, 1000] {
        let half = size / 2;
        let n = size as u64;

        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("mixed_cpu_io_unbalanced/youpipe_stream", size),
                move || {
                    (
                        generate_skewed_workload(half),
                        generate_skewed_io_workload(half),
                    )
                },
                |(cpu_tasks, io_tasks): MixedTasks| {
                    let cpu_results = stream(cpu_tasks)
                        .stage(|(x, iters): (u64, u32)| bb(cpu_work_variable(x, iters)))
                        .run();
                    let io_items: Vec<(u64, u64)> = cpu_results
                        .into_iter()
                        .zip(io_tasks.iter().map(|&(_, micros)| micros))
                        .collect();
                    let r = stream(io_items)
                        .stage(|(x, micros): (u64, u64)| bb(io_work_variable(x, micros)))
                        .run();
                    bb(r);
                },
            ),
            n,
        ));

        let cpu_tasks = Arc::new(generate_skewed_workload(size / 2));
        let io_tasks = Arc::new(generate_skewed_io_workload(size / 2));
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup(
                &common::id("mixed_cpu_io_unbalanced/tokio_mixed", size),
                || tokio::runtime::Runtime::new().unwrap(),
                move |rt: &tokio::runtime::Runtime| {
                    rt.block_on(async {
                        let mut cpu_handles = Vec::with_capacity(cpu_tasks.len());
                        for &(x, iters) in cpu_tasks.iter() {
                            cpu_handles.push(tokio::task::spawn_blocking(move || {
                                bb(cpu_work_variable(x, iters))
                            }));
                        }
                        let mut cpu_results = Vec::with_capacity(cpu_handles.len());
                        for h in cpu_handles {
                            cpu_results.push(h.await.unwrap());
                        }

                        let mut io_handles = Vec::with_capacity(io_tasks.len());
                        for (x, &(_, micros)) in cpu_results.into_iter().zip(io_tasks.iter()) {
                            io_handles.push(tokio::task::spawn_blocking(move || {
                                bb(io_work_variable(x, micros))
                            }));
                        }
                        for h in io_handles {
                            bb(h.await.unwrap());
                        }
                    });
                },
            ),
            n,
        ));
    }

    // ── Fused oversubscription: blocking-IO `for_each` with custom pool ──
    //
    // Simulates a mixed CPU+IO workload (read-compute-write per item) where each
    // leaf blocks on `thread::sleep`. The global pool (num_cpus threads) leaves
    // cores idle during IO stalls; an oversubscribed pool fills those gaps.
    let ncpus = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
    for size in [200u64, 1000] {
        builder = builder.bench(common::elements(
            tourbillon::bench_fn(
                &common::id("fused_oversubscribe/fused_global", size),
                move || {
                    let sum = Arc::new(AtomicU64::new(0));
                    let s = sum.clone();
                    pipe(0..size)
                        .with_workload(Workload::Unbalanced)
                        .for_each(move |i: u64| {
                            let micros = if i.is_multiple_of(10) {
                                2000
                            } else {
                                100
                            };
                            std::thread::sleep(Duration::from_micros(micros));
                            s.fetch_add(i, Ordering::Relaxed);
                        });
                    bb(sum.load(Ordering::Relaxed));
                },
            ),
            size,
        ));

        // Oversubscribed: 2× num_cpus threads (pre-created pool — fastest).
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup(
                &common::id("fused_oversubscribe/fused_oversub_2x", size),
                move || ComputePool::new(ncpus * 2),
                move |pool: &ComputePool| {
                    let sum = Arc::new(AtomicU64::new(0));
                    let s = sum.clone();
                    pipe(0..size)
                        .with_compute_pool(pool.clone())
                        .with_workload(Workload::Unbalanced)
                        .for_each(move |i: u64| {
                            let micros = if i.is_multiple_of(10) {
                                2000
                            } else {
                                100
                            };
                            std::thread::sleep(Duration::from_micros(micros));
                            s.fetch_add(i, Ordering::Relaxed);
                        });
                    bb(sum.load(Ordering::Relaxed));
                },
            ),
            size,
        ));

        // Oversubscribed via the convenience method (transient pool per call).
        // Demonstrates the ~ms pool construction overhead vs pre-created pool.
        builder = builder.bench(common::elements(
            tourbillon::bench_fn(
                &common::id("fused_oversubscribe/fused_oversub_2x_transient", size),
                move || {
                    let sum = Arc::new(AtomicU64::new(0));
                    let s = sum.clone();
                    pipe(0..size)
                        .with_oversubscribe(2)
                        .with_workload(Workload::Unbalanced)
                        .for_each(move |i: u64| {
                            let micros = if i.is_multiple_of(10) {
                                2000
                            } else {
                                100
                            };
                            std::thread::sleep(Duration::from_micros(micros));
                            s.fetch_add(i, Ordering::Relaxed);
                        });
                    bb(sum.load(Ordering::Relaxed));
                },
            ),
            size,
        ));

        // Oversubscribed: 4× num_cpus threads.
        builder = builder
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("fused_oversubscribe/fused_oversub_4x", size),
                    move || ComputePool::new(ncpus * 4),
                    move |pool: &ComputePool| {
                        let sum = Arc::new(AtomicU64::new(0));
                        let s = sum.clone();
                        pipe(0..size)
                            .with_compute_pool(pool.clone())
                            .with_workload(Workload::Unbalanced)
                            .for_each(move |i: u64| {
                                let micros = if i.is_multiple_of(10) {
                                    2000
                                } else {
                                    100
                                };
                                std::thread::sleep(Duration::from_micros(micros));
                                s.fetch_add(i, Ordering::Relaxed);
                            });
                        bb(sum.load(Ordering::Relaxed));
                    },
                ),
                size,
            ))
            // rayon reference (global pool, num_cpus threads).
            .bench(common::elements(
                tourbillon::bench_fn(
                    &common::id("fused_oversubscribe/rayon_global", size),
                    move || {
                        let sum = Arc::new(AtomicU64::new(0));
                        let s = sum.clone();
                        (0..size).into_par_iter().for_each(move |i: u64| {
                            let micros = if i.is_multiple_of(10) {
                                2000
                            } else {
                                100
                            };
                            std::thread::sleep(Duration::from_micros(micros));
                            s.fetch_add(i, Ordering::Relaxed);
                        });
                        bb(sum.load(Ordering::Relaxed));
                    },
                ),
                size,
            ));
    }

    // ── Zstd-shaped expensive-item benchmarks ──
    //
    // Reproduces the "compress many differently-sized files" regime that the
    // cheap-item groups above cannot see: per-item cost of µs~ms spread over a
    // lognormal size distribution (~3 ns/byte, zstd magnitude), runtime iters so
    // LLVM cannot fold the work. This family is the acceptance gate for any
    // future scheduler change that claims to close the rayon gap on expensive
    // unbalanced batches (see docs/src/dev/scheduler.md "flat top-level
    // dispatch" for the 2026-09 experiment this was distilled from).
    //
    // `ZSTD_SHAPE_NS` / `ZSTD_SEEDS` (comma lists) expand the id grid for
    // slack-tier boundary scans: heavy-tail wall time is chunk-boundary
    // lucky, so ids carry `_n<n>_s<seed>` suffixes and every A/B side sees
    // the identical task set per seed. Unset -> the historical single-seed
    // n=2000 ids. The grid is part of the registration, so both sides of a
    // `--compare` must run with the same env.
    let ns: Vec<usize> = env_list("ZSTD_SHAPE_NS").unwrap_or_else(|| vec![2000]);
    let seeds: Vec<u64> = env_list("ZSTD_SEEDS").unwrap_or_else(|| vec![ZSTD_SHAPE_SEED]);
    let default_grid = ns == [2000] && seeds == [ZSTD_SHAPE_SEED];
    for (shape, sigma, cap) in [
        ("heavy_tail", 1.5, 2.0 * 1024.0 * 1024.0),
        ("capped", 1.5, 256.0 * 1024.0),
        ("uniform", 0.0, 2.0 * 1024.0 * 1024.0),
    ] {
        for &n in &ns {
            for &seed in &seeds {
                let tasks = generate_lognormal_tasks(n, sigma, cap, seed);
                let id = if default_grid {
                    shape.to_string()
                } else {
                    format!("{shape}_n{n}_s{seed}")
                };
                let elements = tasks.len() as u64;
                builder = builder
                    .bench(common::elements(
                        tourbillon::bench_with_setup(
                            &format!("zstd_shape/youpipe_unbalanced/{id}"),
                            move || generate_lognormal_tasks(n, sigma, cap, seed),
                            |tasks: &Vec<(u64, u32)>| {
                                let r = pipe_ref(tasks)
                                    .with_workload(Workload::Unbalanced)
                                    .map(|&(x, iters)| bb(cpu_work_variable(x, iters)))
                                    .collect();
                                bb(r);
                            },
                        ),
                        elements,
                    ))
                    .bench(common::elements(
                        tourbillon::bench_with_setup(
                            &format!("zstd_shape/rayon_par_iter/{id}"),
                            move || generate_lognormal_tasks(n, sigma, cap, seed),
                            |tasks: &Vec<(u64, u32)>| {
                                let r: Vec<u64> = tasks
                                    .par_iter()
                                    .map(|&(x, iters)| bb(cpu_work_variable(x, iters)))
                                    .collect();
                                bb(r);
                            },
                        ),
                        elements,
                    ));
            }
        }
    }

    tourbillon::main_with(builder);
}
