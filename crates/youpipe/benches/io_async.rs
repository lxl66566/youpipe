//! IO / mixed(CPU+IO) / mixed(sync+async) streaming benchmarks.
//!
//! Unlike `unbalanced.rs` (which simulates IO with blocking
//! `std::thread::sleep`), this bench simulates **truly async** IO with
//! `tokio::time::sleep` — a wait that *yields* the OS thread back to the
//! runtime. That is the regime where M:N async concurrency beats the
//! blocking-thread-per-core model: `io_concurrency` concurrent waits can be
//! multiplexed over `async_workers` threads, whereas a blocking wait stalls
//! its thread and caps concurrency at the thread count.
//!
//! Groups:
//! * `io_async_pure` — single IO stage. Compares youpipe `stream(..).stage_async(..).run()` (M:N
//!   concurrency) vs blocking approaches vs tokio-native async.
//! * `io_async_mixed` — CPU stage (sync) -> IO stage (async). Compares youpipe's mixed sync+async
//!   chain vs the all-blocking sync chain vs tokio.

mod common;

use std::{hint::black_box as bb, sync::Arc, time::Duration};

use tourbillon::RegistryBuilder;

/// One item of the mixed CPU+IO shapes.
type MixedItem = ((u64, u32), Duration);
use youpipe::{PipelineConfig, TokioPool, stream};

/// CPU work, variable cost controlled by `iters`.
fn cpu_work(x: u64, iters: u32) -> u64 {
    let mut r = x;
    for _ in 0..iters {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

/// Blocking IO wait (stalls the OS thread).
fn blocking_io(x: u64, dur: Duration) -> u64 {
    if !dur.is_zero() {
        std::thread::sleep(dur);
    }
    x.wrapping_add(1)
}

/// Async IO wait (yields the OS thread back to the runtime).
async fn async_io(x: u64, dur: Duration) -> u64 {
    if !dur.is_zero() {
        tokio::time::sleep(dur).await;
    }
    x.wrapping_add(1)
}

/// Skewed IO latency: ~90% at `BASE`, ~10% at `BASE * 8` (realistic
/// network/disk tail latency). Returns `(value, latency)`.
///
/// `BASE` is deliberately ≥ the tokio coarse-timer granularity (~1 ms): sub-ms
/// `tokio::time::sleep` durations round up to ~1 ms, which would make the bench
/// measure timer overhead rather than real async concurrency. With ms-scale
/// latencies the comparison is honest and the M:N advantage is measurable.
fn skewed_io(size: usize) -> Vec<(u64, Duration)> {
    const BASE_MS: u64 = 1;
    let base = Duration::from_millis(BASE_MS);
    let tail = Duration::from_millis(BASE_MS * 8);
    (0..size)
        .map(|i| {
            let dur = if i % 10 == 0 {
                tail
            } else {
                base
            };
            (i as u64, dur)
        })
        .collect()
}

/// Skewed CPU cost: ~90% fast (5 iters), ~10% slow (5000 iters).
fn skewed_cpu(size: usize) -> Vec<(u64, u32)> {
    let min_iters: u32 = 5;
    let max_iters: u32 = 5000;
    (0..size)
        .map(|i| {
            let iters = if i % 10 == 0 {
                max_iters
            } else {
                min_iters
            };
            (i as u64, iters)
        })
        .collect()
}

fn num_cpus() -> usize {
    std::thread::available_parallelism().map_or(4, std::num::NonZero::get)
}

// ── Pure IO: async (yielding) vs blocking ──

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();

    // ── Pure IO: async (yielding) vs blocking ──
    //
    // 200 anchors the latency-dominated regime (<= 1 item per consumer at
    // io_concurrency 512); 2000 adds a steady-state row where each consumer
    // task processes several items — the regime the async consumers'
    // burst-drain recv loop targets. The 500 midpoint sits in the same
    // latency regime as 200 and interpolates monotonically to 2000, so it
    // was dropped from the grid.
    for size in [200_usize, 2000] {
        let n = size as u64;
        let tasks = skewed_io(size);

        // youpipe run_async: M:N concurrency via the async runtime. The async
        // pool is built once per entry and reused across iterations (runtime
        // creation is ~ms and would otherwise dominate smaller sizes).
        let tasks_any = tasks.clone();
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("io_async_pure/youpipe_async", size),
                move || {
                    let pool = TokioPool::build(num_cpus()).expect("async runtime");
                    (tasks_any.clone(), pool)
                },
                |(v, pool): (Vec<(u64, Duration)>, TokioPool)| {
                    let r = stream(v)
                        .with_config(PipelineConfig::default().with_io_concurrency(512))
                        .with_async_pool(pool)
                        .stage_async(
                            |(x, dur): (u64, Duration)| async move { async_io(x, dur).await },
                        )
                        .run();
                    bb(r);
                },
            ),
            n,
        ));

        // youpipe sync stream: blocking sleep on the compute pool (N threads).
        // The engine takes ownership, so the per-execution clone is the
        // harness's (`bench_with_setup_mut`) and its share is reported.
        let tasks_any = tasks.clone();
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("io_async_pure/youpipe_blocking", size),
                move || tasks_any.clone(),
                |v: Vec<(u64, Duration)>| {
                    let r = stream(v)
                        .stage(|(x, dur): (u64, Duration)| bb(blocking_io(x, dur)))
                        .run();
                    bb(r);
                },
            ),
            n,
        ));

        // youpipe sync stream with oversubscribed pool (512 threads). This
        // matches tokio's spawn_blocking pool size, giving a fair comparison
        // for the "blocking IO on sync stages" use case. It demonstrates
        // `with_compute_pool` — the fix for the `youpipe_blocking` gap.
        let tasks_over = tasks.clone();
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("io_async_pure/youpipe_blocking_oversub", size),
                move || (tasks_over.clone(), youpipe::ComputePool::new(512)),
                |(v, pool): (Vec<(u64, Duration)>, youpipe::ComputePool)| {
                    let r = stream(v)
                        .with_compute_pool(pool)
                        .stage(|(x, dur): (u64, Duration)| bb(blocking_io(x, dur)))
                        .run();
                    bb(r);
                },
            ),
            n,
        ));

        // tokio-native async: spawn one task per item (async sleep). This is
        // the async ceiling — unbounded concurrency with no channel handoff.
        let tasks_ro = Arc::new(tasks.clone());
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup(
                &common::id("io_async_pure/tokio_async_native", size),
                || tokio::runtime::Runtime::new().unwrap(),
                move |rt: &tokio::runtime::Runtime| {
                    rt.block_on(async {
                        let mut handles = Vec::with_capacity(tasks_ro.len());
                        for &(x, dur) in tasks_ro.iter() {
                            handles.push(tokio::spawn(async move { bb(async_io(x, dur).await) }));
                        }
                        for h in handles {
                            bb(h.await.unwrap());
                        }
                    });
                },
            ),
            n,
        ));

        // tokio spawn_blocking: blocking sleep on tokio's blocking pool.
        let tasks_ro = Arc::new(tasks.clone());
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup(
                &common::id("io_async_pure/tokio_spawn_blocking", size),
                || tokio::runtime::Runtime::new().unwrap(),
                move |rt: &tokio::runtime::Runtime| {
                    rt.block_on(async {
                        let mut handles = Vec::with_capacity(tasks_ro.len());
                        for &(x, dur) in tasks_ro.iter() {
                            handles
                                .push(tokio::task::spawn_blocking(move || bb(blocking_io(x, dur))));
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

    // ── Mixed CPU (sync) + IO (async vs blocking) ──
    //
    // Each item is `((value, cpu_iters), io_micros)`: the CPU stage computes
    // `cpu_work(value, cpu_iters)` and threads `io_micros` along; the IO stage
    // then waits `io_micros`.
    for size in [200_usize, 2000] {
        let n = size as u64;
        let items: Vec<MixedItem> = skewed_cpu(size)
            .into_iter()
            .zip(skewed_io(size).into_iter().map(|(_, d)| d))
            .collect();

        // youpipe run_mixed_async: sync CPU on compute pool → async IO on the
        // async runtime (overlapping stages).
        let items_any = items.clone();
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("io_async_mixed/youpipe_mixed_async", size),
                move || {
                    let pool = TokioPool::build(num_cpus()).expect("async runtime");
                    (items_any.clone(), pool)
                },
                |(v, pool): (Vec<MixedItem>, TokioPool)| {
                    let r = stream(v)
                        .with_config(PipelineConfig::default().with_io_concurrency(512))
                        .with_async_pool(pool)
                        .stage(|((x, iters), dur): ((u64, u32), Duration)| {
                            (bb(cpu_work(x, iters)), dur)
                        })
                        .stage_async(|(val, dur): (u64, Duration)| async move {
                            async_io(val, dur).await
                        })
                        .run();
                    bb(r);
                },
            ),
            n,
        ));

        // youpipe run_multi_stage: both stages blocking on the compute pool
        // (the previous all-sync baseline).
        let items_any = items.clone();
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup_mut(
                &common::id("io_async_mixed/youpipe_mixed_blocking", size),
                move || items_any.clone(),
                |v: Vec<MixedItem>| {
                    let r = stream(v)
                        .stage(|((x, iters), dur): ((u64, u32), Duration)| {
                            (bb(cpu_work(x, iters)), dur)
                        })
                        .stage(|(val, dur): (u64, Duration)| bb(blocking_io(val, dur)))
                        .run();
                    bb(r);
                },
            ),
            n,
        ));

        // tokio mixed: spawn_blocking for both CPU and blocking-IO stages.
        let items_ro = Arc::new(items.clone());
        builder = builder.bench(common::elements(
            tourbillon::bench_with_setup(
                &common::id("io_async_mixed/tokio_mixed_blocking", size),
                || tokio::runtime::Runtime::new().unwrap(),
                move |rt: &tokio::runtime::Runtime| {
                    rt.block_on(async {
                        let mut cpu_handles = Vec::with_capacity(items_ro.len());
                        for &((x, iters), dur) in items_ro.iter() {
                            cpu_handles.push(tokio::task::spawn_blocking(move || {
                                (bb(cpu_work(x, iters)), dur)
                            }));
                        }
                        let mut cpu_results = Vec::with_capacity(cpu_handles.len());
                        for h in cpu_handles {
                            cpu_results.push(h.await.unwrap());
                        }
                        let mut io_handles = Vec::with_capacity(cpu_results.len());
                        for (val, dur) in cpu_results {
                            io_handles.push(tokio::task::spawn_blocking(move || {
                                bb(blocking_io(val, dur))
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

    tourbillon::main_with(builder);
}
