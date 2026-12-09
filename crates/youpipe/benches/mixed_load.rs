//! Mixed-load ceiling: the streaming engine's CPU stages against
//! `tokio::task::spawn_blocking` and rayon on the same item stream.

mod common;

use std::hint::black_box as bb;

use rayon::prelude::*;
use tourbillon::RegistryBuilder;
use youpipe::stream;

fn cpu_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..50 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

/// Entry input with the keep-warm declaration held alongside it (todo #40):
/// the guard arms the pool for the whole timed loop, so it belongs to the
/// entry setup. The per-execution clone carries the payload only — re-arming
/// per iteration would time a declaration the run does not perform.
struct WarmInput {
    items: Vec<u64>,
    // Held, never read: dropping it disarms the hint.
    _guard: Option<youpipe::KeepWarm>,
}

impl Clone for WarmInput {
    fn clone(&self) -> Self {
        Self {
            items: self.items.clone(),
            _guard: None,
        }
    }
}

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    // 1K / 100K anchors, aligned with `async_vs_tokio` so the streaming-CPU
    // story reads off one consistent size axis across both benches. This
    // group doubles as the pure-rayon control (`rayon_par_iter` touches none
    // of youpipe's code) for detecting environment drift in full-suite runs.
    for size in [1_000usize, 100_000] {
        let n = size as u64;
        builder = builder
            .bench(common::elements(
                // todo #40 A/B gate: declare keep-warm only on the tight-gap
                // (µs-batch) cell; see common::keep_warm_hint. `stream` with
                // no custom pool dispatches its sync stages on the global
                // compute pool, so the guard covers this run's dispatch. The
                // guard lives in the entry's setup, i.e. across the whole
                // timed loop. The engine takes ownership, so the harness hands
                // the body a fresh clone per execution (`bench_with_setup_mut`)
                // and reports its share instead of hiding a body-side clone in
                // the timed region.
                tourbillon::bench_with_setup_mut(
                    &common::id("mixed_load/youpipe_stream_cpu", size),
                    move || WarmInput {
                        items: (0..n).collect::<Vec<u64>>(),
                        _guard: common::keep_warm_hint(size == 1_000),
                    },
                    |input: WarmInput| {
                        let r = stream(input.items).stage(|x: u64| bb(cpu_work(x))).run();
                        bb(r);
                    },
                ),
                n,
            ))
            .bench(common::elements(
                tourbillon::bench_with_setup(
                    &common::id("mixed_load/tokio_spawn_blocking_cpu", size),
                    || tokio::runtime::Runtime::new().unwrap(),
                    move |rt: &tokio::runtime::Runtime| {
                        rt.block_on(async {
                            let mut handles = Vec::with_capacity(size);
                            for i in 0..n {
                                handles.push(tokio::task::spawn_blocking(move || bb(cpu_work(i))));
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
                    &common::id("mixed_load/rayon_par_iter", size),
                    move || (0..n).collect::<Vec<u64>>(),
                    |data: &Vec<u64>| {
                        let r: Vec<u64> = data.par_iter().map(|&x| bb(cpu_work(x))).collect();
                        bb(r);
                    },
                ),
                n,
            ));
    }
    tourbillon::main_with(builder);
}
