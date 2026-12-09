//! Per-run setup-phase caliber for the streaming engine (`perrun-probe`).
//!
//! The phases are captured inside `exec_stream` (see [`youpipe::perrun_probe`])
//! and printed here as per-shape medians, so a setup proposal reads its own
//! row instead of re-instrumenting `Instant` probes:
//!
//! ```sh
//! cargo bench -p youpipe --bench perrun_setup --features perrun-probe
//! ```
//!
//! Reading the table: `setup` is the fixed per-run cost the attribution in
//! `docs/src/dev/benchmarks/streaming.md` ("Per-run fixed cost, 1K
//! re-attribution") splits up; `rings` and `jobs` are sub-phases of
//! `spawn_walk` (indented, do not add them to the total); `drain` is the
//! items' execution and scales with `n`. `wall` is measured here, outside the
//! probe, so `setup + drain` must land on it (a gap means the driver's own
//! work leaked into the timed region).
//!
//! Readings are same-session only: cross-process drift on these rows reaches
//! ±30 %. The capture adds 8 `Instant` reads per run (~0.1 % of a 1K run), and
//! compiles only under the feature, so a calibrated build is unaffected.

mod common;

use std::{
    hint::black_box as bb,
    sync::LazyLock,
    time::{Duration, Instant},
};

use youpipe::{
    CancellationToken, FenceMode,
    perrun_probe::{Phase, take_last_run},
    stream,
};

/// Never cancelled: `with_cancel` only forces the streaming topology (the
/// fused pass-through declines), it must not change the work done.
static CANCEL: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

/// Runs per cell, enough for a stable median at the µs scale and cheap enough
/// to keep the caliber at a few hundred ms.
const ROUNDS: usize = 200;

/// Size anchors: 1K is the setup-dominated tier the attribution covers, 4K
/// shows which phases scale with `n` (only `feeder_setup`'s job arm and
/// `drain` may).
const SIZES: [usize; 2] = [1_000, 4_000];

fn bump(x: u64) -> u64 {
    bb(x.wrapping_add(1))
}

/// Per-item CPU cost aligned with `mixed_load`'s `youpipe_stream_cpu` anchor
/// (50 mul-add rounds).
fn cpu_work(x: u64) -> u64 {
    let mut r = x;
    for _ in 0..50 {
        r = r.wrapping_mul(7).wrapping_add(13);
    }
    r
}

/// One streaming shape: row label plus its chain, forced onto the streaming
/// topology by the inert cancel token.
struct Shape {
    id: &'static str,
    run: fn(Vec<u64>),
}

const SHAPES: [Shape; 2] = [
    Shape {
        id: "single_unordered_cheap",
        run: |v| {
            bb(stream(v).with_cancel(CANCEL.clone()).stage(bump).run());
        },
    },
    Shape {
        id: "with_fence",
        run: |v| {
            bb(stream(v)
                .stage(|x: u64| bb(cpu_work(x)))
                .fence(FenceMode::Chunked(
                    std::num::NonZeroUsize::new(500).unwrap(),
                ))
                .stage(bump)
                .run());
        },
    },
];

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort_unstable();
    samples[samples.len() / 2]
}

/// One shape × size column.
struct Cell {
    /// Per-phase medians, in [`Phase::ALL`] order.
    phases: Vec<(Phase, Duration)>,
    /// Median of the per-run `setup` totals (not the sum of the medians).
    setup: Duration,
    /// Median wall clock measured by this driver, outside the probe.
    wall: Duration,
}

fn measure(shape: &Shape, n: usize) -> Cell {
    let mut runs = Vec::with_capacity(ROUNDS);
    let items: Vec<u64> = (0..n as u64).collect();
    for _ in 0..ROUNDS {
        // Input construction stays outside the timed region, as in the
        // `bench_with_setup_mut` rows.
        let input = items.clone();
        let start = Instant::now();
        (shape.run)(input);
        let wall = start.elapsed();
        runs.push((take_last_run().expect("probe captured no run"), wall));
    }
    let phases = Phase::ALL
        .iter()
        .map(|&phase| {
            (
                phase,
                median(runs.iter().map(|(p, _)| p.phase(phase)).collect()),
            )
        })
        .collect();
    let setup = median(runs.iter().map(|(p, _)| p.setup()).collect());
    let wall = median(runs.iter().map(|(_, wall)| *wall).collect());
    Cell {
        phases,
        setup,
        wall,
    }
}

fn main() {
    common::init();
    println!(
        "perrun_setup: {ROUNDS} rounds per cell, medians in us, {} workers",
        std::thread::available_parallelism().map_or(0, std::num::NonZeroUsize::get)
    );
    let cells: Vec<(String, Cell)> = SHAPES
        .iter()
        .flat_map(|shape| SIZES.map(|n| (shape, n)))
        .map(|(shape, n)| (common::id(shape.id, n), measure(shape, n)))
        .collect();

    print!("{:<20}", "phase");
    for (id, _) in &cells {
        print!(" {id:>24}");
    }
    println!();
    let us = |d: Duration| d.as_secs_f64() * 1e6;
    for index in 0..Phase::ALL.len() {
        print!("{:<20}", cells[0].1.phases[index].0.label());
        for (_, cell) in &cells {
            print!(" {:>24.3}", us(cell.phases[index].1));
        }
        println!();
    }
    print!("{:<20}", "setup");
    for (_, cell) in &cells {
        print!(" {:>24.3}", us(cell.setup));
    }
    println!();
    print!("{:<20}", "wall");
    for (_, cell) in &cells {
        print!(" {:>24.3}", us(cell.wall));
    }
    println!();
}
