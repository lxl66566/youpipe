//! Bounded-channel throughput: the inter-stage handoff and terminal-collector
//! calibers against crossbeam and std.
//!
//! Every row runs the same two-thread shape: one producer sends `size` items,
//! one consumer counts recvs until the sender drops.
//!
//! The two-thread shape is placement-sensitive (docs/src/dev/benchmarks/README.md
//! "Measurement hygiene"): on a wide CPU set a whole run can sit in the slow
//! mode, which the 16-sample solo floor cannot fix. Pin the process to two CPUs
//! (`taskset -c 1,2`) and three draws agree: `youpipe_mpsc/100000`
//! 1.21/1.20/1.21 ms, `std_mpsc_bounded/100000` 1.09/1.07/1.04 ms,
//! `youpipe_mpmc/100000` 1.02/0.92/1.04 ms; the same rows on a 31-CPU set read
//! 1.61/10.45/2.15 ms, 2.33/2.99/1.22 ms and 1.02/1.48/0.97 ms. The `powersave`
//! → `performance` governor change made no difference. `perf/bench-suite/bench-full.sh`
//! pins this target; a direct `cargo bench --bench channel_bench` must do the
//! same. Head-to-head `ab_pair`s were tried before the pinning fix and
//! falsified (the two arms' scheduler state was asymmetric, +16…+102 % phantom
//! regressions); retry only under the pinned invocation.

mod common;

use std::hint::black_box;

use tourbillon::RegistryBuilder;

/// Canonical two-thread throughput shape shared by every row: one producer
/// sends `size` items, one consumer counts recvs until the senders drop.
///
/// Macro, not a generic helper: the impls expose no common send/recv trait
/// (youpipe returns `ChannelError`, std/crossbeam their own error types), so
/// monomorphization would need a per-row adapter trait costing more code than
/// the four duplicated lines it removes.
macro_rules! row {
    ($name:literal, $size:expr, $mk:expr) => {
        tourbillon::bench_fn(&common::id($name, $size), move || {
            let (tx, rx) = $mk();
            let producer = std::thread::spawn(move || {
                for i in 0..$size {
                    tx.send(i).unwrap();
                }
                // tx drops here: closing the channel terminates the consumer.
            });
            let consumer = std::thread::spawn(move || {
                let mut count = 0u64;
                while rx.recv().is_ok() {
                    count += 1;
                }
                count
            });
            producer.join().unwrap();
            let count = consumer.join().unwrap();
            assert_eq!(count, $size);
            black_box(count);
        })
    };
}

fn main() {
    common::init();
    let mut builder = RegistryBuilder::new();
    for size in [10_000_u64, 100_000_u64] {
        let rows = [
            // Inter-stage handoff caliber: bounded MPMC (crossfire mpmc::Array).
            row!("channel_throughput/youpipe_mpmc", size, || {
                youpipe::channel::<u64>(256)
            }),
            // Terminal-collector caliber: bounded MPSC — the recv side skips
            // the MPMC CAS (see handoff/channel.rs "MPSC section").
            row!("channel_throughput/youpipe_mpsc", size, || {
                youpipe::handoff::mpsc_channel::<u64>(256)
            }),
            row!("channel_throughput/crossbeam_bounded", size, || {
                crossbeam_channel::bounded::<u64>(256)
            }),
            // std baselines: the bounded sync_channel is the comparable row;
            // the unbounded channel skips capacity accounting entirely and is
            // kept only to preserve the historical reference point.
            row!("channel_throughput/std_mpsc_bounded", size, || {
                std::sync::mpsc::sync_channel::<u64>(256)
            }),
            row!("channel_throughput/std_mpsc_unbounded", size, || {
                std::sync::mpsc::channel::<u64>()
            }),
        ];
        for spec in rows {
            builder = builder.bench(common::elements(spec, size));
        }
    }
    tourbillon::main_with(builder);
}
