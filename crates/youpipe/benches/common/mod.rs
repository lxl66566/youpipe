//! Shared harness setup for every youpipe bench target.
//!
//! tourbillon drives the measurement budget from the CLI (`--slice`,
//! `--precision`, `--min-samples`, `--max-time`): `cargo bench` runs the ±2 %
//! daily default, `cargo bench -- --precision 1` tightens a publish-grade read.
//! The 16-sample solo floor stops a bimodal body from settling on one mode with
//! four lucky samples; a mode that persists for a whole run is not salvageable
//! from the harness side (see `channel_bench`'s module docs).
//! Results are keyed by a fingerprint of the compiled bench binary, so an
//! unchanged tree renders the stored numbers (`cached`) instead of re-measuring,
//! and code changes are compared with `cargo bench -- --compare latest`.
//!
//! The allocator pin below changes the measured code path (allocator policy),
//! never the workload, and every side of an A/B runs it identically.

mod alloc;

use tourbillon::{AbPairSpec, BenchSpec, Throughput};

/// Canonical id for a criterion-style `<name>/<size>` row: a `size`-sliced
/// family keeps its rows adjacent in the report and filterable by name.
pub fn id(name: &str, size: impl std::fmt::Display) -> String {
    format!("{name}/{size}")
}

/// Per-iteration work volume carried by both registration forms.
// `perrun_setup` shares this module for the allocator pin but registers no
// tourbillon row, so the throughput helpers are unused in that one target.
#[allow(dead_code)]
pub trait ThroughputSpec {
    fn throughput(self, throughput: Throughput) -> Self;
}

impl ThroughputSpec for BenchSpec {
    fn throughput(self, throughput: Throughput) -> Self {
        self.throughput(throughput)
    }
}

impl ThroughputSpec for AbPairSpec {
    fn throughput(self, throughput: Throughput) -> Self {
        self.throughput(throughput)
    }
}

/// Declare the per-iteration work volume of a row.
#[allow(dead_code)]
pub fn elements<T: ThroughputSpec>(spec: T, n: u64) -> T {
    spec.throughput(Throughput::Elements(n))
}

/// Process-wide harness entry: pin the allocator before the first timed
/// allocation.
pub fn init() {
    alloc::pin_glibc_allocator();
}

/// Same-binary A/B gate for the caller-declared keep-warm hint (todo #40).
///
/// With `YOUPIPE_KEEPWARM_HINT=on` the driver plays the documented
/// batch-streaming producer: the bench setup holds
/// `ComputePool::global().keep_warm()` across the whole timed loop. The env
/// only toggles the declaration site (the established no-recompile rule for
/// scheduler-class A/B: `cargo bench -- --compare latest --worker-env
/// YOUPIPE_KEEPWARM_HINT=on --track-env YOUPIPE_KEEPWARM_HINT`); the guard code
/// is exactly what a user writes.
/// Call it only in the tight-gap (µs-batch) cells: the ms-cadence cells are
/// the documented wrong shape for the hint, and their staying flat with the
/// env on is the harness-scoping control of the #40 gate grid.
// `common` is included per bench target; only `sync_vs_rayon` and
// `mixed_load` carry keep-warm declaration sites today.
#[allow(dead_code)]
pub fn keep_warm_hint(arm: bool) -> Option<youpipe::KeepWarm> {
    if arm && std::env::var("YOUPIPE_KEEPWARM_HINT").as_deref() == Ok("on") {
        Some(youpipe::ComputePool::global().keep_warm())
    } else {
        None
    }
}
