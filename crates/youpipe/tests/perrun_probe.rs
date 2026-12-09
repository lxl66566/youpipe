//! The `perrun-probe` capture covers a streaming run end to end.
//!
//! The phase table is binary output, so this only pins the wiring: a run
//! publishes exactly the phases the attribution reads, and the empty-input
//! fast path (which never enters `exec_stream`) publishes nothing instead of
//! zero rows.

#![cfg(feature = "perrun-probe")]

use std::sync::LazyLock;

use youpipe::{
    CancellationToken,
    perrun_probe::{Phase, take_last_run},
    stream,
};

/// Never cancelled: `with_cancel` only forces the streaming topology (the
/// fused pass-through declines), it must not change the work done.
static CANCEL: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

fn forced_streaming(items: Vec<u64>) -> usize {
    stream(items)
        .with_cancel(CANCEL.clone())
        .stage(|x: u64| x.wrapping_add(1))
        .run()
        .len()
}

#[test]
fn streaming_run_captures_the_setup_phases() {
    assert_eq!(forced_streaming((0..1_000).collect()), 1_000);
    let phases = take_last_run().expect("probe captured no run");
    // The fixed-cost phases plus the drain; the exact split is machine
    // dependent, only presence is contractual.
    for phase in [
        Phase::Admission,
        Phase::FeederRing,
        Phase::FeederSetup,
        Phase::SpawnWalk,
        Phase::RingConstruction,
        Phase::JobSubmission,
        Phase::Teardown,
        Phase::Drain,
    ] {
        assert!(phases.phase(phase) > std::time::Duration::ZERO, "{phase:?}");
    }
    assert!(phases.setup() > std::time::Duration::ZERO);
}

#[test]
fn empty_input_publishes_no_run() {
    assert_eq!(forced_streaming(Vec::new()), 0);
    assert!(take_last_run().is_none());
}
