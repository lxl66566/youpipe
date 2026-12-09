//! Per-run setup-phase capture for the streaming engine (`perrun-probe`).
//!
//! Every capture point in `builder/typed/stream.rs` is `#[cfg]`-stripped
//! unless the `perrun-probe` feature is enabled, so the calibrated path pays
//! nothing in a normal build. With the feature on, `exec_stream` reads
//! `Instant` at each phase boundary (a dozen per single-stage run) and
//! accumulates them into a thread-local; [`take_last_run`] hands the last
//! completed run to the
//! driver (`cargo bench -p youpipe --bench perrun_setup --features
//! perrun-probe`).
//!
//! The phases are the ones attributed in
//! `docs/src/dev/benchmarks/streaming.md` "Per-run fixed cost, 1K
//! re-attribution".

use std::{
    cell::RefCell,
    time::{Duration, Instant},
};

/// A captured setup phase. [`Phase::RingConstruction`] and
/// [`Phase::JobSubmission`] run nested inside [`Phase::SpawnWalk`] and are
/// excluded from [`SetupPhases::setup`].
#[derive(Clone, Copy, Debug)]
pub enum Phase {
    /// `resolve_admission`: pool resolution and lease acquisition.
    Admission,
    /// First channel construction (feeder ring, or the mixed feeder channel).
    FeederRing,
    /// `feed_items`: the inline push loop or the feeder job submission.
    FeederSetup,
    /// The stage spawn walk: every stage's channel construction plus job
    /// submission, and the feeder/fence forwarder wiring.
    SpawnWalk,
    /// Channel constructions inside the spawn walk (subset of `SpawnWalk`).
    RingConstruction,
    /// `spawn_stage_jobs` submissions inside the spawn walk (subset of
    /// `SpawnWalk`). The feeder job's submission is counted in `FeederSetup`.
    JobSubmission,
    /// `StreamCtx` drop: pool clone and the unspent lease.
    Teardown,
    /// The collector drain, i.e. the items' execution. Not a fixed cost.
    Drain,
}

impl Phase {
    /// Every phase, in run order (nested phases after their parent).
    pub const ALL: [Self; Self::COUNT] = [
        Self::Admission,
        Self::FeederRing,
        Self::FeederSetup,
        Self::SpawnWalk,
        Self::RingConstruction,
        Self::JobSubmission,
        Self::Teardown,
        Self::Drain,
    ];
    /// Number of phases, i.e. the length of [`Phase::ALL`].
    pub const COUNT: usize = 8;

    /// Column label for the driver's table.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Admission => "admission",
            Self::FeederRing => "feeder_ring",
            Self::FeederSetup => "feeder_setup",
            Self::SpawnWalk => "spawn_walk",
            Self::RingConstruction => "  rings",
            Self::JobSubmission => "  jobs",
            Self::Teardown => "teardown",
            Self::Drain => "drain",
        }
    }

    /// Storage index; the declared order is the [`Phase::ALL`] order.
    fn index(self) -> usize {
        self as usize
    }

    fn slot(self, phases: &mut SetupPhases) -> &mut Duration {
        &mut phases.durations[self.index()]
    }
}

/// Phase durations of one streaming run.
#[derive(Clone, Copy, Debug, Default)]
pub struct SetupPhases {
    durations: [Duration; Phase::COUNT],
}

impl SetupPhases {
    #[must_use]
    pub fn phase(&self, phase: Phase) -> Duration {
        self.durations[phase.index()]
    }

    /// Fixed per-run setup: every phase except [`Phase::Drain`]. The rest of a
    /// run's wall clock is the items' execution, the caller's pipeline build,
    /// and the residual the phases do not cover.
    #[must_use]
    pub fn setup(&self) -> Duration {
        self.phase(Phase::Admission)
            + self.phase(Phase::FeederRing)
            + self.phase(Phase::FeederSetup)
            + self.phase(Phase::SpawnWalk)
            + self.phase(Phase::Teardown)
    }
}

struct Active {
    last: Instant,
    phases: SetupPhases,
}

thread_local! {
    static ACTIVE: RefCell<Option<Active>> = const { RefCell::new(None) };
    static LAST: RefCell<Option<SetupPhases>> = const { RefCell::new(None) };
}

/// Start capturing for the calling thread's current run.
pub(crate) fn begin() {
    ACTIVE.with(|a| {
        *a.borrow_mut() = Some(Active {
            last: Instant::now(),
            phases: SetupPhases::default(),
        });
    });
}

/// Close the current sequential phase: add the time since the previous mark.
pub(crate) fn mark(phase: Phase) {
    ACTIVE.with(|a| {
        let mut guard = a.borrow_mut();
        if let Some(active) = guard.as_mut() {
            let now = Instant::now();
            *phase.slot(&mut active.phases) += now.saturating_duration_since(active.last);
            active.last = now;
        }
    });
}

/// Add a nested phase to the run without advancing the enclosing sequential
/// phase.
pub(crate) fn since(phase: Phase, start: Instant) {
    ACTIVE.with(|a| {
        let mut guard = a.borrow_mut();
        if let Some(active) = guard.as_mut() {
            *phase.slot(&mut active.phases) += Instant::now().saturating_duration_since(start);
        }
    });
}

/// Publish the calling thread's finished run for [`take_last_run`].
pub(crate) fn finish() {
    ACTIVE.with(|a| {
        if let Some(active) = a.borrow_mut().take() {
            LAST.with(|l| *l.borrow_mut() = Some(active.phases));
        }
    });
}

/// Phases of the calling thread's last completed run.
#[must_use]
pub fn take_last_run() -> Option<SetupPhases> {
    LAST.with(|l| l.borrow_mut().take())
}
