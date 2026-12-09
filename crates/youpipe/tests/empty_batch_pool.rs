//! Empty batches run a terminal's identity path, so they must not resolve an
//! exec pool: `with_compute_workers` / `with_oversubscribe` acquire through
//! the process-wide recycling cache, and a pool acquired for zero items parks
//! a whole thread population (a cold-cache `ComputePool::new` spawns them).
//!
//! Own test binary with a worker count no sibling uses: the cache and its
//! clear count are process-global, so a shared size would make the count
//! order-dependent (same discipline as `tests/pool_cache.rs`).

use youpipe::{ComputePool, pipe, pipe_range, pipe_ref, scope};

/// Unique to this file (sibling test binaries use 2/4/5/6/8).
const SIZE: usize = 13;

/// Pools parked by the calls since the last clear. Every terminal below must
/// leave this at zero.
fn parked() -> usize {
    ComputePool::clear_cached_pools()
}

#[test]
fn empty_batch_acquires_no_pool() {
    let empty: Vec<u64> = Vec::new();
    let none: &[u64] = &[];

    // ── Pipe (owned) ──
    let sum = pipe(empty.clone()).with_compute_workers(SIZE).sum();
    assert_eq!(sum, 0);
    assert_eq!(parked(), 0, "Pipe::sum");
    let folded =
        pipe(empty.clone())
            .with_compute_workers(SIZE)
            .fold(7u64, |a, x| a + x, |a, b| a + b);
    assert_eq!(folded, 7);
    assert_eq!(parked(), 0, "Pipe::fold");
    let collected = pipe(empty.clone()).with_compute_workers(SIZE).collect();
    assert_eq!(collected.len(), 0);
    assert_eq!(parked(), 0, "Pipe::collect");
    let try_folded = pipe(empty.clone())
        .with_compute_workers(SIZE)
        .try_map(|x: u64| Ok::<u64, std::io::Error>(x))
        .try_fold(7u64, |a, x| a + x, |a, b| a + b);
    assert_eq!(try_folded.ok(), Some(7));
    assert_eq!(parked(), 0, "TryPipe::try_fold");

    // ── PipeRef (borrowed) ──
    assert_eq!(pipe_ref(none).with_compute_workers(SIZE).count(), 0);
    assert_eq!(parked(), 0, "PipeRef::count");
    assert_eq!(
        pipe_ref(none).with_compute_workers(SIZE).map(|&x| x).sum(),
        0
    );
    assert_eq!(parked(), 0, "PipeRef::sum");
    assert_eq!(
        pipe_ref(none)
            .with_compute_workers(SIZE)
            .fold(7u64, |a, &x| a + x, |a, b| a + b),
        7
    );
    assert_eq!(parked(), 0, "PipeRef::fold");
    assert_eq!(pipe_ref(none).with_compute_workers(SIZE).collect().len(), 0);
    assert_eq!(parked(), 0, "PipeRef::collect");
    pipe_ref(none).with_compute_workers(SIZE).for_each(|_| {});
    assert_eq!(parked(), 0, "PipeRef::for_each");
    let try_collected = pipe_ref(none)
        .with_compute_workers(SIZE)
        .try_map(|&x: &u64| Ok::<u64, std::io::Error>(x))
        .try_collect();
    assert!(try_collected.is_ok_and(|v| v.is_empty()));
    assert_eq!(parked(), 0, "TryPipeRef::try_collect");

    // ── ScopedPipe ──
    let scoped = scope(|s| s.pipe(empty.clone()).with_compute_workers(SIZE).sum());
    assert_eq!(scoped, 0);
    assert_eq!(parked(), 0, "ScopedPipe::sum");
    let scoped = scope(|s| s.pipe(empty.clone()).with_compute_workers(SIZE).collect());
    assert_eq!(scoped.len(), 0);
    assert_eq!(parked(), 0, "ScopedPipe::collect");

    // ── RangePipe (generated input) ──
    assert_eq!(
        pipe_range(0..0).with_compute_workers(SIZE).collect().len(),
        0
    );
    assert_eq!(parked(), 0, "RangePipe::collect");
}
