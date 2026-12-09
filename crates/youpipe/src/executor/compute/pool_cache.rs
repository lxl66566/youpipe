//! Process-wide recycling cache for pools created by
//! [`ComputePool::new`](super::ComputePool::new).
//!
//! Every fused terminal with a non-default worker budget
//! (`with_compute_workers(n ≠ ncpus)` / `with_oversubscribe(f)`) resolves to
//! a transient pool built inside the terminal call. Building a pool costs
//! thread spawn + priming, joining it another round of futex waits — ~15 µs
//! per worker per run (measured, `pool_reuse` bench / dev/scheduler.md
//! "Transient pool recycling"), which in tight loops dwarfs the actual work.
//! This cache parks dropped pools keyed by worker count and hands them back
//! on the next `new` of the same size, turning the second and later runs
//! into an `Arc` clone.
//!
//! Trade-off (deliberate: simple-and-predictable over idle reaping): a
//! dropped pool's threads stay alive (parked) until eviction or
//! [`ComputePool::clear_cached_pools`](super::ComputePool::clear_cached_pools).
//! Idle-timeout reaping was rejected — a timer per pool makes thread counts
//! nondeterministic and the failure mode (user believes the pool is gone)
//! *less* predictable, not more. The auditable invariant instead: the cache
//! holds at most [`CACHE_CAPACITY`] pools; everything evicted, cleared, or
//! built through `new_pinned` joins for real.
//!
//! Bypassed by `new_pinned` (pinned workers hold scarce CPU placement —
//! silently keeping them alive after drop would be a footgun) and by the
//! global pool (already process-lifetime).
//!
//! The LRU and its lock discipline live in [`crate::parked`]; this module owns
//! the key, the capacity and the `ComputePool` instantiation.

use std::sync::OnceLock;

use youpipe_sys::Mutex;

use super::ComputePool;
use crate::parked::{ParkedLru, acquire_from, clear_from};

/// Cached worker-count combinations. Small on purpose: the dominant shapes
/// are one or two alternating configs; each extra slot trades resident
/// parked threads for fewer spawn/join storms when more configs alternate.
const CACHE_CAPACITY: usize = 4;

static CACHE: OnceLock<Mutex<ParkedLru<ComputePool>>> = OnceLock::new();

/// The process-wide cache. `OnceLock` stays `std`: its initializer cannot
/// panic, so no other thread can observe a half-initialized slot, and loom
/// does not model one-shot initialization (each model builds its own cache).
fn cache() -> &'static Mutex<ParkedLru<ComputePool>> {
    CACHE.get_or_init(|| Mutex::new(ParkedLru::new(CACHE_CAPACITY)))
}

/// Return a pool with exactly `workers` worker threads, reusing a parked one
/// when the (clamped) size matches. Worker count is the whole key: two
/// configs that resolve to the same size legitimately share a pool — a pool
/// is a generic job executor, exactly like a pre-created pool shared via
/// `with_compute_pool`.
pub(super) fn acquire(workers: usize) -> ComputePool {
    let key = workers.clamp(1, crate::MAX_COMPUTE_WORKERS);
    // `ComputePool::build` cannot fail; `Infallible` states that in the type.
    let Ok(pool) = acquire_from(cache(), key, |size| {
        Ok::<_, std::convert::Infallible>(ComputePool::build(size))
    });
    pool
}

/// Drop every parked pool, joining its worker threads. Returns how many
/// pools were dropped. `ComputePool::clear_cached_pools` is the public
/// wrapper.
pub(super) fn clear() -> usize {
    clear_from(cache())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The LRU mechanics are datastructure-only, so the tests run on clones
    /// of the *global* pool's handle: real identity comparison via registry
    /// id, zero thread spawning, and dropping clones never tears the global
    /// pool down.
    fn probe() -> ComputePool {
        ComputePool::global().clone()
    }

    #[test]
    fn acquire_reuses_one_pool_per_size() {
        let a = acquire(2);
        let b = acquire(2);
        assert_eq!(
            a.registry().id(),
            b.registry().id(),
            "same size must hand back the same pool"
        );
        clear();
    }

    #[test]
    fn probe_clones_share_the_global_identity() {
        // A hit is a clone of the parked handle, never a second instance.
        let mut lru = ParkedLru::new(CACHE_CAPACITY);
        let g = probe();
        assert!(lru.insert(8, g.clone()).is_empty());
        let hit = lru.get(8).expect("exact key must hit");
        assert_eq!(hit.registry().id(), g.registry().id());
        assert!(lru.get(9).is_none(), "different size must not hit");
    }
}
