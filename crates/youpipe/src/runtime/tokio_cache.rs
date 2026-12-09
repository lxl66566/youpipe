//! Process-wide recycling cache for the default-built async runtimes.
//!
//! `StreamCtx::acquire_async` builds `R::build_default(config.async_workers)`
//! when the caller attached no pool via `with_async_pool` — i.e. for every
//! anonymous `run()`. A multi-thread tokio build spawns `async_workers` OS
//! threads plus its drivers, which measures ~810 µs of every ~920 µs
//! `sharded_term_async` 1K row (10K rows 2.05 → ~1.5 ms, 100K unchanged), so
//! without reuse the async small-batch rows measure runtime construction, not
//! the engine. This cache parks the built runtime keyed by worker count and
//! hands it back on the next build of the same size: the second and later runs
//! clone the handle instead of spawning 32 threads.
//!
//! # Lifetime and shutdown
//!
//! The cache is a `OnceLock` static, so it is never dropped: a parked
//! runtime's worker threads stay parked (no CPU) until process exit, where the
//! OS tears them down with the process. Rust never runs static destructors and
//! tokio requires no shutdown hook for a parked runtime — its workers sit in
//! the scheduler's park primitive and a task in flight at exit is abandoned
//! exactly like on a process `exit()` today. The auditable bound instead: at
//! most [`CACHE_CAPACITY`] runtimes are parked (≤ `CACHE_CAPACITY ×
//! async_workers` idle threads), every eviction and
//! [`TokioPool::clear_cached_pools`] drops for real (joining the worker
//! threads), and `YOUPIPE_ASYNC_POOL_CACHE=0` restores the per-`run()` build.
//!
//! Concurrent anonymous runs of the same size share one runtime, the same
//! semantics as two callers attaching one pool via `with_async_pool`: the
//! worker count (the M:N thread budget) is shared, not multiplied.
//!
//! Bypassed by `TokioPool::build` / `new` (explicit construction — the caller
//! owns what it asked for).
//!
//! The LRU and its lock discipline live in [`crate::parked`]; this module owns
//! the key, the capacity and the `TokioPool` instantiation.

use std::sync::OnceLock;

use youpipe_sys::Mutex;

use super::tokio::TokioPool;
use crate::parked::{ParkedLru, acquire_from, clear_from};

/// Parked runtime sizes. One slot would thrash on a default run followed by a
/// `with_async_workers(n)` run; each extra slot trades `async_workers` parked
/// threads for one fewer full runtime build.
const CACHE_CAPACITY: usize = 2;

static CACHE: OnceLock<Mutex<ParkedLru<TokioPool>>> = OnceLock::new();

/// `YOUPIPE_ASYNC_POOL_CACHE=0` disables the reuse (the A/B vehicle: both
/// sides of a same-binary comparison stay compiled identically). Default on.
static ENABLED: OnceLock<bool> = OnceLock::new();

fn enabled() -> bool {
    *ENABLED.get_or_init(|| crate::knob::bool_knob("YOUPIPE_ASYNC_POOL_CACHE", true))
}

/// The process-wide cache. `OnceLock` stays `std`: its initializer cannot
/// panic, and loom does not model one-shot initialization.
fn cache() -> &'static Mutex<ParkedLru<TokioPool>> {
    CACHE.get_or_init(|| Mutex::new(ParkedLru::new(CACHE_CAPACITY)))
}

/// Return a runtime with `workers` worker threads: a parked one when the size
/// matches and the cache is enabled, a fresh build otherwise. Worker count is
/// the whole key (a runtime is a generic executor — two configs resolving to
/// the same size legitimately share one).
///
/// # Errors
///
/// Propagates the backend's build error. Failures are not parked: the next
/// call retries the build.
pub(crate) fn acquire(workers: usize) -> std::io::Result<TokioPool> {
    if !enabled() {
        return TokioPool::build(workers);
    }
    acquire_from(cache(), workers.max(1), TokioPool::build)
}

/// Drop every parked runtime, joining its worker threads. Returns how many
/// runtimes were dropped. `TokioPool::clear_cached_pools` is the public
/// wrapper.
pub(crate) fn clear() -> usize {
    clear_from(cache())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::AsyncRuntime;

    /// One test body: the cache is process-global, so split tests would race
    /// on each other's parked entries (and on the `clear` counts).
    #[test]
    fn acquire_reuses_one_runtime_per_size() {
        clear();
        let two = acquire(2).expect("build a 2-worker runtime");
        let again = acquire(2).expect("hit the parked runtime");
        assert_eq!(
            two.handle().id(),
            again.handle().id(),
            "the same size must hand back the same runtime"
        );
        assert_eq!(two.parallelism(), 2, "the cache key is the worker count");
        drop((two, again));

        let three = acquire(3).expect("build a 3-worker runtime");
        let parked_two = acquire(2).expect("hit the parked 2-worker runtime");
        assert_ne!(
            three.handle().id(),
            parked_two.handle().id(),
            "different worker counts must not share a runtime"
        );
        assert_eq!(parked_two.parallelism(), 2);
        assert_eq!(three.parallelism(), 3);
        drop((three, parked_two));
        assert_eq!(clear(), 2, "both parked runtimes are dropped");
    }
}
