//! Process-wide LRU of parked, cloneable handles — the shared protocol
//! behind [`pool_cache`](crate::executor::compute::pool_cache) (dropped
//! `ComputePool`s) and `runtime::tokio_cache` (the default-built async
//! runtimes).
//!
//! Both users pay the same per-run construction cost (OS thread spawn +
//! priming for a pool, a full multi-thread runtime build for an async
//! runtime) that dwarfs a tight loop's actual work, and both park the handle
//! on drop and hand it back on the next build of the same key. The mechanics
//! are shared here; the key, capacity and trade-offs belong to each user's
//! module docs.
//!
//! Lock discipline (both users): the mutex is held only for the LRU operation.
//! `build` runs outside it (a miss spawns threads, and holding the lock
//! across that batches unrelated keys behind one spawn), and every handle
//! leaving the cache is dropped after the lock is released — dropping the last
//! handle joins threads, and a worker can be blocked on this very mutex.
//!
//! The mutex comes from `youpipe_sys` so production runs on `parking_lot` (no
//! poisoning to recover from) and `--cfg loom` swaps in the model-checked one
//! the `loom_tests` gate drives.

use youpipe_sys::Mutex;

/// LRU of `(key, handle)` pairs; slot 0 is most recent.
/// Invariants: `slots.len() <= capacity`, keys unique.
///
/// A plain `Vec` beats a map here: a handful of entries, and a linear
/// `usize` compare is cheaper than any hash.
///
/// Generic over the parked handle so `loom_tests` can drive the protocol with
/// a stand-in (neither a real pool nor a real runtime can be built inside a
/// loom execution). Production instantiates it per user and pays nothing for
/// the parameter.
pub(crate) struct ParkedLru<H> {
    capacity: usize,
    slots: Vec<(usize, H)>,
}

impl<H: Clone> ParkedLru<H> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            slots: Vec::new(),
        }
    }

    /// Hit: move the slot to the LRU front and clone the handle out.
    pub(crate) fn get(&mut self, key: usize) -> Option<H> {
        let idx = self.slots.iter().position(|&(k, _)| k == key)?;
        let entry = self.slots.remove(idx);
        self.slots.insert(0, entry);
        Some(self.slots[0].1.clone())
    }

    /// Insert a freshly built handle. Returns the handles that fell out of the
    /// LRU — the caller must drop them **outside** the cache mutex (see
    /// [`acquire_from`]).
    pub(crate) fn insert(&mut self, key: usize, handle: H) -> Vec<H> {
        debug_assert!(self.slots.iter().all(|&(k, _)| k != key));
        self.slots.insert(0, (key, handle));
        // `split_off(at)` requires at <= len, so clamp: below capacity
        // nothing falls out.
        self.slots
            .split_off(self.capacity.min(self.slots.len()))
            .into_iter()
            .map(|(_, handle)| handle)
            .collect()
    }

    /// Empty the cache. Same outside-the-lock drop contract as
    /// [`insert`](Self::insert).
    pub(crate) fn clear(&mut self) -> Vec<H> {
        self.slots.drain(..).map(|(_, handle)| handle).collect()
    }
}

/// The acquire protocol: double-checked under the mutex with `build` running
/// outside it. `key` is the caller's oversized-input clamp already applied.
/// A failed build is propagated as-is and never parked (the next call retries).
pub(crate) fn acquire_from<H: Clone, E>(
    cache: &Mutex<ParkedLru<H>>,
    key: usize,
    build: impl FnOnce(usize) -> Result<H, E>,
) -> Result<H, E> {
    if let Some(handle) = cache.lock().get(key) {
        return Ok(handle);
    }
    // Miss: build outside the lock (spawning threads out of it keeps
    // concurrent misses on unrelated keys from serializing behind one spawn
    // batch).
    let fresh = build(key)?;
    let mut stale = Vec::new();
    let out = {
        let mut cache = cache.lock();
        if let Some(handle) = cache.get(key) {
            // Lost a build race: another thread inserted this key while we
            // were spawning. Reuse theirs; `fresh` joins below.
            stale.push(fresh);
            handle
        } else {
            let out = fresh.clone();
            stale = cache.insert(key, fresh);
            out
        }
    }; // lock released
    // Drop stale handles strictly outside the mutex: dropping the last handle
    // joins worker threads, and a worker can be blocked on this very mutex —
    // a detached job (`pool.submit(|| ..nested pipeline..)` followed by
    // `drop(pool)`) that itself builds a pool would deadlock if the join
    // happened under the lock (joiner waits for the job to finish, job waits
    // for the lock).
    drop(stale);
    Ok(out)
}

/// The clear protocol: hand the handles back, then drop them outside the
/// mutex (same join contract as [`acquire_from`]). Returns how many parked
/// handles were dropped.
pub(crate) fn clear_from<H: Clone>(cache: &Mutex<ParkedLru<H>>) -> usize {
    let stale = cache.lock().clear();
    let n = stale.len();
    drop(stale); // joins — outside the lock (see `acquire_from`)
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hit_clones_and_exact_key_miss() {
        let mut cache = ParkedLru::<usize>::new(4);
        assert!(cache.get(8).is_none(), "empty cache misses");
        assert_eq!(
            cache.insert(8, 8).len(),
            0,
            "nothing evicted below capacity"
        );
        assert_eq!(cache.get(8), Some(8), "exact key must hit");
        assert!(cache.get(9).is_none(), "different key must not hit");
    }

    #[test]
    fn capacity_evicts_least_recently_used() {
        let mut cache = ParkedLru::<usize>::new(4);
        for k in [1, 2, 3, 4] {
            cache.insert(k, k);
        }
        // Touch key 1: it must survive the next insert; key 2 becomes the
        // eviction victim.
        let _ = cache.get(1);
        assert_eq!(cache.insert(5, 5), vec![2], "LRU key was evicted");
        assert!(cache.get(2).is_none(), "LRU key is gone");
        assert_eq!(cache.get(1), Some(1), "touched key survived");
        assert_eq!(cache.get(5), Some(5), "fresh insert present");
    }

    #[test]
    fn clear_empties_all_slots() {
        let mut cache = ParkedLru::<usize>::new(4);
        cache.insert(1, 1);
        cache.insert(2, 2);
        assert_eq!(cache.clear().len(), 2);
        assert!(cache.get(1).is_none());
        assert!(cache.get(2).is_none());
    }
}

/// The cache protocol: one entry per key, capacity-bounded LRU, and every
/// evicted / cleared / raced-out handle dropped only after the mutex is
/// released.
///
/// Layout: two or three threads at `LOOM_MAX_PREEMPTIONS=2`, each model
/// constructs its own `Mutex<ParkedLru<Probe>>` — `youpipe_sys` registers a
/// primitive against the loom execution that created it, so a process-global
/// cache cannot be shared between executions.
///
/// Falsification runs (temporary edits): dropping `stale` inside the lock scope
/// of `acquire_from` deadlocks `concurrent_misses_share_one_handle` and
/// `eviction_drops_outside_the_lock`, and the same move in `clear_from`
/// deadlocks `clear_drops_outside_the_lock` — the probe's `Drop` re-acquires the
/// mutex, which is what a real pool handle's drop does through a worker parked
/// in `ComputePool::new`. Dropping the re-check under the lock (single-checked
/// acquire) fails `concurrent_misses_share_one_handle` on `ParkedLru::insert`'s
/// unique-key assertion.
#[cfg(all(test, loom))]
mod loom_tests {
    use std::{
        convert::Infallible,
        sync::{Arc, Weak},
    };

    use youpipe_sys::{AtomicUsize, Ordering};

    use super::*;

    /// Entries the models fill the LRU to.
    const CAPACITY: usize = 4;

    /// Stand-in for a cloneable handle; `id` identifies the built instance
    /// (for `ComputePool` that is `registry().id()`: two handles of one pool
    /// compare equal by it).
    ///
    /// Every probe re-acquires the cache mutex on `Drop`: dropping the last
    /// real handle joins worker threads, and a worker running a detached job
    /// that builds a pool would be waiting on this very mutex. A handle
    /// dropped while the guard is still held therefore fails the model.
    #[derive(Clone)]
    struct Probe {
        id: usize,
        cache: Weak<Mutex<ParkedLru<Probe>>>,
    }

    impl Probe {
        fn new(id: usize, cache: &Arc<Mutex<ParkedLru<Probe>>>) -> Self {
            Self {
                id,
                cache: Arc::downgrade(cache),
            }
        }
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            // The upgrade fails only when the whole cache is being torn down
            // after the model finished.
            if let Some(cache) = self.cache.upgrade() {
                let _guard = cache.lock();
            }
        }
    }

    /// Invariants every model ends on: the capacity bound and one entry per
    /// key. Callers must not hold the guard themselves.
    fn assert_cache_invariants(cache: &Mutex<ParkedLru<Probe>>) {
        let guard = cache.lock();
        assert!(guard.slots.len() <= CAPACITY, "capacity holds");
        for (i, &(key, _)) in guard.slots.iter().enumerate() {
            assert!(
                guard.slots[i + 1..].iter().all(|&(other, _)| other != key),
                "keys are unique"
            );
        }
    }

    /// Concurrent misses of one key must converge on a single parked handle:
    /// the double check is what keeps the loser's freshly built probe out of
    /// the cache, and every caller ends up with the same instance.
    ///
    /// Cost: 138 executions, 0.02 s.
    #[test]
    fn concurrent_misses_share_one_handle() {
        loom::model(|| {
            const THREADS: usize = 3;
            let cache = Arc::new(Mutex::new(ParkedLru::<Probe>::new(CAPACITY)));
            let ids = Arc::new(AtomicUsize::new(0));

            let mut threads = Vec::with_capacity(THREADS);
            for _ in 0..THREADS {
                let thread_cache = Arc::clone(&cache);
                let thread_ids = Arc::clone(&ids);
                threads.push(loom::thread::spawn(move || {
                    acquire_from(&*thread_cache, 3, |_| {
                        Ok::<_, Infallible>(Probe::new(
                            thread_ids.fetch_add(1, Ordering::Relaxed),
                            &thread_cache,
                        ))
                    })
                    .unwrap()
                }));
            }
            let handles: Vec<Probe> = threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect();

            let id = handles[0].id;
            assert!(
                handles.iter().all(|handle| handle.id == id),
                "a racing miss must not hand out two instances"
            );
            // One build per thread at most; fewer when a thread hits an entry
            // an earlier one already parked.
            assert!(
                ids.load(Ordering::Relaxed) <= THREADS,
                "one build per thread at most"
            );
            let guard = cache.lock();
            assert_eq!(guard.slots.len(), 1, "one entry per key");
            assert_eq!(guard.slots[0].0, 3, "the key is the entry's key");
            drop(guard);
            assert_cache_invariants(&cache);
        });
    }

    /// A full cache evicts its least recently used slot on the next insert, and
    /// the evicted handle leaves the guard before it is dropped.
    ///
    /// Cost: 1114 executions, 0.12 s.
    #[test]
    fn eviction_drops_outside_the_lock() {
        loom::model(|| {
            let cache = Arc::new(Mutex::new(ParkedLru::<Probe>::new(CAPACITY)));
            for k in 0..CAPACITY {
                let mut guard = cache.lock();
                assert!(guard.insert(k, Probe::new(k, &cache)).is_empty());
            }

            let mut threads = Vec::with_capacity(3);
            for k in [10, 11, 12] {
                let thread_cache = Arc::clone(&cache);
                threads.push(loom::thread::spawn(move || {
                    acquire_from(&*thread_cache, k, |key| {
                        Ok::<_, Infallible>(Probe::new(key, &thread_cache))
                    })
                    .unwrap()
                }));
            }
            for thread in threads {
                assert!(thread.join().unwrap().id >= 10, "fresh key must build");
            }

            let guard = cache.lock();
            assert_eq!(guard.slots.len(), CAPACITY, "capacity holds");
            assert!(
                guard.slots.iter().all(|(k, _)| *k >= 2),
                "the two least recently used keys were evicted"
            );
            drop(guard);
            assert_cache_invariants(&cache);
        });
    }

    /// `clear` hands every parked handle back, so the joins happen with no
    /// guard held — even while other threads keep acquiring.
    ///
    /// Cost: 462 executions, 0.07 s.
    #[test]
    fn clear_drops_outside_the_lock() {
        loom::model(|| {
            let cache = Arc::new(Mutex::new(ParkedLru::<Probe>::new(CAPACITY)));
            let mut guard = cache.lock();
            for k in 0..CAPACITY {
                guard.insert(k, Probe::new(k, &cache));
            }
            drop(guard);

            let clearer_cache = Arc::clone(&cache);
            let clearer = loom::thread::spawn(move || clear_from(&*clearer_cache));
            let mut acquirers = Vec::with_capacity(2);
            for k in [1, 2] {
                let acquirer_cache = Arc::clone(&cache);
                acquirers.push(loom::thread::spawn(move || {
                    acquire_from(&*acquirer_cache, k, |key| {
                        Ok::<_, Infallible>(Probe::new(key, &acquirer_cache))
                    })
                    .unwrap()
                }));
            }

            let cleared = clearer.join().unwrap();
            assert_eq!(cleared, CAPACITY, "every parked handle is cleared");
            let ids: Vec<usize> = acquirers
                .into_iter()
                .map(|thread| thread.join().unwrap().id)
                .collect();
            assert_eq!(ids, [1, 2], "each key resolves to its own handle");
            // Leftover is either empty (the clear ran last) or exactly the
            // handles the acquirers re-inserted after it.
            let guard = cache.lock();
            assert!(guard.slots.len() <= 2, "nothing else is parked");
            drop(guard);
            assert_cache_invariants(&cache);
        });
    }
}
