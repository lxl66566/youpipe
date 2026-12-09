//! Tokio backend for [`AsyncRuntime`].

use std::{future::Future, sync::Arc};

use super::AsyncRuntime;

/// Async runtime backed by a `tokio` multi-threaded runtime.
///
/// Cheap to clone: the owned `Runtime` is held in an `Arc` (kept alive for the
/// pool's lifetime) and only the `Handle` is duplicated per clone.
///
/// Construct via [`TokioPool::new`] (wrap an externally-managed runtime) or
/// [`TokioPool::build`] (build + own a private runtime). Pipelines that attach
/// no pool get their runtime from [`AsyncRuntime::build_default`], which parks
/// the built runtime in a process-wide cache (see [`Self::clear_cached_pools`]).
#[derive(Clone)]
pub struct TokioPool {
    /// `Some` when this pool owns the runtime (constructed via [`build`]);
    /// `None` when the caller manages the runtime and handed us only a
    /// [`Handle`].
    ///
    /// Holding the `Runtime` here is load-bearing: dropping it would tear down
    /// the worker threads and turn `handle` into a reference to a dead runtime.
    /// The field is never read — its sole purpose is to be kept alive
    /// alongside every clone of this pool (via the shared `Arc`).
    ///
    /// [`build`]: TokioPool::build
    /// [`Handle`]: tokio::runtime::Handle
    #[allow(dead_code)]
    runtime: Option<Arc<tokio::runtime::Runtime>>,
    handle: tokio::runtime::Handle,
}

impl TokioPool {
    /// Wrap an externally-managed tokio runtime.
    ///
    /// The caller is responsible for keeping the source runtime alive for at
    /// least as long as this `TokioPool` (and every clone) is in use.
    #[must_use]
    pub fn new(handle: tokio::runtime::Handle) -> Self {
        Self {
            runtime: None,
            handle,
        }
    }

    /// Build a private multi-threaded tokio runtime sized to `num_workers` and
    /// own it (shared across clones via `Arc`) for the lifetime of this pool.
    ///
    /// # Errors
    ///
    /// Returns `io::Error` if the tokio runtime cannot be built.
    pub fn build(num_workers: usize) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(num_workers)
            .enable_all()
            .build()?;
        let handle = runtime.handle().clone();
        Ok(Self {
            runtime: Some(Arc::new(runtime)),
            handle,
        })
    }

    /// Convenience wrapper around [`build`](Self::build) that picks the worker
    /// count from the cached [`available_parallelism`](std::thread::available_parallelism)
    /// value (see `crate::num_cpus`; clamped to ≥ 4 on failure).
    ///
    /// Always builds: this is the explicit constructor for a pool the caller
    /// attaches via `with_async_pool`. The recycling cache only serves the
    /// anonymous `run()` path ([`AsyncRuntime::build_default`]).
    ///
    /// # Errors
    ///
    /// Returns `io::Error` if the tokio runtime cannot be built.
    pub fn build_default() -> std::io::Result<Self> {
        Self::build(crate::num_cpus())
    }

    /// Drop every parked default-built runtime, joining its worker threads.
    /// Returns how many runtimes were dropped.
    ///
    /// The recycling cache parks a finished anonymous run's runtime instead of
    /// tearing down `async_workers` threads, so they stay resident for the next
    /// run (see [`AsyncRuntime::build_default`]). Call this to reclaim them —
    /// thread-count budgeting, teardown, tests. `YOUPIPE_ASYNC_POOL_CACHE=0`
    /// disables the reuse entirely.
    #[must_use]
    pub fn clear_cached_pools() -> usize {
        super::tokio_cache::clear()
    }

    /// The underlying tokio handle. Useful for callers that need direct tokio
    /// APIs (e.g. spawning into the same runtime from user code).
    #[must_use]
    pub fn handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }
}

/// Match tokio's fixed nested-runtime panic message ("Cannot start a runtime
/// from within a runtime. …"), raised by `Handle::block_on` on threads that
/// are driving async tasks. If tokio ever rewords it, the original payload is
/// resumed unchanged — the guard degrades to the pre-guard behaviour instead
/// of misclassifying panics.
fn is_nested_runtime_panic(payload: &(dyn std::any::Any + Send)) -> bool {
    const MARKER: &str = "Cannot start a runtime from within a runtime";
    payload
        .downcast_ref::<String>()
        .is_some_and(|s| s.contains(MARKER))
        || payload
            .downcast_ref::<&str>()
            .is_some_and(|s| s.contains(MARKER))
}

impl AsyncRuntime for TokioPool {
    fn build_default(workers: usize) -> std::io::Result<Self> {
        // Recycled by worker count: an anonymous `run()` pays one build per
        // size instead of one per call (see `tokio_cache`).
        super::tokio_cache::acquire(workers)
    }

    fn parallelism(&self) -> usize {
        // 1 for a current-thread runtime.
        self.handle.metrics().num_workers()
    }

    fn spawn<F>(&self, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // `Handle::spawn` is explicit (does not depend on the TLS current-runtime
        // context set by `Handle::enter`), so no enter-guard is needed here.
        // This is what lets the runtime abstraction drop the `enter()` concept
        // entirely — and keeps the door open for a future backend whose
        // runtime-context mechanism has no RAII guard at all.
        self.handle.spawn(fut);
    }

    /// # Panics
    ///
    /// Panics with a youpipe-specific message when called from within an
    /// async context (a thread currently driving async tasks). Wrap the call
    /// in `tokio::task::spawn_blocking` instead.
    fn block_on<T, F>(&self, fut: F) -> T
    where
        T: Send + 'static,
        F: Future<Output = T>,
    {
        // No delegation: tokio's M:N runtime drives the future directly on the
        // calling thread while the worker threads poll spawned tasks. `F` is
        // not required to be `Send` — `Handle::block_on` runs the future inline
        // on this thread, matching the streaming collector that borrows
        // crossfire's `!Sync` async receiver.
        //
        // A `Handle::try_current()` pre-check is NOT sufficient to guard the
        // async-context case, so we catch tokio's own panic and re-raise it
        // with an actionable message: probed on tokio 1.x, `try_current` also
        // succeeds on `spawn_blocking` threads (where `block_on` is legal and
        // the recommended fix runs), so the only reliable signal is tokio's
        // nested-runtime error itself.
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.handle.block_on(fut)));
        match result {
            Ok(v) => v,
            Err(payload) if is_nested_runtime_panic(payload.as_ref()) => {
                panic!(
                    "youpipe: run()/for_each() was called inside an async context. The streaming \
                     terminal drives its collector via block_on, which cannot block a thread that \
                     is running async tasks. Wrap the pipeline call in \
                     tokio::task::spawn_blocking (or run it on a plain sync thread)."
                )
            },
            // Any other panic (e.g. from the driven future) propagates
            // unchanged — payload and unwind semantics preserved.
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }
}

impl std::fmt::Debug for TokioPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The `Handle`/`Runtime` fields have no useful Debug repr; the
        // owned-vs-borrowed flag is the only diagnostic that matters.
        f.debug_struct("TokioPool")
            .field("owns_runtime", &self.runtime.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, feature = "tokio-runtime"))]
mod tests {
    use super::*;

    #[test]
    fn test_tokio_pool_basic() {
        let pool = TokioPool::build(2).unwrap();
        let result = pool.block_on(async { 42 });
        assert_eq!(result, 42);
    }

    /// Regression: the owned `Runtime` must stay alive across clones. An
    /// earlier version dropped the runtime after taking the handle, leaving
    /// spawned futures silently never running. This spawns a future that must
    /// actually execute.
    #[test]
    fn test_owned_runtime_stays_alive_across_clones() {
        let pool = TokioPool::build(2).unwrap();
        let _clone = pool.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        pool.spawn(async move {
            tx.send(99).unwrap();
        });
        assert_eq!(
            rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap(),
            99
        );
    }
}
