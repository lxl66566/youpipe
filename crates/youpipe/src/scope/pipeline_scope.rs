use std::{marker::PhantomData, ops::Range};

use crate::builder::{
    CountReducer, ExecOptions, Filter, FilterCollectMode, FusedStage, FusedTryStage, Identity,
    InfallibleChain, MapErr, OptionReducer, StageMarker, SumReducer, SyncMap, TryMap, exec_setters,
    fused_collect_range_scoped, fused_collect_scoped, fused_fold_range_scoped, fused_fold_scoped,
    fused_for_each_range_scoped, fused_for_each_scoped, fused_reduce_range_scoped,
    fused_reduce_scoped, fused_try_collect_scoped, fused_try_fold_scoped, fused_try_reduce_scoped,
};

/// Opens a scoped execution context for non-`'static` closures.
///
/// Closures passed to [`ScopedPipe`]'s `.map()` / `.filter()` / `.collect()`
/// may borrow local variables by shared reference for the duration of `scope`.
/// This is the headline feature: a stack-local lookup table, cache, or config
/// can be read concurrently from every worker without cloning or `Arc`-ing it.
///
/// ```rust
/// # use youpipe::scope;
/// // A non-Copy, non-'static lookup table borrowed by every parallel worker.
/// let table: Vec<String> = (0..100).map(|i| format!("row-{i}")).collect();
/// let lengths: Vec<usize> = scope(|s| {
///     s.pipe(0..table.len())
///         .map(|i: usize| table[i].len()) // borrows `table`
///         .collect()
/// });
/// ```
pub fn scope<'env, F, R>(f: F) -> R
where
    F: FnOnce(&PipelineScope<'env>) -> R,
{
    let scope = PipelineScope {
        _marker: PhantomData,
    };
    f(&scope)
}

/// Scoped execution context — the lifetime `'env` brands every closure passed
/// to [`ScopedPipe`] so the borrow checker enforces "outlives the scope".
pub struct PipelineScope<'env> {
    _marker: PhantomData<&'env ()>,
}

impl<'env> PipelineScope<'env> {
    /// Start a scoped, lazily-fused, **data-first** pipeline.
    ///
    /// `items` may be any iterator; they are eagerly collected into a `Vec`
    /// (matching the rest of the youpipe API). `T` is inferred from the
    /// iterator's item type.
    ///
    /// **Borrowing a slice without cloning.** Passing `&[T]` (or `&Vec<T>`)
    /// yields `ScopedPipe<'env, _, &'a T, &'a T>` (`'a` is the slice borrow,
    /// not `'env`): items enter the pipeline as shared references, so chained
    /// closures read each item without owning or cloning it. The input
    /// allocation is one `Vec<&T>` of `n` pointers — the youpipe counterpart
    /// of rayon's `slice.par_iter()`, and much cheaper than cloning `T` for
    /// non-`Copy` types like `PathBuf`.
    ///
    /// ```rust
    /// # use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    /// # use youpipe::scope;
    /// let files: Vec<String> = (0..10).map(|i| format!("file{i}")).collect();
    /// let total_len = Arc::new(AtomicUsize::new(0));
    /// let t = total_len.clone();
    /// scope(|s| {
    ///     // `&files` borrows — no String clone, just one Vec<&String>.
    ///     s.pipe(&files).for_each(move |f: &String| {
    ///         t.fetch_add(f.len(), Ordering::Relaxed);
    ///     });
    /// });
    /// assert_eq!(
    ///     total_len.load(Ordering::Relaxed),
    ///     files.iter().map(String::len).sum::<usize>()
    /// );
    /// ```
    ///
    /// To drop the `Vec<&T>` (and any `T` clone) while keeping owned items,
    /// pass indices instead: `s.pipe(0..slice.len()).for_each(|i: usize|
    /// f(&slice[i]))` materializes one `Vec<usize>` (8 bytes/item). Either
    /// form fills that input buffer on the calling thread before the parallel
    /// phase starts, exactly like [`pipe`](crate::pipe): 56–70 % of an owned
    /// range-input call at 1M/4M items (docs/src/dev/benchmarks/sync-fused.md,
    /// input materialization). [`pipe_range`](Self::pipe_range) is the
    /// generated-index form: no input `Vec`, no fill.
    pub fn pipe<I, It>(&self, items: It) -> ScopedPipe<'env, Identity, I, I>
    where
        It: IntoIterator<Item = I>,
        I: Send,
    {
        ScopedPipe {
            items: items.into_iter().collect(),
            stages: Identity,
            exec: ExecOptions::default(),
            _marker: PhantomData,
        }
    }

    /// Start a scoped pipeline over a generated index range — the
    /// [`crate::pipe_range`] twin for non-`'static` closures.
    ///
    /// The item at index `i` is `range.start + i`, generated inside the
    /// parallel leaves: no input `Vec` is allocated or serially filled on the
    /// calling thread. Closures may borrow the enclosing frame exactly like
    /// [`pipe`](Self::pipe)'s.
    ///
    /// ```rust
    /// # use youpipe::scope;
    /// let table: Vec<u64> = (0..100u64).map(|i| i * 3).collect();
    /// let factor = 2u64;
    /// // `table` and `factor` live on this frame; every worker borrows them.
    /// let r: Vec<u64> = scope(|s| {
    ///     s.pipe_range(0..table.len())
    ///         .map(|i: usize| table[i] * factor)
    ///         .collect()
    /// });
    /// assert_eq!(r.len(), 100);
    /// ```
    pub fn pipe_range(&self, range: Range<usize>) -> ScopedRangePipe<'env, Identity, usize> {
        ScopedRangePipe {
            range,
            stages: Identity,
            exec: ExecOptions::default(),
            _marker: PhantomData,
        }
    }
}

/// A pipeline that may borrow non-`'static` data from the enclosing
/// [`scope`]. Mirrors [`crate::Pipe`]'s stage chain but with the `'env`
/// lifetime propagated through every bound, so closures like `|x| x * factor`
/// can capture stack-local `factor` by reference.
///
/// `I` / `O` track the pipeline input and current output types separately
/// (same design as [`crate::Pipe`]), so type-changing maps like
/// `i32 -> String` compile.
///
/// Unlike the previous `ScopedPipeline` (`T: 'static`, pre-allocated
/// `parallelism` chunks, results serialised through `Arc<Vec<Mutex<Vec<T>>>>`),
/// this version:
///
/// - has no `'static` bound on `T` or the closure,
/// - is **data-first** (items are passed to `pipe(items)`, not to `.collect()`),
/// - fuses `.map`/`.filter` at compile time (lazy chain),
/// - drives `.collect()` through the same recursive work-stealing `par_index_collect` core as the
///   top-level [`crate::Pipe`].
#[must_use = "a lazy pipeline: nothing runs until a terminal call"]
pub struct ScopedPipe<'env, S, I, O> {
    items: Vec<I>,
    stages: S,
    /// Execution tuning — see [`crate::Pipe::with_config`].
    exec: ExecOptions,
    _marker: PhantomData<(&'env (), O)>,
}

impl<'env, S, I, O> ScopedPipe<'env, S, I, O> {
    exec_setters! {
        with_compute_workers:
            "The fused path reads only this and `with_workload`; streaming-only"
            "knobs have no effect here.";
        with_compute_pool:
            "The primary use case inside a [`scope`](crate::scope()) is oversubscribing"
            "threads for blocking-IO sync workloads (e.g. file encryption/decryption)"
            "while still borrowing stack-local data (key caches, lookup tables) by"
            "reference.";
        with_oversubscribe:
            "Same semantics: creates a transient `factor × num_cpus` thread pool at"
            "`.collect()` / `.for_each()` time."
            ""
            "Inside a [`scope`](crate::scope()) this is the shortest path to"
            "oversubscription for a blocking-IO workload that borrows stack-local"
            "data:"
            ""
            "```rust"
            "use youpipe::scope;"
            ""
            "let key_cache: Vec<u8> = vec![0x42; 32];"
            "scope(|s| {"
            "    s.pipe(0..100)"
            "        .with_oversubscribe(2)"
            "        .map(|i: i32| i + key_cache[0] as i32)"
            "        .for_each(|_| { /* blocking IO */ });"
            "});"
            "```";
    }

    /// Set the filter collect implementation for this chain — see
    /// [`FilterCollectMode`]. Owned filter collects default to the merge
    /// tree; `Ctp` degrades to it (a count pass cannot re-run consumed
    /// items), `Wtc` selects the single-pass write-then-compact core.
    /// Output is identical across variants.
    pub fn with_filter_collect(mut self, mode: FilterCollectMode) -> Self {
        self.exec.config.filter_collect = mode;
        self
    }

    /// Append a synchronous map stage: `Fn(O) -> N`. The output type changes
    /// to `N`; the pipeline input `I` is unchanged.
    pub fn map<N>(
        self,
        f: impl Fn(O) -> N + Sync + 'env,
    ) -> ScopedPipe<'env, SyncMap<S, impl Fn(O) -> N + Sync + 'env>, I, N>
    where
        S: StageMarker<I, Output = O>,
        O: Send,
        N: Send,
    {
        ScopedPipe {
            items: self.items,
            stages: SyncMap {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }

    /// Append a filter stage.
    pub fn filter(
        self,
        f: impl Fn(&O) -> bool + Sync + 'env,
    ) -> ScopedPipe<'env, Filter<S, impl Fn(&O) -> bool + Sync + 'env>, I, O>
    where
        S: StageMarker<I, Output = O>,
    {
        ScopedPipe {
            items: self.items,
            stages: Filter {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }

    /// Enter a fallible chain: appends a fallible map stage and switches the
    /// builder to [`ScopedTryPipe`], whose `.try_collect()` returns a `Result`.
    /// The scoped counterpart of [`crate::Pipe::try_map`] — the closure may
    /// borrow stack-local data via `'env` while the error type `E` must be
    /// `'static` (owned errors; see [`ScopedTryPipe`]).
    ///
    /// ```rust
    /// # use youpipe::scope;
    /// let limit = 50i32;
    /// // Borrows `limit` from the enclosing scope inside a fallible chain.
    /// let r: Result<Vec<i32>, &str> = scope(|s| {
    ///     s.pipe(0..100)
    ///         .try_map(|x: i32| {
    ///             if x > limit {
    ///                 Err("too big")
    ///             } else {
    ///                 Ok(x * 2)
    ///             }
    ///         })
    ///         .try_collect()
    /// });
    /// assert_eq!(r.unwrap_err(), "too big");
    /// ```
    #[allow(clippy::type_complexity)] // typestate builder return type — same
    // shape as `Pipe::try_map`; the nested `InfallibleChain` adapter is what
    // lets the infallible prefix compose with fallible stages.
    pub fn try_map<N, E>(
        self,
        f: impl Fn(O) -> Result<N, E> + Sync + 'env,
    ) -> ScopedTryPipe<
        'env,
        TryMap<InfallibleChain<S, E>, impl Fn(O) -> Result<N, E> + Sync + 'env>,
        I,
        N,
        E,
    >
    where
        S: StageMarker<I, Output = O> + FusedStage<I>,
        O: Send,
        N: Send,
        E: Send + 'static,
    {
        ScopedTryPipe {
            items: self.items,
            stages: TryMap {
                prev: InfallibleChain(self.stages, PhantomData),
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }
}

/// The scoped, zero-materialization twin of [`crate::RangePipe`]: built by
/// [`PipelineScope::pipe_range`], mirroring [`ScopedPipe`]'s stage chain and
/// [`crate::RangePipe`]'s generated-index input.
///
/// Items are indices generated inside the parallel leaves, so no input `Vec`
/// is allocated or serially filled on the calling thread (unlike
/// `s.pipe(range)`, which materializes the range — see
/// [`PipelineScope::pipe`]); closures may borrow the enclosing frame through
/// the same `'env` bounds as [`ScopedPipe`].
///
/// The fallible [`try_map`](Self::try_map) transition mirrors
/// [`crate::RangePipe::try_map`]: it materializes the indices into a
/// [`ScopedTryPipe`] because the fallible terminals have no generation core.
#[must_use = "a lazy pipeline: nothing runs until a terminal call"]
pub struct ScopedRangePipe<'env, S = Identity, O = usize> {
    range: Range<usize>,
    stages: S,
    /// Execution tuning — see [`crate::Pipe::with_config`].
    exec: ExecOptions,
    _marker: PhantomData<(&'env (), O)>,
}

impl<S, O> ScopedRangePipe<'_, S, O> {
    exec_setters! {}

    /// Set the filter collect implementation for this chain — see
    /// [`FilterCollectMode`]. Owned filter collects default to the merge
    /// tree; `Ctp` degrades to it (a count pass cannot re-run consumed
    /// items), `Wtc` selects the single-pass write-then-compact core.
    /// Output is identical across variants.
    pub fn with_filter_collect(mut self, mode: FilterCollectMode) -> Self {
        self.exec.config.filter_collect = mode;
        self
    }
}

impl<'env, S, O> ScopedRangePipe<'env, S, O>
where
    S: StageMarker<usize, Output = O>,
    O: Send,
{
    /// Append a synchronous map stage: `Fn(O) -> N`. The output type changes
    /// to `N`; the input stays the generated index.
    pub fn map<N>(
        self,
        f: impl Fn(O) -> N + Sync + 'env,
    ) -> ScopedRangePipe<'env, SyncMap<S, impl Fn(O) -> N + Sync + 'env>, N>
    where
        N: Send,
    {
        ScopedRangePipe {
            range: self.range,
            stages: SyncMap {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }

    /// Append a filter stage.
    pub fn filter(
        self,
        f: impl Fn(&O) -> bool + Sync + 'env,
    ) -> ScopedRangePipe<'env, Filter<S, impl Fn(&O) -> bool + Sync + 'env>, O> {
        ScopedRangePipe {
            range: self.range,
            stages: Filter {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }

    /// Enter a fallible chain — see [`ScopedPipe::try_map`]. The indices are
    /// materialized here (at the builder call) because the fallible terminals
    /// have no generation core; mirrors [`crate::RangePipe::try_map`].
    #[allow(clippy::type_complexity)] // typestate builder return type — see `try_map`.
    pub fn try_map<N, E>(
        self,
        f: impl Fn(O) -> Result<N, E> + Sync + 'env,
    ) -> ScopedTryPipe<
        'env,
        TryMap<InfallibleChain<S, E>, impl Fn(O) -> Result<N, E> + Sync + 'env>,
        usize,
        N,
        E,
    >
    where
        S: FusedStage<usize, Output = O>,
        N: Send,
        E: Send + 'static,
    {
        ScopedTryPipe {
            items: self.range.collect(),
            stages: TryMap {
                prev: InfallibleChain(self.stages, PhantomData),
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }
}

impl<S, O> ScopedRangePipe<'_, S, O>
where
    S: FusedStage<usize, Output = O> + Sync,
    O: Send,
{
    /// Execute the fused pipeline over the generated indices and collect the
    /// results — the generation core runs, so no input buffer exists. Filter
    /// chains are honoured (their leaves generate the items too).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain (after the leaves'
    /// cleanup guards dropped all partial state).
    pub fn collect(self) -> Vec<O> {
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_collect_range_scoped(
            self.range,
            self.stages,
            self.exec.config.workload,
            self.exec.config.filter_collect,
            pool,
        )
    }

    /// Execute the fused pipeline, applying `f` to each output for its side
    /// effect — no input buffer, no output `Vec` (see
    /// [`ScopedPipe::for_each`]). Filter stages are honoured.
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain or `f`.
    pub fn for_each<F>(self, f: F)
    where
        F: Fn(O) + Sync,
    {
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_for_each_range_scoped(self.range, self.stages, f, self.exec.config.workload, pool);
    }

    /// Execute the fused pipeline and reduce the outputs into a single value —
    /// no output `Vec`, no input buffer (see [`ScopedPipe::reduce`] for the
    /// associativity contract).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain or `op`.
    pub fn reduce<F>(self, op: F) -> Option<O>
    where
        F: Fn(O, O) -> O + Sync,
    {
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_reduce_range_scoped(
            self.range,
            self.stages,
            OptionReducer(op),
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline, folding outputs into an accumulator of a
    /// different type (see [`ScopedPipe::fold`]).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain, `f` or `combine`.
    pub fn fold<A, F, C>(self, init: A, f: F, combine: C) -> A
    where
        A: Clone + Send + Sync,
        F: Fn(A, O) -> A + Sync,
        C: Fn(A, A) -> A + Sync,
    {
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_fold_range_scoped(
            self.range,
            self.stages,
            init,
            f,
            combine,
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline and sum the outputs (see
    /// [`ScopedPipe::sum`]).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn sum(self) -> O
    where
        O: std::iter::Sum + Send,
    {
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_reduce_range_scoped(
            self.range,
            self.stages,
            SumReducer(PhantomData),
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline and count the outputs post-filter (see
    /// [`ScopedPipe::count`]).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn count(self) -> usize {
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_reduce_range_scoped(
            self.range,
            self.stages,
            CountReducer,
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline and return the minimum output (see
    /// [`ScopedPipe::min`]).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn min(self) -> Option<O>
    where
        O: Ord,
    {
        self.reduce(Ord::min)
    }

    /// Execute the fused pipeline and return the maximum output (see
    /// [`ScopedPipe::max`]).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn max(self) -> Option<O>
    where
        O: Ord,
    {
        self.reduce(Ord::max)
    }
}

/// A fallible fused pipeline that may borrow non-`'static` data from the
/// enclosing [`scope`]. Obtained from [`ScopedPipe::try_map`]; mirrors
/// [`crate::TryPipe`] with `'env` closure bounds.
///
/// The error type `E` must be `'static` (unlike the closures, which borrow
/// freely): the fast collect path routes failures through the hybrid
/// dispatcher's type-erased panic/failure slots, which downcast by concrete
/// type. In practice fallible closures borrow *inputs* while errors are owned
/// (`&'static str`, `anyhow::Error`, domain enums), so this is rarely a
/// constraint.
#[must_use = "a lazy pipeline: nothing runs until a terminal call"]
pub struct ScopedTryPipe<'env, S, I, O, E = std::convert::Infallible> {
    items: Vec<I>,
    stages: S,
    /// Execution tuning — see [`crate::Pipe::with_config`].
    exec: ExecOptions,
    _marker: PhantomData<(&'env (), O, E)>,
}

impl<'env, S, I, O, E> ScopedTryPipe<'env, S, I, O, E> {
    exec_setters! {
        with_compute_workers:
            "Only this and `with_workload` affect the fused path.";
    }

    /// Set the filter collect implementation for this chain — see
    /// [`FilterCollectMode`]. Owned filter collects default to the merge
    /// tree; `Ctp` degrades to it (a count pass cannot re-run the chain),
    /// `Wtc` selects the single-pass write-then-compact core. Output is
    /// identical across variants.
    pub fn with_filter_collect(mut self, mode: FilterCollectMode) -> Self {
        self.exec.config.filter_collect = mode;
        self
    }

    /// Append an infallible map stage. The error type `E` is unchanged.
    pub fn map<N>(
        self,
        f: impl Fn(O) -> N + Sync + 'env,
    ) -> ScopedTryPipe<'env, SyncMap<S, impl Fn(O) -> N + Sync + 'env>, I, N, E>
    where
        S: StageMarker<I, Output = O>,
        O: Send,
        N: Send,
    {
        ScopedTryPipe {
            items: self.items,
            stages: SyncMap {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }

    /// Append a filter stage. Items where `f` returns `false` are dropped from
    /// the output (no error is signalled).
    pub fn filter(
        self,
        f: impl Fn(&O) -> bool + Sync + 'env,
    ) -> ScopedTryPipe<'env, Filter<S, impl Fn(&O) -> bool + Sync + 'env>, I, O, E>
    where
        S: StageMarker<I, Output = O>,
    {
        ScopedTryPipe {
            items: self.items,
            stages: Filter {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }

    /// Append another fallible map stage. The closure must produce the same
    /// error type `E` (use `.map_err()` upstream to convert).
    #[allow(clippy::type_complexity)] // typestate chain return — see `try_map`.
    pub fn try_map<N>(
        self,
        f: impl Fn(O) -> Result<N, E> + Sync + 'env,
    ) -> ScopedTryPipe<'env, TryMap<S, impl Fn(O) -> Result<N, E> + Sync + 'env>, I, N, E>
    where
        S: StageMarker<I, Output = O> + FusedTryStage<I, Error = E>,
        O: Send,
        N: Send,
    {
        ScopedTryPipe {
            items: self.items,
            stages: TryMap {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }

    /// Convert the error type from `E` to `E2`.
    pub fn map_err<E2>(
        self,
        f: impl Fn(E) -> E2 + Sync + 'env,
    ) -> ScopedTryPipe<'env, MapErr<S, impl Fn(E) -> E2 + Sync + 'env>, I, O, E2>
    where
        E: Send + 'static,
        E2: Send + 'static,
    {
        ScopedTryPipe {
            items: self.items,
            stages: MapErr {
                prev: self.stages,
                f,
            },
            exec: self.exec,
            _marker: PhantomData,
        }
    }
}

impl<S, I, O, E> ScopedTryPipe<'_, S, I, O, E>
where
    S: FusedTryStage<I, Output = O, Error = E> + Sync,
    I: Send,
    O: Send,
    E: Send + 'static,
{
    /// Execute the fused fallible pipeline, short-circuiting on the first
    /// error. Drives the same work-stealing core as
    /// [`crate::TryPipe::try_collect`], minus the `'static` bounds.
    pub fn try_collect(self) -> Result<Vec<O>, E> {
        if self.items.is_empty() {
            return Ok(Vec::new());
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_try_collect_scoped(
            self.items,
            self.stages,
            self.exec.config.workload,
            self.exec.config.filter_collect,
            pool,
        )
    }

    /// Execute the fused fallible pipeline and reduce the outputs,
    /// short-circuiting on the first error — the scoped counterpart of
    /// [`TryPipe::try_reduce`](crate::TryPipe::try_reduce) (no output `Vec`;
    /// see it for the failure-path cleanup and the associativity contract).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain or `op`.
    pub fn try_reduce<F>(self, op: F) -> Result<Option<O>, E>
    where
        F: Fn(O, O) -> O + Sync,
    {
        if self.items.is_empty() {
            return Ok(None);
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_try_reduce_scoped(self.items, self.stages, op, self.exec.config.workload, pool)
    }

    /// Execute the fused fallible pipeline, folding outputs into an
    /// accumulator of a different type — the scoped counterpart of
    /// [`TryPipe::try_fold`](crate::TryPipe::try_fold).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain, `f` or `combine`.
    pub fn try_fold<A, F, C>(self, init: A, f: F, combine: C) -> Result<A, E>
    where
        A: Clone + Send + Sync,
        F: Fn(A, O) -> A + Sync,
        C: Fn(A, A) -> A + Sync,
    {
        if self.items.is_empty() {
            return Ok(init);
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_try_fold_scoped(
            self.items,
            self.stages,
            init,
            f,
            combine,
            self.exec.config.workload,
            pool,
        )
    }
}

impl<S, I, O> ScopedPipe<'_, S, I, O>
where
    S: FusedStage<I, Output = O> + Sync,
    I: Send,
    O: Send,
{
    /// Execute the fused pipeline over the stored items and collect results.
    ///
    /// Uses the same recursive work-stealing `par_index_collect` core as
    /// top-level `Pipe::collect` — no `'static` bound required. When the
    /// stage chain contains a `Filter`, falls back to per-leaf `Vec` merge.
    pub fn collect(self) -> Vec<O> {
        if self.items.is_empty() {
            return Vec::new();
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_collect_scoped(
            self.items,
            self.stages,
            self.exec.config.workload,
            self.exec.config.filter_collect,
            pool,
        )
    }

    /// Execute the fused pipeline, applying `f` to each output for its side
    /// effect. The scoped counterpart of [`crate::Pipe::for_each`].
    ///
    /// No output `Vec` is allocated — optimal for side-effect terminals that
    /// borrow stack-local data from the surrounding [`scope`]. Filter stages
    /// are honoured: items dropped by an upstream filter are not passed to
    /// `f`.
    ///
    /// ```rust
    /// # use std::sync::{Arc, atomic::{AtomicI32, Ordering}};
    /// # use youpipe::scope;
    /// let table: Vec<i32> = (0..10).collect();
    /// // `for_each` takes `Fn + Sync` (matches rayon): accumulate via atomics,
    /// // not `&mut` capture. `&table` borrows — no clone of i32.
    /// let sum = Arc::new(AtomicI32::new(0));
    /// let s = sum.clone();
    /// scope(|scope| {
    ///     scope.pipe(&table).for_each(move |v: &i32| {
    ///         s.fetch_add(*v, Ordering::Relaxed);
    ///     });
    /// });
    /// assert_eq!(sum.load(Ordering::Relaxed), (0..10).sum::<i32>());
    /// ```
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain or `f`.
    pub fn for_each<F>(self, f: F)
    where
        F: Fn(O) + Sync,
    {
        if self.items.is_empty() {
            return;
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_for_each_scoped(self.items, self.stages, f, self.exec.config.workload, pool);
    }

    /// Execute the fused pipeline and reduce the outputs into a single
    /// value — no output `Vec` is allocated. The scoped counterpart of
    /// [`Pipe::reduce`](crate::Pipe::reduce) (see it for the tree-combine
    /// shape and the associativity contract).
    ///
    /// ```rust
    /// # use youpipe::scope;
    /// let table: Vec<u64> = (0..100).collect();
    /// let sum = scope(|s| s.pipe(&table).map(|&x| x * 2).reduce(|a: u64, b| a + b));
    /// assert_eq!(sum, Some(2 * (0..100u64).sum::<u64>()));
    /// ```
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain or `op`.
    pub fn reduce<F>(self, op: F) -> Option<O>
    where
        F: Fn(O, O) -> O + Sync,
    {
        if self.items.is_empty() {
            return None;
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_reduce_scoped(
            self.items,
            self.stages,
            OptionReducer(op),
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline, folding outputs into an accumulator of a
    /// **different type** — the scoped counterpart of
    /// [`Pipe::fold`](crate::Pipe::fold) (see it for the associativity
    /// contract).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain, `f` or `combine`.
    pub fn fold<A, F, C>(self, init: A, f: F, combine: C) -> A
    where
        A: Clone + Send + Sync,
        F: Fn(A, O) -> A + Sync,
        C: Fn(A, A) -> A + Sync,
    {
        if self.items.is_empty() {
            return init;
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_fold_scoped(
            self.items,
            self.stages,
            init,
            f,
            combine,
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline and sum the outputs — the zero-copy
    /// `.map(f).sum()` shape (see [`Pipe::sum`](crate::Pipe::sum)). Empty
    /// input folds to the additive identity ([`Sum`](std::iter::Sum) over an
    /// empty iterator).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn sum(self) -> O
    where
        O: std::iter::Sum + Send,
    {
        if self.items.is_empty() {
            // The additive identity, without resolving the exec pool.
            return std::iter::empty().sum();
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_reduce_scoped(
            self.items,
            self.stages,
            SumReducer(PhantomData),
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline and count the outputs (post-filter) — no
    /// output buffer (see [`Pipe::count`](crate::Pipe::count)). The stage
    /// chain still runs on every item.
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn count(self) -> usize {
        if self.items.is_empty() {
            return 0;
        }
        let exec = self.exec.resolve();
        let pool = exec.as_pool();
        fused_reduce_scoped(
            self.items,
            self.stages,
            CountReducer,
            self.exec.config.workload,
            pool,
        )
    }

    /// Execute the fused pipeline and return the minimum output —
    /// `reduce(Ord::min)` (see [`reduce`](Self::reduce)). Returns `None` for
    /// an empty (or fully filtered) input.
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn min(self) -> Option<O>
    where
        O: Ord,
    {
        self.reduce(Ord::min)
    }

    /// Execute the fused pipeline and return the maximum output —
    /// `reduce(Ord::max)` (see [`min`](Self::min)).
    ///
    /// # Panics
    ///
    /// Propagates any panic raised by the stage chain.
    pub fn max(self) -> Option<O>
    where
        O: Ord,
    {
        self.reduce(Ord::max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::compute::ComputePool;

    #[test]
    fn test_scope_basic() {
        let multiplier = 3i32;
        let result = scope(|s| {
            s.pipe([1, 2, 3, 4, 5])
                .map(|x: i32| x * multiplier)
                .collect()
        });
        assert_eq!(result, vec![3, 6, 9, 12, 15]);
    }

    #[test]
    fn test_scope_par_map_via_collect() {
        // ScopedPipe::collect now drives the recursive work-stealing core,
        // so large inputs parallelise automatically.
        let offset = 100i32;
        let result = scope(|s| s.pipe(0..1000).map(|x: i32| x + offset).collect());
        let expected: Vec<i32> = (100..1100).collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_scope_chained_map_filter() {
        let factor = 7i32;
        let result = scope(|s| {
            s.pipe(0..30)
                .map(|x: i32| x * factor)
                .filter(|x: &i32| *x % 2 == 0)
                .map(|x: i32| x + 1)
                .collect()
        });
        let expected: Vec<i32> = (0..30)
            .map(|x| x * 7)
            .filter(|x| x % 2 == 0)
            .map(|x| x + 1)
            .collect();
        assert_eq!(result, expected);
    }

    /// The headline scope feature: borrow a *non-Copy, non-`'static`* value
    /// from outside the scope and use it inside the parallel closures. The
    /// previous `T: 'static` bound made this impossible — the closure would
    /// have failed to capture `&cached` because `'env` did not satisfy
    /// `'static`.
    #[test]
    fn test_scope_truly_non_static_borrow() {
        let cached: Vec<String> = (0..5).map(|i| format!("val{i}^2={}", i * i)).collect();
        // Borrow `cached` (non-Copy, lifetime-locked to the test frame) inside
        // the closure. Same-type map (`usize -> usize`) keeps us inside the
        // type-state constraint that `Pipeline` also imposes.
        let expected: Vec<usize> = cached.iter().map(String::len).collect();
        let result: Vec<usize> = scope(|s| {
            s.pipe(0..cached.len())
                .map(|i: usize| cached[i].len())
                .collect()
        });
        assert_eq!(result, expected);
    }

    #[test]
    fn test_scope_empty() {
        let result = scope(|s| {
            let items: Vec<i32> = vec![];
            s.pipe(items).map(|x: i32| x * 2).collect()
        });
        assert_eq!(result, Vec::<i32>::new());
    }

    /// Scoped pipelines support type-changing maps too (`i32 -> String`),
    /// mirroring the top-level `Pipeline<S, I, O>` fix.
    #[test]
    fn test_scope_type_changing_map() {
        let suffix = "!".to_string();
        let result: Vec<String> = scope(|s| {
            s.pipe(0..3)
                .map(|x: i32| x * 2)
                .map(|x: i32| format!("{x}{suffix}"))
                .collect()
        });
        assert_eq!(result, vec!["0!", "2!", "4!"]);
    }

    /// Multiple parallel pipelines in the same scope sharing one stack-local
    /// lookup table — the practical pattern that `scope` unlocks. Each
    /// `pipe(...)` borrows `table` by reference; without scope you'd have to
    /// `Arc` it or `clone()` per pipeline.
    #[test]
    fn test_scope_shared_lookup_across_pipelines() {
        let table: Vec<u64> = (0..1000u64)
            .map(|i| i.wrapping_mul(2_654_435_761))
            .collect();
        let total = scope(|s| {
            let lookup_hits: usize = s
                .pipe(0..table.len())
                .map(|i: usize| usize::from(table[i].is_multiple_of(2)))
                .collect()
                .into_iter()
                .sum();
            let sum: u64 = s
                .pipe(0..table.len())
                .map(|i: usize| table[i])
                .collect()
                .into_iter()
                .sum();
            (lookup_hits, sum)
        });
        // Sanity: every value the table holds equals the same computation done
        // sequentially. If the scope's borrowed refs were unsound, the sums
        // would diverge here.
        let expected_total: u64 = (0..1000u64).map(|i| i.wrapping_mul(2_654_435_761)).sum();
        let expected_hits: usize = (0..1000u64)
            .map(|i| i.wrapping_mul(2_654_435_761))
            .filter(|v| v % 2 == 0)
            .count();
        assert_eq!(total.0, expected_hits);
        assert_eq!(total.1, expected_total);
    }

    /// ScopedPipe supports a custom ComputePool — the headline use case is
    /// oversubscribing threads for blocking-IO workloads (e.g. file
    /// encryption) while still borrowing stack-local data by reference.
    #[test]
    fn test_scope_with_compute_pool() {
        let multiplier = 7i32;
        let pool = ComputePool::new(4);
        let result = scope(|s| {
            s.pipe(0..1000)
                .with_compute_pool(pool)
                .map(|x: i32| x * multiplier)
                .collect()
        });
        let expected: Vec<i32> = (0..1000).map(|x| x * 7).collect();
        assert_eq!(result, expected);
    }

    /// `for_each` with a custom pool inside a scope, borrowing a stack-local
    /// table.
    #[test]
    fn test_scope_with_compute_pool_for_each() {
        let table: Vec<i32> = (0..500).collect();
        let pool = ComputePool::new(4);
        let sum = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
        let s = sum.clone();
        scope(|scope| {
            scope
                .pipe(&table)
                .with_compute_pool(pool)
                .for_each(move |v: &i32| {
                    s.fetch_add(i64::from(*v), std::sync::atomic::Ordering::Relaxed);
                });
        });
        let expected: i64 = (0..500i64).sum();
        assert_eq!(sum.load(std::sync::atomic::Ordering::Relaxed), expected);
    }

    /// `with_oversubscribe` inside a scope — the convenience method works
    /// identically to `with_compute_pool` but without manual pool creation.
    #[test]
    fn test_scope_with_oversubscribe() {
        let multiplier = 5i32;
        let result = scope(|s| {
            s.pipe(0..1000)
                .with_oversubscribe(2)
                .map(|x: i32| x * multiplier)
                .collect()
        });
        let expected: Vec<i32> = (0..1000).map(|x| x * 5).collect();
        assert_eq!(result, expected);
    }

    /// The aggregation conveniences (`sum`/`count`/`min`/`max`) mirror the
    /// `PipeRef` surface: parallel path (n > 1, multi-core), filter chains,
    /// and the serial/empty edges.
    #[test]
    fn test_scope_aggregation_conveniences() {
        let table: Vec<u64> = (1..=100).collect();

        // Parallel no-filter path.
        let sum: u64 = scope(|s| s.pipe(0..table.len()).map(|i: usize| table[i]).sum());
        assert_eq!(sum, 5050);
        let count = scope(|s| s.pipe(0..table.len()).map(|i: usize| table[i]).count());
        assert_eq!(count, 100);
        assert_eq!(
            scope(|s| s.pipe(0..table.len()).map(|i: usize| table[i]).min()),
            Some(1)
        );
        assert_eq!(
            scope(|s| s.pipe(0..table.len()).map(|i: usize| table[i]).max()),
            Some(100)
        );

        // Filter chain: count/min/max honour post-filter survivors.
        let evens = scope(|s| {
            s.pipe(table.iter().copied())
                .filter(|v: &u64| v.is_multiple_of(2))
                .count()
        });
        assert_eq!(evens, 50);
        let min_even = scope(|s| {
            s.pipe(table.iter().copied())
                .filter(|v: &u64| v.is_multiple_of(2))
                .min()
        });
        assert_eq!(min_even, Some(2));
        let sum_evens: u64 = scope(|s| {
            s.pipe(table.iter().copied())
                .filter(|v: &u64| v.is_multiple_of(2))
                .sum()
        });
        assert_eq!(sum_evens, (2..=100).step_by(2).sum::<u64>());

        // Empty input folds to the aggregator identity.
        let empty: Vec<u64> = vec![];
        let empty_sum: u64 = scope(|s| s.pipe(empty.iter().copied()).sum());
        assert_eq!(empty_sum, 0);
        assert_eq!(scope(|s| s.pipe(empty.iter().copied()).count()), 0);
        assert_eq!(scope(|s| s.pipe(empty.iter().copied()).min()), None);

        // Single-item batch (serial shortcut path).
        let one: Vec<u64> = vec![7];
        assert_eq!(scope(|s| s.pipe(one.iter().copied()).max()), Some(7));
    }
}
