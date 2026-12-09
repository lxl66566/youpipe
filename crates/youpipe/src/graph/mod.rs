//! Typed DAG pipeline engine — the third engine alongside `pipe`
//! (compile-time fusion) and `stream` (channel-chained linear topology).
//!
//! `graph()` is a runtime DAG orchestration layer: it reuses the streaming
//! data plane (`handoff` channels) and schedulers (`ComputePool`,
//! `AsyncRuntime`, parking leases) and replaces only the topology assembly.
//! Nodes and edges are runtime data, so diamonds, multiple sources and
//! many-to-many fan-in compose without nesting pipelines inside closures.
//! Keep linear chains on `stream`/`pipe`; use `graph` for complex topologies
//! (no compile-time fusion, no seq reordering, no fences by design).
//!
//! # Type safety at the edges
//!
//! Every [`NodeHandle<I, O>`] pins its endpoint item types and
//! [`GraphBuilder::edge`] interlocks the two handles — `up: NodeHandle<UpIn,
//! T>` against `down: NodeHandle<T, DownOut>` — so an item-type mismatch is
//! a compile error while the topology stays runtime data. Handles are
//! stamped with their minting builder's identity, so a handle from another
//! builder panics with a builder-mismatch message at `edge`/terminal time.
//! The remaining
//! mistakes (cycles, dangling nodes, move-only producers with several
//! outgoing edges, duplicate names or edges) are pure runtime data and
//! reported together by `run()`'s validation pass.
//!
//! # Move by default, broadcast by opt-in
//!
//! Every producer delivers each item by **move** into its single outgoing
//! edge — no `Clone` bound on the item type — and a second outgoing edge is
//! a validation error. The `_broadcast` registrations
//! ([`node_broadcast`](GraphBuilder::node_broadcast),
//! [`source_broadcast`](GraphBuilder::source_broadcast), …) clone each item
//! to every open outgoing edge instead: `Clone` bound, any out-degree.

use std::{
    any::Any,
    future::Future,
    marker::PhantomData,
    sync::{Arc, Mutex},
};

use crate::{
    builder::PipelineConfig,
    executor::compute::ComputePool,
    handoff::{Broadcast, Unicast},
    runtime::{AsyncRuntime, DefaultRuntime},
    sync::{CancellationToken, RunOutcome},
};

mod async_exec;
mod exec;
mod fanin;
mod plan;

#[cfg(test)]
mod tests;

pub use crate::builder::{AsyncStageOptions, SyncStageOptions};

/// Per-node tuning for sync graph nodes ([`GraphBuilder::node_with`] /
/// [`GraphBuilder::node_expand_with`]): the streaming [`SyncStageOptions`]
/// under its graph name. `workers` pins the node's ComputePool worker count
/// (default: the run budget split evenly, every node at least one, capped at
/// one worker per 512 items of the run's known source size — `ceil(n / 512)`;
/// a pin is never capped); `buffer` pins the capacity of every outgoing edge
/// of the node (default: the configured `buffer_size` floored at the node's
/// producer count × 4).
pub type NodeOptions = SyncStageOptions;

/// Per-node tuning for async graph nodes (`GraphBuilder::node_async_with`,
/// `tokio-runtime`): the streaming [`AsyncStageOptions`] under its graph name.
/// `io_concurrency` pins the node's in-flight item bound (default 128);
/// `buffer` pins every outgoing edge's capacity as on [`NodeOptions`].
pub type AsyncNodeOptions = AsyncStageOptions;

/// Handle to one node registered on a [`GraphBuilder`].
///
/// The topology is runtime data; the endpoint item types `I` (input) and `O`
/// (output) are carried as `PhantomData<fn(I) -> O>` (covariant) so that
/// [`GraphBuilder::edge`] can type-interlock the two endpoints at compile
/// time. `Copy` — pass it to `edge` by value as often as needed.
///
/// The handle is stamped with its minting builder's identity: ids are
/// per-builder indices, so passing a handle to another builder's
/// `edge`/terminal panics with a builder-mismatch message instead of wiring
/// the wrong node.
pub struct NodeHandle<I, O> {
    /// Index into the minting builder's `GraphPlan::nodes`.
    id: usize,
    builder: plan::BuilderId,
    marker: PhantomData<fn(I) -> O>,
}

impl<I, O> NodeHandle<I, O> {
    /// The node's registration index (debugging / error reporting aid).
    #[must_use]
    pub fn id(&self) -> usize {
        self.id
    }
}

impl<I, O> Clone for NodeHandle<I, O> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<I, O> Copy for NodeHandle<I, O> {}

impl<I, O> std::fmt::Debug for NodeHandle<I, O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeHandle")
            .field("id", &self.id)
            .field("builder", &self.builder)
            .finish()
    }
}

/// Output-position marker of a [`GraphBuilder::sink_collect`] node: the
/// handle is `NodeHandle<T, Collect>`, and only such handles fit
/// [`GraphBuilder::run_collect`] — side-effect [`GraphBuilder::sink`]
/// handles (`NodeHandle<T, ()>`) are rejected at compile time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Collect;

/// Entry point for a typed DAG pipeline.
///
/// ```
/// use youpipe::graph;
///
/// // Diamond: load -> hash -> (fast, slow) -> merge -> collected output
/// let mut g = graph();
/// let src = g.source("load", 0..1_000u64);
/// let hash = g.node_broadcast("hash", |x: u64| x.wrapping_mul(2_654_435_761));
/// let fast = g.node("fast", |x: u64| x / 2);
/// let slow = g.node("slow", |x: u64| x * 3);
/// let merge = g.sink_collect("merge");
/// g.edge(src, hash)
///     .edge(hash, fast)
///     .edge(hash, slow)
///     .edge(fast, merge)
///     .edge(slow, merge);
/// let out = g.run_collect(merge);
/// let expected: u64 = (0..1_000u64)
///     .map(|x| {
///         let h = x.wrapping_mul(2_654_435_761);
///         h / 2 + h * 3
///     })
///     .sum();
/// assert_eq!(out.iter().sum::<u64>(), expected);
/// ```
#[must_use]
pub fn graph() -> GraphBuilder<DefaultRuntime> {
    GraphBuilder {
        plan: plan::GraphPlan::default(),
        config: PipelineConfig::default(),
        cancel: None,
        compute_pool: None,
        async_pool: None,
        outputs: Vec::new(),
    }
}

/// Builder for a typed DAG pipeline. Register nodes with
/// [`source`](Self::source) / [`node`](Self::node) / [`sink`](Self::sink)
/// (and their variants), connect them with [`edge`](Self::edge), then run to
/// whole-graph EOF with [`run`](Self::run) / [`try_run`](Self::try_run).
pub struct GraphBuilder<R: AsyncRuntime = DefaultRuntime> {
    pub(crate) plan: plan::GraphPlan,
    pub(crate) config: PipelineConfig,
    pub(crate) cancel: Option<CancellationToken>,
    pub(crate) compute_pool: Option<ComputePool>,
    pub(crate) async_pool: Option<R>,
    /// Shared collect-sink buffers indexed by node id (`None` for
    /// non-collect nodes and for the one a `run_collect` terminal took).
    pub(crate) outputs: Vec<Option<Box<dyn Any + Send>>>,
}

impl GraphBuilder<DefaultRuntime> {
    /// Switch the async runtime backend type (e.g. to a custom
    /// [`AsyncRuntime`] impl). Generic conversion in the
    /// spirit of `StreamPipe::with_async_pool`: the backend instance itself
    /// is built lazily per run, or attached with
    /// [`with_async_pool`](Self::with_async_pool) after switching.
    ///
    /// A previously attached backend instance of the old type is dropped.
    #[must_use]
    pub fn with_runtime<R: AsyncRuntime>(self) -> GraphBuilder<R> {
        GraphBuilder {
            plan: self.plan,
            config: self.config,
            cancel: self.cancel,
            compute_pool: self.compute_pool,
            async_pool: None,
            outputs: self.outputs,
        }
    }
}

/// Registration, wiring and terminals of the typed DAG builder: the node
/// methods build the type-erased spawn steps (`exec` / `async_exec`) at the
/// call site where the item types are still known.
impl<R: AsyncRuntime> GraphBuilder<R> {
    /// Iterator source: a single feeder pulls `iter` and moves each item
    /// into the source's single outgoing edge (no `Clone` bound). To feed
    /// several consumers use [`source_broadcast`](Self::source_broadcast).
    ///
    /// When `iter` reports its length up front (a `Vec`/slice-backed
    /// iterator), it joins the run's input size and the default sync/expand
    /// worker division caps at `ceil(n / 512)` workers per node (see
    /// [`NodeOptions`]).
    pub fn source<T, I>(&mut self, name: impl Into<Arc<str>>, iter: I) -> NodeHandle<(), T>
    where
        T: Send + Unpin + 'static,
        I: IntoIterator<Item = T> + Send + 'static,
        // The single feeder job pulls the iterator on another thread.
        I::IntoIter: Send + 'static,
    {
        let iter = iter.into_iter();
        let items = exact_item_count(&iter);
        let id = self.plan.push_node(
            name.into(),
            plan::NodeKind::Source,
            plan::Fanout::Move,
            plan::NodeOpts::default(),
            exec::source_spawn::<T, I::IntoIter, Unicast<T>>(iter),
        );
        self.plan.set_source_items(id, items);
        self.plan.handle(id)
    }

    /// Broadcast variant of [`source`](Self::source): a single feeder pulls
    /// `iter` and clones each item to every open outgoing edge, so the item
    /// type carries the `Clone` bound and any out-degree is valid (wrap
    /// bulky payloads in `Arc` for cheap fan-out).
    pub fn source_broadcast<T, I>(
        &mut self,
        name: impl Into<Arc<str>>,
        iter: I,
    ) -> NodeHandle<(), T>
    where
        T: Send + Clone + Unpin + 'static,
        I: IntoIterator<Item = T> + Send + 'static,
        // The single feeder job pulls the iterator on another thread.
        I::IntoIter: Send + 'static,
    {
        let iter = iter.into_iter();
        let items = exact_item_count(&iter);
        let id = self.plan.push_node(
            name.into(),
            plan::NodeKind::Source,
            plan::Fanout::Broadcast,
            plan::NodeOpts::default(),
            exec::source_spawn::<T, I::IntoIter, Broadcast<T>>(iter),
        );
        self.plan.set_source_items(id, items);
        self.plan.handle(id)
    }

    /// Pull-based async source: one runtime task calls `f` repeatedly;
    /// `None` ends the stream. Runs on the async runtime backend; the
    /// downstream edge carries an async sender. Moves each item into the
    /// source's single outgoing edge (no `Clone` bound); for several
    /// consumers use
    /// [`source_async_broadcast`](Self::source_async_broadcast).
    pub fn source_async<T, F, Fut>(&mut self, name: impl Into<Arc<str>>, f: F) -> NodeHandle<(), T>
    where
        T: Send + Unpin + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<T>> + Send,
    {
        let id = self.plan.push_node(
            name.into(),
            plan::NodeKind::SourceAsync,
            plan::Fanout::Move,
            plan::NodeOpts::default(),
            async_exec::source_async_spawn::<T, F, Fut, async_exec::AsyncUnicast<T>>(f),
        );
        self.plan.handle(id)
    }

    /// Broadcast variant of [`source_async`](Self::source_async): one
    /// runtime task calls `f` repeatedly, cloning each item to every open
    /// outgoing edge (`Clone` bound, any out-degree).
    pub fn source_async_broadcast<T, F, Fut>(
        &mut self,
        name: impl Into<Arc<str>>,
        f: F,
    ) -> NodeHandle<(), T>
    where
        T: Send + Clone + Unpin + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<T>> + Send,
    {
        let id = self.plan.push_node(
            name.into(),
            plan::NodeKind::SourceAsync,
            plan::Fanout::Broadcast,
            plan::NodeOpts::default(),
            async_exec::source_async_spawn::<T, F, Fut, async_exec::AsyncBroadcast<T>>(f),
        );
        self.plan.handle(id)
    }

    /// Sync CPU node: `f: Fn(I) -> O` runs on the ComputePool. The output
    /// moves into the node's single outgoing edge — no `Clone` bound on `O`;
    /// to fan one output out to several consumers use
    /// [`node_broadcast`](Self::node_broadcast). Multiple workers (see
    /// [`NodeOptions`]) share every input edge and the output edge.
    pub fn node<I, O, F>(&mut self, name: impl Into<Arc<str>>, f: F) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Unpin + 'static,
        F: Fn(I) -> O + Send + Sync + 'static,
    {
        self.node_with(name, NodeOptions::new(), f)
    }

    /// [`Self::node`] with per-node tuning — see [`NodeOptions`].
    pub fn node_with<I, O, F>(
        &mut self,
        name: impl Into<Arc<str>>,
        opts: NodeOptions,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Unpin + 'static,
        F: Fn(I) -> O + Send + Sync + 'static,
    {
        let name: Arc<str> = name.into();
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Sync,
            plan::Fanout::Move,
            plan::NodeOpts {
                workers: opts.workers,
                buffer: opts.buffer,
                io_concurrency: None,
            },
            exec::node_spawn::<I, O, F, Unicast<O>>(name, f),
        );
        self.plan.handle(id)
    }

    /// Broadcast variant of [`node`](Self::node): every open outgoing edge
    /// receives a clone of each output, so `O` carries the `Clone` bound and
    /// any out-degree is valid (wrap bulky payloads in `Arc` for cheap
    /// fan-out).
    pub fn node_broadcast<I, O, F>(&mut self, name: impl Into<Arc<str>>, f: F) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Clone + Unpin + 'static,
        F: Fn(I) -> O + Send + Sync + 'static,
    {
        self.node_broadcast_with(name, NodeOptions::new(), f)
    }

    /// [`Self::node_broadcast`] with per-node tuning — see [`NodeOptions`].
    pub fn node_broadcast_with<I, O, F>(
        &mut self,
        name: impl Into<Arc<str>>,
        opts: NodeOptions,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Clone + Unpin + 'static,
        F: Fn(I) -> O + Send + Sync + 'static,
    {
        let name: Arc<str> = name.into();
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Sync,
            plan::Fanout::Broadcast,
            plan::NodeOpts {
                workers: opts.workers,
                buffer: opts.buffer,
                io_concurrency: None,
            },
            exec::node_spawn::<I, O, F, Broadcast<O>>(name, f),
        );
        self.plan.handle(id)
    }

    /// Sync one-to-many node: `f` expands one input into zero or more
    /// outputs by pushing into a per-worker reused scratch `Vec` (zero
    /// steady-state allocation). Each expanded item moves into the node's
    /// single outgoing edge like a [`node`](Self::node) output; for several
    /// consumers use
    /// [`node_expand_broadcast`](Self::node_expand_broadcast).
    pub fn node_expand<I, O, F>(&mut self, name: impl Into<Arc<str>>, f: F) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Unpin + 'static,
        F: Fn(I, &mut Vec<O>) + Send + Sync + 'static,
    {
        self.node_expand_with(name, NodeOptions::new(), f)
    }

    /// [`Self::node_expand`] with per-node tuning — see [`NodeOptions`].
    pub fn node_expand_with<I, O, F>(
        &mut self,
        name: impl Into<Arc<str>>,
        opts: NodeOptions,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Unpin + 'static,
        F: Fn(I, &mut Vec<O>) + Send + Sync + 'static,
    {
        let name: Arc<str> = name.into();
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Expand,
            plan::Fanout::Move,
            plan::NodeOpts {
                workers: opts.workers,
                buffer: opts.buffer,
                io_concurrency: None,
            },
            exec::expand_node_spawn::<I, O, F, Unicast<O>>(name, f),
        );
        self.plan.handle(id)
    }

    /// Broadcast variant of [`node_expand`](Self::node_expand): every open
    /// outgoing edge receives a clone of each expanded output (`Clone`
    /// bound, any out-degree).
    pub fn node_expand_broadcast<I, O, F>(
        &mut self,
        name: impl Into<Arc<str>>,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Clone + Unpin + 'static,
        F: Fn(I, &mut Vec<O>) + Send + Sync + 'static,
    {
        self.node_expand_broadcast_with(name, NodeOptions::new(), f)
    }

    /// [`Self::node_expand_broadcast`] with per-node tuning — see
    /// [`NodeOptions`].
    pub fn node_expand_broadcast_with<I, O, F>(
        &mut self,
        name: impl Into<Arc<str>>,
        opts: NodeOptions,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Clone + Unpin + 'static,
        F: Fn(I, &mut Vec<O>) + Send + Sync + 'static,
    {
        let name: Arc<str> = name.into();
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Expand,
            plan::Fanout::Broadcast,
            plan::NodeOpts {
                workers: opts.workers,
                buffer: opts.buffer,
                io_concurrency: None,
            },
            exec::expand_node_spawn::<I, O, F, Broadcast<O>>(name, f),
        );
        self.plan.handle(id)
    }

    /// Async IO node: `f: Fn(I) -> Future<Output = O>` with up to
    /// `io_concurrency` items in flight on the async runtime backend (see
    /// [`AsyncNodeOptions`]). The output moves into the node's single
    /// outgoing edge (no `Clone` bound); for several consumers use
    /// [`node_async_broadcast`](Self::node_async_broadcast). Gated behind
    /// the `tokio-runtime` feature like the stream engine's async stage API.
    #[cfg(feature = "tokio-runtime")]
    pub fn node_async<I, O, F, Fut>(&mut self, name: impl Into<Arc<str>>, f: F) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Unpin + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = O> + Send,
    {
        self.node_async_with(name, AsyncNodeOptions::new(), f)
    }

    /// [`Self::node_async`] with per-node tuning — see
    /// [`AsyncNodeOptions`]. Gated behind the `tokio-runtime` feature.
    #[cfg(feature = "tokio-runtime")]
    pub fn node_async_with<I, O, F, Fut>(
        &mut self,
        name: impl Into<Arc<str>>,
        opts: AsyncNodeOptions,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Unpin + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = O> + Send,
    {
        let name: Arc<str> = name.into();
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Async,
            plan::Fanout::Move,
            plan::NodeOpts {
                workers: None,
                buffer: opts.buffer,
                io_concurrency: opts.io_concurrency,
            },
            async_exec::node_async_spawn::<I, O, F, Fut, async_exec::AsyncUnicast<O>>(name, f),
        );
        self.plan.handle(id)
    }

    /// Broadcast variant of [`node_async`](Self::node_async): every open
    /// outgoing edge receives a clone of each output (`Clone` bound, any
    /// out-degree). Gated behind the `tokio-runtime` feature.
    #[cfg(feature = "tokio-runtime")]
    pub fn node_async_broadcast<I, O, F, Fut>(
        &mut self,
        name: impl Into<Arc<str>>,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Clone + Unpin + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = O> + Send,
    {
        self.node_async_broadcast_with(name, AsyncNodeOptions::new(), f)
    }

    /// [`Self::node_async_broadcast`] with per-node tuning — see
    /// [`AsyncNodeOptions`]. Gated behind the `tokio-runtime` feature.
    #[cfg(feature = "tokio-runtime")]
    pub fn node_async_broadcast_with<I, O, F, Fut>(
        &mut self,
        name: impl Into<Arc<str>>,
        opts: AsyncNodeOptions,
        f: F,
    ) -> NodeHandle<I, O>
    where
        I: Send + Unpin + 'static,
        O: Send + Clone + Unpin + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = O> + Send,
    {
        let name: Arc<str> = name.into();
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Async,
            plan::Fanout::Broadcast,
            plan::NodeOpts {
                workers: None,
                buffer: opts.buffer,
                io_concurrency: opts.io_concurrency,
            },
            async_exec::node_async_spawn::<I, O, F, Fut, async_exec::AsyncBroadcast<O>>(name, f),
        );
        self.plan.handle(id)
    }

    /// Sink: side-effect consumer, fixed at one worker. For a multi-worker
    /// consumer use [`node`](Self::node) and ignore its output.
    pub fn sink<I, F>(&mut self, name: impl Into<Arc<str>>, f: F) -> NodeHandle<I, ()>
    where
        I: Send + Unpin + 'static,
        F: Fn(I) + Send + Sync + 'static,
    {
        let name: Arc<str> = name.into();
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Sink,
            plan::Fanout::Move,
            plan::NodeOpts::default(),
            exec::sink_spawn::<I, F>(name, f),
        );
        self.plan.handle(id)
    }

    /// Collecting sink: accumulates every item that reaches the node into a
    /// `Vec` returned by [`run_collect`](Self::run_collect). Like
    /// [`sink`](Self::sink) fixed at one worker; the handle's output marker
    /// is [`Collect`] so only a collect-sink handle fits `run_collect` —
    /// one handle, or a tuple of up to four when the graph has several
    /// collecting endpoints.
    ///
    /// Item order follows delivery order (multi-worker upstreams interleave);
    /// sort at the call site when order matters.
    ///
    /// # Panics
    ///
    /// A graph containing a collect sink must be run through
    /// [`run_collect`](Self::run_collect) or one of its `try_`/`_checked`
    /// variants; a plain [`run`](Self::run) panics instead of silently
    /// dropping the collected items.
    pub fn sink_collect<T>(&mut self, name: impl Into<Arc<str>>) -> NodeHandle<T, Collect>
    where
        T: Send + Unpin + 'static,
    {
        let name: Arc<str> = name.into();
        let buf: Arc<Mutex<Vec<T>>> = Arc::new(Mutex::new(Vec::new()));
        let id = self.plan.push_node(
            Arc::clone(&name),
            plan::NodeKind::Sink,
            plan::Fanout::Move,
            plan::NodeOpts::default(),
            exec::collect_spawn::<T>(Arc::clone(&buf)),
        );
        if self.outputs.len() <= id {
            self.outputs.resize_with(id + 1, || None);
        }
        self.outputs[id] = Some(Box::new(buf));
        self.plan.handle(id)
    }

    /// Connect `up`'s output to `down`'s input. The item type is pinned by
    /// the two handles (compile-time check); the `(up_id, down_id)` pair is
    /// recorded as runtime data. Duplicate node pairs are rejected at
    /// `run()`-time validation.
    ///
    /// The edge never clones — the item's `Clone` bound (if any) comes from
    /// the producing node's registration: `_broadcast` variants require it,
    /// the move-only defaults do not.
    pub fn edge<UpIn, T, DownOut>(
        &mut self,
        up: NodeHandle<UpIn, T>,
        down: NodeHandle<T, DownOut>,
    ) -> &mut Self
    where
        T: Send + Unpin + 'static,
    {
        self.check_owned(up.id, up.builder);
        self.check_owned(down.id, down.builder);
        let up_async = self.plan.nodes[up.id].kind.is_async();
        let down_async = self.plan.nodes[down.id].kind.is_async();
        self.plan.edges.push(plan::EdgePlan {
            up: up.id,
            down: down.id,
            connector: plan::make_connector::<T>(up_async, down_async),
        });
        self
    }

    /// Cross-builder handle guard for every handle-consuming entry point
    /// (see [`NodeHandle`]'s stamp): one integer compare on the cold
    /// registration / terminal paths.
    fn check_owned(&self, id: usize, builder: plan::BuilderId) {
        assert!(
            builder == self.plan.builder,
            "graph: node handle {id} was minted by another GraphBuilder"
        );
    }

    /// Attach a custom [`ComputePool`] for sync nodes and feeders (default:
    /// the global pool). Same semantics as `StreamPipe::with_compute_pool`.
    #[must_use]
    pub fn with_compute_pool(mut self, pool: ComputePool) -> Self {
        self.compute_pool = Some(pool);
        self
    }

    /// Pin the compute-worker budget divided across sync nodes. Same
    /// semantics as `StreamPipe::with_compute_workers`.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0` (see [`PipelineConfig::with_compute_workers`]).
    #[must_use]
    pub fn with_compute_workers(mut self, n: usize) -> Self {
        self.config.set_compute_workers(n);
        self
    }

    /// Set the per-edge buffer capacity between nodes (floored at the
    /// producing node's worker count × 4; a node's `buffer` pin overrides
    /// its own outgoing edges). Same semantics as
    /// `StreamPipe::with_buffer_size`.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0` (see [`PipelineConfig::with_buffer_size`]).
    #[must_use]
    pub fn with_buffer_size(mut self, n: usize) -> Self {
        self.config = self.config.with_buffer_size(n);
        self
    }

    /// Attach a [`CancellationToken`]: every worker / feeder / task checks it
    /// between claim batches — the batched data plane once per claim batch
    /// (up to that many items can be accepted after `cancel()`), per-item
    /// paths per item — and drains fast once fired. A batch accepted before
    /// the fire is mapped and delivered in full: delivery never consults the
    /// token, so the emitted set is independent of ring pressure. `run` then
    /// returns normally (use [`run_checked`](Self::run_checked) to observe
    /// the cancellation instead of checking the token yourself). A worker
    /// panic also cancels the token (user-supplied or internal) to
    /// accelerate the drain.
    #[must_use]
    pub fn with_cancel(mut self, token: CancellationToken) -> Self {
        self.cancel = Some(token);
        self
    }

    /// Attach a managed async runtime backend so async nodes and sources
    /// reuse it across runs instead of building a transient one per `run()`
    /// (same rationale as `StreamPipe::with_async_pool`).
    #[must_use]
    pub fn with_async_pool(mut self, rt: R) -> Self {
        self.async_pool = Some(rt);
        self
    }

    /// Run to whole-graph EOF, returning the async-runtime construction
    /// error instead of panicking.
    ///
    /// # Panics
    ///
    /// Panics on topology validation failure (message names the offending
    /// nodes). A panic inside any node/feeder/task is re-raised on the
    /// calling thread after the graph drained (first panic wins).
    pub fn try_run(self) -> std::io::Result<()> {
        exec::run_graph(self)
    }

    /// [`try_run`](Self::try_run)'s unwrap-style wrapper.
    ///
    /// # Panics
    ///
    /// Same contract as [`try_run`](Self::try_run); an `Err` (async-runtime
    /// construction failure) panics here.
    pub fn run(self) {
        self.try_run()
            .expect("graph run: failed to build async runtime (see try_run)");
    }

    /// Run the graph and report whether it completed or was cancelled —
    /// [`run`](Self::run)'s opt-in counterpart that makes the cancelled
    /// short-circuit observable.
    ///
    /// Identical execution to [`run`](Self::run) (same validation panics,
    /// same panic re-raising — a node panic unwinds the caller before any
    /// outcome exists); the only addition is one token read after every sink
    /// drained. Side-effect sinks keep no count, so the outcome is
    /// `RunOutcome<()>` with `emitted == 0` — for a counted partial use a
    /// collect sink with [`run_collect_checked`](Self::run_collect_checked).
    /// With no token attached the outcome is always
    /// [`Completed`](RunOutcome::Completed).
    ///
    /// # Panics
    ///
    /// Same contract as [`run`](Self::run).
    pub fn run_checked(self) -> RunOutcome<()> {
        self.try_run_checked()
            .expect("graph run: failed to build async runtime (see try_run)")
    }

    /// Fallible counterpart to [`run_checked`](Self::run_checked), as
    /// [`try_run`](Self::try_run) is to [`run`](Self::run).
    ///
    /// # Panics
    ///
    /// Same contract as [`try_run`](Self::try_run).
    pub fn try_run_checked(self) -> std::io::Result<RunOutcome<()>> {
        let token = self.cancel.clone();
        exec::run_graph(self)?;
        // `emitted == 0`: side-effect sinks keep no count (see
        // `run_checked`). A worker panic cancels the token too, but
        // `run_graph` re-raises it above, so this read only sees user
        // cancellation.
        Ok(RunOutcome::classify((), 0, token.as_ref()))
    }

    /// Run to whole-graph EOF and return the claimed collect sinks'
    /// accumulated items — one `Vec` per sink (`run_collect(h)`), tupled
    /// like the handles for several (`run_collect((h1, h2))`, up to four;
    /// `run_collect_checked` reports the sinks' combined `emitted`).
    /// `try_run_collect` / `run_collect_checked` /
    /// `try_run_collect_checked` follow the [`run`](Self::run) family's
    /// naming.
    ///
    /// # Panics
    ///
    /// Same contract as [`run`](Self::run); additionally every collect sink
    /// of the graph must be claimed here (a handle left out would drop its
    /// items silently).
    pub fn run_collect<S: CollectSet>(self, sinks: S) -> S::Items {
        self.try_run_collect(sinks)
            .expect("graph run: failed to build async runtime (see try_run_collect)")
    }

    /// [`run_collect`](Self::run_collect) returning the async-runtime
    /// construction error instead of panicking.
    ///
    /// # Panics
    ///
    /// Same contract as [`try_run`](Self::try_run).
    pub fn try_run_collect<S: CollectSet>(mut self, sinks: S) -> std::io::Result<S::Items> {
        let buffers = sinks.claim(&mut self);
        exec::run_graph(self)?;
        Ok(S::drain(buffers))
    }

    /// [`run_collect`](Self::run_collect) with the cancelled/completed
    /// outcome: `emitted` counts the items every claimed sink received
    /// before the drain (`emitted` is the combined total across sinks).
    ///
    /// # Panics
    ///
    /// Same contract as [`run_collect`](Self::run_collect).
    pub fn run_collect_checked<S: CollectSet>(self, sinks: S) -> RunOutcome<S::Items> {
        self.try_run_collect_checked(sinks)
            .expect("graph run: failed to build async runtime (see try_run_collect)")
    }

    /// Fallible counterpart to [`run_collect_checked`](Self::run_collect_checked).
    ///
    /// # Panics
    ///
    /// Same contract as [`try_run`](Self::try_run).
    pub fn try_run_collect_checked<S: CollectSet>(
        mut self,
        sinks: S,
    ) -> std::io::Result<RunOutcome<S::Items>> {
        let token = self.cancel.clone();
        let buffers = sinks.claim(&mut self);
        exec::run_graph(self)?;
        let items = S::drain(buffers);
        let emitted = S::emitted_total(&items);
        Ok(RunOutcome::classify(items, emitted, token.as_ref()))
    }

    /// Take the shared buffer of the collect sink `sink`, clearing its slot
    /// so the run's uncollected-collector check does not fire for it.
    fn take_output<T: 'static>(&mut self, sink: NodeHandle<T, Collect>) -> Arc<Mutex<Vec<T>>> {
        self.check_owned(sink.id, sink.builder);
        let slot = self
            .outputs
            .get_mut(sink.id)
            .and_then(Option::take)
            .unwrap_or_else(|| panic!("graph: node {} is not a collect-sink handle", sink.id));
        let buf: Arc<Mutex<Vec<T>>> = *slot
            .downcast()
            .expect("graph: internal type mismatch on a collect-sink buffer");
        buf
    }
}

/// The collect sinks one run terminal claims: a single collect-sink handle
/// or a tuple of up to four, each claiming its sink's shared buffer before
/// the run and draining it after ([`GraphBuilder::run_collect`] and
/// variants are generic over this).
pub trait CollectSet {
    /// Drained items: one `Vec` per claimed sink, tupled like the handles.
    type Items;
    /// The claimed buffers ([`CollectSet::claim`]'s output, consumed by
    /// [`CollectSet::drain`]).
    type Buffers;
    /// Claim every sink's buffer from `builder`, clearing each slot so the
    /// run's uncollected-collector check passes for it. Runs before the
    /// graph; a builder-mismatched or non-collect handle panics here.
    fn claim<R: AsyncRuntime>(self, builder: &mut GraphBuilder<R>) -> Self::Buffers;
    /// Take the accumulated items out of the claimed buffers.
    fn drain(buffers: Self::Buffers) -> Self::Items;
    /// Combined item count of the drained items (the `_checked` terminals'
    /// `emitted`).
    fn emitted_total(items: &Self::Items) -> usize;
}

impl<T: 'static> CollectSet for NodeHandle<T, Collect> {
    type Buffers = Arc<Mutex<Vec<T>>>;
    type Items = Vec<T>;

    fn claim<R: AsyncRuntime>(self, builder: &mut GraphBuilder<R>) -> Self::Buffers {
        builder.take_output(self)
    }

    fn drain(buffer: Self::Buffers) -> Self::Items {
        take_items(&buffer)
    }

    fn emitted_total(items: &Self::Items) -> usize {
        items.len()
    }
}

macro_rules! collect_set_tuple {
    ($(($T:ident, $idx:tt)),+) => {
        impl<$($T: 'static),+> CollectSet for ($(NodeHandle<$T, Collect>,)+) {
            type Items = ($(Vec<$T>,)+);
            type Buffers = ($(Arc<Mutex<Vec<$T>>>,)+);

            fn claim<R: AsyncRuntime>(self, builder: &mut GraphBuilder<R>) -> Self::Buffers {
                ($(builder.take_output(self.$idx),)+)
            }

            fn drain(buffers: Self::Buffers) -> Self::Items {
                ($(take_items(&buffers.$idx),)+)
            }

            fn emitted_total(items: &Self::Items) -> usize {
                0 $(+ items.$idx.len())+
            }
        }
    };
}

collect_set_tuple!((A, 0), (B, 1));
collect_set_tuple!((A, 0), (B, 1), (C, 2));
collect_set_tuple!((A, 0), (B, 1), (C, 2), (D, 3));

/// Exact item count of a source iterator: `size_hint`'s upper bound equals
/// its lower bound. Sources whose length is not known up front (a filtered
/// iterator, an async source) leave the run's input size unknown.
fn exact_item_count<I: Iterator>(iter: &I) -> Option<usize> {
    let (lower, upper) = iter.size_hint();
    (upper == Some(lower)).then_some(lower)
}

/// Move the accumulated items out of a collect-sink buffer. `mem::take` under
/// the lock works even while a finished worker's `Arc` clone is still
/// dropping: the worker released the mutex before decrementing the run's
/// completion counter, so the lock observes every push.
fn take_items<T>(buf: &Arc<Mutex<Vec<T>>>) -> Vec<T> {
    std::mem::take(
        &mut *buf
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    )
}
