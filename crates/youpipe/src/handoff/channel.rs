use std::{
    future::Future,
    mem::{MaybeUninit, size_of},
    ptr,
    task::Poll,
};

use crossfire::{mpmc, mpsc};

// Channel identity for `crossfire-trace` forensics: the shared `ChannelShared`
// address is stable for the channel's lifetime, letting per-thread trace logs
// be grouped by channel when replaying a hang. Same feature gate as the
// crossfire `trace_log` episodes (zero cost when off).
#[cfg(feature = "crossfire-trace")]
macro_rules! trace_ch {
    ($shared:expr, $op:expr) => {
        log::debug!("{} @{:p}", $op, std::ptr::from_ref($shared));
    };
}

// ── hotpath data-plane probes (feature-gated, zero-cost when off) ──
//
// Every crossfire wrapper below carries `#[hotpath::measure(impl_type)]`,
// making the data plane attributable: producers blocked inside crossfire
// previously showed zero worker-side activity (todo P0 #1 evidence). Caliber:
// - attribution only — the per-call guard inflates absolute ns/item; compare distributions across
//   scenarios, never against unprobed wall time.
// - generic methods aggregate all `T` monomorphizations under one label.
// - the trait impls (SendItem/RecvItem/AsyncRecvItem) delegate to these inherent methods, so every
//   call funnels through exactly one probe.

// ── crossfire error mapping (todo #13) ──
//
// Every try_send / try_recv wrapper below maps crossfire's enums onto ours
// one-for-one; these two helpers hold that mapping once instead of one
// hand-copied match per wrapper (eight copies before).

/// Map crossfire's non-blocking send error onto [`TrySendError`] (item
/// handed back in both variants).
fn map_send_err<T>(e: crossfire::TrySendError<T>) -> TrySendError<T> {
    match e {
        crossfire::TrySendError::Full(v) => TrySendError::Full(v),
        crossfire::TrySendError::Disconnected(v) => TrySendError::Closed(v),
    }
}

/// Map crossfire's non-blocking recv error onto [`TryRecvError`].
fn map_recv_err(e: crossfire::TryRecvError) -> TryRecvError {
    match e {
        crossfire::TryRecvError::Empty => TryRecvError::Empty,
        crossfire::TryRecvError::Disconnected => TryRecvError::Closed,
    }
}

/// Blocking MPMC sender.
pub struct SyncSender<T: Send + 'static> {
    tx: crossfire::MTx<mpmc::Array<T>>,
}

/// Blocking MPMC receiver.
pub struct SyncReceiver<T: Send + 'static> {
    rx: crossfire::MRx<mpmc::Array<T>>,
}

/// Alias for [`SyncSender`].
pub type Sender<T> = SyncSender<T>;
/// Alias for [`SyncReceiver`].
pub type Receiver<T> = SyncReceiver<T>;

/// Create a bounded blocking MPMC channel.
#[must_use]
pub fn channel<T: Send + 'static>(capacity: usize) -> (SyncSender<T>, SyncReceiver<T>) {
    channel_inner(capacity, super::ring_recycle_enabled())
}

/// Graph-edge MPMC channel: the same construction under the graph engine's
/// own `YOUPIPE_GRAPH_RING_CACHE` scope (see `handoff::graph_ring_recycle_enabled`).
pub(crate) fn graph_channel<T: Send + 'static>(
    capacity: usize,
) -> (SyncSender<T>, SyncReceiver<T>) {
    channel_inner(capacity, super::graph_ring_recycle_enabled())
}

fn channel_inner<T: Send + 'static>(
    capacity: usize,
    recycle: bool,
) -> (SyncSender<T>, SyncReceiver<T>) {
    if recycle {
        if let Some((tx, rx)) = super::ring_cache::recycled::<mpmc::Array<T>, _, _>(capacity) {
            return (SyncSender { tx }, SyncReceiver { rx });
        }
        let (tx, rx) = mpmc::bounded_blocking::<T>(capacity);
        super::ring_cache::park_shared(capacity, size_of::<T>(), tx.shared_handle());
        return (SyncSender { tx }, SyncReceiver { rx });
    }
    let (tx, rx) = mpmc::bounded_blocking::<T>(capacity);
    (SyncSender { tx }, SyncReceiver { rx })
}

impl<T: Send + 'static> SyncSender<T> {
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "SyncSender"))]
    pub fn send(&self, item: T) -> Result<(), ChannelError> {
        #[cfg(feature = "crossfire-trace")]
        trace_ch!(&**self.tx, "tx send");
        self.tx.send(item).map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "SyncSender"))]
    pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        self.tx.try_send(item).map_err(map_send_err)
    }

    /// Non-blocking batch send of the longest free prefix of `buf`; returns
    /// the count sent. Backpressure granularity is unchanged: callers fall
    /// back to per-item blocking [`Self::send`] for the remainder, parking
    /// per item exactly as the per-item path would.
    ///
    /// # Safety
    ///
    /// Every slot of `buf` must be initialized on entry. The sent prefix
    /// (the returned count's worth of slots) is moved out — reading or
    /// dropping those slots again is undefined behavior; the remainder stays
    /// initialized and owned by the caller.
    ///
    /// Probe caliber: one hotpath guard per *batch* (see
    /// [`SyncReceiver::try_recv_batch`]).
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "SyncSender"))]
    pub unsafe fn try_send_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: the caller upholds the initialization/move-out contract
        // (see `# Safety`); the crossfire call moves out exactly the sent
        // prefix it reports.
        unsafe { self.tx.try_send_batch(buf) }
    }
}

impl<T: Send + 'static> Clone for SyncSender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<T: Send + 'static> SyncReceiver<T> {
    /// The underlying crossfire MPMC receiver. Crate-internal: the graph
    /// fan-in anchor parks registered on every input ring at once via
    /// `crossfire::select::Select` (any-of-N wait — see `graph::fanin`).
    pub(crate) fn crossfire_rx(&self) -> &crossfire::MRx<mpmc::Array<T>> {
        &self.rx
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "SyncReceiver"))]
    pub fn recv(&self) -> Result<T, ChannelError> {
        #[cfg(feature = "crossfire-trace")]
        trace_ch!(&**self.rx, "rx recv");
        self.rx.recv().map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "SyncReceiver"))]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.rx.try_recv().map_err(map_recv_err)
    }

    /// Non-blocking batch claim of the ready run into `buf` (a typed Vec's
    /// `spare_capacity_mut()`); returns the count claimed. 0 means nothing
    /// is ready right now — NOT an Empty/Closed verdict (`try_recv`
    /// distinguishes). Amortizes the ring's per-item cursor CAS over the
    /// batch ([`Self::try_recv`] stays the single-item contract).
    ///
    /// Probe caliber: one hotpath guard per *batch*, not per item —
    /// per-item attribution lives in the p50 divided by the mean batch
    /// size; do not compare its per-call p50 against `try_recv`'s directly.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "SyncReceiver"))]
    pub fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        self.rx.try_recv_batch(buf)
    }

    /// Whether every sender has been dropped — one load of the tx-count
    /// line, written only on sender drop, so it never bounces while the
    /// channel is open. Lets a 0-count [`Self::try_recv_batch`] resolve to
    /// Empty without re-walking the ring via [`Self::try_recv`] (review
    /// P-6: that second walk doubled the stamp/head cache-line traffic of
    /// empty-ring polling under a crowd of workers).
    #[must_use]
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "SyncReceiver"))]
    pub fn is_disconnected(&self) -> bool {
        self.rx.is_disconnected()
    }
}

impl<T: Send + 'static> Clone for SyncReceiver<T> {
    fn clone(&self) -> Self {
        Self {
            rx: self.rx.clone(),
        }
    }
}

/// Caller-owned waker-node cache slot for cross-episode reuse in async
/// recv/send loops (see [`AsyncReceiver::recv_cached`] /
/// [`AsyncSender::send_cached`]): a task loop that parks per item otherwise
/// pays one ~48B allocation per park episode; with a slot it pays one per
/// task. One slot per endpoint, local to the loop's task.
pub type WakerSlot = crossfire::AsyncWakerSlot<crossfire::ArcWaker>;

/// Async MPMC sender.
pub struct AsyncSender<T: Send + Unpin + 'static> {
    tx: crossfire::MAsyncTx<mpmc::Array<T>>,
}

/// Async MPMC receiver.
pub struct AsyncReceiver<T: Send + Unpin + 'static> {
    rx: crossfire::MAsyncRx<mpmc::Array<T>>,
}

/// Create a bounded async MPMC channel.
#[must_use]
pub fn async_channel<T: Send + Unpin + 'static>(
    capacity: usize,
) -> (AsyncSender<T>, AsyncReceiver<T>) {
    async_channel_inner(capacity, super::ring_recycle_enabled())
}

/// Graph-edge async MPMC channel: the same construction under the graph
/// engine's own `YOUPIPE_GRAPH_RING_CACHE` scope.
pub(crate) fn graph_async_channel<T: Send + Unpin + 'static>(
    capacity: usize,
) -> (AsyncSender<T>, AsyncReceiver<T>) {
    async_channel_inner(capacity, super::graph_ring_recycle_enabled())
}

fn async_channel_inner<T: Send + Unpin + 'static>(
    capacity: usize,
    recycle: bool,
) -> (AsyncSender<T>, AsyncReceiver<T>) {
    if recycle {
        if let Some((tx, rx)) = super::ring_cache::recycled::<mpmc::Array<T>, _, _>(capacity) {
            return (AsyncSender { tx }, AsyncReceiver { rx });
        }
        let (tx, rx) = mpmc::bounded_async::<T>(capacity);
        super::ring_cache::park_shared(capacity, size_of::<T>(), tx.shared_handle());
        return (AsyncSender { tx }, AsyncReceiver { rx });
    }
    let (tx, rx) = mpmc::bounded_async::<T>(capacity);
    (AsyncSender { tx }, AsyncReceiver { rx })
}

/// Create a bounded *mixed-mode* MPMC channel: a blocking sync sender paired
/// with an async receiver over the same underlying queue.
///
/// The right primitive for a sync→async bridge: the producer calls the
/// naturally blocking [`SyncSender::send`] (crossfire parks it until the async
/// consumer drains an item) instead of `try_send` + `yield_now` busy-spinning
/// on `Full`; the consumer stays fully async. Both endpoints share one
/// `mpmc::Array` — no extra hop relative to [`async_channel`].
#[must_use]
pub fn sync_async_channel<T: Send + Unpin + 'static>(
    capacity: usize,
) -> (SyncSender<T>, AsyncReceiver<T>) {
    sync_async_channel_inner(capacity, super::ring_recycle_enabled())
}

/// Graph-edge mixed-mode channel: the same construction under the graph
/// engine's own `YOUPIPE_GRAPH_RING_CACHE` scope.
pub(crate) fn graph_sync_async_channel<T: Send + Unpin + 'static>(
    capacity: usize,
) -> (SyncSender<T>, AsyncReceiver<T>) {
    sync_async_channel_inner(capacity, super::graph_ring_recycle_enabled())
}

fn sync_async_channel_inner<T: Send + Unpin + 'static>(
    capacity: usize,
    recycle: bool,
) -> (SyncSender<T>, AsyncReceiver<T>) {
    if recycle {
        if let Some((tx, rx)) = super::ring_cache::recycled::<mpmc::Array<T>, _, _>(capacity) {
            return (SyncSender { tx }, AsyncReceiver { rx });
        }
        let (tx, rx) = mpmc::bounded_blocking_async::<T>(capacity);
        super::ring_cache::park_shared(capacity, size_of::<T>(), tx.shared_handle());
        return (SyncSender { tx }, AsyncReceiver { rx });
    }
    let (tx, rx) = mpmc::bounded_blocking_async::<T>(capacity);
    (SyncSender { tx }, AsyncReceiver { rx })
}

impl<T: Send + Unpin + 'static> AsyncSender<T> {
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncSender"))]
    pub async fn send(&self, item: T) -> Result<(), ChannelError> {
        self.tx.send(item).await.map_err(|_| ChannelError::Closed)
    }

    /// [`Self::send`] with cross-episode waker-node reuse via a caller-owned
    /// [`WakerSlot`]: identical semantics, no per-episode allocation in a
    /// parking loop.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncSender"))]
    pub async fn send_cached(&self, item: T, slot: &mut WakerSlot) -> Result<(), ChannelError> {
        self.tx
            .send_cached(item, slot)
            .await
            .map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncSender"))]
    pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        self.tx.try_send(item).map_err(map_send_err)
    }

    /// Async twin of [`SyncSender::try_send_batch`] (one `sender` CAS per
    /// free run + one merged consumer-wake pass per run, via the fork's
    /// `fire_n`). Same contract and `# Safety` section; callers fall back
    /// to per-item awaited [`Self::send_cached`] for the remainder.
    ///
    /// # Safety
    ///
    /// Same contract as [`SyncSender::try_send_batch`]: every slot of `buf`
    /// must be initialized on entry. The sent prefix (the returned count's
    /// worth of slots) is moved out — reading or dropping those slots again
    /// is undefined behavior; the remainder stays initialized and owned by
    /// the caller.
    ///
    /// Probe caliber: one hotpath guard per *batch*.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncSender"))]
    pub unsafe fn try_send_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: contract forwarded from the caller (see `# Safety`).
        unsafe { self.tx.try_send_batch(buf) }
    }
}

impl<T: Send + Unpin + 'static> Clone for AsyncSender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<T: Send + Unpin + 'static> AsyncReceiver<T> {
    /// Async twin of [`SyncReceiver::try_recv_batch`] (the fork's
    /// `AsyncRx::try_recv_batch`: read-only stamp walk + ONE `head` CAS per
    /// claimed run, one merged producer-wake `fire_n` pass). Same contract:
    /// 0 = nothing ready right now, NOT an Empty/Closed verdict.
    ///
    /// Probe caliber: one hotpath guard per *batch* (see
    /// [`SyncReceiver::try_recv_batch`]).
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncReceiver"))]
    pub fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        self.rx.try_recv_batch(buf)
    }

    /// Async twin of [`SyncReceiver::is_disconnected`] (review P-6's
    /// 0-claim probe on the async claim/drain faces).
    #[must_use]
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncReceiver"))]
    pub fn is_disconnected(&self) -> bool {
        self.rx.is_disconnected()
    }

    /// Poll-based cached recv (the fork's `AsyncRx::poll_recv_cached`) for
    /// poll-based claim loops (the async intakes' `poll_claim`): `Pending`
    /// leaves the waker node registered with the ring, owned by the slot —
    /// no future held between polls; `Err` is crossfire's `RecvError`
    /// (senders dropped + ring drained).
    pub(crate) fn poll_recv_cached(
        &self,
        cx: &mut std::task::Context<'_>,
        slot: &mut WakerSlot,
    ) -> Poll<Result<T, crossfire::RecvError>> {
        crossfire::AsyncRx::poll_recv_cached(&self.rx, cx, slot)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncReceiver"))]
    pub async fn recv(&self) -> Result<T, ChannelError> {
        self.rx.recv().await.map_err(|_| ChannelError::Closed)
    }

    /// [`Self::recv`] with cross-episode waker-node reuse via a caller-owned
    /// [`WakerSlot`]: identical semantics, no per-episode allocation in a
    /// parking loop.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncReceiver"))]
    pub async fn recv_cached(&self, slot: &mut WakerSlot) -> Result<T, ChannelError> {
        self.rx
            .recv_cached(slot)
            .await
            .map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "AsyncReceiver"))]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.rx.try_recv().map_err(map_recv_err)
    }
}

impl<T: Send + Unpin + 'static> Clone for AsyncReceiver<T> {
    fn clone(&self) -> Self {
        Self {
            rx: self.rx.clone(),
        }
    }
}

// ── MPSC (single-consumer) channel types ──
//
// Wraps `crossfire::mpsc` whose receiver is `!Clone + !Sync` (single-consumer
// enforced at the type level). The sender side (`MTx`) is identical to the
// MPMC sender — `Clone + Sync` — so multi-producer topologies are unaffected.
//
// The recv-side ring buffer uses `store` instead of `lock cmpxchg` (single
// consumer → no contention to CAS against), and the waker registry is a
// lock-free `WeakCell` instead of `Mutex<VecDeque>`. Profiling showed the MPMC
// ring-buffer CAS dominates per-item cost; switching the collector channel
// (always single-consumer) to MPSC eliminates that CAS on every collected item.

/// Multi-producer, single-consumer blocking sender. Send semantics as
/// [`SyncSender`]; see [`mpsc_channel`] for why the MPSC backing is lighter.
pub struct MpscSender<T: Send + 'static> {
    tx: crossfire::MTx<mpsc::Array<T>>,
}

/// Multi-producer, single-consumer blocking receiver. **Not `Clone`** — the
/// type system enforces a single consumer, enabling a CAS-free recv path.
pub struct MpscReceiver<T: Send + 'static> {
    rx: crossfire::Rx<mpsc::Array<T>>,
}

/// Create a bounded MPSC (multi-producer, single-consumer) channel.
///
/// Prefer this over [`channel`] when there is exactly one consumer — see the
/// MPSC section comment above for the profiled rationale.
#[must_use]
pub fn mpsc_channel<T: Send + 'static>(capacity: usize) -> (MpscSender<T>, MpscReceiver<T>) {
    if super::ring_recycle_enabled() {
        if let Some((tx, rx)) = super::ring_cache::recycled::<mpsc::Array<T>, _, _>(capacity) {
            return (MpscSender { tx }, MpscReceiver { rx });
        }
        let (tx, rx) = mpsc::bounded_blocking::<T>(capacity);
        super::ring_cache::park_shared(capacity, size_of::<T>(), tx.shared_handle());
        return (MpscSender { tx }, MpscReceiver { rx });
    }
    let (tx, rx) = mpsc::bounded_blocking::<T>(capacity);
    (MpscSender { tx }, MpscReceiver { rx })
}

impl<T: Send + 'static> MpscSender<T> {
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscSender"))]
    pub fn send(&self, item: T) -> Result<(), ChannelError> {
        #[cfg(feature = "crossfire-trace")]
        trace_ch!(&**self.tx, "tx send");
        self.tx.send(item).map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscSender"))]
    pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        self.tx.try_send(item).map_err(map_send_err)
    }

    /// Native-batch twin of [`SyncSender::try_send_batch`] (one `sender`
    /// CAS per free run on the MPSC ring; the per-worker sharded terminal
    /// rings are the default-on caller).
    ///
    /// # Safety
    ///
    /// Same contract as [`SyncSender::try_send_batch`]: every slot of `buf`
    /// initialized on entry; the sent prefix is moved out and must not be
    /// read or dropped again.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscSender"))]
    pub unsafe fn try_send_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: contract forwarded from the caller (see `# Safety`).
        unsafe { self.tx.try_send_batch(buf) }
    }
}

impl<T: Send + 'static> SendItem<T> for MpscSender<T> {
    #[inline]
    fn send(&self, item: T) -> Result<(), ChannelError> {
        MpscSender::send(self, item)
    }

    #[inline]
    fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        MpscSender::try_send(self, item)
    }

    #[inline]
    unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: forwarded to the inherent method's contract.
        unsafe { MpscSender::try_send_batch(self, values) }
    }
}

impl<T: Send + 'static> Clone for MpscSender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<T: Send + 'static> MpscReceiver<T> {
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscReceiver"))]
    pub fn recv(&self) -> Result<T, ChannelError> {
        #[cfg(feature = "crossfire-trace")]
        trace_ch!(&*self.rx, "rx recv");
        self.rx.recv().map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscReceiver"))]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.rx.try_recv().map_err(map_recv_err)
    }

    /// Non-blocking batch claim of the ready run into `buf` (a typed Vec's
    /// `spare_capacity_mut()`); returns the count claimed. 0 means nothing
    /// is ready right now — NOT an Empty/Closed verdict (`try_recv`
    /// distinguishes). One `recv` cursor store per batch replaces the
    /// per-item store — the collector-side amortization this type exists
    /// for (todo #1 residual (d)).
    ///
    /// Probe caliber: one hotpath guard per *batch* (see
    /// [`SyncReceiver::try_recv_batch`]).
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscReceiver"))]
    pub fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        self.rx.try_recv_batch(buf)
    }

    /// MPSC counterpart of [`SyncReceiver::is_disconnected`] (review P-6).
    #[must_use]
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscReceiver"))]
    pub fn is_disconnected(&self) -> bool {
        self.rx.is_disconnected()
    }
}

impl<T: Send + 'static> RecvItem<T> for MpscReceiver<T> {
    #[inline]
    fn recv(&self) -> Result<T, ChannelError> {
        MpscReceiver::recv(self)
    }
}

// ── MPSC mixed-mode (sync sender + async single-consumer receiver) ──

/// Async receiver for the MPSC mixed-mode channel. **Not `Clone`** — single
/// consumer, enabling the lighter MPSC ring buffer.
pub struct MpscAsyncReceiver<T: Send + Unpin + 'static> {
    rx: crossfire::AsyncRx<mpsc::Array<T>>,
}

/// Multi-producer, single-consumer async sender. Send semantics as
/// [`AsyncSender`]; pairs with [`MpscAsyncReceiver`] (see [`mpsc_async_channel`]).
pub struct MpscAsyncSender<T: Send + Unpin + 'static> {
    tx: crossfire::MAsyncTx<mpsc::Array<T>>,
}

impl<T: Send + Unpin + 'static> MpscAsyncSender<T> {
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncSender"))]
    pub async fn send(&self, item: T) -> Result<(), ChannelError> {
        self.tx.send(item).await.map_err(|_| ChannelError::Closed)
    }

    /// [`Self::send`] with cross-episode waker-node reuse via a caller-owned
    /// [`WakerSlot`]: identical semantics, no per-episode allocation in a
    /// parking loop.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncSender"))]
    pub async fn send_cached(&self, item: T, slot: &mut WakerSlot) -> Result<(), ChannelError> {
        self.tx
            .send_cached(item, slot)
            .await
            .map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncSender"))]
    pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        self.tx.try_send(item).map_err(map_send_err)
    }

    /// MPSC counterpart of [`AsyncSender::try_send_batch`] (same contract
    /// and `# Safety` section).
    ///
    /// # Safety
    ///
    /// Same contract as [`SyncSender::try_send_batch`]: every slot of `buf`
    /// must be initialized on entry. The sent prefix (the returned count's
    /// worth of slots) is moved out — reading or dropping those slots again
    /// is undefined behavior; the remainder stays initialized and owned by
    /// the caller.
    ///
    /// Probe caliber: one hotpath guard per *batch*.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncSender"))]
    pub unsafe fn try_send_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: contract forwarded from the caller (see `# Safety`).
        unsafe { self.tx.try_send_batch(buf) }
    }
}

impl<T: Send + Unpin + 'static> Clone for MpscAsyncSender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

/// Create a bounded MPSC async channel: async sender + async single-consumer
/// receiver over the same queue.
///
/// Use this when async-stage consumer tasks feed the sole async collector —
/// the recv side avoids the per-item MPMC CAS (see the MPSC section comment).
#[must_use]
pub fn mpsc_async_channel<T: Send + Unpin + 'static>(
    capacity: usize,
) -> (MpscAsyncSender<T>, MpscAsyncReceiver<T>) {
    if super::ring_recycle_enabled() {
        if let Some((tx, rx)) = super::ring_cache::recycled::<mpsc::Array<T>, _, _>(capacity) {
            return (MpscAsyncSender { tx }, MpscAsyncReceiver { rx });
        }
        let (tx, rx) = mpsc::bounded_async::<T>(capacity);
        super::ring_cache::park_shared(capacity, size_of::<T>(), tx.shared_handle());
        return (MpscAsyncSender { tx }, MpscAsyncReceiver { rx });
    }
    let (tx, rx) = mpsc::bounded_async::<T>(capacity);
    (MpscAsyncSender { tx }, MpscAsyncReceiver { rx })
}

impl<T: Send + Unpin + 'static> MpscAsyncReceiver<T> {
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncReceiver"))]
    pub async fn recv(&self) -> Result<T, ChannelError> {
        self.rx.recv().await.map_err(|_| ChannelError::Closed)
    }

    /// [`Self::recv`] with cross-episode waker-node reuse via a caller-owned
    /// [`WakerSlot`]: identical semantics, no per-episode allocation in a
    /// parking loop.
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncReceiver"))]
    pub async fn recv_cached(&self, slot: &mut WakerSlot) -> Result<T, ChannelError> {
        self.rx
            .recv_cached(slot)
            .await
            .map_err(|_| ChannelError::Closed)
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncReceiver"))]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.rx.try_recv().map_err(map_recv_err)
    }

    /// MPSC async twin of [`MpscReceiver::try_recv_batch`] (one `recv`
    /// cursor store per claimed run + one merged producer-wake `fire_n`
    /// pass). Same contract: 0 = nothing ready right now, NOT an
    /// Empty/Closed verdict.
    ///
    /// Probe caliber: one hotpath guard per *batch* (see
    /// [`SyncReceiver::try_recv_batch`]).
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncReceiver"))]
    pub fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        self.rx.try_recv_batch(buf)
    }

    /// Async twin of [`MpscReceiver::is_disconnected`] (review P-6's
    /// 0-claim probe on the async terminal drain).
    #[must_use]
    #[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = "MpscAsyncReceiver"))]
    pub fn is_disconnected(&self) -> bool {
        self.rx.is_disconnected()
    }
}

/// Outcome of one non-blocking claim attempt ([`claim_poll`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Claim {
    /// `n` items now sitting in `scratch[..n]`.
    Ready(usize),
    /// Nothing ready right now (the caller decides: spin or park).
    Empty,
    /// Channel disconnected — no further claim can succeed.
    Closed,
}

/// One non-blocking claim attempt: the whole ready run at once when
/// `batch_cap > 0`, otherwise exactly one `try_recv` (the historical
/// per-item burst rhythm). Scratch contract: empty on entry (call sites
/// drain it fully — `drain(..)` also on their abort paths), capacity for
/// at least one item; the batch claim writes at offset 0 via the spare
/// capacity.
///
/// Probe shape (review P-6): a 0-count batch on an open channel resolves to
/// Empty via [`TryRecvItem::is_disconnected`] — one load of the cold tx-count
/// line — instead of a second ring walk through `try_recv`. Multi-worker
/// empty-ring polling previously paid that walk twice, doubling exactly the
/// stamp/head cache-line bouncing the spin backoff exists to throttle
/// (measured on the 32-core bench host, 6 interleaved A/B rounds, 4/8/16
/// pollers over one ring, with and without a 2 us/item supplier:
/// 1.24-1.52x more empty polls/s, per-cell sample ranges non-overlapping).
/// Only
/// the terminal closed case still falls through to `try_recv`, whose
/// `try_recv_final` drain keeps the half-close contract: Closed is reported
/// only after the drain came back empty, and stragglers pushed before the
/// last sender dropped are still delivered.
pub(crate) fn claim_poll<R, T>(rx: &R, scratch: &mut Vec<T>, batch_cap: usize) -> Claim
where
    R: TryRecvItem<T>,
{
    // Contract: scratch must be empty on entry (call sites drain it fully —
    // `drain(..)` also on their abort paths) and have capacity for at least
    // one item; the batch claim writes at offset 0 via the spare capacity.
    debug_assert!(scratch.is_empty());
    if batch_cap > 0 {
        // `batch_cap` is the authoritative claim bound (the backlog-scaled
        // window of `ClaimWindow`, todo #34), capped by the scratch buffer's
        // actual spare capacity — every pre-existing call site passes a cap
        // equal to that capacity, so this is byte-for-byte their behavior.
        let spare = scratch.spare_capacity_mut();
        let bound = batch_cap.min(spare.len());
        let n = rx.try_recv_batch(&mut spare[..bound]);
        if n > 0 {
            // SAFETY: try_recv_batch initialized exactly scratch[..n].
            unsafe { scratch.set_len(n) };
            return Claim::Ready(n);
        }
        // 0-claim verdict without a second ring walk. On an open channel a
        // 0-batch can only mean "nothing ready right now": the sole false 0
        // is a lost head CAS under consumer contention, which degrades to
        // Empty here — the caller's spin/blocking retry re-probes, and
        // crossfire's blocking recv pops a ready item without parking, so
        // the item is not delayed beyond that one retry.
        if !rx.is_disconnected() {
            return Claim::Empty;
        }
    }
    // Batch disabled, or the senders are gone: `try_recv` resolves the
    // remaining tri-state. On the closed arm it drains stragglers before
    // ever reporting Disconnected (the half-close contract confirmed in
    // review round 3 §5 — do not bypass it for the probe saving).
    match rx.try_recv() {
        Ok(item) => {
            scratch.clear();
            scratch.push(item);
            Claim::Ready(1)
        },
        Err(TryRecvError::Empty) => Claim::Empty,
        Err(TryRecvError::Closed) => Claim::Closed,
    }
}

/// Channel is closed (all senders/receivers dropped).
#[derive(Debug, PartialEq, Eq)]
pub enum ChannelError {
    Closed,
}

// ── SendItem trait: abstracts over SyncSender and MpscSender ──

/// Move every item of `batch` into the caller-owned `staged` scratch;
/// `batch` ends empty with its allocation intact, `staged` holds exactly
/// the moved items in order (exact `reserve`, pointer moves only).
///
/// The loop body is panic-free (the `reserve` precedes every move), so no
/// landing pads and no per-type drop glue are emitted for it. The
/// `staged.extend(batch.drain(..).map(..))` this replaces emitted a
/// `drop_in_place::<Map<Drain<T>, _>>` glue per channel item type: three
/// ~112 B functions that shifted the fused collect leaf off its 32-byte
/// uop-window boundary and regressed horizontal `cpu_balanced` by
/// +33..+40 % — code the staging never executes; pure single-CGU layout.
/// `#[inline(never)]` keeps this a per-type copy whose codegen (and thus
/// its address-range footprint) does not depend on any caller.
#[inline(never)]
pub(crate) fn stage_batch<T>(batch: &mut Vec<T>, staged: &mut Vec<MaybeUninit<T>>) {
    staged.clear();
    let n = batch.len();
    staged.reserve(n);
    let dst = staged.as_mut_ptr();
    let src = batch.as_ptr();
    for i in 0..n {
        // SAFETY: `i` indexes an initialized slot of `batch` not yet moved
        // out, and a reserved (uninitialized) slot of `staged`.
        unsafe {
            dst.add(i).write(MaybeUninit::new(ptr::read(src.add(i))));
        }
    }
    // SAFETY: every slot of `batch` was moved out above; [..n) of `staged`
    // is initialized.
    unsafe {
        staged.set_len(n);
        batch.set_len(0);
    }
}

/// A sender that can deliver one item synchronously (blocking until space is
/// available in a bounded channel). Implemented by both [`SyncSender`] (MPMC
/// backing) and [`MpscSender`] (MPSC backing) so that the stream stage cores
/// (`spawn_stage_fanout` etc.) can be generic over either — letting the
/// collector channel use the lighter MPSC ring buffer (store-based recv, no
/// mutex waker registry) when there is only one consumer.
pub trait SendItem<T>: Clone + Send + 'static {
    /// Deliver `item`, blocking until the channel has space. Returns
    /// `ChannelError::Closed` if all receivers have been dropped.
    fn send(&self, item: T) -> Result<(), ChannelError>;

    /// Deliver `item` without blocking. Returns `Err(TrySendError::Full(item))`
    /// when the bounded ring is full (the item is handed back) or
    /// `Err(TrySendError::Closed(item))` when every receiver is gone. Used by
    /// batch senders that park at most once per batch instead of per item.
    fn try_send(&self, item: T) -> Result<(), TrySendError<T>>;

    /// Non-blocking batch send of the longest sendable prefix of `values`;
    /// returns the count sent (0 = nothing sendable right now — full or
    /// closed; fall back to per-item `send` to distinguish). Default:
    /// per-item `try_send`, parking never.
    ///
    /// # Safety
    ///
    /// Every slot of `values` must be initialized on entry. The sent prefix
    /// is moved out — reading or dropping those slots again is undefined
    /// behavior; the remainder stays initialized and owned by the caller.
    unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<T>]) -> usize {
        let mut n = 0;
        while n < values.len() {
            // SAFETY: only the sent prefix [..n) is ever moved out, so slot
            // `n` is still initialized.
            let item = unsafe { values[n].assume_init_read() };
            match self.try_send(item) {
                Ok(()) => n += 1,
                Err(TrySendError::Full(item) | TrySendError::Closed(item)) => {
                    // SAFETY: the handed-back item re-initializes the slot it
                    // was read from.
                    values[n].write(item);
                    break;
                },
            }
        }
        n
    }

    /// Deliver every item of `batch`: stage it (`stage_batch`), then
    /// flush with [`Self::flush_staged`] — one `try_send_batch` for the
    /// free prefix, then per-item blocking [`Self::send`] for the
    /// remainder. Backpressure granularity (park per item, only when
    /// full) and item order are identical to the per-item loop this
    /// replaces; what changes is one tail CAS per free run instead of one
    /// per item on backings with a native batch op. `batch` is drained on
    /// return; `staged` is caller-owned scratch, `clear`-reused per call
    /// (one allocation per caller, not per batch). Returns `false` as soon
    /// as a send reports the channel closed; the unsent remainder is
    /// dropped with its destructors run (a `Vec<MaybeUninit<_>>` drop
    /// would skip them).
    ///
    /// No cancellation hook by design: the per-item worker loops this
    /// serves observe cancel between item productions, never between
    /// production and send, so delivering every already-produced item
    /// matches their contract. A caller that must not park after cancel
    /// checks the token around its own blocking sends.
    fn send_batch(&self, batch: &mut Vec<T>, staged: &mut Vec<MaybeUninit<T>>) -> bool {
        if batch.is_empty() {
            return true;
        }
        stage_batch(batch, staged);
        self.flush_staged(staged)
    }

    /// Flush one fully-initialized `staged` batch through this sender: the
    /// free prefix goes out with one [`Self::try_send_batch`], the remainder
    /// per item with the blocking [`Self::send`] (parking at most once per
    /// full ring — the backpressure granularity of the per-item loop).
    /// Returns whether the channel survived; a closed send drops the unsent
    /// remainder with its destructors run (a `Vec<MaybeUninit<_>>` drop
    /// would skip them). Cancellation-blind, like [`Self::send_batch`].
    ///
    /// This is the one home of the `MaybeUninit` move-out bookkeeping
    /// (todo #30): every batched-delivery site — `send_batch`, the
    /// `Delivery` strategies in `worker.rs`, any future fan-out — stages
    /// into `MaybeUninit` slots and flushes through here, so the
    /// sent-prefix/remainder split exists exactly once.
    ///
    /// Contract: every slot of `staged` must be initialized on entry
    /// (`stage_batch` or an equivalent clone-staging loop established
    /// that).
    fn flush_staged(&self, staged: &mut [MaybeUninit<T>]) -> bool {
        // SAFETY: the caller upholds the initialization contract; the sent
        // prefix (the returned count's worth of slots) is moved out and
        // skipped below.
        let sent = unsafe { self.try_send_batch(staged) };
        let mut j = sent;
        while j < staged.len() {
            // SAFETY: only [..j) was moved out (batch send or this loop);
            // slot `j` is still initialized.
            let item = unsafe { staged[j].assume_init_read() };
            j += 1;
            if self.send(item).is_err() {
                // SAFETY: [j..] were never moved out.
                for slot in &mut staged[j..] {
                    unsafe { slot.assume_init_drop() };
                }
                return false;
            }
        }
        true
    }
}

impl<T: Send + 'static> SendItem<T> for SyncSender<T> {
    #[inline]
    fn send(&self, item: T) -> Result<(), ChannelError> {
        SyncSender::send(self, item)
    }

    #[inline]
    fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        SyncSender::try_send(self, item)
    }

    #[inline]
    unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: forwarded to the inherent method's contract.
        unsafe { SyncSender::try_send_batch(self, values) }
    }
}

/// A sync receiver that can `recv` (blocking) and `try_recv` (non-blocking).
/// Implemented by both [`SyncReceiver`] (MPMC) and [`MpscReceiver`] (MPSC) so
/// collector functions can be generic over either.
pub trait RecvItem<T>: TryRecvItem<T> {
    fn recv(&self) -> Result<T, ChannelError>;
}

impl<T: Send + 'static> TryRecvItem<T> for SyncReceiver<T> {
    #[inline]
    fn try_recv(&self) -> Result<T, TryRecvError> {
        SyncReceiver::try_recv(self)
    }

    #[inline]
    fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        SyncReceiver::try_recv_batch(self, buf)
    }

    #[inline]
    fn is_disconnected(&self) -> bool {
        SyncReceiver::is_disconnected(self)
    }
}

impl<T: Send + 'static> RecvItem<T> for SyncReceiver<T> {
    #[inline]
    fn recv(&self) -> Result<T, ChannelError> {
        SyncReceiver::recv(self)
    }
}

/// The non-blocking claim surface (`try_recv` + `try_recv_batch` +
/// `is_disconnected`) shared by ALL FOUR receiver flavours — sync and async
/// alike — so every non-blocking burst rhythm (the sharded terminals'
/// round-robin pass `ShardSet::drain_pass`, `claim_poll`, and the batch
/// arms of the async terminal drains) is written once for both flavours
/// (the full `RecvItem` cannot cover the async side: its `recv` returns a
/// future, not a blocking call). [`RecvItem`] and [`AsyncRecvItem`] both
/// inherit this, so a blocking- or awaiting-drain bound keeps the whole
/// claim surface.
pub trait TryRecvItem<T> {
    fn try_recv(&self) -> Result<T, TryRecvError>;

    /// Non-blocking batch claim of the ready prefix into `buf`; returns the
    /// count. 0 = nothing ready right now — NOT an Empty/Closed verdict
    /// (call [`Self::try_recv`] to distinguish). Required, not defaulted:
    /// every real backing has a native batch op, and a silent per-item
    /// fallback here would be a performance trap for a future backing on
    /// the default-on batched paths (a test-only backing may spell its own
    /// per-item fallback out).
    fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize;

    /// Whether every sender has been dropped — one load of the tx-count
    /// line, no ring walk (see [`SyncReceiver::is_disconnected`]). Lets a
    /// 0-count batch claim resolve to Empty/Closed without a second probe
    /// through `try_recv` (review P-6).
    fn is_disconnected(&self) -> bool;
}

impl<T: Send + 'static> TryRecvItem<T> for MpscReceiver<T> {
    #[inline]
    fn try_recv(&self) -> Result<T, TryRecvError> {
        MpscReceiver::try_recv(self)
    }

    #[inline]
    fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        MpscReceiver::try_recv_batch(self, buf)
    }

    #[inline]
    fn is_disconnected(&self) -> bool {
        MpscReceiver::is_disconnected(self)
    }
}

impl<T: Send + Unpin + 'static> TryRecvItem<T> for MpscAsyncReceiver<T> {
    #[inline]
    fn try_recv(&self) -> Result<T, TryRecvError> {
        MpscAsyncReceiver::try_recv(self)
    }

    #[inline]
    fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        MpscAsyncReceiver::try_recv_batch(self, buf)
    }

    #[inline]
    fn is_disconnected(&self) -> bool {
        MpscAsyncReceiver::is_disconnected(self)
    }
}

/// Async counterpart to [`RecvItem`]: `recv().await` / `recv_cached().await`
/// over the inherited [`TryRecvItem`] claim surface (todo #50: the batch
/// arm of the async terminal drains needs `try_recv_batch` /
/// `is_disconnected` with the same no-default anti-trap shape). Both
/// [`AsyncReceiver`] (MPMC) and [`MpscAsyncReceiver`] (MPSC) implement this
/// so the async collector can drain either backing with one implementation,
/// avoiding code duplication between the MPMC and MPSC terminal paths.
pub trait AsyncRecvItem<T>: TryRecvItem<T> {
    /// Wait for one item. Resolves to `Err(ChannelError::Closed)` once every
    /// sender has been dropped.
    fn recv(&self) -> impl Future<Output = Result<T, ChannelError>>;
    /// [`Self::recv`] with cross-episode waker-node reuse (the async
    /// collector anchors keep one slot per run, so a per-burst-gap park does
    /// not allocate).
    fn recv_cached<'s>(
        &'s self,
        slot: &'s mut WakerSlot,
    ) -> impl Future<Output = Result<T, ChannelError>>;
}

/// Async counterpart to [`SendItem`]: the cached-park send used by async
/// consumer task loops. Both [`AsyncSender`] (MPMC backing) and
/// [`MpscAsyncSender`] (MPSC backing) implement this so the consumer task
/// loop is written once for the mid-channel and terminal channel shapes.
/// `Sync` (both backings are sync-shared sender handles) so the provided
/// [`AsyncSendItem::flush_staged`] — which holds `&self` across an await —
/// compiles as `Send`.
pub trait AsyncSendItem<T: Send>: Clone + Send + Sync + 'static {
    /// Deliver `item`, waiting for space. Resolves to
    /// `Err(ChannelError::Closed)` once every receiver has been dropped.
    /// `slot` is the cross-episode waker-node reuse (one per task, see
    /// [`AsyncRecvItem::recv_cached`]).
    fn send_cached<'s>(
        &'s self,
        item: T,
        slot: &'s mut WakerSlot,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send;

    /// Deliver `item` without blocking. Returns `Err(TrySendError::Full(item))`
    /// when the bounded ring is full (the item is handed back) or
    /// `Err(TrySendError::Closed(item))` when every receiver is gone.
    fn try_send(&self, item: T) -> Result<(), TrySendError<T>>;

    /// Non-blocking batch send of the longest sendable prefix of `values`;
    /// returns the count sent (0 = nothing sendable right now — full or
    /// closed; the per-item awaited fallback in [`Self::flush_staged`]
    /// distinguishes). Async twin of [`SendItem::try_send_batch`]; default:
    /// per-item `try_send`, parking never.
    ///
    /// # Safety
    ///
    /// Same contract as [`SendItem::try_send_batch`]: every slot of `values`
    /// initialized on entry; the sent prefix is moved out — reading or
    /// dropping those slots again is undefined behavior; the remainder
    /// stays initialized and owned by the caller.
    unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<T>]) -> usize {
        let mut n = 0;
        while n < values.len() {
            // SAFETY: only the sent prefix [..n) is ever moved out, so slot
            // `n` is still initialized.
            let item = unsafe { values[n].assume_init_read() };
            match self.try_send(item) {
                Ok(()) => n += 1,
                Err(TrySendError::Full(item) | TrySendError::Closed(item)) => {
                    // SAFETY: the handed-back item re-initializes the slot it
                    // was read from.
                    values[n].write(item);
                    break;
                },
            }
        }
        n
    }

    /// Async twin of [`SendItem::flush_staged`]: the free prefix goes out
    /// with one [`Self::try_send_batch`], the remainder per item with the
    /// awaited [`Self::send_cached`] — parking at most once per full ring,
    /// the backpressure granularity of the per-item send loop this
    /// replaces. Item order is identical across the prefix/fallback
    /// boundary. Returns whether the channel survived; a failed send drops
    /// the unsent remainder with its destructors run (a `Vec<MaybeUninit<_>>`
    /// drop would skip them). Cancellation-blind, like
    /// [`SendItem::flush_staged`].
    ///
    /// Contract: every slot of `staged` must be initialized on entry
    /// (`stage_batch` or an equivalent clone-staging loop established
    /// that).
    fn flush_staged<'s>(
        &'s self,
        staged: &'s mut [MaybeUninit<T>],
        slot: &'s mut WakerSlot,
    ) -> impl Future<Output = bool> + Send {
        async move {
            // SAFETY: the caller upholds the initialization contract; the
            // sent prefix (the returned count's worth of slots) is moved out
            // and skipped below.
            let sent = unsafe { self.try_send_batch(staged) };
            let mut j = sent;
            while j < staged.len() {
                // SAFETY: only [..j) was moved out (batch send or this loop);
                // slot `j` is still initialized.
                let item = unsafe { staged[j].assume_init_read() };
                j += 1;
                if self.send_cached(item, slot).await.is_err() {
                    // SAFETY: [j..] were never moved out.
                    for s in &mut staged[j..] {
                        unsafe { s.assume_init_drop() };
                    }
                    return false;
                }
            }
            true
        }
    }
}

impl<T: Send + Unpin + 'static> AsyncSendItem<T> for AsyncSender<T> {
    #[inline]
    async fn send_cached<'s>(
        &'s self,
        item: T,
        slot: &'s mut WakerSlot,
    ) -> Result<(), ChannelError> {
        AsyncSender::send_cached(self, item, slot).await
    }

    #[inline]
    fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        AsyncSender::try_send(self, item)
    }

    #[inline]
    unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: forwarded to the inherent method's contract.
        unsafe { AsyncSender::try_send_batch(self, values) }
    }
}

impl<T: Send + Unpin + 'static> AsyncSendItem<T> for MpscAsyncSender<T> {
    #[inline]
    async fn send_cached<'s>(
        &'s self,
        item: T,
        slot: &'s mut WakerSlot,
    ) -> Result<(), ChannelError> {
        MpscAsyncSender::send_cached(self, item, slot).await
    }

    #[inline]
    fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        MpscAsyncSender::try_send(self, item)
    }

    #[inline]
    unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<T>]) -> usize {
        // SAFETY: forwarded to the inherent method's contract.
        unsafe { MpscAsyncSender::try_send_batch(self, values) }
    }
}

impl<T: Send + Unpin + 'static> TryRecvItem<T> for AsyncReceiver<T> {
    #[inline]
    fn try_recv(&self) -> Result<T, TryRecvError> {
        AsyncReceiver::try_recv(self)
    }

    #[inline]
    fn try_recv_batch(&self, buf: &mut [MaybeUninit<T>]) -> usize {
        AsyncReceiver::try_recv_batch(self, buf)
    }

    #[inline]
    fn is_disconnected(&self) -> bool {
        AsyncReceiver::is_disconnected(self)
    }
}

impl<T: Send + Unpin + 'static> AsyncRecvItem<T> for AsyncReceiver<T> {
    #[inline]
    async fn recv(&self) -> Result<T, ChannelError> {
        AsyncReceiver::recv(self).await
    }

    #[inline]
    async fn recv_cached<'s>(&'s self, slot: &'s mut WakerSlot) -> Result<T, ChannelError> {
        AsyncReceiver::recv_cached(self, slot).await
    }
}

impl<T: Send + Unpin + 'static> AsyncRecvItem<T> for MpscAsyncReceiver<T> {
    #[inline]
    async fn recv(&self) -> Result<T, ChannelError> {
        MpscAsyncReceiver::recv(self).await
    }

    #[inline]
    async fn recv_cached<'s>(&'s self, slot: &'s mut WakerSlot) -> Result<T, ChannelError> {
        MpscAsyncReceiver::recv_cached(self, slot).await
    }
}

/// Non-blocking send error.
#[derive(Debug, PartialEq, Eq)]
pub enum TrySendError<T> {
    Full(T),
    Closed(T),
}

/// Non-blocking receive error.
#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    Empty,
    Closed,
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn test_channel_basic() {
        let (tx, rx) = channel::<i32>(4);
        tx.send(42).unwrap();
        tx.send(7).unwrap();
        assert_eq!(rx.recv().unwrap(), 42);
        assert_eq!(rx.recv().unwrap(), 7);
    }

    #[test]
    fn test_channel_bounded() {
        let (tx, rx) = channel::<i32>(2);
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        assert!(matches!(tx.try_send(3), Err(TrySendError::Full(3))));
        rx.recv().unwrap();
        tx.try_send(3).unwrap();
        assert_eq!(rx.recv().unwrap(), 2);
        assert_eq!(rx.recv().unwrap(), 3);
    }

    #[test]
    fn test_channel_close_on_drop() {
        let (tx, rx) = channel::<i32>(4);
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        drop(tx);
        assert_eq!(rx.recv().unwrap(), 1);
        assert_eq!(rx.recv().unwrap(), 2);
        assert!(matches!(rx.recv(), Err(ChannelError::Closed)));
    }

    #[test]
    fn test_channel_mpmc() {
        let (tx, rx) = channel::<i32>(16);
        let tx2 = tx.clone();
        let rx2 = rx.clone();
        tx.send(1).unwrap();
        tx2.send(2).unwrap();
        tx.send(3).unwrap();
        tx2.send(4).unwrap();
        let mut all = vec![
            rx.recv().unwrap(),
            rx.recv().unwrap(),
            rx2.recv().unwrap(),
            rx2.recv().unwrap(),
        ];
        all.sort_unstable();
        assert_eq!(all, vec![1, 2, 3, 4]);
    }

    /// Probe-counting `RecvItem` mock: pins the P-6 probe shape (a 0-count
    /// batch on an open channel must not fall through to `try_recv`) and the
    /// closed-path confirmation semantics.
    struct ProbeMock {
        disconnected: bool,
        batch_calls: std::cell::Cell<usize>,
        recv_calls: std::cell::Cell<usize>,
    }

    impl ProbeMock {
        fn open() -> Self {
            Self {
                disconnected: false,
                batch_calls: std::cell::Cell::new(0),
                recv_calls: std::cell::Cell::new(0),
            }
        }
    }

    impl TryRecvItem<i32> for ProbeMock {
        fn try_recv(&self) -> Result<i32, TryRecvError> {
            self.recv_calls.set(self.recv_calls.get() + 1);
            if self.disconnected {
                Err(TryRecvError::Closed)
            } else {
                Err(TryRecvError::Empty)
            }
        }

        fn try_recv_batch(&self, _buf: &mut [MaybeUninit<i32>]) -> usize {
            self.batch_calls.set(self.batch_calls.get() + 1);
            0
        }

        fn is_disconnected(&self) -> bool {
            self.disconnected
        }
    }

    impl RecvItem<i32> for ProbeMock {
        fn recv(&self) -> Result<i32, ChannelError> {
            unreachable!("claim_poll never blocks")
        }
    }

    #[test]
    fn claim_poll_zero_batch_open_channel_is_single_probe() {
        let rx = ProbeMock::open();
        let mut scratch: Vec<i32> = Vec::with_capacity(8);
        assert_eq!(claim_poll(&rx, &mut scratch, 64), Claim::Empty);
        assert_eq!(rx.batch_calls.get(), 1);
        assert_eq!(
            rx.recv_calls.get(),
            0,
            "0-batch on an open channel must not re-walk the ring (P-6)"
        );
    }

    #[test]
    fn claim_poll_zero_batch_closed_channel_confirms_via_try_recv() {
        let rx = ProbeMock {
            disconnected: true,
            ..ProbeMock::open()
        };
        let mut scratch: Vec<i32> = Vec::with_capacity(8);
        assert_eq!(claim_poll(&rx, &mut scratch, 64), Claim::Closed);
        assert_eq!(
            rx.recv_calls.get(),
            1,
            "Closed verdicts must flow through try_recv's final drain"
        );
    }

    #[test]
    fn claim_poll_batch_cap_zero_uses_try_recv_only() {
        let rx = ProbeMock::open();
        let mut scratch: Vec<i32> = Vec::with_capacity(8);
        assert_eq!(claim_poll(&rx, &mut scratch, 0), Claim::Empty);
        assert_eq!(rx.batch_calls.get(), 0);
        assert_eq!(rx.recv_calls.get(), 1);
    }

    /// Real channel, closed with stragglers in the ring: the batch claims
    /// them (or the try_recv drain does), then the next poll reports Closed
    /// — no item lost to the disconnect, no premature Closed.
    #[test]
    fn claim_poll_closed_drain_delivers_stragglers() {
        let (tx, rx) = channel::<i32>(8);
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        drop(tx);
        let mut scratch = Vec::with_capacity(8);
        match claim_poll(&rx, &mut scratch, 8) {
            Claim::Ready(n) => {
                assert!((1..=2).contains(&n));
                let mut got: Vec<i32> = std::mem::take(&mut scratch);
                got.sort_unstable();
                assert_eq!(got, vec![1, 2][..n]);
            },
            other => panic!("expected Ready, got {other:?}"),
        }
        assert_eq!(claim_poll(&rx, &mut scratch, 8), Claim::Closed);
    }

    /// MPSC try_send mirrors the MPMC semantics: Full hands the item back,
    /// Closed after the receiver is dropped and the ring drained.
    #[test]
    fn test_mpsc_try_send() {
        let (tx, rx) = mpsc_channel::<i32>(2);
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        assert!(matches!(tx.try_send(3), Err(TrySendError::Full(3))));
        assert_eq!(rx.try_recv().unwrap(), 1);
        tx.try_send(3).unwrap();
        assert_eq!(rx.recv().unwrap(), 2);
        assert_eq!(rx.recv().unwrap(), 3);
        drop(rx);
        assert!(matches!(tx.try_send(4), Err(TrySendError::Closed(4))));
    }

    /// The batched blocking flush keeps item order across the free-prefix /
    /// fallback boundary: a batch larger than the ring capacity must park
    /// per item for the remainder without reordering. A concurrent drainer
    /// keeps the fallback's per-item parks bounded.
    #[test]
    fn send_batch_preserves_order_across_full_ring() {
        for cap in [1, 2, 7] {
            let (tx, rx) = channel::<u32>(cap);
            let drainer = std::thread::spawn(move || {
                let mut got = Vec::with_capacity(32);
                while let Ok(v) = rx.recv() {
                    got.push(v);
                }
                got
            });
            let mut batch: Vec<u32> = (0..32).collect();
            let mut staged: Vec<MaybeUninit<u32>> = Vec::with_capacity(32);
            assert!(SendItem::send_batch(&tx, &mut batch, &mut staged));
            assert!(batch.is_empty(), "batch must be drained on success");
            drop(tx);
            assert_eq!(drainer.join().unwrap(), (0..32).collect::<Vec<u32>>());
        }
    }

    /// Per-slot drop recorder: every `DropCounted` logs its own id, so the
    /// accounting below pins per-slot exactly-once instead of a total that a
    /// double drop on one slot and a skipped destructor on another could
    /// balance out.
    #[derive(Default)]
    struct Drops(Mutex<Vec<usize>>);

    impl Drops {
        /// Recorded ids, sorted: a repeated id is a second drop of that slot,
        /// a missing id leaked its destructor.
        fn recorded(&self) -> Vec<usize> {
            let mut ids = self.0.lock().unwrap().clone();
            ids.sort_unstable();
            ids
        }
    }

    struct DropCounted {
        id: usize,
        drops: Arc<Drops>,
    }

    impl Drop for DropCounted {
        fn drop(&mut self) {
            self.drops.0.lock().unwrap().push(self.id);
        }
    }

    /// `n` items with ids `0..n`, all reporting into `drops`.
    fn numbered_items(drops: &Arc<Drops>, n: usize) -> Vec<DropCounted> {
        (0..n)
            .map(|id| DropCounted {
                id,
                drops: drops.clone(),
            })
            .collect()
    }

    /// Closed mid-batch: the unsent remainder must run its destructors (the
    /// `Vec<MaybeUninit<_>>` staging would otherwise drop them silently) —
    /// the failed `send` consumes item 0, the explicit drop covers 1..8.
    #[test]
    fn send_batch_closed_mid_batch_runs_destructors() {
        let drops = Arc::new(Drops::default());
        let (tx, rx) = mpsc_channel::<DropCounted>(4);
        drop(rx);
        let mut batch = numbered_items(&drops, 8);
        let mut staged: Vec<MaybeUninit<DropCounted>> = Vec::with_capacity(8);
        assert!(!SendItem::send_batch(&tx, &mut batch, &mut staged));
        assert_eq!(
            drops.recorded(),
            (0..8).collect::<Vec<usize>>(),
            "every item must run its destructor exactly once"
        );
    }

    /// `AsyncSendItem::flush_staged` keeps item order across the
    /// try_send-batch prefix / per-item awaited fallback boundary: a batch
    /// deeper than the ring parks per item for the remainder while a
    /// concurrent drainer keeps the parks bounded — the async twin of
    /// `send_batch_preserves_order_across_full_ring`.
    #[test]
    fn async_flush_staged_preserves_order_across_full_ring() {
        for cap in [1, 2, 7] {
            let (tx, rx) = async_channel::<u32>(cap);
            let drainer = std::thread::spawn(move || {
                let mut got = Vec::with_capacity(32);
                while let Ok(v) = futures::executor::block_on(rx.recv()) {
                    got.push(v);
                }
                got
            });
            let mut batch: Vec<u32> = (0..32).collect();
            let mut staged: Vec<MaybeUninit<u32>> = Vec::with_capacity(32);
            stage_batch(&mut batch, &mut staged);
            let mut slot = WakerSlot::new();
            let alive = futures::executor::block_on(tx.flush_staged(&mut staged, &mut slot));
            assert!(alive, "cap {cap}");
            drop(tx);
            assert_eq!(drainer.join().unwrap(), (0..32).collect::<Vec<u32>>());
        }
    }

    /// Closed mid-batch on the async sender: the failed `send_cached`
    /// consumes item 0, the explicit remainder drop covers the rest — a
    /// `Vec<MaybeUninit<_>>` drop would skip them silently.
    #[test]
    fn async_flush_staged_closed_mid_batch_runs_destructors() {
        let drops = Arc::new(Drops::default());
        let (tx, rx) = mpsc_async_channel::<DropCounted>(4);
        drop(rx);
        let mut batch = numbered_items(&drops, 8);
        let mut staged: Vec<MaybeUninit<DropCounted>> = Vec::with_capacity(8);
        stage_batch(&mut batch, &mut staged);
        let mut slot = WakerSlot::new();
        let alive = futures::executor::block_on(tx.flush_staged(&mut staged, &mut slot));
        assert!(!alive);
        assert_eq!(
            drops.recorded(),
            (0..8).collect::<Vec<usize>>(),
            "every item must run its destructor exactly once"
        );
    }

    /// Deterministic `SendItem` + `AsyncSendItem` double for the flush
    /// accounting: `try_send_batch` claims exactly `take` slots and keeps
    /// them, then the per-item sends walk the rest and the `fail_at`-th
    /// (0-based) reports the channel closed, dropping its own item the way a
    /// closed `send` does. A real channel cannot produce this split: with the
    /// receiver gone `try_send_batch` claims 0, so only a double can pin a
    /// non-empty sent prefix followed by a close.
    #[derive(Clone)]
    struct FlushMock {
        take: usize,
        fail_at: Option<usize>,
        claimed: Arc<Mutex<Vec<DropCounted>>>,
        sent: Arc<Mutex<Vec<DropCounted>>>,
        dropped_by_send: Arc<Mutex<Vec<usize>>>,
    }

    impl FlushMock {
        fn new(take: usize, fail_at: Option<usize>) -> Self {
            Self {
                take,
                fail_at,
                claimed: Arc::new(Mutex::new(Vec::new())),
                sent: Arc::new(Mutex::new(Vec::new())),
                dropped_by_send: Arc::new(Mutex::new(Vec::new())),
            }
        }

        /// # Safety
        ///
        /// Every slot of `values` must be initialized on entry; the claimed
        /// prefix is moved out.
        unsafe fn claim(&self, values: &mut [MaybeUninit<DropCounted>]) -> usize {
            let n = self.take.min(values.len());
            let mut claimed = self.claimed.lock().unwrap();
            for slot in &mut values[..n] {
                // SAFETY: every slot is initialized on entry (trait contract)
                // and only the claimed prefix [..n) is moved out.
                claimed.push(unsafe { slot.assume_init_read() });
            }
            n
        }

        fn deliver(&self, item: DropCounted) -> Result<(), ChannelError> {
            let mut sent = self.sent.lock().unwrap();
            if self.fail_at == Some(sent.len()) {
                drop(sent);
                self.dropped_by_send.lock().unwrap().push(item.id);
                drop(item);
                Err(ChannelError::Closed)
            } else {
                sent.push(item);
                Ok(())
            }
        }

        fn ids(items: &Arc<Mutex<Vec<DropCounted>>>) -> Vec<usize> {
            items.lock().unwrap().iter().map(|item| item.id).collect()
        }
    }

    impl SendItem<DropCounted> for FlushMock {
        fn send(&self, item: DropCounted) -> Result<(), ChannelError> {
            self.deliver(item)
        }

        fn try_send(&self, _item: DropCounted) -> Result<(), TrySendError<DropCounted>> {
            unreachable!("flush_staged drives try_send_batch and send")
        }

        unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<DropCounted>]) -> usize {
            // SAFETY: forwarded to the inherent method's contract.
            unsafe { self.claim(values) }
        }
    }

    impl AsyncSendItem<DropCounted> for FlushMock {
        fn send_cached<'s>(
            &'s self,
            item: DropCounted,
            _slot: &'s mut WakerSlot,
        ) -> impl Future<Output = Result<(), ChannelError>> + Send {
            // Never pends: the double answers immediately.
            std::future::ready(self.deliver(item))
        }

        fn try_send(&self, _item: DropCounted) -> Result<(), TrySendError<DropCounted>> {
            unreachable!("flush_staged drives try_send_batch and send_cached")
        }

        unsafe fn try_send_batch(&self, values: &mut [MaybeUninit<DropCounted>]) -> usize {
            // SAFETY: forwarded to the inherent method's contract.
            unsafe { self.claim(values) }
        }
    }

    /// Asserts one flush against the mock's recorded traffic: `try_send_batch`
    /// claimed `0..take`, the per-item sends resumed exactly at that count, the
    /// failing one dropped its own item, and the flush dropped exactly the
    /// discarded suffix. Dropping the mock closes the set, so every id must
    /// appear exactly once.
    fn assert_flush_accounting(tx: FlushMock, drops: &Arc<Drops>, n: usize) {
        let take = tx.take;
        let sent = FlushMock::ids(&tx.sent);
        let dropped_by_send = tx.dropped_by_send.lock().unwrap().clone();
        assert_eq!(
            FlushMock::ids(&tx.claimed),
            (0..take).collect::<Vec<usize>>(),
            "try_send_batch must claim the leading prefix"
        );
        assert_eq!(
            sent,
            (take..take + sent.len()).collect::<Vec<usize>>(),
            "per-item sends must resume at the try_send_batch count"
        );
        match tx.fail_at {
            None => assert!(dropped_by_send.is_empty(), "no send may fail"),
            Some(fail_at) => assert_eq!(
                dropped_by_send,
                vec![take + fail_at],
                "the failing send drops its own item"
            ),
        }
        // The flush owns everything past the failing send's slot; no claimed
        // or sent id may appear here.
        let unsent = match tx.fail_at {
            None => Vec::new(),
            Some(fail_at) => (take + fail_at..n).collect::<Vec<usize>>(),
        };
        assert_eq!(
            drops.recorded(),
            unsent,
            "the flush must drop exactly the unsent suffix"
        );
        drop(tx);
        assert_eq!(
            drops.recorded(),
            (0..n).collect::<Vec<usize>>(),
            "every slot must drop exactly once"
        );
    }

    /// `SendItem::flush_staged` drop accounting: on a closed per-item send the
    /// discarded suffix slots drop exactly once, the sent prefix is never
    /// dropped again, and the per-item sends resume at `try_send_batch`'s
    /// count.
    #[test]
    fn flush_staged_drop_accounting() {
        for (take, fail_at) in [(8, None), (2, None), (3, Some(1)), (0, Some(0))] {
            let drops = Arc::new(Drops::default());
            let mut batch = numbered_items(&drops, 8);
            let mut staged: Vec<MaybeUninit<DropCounted>> = Vec::with_capacity(8);
            stage_batch(&mut batch, &mut staged);
            let tx = FlushMock::new(take, fail_at);
            let alive = SendItem::flush_staged(&tx, &mut staged);
            assert_eq!(alive, fail_at.is_none(), "take {take} fail_at {fail_at:?}");
            assert_flush_accounting(tx, &drops, 8);
        }
    }

    /// Async twin: `AsyncSendItem::flush_staged` repeats the move-out
    /// bookkeeping inline (its awaits cannot share the sync body), so it needs
    /// its own run through the same traffic table.
    #[test]
    fn async_flush_staged_drop_accounting() {
        for (take, fail_at) in [(8, None), (2, None), (3, Some(1)), (0, Some(0))] {
            let drops = Arc::new(Drops::default());
            let mut batch = numbered_items(&drops, 8);
            let mut staged: Vec<MaybeUninit<DropCounted>> = Vec::with_capacity(8);
            stage_batch(&mut batch, &mut staged);
            let tx = FlushMock::new(take, fail_at);
            let mut slot = WakerSlot::new();
            let alive = futures::executor::block_on(AsyncSendItem::flush_staged(
                &tx,
                &mut staged,
                &mut slot,
            ));
            assert_eq!(alive, fail_at.is_none(), "take {take} fail_at {fail_at:?}");
            assert_flush_accounting(tx, &drops, 8);
        }
    }
}
