# ComputePool — Work-Stealing Scheduler

### Architecture

```
Injector (global queue)
    ↓ steal
Worker₀ ←→ Stealer₀
Worker₁ ←→ Stealer₁
Worker₂ ←→ Stealer₂
Worker₃ ←→ Stealer₃
```

- Built on `st3` (bounded lock-free LIFO deque): each worker has a local LIFO deque (FIFO stealing); other workers steal via `Stealer`
- Global injector is a lock-free `concurrent_queue::ConcurrentQueue` (unbounded) that accepts externally submitted tasks and local-queue overflow
- `EventCount`-style packed atomic counters (`pool/sleep.rs`) wake idle workers
- `SleepMask` (`pool/sleep_mask.rs`): fixed-size inline `[AtomicU64; N]` bitmask tracking which workers are parked, so `wake_any_threads` jumps straight to set bits instead of linearly locking every worker's `is_blocked` mutex. `THREADS_BITS` is sized so the mask fits in one cache line (8 words = 64 B on 64-bit, covering up to 511 workers). The single-`AtomicUsize` predecessor silently aliased bits for `worker_index >= 64` (`1usize << 64` wraps to bit 0 in Rust) and deadlocked under heavy oversubscription; see `sleep_mask.rs` module doc.

#### Vendored scheduler dependencies (`crates/`)

The two lock-free primitives the pool is built on are **vendored forks**, so their hot paths can be tuned in-tree without waiting on upstream releases:

- `crates/youpipe-st3` (package `youpipe-st3`, lib name `st3`) — fork of [asynchronics/st3](https://github.com/asynchronics/st3) v0.4.1. Carries an optimization line on top of upstream: bulk segmented steal copies (`transfer::transfer_items` splits both ring ranges at the union of their wrap points and relocates up to 3 chunks with `copy_nonoverlapping`; ≤8-item chunks keep an inline scalar loop — measured −22…−51 % on 16–128-item steals), hot-path bounds-check removal, fast empty check before touching destination atomics, hoisted tail load out of the pop CAS loop, uninitialized buffer allocation, in-place `Arc` construction, and a single-item transfer fast path. Provenance + per-commit detail live in the vendored `Cargo.toml` header and `st3_PERF_OPTIMIZATION.md`. The owner-side `is_empty()`+`push()` pair (`WorkerThread::push`) compiles to 5 atomic reads of the deque (`push_count` ×2, `pop_count_and_head` ×2, Acquire `head` ×1) — LLVM does not CSE the duplicate Relaxed loads even after both st3 methods inline into the youpipe CGU (cargo-show-asm on `Registry::inject_or_push`'s release monomorphization, 2026-10-25; the three counters sit on three separate `CachePadded` lines). A fused fork API (`push` returning the pre-push emptiness) would reach 3, rejected: pushes are per-chunk/per-job, never per-item, expected gain <1% under the fork-stays-diffable constraint (todo #15, closed).
- `crates/youpipe-concurrent-queue` (package `youpipe-concurrent-queue`, lib name `concurrent_queue`) — fork of [smol-rs/concurrent-queue](https://github.com/smol-rs/concurrent-queue) v2.5.0 with the adaptive-backoff change (contention paths spin with exponential `pause` via `crossbeam_utils::Backoff` instead of bare CAS retries / immediate yield; measured 2–5.6× on contended paths) plus the remaining crossbeam-queue micro-optimizations: bounds-check-free slot addressing on the bounded push/pop hot path (`get_unchecked` + `debug_assert`; the wrap invariant is not compiler-provable because the mask width `(cap+1).next_power_of_two()` can exceed `cap`), zeroed (`alloc_zeroed`) SegQueue block allocation (all-zero bytes are a valid block; skips the per-slot const-array copy and the memset for fresh pages), and a `needs_drop` guard that skips `Bounded`'s per-slot drop sweep for destructor-free `T`.

`Unbounded::push_n` (exposed as `ConcurrentQueue::push_n`, per-item fallback on the other variants) reserves a contiguous run of up to 31 tail slots with **one** CAS and fills it with plain stores — segment semantics identical to `push` (WRITE-flag `Release` publication, block-boundary install order, closed check before each reservation). Items are staged on the stack from the iterator *before* the CAS and the reservation covers exactly the staged count: `ExactSizeIterator::len()` is a capacity hint only (it is safe code, so it may lie), and reserved-but-unwritten slots would stall `pop` on `wait_write` forever and make queue `Drop` run `drop_in_place` on uninitialized slots. `Registry::inject_batch` uses it, collapsing the fused dispatcher's `num_threads−1 ≤ 31` chunk-job CASes into one per dispatch (−0.5…−2.6 % on the cpu_heavy fused path); the streaming `submit_batch` benefits identically. On pools above 32 threads, the Unbalanced wide tier, and the public `submit_batch` (arbitrary size), the batch spans multiple segments: one CAS per ≤31-slot segment, single CAS only while the batch fits one segment.

One fork change was tried and rejected twice with opposite verdicts: swapping the x86 `lock not` asm fence for the portable `fence(SeqCst)`. The fork's standalone micro-bench had `lock or` ahead ~8–10 %, but the interleaved 4-side A/B on the integrated pool (2026-10-18) measured the swap regressing cancel-heavy paths +3–10 % (0/25 all-pairs) with injector-pop-heavy paths flat. Micro and integrated disagree; the integrated measurement wins and `full_fence` keeps the asm fast path.

Why not crossbeam-queue directly: its `SegQueue::push` is a SeqCst CAS with block allocation every `LAP − 1` (31) items, and the pool's stream-dispatch path does exactly one high-frequency `inject` per task — the exact regime where concurrent-queue's design wins (replacing concurrent-queue with crossbeam-queue wholesale regressed the stream dispatch path 4–7 %, per-item `inject` punishing SegQueue's SeqCst-CAS push + per-31-items block churn). The forks keep concurrent-queue's push/pop shape and backfill the waiting-strategy gap instead.

`crossfire` stays a normal crates.io dependency (nothing left to squeeze). The rename (`youpipe-*`) exists purely to prevent version confusion with the crates.io releases; both crates keep their upstream lib names, so call sites don't change. The vendored crates are excluded from youpipe's own lint/profile config except where noted in their `Cargo.toml` headers.

### Task Submission Flow

1. `pool.submit(job)` boxes the closure in a `HeapJob`, type-erases it to a `JobRef`, and calls `inject_or_push` — external callers go to the global injector, an on-pool caller pushes its own local deque
2. `Sleep::new_injected_jobs` bumps the packed atomic counters and wakes parked workers via `wake_any_threads`
3. Worker wakes → `find_work()` searches by priority

Local-deque invariant: unlike rayon (whose `spawn` always injects, so its local deques hold only self-capturing `StackJob`s), our on-pool fast path parks uncaptured `HeapJob`s in the caller's local deque, and join's wait loop executes popped jobs bare. Every job type admitted to a local deque must therefore uphold `Job::execute`'s no-unwind contract (`StackJob` captures into its result slot, hybrid `ChunkJob` into its fail slot, `HeapJob` aborts via `AbortIfPanic`) — see `WorkerThread::push`.

### On-pool callers of the fused terminals (`Stealing` latch)

A fused terminal (`.collect()` / `.for_each()` / `.try_collect()`) reached from a worker of the driving pool — a `pool.submit` task, a stream stage closure, a nested `scope`/`.run()` — dispatches through the same hybrid dispatcher as an off-pool caller. The only difference is how the driver waits: `ComputePool::on_this_pool_owner()` yields the current worker's `(registry, index)` to `CountLatch::with_count`, selecting the `Stealing` variant, whose wait is `WorkerThread::wait_until` — the same work-stealing loop (and sleep-module latch park, woken by `CoreLatch::set` → `notify_worker_latch_is_set`) that `join`'s `SpinLatch` uses. An off-pool caller instead gets the `Blocking` variant (spin-then-condvar).

A same-pool worker cannot service the `LockLatch` condvar, which is why on-pool callers historically fell back to the single `par_index_rec` tree at a cost of a log2(num_threads) fork/join ramp-up per nested terminal. The `Stealing` routing removes that for large batches (`chunk_splits > 0`). Small batches keep the tree — see the regime comment in `hybrid_dispatch` for the measured split (P concurrent nested small batches under hybrid collapse the single injector, +430 %). One behavioural note: the off-pool driver's assist reserve is 0 on-pool (`wait_spin_assist`'s `Stealing` arm cannot run the reserve-chunk hook, so a withheld chunk would have no executor).

`YOUPIPE_ONPOOL_HYBRID` is a three-level same-binary A/B knob (0 = tree, default; 1 = injector hybrid; 2 = local-deque hybrid, 2026-09-25). Level 2 pushes the driver's whole chunk batch onto its OWN local LIFO deque (`WorkerThread::push_batch`: one JEC increment + one wake cascade for the batch, overflow spills to the injector as one `inject_batch` for the whole tail — measured 0 spills, 32 chunks vs a 256-slot deque; on pools above ~240 workers the hybrid batch itself exceeds the deque and the spill path runs on every dispatch, which is why the tail batches instead of per-job injecting); peers steal from the FIFO end, so P concurrent nested batches distribute across P deques instead of converging on the one global MPMC, and the driver's own `Stealing` wait consumes the LIFO end exactly like `join`'s B branch (`counter == 0` ⇒ every JobRef consumed holds on every consumption surface). Measured (5 interleaved rounds, taskset 1–31, 32 cores):

* level 2 vs level 1 (the mechanism check): `nested_single/100K` −2.9 % (24/25 dominant), `nested_saturated/100K` −1.7 % (25/25) — the +2 %-lean injector convergence penalty under saturation is gone; level 1 is dominated in every measured row.
* level 2 vs tree: the margin is small and session-unstable (one session +3.3 % for the tree on `nested_single/100K`, another −6.4 % for level 2; `nested_saturated/100K` lean-better for level 2 in both, −0.4 %/−1.0 %). No stable cross-session win either way ⇒ the default stays 0; level 2 is the opt-in for saturation-heavy shapes and the A/B instrument.
* fused 1M family (`sync_lightweight*`): ±1.5 % noise on all sides — the off-pool dispatch path is shared and untouched.
* ungating the small-batch `chunk_splits > 0` gate under level 2 (`YOUPIPE_ONPOOL_HYBRID_SMALL`, experiment only, reverted): `nested_single/1K` +80 % (0/25 — the parked-peers single-driver regime still collapses; the tree's incremental one-push-per-join ramp stays the right shape), `nested_saturated/1K` −8 % (25/25). Per-regime mixed verdict ⇒ gate stays; an adaptive gate is the cost-EMA class already twice falsified in [dead-ends.md](dead-ends.md).

### Generic chunk tree `par_tree_rec` and the reduce core (2026-10)

The eight per-terminal tree recursions (`par_index_rec[(_by_ref)]`, `par_index_try_rec[(_by_ref)]`, `par_for_each_rec[(_by_ref)]`, `par_range_gen_rec`, `par_range_gen_sink_rec` — each a verbatim copy of the `(Ok,Ok)/(Err,Ok)/(Ok,Err)/(Err,Err)` sibling-drop match) converged into one generic `par_tree_rec` (crates/youpipe/src/builder/typed/fused.rs): a `leaf` closure plus a `drop_success_range` hook — the internal-node granularity of `HybridStrategy::cleanup_success_chunk`. The hooks are closure references monomorphized per strategy, so every leaf loop stays independently inlined; the auto-vectorization argument on `par_index_leaf` only holds for concrete, fully inlined leaves, which is why the leaves themselves were never unified. The eight per-leaf RAII guards (`LeafGuard` / `TryLeafGuard` / `RefLeafGuard` / `TryRefLeafGuard` / `ForEachGuard` / `FilterGuard` / `PlaceLeafGuard` / `GenLeafGuard`) collapsed the same way into one `LeafCleanup<T, R, OUT, IN>` whose const halves select output-prefix / input-tail drops (dead halves compile away; the dead-half pointers are never dereferenced). Pure refactor, net −361 lines: full test suite + miri (tree-borrows, drop-accounting) green; interleaved A/B over the `sync_vs_rayon` families (per-id isolated, 3 rounds) — every id graded noise — worst youpipe delta +0.8 % (the one leaning id, sync_lightweight 10 K borrowed, confirmed noise by 2 extra rounds: dom 13/25, spreads 11–14 %), tightest family (sync_lightweight 1 M borrowed) −0.1 % at ±0.4 % spread, rayon anchors within ±1 %.

The reduction terminals use a sibling core, `par_reduce_rec` (a value-carrying recursion: `join` returns both child partials, the node combines them), so there is no shared-buffer sibling-drop path at all — panic safety is structural (every partial is a local dropped by unwind / `join`; the leaf guard owns only the input tail). `ReduceStrategy` plugs into `hybrid_dispatch` unchanged: each chunk's tree publishes its partial into a one-shot `ChunkSlots` cell — a plain store to the chunk's own cell, sequenced before the latch `set` — and the driver folds the cells in chunk ordinal order (the boundary formula's inverse; no sort, no lock). Publication through a shared `Mutex<Vec<(start, Acc)>>` was rejected: the ~num_threads pushes pile onto one lock at the batch tail, and at small n the per-chunk work is too short to hide it. Per-chunk cells remove the shared writable line entirely; unpublished (`Empty`) cells are skipped, which also covers the on-pool single-tree shortcut (one chunk). On failure paths `cleanup_success_chunk` (`ChunkSlots::drop_published`) eagerly drops each successful chunk's published partial — the slot box's own drop is the backstop — a failed batch having no user-visible accumulator. Measured: within noise of collect-then-sum at 1K (+9.5 % median-of-5 with 18 % bimodal round spread) and winning from 10K up (−16 % @ 10K, −74 % @ 100K, −87 % @ 1M; see [benchmarks/sync-fused.md](benchmarks/sync-fused.md)).

API note: the streaming reduce pass-through threads the reducer through `StageSpawn::fuse_exec_reduce` with the composed chain's output type as an explicit parameter bound by equality (`OP: RangeOp<Self::Out, Out = B>`, `R: Reducer<B>`) — a projection of one method-generic inside another method-generic's bound (`R: Reducer<OP::Out>`) defeats rustc's implied-bounds elaboration and the impls fail with a bogus "`OP: RangeOp<..>` is not satisfied" (minimal repro verified; nightly 1.100).

### Work Search Strategy

`find_work()` tries sources in priority order:

1. `local.pop()` — own LIFO deque
2. `injector.steal()` — global queue (cheap CAS-free dequeue, checked before peers since external submits arrive here)
3. peer stealers — randomized full scan with `steal_and_pop`

#### Injector probe before the steal scan (accepted, measured 2026-12-09)

Rayon's `find_work` probes the injector only *after* its steal scan; the injector-first order above is deliberate and was re-verified as such instead of inherited by accident. Same-binary replay A/B (`--compare latest`, the `--worker-env`/`--track-env` form; the knob was removed with the experiment) on the on-pool nested family, fresh-process confirmed, every rayon anchor within ±1.1 %:

| id | Δ (steal-first vs injector-first) |
| --- | --- |
| `sync_nested_on_pool/youpipe_nested_saturated/1000` | **+40.86 %** [±8.51] |
| `sync_nested_on_pool/youpipe_nested_saturated/100000` | **+11.44 %** [±4.67] |
| `sync_nested_on_pool/youpipe_nested_single/1000` | +6.55 % [±3.77] (inconclusive, CI cap) |
| `sync_nested_on_pool/youpipe_nested_single/100000` | −1.82 % [±0.80] |

The magnitude tracks the number of injector-dependent discoveries per iteration (31 submitted driver jobs per iteration in `nested_saturated` vs one in `nested_single`): with the scan first, every worker pays up to a 30-victim scan before it can see a newly injected job, which is exactly the discovery latency the injector-first order removes.

##### The two calibers the order exists for (measured)

The nested family cannot see either regime the order is meant to serve, so the knob was re-applied for both (same-binary `YOUPIPE_INJECT_FIRST=0`, removed with the experiment; `--worker-env`/`--track-env` replay interleave, `--no-resume` draws, `taskset 1-31`, two independent sessions). Deltas are steal-first vs injector-first; positive means the landed order wins.

**Unbalanced slack dispatch** (`zstd_shape`, n=2000, 6 seeds, drift-cancelled per seed against the same pass's `rayon_par_iter` id — every rayon cell within ±1.3 %):

| shape | session A seed median | session B seed median | per-seed sign |
| --- | --- | --- | --- |
| `capped` | **+3.79 %** | **+3.53 %** | 12/12 positive |
| `uniform` | **+3.31 %** | **+0.80 %** | 11/12 positive |
| `heavy_tail` | −7.31 % | −2.70 % | split 4/2, mean −0.05 % |

On the slack tier's real work distribution (capped/uniform) the extra top-level chunks parked in the injector are the latecomer's work: injector-first hands one over for one CAS-free dequeue, while the scan-first order makes a late worker hunt peer subtrees first. `heavy_tail` reproduces per seed across sessions but with both signs (s2/s3/s6 favor steal-first by 4–10 %, s4/s5 favor injector-first by 2–16 %, confirmation draws up to 21 %) and a mean of zero: its wall clock is the single monster item's completion, whose landing worker is seed luck, not the probe order. Per-seed values and confirmation draws: [benchmarks/attribution.md](benchmarks/attribution.md) "find_work source order on the unbalanced and stream calibers".

**Stream external-submit** (`async_vs_tokio`, the family the order exists for; in-target control = a same-env placebo A/B, both sides injector-first):

| id | session A | session B | placebo band |
| --- | --- | --- | --- |
| `stream_pipeline/multi_stage_2/100000` | **+5.19 %** (+6.43) | **+8.14 %** (+8.41) | |
| `stream_pipeline/single_stage_ordered/100000` | **+5.47 %** (+7.69) | **+3.10 %** (+3.43) | ≤1.5 % |
| `stream_pipeline/single_stage_unordered/100000` | **+4.52 %** (+4.24) | **+6.71 %** (+4.35) | |
| `stream_pipeline/with_fence/1000`, `/100000` | +0.70 / −0.21 % | −0.05 / −0.66 % | |
| the three `.../1000` single/multi-stage rows | −6.97 / −4.58 / +7.37 % | −4.30 / −3.07 / −4.31 % | ±5–6 %, both signs |

(parenthesised values are the harness's fresh-process confirmation draw.) At 100 K the scan-first order costs +3.1…+8.1 % in all six confirmed cells, far outside the placebo band (two placebo draws: −0.18/−0.74/−1.45/+0.14 % and −0.38/−0.36/+0.09 %) — the stream stage jobs are all `submit`-injected and every worker discovery pays the full peer scan first. The `.../1000` rows are the dispatch fixed-cost regime: the placebo draw itself produced a *confirmed* +4.98 % (second draw +6.21 %) pseudo-effect on both sides injector-first, i.e. the row noise there exceeds anything the order can contribute, so those cells carry no verdict. `with_fence` is channel-bound and flat on both orders (scope control). No work-search change was landed: neither target caliber loses under the landed order, so the order stands as the default and the knob went with the experiment.

This replaces the 2026-12-09 `mixed_load` cell, whose `tokio_spawn_blocking` control drifted +10.8 % and left the external-submit family unmeasured; the same-binary knob is recorded in [dead-ends.md](dead-ends.md).

The yield/spin/sleep backoff lives in the idle loop of `wait_until_cold`, outside `find_work()`: each round that finds no work calls `Sleep::no_work_found`, which ramps from `spin_loop` → `thread::yield_now` → parking on the `EventCount`-style counters.

#### Idle backoff under the input-size-aware division (re-measured 2026-12-09, tiers unchanged)

The `32`/`32` ladder and the opt-in adaptive window were tuned while an unpinned sync stage always took an equal split of the pool, so they were re-measured against the input-size-aware division (an unpinned stage gets `min(equal split, ceil(n / 512))` workers: 2 at 1 K, 20 at 10 K, the unchanged 31 at ≥ 16 K — see [streaming.md](streaming.md) "Default division"). Same-binary env A/B (tourbillon replay interleave, `--no-ab` arm rows, per side: `YOUPIPE_SPIN_ROUNDS=128`, `YOUPIPE_YIELD_ROUNDS=8`, `YOUPIPE_POOL_SPIN_BUDGET=1`, baseline re-recorded before each candidate, `--track-env` on all three keys, `--confirm-draws 2`, `taskset -c 1-31`, `--max-time` 4–8 s).

| tier | rows | spin=128 | yield=8 | budget=`"1"` |
| --- | --- | --- | --- | --- |
| 1 K | `sharded_term` 13 shapes × 2 arms, `sync_fuse` 6 × 2, `stream_pipeline/with_fence` | no resolvable cell (per-process spread ±30–40 %, the two `expand_*` cells that read "improved" flipped sign on a `--precision 1` redraw) | same class; `with_fence` +80 % and `async_pair_cpu` +10.9 % unconfirmed | streaming single/multi arms within ±3 %; fused `sync_cpu_heavy/youpipe_par_map` −2.7 % (micro, confirmation skipped), `sync_reduce` +1.9/+2.2 % |
| 10 K | `sharded_term` 13 × 2, `sync_fuse` 6 × 2, `with_fence` | every non-bimodal row `unchanged` (`multi2_cpu` +0.05/−0.12 %, `multi2_ordered_cpu` −0.43/+0.37 %, `multi3_cpu` −0.30/+0.21 %, `single_ordered_cpu` −0.08/+1.17 %, `with_fence` +0.92 %, `sync_fuse` \|Δ\| ≤ 1.8 %) | same class (`expand_cheap/sharded` −21.3 % confirmed but its sibling arm flat and the cell flipped sign against the other candidates) | `expand_ordered/sharded` **+16.2 % regressed (confirmed)**, rest inconclusive |
| 100 K | `stream_pipeline/with_fence`, `sync_fuse/fence_infra` | +0.51 % / −0.39 % | — | — |

Drift controls: `sync_cpu_heavy/rayon_par_iter` −0.6/−0.9/+0.9 %, `sync_for_each/rayon_cpu_heavy` +0.2/−0.0/+0.3 %, `sync_reduce/rayon_sum` ±0 %, the other rayon anchors within ±3.5 %, the sequential rows ±3.3 % (spin=128/yield=8/budget). Verdict: no tier moved, the defaults stand and the knobs stay the A/B vehicles. Mechanism: the ladder's optimum is set by the inter-batch gap and the per-episode wake cost, neither of which the division touches — the crowd-dependent term the widening was rejected on (coherence traffic on the deque/counter lines while spinning) shrinks with a smaller grant, but the rows that live in that regime are exactly the ones whose ±30–40 % per-process spread exceeds any window effect, and at 10 K (the tier where the cap actually binds, 31 → 20 workers) the resolvable rows are flat. The adaptive window's loss side (`<100 µs` polling during the driver's serial per-batch phase) is likewise crowd-independent, and its 10 K expand reading reproduces the documented opt-in verdict. `YOUPIPE_OVERSPLIT` (the other knob in that trade) was not re-measured: it feeds the fused `Unbalanced` dispatch, whose batches run on the full pool at every `n` — the division caps unpinned streaming stage grants only, so its tuning input did not change.

Measurement note: the 1 K `sync_fuse/async_pair_cpu/split` cell read "−15.5 % confirmed" in the screen and +5.9 % on the isolated `--precision 1` redraw (merged arm unchanged both times) — the documented bistable convoy family taking a confirmation draw for a real one.

#### Adaptive pre-park spin window (`YOUPIPE_POOL_SPIN_BUDGET`, opt-in, 2026-11)

The busy-spin arm of that ladder has an opt-in runtime replacement: the data plane's `SpinBudget` state machine (`handoff/worker.rs`) ported onto the idle loop. When armed, `wait_until_cold` opens each idle episode with one `spin_poll` window instead of the busy-spin rounds: a geometric pause backoff (1→64) polling the local deque and the injector only — the steal scan stays on the yield arm, so the window never runs the falsified widening's full-rate scan — with the wall-clock deadline checked on every poll (the `StealScanPoll` cadence profile; the ring profile keeps its constants) and a set latch mapping to `Closed`, so a completed join never lags the window. `Sleep::sleep` returns the park-attempt duration, and the loop folds it through `note_park`: a park within 4× the window grows the budget (floor `max/16`, cap the knob value), a longer park quarters it — gap parking tends toward the max window, quiet parking decays to pure parking. Knob grammar: unset/`"0"` = off (bit-for-bit ladder), `"1"` = the 100 µs default window, a decimal ≥ 2 = an explicit µs window, anything else panics; an explicit `YOUPIPE_SPIN_ROUNDS` silently disarms the window — the static pin wins.

A/B verdict (same-binary env grid, taskset 1-31): left opt-in, default stays off. The primary caliber loses at every window — horizontal `cpu_balanced`, 6 alternating pairs per (window, size), median-of-pair-deltas, rayon control flat ±1 %:

| shape @n | Δ @25 µs | Δ @50 µs | Δ @100 µs | off (ms) |
| --- | --- | --- | --- | --- |
| @100K | +9.6 % (0/6) | +10.7 % (0/6) | +18.3 % (0/6) | 0.051 |
| @1M | +5.6 % (2/6) | +11.1 % (0/6) | +6.8 % (0/6) | 0.40 |
| @2M | +1.6 % (0/6) | +5.4 % (0/6) | +9.4 % (0/6) | 0.80 |
| @4M | +0.4 % (2/6) | +2.1 % (0/6) | +5.5 % (0/6) | 1.56 |

The 2048/2048 causal win is out of reach of a ≤100 µs window: windowed spinning covers the inter-batch gap but still parks at every longer idle, and the window-scale polling during the driver's serial per-batch phase (output alloc/collect/drop) costs more than the wake latency it saves — the loss grows monotonically with the window, and 25 µs already regresses @100K/@1M. The readback fold trap is avoided at 25 µs (`cpu_balanced_readback` @1M/2M/4M flat-or-noise) and returns with the window size (+11.6 % @1M at 100 µs): the decay feedback works as designed, the benefit side does not materialize. The win class is exclusively the sub-100 µs-gap cell family, criterion tight-loop µs batches: `sync_cpu_heavy/youpipe_par_map/1K` −18.5 % (25/25), `sync_for_each/youpipe_cpu_heavy/1K` −17.9 % (25/25), `mixed_load/youpipe_stream_cpu/1K` −21.6 % (9/9) — the same ids at 100K regress (+12.2 % 0/25, noise, +40.6 % 0/9). `zstd_shape/heavy_tail` over 5 seeds reads flat (seed-medians −0.6…+0.8 %). Idle-burn accounting (10 s idle after 3×2M batches, getrusage whole-process utime+stime): on-side ≈ off (0.03–0.67 ms vs off 0.14–0.33 ms; global 2048/2048 ≈ 90 ms in the same session), confirming the decay. The design's `mixed_load` flat control was a wrong assumption for this knob: `mixed_load/youpipe_stream_cpu` is the type-level fused pass-through (the batch runs on the pool), so it moved with the fused cells instead of staying flat. Horizontal readings and protocol: [benchmarks/attribution.md](benchmarks/attribution.md) "Pool spin-budget port A/B".

Reach for the knob only on a tight driver loop submitting µs-scale pool batches back-to-back; it is a measured loss on every ms-scale batch cadence and on ≥100K-item fused batches — the same load-shape-local cost face that keeps `YOUPIPE_SPIN_ANCHOR` opt-in.

#### Caller-declared keep-warm (`ComputePool::keep_warm()`, todo #40, 2026-11)

The knob's win class is a driver *pattern*, not a workload property: the one
entity that knows another µs-scale batch follows is the code submitting them.
`ComputePool::keep_warm()` returns a `#[must_use]` scoped guard (nesting
refcounts on a padded `Registry` counter); while alive, every idle episode
resolves at its start with the precedence **explicit `YOUPIPE_SPIN_ROUNDS`
pin > declaration > `YOUPIPE_POOL_SPIN_BUDGET`** (pin: an operator who
pinned the ladder must not get spinning re-introduced; knob on: the
declaration is a redundant no-op — same machinery). A live declaration
lends the episode `DEFAULT_POOL_SPIN_BUDGET_US` via
`SpinBudget::with_max_us` — the landed C2 state machine runs unchanged, no
time parameters (the r2 rejection of user-settable time windows stands).
The learned budget persists across episodes; the declared ceiling never
does — every fold-back into the worker's `idle_spin` strips to the
env-knob ceiling first, so a declaration cannot mutate the env-armed
state, and a mid-episode disarm just finishes that µs-scale window.

Cost when not declared: one padded `Acquire` load per idle episode
(asm-checked on the release build: the counter load + branch are the only
added instructions on the default path; the OnceLock read and the
precedence resolver sit behind the not-declared jump). A leaked guard
decays to pure parking via `note_park` — idle burn with the declaration
leaked after 3×2M batches reads within the knob-on band (see below).

A/B (same-binary env A/B — `YOUPIPE_KEEPWARM_HINT=on` toggles a declaration
the bench driver holds across the timed loop, exactly the code a user
writes; per-id isolated, 5 interleaved rounds, taskset 1-31):

| id @1K | off | Δ on | dom |
| --- | --- | --- | --- |
| `sync_cpu_heavy/youpipe_par_map` | 9.33 µs | **−19.0 %** | 25/25 |
| `sync_for_each/youpipe_cpu_heavy` | 9.12 µs | **−18.8 %** | 25/25 |
| `mixed_load/youpipe_stream_cpu` | 9.12 µs | **−19.1 %** | 25/25 |

Parity with the knob's win class (−18…−22 %) — the declaration path
delivers the same mechanism. No-regression grid: the same ids @100K stay
noise (−0.4 / −0.1 / +0.3 %, 5 isolated rounds — the declaration correctly
does not cover the ms-cadence cells), horizontal
`cpu_balanced`(+`_readback`) @100K–4M flat under the env on (no declaration
site: the scoping control; medians −0.5…+0.8 %, rayon controls ±0.8 %,
off-side absolutes matching the NT-era values), `zstd_shape/heavy_tail`
seed-medians −0.8…+0.3 %, leaked-guard idle burn 0.64 ms / 10 s idle
(no-declaration baseline 1.03 ms — both inside the knob-on band
0.03–0.67 ms). Full grid and protocol: [benchmarks/attribution.md](benchmarks/attribution.md) "Keep-warm declaration A/B".

#### Dispatch granularity — cost-adaptive chunk counts (tried, rejected)

Hypothesis (2026-09): at small batches (1 K `cpu_heavy`), the hybrid dispatcher's fixed cost is dominated by the inject + wake cascade, so shrinking the top-level chunk count from `num_threads` to `ceil(estimated_total_work / 8 µs)` — estimated via a per-pool chunk-cost EMA sampled by `ChunkJob::execute` — should cut overhead. **Rejected by measurement**: p50 wall at 1 K went 32.1 → 37.7 µs (+17 %), consistently across interleaved runs. The causal read: hotpath showed ~13 workers per batch reach the condvar park *between* back-to-back batches, and each park's wake latency is skewed; `num_threads` fine-grained chunks are precisely the load-balancing unit that hides that skew (late-waking workers pick up remaining chunks instead of gating the batch with their wake latency). Fewer, meatier chunks hand the batch's tail to whichever workers wake last.

The hypothesis's premise was later disproved: the 1 K fixed cost was dominated by two uncached, cgroup-reading `available_parallelism()` calls per terminal (~50 µs), not the wake cascade. The experiment's verdict stands on its own interleaved A/B, but "wake cascade dominates small-batch fixed cost" is no longer the right mental model; see [benchmarks/sync-fused.md](benchmarks/sync-fused.md) "CPU-Heavy `pipe_ref()` vs rayon". The remaining wall-time floor at tiny batches is worker wake latency, whose backoff constants are already A/B-tuned (see `sleep.rs` — widening the spin or yield windows was measured as a global regression in 2026-06).

#### Flat top-level dispatch (tried, rejected)

Hypothesis (2026-09): on expensive-item unbalanced batches (zstd-style compression of many differently-sized files, µs–ms per item), youpipe trailed rayon by 8–17 % because the hybrid dispatcher injects a fixed set of top-level chunks whose `oversplit` leaves hide inside each owner's fork/join tree, consumed LIFO — once a worker parks between back-to-back batches it wakes to a drained injector and self-consumed trees, contributing zero items for that batch. Instrumentation (per-thread first/last-item timestamps + engine-side ring-buffer trace) confirmed 1–6 such workers per iteration on a 31-thread pool; a never-park control (`ROUNDS_UNTIL_SLEEPY += 100_000`) flipped every scenario to a win, proving the gap is park/wake handoff, not stealing throughput.

Two changes were built on that diagnosis:

- `TopChunking::FlatLeaves`: for `Unbalanced`/`Custom` batches with `n ≥ num_threads × oversplit`, spend the whole split budget at the top level — every leaf becomes a single-leaf chunk injected flat into the FIFO injector, so late arrivals always find work and heavy items surface in FIFO order instead of hiding behind an owner's sequential prefix.
- Activity-gated park delay (`Sleep::note_flat_batch`): within 2 ms of a flat-batch completion, idle workers restart their backoff ramp instead of parking — a bounded never-park.

**Rejected by measurement**, on both ends:

- The criterion `unbalanced` family (n=5000, ns-scale items) regressed **+164…+194 %** (3 interleaved A/B rounds, stable) — attributed almost entirely to the flat layout itself (disabling the park delay moved it <2 %): ~256 single-leaf chunks means one contended injector pop per leaf, which exceeds the whole batch's runtime when items are cheap. The dispatch site cannot see per-item cost (`Workload::Unbalanced` carries no such information), and `n` cannot gate the two regimes apart — the zstd repro (n=2000/8000, µs-scale items) and criterion (n=5000, ns-scale) overlap in batch size.
- On the target regime itself (independent 5-round interleaved repro, lognormal sizes × ~3 ns/byte vs same-round rayon) the flat layout's net effect was ~0.5 % with half the scenarios regressing (capped shapes: +7.2 → +9.9 %); the park delay recovered ~10 % on uniform-cost batches but cost 5–6 % on every straggler shape (idle workers restart spin/steal scans while the tail runs — the 2026-06 "wider spin window" lesson in miniature), plus unbounded idle burn while batches repeat.
- Variants also rejected without reaching A/B: flat-2 (62 chunks × 2-level trees) hid monster items back inside sequential prefixes — the original problem; a passive driver was ±1 %.

What survives from that round: the `zstd_shape` criterion group (`benches/unbalanced.rs`), which reproduces the expensive-item regime with runtime iteration counts (LLVM cannot fold them — see [benchmarks/sync-fused.md](benchmarks/sync-fused.md) "runtime iteration counts") and matches the standalone repro's baseline deltas exactly (heavy-tail +13 %, capped +7 %, uniform +14 % vs rayon).

#### Execute-time split-back (tried, rejected) and the layout-noise lesson

The follow-up hypothesis (2026-10): rayon's root job splits *on demand* (a stolen-from job re-splits, so the work supply never exhausts and no park/wake handoff gates the batch), whereas youpipe decides the entire tree at inject time. An execute-time split-back was built: when a worker pops a top-level chunk, the injector is empty (the signal that a late worker would find nothing), and recent chunks were expensive (a per-pool chunk-cost EMA, 200 µs threshold separating the two regimes with ~7×/8× margin), it re-injects the chunk's back half as a fresh job (one latch increment, one heap box on an intrusive chain) and keeps the front. Failure cleanup walks the half-chain with `[start, kept_end)` scoping; panic and `try_collect` drop-accounting tests plus miri (tree-borrows) all passed.

**Rejected by same-binary A/B**: with the mechanism gated at *runtime* in the experimental build (identical binary), zstd_shape deltas were identical (±0.3 %, interleaved rounds), and a debug counter showed exactly **one split per process** — the cold-start EMA window. In steady state the two gates almost never hold simultaneously: by the time the injector is empty (last chunk popped), the EMA of cheap-regime batches already sits under the threshold, and expensive-regime chunks that split cannot re-arm the condition for their halves. A mechanism that measures zero must go, whatever its elegance — the whole apparatus (EMA field, per-chunk `Instant` timing, half-chains, kept-end cleanup) was removed.

The same investigation exposed a **methodology trap** worth more than the mechanism itself: compile-time A/B (flipping a `const ENABLED: bool` and recompiling) swings `sync_cpu_heavy` n=100k by a "+32 % stable regression" across interleaved recompile rounds — pure code-layout sensitivity (identical logic, different binary), first suspected as a real regression and chased through CAS contention, vDSO cost and EMA-stuck-at-zero theories before a runtime-switch experiment (env knob in the since-removed code) collapsed it to ±1 %. Rule: **A/B performance claims on tight benchmarks require the same binary with a runtime knob** (see `YOUPIPE_OVERSPLIT` below); recompile-pair results are only directional. The full record is in [benchmarks/attribution.md](benchmarks/attribution.md).

#### `UNBALANCED_OVERSPLIT` 8 → 32 (accepted trade-off)

Same-binary A/B (`YOUPIPE_OVERSPLIT`, one binary, interleaved rounds, 31-thread pool) — the factor is monotone in both regimes and cannot satisfy both, so the default picks the expensive-item side:

| scenario | ov=8 | ov=16 | ov=32 |
|---|---|---|---|
| zstd heavy-tail (vs rayon) | +5.2 % | +4.4 % | **+2.5 %** |
| zstd capped (vs rayon) | +9.2 % | +7.1 % | **+2.8 %** |
| zstd uniform (vs rayon) | +12.5 % | +6.4 % | **+3.0 %** |
| cpu_unbalanced skewed n=5000 | **22.2 µs** | 25.0 µs | 29.9 µs |
| cpu_unbalanced log_uniform n=5000 | 29.7 µs | **29.1 µs** | 32.1 µs |

n=200 cheap batches are flat across factors (splits bottom out at the same leaves). The cheap n=5000 cost is real (−28 % vs ov=8) but stays far ahead of rayon (29.9 µs vs ~70 µs); `Workload::Custom(n)` pins any factor for workloads that want the cheap side. Balanced, stream, IO and horizontal suites re-measured clean (±1 %) — the factor only feeds the `Unbalanced`/`Custom` dispatch path.

#### `UNBALANCED_OVERSPLIT` 32 → 64 (accepted trade-off, 2026-10)

The r15 re-estimate of the zstd_shape residual (todo #2) re-opened the factor axis with a 4-side same-binary screen (`YOUPIPE_OVERSPLIT` / `YOUPIPE_CHUNK_SLACK` / `YOUPIPE_PIN_WORKERS`, n=2000, 6 seeds, 3 interleaved rounds, per-seed ratios drift-cancelled against the same pass's rayon id). Default-path residuals that session: uniform +10.8 %, capped +3.9 % (4.1 pt seed spread — the todo's "spread, not mean" read), heavy-tail +1.3 % (22.4 pt spread). Knob effects vs default:

| vs default, n=2000 | ov=64 | slack=16 | pin |
|---|---|---|---|
| uniform | **−5.5 %** (all 6 seeds) | −0.6 % | −8.1 % |
| capped | −1.7 % | −0.6 % | −7.6 % |
| heavy-tail | −1.4 % (median of 18–23 pt seed spread) | −0.2 % | −3.7 % |

ov=64 moves every shape the same direction 8→32 did, and the mechanism is the same fine-grained-stealing face one level deeper: at n=2000/31T the depth budget reaches log2(n), so per-chunk leaves bottom out at single items (≈1.6-item leaves at ov=32). A confirming run (n=2000/4000, 6 seeds, 3 rounds) held the n=2000 gains (uniform −5.7 % capped at 5/6 seeds stable, 7–9/9 dominant; capped −0.7 %, heavy-tail −1.3 %) and showed the gain shrinking where ov=64 leaves are still multi-item: n=4000 uniform −2.4 %, capped −0.2 %, heavy-tail +0.2 %. Forced wide slack at 42 items/chunk re-measured neutral for the third time (the two-tier boundary stands), and the pin column confirms the post-flip uniform remainder is wake/placement — exactly what opt-in `new_pinned` reclaims. Cheap-side cost (one more tree level, `cpu_unbalanced` n=5000, same-binary guard, 3 interleaved rounds): skewed **31.2 → 38.5 µs (+23.2 %, 0/9)**, log_uniform **35.6 → 42.6 µs (+19.7 %, 0/9)**; the rayon anchors stayed noise (±1 %). The same trade-off face 8→32 accepted, one level deeper: the cheap side keeps ~1.6× ahead of rayon (38.5 vs ~62 µs), `Workload::Custom(n)` / `YOUPIPE_OVERSPLIT` remain the escape for known-cheap `Unbalanced` users, and the `Workload` hint itself is the semantic guard — a user labeling ns-scale items `Unbalanced` has mislabeled the batch (`Balanced`, the default, is the right hint there). n=200 is arithmetically unchanged (depth capped by log2(n)). Also falsified in this round, analytically: index-based reorder of entries within chunks cannot shift the per-seed delta distribution — for iid cost draws every fixed item→chunk permutation is exchangeable (the dispatcher sees only indices), and a stride assignment would turn the leaf loops into gather/scatter, destroying the auto-vectorized cheap-side paths. Chunking policy cannot see per-item cost; cost estimation at runtime stays twice-falsified (dead-ends.md).

Recompile A/B of the landed flip (`old` = pre-flip HEAD vs `new` = flipped tree, default knobs, 3 interleaved rounds, rayon/sequential anchors all noise ≤2.9 %): the effect sizes survive recompilation — uniform n=2000 −4.4…−6.6 % (3/3 seeds, 9/9 dominant), capped s2 −2.5 % (9/9) / s3 −1.0 % (9/9) / s1 −0.1 %, heavy-tail mixed noise (seed luck), n=200 ±0.7…+1.5 % noise (arithmetically unchanged), cheap side +24.8 % / +21.1 % (0/9) — no code-layout eat-back. Measurement gotcha from this round, now guarded in `bench_ab.sh`: a `CARGO_TARGET_DIR` inherited from the launching shell routes every side's build into one shared dir, and the later side's binary silently overwrites the earlier side's — both labels then run the same binary and the A/B reads as a perfect null.

#### Latecomer slack: extra top-level chunks (accepted)

Scheduler instrumentation (temporary probe arrays: per-worker park/wake/inject timestamps, `find_work` scan log, pop/steal outcome counters; repro lives in `examples/zstd_shape.rs` modes `instr`/`instr2` of that era) found the real reason the residual zstd gap did not respond to any tree-shape change. On the 16C/32T SMT bench machine the batch actually runs on ~30 of 32 workers; the missing 1–2 are **latecomers** that lose the first scheduling round after `inject_batch` and never rejoin:

- A parked worker's futex wake can be **delivered 100 µs–1.7 ms late** (measured: notifier side `WOKE=+13 µs`, sleeper side `RETURNED=+1723 µs`) — CFS wakeup preemption under 2× SMT oversubscription.
- A worker in the `sched_yield` backoff phase degrades to **one `find_work` scan per ~50–300 µs** (starved by 30 CPU-bound siblings); spin-phase workers scan at ~µs cadence.
- All `num_threads` chunks are claimed within ~20 µs of inject, and the stealable tree subtrees live only **µs-scale windows** — the spin-phase majority drains every victim deque at µs cadence, so a slow-cadence arrival never catches one (measured: idle worker scans 19× mid-batch, 0 successful steals, `Busy` never seen).
- Rayon does not have this hole because its steal unit is a coarse leaf (~`total/(2·nthreads)` items ≈ hundreds of µs of work): a queued half stays stealable for ~leaf-time, so a 300 µs-cadence arrival still finds one.

The injector is the one work source with no race: a leftover chunk sits until popped. `UNBALANCED_CHUNK_SLACK = 8` (Unbalanced only, runtime knob `YOUPIPE_CHUNK_SLACK`) injects `num_threads + 8` top-level chunks so latecomers at any cadence find one. The per-chunk tree depth uses `floor(log2(num_chunks))` when slack is on — rounding up (the historical power-of-two formula) would coarsen every tree one level and give back ~3 pt on uniform (the fine-leaf budget is what ov=32 bought).

Same-binary A/B (`YOUPIPE_CHUNK_SLACK`, criterion `zstd_shape` + interleaved repro; within-session ratios, lower better):

| scenario (vs same-run rayon) | slack=0 | slack=8 |
|---|---|---|
| zstd heavy-tail n=2000 | +4…+5 % | **−6.5…−10 %** (ahead of rayon) |
| zstd capped n=2000 | +2…+6 % | +1…+4 % |
| zstd uniform n=2000 | +5…+11 % | +1…+8 % (−3 pt, machine-state dependent) |
| heavy-tail n=8000, 3 seeds | +5.1 % avg | **−0.9 % avg** |
| cpu_unbalanced skewed/log_uniform n=200/5000 | — | +5…+7 % (still >2× ahead of rayon) |

Two measurement lessons from this round:

- **Heavy-tail results are boundary-lucky**: chunk boundaries shift with the chunk count, which reshuffles which chunk a monster item lands in. A single-seed n=8000 A/B showed slack=8 "regressing" +8 %; across three seeds (`ZSTD_SEED` on the example) slack=8 won every seed pair. Never accept a heavy-tail verdict from one seed.
- Absolute vs-rayon ratios drift several points between sessions (thermal/frequency state); only within-session interleaved A/B deltas are decision-grade — the table above reports deltas, not absolutes.

`Workload::Custom` gets no slack (it pins the oversplit factor only), so `Custom(n)` remains a clean manual control. Balanced/stream/IO/horizontal families re-measured clean with slack=8 (±2 %, probes removed).

#### Adaptive slack tiers (accepted)

The next round chased the residual uniform gap and instead found a second, n-independent effect: **boundary luck is a function of items per chunk**. With 200-item chunks (heavy-tail n=8000), which fixed chunk the rare 2 MB items land in decides the straggler — the per-seed vs-rayon spread was 14.6 pt (worst seed +6.9 %, best −7.7 %) while rayon's own adaptive splitting self-repairs the imbalance. More, smaller chunks scatter that luck: slack 8→16 (40→48 chunks) took the worst seed to +1.3 %, the mean to −1.1 %, and the spread to 4.2 pt (6 seeds, interleaved). n=4000 (83 items/chunk) improves on all three shapes; n=2000 (≈42 items/chunk) regresses +2…+4 pt — per-chunk dispatch overhead dominates once chunks get small.

Hence two tiers (`unbalanced_chunk_slack`): slack 8, upgraded to 16 when `n / (num_threads + 16) ≥ UNBALANCED_SLACK_WIDE_MIN_PER_CHUNK` (`ZSTD_SHAPE_N` on the example sweeps the boundary). Cheap skewed/log-uniform n=5000 lands in the wide tier and pays +1.5…+5 % (µs-scale absolute, still >2× ahead of rayon) — the same trade-off face `UNBALANCED_OVERSPLIT` 8→32 already accepted; n=200 stays narrow and clean. Guards: narrow tier is bit-identical to the old slack=8 path (criterion zstd_shape n=2000 unchanged), horizontal `cpu_unbalanced` n=10k flat / n=100k +2 % (−30 % ahead of rayon).

Rejected in the same round — **dropping the default pool to physical cores** (the "SMT excludes ~2 workers" hypothesis suggested it): zstd gets ~1.9× from SMT on this machine, so 16 threads lose +78…+89 % wall time on every shape (`zstd_shape` mode `threads`, youpipe and rayon alike, 6-seed). Straggler cost and throughput cost are not in the same league; the latecomer-slack approach above attacks the straggler side without giving up SMT throughput. Also rejected: flat slack 32/64 (uniform n=2000 +3 % — per-chunk overhead returns at small chunks).

#### Wide-tier boundary scan (accepted: 64 → 48)

The 64 boundary was interpolated between two measured points, so a dedicated scan pinned it down (2026-09, criterion `zstd_shape` extended with `ZSTD_SHAPE_NS`/`ZSTD_SEEDS` id-grid overrides): n ∈ {2000, 3000, 4000} = 42/63/85 items per wide chunk (31-thread bench taskset) × 3 shapes × 6 seeds × 3 interleaved same-binary rounds of flat `YOUPIPE_CHUNK_SLACK` 8 vs 16.

Measurement lesson: one slack-16 pass ran ~25 % slower than its slack-8 neighbour — a co-tenant build; the env knob cannot affect rayon, yet that pass's rayon ids drifted the same way. Pass-level machine state biases naive side-vs-side deltas, so the decision signal pairs each youpipe id with the same pass's rayon id and compares the two ratios (`(yp16/ry16)/(yp8/ry8)`); the rayon cross-side ratio doubles as a live drift detector.

| items/chunk | heavy-tail | capped | uniform | verdict |
|---|---|---|---|---|
| 42 (n=2000) | −1.2 % (4/6) | +0.5 % (3/6) | −0.4 % (5/6) | neutral — stays narrow |
| 63 (n=3000) | −3.0 % (4/6) | −1.4 % (5/6) | −0.3 % (3/6) | wide favored |
| 85 (n=4000) | −2.2 % (3/6) | −0.2 % (3/6) | −1.0 % (6/6) | wide (already default) |

(seed medians of the drift-cancelled tier delta; (k/6) = seeds where the wide tier's round-median is faster.) The earlier "+2…+4 pt" n=2000 wide regression did not reproduce — per-seed tier deltas swing ±26 pt there, pure chunk-boundary luck. n=3000 flipping to wide closes the heavy-tail vs-rayon gap from +8.6 % to +2.5 % (seed medians). Hence the boundary 64 → 48: the [48, 64) items/chunk band goes wide, 42-chunk batches stay narrow. Guards: every cheap-side family keeps its tier bit-for-bit (cpu_unbalanced n=200 → 4/chunk, n=5000 → 106/chunk; fused 200/1000 → 4/21 — none crosses 48), and on the reference 31/32-thread machine the default `zstd_shape` n=2000 ids stay narrow (42 items/chunk), so no guard bench changes behavior. The per-chunk boundary is machine-independent by design — a smaller pool holds proportionally more items per chunk and may cross into the wide tier.

#### Worker affinity: opt-in 1:1 core pinning (accepted, opt-in)

The fused 2M/4M occupancy attribution ([benchmarks/attribution.md](benchmarks/attribution.md)) showed the residual per-batch cost is parked workers' futex wake + cold-core placement (7.6 migrations/iter vs rayon's 0.5, 99 vs 13–19 ctx switches). The sanctioned structural lever from that round — keep workers hot across back-to-back batches — is not reachable by spin-window policy: a causal probe (`YOUPIPE_SPIN_ROUNDS=YOUPIPE_YIELD_ROUNDS=2048`, same-binary, 2026-09) recovers capped −3.8…−5.3 % / uniform −1.5…−3.9 % but regresses heavy-tail +1.1…+4.1 % (spinning during the ms-scale straggler burns its SMT sibling), and a quiescence-gated extension (extend the spin phase only while `inactive == num_threads`) measured no win — in these shapes the early parkers park *before* quiescence (the straggler is still running), so the gate always fires too late (reverted; see the falsified list in [dead-ends.md](dead-ends.md)).

`ComputePool::new_pinned(n)` attacks the same residual without burning anything: worker `i` is pinned to the i-th CPU of the process's allowed set (round-robin past the end when the pool exceeds the set), so a worker that parks between batches always wakes on its own — idle, cache-warm — core. Same-binary A/B (`YOUPIPE_PIN_WORKERS=1`, 16C/32T, taskset 1-31, 5 interleaved rounds, rayon columns all noise):

| family (youpipe ids) | off → pinned |
| --- | --- |
| zstd capped n=2000 (2 seeds) | **−6.9 / −6.1 %** (25/25) |
| zstd uniform n=2000 (2 seeds) | **−4.0 / −4.6 %** (25/25) |
| zstd heavy-tail n=2000 (2 seeds) | −1.6 / **−3.8 %** (21-25/25) |
| horizontal cpu_balanced 1M/2M/4M | −7.2 / −5.1 / −6.5 % (5/5 rounds each) |

Pinning is **not** a default because it trades away CFS's wake steering, which other regimes need (a woken pinned thread cannot move to an idle CPU if its own is busy). Same-session regression sweep (3 rounds, ids where the verdict was stable):

| family (youpipe ids) | off → pinned |
| --- | --- |
| cpu_unbalanced_stream unordered/ordered 5000 | **+47.7 / +42.8 %** |
| sync_nested_on_pool nested_saturated/1K | **+37.1 %** |
| sync_for_each cpu_heavy/1K | +22.1 % |
| cpu_unbalanced_stream 200 | +17.2…+18.2 % |
| sync_lightweight par_map_borrowed/10K | +17.1 % |
| sync_filter filter_map(_owned) 1K/10K | +5.2…+12.9 % |
| mixed_load stream_cpu/100K | +6.1 % |
| (improvements) nested_saturated/100K, io_unbalanced unordered/1K | −2.2 / −2.4 % |

The dividing line is batch saturation: when a batch occupies (nearly) all workers for its whole duration, every wake lands on an idle core and pinning is pure win; when few workers are active (small/medium batches with a participating driver) or work is item-granular and wake-heavy (streaming stage workers parked on inter-stage channels), forcing placement loses to the scheduler. Hence: opt-in constructor, single ≤-CPU-sized pool serving fused batch terminals only, never shared with `stream` pipelines; `YOUPIPE_PIN_WORKERS=1` remains as the same-binary A/B knob (it pins *every* pool in the process — that is exactly how the regression column above was measured).

#### Wake-path layout hygiene: cold attributes and counter padding (2026-09)

Two layout-level cleanups, verified as no-regression rather than win-seeking. Both change struct/code layout by necessity, so recompile-pair A/B on the tight families is layout-noise bound (the compile-time trap in [benchmarks/attribution.md](benchmarks/attribution.md); +32 % pure layout swings on `sync_cpu_heavy` n=100k are on record) and only directional evidence is claimable:

- `wake_any_threads` lost its `#[cold]`: it is the entry of every dispatch's wake cascade — the path whose p99 tails (100–270 µs) motivated the `SleepMask` scan and the lock-drop-before-notify — so evicting it from the main code layout was backwards. The policy, now documented at both functions: the wake side (`wake_any_threads`/`wake_specific_thread`) stays hot, the park side (`sleep`/`announce_sleepy`) stays cold (each runs once per idle episode).
- `AtomicCounters`' packed word is now `CachePadded`, mirroring `sleeping_mask`: the counters line is the pool's most contended (every idle round loads it, every dispatch CASes the JEC) and previously dodged false sharing only by field-layout luck inside `Sleep`. Loom drops the padding (`youpipe_sys::CachePadded`); miri semantics are unchanged.

Criterion A/B (per-id interleaved, 3 rounds × 2 sessions): `sync_lightweight` 10K/1M ±1.7 % (noise); `stream_pipeline/single_stage_ordered` 1K **−10.6 %** (9/9 dominant), 100K −6.1 %. The one tight family that moved — `sync_cpu_heavy` 100K youpipe +29/+42 % — moved its *untouched* rayon and sequential anchors the same way in the same passes (+13.6 % / +6.3 %, spread ≤1.8 %), the documented code-layout signature; drift-cancelled youpipe-vs-rayon ratios still shifted +13/+25 %, inside the recorded layout swing band but not provably clean. Layout cannot be knob-gated for a struct-layout change, so the cpu_heavy verdict stays "unattributable under recompile noise" — exactly the trap that motivates the runtime-knob rule — and the directional read (stream faster, lightweight flat) stands as the no-regression evidence.

#### Join-completion RMW elimination: the latch registry reborrow (2026-11, accepted)

`SpinLatch::set` — the completion path of every stolen join-B node, i.e. the
hottest scheduler code under work stealing — cloned the registry `Arc`
unconditionally (fetch_add + fetch_sub on the Arc header line, two locked
RMWs from up to N−1 cores per node) to keep a valid `Registry` reference
across the wake window, though the notify it exists for fires only when the
waiter was SLEEPING. The latch now stores a pre-read `&'r Registry`
(dereferenced once in `new`), and soundness rests on executor topology
instead of the clone: `SpinLatch::set` runs only inside `JobRef` execution,
JobRefs execute exclusively on this registry's worker threads (local deques
and the injector are the only conduits; off-pool callers inject rather than
execute, and the hybrid driver's work-assist hook only runs on-pool), and
every worker's `WorkerThread` owns an `Arc` clone for its whole thread life
— so the allocation outlives any `set` call even after the woken waiter
drops its own clone (full argument on the struct; the raw-pointer
`Latch::set` escape erases lifetime tracking, which is why the argument is
topological and not `'r`). The same reborrow replaced the clone in
`CountLatch::set`'s `Stealing` arm (once per batch). asm-verified on the
`sync_vs_rayon` bench binary: every `StackJob<SpinLatch>::execute`
monomorphization drops from 4 to 1 `lock`-prefixed RMW — the survivor is
panic machinery present on both sides; the completion path is the latch
`xchg` plus a conditional call.

A/B (3-sided `base/latch/both` to isolate the companion candidate, recompile
pairs — the lever removes a side effect, so no same-binary knob exists): the
horizontal `cpu_balanced`(+`_readback`) caliber read flat at every size
(±1–2 %, rayon/std controls, two independent sessions); criterion
`nested_single/1K` read −3…−8 % across 7 paired rounds (anchors flat) —
consistent but below/at the verdict floor; the 100 K criterion cells were
unattributable under that session's documented layout roulette
(`sync_cpu_heavy` n=100 k swings on record), and the controls
(`sync_lightweight`, `zstd_shape`, `mixed_load` `youpipe_stream_cpu`) stayed
flat. Landed as structural hygiene on the asm confirmation plus no observed
regression, mirroring the wake-path layout-hygiene precedent above.

The companion candidate of that round — batching the wake cascade's
sleeping-count decrement into one RMW per cascade — was falsified and
reverted; see [dead-ends.md](dead-ends.md) "Batching the wake cascade's
sleeping-count decrement".

The construction side of the same reborrow (2026-11-07, review r3):
`CountLatch::with_count`'s `Stealing` variant still *created* an
`Arc<Registry>` clone per batch — the fetch_add at construction plus the
fetch_sub at latch drop, the very pair the set paths had just lost, paid
once per on-pool hybrid dispatch. The field is now `&'r Registry` (the
same deref-once reborrow and topology argument, threaded through
`hybrid_dispatch`'s `ChunkJob<'r>`). asm on the `sync_vs_rayon` bench
binary: both `hybrid_dispatch` monomorphizations lose the
construction-path `lock inc` (it sat under the `owner.is_some()` branch)
and every Arc-drop `lock dec`; the only inc/dec survivor is the
panic-count machinery present on both sides — the same survivor class as
the SpinLatch round. Expected ≈ 0 (the pair fired once per batch, not per
job); A/B (recompile, layout-trap protocol): criterion nested family, 3
interleaved rounds — every youpipe cell noise (`nested_saturated/100K`
+0.2 %, `nested_single/100K` −0.3 %, the 1K cells inside 14–18 % spreads)
while the `rayon_nested_single/100K` anchor shifted +15.4 % *stable* —
the deterministic recompile-layout signature (rayon executes no youpipe
code; the recorded +31 % class), its drift-cancelled youpipe/rayon ratio
moving −13.6 % in youpipe's favor; horizontal `cpu_balanced`(+`readback`)
@100K–4M, alternating two-process pairs, 3 usable of 5 (two discarded —
co-worker build load inflated one side, caught by the rayon column and
per-pair pairing) — youpipe/rayon-cancelled deltas −4.0…+2.2 %,
mixed-sign, no dominance. Landed as consistency hygiene on the asm
confirmation plus no observed regression (the `503503a` precedent).

A related property now worth stating (it holds in code and explains why the
poster path is RMW-free in the common case): a poster pays an RMW on the JEC
only when its parity is even. A worker's sleepy announcement
(`announce_sleepy` → `increment_jobs_event_counter_if(is_active)`) flips the
parity to even; the next poster's conditional increment
(`increment_jobs_event_counter_if(is_sleepy)`) flips it back to odd. A
fully-awake pool therefore pays **zero** RMWs on every poster path — the JEC
read degenerates to a load, and only the injector's SeqCst fence remains.

### Graceful Shutdown

`ComputePool::Drop` calls `Registry::terminate()`, which decrements a ref-count (`terminate_count`); when the last clone drops (count 1→0) it sets each worker's `terminate` OnceLatch and tickles it awake. Each worker's `wait_until_out_of_work` then drains its remaining local-deque work **and the injector** (a `JobRef` owns its heap box — an unexecuted job is a leak, and a revived pool would run it at a random later point), sets its `stopped` latch, and exits; `Registry::Drop` blocks on every spawned worker's `stopped` before returning. Dropping the last handle therefore waits for every submitted job, not just the running ones — whenever the drop actually joins: pools built through `ComputePool::new` are *parked* in the recycling cache on the last external drop instead (see "Transient pool recycling" below; the cache holds a handle, so `terminate_count` never reaches 0), and only eviction, `clear_cached_pools()`, `new_pinned`, or global-registry teardown run this path. A parked pool's workers stay in the idle loop and still execute every submitted job; only the blocking wait is deferred. Note a submit-job closure that panics aborts the process wherever it executes (`HeapJob::execute`'s `AbortIfPanic` — rayon `spawn` semantics).

### Transient pool recycling (accepted, 2026-09)

`ComputePool::new` parks dropped pools in a process-wide LRU keyed by the clamped worker count (`executor/compute/pool_cache.rs`, capacity 4) instead of joining them; the next `new` of the same size reuses the parked pool for an `Arc` clone + `terminate_count` increment.

Motivation (`pool_reuse` bench, 32C/32T, criterion at 3089274): per-terminal pool build+join costs ~15 µs per worker — 8 workers ≈ 125 µs, `with_oversubscribe(2)`'s 64 workers ≈ 1.2 ms — against 2.7 / 7.8 / 44 µs for the actual fused run on 1K / 10K / 100K cheap-map items: the pool lifecycle was 98 % / 94 % / 80 % of the terminal call. With recycling the `transient_workers8` variants collapse onto `prebuilt_pool8` (2–4 µs overhead per run).

Design decisions:

- The cache holds its own handle per slot; handing a pool out clones it, so external drops park the pool instead of joining — a deliberate, documented semantic change (threads stay alive, idle).
- Idle-timeout reaping rejected: a timer per pool makes thread counts nondeterministic and the "the pool is gone" belief *less* predictable. Instead: bounded capacity + `ComputePool::clear_cached_pools()` explicit join entry. Auditable invariant: at most 4 parked pools exist; everything evicted, cleared, or built through `new_pinned` joins for real.
- `new_pinned` bypasses the cache (pinned workers hold scarce CPU placement); so does the global pool (process-lifetime already).
- Locking: the hit path is a mutex + linear scan of ≤4 entries; pool *construction* happens outside the lock; and every pool drop (eviction, lost build race, clear) happens outside the lock too — dropping the last handle joins worker threads, and a worker can itself be blocked on the cache mutex (a detached job `pool.submit(|| ..nested terminal..)` followed by `drop(pool)`), which would deadlock joiner↔job under the lock.
- Teardown stays asynchronous (see Graceful Shutdown: each worker holds its own registry `Arc`, the last one to exit runs `Registry::Drop`), so `clear_cached_pools()` may return just before the OS threads are gone — tests poll briefly instead of asserting an exact instant.
- A recycled pool keeps the name/affinity it was created with (`yp-pool-<i>`, unpinned for `new`); under the `YOUPIPE_PIN_WORKERS=1` benchmark knob recycling therefore preserves affinity — benign, the knob pins every pool in the process anyway.
