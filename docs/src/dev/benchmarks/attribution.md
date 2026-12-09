# Attribution and Forensics

**Default-policy changes after these tables.** The rounds below are A/B deltas of the tree they name, not today's absolute numbers: rows at `n` below 16K items predate the input-size-aware stage division (2026-12-09). See [README](README.md#default-policy-changes-after-these-tables); the @100K cells most verdicts rest on are cap-inert.

## Data-plane re-attribution at 100K on the sharded terminal (2026-12-09, `ce4a5d7`)

Re-measurement of the "Data-plane probes & true-streaming baseline" below on the current tree (sharded terminal on, `YOUPIPE_BATCH_RECV` at its default cap 64, tx batching `MixedOnly`, `YOUPIPE_CHAIN_FLOOR` irrelevant here — a pure-sync chain without a fence never floors). Shape: the `sharded_term/single_unordered_cheap/100000` row (one `.stage()` forced onto the streaming topology by a dormant cancel token, 32 granted workers, 32 x 8-slot SPSC shards), `hotpath-profile stream-engine 100000 100` (one process per scenario, `HOTPATH_OUTPUT_FORMAT=json-pretty`), two fast-mode draws plus the `foreach`/`ordered`/`expand` scenarios and the two knob comparators. Bare row today: **11.55 ms = 115.5 ns/item** (same-draw bench median, fingerprint `a2eef86`; earlier draws of the same row read 12.1–12.9 ms).

Per-item split (draw A = 1.44 s process / 100 iters = 144 ns/item probed, draw B = 1.38 s / 138 ns; hotpath inflates absolute per-call cost and its `avg x calls` aggregates over-attribute the collector thread by ~17 % against its own 100 %-of-wall drain span, so read shares, not nanoseconds):

| owner | probe | calls/item | avg | share of its thread/wall |
| --- | --- | --- | --- | --- |
| collector: terminal shard claim | `MpscReceiver::try_recv_batch` | 0.252 | 439–462 ns (p50 60 ns, p90 1.3 µs) | **80–81 % of the wall** (the collector thread owns 99 %) |
| collector: anchor park | `MpscReceiver::recv` | 0.004–0.012 | 1.2–4.4 µs | 3.5 % (40 K anchors) … 35 % (116 K anchors), bimodal |
| collector: 0-claim probe | `MpscReceiver::is_disconnected` | 0.126 | 8 ns | 0.7 % |
| feeder: input-ring push | `SyncSender::send` (per-item tail) | 0.846 | 88 ns (p50 10) | 52–54 % of the feeder thread |
| feeder: input-ring batch prefix | `SyncSender::try_send_batch` | 0.016 | 139–151 ns | 1.6 % |
| worker: input claim | `SyncReceiver::try_recv_batch` | 0.506 | 148 ns (p50 80) | 2.4 % of the 32-thread worker budget |
| worker: input anchor | `SyncReceiver::recv` | 0.0052 | 4.35 µs | 1.1 % |
| worker: terminal batch send | `MpscSender::try_send_batch` | 0.506 | 18 ns | 0.2 % |
| worker: terminal blocking send (park) | `MpscSender::send` | 0.190 | 21.9 µs | **90 % of the worker budget** (producers wait on their full shard) |
| pool machinery | `no_work_found`+`sleep`+`find_work`+`steal` | — | — | 1.8 % of the worker budget |

Comparator draws, same binary, runtime knobs on the same shape (100K): `YOUPIPE_SHARDED_TERM=0` (shared MPSC ring) **2.0x** the wall with the claim at 0.605 calls/item x 908 ns (p50 671 ns); `YOUPIPE_BATCH_RECV=0` per-item loops **2.8x** the wall at 1.00 `try_recv`/item x 206 ns. Sink isolation (`stream-engine-foreach`, closure sink): 125 ns/item vs 138–144 — the `Vec` sink is inside the noise of these two processes. Ordered (`stream-engine-ordered`): 156 ns/item, of which `ReorderBuffer::insert_into` 10 ns/call x 1.00 calls/item = 11 % of the drain (matches the recorded 10.2 %). Expand (`stream-engine-expand`, 2n payloads, new scenario): 15.4 ms / 60 iters = **77 ns per output item**, split as claim 80 %, anchor 46 %, feeder 51 % of its thread; its terminal shard is already the `Slots(16)` default, which shows as `MpscSender::send` braking at p50 30 ns instead of 28 µs.

What changed against the 2026-09 baseline (957 ns/item probed, 365 unprobed, 1M items): the collector's `try_recv` went 551 ns p50 → **60 ns p50 / 8-item batched claim** (~5x the per-item delivery cost removed by the sharded + batched terminal), its 33 % anchor share fell to a bimodal 3.5–35 %, the feeder's 901 ns/item `send` (94 % of its thread) became a 0.85-call/item 88 ns tail push (52 %), and the workers' park split moved from 62 % terminal / 36 % input to **90 % terminal / 1 % input** — the producers now wait on their own shard, not on the crowded mid ring. The worker map/claim/deliver loop itself is pipelined below 3 % of the wall.

The pacemaker is the terminal claim's **per-visit fixed cost**: the collector visits every shard per pass and each visit delivers only the shard's 8-slot run (0.25 claim calls/item, half of them the 0-claim that ends the per-shard loop), i.e. ~700 ns per ~8 items. That preamble is NOT the ring walk: the probe wraps the whole wrapper call, which bundles the claim's owed producer wake (`ChannelShared::try_recv_batch` = one ring claim + `senders.fire_n(n)`), and the wake is ~2/3 of it ([re-attribution below](#the-visit-cost-is-the-owed-producer-wake-2026-12-09-6f54d32); the ring walk itself is 1.5 % of the collector thread's cycles). The same draw's `workers2_cpu` control row (identical `cpu_work`, 2-worker pin) reads **2.19 ms vs `single_unordered_cpu`'s 12.13 ms** — per item 21.9 vs 115.5 ns — because two 128-slot shards amortize the same visit over the 64-item claim cap instead of over 8. The per-item transport cost therefore scales with the *granted worker count* (visits/pass), which is what the 2026-12-09 division's `ceil(n / 512)` rule sets: 2 workers at 1K (26.7 µs = 26.7 ns/item, matching the 2-worker 100K cell) but 32 at 100K. Every other dodge (`YOUPIPE_SHARD_DEPTH` Slots(16)/ClaimCap, chain-floor style aggregate lifts) is falsified — the depth tiers hand one racing producer a run the pass then walks past, so the depth cannot be the claim amplifier; the amortization needs fewer visits (fewer producers). A cheaper visit — the contiguous-run claim protocol this round filed as the other reopening condition — is falsified in the same section below (the per-visit cost is the owed unpark, which no claim protocol can remove), so the visit amortization stays bound to the worker count. Filed as todograph `stream-term-visit-amortization` and `stream-division-delivery-cap`; no code lever landed on this round because the one reachable candidate (skipping the redundant guaranteed-empty re-claim after a short claim, ~0.125 calls/item x ~25 ns = ~3 %) sits at the 2 % floor with a latency cost on the non-steady-state paths.

Decision (2026-12-09, closing `stream-division-delivery-cap`): the division stays and the stage pin carries the cheap-stage case. The worker-count curve at a fixed topology (cheap stage: 2 workers 10.7 ns/item vs the 31-grant split's 84 @100K, 12.2 vs 63–110 @10K; ~1 µs/item: 16 workers 66 vs the split's 136, 480 at 2 workers) is in [streaming.md](streaming.md#worker-count-curve-at-a-fixed-topology-and-the-policy-it-decides-2026-12-09); guidance in [tuning.md](../../advanced/tuning.md#worker-budget-across-stages-streaming). The visit amortization (`stream-term-visit-amortization`) was the fork-side substitute for a smaller grant — it is falsified by the measurement below: the crowd's per-item cost is the owed producer unpark, so no cheaper visit exists and the grant is the only lever.

Reproduce (one scenario per process; `taskset -c 1-31` under the machine lock):

```sh
for s in stream-engine stream-engine-foreach stream-engine-ordered; do
  HOTPATH_OUTPUT_FORMAT=json-pretty HOTPATH_OUTPUT_PATH=/tmp/hp-$s.json \
    ./target/release/hotpath-profile $s 100000 100
done
HOTPATH_OUTPUT_FORMAT=json-pretty HOTPATH_OUTPUT_PATH=/tmp/hp-expand.json \
  ./target/release/hotpath-profile stream-engine-expand 100000 60
YOUPIPE_SHARDED_TERM=0 ./target/release/hotpath-profile stream-engine 100000 100
YOUPIPE_BATCH_RECV=0 ./target/release/hotpath-profile stream-engine 100000 100
```

The 100K rows are bimodal: both draws above landed in the fast mode (11.5–12.6 ms); a slow-mode draw is read off the same bench's `shared` arm and never from a single process.

## The visit cost is the owed producer wake (2026-12-09, `6f54d32`)

The section above attributes the 100K sharded terminal to `MpscReceiver::try_recv_batch` (80–81 % of the wall, 0.252 calls/item, half of them 0-claims) and calls the residue a "~700 ns per-visit preamble (stamp walk + cursor store)". One level in, that name is wrong for the measurement's scope: `ShardSet::drain_pass_batched` calls the youpipe wrapper, and `ChannelShared::try_recv_batch` is one ring claim **plus `senders.fire_n(n)`** — the registry pass that wakes the producers whose slots the claim freed. On this topology every shard's producer is parked on its own full 8-slot ring in the steady state (the worker budget reads 90 % inside `MpscSender::send`), so each visit owes exactly one unpark, and the probe's 700 ns is mostly that unpark.

`perf record -F 4000 -g` on `sharded_term/single_unordered_cheap/100000/sharded` (`--no-ab`, `taskset -c 1-31`), reported per frame group on the collector thread that runs `drain_pass` (shares of that thread's cycles; the groups are nested frames, so read them as bands, and ~10 % of the samples stay on unresolved `[k]` addresses):

| frame group | share |
| --- | --- |
| `Thread::unpark` → `futex_wake` syscall, entry/exit glue | 15–16 % |
| kernel wakeup (`wake_up_q`, `try_to_wake_up`, `ttwu_queue_wakelist`, `select_task_rq_fair`, `futex_wake_mark`, `get_futex_key`, IPIs) | 14–18 % (+ the unresolved `[k]` band) |
| `RegistryMulti::_fire_n` (mutex, queue pop, waker state checks) | 2.4 % |
| `pop_batch` + `try_recv_batch` (8 stamp Acquire loads, 8 value moves, ONE `recv` cursor store) | **1.5 %** |
| drain harness (`Vec::push`, `drain_pass` closures) | ~6 % |

Cross-check on the whole process (`perf stat`, 6.4 M items): **1.71 M futex syscalls = 0.267/item**, i.e. one wake + one wait per 8-item visit, and 3.59 s of the process's 6.45 s CPU is system time (reproduced in a second fresh process: 1.71 M / 6.4 M, 3.6 s). The data plane's steady state is the park/wake protocol; the ring ops around it are noise — the MPMC input ring's `pop_batch` (0.506 calls/item, a stamp walk plus a head CAS) is 5.3 % of the process's cycles, while the collector's 0.126 calls/item store-based `pop_batch` is 1.5 % of one thread that itself owns 15 % of them.

Verdict for todograph `stream-term-visit-amortization`: a cheaper visit cannot pay. The claim's cost is one owed `futex_wake` plus its kernel wakeup per shard per pass, not the stamp walk — removing the walk entirely (a contiguous-run claim is only sound on the SPSC ring, whose tail store is the publication; the MPSC ring claims the tail *before* writing the value, so its stamp is the only readiness signal, see [dead-ends.md](../dead-ends.md)) recovers ≤2 % of the collector thread, i.e. well under 1 ns/item of the 115.5 ns/item cell. The visit count itself is the worker-grant question, closed by the division decision above. Probe lesson (same family as the P-6 and bridge-park calibers): `ChannelShared::try_recv_batch`'s guard spans the wake pass, so a `try_recv_batch` probe may never be read as a ring cost — the fork's `pop_batch` needs its own probe (or perf) to carry one.

Reproduce:

```sh
BENCH=./target/release/build/youpipe/*/out/sharded_term-*
perf record -F 4000 -g -o /tmp/hp-sharded.data $BENCH \
  sharded_term/single_unordered_cheap/100000/sharded --no-ab --max-time 10s --quiet
perf report -i /tmp/hp-sharded.data --stdio --comm sharded_term-02 --sort symbol -g none
perf stat -e cycles,syscalls:sys_enter_futex $BENCH \
  sharded_term/single_unordered_cheap/100000/sharded --no-ab --max-time 5s --quiet --json /tmp/sh.json
```

## The per-visit wake count amortizes with the shard depth; the wall does not (2026-12-09)

Follow-up to the section above: one ring-full→empty cycle owes exactly one producer wake and one producer wait, and a cycle carries the shard depth of items, so items-per-wake is the only remaining amortization lever. `perf stat -e syscalls:sys_enter_futex` on `sharded_term/single_unordered_cheap/100000/sharded` (`--no-ab --no-resume --max-time 5s`, one fresh process per depth, `taskset -c 1-31`) reads the expected 1/depth law — 8-deep shards (default, 31 workers): 6.69 M syscalls in a 3.29 s process ≈ **0.26/item**; `YOUPIPE_SHARD_DEPTH=16`: 679 K in 0.81 s ≈ **0.10/item**; `=1` (the `ClaimCap` 64-slot tier): 438 K in 1.29 s ≈ **0.061/item**.

The wall does not follow. Same rows, same process sizes: **12.82 ms** (8-deep), **11.62 ms** (16-deep, −9.4 %), **18.01 ms** (64-deep, +40.4 %) — a 4.3x lower wake count reads 40 % slower, reproducing the 2026-11-08 `ClaimCap` A/B (+43…+53 %) from the syscall side. A same-binary replay interleave (base `YOUPIPE_SHARD_DEPTH=0`, candidate `=16`, `--no-ab --no-resume --precision 2 --min-samples 32 --max-time 20s --confirm-draws 2`, `--track-env YOUPIPE_SHARD_DEPTH`) confirms the direction on the target row: `single_unordered_cheap/100000/sharded` **+31.2 % [±6.0] regressed** (32 pairs) with the inert `shared` arm at −1.6 %, `multi2_cpu/100000/sharded` unchanged (+0.05 %), and `single_unordered_cheap/10000/sharded` −13.5 % (that cell's lift is 12→16 slots, a third of the 100K cell's 8→16). The collector's unpark/kernel-wakeup share is therefore not collectable through the shard depth: the shallow cap's counter-term (it bounds producer runaway and keeps the round-robin pass balanced, see `handoff`'s `SHARD_DEPTH` comment) outweighs the removed wakes. The 100K rows are bimodal, so the single-draw −9.4 % above is not a landing.

Wake-attribution consequences, against the code paths:

- No batched multi-shard wake exists to be had. The parked producer's wake target is `ThinWaker::Blocking(thread::Thread)` (`waker.rs`), fired as `Thread::unpark`, i.e. one `futex_wake` on a per-thread park token; the sharded terminal's one-sender-per-shard contract keeps every producer on its own token. One futex wake cannot release waiters on several tokens, and a shared-address park would be a fork-side protocol change.
- "Wake only a parked producer" is already the `_fire_n` fast path (`waker_registry.rs`): the `MULTI_EMPTY` snapshot returns before the registry lock and before any wake when no waiter is committed. The producer's own wait is a futex on its own thread, off the collector's critical path.
- A producer-side cadence cannot substitute for the wake. The producer's park dwell is one collector pass — 21.9 µs, the measured `MpscSender::send` average, times 1.5 parks per 8-item visit — so a spin budget shorter than a pass misses the free-space event, and one that covers it burns ~2.75 µs of worker core per item against the collector's 115.5 ns/item.

Reproduce:

```sh
BENCH=./target/release/build/youpipe/*/out/sharded_term-*
for d in 0 16 1; do
  YOUPIPE_SHARD_DEPTH=$d perf stat -e syscalls:sys_enter_futex $BENCH \
    sharded_term/single_unordered_cheap/100000/sharded --no-ab --no-resume --max-time 5s --quiet \
    --json /tmp/sh-$d.json
done
YOUPIPE_SHARD_DEPTH=0 $BENCH sharded_term/ --skip heavy --no-ab --no-resume \
  --precision 2 --min-samples 32 --max-time 20s --confirm-draws 2 \
  --track-env YOUPIPE_SHARD_DEPTH --json /tmp/base.json
YOUPIPE_SHARD_DEPTH=0 $BENCH sharded_term/ --skip heavy --no-ab --no-resume \
  --precision 2 --min-samples 32 --max-time 20s --confirm-draws 2 \
  --track-env YOUPIPE_SHARD_DEPTH --compare <fingerprint of /tmp/base.json> \
  --worker-env YOUPIPE_SHARD_DEPTH=16
```

## hotpath instrumentation round (2026-09)

With the `hotpath-profile` binary of `crates/youpipe-bench` (p50 percentiles over `HOTPATH_OUTPUT_FORMAT=json` reports; p50 is the noise-robust statistic, and raw call counts from hotpath are approximate under load because its per-thread batch queue drops events):

- `sync_lightweight` 1M warm: `collect` p50 ≈ 262 µs ≈ 61 GB/s of buffer traffic, so the fused index path is memory-bandwidth-bound at large N; the documented criterion gap at 1M is dominated by the benchmark's own input-rebuild (`warm_clone`) in the timed region, which rayon's borrow-based `par_iter` does not pay.
- 1K `cpu_heavy`: `inject_batch` p50 ≈ 5 µs of a ~32 µs collect. Attributed at the time to worker wake latency (see the rejected cost-adaptive chunk experiment in [scheduler.md](../scheduler.md#dispatch-granularity--cost-adaptive-chunk-counts-tried-rejected)); the later `available_parallelism` find shows most of that wall was syscall overhead that hotpath does not attribute to a function, not wake latency.

## Data-plane probes & true-streaming baseline (2026-09-29)

Follow-up to the stream-engine finding (1M×30 unordered single stage at ~365 ns/item, worker-side pool activity 0.4 %): none of the 72 probes covered the crossfire wrappers in `crates/youpipe/src/handoff/channel.rs`, so producers blocked inside crossfire were invisible. Every wrapper now carries `#[cfg_attr(feature = "hotpath", hotpath::measure(impl_type = ...))]` (feature-gated, zero-cost when off):

- MPMC sync: `SyncSender::{send,try_send}`, `SyncReceiver::{recv,try_recv}`
- MPMC async: `AsyncSender::{send,try_send}`, `AsyncReceiver::{recv,try_recv}`
- MPSC sync: `MpscSender::send`, `MpscReceiver::{recv,try_recv}`
- MPSC async: `MpscAsyncSender::{send,try_send}`, `MpscAsyncReceiver::{recv,try_recv}`

The `SendItem`/`RecvItem`/`AsyncRecvItem` trait impls delegate to these inherent methods, so every call funnels through exactly one probe (no double counting; all `T` monomorphizations aggregate under one label). `hotpath-profile` gained four true-streaming scenarios (dormant cancel token where the chain is pure sync, the `run_stream_engine` trick): `stream-engine-ordered`, `stream-engine-foreach`, `stream-engine-fence` (Chunked 500), `stream-engine-async`. Run one scenario per process invocation: the `HotpathGuard` aggregates function stats over the whole process, so a mixed run merges the per-scenario numbers.

2026-11: two graph-engine scenarios joined them — `graph-fanin-async` (two `source_async` into one `node_async`, the `fanin_async_cheap_graph` shape, crossing one async→sync bridge into the sink) and `graph-chain-async` (the single-input control). First use: the r2-dataplane audit's round-walk attribution (`AsyncReceiver::try_recv` counts per item — the fan-in walk increment over the single-input control measured 0.06 calls/item, killing the ready-bit candidate; readings in [graph.md](graph.md)).

Caliber: attribution only. The per-call guard inflates absolute per-item cost ~2.6× (unordered 1M: 957 ns/item probed vs 365 ns unprobed); compare distributions and ratios, never unprobed wall time. The guard itself is cheap, the same probe reads p50 40 ns on `SyncReceiver::try_recv`, so the 551 ns p50 on `MpscReceiver::try_recv` is channel cost rather than instrumentation. Call counts on the hottest probes undercount ~24 % (hotpath's per-thread batch queue drops events); durations average over sampled calls.

Baseline (32-core, unpinned, release, 1M items; "% wall" sums aggregate thread time, so >100 % means multi-threaded):

| scenario (iters) | ns/item probed | collector drain | inside the collector |
| --- | --- | --- | --- |
| unordered ×30 | 957 | `drain_unordered` 99.9 % | `try_recv` 60 % (p50 551 ns), `recv` anchors 33 % (9.4 M × ~1 µs, burst ≈ 3.2) |
| ordered ×20 | 1 103 | `drain_ordered` 99.9 % | `try_recv` 91 % (p50 972 ns), anchors 4 % (burst ≈ 24) |
| for_each ×20 | 990 | `drain_unordered` 99.9 % | `try_recv` 70 % (p50 712 ns), anchors 25 % — same shape as `.run()` |
| fence ×5 | 1 868 | `drain_unordered` 99.8 % | anchors 94 % (4.2 M × 2.09 µs, burst ≈ 1.2), `try_recv` 1 % |
| async ×10 | 392 | `drain_unordered_async` 99.3 % | anchors 63 % (0.96 M × 2.5 µs), `try_recv` 11 % (p50 20 ns) |

Producer side (worker thread budget ≈ 31 workers × wall):

- Terminal fan-in send: unordered `MpscSender::send` p50 401 ns (fast path) but p90 65 µs / p99 193 µs; workers park inside crossfire for 552 s aggregate = 62 % of the worker budget (ordered: 64 %, avg 32 µs). This is the previously invisible "producer blocked in crossfire".
- Input-side anchor (`SyncReceiver::recv`, waiting for the single feeder): 36 % of the worker budget (avg 34.6 µs). Cross-check: pool activity (`sleep` + `no_work_found` + `find_work` + `steal`) totals ~1.7 s aggregate ≈ 0.2 % of the worker budget, so the "0.4 % worker activity" reading reproduces and the missing ~98 % is now accounted for: ~62 % parked in terminal `send` plus ~36 % parked in input `recv`.
- Feeder: `SyncSender::send` 901 ns avg × 30 M = 94 % of the wall; the single feeder thread is saturated pushing into the 31-thief MPMC ring, a co-bottleneck within ~6 % of the collector's 957 ns/item.
- The fence shape inverts the picture: terminal fan-in uncontended (`MpscSender::send` p50 30 ns), waiting dominates instead. Stage-2 workers block on `SyncReceiver::recv` avg 30.7 µs at chunk boundaries and the collector starves (burst 1.2, anchor 2.09 µs ≈ 94 % of wall). Stop-and-go convoy, a distinct pathology from fan-in.
- The async mixed chain is the healthiest shape (392 ns/item): the async consumers absorb per-item awaits overlapped (10 M `AsyncReceiver::recv` avg 43 µs each, the per-item waker round-trip the burst-drain collector exists to avoid), and the collector's `MpscAsyncReceiver` side is nearly free (try_recv p50 20 ns).

Attribution verdict for the single-stage shape: fan-in contention, cache-line form. The collector's `try_recv` pays ~550–1000 ns/item (~20–40× the 23 ns/item raw MPSC capacity) because 31 senders' ring updates invalidate the line the single collector polls; backpressure pacing (worker parks) is the propagated effect rather than the cause, and a wakeup storm is ruled out (anchors are 1–2 µs waits, pool wakes ≈ 0.2 % of worker budget). This supports relieving the fan-in through per-worker SPSC shards or a burst-recv interface. Caveat: the feeder-side MPMC send (901 ns, 94 % of feeder) sits within ~6 % of the collector's pace, so terminal-channel sharding alone may just move the critical path to the feeder, while a batched recv interface relieves both sides. Ordered mode's +15 % is a higher per-call `try_recv` under bigger bursts rather than reorder cost (invisible, ≤ 6 % residual).

Reproduce:

```sh
for s in stream-engine stream-engine-ordered stream-engine-foreach \
         stream-engine-fence stream-engine-async; do
  HOTPATH_OUTPUT_FORMAT=json-pretty HOTPATH_OUTPUT_PATH=/tmp/$s.json \
    cargo run --release -p youpipe-bench --bin hotpath-profile \
      --features hotpath -- $s 1000000 30
done
```

## Final criterion verdict (2026-09 round, clean 4-pass interleaved A/B)

Baseline = `9b31fb0` (crates.io st3 0.4 / concurrent-queue 2.5) vs the branch (vendored forks + pool-job feeder), median of two passes per side, `taskset 1-31` both sides:

- `stream_pipeline` 1K: ordered −13.5 %, unordered −13.4 %, multi_stage_2 −13.9 % (pool-job feeder + injector backoff)
- `stream_pipeline` 100K: ordered −8.8 %, unordered −6.3 %; with_fence/100K −5.7 %
- sync_lightweight cold/100K −5.3 %; sync_for_each 100K −6.8 %; sync_cpu_heavy sequential/10-100K −1.6…−5.4 %
- everything else (CPU fused vs rayon, unbalanced, io_async, oversubscribe) within ±2 % noise; no regression beyond noise

Methodology notes learned the hard way, worth repeating: (1) a full-group criterion pass has ±10 % inter-run variance on the stream family (each iteration runs a pool-wide wake cascade), so verdicts for that family need isolated alternating runs (`--sample-size 20`, base/new/base/new), which confirm every stream win above; (2) `target/criterion` accumulates `base/`/`change/`/saved-baseline subdirectories from earlier rounds, so a diff script must read only `new/estimates.json` or it silently compares against stale runs (this produced phantom 2–4× "regressions" on the 100K sync benches that vanished on re-measurement).

## Round 2 verdict (2026-09-02: lazy reorder, fence recycling, `push_n`)

Three further optimizations (see [streaming.md](../streaming.md) and the vendored-queue notes in [scheduler.md](../scheduler.md#vendored-scheduler-dependencies-vendor)), A/B'd with isolated alternating runs (3 rounds, median) against the round-1 tip:

- ordered stream 100K **−21.7 %** (lazy slot array: zero allocation, zero init, zero cache traffic for in-order streams), with_fence 100K **−23 %** (batch-allocation recycling); 10K sizes −2…−3 %
- `push_n` segment reservation: cpu_heavy fused dispatch −0.5…−2.6 %, sync_lightweight/try_collect −1…−2 %
- no regression anywhere, including the four 100K fused benches that a full-group pass flagged at +80…+290 %

That last point is a third measurement trap, bigger than both above: the full-group `sync_vs_rayon` pass can collapse the 100K (800 KB-input) benches by 2–3× regardless of code version. The unmodified baseline binary reproduces the same collapse minutes later, and the pure-rayon control bench (`mixed_load/rayon_par_iter`, which shares none of youpipe's code) swings +5.2 % in-group vs +1.2 % isolated. The 1M (8 MB-input) sizes stay clean at ±1 %, so the mechanism is the 800 KB-mmap-regime allocation path interacting with whole-group sequence state, not code. Verdicts for the 100K fused family must come from isolated alternating runs; in-group numbers for that family are meaningless on this machine.

The vendored queue's loom suite also has a runtime trap: without upstream's CI setting `LOOM_MAX_PREEMPTIONS=2`, the `spsc`/`spsc_force` models run for an hour+ without completing; with it the whole suite finishes in seconds.

## Fence forwarders as leased pool jobs (2026-09-28)

The five `FenceLink` spawn sites replaced their per-run `std::thread::spawn` with a leased pool job routed through `StreamCtx::spawn_stage_jobs` (pool mode only; the dedicated-thread fallback keeps the OS thread), and `try_exec`'s lease reservation gained a `fences` term (see [streaming.md](../streaming.md)). Verified with 5-round isolated interleaved A/B (`bench_ab.sh -1`, `stream_pipeline` families, base b2e25e8):

- `with_fence/1K` **1.603 ms → 1.542 ms, −3.8 %** (25/25 dominant, spreads 1.7/2.6 %): the removed thread spawn+join is the ~61 µs/fence fixed cost, matching the 30–80 µs estimate from the feeder-side removal.
- `with_fence/100K` −0.4 % noise: the fixed saving is ~0.03 % of a 209 ms run, invisible by design.
- No-fence regression check (`single_stage_unordered`, `multi_stage_2` at 1K/100K): all noise (±0.4 %, no dominance).

Correctness: without the `fences` term, the shape `stage_with(6) → fence → stage_with(1)` on an 8-thread pool admits feeder + 6 + forwarder + 1 = 9 parking jobs; the injector FIFO pops [feeder, stage-1 ×6, forwarder] onto the 8 workers and the queued stage-2 job wedges the run with every worker parked on a full channel. `test_fence_forwarder_counts_in_parking_lease_no_deadlock` hits the 30 s watchdog without the term and completes (dedicated-thread fallback) with it.

## LLVM folds constant-iteration CPU work (2026-09-07)

A fourth trap, found while chasing the expensive-item regime: the `r = r*7+13` CPU-work kernel is a first-order linear recurrence, which LLVM strength-reduces by folding every 8 iterations into one `imul $0x57f6c1` + `add $0xbe96a0` (7⁸ and 13·(7⁸−1)/6). Runtime iteration counts measure ~0.095 ns/iter rather than the ~1 ns a naive cycle estimate suggests, and when the iteration count is a compile-time constant (the horizontal `cpu_balanced`'s 100, criterion `sync_cpu_heavy`'s same shape) the whole loop collapses to its closed form: ~6 ns/item, far off the "100 iters ≈ 100 ns" the bench comments claimed.

Fairness survives (both frameworks run the same folded kernel), but every absolute load level in those tables is ~16× lighter than documented, and the expensive-item regime (µs–ms per item, where scheduler handoffs matter most) was never exercised by them. Consequences:

- The 1M `cpu_balanced` parity with rayon does not extend upward: at 2M/4M (5-round medians, see [counters.md](counters.md)) rayon pulls ahead +14 %/+12 %, because above 1M the batches leave the cache-resident regime that hides per-item path differences.
- Load-level claims in bench comments must derive from measured ns/iter at the actual iteration count, not from iteration counts.
- Expensive-item benchmarks need runtime iteration counts so LLVM cannot fold them: the criterion `unbalanced` family's `(item, iters)` tuples and the `zstd_shape` group (see [scheduler.md](../scheduler.md) "flat top-level dispatch") are built that way.

## Codegen layout lottery and 32 B function alignment (2026-10-06)

An acceptance bench surfaced the sharpest instance of the layout trap yet: horizontal `cpu_balanced` 100K–4M regressed +29…+40 % against v0.6.0. A same-session interleaved bisect (the rayon and std-threads controls stayed flat, so the environment was clean) pinned the first bad commit to `5e6bd83`, a change touching only async parking code that the sync fused-collect path never executes. The regression was a pure instruction-layout shift under `codegen-units = 1` (plus thin LTO letting a crossfire-only edit reshuffle the bench binary): the hot leaf loops landed on worse addresses.

Mitigation, now permanent in `.cargo/config.toml` under `[target.'cfg(all())']`:

```
rustflags = ["-C", "panic=unwind", "-C", "llvm-args=-align-all-functions=6"]
```

`=5` (32 B) was the value until 2026-11-08; the upgrade to `=6` (64 B) that closes the glue-emission face is recorded at the end of this section.

Precedence note (2026-11): these flags originally sat in `[build] rustflags`, which any target-level rustflags anywhere in the config hierarchy silently voids — this host's `~/.cargo/config.toml` mold section did exactly that, so the mitigation never applied here (symbol census of the bench binary: 1789/3440 functions unaligned to 32 B). `[target.'cfg(all())']` always matches, wins the same precedence race and composes with the host table; after the move the census reads 3431/3440 aligned (the 9 stragglers are linker/PLT shims like `_init`/`_fini`).

With 32-byte function alignment both endpoints measure 1.00x (v0.6.0 vs the campaign tip, 4 interleaved pairs), the bad commit itself measures 1.00x against its parent, and v0.6.0 with the flag is 1.00x vs without, so the grid costs nothing on a lucky layout. Alignment does not fix everything: `cpu_balanced_readback/100K` keeps a ~+7 % wobble that bisects to `98c8d4d` (crossfire-only changes, likewise unreachable from that path) and survives both `align-all-functions=6` and LLVM's JCC branch-target alignment (`-x86-align-branch-boundary=32` plus `-x86-align-branch=fused,jcc,jmp,call,ret,indirect`, tested 2026-10-06, no effect, the flags were not adopted). That residual is most likely heap/page placement of the output buffer the fold reads rather than code layout, and no available compiler flag stabilizes it.

Practical consequences:

- Any cross-commit benchmark comparison must be same-session interleaved and should treat ±10 % on a single sub-case as layout noise until bisected; ±30 % is not the ceiling, +40 % was measured.
- The `~/.cargo/config.toml` host profile (`lto = "thin"` on `bench`) makes the lottery span crates: an edit in `youpipe-crossfire` can shift the fused collect loop that generics monomorphize into the bench binary.
- `codegen-units = 1` alone never killed the lottery; it only made the dice rolls rarer and bigger. Function alignment is what makes the grid stable.
- The flag is repo-local: rustflags do not propagate to downstream crates, and neither does the lottery. A downstream binary's layout is an independent draw driven by its own dependency graph, so a "regression" of this class measured in our bench binary says nothing about theirs, and perf-sensitive downstream A/B comparisons need the same flag in their own `.cargo/config.toml`, where it covers the whole dependency graph.

A fifth face of the lottery (2026-10-18): the same commit compiled in two independent `bench_ab.sh` materializations swings too, because cargo's metadata hash is path-dependent and each materialized worktree path yields a differently-laid-out bench binary. The cancel/fence/async 1K pair family in `sync_fuse` swung ±2–7 % across independent same-commit builds: one session's +4.0 % stable 0/9 "regression" of `cancel_pair_cpu_split/100000` measured −1.2 % in the next session's build of the identical commit, and the tell was non-monotonic (with-shortcut and without-shortcut bins both slow while the merged bin is not, impossible for a semantic effect). Verdicts for that family need same-commit re-materialization cross-checks, not just interleaved rounds.

## 64 B upgrade landed (2026-11-08)

`=5` → `=6` in `.cargo/config.toml`. 32 B pinned function entries but left each start on either phase of the 64 B grid, so an emitted-or-not glue decision (the [5d199e7 class](#v070-release-regression-check-2026-10-23)) could still shift a neighbouring hot loop across a 32 B uop-cache window; 64 B pins every function start mod 64 and closes that class. Landing A/B (recompile protocol, base=`main` 32 B vs side=working tree 64 B; criterion 5 interleaved per-id rounds, horizontal 5 alternating two-binary rounds, taskset 1–31):

| criterion id | 32 B med | 64 B med | Δ | slower |
|---|---|---|---|---|
| sync_lightweight/youpipe_par_map_borrowed/1000000 | 174.4 µs | 173.3 µs | −0.6 % | 14/25 |
| sync_lightweight/rayon_par_iter/1000000 (drift anchor) | 246.5 µs | 247.9 µs | +0.6 % | 10/25 |
| graph_shapes/chain_cheap_graph/1000 | 127.8 µs | 128.2 µs | +0.3 % | 15/25 |
| graph_shapes/chain_cheap_graph/100000 | 8.809 ms | 8.570 ms | −2.7 % | 13/25 |
| graph_shapes/fanout_async_cheap_graph/100000 | 26.46 ms | 26.37 ms | −0.3 % | 15/25 |
| stream_pipeline/single_stage_unordered/100000 | 61.72 µs | 65.71 µs | +6.5 % | 10/25 |

| horizontal scenario/lib/n | 32 B med | 64 B med | Δ | slower |
|---|---|---|---|---|
| cpu_balanced/youpipe/100000 | 0.067 ms | 0.067 ms | +0.2 % | 4/5 |
| cpu_balanced/youpipe/1000000 | 0.494 ms | 0.494 ms | +0.3 % | 3/5 |
| cpu_balanced/rayon/100000 | 0.148 ms | 0.146 ms | −1.2 % | 1/5 |
| cpu_balanced/rayon/1000000 | 0.628 ms | 0.627 ms | −0.1 % | 3/5 |
| cpu_balanced_readback/youpipe/100000 | 0.077 ms | 0.078 ms | +0.9 % | 2/5 |
| cpu_balanced_readback/youpipe/1000000 | 0.658 ms | 0.655 ms | −0.5 % | 1/5 |
| cpu_balanced_readback/rayon/100000 | 0.146 ms | 0.163 ms | +11.5 % | 5/5 |
| cpu_balanced_readback/rayon/1000000 | 0.723 ms | 0.879 ms | +21.6 % | 5/5 |

The `stream_pipeline/single_stage_unordered` +6.5 % reads noise (10/25 dominant, 45 % spread, both sides step 90 µs → 61 µs mid-run — the family's known placement wobble). The lone large flag, horizontal `cpu_balanced_readback/rayon` +21.6 % @1M (+11.5 % @100K, 5/5 both), is **not** a 64 B cost — a same-flag twin-materialization control (each side rebuilt at a second, path-different worktree, 5 alternating rounds per pair) reads it as the 32 B side's lucky draw:

| row (5-round medians) | 32 B n1 | 32 B n2 | 64 B n1 | 64 B n2 |
|---|---|---|---|---|
| cpu_balanced/rayon/1000000 | 0.626 ms | 0.465 ms (−25.6 %, 0/5) | 0.624 ms | 0.627 ms |
| cpu_balanced_readback/rayon/1000000 | 0.722 ms | 0.876 ms (+21.4 %, 5/5) | 0.879 ms | 0.878 ms |

The 32 B pair reproduces the fifth-face materialize band (±26 % on the rayon rows, opposite signs per row — the single-materialization A/B above happened to draw the fast end of `readback` and the typical end of `cpu_balanced`), while both 64 B materializations agree within ±0.5 % there and ±2.4 % across every row. Every youpipe row is flat across all four materializations (cpu_balanced ±0.6 %, readback ±1.3 %): **no systematic loss**, and the finer grid also damps the fifth face — cross-materialization spread on the rayon rows collapses from ±26 % (32 B) to ±2 % (64 B).

Baselines re-rolled: every saved criterion baseline from before this switch is void — discard the first post-switch `change: …` output and re-anchor comparisons from a fresh base. Binary cost: the horizontal bench binary grows 34,035,688 → 34,070,744 bytes (+0.10 %); a `.text` census reads 2331/2338 FUNC symbols 64 B-aligned under `=6` (4 stragglers are linker/PLT shims) vs 1233/2337 under `=5`. The `cpu_balanced_readback/100K` youpipe wobble above is unaffected, as predicted (buffer placement, not code layout).

Settled the same day by double-controlled A/B (solo cherry-pick and main-revert sides agreeing): the injector `is_empty()` advisory gate in `pop_injected_job` costs ~+2.3 % on `mixed_load/youpipe_stream_cpu/1000` and buys nothing measurable elsewhere, and the −8 % first attributed to it was itself a branch-level layout artifact. Kept for now (within the pair-family noise band, and the theory of skipping a locked op on idle passes still holds); revisit when next tuning the injector path.

Resolved 2026-11-08 (todo #44): the gate is **removed**. Same-binary env A/B (`YOUPIPE_INJ_EMPTY_GATE`, `bench_ab.sh -E`, 5 interleaved per-id rounds; 7 on the async1 pair after the one leaning cell): the primary `mixed_load/youpipe_stream_cpu/1000` reads +0.7 % (8/25) — the recompile-era +2.3 % cost does not exist in a same-binary draw, it was a layout artifact of exactly the class this section documents (both sides of the knob A/B pay the same layout, so only the gate's true effect remains, and it is nil). `sharded_term_async/async1_{cheap,cpu}/100000` +0.7/−0.9 % — the cpu cell's ON lean (the same direction as the re-check below) never exceeds noise and shrinks with 7 rounds; `io_async` youpipe rows ±0.6 %; `zstd_shape` youpipe ±1.3 % over two seeds with the rayon anchors flat; horizontal `cpu_balanced` 100K median-of-pair-deltas −0.1 % (individual pairs swing ±12 % in both signs — the family's known placement wobble, not a knob effect) and 1M +0.1 %, rayon columns +0.2/+0.6 %. No cell moves beyond noise in either direction: removal is free, and the idle path loses a branch plus two redundant index loads. Semantic safety of the bare `pop()` on a drained queue (block-boundary snooze windows bounded by the transitioning popper, whose `wait_next` is satisfied because a readable last-slot item happens-after its writer's successor-block install) is recorded at `pop_injected_job`.

## `sharded_term_async` async1 @100K draw band (2026-10-18)

A v0.6.0-vs-0.6.1 full interleaved A/B flagged `async1_cpu/100000` +18.1 % and `async1_ordered_cpu/100000` +11.1 % (0/9 dominant), with `async0_cheap/100000` +6.6 % weaker and all 1K rows inside ±2 %. The flag is a draw artifact of this family (knobs off, the sharded paths are inactive), established by elimination plus two measurements:

- Semantic survey d18f24f..fed26b2: on the default-knob async1 path only e1fa541 (the injector `is_empty` gate) executes new code. 58ec78b adds terminals the bench never calls; cb4c162/7878716/6445f59 are FWD_BATCH/SHARDED_TERM-gated; 97a7457 moves OnceLock readers; c96870a shares an async consumer loop that is byte-identical after monomorphization; 07902f7+8248d1b net to a comment.
- Gate re-check, same binary (temporary local `YOUPIPE_INJ_EMPTY_GATE` patch, 5 per-id rounds): gate ON is the faster side, async1_cpu −6.7 % (21/25), ordered −5.9 % (24/25), both noise-grade. The gate is exonerated and mildly favourable here, so the flagging regression cannot be scheduler-semantic.
- Three-draw band, same session (`base=d18f24f`, `h1=h2=fed26b2`, 5 per-id rounds; medians of round medians, ms):

  | pair @100K        | async1_cpu | async1_ordered_cpu | dominant |
  | ----------------- | ---------- | ------------------ | -------- |
  | base → h1         | +5.9 %     | +8.4 %             | base 21/25, 23/25 (noise) |
  | base → h2         | −3.4 %     | +3.9 %             | 17/25, 9/25 (noise) |
  | h1 → h2 (same commit) | −8.8 % | −4.2 %            | h2 22/25, 22/25 (noise) |

  The same-commit pair swings as much as any cross-commit pair, and no pairing approaches +18 %. (h1 sat mid-round-order throughout the 3-sided interleave; the cpu id showed a fast-first-position pattern there but ordered showed the reverse, and any middle-position penalty only inflates base→h1, the one regression-lean cell.) Round medians per binary span 31.9–38.3 ms (cpu) and 38.5–49.5 ms (ordered); cross-session, the same v0.6.0 commit drew 30.3–31.6 ms in the flagging session and 33.6–36.5 ms in this one.

Verdict: no semantic regression in v0.6.0..0.6.1 on this family; a small (+4–8 %) ordered lean seen across both HEAD draws stays inside the same-commit swing and has no candidate mechanism (the ordered drain is untouched, the window-sizing changes are sharded-gated). Verdicts for `sharded_term_async` @100K need ≥5 rounds and a same-commit re-materialization cross-check; single-pair deltas up to ~+18 % sit inside the family's draw band.

## v0.6.1 release regression check (2026-10-18)

Full-suite interleaved A/B, `v0.6.0` (d18f24f) vs the 0.6.1 tip: 10 criterion targets × 3 rounds × 2 sides (filter-chunked for the 10-min tool cap; every round interleaves both sides, taskset 1-31). Every flag resolved as layout/draw artifact or accepted tradeoff; no semantic regression remains:

- `channel_throughput/std_mpsc_bounded/10000` +71.8 %, and the `expand_heavy` rayon rows +6.6…+14.4 % stable, both control rows on std/rayon code; same-commit re-materialization showed the std row bimodal ±22…143 % and HEAD draws of the rayon rows spanning 1.06→1.13 ms. The youpipe `owned_vec` +7.4 % sits inside the same draw band (130.6→144.4 ms across HEAD draws).
- `sync_fuse` merged/1K pair family +2…+14 %, the documented swing family; same-commit probe read −5.8…+1.9 % with 7–30 % spreads.
- `stream_pipeline/multi_stage_2/1000` +3.2 % dominant; same-commit +1.2 % with a 14 % spread on one side.
- `sharded_term_async/async1_*@100K` +11…18 %, a draw artifact (section above).
- `sync_reduce/youpipe_sum_owned/1000` +3.2 % (+330 ns at the 1K fixed floor, tight spreads both sides, same-commit ±0.5 %): the profile and magnitude match the injector `is_empty` gate's documented fixed cost (kept; see the registry.rs re-check note). Everything ≥10K is noise.
- Real improvements: `sync_filter/youpipe_filter_map` −2…−8 % (dominant), `pool_reuse/transient_*` −3 %, `expand_heavy/push_emit` −3 %, `sync_nested_on_pool` 1K −2 %.

## Collector 0-claim probe + fence staging reuse (2026-10-20)

Two stream-hygiene changes: the collector's 0-claim probe resolves via one `is_disconnected` tx-count load instead of a second `try_recv` ring walk, and `fence_batch_send` reuses a forwarder-owned staging scratch instead of `collect()`-ing a fresh `Vec` per released chunk. Both changes sit behind default-off knobs, so the A/B ran with `YOUPIPE_BATCH_RECV=1 YOUPIPE_FWD_BATCH=1` on both sides (`bench_ab.sh -a base=main -b wt -r 5 --per-id`, targets `async_vs_tokio` + `sharded_term`, env via `-E`); `tokio_spawn_blocking` is the off-data-plane layout control:

| id | base (main) | wt | Δ | verdict |
| --- | --- | --- | --- | --- |
| `stream_pipeline/single_stage_unordered/1000` | 9.78 µs | 9.54 µs | −2.5 % | improvement, 25/25 dominant |
| `stream_pipeline/single_stage_unordered/100000` | 112.3 µs | 118.2 µs | +5.3 % | noise — base bimodal 94–118 µs, wt tight 117.5–119.4 µs |
| `stream_pipeline/single_stage_ordered/1000` | 9.72 µs | 10.76 µs | +10.7 % | noise (10/25, spreads 18 %/12 %) |
| `stream_pipeline/single_stage_ordered/100000` | 117.7 µs | 117.7 µs | −0.0 % | noise |
| `stream_pipeline/with_fence/1000` | 717.7 µs | 711.3 µs | −0.9 % | noise |
| `stream_pipeline/with_fence/100000` | 61.12 ms | 60.41 ms | −1.2 % | noise |
| `sharded_term/single_unordered_cpu/100000` | 21.37 ms | 21.71 ms | +1.6 % | noise |
| `sharded_term/multi2_cpu/100000` | 16.57 ms | 16.56 ms | −0.0 % | noise |
| `sharded_term/workers2_cpu/100000` | 2.63 ms | 2.24 ms | −14.9 % | noise (spreads 17 %/56 %) |
| `tokio_spawn_blocking/spawn_blocking_cpu/1000` (control) | 2.301 ms | 2.299 ms | −0.1 % | noise |

One dominant improvement, the 1K unordered single stage, the shape with the most burst gaps per item (the probe runs once per gap), and zero regressions beyond noise. The predicted magnitude was sub-1 % wall, and the staging reuse (with_fence rows) is indeed invisible at criterion resolution (one k-sized allocation per k items); the value of the pair is consistency across the three batch-claim sites rather than throughput. The `single_stage_unordered/100000` base side is bimodal across rounds (94–118 µs) while the wt side is tight, consistent with dropping the extra empty-ring walk, though 5 rounds do not separate that from draw.

## fire() wake-one accounting (2026-10-21)

`RegistryMulti::fire()` wakes exactly one committed waiter per event and is expressed as `_fire_n(1)`. Code reading says the legacy body was already wake-one on committed queues, so the expected verdict was neutral and the A/B served as the release gate. Same-binary env A/B (temporary `YOUPIPE_FIRE_ALL` knob, deleted with the legacy body after the decision): `bench_ab.sh -a legacy=wt -b wakeone=wt -E … -B channel_bench -B mixed_load -B io_async -B async_vs_tokio -B expand -r 3` (`target/bench-ab/fire-wakeone`).

Zero regressions across all 40+ ids; every crossfire-mediated family (`youpipe_mpsc`/`youpipe_mpmc`, `stream_pipeline`, `io_async`, `expand_heavy`, `mixed_load` youpipe rows) verdicts noise, |Δ| ≤ 6 % with bistable spreads. The only two improvement rows are controls that never touch crossfire (`channel_throughput/crossbeam_bounded/100000` −8.0 %, `mixed_load/tokio_spawn_blocking_cpu/1000` −2.7 %): the session leaned slightly toward the wakeone side, which the drift-detection controls exist to expose. Convoy shapes separately: async1/async2 bistable with medians flipping within noise on both sides (see [streaming.md](../streaming.md) "Async face re-attribution (2026-10-21)").

## Async-chain capacity floor (`YOUPIPE_ASYNC_CHAIN_FLOOR`, 2026-10-22)

The remaining convoy direction, capacity-side decoupling of the async terminal, was resolved by measurement in three steps (all convoy-probe async2 @100K unless noted; "slow" = run > 100 ms, the forensics-calibrated collapsed threshold; fresh process per cell, sides alternating).

Step 1, terminal-only decoupling is falsified. Sizing only the terminal ring at the run's in-flight bound `n` (prototype knob `YOUPIPE_ASYNC_TERM_DECOUPLE`, byte-budget-gated): a 10-process soak read off 22/120 slow runs, on 17/120, so the deep slow mode persists at the same rate and only the medians tighten (on 19.1–20.7 ms vs off 20.5–41.9). The mid/mixed rings re-seed the per-item wake chain without the terminal's help.

Step 2, capacity sweep: ~16K everywhere beats `n`. `--buffer` sweep (4 processes × 12 runs per cell, mean of per-process medians):

| buffer | 256 (default) | 1024 | 4096 | 16384 | 65536 | 100000 (= n) |
| --- | --- | --- | --- | --- | --- | --- |
| mean med (ms) | 36.5 | 20.9 | 19.8 | **19.0** | 19.1 | 23.3 |
| slow runs | 9/48 | 1/48 | 3/48 | **0/48** | 0/48 | 0/48 |

Every ring at ~16K slots removes the slow mode entirely; `buffer = n` is slightly worse than 16K/64K (the bigger eager allocation's cache footprint). Isolation via `--pinbuf 16384` (stage outputs only, feeder and terminal small): 1/48 slow, so the sync-side rings carry most of the effect, and adding the terminal decouple completes it (0/48, 20.9 ms).

Step 3, the floor knob, default-on. The landed policy lifts every unpinned channel an async-tailed chain builds (stage outputs + the feeder ring) to `min(n, 16384)` slots, byte-clamped at 8 MiB per ring; explicit `buffer` pins win verbatim; pure-sync chains are not lifted. Soaks:

| cell | off ("0") | on (unset) |
| --- | --- | --- |
| async2, stage-outputs-only floor (pre-feeder-lift tree) | 30/120 slow | 3/120 slow |
| async2, final policy | 18/120 slow, med 20.5–41.9 ms | **0/120 slow, med 17.7–20.4 ms** |
| async2, final binary release gate (8 proc) | 21/96 slow | 2/96 slow, med 17.7–19.8 ms |
| async1 probe (6 proc) | med 21.8–23.2 ms | med 19.2–21.0 ms |
| async0 probe (6 proc) | med 52.0–67.1 ms | med 35.2–48.9 ms |
| sync2 / single / fence probes | flat both sides (knob inert, no async stage) | same |

Criterion A/B (`bench_ab.sh -E`, 3 interleaved rounds, same binary, off=`"0"` vs on=`"1"`): every async shape improves 9/9 dominant, `sharded_term_async` async0_cheap/100K **−41.8 %**, async1_ordered_cpu/100K **−15.3 %**, async0_cheap/1K −13.6 %, async1_cpu −6.3 %, async1_cheap −5.6 %, the 1K async1 rows −2.2…−2.8 %; `sync_fuse` async_pair_cpu_split/100K **−61.0 %** (the off side collapsed in 2/3 rounds: 49.7/77.5 vs 19.2–19.5 ms tight), merged/1K −22.0 %, split/1K −11.1 %, merged/100K −8.2 %. All pure-sync families noise; the one flag (`fence_pair_cheap_split/100000` +18.2 %) re-tested at 5 rounds reads −7.3 % noise (the documented ±28 % swing family, and a chain the knob cannot touch since `has_async_stage` is false). Final-binary confirmation on the promotion tree (`-E old="0"` vs new-default unset) favors the new default on every async row (old side collapsed 38–69 ms where the new side is tight at 19–23 ms).

The eager-allocation cost of the lift is bounded: 16K slots × 16 B = 256 KB per u64 ring, and the 8 MiB byte budget declines the lift entirely for payloads above ~500 B/slot, where per-item work dwarfs the ~1–2 µs wake RTT that drives the pathology anyway.

## Floor-tier promotion: 16K → 64K (2026-10-25, todo #4 residual)

The final-gate residual (~1 % slow runs, 2/216) was re-measured and the 64K tier decided on the same binary — the knob temporarily accepted an explicit decimal slot count (unset = the 16K tier at the time), so both sides were one build reading `YOUPIPE_ASYNC_CHAIN_FLOOR` per process.

**Slow-run rate (convoy-probe async2 @100K, deep-soak caliber — fresh process per cell, sides alternating with the leading side flipped on even rounds, `taskset 1-31`, 180 processes × 12 back-to-back runs per side = 2160 runs/side):**

| side | slow > 100 ms | mid-tail 50–100 ms | pooled med | pooled mean | proc-med mean |
| --- | --- | --- | --- | --- | --- |
| 16K (unset) | 10/2160 = 0.46 % (Poisson 95 % 0.22–0.85) | 38/2160 | 19.89 ms | 21.42 ms | 19.88 |
| 64K (`=65536`) | **0/2160** (95 % ≤ 0.14) | 1/2160 | 20.31 ms | **20.14 ms** | 20.32 |

The residual reproduces (10 vs 0, Fisher p ≈ 0.001) and 64K eliminates it — including the whole 50–100 ms mid-tail: the slow mode is capacity-graded, not binary. Pooled with the 2026-10-22 gate the 16K rate is 12/2376 = 0.51 %. The 16K fast-mode median is slightly better (19.89 vs 20.31, paired per-proc medians +0.42 ms, sign test p = 4×10⁻⁶) — but the 16K side's own tail costs more than that saves: the pooled mean is −6.0 % at 64K, and per-run-index means favor 64K at 10 of 12 indices.

**Throughput A/B (criterion, `bench_ab.sh -E` same-binary env sides 16k=`1` vs 64k=`65536`, 3 interleaved per-id rounds, `sharded_term_async` + `sync_fuse` async rows):** `async0_cheap/100K` **−30.7 % stable 9/9** (42.68 → 29.57 ms) — the async-only chain's single mixed ring stays backpressure-bound at the 16K floor; every other row noise (async1 family −3.6…+4.3 %, async_pair_cpu ±1 %, and the 1K rows are a pure control: both tiers clamp to `min(n, ·)` = 1000 slots). A 2×2 crossover falsification (both worktree binaries × both env values, interleaved) confirmed the delta follows the env, not the binary (16K-binary: 42.7/32.4 ms, 64K-binary: 43.5/29.8 ms, per floor=16K/64K) — not a code-layout artifact, the trap this caliber exists for.

**Verdict: promoted (`ASYNC_CHAIN_FLOOR_SLOTS = 65536`).** The promotion bar was "median cost within noise": by the criterion verdict caliber (median-of-rounds) every family is noise-or-better and one canonical family wins 30 %; the only median regression is the zero-CPU forensic probe's fast mode (+2.4 %), whose tail-adjusted aggregate still favors 64K and whose medians read flat (19.0 vs 19.1) in the 2026-10-22 sweep session — a corner effect, consistent with the 1 MiB ring recycling through L3 where the 16K tier's 256 KiB stayed inside one core's L2 (unmeasured directly; the cpu-bearing shapes hide it). Memory cost: 4× the eager ring allocation on async chains only (1 MiB vs 256 KiB per lifted ring for u64 slots), still byte-clamped at 8 MiB per ring — the clamp's payload threshold moves from ~512 B to ~128 B/slot, above which the lift declines exactly as before. The knob kept the explicit-tier escape (`=16384` reproduces the old default for the zero-CPU latency corner).

## Fence-family floor extension (`YOUPIPE_CHAIN_FLOOR`, 2026-11-05)

The chain floor's predicate broadened from async-tailed chains to chains containing a `Chunked`-mode fence (`StageSpawn::has_chunked_fence`; `Barrier`-mode fences never lift — nothing overlaps a barrier), and the knob renamed `YOUPIPE_ASYNC_CHAIN_FLOOR` → `YOUPIPE_CHAIN_FLOOR` (0.x, no compat). Motivation, boundary-matrix extension, tier scan and soaks: [streaming-forensics.md](../streaming-forensics.md) "Fence-family floor extension". Criterion A/B (`bench_ab.sh -E off=YOUPIPE_CHAIN_FLOOR=0 on=YOUPIPE_CHAIN_FLOOR=1`, same binary, 5 per-id isolated rounds, 32 cores; the off side sits in the documented collapsed mode under criterion's back-to-back cadence):

| id | off | on | Δ | verdict |
| --- | --- | --- | --- | --- |
| stream_pipeline/with_fence/100000 | 112.6 ms | 24.5 ms | **−78.3 %** | 25/25 dominant |
| sync_fuse/fence_pair_cpu_merged/100000 | 112.5 ms | 21.0 ms | **−81.3 %** | 25/25 stable |
| sync_fuse/fence_pair_cheap_merged/100000 | 109.7 ms | 21.0 ms | **−80.8 %** | 25/25 stable |
| sync_fuse/fence_pair_cpu_split/100000 | 29.7 ms | 7.7 ms | **−74.1 %** | 25/25 stable |
| sync_fuse/fence_pair_cheap_split/100000 | 33.8 ms | 7.8 ms | **−76.9 %** | 25/25 stable |
| sync_fuse/fence_infra/100000 (canary) | 115.2 ms | 39.1 ms | **−66.0 %** | 25/25 |
| sync_fuse/fence_pair_cpu_merged/1000 | 1.249 ms | 867 µs | −30.5 % | 25/25 stable |
| sync_fuse/fence_pair_cheap_merged/1000 | 1.244 ms | 903 µs | −27.4 % | 25/25 stable |
| sync_fuse/fence_infra/1000 | 1.261 ms | 919 µs | −27.2 % | 25/25 stable |
| sync_fuse/fence_pair_cpu_split/1000 | 429.7 µs | 326.8 µs | −23.9 % | 25/25 |
| stream_pipeline/with_fence/1000 | 1.271 ms | 1.021 ms | −19.7 % | 25/25 stable |
| sync_fuse/fence_pair_cheap_split/1000 | 435.6 µs | 353 µs | −19.0 % | 25/25 |
| sync_fuse/cancel_pair_* (4 ids, no-fence control) | — | — | ±1.2 % | noise |
| sharded_term/single_unordered_cpu (both sizes) | — | — | ±0.6 % | noise |

Every fence id improves with full round dominance — including every @1K row, where the floor clamps to `min(n, 65536)` = 1000 slots and even that depth wins (the 1K fence chains run at a ~4×-deeper ring for ~0.5 MB of eager allocation). The no-fence controls confirm the knob does not leak outside the predicate. `fence_infra/100000`'s on-side mid-tail (21–46 ms across rounds) is the coverage-graded residual the soaks describe, not a regression: the off side is uniformly collapsed at 115 ms.

## v0.7.0 release regression check (2026-10-23)

Full-suite interleaved A/B, `v0.6.1` (0ddc9c2) vs the 0.7.0 tip: 11 criterion targets × 3 rounds × 2 sides (graph_shapes has no v0.6.1 counterpart, the engine is new in 0.7.0), taskset 1-31. The 0.7.0 defaults — sharded+batch terminals, the async-chain capacity floor, stream tx batching — show up as real, family-wide improvements: `sync_fuse` cancel/pair families −30…−91 % (async_pair_cpu_split/100K −91.4 %), `sharded_term` −34…−88 % (workers2_cpu/100K −78.5 %), `sharded_term_async` async0/1@100K −23…−42 %, `expand_heavy` fanout rows −44…−51 %, `stream_pipeline/with_fence` −21…−40 %, `channel_throughput/youpipe_mpmc`/`std_mpsc_unbounded` dominant wins. Every flag resolved as artifact; no semantic regression remains:

- `channel_throughput/youpipe_mpsc/10000` +32.2 % stable 0/9 collapsed under per-id isolation (5 rounds: +9.5 %, dominant 5/25; base side bimodal 71 % spread) — the documented placement sensitivity of the channel-throughput group, whose absolute medians also move ~3× between group-pass and per-id modes. Same-commit re-materializations (n1/n2, 5 rounds) sit +6 % apart, covering the residual lean.
- `sync_filter/youpipe_filter_map{,_owned}/1000` +2…+3 %: the control row `sync_reduce/sequential_sum` (pure sequential sum, no youpipe code in the loop) reads −18…−23 % *stable, 25/25* in the same binaries — the sync_vs_rayon bench binary's codegen got a full reshuffle, so the control row invalidates every tight ±3 % verdict from that binary. Per-id recheck of the filter rows: noise.
- `sync_reduce/rayon_sum/10000` +2.5 % (1/9): rayon control row, same layout drift.
- `channel_throughput/std_mpsc_bounded/10000` +77 % noise: the documented bimodal std row (same flag as the v0.6.1 check).

Horizontal rerun (5 interleaved rounds, cores 1–31) initially showed `cpu_balanced` youpipe 100K–4M +20…+40 % — **the one regression the criterion suite is blind to** (its `sync_lightweight/youpipe_par_map_borrowed/1M` twin stayed +0.1 %: different bench binary, different map closure, different layout draw). Interleaved same-session two-binary runs reproduced it; three independent materializations of HEAD agreed within ±1 %, so deterministic, not a draw. Bisect pinned it to 5d199e7 (stream tx batch): the `Vec::extend`-over-`drain` staging in `SendItem::send_batch` emits a panic landing pad that monomorphizes `drop_in_place::<Map<Drain<T>, _>>` per channel item type — three ~112 B glue functions that landed before the fused collect leaf in the single codegen unit and shifted its hot loop by 336 B (≡ 48 mod 64), across a 32 B uop-cache window boundary (disassembly: old and new loops byte-identical modulo the +0x770 shift). A new face of the [layout lottery](#codegen-layout-lottery-and-32-b-function-alignment-2026-10-06) that 32 B function alignment does not cure: glue emission, not function entry alignment, rolled the dice. Fixed by `stage_batch` (handoff/channel.rs): a panic-free pointer-move staging loop (reserve precedes every move) emits no landing pads and no per-type drop glue; `#[inline(never)]` makes the footprint caller-independent. Four independent builds verified flat (±2 %) against the pre-regression level. Structural mitigation landed 2026-11-08: `-align-all-functions=6` (64 B) pins every function start mod 64 and shrinks this whole failure class — the landing A/B and the one-time baseline re-roll are recorded in the [layout-lottery section](#codegen-layout-lottery-and-32-b-function-alignment-2026-10-06).

Final 0.7.0 horizontal: fused CPU, io_async, io_blocking and cpu_unbalanced all reproduce the 0.6.1 readings within ±3 %; the streaming-engine scenarios capture the 0.7.0 gains — mixed_cpu_io/2K −5.5 %, real_doc/4K −3.1 %, real_web/2K −2.2 % vs the v0.6.1 session (data and charts refreshed in [counters.md](counters.md)).

## v0.8.0 release regression check (2026-10-28)

Full-suite interleaved A/B, `v0.7.0` (5ff8f5d) vs the 0.8.0 tip: 12 criterion targets × 3 rounds × 2 sides, taskset 1-31. Improvements dominate: `channel_throughput/youpipe_mpsc/100000` −34.5 % dominant, `sync_cpu_heavy`/`sync_for_each` youpipe rows −23…−33 % stable, `sharded_term_async/async0_cheap/100K` −19.5 %, the whole `graph_shapes` family −4…−6 % stable (move-by-default delivery, collect terminals), `zstd_shape/youpipe_unbalanced/uniform` −4.6 %. Three flags resolved:

- **Waker fire delivery (af1d441 — real, then fixed in-release)**: the waiter-parking families regressed — `sync_fuse` fence-pair split shapes +18…+26 %, `async_pair_cpu_split/100K` +7.9 % stable, `expand_cheap` +3.4 %, `stream_pipeline/with_fence` +3…+5 % — with the no-parking `cancel_pair` control flat. Per-id isolation + bisect pinned all of it to af1d441 (base→pre noise across every other suspect). Falsification sequence: relaxing the SC fence recovered nothing, so the cost sat in the retained CAS-delivery + revalidation legs, not the barrier; the packed-word stamped CAS (`waker.rs`/`waker_registry.rs`, crossfire-waker-designs.md §12.7, local doc) merges those legs into one locked op. Post-fix per-id A/B vs v0.7.0: async −2.7 % (75/25 dominant), expand flat, fence families −4…−6 % vs the three-leg scheme. The residual +20 % on fence-pair convoy shapes persists across two code layouts with instruction counts equal to the pre-af1d441 binaries — the scheduling cost of steal-proof delivery itself (the todo #14 strand fix), accepted and recorded, not chased further.
- **`cpu_unbalanced/5000` +20…+24 % stable**: the `UNBALANCED_OVERSPLIT` 32→64 cheap-side trade-off — the readings match the landing commit's recorded numbers to the percent (todo #2 closure; zstd-shape uniform −4.6 % on the other side of the trade, n=200 arithmetically unchanged, `Workload::Custom`/`Balanced` the escape).
- **`sync_reduce/sequential_sum` +23…+31 %, `sync_filter/sequential` +10 %, `sync_cpu_heavy/sequential` +6.5 %, all stable**: every no-youpipe control row in the `sync_vs_rayon` bench binary, which gained bench code in-range (the try_collect rows) — the documented control-row face of the codegen layout lottery that invalidates tight verdicts from that binary; the rayon/tokio anchors in the untouched binaries stayed ±3 %, and the youpipe rows in the same binary improved. Not a youpipe regression.

Final 0.8.0 horizontal (5 interleaved rounds, cores 1–31): every scenario reproduces the 0.7.0 readings within ±3 % except the recorded oversplit cheap-side row (cpu_unbalanced/10K `Unbalanced` 0.038 → 0.046, default `Balanced` now the leader there); data and charts refreshed in [counters.md](counters.md).

## NT-store attribution (2026-09-25): the ≥2M gap was output RFO

Hypothesis (resolved P0): the collect output buffer is written once and never read (the bench only black-boxes and drops it), so every 64 B line pays a read-for-ownership plus L3 pollution before its DRAM writeback. The fused leaves therefore grew a runtime knob: `YOUPIPE_NT_STORE=1` writes eligible 8-byte outputs with `movnti` streaming stores (x86_64 SSE2 baseline; eligibility is compile-time, the store is a scalar drop-in for the leaf's scalar store loop; `sfence` orders the weak NT stores before every leaf exit, success and unwind, ahead of the completion latch's release). Default off, because a consumer that reads the output right after collect trades a cache hit for a DRAM round-trip.

A/B: horizontal `cpu_balanced`, same binary, two processes alternating (the knob is a process-level `OnceLock`), 6 pairs × `--rounds 2` (forward+reversed internal rounds), `taskset -c 1-31`, pooled medians with per-pair pairing and the rayon column as drift control:

| n | youpipe off→on (ms) | delta | rayon control |
| --- | --- | --- | --- |
| 1K | 0.010 → 0.010 | −1 % | ±0 % |
| 10K | 0.012 → 0.012 | +2 % | ±0 % |
| 100K | 0.053 → 0.048 | +10 % | ±0 % |
| 1M | 0.48 → 0.41 | +15 % | ±0 % |
| 2M | 0.95 → 0.82 | +15 % | ±0 % |
| 4M | 1.91 → 1.57 | +18 % | ±0 % |

Raw JSON under `target/horizontal/nt_ab2/` (not committed). Two methodology notes: (1) the knob treats any value other than "0" as ON, and a first A/B attempt passing `YOUPIPE_NT_STORE=off` enabled NT on both sides and measured +0 % everywhere; (2) two pairs of a prior run were polluted by background build load (rayon control drifted +4–14 %), which only per-pair pairing plus the control column exposed, since pooled medians alone would have read it as a win/loss.

Read-back follow-up (same day, same caliber): the feared consumer penalty did not materialize. New horizontal shape `cpu_balanced_readback`, the same `cpu_work(x, 100)` load, but after `collect()` the consumer folds the whole output `Vec` inside the timed region (write-then-immediately-read, the exact shape the default-off was guarding against). Same-binary two-process A/B, 5 alternating pairs × `--rounds 2`, `taskset 1-31`, per-pair pairing, rayon column as drift control, and the write-once `cpu_balanced` re-run in the same session (gain holds):

| n | write-once off→on (ms) | delta | read-back off→on (ms) | delta | rayon control (w / r) |
| --- | --- | --- | --- | --- | --- |
| 100K | 0.052 → 0.047 | +9.3 % | 0.081 → 0.072 | +11.5 % | +0.7 % / +0.5 % |
| 1M | 0.486 → 0.419 | +12.3 % | 0.656 → 0.580 | +11.6 % | ±0 % / −0.3 % |
| 2M | 0.962 → 0.830 | +13.6 % | 1.281 → 1.109 | +13.3 % | −0.3 % / −0.5 % |
| 4M | 1.947 → 1.612 | +17.8 % | 2.569 → 2.192 | +14.8 % | −0.1 % / +0.2 % |

Raw JSON under `target/horizontal/nt_readback_ab/` (not committed). Mechanism: the consumer's re-read is a sequential, prefetch-friendly sweep, while the RFO elimination pays off during the 31-thread parallel phase, and the asymmetry holds at every measured size ≥ 100K.

Default-tier decision (closed 2026-09): NT wins both consumer shapes, so the knob graduated from opt-in to an auto tier. `nt_store_enabled` resolves per whole-batch output size (a leaf only sees its chunk), ≥ 8 MiB → NT, threaded down as a leaf `bool`. Env became a tri-state: unset = auto, `"0"` = force off, `"1"` = force on, any other value panics (the `=off` trap above is now a loud failure). 8 MiB rather than 800 KB: the sub-threshold gains (+9–11 % at 100K) shrink toward the ±2 % noise floor where the balance gets machine-dependent, and known write-once shapes below the threshold can force it on. The remaining occupancy deficit (~1–4 pt) remains open.

## NT auto-tier boundary: the @1M cell sat below the gate (2026-11-05), reverted (2026-11-06): NT@1M is machine-state gated

Established fact (two independent reruns, 2026-09 and 2026-10-28, [counters.md](counters.md)): horizontal `cpu_balanced` @1M is the only regime where rayon led (+6 %, 0.494 vs 0.465 ms median in the last rerun) while youpipe holds 1K–100K (−57…−79 %) and 2M/4M (−2…−6 %). Cause found by reading the gate, then proven causally: `NT_AUTO_MIN_BYTES` was 8 MiB (8,388,608 B), but the horizontal batch is decimal 1M × 8 B = 8,000,000 B — 4.6 % under the gate — so @1M alone ran plain RFO output stores while 2M/4M took NT. The docs even stated the gate as "8 MiB (1 M items)": intent and implementation disagreed by the decimal/binary gap. Chunking ruled out by code reading first: 1M and 2M both take the large-batch hybrid path (`Workload::Balanced` → oversplit 4, `num_chunks = num_threads`, `chunk_splits > 0`; only the per-chunk tree gains one level), no 1M-specific geometry exists.

Session note: this session's machine state was slow (rayon @1M 0.63 ms vs the October rerun's 0.465), and in it youpipe led @1M even with NT off (write-once 0.502 vs 0.618 ms, 5 interleaved rounds) — exactly the documented drift shape (the fixed µs-scale deficit looms when compute is fast), so the October fast state is where the missing NT tier bit. The causal knob verdict below is state-robust either way.

Same-binary env A/B (`YOUPIPE_NT_STORE` unset=auto vs `"1"`, horizontal `cpu_balanced` isolated per n, alternating two-process pairs, leading side flipped on even pairs, `--rounds 2`, `taskset -c 1-31`, rayon column = drift control):

| shape @n | auto | nt-on | Δ | dominant | rayon control |
| --- | --- | --- | --- | --- | --- |
| cpu_balanced @1M | 0.4753 ms | 0.4143 ms | **−12.85 %** | 7/8 | +0.15 % |
| cpu_balanced_readback @1M | 0.6587 ms | 0.5732 ms | **−12.98 %** | 7/8 | −0.12 % |
| cpu_balanced @2M (control) | 0.8053 ms | 0.8035 ms | −0.23 % | 4/4 (noise) | −0.27 % |
| cpu_balanced_readback @2M | 1.1132 ms | 1.1073 ms | −0.53 % | 4/4 (noise) | −0.23 % |
| cpu_balanced @100K (info) | 0.0521 ms | 0.0474 ms | −8.99 % | 4/4 | +1.99 % |
| cpu_balanced_readback @100K | 0.0795 ms | 0.0743 ms | −6.55 % | 4/4 | +0.78 % |

@2M the knob is inert (auto already selects NT) and reads noise — the sanity anchor. The −12.9 % causal delta covers the October +6 % deficit with margin in either machine state.

Occupancy re-check @1M (same protocol, `YOUPIPE_SPIN_ROUNDS=2048 YOUPIPE_YIELD_ROUNDS=2048`, NT left at default): write-once −11.6 % (5/6 dominant) but `cpu_balanced_readback` **+14.5 %** — the keep-warm window makes the 31 workers spin through the consumer's serial post-collect fold, so window-widening stays a non-landing trade (matches the 2026-09 causal check and the `ROUNDS_SPIN` history); the structural answer remains opt-in pinning (`ComputePool::new_pinned`).

Landed: `NT_AUTO_MIN_BYTES` 8 MiB → 8 MB decimal (`8_000_000`), so the decimal-1M-item u64 batch crosses the gate exactly as the docs always stated. Cells that change behavior: whole-batch outputs in [8,000,000, 8,388,608) B — nothing else; 100K (0.8 MB) stays below the gate on a bit-identical path, protecting the strongest cell (its sub-gate NT win, −9 % this session / +9–11 % in 2026-09, stays available via `YOUPIPE_NT_STORE=1`). Post-landing cross-binary confirm (old-gate binary vs new-gate binary, both env-clean, 6 pairs @1M): write-once **−11.14 % (6/6)**, readback **−9.40 % (5/6)**, rayon controls +1.5 %/±0.0 %; the @2M/@100K unchanged-path controls swung −1…−6 % on both libraries (draw/drift, dominance ≤ 2/3), i.e. no cell regression beyond the documented band.

Reverted next day (2026-11-06, release-regression round `target/relbench-report.md` §3.1): the 8 MB gate put every decimal-1M fused-collect bench on NT, and the day's **fast** machine state (off-side @1M ≈ 176 µs, 2.7× faster than the slow state above) flipped the sign hard. Same-binary knob A/B (`YOUPIPE_NT_STORE` 0 vs 1, tip 3dcdb78, 5 interleaved per-id rounds, rayon/sequential controls ±0.3 %): NT-on **+39.0…+42.6 %** write-once (`sync_lightweight/*`, `sync_lightweight_input_materialize/*`), **+106.7 %** read-back (`sync_reduce/youpipe_collect_sum_borrowed`), **+109…+133 %** on the per-id-isolated materialize/owned-cold cells — all 0/25 dominant, and the tip side of the cross-commit v0.8.0-vs-tip A/B reproduced the same numbers (tip == NT-on, base == NT-off, causally clean). @4M (32 MB) the same knob read **−25.6 %** (25/25), consistent with the always-on regime. The session above was the slow state, this one the fast state: **NT@1M is machine-state gated** — an 8 MB output still sits inside the 32 MB L3, so once RFO is cheap the NT DRAM round-trip dominates, while a slow memory state pays enough RFO to cover even the read-back shape. The fast-state loss (39–133 %) is 3–10× the slow-state win (12.9 %), and the fast state is at least as common (2026-10-28 rerun, 2026-11-06 both fast), so the gate returned to **8 MiB** and the decimal-1M cell stays on plain RFO stores; the slow-state @1M rayon edge (+6 %, October) is the accepted old deficit. Verdict for the horizontal table: `cpu_balanced` @1M will show the pre-0.9.0 shape again (fast state: youpipe leads on `sync_lightweight`-style reads, horizontal's own cell may sit near rayon).

## Attributing the 2M/4M fused-collect gap (2026-09-25)

Single-shape single-library runs of the horizontal binary itself (`--libs X --batches N`, taskset 1-31, A-B-A-B interleaved; iteration counts from the JSON `iters` field normalize whole-process `perf stat`). Machine: 16 physical / 32 SMT threads, 32 MB shared L3 + 32 × 1 MB L2.

Wall caliber the attribution targets: 2M youpipe 1.011 / rayon 0.928 ms (+9.0 %), 4M 2.003 / 1.784 ms (+12.3 %) in the morning session; a parallel same-binary session (alignment A/B) measured +13…+14 % @ 2M and +12 % @ 4M. Later the same day both sides drifted +25 % absolute with the gap compressed to +1…+3.5 %: the youpipe deficit is a fixed µs-scale per-iteration cost, so it looms large exactly when compute is fast (see the session-drift note in [counters.md](counters.md)). Counter ratios below are from that drifted session and are frequency-robust.

| per-iteration counter (2M / 4M) | youpipe / rayon | verdict |
| --- | --- | --- |
| cycles | 0.86 / 0.90 | youpipe burns fewer core-cycles |
| instructions | 0.96 / 0.96 | same work, youpipe slightly leaner |
| L1D-miss → L2 accesses (`l2_cache_req_stat.dc_access_in_l2`) | 1.00 / 0.97 | parity |
| store RFOs into L2 (`l2_request_g1.change_to_x`) | 0.94 / 0.78 | parity or better |
| demand DRAM fills (`ls_dmnd_fills_from_sys.dram_io_near+far`) | 0.53 / 0.73 | both trivial, see below |
| L1D TLB misses hitting L2 (`ls_l1_d_tlb_miss.all_l2_miss`) | 0.44 / 0.55 | parity or better |
| task-clock (busy CPUs of 31, 2M) | **26.7 vs 30.7** | **the gap** |
| context-switches / iteration (2M) | **99–102 vs 13–19** | park/wake churn |
| cpu-migrations / iteration (2M) | **7.6–8.0 vs 0.5** | parked workers land on cold cores |
| page-faults / iteration | 42.5 vs 43.2 | allocator parity |

Falsified premise, "≥ 32 MB leaves the cache-resident regime": demand DRAM fills measure 2–9 K lines per iteration against 256 K/512 K lines touched (≤ 1.7 %). The 64 MB combined L2+L3 hierarchy absorbs the whole 32–64 MB R+W working set in the bench's steady state on this machine, for both libraries. Chunk-boundary alignment indeed cannot move the gap (`YOUPIPE_ALIGN_CHUNKS` A/B ±0.3 %, falsified). The NT-store prediction was wrong and corrected the same day by the causal same-binary A/B (NT-store attribution above): +15–18 % wall at 1–4M, gap reversed. The NT "no improvement" observed during this attribution session was the invalid both-sides-on round (the knob treats any value other than "0" as ON, and the off side had passed the literal string "off"). Lesson: core-side counter parity (demand fills, L2 RFO counts) does not capture the store path's ownership/writeback latency that NT bypasses, and a same-binary causal knob outranks counter-based exclusion.

Occupancy deficit, a real but secondary component: `perf record` (999 Hz, dwarf) shows 94.3 % of youpipe's on-core samples in `par_index_rec_by_ref` (the leaf loop; the scheduler, injector, and latch never reach 0.2 %), versus rayon's 90.2 % in its `bridge` leaf plus ~4.4 % in `join_context`/`with_handle` spinning. youpipe executes its slightly fewer instructions with fewer total core-cycles yet finishes later: the missing time is spent halted. Idle workers exhaust the 32-spin + 32-yield round window and condvar-park; waking them costs futex latencies and lands them on migrated cores, ~4 of 31 CPUs' worth of average occupancy per iteration. That matches the +12–15 % wall-gap shape and initially read as the whole gap. The NT-store A/B showed the store path dominates (~13 pt), occupancy is worth a measured 1–4 pt on top (causal spin-knob check below), and the two partially overlap (NT shortens leaf duration, which also shortens the straggler tail that wake latency gates). Rayon avoids the loss by never parking mid-iteration, burning +11–16 % more cycles (spin) per iteration than youpipe.

Causal check (same-binary knob A/B): `YOUPIPE_SPIN_ROUNDS=2048 YOUPIPE_YIELD_ROUNDS=2048` (workers stay hot across the inter-iteration gap) improves youpipe at every shape, 1M −7.5 % → −11.9 %, 2M −2.3 % → −5.8 %, 4M +3.5 % → +2.3 % vs rayon. This confirms park/wake as a real cost and also that it is only worth 1.2–4.4 pt of the ~13 pt gap in that session. Widening the window indiscriminately burns idle CPU (the `ROUNDS_SPIN` history), so the lever is structural, not window policy: keeping workers warm resolved to opt-in core pinning, and shaving the tail chunk was later tried and falsified ("Tail oversplit of the final segment" below). Status (2026-09-26): the keep-warm side is resolved by opt-in core pinning (`ComputePool::new_pinned`, −5.1…−7.2 % on this exact caliber, no burn; see [scheduler.md](../scheduler.md) "Worker affinity"), and re-measuring the gap under the NT-store auto default found it collapsed: 1M +0.6 %, 2M +1.5 %, 4M −6.8 % (7 interleaved rounds, taskset 1-31).

Harness note: attribution initially used a standalone runner (`youpipe-bench`'s `horizontal-counters`, same workload); its wall times proved layout-lottery-bound (youpipe 0.94–1.31 ms across binaries, rayon 0.87–1.13 ms, consistent with the documented ±30 % code-layout noise), and a per-iteration console write in its timing loop widened the inter-iteration gap enough to triple youpipe's context switches (+30 % wall). Both pitfalls are documented in the runner's source, and all conclusive numbers above come from the layout-canonical horizontal binary.

## Tail oversplit of the final segment (2026-10-26, todo #3): falsified

The sanctioned todo #3 direction — finer-grained oversplit of the final batch segment, dynamic, no runtime cost estimation. Mechanism (prototype knob `YOUPIPE_TAIL_OVERSPLIT=<denom>x<mult>`, default off, reverted after the verdict): the hybrid dispatcher keeps its coarse prefix at exactly `num_threads` top-level chunks (bit-identical ramp) and re-splits the last `n/denom` items into `num_threads * mult` single-leaf fine chunks injected behind the coarse chunks. The tail becomes an injector-resident work pool: leftover injector chunks persist until popped (the latecomer-slack lesson), each pop resets the popper's idle backoff, and a late-waking worker's largest possible grab shrinks from a full coarse chunk to one fine chunk. Guards: `Workload::Balanced` only, large-batch regime only (`n / num_threads > LOW_OVERSPLIT_ITEMS_PER_THREAD`); the geometry (bounds + inverse) shared by `hybrid_dispatch` and the reduce `ChunkSlots` so chunk→slot mapping cannot drift.

Protocol (NT-store caliber): one binary, two processes alternating per pair (leading side flipped on even pairs), horizontal `cpu_balanced` isolated per `n`, `--rounds 2` per process (internal forward+reversed order), `taskset -c 1-31`, per-pair pairing with the rayon column as drift control. Verdicts below are median-of-pair-deltas with dominance.

Round 1, `8x4` (tail 1/8, 124 fine chunks on 31 workers ⇒ 4 fine transitions/worker; quantum 2016 items @2M ≈ 25 µs), 8 pairs (4 @100K), fast machine state (off side 0.815 ms @2M):

| shape @n | youpipe off→on | delta | dominant | rayon control |
| --- | --- | --- | --- | --- |
| cpu_balanced @100K | 0.052 → 0.061 ms | **+17.4 %** | 0/4 | −0.5 % |
| cpu_balanced @1M | 0.479 → 0.499 ms | **+4.5 %** | 0/8 | +0.0 % |
| cpu_balanced @2M | 0.815 → 0.798 ms | **−2.2 %** | **8/8** | −0.2 % |
| cpu_balanced @4M | 1.584 → 1.580 ms | −0.3 % | 6/8 | −0.1 % |
| readback @1M/2M/4M | — | +1.6 / −0.3 / −0.3 % | 0/8, 4/8, 4/8 | flat |

Round 3 reproduced the *whole grid* hours later under a degraded machine state (off side 1.136 ms @2M, +39 %, with rayon flat at 0.84 — the park/wake path itself slowed): every cell read noise — 2M **+0.15 % (2/8)**, 1M −0.3 % (5/8), 4M +0.2 % (3/7), readback all noise. The one dominant win does not survive the machine state; the 1M regression does not either.

Shape scans in the slow state (5 pairs each): `8x2` (2 transitions/worker, 4032-item quantum @2M) and `8x1` (1 transition, 8064) read exactly 0.0 at 1M/2M/4M — between "free" (1 transition/worker) and the fast-state winner (4 transitions, 25 µs quantum) the middle shapes collect nothing. `4x4 @2M` (the winner's quantum, 2× tail budget) read +0.5 % (3/8).

Verdict: falsified, reverted. The occupancy residual is collectable only as a knife's-edge combination — fine quantum ≈ 25 µs, ~4 tail transitions per worker, and a fast-state park/wake path — so no static shape is stable across machine states, and gating the shape on measured state is the twice-falsified cost-EMA family. The per-transition overhead is real and steep on small quanta (100-item fine chunks cost +17 % @100K). What stands from todo #3 remains the landed pair: NT-store auto and opt-in pinning; the default-path residual (≈1.5 pt @2M) is accepted.

Two methodology notes: (1) the horizontal runner's `--scenarios` filter is substring match — `cpu_balanced` also selects `cpu_balanced_readback`, so a reduce keyed only on `(n, lib)` silently reports the readback rows (the first pass of round 1 did exactly that and inverted the size profile; key on scenario). (2) Same-binary knob A/Bs on this family must record the off-side absolute: a youpipe-specific +39 % state drift with the rayon control flat is what unmasked the state gating here — deltas alone would have read "round 1 win, round 3 noise" with no cause.

## Pool spin-budget port A/B (2026-11-06, todo #35): left opt-in

`YOUPIPE_POOL_SPIN_BUDGET` (the adaptive pre-park spin window ported onto the pool idle loop; mechanism and verdict in [scheduler.md](../scheduler.md) "Adaptive pre-park spin window") ran its promotion gate grid on the NT caliber: same binary (d383a6d), two processes per pair distinguished only by the env knob, 6 alternating pairs per (window, n), `--rounds 2`, `taskset -c 1-31`, per-pair pairing, the rayon and std-threads columns as drift controls (both flat within ±1 % throughout; off-side absolutes match the recorded NT-era values — fast machine state).

| shape @n | off (ms) | Δ @25 µs | Δ @50 µs | Δ @100 µs | dom (25/50/100) |
| --- | --- | --- | --- | --- | --- |
| cpu_balanced @100K | 0.051 | +9.6 % | +10.7 % | +18.3 % | 0/6 · 0/6 · 0/6 |
| cpu_balanced @1M | 0.40 | +5.6 % | +11.1 % | +6.8 % | 2/6 · 0/6 · 0/6 |
| cpu_balanced @2M | 0.80 | +1.6 % | +5.4 % | +9.4 % | 0/6 · 0/6 · 0/6 |
| cpu_balanced @4M | 1.56 | +0.4 % | +2.1 % | +5.5 % | 2/6 · 0/6 · 0/6 |
| cpu_balanced_readback @100K | 0.078 | +3.7 % | +2.2 % | +4.8 % | 0/6 · 2/6 · 0/6 |
| cpu_balanced_readback @1M | 0.57 | −0.9 % | +4.5 % | +11.6 % | 4/6 · 0/6 · 0/6 |
| cpu_balanced_readback @2M | 1.11 | −0.1 % | +0.1 % | +5.1 % | 4/6 · 3/6 · 0/6 |
| cpu_balanced_readback @4M | 2.24 | +0.2 % | −0.5 % | +0.5 % | 2/6 · 4/6 · 3/6 |

Δ = median of per-pair deltas (on − off)/off; dom = pairs where the on side is faster. Readings: the regression is window-monotone on the batch cadence — no window in {25, 50, 100} µs wins any size, and 25 µs already regresses @100K/+9.6 % and @1M/+5.6 %, so the direction cannot be rescued by shrinking the window further. The readback trap closes only at 25 µs (flat-or-noise @1M–4M) and reopens with the window (+11.6 % @1M at 100 µs): the park-latency decay works exactly as designed, but the benefit side — covering the inter-batch gap without parking — does not collect the causal 2048/2048 win, which came from never parking through an ms-scale batch sequence, out of reach of a ≤100 µs window. The only winners are the criterion tight-loop µs-batch cells (`sync_cpu_heavy`/`sync_for_each`/`mixed_load` @1K, −18…−22 %, 25/25 dominant; the same ids regress at 100K) — the sub-100 µs-gap class. Verdict per the design's pattern: leave opt-in, default off.

Raw JSON under `target/horizontal/g-bench35/` (not committed).

## Keep-warm declaration A/B (2026-11-07, todo #40): API landed

`ComputePool::keep_warm()` — the caller-declared scoped guard riding the landed C2 window machinery (mechanism, precedence resolver and readings: [scheduler.md](../scheduler.md) "Caller-declared keep-warm") — ran its gate grid as same-binary env A/B: both sides are snapshots of the same working tree, distinguished only by `YOUPIPE_KEEPWARM_HINT=on`, which toggles a declaration the bench driver holds across the timed loop (the guard code is exactly what a user writes; the env exists so scheduler-class A/Bs keep the no-recompile rule, `bench_ab.sh -E`). Declaration sites: only the three tight-gap 1K cells (`benches/common/mod.rs::keep_warm_hint`); every other cell runs with the env on and *no* declaration — that is the scoping control itself (a leak of the declaration into those loops would reproduce the knob's losses below).

**Main gate** (`bench_ab.sh --per-id -r 5`, taskset 1-31; bar median ≤ −10 % with ≥ 20/25 dominant — parity expected, the machinery is identical to the knob's):

| id @1K | off | Δ on | dom |
| --- | --- | --- | --- |
| `sync_cpu_heavy/youpipe_par_map` | 9.33 µs | **−19.0 %** | 25/25 |
| `sync_for_each/youpipe_cpu_heavy` | 9.12 µs | **−18.8 %** | 25/25 |
| `mixed_load/youpipe_stream_cpu` | 9.12 µs | **−19.1 %** | 25/25 |

C2 knob references: −18.5 / −17.9 / −21.6 %. Parity confirmed; no arming-path shortfall.

**No-regression** (same protocol; C2 knob references in parens):

| cell | Δ on | C2 knob |
| --- | --- | --- |
| `youpipe_par_map/100K` | −0.4 % noise (18/25) | (+12.2 %) |
| `youpipe_cpu_heavy/100K` | −0.1 % noise (13/25) | (noise) |
| `youpipe_stream_cpu/100K` | +0.3 % noise (12/25) | (+40.6 %) |
| `zstd_shape/heavy_tail` n=2000, seeds s1–s5 | −0.8…+0.3 % seed-medians | (−0.6…+0.8 %) |
| horizontal `cpu_balanced` @100K/1M/2M/4M | −0.4/−0.1/−0.5/+0.8 % (6 pairs, rayon ctrl ±0.3 %) | (+9.6…+18.3 % @100 µs) |
| horizontal `cpu_balanced_readback` @100K/1M/2M/4M | +0.1/−0.3/+0.7/−0.3 % | (+4.8…+11.6 %) |
| idle burn, guard LEAKED after 3×2M batches | 0.64 ms / 10 s idle (baseline 1.03 ms) | (0.03–0.67 ms) |

The @100K and horizontal cells are the knob's loss class: with the declaration correctly absent they read dead flat, which is the guard-scope correctness check (the harness declares only around the tight-gap cells; a mis-scoped declaration would have reproduced the parenthesized losses). Horizontal protocol: standalone runner, 6 alternating pairs (lead flipped), `--rounds 2`, `taskset 1-31`, per-pair pairing keyed on (scenario, lib, n) — the `--scenarios cpu_balanced` substring selects readback too, so the reduce keys on scenario. Idle-burn probe: `examples/keep_warm_idle_burn.rs` (getrusage whole-process utime+stime over a 10 s idle window; the probe's RUsage struct must be full-size — getrusage writes all 144 bytes and a 2-timeval stub lets it smash the stack).

Methodology notes: (1) a criterion id filter like `youpipe_par_map/1000` is an unanchored regex — it also matches `/100000`; the main-gate runs therefore measured both sizes in one process (harmless here, and it delivered the @100K control cells for free, but per-id isolation claims need explicit trailing anchors). (2) `cargo test --release` fails `profile_guard::debug_assertions_are_active` by construction (release has no debug-assertions; the guard targets the dev-test profile) — the release gate is `perf/verify/full.sh`'s stage set, not a bare `--release` run.

Raw data: `target/bench-ab/g-kw40-gate/`, `target/bench-ab/g-kw40-noreg/`, `target/horizontal/g-kw40/` (not committed).

## v0.8.0 → 0.9.0 pending regression flags, re-verified (2026-11-06): both do not reproduce as stable

The release round (`target/relbench-report.md` §3.2/§3.3) left two flags pending. Both were re-tested per-id isolated (5 interleaved rounds, taskset 1-31, fresh worktrees per outdir); raw tables under `target/bench-ab/g-rel-expand/`, `g-rel-chain/`, `g-rel-chain-e7/`, `g-rel-chain-post/` (not committed).

`expand_heavy/ordered_push_fanout=64/10000` +19.5 % (1/9, group-pass): the per-id re-test read **−0.1 % (15/25)** — med 2.524 vs 2.520 ms, spread 4.0/1.8 %. The original flag was a group-pass draw on a high-spread id (9.6/11.2 %); no bisect warranted, `be45734`/`3b27b36` exonerated by absence of effect.

`graph_shapes/chain_cpu_stream/1000` +2.8 % stable (0/9, group-pass), layout-lottery vs `e7d25e0` candidates:

| comparison (same outdir, 5 rounds per-id) | Δ% | dom | verdict |
| --- | --- | --- | --- |
| same-commit dual binary (two independently compiled `3dcdb78` worktrees, distinct md5) | +0.2 | 3/9 | tight — rematerialization lottery falsified |
| `v0.8.0` → `dde6387` (`e7d25e0^`) | +0.1 | 11/25 | noise — pre state clean |
| `dde6387` → `e7d25e0` (async mux) | +1.2 | 10/25 | noise — largest single segment, right direction |
| `e7d25e0` → `3dcdb78` (contains `3b90b78`'s new graph bench ids) | +0.7 | 5/25 | noise — in-range binary reshuffle falsified as a stable source |

No segment reproduces the +2.8 % stable; the recoverable signal is a ≤ ~2 % cumulative headwind concentrated at `e7d25e0` (async-stage mux adds an edge of cost to this sync-shaped async chain), stacked with un-reproducible remainder from the original group-pass session. Accepted: the same commit family lands −10…−56 % on chain/diamond graph and async rows, and chasing a non-stable +1.2 % would put those at risk. Revisit only if a future release A/B re-flags this id stable.

Methodology notes: (1) a per-id filter must use the id form criterion actually matches — `BenchmarkId` function names keep their embedded `/` (`expand_heavy/ordered_push/fanout=64`); the `_`-joined form in compare.py tables is criterion's on-disk directory naming and silently matches nothing as a filter, producing empty compare tables (a no-op A/B; the empty table is the tell). (2) Same-rev two-label sides materialize independent worktrees (bench_ab.sh caches per label dir), so a same-commit recompile A/B needs no cache-key tricks — verified by distinct binary md5 despite identical source.

## `stream_pipeline` 100 K bimodality: glibc trim/mmap-threshold churn (2026-11-08, pinned in-harness)

The `single_stage_{unord,ord}ered/100000` pair — the family whose "placement wobble" recurs through this file (90 µs → 61 µs mid-run steps, the +6.5 % 64 B cell, ±200 % group-pass flags) — is root-caused, and the bench harness now pins it away (`benches/common/alloc.rs`, called from `common::criterion()` for every criterion target and from the horizontal bench's `main`): `mallopt(M_TRIM_THRESHOLD, -1)` + `mallopt(M_MMAP_THRESHOLD, 32 MiB)` at process entry. The A/B below ran with 64 MiB (glibc 2.44 accepts it); the landed value is mallopt(3)'s documented 64-bit ceiling `DEFAULT_MMAP_THRESHOLD_MAX`, which older glibc requires (larger values return 0) and which is policy-identical for every buffer below it — horizontal's 4M-element (32 MiB) buffers keep their historical mmap path.

Mode census (same session, bench.lock, one binary per side, source-identical except the pin):

| process draw | u/100000 median | per-sample (criterion sample.json) |
| --- | --- | --- |
| solo, unpinned (9 draws, 06:13–06:46) | 61.2–62.2 µs | tight |
| group pass, unpinned (7 draws) | 105–271 µs | 102–617 µs, steps mid-run |
| group pass, pinned (5 draws) | 61.2–68.6 µs | 60.2–74.1 µs |
| solo, pinned (2 draws) | 60.8–61.1 µs | tight |

The one pinned draw with samples up to 1.1 ms overlapped another worktree's rustc build (host load ≈ 16) — external, not allocator state; two clean draws around it bracket 60.2–63.9 µs. The 1K-size ids stay at 9.3–9.7 µs on both sides throughout (their buffers are far below every threshold).

Mechanism (glibc 2.44): the timed iteration frees two ~800 KiB buffers (input clone + output). Freeing a large *mmap'd* chunk RAISES glibc's dynamic mmap threshold above it (a free cannot grow the top chunk), after which same-size allocations come from the sbrk heap with `trim_threshold = 2x mmap threshold`; whether the process then rests in a stable heap or oscillates brk-shrink/brk-regrow plus fresh-page first-touch faults depends on what earlier ids left in the heap and bins. Hence the id-order dependence: solo, the first free settles the policy and the id stays fast; in a group pass the 1K ids precondition the heap and the 100 K id lands in the churn. Discriminator (strace over the whole id run): slow mode 7499 brk calls, fast mode 9. `LD_PRELOAD`ing the same two mallopt calls onto an unpinned binary restores the solo number, and per the glibc manual an explicit mallopt disables the dynamic adjustment — which is what the in-harness pin relies on to make the outcome order-independent (heap never shrinks, big buffers never migrate to mmap).

The channel-throughput family's documented group-pass inflation (medians ~2–3x the per-id ones, streaming.md "Channel throughput") is the same order-dependence class: with the pin, group-pass youpipe rows drop toward their per-id numbers (youpipe_mpmc/10000 354→171–284 µs, /100000 2.69→1.29–1.32 ms; youpipe_mpsc/10000 572→278–289 µs) while the crossbeam control row stays flat (420→374–409 µs @10K). Within-mode wobble remains — placement sensitivity itself is not the allocator's to fix, and the `taskset 1-31` protocol for that group stands.

Practical consequences:

- Every absolute number recorded for the 100 K `single_stage` (and channel-throughput group-pass) ids before 2026-11-08 is order-dependent by construction; the verdict protocol (per-id isolated interleaving, already the rule for these families) dodged the poisoning, group-pass readings did not. The flags this file records on those cells (v0.6.1/v0.7.0 checks, the 0-claim probe's +5.3 %, the 64 B cell's +6.5 % "noise") should be read as allocator-mode artifacts unless re-measured.
- Baselines for these ids are void — again — after the pin (the 64 B upgrade note above already re-rolled them once the same day; the pin's shift on the poisoned ids is far larger than that re-roll).
- The pin is harness-only: a downstream user's allocator policy is their own environment, and nothing in the library assumes it.

## v0.9.0 → v0.10.0 release regression check (2026-11-16)

Full-grid interleaved A/B, `v0.9.0` vs the 0.10.0 tip (fe14b6f, post-fix), 12 criterion targets × 3 rounds × 2 sides, taskset 1-31, verdict budget (raw tables under `target/bench-ab/rel-010`, `-ch`/`-gr`/`/tmp/bench-ab/*` for the follow-ups). 55 ids improve stable/dominant — the todo #42/#46 collect paths (`expand_heavy` −47…−51 %, `stream_pipeline` −38…−48 %, `sharded_term/expand_cheap` −49 %), `pool_reuse` −69…−86 %, the materialize/owned-cold cells −71…−88 %. Three regression families triaged:

- `channel_throughput/youpipe_{mpsc,mpmc}/100000` +6.1/+6.4 % dominant (group pass) → **does not reproduce per-id** (5 isolated interleaved rounds: both sides bistable between ~1.2 ms and ~4 ms modes, 9/25 and 21/25 dominant cross-pairs, crossbeam anchor −9.6 %). Group-pass sampling of a bistable cell — the per-id protocol this file already mandates for the channel-throughput family. Not a code change; the per-item hot paths are byte-identical since v0.9.0.
- `graph_shapes/fan{in,out}_async_*/100000` +3.9…+8.0 % stable → **real regression, fixed pre-release**. Confound ruled out first: v0.9.0's `[build]` rustflags never applied on this host (the host's target-level mold table suppresses them — the reason 64abf0f moved the repo flags to `[target.'cfg(all())']`), so the release A/B spans an unaligned→64 B-aligned codegen re-roll; a control branch (v0.9.0 + the aligned flag grid, census 23.3 % → 99.6 % FUNC symbols at 64 B) reads the re-roll band at **±2.6 % noise** on these ids — well under the +4…8 %. The residual source-vs-source leg pinned 8bb30f9: the `YOUPIPE_ASYNC_CLAIM_BATCH` arm defaults on for every mux intake, but the graph fan-in's intake only has the per-item fill-loop fallback — no ring-cursor CAS to amortize — so it paid the staged-admission rhythm for nothing (same-binary knob A/B: claim=0 faster by 5.4/3.3 %, medians back on the control floor). Fix fe14b6f: a compile-time `AsyncIntake::NATIVE_CLAIM_BATCH` gate routes fallback intakes to `claim_cap = 0` (byte-for-byte historical claims); the stream engine's `RxIntake` (the knob's measured −5.8…−10.5 % basis) keeps the arm. Post-fix ctrl-vs-tip: `fanin_async_cpu` +0.6 % noise; `fanin_async_cheap` +3.9 % without stable grading — inside the re-roll band, accepted.
- Two drift anchors (`rayon_par_iter`, `tokio_spawn_blocking`) +2.2…+2.7 % dominant: the cross-boundary codegen re-roll itself, consistent with fe02128's void-baselines warning. Nothing actionable; both sides of any future A/B that spans 64abf0f should carry the same flag grid (the control-branch recipe above) or accept this band.

Horizontal baseline reset recorded with the same rerun: the 960ef90 mallopt pin routes rayon/std-threads buffers up to ~30 MiB onto the sbrk heap, moving their 1M–4M cells +15…+38 % against the 2026-11-06 table while youpipe's cells stay flat (counters.md baseline note). Note the pin's own doc comment claimed the 4M-element (30.5 MiB < 32 MiB) buffers "keep the mmap path they always used" — that arithmetic was wrong; only > 32 MiB allocations keep mmap.

## find_work source order on the unbalanced and stream calibers (2026-12-09)

Protocol for the two families the injector-before-steal order was never measured on (the nested family verdict is in [scheduler.md](../scheduler.md) "Injector probe before the steal scan"). A temporary same-binary knob (`YOUPIPE_INJECT_FIRST=0` restores rayon's steal-before-injector order; removed with the experiment, the same instrument the 2026-12-09 round used) is driven through tourbillon's replay interleave: the baseline run records the tracked env value, the candidate run sets the knob with `--worker-env` and compares against the baseline fingerprint (`--track-env` keeps the two identities apart so the candidate never resumes the baseline record), fresh draws with `--no-resume`, every process `taskset -c 1-31`. Two independent sessions per family.

Controls, because this machine drifts several percent between passes:

- **Unbalanced slack** (`crates/youpipe/benches/unbalanced.rs` `zstd_shape`, `ZSTD_SHAPE_NS=2000 ZSTD_SEEDS=1,2,3,4,5,6`): each youpipe id's delta is drift-cancelled against the same pass's `zstd_shape/rayon_par_iter/<same id>` row (pure rayon, untouched by the knob); every rayon cell stayed within ±1.3 %. Seed medians (positive = the landed injector-first order wins): `capped` +3.79 / +3.53 %, `uniform` +3.31 / +0.80 % (sessions A/B), `heavy_tail` −7.31 / −2.70 %.
- **Stream external-submit** (`async_vs_tokio` `stream_pipeline`, no rayon row in that target): the control is a same-env placebo A/B — both sides injector-first, measured exactly like the candidate — which prices the family's own noise floor. Two placebo draws: 100 K rows −0.18 / −0.74 / −1.45 / +0.14 % and −0.38 / −0.36 / +0.09 %; 1 K rows −3.89 / +4.98 / +6.13 % and −1.30 / +0.74 / −0.80 %, including a **confirmed** +4.98 % pseudo-effect (second draw +6.21 %) on identical code.

Per-seed unbalanced readings (drift-cancelled %, `capped` / `uniform` / `heavy_tail`, six seeds each, confirmation draw in brackets where the harness ran one):

| seed | session A | session B |
| --- | --- | --- |
| s1 | +0.29 / +0.73 / −9.31 | +4.19 / +0.89 / −0.69 |
| s2 | +5.61 / −0.05 / −7.50 (−5.20) | +18.54 (unconfirmed 6.64) / +2.13 / −6.43 (−5.06) |
| s3 | +7.31 (unconfirmed 3.11) / +5.07 (3.59) / −11.23 (−9.70) | +2.88 (4.31) / +0.68 / −6.62 (−7.99) |
| s4 | +3.52 (1.40) / +1.55 / +2.86 (2.10) | +0.92 / +5.81 (unconfirmed 0.03) / +1.94 (skipped) |
| s5 | +4.06 (1.19) / +8.85 (unconfirmed −0.19) / +13.54 (12.56) | +0.33 / +0.31 / +20.20 (21.41) |
| s6 | +2.65 (skipped) / +6.90 (unconfirmed 0.23) / −7.12 (−4.76) | +7.72 (12.23) / +0.72 / −4.71 (−5.75) |

Stream readings (steal-first vs injector-first, confirmation draw in brackets):

| id | session A | session B |
| --- | --- | --- |
| `multi_stage_2/100000` | +5.19 (6.43) | +8.14 (8.41) |
| `single_stage_ordered/100000` | +5.47 (7.69) | +3.10 (3.43) |
| `single_stage_unordered/100000` | +4.52 (4.24) | +6.71 (4.35) |
| `multi_stage_2/1000` | −6.97 (unconfirmed −3.17) | −4.30 (unconfirmed −1.53) |
| `single_stage_ordered/1000` | −4.58 (−5.18) | −3.07 (−3.81) |
| `single_stage_unordered/1000` | +7.37 (unconfirmed −6.06) | −4.31 (−5.46) |
| `with_fence/1000` | +0.70 | −0.05 |
| `with_fence/100000` | −0.21 | −0.66 |

Reading the grid: `heavy_tail`'s per-seed sign reproduces across sessions (s2/s3/s6 favor steal-first, s4/s5 favor injector-first, mean over seeds −0.05 %) yet a 6-seed mean is exactly what this shape cannot support — its wall clock is the single 2 MB monster item's completion, and which worker pops that chunk is seed luck, not the probe order. The `.../1000` stream rows sit below their own placebo floor, so only the 100 K rows are verdict cells: all six are confirmed regressions of the scan-first order at +3.1…+8.1 %, versus a ≤1.5 % placebo band on the same rows. Both families therefore confirm the landed order; no work-search change was landed.

## v0.10.0 → v0.11.0 release regression check (2026-12-09)

The 0.11.0 train's dependency round (`2bb1560`: lockfile-wide update, gungraun 0.20.1, lab-only aes-gcm/getrandom/zstd majors) against the pre-upgrade tip `0af05b2`. The youpipe grid ran as tourbillon `--compare` replay A/Bs against freshly measured `0af05b2` baseline binaries (all sides `taskset -c 1-31`, `channel_bench` pinned to `1,2`, machine lock held throughout).

Two protocol traps fired before any verdict could be trusted:

- **History pruning silently downgrades compares.** tourbillon keeps only the newest 8 baseline executables per workspace; the older fingerprints paired from stored samples only, which renders as a normal table but is cross-session loaded mode (the `†cross-session` footnote) with no drift cancellation. The first release pass read broad +20…+107 % "regressions" in exactly that mode. Pass `--gc 32` (or higher) on every baseline measure and every compare; a footnote-free table is the precondition for reading deltas.
- **Loaded-mode flags are drift until replay says otherwise.** Under replay interleave the broad flags inverted: `sharded_term/expand_ordered/100000` (flagged +62.75 % ±2.86 %) read −15.67 % improved, `pool_reuse/global_default` (flagged +15.07 %) read −2.51 % improved, `async_vs_tokio` and `expand` read flat. Never promote a loaded-mode delta to a regression claim; the campaign logs (`/tmp/pl-ab/`) keep the per-target A/B tables.

The one family that survived replay attribution: **sync_fuse cancel/fence**, regressed by parking_lot 0.13.0 (the round's only lock-protocol dependency; youpipe-sys wraps `parking_lot::{Mutex, Condvar}` for the pool's park/unpark paths). A pin-back control — same HEAD, whole graph held at parking_lot 0.12.5 (youpipe-sys *and* the crossfire waker registry's direct import; verified via `cargo tree --workspace -i parking_lot`) — read flat or improved on every flagged id while the 0.13 side regressed:

| id (replay, vs `0af05b2`) | parking_lot 0.13 | pin-back 0.12.5 |
| --- | --- | --- |
| `sync_fuse/cancel_pair_cpu/100000/merged` | +10.94 % [±6.31 %] | −36.86 % [±8.76 %] |
| `sync_fuse/cancel_quad_cpu/10000/split` | +1.51 % [±0.383 %] | −0.01 % [±0.876 %] |
| `sync_fuse/cancel_quad_cpu/100000/merged` | +30.96 % [±3.95 %] | −17.01 % [±9.11 %] |
| `sync_fuse/fence_pair_cpu/1000/merged` | +26.86 % [±16.2 %] | −7.12 % [±4.74 %] |
| `sync_fuse/fence_pair_cpu/100000/split` | +246.65 % [±8.08 %] | −4.62 % [±3.21 %] |

Mechanism (upstream 0.13 sources, tag `parking_lot-v0.13.0`): per-op futex syscall counts are unchanged, but `unlock_inner` now publishes the lock free (`fetch_sub(LOCKED_BIT)`) µs before the waiter's futex WAKE — 0.12.5 released under the bucket lock immediately before the wake — and eventual fairness (`FairTimeout`'s TOKEN_HANDOFF) is gone, so every wake is a re-CAS race the waiter can lose against a fresh contender. A lost handoff adds a full park/wake syscall pair plus scheduler latency. The fence/cancel shapes park the driver on `LockLatch`/`CountLatch` with `notify_all` under the guard (`pool/latch.rs`) and workers on the `WorkerSleepState` condvar: park/unpark-heavy, contention-shaped, exactly the convoy profile. The clean families are the control group: CPU-sustained rows rarely park, and `sharded_term_async` *improved* (async wakees relock no parking_lot mutex, and 0.13 dropped 0.12.5's per-wake `Instant::now`).

Decision: **parking_lot is held on the 0.12 line** for this train (`crates/youpipe-sys/Cargo.toml` carries the reason; the whole graph resolves 0.12.5 so the crossfire registry rides the same pin). Post-pin re-check on the released build: `fence_pair_cpu/100000/split` −0.07 % unchanged, `cancel_quad_cpu/100000/merged` −20.31 % improved; `cancel_pair_cpu/100000` read +20.83 % ±11 % on one draw and −25.11 % ±6.77 % improved on a forced fresh redraw (`--rerun`), i.e. inside the family's noise band, not a residual.

Rows that regressed on both the 0.13 and the pin-back tree (sharded_term's ~1–2 % scatter, `channel_throughput/youpipe_mpmc/100000` +6.6/+3.4 %, io oversub trend) are shared with the pin-back and therefore not parking_lot: small, mostly unconfirmed, consistent with the cross-build layout band. The gungraun leaf-loop canary moved 1 615 996 → 1 710 905 Ir (+5.9 %) identically under both parking_lot versions — a cross-tree/toolchain codegen drift since the table above was recorded, not a dependency effect; re-anchor pending (todo).

### Correction (2026-12-10): the parking_lot verdict was drift, not regression

A controlled same-session A/B — same tree, two `sync_fuse` bench binaries differing *only* in the parking_lot version (0.12.5 vs 0.13.0, version verified via the registry source paths embedded in the binaries), alternating fresh draws (`--no-resume` / `--rerun fence_pair_cpu`) under the machine lock — falsified every flagged id above:

| id (fresh same-session draws) | 0.12.5 | 0.13.0 | verdict |
| --- | --- | --- | --- |
| `fence_pair_cpu/100000/split` (2 fresh pair runs + 2 `--rerun` draws/side) | 5.98–6.08 ms | 5.84–6.15 ms | −2.4 %…+2.5 %, sign unstable — flat |
| `cancel_quad_cpu/100000/merged` | 11.74 ms | 11.05 ms | 0.13 *faster* by 5.9 % |
| `cancel_quad_cpu/100000/split` | 5.642 ms | 5.655 ms | flat (+0.2 %) |

The full tourbillon history corroborates: every cached run of `fence_pair_cpu/100000/split` across all sessions and workspaces (baseline dirs, pin-back dir, replays) reads 5.94–6.51 ms — a 3.5× reading never existed in stored samples, and the campaign's own 0.13-side wide replay had already read this id at +0.02 % unchanged. The +246.65 %/+30.96 %/+10.94 % table above was therefore cross-session loaded-mode drift — the same artifact class diagnosed for the broad flags — that slipped past the `†cross-session` precondition, and the pin-back "controls" were drift reads of the same kind. The mechanism story (early-release unlock, removed TOKEN_HANDOFF) is real in isolation but youpipe's bench shapes do not sit in its pathological regime: a standalone repro (Mutex+Condvar 2-party handoff under CAS bargers) shows +30…48 % wall and +11 % futex syscalls on 0.13, while a multi-waiter notify_all shape shows 0.13 *winning* by 27× and a saturated single-mutex hub by 44×.

Consequences: the drafted upstream issue was never sent (correctly, in hindsight); the pin was lifted the same day — the whole graph moved to parking_lot 0.13.0 (youpipe-sys and the crossfire registry together, verified via `cargo tree --workspace -i parking_lot`) after the fast gates (nextest/doctest/clippy/check) and the miri gate re-ran green on the bumped tree. The synthetic convoy phenomenon remains the only parking_lot 0.13 effect this session demonstrated.

### Post-unpin wide-coverage A/B (2026-12-10, second session)

A dedicated interleaved A/B remeasured the unpin across every bench family that touches the pool's park/wake paths or the crossfire registry lock — same-session two-binary protocol again (tree at the unpin commit, binaries differing only in the parking_lot version, embedded registry paths verified, `--rerun` fresh draws, `--gc 32`, alternating ≥2 rounds per family; suspicious ids deepened to 4–6 rounds):

- **sync_fuse fence/cancel, 6 ids** — all flat, sign-unstable across 3–6 draws per side; `fence_pair_cpu/100000/split` reads 5.91–6.22 ms, inside the historical 5.94–6.51 ms band. The correction above reproduces in full.
- **Improvements, sign-stable across 4/4 rounds each** (cross-binary layout not excluded, so recorded as leaning, not proven): `mixed_load/youpipe_stream_cpu/100000` −6.7 % median (paired −11.6/−3.8/−8.5/−3.5), `pool_reuse/global_default/100000` −3.5 % (−6.1/−1.7/−10.3/−0.9).
- **Flat**: `channel_throughput/youpipe_mpmc` (−1.2 %); `youpipe_mpsc/100000` first read +9…+15 % but inverted sign over 3 added draws (−3.2/+2.5) back to flat — that row's std-free controls swing ±16–86 % across binaries, so its solo rows carry heavy cross-binary layout noise. sharded_term's 8 cpu-family leaves all flat within their 8–18 % scatter. sync_vs_rayon and async_vs_tokio control rows clean (rayon rows −4.8…+2.1 %).
- **Two negative signals investigated and dismissed or bounded**: `sharded_term/single_ordered_cpu/100000/shared` solo medians read +12.5 % (4/5 draws double-digit), but the same-binary in-process pair (sharded vs shared, immune to cross-binary layout) moved only −3.8 pp between the versions — a real +12 % lock effect would shift the pair delta ~6 pp; classified as cross-binary layout/high-scatter artifact. `stream_pipeline/with_fence/100000` (async fence shape) reads 0.13 slower 4/4 rounds but only +2.2 % median, below the 5 % confirmation line, with the 0.12 side drifting upward on its own (8.39→8.65 ms).

Verdict: **no confirmable regression from parking_lot 0.13.0 anywhere in the covered families**; the pool park/wake shapes lean slightly *improved*. The complete per-id tables (both-side medians and every paired-round delta) are inlined below.

Full per-id readings (0.12.5 median / 0.13.0 median / paired-round deltas, in % for 0.13 vs 0.12.5):

| id | 0.12.5 | 0.13.0 | paired deltas | verdict |
| --- | --- | --- | --- | --- |
| `fence_pair_cpu/100000/split` | 5.974 ms | 6.011 ms | +0.8 / −3.5 / +1.9 | flat, sign-unstable |
| `fence_pair_cpu/100000/merged` | 8.549 ms | 8.481 ms | +0.3 / +4.1 / −2.8 | flat, sign-unstable |
| `cancel_pair_cpu/100000/merged` | 11.62 ms | 11.84 ms | +13.6 / −1.3 / +7.4 / −2.6 / −3.4 | flat, sign-unstable (5 rounds) |
| `cancel_pair_cpu/100000/split` | 9.226 ms | 9.12 ms | +1.3 / −0.7 / −1.3 / −0.8 / −3.7 | flat |
| `cancel_quad_cpu/100000/merged` | 11.71 ms | 11.935 ms | +2.5 / +0.4 / +1.4 | flat |
| `cancel_quad_cpu/100000/split` | 5.619 ms | 5.570 ms | −6.3 / +0.9 / −0.4 | flat |
| `mixed_load/youpipe_stream_cpu/100000` | 82.85 µs | 77.28 µs | −11.6 / −3.8 / −8.5 / −3.5 | 0.13 faster, 4/4 same sign |
| `mixed_load/rayon_par_iter/100000` (control) | 91.3 µs | 92.3 µs | +1.3 / +1.0 | flat |
| `mixed_load/tokio_spawn_blocking_cpu/100000` | 231.2 ms | 230.5 ms | +0.3 / −0.9 | flat |
| `channel_throughput/youpipe_mpmc/100000` | ~995 µs | ~984 µs | +0.2 / −2.5 | flat |
| `channel_throughput/youpipe_mpsc/100000` | 1603 µs | 1644 µs | +15.1 / +8.9 / −3.2 / +2.5 | flat; solo rows of this bench carry heavy cross-binary layout noise (its std controls swing ±16–86 %) |
| `pool_reuse/global_default/100000` | 102.3 µs | 98.6 µs | −6.1 / −1.7 / −10.3 / −0.9 | 0.13 faster, 4/4 same sign |
| sharded_term's 8 cpu-family leaves | — | — | −13…+7 % each, sign-unstable | flat within 8–18 % scatter |
| `single_unordered_cpu/100000/sharded` | — | — | −11.9 / −3.8 / −18.4 | 0.13 faster, 3/3 (leaning) |
| `single_ordered_cpu/100000/shared` (solo) | — | — | −0.7 / +12.2 / +9.7 / +17.4 / +12.5 | dismissed: the same-binary pair moved only −3.8 pp between versions (layout artifact) |
| `stream_pipeline/with_fence/100000` | 8.506 ms | 8.69 ms | +3.9 / +2.5 / +2.4 / +0.2 | 0.13 slower, 4/4 same sign but +2.2 % < 5 % confirmation line; 0.12 side self-drifts 8.39→8.65 ms |
| sync_vs_rayon youpipe rows | — | — | −4.0…+5.2 | flat |
| `sync_filter/youpipe_filter_map_owned/100000` | — | — | −5.0 / −5.0 | 0.13 faster (at threshold, leaning) |
| rayon control rows | — | — | −4.8…+2.1 | flat |
| async_vs_tokio rows | — | — | +1.4…−4.2 | flat |
