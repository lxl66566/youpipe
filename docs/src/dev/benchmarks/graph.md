# Graph Engine Benchmarks

**Default-policy changes after these tables.** Rows recorded before 2026-12-09 were measured with fresh per-run edge rings; `YOUPIPE_GRAPH_RING_CACHE` is default-on since then (~2 µs/run of reuse, "Per-run graph ring recycling: landed default-on" below). The ring change's mass lives in the assembly-only ids and the @1K rows (−1…−4 % on the pre-division rows, ~11 % of the 16 µs assembly row under the division, see "Current posture"), @100K is inert. A later 2026-12-09 change reached the graph rows as well: unpinned sync/expand nodes are input-size aware (`min(equal split, ceil(n / 512))` workers, "Input-size-aware node division" below), which moves every @1K sync graph row −58…−77 % and the assembly pair −62…−65 %. The streaming arms below 16K items also predate the input-size-aware stage division recorded in [streaming.md](streaming.md) "Input-size-aware worker division". The historical numbers stay as recorded; the ids the 2026-12-09 changes land on are re-recorded under today's defaults in "Current posture" below. See [README](README.md#default-policy-changes-after-these-tables).

## Current posture (2026-12-09 defaults)

Quick-tier re-record on tree `0af05b2` (`perf/bench-suite/bench-full.sh --stage youpipe`: `--precision 5 --min-samples 8 --max-time 2s`, unpinned on the 32-core box, median of three interleaved draws of one session). Smoke-grade reads of today's defaults, not verdicts, and not comparable to any table below (different tree, budget and session) nor across sessions. Cells this budget does not resolve, or whose draws land in different modes, are marked instead of numbered.

The table covers what the three graph-side default changes reach: the per-run edge-ring recycling (the assembly pair and every @1K graph id), the async-fed edge-ring rule (every async graph id, both anchors) and the input-size-aware node division ("Input-size-aware node division" below), which carries every sync graph row at 1K and is cap-inert at 100K. This is the first posture recording that carries the division; the previous one (`f57afe5`) predates it and read those @1K cells at 43.4–457 µs.

| id | @1K | @100K |
| -- | --- | ----- |
| `assembly_empty_graph/0` | 16.1 µs | — |
| `assembly_one_graph/1` | 15.2 µs | — |
| `chain_cpu` (graph arm) | 34.4 µs | 9.14 ms |
| `chain_cheap` (graph arm) | 34.4 µs | 9.20 ms |
| `chain_cpu` (stream arm, same 2-stage chain) | 33.4 µs | 8.95 ms |
| `diamond_cpu_graph` | 57.7 µs | 10.33 ms |
| `diamond_cheap_graph` | 59.1 µs | 11.30 ms |
| `fanin_cheap_graph` | 65.2 µs | 42.26 ms |
| `chain_async_cpu_graph` | 236 µs | 17.08 ms (one fast draw) |
| `chain_async_cheap_graph` | 249 µs | 17.86 ms |
| `fanin_async_cpu_graph` | 375 µs | 50.84 ms |
| `fanin_async_cheap_graph` | 374 µs | 51.29 ms |
| `fanout_async_cpu_graph` | 285 µs | 24.74 ms |
| `fanout_async_cheap_graph` | 288 µs | 24.63 ms |
| `fanin_async8_cpu_graph` | 1.71 ms | 207.2 ms |
| `fanin_async8_cheap_graph` | 1.73 ms | 208.3 ms |

Draw spread is ≤6 % on every row except the @1K diamond pair (15–18 %), `fanin_cheap_graph` @1K (21 %, one draw in that cell's documented slow mode), the two `fanin_async8` @1K cells (8 and 21 %, the deep fan-in's own ±23 % floor), and `chain_async_cpu_graph` (8.6 % at 1K, 19 % at 100K, one fast draw).

Readings, against the landing records rather than against the historical tables:

- The sync @1K rows read what the division's landing measured: `chain_*` 34.4 µs (34.5 there), the assembly pair 15.2 / 16.1 (15.4 / 15.5), `diamond_cpu_graph` 57.7 (56.3) and `fanin_cheap_graph` 65.2 (67.7). The assembly pair is now ~45 % of the chain row (15.2–16.1 of 34.4 µs) where it was ~35 % of a 127–130 µs row: the division cut the row by 3.7× and the assembly by 2.8×, so the share it holds grew.
- Both `chain_*` arms carry the division at this recording, so the identical two-stage chain is a wash: 34.4 vs 33.4 µs at 1K and 9.14 vs 8.95 ms at 100K. The 143.6 vs 34.9 µs gap the previous posture recorded was the division being stream-only, and it is closed; what is left of the graph-side per-run mass is the assembly pair's own 15–16 µs.
- Ring recycling: the reuse returns ~1.8 µs/run (three rings at the landing's ~0.6 µs each), i.e. ~11 % of the 16 µs assembly row, against the −4.3 % it measured on the pre-division 41 µs row. The @100K cells stay inert by mechanism (~2 µs/run ≈ ≤0.03 % of a 9–208 ms row).
- The async-fed edge rule still reproduces its gate where the rule applies: `fanin_async_*` 374 / 375 µs at 1K against the pre-rule 444–453 µs. `chain_async_*` reads 236 / 249 µs against the previous posture's 207 / 214: the division landing's same-binary probe read that row 235.7 µs for identical semantics, so these cells sit in the post-division binary's placement band (the landing's +16…+18 %), not on the rule (todograph `graph-async-1k-placement`). The deep fan-in pair's @1K cells are that family's own floor — its draws span 8 and 21 % — while its @100K cells are the rule's deliberate split floor.
- The sync @100K cells are inert to all three changes (the division is cap-inert above 512 × pool threads) and stay in their historical bands (`chain_cpu` 9.14 ms, `diamond_cpu` 10.33 ms, `fanin_cheap` 42.26 ms).

## Graph-engine DAG shapes (`graph_shapes`, 2026-10-22)

First A/B of the `graph()` engine against its closest sibling, the streaming engine, plus DAG-only shape anchors. Same-binary interleaved A/B (`chain_*` rows run both engines in one binary), 5 per-id isolated interleaved rounds on the 32-core Linux box (spread < 8 % across rounds; the same shapes on the Windows dev box drifted ±30 % and even showed a phantom 2.5× chain gap that vanished on Linux, so the drift, not the engine, was responsible).

| shape              | graph @1K | stream @1K | graph @100K | stream @100K |
| ------------------ | --------- | ---------- | ----------- | ----------- |
| chain_cpu (2 hops) | 233 µs    | 210 µs     | 18.45 ms    | 18.39 ms    |
| chain_cheap        | 235 µs    | 213 µs     | 18.39 ms    | 18.37 ms    |
| diamond_cpu        | 327 µs    | 192 µs     | 30.37 ms    | 15.32 ms    |

`chain_*` is the strict same-shape control (source → cpu → cpu → sink; the stream side's never-fired `with_cancel` only forces the streaming topology): steady-state throughput is a wash at 100K (1.00×), so the graph assembly layer (runtime plan, Kahn validation, type-erased spawn, budget split) costs nothing per item; @1K it shows as a fixed ~23 µs per-run assembly delta.

`diamond_cpu` compares the graph diamond (hash → broadcast → fast/slow → fair fan-in merge → sink) against the workload-equivalent serial stream chain (3× cpu + 1 bump per item, a shape comparison rather than an engine A/B): the diamond costs 2× the serial chain. The cheap anchors attribute it: `diamond_cheap_graph` @100K = 29.8 ms ≈ `diamond_cpu_graph` = 30.4 ms, so the closure work is fully hidden and the gap is pure data plane. Per source item the diamond pays 2 clones + 6 channel ops (vs 3 hops serial) and every node's claim cap is split across more worker populations. `fanin_cheap_graph` (two sources → one node, no broadcast) @100K = 56.0 ms for 200K items ≈ 280 ns/item vs the chain's 184 ns/item, so the fair fan-in round-robin poll alone accounts for most of the per-item premium.

Verdict: no regression for what `graph()` exists for (topologies `stream` cannot express); the DAG data-plane premium (~1.5–2× per item at the 50-mul CPU anchor) is dominated by per-item channel ops on the output edges. With real CPU/IO per-item work (µs-scale, the engine's target regime) it amortizes to noise. The two improvement levers this named were tried the same day, see the next section: batched broadcast sends landed (`YOUPIPE_GRAPH_TX_BATCH`, default on), fan-in claim sweeps falsified.

## Graph data-plane batching (`YOUPIPE_GRAPH_TX_BATCH`, 2026-10-22)

The batched-send lever, landed: source feeders stage `cap`-sized batches from the iterator and node/expand workers stage the mapped claim batch, then every open edge takes one `try_send_batch` per free run (clones for all edges but the last, which takes the owned items) with the per-item blocking fallback, exactly `push_items` / `fence_batch_send`'s rhythm generalized to k edges. Four-combo same-binary A/B (`bench_ab.sh -E`, sides = {tx, sweep} × on/off, 5 per-id isolated rounds, 32 cores; `chain/diamond_*_stream` rows run as drift controls):

| shape | off | tx on | Δ |
| ----- | --- | ----- | --- |
| diamond_cpu @100K | 29.03 ms | 10.06 ms | **−65.3 %** (25/25) |
| diamond_cheap @100K | 29.56 ms | 10.07 ms | **−65.9 %** (25/25) |
| diamond @1K | 328 µs | 148 µs | **−54.7 %** (25/25) |
| chain_cpu @100K | 17.94 ms | 8.47 ms | **−52.8 %** (25/25) |
| chain_cheap @1K | 227 µs | 131 µs | **−42.2 %** (25/25) |
| fanin_cheap @100K | 52.75 ms | 37.35 ms | **−29.2 %** (25/25) |
| fanin_cheap @1K | 560 µs | 425 µs | **−24.1 %** (25/25) |
| stream control rows (6) | — | — | ±2 % noise |

Every graph id stable 25/25; final-binary confirmation (default on vs `"0"`, 3 rounds) reproduced all of them 9/9 (−27.7…−66.5 %). Consequences:

- The graph engine beats the streaming engine on the identical chain shape (8.5 vs 18.4 ms @100K, 135 vs 214 µs @1K despite the ~23 µs assembly overhead), because the stream stage workers still `send` per item. The port of this lever to the streaming workers landed the same day as `YOUPIPE_STREAM_TX_BATCH` (see [streaming.md](streaming.md)).
- The diamond's residual premium over the serial chain collapsed to ~10.0 vs 15.3 ms, so the DAG parallelism now wins the shape comparison that first recorded the diamond at 2× the serial chain's cost.
- The sibling lever, fan-in claim sweeps (one `FanIn::round` claiming from every open input, the verdict's "claim cap" idea), measured as pure noise alone (|Δ| ≤ 5 %, mixed signs) and +6–8 % on top of tx on the diamond @100K: with sends batched, the per-claim round walking over k rings is off the critical path. Removed, see [dead-ends.md](../dead-ends.md).

## Any-of-N fan-in anchors (2026-10-23)

Correctness fix (todo #14's graph-side hang) landed against this bench as the no-regression gate (5 per-id isolated interleaved rounds, same caliber as the sections above). Root cause: the fan-in anchor parked on ONE input ring; in a DAG the anchored ring's producer chain can block behind a ring only the parked worker drains (broadcast edges flush sequentially and block per edge), so a diamond whose fan-in workers all anchor on the starved ring deadlocks. The sync anchor now parks registered on every open input at once (crossfire `Select`, reservation tokens), the async twin awaits all inputs (private `FirstReady` combinator); a single open input keeps the plain `recv` park.

The single-input fast path is load-bearing. First A/B (any-of-N on every anchor): `chain_cpu_graph` @100K **+20.4 %** (0/25), `chain_cheap_graph` @100K **+39.8 %** (0/25, fix-side spread 27.6 % — the Select registration is bimodal on park-prone single-ring nodes), chain/diamond @1K +13…+19 % — chains' nodes have one input each, so every park paid the multi-ring registration for nothing. With the fast path (`open == 1` → plain `recv`): all 17 ids noise, |Δ| ≤ 4.9 %, mixed signs, worst dominance 19/25; the multi-input shapes sit inside the band too (diamond_cpu @100K +2.6 %, 13/25; fanin_cheap @100K +2.5 %, 8/25). Regression tests: `anchored_worker_claims_from_other_input` (sync) / `anchored_async_task_claims_from_other_input` (async) — pre-fix the anchored worker never claims the other input's items.

Addendum (2026-10-25, todo #22): hoisting the anchor's per-episode `order` Vec into per-worker scratch (a `FanIn` field) measured as a stable regression on the same @1K family — chain_cpu +6.3 %, chain_cheap +6.1 %, diamond_cpu +4.5 %, diamond_cheap +3.7 %, all dominance 0/25 with side spreads <3 % and the `*_stream` controls flat (recompile A/B, 5 per-id interleaved rounds) — so the park-path allocation stays (falsification note at the allocation site in `graph/fanin.rs`); the crossfire `Select` itself cannot be hoisted regardless (its handlers borrow the receivers for the episode's lifetime).

## Broadcast staging drop-glue audit (todo #20, 2026-10-25)

`Broadcast::send_batch`'s last-edge staging (`staged.extend(batch.drain(..).map(MaybeUninit::new))`) re-introduced the exact `Map<Drain<T>>` drop-glue/landing-pad class commit 7d3cff3 eradicated from `SendItem::send_batch` — the single-CGU layout hazard documented in `.cargo/config.toml` that once regressed horizontal cpu_balanced +33-40 % through code the staging never executes. The last edge now routes through the shared panic-free `stage_batch` (made `pub(crate)`); the per-edge clone staging (`extend(iter().cloned())`) holds trivially-droppable iterators and stays. Recompile A/B gate (graph_shapes, 5 per-id isolated interleaved rounds, the `*_stream` rows as layout controls): all 16 ids noise — controls within ±1.2 %, every graph id within ±2.1 % except `fanin_cheap_graph` @100K +6.4 % sitting on a 34 % base-side spread (that id's known bimodal slow mode; dominance 5/25, fix side tight at 5.2 %). The change removes the risk class, not a measured cost.

## Async fan-in anchor allocation levers (todo #32, 2026-11-05)

`graph_shapes` gained `fanin_async_{cheap,cpu}_graph` (@1K/100K): two `source_async` feeders into one `node_async` with the default 128-task fan-out — the async twin of `fanin_cheap_graph`, and until now no bench family reached the async graph engine at all. The contending task population parks in `AsyncFanIn::anchor`'s any-of-N combinator on every empty-input gap. Baseline @100K ≈ 142–145 ms for 200K items ≈ 715 ns/item, ~3.6× the sync twin's ~190 ns/item — the async wake/registration machinery, not the fan-in poll (cheap vs cpu differ by ≈1 ns/item: fully channel/park-bound). Each `g.run()` lazily builds the async runtime backend, so the @1K rows (~2.1 ms) carry that fixed cost on top of the per-item path.


The allocation churn itself (todo #32's follow-up, same day) was real and landed: the any-of-N select drops its k−1 losing futures every park episode, and each dropped pending future *freed* its waker node — the next anchor allocated a fresh `Arc<WakerInner>` per loser. Instrumented counts on the `fanin_async` shape (2×4k items, 128 tasks; fresh-`new_async` counters, distinct from the 48-byte bucket the anchor's per-episode `futs` Vec also lands in): park episodes ranged 70–2200 per run, and every pre-lever regime paid one fresh node per park episode on whichever side parked (~0.2/item worst case). Two fork levers closed it (crossfire commit "retire the cancelled episode's waker node into the slot"): the cancel-Drop of a cached future retires its abandoned node to `Reuse` and keeps it in the slot, and `poll_send`'s direct-copy (`Done`) branch keeps the node `cancel_reuse_waker` just retired. Post-lever, fresh registrations sit at the endpoint floor in both regimes (rx = 258 = 128 tasks × 2 input slots + bridge; tx = 128+2 first-park only) with zero `will_wake` misses.

A/B verdict (`bench_ab.sh -a base=15699b5 -b wt -B graph_shapes --per-id -r 5`, the falsified-lever caliber; wt = the two fork commits): the target family moves decisively and the layout controls stay put —

| id | med base | med wt | Δ% | dom | verdict |
|---|---|---|---|---|---|
| `fanin_async_cpu_graph/100000` | 146.0 ms | 126.2 ms | **−13.6** | 25/25 | improvement·stable |
| `fanin_async_cheap_graph/100000` | 142.9 ms | 126.2 ms | **−11.7** | 25/25 | improvement·dominant |
| `fanin_async_cpu_graph/1000` | 1.80 ms | 1.84 ms | +2.2 | 10/25 | noise (45.9 % base spread — the fixed runtime-build row) |
| `fanin_async_cheap_graph/1000` | 1.83 ms | 1.82 ms | −0.5 | 16/25 | noise |
| `fanin_cheap_graph/100000` (sync control) | 38.6 ms | 38.9 ms | +0.8 | 9/25 | noise |
| `fanin_cheap_graph/1000` (sync control) | 463.6 µs | 466.4 µs | +0.6 | 14/25 | noise |
| `chain_cpu_graph/100000` (sync control) | 8.98 ms | 8.72 ms | −2.9 | 14/25 | noise |

@100K the per-item cost drops ≈715 → ≈630 ns/item (200K items); the @1K rows carry the fixed lazy-runtime-build cost and do not resolve. The async-vs-sync gap narrows from ~3.6× to ~3.2× — the rest is the wake/registration protocol itself, not allocation. No-regression controls on the streaming engine: `io_async_pure`/`io_async_mixed` @200/@2000 all noise (|Δ| ≤ 0.6 %, spreads ≤ 1.2 %) and `sharded_term_async` `async1_{cheap,cpu}` @1K/@100K all noise (|Δ| ≤ 1.4 %, dominance ≤ 13/25) — expected, those paths never cancel parked cached futures (P-4 already floored them; the sharded anchor parks one shard at a time through the Single registry, whose node stays registered on cancel).


## Per-run assembly attribution, shared fan-in receivers (2026-11-05)

The fixed @1K assembly delta above was attributed phase-by-phase before any change: a temporary `Instant` probe of `run_graph` (env-gated, removed after the study) over the chain shape @1K — 4 nodes / 3 edges / 32 pool jobs — plus an interleaved graph-vs-stream driver for the end-to-end delta.

| run-graph phase | per run | note |
| --------------- | ------- | ---- |
| `validate_and_order` + collector walk | 0.45 µs | the pre-study suspects — name→index re-walks, build-then-validate passes — are noise at real node counts; Kahn and its HashSets are not the cost |
| `resolve_budget` + pool admission | 0.5 µs | |
| out-edge bundling + topo reorder | 0.3 µs | |
| edge-channel creation | 4.2 µs | 3 crossfire 256-slot rings ≈ 1.4 µs each; symmetric with the stream engine's stage channels |
| spawn walk | 19–22 µs | the body of the delta: type-erased endpoint downcasts 0.2 µs (erasure is free), per-worker closure builds 8.8–9.6 µs, `submit_batch` rounds 10–11 µs |

Two experiments came out of that table:

- **Falsified: staging the walk's jobs into one `inject_batch`.** The spawn side dropped to 9.2 µs but end-to-end @1K regressed (+6 µs cheap / +1 µs cpu): with every job held back until the walk ends, execution no longer overlaps late assembly — the source feeder's early Kahn-order submission is worth more than the saved submission rounds. The same run proved `submit_batch`'s cost is per-job, not per-round: one 32-job flush costs the same ~11 µs as the four batches (1+15+15+1) — HeapJob boxing, injector segment push and the wake scan scale with job count.
- **Landed: one receiver set per node, shared by its workers.** A crossfire receiver is a pure view of the channel's shared context — a clone carries no per-consumer state, only the drop refcount — so `FanIn` now holds `Arc<[Receiver]>` and a worker's `FanIn::new` is one `Arc` clone instead of a `Vec` clone (an allocation plus one `add_rx` bump per input edge per worker). The per-worker `closed` `Vec<bool>` became a `u64` bitmask (≤ 64 inputs; a `Wide` Vec fallback keeps larger fan-ins). Semantics unchanged: the last worker's drop closes the input exactly when the last per-worker clone would, and contention patterns are identical because the consumer state was always in the shared context. Probe caliber: build phase 9.6 → 2.8–3.2 µs, chain @1K driver totals −11 µs, graph−stream delta ~16 → ~3–9 µs.

Official verdict (`bench_ab.sh -a base=main -b wt`, `graph_shapes`, 5 per-id interleaved rounds; the `*_stream` rows are drift controls):

| id | base @med | wt @med | Δ | dominance |
| --- | --------- | ------- | --- | --------- |
| fanin_cheap_graph @1K | 464.9 µs | 416.8 µs | **−10.3 %** | 24/25 |
| chain_cpu_graph @1K | 145.1 µs | 133.3 µs | **−8.1 %** | 23/25 |
| diamond_cheap_graph @1K | 151.3 µs | 141.0 µs | **−6.8 %** | 25/25 |
| chain_cheap_graph @1K | 145.4 µs | 136.2 µs | **−6.3 %** | 25/25 |
| diamond_cpu_graph @1K | 150.1 µs | 141.3 µs | **−5.9 %** | 25/25 |
| @100K graph rows (5) | — | — | −0.5…+1.2 %, mixed signs | ≤15/25 (noise) |
| stream controls @1K (2) | — | — | −0.8 / +0.2 % | noise |
| stream control chain_cpu @100K | — | — | −2.0 % | layout-band drift (no stream path was touched) |

Residual (todo #33): the remaining @1K delta (~3–9 µs) is per-worker sender `Vec` clones in the spawn steps (delivery construction goes through `From<Vec<SyncSender>>`; sharing needs the `Delivery` strategies to serve from `&`-access — `Broadcast` mutates its edge Vec), per-job pool submission (~0.3 µs/job), and the per-edge ring allocation — all outside `graph/`.

## Shared sender sets: falsified (2026-11-05, todo #33)

The symmetric shape of the shared-receiver landing was implemented and gated: `Unicast`/`Broadcast` served from one `Arc<[SyncSender]>` per node (per worker an `Arc` clone instead of a `Vec` alloc plus a sender clone per edge; `Broadcast` closed edges via a per-worker `ClosedSet` bitmask — `swap_remove` compaction replaced by masking, semantics documented identical) and the graph spawn steps built the set once (`From<Arc<[SyncSender]>>`). A/B (`bench_ab.sh -a base=main -b wt`, 5 per-id interleaved rounds, same caliber as the receiver-side table):

| id | base @med | wt @med | Δ | dominance |
| --- | --------- | ------- | --- | --------- |
| chain_cheap_graph @1K | 128.6 µs | 126.8 µs | −1.4 % | 22/25 |
| chain_cpu_graph @1K | 127.7 µs | 126.0 µs | −1.3 % | 17/25 |
| diamond_cpu_graph @1K | 137.7 µs | 136.2 µs | −1.1 % | 15/25 |
| diamond_cheap_graph @1K | 137.2 µs | 136.9 µs | −0.2 % | 15/25 |
| fanin_cheap_graph @1K | 424.6 µs | 427.9 µs | +0.8 % | 16/25 |
| graph @100K rows (5) | — | — | −1.2…+4.6 %, mixed signs | ≤16/25 (noise; fanin +4.6 % on its known bimodal mode, 7/25) |
| `*_stream` controls (4) | — | — | −0.1…+4.8 % | noise (drift band) |
| mixed_load/youpipe_stream_cpu @1K | 9.19 µs | 9.17 µs | −0.2 % | 15/25 |
| mixed_load @100K (youpipe + 2 controls) | — | — | −8.9 % (19.6 % spread) / −1.2 % / −0.2 % | 15–21/25 (noise) |

Every id verdicts noise: the medians lean toward the change on 4 of 5 @1K graph rows by −1.1…−1.4 %, but that is under the 2 % floor with dominance at most 22/25 and side spreads of 4.6–5 %. The stream-side gate rows are structurally out of reach — `stream_pipeline/single_stage_*` and `mixed_load/youpipe_stream_cpu` are the type-level fused pass-through (no channels, no spawn walk, no senders; measured −0.6/+0.3 % @1K, pure noise), and `with_fence` @1K carries a sender-clone slice of ≈ 0.7 µs of a 164 µs run (see [streaming.md](streaming.md) "Stream-side per-run assembly attribution") — its A/B read −18 % median on 20–27 % spreads, the fence family's bimodality, verdict noise, and @100K +1.2 % noise. `mixed_load` completed the gate (youpipe @1K −0.2 % on 1.7 % spreads, dead flat, as the attribution predicts for the fused path; the rayon/tokio controls ±1.2 % rule out session drift), and the async fan-in ids — untouched `AsyncDelivery` twins — read +1.3/+2.4 % @1K, noise.

Falsified premise: the per-worker sender `Vec` builds are tcache-cheap — one node's 32 single-edge builds (alloc + `add_tx` + `Arc` bump ≈ 2 atomic RMWs each) cost ~1–2 µs, an order below the family's per-round spread, unlike the receiver-side builds they mirror (those carried a second per-worker allocation — the closed-input `Vec<bool>` — and measured −5.9…−10.3 %). The change was reverted; the `From<Vec<SyncSender>>` per-worker build stays, and the @1K assembly residue is now fully attributed: per-job pool submission (~0.3 µs/job) and the per-edge ring allocation (~1.4 µs) are the only members left with real mass.

## Shared async driver receiver sets: falsified (2026-11-06, todo #33)

The entry's last lever — the async twin's per-driver receiver builds (`AsyncFanIn::new(rxs.clone())`, one receiver `Vec` clone plus a `closed` `Vec<bool>` per driver, `min(io_concurrency, workers)` = 31 per node per run under the bench taskset since the M:N drivers) — was implemented as the exact mirror of the sync landing: one `Arc<[AsyncReceiver]>` per node, one `Arc` clone per driver, the per-driver `closed` `Vec` folded into the shared `ClosedSet` mask (waker slots and cursor/open episode state stay per-driver). A/B (`bench_ab.sh -a base=e7d25e0 -b side=10c7f3b -r 5 --per-id`, anchored per-id filters, the same caliber as the tables above):

| id | base @med | side @med | Δ | dominance |
| --- | --------- | --------- | --- | --------- |
| fanin_async_cheap_graph @1K | 1.367 ms | 1.252 ms | −8.4 % | 19/25 |
| fanin_async_cpu_graph @1K | 1.369 ms | 1.268 ms | −7.3 % | 18/25 |
| fanin_async_cheap_graph @100K | 57.60 ms | 56.98 ms | −1.1 % | 20/25 |
| fanin_async_cpu_graph @100K | 57.61 ms | 57.32 ms | −0.5 % | 19/25 |
| chain_cpu_graph @1K (sync control) | 131.8 µs | 133.5 µs | +1.2 % | 8/25 |
| sharded_term_async/async1_* @1K/@100K (4) | — | — | +0.4…+2.4 % | ≤11/25 |
| io_async youpipe rows (4) | — | — | −0.8…−0.1 % | ≤20/25 |
| mixed_load/youpipe_stream_cpu @1K/@100K | — | — | +0.5 / −5.6 % | ≤14/25 |

Every id verdicts noise. Falsified structurally, not only by the floor: the lever's whole mass is ~62 tcache `Vec` builds + ~62 receiver refcount clones ≈ 1–2 µs per node per run, but the async family has no assembly-sensitive row to resolve it on — each `g.run()` lazily builds the async runtime backend, so the @1K ids sit on that ~1 ms fixed cost (side spreads 15–33 %, dominance caps at 19/25), and @100K amortizes per-run assembly to ~0.004 %. The sync twin's −5.9…−10.3 % lived on 130–460 µs rows carrying the same per-worker mass; no async row exists in that regime. The change was reverted; the per-driver `Vec` clone stays. This closes todo #33: the @1K assembly cost is fully attributed on both sides — per-job pool submission (~0.3 µs/job) and the per-edge ring allocation (~1.4 µs) on the sync side, plus the async-only lazy runtime build, are the only members with real mass.

## Async broadcast fan-out ids (2026-11-06)

`graph_shapes` gained `fanout_async_{cheap,cpu}_graph` (@1K/100K): one `source_async` feeder into a `node_async_broadcast` feeding two sinks — the fan-out mirror of the `fanin_async_*` family; until now every async graph id was a unicast 2-in-1-out shape. Purpose: isolate `AsyncBroadcast::deliver`'s unbatched per-item outlet cost — k−1 clones + k awaited `send_cached`s per item (k=2: one clone, two per-edge sends) — the target shape of the batched-delivery lever that landed the same day (`YOUPIPE_ASYNC_OUTLET_BATCH`; readings in "Batched async outlet" below, mechanism in [streaming.md](../streaming.md)). Items stay `u64` per family convention so the ids compare against the diamond/fanin anchors. Instrumentation-only addition, sanity-checked standalone (5 verdict-caliber passes, spreads 0.9–2.5 %, monotone @1K→@100K); no A/B recorded.

## Poll-based async intake: landed (2026-11-06, C1 stage 1)

`mux::drive` used to restart its select loop per completion: every `Event::Done` re-ran `try_claim` (an O(n) round walk), re-constructed the claim future — whose first poll ran the round AGAIN — and, on empty rings, entered `AsyncFanIn::anchor`: three fresh Vecs (`pairs`/`order`/`futs`) plus per-input waker re-registration per park episode, torn down again on the next `Done` (each teardown abandoning every node: one registry-mutex pass, then another on the re-arm). The landing replaces `AsyncIntake::claim() -> impl Future` with `poll_claim(&mut Context) -> Poll<Option<T>>`: the anchor folds into a cursor-ordered by-index poll of every open input (close marks handled in the same scan), `anchor`/`anchor_single`/`FirstReady` and their Vecs are deleted, and `drive`'s select polls the intake inline. The load-bearing constraint the conversion surfaced: a transient `recv_cached` future per poll LOSES the wake (its Drop abandons the node), so the fork gained `AsyncRx::poll_recv_cached` — `poll_item` over the caller's slot with no episode future; on `Pending` the slot-owned waker node stays registered across polls (any-input liveness, todo #14, now pinned by `fanin_poll_claim_marks_closes_and_claims_any_input`), and a steady-state re-poll re-validates in place with one state check per input, no registry mutex. Cancel-safety became structural (no episode exists); the per-impl cancel contract was deleted with the trait method.

A/B (`bench_ab.sh -a base=af704fe -b side=8e539c1 -r 5 --per-id`, the same caliber as the tables above):

| id | base @med | side @med | Δ | dominance |
| --- | --------- | --------- | --- | --------- |
| fanin_async_cheap_graph @100K | 57.16 ms | 55.25 ms | **−3.3 %** | 25/25 |
| fanin_async_cpu_graph @100K | 57.06 ms | 55.29 ms | **−3.1 %** | 25/25 |
| fanin_async_cpu_graph @1K | 1.403 ms | 1.372 ms | **−2.2 %** | 25/25 |
| fanin_async_cheap_graph @1K | 1.389 ms | 1.365 ms | −1.7 % | 25/25 (inside the side's 11.6 % spread) |
| sharded_term_async/async1_* @1K/@100K (6) | — | — | −0.7…+0.3 % | ≤20/25 (noise) |
| sync_fuse/async_pair_cpu_* @1K/@100K (4) | — | — | −0.3…+0.9 % | ≤14/25 (noise) |
| io_async youpipe rows (4) | — | — | −0.1…+0.2 % | noise (dead flat) |
| mixed_load rows (youpipe_stream_cpu + rayon/tokio controls, 6) | — | — | −0.8…+3.8 % | ≤17/25 (noise; the @100K fused row sits in its documented 26–33 % bimodal band with its rayon control at +1.5 %) |

Both @100K primaries clear the 2 % floor at full 25/25 dominance — consistent with deleting, per completion, the future build+drop cycle (n abandon + n re-arm registry-mutex passes) and, per park episode, three mallocs; what remains per `Done` is the refill round + the poll's round walk plus one state check per input. The instant-future residue family (`sharded_term_async/async1_*`, the documented +2.8…+3.7 % knob rows) did NOT move: the single-ring `RxIntake` was already registration-cheap per completion, so the churn this removed was specific to the multi-input fan-in. Stage 2 (per-input tagged wakers over a ready bitmask, killing the O(n) walk per completion wake) was gated on exactly that attribution, which ran the next day and bounded the walk two orders below the action floor — falsified, with the reopening condition, in [dead-ends.md](../dead-ends.md).


## Batched async outlet: landed default-on (2026-11-06, C2)

`AsyncOutlet::deliver` was the last per-item delivery on either engine's hot path: every completion paid its own awaited `send_cached` per edge (k−1 clones + k sends for a broadcast), while completions arrive in clusters — one `FuturesUnordered` wake resolves several futures, and a cheap future resolves on its first inline poll, so the driver re-entered the whole select per item. `YOUPIPE_ASYNC_OUTLET_BATCH` (default on) arms the batched outlet: the driver stages inline-slot completions during refill, drains the rest of the set after the select's first `Done`, and hands the batch to `AsyncOutlet::deliver_batch` — per edge one `try_send_batch` free-run prefix (the fork gained `AsyncTx::try_send_batch`, consumer wakes merged via `fire_n`) plus the per-item awaited fallback (`AsyncSendItem::flush_staged`, the async twin of `SendItem::flush_staged`). The flush always precedes the select's park, so a pending in-flight set cannot delay ready items behind a batch boundary; no EOF/cancel/close exit returns with accepted outputs staged; and the emitted sequence is provably the per-item arm's (`drive_batched_delivery_matches_per_item_sequence` runs one gated schedule through both arms).

Same-binary knob A/B (`bench_ab.sh -a off=wt -b on=wt -E off=YOUPIPE_ASYNC_OUTLET_BATCH=0 -E on=YOUPIPE_ASYNC_OUTLET_BATCH=1 -r 5`, per-id for the graph rows), measured on top of the poll-based-intake baseline:

| id | off @med | on @med | Δ | dominance | verdict |
| --- | --------- | --------- | --- | --------- | ------- |
| fanout_async_cheap_graph @100K | 31.6 ms | 26.53 ms | **−16.0 %** | 25/25 | improvement·stable |
| fanout_async_cpu_graph @100K | 31.7 ms | 26.8 ms | **−15.5 %** | 25/25 | improvement·stable |
| fanin_async_cheap_graph @1K | 1.384 ms | 1.277 ms | **−7.7 %** | 25/25 | improvement·stable |
| fanin_async_cpu_graph @1K | 1.383 ms | 1.278 ms | **−7.6 %** | 25/25 | improvement·stable |
| fanout_async_cheap_graph @1K | 1.21 ms | 1.157 ms | **−4.4 %** | 25/25 | improvement·stable |
| fanin_async_cheap_graph @100K | 55.63 ms | 53.35 ms | **−4.1 %** | 25/25 | improvement |
| fanout_async_cpu_graph @1K | 1.206 ms | 1.158 ms | **−4.0 %** | 25/25 | improvement·stable |
| fanin_async_cpu_graph @100K | 55.47 ms | 53.35 ms | **−3.8 %** | 25/25 | improvement·stable |
| chain_{cheap,cpu}_graph @1K/@100K (4) | — | — | −0.7…+0.2 % | ≤19/25 | noise (sync-only control) |
| sharded_term_async/async1_{cheap,cpu,ordered_cpu} @100K | — | — | **−4.9…−5.7 %** | 25/25 | improvement (on top of the todo #34 baseline) |
| sharded_term_async/async1_* @1K (3) | — | — | −0.6…+0.1 % | ≤17/25 | noise |
| io_async youpipe rows (4) | — | — | −0.4…+0.1 % | ≤19/25 | noise (dead flat — staging does not delay first delivery) |
| mixed_load (youpipe_stream_cpu + rayon/tokio controls, 6) | — | — | −0.6…+1.0 % | ≤13/25 | noise |

Every primary row clears the 2 % floor at full dominance; the @1K broadcast rows carry the fixed runtime-build cost, so their −4 % is the per-item path. The unicast fan-in twin improving as much as it did says the cluster-drain + sender-run amortization (not the clone elision — unicast never clones) carries the win; broadcast keeps its k−1 clones per item by contract. The parky `io_async` shapes staying dead flat is the flush-before-park invariant paying off. Promoted default-on with the A/B above; `"0"` recovers the per-item deliveries.

## Batched async source delivery: landed (2026-11-07, todo #37 / review-r2 N2)

`async_source_task` was the last per-item producer on either engine's async
face: every pull awaited its own `deliver` (`send_cached`) per item — one
sender CAS and one consumer-wake per item on the source→node rings — while
its sync twin (`source_feeder_worker`) already stages `cap`-sized batches
under `YOUPIPE_GRAPH_TX_BATCH`. The source task now runs the same two-phase
rhythm the mux drivers use: pulls that resolve without suspension stage into
a batch flushed through `AsyncDelivery::deliver_batch` (per edge one
`try_send_batch` free-run prefix + the per-item awaited fallback), and the
first *suspension* flushes everything staged BEFORE the task parks on that
pull (flush-on-idle) — a slow pull never delays an already-produced item
behind a batch boundary, so sparse sources keep their per-item latency. The
pull in flight is kept pinned in one slot across polls (hand-pinned, the
`CatchPanic` precedent): a started pull is never dropped, and the burst's
inline polls allocate nothing. Cancel keeps the per-item loop's contract:
the check runs before *starting* a pull, a pull already in flight delivers
its item, nothing further starts (`source_task_cancel_delivers_accepted_
and_inflight_only`). `YOUPIPE_ASYNC_OUTLET_BATCH` gates the cap (`"0"` keeps
the historical per-item loop).

A/B (`bench_ab.sh -a base=114198c -b wt -r 5 --per-id`, graph_shapes):

| id | base @med | wt @med | Δ | dominance | verdict |
| --- | --------- | ------- | --- | --------- | ------- |
| fanout_async_cheap_graph @1K | 1.164 ms | 1.126 ms | **−3.3 %** | 25/25 | improvement·stable |
| fanout_async_cpu_graph @1K | 1.172 ms | 1.133 ms | **−3.3 %** | 25/25 | improvement·stable |
| fanout_async_cpu_graph @100K | 27.29 ms | 26.75 ms | −2.0 | 22/25 | at the floor (leaning) |
| fanin_async_cpu_graph @1K | 1.286 ms | 1.263 ms | −1.8 | 25/25 | noise (consistent lean) |
| fanin_async_cpu_graph @100K | 53.74 ms | 52.96 ms | −1.5 | 24/25 | noise (consistent lean) |
| fanin_async_cheap_graph @1K | 1.282 ms | 1.264 ms | −1.4 | 24/25 | noise (consistent lean) |
| fanout_async_cheap_graph @100K | 26.93 ms | 26.55 ms | −1.4 | 25/25 | noise (consistent lean) |
| fanin_async_cheap_graph @100K | 53.54 ms | 53.08 ms | −0.9 | 19/25 | noise |

All 8 ids lean the same way (the fan-out family is the single-source shape
where the per-item sender CAS and wake live on one task; the fan-in family
splits the same mass over two sources). No-regression family
(`chain_*_graph`, `sharded_term_async/async1_*`, `io_async/*`,
`mixed_load`): every id noise, `io_async` dead flat (±0.2 %, the stream
engine never runs `async_source_task`), the fused @100K row in its
documented bimodal band.

## Graph claim window: landed default-on (2026-11-08, todo #43)

`graph_shapes` gained `chain_async_{cpu,cheap}_graph` (@1K/100K): `source → node(cpu) → node(cpu) → node_async(async bump) → sink`, the graph mirror of `sync_fuse`'s `async_pair_cpu_split` — until now no graph id reached a sync node feeding an async consumer (the `fanin_async`/`fanout_async` families are async-source-fed; their sync twins are pure-sync), which is the exact face the stream engine's backlog-scaled claim window won on (todo #34: a sync stage's span paced by one ring-head CAS per ~2 items under a slow async drain). Node `b` is that face — its workers share one claim source against the mixed ring the async node's M:N drivers drain slowly — while node `a` feeds a pure-sync ring and keeps the fixed share, so one id carries the scope gate's both arms.

The port leaves `FanIn::claim` unchanged: the claim bound it receives per call now comes from a per-worker `ClaimWindow` (double on full claims, collapse to the per-worker share on partial/park — the landed stream rule verbatim). The scope gate is structural, not a runtime switch: the run walk resolves each sync/expand node's `ClaimScope` from its out-edge target kinds (`plan::ClaimScope`, an enum handed to every spawn step — inert for sources/sinks/async nodes), and `exec::claim_knobs` grows the scratch cap to the full batch cap only for `AsyncFed` nodes under `YOUPIPE_CLAIM_SCALE`; pure-sync outputs keep `scratch == share`, which leaves the window inert (byte-for-byte the fixed-share rhythm — the falsified universal window stays falsified, [dead-ends.md](../dead-ends.md)).

Same-binary knob A/B (`bench_ab.sh -E off/on=YOUPIPE_CLAIM_SCALE=0/1`, per-id isolated, 5 interleaved rounds +5 appended on the flagged rows, 32 cores):

| id | off @med | on @med | Δ | dominance | verdict |
|---|---|---|---|---|---|
| `chain_async_cheap_graph/100000` | 19.07 ms | 17.77 ms | **−6.8 %** | 100/100 | improvement |
| `chain_async_cpu_graph/100000` | 18.92 ms | 17.76 ms | **−6.1 %** | 100/100 | improvement |
| `chain_async_{cpu,cheap}_graph/1000` | — | — | +1.2 / +1.2 | ≤44/100 | noise (the fixed lazy-runtime-build row; spreads 12–69 %) |
| `chain_{cpu,cheap}_graph @1K/@100K` (4) | — | — | −2.5…+0.4 | ≤20/25 | noise (pure-sync controls — the window cannot arm in them) |
| `diamond_{cpu,cheap}_graph @1K/@100K` (4) | — | — | −2.1…+0.5 | ≤17/25 | noise |
| `fanin_cheap_graph/100000` | 38.58 ms | 39.33 ms | +1.9 | 41/100 | noise (its known bimodal slow mode — rounds interleave 30.8–41.3 ms on both sides; the shape is pure-sync, the window structurally off) |

Default: on — the knob's existing default now covers the graph face; `ClaimScope` alone decides where it may arm. The @1K lean (+1.2 %) is the larger per-worker staging allocation (scratch 64 vs 2 slots) on rows dominated by the fixed async-runtime build, amortized away at @100K where the win sits. Conservation through the widened claim/staging path is pinned by `sync_node_into_async_node_conserves`.
## Per-run ring recycling: falsified (2026-11-08, todo #45)

The @1K assembly residual's last member with real mass — the per-edge
ring allocation (~1.4 µs/ring, "Per-run assembly attribution") — got its
dedicated lever: the crossfire fork grew `ChannelShared::try_reset`
(claim both endpoint refcounts 0→1, restore the drained ring's stamps
and both waker registries to construction state; the vendored-copy
extension list in its manifest records the surface) and `handoff/
ring_cache.rs` parks each fresh ring's shared handle keyed on (channel
type, capacity), rebuilding the endpoint pair over the parked allocation
on the next same-key construction (`YOUPIPE_RING_CACHE`, default off).
Correctness held everywhere — fork unit tests, the `ring_recycle.rs`
end-to-end suite, full miri (the reset runs on quiescent state: the
Acquire claim CASes happen-after the last endpoint drop's Release
decrement) — but the performance premise was false.

A/B (`bench_ab.sh -a off=wt -b on=wt -E …RING_CACHE=0/1`, 5 per-id
interleaved rounds; the fused `single_stage_*` controls read ±1.3 %,
so the session is drift-clean):

| id | off @med | on @med | Δ | dom on | verdict |
| --- | -------- | ------- | --- | ------ | ------- |
| stream_pipeline/with_fence @1K | 144.4 µs | 178.5 µs | **+23.6 %** | 10/25 | regression (bimodal family: both sides jumped in late rounds, on earlier and deeper) |
| sharded_term/single_unordered_cpu @1K | 199.3 µs | 219.8 µs | +10.3 % | 7/25 | noise (consistent lean) |
| sharded_term/single_unordered_cheap @1K | 199.5 µs | 218.2 µs | +9.3 % | 7/25 | noise (consistent lean) |
| sharded_term/single_ordered_cpu @1K | 204 µs | 218.7 µs | +7.2 % | 10/25 | noise (consistent lean) |
| sharded_term/expand_cheap @1K | 293.3 µs | 310.9 µs | +6.0 % | 9/25 | noise (consistent lean) |
| chain_cheap_graph @1K | 128.4 µs | 131.3 µs | +2.3 % | 10/25 | noise (ceiling was 3.3 %) |
| chain_cheap_graph @100K | 8.602 ms | 8.601 ms | −0.0 % | 14/25 | noise |
| stream_pipeline/with_fence @100K | 8.654 ms | 8.730 ms | +0.9 % | 12/25 | noise |

Falsified premise: glibc's tcache already recycles a run's freed ring
chunks into the next run's allocations, so most of the measured 1.4
µs/ring construction cost is the part `try_reset` pays too (per-slot
stamp initialization, registry re-init) — while the cache adds a global
mutex + linear key scan + vector shifts per construction, ~35
constructions per `with_fence` run (feeder + mid rings + 32 terminal
shards). Net: a small real regression on the stream shapes it targeted,
noise on the graph side. The knob stays default-off (the A/B vehicle
and the fork's reset surface are kept — both miri-clean); the @1K
assembly residual's ring member was later re-gated and landed for the
graph scope alone ("Per-run graph ring recycling: landed" below), the
remainder stays owned by per-job pool submission (re-attributed
2026-12-09, see "Per-run job dispatch attribution" below).

## Async claim batch scoped off the graph fan-in (2026-11-16)

The v0.9.0 → v0.10.0 release A/B flagged `fanin_async_{cpu,cheap}_graph`
@100K +7.1/+5.1 % stable and `fanout_async_{cpu,cheap}_graph` +2.5/+1.8 %
(sync gates noise; @1K rows improved). Attribution legs:

| leg (per-id, 3 interleaved rounds) | verdict |
| --- | --- |
| v0.9.0 unaligned vs v0.9.0 + the 64 B grid (`.cargo/config.toml` control; census 23.3 % → 99.6 % FUNC 64B-aligned) | clean — +2.6/+2.3 % noise on the fanout rows, ≤+1.2 % elsewhere, nothing dominant: the alignment materialization is NOT the release regression (it bounds the cross-commit layout confound at ~2 %, matching the anchor drift) |
| v0.9.0 + grid vs HEAD (same grid) | the regression is source-level: fanin_cpu +7.1 % (0/9), fanin_cheap +5.1 % (0/9), fanout_cpu +2.5 % (0/9) |
| HEAD, `YOUPIPE_ASYNC_OUTLET_BATCH` 64 vs 0 | fanin rows noise (±0.5 %); fanout keeps its −15.5/−12.9 % outlet win — the source-feed batching (ca107dc) is exonerated on fanin |
| HEAD, `YOUPIPE_ASYNC_CLAIM_BATCH` 64 vs 0 | **the cause**: 0 is faster by 5.4 % (fanin_cpu, 0/9), 3.3 % stable (fanin_cheap), 3.2 % (fanout_cheap); the claim=0 medians land on the v0.9.0-grid control's numbers (52.2 vs 51.7 ms etc.), i.e. near-full recovery |

Mechanism: todo #50's claim arm is native only on `RxIntake` (the stream
engine's single-ring intake — its −5.8…−10.5 % station win is the knob's
basis). The graph engine's async nodes ride `AsyncFanIn`, whose
`try_claim_batch` is the per-item fill-loop fallback: no cursor CAS is
amortized, while the arm still reshapes the refill's admission rhythm
(claims staged in a scratch Vec, admitted LIFO, cancel checkpoint at the
claim boundary) for every claimed item. 8bb30f9's landing A/B gated only
stream-engine ids, so the graph face paid the rhythm change unmeasured.

Fix: `AsyncIntake::NATIVE_CLAIM_BATCH` (compile-time gate) — `drive` arms
the claim arm only for intakes whose batch form amortizes a shared cursor
run; fallback intakes keep the historical per-item claims verbatim
(`drive_gate_keeps_fallback_intakes_on_per_item_claims` pins the
discriminating cancel-granularity probe).

## Per-run job dispatch attribution (2026-12-09)

A `chain` @1K run (4 nodes, 3 edges) dispatches 32 pool jobs as **4 batches** — 1 source feeder, 15+15 node workers, 1 sink — and the submission of each batch is a single injector operation, not a per-job one: `GraphCore::dispatch_jobs` → `ComputePool::submit_batch` → `Registry::inject_batch` (`push_n` reserves the batch with one tail CAS per ≤31-slot segment and `Sleep::new_injected_jobs` scans the sleep mask once). Temporary `Instant` probes on `run_graph` (removed after the study; 300–500 runs per read, `taskset 1-31`, medians per run) split the per-run machinery:

| member | per run | note |
| ------ | ------- | ---- |
| submission total | 4.4–8.6 µs | `dispatch_jobs` wall time for all 4 batches |
| `injector push_n` | 3.4–5.9 µs | segment reserve + slot publish (the `WRITE` flag is not the mass, see below) |
| wake scan (`new_injected_jobs`) | 0.2–2.1 µs | 4 scans/run; the first carries the parked-worker futex wakes |
| per-job wrapper (`HeapJob::new` + 3 `Arc` clones) | 0.2–0.7 µs | the whole box-and-clone slice |
| `DoneCounter::dec` | 1.8–7.5 µs | 32 lock round-trips on one mutex-guarded count |

Both follow-up levers stayed under the 2 % floor and left no code behind: a per-batch `Box<[F]>` job representation was falsified by attribution (it only moves the ≤0.7 µs box allocation), and the atomic `DoneCounter` (one `fetch_sub` per job, the mutex taken only on the zero crossing and by a parking waiter) was implemented, tested and reverted after reading `graph_shapes/chain_cpu/1000/graph` **−0.00 % [±0.698 %]** with the `.../stream` control at −0.41 % [±0.42 %] — the per-job decrements overlap the drain, only the last gates `done.wait()`. Numbers and mechanism in [dead-ends.md](../dead-ends.md). The per-node batching the graph side already uses is the maximum the execution-overlap constraint allows (cross-node batching was falsified 2026-11-05 in "Per-run assembly attribution").

A third lever, on the fork side, falsified the table's `push_n` reading itself: the injector's per-slot `fetch_or(WRITE, Release)` publish was replaced with a single `Release` store (sound via one ordering this fork did not have — the block destroy scan has to wait for the slot's `WRITE` bit before it marks `DESTROY`; the full argument is in [dead-ends.md](../dead-ends.md) "Single-store slot publish in the injector fork"). Replay-interleave A/B against the pre-change fingerprint (`graph_shapes` @1K, 256–1024 pairs/id, high confidence):

| id | Δ |
| --- | --- |
| `graph_shapes/chain_cpu/1000/graph` | **+1.47 %** |
| `graph_shapes/diamond_cpu_graph/1000` | **+1.90 %** |
| `graph_shapes/chain_cpu/1000/stream` (same-binary drift control) | −1.38 % |
| `graph_shapes/diamond_cpu_stream/1000` | −1.54 % (inconclusive) |
| `chain_cheap/1000/{graph,stream}`, `diamond_cheap_graph/1000`, `fanin_cheap_graph/1000` | +0.18 / +0.20 / +0.10 / +0.03 % |

Both arms of a pair ride the identical publish path, so the split sign is the binary-layout class, and no cell reaches the 2 % floor: the `WRITE` RMW is not a measurable share of the dispatch, and the 3.4–5.9 µs `push_n` mass is the segment reserve, the block install and the cache-line hand-off to the draining workers. The graph side remains the wrong axis for it, and so is the flag write.

## Deep fan-in async caliber (2026-12-09)

`graph_shapes` gained `fanin_async8_{cpu,cheap}_graph` (@1K/100K): the `fanin_async_*` shape with eight `source_async` feeders into one `node_async`, i.e. 8n items per iteration (800K at the @100K anchor, 4× the n=2 twin). The n=2 ids bound every per-open-input cost at ~0.7 ns/item — two orders under the 2 % action floor ([dead-ends.md](../dead-ends.md), fan-in ready-bit entry) — while the fan-in intake's scans (`AsyncFanIn::poll_claim`, `graph/async_exec.rs`) walk every open input, so their share was expected to scale with the fan-in depth (the measurement below falsifies the per-item scaling). This is the caliber for exactly those per-input members; the n=2 rows stay registered as the shallow-drift controls.

Measured with it (2026-12-09): the todo item's single-walk `AsyncFanIn::poll_claim` refactor (drop the `round()` pre-pass ahead of the waker-armed scan) was implemented, A/B'd and **reverted** — it never leaves the noise band. Replay-interleave A/B (`--compare <pre-change fp> --no-resume`, one baseline binary per pre-change tree, 32 cores, `taskset 1-31`, two sessions in fresh processes):

| id | session A | session B |
| --- | -------- | --------- |
| `fanin_async8_cpu_graph/100000` | +0.07 % [−0.64,+0.78] (204.7 ms) | −1.01 % [−1.96,−0.03] (208.9 ms) |
| `fanin_async8_cheap_graph/100000` | −0.31 % [−1.75,+1.12] (204.0 ms) | −0.07 % [−1.08,+0.94] (206.6 ms) |
| drift controls @100K, session B | — | `chain_async_*` +0.35/−0.99, `diamond_*` +0.32/−0.26, `fanin_cheap_graph` −0.28, `fanout_async_*` −1.73/−0.73 |
| `fanin_async8_*/1000` | cpu −1.38, cheap +9.8 | cpu −13.3, cheap +1.4 |

The @1K rows are the fixed lazy-runtime-build cells (12–69 % spreads, one draw each); session A's `fanin_cheap_graph/100000` control flipped into that id's documented bimodal slow mode (+34 % on 4 pairs) and session B re-read it at −0.28 %, which is why session B carries the control row.

Attribution of the absent effect (hotpath, `hotpath-profile graph-fanin8-async 100000 5` — the 8-source twin added next to the existing `graph-fanin-async` scenario, one process per scenario): `AsyncReceiver::try_recv` 6.10 M calls = **1.53/item before, 5.94 M = 1.49/item after**; the n=2 control reads 1.05/item and the n=1 `graph-chain-async` 1.00/item. The removed pre-pass was therefore worth **0.04 calls/item** (≈0.4 ns at the probe's 10 ns p50, ~0.2 % of a 255 ns/item row): it returns at the first ready input, so only an all-empty poll duplicates the full walk, and park episodes per admitted item do not grow with the fan-in depth. The remaining 0.5 calls/item over the n=1 control belong to the refill round (`try_claim`), which the refactor keeps. Numbers, mechanism and the reopen condition in [dead-ends.md](../dead-ends.md).

## Assembly-only ids (2026-12-09)

`graph_shapes` gained `assembly_empty_graph/0` and `assembly_one_graph/1`: the `chain_cpu` topology (source → cpu → cpu → sink, 4 nodes / 3 edges / 32 pool jobs) driven with zero and with one source item, one registration each. There is no size axis — the measured body IS the per-run assembly: plan validation + topological walk, the three edge rings, the spawn dispatch of all 32 jobs, and the drain gate. Every graph id before this mixed that per-run mass into a 130–460 µs per-item row, so a lever's share could only be read off a wider row or through a temporary `Instant` probe inside `run_graph` (both attribution studies did the latter, and removed it afterwards).

The empty source still spawns every worker: the source feeder's job and both node worker batches are dispatched during the walk, before any of them runs, and no stage short-circuits on an empty iterator — the 32 pool jobs are the measured cost. `assembly_one` minus `assembly_empty` is one item's transit through the assembled pipeline.

| id | time/iter (fresh draws) |
| --- | --- |
| `assembly_empty_graph/0` | 44.6 / 45.6 µs |
| `assembly_one_graph/1` | 44.5 / 46.8 µs |

The 1-item transit sits inside the row's spread: the assembly is the run. The @1K chain row (127–130 µs) therefore carries ~35 % per-run assembly, and this row's own spread (1–2 % ≈ 0.5–1 µs) is one to two orders tighter than the 130–460 µs rows the standing per-run levers (per-run ring construction, per-worker sender/receiver set builds, the `push_n` submit share) were last gated on. The input-size-aware node division moved both sides of that ratio without flattening it: 34.4 µs for the chain row against 15.2–16.1 µs for the assembly, i.e. ~45 % ("Current posture" above). The first re-read against it (per-run ring construction) landed, see "Per-run graph ring recycling: landed" below.

## Per-run assembly attribution on the assembly-only caliber (2026-12-09)

The assembly-only ids were re-attributed phase-by-phase with a temporary `Instant` probe (env-gated, removed after the study; 512-run windows on `assembly_empty_graph/0`, `taskset -c 1-31`, ns/run):

| run phase | per run | share | note |
| --------- | -------- | ----- | ---- |
| builder registration (`graph()` + 4 node + 3 edge calls) | 1.03 µs | 2.4 % | 4 name `Arc<str>` builds, 4 `Box`ed spawn steps, 3 `Box`ed connectors |
| `validate_and_order` + uncollected-sink scan | 0.57 µs | 1.3 % | name + edge-pair `HashSet`s, adjacency `Vec<Vec>`, Kahn `VecDeque` |
| `resolve_budget` + pool admission | 0.50 µs | 1.2 % | `admit`'s lease CAS + per-node worker split |
| spawner/`total_workers`/`GraphCore` build | 0.05 µs | 0.1 % | three `Arc` builds, no async backend in this shape |
| out-edge bundling + topo reorder | 0.63 µs | 1.5 % | `buffer_pins`/`kinds`/`pos`/`slots`/`ordered` (5 `Vec`s) |
| edge-channel creation (3 rings) | 5.1 µs | 12 % | 1.7 µs/ring **after** ring recycling |
| spawn walk incl. pool submission | 15.4 µs | 36 % | per-worker `FanIn`/`Delivery`/cancel builds are 0.7 µs of it |
| — of which `submit_batch` (4 batches) | 14.7 µs | 34 % | 1 source + 15 + 15 + 1 jobs, one injector `push_n` + wake scan each; split below: `push_n` 12.9, wake scan 2.05 |
| drain gate `done.wait()` | 18.3 µs | 43 % | |
| — outstanding-jobs tail (walk end → last completion) | 14.7 µs | 34 % | the 32 jobs' wake-and-run latency |
| — waiter wake (last completion → return) | 3.6 µs | 8.5 % | `notify_all` → the caller's futex wake + re-lock |
| total `run_graph` | 41.3 µs | | the bench row reads 42.4 µs incl. the builder registration above |

Consequences for what is reachable from `graph/`:

- **78 % of the row is pool wake mechanism**: the injector's per-batch `push_n` + wake scan (`Sleep::new_injected_jobs`, inside the 14.7 µs submit; the scan itself is 2.05 µs, see the next section) plus the drain's outstanding-jobs tail. The empty source makes the tail a pure wake cascade — the feeder's job closes its sender, then each of the three hops' parked workers must be woken to see the closed ring (feeder → node `a` → node `b` → sink), ~5 µs per hop. Both members sit in `executor/compute` / the data-plane channel close path, not in the graph walk. The tail's split (later study, "Drain tail: the close cascade is not the tail" below) drops the cascade reading: the hops' closes land during the walk and cost ~1–3 µs, while the tail is the last batches' own dispatch→start latency plus the waiter wake.
- **12 % is ring initialization**: the recycling lever already took the constructor's share; what is left is `try_reset`'s per-slot stamp and waker-registry re-init on 3 × 256-slot rings.
- **Graph-owned mass is ~3.4 µs (8 %)**: builder registration 1.0, validate+bundle 1.2, closure builds 0.7, budget 0.5. No member of that set carries 2 % of the row on its own, and the @1K integration rows (125 µs, 4–6 % spread) cannot resolve a share below ~2.5 µs.
- **The one graph-owned member above the floor is the drain waiter's wake (3.6 µs, 8.5 % of the row)**; its lever was implemented and falsified, see [dead-ends.md](../dead-ends.md) "Drain-gate pre-park poll".

## `submit_batch`'s injector split: `push_n` carries 86 % (2026-12-09)

The assembly-only pair's 14.7 µs `submit_batch` share (item 1 of todograph `graph-run-pool-wake`) was split with a temporary `Instant` probe inside `Registry::inject_batch` (env-gated, removed after the study; per-batch-size buckets, cumulative counters flushed every 4096 calls, `taskset -c 1-31`, the assembly pair's own iteration loop as the caliber; the three `Instant::now` calls plus the probe's bookkeeping inflate each recorded span by a few tens of ns, ≈0.3 µs/run of the measured total ≈2 %):

| batch | `push_n` | wake scan (`new_injected_jobs`) | sleepers woken |
| ----- | -------- | ------------------------------- | -------------- |
| 1 job (source, sink) | 1.69 µs | 0.31 µs | 0.07 |
| 15 jobs (the two node batches) | 4.75 µs | 0.72 µs | 0.20 |

Per `chain` run: `push_n` **12.9 µs (86 %)**, wake scan **2.05 µs (14 %)**, total 14.9 µs — the table above's 14.7 µs to 1.2 %. `push_n` is not per-slot linear: a 1-job batch already pays 1.7 µs, so ~1.5 µs is per-call (segment reservation and block install on the injector tail plus the cache-line hand-off to the probing workers — where the single-store-publish falsification located the mass) and ~0.2 µs/slot.

Both wake-side levers the item named close on this attribution, nothing landed:

- **Skipping already-running workers in the scan**: `SleepMask` holds parked bits only, and this caliber finds 0.13 sleepers per batch (0.5 per run) — the back-to-back bench loop keeps the pool out of `condvar.wait`, so the 0.3–0.7 µs per call is the poster-side protocol floor (`fence(SeqCst)` plus the packed-counter `SeqCst` RMW), not the mask walk. Dropping that fence pair is the closed 2026-10-20 falsification (no-lost-wake rests on exactly it).
- **Per-run wake coalescing at the injector**: at most 3 of the 4 notifications can merge, ≤1.5 µs of a 42 µs row, and every merge holds a node batch's workers back past the next node's assembly — the execution-overlap loss that falsified cross-node batching (2026-11-05).

The row's submit mass is therefore `push_n`'s per-batch publish, unreachable from the graph side (already per-node batched; the fork's single-store publish is falsified, `13bd6b4` + todograph `injector-batch-publish`). Caliber caveat: the bench loop runs the pair back to back, so the pool never reaches `condvar.wait` and the split measures the poster-side protocol floor; a cold run pays real futex wake-ups per batch, which then land in the outstanding-jobs tail. The relative order stands either way: every woken worker also costs one `push_n`'d job.

## Per-run graph ring recycling: landed default-on (2026-12-09)

`YOUPIPE_GRAPH_RING_CACHE` re-opens the falsified ring cache (above) for the graph engine only (`handoff::graph_ring_recycle_enabled`, default on; `YOUPIPE_RING_CACHE=1` still enables it everywhere, the global scope stays default-off for the stream spawn walk's ~35 rings per run). The graph faces are the cache's target shape: a `chain` run constructs 3 edge rings (~1.4 µs each, "Per-run assembly attribution") and no per-item row hides that mass. The reuse returns ~0.6 µs/ring, not the whole constructor cost — `try_reset` pays the per-slot stamp and registry re-initialization too, exactly the falsified finding above — so the run reads −4.3 % instead of −10 %.

A/B (replay interleave of the SAME binary — parent `YOUPIPE_GRAPH_RING_CACHE=0`, `--worker-env YOUPIPE_GRAPH_RING_CACHE=1`, `--track-env YOUPIPE_GRAPH_RING_CACHE`; `taskset -c 1-31`, `--precision 2 --min-samples 32 --max-time 20s --confirm-draws 1`, 32 pairs, fresh-process confirmation draws):

| id | time/iter | Δ | verdict |
| --- | --------- | --- | ------- |
| `assembly_empty_graph/0` | 45.37 µs | **−4.33 % [±1.46]** (confirm draw −5.68 %) | improved |
| `assembly_one_graph/1` | 48.33 µs | −4.57 % [±1.16] (confirm draw +0.26 %) | unconfirmed (that row's ±2 µs jitter is one item's whole transit) |
| `chain_cheap/1000/graph` | 124.51 µs | −1.59 % | improved |
| `chain_cpu/1000/graph` | 124.33 µs | −4.27 % | unconfirmed |
| `diamond_{cpu,cheap}_graph/1000`, `fanin_cheap_graph/1000`, `fanout_async_cpu_graph/1000` | 138–437 µs | −2.50…−1.00 | improved / inconclusive (cap) |
| the chain `ab_pair` rows @1K | — | −11.93 % / −6.65 % | improved, but the knob-identical stream arms drifted +0.9…+1.6 % between the two runs, so most of that pair gain is the drift, not the graph arm |
| every `@100K` cell | — | −5.08…+2.23 | inconclusive (cap) / unchanged |

The @100K cells cannot resolve this lever by mechanism: ~2 µs of per-run reuse against an 8.7–208 ms row is ≤0.03 %, far under both the family's spread and the harness's noise band. The one positive lean, `fanin_cheap_graph/100000` +2.23 % (CI excludes 0, inconclusive/cap), is that id's documented bimodal cell (the same shape's @1K twin reads −2.34 %), not the cache. The @1K graph arms lean −1.0…−4.3 % against a +0.9…+1.6 % session bias read on the knob-identical stream arms — no regression beyond that floor; the async @1K cells (the lazy-runtime-build rows with 12–69 % spreads) stay inconclusive, `fanin_async8_cpu_graph/1000`'s +14.2 % included.

Observable trade (shared with the global knob, `ring_cache.rs` module docs): a cancelled run's leftover items stay inside the parked ring until the next same-key construction or an eviction, i.e. their drops can be deferred past run end. Bounded by the cache budgets (≤48 entries, ≤64 KiB per ring, ≤2 MiB total); normal EOF runs drain every ring, so nothing defers.

The remaining per-run assembly is the pool's dispatch and wake mechanism on both sides of the drain (the injector's per-batch `push_n` — 12.9 µs, 86 % of the submit's 14.9 µs, the wake scan only 2.05 µs — and the close cascade's job wake tail) plus the rings' `try_reset` residue, all outside `graph/`; the phase split is in "Per-run assembly attribution on the assembly-only caliber" and "`submit_batch`'s injector split" above.

## Edge-ring capacity shape scan: falsified (2026-12-09)

Item 3 of todograph `graph-run-pool-wake`: the assembly pair's 5.1 µs of edge-channel creation (3 × 256-slot rings) is the one per-run member a graph-side policy can reach, since capacity resolution is the only graph-owned input to it — `buffer_size` (default 256) is a user-visible default shared with the stream engine, and every unpinned graph edge takes it through the stream floor `max(buffer_size, producers × 4)`.

Method: a temporary env probe (`YOUPIPE_GRAPH_EDGE_CAP`, removed with the study) clamped the unpinned edge capacity *after* that floor in `graph/exec.rs`'s bundling loop, so the scan also walks below the 15-worker edges' 60-slot floor; per-node `NodeOptions::buffer` pins stayed untouched. Same-binary tourbillon replay interleave, release `codegen-units = 1`, `taskset -c 1-31`: base runs at 256 (parent env, `--track-env YOUPIPE_GRAPH_EDGE_CAP`, one per filter, fingerprint `4908744c`), then one comparison per capacity with `--compare 4908744c --worker-env YOUPIPE_GRAPH_EDGE_CAP=<cap>`, `--precision 2 --min-samples 32 --max-time 20s --confirm-draws 2 --no-ab`. Rows: the assembly pair, every `graph_shapes` graph cell at 1K and 100K, and the `chain_*` stream solo arms as drift controls. Δ % against 256 slots; `*` = the fresh-process confirmation draw agreed, unmarked = inconclusive or unconfirmed.

| row | 8 | 16 | 32 | 64 | 512 | 1024 |
| --- | --- | --- | --- | --- | --- | --- |
| `assembly_empty_graph/0` | −2.0* | −3.1* | −4.4* | −2.1 | +2.2 | −0.3 |
| `chain_cpu/1000/graph` | +793.5* | +189.9* | +52.4* | +14.1* | −0.4 | −1.8 |
| `chain_cpu/100000/graph` | +903.3 | +76.8* | +20.5* | +7.1* | −0.2 | +3.5 |
| `diamond_cpu_graph/1000` | +187.4* | +72.7* | +38.5* | +15.8* | +0.5 | +0.1 |
| `diamond_cpu_graph/100000` | +188.8* | +75.4* | +43.4* | +15.7* | −2.8 | +7.2 |
| `fanin_cheap_graph/1000` | +331.6* | +301.0* | +149.0* | +37.2* | +1.5 | −11.8 |
| `fanin_cheap_graph/100000` | +297.6 | +300.4 | +157.7 | −1.1 | +0.1 | +5.7 |
| `fanin_async_cheap_graph/1000` | +92.2* | +61.0* | +54.6* | +33.5* | −7.6 | −4.9* |
| `fanin_async_cheap_graph/100000` | +111.5 | +104.5 | +86.7 | +29.9 | −7.4 | −11.6 |
| `fanout_async_cpu_graph/100000` | +168.7 | +168.3 | +140.0 | +112.5 | −4.6 | −6.5 |
| `chain_async_cpu_graph/1000` | +93.6* | +55.0* | +36.5* | +18.3* | −1.1 | −3.7* |
| `chain_async_cpu_graph/100000` | +490.7 | +279.0 | +188.1 | +117.5* | −2.9 | −5.0 |
| `chain_cpu/1000/stream` (control) | −4.0 | +3.4 | +0.3 | +0.0 | −0.3 | −0.0 |

Verdict: **no capacity policy lands, neither graph-side nor on the shared default.** Shrinking pays nothing that survives integration. The assembly pair returns 1.8 µs at 32 slots (−4.4 %, the probe's best point; −3.1 % at 16, −2.0 % at 8), while the integration cells move up at 64 slots by +7.1 % or more (`fanin_cheap_graph/100000`'s −1.1 % is that cell's documented bimodal mode at the noise floor), by +20…+55 % at 32 and up to +900 % at 8. The trade the item named (construction for backpressure/parking) is real but one-sided: a shallow ring multiplies producer parking, which costs hundreds of ns per item on the cheap shapes and is unrecoverable from a 1.8 µs per-run saving. Growing the rings is flat on the sync cells (−2.8…+7.2 %, mixed signs, all unconfirmed) and pays only on the async-fed cells (−3.4…−21.4 % @1K, −2.6…−11.6 % @100K), i.e. a throughput lever with its own gate rather than an assembly one, recorded as todograph `graph-async-edge-depth`. A floor-respecting variant of the probe (cap applied inside the floor, so the two 15-worker edges resolve `max(cap, 60)`) read −2.9 / −5.0 % on the assembly pair at 64 slots, so both forms agree.

The construction mass is therefore not capacity-shaped to begin with: 1.8 µs for 672 removed slots (3 × 224) is ~2.7 ns per slot, the `try_reset` stamp loop, while the residue per ring is ~1.0 µs of cache lookup (mutex, `TypeId` + capacity key scan), endpoint rebuild and `try_reset`'s registry clears, which no capacity value reaches. The per-run member closes by attribution, not by a knob; reopening needs a fork-side reset that skips the per-slot re-stamp (the fork's `try_reset` is the boundary).

Shared-default arm and stream scope: the same probe is graph-scoped by construction (the stream engine's factories never read it), and the `chain_*` stream arms above sit inside their 1K noise band (≤4.0 % unconfirmed) and at ≤0.7 % @100K. An explicit stream-side read of the shared default was not run: the 64- and 32-slot columns already price `buffer_size = 64/32` on the graph data plane, where a single-producer edge resolves the identical `max(buffer_size, producers × 4)`, and they lose 7…55 %; under the stream engine, edges with more than 16 producers would additionally floor at `producers × 4`, i.e. be deeper than the probed rings. `sharded_term/single_*` (comparison at the 32-slot probe) is the stream control that ran: the 10K midpoints read +0.12/−0.50/+0.03/−0.33/−6.07/−0.02 % (two unchanged verdicts, the other four inconclusive) and the 1K/100K cells swing ±25 % unconfirmed, the family's documented 100K resolution limit. `stream_pipeline/with_fence` needs a `tokio-runtime` rebuild and only guards arm (b), which the graph rows exclude above.

## Async-fed edge rings: landed per node (2026-12-09)

The scan above left one scope standing: an edge into an async node is drained at that node's in-flight admission bound (`io_concurrency`, default 128 → 31 drivers under the bench runtime), so a `buffer_size` ring parks producers far below the bound, while every sync-fed cell is flat. The landed rule is static on the topology (`graph/exec.rs` `unpinned_edge_capacity`): an async node carries a ring budget of 8 × its resolved in-flight bound (`ASYNC_FED_EDGE_DEPTH`), split across its in-edges — 1024 slots for one input, 512 at two, and the configured ring from eight inputs up, where the split drops to 128 and the stream floor `max(buffer_size, producers × 4)` takes over. Sync consumers keep their resolved value verbatim, explicit `NodeOptions::buffer` pins are untouched, and the shared `buffer_size` default stays 256 on both engines (the async→sync bridge and the stream engine's rings are outside this scope). No runtime feedback: the rule reads only the edge's consumer kind and in-degree, both already pinned by the builder.

Per-edge scoping, landed first and reverted the same day: giving every in-edge the full budget (1024 slots) tripped the deep fan-in. The first gate ran against a build from before the async-runtime recycling (`cd90bef`), whose 1K async rows carry the per-run runtime build; rebasing onto main `6f54d32` and re-measuring (1K async rows are 0.2–1.6 ms now, not 2.5 ms) read `fanin_async8_{cheap,cpu}_graph/1000` **+38.30 / +38.52 %** (confirmed) while the 2-source fan-in (−31.16 / −40.66 %), `chain_async` (−19.55 / −15.55 %) and `fanout_async` (−14.64 / −11.23 %) improved. The deep fan-in pays 8 × the ring mass for no admission gain: the node's in-flight items drain all inputs together, so the budget belongs to the node.

Protocol (per-node gate): cross-build tourbillon replay interleave (`--compare <fp>`, the stored main `6f54d32` build, fingerprint `3d0ac408`), `taskset -c 1-31`, base and candidate under identical flags (`--precision 2 --min-samples 32 --max-time 20s --no-ab --no-resume --confirm-draws 2`), filter `_graph/1000` (matches both size anchors, so the @100K cells are in the same file). Every graph id, candidate medians against the base run:

| id | base | candidate | Δ | verdict |
| --- | --- | --- | --- | --- |
| `fanin_async_cheap_graph/1000` | 453.3 µs | 362.9 µs | **−19.52 %** | improved |
| `fanin_async_cpu_graph/1000` | 444.6 µs | 366.8 µs | **−17.88 %** | improved |
| `chain_async_cheap_graph/1000` | 245.5 µs | 208.1 µs | **−17.42 %** | improved |
| `chain_async_cpu_graph/1000` | 242.1 µs | 209.3 µs | **−16.92 %** | improved |
| `fanout_async_cheap_graph/1000` | 312.1 µs | 280.2 µs | **−14.09 %** | improved |
| `fanout_async_cpu_graph/1000` | 317.8 µs | 277.6 µs | **−13.49 %** | improved |
| `fanin_async8_cheap_graph/1000` | 1.676 ms | 1.968 ms | +14.74 % | inconclusive (row noise, see below) |
| `fanin_async8_cpu_graph/1000` | 1.622 ms | 1.603 ms | +5.18 % | regressed verdict, draw skipped (row floor below) |
| `fanin_async_cpu_graph/100000` | 51.26 ms | 50.84 ms | −2.31 % | improved |
| `fanin_async_cheap_graph/100000` | 51.26 ms | 50.50 ms | −1.50 % | inconclusive |
| `chain_async_cpu_graph/100000` | 18.26 ms | 17.08 ms | −4.08 % | improved |
| `chain_async_cheap_graph/100000` | 18.62 ms | 17.95 ms | −4.77 % | inconclusive |
| `fanout_async_cpu_graph/100000` | 24.97 ms | 24.67 ms | −3.56 % | improved |
| `fanout_async_cheap_graph/100000` | 25.18 ms | 24.26 ms | −2.08 % | improved |
| `fanin_async8_{cheap,cpu}_graph/100000` | 204.3 / 203.2 ms | 203.0 / 202.3 ms | +1.04 / +0.52 % | inconclusive (the split's floor: this shape keeps 256) |
| `diamond_cheap_graph/{1000,100000}` | 0.144 / 10.91 ms | 0.141 / 10.43 ms | +0.65 / −0.74 % | unchanged / inconclusive |
| `diamond_cpu_graph/{1000,100000}` | 0.145 / 10.42 ms | 0.147 / 10.49 ms | +0.25 / +0.32 % | unchanged / inconclusive |
| `fanin_cheap_graph/{1000,100000}` | 0.420 ms / 40.49 ms | 0.416 / 39.77 ms | −1.13 / +0.60 % | inconclusive |

The shallow async shapes carry the rule: −13.5…−19.5 % at 1K (all confirmed draws) and −1.5…−4.8 % at 100K, the sync graph cells stay inside their noise band, and the deep fan-in rows sit at their floor by construction — the per-edge version's −5.5 % @100K on `fanin_async8_*` is what the split gives back.

The two deep 1K cells cannot resolve a ±20 % effect: the 8-source row carries 8 × the items of the 2-source one at a similar per-item cost and a bimodal tail (batch samples 2–16 ms), and a same-binary placebo — the landed binary replayed against its own stored run (`--compare fea8ee62`, 32 pairs, same flags) — reads **+23.19 %** (inconclusive) on `fanin_async8_cheap_graph/1000` and +4.59 % on the `cpu` twin. The rule's own contribution on those rows is priced by a temporary env probe (`YOUPIPE_GRAPH_ASYNC_DEPTH=0`, removed with the study; the shape resolves the identical 256 by construction): with the rule off, `chain_async_*` reads +22.6/+22.7 %, `fanin_async_*` +22.8/+24.9 % and `fanout_async_*` +13.2/+14.8 % slower at 1K (confirmed), and the deep fan-in twins +3.96 (inconclusive) / +9.83 % (unconfirmed). So the @1K deep-fan-in deltas above are the row's own floor, not a cost of the rule.

Residual: the scan's larger gains (−7.4…−11.6 % on `fanin_async` at 1024, −4.6…−6.5 % on `fanout_async`) were measured with every edge clamped, i.e. the async→sync bridge rings included; the node→sink bridge stays 256 here, so its share is still uncollected. Reopening condition: widen the async→sync bridge edges under their own A/B, gated on `fanout_async_*` and the async `chain_*` sink side.

## Drain tail: the close cascade is not the tail (2026-12-09)

Item 2 of todograph `graph-run-pool-wake`: the phase table's 14.7 µs "outstanding-jobs tail" (walk end → last completion) was hypothesized to be the serial close cascade — the feeder's sender drops, then each hop's parked workers must be woken to observe the closed ring (feeder → `a` → `b` → sink), ~5 µs per hop. Measured with a temporary env-gated capture (`YOUPIPE_GRAPH_PROBE`, removed after the study): every pool job of a run stamped at dispatch (the spawn walk reaching its node), start (the worker body entering) and exit (the body returned, i.e. its output senders dropped), plus the run's walk-end, count-zero and caller-return stamps. One line per run; medians over 544 runs of the `assembly_empty_graph` body, `taskset -c 1-31`.

Absolute stamps (median per run, µs):

| run stamp | dispatch | start | exit |
| --------- | -------- | ----- | ---- |
| feeder job | 0.97 | 4.02 | 4.73 |
| `a` batch (14 jobs) | 3.39 | 8.96 | 10.19 |
| `b` batch (14 jobs) | 17.91 | 23.55 | 28.84 |
| sink job | 23.62 | 26.34 | 38.51 |

Per-run deltas (medians; a run is not the sum of its medians), walk end 24.69 µs:

| delta | per run | reading |
| ----- | ------- | ------- |
| feeder exit → `a`'s first start | 3.12 | the feeder's close lands 20 µs before the walk ends |
| per-hop exit ramp (p5→p95 of exits) | 3.71 (`a`) / 3.63 (`b`) | the crowd ramp, `a` and `b` |
| `a`'s last exit → `b`'s first start | 11.67 | `b`'s batch is still being dispatched by the walk (start median 23.55) |
| `b`'s last exit → sink exit | 0.31 | the sink's own wake is free; it decs and returns |
| last completion → caller return | 3.78 | the drain waiter's wake (already falsified as a lever) |
| walk end → count zero | 13.42 | reproduces the phase table's 14.7 µs |

Batch submit → worker start (max dispatch stamp of the batch → its workers' first/last start):

| batch | first start | last start |
| ----- | ----------- | ---------- |
| feeder job (1) | 2.98 | 2.98 |
| `a` (14) | 1.91 | 8.15 |
| `b` (14) | 0.53 | 3.29 |
| sink job (1) | 2.62 | 2.62 |

Verdict: **not a serial close cascade at the default worker count.** Most downstream workers never park at all: 79 % of node `a`'s and 64 % of node `b`'s jobs exit within 0.5 µs of starting (their first claim already found the ring closed), and the median park is 0.31 / 0.41 µs, so the three closes cost ~1–3 µs of the 42 µs row between them. The 13.4 µs tail is instead the last batches' own pool dispatch latency — every single-job batch pays 2.6–3.0 µs from submit to start, and the 14-job `b` batch's workers start 0.5–3.3 µs after its submit — plus the stitched EOF exits of the `b` batch (13 of its 14 jobs and the sink exit after the walk end) and the documented 3.8 µs waiter wake. The dispatch→start member is item 1's `push_n`/wake-scan-owned mass, and it is what the drain actually waits on.

The serial chain price shows up only when the cascade is exposed. Control with `SyncStageOptions::workers(1)` on both nodes (4 jobs, 384 runs): walk end 4.65 µs, tail **7.17 µs**, every job exits after the walk end, median park 0.93 µs (`a`) / 1.54 µs (`b`), **0.21 µs** from one hop's close to the next hop's start, and 2.9–3.8 µs submit→start for each of the four single jobs — i.e. **1.0–1.8 µs per hop** of close propagation, one `Thread::park` release per hop, `RegistryMulti::close` popping and unparking every registered receiver under the registry mutex. At 14 workers per hop those releases ride the batch's own start stagger, which is the stall the "~5 µs per hop" statistic mistook for the cascade.

No lever lands: the exposed chain member is crossfire's blocking-waker close path (per-thread `park` is design C, a fork edit outside this scope), the crowd ramp it was thought to be is not in the row, and the two members the tail does hold — the batch dispatch→start latency and the waiter wake — are the closed item 1 and the falsified drain-gate poll. Caliber caveat: this session's box carried co-tenant load (load average 16, `bees` + `kswapd`), so the per-run tail ranges p10 5.3 / p50 13.4 / p90 39.5 µs; the phase totals still reproduce the table (walk end 24.7 µs incl. probe overhead vs 23.3 µs of phases, tail 13.4 vs 14.7, waiter 3.8 vs 3.6), and the structural reads above are per-run deltas and p5/p95 spreads, not totals. Reopening condition: a close/wake path that releases a hop's parked peers in one syscall — nothing on the graph side shortens a `Thread::park` release.
## Input-size-aware node division (2026-12-09)

`resolve_budget` (`graph/exec.rs`) divided the pool equally across the sync/expand nodes at every `n`, while the stream engine had been `n`-aware since the same window ([streaming.md](streaming.md) "Input-size-aware worker division"). The graph's unpinned nodes now take the same rule: `min(equal split of the remaining workers, ceil(n / 512))` (`WORKER_ITEM_QUANTUM` / `item_worker_cap`, shared with the stream engine in `builder/admission.rs`). Explicit `NodeOptions::workers` pins are deducted before the division and never capped; above `512 × pool_threads` items (16K at the default 32-core pool) the cap is inert.

`n` is the run's source size (`GraphPlan::source_items`). Graph sources are lazy iterators, so a source contributes its exact length when its `size_hint` is exact (`Vec`, slices, ranges), and one whose length is only known after it runs (`source_async`, a filtered iterator) leaves the whole run's `n` unknown — the pool's equal split then stands, i.e. the pre-rule behavior. No runtime feedback. The cap is the division: the lease reservation (`admit`'s `worker_need`), each node's claim share (`per_worker_claim_cap` over the grant) and the edge capacities (`max(buffer_size, producers × 4)` with `producers` = the node's grant) all follow the reduced topology.

Protocol: cross-build tourbillon replay interleave (`--compare fea8ee62`, the parent build re-spawned from the history cache), `taskset -c 1-31`, identical flags on both sides (`--precision 2 --min-samples 32 --max-time 10s --no-resume --confirm-draws 2`). `graph_shapes` only, no filter:

| id | base | candidate | Δ | verdict |
| --- | --- | --- | --- | --- |
| `chain_cpu/1000/graph` | 120.9 µs | 34.5 µs | **−71.50 %** | improved (confirmed) |
| `chain_cheap/1000/graph` | 120.6 µs | 34.5 µs | **−71.39 %** | improved (confirmed) |
| `diamond_cpu_graph/1000` | 137.0 µs | 56.3 µs | **−58.89 %** | improved (confirmed) |
| `diamond_cheap_graph/1000` | 138.2 µs | 56.3 µs | **−59.25 %** | improved (confirmed) |
| `fanin_cheap_graph/1000` | 301.2 µs | 67.7 µs | **−77.53 %** | improved (confirmed) |
| `assembly_empty_graph/0` | 40.9 µs | 15.5 µs | **−62.09 %** | improved (confirmed) |
| `assembly_one_graph/1` | 44.2 µs | 15.4 µs | **−65.19 %** | improved (confirmed) |
| `chain_async_cpu_graph/1000` | 208.0 µs | 241.9 µs | +16.27 % | regressed (placement, below) |
| `chain_async_cheap_graph/1000` | 208.0 µs | 245.2 µs | +17.93 % | regressed (placement, below) |
| `chain_*_graph/100000`, `diamond_*_graph/100000` | — | — | −0.66…+1.39 % | inconclusive / unchanged (cap-inert) |
| `fanin_cheap_graph/100000` | 43.56 ms | 41.58 ms | −4.55 % | improved (draw skipped; that cell's documented bimodal mode) |
| `fanin_async_cheap_graph/100000` | 49.49 ms | 50.88 ms | +2.81 % | regressed verdict (draw skipped; `source_async`: the rule never applies, family bimodality) |
| `fanin_async8_*_graph/1000` | 1.48–2.07 ms | 1.90–2.06 ms | +39.5 / −8.5 % | inconclusive / improved (draw skipped; the deep fan-in's ±23 % floor, "Async-fed edge rings") |
| `fanout_async_*_graph/{1000,100000}`, `fanin_async_*_graph/{1000,100000}` | — | — | −0.14…+1.24 % | inconclusive / unchanged |
| drift controls: `chain_{cpu,cheap}/1000/stream`, `diamond_cpu_stream/1000` | — | — | −0.28 / −0.34 / −0.71 % | unchanged / inconclusive |
| drift controls: the same three at @100K | — | — | −1.11…−0.03 % | inconclusive / unchanged |
| rayon anchors (`sync_cpu_heavy`, separate target): `youpipe_par_map`, `rayon_par_iter`, `sequential` | — | — | +2.48 / +2.26 / −2.53 % @1K, +0.31 / +0.15 / −0.64 % @100K | inconclusive (unconfirmed) / unchanged |

Readings:

- The sync @1K graph rows move with the topology they build, not with their per-item work: the `chain` arm's 2 nodes go 15 → 2 workers each, the diamond's 4 nodes 7 → 2, the fan-in's single node 30 → 4 (`n` = 2000 for its two sources). The assembly pair confirms the mechanism directly: that topology's total pool-job count drops from 32 to 6, and the whole per-run assembly (plan walk, three edge rings, the spawn dispatch, the drain gate) reads 15.5 µs instead of 40.9. The same move collapses the `chain_*` graph-vs-stream @1K gap to ~2.5 µs (34.5 vs 32.0 µs stream arm): both sides now run the same handful of jobs, and the graph assembly layer's fixed deltas recorded above (23 µs on 2026-10-22, ~109 µs in the 2026-12-09 posture) were the granted-worker count, not the plan walk.
- @100K is cap-inert by arithmetic (`ceil(100000 / 512) = 196 > 30` shared workers, `unpinned_grant_is_n_aware`), and the cells read flat; the two flagged rows are the fan families' recorded bimodal cells, and the async fan-in rows never take the rule (`source_async` has no length).
- The async `chain_*` @1K regression is binary placement, not the rule. The same binary with the rule switched off through a temporary probe (`YOUPIPE_GRAPH_DIVISION_OFF`, removed with the study, `--track-env` + `--compare` on identical flags) reads 235.7 µs for the row, i.e. ~15 % above the parent build's 204 µs for identical semantics and topology — `codegen-units = 1` moves every async-path leaf with the source, the class the ring-cache and edge-ring studies record as the async family's 12–69 % band. The rule's own contribution on top of that is +1.3…+1.4 % (the same-binary pair), unconfirmed. Its @100K twin is +1.39 % (inert by arithmetic). The two async `fanin_async8` @1K cells sit on their own ±23 % floor (same-binary placebo, "Async-fed edge rings").
- The drift controls stayed inside their bands (stream arms ≤0.7 % at 1K, ≤1.1 % @100K; the rayon anchors' @1K fused rows +2.3…+2.5 % unconfirmed is the documented layout lottery on a path this diff does not reach).
