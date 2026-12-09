# Streaming Benchmarks

**Default-policy changes after these tables.** Every table recorded before 2026-12-09 was measured on the pre-cap stage division (an unpinned sync/expand stage got its full equal split of the pool at any `n`). The division is input-size aware since then (`min(equal split, ceil(n / 512))`, "Input-size-aware worker division" below), so cells below 16K items no longer reproduce — the 1K tier moved −65…−86 %, 10K −12…−34 %, @100K is cap-inert. The historical numbers stay as recorded. The shapes those changes land on are re-recorded under today's defaults in "Current posture" below. See [README](README.md#default-policy-changes-after-these-tables) for the other changes in that window and their recorded entries.

## Current posture (2026-12-09 defaults)

Quick-tier re-record on tree `f57afe5` (`perf/bench-suite/bench-full.sh --stage youpipe`: `--precision 5 --min-samples 8 --max-time 2s`, unpinned on the 32-core box, median of three interleaved draws of one session). These are smoke-grade reads of today's default worker division, not verdicts, and they are not comparable to any table on this page (different tree, budget and session) nor across sessions. A cell that no draw resolves is marked instead of numbered.

Every row below is a streaming topology, so every one carries the input-size-aware division; the `sharded_term_async` rows additionally carry the process-wide async runtime recycling. Arm: `sharded`, today's default terminal. The second arm (`shared`, `YOUPIPE_SHARDED_TERM=0`) reads 28.8 µs / 1.20 ms / 19.25 ms on `single_unordered_cheap` — which arm wins is a verdict question, not part of this snapshot. The pass ran the whole youpipe grid (including `channel_bench`, pinned to `CHANNEL_CPUS` = 1,2); the families no 2026-12-09 default reaches are not tabulated here.

| id (arm) | @1K | @10K | @100K |
| -------- | --- | ---- | ----- |
| `sharded_term/single_unordered_cheap` (sharded) | 25.4 µs | 942 µs | 12.15 ms |
| `sharded_term/single_unordered_cpu` (sharded) | 25.2 µs | 936 µs | 12.12 ms |
| `sharded_term/single_ordered_cpu` (sharded) | 27.9 µs | 987 µs | 12.46 ms |
| `sharded_term/multi2_cpu` (sharded) | 34.4 µs | 911 µs | 9.01 ms |
| `sharded_term/multi2_ordered_cpu` (sharded) | 34.9 µs | 926 µs | 9.21 ms |
| `sharded_term/multi3_cpu` (sharded) | 41.8 µs | 696 µs | 6.56 ms |
| `sharded_term/workers2_cpu` (sharded, pinned 2 workers) | 23.5 µs | 120 µs | 1.07 ms |
| `sharded_term/expand_cheap` (sharded) | 34.1 µs | 1.27 ms | 12.55 ms |
| `sharded_term/expand_f4_cheap` (sharded) | 30.9 µs | 2.35 ms | 22.29 ms |
| `sharded_term/expand_ordered` (sharded) | 63.8 µs | 1.15 ms | 12.56 ms |
| `stream_pipeline/with_fence` | 38.1 µs | 998 µs | 8.99 ms |
| `sharded_term_async/async1_cheap` | 89.2 µs | 1.42 ms | 16.01 ms |
| `sharded_term_async/async1_cpu` | 88.2 µs | 1.47 ms | 16.42 ms |
| `sharded_term_async/async1_ordered_cpu` | 88.9 µs | 1.53 ms | 17.06 ms |
| `sharded_term_async/async0_cheap` (feeder-only control) | 60.1 µs | 1.49 ms | 14.16 ms |

Readings, against the landing records rather than against the historical tables:

- The 1K tier reproduces the division landing's `sharded_term` cells within their draw band (`single_unordered_cheap` 25.4 µs vs the recorded 25.24 µs), and the division is what moved it: the same cell read ~200 µs under the equal split. At 1K every stage runs `ceil(1000 / 512) = 2` workers, so the single-stage rows sit ~14 ns/item above the fused pass-through (25.4 vs 11.4 µs on the `mixed_load/youpipe_stream_cpu` control), i.e. what is left of them is channel handoff and worker wake.
- 10K is the partial band the landing recorded: `single_unordered_cheap` 942 µs against 885.6 µs there, i.e. inside the family's cross-session drift. The division gives 20 workers per stage here, not 31.
- @100K the division is arithmetic-inert (`ceil(100000 / 512) = 196 > 31`): 12.15 ms on the single-stage cheap shape, the band every previous record of that cell sits in (11.8–12.5 ms).
- `single_unordered_heavy` / `heavy4` also carry the division (499 µs / 1.96 ms at 1K here) but their 1–4 µs per-item CPU work is the read, not the grant; they stay in "Worker-count curve at a fixed topology" above.
- The `sharded_term_async` rows are the runtime-recycling posture: `async1_*` @1K reads 88–89 µs, i.e. the ~82 µs engine row plus the recycled runtime's attach, against the ~900 µs per-`run()` build the landing removed (−90 %). The feeder-only control is the family's only mode-paced row: its cell is a per-process execution rate (the data is zero-CPU), not a data or seed property. Thirteen fresh-process draws on this tree read 55.3–63.8 µs @1K (median 60.1, 11 draws), 1.43–1.58 ms @10K (13/13) and 13.9–14.3 ms @100K (13/13, the recorded 14.16 ms sits in that band); two of the same thirteen 1K draws landed at 151/173 µs. A 15-draw 4-side geometry probe (16/32 workers × pin 0-15/0-31, driver count moved at constant thread count) found the 1K mode is a per-process lottery that **no** probed placement or driver count moves (every cell 2–5 fast draws out of 15), while the 10K cell is paced by the driver count (terminal-ring senders), not by SMT placement: 16 drivers read 726–800 µs against 1014–1544 µs at 32 ([streaming-forensics.md](../streaming-forensics.md) "`async0_cheap`: driver fan-out vs SMT placement"). Resolving the cell needs the fast-mode draws only, so the row is numbered at the mode the protocol fixes, and the 10K cell's fast band is the default driver count's.
- The `mixed_load` youpipe row below is a pre-fusion reading of the full streaming topology: `54c428a` (2026-09-24) fused pure-sync chains and its own A/B read this exact id 310.5 µs → 9.98 µs at 1K, so no default of 2026-12-09 is behind the gap. Today's cells, and the external anchors that rule out environment drift, are in "Mixed load" below.

### Mixed load (`mixed_load`)

The family the next section records, re-recorded at the same budget (three consecutive `--no-resume` draws in one session, per-id median; no row was bimodal, draw spreads 1.8–8.3 %). It sits outside the grid above because its youpipe row is the type-level fused pass-through, not a streaming topology. Bench-binary fingerprint `0b3fe8d3`; the tree differs from `f57afe5` only by docs and a comment in `handoff/mod.rs`.

| id | @1K | @100K |
| -- | --- | ----- |
| `mixed_load/youpipe_stream_cpu` (fused pass-through) | 11.35 µs | 79.32 µs |
| `mixed_load/tokio_spawn_blocking_cpu` | 2.34 ms | 230.8 ms |
| `mixed_load/rayon_par_iter` | 37.69 µs | 106.1 µs |

The youpipe row measures the fused pure-sync pass (feeder, channels, stage workers and drain skipped) plus one per-execution input clone: the engine takes ownership, so the harness hands the body a clone of the held input (`bench_with_setup_mut`) and reports that clone's share — 0.6 % at 1K and 14.7 % at 100K on the audit's draws, i.e. 11.3/70.0 µs of engine against the 11.35/79.32 µs cells above. Criterion's `iter_batched` kept the same clone untimed, so the criterion cell of this id is the clone-free caliber and the tourbillon cell carries the owning API's copy ([benchmarks README](README.md) "Per-run setup in the timed region"). The pre-fusion cell in the next section is still 28× above it at 1K and 417× at 100K (100K went 30.45 ms → 139.3 µs at the fusion landing). The two external anchors reproduce the historical table within ~15 %, so the gap sits on the youpipe row alone: the fusion landing, not a default. The timed input copy is the only timed-content difference left between the two eras, and it moves today's side the wrong way for a smaller gap.

## Mixed load: `stream()` vs `tokio::spawn_blocking` (`mixed_load`, recorded 2026-09-05, pre-fusion)

Recorded 2026-09-05 (`815e687`, criterion, verdict tier) on the tree before the type-level fused pass-through. The ids, the 1K/100K anchors and the call shape (`stream(v).stage(cpu).run()` on a `warm_clone` input) are the ones the bench still registers; what changed is the engine's execution: at this tree a pure-sync chain paid the full streaming topology. `54c428a` (2026-09-24) executes such chains as one fused pass and read this id 310.5 µs → 9.98 µs at 1K. Today's cells are in "Current posture" "Mixed load" above; do not read this table as the shape the id measures today.

| Size | youpipe stream | spawn_blocking | rayon (CPU-only) |
| ---- | -------------- | -------------- | ---------------- |
| 1K   | ~317 µs        | ~2.49 ms       | ~37 µs           |
| 100K | ~33.1 ms       | ~239 ms        | ~92 µs           |

On this pre-fusion tree `StreamPipe` beats `tokio::spawn_blocking` (the design target for mixed CPU/IO) at every size. The margin is widest at smaller sizes, where per-task spawn overhead dominates tokio's cost, and narrows at larger sizes, where channel bandwidth becomes the bottleneck. `rayon::par_iter` was fastest here because this benchmark is pure CPU and rayon's direct fork-join skips channel handoff entirely; the fused path skips the same topology, and today's cells lead rayon at both anchors (11.35 vs 37.69 µs, 79.32 vs 106.1 µs). All youpipe variants use `warm_clone` (cache-warmed input) for a fair comparison against rayon's warm borrow.

## Async IO: `.stage_async()` (`io_async`, yielding IO)

Simulated IO uses `tokio::time::sleep` (90% × 1 ms, 10% × 8 ms tail), a wait that yields the OS thread, the regime where M:N async concurrency beats the blocking-thread-per-core model. `io_concurrency = 512`, 32-core machine.

### Pure IO (`io_async_pure`)

Grid anchors: 200 (latency-dominated) and 2000 (steady-state); the 500
midpoint was dropped from the grid in the 2026-11 trim (same regime as
200, interpolated; see testing.md "Bench grid trim").

| Size | youpipe_async | youpipe_blocking | youpipe_blocking_oversub | tokio_async_native | tokio_spawn_blocking |
| ---- | ------------- | ---------------- | ------------------------ | ------------------ | -------------------- |
| 200  | ~9.21 ms      | ~16.52 ms        | ~9.11 ms                 | ~9.16 ms           | ~8.39 ms             |

`youpipe_async` matches `tokio_async_native` (the async ceiling) within ~3 % and stays well ahead of `youpipe_blocking`. `tokio_spawn_blocking` edges it via tokio's 512-thread blocking pool, aggressive OS-thread oversubscription that only pays off for pure-sleep (no CPU) work. The gap to the async ceiling shrank after two changes: eliminating the sync→async bridge thread for `stream(..).stage_async(..)` (the feeder pushes into a mixed-mode `SyncSender` + `AsyncReceiver` channel that the AsyncStage consumes directly, see the `StreamPipe` section of [core-types.md](../core-types.md)), and replacing the collector's per-item `recv().await` with a `try_recv` burst-drain that absorbs tokio's timer-tick completion bursts without per-item waker overhead.

`youpipe_blocking_oversub` uses `.with_compute_pool(ComputePool::new(512))` to match tokio's 512-thread blocking pool, narrowing the gap substantially. 512 is silently clamped to `MAX_COMPUTE_WORKERS = 511`, one thread short of tokio's pool, immaterial for the comparison. The remaining gap is streaming infrastructure overhead (channel handoff, injector scheduling), the price of the backpressure, ordering, and multi-stage composition that raw `spawn_blocking` does not provide. For blocking IO, `.stage_async()` remains the recommended tool.

### Mixed CPU (sync) + IO (`io_async_mixed`)

Same anchor policy as `io_async_pure` (500 midpoint dropped 2026-11).

| Size | youpipe_mixed_async | youpipe_mixed_blocking | tokio_mixed_blocking |
| ---- | ------------------- | ---------------------- | -------------------- |
| 200  | ~9.31 ms            | ~28.6 ms               | ~8.92 ms             |

`youpipe_mixed_async` stays well ahead of the all-blocking two-stage baseline, and historically edged out `tokio_mixed_blocking` by ~150 µs already at the dropped 500 midpoint (a noise-level margin): the async path overlaps the CPU and IO stages on separate pools, while the all-blocking path splits one compute pool between two blocking stages. At size 200 the fixed per-run setup cost (feeder, channel allocation, runtime entry) is a larger fraction of the ~9 ms total, so tokio's simpler spawn-per-item model still leads there.

## Sharded terminal fan-in A/B (`sharded_term`, 2026-09-29)

Same-binary knob A/B for collector-side fan-in pacing: `YOUPIPE_SHARDED_TERM=0/1` selects one shared MPSC terminal ring vs one SPSC ring per terminal worker (`bench_ab.sh -E`, 5 per-id isolated interleaved rounds, 32 cores, median-of-round-medians). Every shape is forced onto the streaming topology by an inert `with_cancel` token; `cheap` = x+1 (channel-dominated), `cpu` = 50 mul-adds (~25 ns).

| shape @1K              | off    | on     | Δ%     | verdict |
| ---------------------- | ------ | ------ | ------ | ------- |
| single_unordered_cheap | 307 µs | 272 µs | −11.4  | stable  |
| single_unordered_cpu   | 305 µs | 274 µs | −10.3  | stable  |
| single_ordered_cpu     | 308 µs | 276 µs | −10.5  | stable  |
| multi2_cpu             | 273 µs | 260 µs | −4.9   | (dominant 25/25) |
| workers2_cpu           | 51.0 µs | 41.7 µs | −18.2 | stable  |
| expand_cheap           | 527 µs | 303 µs | −42.5  | stable  |

| shape @100K            | off    | on     | Δ%     | verdict |
| ---------------------- | ------ | ------ | ------ | ------- |
| single_unordered_cheap | 29.9 ms | 20.4 ms | −31.7 | dominant |
| single_unordered_cpu   | 29.9 ms | 21.2 ms | −29.1 | stable  |
| single_ordered_cpu     | 29.7 ms | 20.9 ms | −29.6 | stable  |
| multi2_cpu             | 24.3 ms | 22.4 ms | −8.0  | (dominant 25/25) |
| workers2_cpu           | 4.44 ms | 3.41 ms | −23.2 | dominant |
| expand_cheap           | 48.6 ms | 20.2 ms | −58.5 | stable  |

No id regressed; every cross-side round pair favoured the ON side (25/25 or 20/20). `workers2` improving rules out a per-shard fixed-cost threshold, so the knob ships without an auto gate. Mechanism: the send-side `compare_exchange` contention and the shared-ring cache lines vanish, and the collector pays a round-robin pass over k rings instead (k−1 failed `try_recv` per pass, amortised over the burst). The default stayed off pending a soak of fence/convoy interactions: during smoke the OFF side entered the known long-run convoy burn (26 cores spinning, collector parked inside crossfire `_read`'s stamp wait) while the ON side ran clean, suggestive but not a verdict (single observation, no multi-seed). The soak later promoted the knob, paired with batching, to the default; see "Default-policy soak + pair promotion" below.

Control runs: `mixed_load/youpipe_stream_cpu` (fused pass-through, no terminal channel) off vs on is noise (+0.6 %/−0.1 %, 3 rounds), confirming the knob does not leak outside the streaming terminal path. The `sync_fuse` shapes are unaffected to better: `fence_infra/1K` −0.8 % noise (the convoy canary), `cancel_pair_cpu_split/100K` −7.9 % at 9/9 dominant.

## Sharded-terminal default-policy soak (pre-convoy-fix baseline, 2026-09-29)

Multi-seed soak for the `YOUPIPE_SHARDED_TERM` default decision, run on the pre-convoy-fix main baseline (library at 022e018; this round is the "before" half and was repeated after the convoy fix landed, see the r9 section below). Harness: `convoy-probe` (a new `single` shape plus the existing sync2/fence/async2/async1/async0 cells), 100K `u64`, one shape × knob per fresh process, 12 processes × 12 runs per cell (`taskset -c 1-31`, `--threads` ctx-switch deltas, peak RSS via GNU time). Seeds are process order plus an alternating in-process rhythm (`--delay-ms` 0/300); the bump workloads are data-independent, so run-order randomness stands in for data seeds. "Collapsed" uses the forensics-calibrated >100 ms threshold (the fence family's fast/collapsed gap is 25–36 ms vs 190–275 ms).

| shape (100K) | off med | on med | collapsed off | collapsed on |
| ------------ | ------- | ------ | ------------- | ------------ |
| single        | 26.9 ms | 11.3 ms | 7/144 = 4.9 %  | 1/144 = 0.7 % |
| sync2         | 8.9 ms  | 27.5 ms | 0/144          | 0/144         |
| fence         | 62.2 ms | 15.3 ms | 65/144 = 45.1 % | 26/144 = 18.1 % |
| async2        | 251.5 ms | 237.9 ms | 119/144 = 82.6 % | 95/144 = 66.0 % |
| async1        | 28.2 ms | 29.3 ms | 1/144 | 2/144 |
| async0        | 19.6 ms | 25.5 ms | 0/144 | 0/144 |

Readings:

- Calibration first: in this binary the knob is a no-op on the async cells (async sharding did not exist yet, the async terminal keeps the single MPSC ring), so their off/on deltas (median ±15 %, early-vs-late drift differing up to ~2×) measure the bistable noise band. Do not read them as knob effects; single/sync2/fence deltas outside that band are the signal.
- The OFF-side pathology reproduces at scale: the known contention mode (collector fan-in: ~85 K involuntary switches per 100 K-item run, workers churning on the shared ring) dominates `single` OFF (76 % of runs at 27–40 ms vs a rare 4–5 ms lucky mode); the fence convoy collapses 45 % of runs; the two-sync-prefix async chain 83 %.
- ON is not a convoy fix: fence still collapses 18 % of ON runs and async2 is unchanged, consistent with the serial-supplier→crowd root cause living on the mid channels rather than the terminal. ON halves the fence collapse rate and improves the contention-mode medians (single −58 %, fence −75 % median).
- The ON-side regression face: `sync2` OFF reaches an 8.9 ms pipelined mode in back-to-back cadence (119/144 runs) that ON never reaches, with ON's bulk staying at the isolated-round level (25–40 ms, ~1.8 K voluntary parks/run vs OFF's ~35). The isolated-round A/B (`multi2` −8 % ON) never sees OFF's fast mode, because criterion's per-round cadence (measurement + reporting gaps) reseeds it. Mechanism unattributed; recorded as the standing counter-evidence against flipping the default.
- ON-side stability: no monotonic wall drift attributable to the knob (the async0 drift asymmetry is inside the noise band); peak RSS ON ≤ OFF by 1–7 % (32 shards do not register against the ~5.5 MB baseline).

Verdict at the time: default stays off. The soak supported opt-in for contention-shaped terminals (`single`/fence families) and showed a real regression face on back-to-back sync2. The re-made decision on the post-convoy-fix tree promoted the pair to the default and dissolved this table's counter-evidence; see "Default-policy soak + pair promotion" below.

## Async sharded-terminal A/B (`sharded_term_async`, 2026-09-29)

The async terminal's fan-in: `io_concurrency` (128 by default) runtime tasks all `send().await` into one shared async MPSC ring. `YOUPIPE_SHARDED_TERM=0/1` swaps it for `min(io_concurrency, async_workers)` = 32 shard rings (4 tasks share each ring), same binary (`bench_ab.sh -E`), 32 cores, 10 interleaved rounds (5 combined + 5 per-id isolated, both halves agree round-for-round). Shapes are the convoy-immune family: the `async1_*` cells (one sync prefix into `stage_async`) are the direct shape, and `async0_*` (async-only chain) was fielded as a knob-insensitive leakage control but in fact measures a second, send-dense terminal shape, since its only stage IS the terminal.

| shape @100K     | off     | on      | Δ%    | verdict |
| --------------- | ------- | ------- | ----- | ------- |
| async1_cheap    | 26.8 ms | 38.4 ms | +43.3 | REGRESSION stable (0/100) |
| async1_cpu      | 27.0 ms | 40.7 ms | +50.9 | REGRESSION stable (0/100) |
| async1_ordered_cpu | 27.2 ms | 38.6 ms | +41.6 | REGRESSION stable (0/100) |
| async0_cheap    | 72.7 ms | 30.9 ms | −57.5 | improvement stable (100/100) |

| shape @1K       | off     | on      | Δ%    | verdict |
| --------------- | ------- | ------- | ----- | ------- |
| async1_cheap    | 1.31 ms | 1.35 ms | +3.2  | REGRESSION dominant (0/100) |
| async1_cpu      | 1.31 ms | 1.36 ms | +3.8  | REGRESSION (1/100) |
| async1_ordered_cpu | 1.31 ms | 1.34 ms | +2.5  | REGRESSION dominant (0/100) |
| async0_cheap    | 1.26 ms | 1.16 ms | −8.4  | improvement stable (100/100) |

Verdict: the direct shapes regress hard, every async1 round on either side of the table is slower ON (0/100 cross-round wins @100K). Attribution (analysis, not a measured decomposition): sharding pays only where sender-cursor contention dominates the terminal. The async-only chain's feeder lets 128 tasks send densely into one ring (72.7 ms OFF, the slowest async reading of either side, contention-bound), so sharding removes contention and wins −57.5 %. The sync prefix in the async1 shapes throttles send density enough that the shared ring is cheap, and the one-shard anchor becomes the dominant cost: the async collector registers its recv waker with ONE shard per park (crossfire's per-channel waker slot; the any-of-N alternative would allocate per registration, see [streaming.md](../streaming.md) "Async terminal flavour"), so while the other 31 rings are full their producer tasks park on space that only the collector's next burst pass can release, and the collector is itself parked waiting for the anchored shard's next item. Global pacing collapses onto the anchor ring's rhythm. With one shared ring the collector's waker is always on the only ring, every send wakes it directly, no pacing loss. The sync terminal avoids this asymmetry because its producers are OS threads (a full ring parks the sender thread itself, not the whole stage's progress) and the sync anchor's blocking `recv` has no waker registration cost.

Consequences: the profitable async0 shape is a feeder-saturated corner, not the target workload, and a mixed pipeline (sync terminal + async terminal) turning the knob on for the sync win pays +42…+51 % on the async side. The async flavour therefore moved to its own `YOUPIPE_SHARDED_TERM_ASYNC` knob (2026-10-20), removing that coupling: `YOUPIPE_SHARDED_TERM` now governs sync/expand terminals only, and a sync-default flip no longer needs an async-side decoupling step.

## Batched ring ops four-combo A/B (`sharded_term` × `batch_recv`, 2026-09-30)

Four sides over the same binary (`bench_ab.sh -a/-b/-c/-d -E`, 5 per-id isolated interleaved rounds, 32 cores): base = both knobs off, batch = `YOUPIPE_BATCH_RECV=1` alone, shard = `YOUPIPE_SHARDED_TERM=1` alone, both = both on. Cap is the default 64.

| shape @100K      | base    | batch alone | shard alone | both   | batch on shard | both/base |
| ---------------- | ------- | ----------- | ----------- | ------ | -------------- | --------- |
| single_unordered_cpu | 29.4 ms | 43.4 ms (bimodal 19.5–51) | 19.3 ms | 12.7 ms | −34.4 % (25/25 dom) | 2.32× |
| single_unordered_cheap | 29.7 ms | 38.0 ms (bimodal) | 11.8 ms (bimodal 9.1–21) | 12.5 ms | +6.0 % (10/25) | 2.38× |
| single_ordered_cpu | 29.6 ms | 28.4 ms (noise) | 9.5 ms (bimodal 8.5–20) | 10.0 ms | +4.8 % (mixed) | 2.95× |
| expand_cheap     | 49.2 ms | 55.4 ms (noise) | 23.6 ms | 23.2 ms | −1.7 % (noise) | 2.11× |
| multi2_cpu       | 25.6 ms | 16.8 ms (stable) | 21.9 ms | 18.7 ms | −14.7 % (25/25 dom) | 1.37× |
| workers2_cpu     | 4.70 ms | 2.56 ms (stable) | 3.67 ms | 1.14 ms | −68.9 % (25/25 dom) | 4.12× |

Readings:

- Cumulative criterion (both vs base ≥1.6× at 100K): met on 5/6 shapes (2.1–4.1×); `multi2` lands at 1.37×.
- Batch's marginal on sharded splits: dominant wins on the fan-in shapes (`workers2` −69 %, `single_unordered_cpu` −34 %, `multi2` −15 %) and noise-to-slightly-negative on `expand`/`single_ordered`. The +5 % medians on the cheap/ordered singles trade peak speed for consistency: shard-alone is bimodal there (2/5 rounds at ~20 ms, the convoy mode) while both is tight (12.0–12.7 ms), so batch removes the slow mode rather than the median.
- Batch alone was not shippable as a default: on the shared terminal ring the single-stage 100K shapes go bimodal (19.5–51 ms rounds, spread 35–73 %, the same convoy mode amplified by the bigger claim steps), and `workers2_cpu/1K` regresses +38 % (0/25). At 1K batch alone wins −33 % on the single shapes (stable); `expand_cheap/1K` with both is the one clear 1K negative (+17.5 % vs shard-alone).
- Hotpath probe (same binary, env switch, `stream-engine` 1M × 30; this session's paired off-side reads 882 ns, do not compare against other sessions): collector `MpscReceiver::try_recv` 30 M calls p50 882 ns → `try_recv_batch` 8.79 M calls p50 100 ns (≈352 ns/item amortised over ~3.4-item runs, one probe guard per batch). The dominant win is on the other side of the same ring: worker→terminal `MpscSender::send` p50 1.74 µs → 90 ns, total thread-time 772 s → 324 s, because batched draining keeps the ring off the full/stamp-wait cliff. Feeder side: `try_send_batch` 469 K calls p50 380 ns (≈64/run) plus a per-item tail at 20 ns. Engine pace 975.7 → 751.3 ms/iter (−23 %).
- Controls: `mixed_load/youpipe_stream_cpu/100K` (fused, no channels) −0.2 % noise, no leak off the streaming path. The `sync_fuse` cancel_pair shapes are streaming-shaped (the cancel token declines fusion) and improve −6.8 %/−10.7 % (9/9 dominant), real gains at the integration points rather than leaks. `fence_infra/100K` is the documented bistable convoy canary: off caught one fast-mode round (10.8 ms) in 3, on settled slow-mode throughout (122–131 ms), inconclusive at n=3 given the pathology.

Default policy at landing: `YOUPIPE_BATCH_RECV` stayed opt-in, with pairing advice in the knob docs: enable together with `YOUPIPE_SHARDED_TERM` for fan-in shapes (dominant 25/25 wins) and where the sharded terminal shows round-to-round bimodality; keep it off for 1K expand-shaped short runs and never enable it alone on a shared terminal ring. Superseded 2026-10-20: the pair is now the default, see "Default-policy soak + pair promotion" below.

## Default-policy soak + pair promotion (2026-10-20, r9)

The post-convoy-fix re-run of the sharded-terminal default soak (the pre-fix baseline is the section above, the convoy fix branches are merged now), on the promotion tree with the async flavour already decoupled into `YOUPIPE_SHARDED_TERM_ASYNC`. Harness: `convoy-probe`, one shape × knob set per fresh process, 12 processes × 12 runs per cell (`taskset -c 1-31`, `--threads`, `--delay-ms` 0/300 alternating per process pair, side order flipped per pair). Sides: off = `YOUPIPE_SHARDED_TERM=0 YOUPIPE_BATCH_RECV=0`, sharded = terminal knob alone, pair = both on. The async cells' "sharded" side additionally verified the decoupling leak check, that the sync knob does not touch the async terminal.

First finding, sharded alone is not promotable (pre-share-cap tree, 144 runs/cell): on `single` the median wins (20.9 vs 31.1 ms) but the convoy slow mode returns in ~30 % of runs regardless of cadence (delay-0: 25/72, delay-300: 19/72 runs >40 ms; p90 80–100 ms, mean 37.3 vs off 35.4), while OFF holds a stable 30 ms contention floor with a tight p90 (36.5). The pre-fix soak's counter-evidence, sync2's 8.9 ms back-to-back fast mode that sharded never reached, dissolved on the merged tree: OFF now floors at 21.5 ms and both sides sit at ~28 ms.

Second finding, the pair dominates every cell (share-cap tree, see below; means in ms, 144 runs/cell, async2 48):

| shape @100K | off | batch alone | pair | pair vs off |
| ----------- | --- | ----------- | ---- | ----------- |
| single      | 35.7 (p90 36.5, max 138) | 27.9 | **13.4 (p90 15.5, max 18.2)** | −62 % |
| sync2       | 29.5 | 22.3 | 24.0 | −19 % |
| fence       | 157.6 | 99.1 | 98.4 | −37 % |
| async2      | 230.1 | 139.5 | 109.0 (p50 28.9 vs off 242.4) | −53 % |

At 1K (144 runs/cell): single 571→403 µs mean (p50 421→292), sync2 547→461 µs mean (p50 426→334; p90 653→786, the one lean-anywhere tail, mean and p50 clearly better). The pair's single-cell tail is tighter than the old default's, max 18.2 ms vs off's 138 ms: batched claiming removes the sharded-alone bimodality under back-to-back cadence too, not just under criterion rounds. Batch alone measured tight and better-than-off everywhere in this session (the four-combo's pre-merge bimodality did not reproduce post-merge); sync2 even prefers it over the pair, but `single`/`expand` want the sharded ring for the send side.

Parallelism fix riding along, the share cap: promoting the pair exposed what the cheap-item benches never could, that `claim_poll`'s whole-run batch claim lets ONE worker monopolize a small burst its idle peers should split (`test_stage_options_workers_pins_parallelism`: a 40-item burst, 2-worker pin, 5 ms items → max concurrency 1). The stage/expand worker loops now cap each claim at `max(1, batch_cap / workers)`, a per-worker share of the ring; sole-consumer sites (collector, feeder, fence forwarder) keep the full cap, where a big claim starves nobody. The soak above was re-run on the share-cap tree (the numbers in the table); the pair's wins survive it, since trickle-fed rings claim 1–3 items either way and the share only binds on bursts.

Criterion confirmation on the final binary (`bench_ab.sh -E`, old defaults `=0/=0` vs new default unset, 3 per-id isolated rounds; the flip changes only the readers' defaults, so this re-measures the four-combo on the promotion tree): every `sharded_term` id won 9/9, @100K single_unordered 29.9→11.9 ms, single_ordered 53.1→12.3 ms (old side bimodal, 75 % spread), workers2 4.46→1.14 ms, expand 47.3→21.7 ms, multi2 23.2→18.3 ms; @1K −21…−47 %; `sync_fuse/fence_infra/100000` 152.6→111.1 ms (old side in the documented collapsed mode); the fused control `mixed_load/youpipe_stream_cpu/1000` −0.5 % noise (the 100K control read +14.6 % with 19 % spread and 2/9 dominance; the same control measured ±0.5 % in the four-combo, and the knobs cannot touch the fused path, which has no channels, so treat it as draw wobble).

Decision: the pair is the default. `YOUPIPE_SHARDED_TERM` and `YOUPIPE_BATCH_RECV` unset = on (cap 64); `"0"` on either recovers the shared-ring / per-item configuration. `YOUPIPE_SHARDED_TERM_ASYNC` stays off (falsified on sync-fed async terminals), and `YOUPIPE_SPIN_ANCHOR` stays opt-in (its cost faces are load-shape-local: the spin's 2–4× lucky-fast-seed cost and idle burn); `YOUPIPE_FWD_BATCH` later flipped default-on with the chain floor live (2026-11-05, "Forwarder batch send promoted to default" below). Note for deterministic-Ir baselines: the flip changes the streaming paths' instruction counts by design, so re-save gungraun baselines after this change.

## Convoy fix A/B (`YOUPIPE_SPIN_ANCHOR` / `YOUPIPE_FWD_BATCH`, 2026-09-30)

Fix verdict for the convoy pathology (mechanism in [streaming.md](../streaming.md) "Fix (a)+(b) landed"; all cells `convoy-probe` @100K, same binary, fresh process per cell, 3 interleaved off/on rounds; the off side collapses in ~1/3 of processes, so ranges rather than medians carry the verdict):

| cell (fence family) | knob off | `SPIN_ANCHOR=30` |
| --- | --- | --- |
| fence auto 14/14 | 120–254 ms bimodal | 27–57 ms, no ≥180 run |
| fence 9/9 | 12–107 ms drifting | 23–28 ms |
| fence 1/15 (crowd at output) | 90–127 ms (lucky 5.5) | 24–33 ms |
| fence 20/1 (pipelined ref) | 24–27 ms | 24–28 ms (untouched) |
| soak 100K×10, 3 procs | mode wanders, 646 ms outlier | 26–107 ms, no ≥180 run |
| yp-pool parks/run | 90–197 K (1–2/item) | 0.3–2.6 K |

`async2/15-1` stays bimodal both ways (off 25–188, spin 29–309 ms): its slow mode parks on the collector (2.3/item) and the send side into the mixed async channel (1.2/item), not on the recv anchor, so it is outside the knob's reach (attribution in [streaming.md](../streaming.md)). Poll-ceiling sweep at spin=30: caps 1/8/16 regress or only partially heal the fence family (219/193/181 ms med) vs 64/128 (33–102 ms); tight polling bounces the ring stamps faster than items arrive. `FWD_BATCH` standalone gives no rescue at the then-default 256-slot ring (fence-auto med 205/165 ms) — a full ring never hands the batch a free prefix, so the arm never engaged; re-measured and promoted once the chain floor made it live ("Forwarder batch send promoted to default", below). The spin stays default-off; per-shape guidance in [tuning](../../advanced/tuning.md).

Evidence-bench confirmation (`bench_ab.sh -E`, 5 per-id isolated interleaved rounds, same binary, median):

| id | off | `SPIN_ANCHOR=30` | Δ |
| --- | --- | --- | --- |
| `sync_fuse/fence_infra/100000` (canary) | 200.5 ms | 41.9 ms | −79 % dominant |
| `sync_fuse/fence_pair_cpu_split/100000` | 33.6 ms | 24.4 ms | −27 % stable |
| `sync_fuse/async_pair_cpu_split/100000` | 230.1 ms | 208.8 ms | −9 % (pathology remains) |
| `sync_fuse/cancel_pair_cpu_split/100000` | 24.5 ms | 24.8 ms | +1 % noise |
| `mixed_load/youpipe_stream_cpu/100000` (fused) | 39.7 µs | 39.3 µs | −1 % noise |
| `pipeline_fusion/fused_3_stages/100000` (fused) | 23.3 µs | 23.2 µs | −0 % noise |
| `horizontal/cpu_balanced/1M` (fused, direct) | 0.83 ms | 0.82 ms | noise |
| `sharded_term/single_unordered_cpu/100000` (sharded on) | 21.7 ms | 21.3 ms | −2 % noise |
| `sharded_term/multi2_cpu/100000` (sharded on) | 23.0 ms | 22.9 ms | −0 % noise |

The criterion harness pins the canary's off side in the collapsed mode (200 ms stable, unlike the probe's process bistability), which is why the evidence-bench delta is even cleaner than the probe's. The last two rows are the `YOUPIPE_SHARDED_TERM` orthogonality check: with sharded on, the spin knob neither helps nor hurts, the two knobs act on disjoint interfaces.

## Post-merge re-tests (convoy fix × batch recv, 2026-09-30)

After both branches landed, the worker recv loops were unified on one anchor head (`anchor_claim`: non-blocking claim → activity-gated spin window → blocking recv), so each branch's headline verdicts were re-confirmed on the merged binary (same-binary knob A/B, `bench_ab.sh -E`, per-id isolated, 3 interleaved rounds, harness = `convoy-probe`). Readings vs the branch tables above:

| cell | knob off | knob on | Δ | verdict |
| --- | --- | --- | --- | --- |
| `sync_fuse/fence_infra/100000` | 188.3 ms (169–222, collapsed) | 45.5 ms (27.9–60.3) | −75.9 % | 9/9 dominant — branch: 200.5→41.9 ms |
| `sync_fuse/fence_infra/1000` | 1.561 ms | 870 µs | −44.2 % | stable |
| `sharded_term/workers2_cpu/100000` | 4.594 ms (base) | 1.101 ms (SHARDED+BATCH) | 4.17× | 9/9 — branch: 4.12× |
| `sharded_term/single_unordered_cpu/100000` | 29.07 ms (base) | 11.02 ms (SHARDED+BATCH) | 2.64× | stable — branch: 2.32× |
| `sharded_term/workers2_cpu/1000` | 54.2 µs | 27.4 µs | 1.98× | stable |
| `sharded_term/single_unordered_cpu/1000` | 288 µs | 244 µs | 1.18× | stable |

Both conclusions carry through the composition: the convoy fix survives the merged anchor (the canary's off side still pins the collapsed ~190 ms mode, the on side never exceeds 61 ms), and the batch+sharded pair keeps its ≥1.6× cumulative criterion on the fan-in cells while the base sides match the branch baselines, so there is no default-path regression. The re-run also surfaced a pre-existing `sync_fuse` harness bug: `fence_infra` was registered inside the side loop, so an unset `YOUPIPE_SYNC_FUSE_VARIANT` tripped criterion 0.8's duplicate-ID panic before the 100 K cells ever registered (fixed alongside the merge).

## Channel throughput

Two-thread ping-pong (1 producer, 1 consumer, `u64`), all bounded rows at capacity 256. Caliber note (2026-10 fix): the old table compared bounded crossfire against unbounded `std::sync::mpsc::channel`; the unbounded channel does no capacity accounting and never blocks the producer, so that column was not a like-for-like row. Rows are now named by caliber (`*_bounded`/`*_unbounded`, `*_mpmc`/`*_mpsc`). Numbers are medians of 5 interleaved rounds, `taskset 1-31`; the 1P1C shape is placement-sensitive (unpinned runs collapse up to −58 %), so pinning is mandatory for this group. The group-pass median inflation this group also showed (~2–3x the per-id numbers) was glibc trim/mmap-threshold churn, pinned away in-harness since 2026-11-08 ([attribution.md](attribution.md) glibc section); the taskset protocol addresses the residual within-mode wobble.

| Size | youpipe_mpmc | youpipe_mpsc | crossbeam_bounded | std_mpsc_bounded | std_mpsc_unbounded |
| ---- | ------------ | ------------ | ----------------- | ---------------- | ------------------ |
| 10K  | 58 Melem/s   | 35 Melem/s   | 26 Melem/s        | 41 Melem/s        | 65 Melem/s         |
| 100K | 85 Melem/s   | 44 Melem/s   | 26 Melem/s        | 58 Melem/s        | 92 Melem/s         |

Readings:

- Same-caliber bounded-MPSC: `std sync_channel` beats crossfire's mpsc flavour by ~17–31 % in this uncontended 1P1C shape. The MPSC-flavoured collector channel was adopted from in-pipeline profiling under N-producer contention, where recv-side CAS dominates (see `handoff/channel.rs`); this microbench has no recv-side contention, so it measures the pure cache-line-transfer/wake path instead. The in-pipeline follow-up was run and falsified: burst-boundary park round-trips regress every real-collector shape, see [dead-ends.md](../dead-ends.md).
- The inter-stage MPMC channel (crossfire, 85 Melem/s at 100K) beats every bounded alternative here, so the "nothing left to squeeze" conclusion for the middle channels stands (see [scheduler.md](../scheduler.md)).
- `std_mpsc_unbounded` keeps its historical role as the no-backpressure ceiling reference only.

## Stream worker tx batching (`YOUPIPE_STREAM_TX_BATCH`, 2026-10-22)

The same lever as graph data-plane batching, ported to the streaming engine's stage/expand workers: the mapped claim batch is staged and flushed with one `try_send_batch` per free run plus a per-item blocking fallback (`SendItem::send_batch`), instead of one blocking `send` per item. The MPSC ring gained a native fork extension for it (one `sender` CAS per free run; without it the terminal/shard rings rode the per-item fallback and only the mid-MPMC hops benefited, and the workers2 rows moved from noise to −16.5 % the moment it landed). Chains containing an async stage were gated to per-item sends on every hop at landing (the gate measured below); since 2026-11-06 the gate is per hop — see "Async-chain ring contention levers" below.

Same-binary knob A/B (`bench_ab.sh -E`, isolated per-id, 5 interleaved rounds, 32 cores; fused-path `merged` rows and `mixed_load` stream ids are controls):

| id | Δ | verdict |
| --- | --- | --- |
| sync_fuse/cancel_quad_cpu_split @100K / @1K | **−64.7 % / −49.9 %** | 9/9, 9/9 stable |
| sharded_term/multi2_cpu @100K / @1K | **−49.1 % / −37.4 %** | 25/25 stable |
| sync_fuse/cancel_pair_cpu_split @100K / @1K | **−50.2 % / −38.5 %** | 9/9 stable |
| sync_fuse/cancel_pair_cheap_split @100K / @1K | −50.2 % / −38.6 % | 25/25 stable |
| sync_fuse/fence_pair_cpu_split @1K | −24.9 % | 25/25 stable |
| sync_fuse/fence_pair_cheap_split @1K / @100K | −24.6 % / −20.4 % | 25/25 dominant |
| sharded_term/workers2_cpu @1K / @100K | −16.5 % / −9.7 % | 25/25 stable |
| sync_fuse/async_pair_cpu_split @1K (pre-gate) | −14.4 % | 25/25 — see below |
| sync_fuse/fence_infra @100K / @1K | −6.7 % / −5.8 % | 25/25 |
| sharded_term/single_* (6 rows) | −1.3…+0.3 % | noise, leaning win |
| sharded_term/expand_cheap @1K/@100K | +0.3/+1.9 % | noise (19–24 % spreads) |
| expand_heavy youpipe rows | −0.4…−3.9 % | noise-to-win; rayon control ±4 % |
| async rows (post-gate), fused controls, mixed_load | ±1.5 % | noise |

The async-tail gate: on `stage().stage().stage_async()` the batched delivery regressed **+4.9 % @100K (0/25)** with the mixed hop batched and still **+3.3 % @1K (0/25)** with only the mid-MPMC hop batched. Both hops of an async-tailed chain lose under send-side runs: the async terminal's task pacing does not benefit the way sync consumer loops do (convoy-probe async2: median +3–7 %, no slow mode on either side). The gate is `!ctx.has_async_stage`, the same predicate as the capacity floor, so async chains keep the per-item rhythm byte-for-byte and read ±1.5 % noise. The pre-gate 1K win (−14.4 %) was the mixed hop's, outweighed by its @100K cost; see [dead-ends.md](../dead-ends.md). Single-stage rows sit at noise: their only channel is the terminal shard ring, whose send-side CAS was already uncontended (sole producer); the win concentrates where sends contend (mid MPMC rings shared by k workers) or the claim share is small (workers2).

## Forwarder batch send promoted to default (`YOUPIPE_FWD_BATCH`, 2026-11-05, todo #28)

The fence forwarder's released chunks go out through `SendItem::send_batch` (one `try_send_batch` per free run + per-item blocking fallback) instead of one blocking `send` per item. The 2026-09-30 standalone A/B ("no independent rescue") measured the arm at the then-default 256-slot ring, where a full ring hands `try_send_batch` a zero-length free prefix every call — the batch never engaged. With the chain capacity floor live (default-on since 2026-11-05) the fenced ring holds slack and the arm engages; mechanism, paired soaks and the forensics decomposition in [streaming-forensics.md](../streaming-forensics.md) "Forwarder batch send promoted to default" (slow runs carry 0.5–0.85 yp-pool parks/item off; the batch merges the per-item `fire()` registry locks into one `fire_n` acquisition per chunk and hands the woken crowd whole chunks to `pop_batch`).

Same-binary knob A/B (`bench_ab.sh -E off=YOUPIPE_FWD_BATCH=0 on=YOUPIPE_FWD_BATCH=1`, per-id isolated, 5 interleaved rounds, floor at its default on both sides):

| id | off | on | Δ | verdict |
| --- | --- | --- | --- | --- |
| stream_pipeline/with_fence @1K | 1.022 ms | 145.6 µs | **−85.8 %** | 25/25 stable |
| sync_fuse/fence_pair_cheap_merged @1K | 890.7 µs | 144.6 µs | **−83.8 %** | 25/25 stable |
| sync_fuse/fence_pair_cpu_merged @1K | 879.3 µs | 144.6 µs | **−83.6 %** | 25/25 stable |
| sync_fuse/fence_infra @1K | 864.7 µs | 144.9 µs | **−83.2 %** | 25/25 stable |
| sync_fuse/fence_pair_{cheap,cpu}_split @1K | 373.3/345.8 µs | 114/112.5 µs | −69.5/−67.5 % | 25/25 stable |
| stream_pipeline/with_fence @100K | 22.99 ms | 9.151 ms | **−60.2 %** | 25/25 dominant |
| sync_fuse/fence_infra @100K | 24.07 ms | 9.397 ms | **−61.0 %** | 25/25 stable |
| sync_fuse/fence_pair_{cpu,cheap}_merged @100K | 23.38/23.61 ms | 9.469/9.474 ms | −59.5/−59.9 % | 25/25 |
| sync_fuse/fence_pair_{cpu,cheap}_split @100K | 7.857/7.731 ms | 7.254/7.253 ms | −7.7/−6.2 % | 25/25 / 24/25 |

On-side spreads collapse to 0.8–4.2 % (off side 5–119 %) — the bistability the fence family carried at every size. The @1K rows are the quiet headline: the floor clamps to `min(n, 65536)` = n slots there, so small chains lived in the trickle regime the floor could not lift, and the batch arm removes it wholesale (890 → 145 µs). Paired fresh-process soaks (convoy-probe, 8–10 pairs × 12 runs): fence @200K off med 34.2 / max 215.1 / 12 runs >60 ms vs on med 21.7 / **max 31.7** / 0 runs >60 ms — the on side's maximum sits below the off side's median; @100K medians tie at ~12.4 with the off max 70 vs on max 16.7. Barrier mode benefits through the same arm (final-flush free-run claims; spot 45.0 → 31.7 ms mean @200K). The knob's only consumer is `forward_fenced`, so no-fence chains are structurally untouched. Default on; `"0"` recovers the per-item loop.

## Async-chain ring contention levers (todo #34, 2026-11-06)

The todo #34 shape — `stream(v).stage(cheap).stage_async(io)`, ~30 pool workers moving 2000 trivial items through two rings — was re-measured with two levers behind same-binary runtime knobs (`bench_ab.sh -E`, per-id isolated, 5 interleaved rounds, 32 cores): a backlog-scaled claim window (`YOUPIPE_CLAIM_SCALE`: the per-worker claim bound doubles while claims come back full, collapses to the fairness share on partial/park — refresh-based, the fork's ring `len()` is a SeqCst loop over the producer tail line) and a per-hop lift of the async-tail tx-batch gate (`YOUPIPE_ASYNC_TX_BATCH`).

Round 1 — the four corners (base = both off; `claim` = window; `txba` = gate fully lifted; `both`), deltas vs base:

| id | claim | txba (full lift) | both |
| --- | --- | --- | --- |
| sync_fuse/async_pair_cpu_merged/1K | **−16.4 %** (25/25) | −15.9 % (25/25) | **−31.6 %** (25/25) |
| sync_fuse/async_pair_cpu_split/1K | −2.8 % (23/25) | **−17.1 %** (25/25) | −10.6 % (25/25) |
| sync_fuse/async_pair_cpu_split/100K | +3.3 % (7/25, noise) | **+17.4 %** (0/25) | +7.7 % (0/25) |
| sync_fuse/async_pair_cpu_merged/100K | +0.1 % | +1.0 % | −1.3 % (24/25) |
| sharded_term_async/async1_cpu/1K | −3.1 % (25/25) | −4.8 % (25/25) | −6.1 % (25/25) |
| sharded_term_async/async1_cpu/100K | −2.0 % (21/25) | **−19.3 %** (25/25) | −15.6 % (25/25) |
| stream_pipeline/with_fence/1000 | **−15.8 %** (25/25) | −0.6 % | −16.4 % (25/25) |
| stream_pipeline/with_fence/100000 | **+60.0 %** (0/25) | +0.1 % | +60.7 % (0/25) |
| mixed_load + fused stream_pipeline controls | noise | noise | noise |

Two disqualifiers fell out. The universal claim window regresses the fence family @100K (+60 %, 0/25 — while @1K it wins −15.8 %, size-contradicted; a pure-sync stage drains the ring as fast as it claims, and 64-item claims coarsen the fence's chunk release/park rhythm), so the window is scoped to async-tailed chains (the capacity floor's predicate — pure-sync controls become structurally knob-inert). The fully lifted tx gate regresses `async_pair_cpu_split/100K` +17.4 % (0/25) — the old per-slot-task falsification's shape, now worse — while the mixed hop alone (the `merged`/`async1` rows, whose only hop is mixed) wins. The gate therefore became per-hop (`OutChannel::FEEDS_ASYNC`): default batches exactly the hop into the async stage.

Round 2 — the landed defaults (base = `CLAIM_SCALE=0`+gate off ≡ pre-change; `final` = claim window (scoped) + mixed-hop batching; `mixonly` = mixed-hop batching alone):

| id | final | mixonly |
| --- | --- | --- |
| sync_fuse/async_pair_cpu_merged/1K | **−33.2 %** (25/25) | −7.9 % (24/25) |
| sync_fuse/async_pair_cpu_merged/100K | −0.2 % | −1.2 % |
| sync_fuse/async_pair_cpu_split/1K | +0.5 % (14/25) | **+6.4 %** (6/25) |
| sync_fuse/async_pair_cpu_split/100K | −1.5 % (14/25) | −2.0 % (13/25) |
| sharded_term_async/async1_cpu/1K | **−9.5 %** (25/25) | −4.2 % (16/25) |
| sharded_term_async/async1_cpu/100K | **−15.3 %** (25/25) | **−24.6 %** (25/25) |
| stream_pipeline/with_fence/1000, /100000 | +1.5 % / −0.6 % (noise) | −3.0 % / +1.1 % (noise) |
| stream_pipeline fused rows | noise | noise |

The interaction is the load-bearing finding: mixed-hop batching ALONE loses `split/1K` (+6.4 %, 6/25 — the share-2 claim produces 2-item staged sends, and the staging overhead is not amortized) but is rescued by the claim window (final reads +0.5 % noise there), while on `merged/1K` the two stack (−7.9 % → −33.2 %). The landed default is the pair — claim window (async chains) + `MixedOnly` tx gate — under which every gated row is a dominant win or noise and the pure-sync controls are structurally untouched. The `async1_cpu` @100K wins (−15…−25 %) additionally reclaim most of the M:N drivers' documented instant-future cost on that family (+2.8…+3.7 %). The one red herring: `mixed_load/youpipe_stream_cpu/100000` (fused pass-through, no channels — the knobs' code never executes on that path, and the A/B is same-binary env-only, so a side difference there is environmental by construction) read +15.5 % in round 2's medians with 21–28 % round spreads and sign-flipped vs round 1 (−2.4 % on the same side) — the documented fused-row wobble class; the 2026-10-20 promotion met the identical +14.6 %/19 %-spread pattern on this id and classified it the same way. A dedicated 10-round re-pair on that id (rounds 6–10 appended to the same outdir) closed it: **+0.7 % (40/100 cross-round wins), noise** — the 5-round medians had sampled the wobble.

The primary horizontal cells (`mixed_cpu_io` 500/2000, 6 alternating process pairs × 2 internal rounds, `taskset -c 1-31`) are noise for every side (medians ±0.2 %, per-pair deltas −0.9…+2.1 %): the ~10 ms wall is owned by the 1 ms/8 ms IO tail sleeps, and the µs-scale sync-span compression the levers deliver sits under the noise floor of that shape — the todo #34 span is a profiling-visible, wall-invisible cost at these sizes.

Decision: `YOUPIPE_CLAIM_SCALE` default on (async-tailed chains, stream engine), `YOUPIPE_ASYNC_TX_BATCH` default `MixedOnly` (`"0"` = the historical full gate, `"1"` = the falsified full lift). Falsified variants in [dead-ends.md](../dead-ends.md). The claim window's scope grew on 2026-11-08 (todo #43) to the graph engine's async-fed sync/expand nodes — [graph.md](graph.md) "Graph claim window".

## Stream-side per-run assembly attribution (2026-11-05, todo #33)

The graph engine's shared-sender attempt (the todo #33 sender bullet; falsified, verdict in [graph.md](graph.md)) was preceded by the same Instant-probe discipline on the streaming engine, over the `stream_pipeline` shapes it gates — temporary env-gated probes through `exec_stream`/the `OutChannel` factories/`drain_terminal`, fully reverted. Medians of 400 runs:

| phase (per run) | single_stage @1K | with_fence @1K |
| --- | --- | --- |
| fused pass-through | 10.5 µs (the whole run) | 0.02 µs (the fence declines) |
| admission | — | 0.17 µs |
| feeder ring + feed setup | — | 3.5 + 2.2 µs |
| spawn walk total | — | 42.1 µs |
| — mid/fence MPMC rings ×2 | — | 6.6 µs |
| — sharded terminal (32 SPSC rings) | — | 17.1 µs |
| — per-worker sender fan-out, 2×31 clones | — | 0.34 µs |
| — worker closure builds ×2 | — | 0.38 µs |
| — pool job submits (2 batches + forwarder) | — | 15.9 µs |
| collector setup | — | 0.03 µs |
| drain (execution + teardown) | — | 111.5 µs |
| **TOTAL** | **10.5 µs** | **164 µs** |

Two structural facts fall out. First, `single_stage_*` (and `multi_stage_2`, `mixed_load/youpipe_stream_cpu`) are the type-level fused pass-through — no channels, no spawn walk, no senders — so no delivery-side change can reach them at all. Second, on the one gated shape that does run the streaming topology, the per-worker sender-clone slice (the stream-side twin of the graph's `From<Vec<SyncSender>>` builds) is ≈ 0.7 µs of a 164 µs run — half a percent, an order of magnitude below the family's ±10 % drift. The assembly budget is actually dominated by ring allocations (~27 µs, of which the default-on sharded terminal's 32 SPSC rings alone cost 17 µs) and pool job submission (~16 µs) — the todo #33 channel-creation and pool-submission bullets. Sharing the stream fan-out was therefore not attempted; the graph side, where the spawn walk pays the per-worker Vec build 32×, then measured the lever as noise as well (tcache-cheap builds — [graph.md](graph.md) "Shared sender sets: falsified").

The channel-creation bullet got its own lever on 2026-11-08 (todo #45):
`YOUPIPE_RING_CACHE` parks every handoff factory's fresh ring and
rebuilds the endpoints over the parked allocation via the fork's
`ChannelShared::try_reset` when the previous run's ring died
drained-and-closed. The A/B **falsified it on exactly these shapes** —
`with_fence/1K` +23.6 % (regression verdict; the family's bimodal slow
mode arrived a round earlier and deeper on the on-side), every
`sharded_term/*` @1K row a +6…+10 % consistent lean, the fused controls
flat — because the allocator's tcache already recycles the freed
chunks, so the reset pays nearly the same per-ring initialization the
constructor pays while the cache adds ~35 mutex+scan round trips per
run. Full table and mechanism in [graph.md](graph.md) "Per-run ring
recycling: falsified"; the knob stays default-off.

### Per-run fixed cost, 1K re-attribution (2026-12-09)

The 2026-11-05 table above covered `with_fence` only, and its `single_stage_*` column is the fused pass-through (the streaming topology never runs there). This pass re-attributed the *sharded-terminal* streaming shapes the 1K tier actually executes, with throwaway env-gated `Instant` probes at the boundaries that are now the committed capture points (see "Committed caliber" below), driven by a throwaway example (220–330 runs, medians, `taskset -c 1-31`, release, glibc allocator pin). Sender fan-out and worker-closure builds are inside the spawn-walk remainder, not separate rows.

| phase (per run, medians) | `single_unordered_cheap` 1K (30 workers) | `with_fence` 1K (14 workers/stage, inline feeder) |
| --- | --- | --- |
| pool admission (`resolve_admission`: global-pool clone, lease CAS) | 0.10 µs | 0.15 µs |
| feeder ring construction | 0.4–1.1 µs (256 slots) | 3.2 µs (1000 slots) |
| feed setup (inline push or feeder-job submit) | 0.1–0.3 µs (job) | 2.1–2.5 µs (inline, per item) |
| spawn walk | 9.6–17.3 µs | 33.4–34.1 µs |
| — ring construction (sharded terminal 30 × 8 / 14 × 71; mid rings 256/1000 slots) | 5.2–7.7 µs | 15.2 + 5.6 µs |
| — pool job submission (30–31 jobs / 2×14 + forwarder) | 3.5–8.8 µs | 10.9–11.7 µs |
| — remainder (closures, sender fan-out, in-flight hints) | 0.3 µs | 4.4 µs |
| teardown (`ctx` drop: pool clone + unspent lease) | 0.12 µs | 0.24 µs |
| drain = execution (per item, not fixed) | 127–174 µs | 104–106 µs |
| wall clock | 137–185 µs | 145–148 µs |

Cross-process drift on these rows is ±30 % (the same shape read 137–211 µs across sessions), so only same-session comparisons below are load-bearing.

#### Committed caliber

`cargo bench -p youpipe --bench perrun_setup --features perrun-probe` re-reads the table from the committed capture points (`youpipe::perrun_probe`, `#[cfg]`-gated on the `perrun-probe` feature). A calibrated build compiles the capture points out and pays nothing; with the feature on, one run reads `Instant` at each phase boundary (a dozen per single-stage run, ~0.1 % of a 1K run: `sharded_term/single_unordered_cheap/1000` reads 202.8 µs probe-on vs 202.2 µs probe-off). The driver prints one column per shape at 1K and 4K (medians of 200 runs) plus a `wall` measured outside the probe:

- `setup` is the fixed per-run cost and `drain` the items' execution; `wall - (setup + drain)` is the caller-side `StreamPipe` build and `.run()` dispatch (outside `exec_stream`) plus the residual the phases do not cover — 5.8 µs on the 2026-12-09 session, the same order as the ~10 µs the size-sweep intercept above leaves unexplained.
- `rings` / `jobs` are sub-phases of `spawn_walk` (indented, do not add them to the total); the feeder job's submission is inside `feeder_setup`, unlike the 2026-12-09 split above.
- Readings are same-session only (the ±30 % drift applies); the 1K columns are the rows above, the 4K columns show which phases scale with `n` (`with_fence` at 4K outgrows its 1000-slot feeder ring, so its feeder becomes a job). Two smaller calibers: a size sweep of the single-stage cheap shape fits 140 ns/item with a **28.6 µs intercept** (n=2K/4K anchors), i.e. setup (11–18 µs) plus a ~10 µs residual the phases do not cover; and a counting allocator reports **259 fresh allocations per run** at 1K for the single-stage shape (rings ≈ 60, one `HeapJob` box per pool job, the rest per-worker staging/sender vectors), unchanged at 100K — per-run heap traffic is O(workers), not O(n).

Verdicts on the fixed-cost candidates:

- **Ring recycling** stays falsified for the stream spawn walk ([graph.md](graph.md) "Per-run ring recycling"): a bare constructor is 70–180 ns (14 rings of 71 slots: 1.5 µs), while the in-situ per-ring reading is 0.2–1.1 µs. The in-situ excess is first-touch/allocator and cross-core contention with the stages already running at that point of the recursive spawn walk, none of which a parked-allocation reset removes. (The graph engine's 3-edge-ring shape was re-gated on the assembly-only ids and landed default-on; [graph.md](graph.md) "Per-run graph ring recycling: landed".)
- **Per-run `Vec`/`Arc`/`Box` churn** is not a class: after rings and submission the whole spawn walk leaves 0.3–4.4 µs, the sender fan-out is 30 Arc clones, and `submit_batch` of 30 zero-sized jobs measures 12 ns/job in isolation. One heap box per parking job is inherent to the pool's `FnOnce` job storage.
- **Pool resolution** costs 0.10–0.17 µs (the global pool is a `OnceLock`); there is nothing duplicated to remove.
- **Eager vs lazy terminal allocation** has no lever left: the ordered window already materializes on the first out-of-order arrival, and at 1K every granted worker claims from its shard, so a lazy shard would only move the allocation into the run.
- **Collector thread spawn** does not exist — the collector drains on the caller thread (only the feeder/fence/async bridges own threads, all of them pooled or documented).
- **Pool job submission** is the one member with real mass (3.5–11.7 µs = 100–400 ns/job in situ: one box, one lease-guard `Arc` clone, the injector `push_n` publish, one wake scan per stage batch). The publish half is the open `injector-batch-publish` fork item; the rest is protocol.

Conclusion: at 1K the per-run setup is **11–18 µs on a single-stage chain and ~39 µs on a fence chain — 8–27 % of the wall clock**, split almost entirely between ring construction and pool job submission, both linear in the granted worker count. The remaining 1K gap to the fused pass-through is not setup: ~140 ns/item of streaming data-plane cost (the documented per-channel/shard contention) plus the worker wake ramp (`KeepWarm` is the caller-side mitigation; no in-pool signal exists, see [dead-ends.md](../dead-ends.md)).

The worker-count roll that came out of this attribution is recorded as its own item (todograph `stream-worker-division-1k`): at a *fixed* topology and 1K items the default division is monotone-slower with more workers (`single_unordered_cheap` 1K: 1 worker 26–30 µs, 2 workers 22–27 µs, 4 workers 33–35 µs, 8 workers 57–65 µs, 16 workers 108 µs, 30 workers 194–211 µs; the fence chain at 1K: 29/33/44/66 µs at 1/2/4/8 workers per stage), a ~7 ns/worker/item contention term that no realistic per-item work amortizes at small n. Changing the default worker division is a policy decision (it also sets the topology), so it is not taken here.

## Input-size-aware worker division (2026-12-09)

The roll above was taken with the topology held fixed; this landing makes the
default division itself `n`-aware: an unpinned sync/expand stage gets
`min(equal split of compute_workers, ceil(n / 512))` (`WORKER_ITEM_QUANTUM`,
[streaming.md](../streaming.md) "Default division"), explicit per-stage
worker pins
uncapped, inert above `512 × pool_threads` items. Because the cap *is* the
division, the per-stage ring capacities, the shard count and the lease
reservation shrink with it.

Protocol: cross-build replay interleave (`--compare <base fp>`, the baseline
executable re-spawned from the history cache), `--precision 1`, `--max-time`
6–8 s, `taskset -c 1-31`, base = `1100289`, candidate = the landing commit;
36 core-seconds of confirming draws included. The 10K tier was measured by
temporarily adding the midpoint to the four streaming targets (kept only in
`sharded_term` / `async_vs_tokio` / `sync_fuse` — the streaming topologies
where the cap actually binds — and reverted in `mixed_load`, whose rows are
fused pass-throughs and library anchors).

`sharded_term`, `sharded` arm (the default terminal):

| id @1K | candidate | Δ% | verdict |
| --- | --- | --- | --- |
| `single_unordered_cheap` | 25.24 µs | −86.1 | improved |
| `single_unordered_cpu` | 24.89 µs | −86.4 | improved |
| `single_ordered_cpu` | 27.20 µs | −85.4 | improved |
| `multi2_cheap` | 34.01 µs | −75.0 | improved |
| `multi2_cpu` | 34.63 µs | −75.9 | improved |
| `multi2_ordered_cpu` | 35.37 µs | −75.1 | improved |
| `multi3_cpu` | 40.71 µs | −65.9 | improved |
| `expand_cheap` | 39.03 µs | −79.2 | improved |
| `expand_cpu` | 41.52 µs | −80.0 | improved |
| `expand_f4_cheap` | 37.72 µs | −82.0 | improved |
| `expand_ordered` | 66.64 µs | −30.6 | improved (unconfirmed) |
| `workers2_cpu` (pin 2, control) | 25.58 µs | −6.8 | inconclusive |

At 10K the cap gives 20 workers instead of 31, and at 100K it is inert:

| id | @10K | Δ% | @100K | Δ% |
| --- | --- | --- | --- | --- |
| `single_unordered_cheap` | 885.6 µs | −34.0 | — | unresolved |
| `single_unordered_cpu` | 893.7 µs | −33.3 | — | unresolved |
| `single_ordered_cpu` | 940.5 µs | −33.9 | — | unresolved |
| `expand_cheap` | 1.294 ms | −15.2 | 12.26 ms | unresolved |
| `expand_cpu` | 1.292 ms | −26.8 | 12.19 ms | unresolved |
| `expand_f4_cheap` | 2.392 ms | −12.0 (unconf.) | 21.6 ms | unresolved |
| `expand_ordered` | 1.161 ms | −25.6 (unconf.) | 10.97 ms | unresolved |
| `multi2_cheap` | 939.5 µs | −0.1 (unchanged) | 9.248 ms | −0.2 (unchanged) |
| `multi2_cpu` | 908.7 µs | −0.2 (unchanged) | 9.137 ms | −7.7 (unconf.) |
| `multi2_ordered_cpu` | 958.7 µs | −1.8 | 9.397 ms | −1.2 |
| `multi3_cpu` | 704.6 µs | −0.0 (unchanged) | 6.552 ms | −0.7 |
| `workers2_cpu` (pin 2) | 126.9 µs | −42.2 (unconf.) | 994.1 µs | −37.6 |

`stream_pipeline` / `sync_fuse` (the fence chain is 3 stages, so the cap is
inert at 10K already):

| id | candidate | Δ% | verdict |
| --- | --- | --- | --- |
| `stream_pipeline/with_fence/1000` | 37.32 µs | −76.6 | improved (confirmed) |
| `stream_pipeline/with_fence/10000` | 942.7 µs | −0.9 | inconclusive |
| `stream_pipeline/with_fence/100000` | 8.563 ms | −0.0 | unchanged |
| `sync_fuse/fence_infra/1000` | 38.14 µs | −70.6 | improved |
| `sync_fuse/fence_infra/10000` | 918.5 µs | +0.3 | unchanged |
| `sync_fuse/fence_infra/100000` | 8.632 ms | +0.7 | inconclusive |
| `sync_fuse/cancel_pair_cpu/1000` (split / merged) | 34.47 / 25.46 µs | −75.9 / −86.5 | improved |
| `sync_fuse/cancel_pair_cpu/10000` (split / merged) | 910 / 886 µs | −0.4 / −49.9 | flat / improved |
| `sync_fuse/fence_pair_cpu/1000` (split / merged) | 46.01 / 37.20 µs | −53.6 / −71.9 | improved |
| `sync_fuse/fence_pair_cheap/10000` (split) | 674.4 µs | +1.5 | regressed |

Drift controls flat: `mixed_load/rayon_par_iter` +0.55 / +0.28 / −0.81 % on
the probe's 1K/10K/100K axis (+0.21 / +0.21 % on the committed 1K/100K axis
of the replay below), `mixed_load/tokio_spawn_blocking_cpu` +3.9 / −16.2 /
+2.3 % (that id's own 10K spread is ±10 %). The fused pass-through rows (`stream_pipeline/single_stage_*`,
`multi_stage_2`, `mixed_load/youpipe_stream_cpu`) are code-untouched — the
fused terminal returns before admission — and read |Δ| ≤ 8.4 % except
`youpipe_stream_cpu/100000` +6.0 %, the documented fused-leaf layout band
(same class as the 2026-11-05 +4.5 % on that id).

The `sync_fuse` split/merged gap shrinking at 1K (−75.9 vs −86.5 %, i.e. the
hand-composed chain no longer pulls ahead) is the division removing the
per-population crowd, not a fusion effect.

A second-session replay of the same gate (base re-recorded in-session,
`--precision 3 --max-time 3s`) reads the same shape and pins the error bar:
`with_fence` 1K −72.0 %, `fence_infra` 1K −72.6 %, `sharded_term` 1K
−58…−87 % (`multi2/3` −63…−75 %), 10K single-stage −19…−55 % with `multi2/3`
within ±0.9 %, and the 100K rows the cap leaves topologically unchanged
within ±2 % (`multi*`, `fence_infra` +0.05 %, `with_fence` −0.04 %). The
inert 100K `single*` / `expand_ordered` cells read −16…−24 %
("improved") in that same replay, which is the family's bimodality, not the
rule. Fused pass-through (`stream_pipeline/single_stage_*`, `multi_stage_2`,
`mixed_load/youpipe_stream_cpu`) stayed |Δ| ≤ 1.5 % except
`youpipe_stream_cpu/100000` −5.6 % (unconfirmed). The pinned `workers2_cpu`
control (identical topology both sides) reads +2.0 % at 1K with forced
confirmation draws and is compared against the stored run's 0.65 ms 100K draw
(+63.7 % there): cheap-and-micro ids skip the confirmation draw and that
100K reference is not stable, so the cell is `inconclusive`, not a
regression.

Resolution limit of the harness on this family: a **base-vs-base placebo**
(`--compare` against the binary's own fingerprint, both protocols) reads
−0.2…−3.1 % at 1K, +8.3 % at 10K, and **−10.9…−39.6 % at 100K on the
single-stage sharded rows** (identical code both sides) — that family is
bimodal per process, so its 100K cells are reported as `unresolved`: they
flip sign run to run while the base's own recorded median sits in the same
10.7–12.5 ms band as the candidate's. The 100K cells that *do* resolve are the
ones whose topology the cap provably leaves unchanged (`multi*`, `multi3`,
`with_fence`, `fence_infra`, `fence_pair*`), and they read flat. The
inertness above 16K is arithmetic, not a measurement: `ceil(100000 / 512) =
196 > 31`, pinned by `default_worker_division_is_n_aware`.

## Worker-count curve at a fixed topology, and the policy it decides (2026-12-09)

The division above prices the per-run setup against `n`. This pass prices the
data plane against the **granted worker count** at a fixed `n`, for a stage
that does almost nothing per item and for stages that do real work — the table
the division's policy has to survive.

Protocol: the `sharded_term` bench's `YOUPIPE_BENCH_STAGE_WORKERS=w` vehicle
pins the stage under test (otherwise the default division decides), one fresh
process per pin, `--no-ab` (solo arms, the `sharded` arm is read), medians of
three interleaved draws per cell (ascending `1,2,4,8,16`, reversed, ascending
again; the `24` and `31` cells come from two follow-up sweeps of the same
shape), `--track-env YOUPIPE_BENCH_STAGE_WORKERS --no-resume --json <file>`,
`taskset`-free on the 32-core host, same session. `heavy` is a 10 000-round
linear recurrence (~1 µs/item at the folded ~0.095 ns/iter, see
[attribution.md](attribution.md) "LLVM folds constant-iteration CPU work"),
`heavy4` 40 000 rounds (~3.8 µs/item). Pin 32 is **not** a valid split anchor:
32 pins + the feeder slot exceed the 32-thread pool, so `admit` falls back to
dedicated OS threads (1K reads 712 µs vs the pool's 203 µs); the equal split
above 16K is 31 and is measured as such.

Cheap stage, `single_unordered_cheap`, per-run wall (ns/item in parentheses):

| workers | 1K | 10K | 100K |
| --- | --- | --- | --- |
| 1 | 19.1 µs (19.1) | 125.0 µs (12.5) | 1.148 ms (11.5) |
| 2 | 25.0 (25.0) | 122.4 (12.2) | 1.069 (10.7) |
| 4 | 36.3 (36.3) | 127.1 (12.7) | 1.445 (14.5) |
| 8 | 59.1 (59.1) | 357.9 (35.8) | 2.766 (27.7) |
| 16 | 101.4 (101.4) | 627.9 (62.8) | 5.548 (55.5) |
| 24 | 167.7 (167.7) | 1.103 ms (110.3) | 10.41 (104.1) |
| 31 (the >16K split) | 203.4 (203.4) | 1.368 ms (136.8) | 8.438 (84.4) |

@100K, heavy stages (same protocol):

| workers | `heavy` (~1 µs) | `heavy4` (~3.8 µs) |
| --- | --- | --- |
| 1 | 955.9 ns/item (95.6 ms) | — |
| 2 | 480.1 (48.0 ms) | — |
| 4 | 242.0 (24.2 ms) | 953.4 (95.3 ms) |
| 8 | 124.8 (12.5 ms) | 481.3 (48.1 ms) |
| 16 | 65.9 (6.59 ms) | 244.4 (24.4 ms) |
| 24 | 115.0 (11.5 ms) | 167.4 (16.7 ms) |
| 31 | 135.7 (13.6 ms) | 185.2 (18.5 ms) |

Read-out: the cheap stage's per-item cost is the crowd's claim cadence, so it
grows with the grant at every `n` (1 → 31 workers: 19 → 203
ns/item at 1K, 12.5 → 137 at 10K, 11.5 → 84 at 100K; the two top 100K cells
swap order inside the family's draw band) and the 2-worker cell wins
by 5–9x at 10K (against the 62.8–110.3 ns/item the 16–24-worker cells cost
there, bracketing the division's 20-worker grant) and 7.9x at 100K. A stage that does real work inverts
the ordering: at 1 µs/item the 2-worker cell costs 7.3x the 16-worker cell
(480 vs 66 ns/item), and at 3.8 µs/item 5.7x (at 4 vs 24 workers). No single
grant is right for both, at the same `n`: the `n`-only rule cannot see the
per-item cost, so it cannot choose. The curve is also not monotone at the top
— `heavy` peaks at 16, `heavy4` at 24, and both lose again toward the
full split, where the run occupies every pool thread plus the caller-thread
collector. The 100K cheap cells keep the family's ±40 % draw band (`31` reads
84–117 ns/item across sessions) and are medians of the three draws, never a
single one.

Policy decision (closing todograph `stream-division-delivery-cap`): keep the
division, ship the per-shape pin guidance ([tuning.md](../../advanced/tuning.md#worker-budget-across-stages-streaming)).
A conservative default cap was rejected on this table: any cap low enough to
serve the cheap stage (≤ 4) costs the 1 µs stage 3.7x and the 3.8 µs stage
5.7x, while a cap high enough to leave the heavy rows flat (≥ 24) leaves the
cheap stage 8–10x on the table. The compile-time-visible selector the last option
wanted already exists on the call site that knows the closure's cost
(`SyncStageOptions::workers`), so a second cost-hint knob would only duplicate
it. The default division keeps pricing what it was built for (the per-run setup
below 16K, inert above), and the pin is the cheap stage's escape hatch.

## No input-size cap on the async stage concurrency (2026-12-09)

The sync division's async twin was measured and falsified before landing: an
unpinned async stage was to admit at most `ceil(n / K)` driver tasks instead
of its `io_concurrency` (128), on the premise that a 1K run spawns 128 tasks
(`Box::pin` + spawn + per-task setup) where a handful suffices. Two structural
facts refute the premise before the bench does:

- `MuxPlan::new(concurrency, parallelism)` spawns
  `min(io_concurrency, runtime workers)` drivers — 31 at the default 32-worker
  runtime, for every `n >= 31`. `io_concurrency` is the stage's **in-flight
  admission bound**; it was never a task count.
- `StreamCtx::stage_io_concurrency` already clamps to `[1, n]`.

The one-task-per-slot shape the premise describes exists under
`YOUPIPE_ASYNC_MUX=0`, and its documented A/B prices the whole crowd at
**+2.8…+3.7 % @1K** on the instant-future `sharded_term_async/async1_*` rows
("Async stage drivers" in [../streaming.md](../streaming.md)) — the cost the
default mux policy already removes.

Protocol: same-binary env pin (`YOUPIPE_BENCH_IO_CONCURRENCY`, temporary and
reverted with the campaign) against a stored default run, tourbillon replay
interleave, `--precision 1 --max-time 10s`, `taskset -c 1-31`,
`--confirm-draws 2`; a 10K midpoint was temporarily added to
`sharded_term_async` (reverted) because it is the only **solo** async-stage
target with a history comparison — the `sync_fuse` async tail is registered as
an `ab_pair`, whose arms carry no cross-build row. Explicit pins (`io_async`
pins 512 in its own bodies) are outside the rule by construction and
unchanged.

Δ vs the stored 128-slot default, `sharded_term_async` (1K rows ~0.92 ms,
10K rows ~2.05 ms; the pair counts are small because each row's CI settles
after a few cheap pairs):

| id | pin 2 @1K (rule value) | pin 16 @1K | pin 20 @10K (rule value) |
| --- | --- | --- | --- |
| `async1_cheap` | +7.3 regressed | +13.0 regressed | +10.9 regressed |
| `async1_cpu` | +5.8 regressed | +10.6 regressed | +20.2 regressed |
| `async1_ordered_cpu` | +11.0 unconfirmed | +12.8 regressed | +12.5 regressed |
| `async0_cheap` (feeder-only control) | −1.4 inconclusive | +5.9 regressed | +54.1 regressed |

An earlier pass on the same family read pin 4 at +7.4…+11.2 % and pin 16 at
+5.5…+16.9 %. The feeder-only control is the only row that ever leaned faster
(pin 4 −1.3 %, inconclusive). The cap would be inert above
`512 × 128 = 64K` items, so no 100K row is in scope.

A base-vs-base placebo (same environment, `--compare` the run's own stored
rows) reads −0.01 / +0.50 / +0.72 / +3.41 % (the last on 16 pairs; the other
three on 128–1024), so the harness resolves a ~3 % effect there; every pin
row above leans the opposite way from the rule's premise.

Mechanism: each removed slot is removed admission parallelism. Instant futures
resolve on their driver's inline poll, so the stage is CPU-parallel across the
drivers and a smaller fan-out serializes the same items over fewer runtime
threads. The sync side's counter-term (a granted worker's ~7 ns/worker/item
ring-contention cadence) has no async twin — the drivers contend on the shared
intake ring, but the claim batch is already clamped to each driver's free
admission capacity.

Caliber caveat: these rows are ~90 % per-run tokio runtime construction.
Temporarily attaching a process-static `TokioPool` to the bench (reverted)
drops the 1K rows from ~920 µs to ~90 µs, i.e. the ~105 µs that pin 16 adds to
the row is engine work on a ~91 µs engine row — the cap roughly doubles the
async path's own cost. `acquire_async` builds the runtime per run by design
(attach `.with_async_pool` to reuse it); the bench's own missing pool reuse is
filed as todograph `sharded-term-async-runtime-reuse`.

Verdict: the sync division's input-size cap has no async twin. `io_concurrency`
stays the per-stage/pipeline knob with its `[1, n]` clamp and the
`min(io_concurrency, runtime workers)` driver policy; no cap landed.

## Sharded-terminal shard depth (`YOUPIPE_SHARD_DEPTH`, todo #48, 2026-11-08)

r5 attribution read the collector's batch claims clustering at the shard
cap (~8 items at 32 workers, 0.25 claims/item — one stamp-walk preamble
plus one SeqCst cursor store per ~4 items) and proposed flooring each
sync terminal shard at the 64-slot claim cap so a claim could amortize
both. Same-binary knob A/B (`bench_ab.sh -E
off=YOUPIPE_SHARD_DEPTH=0 -E on=YOUPIPE_SHARD_DEPTH=1`, 5 per-id
isolated interleaved rounds, 32 cores) falsifies it — the direction of
the effect is inverted on every target cell:

| id | off | on | Δ% | dom b | verdict |
| --- | --- | --- | --- | --- | --- |
| single_unordered_cheap @1K | 198.3 µs | 230.2 µs | +16.1 | 0/25 | regression (stable) |
| single_unordered_cpu @1K | 197.4 µs | 227.2 µs | +15.1 | 0/25 | regression |
| single_ordered_cpu @1K | 201.8 µs | 230.0 µs | +13.9 | 0/25 | regression (stable) |
| single_unordered_cheap @100K | 12.06 ms | 18.39 ms | +52.5 | 0/25 | regression (stable) |
| single_unordered_cpu @100K | 12.37 ms | 18.91 ms | +52.9 | 0/25 | regression |
| single_ordered_cpu @100K | 12.79 ms | 18.28 ms | +43.0 | 0/25 | regression |
| multi2_cpu @100K (control) | 9.293 ms | 8.768 ms | −5.7 | 25/25 | improvement (dominant) |
| multi2_cpu @1K (control) | 135.9 µs | 139.1 µs | +2.4 | 4/25 | noise |
| workers2_cpu @1K/@100K (control) | — | — | +0.9 / +0.4 | ≤13/25 | noise (floor inert: 256/2 = 128 ≥ 64) |

All no-regression gates flat (`stream_pipeline/single_stage_{ordered,unordered}`,
`mixed_load/youpipe_stream_cpu` @1K/@100K within ±0.8 % — the fused
pass-through builds no terminal channel; the knob does not leak outside
the streaming terminal path).

Mechanism: the shallow shard cap is not a claim-amplifier bottleneck, it
is what bounds producer runaway. At 8-deep shards a worker blocks after
8 undelivered items, keeping every shard's readiness short and the
collector's round-robin pass balanced; at 64-deep one racing producer
parks a 64-slot run in its shard while the pass walks 32 mostly-empty
rings — the stamp-walk preamble moves from per-claim to per-shard-per-pass
exactly when the claim count needed to fall. @1K the lifted aggregate
(32 × 64 = 2048) additionally exceeds n, removing terminal backpressure
for the whole run. The r5 claim-frequency reading was pacing evidence,
not headroom. The one control that wins fits the same mechanism: behind
a mid channel (`multi2`) the terminal's producers are paced upstream, so
depth only adds drain slack — the same reason deep terminals win on fence
chains through `YOUPIPE_CHAIN_FLOOR` (paced chunk releases) and lose
here (unpaced direct feeder).

Landed default-off: `ShardDepth::Off` is the built-in tier, `ClaimCap` /
`Slots(n)` stay as the depth A/B/sweep calibers (env knob +
`with_shard_depth`), for the terminal-behind-mid-channel shape or any
future depth proposal. Falsification index in
[dead-ends.md](../dead-ends.md).

### Depth shape scan: no scoped auto tier (todo #48 residual, 2026-11-08)

The `multi2_cpu/100K` control win asked whether a scoped auto tier —
`ShardDepth::Auto` lifting only terminals whose producers are paced by an
upstream mid channel, the `YOUPIPE_CHAIN_FLOOR` precedent — should become
the default. A 3-sided same-binary scan (`off=YOUPIPE_SHARD_DEPTH=0` /
`d16=16` / `d64=64`, 5 per-id isolated interleaved rounds; `multi2_cheap`,
`multi2_ordered_cpu`, `multi3_cpu` added as scan calibers) falsifies the
predicate on every axis. Δ% vs off per cell (`d16 | d64`, `n` = noise,
bold = stable/dominant; d64 ≡ the `ClaimCap` tier at the default
`YOUPIPE_BATCH_RECV` cap of 64):

| shape | @1K | @100K |
| --- | --- | --- |
| single_unordered_cheap | +5.3 n \| +15.0 dom 0/25 | +10.0 n (2/25) \| **+58.0 stable 0/25** |
| single_unordered_cpu | +4.6 n \| +15.0 dom 0/25 | +10.8 n (5/25) \| **+57.5 stable 0/25** |
| single_ordered_cpu | +3.1 n \| +14.1 n | **−8.1 dom 25/25** \| **+48.8 stable 0/25** |
| multi2_cpu | −1.2 n \| +2.0 n | +0.7 n \| **−5.9 stable 25/25** |
| multi2_cheap | −0.8 n \| +1.8 n | +1.4 n \| **−5.6 25/25** |
| multi2_ordered_cpu | +0.1 n \| +1.7 n | +0.5 n \| **−6.5 stable 25/25** |
| multi3_cpu | +1.0 n \| **+5.5 stable 0/25** | +0.4 n \| −0.6 n (14/25) |
| expand_cheap | **−31.2 stable 25/25** \| **−21.7 stable 25/25** | **−43.3 stable 25/25** \| **−22.8 25/25** |
| workers2_cpu (inert split) | −2.1 n \| −1.7 n | +7.5 n \| +2.2 n |
| with_fence (floor covers it) | flat \| flat | flat \| flat |
| fused gates | flat \| flat | flat \| flat |

- The predicate's member set is not the winner set: `multi3_cpu` — same
  predicate, one more mid channel — is flat @100K (−0.6 %, 14/25) while
  every `multi2_*` @1K leans regressive at d64 (+1.7…+2.0 %), so the win
  is size-scoped with no measured boundary between the anchors.
- The biggest winners sit OUTSIDE the predicate: the expand terminal is
  fed straight off the feeder ring yet reads −31 % @1K / −43 % @100K at
  d16 (25/25) — and the tiers conflict across winners: expand peaks at 16
  (64 gives back half the win), `multi2` only responds at 64 (16 is
  flat), `single_ordered/100K` wins at 16 and inverts to +48.8 % at 64.
  One compiled tier cannot serve them, and the response surface admits no
  clean compile-time predicate.
- The d64 single-stage regressions reproduce the #48 A/B at both sizes
  (+14…+15 % @1K, +49…+58 % @100K); `with_fence` stays flat (the chain
  floor already deepened that terminal) and every fused gate flat (no
  terminal channel).

Depth stays a per-shape opt-in (`Off` default). Falsification index in
[dead-ends.md](../dead-ends.md).

### Expand-terminal depth scan: scoped default `Slots(16)` (todo #48 follow-up, 2026-11-08)

The shape scan's one big winner family (the expand terminal, −31…−43 %
at d16) got its own 3-sided scan with three added calibers — `expand_cpu`
(per-input CPU), `expand_f4_cheap` (fan-out 4, the burst-amplification
axis), `expand_ordered` (ordered expand) — over `off` / `d16` / `d32`
(`bench_ab.sh -E`, 5 per-id isolated interleaved rounds, 32 cores,
`target/bench-ab/expandscan`). d16 vs off, per cell (Δ% = d16 relative
to off; verdict per the aggregator, dom = cross-round dominants):

| id | @1K | @100K |
| --- | --- | --- |
| expand_cheap | **−30.9 % stable 25/25** | **−29.6 % dominant 0/25** |
| expand_cpu | **−30.9 % stable 0/25** | **−46.0 % 0/25** (34 %/34 % spreads) |
| expand_f4_cheap | **−43.4 % stable 25/25** | **−47.7 % stable 0/25** |
| expand_ordered | **−7.8 % stable 0/25** | **−18.9 % dominant 0/25** |

Every expand variant wins d16 over off at both sizes (minimum +7.8 %).
d32 is NOT a consistent tier: it beats d16 only on `expand_f4_cheap`
(−31.1 % @1K / −43.1 % @100K further) while LOSING on the fan-out-2
family @1K (`expand_cpu` +2.2 %, `expand_cheap` +2.8 %,
`expand_ordered` +3.8 % stable regression) — at 32 workers × 32 slots
the lifted aggregate (1024) exceeds n = 1000, the same backpressure
removal that regressed the single-stage shapes @1K in #48. d16 is the
only tier with a uniform >2 % win across the family.

Controls held: the non-expand cells on the same scan keep the #48
readings (single-stage `single_*` @1K prefer off by 4–5 %, d32 regresses
them +8…+55 %; `multi2_*` is flat at d16 vs off and only moves at deeper
tiers — `multi2_cpu/100K` −3.6 % dominant at d32 vs d16, reproducing
the 64-tier pattern; `multi3` flat; the inert-split `workers2` flat).

Mechanism (same axis as the #48 falsification, inverted by the expand
feeder's burst amplification): the #48 regression face is one racing
producer parking a deep run while the collector's round-robin pass walks
mostly-empty rings — the shallow cap bounds runaway and keeps the pass
balanced. The expand terminal inverts both halves. Its "runaway" is the
fan-out itself: one claimed input expands into fan-out × output messages
pushed into the worker's own SPSC shard (self-produced, no cross-worker
competition), so a ~8-slot shard fills mid-burst and parks the expansion
against the collector's pass — the claim/expand/park/release ping-pong
the d16 floor removes by giving one claim's whole amplified run room to
land, after which the collector's batched claim drains it in one stamp
walk. Deeper is not uniformly better because the pass-balance cost
returns (d64 gives back half the win; d32's @1K lifted-aggregate effect
above), so the tier sits at the smallest depth that absorbs the burst:
16 slots covers fan-out 2 with margin and fan-out 4 with one collector
pass of slack.

Decision: the depth tier became `ShardDepth::Default` — the built-in
per-terminal-kind default resolving to `Slots(16)` on the expand
terminal (`ExpandStage` and `OrderedExpandStage`, the two measured
kinds; `GroupedExpandStage` is unmeasured and stays `Off`) and `Off`
everywhere else. Resolution keeps the knob precedence (env pin >
`with_shard_depth` config > `Default`), so `YOUPIPE_SHARD_DEPTH=0`
still recovers the flat split everywhere.

### Expand-terminal depth default final A/B (todo #48, 2026-11-08)

Post-landing confirmation on the changed tree, new binary (`def` = the
scoped default, env unset, vs `off` = `YOUPIPE_SHARD_DEPTH=0`; same
harness, 5 per-id isolated interleaved rounds,
`target/bench-ab/expandfinal`). Δ% = def relative to off:

| id | off | def | Δ% | verdict |
| --- | --- | --- | --- | --- |
| expand_f4_cheap @1K | 527.7 µs | 301.9 µs | **−42.8** | stable 0/25 |
| expand_f4_cheap @100K | 43.6 ms | 22.91 ms | **−47.5** | stable 0/25 |
| expand_cpu @1K | 291.6 µs | 202.3 µs | **−30.6** | 0/25 |
| expand_cheap @1K | 291.5 µs | 201.1 µs | **−31.0** | stable 0/25 |
| expand_cpu @100K | 23.65 ms | 12.86 ms | **−45.7** | stable 0/25 |
| expand_cheap @100K | 17.88 ms | 12.51 ms | **−30.1** | dominant 0/25 |
| expand_ordered @100K | 17.47 ms | 13.51 ms | **−22.7** | dominant 0/25 |
| expand_ordered @1K | 251 µs | 229.4 µs | −8.6 | noise (5/25, direction consistent with the scan's stable −7.8 %) |
| every `single_*`, `multi2_*`, `multi3_cpu`, `workers2_cpu` cell | — | — | ±5.3 | noise |

Every expand cell favours def; every non-expand cell is noise — the
scoped default changes nothing it does not own. One footnote for the
record: `single_ordered_cpu/1K` read −2.2 % dominant (off faster) with
a 67 % def-side round spread; def and off are behaviourally identical
on that id (same binary, the tier only touches the expand terminal's
shard capacity), so this is the documented same-binary wobble class,
not a knob effect.


## Async recv batching (`YOUPIPE_ASYNC_CLAIM_BATCH` / `YOUPIPE_ASYNC_DRAIN_BATCH`, todo #50, 2026-11-08)

The fork's batch-recv machinery surfaced on the async rx faces (`AsyncRx::try_recv_batch`,
`MpscAsyncReceiver` twin; `TryRecvItem` supertrait over all four receiver flavours),
then the two sites were knobbed and A/B'd separately (`bench_ab.sh -E` same-binary
runtime knobs, 5 per-id isolated rounds, taskset protocol).

Site (a), the M:N drivers' intake claim — first cut **unclamped** (a raw 64-run per
ring-cursor CAS):

| id | Δ% | dom | verdict |
|---|---|---|---|
| `sharded_term_async/async1_cpu/100000` | −12.6 | 25/25 | improvement*stable* |
| `sync_fuse/async_pair_cpu_merged/1000` | −11.3 | 25/25 | improvement*stable* |
| `sharded_term_async/async1_cheap/100000` | −10.5 | 24/25 | improvement |
| `sharded_term_async/async1_cpu/1000` | −6.9 | 25/25 | improvement*stable* |
| `sharded_term_async/async1_cheap/1000` | −6.3 | 25/25 | improvement*stable* |

… but the parky gates collapsed (**all stable regressions, 0/25**):
`io_async_pure/youpipe_async/200` **+245.4 %**, `io_async_mixed/youpipe_mixed_async/200`
**+245.4 %**, `io_async_pure/2000` **+20.1 %**, `io_async_mixed/2000` **+16.3 %**
(spreads <1.5 % on the 200 rows); `mixed_load/youpipe_stream_cpu` noise. Mechanism:
a claim run 8–64× the driver's admission cap lets one driver hoard the ring's ready
burst — claimed items leave the ring and are invisible to the peers, whose IO waits
have not started, so stage-wide IO parallelism collapses onto the hoarder's few
in-flight slots (the sync claim path's per-worker share is the exact precedent;
see [../dead-ends.md](../dead-ends.md)). Fix: clamp the claim run to the free
admission capacity (`claim_cap.min(cap - in_flight)`) — claim only what you can
admit now. Clamped re-run:

| id | Δ% | dom | verdict |
|---|---|---|---|
| `sync_fuse/async_pair_cpu_merged/1000` | −10.5 | 25/25 | improvement*stable* |
| `sharded_term_async/async1_cheap/1000` | −6.5 | 25/25 | improvement*stable* |
| `sharded_term_async/async1_cheap/100000` | −6.2 | 25/25 | improvement*stable* |
| `sharded_term_async/async1_cpu/1000` | −5.8 | 25/25 | improvement*stable* |
| `sharded_term_async/async1_cpu/100000` | −2.2 | 19/25 | noise |

…and the gates went flat: `io_async_pure/{200,2000}` −0.2/−0.8 %, `io_async_mixed`
+0.1/+0.5 %, `mixed_load/1000` −0.3 % (all noise, dominance ≤16/25);
`mixed_load/100000` −14.5 % on a 15.5/45.9 % spread (19/25) — the fused row's
documented bimodal band, noise. **Verdict: promoted to default on at cap 64.** The
clamp trades away part of the deep 100K-cpu amortization (−12.6 → −2.2 noise) — the
safe rhythm, not the hoarding one.

Site (b), the async terminal collectors' burst drain (`YOUPIPE_ASYNC_DRAIN_BATCH`,
`drain_*_async` batch arm over `MpscAsyncReceiver::try_recv_batch`): every
terminal-paced row noise — `async1_cheap/100000` +3.1 % (8/25), `async1_ordered_cpu/100000`
−2.5 % (22/25), `async0_cheap/100000` −2.1 % (20/25), `async1_cpu/100000` −1.6 %
(15/25). The r6 attribution's 14.6 % caller-thread span share was real, but the
shape's wall is claim-side paced (site (a) dominates); once claims batch, the
collector's per-item store sits under the throughput line. **Verdict: default off**,
kept as the A/B vehicle.

## Single-ring async intake: `poll_claim`'s duplicate walk (2026-12-09)

`RxIntake::poll_claim` probed the ring with `AsyncReceiver::try_recv` before
falling through to the fork's `poll_recv_cached`, whose `poll_item` opens with
the same non-blocking pop. Every empty poll — the base state of a driver waiting
on its intake — paid that walk twice. Attribution
(`hotpath-profile stream-engine-async 1000000 10`, one process): the driver side
reads 0.28 `AsyncReceiver::try_recv` calls/item at p50 831 ns on the MPMC mixed
ring shared by every driver and producer, ~74 % of the summed driver-thread
budget, all of it from the probe (`try_claim`'s per-item arm is off by default).

Fix: `poll_claim` is one `poll_recv_cached`. The ready path still pops before any
waker registration (pinned by `rx_intake_poll_claim_ready_path_is_registration_free`);
EOF still resolves through the fork's disconnected-after-drain verdict.

Verdict (replay interleave against the stored pre-change run `9d208c96`,
`sharded_term_async/async1_*` @100K, `--precision 3 --max-time 25s`):
`async1_cheap/100000` **−3.6 % [±1.3 %] improved**, `async1_cpu/100000` −0.6 %
(inconclusive, CI ±1.2 %), `async1_ordered_cpu/100000` −3.9 % (inconclusive —
the fresh-process confirmation draw disagreed, layout luck rather than
mechanism). Nothing regressed; the shape is collector-paced (`drain_unordered_async`
= 97.6 % of wall), so the driver-side saving shows up as CPU headroom on the
runtime workers, not as wall clock. Kept: it removes duplicated work at no
measured cost.

## Default async runtime recycling (2026-12-09)

An anonymous `run()` (no `with_async_pool`) built and dropped a whole tokio
multi-thread runtime per call. Attribution (same-binary A/B, the
`YOUPIPE_ASYNC_POOL_CACHE` knob off vs on, 2 rounds × 2 sides, one fresh
process per side per round, `taskset -c 1-31 --precision 2 --min-samples 16
--max-time 8s --no-resume`): the rows pay it inside the timed region, and the
recycling cache removes it — `sharded_term_async` (`benches/sharded_term_async.rs`
now carries the 10K transition size):

| row | off (per-`run()` build) | on (recycled) | Δ |
| --- | --- | --- | --- |
| `async0_cheap/1000` | 965.4 µs | 191.9 µs | −80.1 % |
| `async0_cheap/10000` | 2054.2 µs | 1438.2 µs | −30.0 % |
| `async0_cheap/100000` | 16.21 ms | 13.45 ms | −17.0 % |
| `async1_cheap/1000` | 900.3 µs | 81.5 µs | −90.9 % |
| `async1_cheap/10000` | 2024.3 µs | 1487.3 µs | −26.5 % |
| `async1_cheap/100000` | 18.58 ms | 16.11 ms | −13.3 % |
| `async1_cpu/1000` | 903.7 µs | 82.5 µs | −90.9 % |
| `async1_cpu/10000` | 2016.3 µs | 1524.0 µs | −24.4 % |
| `async1_cpu/100000` | 18.46 ms | 16.34 ms | −11.5 % |
| `async1_ordered_cpu/1000` | 928.8 µs | 81.5 µs | −91.2 % |
| `async1_ordered_cpu/10000` | 2063.2 µs | 1530.6 µs | −25.8 % |
| `async1_ordered_cpu/100000` | 18.62 ms | 16.72 ms | −10.2 % |

Both rounds agree per id (spreads <1.5 % on the on side, <4 % on the off side).
The 1K rows drop to the engine's own ~82 µs — before this, ~810 µs of every
small async row was runtime construction, and any async-stage effect of ~100 µs
read as +13 % instead of doubling the engine row. The 100K rows are not
unchanged as the earlier attribution predicted: they also pay the build (~800 µs)
plus the teardown (32-thread join) out of 16–19 ms, i.e. −10…−17 %.

Controls (same protocol, `--max-time 3s --min-samples 8`): `io_async_pure/*` −1.6…+0.7 %
(its benches attach a process-static `TokioPool` already, so the cache is
bypassed), `mixed_load/youpipe_stream_cpu` −3.6 / +0.4 % on a 10/80 µs row (layout
noise), `mixed_load/rayon_par_iter` −2.9/−0.8 %, `tokio_spawn_blocking_cpu`
+0.9/+1.0 % — no leakage into sync streaming or caller-managed pools.

### The 24 µs "replayed baseline arm" was a harness pairing artifact

The previous lane read a 90 µs candidate against a 24 µs replayed-baseline arm
and non-monotone deltas across the four rows while a manual
`--bench <id>` child of the same binary read the expected 90 µs. Reproduced
here; it is tourbillon's baseline resolution, not an engine effect:

- The history store is **workspace-global and shared across linked git
  worktrees** (`<user cache>/tourbillon/workspaces/<main-repo-key>`), so
  `--compare latest` names the newest completed run **of any bench target in the
  repository**, including a concurrent lane's run in another worktree. When it
  resolves another target's run, the baseline plan holds that target's ids: rows
  come back as `added`/`removed` (observed: a baseline plan of `sharded_term/*`
  rows against the `sharded_term_async` candidate) instead of a comparison.
- When the resolved run does hold the id but was recorded under different
  measurement flags, tourbillon silently degrades to `LoadedCrossSession`
  ("baseline config differs: … a cross-session delta mixes two configs") and
  pairs stored sample batches against the candidate's fresh run. That pairing
  measures neither arm's per-iteration time on the current workload — the first
  run of this campaign read a ~20 ms "baseline" for a 900 µs row this way, and
  `--worker-env` has no effect in that fallback (the candidate side is the
  parent's own fresh run, knob off), which is why the cache looked inactive.
- A manual `--bench <id>` child has no baseline arm at all, so it reads the
  engine number (90 µs) while the comparison table reports the artifact.

Re-run protocol: pin the baseline by fingerprint (`--compare <fp>`, i.e. the
run recorded under the same flags and tracked env), never `latest`, whenever
other lanes or bench targets share the workspace; `--json` names the mode
(`replay_interleave` vs `loaded_cross_session`) and `baseline_config_differs`.
The readings above are interleaved fresh-process solo runs per side, which is
the same-binary A/B without the baseline-resolution layer.
