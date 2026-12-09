# Cross-library Comparison and Counters

## Horizontal cross-library comparison (2026-09)

`crates/youpipe/benches/horizontal.rs` answers the "what should I pick for my workload?" question across the ecosystem, youpipe, rayon, tokio, `futures::stream`, and hand-written `std::thread` baselines, over seven representative scenarios, and exports JSON that `perf/plot-horizontal.py` renders into the published SVG charts (the repo README plus the charts below; matplotlib via `uv run`; throughput, higher is better, min–max whiskers on the bar panels). The source data for the published charts is committed at `perf/horizontal/results.json`.

```sh
cargo bench -p youpipe --bench horizontal -- --rounds 5  # ~5 min incl. build
uv run perf/plot-horizontal.py                     # results.json → docs/src/assets/*.svg
```

### Charts

Throughput, higher is better; bar-chart whiskers span the five interleaved rounds. The balanced-CPU panel is drawn as × rayon on a linear axis: its absolute values span three decades across the batch sweep (1.8 → 2070 M items/s), and on the previous log-scale line chart the 4–5× youpipe advantage read as near-parity. Rayon's absolute throughput at each batch size rides as a second line under the batch-size tick labels, so any bar's absolute value is ratio × that number.

![CPU pipelines: youpipe vs rayon vs hand-written std threads](../../assets/bench-cpu.svg)

![IO pipelines: youpipe vs tokio vs futures](../../assets/bench-io.svg)

![Mixed sync + async pipelines: youpipe vs tokio vs futures vs rayon](../../assets/bench-real.svg)

### Methodology

- Interleaved rounds, ABCABC rather than AABBCC. Every round runs every (scenario, batch, library) once, and odd rounds reverse the library order to cancel position bias. Verdicts are the median across rounds, the same drift-cancelling logic as `perf/bench-suite`, applied inside a single process (one tokio runtime + one `TokioPool` handle shared by everything; per-iteration runtime construction would dominate small batches).
- Per-iteration timing, setup excluded. Each job times only the workload (`Instant` around the run). CPU scenarios borrow the input on both sides: youpipe `pipe_ref(&data)` vs rayon `data.par_iter()` vs chunked borrows, each library's idiomatic call over the same warm slice, nothing cloned or freed inside the timed region. (History: before `pipe_ref` existed, the owned `pipe(v)` rows consumed a fresh cache-warmed clone and freed it in-region, and rayon was given an `into_par_iter` twin to match, a four-caliber tangle whose lesson, that fresh-clone/free cycles are worth ~35 % at 1M, lives on in the criterion benches in [sync-fused.md](sync-fused.md).) Results are black-boxed so LLVM cannot DCE the map chains.
- Simulated IO never touches the disk. Async waits use `tokio::time::sleep`, blocking waits `thread::sleep` (1 ms / 8 ms tail). The realistic web scenario speaks HTTP/1.1 over a loopback Unix-socket mock server with server-side latency control. UDS rather than TCP, because short-lived TCP connections pile up tens of thousands of client-side TIME_WAIT sockets across rounds and eventually exhaust the ephemeral port range, while UDS has no TIME_WAIT.
- In-flight caps must be aligned within a scenario. This one silently flipped two verdicts by ~2× in the first draft: youpipe's `io_concurrency` (256/512) capped concurrent IO while the tokio baseline spawned one task per item (effectively unbounded). With the cap left low, the doc pipeline scored youpipe 35 ms vs tokio 17 ms; raising youpipe to 4096 (above the largest batch, i.e. unbounded like spawn-per-item) reversed it to 14 ms vs 17 ms, and the original gap was queueing behind the concurrency cap rather than framework overhead. Rule: `io_async` compares the finite-cap regime (all three at 512), `mixed/real_doc/real_web` compare the unbounded regime (all three effectively unlimited). Fairness is a property of the scenario, not of each library's default.
- Input lifecycle must be uniform within a CPU scenario (2026-09 fix, superseded by `pipe_ref`): comparing an owned-input call against a borrowing one measures the input lifecycle rather than the engine, since the freeing side pays the clone's cache thrash right before the clock starts, an asymmetry worth ~35 % at 1M. The fix is structural now: both sides borrow the same warm slice (`pipe_ref` vs `par_iter`), which also collapsed the 1M round-to-round drift from ±25 % (fresh 8 MB clone + in-region free) to a few percent.
- Machine: 32-core AMD (Zen) Linux, bench pinned to cores 1–31 (`taskset -c 1-31`, core 0 left to OS/IRQ housekeeping), 5 rounds × 700 ms measurement, ~2–8 % cross-round spread on most cells.

### Results (median ms per iteration, 5 interleaved rounds; 2026-11-16 rerun on the 0.10.0 tip, fe14b6f)

Baseline note: this rerun sits on the glibc allocator pin (`960ef90`, `M_TRIM_THRESHOLD=-1`, `M_MMAP_THRESHOLD=32 MiB`, applied at every bench entry since). The pin routes the rayon/std-threads buffers up to ~30 MiB (1M–4M elements) off their historical dynamic-mmap path onto the sbrk heap, so their large-size cells read systematically slower than the 2026-11-06 table (rayon @1M–4M +26…+38 %, std threads @4M +15 %) while youpipe's own cells are flat — cross-library comparisons within this table are same-policy and fair, but cells are not comparable against the pre-pin session. The committed `results.json` and charts are this baseline now.

**Default-policy changes after these tables.** The 2026-11-16 tree predates the input-size-aware stage division (2026-12-09, [streaming.md](streaming.md) "Input-size-aware worker division"): the streaming scenarios with a sync stage — `mixed_cpu_io`, `real_doc`, `real_web`, every `n` ≤ 4K — granted each unpinned sync stage its equal split of the pool (31 workers), while today's default grants `ceil(n / 512)` (1–8). Those rows and the SVG charts rendered from `perf/horizontal/results.json` are therefore not today's default; the pure-async rows (`io_async`) have no stage division and the `io_blocking` rows run the fused pass-through, so both are unaffected. The numbers stay as recorded; see [README](README.md#default-policy-changes-after-these-tables).

| Scenario | n | Best | Runner-up | Rest |
| --- | --- | --- | --- | --- |
| cpu_balanced | 1K | youpipe 0.009 | rayon 0.036 | std threads 0.577 |
| cpu_balanced | 10K | youpipe 0.012 | rayon 0.064 | std threads 0.595 |
| cpu_balanced | 100K | youpipe 0.051 | rayon 0.139 | std threads 0.821 |
| cpu_balanced | 1M | youpipe 0.481 | rayon 0.618 | std threads 2.772 |
| cpu_balanced | 2M | youpipe 0.801 | rayon 1.130 | std threads 6.783 |
| cpu_balanced | 4M | youpipe 1.579 | rayon 2.152 | std threads 14.730 |
| cpu_unbalanced | 10K | youpipe (default) 0.037 | youpipe (Unbalanced) 0.046 | rayon 0.079, std threads 0.605 |
| cpu_unbalanced | 100K | youpipe (Unbalanced) 0.202 | youpipe (default) 0.239 | rayon 0.260, std threads 0.899 |
| io_async | 500 | futures 9.128 | youpipe 9.371 | tokio 9.388 |
| io_async | 2K | futures 17.609 | youpipe 18.380 | tokio 18.433 |
| io_async | 5K | futures 34.668 | tokio 35.215 | youpipe 35.440 |
| io_blocking | 500 | tokio 9.024 | youpipe (512 thr) 9.370 | std threads 20.033, youpipe (31 thr) 55.812 |
| io_blocking | 2K | tokio 12.881 | youpipe (512 thr) 14.822 | std threads 55.783, youpipe (31 thr) 226.989 |
| mixed_cpu_io | 500 | futures 9.128 | youpipe 9.386 | tokio 10.992 |
| mixed_cpu_io | 2K | futures 9.450 | youpipe 9.881 | tokio 14.292 |
| real_doc | 1K | tokio 10.792 | youpipe 10.860 | rayon 38.099 |
| real_doc | 4K | youpipe 13.533 | tokio 18.023 | rayon 137.765 |
| real_web | 500 | youpipe 13.185 | futures 14.172 | tokio 14.299 |
| real_web | 2K | youpipe 22.692 | tokio 27.692 | futures 29.303 |

### Reading the results

- Balanced CPU (`pipe_ref` vs `par_iter`, both borrowing warm data): youpipe leads at 1K–100K by −63…−75 % (0.009 vs 0.036 ms @ 1K) and, on the pinned-allocator baseline, holds 1M–4M as well (−22 % @ 1M, −29 % @ 2M, −27 % @ 4M) — part of that margin is rayon's ≤ 30 MiB buffers reading on the sbrk path under the pin (baseline note above; the pre-pin session had @1M rayon ahead by +4 % and 2M/4M within ±7 %). The NT-store history is unchanged: an 8 MiB output gate routes ≥ 2M outputs through non-temporal stores (`YOUPIPE_NT_STORE`; attribution in [attribution.md](attribution.md) "NT auto-tier boundary"); the @1M cell stays on plain RFO stores because NT@1M is machine-state gated (the fast state lost +39…+133 % when probed 2026-11-06). The ≥ 2M regime is memory-bound (≥ 32 MB of R+W buffer traffic, outside the cache-resident range). Before the `num_cpus` cache (2026-09-05), rayon won 1K and 1M; the 1K loss was ~50 µs of cgroup-reading `available_parallelism` syscalls per run, not scheduling overhead. Equal-chunk hand-threading is 6–50× behind everywhere: 31 spawns per call, no stealing.
- Skewed CPU: `Workload::Unbalanced` + work stealing beats rayon at both sizes (0.046 vs 0.079 @ 10K, 0.202 vs 0.260 @ 100K), while static chunking is ~4–15× behind, stranding the 10 % heavy items in whichever chunks they landed in. At the cheap 10K size the default `Balanced` hint now leads the `Unbalanced` hint (0.037 vs 0.046): `UNBALANCED_OVERSPLIT` 32→64 (0.8.0) buys the zstd-shape gains at one extra tree level of cheap-side dispatch cost — for ns-scale items label the batch `Balanced` (the default) or set `Workload::Custom(n)`.
- Async IO is a near-tie, the spreads overlap. youpipe multiplexes over the same tokio runtime: within ~0.2 % of tokio at 500 (9.371 vs 9.388) and level from 2K up as channel throughput stops mattering, and 2–5 % behind `futures::stream`, the lightest async combinator stack. futures' mixed_cpu_io lead has the same cause: it runs the CPU stage inline on runtime workers. That is fine at 100 ns/item CPU, and the reason youpipe exists is everything it cannot do there: fences, cancellation, ordered output, dedicated CPU-pool isolation, and backpressure across stages rather than futures.
- Blocking IO is a configuration story: correctly oversubscribed, youpipe (512 thr) tracks tokio `spawn_blocking` within 4–15 % (the same 512-thread shape); at the default pool the waits serialize (227 ms @ 2K). The default-pool row is labelled `youpipe (N thr)` with N following the process affinity mask (31 under `taskset -c 1-31`). The chart keeps that failure visible on purpose: blocking stages must size the pool, not the framework.
- Realistic pipelines are where the streaming engine pays off: 3-stage sync+async chains match hand-written tokio channel plumbing at the small batch (real_doc 1K, ±0.6 %) and pull ahead 18–25 % at the larger batches (fewer tasks, pooled scheduling, mixed-mode channels; real_doc 4K leads tokio by 25 %, real_web 2K by 18 %); rayon loses ~10× once IO blocks its workers.

## Perf-event counter measurement (`crates/youpipe-bench`)

`crates/youpipe-bench` (the opt-in lab-bench crate) runs the same bench code under Linux perf hardware counters (instructions / cycles / ref-cycles / cache-misses / …) instead of wall time, via the workspace's `youpipe-criterion-perf-counters` crate, a maintained fork of criterion-perf-events re-targeted at criterion 0.8 and extended with process-wide per-thread counters (upstream counts the main thread only, which for a pool library measures the coordinator and misses the workers). The backend is the maintained [perf-event](https://crates.io/crates/perf-event) 0.4 crate (was: `perfcnt`, unmaintained, nom-v4 future-incompat); forking perfcnt itself was rejected on usage-surface grounds — the diagnostic needs only ~7 of its API points (per-tid open, disable-at-open, enable/disable/read/reset, the six `PERF_TYPE_HARDWARE` events), all covered 1:1 by perf-event (`observe_pid`; user-space-only and disabled-at-open are the backend's defaults), while a fork would carry perfcnt's nom-v4 `/proc/cpuinfo` parsing wholesale. The builder-factory API (which existed only because perfcnt's builder cannot be cloned) became the `HardwareEvent` enum, so backend types no longer leak into the bench crates. Threads that spawn and exit inside one measurement window are invisible, so channel benches cannot use it; plain `b.iter` only, since `BatchSize::PerIteration` windows multiply the per-window `4 × n_threads` counter syscalls by the iteration count and inflate fast benches.

```sh
cargo bench -p youpipe-bench --bench perf_events
PERF_EVENT=ref-cycles cargo bench -p youpipe-bench --bench perf_events
crates/youpipe-bench/run-drift-exp.sh          # N runs per event + drift summary table
```

Drift experiment (2026-09, 3 runs × 20 samples per kind, taskset 1-31), cross-run CV of run means over criterion's within-run CV:

| kind         | sequential 100K | youpipe cpu_heavy 100K | rayon cpu_heavy 100K | youpipe light 10K | rayon light 10K |
| ------------ | --------------- | ---------------------- | -------------------- | ----------------- | --------------- |
| walltime     | 0.13 %          | 0.47 %                 | 1.20 %               | 0.96 %            | 1.39 %          |
| instructions | **0.00 %**      | 0.79 %                 | 3.32 %               | 1.02 %            | 1.46 %          |
| cycles       | 0.03 %          | 1.24 %                 | 0.78 %               | 1.72 %            | 1.32 %          |
| ref-cycles   | 0.06 %          | 0.61 %                 | 1.58 %               | 3.87 %            | 0.87 %          |
| cache-misses | 20 % (≈200)     | 0.76 %                 | 0.61 %               | 0.73 %            | 0.48 %          |

Verdict:

- Deterministic instruction streams reproduce exactly (CV 0.00 % vs walltime 0.13 %), so a counter run is the cheapest "this change should touch nothing" check.
- Pool-bench drift is scheduling, not measurement: counters do not replace the interleaved-A/B methodology for throughput verdicts (rayon cpu_heavy instructions CV 3.3 % > walltime 1.2 %).
- Their payoff is work metrics wall time cannot express: instr/elem (cpu_heavy/100K: youpipe 120.5 vs rayon 136.6) and cycles/elem (youpipe 82, IPC 1.47, vs rayon 179, IPC 0.76); cache-misses reproduces at 0.5–0.8 % CV for real-traffic benches, a stable memory-behavior signal.
- Counter traps: cycles track wall time under frequency boost (stable here only because the governor pins frequency); cache-misses is meaningless when the absolute count is tiny; no counter is uniformly most stable (ref-cycles was worst for youpipe lightweight).

## Deterministic instruction counts (`crates/youpipe-gungraun`)

`crates/youpipe-gungraun` counts executed instructions under the Valgrind simulator (gungraun, the iai-callgrind successor) instead of sampling hardware counters, one run per benchmark, no clock, no statistics. Where the perf-event counter rows above still show 0.5–3 % cross-run CV on pool benches (scheduling leaks into even instruction counters on a real machine), the valgrind simulator's serialized scheduler removes that source entirely:

| shape | worst run-to-run Ir drift |
| --- | --- |
| youpipe channel rows (MPMC / MPSC ping-pong) | **0** — exact to the instruction |
| crossbeam channel row | **0** |
| std `sync_channel` row | ±0.04 % |
| fused `pipe` rows | 0 .. 0.003 % |
| rayon rows | ±0.06 % (timer-based idle sleeps) |
| `stream` rows | ±0.02 % |

Methodology essentials (full details in the crate's Readme):

- Count-all-threads caliber. gungraun's default per-function Callgrind toggle is per-thread state, so pool workers never enter the bench function and are invisible (measured: a 100K `pipe().collect()` counted only ~26 kIr of driver dispatch). The benches therefore run `EntryPoint::None` + `--collect-atstart=yes` and report process totals; every row of a group executes identical setup (`both_pools()` spawns a 4-worker youpipe pool and a 4-worker rayon pool even where a row uses neither) so the fixed offset cancels in `compare_by_id` deltas. Read deltas, not absolutes.
- Pinned 4-worker pools on both sides: default pools size to `available_parallelism()`, which would make counts host-dependent. The pinned pools still exercise the full dispatch/steal/wake surface.
- No async stages: tokio timers make counts time-dependent.
- Regression gating: `--save-baseline=main` / `--baseline=main --callgrind-limits='ir=2%'` exits 3 on regression. With the drift above, 2 % is comfortably tight and one run suffices (vs 3–5 interleaved criterion rounds for the same confidence).

First readings (process totals, deltas are the signal): cpu_heavy 1K, youpipe +8.7 % Ir vs rayon (the known fixed dispatch cost); cpu_heavy 100K, youpipe −2.3 %; light 100K, youpipe −8 % vs rayon and +21 % vs sequential; `stream` single-stage pass-through +3 % vs sequential at 10K.

```sh
cargo bench -p youpipe-gungraun            # ~1 min, all three bench files
cargo bench -p youpipe-gungraun -- --save-baseline=main
```

### Leaf-loop canary

The fused index core's per-item loop (`par_index_leaf` / `par_index_leaf_by_ref`) was audited by hand with a temporary `#[inline(never)]` + `cargo asm`: the `LeafCleanup` guard's `written` counter stays in a register, no per-item bounds check remains, the plain RFO store loop vectorizes and the NT branch stays a separate scalar copy (readings in [sync-fused.md](sync-fused.md) "Leaf codegen is not the remaining overhead"). Nothing reproduced that, so `fused::borrowed_light_100k::yp_borrowed_light_100k` now pins it: `pipe_ref(&data).map(|&x| x + 1).collect()` at 100 K items, the only id that executes `par_index_leaf_by_ref` (`light_*` drives the owned leaf). The sequential sibling `sq_borrowed_light_100k` shares the bench id for `compare_by_id`; both rows pay the same `both_pools()` setup.

100 K, not 10 K: the leaf carries ~60 % of the row's instructions at 100 K (1 615 996 process total) while 10 K is still setup-dominated, and one row runs in ~0.2 s under valgrind. The id reproduces to ~0.05 % run-to-run (two orders of magnitude below the target deltas). Sensitivity, measured by perturbing the borrowed leaf's plain loop and re-reading the id against a saved baseline:

| perturbation | Instructions | delta |
| --- | --- | --- |
| clean | 1 615 996 | — |
| per-item store of `g.written` (`black_box(&mut g.written)`; forces the counter to memory and the loop scalar) | 1 915 286 | +18.5 % |
| opaque per-item input pointer (`ptr::read_volatile(&in_ptr.add(i))`; same work, vectorizer lost) | 1 915 174 | +18.5 % |
| bounds check per item (`for (i, slot) in output.iter_mut().enumerate()` + `&input[i]`; LLVM cannot correlate the two slice lengths) | 1 815 927 | +12.4 % |

A redundant index rewrite inside the existing `written < n` loop shape does **not** move the id — LLVM proves `i < n` and removes the check (measured: −0.05 %, i.e. noise). The canary pins the loop *shape* (counter in a register, no per-item re-entry into a length-oblivious loop, vectorized stores); a literal bounds test only survives when the loop stops being expressible over `0..n`.

Gate (the whole group ≈ 0.4 s). Requires valgrind ≥ 3.20 and a `gungraun-runner` version-matched to the `gungraun` dev-dependency (`GUNGRAUN_RUNNER=/path/to/gungraun-runner` when it is not the `PATH` one). The bench targets are `test = false`, so `cargo test` never runs them: on a host without valgrind the id stays dormant and activates on CI:

```sh
cargo bench -p youpipe-gungraun -- --save-baseline=main    # after a known-good state
cargo bench -p youpipe-gungraun --bench fused -- '*borrowed*' \
    --baseline=main --callgrind-limits='ir=2%'            # exit 3 on regression
```

Worktree pitfall: in a linked worktree the base commit cannot be checked out by branch name (`git switch main` fails, the branch is held by the main checkout). Detach instead (`git switch --detach <sha>`), save the baseline, then switch back to the branch under test for the comparison (2026-10-20).

## Lab bench crate layout (`crates/youpipe-bench`)

The four former standalone bench crates were consolidated (2026-10) into one opt-in lab crate, `crates/youpipe-bench`: `--bench perf_events` (the perf-counter criterion bench above), `--bin file-encrypt` (real-disk mixed CPU/IO, recorded results in `results-file-encrypt.txt`), and `--bin hotpath-profile --features hotpath` (the hotpath driver). The fourth (`pipeline-bench`, simulated-IO 5-strategy document pipeline) was deleted rather than merged: its scenario already lived on as the `real_doc` row of `benches/horizontal` (interleaved rounds, stricter methodology), and its "youpipe all-sync 3 stages" row is moot since pure-sync `stream` chains now fuse onto the fused core.
