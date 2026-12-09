# Benchmarks and Methodology

> All numbers are from a 32-core AMD (Zen) Linux machine. Tables recorded before the tourbillon migration were measured with criterion (`--sample-size 30 --measurement-time 5`, the historical full-treatment config); the youpipe grid itself now runs on tourbillon (see "Harness" below), and those tables are historical records, not re-derived numbers.

Caliber note: comparisons against rayon borrow the input on both sides (`pipe_ref(&data)` vs `par_iter`), the same warm slice, nothing cloned or freed inside the timed region, so no lifecycle-alignment tricks are needed. The engines that must take ownership (`pipe(v)`, `stream(v)`) register through `bench_with_setup_mut`: the setup builds the input once and the harness hands the body a clone of that held copy per execution, so the copy reads warm instead of arriving cold-from-RAM (glibc's large `memcpy` uses non-temporal stores that bypass the cache) and its share of the estimate is reported (`clone_share_pct`) instead of being absorbed silently. Criterion's `iter_batched(|| warm_clone(data), ..)` kept the same clone outside the timing loop, so a pre-tourbillon table is comparable to a tourbillon owned row only after subtracting that row's reported clone share. The `_owned_cold` variant in the lightweight group documents the one-shot cold cost.

## Default-policy changes after these tables

Every table in this directory is a snapshot of the tree it was measured on. Four defaults changed after most of them were recorded, so do not read their absolute wall clocks as today's default:

- **Input-size-aware stage division (2026-12-09).** An unpinned sync/expand stage now gets `min(equal split of the pool, ceil(n / 512))` workers, so the equal-split topology these tables measured no longer occurs for `n` below `512 × pool threads` (16K at the default 32-core pool): the 1K tier moved −65…−86 %, 10K −12…−34 %, @100K is cap-inert. The graph engine's unpinned sync/expand nodes take the same rule in `resolve_budget`, which moved every @1K sync graph row −58…−77 % and the assembly pair −62…−65 %. Tables measured earlier keep their pre-cap numbers; the mechanism and A/B are recorded in [streaming.md](streaming.md) "Input-size-aware worker division", [graph.md](graph.md) "Input-size-aware node division" and [dev/streaming.md](../streaming.md) "Default division: one worker per 512 items".
- **Graph per-run edge ring recycling (2026-12-09).** `YOUPIPE_GRAPH_RING_CACHE` is default-on (`handoff::graph_ring_recycle_enabled`), so a graph run reuses its 3 edge rings (~2 µs/run). Only the assembly-only ids and the @1K graph rows can resolve it; @100K is inert. [graph.md](graph.md) "Per-run graph ring recycling: landed default-on".
- **Process-wide async runtime recycling (2026-12-09).** An anonymous `run()` no longer builds and drops a tokio runtime; the cache removes ~810 µs from every small async row (−90 % at 1K, −10…−17 % at 100K). Moves the `sharded_term_async` rows and any async terminal row; sync streaming is untouched. [streaming.md](streaming.md) "Default async runtime recycling".
- **Graph async-fed edge rings (2026-12-09).** An edge into an async consumer carries 8 × that node's resolved in-flight bound, split across its in-edges, while sync consumers keep `buffer_size`. Moves every async graph row (−13…−19 % at 1K, −1.5…−4.8 % at 100K); the sync graph rows are inert. [graph.md](graph.md) "Async-fed edge rings: landed per node".

The same window also landed changes that no table here is affected by: the unified `YOUPIPE_*` knob grammar (empty = default, malformed = panic; [tuning](../../advanced/tuning.md#knob-grammar)), empty-batch terminals skipping pool resolution ([core-types.md](../core-types.md) "Empty batches — the terminal prologue"), the `perrun_setup` caliber that re-reads the streaming setup table ([streaming.md](streaming.md) "Committed caliber"), and `s.pipe_range` ([sync-fused.md](sync-fused.md) "Scoped twin").

Today's defaults are re-recorded at the quick tier in each topic page's "Current posture (2026-12-09 defaults)" table: [streaming.md](streaming.md) and [sync-fused.md](sync-fused.md) on tree `f57afe5`, [graph.md](graph.md) re-read on `0af05b2` after the input-size-aware node division landed. Those tables are smoke-grade and not comparable to the historical ones, here or in the topic pages, nor to each other across sessions.

## Harness

The youpipe bench targets use [tourbillon](https://github.com/lxl66566/tourbillon) 0.4 (`crates/youpipe/benches/common/mod.rs`); the vendored fork crates keep criterion and must stay diffable against their upstreams, and `horizontal` keeps its own rounds/JSON harness for the plot pipeline. `youpipe-bench`'s perf-counter bench keeps criterion because its measurement layer is criterion-specific.

What the migration changes for a daily run:

- `cargo bench -p youpipe` measures the selection and caches results under a fingerprint of the compiled bench binary. An unchanged tree re-renders the stored numbers (`cached`) instead of re-measuring; `--no-resume` forces a fresh draw and `--rerun <substr>` re-measures a subset.
- Results are keyed by workspace path and machine identity (user cache directory), so the history follows the checkout and refuses cross-machine reuse.
- The measurement budget is CLI-only: `--precision` (default ±2 %) is the CI target, `--max-time` (default 10 s) the per-bench cap, `--slice` (default 5 ms) the probe batch target, `--min-samples` (default 16) the solo/pair sample floor. There are no `BENCH_*` env knobs any more.
- The sample floor stops a bimodal body from settling on one mode with four lucky samples. It cannot rescue a mode that persists for a whole run; the channel-throughput family is that case (see "Measurement hygiene"). A bench needing a different floor sets `.min_samples(n)` / `.min_pairs(n)` in its registration.
- Same-workload variant A/Bs (`sync_fuse` `split` vs `merged`, `graph_shapes` `graph` vs `stream`, `sharded_term` `sharded` vs `shared`) are registered as in-process interleaved `ab_pair`s: both arms run in one process on shared input, alternating order, with layout copies and fresh-process confirmation draws. `.with_arm_names` makes the report name the implementations instead of `candidate`/`baseline`, and each arm also reports as a solo row. This replaces the old `bench_ab.sh -E` same-binary env A/B for those families.
- Cross-build A/B uses the built-in replay interleave: `cargo bench -p youpipe --bench <target> -- --compare latest`. The baseline executable is re-spawned from the history cache, so no worktree and no `CRITERION_HOME` bookkeeping is needed. A runtime-knob A/B against a stored run uses `--worker-env` and folds the knob into the resume identity with `--track-env`:
  `YOUPIPE_SHARDED_TERM_ASYNC=0 cargo bench ... ` then `cargo bench ... -- --track-env YOUPIPE_SHARDED_TERM_ASYNC --compare latest --worker-env YOUPIPE_SHARDED_TERM_ASYNC=1`. Without `--track-env` a result measured under one value resumes silently under the other.
- `latest` resolves per workspace, not per bench target: it is the newest completed run of any target, so a filtered run followed by `--compare latest` pairs against whatever target ran last (and renders as all-`added`/all-`removed` rows). `--log` lists the recorded runs with their fingerprints — pass the target's own prefix (`--compare <fp-prefix>`) for a per-target A/B.
- A `regressed` verdict exits 1, so `--compare latest --json report.json --quiet` is a CI gate; `--no-fail-on-regressed` keeps the verdicts but exits 0 (the quick tier uses it: smoke-grade pair verdicts must not gate a release).

## Suite budget

- **verdict** — `--precision 1` (tighter CI when the comparison needs it) or the default ±2 % for daily runs; the sample count is adaptive (a probe picks the batch size, sampling stops when the CI is tight). Campaigns recorded before the migration used 20 samples / 1 s warm-up / 2 s measurement per id through `bench_ab.sh`; those numbers are not comparable to tourbillon readings.
- **quick** — `perf/bench-suite/bench-full.sh` applies `--precision 5 --min-samples 8 --max-time 2s` to the youpipe tourbillon binaries, the fork crates' criterion flags (`--sample-size 10 --warm-up-time 0.5 --measurement-time 1`), `horizontal` at `--rounds 3`, and gungraun's default config when valgrind plus a version-matched `gungraun-runner` are on PATH (skipped with the reason printed otherwise). The floor is halved because quick-tier reads are smoke-grade; never compare them across times or against verdict-tier numbers. `BENCH_PRECISION` / `BENCH_MIN_SAMPLES` / `BENCH_MAX_TIME` override the three quick knobs.

```sh
# quick tier, whole timed suite (--stage / --bench subset it)
perf/bench-suite/bench-full.sh

# publish-grade read of one bench (tighter CI target)
cargo bench -p youpipe --bench sync_vs_rayon -- --precision 1
```

The size axes live in the bench sources themselves: every group's hardcoded size list is its anchors (regime endpoints; dropped midpoints interpolate monotonously — each group's comment records which points were dropped and why, e.g. `sync_filter`'s 10K or `io_async`'s 500). The streaming-topology targets (`sharded_term`, `async_vs_tokio`, `sync_fuse`) keep a 10K midpoint because the default stage division is input-size aware (`ceil(n / 512)` workers per unpinned stage) and 10K is the only tier where the cap binds partially — 1K binds it fully, 100K not at all.

For A/B verdicts prefer the built-in `--compare` / `ab_pair` interleave over back-to-back full-group passes: the stream family has ±10 % inter-run drift, the 100 K fused family is subject to the whole-group measurement trap documented in [attribution.md](attribution.md), and adaptive solo sampling is vulnerable to the bistable modes below.

### Exploratory sweeps (`--sweep`)

When the goal is scanning one revision for hot ids rather than a verdict, part of the full 246-id grid is ballast: the rayon/tokio/sequential drift-control ids (30 bench call sites across the grid; `sync_vs_rayon` + `unbalanced` hold 48 % of all ids and about 42 % of those two are drift anchors) exist to catch cross-library drift *between the two sides of an A/B* — a single-sided sweep cannot read that signal — and >2-size families (only env-expanded grids such as `ZSTD_SHAPE_NS` now; the default grid is all two-anchor) interpolate monotonously between their anchors. `bench_ab.sh --sweep -a wt` (criterion; fork crates and historical revisions) runs one side over the trimmed core (criterion `--list` + a python filter; ~187 of 246 ids, minutes off the criterion pass) and prints a per-id median-of-rounds table at the end:

```sh
perf/bench-suite/bench_ab.sh --sweep -a wt              # whole trimmed grid
perf/bench-suite/bench_ab.sh --sweep -a wt -r 1 -B sync_vs_rayon   # one binary, one round
```

What a sweep loses by design: cross-library drift visibility (no rayon/tokio anchors on any side) and the dropped midpoints of any env-expanded >2-size families. Never use `--sweep` for verdicts — `compare.py` needs both sides and the drift-control ids on them; the flag refuses explicit filters to keep the two modes from being mixed.

## Interleaved A/B tooling (`perf/bench-suite`)

For the youpipe grid, `--compare` and `ab_pair` above own this job. `bench_ab.sh` remains for the criterion-based fork crates and for reproducing historical verdicts: it materializes each side (git worktree, or `wt` for a snapshot of the working tree), then runs interleaved rounds under `/tmp/youpipe-locks/bench.lock` (exclusive CPU for the timed phase; concurrent bench processes poison every number): every round runs every side, and odd rounds reverse the side order to cancel position bias. Every bench process is pinned via `taskset` (default cores `1..N-1`, keeping core 0 for OS and IRQ housekeeping), the criterion sampling budget is forced through CLI flags so both sides measure identically even across historical revisions with different in-file defaults, and each (round, side) pair gets its own `CRITERION_HOME` so aggregation only ever reads fresh `new/estimates.json` files. `compare.py` reduces each id to the median of its per-round medians and grades every delta with two signals. *Stable*: the delta clearly exceeds the observed round-to-round spread with every round leaning the same way. *Dominant* (the `dom b` column): how many of the na×nb cross-side round pairs side b won; full separation survives a single outlier round, which the spread scale cannot, since one slow round inflates a side's spread to ~30 % and once buried a real −19.9 % improvement as `noise` while the improved side won all 25/25 pairwise rounds. `--fail-on-regression` trips on stable-or-dominant regressions.

```sh
# full two-sided A/B, 3 interleaved rounds (both sides build once)
perf/bench-suite/bench_ab.sh -a base=9b31fb0 -b new=HEAD

# drift-sensitive families: isolated per-id interleaving, extra rounds
perf/bench-suite/bench_ab.sh -a base -b wt -r 5 --per-id \
    'stream_pipeline/single_stage_ordered' 'with_fence'

# same-binary runtime-knob A/B (scheduler-class changes: recompiles swing
# tight benchmarks ±30 % through pure code layout)
perf/bench-suite/bench_ab.sh -a off=wt -b on=wt \
    -E off=YOUPIPE_ONPOOL_HYBRID=0 -E on=YOUPIPE_ONPOOL_HYBRID=1 \
# three-way: rounds interleave A,B,C (label=rev syntax)
perf/bench-suite/bench_ab.sh -a old=HEAD~2 -b mid=HEAD~1 -c wt

python3 perf/bench-suite/compare.py target/bench-ab/run-<ts>   # verdict
```

Appending `-r N` to the same outdir later adds rounds, and the worktrees and their builds are reused. Cleanup is `rm -rf <outdir> && git worktree prune`.

## Measurement hygiene

This machine is bistable on some benches: the ordered drain bench produces ~29 ms rounds in one mode and ~80–150 ms rounds in the other, same binary, minutes apart. A conventional solo benchmark therefore measures which mode the draw happened to land in. Tourbillon's protection is structural: the in-process `ab_pair` interleave and the fresh-process confirmation draw, plus the 16-sample solo floor that keeps a four-sample draw from reporting the slow mode as a precise number.

The `channel_bench` family's mode is **thread placement**: on a 31-CPU set its two threads share/migrate across cores and a whole run can pin the slow mode (three `--no-resume` draws of `youpipe_mpsc/100000`: 1.61/10.45/2.15 ms), while `taskset -c 1,2` makes consecutive draws agree (1.21/1.20/1.21 ms; `std_mpsc_bounded` 1.09/1.07/1.04, `youpipe_mpmc` 1.02/0.92/1.04). The `powersave` → `performance` governor flip changed nothing, so frequency scaling is not the driver. `bench-full.sh` pins that target's process to `CHANNEL_CPUS` (default `1,2`); a direct `cargo bench --bench channel_bench` must pin too. The sample floor cannot rescue an unpinned slow-mode run, and the `ab_pair` attempt recorded in `channel_bench.rs` was measured before the pinning fix. Use `--no-resume` draws and the pair workflows for verdicts on the variant families, and treat solo absolute readings as smoke-grade.

The same class, one level up: `sharded_term_async/async0_cheap`'s 1K cell reads 55–64 µs or 151–177 µs depending on how the default 32-worker async runtime's threads land on this box's 16 physical cores. The mode is per process and reproduces at 5× in a per-run probe, so a three-draw median mixes the two. Read that row from fresh-process draws and keep the fast-mode band; mechanism, geometry A/B and protocol in [streaming-forensics.md](../streaming-forensics.md#async0_cheap-per-process-cpu-geometry-mode-2026-12-09).

Tourbillon filters are plain substring matches on the canonical id (`channel_throughput/youpipe_mpsc/10000` also matches `100000`; the longer id contains the shorter one), so terminate a filter with `$` and enough of the size to select exactly one row (`channel_throughput/youpipe_mpsc/10000$`).

Allocator policy is pinned by every harness at process entry (`benches/common/alloc.rs`: `M_TRIM_THRESHOLD = -1`, `M_MMAP_THRESHOLD = 32 MiB`, glibc; tourbillon targets call `common::init()` from `main`). Without it, an id that frees a threshold-class buffer inside its timed loop flips glibc's dynamic mmap threshold, and whether the process then rests in a stable heap or churns brk-shrink/regrow plus first-touch faults depends on which ids ran earlier in the same process — ids become order-dependent and group-pass medians inflate (measured: `single_stage_unordered/100000` solo 62 µs vs group pass 105–617 µs per-sample, strace 9 vs 7499 brk calls; the channel-throughput group-pass inflation is the same class). Keep the pin call first in any new harness main.

Further traps are documented with the campaigns that exposed them: cross-commit codegen layout drift and the whole-group 100 K fused collapse in [attribution.md](attribution.md), and the placement sensitivity of the 1P1C channel-throughput group in [streaming.md](streaming.md).

A falsified knob's verdict is only as durable as its engagement preconditions: `YOUPIPE_FWD_BATCH` read "no independent rescue" at the 256-slot default ring (full ring ⇒ zero-length free prefix ⇒ the batch arm never ran) and flipped to the convoy's biggest default win the day the chain floor gave it slack ([streaming.md](streaming.md) "Forwarder batch send promoted to default"). When a new default changes a mechanism's precondition (ring depth, worker counts, admission mode), re-open the delivery-side knobs that were falsified under the old one before inventing new mechanisms.

### Per-run setup in the timed region (audit, 2026-12-09)

A registration audit of all 12 tourbillon targets (435 rows at `--list`) classified every row by which side of the timing loop its setup lands on. The rule the grid follows: a read-only body borrows the built input (`bench_with_setup`, nothing cloned, allocated or freed inside the loop), and every engine that takes ownership receives the harness's per-execution clone (`bench_with_setup_mut` / `ab_pair_mut`), which reports the clone's share of the estimate. Per-run construction that *is* the caliber stays in the body: `pool_reuse`'s transient worker pools, `channel_bench`'s channel plus its two thread spawns, `sync_vs_rayon`'s input-materialization rows (`range_input`, `range_gen`, the filter twins) and `fused_oversubscribe`'s per-run accumulator.

Three rows were outside that rule: `mixed_load/youpipe_stream_cpu`, `io_async_pure/youpipe_blocking` and `io_async_mixed/youpipe_mixed_blocking` registered a by-ref setup and then called `.clone()` on the input inside the body, so a per-execution `memcpy` sat in the timed region with no reported share. They now use `bench_with_setup_mut`; `mixed_load`'s keep-warm declaration (todo #40, `common::keep_warm_hint`) moved into a `WarmInput` field whose clone carries the payload only, since the guard belongs to the entry setup and re-arming it per iteration would time a declaration no run performs.

The fix moves no estimate, by construction: both forms perform exactly one warm clone plus the same chain. Same binary, four fresh processes (`--no-resume`, quick tier), the pre-fix and fixed form of each row measured in the same run, the registration order swapped between the two draw pairs:

| row | pre-fix form | fixed form | reported clone share |
| --- | --- | --- | --- |
| `mixed_load/youpipe_stream_cpu/1000` | 11.37–11.70 µs | 11.01–11.70 µs | 0.58–0.63 % |
| `mixed_load/youpipe_stream_cpu/100000` | 79.78–85.52 µs | 81.04–86.20 µs | 14.22–15.00 % |
| `io_async_pure/youpipe_blocking` (@200/@2000) | 20.703/222.571 ms | 20.706/222.567 ms | < 0.001 % |
| `io_async_mixed/youpipe_mixed_blocking` (@200/@2000) | 20.708/222.606 ms | 20.703/222.614 ms | < 0.001 % |

The two forms agree to the id's own draw spread in every cell: across the four draws the fixed form averages 11.37 µs @1K and 82.86 µs @100K against the pre-fix form's 11.50 and 82.19 µs, and the sign follows registration order, not the registration (−4.4…+6.2 % depending on whether a row ran first or second, the documented fused-row wobble). What the fix delivers is the accounting: 14.6 % of the @100K cell was an unaccounted input clone, so `estimate × (1 − share)` — the engine-only caliber the criterion-era table measured — is 11.30 µs @1K and 70.7 µs @100K. The two `io_async` rows are sleep-bound (20.7/222 ms of `thread::sleep` behind a 3.2/32 KB clone), so their share is invisible in the reading; they are fixed for registration consistency, not for a number. A confirm draw on the committed binary repeats the share (11.40/88.95 µs with 0.63/13.84 %).

Reading consequence for the mixed-load tables: a tourbillon `youpipe_stream_cpu` cell carries the owning API's input copy and a criterion cell of the same id does not, so subtract the reported share before calling the two eras comparable. [streaming.md](streaming.md) "Mixed load" keeps its recorded cells and states which form they were measured under.

The rule is gated instead of hand-audited: `perf/verify/bench-setup.sh` parses every registration body under `crates/youpipe/benches/*.rs` and fails when a `bench_with_setup` / `ab_pair` body (or their `_mut` forms) calls `.clone()`, `.to_vec()` or `.to_owned()` on a name bound by its own parameter pattern — a per-run input copy inside the timed region that no row reports. The signal is deliberately narrow so it cannot flag clean code: helper-function copies and clones of cheap handles stay out of reach, and rows whose caliber is per-run construction bind no input at all (a `bench_fn` body, a unit-input body). The only allowlist entries are the pool-handle clones a terminal takes by ownership (`pool_reuse/prebuilt_pool8`, `fused_oversubscribe/fused_oversub_{2x,4x}`, `sync_nested_on_pool/*`), each with its reason in the script; a registration whose body is not a closure literal fails the scan (exit 2) because its input binding cannot be read. The gate runs as the first step of `perf/verify/full.sh`'s native stage and as the second step of the Test workflow, and costs ~40 ms (source scan, no toolchain).

## Topic index

- [sync-fused.md](sync-fused.md): fused and sync-engine benches against rayon, from `sync_cpu_heavy` and pipeline fusion through input materialization, `try_collect`, the filter-chain collect variants, reduce terminals, on-pool nesting, expand-heavy, and adjacent-sync fusion.
- [streaming.md](streaming.md): streaming benches, mixed load, async IO, sharded-terminal and batched-ring knob A/Bs with the default-policy soaks, the convoy fix, channel throughput, and stream worker tx batching.
- [attribution.md](attribution.md): attribution and forensics, hotpath and data-plane probes, measurement traps (layout lottery, LLVM folding), NT-store and 2M/4M gap attribution, wake accounting, and the chain capacity floors.
- [counters.md](counters.md): the horizontal cross-library comparison (charts, methodology, results) plus perf-event counters, deterministic instruction counts, and the lab bench crate layout.
- [graph.md](graph.md): graph engine benches, the `graph_shapes` A/B and data-plane batching.
