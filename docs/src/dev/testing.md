# Miri & Loom Compatibility


Canonical runners (they reap stale miri processes, apply per-group
timeouts and the required flag combinations):

```sh
perf/verify/miri.sh            # lib + integration binaries + vendored crossfire lib
                              # (default path: `cargo miri nextest run`, -j 8;
                              #  MIRI_SERIAL=1 restores the one-binary-at-a-time loop)
perf/verify/loom.sh            # youpipe (two builds) + vendored queue + crossfire + st3 models
                              # (five independent blocks run concurrently; LOOM_BLOCKS
                              #  selects a subset, LOOM_SERIAL=1 sequential execution)
perf/verify/linkcheck.sh       # mdbook intra-book link targets (docs/src)
perf/verify/bench-setup.sh     # bench registration scan: no input clone in the timed body
perf/verify/full.sh            # one-shot release gate: native + miri + loom + bench
                              # (--stage native,miri,... runs/ resumes a subset)
```

Of these, `linkcheck.sh` and `bench-setup.sh` run in CI verbatim (first steps of the Test workflow's PR gate, and `linkcheck.sh` before the Docs workflow's `mdbook build`), and the CI miri/loom jobs invoke `miri.sh`/`loom.sh` with their full default target lists (see `.github/workflows/test.yml`), so target-list changes land in the scripts and both environments pick them up together.

## Doc snippet compilation

The user guide's Rust fences (`docs/src/guide/*.md`, `README.md`) are hand-written but not hand-verified: `crates/youpipe/build.rs` extracts every ```` ```rust ```` fence (mdbook's hidden `# ` lines unwrapped, the rustdoc convention) into `$OUT_DIR/guide_snippets.rs`, and `tests/guide_snippets.rs` includes it — one function per fence plus the helpers the snippets call without defining (`expensive`, `io`, `fetch`, `data`). Compile-only, nothing runs a pipeline; any `cargo nextest run` builds the target, so CI's `--all-features --all-targets` gate covers it. The fences document the default tokio configuration, hence the target's `tokio-runtime` gate. A fence that is illustrative pseudo-code opts out by carrying any info string other than plain `rust` (```` ```rust,ignore ````, ```` ```text ````) and is skipped.

The `youpipe-sys` crate (workspace member `crates/youpipe-sys`) provides a
unified `Mutex`/`Condvar`/atomics API via
`cfg`:

| Environment | Mutex/Condvar | Atomics |
| ----------- | ------------- | ------- |
| Production  | `parking_lot` (fairer, no poisoning) | `std::sync::atomic` |
| Miri        | `std::sync` (newtype shim, infallible `lock()`) | `std::sync::atomic` |
| `--cfg loom` | `loom::sync` (newtype shim, infallible `lock()`) | `loom::sync::atomic` |

`parking_lot_core` resolves `WaitOnAddress` through `GetModuleHandleA`, a
Windows foreign function Miri cannot emulate, whereas the std primitives are
natively supported by the interpreter. The unified API lets callers write
`mutex.lock()` once and stay transparent to which backend is active.

The vendored `youpipe-crossfire` crate solves the same miri portability
problem with a lighter seam: its sources must stay byte-identical to the
fork repo, so instead of a newtype shim its `waker_registry.rs` picks the
mutex type by `cfg` (`parking_lot` normally, `std::sync` under `cfg(miri)`,
`loom::sync` under the `loom` feature) and a `reg_lock` helper absorbs the
`LockResult` shape difference. That crate's dev-dependency `captains-log`
was also dropped (both sides) — its unix libc assumptions failed the
Windows build of the test profile — so `perf/verify/miri.sh` runs the
vendored lib tests (`-p youpipe-crossfire --lib`) on every platform. The
handoff layer's blocking send/recv paths over that waker are exercised
end-to-end by `tests/handoff_channel.rs` (park/wake both directions,
disconnect-while-parked, the close-vs-rearm stale-entry interleaving,
`park_timeout`, multi-threaded contention), also part of `miri.sh`.

The pool's synchronization cores (`pool/sleep.rs`, `pool/latch.rs`,
`pool/sleep_mask.rs`, `handoff/notify.rs`) source their atomics, locks, and
`thread_yield` from `youpipe-sys`, and so do the lock users the models
drive (`handoff/ring_cache.rs`, `executor/compute/pool_cache.rs`,
`graph/exec.rs`'s `DoneCounter`) plus the two registry counters that
switch atomic backend (`keep_warm`, `parking_slots`) — every other
registry atomic stays `std`, so the real-thread tests keep running on
real primitives. Under `--cfg loom` exactly those sources become
model-checked simulations. `Registry` spawns real OS threads (which loom
cannot simulate), so the model tests drive the primitives directly with
`loom::thread`:

```sh
# Model tests live in #[cfg(all(test, loom))] mod loom_tests
# inside each primitive's file. Filter to them — the regular (real-thread)
# tests cannot run on simulated primitives.
#
# The `--cfg loom` rustflag (NOT a cargo feature — see Cargo.toml for the
# rationale) is the ecosystem-standard loom switch, matching crossbeam and
# the vendored youpipe-concurrent-queue.
RUSTFLAGS="--cfg loom" cargo test -p youpipe --lib -- loom_tests
# The st3-deque models (#[cfg(all(test, loom, st3_loom))] mod st3_loom_tests)
# need the vendored st3 simulated as well, so they run in a second build:
RUSTFLAGS="--cfg loom --cfg st3_loom" cargo test -p youpipe --lib -- loom_tests
```

The vendored `youpipe-crossfire` is the one deliberate exception to the
rustflag convention: its waker-registry models (`mod loom_tests` in
`waker_registry.rs`) are gated on the `loom` **cargo feature** instead.
`--cfg loom` would leak into dependencies that carry their own `cfg(loom)`
test shims without the loom crate linked (e.g. event-listener), so that
crate gates explicitly and `loom.sh` runs it without RUSTFLAGS:

```sh
LOOM_MAX_PREEMPTIONS=2 cargo test -p youpipe-crossfire --features loom --lib -- loom_
```

The `-- loom_` filter in that command is mandatory, not cosmetic: running
the whole lib under `--features loom` false-fails the non-loom tests that
use std concurrency.

The vendored `youpipe-st3` is a second deliberate exception, in two ways:
it keeps upstream's own `st3_loom` cfg name (so its rustflag cannot leak
into dependencies carrying `cfg(loom)` shims), and loom is a **regular
target-gated dependency of the lib** (`[target."cfg(st3_loom)".dependencies]`),
not a dev-dependency. The lib itself swaps its atomics and buffer cells for
loom simulations under that cfg, so the integration models (`tests/loom.rs`)
link a genuinely loom-backed rlib. Upstream PR #10 demoted loom to a
dev-dep and gated the shims on `all(test, st3_loom)` — but integration
tests link the lib *without* `cfg(test)`, so under that form every model
degenerates to one real-atomic schedule and passes vacuously in ~0.00s
(caught by the 2026-10 review; the fork's 12 models had never actually
explored). Re-enabling them also required constructing buffer slots via
`UnsafeCell::new` under loom: loom's `UnsafeCell` is not plain data —
model locations must be registered — so exposing uninitialized slots via
`set_len` explodes loom on the first write (symptom: index-out-of-bounds
in `loom::rt::cell::Cell::start_write`); build the buffers per-slot under
`cfg(st3_loom)`.

```sh
# Upstream CI's preemption budget; models take 0.3s-2min each under real
# exploration (before the fix: 0.00s each).
LOOM_MAX_PREEMPTIONS=3 RUSTFLAGS="--cfg st3_loom" \
    cargo test -p youpipe-st3 --release --test integration
```

Toolchain-upgrade precondition for st3: the fork's `arc_new_in_place`
(`youpipe-st3/src/lib.rs`) hand-writes std's private `ArcInner` layout
(`{strong, weak, data}`, effectively repr(C)). It is backed by the
`debug_or_loom_assert!` ref-count checks at the end of that function, but
std does not contract that layout — after a toolchain upgrade, run the
crate's debug tests first (`cargo test -p youpipe-st3`) and only then trust
release results: a layout change trips the assertions loudly instead of
corrupting memory silently (2026-10 review R-10).

What the models cover:

- **SleepMask** — set/clear vs `wake_scan` interleavings, including the
  stale-bit rescan loop whose termination is the fix for the >64-thread
  deadlock (see the `sleep_mask.rs` module docs).
- **CoreLatch** — the UNSET→SLEEPY→SLEEPING→SET state machine raced against
  `set()`.
- **CountLatch (Blocking)** — two setters + `wait_spin` waiter; relaxed flag
  reads after the wait must observe the setters' writes (happens-before via
  the SeqCst counter + LockLatch mutex).
- **Sleep** — the full park/wake protocol: `announce_sleepy` → `sleep()`
  (mask pre-publish under the `is_blocked` mutex, counters CAS, final
  queue check, condvar park) vs `new_injected_jobs` (fence, JEC increment,
  wake scan). The models verify exhaustively that no interleaving loses a
  wake, and that `sleeping_threads` returns to 0 on every path. A fourth
  model races the same park against the `Stealing` `CountLatch`'s set arm
  (`CoreLatch::set` → conditional `notify_worker_latch_is_set`) — the wake
  path the on-pool hybrid dispatcher depends on.

Developing these tests surfaced one latent landmine, now guarded: the
wake heuristic's `awake_but_idle_threads()` computes
`inactive − sleeping`, which relies on the caller protocol invariant
(`start_looking` precedes any sleep attempt) — a violation wraps in
release and silently skips wakes. A `debug_assert` now catches it.

The one work-scan face outside the loom cores is pinned deterministically:
`WorkerThread::steal`'s `Busy`-retry contract — an open `Worker::drain`
booking on the victim makes every `steal_and_pop` return `Busy`, dropping
the drain mid-booking releases it for the retry — is a unit test in
`pool/registry.rs` driving the st3 API directly; booking contention stays
with the fork's `multi_stealer`/`drain_overflow` models in the st3 block.
The youpipe-side models that do race the deque (`st3_loom_tests`: the
`push_batch` overflow split and its steal race) run in the second youpipe
block, which carries `--cfg st3_loom` so the deque's atomics and buffer
cells are simulated too.

`CountLatch::wait_spin`'s spin budget (`OFF_POOL_SPIN_ITERS`) shrinks to 2
under loom to keep the model's state space small; the budget's only
synchronization role (the final mutex acquire) is exercised either way.
`CachePadded` drops its alignment under loom (no cache lines in the model).

### Miri runner: nextest parallelism (2026-11-04)

`miri.sh`'s default path is `cargo +nightly miri nextest run`
(cargo-miri forwards nextest's flags verbatim): the default target list
runs as six groups — light (9 binaries) / medium (5) / heavy
(async_waker_alloc + compute_pool) / async (sharded_terminal_async +
sharded_terminal_async_one_worker) / lib / pipeline_integration — each
group one nextest invocation at
`-j ${MIRI_JOBS:-8}` (`--no-fail-fast`, `--no-tests warn`), the doctests
stay on `cargo miri test --doc` (nextest does not run doctests), and the
vendored crossfire lib stays its own `-p youpipe-crossfire --lib` block.
A caller-supplied `MIRI_TARGETS` list runs as a single nextest
invocation. Timeout semantics mapping: the serial loop gave every
*binary* its own `timeout $MIRI_TIMEOUT_SECS`; nextest 0.9.92 has no
per-test hard timeout (profile `timeout`/`timeouts.*` keys are silently
ignored — verified empirically), so each *group* carries the deadline
instead. Single-binary groups (lib, pipeline_integration) are exactly
serial-equivalent; bundled groups' full serial sum sits far below one
budget (census below), so no legitimate run truncates. CI doubles the
group deadline to 3600s (test.yml's `MIRI_TIMEOUT_SECS`): on the 4-core hosted runner the lib group alone measured 1520s worst-case — 84% of the 1800s default. In exchange every
test is its own process: a wedged or aborting test no longer takes its
binary down — on Windows this turned two instant whole-binary aborts
(stream_reduce, pipeline_integration) into single-test failures with
87/100 resp. 3/4 sibling tests still executing. The price is ~1 s
interpreter startup per test, amortized by the parallelism. `MIRI_SERIAL=1`
restores the pre-nextest loop (for toolchains without `cargo miri
nextest` or bisecting a reporting difference).

Windows-host census (2026-11-04, 32-core, nightly miri 0.1.0, warm
builds, flag combo unchanged; serial numbers measured with the
MIRI_SERIAL path immediately before the switch):

| group (serial Σ of its binaries) | serial | nextest -j8 |
| -------------------------------- | ------ | ----------- |
| light (9 binaries, 195 s Σ)      | 195 s  | 31 s        |
| medium (5 binaries, 343 s Σ)     | 343 s  | 78 s        |
| heavy + async (67 s Σ)           | 67 s   | 58 s        |
| lib (aborted mid-run at 414 s)   | ≥414 s | 212 s       |
| pipeline_integration (aborted at 2 s) | ~0 s coverage | 49 s |
| doc + crossfire lib              | 26+35 s| 25+14 s     |

Full default pass ≈ 470 s wall vs ≈ 1080 s serial — and the serial pass
aborted two binaries early (coverage below the parallel pass, see the
host quirks paragraph). On the Linux census host (Σ ≈ 32 min serial) the
same -j8 grouping projects to ~5–8 min (not re-measured there yet).

Host-specific miri findings on this Windows machine (2026-11-04,
pre-existing — identical failures with the old serial script; all pass
on Linux):

- Every tokio-runtime test dies with `unsupported operation: can't call
  foreign function CreateIoCompletionPort` — mio's Windows backend has
  no miri shim (Linux's epoll does). Affected: pipeline_integration's 13
  async-shaped tests, 5 lib tests, 1 each in stream_reduce /
  async_waker_alloc / sharded_terminal_async, 2 doctests. Not a youpipe
  bug; the async paths stay covered on Linux and by loom.
- The GlobalAlloc-shim binaries (submit_batch_alloc, pipe_range_alloc,
  expand_alloc) hit `Undefined Behavior: deallocation through (root of
  the allocation) is forbidden` in **libtest's own** mpmc completion
  channel teardown (std::sys::alloc::windows HeapFree through the test's
  counting allocator), after the test body itself passed — both borrow
  models flag it. std/Windows-path issue, tracked informally; the tests
  print `ok` before the harness abort.

### Miri workload scaling (`cfg!(miri)`)

Miri interprets ~1000× slower than native, so the integration tests scale
their heavy workloads down under `cfg!(miri)` instead of being skipped:
the same dispatch/queue/latch code paths run with fewer repetitions (e.g.
`cpu_heavy` 200 → 4 iterations, 50K-item batches → 2K — still far above
miri's 1-worker serial threshold of 64 items). Only tests whose
*assertions* are wall-clock based (`Instant`/heartbeat-gap) or that require
real multi-worker concurrency (fence-over-large-input, which deadlocks on
miri's single emulated worker) remain `#[cfg_attr(miri, ignore)]`d, with
the reason documented at each site.

Miri budget: tests that grind on real-channel feeder ping-pong must also
be scaled down under miri (e.g. 1280 items / 2x200 / 300), and the scaling
must cover the whole family, not only the obviously heavy tests — a
filter-ctp by-ref test kept n=10_007 where its wtc sibling had scaled to
503 and blew the 1800 s budget once debug assertions were re-enabled.

### Build-profile guard (`lib.rs`)

youpipe ships a `.cargo/config.toml` override (`opt-level=3`, `panic=unwind`) that applies inside its workspace but is **not** inherited by downstream crates. Two downstream profile settings are known to be harmful; one is detected at compile time, the other is documented only:

- `panic = "abort"` — disables `catch_unwind`, so the `LeafGuard` / `ForEachGuard` panic-safety paths never run; any panic inside a pool worker aborts the process instead of propagating. Detected in `lib.rs` via `#[cfg(panic = "abort")]` (the deprecated-const warning trick) — this is accurate inside the library compilation, unlike cargo's build-script `CARGO_CFG_PANIC` env var which mirrors the build-script's own panic strategy (always `unwind`), not the target crate's.
- `opt-level = "s"` / `"z"` — disables the leaf-loop auto-vectorizer (~2× regression on the lightweight warm path). No longer detected at compile time: the rationale and the `[target.'cfg(all())'] rustflags = ["-C", "opt-level=3"]` override recipe live in youpipe's own `.cargo/config.toml` comment for downstream users to copy.

Separately, the workspace's own profile wiring has a cargo pitfall: cargo emits `-C debug-assertions` only when it differs from the default implied by the profile's opt-level, and it is blind to `[build]` rustflags, so opt-level overrides must live in profile tables, never in profile-blind rustflags (an opt-level override sitting in `[build]` rustflags silently left dev/test without debug assertions until it moved into `[profile.dev]`). Enabling the assertion layer immediately exposed two latent test bugs: a reorder alias assert that contradicted the deliberate-overflow unit tests (the invariant is the caller's, so the assert was removed), and an integration test doing u64 arithmetic that overflow checks reject.

# Fuzzing (cargo-fuzz)

Coverage-guided fuzzing lives in `crates/youpipe-fuzz` — a cargo-fuzz crate
excluded from the workspace (its nightly sanitizer flags would break plain
`cargo build --workspace`). Four targets, all structured-input harnesses:
each decodes a random program (item values, stage chain, knobs) from the
fuzzer byte stream and asserts the concurrent result against a serial
reference model.

| Target   | Covers |
| -------- | ------ |
| `pipeline` | fused `pipe`/`pipe_ref` chains (`map`/`filter`/`try_map`/`map_err`), knob combinations (`with_compute_workers`, `with_oversubscribe`, `with_workload`), `collect`/`for_each`/`try_collect` terminals |
| `stream`  | streaming topology and the fused pass-through (via the worker-pin flag), `expand_emit`, `fence`, ordered/unordered collection, tiny buffers for backpressure |
| `channel` | handoff channel: strict FIFO and exact capacity accounting in a single-threaded interleave, close propagation across sender/receiver clones, batch send/claim exact-count + EOF-transition semantics, MPMC and MPSC count/multiset/per-producer-FIFO conservation under real threads |
| `reorder` | `ReorderBuffer` re-sequencing against a `BTreeMap` model, interleaved with `flush_remaining`/`reset` |

Worktree pitfall: a checkout nested inside the main repository (the shared-cache
convention puts worktrees under `target/wt/`) cannot run the excluded crate —
cargo's upward workspace search accepts the worktree root's `exclude` entry and
then attaches to the outer main-repo manifest, whose exclude list does not cover
the worktree path, so every cargo invocation from inside `crates/youpipe-fuzz`
(`cargo fuzz`, `cargo fmt`) fails with `current package believes it's in a
workspace when it's not`. Fuzz from the main checkout or a worktree outside the
repository tree (keep shared builds via `CARGO_TARGET_DIR`).

Run from the repo root (nightly toolchain required):

```sh
cargo fuzz run --fuzz-dir crates/youpipe-fuzz <target> -- -max_total_time=60
```

Design notes:

- The builders are type-state, so stage kinds cannot be spliced at runtime.
  Each harness picks from a fixed set of chain templates with data-driven
  parameters — the fused core composes a chain into one closure per worker,
  so what coverage needs is every builder method and terminal exercised, not
  every chain shape.
- `stream` shares one process-global 2-worker `TokioPool` across iterations;
  `run()` would otherwise build and tear down a multi-thread runtime per
  iteration, dominating fuzzing throughput.
- The `channel` batch cases mirror the engine's call patterns, so they fuzz
  the `MaybeUninit` staging/`set_len` unsafe paths as production uses them:
  fresh values staged in a `MaybeUninit` slice for `try_send_batch` (the
  feeder), claims into a typed Vec's `spare_capacity_mut()` for
  `try_recv_batch` (`claim_poll`, the sharded terminal), and the MPSC case
  drives the same batch-first / blocking-`recv`-fallback drain rhythm the
  sharded receiver uses.
- Caller contracts the harness never violates: `.ordered()` after
  `.expand()` (a compile error since todo #5's typestate; the harness folds
  ordered inputs onto expand-free templates), and `ReorderBuffer`'s
  outstanding-window `< capacity` precondition.
- `for_each` terminals assert multisets — rayon `par_iter().for_each` order
  semantics; `collect` and ordered `run` assert exact order.

Windows specifics:

- The MSVC ASan runtime is a DLL the loader must find next to the fuzz
  executables (or on `PATH`), otherwise the target exits with
  `STATUS_DLL_NOT_FOUND` before running a single input. Copy it once per
  `cargo fuzz build`:
  ```sh
  cp "/c/Program Files/Microsoft Visual Studio/2022/<edition>/VC/Tools/MSVC/<ver>/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll" \
     crates/youpipe-fuzz/target/x86_64-pc-windows-msvc/release/
  ```
- Harness assertion panics abort via fast-fail before libFuzzer's death
  callback can write a `crash-*` artifact; the panic message on stderr is
  the evidence. Corpus replay usually does not reproduce low-probability
  races — re-fuzzing does.

## Fuzz findings, resolved

### `.ordered()` output order violation — harness template-folding bug

The `stream` target's ordered assertion fired on inputs decoding as
`ordered=true` with the expand template. That template's body never calls
`.ordered()` (expand + ordered is rejected — a runtime panic then, a compile
error since todo #5), but the fold
`r.pick(5) % 2` mapped the ordered set onto `{0, 1}`, keeping the expand
template under `finish`'s exact-order assertion — legitimate
completion-order interleavings of an *unordered* pipeline were flagged as
divergences (adjacent swaps, 4-item displacements; the multiset was always
intact — the tell that this was not a library ordering race). The harness
now folds via an explicit ordered-compatible template-ID array, and the
library's ordered contract is pinned by `test_stream_ordered_exact_order_stress`
(`tests/pipeline_integration.rs`): randomized rounds over
workers/buffer/fence-mode/terminal shapes with exact input-order
assertions.

### Blocking channel spurious `Disconnected` — vendored crossfire

Re-fuzzing with the corrected harness found a real library bug: an
unordered expand chain sporadically lost an entire expand group. Root
cause: the per-thread blocking waker node is shared across every channel
a thread blocks on, and a foreign registry's `close()` racing the node's
re-arm validates a stale queue entry (no hb edge between two registry
mutexes) and stamps `Closed` onto the live episode — `commit_waiting`
then fails Init→Waiting with `Closed`, and `_send_bounded` /
`_recv_blocking` translated it into `Disconnected` while the peer was
alive. Artifact/corpus replay does not reproduce it; seed-driven fuzzing
does (~1 in 300k executions).

Fix (fork `waker-tl` @ `2894038`, vendored sync): the Closed stamp is a
hint, not a verdict — the blocking decision points re-verify against the
peer counter (`close_rx`/`close_tx` decrement it *before* closing the
registry, so count > 0 proves the stamp foreign) and re-arm on mismatch.
Checking after re-registration plus the decrement-before-close protocol
closes the lost-notification window, so the retry cannot park through a
real close. Async paths were never exposed: their waker nodes are
per-future, not per-thread. Deterministic regression tests (fork and
vendored) stamp the shared node Closed from outside mid-episode, on both
the send and recv sides.

# Suite duration census (2026-10-25)

Wall-clock audit of the full test/miri/bench suite (32-core NixOS host,
`CARGO_BUILD_JOBS=8`, warm registry, `bench.lock` held for every timing
run; native per-test times from `cargo nextest run --message-format
libtest-json` — requires `NEXTEST_EXPERIMENTAL_LIBTEST_JSON=1` on nextest
0.9.146 — miri from per-target subset runs under the miri.sh flag combo,
bench ids from `cargo bench --no-run` + criterion `--list`). Trim proposals
with their protection costs are todo #18/#19; numbers below are the
baseline they trim against. The 2026-11-04 sections above and below carry
the parallel-runner refresh measured on the Windows 32-core host.

## Pre-release full suite (`perf/verify/full.sh`, 2026-11-04)

One command for the whole release gate, staged so long stages can be
run/resumed individually (`--stage native,miri,loom,bench`; each stage
prints wall time, the summary aggregates, any failure exits nonzero):

| stage  | contents                                                                 | Windows 32-core (2026-11-04, warm) |
| ------ | ------------------------------------------------------------------------ | ---------------------------------- |
| native | `cargo nextest run` (workspace, `-j 8`, `--retries 1 --no-fail-fast`) + `cargo test --doc` + clippy `-D warnings` (default features everywhere; the CI-parity `--all-features` clippy line runs on unix only — youpipe's hotpath feature pulls hotpath-cpu, which `compile_error!`s off macOS/Linux) | 10–13 s (514 tests + 92 doctests), 3/3 green |
| miri   | `perf/verify/miri.sh` (nextest-parallel)                                 | ~470 s (rc=1: host-specific miri findings, see above) |
| loom   | `perf/verify/loom.sh` (concurrent blocks)                                | 262–269 s (four blocks; the st3-deque-model commit added the fifth) |
| bench  | `perf/bench-suite/bench-full.sh` (owned by perf/bench-suite; errors loudly when absent) | ~756 s end-to-end (build 164 + youpipe 465 + forks 127; horizontal/gungraun skip on this host with reasons) |

The workspace nextest/clippy runs exclude youpipe-bench,
youpipe-gungraun and youpipe-criterion-perf-counters — their perf-event /
valgrind dependency chains are Linux-only (perf-event does not compile
against Windows headers) and their outputs are not part of the wall-time
gate (skip reasons printed by the script). Native runs at `-j 8`
(`FULL_NATIVE_JOBS` to override) with `--retries 1 --no-fail-fast`:
crossfire's spin-consumer MPSC batch tests starve under high process
parallelism on a loaded shared Windows host ("consumer stalled" — the
busy-poll budget trips while sibling processes starve its producer
threads; always at -j 32, sporadically at -j 8 under colleague bench
load). One retry absorbs that scheduler flake; deterministic failures
still trip the gate. gungraun's Ir benches and
youpipe-bench's one-shot bins stay opt-in manual runs (valgrind / perf
counters / disk paths).

## Gate record: 2026-11-05 (main @ dcea959, Linux 32-core agent worktree)

- miri RED, all other stages green (native 97 s / 524 tests + doctests +
  both clippy lines; loom 318 s, 4/4 blocks; bench-full 872 s with all 12
  youpipe binaries, 3 fork suites, horizontal and gungraun ok — this host
  has valgrind + gungraun-runner installed, so the Windows census's
  horizontal/gungraun "skip" expectations do not apply here).
- Deterministic miri lib failure (3/3 runs byte-identical, tree-borrows):
  `graph::tests::async_broadcast_panic_multi_sink_conserves_partial` —
  sink prefixes `[0..32, 36]` vs `[0..32, 34]`: a hole (x=17 missing from
  one sink while x=18 was delivered), which a per-edge FIFO cannot
  produce; the test's "shorter observed multiset is a prefix of the
  longer" acceptance contract is falsified under this interleaving.
  bisect (single-test miri, good=e443ded, bad=dcea959): first bad =
  86260ee "unify the bridge forward loops" — code motion with
  byte-identical cancel parity, so the likely trigger is the code-layout
  shift moving miri's deterministic preemption points and exposing a
  latent ordering/cancel interaction in the graph sink drain (one
  `sink_worker` per sink + cancel check per item inside the claim batch;
  exact mechanism still open for the graph owner). Native passes
  (timing-dependent), and the Windows miri host never reaches this
  assertion (the test dies in mio's CreateIoCompletionPort shim first),
  so Linux miri is the only gate that sees it. Repro:
  `MIRI_TARGETS=lib perf/verify/miri.sh async_broadcast_panic_multi_sink`.
- RESOLVED 2026-11-05 (P0, agent/c): no item was lost — the "hole" is a
  cross-edge order divergence read through the sorted cross-sink
  comparison. Instrumented miri trace (kept at
  `/root/youpipe-p0-logs/evidence-trace-passing-run.log`): at the node's
  default `io_concurrency(128)` two boom tasks' per-item broadcasts
  interleaved differently per edge (ring-entry `[0,2,4,..]` vs `[0,4,2,..]`
  — transpositions 2↔4, 18↔20), while every per-edge FIFO stayed intact
  (bridge recv = prefix of ring entry; sink = prefix of bridge forwards).
  The gate's sinks each held a prefix of their own edge's sequence; the
  cancel cut landed inside a transposed (34, 36) pair, so sorted(A)
  = `[..., 32, 36]` vs sorted(B) = `[..., 32, 34]` — two prefixes of two
  different valid interleavings, not a mid-edge loss. The test's premise
  ("both sinks push prefixes of the SAME sequence") is a single-task
  broadcast property; guide/graph.md "No reordering" already documents the
  multi-task divergence. Fix: pin `io_concurrency(1)` in the test (prefix
  contract kept verbatim) + the ordering-scope note on `AsyncBroadcast`.
  Verdict: latent test bug — 86260ee moved the bridge loop verbatim
  (diff-verified, no semantic change on this path); its layout shift only
  relocated the preemption points. Empirically confirmed: e443ded (the
  bisect good commit) fails the same assertion under 24-burner co-load
  (1/3 runs; sinks [..,18,22,24] vs [..,18,20,22] — the same transposed
  straddle), so the bisect's good verdict was layout luck, not absence of
  the mechanism. Nothing to backport.
- Trap: /tmp gate logs were deleted mid-run by something on this host
  (stage logs vanished while their writers still ran; rescued the miri
  tail via `/proc/<pid>/fd/1`). Keep gate logs under `/root`, not `/tmp`.
- miri walls under heavy sibling co-load (loadavg ~26): heavy group 181 s
  vs the 58 s census, `sharded_terminal_async` 307 s — walls only, zero
  failures; schedule the miri stage around sibling bench load.

## Native (default members, debug)

| step                                               | wall                      |
| -------------------------------------------------- | ------------------------- |
| `cargo nextest run`, cold worktree (build + 360 tests) | 40 s                   |
| `cargo nextest run`, warm                          | 7 s (Σ per-test exec 32.4 s) |
| `cargo test` (libtest, all binaries + doctests)    | 12 s                      |
| `cargo test --doc`                                 | 2 s (32 passed, 1 ignored) |
| `cargo clippy --all-targets` cold / warm           | 3 s / 0 s, 0 warnings     |

The native suite is not the cost. Two tests hold 37 % of Σ exec:
`stream_reduce_alloc$streaming_aggregations_no_output_materialisation`
6.07 s (the 1 Mi-item shape) and `hybrid_assist$stress_streams_plus_
assist_drivers` 6.01 s (a fixed `sleep(6 s)` watchdog soak window). Next
three: `test_sync_to_async_does_not_stall_tokio_driver` 1.69 s,
`test_stream_ordered_exact_order_stress` 1.59 s, ordered_window
`ordered_straggler_tiny_buffer_returns_everything` 1.26 s. Largest
binaries by Σ exec: pipeline_integration 108 tests / 7.1 s, lib 155 /
2.1 s, scope_integration 26 / 0.9 s, compute_pool 6 / 0.8 s,
handoff_channel 8 / 0.7 s. Doctests are not run by nextest (known
limitation); `cargo test` covers them at the 2 s figure above.

## Miri (miri.sh default targets, tree-borrows + ignore-leaks)

Coverage refresh 2026-10-25 (todo #18): every integration binary added to
the default list was measured IN FULL under `bench.lock` (per-target
`MIRI_TIMEOUT_SECS`, miri.sh's `==>` timestamps); lib / doc / handoff /
scope / compute_pool / pipeline_integration keep the census estimates.
youpipe-crossfire lib is now measured (27 s full — the old ~4 min was an
extrapolation artifact).

| target                | listed / miri-ignored | duration (full binary)        |
| --------------------- | --------------------- | ----------------------------- |
| lib                   | 152 / 2               | ~9 min (extrapolated)         |
| doc                   | 33 / 1                | 2 min (measured)              |
| handoff_channel       | 8 / 0                 | 3 s (measured)                |
| scope_integration     | 28 / 3                | ~26 s (extrapolated; 2 by-ref wtc tests added 2026-12-09) |
| submit_batch_alloc    | 1 / 0                 | 5 s                           |
| filter_collect_panic  | 1 / 0                 | 5 s                           |
| range_filter_wtc_panic| 1 / 0                 | 3 s (measured 2026-12-09)     |
| pipe_range_alloc      | 1 / 0                 | 12 s                          |
| on_pool_nested        | 6 / 0                 | 26 s                          |
| cross_registry        | 1 / 0                 | 6 s (measured 2026-12-09)     |
| pool_cache            | 6 / 3                 | 21 s                          |
| stream_reduce         | 4 / 0                 | 10 s (miri /20 divisor added; was 116 s unscaled) |
| expand_alloc          | 1 / 0                 | 20 s (miri /8 divisor added; was 187 s unscaled) |
| cancel_outcome        | 5 / 0                 | 63 s (already /20-scaled)     |
| async_waker_alloc     | 1 / 0                 | 169 s (miri /4 divisor added; was 238 s unscaled — the fixed floor-proof loop dominates) |
| sharded_terminal      | 1 / 0                 | 48 s                          |
| batch_recv            | 5 / 0                 | 30 s                          |
| graph_stream_diff     | 4 / 0                 | 59 s (added 2026-10-26, r16; both engines per fixture) |
| graph_dag             | 20 / 4                | 85 s                          |
| ring_recycle          | 1 / 0                 | 43 s (measured 2026-12-09)    |
| sharded_terminal_async| 1 / 0                 | 281 s (12 full async topologies; scenario count is the floor) |
| sharded_terminal_async_one_worker | 1 / 0 | 12 s (measured 2026-11-06; selector-gate regression, miri-scaled n=200) |
| compute_pool          | 5 / 0                 | 72 s (hybrid-driver test dominates) |
| pipeline_integration  | 108 / 14              | **~31 min** (extrapolated ±50 %; heavy tier 55–76 s/test) |
| youpipe-crossfire lib | 52 / 0                | 27 s (measured)               |

Sum of the 13 added integration binaries ≈ **13 min**; projected default
pass ≈ **57 min** with pipeline_integration's ±50 % dominating the error
bar. Bringing the pass back under ~48 min is todo #19's divisor work on
exactly that block (its heavy tier is 2/3 of the pass) plus compute_pool.
2026-12-09: the default list gained `cross_registry` (6 s),
`range_filter_wtc_panic` (3 s) and `ring_recycle` (43 s) — the serial
`TARGETS` list had drifted, `ring_recycle` being nextest-only — and
`scope_integration` grew by the two borrowed write-then-compact tests
(+~5 s).

Deliberately NOT in the default list (reasons inlined in miri.sh too):

- `hybrid_assist` — its only test is `#[cfg_attr(miri, ignore)]`
  (24-thread timing stress); the safety angle stays covered by
  compute_pool's deterministic hybrid-driver test.
- `profile_guard` — asserts native debug-assertions config; not
  unsafe-adjacent, meaningless under the interpreter.
- `ordered_window` — the B6/P-1 repro shapes are size-pinned (n > 1 Mi IS
  the 1 Mi-window-clamp bug boundary); scaling vacates the assertion and
  unscaled n = 100 K–1.1 M items projects to hours (killed at 150 s on
  test 2/4). The `OrderedWindow` bookkeeping itself has lib unit tests
  (miri-covered via lib).
- `stream_reduce_alloc` — the counter's signal needs N ≥ 1<<17 (≥1 MiB
  output allocation vs the size filter) and the streaming topology
  measures ~33 ms/item-pass under miri (stream_reduce scaled: 10 s for
  ~300 item-passes), so 5 × 131 K passes projects to hours (killed at
  125 s). Its delegating-only GlobalAlloc shim class is miri-covered via
  expand_alloc / pipe_range_alloc / submit_batch_alloc.
- `data_plane_config` (13–127 s/test), `expand_terminal_default_depth`
  (93 s) and `expand_terminal_env_off` (63 s) — whole-pipeline topologies
  interpreted at the default shard depth; the pass budget does not carry
  config-tier assertions.

Miri amplification over native is shape-dependent (35× on the
ordered-stress shape, ~1700× on fence_large_input, ~0.1 ms/item on the
park-free pipe_range path vs ~33 ms/item-pass on the streaming topology),
so per-test extrapolation inside pipeline_integration keeps its ±50 %; a
one-off timed full pass (with `MIRI_TIMEOUT_SECS=1800` per binary) is the
cheap follow-up that pins it.

The miri build itself is cheap (`cargo miri test --no-run` 6 s after a
native build; per-binary interpreter startup ≤ 4 s).

## Loom

73 models total: youpipe 28 (sleep 4, latch 3, sleep_mask 3, registry 11,
graph DoneCounter 2, pool_cache 3, ring_cache 2) plus 3 st3-deque models
in the second youpipe build, concurrent-queue 3, st3 12, crossfire 27
(waker registry 15, `try_reset` 4, `ArrayQueue` batches 6, MPSC batches
2). Documented per-model range 0.3 s–2 min under exploration; Linux
32-core (2026-11-17, warm builds): youpipe 1.1 s, youpipe+st3 3.9 s,
queue 0.8 s, crossfire 17 s, and the st3 block's multi-stealer models
dominate at ~297 s.

Since 2026-11-04 the blocks run CONCURRENTLY as background jobs, since
2026-11-16 as five (youpipe / youpipe+st3 / concurrent-queue / st3 /
crossfire): each keeps its own per-block timeout (youpipe builds 1200 s
each — both budget a cold full dep-tree build, and the two builds cannot
share a target dir; queue 600 s, st3 1800 s, crossfire 600 s), output is
captured per block and printed in the original order after all finish
(no interleaved), and the exit code aggregates all of them. The
`st3_loom` youpipe build compiles into its own `target/loom-st3`: in one
shared dir the two blocks' rustflags would flip youpipe's dep tree
between two fingerprints — a full rebuild per block per script run, and
one block's compile co-running against the other's models slows the
heavy ones down ~100x until the block timeout fires (measured
2026-11-17: rc=124 at 600 s against 3.9 s of tests on an idle host).
`LOOM_SERIAL=1` restores one-at-a-time execution for bisecting, and
`LOOM_BLOCKS="youpipe youpipe_st3 queue st3 crossfire"` selects a subset
— exploration is deterministic, so a vendored block whose inputs are
unchanged since its last green run (fork source, block flags,
Cargo.lock's loom version) repeats itself; CI runs the full default.
Windows 32-core (2026-11-04, four blocks): 262–269 s vs ~427 s serial —
the win is host-shape-dependent because st3's exploration dominates
there; on the Linux census host the overlap likewise saves the four
shorter blocks entirely.

## Benches

`cargo bench --no-run` (default members): 64 s release build at jobs=8.
**273 criterion ids across 12 binaries** at the shared tuned config
(~3.5 s per id: 20 samples, 1 s warmup, 2 s measure — benches/common/
mod.rs) ≈ **16 min for one full criterion pass**. The grid:
sync_vs_rayon 88, unbalanced 46, sync_fuse 26, io_async 24, expand 16,
graph_shapes 16, pool_reuse 12, sharded_term 12, channel_bench 10,
async_vs_tokio 9, sharded_term_async 8, mixed_load 6. (Superseded by the
2026-11-04 grid trim below — current grid: 246 ids, per-binary counts
there.) `horizontal` is a
custom scenario harness (not criterion; 69 scenario×lib×n cells in the
current results.json × 5 rounds × ~0.7 s measure ≈ 8–15 min a pass);
youpipe-bench adds 4 one-shot bins (convoy-probe, file-encrypt,
horizontal-counters, hotpath-profile) plus perf_events;
youpipe-gungraun's Ir benches are valgrind-count driven. `perrun_setup` is a
non-criterion driver (200 rounds per shape at 1K/4K, medians printed by its
`main`), built only with `--features perrun-probe`; it contributes no
criterion id to a default pass.

### After r9 trims (2026-10-25)

Measured on the r9/trims worktree (same host, same flag combo, `bench.lock`
held; the numbers above stay as the pre-trim baseline).

Native:

- hybrid_assist `stress_streams_plus_assist_drivers`: watchdog sleep 6 s
  → 2 s. Test 6.01 s → 2.00 s (4/4 runs). In the 2 s window every driver
  still completes 3.2k–5k rounds, so the rounds%16==7 panic/drop
  accounting fires ~200x per driver — the interleaving soak survives.
- stream_reduce_alloc: `N` 1<<20 → 1<<19 (output Vec 4 MiB, counter
  threshold 1 MiB). Test 6.07 s → 0.26 s.
- The two together drop from 37 % to ~9 % of Σ per-test exec.

Miri (tree-borrows + ignore-leaks, per-test wall):

- pipeline_integration heavy tier re-measured BEFORE the trims — the
  census's 55.7/75.7 s pair did not reproduce; the true heavy tier is
  fence/async-shaped (the pin/no_deadlock family is `cfg_attr(miri,
  ignore)`d): reduce_terminals 117.7, async_first_all_downstream 81.2,
  stage_async_panic to_caller/ordered 74.2/74.7, fence_with_options_buffer
  71.8, fused_pass_through 37.8, fence_terminal 31.0, ordered_stress 26.3,
  fence_prefix_async 25.5, spin_wait_stress 25.3 (seconds).
- The `cfg!(miri)` divisors of those ten tests deepened (same per-item
  paths, fewer repetitions — the file's standing convention). After, same
  batch run: 11.8 / 25.8 / 19.4 / 20.8 / 13.2 / 3.9 / 9.6 / 21.4 / 8.2 /
  9.8 — heavy-10 sum 565 s → 145 s, all still passing. The
  pipeline_integration miri pass is now ~8–12 min by the same
  mid-anchored extrapolation (was ~31 min). Confirmed by a full
  post-trim pass (r10 code): **367 s, 94 passed / 14 ignored / 0
  failed** — use 6 min for planning.
- compute_pool: `test_hybrid_driver_assists_when_workers_busy` n 256 → 64
  (still 4 injected chunks on the 4-worker pool); full binary 71.6 s → 37 s.
- Protection lost: interpreted repetition count per shape only. The
  park/wake cores (CountLatch spin, sleep/sleep_mask, injector FIFO) stay
  loom-model-checked (31 models); miri keeps adding UB detection on every
  remaining path.

Benches:

- `bench_ab.sh --sweep` (see benchmarks/README.md "Exploratory sweeps"):
  single-side id enumeration + drift-control/family-midpoint trim
  (~220 of 273 ids), median-of-rounds readout; A/B mode untouched.
  Verified end-to-end on `channel_bench` (10/10 ids kept — the group has
  no drift anchors; note criterion's `--sample-size` minimum is 10).

### Bench grid trim (2026-11-04)

Default-grid de-duplication, 31 ids dropped (pre-trim actual 277 — the
census's 273 predated two additions — → 246; ~1.5 min off the criterion
pass). A/B verdict mode unaffected: `compare.py` joins on common ids and
every family keeps its rayon/tokio/sequential drift anchors at both
remaining sizes. Dropped, with the signal each row lost and why that is
acceptable:

- `sync_filter` 10K (4 ids): midpoint between the 1K/100K anchors, same
  policy the file already applied to `sync_cpu_heavy` (merge-tree cost
  monotone in size).
- `sync_reduce` 10K + 100K (10 ids): midpoints of the 1K/1M span
  (setup-dominated → memory-bandwidth-bound, mirroring `sync_lightweight`).
  The old-path (`collect_sum`) divergence grows monotonically with size;
  anchors bracket the crossover.
- `filter_selectivity` keep50 (4 ids): midpoint of the survival-rate axis,
  bracketed by keep10/keep90 and neighboured by `sync_filter`'s ~33 % row.
- `io_async_pure`/`io_async_mixed` 500 (8 ids): same latency-dominated
  regime as the 200 anchor (≤ 1 item per consumer at io_concurrency 512);
  2000 keeps the steady-state regime. Sleep-bound ids, so ~28 s of the
  saving.
- `pool_reuse` 10K (4 ids): pool share shrinks monotonically with batch
  size; 1K (lifecycle-dominated) and 100K (share vanished) bracket it.
- `tokio_spawn_blocking/spawn_blocking_cpu/1000` (1 id): duplicated the
  tokio spawn-blocking ceiling row that `mixed_load` keeps at 1K *and*
  100K (its own comment pointed there as the canonical location).

Post-trim grid: sync_vs_rayon 72, unbalanced 46, sync_fuse 26, io_async 16,
expand 18, graph_shapes 16, pool_reuse 8, sharded_term 12, channel_bench 10,
async_vs_tokio 8, sharded_term_async 8, mixed_load 6 (246 total). Every
default-grid family is now two-anchor in the source size lists (the
group comments record the dropped midpoints); `--sweep` therefore trims
drift anchors only (~187 of 246 kept).

## Where the time goes

native + clippy ≈ 1 min · miri ≈ 32 min serial (lib ~9 ·
pipeline_integration 6 · sharded_terminal_async ~4.7 · the other 19
targets ~12), ~5–8 min projected at the 2026-11-04 nextest-parallel
default (470 s measured on the Windows host) · loom ≈ 10–30 min serial,
st3-bound at ~4.5 min with the concurrent blocks · benches ≥ 30 min for
full sweeps (~3 min saved by
`--sweep`). `perf/verify/full.sh` chains it all with per-stage timing.
The levers and their
protection costs: todo #19 (landed 2026-10-25, see "After r9 trims"
above); the miri.sh coverage gap discovered by the census (4 of 20
integration binaries in the default target list): todo #18.

## 2026-10-25 code-review audit (8ab8610..5ff8f5d): verified non-issues

One line each; real findings are todo #20–#22.

- `FanIn::anchor`'s `select().expect(..)`: crossfire's `Select::select`
  returns `Err` only with zero registered handlers; `open > 0` guards it.
- crossfire `try_push_batch`: a torn snapshot can only overcount the free
  run with a stale tail, which the claim CAS then rejects;
  `real_positions`' slot-backed count handles the cap..one_lap phantom
  positions (cap-3 lap-wrap test); the claim-then-write window is bounded
  by `pop_batch`'s stamp walk and `_read`'s spin.
- `stage_batch` (7d3cff3): panic-free pointer loop (`reserve` precedes
  every move), `batch.set_len(0)` prevents double-drop; matches the
  miri-clean claim.
- `dispatch_jobs`' wrapper: the done-counter decrements on every path
  (panic caught → recorded → cancel); async→sync bridge threads are
  uncounted but their EOF propagates channel-wise before downstream
  workers can finish, so `done.wait()` ordering holds.
- `resolve_budget` (through the shared `admit`): `need` is gated atomically
  by `try_reserve_parking`; nested-run detection (`is_on_this_pool`) falls
  back to dedicated threads (tested both ways).
- `Broadcast::send` / `AsyncBroadcast::send` swap_remove survivor loops
  are correct (the async side keeps `txs`/`slots` pairing).
- `claim_poll`'s half-close contract survives the batch path (stragglers
  drained before Closed; the ProbeMock tests pin the single-probe shape).
- Stream tx-batch gate `!has_async_stage` matches the falsification
  record; cancel item-set parity between the batched and per-item arms
  holds on the stream side (the graph side is todo #21).
