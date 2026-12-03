---
id: channel-bench-mode
description: "Make the channel-throughput family mode-robust: a whole run can pin the slow mode (16-sample floor and ab_pair interleave both fail)"
status: done
priority: 2
type: task
tags: [bench, tourbillon]
created_at: 2026-12-03T19:29:17.798440357Z
updated_at: 2026-12-03T19:42:33.966143952Z
done_at: 2026-12-03T19:42:33.966143952Z
---
Current state: `channel_bench` rows are bimodal between a fast (~1 ms @100K) and a slow (~3-4 ms @100K) mode, per run, same binary. The tourbillon 0.4.0 16-sample floor only prevents four-sample early stops; an interleaved `ab_pair` for the two-thread shape was tried on 2026-12-03 and falsified (asymmetric scheduler state between arms pinned the youpipe side in the slow mode: +16..+102 % phantom regressions, see `crates/youpipe/benches/channel_bench.rs` and docs/src/dev/benchmarks/README.md "Measurement hygiene").

Next slice: decide whether the family needs a harness-level fix (per-arm subprocess pairs with equal CPU state, cpufreq pinning, or a scheduler-warm-up step) or stays smoke-grade solo rows. Any fix must keep the absolute cross-library table.
## 2026-12-03 resolution

The mode is thread placement, not frequency scaling: the `powersave` -> `performance` governor flip kept the bimodality, while `taskset -c 1,2` removed it (three draws of `youpipe_mpsc/100000`: 1.21/1.20/1.21 ms vs 1.61/10.45/2.15 ms on 1-31). The two-thread shape needs two dedicated CPUs. `perf/bench-suite/bench-full.sh` now runs `channel_bench` under `CHANNEL_CPUS` (default 1,2), and the bench module docs plus benchmarks README record the measurement and the remaining caveat: a direct `cargo bench --bench channel_bench` must pin the process itself. Closed; the absolute cross-library table is unchanged in shape.