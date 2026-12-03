---
id: tourbillon-min-samples
description: Tourbillon adaptive stop can settle on a bistable benchmark's slow mode with 4 samples; add a minimum-sample floor or forced sample count
status: done
priority: 1
type: task
created_at: 2026-12-02T19:36:20.608214135Z
updated_at: 2026-12-03T19:29:21.233136621Z
done_at: 2026-12-03T19:29:14.355731398Z
---
The youpipe channel-throughput family is bistable (documented in docs/src/dev/benchmarks/README.md): a draw can land entirely in the slow mode. tourbillon stops as soon as the CI is tight, so `std::sync::mpsc` and `youpipe_mpmc/100000` rows can report e.g. 3.9 ms with a +/-2% CI where criterion (fixed 20 samples) reports 1.2 ms. There is no CLI flag to force more samples; `--precision` does not help when the slow mode itself is stable.

Candidate fixes: a `--min-samples` floor or a per-bench `.min_samples()` spec; upstream issue to tourbillon. Until then, treat solo channel readings as smoke-grade and use `--no-resume` draws plus pair verdicts.

Measured 2026-12 on the 32-core dev box: tourbillon `channel_bench` full pass, three `--no-resume` draws: std_mpsc_bounded/100000 3306/1862/3466 us, youpipe_mpmc/100000 930/3960/966 us; criterion same binary: 1685/1358/1521 and 1172/1196/1097 us.

## 2026-12-03

tourbillon 0.4.0 ships the fix: the solo sample floor defaults to 16 and a bench/pair overrides it with `.min_samples(n)` / `.min_pairs(n)`; `--min-samples` is hashed into `config_hash`. The quick tier pins `--min-samples 8` (smoke-grade).

Re-measured `channel_bench` (three `--no-resume` draws, floor 16): the floor stops the four-sample early stop but not a mode that persists for a whole run (a row can average 3.8 ms with 16 slow samples while another draw averages 0.99 ms). An interleaved `ab_pair` for the two-thread shape was tried as the mode-robust fix and falsified: the arms get asymmetric scheduler state, the youpipe side pinned the slow mode, and the pairs reported +16..+102 % regressions that the solo draws contradict. Recorded in `channel_bench.rs` and benchmarks README "Measurement hygiene"; the mode-robust follow-up is `channel-bench-mode`. Closed: the harness-side sample-floor request is done.
