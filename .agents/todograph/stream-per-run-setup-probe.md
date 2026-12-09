---
id: stream-per-run-setup-probe
description: No committed caliber for the streaming engine's per-run setup phases; re-instrumenting Instant probes was needed twice
status: done
priority: 3
type: task
tags: [streaming, bench, attribution]
created_at: 2026-12-09T05:58:42.598256168Z
updated_at: 2026-12-09T09:38:40.351Z
done_at: 2026-12-09T09:38:40.351Z
---
The per-run assembly attribution has now been done twice as throwaway work (2026-11-05 todo #33 and 2026-12-09 fixed-cost re-attribution, both reverted): env-gated `Instant` probes through `exec_stream` / `route_feeder` / `OutChannel::make` / `StreamCtx::spawn_stage_jobs` / `drain_terminal` plus a small driver example.

Either commit that caliber behind a feature (a `perrun-probe` bin in `youpipe-bench`, gated the way `hotpath-profile` is) or accept that each future setup proposal re-pays the instrumentation. The numbers it produces are in `benchmarks/streaming.md` "Per-run fixed cost, 1K re-attribution".

Result (2026-12-09): the caliber is committed as `cargo bench -p youpipe --bench perrun_setup --features perrun-probe`. The capture points live in `exec_stream` / `route_feeder` / `spawn_stage_jobs` / the seven `Ch::make` call sites and compile only under the `perrun-probe` feature (a calibrated build strips them, so nothing leaks into the hot path; with the feature on a run reads `Instant` at each phase boundary, a dozen per single-stage run); the driver prints per-shape medians for `admission` / `feeder_ring` / `feeder_setup` / `spawn_walk` (with `rings` / `jobs` sub-rows) / `teardown` / `drain` plus a driver-side `wall`. Session reading (32 workers, 200 runs/cell): `single_unordered_cheap` 1K setup 19.2 µs / wall 211 µs, 4K setup 24.1 µs; `with_fence` 1K setup 45.4 µs / wall 165 µs. Probe-on vs probe-off `sharded_term/single_unordered_cheap/1000` read 202.8 vs 202.2 µs (inside the ±1.1 % CI). How to read it: docs/src/dev/benchmarks/streaming.md "Committed caliber".
