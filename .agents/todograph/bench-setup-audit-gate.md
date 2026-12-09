---
id: bench-setup-audit-gate
description: No check catches a bench body that clones or materializes its own input; mechanize the timed-region audit
status: done
priority: 3
type: task
tags: [bench]
created_at: 2026-12-09T13:32:41.120398677Z
updated_at: 2026-12-09T13:36:32.556491093Z
done_at: 2026-12-09T13:36:32.556491093Z
---
The 2026-12-09 audit (`mixed-load-clone-share`) read every tourbillon registration by hand and found three rows of 246 with a per-run input clone inside the timed body. The defect class is statically recognizable: a `bench_with_setup`-registered body that calls `.clone()` on its input, or that builds its own input from scratch, while the sanctioned place for a per-execution clone is the `bench_with_setup_mut` form (which reports its share).

Candidate gate: a `perf/verify` check over `crates/youpipe/benches/*.rs` that flags `.clone()` inside a `bench_with_setup` / `ab_pair` body, with the engine-inherent cases on an explicit allowlist (`pool_reuse`'s transient worker pools, `channel_bench`'s channel plus thread construction, `sync_vs_rayon`'s input-materialization rows). Cheaper alternative, and what exists today: the registration rule in the benchmarks README's "Measurement hygiene" plus a review checklist entry.

Landed: `perf/verify/bench-setup.sh` parses every `bench_with_setup{,_mut}` / `ab_pair{,_mut}` body under `crates/youpipe/benches/*.rs` (96 bodies today) and fails when a clone-family call (`.clone()` / `.to_vec()` / `.to_owned()`) takes its receiver from the body closure's own parameter pattern, which is the audited shape. The signal stays narrow: helper-function copies and captured-handle clones are out of reach, and rows whose caliber is per-run construction bind no input, so `pool_reuse`'s transient pools and `channel_bench`'s channel plus thread spawns (`bench_fn` rows) and `sync_vs_rayon`'s input-materialization rows (unit-input bodies) cannot trip it. The five allowlisted rows are the pool-handle clones feeding an ownership-taking terminal (`pool_reuse/prebuilt_pool8`, `fused_oversubscribe/fused_oversub_{2x,4x}`, `sync_nested_on_pool/*`), each with its reason in the script; a body that is not a closure literal exits 2 so the gate cannot be bypassed silently. Wired as the first step of `perf/verify/full.sh`'s native stage and the second step of the Test workflow (~40 ms source scan, no toolchain); the rule and the gate are in docs/src/dev/benchmarks/README.md "Measurement hygiene". Trip verified by reintroducing `let data = data.clone();` in `sync_cpu_heavy/sequential`'s body (rc=1 naming the row) and reverting it (rc=0).
