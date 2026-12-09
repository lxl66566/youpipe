---
id: stream-division-delivery-cap
description: "Decide the worker-count policy for cheap streaming stages: keep the input-size division, ship measured per-shape pin guidance (no default cap, no new knob)"
status: done
priority: 0
type: task
created_at: 2026-12-09T11:59:08.110245243Z
updated_at: 2026-12-09T12:30:00Z
done_at: 2026-12-09T12:30:00Z
---
Same 100K draw (fingerprint a2eef86, `sharded_term` bench): `workers2_cpu/100000` = 2.19 ms (21.9 ns/item) vs `single_unordered_cpu/100000` = 12.13 ms (115.5 ns/item) with identical `cpu_work`; at 1K the division already grants 2 workers (`ceil(1000/512)`) and the same cells read 23.5 / 26.7 us, i.e. the per-item transport cost is a function of the granted worker count, not of n. The 2026-12-09 input-size division's `ceil(n / 512)` grants 32 at 100K (cap-inert by construction), so the 100K tier runs the shape its own 1K roll measured at 194-211 us/item for 30 workers. Both data-plane sides carry a per-worker per-item term (claim-side ring-head cadence ~7 ns x W, terminal visits/pass) while the division only prices the per-run setup. Landing a delivery-side cap needs a stage-cost signal at spawn time (the cost-EMA family is twice falsified) or an API-level worker pin recommendation in the docs; decide the policy before touching the default division, since a blanket lower grant regresses genuinely CPU-heavy stages. Calibers: the `sharded_term` `single_*` rows (default grant) vs `workers2_cpu` (2-worker pin) in one draw, plus `mixed_load/youpipe_stream_cpu` as the fused control.

## 2026-12-09 decision

Options (a) conservative default cap, (b) keep the division and ship measured pin guidance, (c) a new compile-time cost knob. **Taken: (b).**

Evidence: `YOUPIPE_BENCH_STAGE_WORKERS` (new vehicle in the `sharded_term` bench, `heavy` ~1 us/item + `heavy4` ~3.8 us/item rows added) samples the worker curve at a fixed topology, 3 interleaved fresh-process draws per point. Cheap stage, 1 -> 31 workers (ns/item): 1K 19 -> 203, 10K 12.5 -> 137, 100K 11.5 -> 84 (2 workers 10.7 at 100K, 12.2 at 10K; the division's grants are 2 at 1K, 20 at 10K, 31 at 100K). Heavy @100K: ~1 us/item peaks at 16 workers (66 ns/item vs 480 at 2, 136 at 31), ~3.8 us/item at 24 (167 vs 185 at 31, 481 at 8). The same `n` wants 2 workers for cheap and 16-24 for heavy, so an `n`-only cap cannot serve both: a cap low enough for cheap (<= 4) costs the heavy rows 3.7x / 5.7x, a cap high enough to leave them flat (>= 24) leaves cheap 8-10x on the table. (c) duplicates `SyncStageOptions::workers`, the compile-time hint already at the call site that knows the closure's cost.

Shipped: guidance + table in [tuning.md](../../docs/src/advanced/tuning.md#worker-budget-across-stages-streaming) (cheap -> `workers(2)`, ~1 us -> `workers(16)`, a few us and up -> leave the division, and the fused pass-through caveat for pure-sync single-stage chains), pointers in [pools.md](../../docs/src/advanced/pools.md) and [guide/stream.md](../../docs/src/guide/stream.md), the readings and protocol in [benchmarks/streaming.md](../../docs/src/dev/benchmarks/streaming.md#worker-count-curve-at-a-fixed-topology-and-the-policy-it-decides-2026-12-09), and the decision records in [dev/streaming.md](../../docs/src/dev/streaming.md#default-division-one-worker-per-512-items-2026-12-09) and [benchmarks/attribution.md](../../docs/src/dev/benchmarks/attribution.md#data-plane-re-attribution-at-100k-on-the-sharded-terminal-2026-12-09-ce4a5d7). No default division change, no engine code. Cross-reference: the collector-side half of the same per-item cost is fork work in `stream-term-visit-amortization` (cheaper visit vs fewer visits are substitutes), left untouched.
