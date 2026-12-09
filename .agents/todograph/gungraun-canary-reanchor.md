---
id: gungraun-canary-reanchor
description: "The leaf-loop Ir canary drifted 1 615 996 → 1 710 905 (+5.9 %) across the 0.10.0 → 0.11.0 window under both parking_lot versions: re-anchor the table"
status: open
priority: 3
type: task
tags: [gungraun, bench, ir, toolchain]
created_at: 2026-12-09T17:40:00.000000000Z
updated_at: 2026-12-09T17:40:00.000000000Z
---
`fused::borrowed_light_100k::yp_borrowed_light_100k` reads 1 710 905 Ir on the 0.11.0 tip against the 1 615 996 clean reading recorded in [benchmarks/counters.md](../../../docs/src/dev/benchmarks/counters.md) "Leaf-loop canary". The delta is identical under parking_lot 0.12.5 and 0.13 (same reading both), so it is not a dependency effect: either the nightly toolchain re-roll or source drift across the ~77 commits since the table was measured. The canary's own sensitivity scale (per-item perturbations move it +12…+18 %) still separates clean from broken loop shapes, but the clean anchor is stale, and any future `--callgrind-limits` gate keyed to the recorded absolute would false-trip.

Action: re-anchor the clean row on the current tree (one `cargo bench -p youpipe-gungraun --bench fused -- '*borrowed*'` run under valgrind), re-derive the perturbation deltas if they shifted, and note the tree/toolchain pair in the table. Worth checking whether the +5.9 % is pool-setup instructions (process totals; both rows pay `both_pools()`) or the leaf itself before rewriting the anchor.
