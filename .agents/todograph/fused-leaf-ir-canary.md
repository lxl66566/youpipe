---
id: fused-leaf-ir-canary
description: "No committed canary for the fused leaf loop's codegen: the audit checked it by hand with inline(never) + cargo-asm"
status: done
priority: 3
type: task
tags: [perf, testing]
created_at: 2026-12-09T04:13:56.37648327Z
updated_at: 2026-12-09T05:57:41.223930107Z
done_at: 2026-12-09T05:57:41.223930107Z
---
Current state: the per-item leaf loop of the fused index core (`par_index_leaf` / `par_index_leaf_by_ref`) was verified clean by hand in this audit round: the `LeafCleanup` guard's `written` counter stays in a register (no per-item stack store), there are no bounds checks, the RFO store loop vectorizes and the NT-store loop stays a separate scalar copy. Reproducing that needs a temporary `#[inline(never)]` plus `cargo asm`, so nothing guards it.

Next slice: an instruction-count id in `youpipe-gungraun` over `pipe_ref(slice).map(|&x| x + 1).collect()` would pin the loop shape (and the guard-store regression it would catch); check first whether the existing gungraun ids already cover the fused index core.

## 2026-12-09 landed

`youpipe-gungraun` gained `fused::borrowed_light_100k` (`pipe_ref(&data).map(|&x| x + 1).collect()`) plus its sequential sibling, sharing bench id `size_100k`. It is the only gungraun id that executes `par_index_leaf_by_ref`; `fused::light_*` covers the owned `par_index_leaf`, so this id is what pins the shared loop shape. At 100K the leaf carries ~60% of the row's instructions (10K is setup-dominated) and one row costs ~0.2 s under valgrind.

Proven by local perturbation against a saved baseline (clean 1,615,996 Ir): per-item store of `g.written` via `black_box` +18.5%, opaque per-item input pointer (volatile load, vectorizer lost) +18.5%, bounds check per item via `output.iter_mut().enumerate()` + `&input[i]` +12.4%, against ~0.05% run-to-run drift. A redundant index rewrite inside the `written < n` loop does not move the id (LLVM removes the provable check), so the canary pins the loop shape rather than a literal bounds test. Runner requirement, sensitivity table and the `--baseline=main --callgrind-limits='ir=2%'` gate are documented in docs/src/dev/benchmarks/counters.md "Leaf-loop canary" and the crate Readme; local runs need a version-matched `gungraun-runner` (0.19.4 via `GUNGRAUN_RUNNER`).
