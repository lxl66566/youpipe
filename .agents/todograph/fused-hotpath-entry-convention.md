---
id: fused-hotpath-entry-convention
description: hotpath measure attrs cover collect/for_each entries but not the reduce entry wrappers; pick one convention
status: done
priority: 3
type: task
tags: [docs, observability]
created_at: 2026-12-09T04:13:56.372681261Z
updated_at: 2026-12-09T06:05:00.000000000Z
done_at: 2026-12-09T06:05:00.000000000Z
---
Current state: `fused_collect_by_ref` / `fused_for_each_by_ref` / their scoped twins carry `#[cfg_attr(feature = "hotpath", hotpath::measure)]` while `fused_reduce_by_ref`, `fused_try_reduce_by_ref` and the four `fused_*_scoped` reduce entries do not, although their cores (`par_reduce*`) are attributed. A profile therefore shows a collect entry frame but no reduce entry frame.

Next slice: decide the convention (entries + cores, or cores only) and apply it to the reduce family; the owned `try_collect` and by-ref ctp/wtc cores were attributed in this audit round, which is what exposed the asymmetry.

## 2026-12-09 decision

Convention: entries + cores. Every fused terminal entry in `crates/youpipe/src/builder/typed/fused.rs` carries the attribute — collected the reduce family that was missing it: `fused_reduce_scoped`, `fused_fold_scoped`, `fused_try_reduce_scoped`, `fused_try_fold_scoped`, `fused_reduce_range_scoped`, `fused_fold_range_scoped`, `fused_reduce_by_ref`, `fused_try_reduce_by_ref`, plus the streaming pass-through pair `fused_pass_collect` / `fused_pass_reduce`. Verified on a throwaway hotpath build: `PipeRef::sum` now shows `fused::fused_reduce_by_ref` (3.1% of wall) beside `fused::par_reduce_by_ref`, and the scoped terminals show `fused_reduce_scoped` / `fused_fold_range_scoped` / `fused_try_reduce_scoped`. Rule documented in docs/src/dev/core-types.md "`hotpath::measure` — every terminal entry, plus the cores" (entry wrappers run once per pipeline call, per-item closures stay uninstrumented). No library behaviour change: the attributes compile to nothing without the feature and the workspace test suite is green with and without it.
