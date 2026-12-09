---
id: find-work-order-families
description: find_work's injector-first order is measured on the nested, unbalanced-slack and stream external-submit calibers
status: done
priority: 2
type: task
tags: [pool, scheduler]
created_at: 2026-12-09T03:54:11.7576012Z
updated_at: 2026-12-09T05:51:19.067236204Z
done_at: 2026-12-09T05:51:19.067236204Z
---
**Current state**: the injector-before-steal order was confirmed on the on-pool nested family (steal-first costs +40.9 % / +11.4 %, see [dev/dead-ends.md](../docs/src/dev/dead-ends.md) and [dev/scheduler.md](../docs/src/dev/scheduler.md) "Work search strategy") while the stream external-submit family and the unbalanced/zstd slack dispatch went unmeasured.

Closed 2026-12-09 with both families measured under the same-binary knob (two sessions each): the stream external-submit 100 K rows regress +3.1…+8.1 % under the scan-first order (6/6 confirmed, a same-env placebo A/B reads ≤1.5 %), the unbalanced slack `capped`/`uniform` seed medians regress +3.5…+3.8 % / +0.8…+3.3 % (drift-cancelled against the same pass's rayon row), `heavy_tail` splits by seed with a 6-seed mean of zero (its wall clock is the monster item's landing luck), and the stream 1 K rows sit below the family's own ±5–6 % placebo floor. Every decision-grade cell favors the landed order, so no work-search change was made; protocol, per-seed grid and controls in [benchmarks/attribution.md](../docs/src/dev/benchmarks/attribution.md) "find_work source order on the unbalanced and stream calibers".
