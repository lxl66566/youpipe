---
id: empty-batch-pool-resolve
description: Scoped/borrowed fused terminals acquire the transient pool before the empty-batch short-circuit, unlike the owned terminals
status: done
priority: 3
type: task
tags: [perf, scope, pool]
created_at: 2026-12-09T04:11:41.336262065Z
updated_at: 2026-12-09T04:13:59.240965084Z
done_at: 2026-12-09T04:13:59.240965084Z
---
The owned terminals return on an empty batch before touching the pool (`let n = items.len(); if n == 0 { return ... }` then `exec.resolve()`). The scoped/borrowed terminals (`ScopedPipe`'s 8, `PipeRef`'s 6, `ScopedTryPipe`/`TryPipeRef`'s 3 each) call `self.exec.resolve()` first and delegate the `n == 0` check to `fused_*_scoped`/`*_by_ref`, which need the pool for `num_threads()`. With `with_oversubscribe` or a non-default `with_compute_workers`, an empty batch therefore acquires a transient pool — a full spawn on a recycling-cache miss (the pool cache is keyed by worker count).

Next slice: mirror the owned early returns into the scoped/by-ref terminals (empty -> `Vec::new()` / `()` / `None` / `init` / `Sum::sum(empty())` / `0` / `Ok(vec![])` / `Ok(None)` / `Ok(init)`), then assert in one test that an empty `with_oversubscribe` batch leaves `ComputePool::new`'s cache untouched.Landed 2026-11 (audit-fused): every `Pipe` / `TryPipe` / `PipeRef` / `TryPipeRef` / `ScopedPipe` / `ScopedTryPipe` terminal returns its identity before `ExecOptions::resolve`; `tests/empty_batch_pool.rs` (own binary, worker count unique to the file) asserts `clear_cached_pools()` stays 0 across all four builders; the invariant is documented in dev/core-types.md "Empty batches - the terminal prologue". 13-worker probe: 401 us -> 80 ns on a cold pool cache.