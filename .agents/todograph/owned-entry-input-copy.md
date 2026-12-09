---
id: owned-entry-input-copy
description: Owned engine entries copy the input once per run; no borrowed streaming entry exists, so an owned row cannot time the engine alone
status: open
priority: 3
type: task
tags: [bench, stream]
created_at: 2026-12-09T13:32:41.120398677Z
updated_at: 2026-12-09T13:32:41.120398677Z
---
`stream(items: IntoIterator)` builds `items.into_iter().collect::<Vec<_>>()` and `pipe(items)` moves the same iterator into the fused core, so every owning entry materializes one input `Vec` per run. The fused engine has a zero-copy borrowed entry (`pipe_ref(&[T])`); the streaming engine has none.

Bench consequence (found by the 2026-12-09 setup audit, `mixed-load-clone-share`): an owned tourbillon row can only measure `input copy + engine`, so the harness reports the copy's share (`clone_share_pct`) instead of a clone-free number: 0.6 % at 1K and 14.7 % at 100K on `mixed_load/youpipe_stream_cpu`. The pre-tourbillon criterion tables timed no copy at all (`iter_batched` setup), so every era comparison of an owned row carries that share.

Candidate: one borrowed streaming entry (`stream_ref(&[T])`, the streaming twin of `pipe_ref`) so the streaming family gets the same loan caliber the fused family has, and the owned rows keep documenting the owning API. Not a benchmark change: the registered shapes stay as they are.
