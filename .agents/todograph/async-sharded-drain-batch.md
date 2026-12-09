---
id: async-sharded-drain-batch
description: "The async sharded terminal (YOUPIPE_SHARDED_TERM_ASYNC, default off) drains per item: YOUPIPE_ASYNC_DRAIN_BATCH never reaches ShardSet::drain_pass"
status: open
priority: 3
type: task
tags: [streaming, handoff]
created_at: 2026-12-09T03:57:58.028247201Z
updated_at: 2026-12-09T03:57:58.028247201Z
---
Current state: `ShardSet::drain_pass` (handoff/sharded.rs) drains every shard with per-item `try_recv`; the async terminal's batch arm (`YOUPIPE_ASYNC_DRAIN_BATCH`, `drain_loop!` in state/stream.rs) exists only for the single-ring `AsyncRecvItem` flavour. Today the async sharded flavour is default-off (regressed its target shapes by +42..+51 %, streaming.md "Async terminal flavour"), so the gap costs nothing in a default run. It becomes the slowest possible terminal drain the day anyone promotes the knob.

Next slice: if the flavour is ever re-opened, thread the batch arm through `ShardSet::drain_pass` (a per-shard `try_recv_batch` + the 0-claim `is_disconnected` probe, the sync twin's `drain_pass_batched` shape) so the knob covers both flavours; otherwise leave as is.