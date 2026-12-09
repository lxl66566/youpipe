---
id: env-knob-grammar
description: YOUPIPE_* knobs disagree on the empty-value and malformed-value grammar; unify the parser or document each grammar
status: done
priority: 2
type: task
tags: [docs, config]
created_at: 2026-12-09T03:49:07.275015615Z
updated_at: 2026-12-09T04:06:56.985955744Z
done_at: 2026-12-09T04:06:51.03751501Z
---
Every runtime knob's parse grammar once disagreed on empty and malformed values: `YOUPIPE_NT_STORE`, `YOUPIPE_FILTER_COLLECT` and `YOUPIPE_ONPOOL_HYBRID` panicked or silently meant "level 1" on empty, while `YOUPIPE_OVERSPLIT` / `YOUPIPE_CHUNK_SLACK` / `YOUPIPE_SPIN_ROUNDS` / `YOUPIPE_YIELD_ROUNDS` silently fell back to their default on a malformed value.

Landed: `crates/youpipe/src/knob.rs` is the single grammar — unset/empty = the caller's default, malformed = panic naming the variable and its accepted forms — with one entry point per knob kind (`bool_knob`, `opt_bool_knob`, `cap_knob`, `tier_knob`, `opt_usize_knob`, `u32_knob`, `spell_knob`). Every env read in the crate routes through it, and the tuning guide states the grammar once.