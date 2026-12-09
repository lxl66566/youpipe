---
id: env-knob-grammar
description: YOUPIPE_* knobs disagree on the empty-value and malformed-value grammar; unify the parser or document each grammar
status: open
priority: 2
type: task
tags: [docs, config]
created_at: 2026-12-09T03:49:07.275015615Z
updated_at: 2026-12-09T03:49:07.275015615Z
---
Every data-plane knob reads an empty value as unset (`Ok(v) if v == "1" || v.is_empty()`), but `YOUPIPE_NT_STORE`, `YOUPIPE_FILTER_COLLECT` and `YOUPIPE_ONPOOL_HYBRID` do not: an empty value panics on the first two and silently means "level 1" on the third. The scheduling knobs `YOUPIPE_OVERSPLIT` / `YOUPIPE_CHUNK_SLACK` (and `YOUPIPE_SPIN_ROUNDS` / `YOUPIPE_YIELD_ROUNDS`) silently fall back to their default on a malformed value where the data-plane knobs panic with the grammar in the message.

Current state: no shared parser; each `get_or_init` closure spells its own grammar.
Next slice: one `parse_knob` helper on an enum of knob kinds (bool / bool-or-absent / cap / slot tier / decimal), then re-read the tuning table against it.