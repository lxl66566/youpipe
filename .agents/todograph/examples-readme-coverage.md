---
id: examples-readme-coverage
description: examples/README.md lists 12 of 14 examples and 6 of 13 benches; state the didactic subset or enumerate the rest
status: done
priority: 3
type: task
tags: [docs]
created_at: 2026-12-09T03:49:07.277770456Z
updated_at: 2026-12-09T08:34:29.069978237Z
done_at: 2026-12-09T08:34:29.069978237Z
---
`crates/youpipe/examples/README.md` claims to index the examples, but `zstd_shape` and `keep_warm_idle_burn` appear in neither the use-case table nor the detailed notes, and its bench table names 6 of the 13 `[[bench]]` targets (missing `sync_fuse`, `sharded_term`, `sharded_term_async`, `expand`, `pool_reuse`, `horizontal`, `graph_shapes`).

Current state: two partial tables with no "the rest is measurement tooling" caveat.
Next slice: add the missing rows or one sentence scoping both tables.
