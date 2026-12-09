---
id: guide-snippets-compile
description: "Guide and README code blocks are hand-verified only: add a snippet extraction test that compiles the docs/src fences"
status: done
priority: 1
type: task
tags: [docs, testing]
created_at: 2026-12-09T03:48:59.466904418Z
updated_at: 2026-12-09T04:09:36.221538871Z
done_at: 2026-12-09T04:09:36.221538871Z
---
The book's Rust snippets under `docs/src/guide/*.md` and `README.md` were plain mdbook fences — nothing compiled them, so a snippet could rot silently (an audit hand-copied every fence into a throwaway test to find the `TokioPool::build_default()?` and `num_cpus` breakage).

Landed: `crates/youpipe/build.rs` extracts every `rust` fence (hidden `# ` lines unwrapped) into `$OUT_DIR/guide_snippets.rs`, one compile-only module per fence with the helpers the snippets call without defining; `tests/guide_snippets.rs` includes it, so any `cargo nextest run` compiles all of them (`tokio-runtime`-gated, empty in a packaged build without `docs/`). Illustrative pseudo-code opts out with any other info string (`rust,ignore`, `text`).