//! Compiles every Rust fence in the user-facing docs: `docs/src/guide/*.md`
//! and `README.md`.
//!
//! The snippets are the manual's only executable form and were hand-verified
//! only — an audit hand-copied each fence into a throwaway test to find a stale
//! `TokioPool::build_default()?` and a removed `num_cpus`. `build.rs` extracts
//! them into `$OUT_DIR/guide_snippets.rs` (one function per fence, skipping
//! fences whose info string is not plain `rust`, e.g. ```` ```rust,ignore ````),
//! and this target only has to include it: compile-only, nothing runs a
//! pipeline.

// The fences document the default (tokio) configuration: `.stage_async` and
// `GraphBuilder::node_async` only exist with the backend feature.
#![cfg(feature = "tokio-runtime")]

include!(concat!(env!("OUT_DIR"), "/guide_snippets.rs"));
