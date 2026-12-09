---
id: parking-lot-013-revisit
description: "parking_lot 0.13 regresses the fence/cancel park-unpark path (early-release unlock, no fairness); held at 0.12.5, revisit on an upstream anti-convoy option"
status: open
priority: 2
type: task
tags: [deps, parking-lot, pool, bench]
created_at: 2026-12-09T17:40:00.000000000Z
updated_at: 2026-12-09T17:40:00.000000000Z
---
The 0.11.0 dependency round tried parking_lot 0.12.5 → 0.13.0. Replay-interleaved attribution confirmed 0.13 regresses the sync_fuse cancel/fence family (up to +246 % on `fence_pair_cpu/100000/split`), and the whole-graph pin-back control erased every flagged id. Mechanism: 0.13's `unlock_inner` publishes the lock µs before the waiter's futex WAKE and eventual fairness (TOKEN_HANDOFF) is removed, so every wake is a re-CAS race; a lost handoff adds a full park/wake syscall pair. youpipe-sys wraps `parking_lot::{Mutex, Condvar}` for the pool's park/unpark paths, and the crossfire waker registry imports parking_lot directly — both must move together (verify with `cargo tree --workspace -i parking_lot`).

Reopen conditions: upstream (Amanieu/parking_lot) restores a handoff/fairness-preserving unlock, or grows an opt-in anti-convoy mode (e.g. `unlock_fair` semantics on plain `unlock`). File the upstream issue with the attribution table when acting on this. The A/B, the mechanism and the pin decision are recorded in [benchmarks/attribution.md](../../../docs/src/dev/benchmarks/attribution.md) "v0.10.0 → v0.11.0 release regression check"; `crates/youpipe-sys/Cargo.toml` carries the in-tree reason.
