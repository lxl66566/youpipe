---
id: parking-lot-013-revisit
description: "the 0.13 fence/cancel regression claim failed a controlled same-session A/B (drift artifact); pin lifted to 0.13 the same day"
status: done
priority: 2
type: task
tags: [deps, parking-lot, pool, bench]
created_at: 2026-12-09T17:40:00.000000000Z
updated_at: 2026-12-10T04:00:00.000000000Z
---
RESOLVED AS INVALID (2026-12-10): the +246 %/+31 %/+11 % fence/cancel readings did not survive a controlled same-session A/B — same tree, two bench binaries differing only in the parking_lot version (verified via embedded source paths), alternating `--no-resume`/`--rerun` draws: `fence_pair_cpu/100000/split` 0.12.5 = 5.98–6.08 ms vs 0.13 = 5.84–6.15 ms (delta −2.4 %…+2.5 %, sign unstable), `cancel_quad_cpu/100000` merged 0.13 *faster* by 5.9 %, split flat. Every cached tourbillon run of the id across all sessions reads 5.94–6.51 ms — a 3.5× reading never existed in the history; the campaign table was cross-session loaded-mode drift, the same artifact class the session had diagnosed for the broad flags. The pin-back "controls" were drift reads too. Do not file the drafted upstream issue as-is.

What survives at mechanism level (synthetic minimal repro, `/tmp/pl-repro` shape preserved in the report): 0.13's early-release unlock plus removed TOKEN_HANDOFF costs +30…48 % wall (+11 % futex syscalls) in a 2-party condvar handoff under CAS bargers, and wins 27× (multi-waiter notify_all) / 44× (saturated single-mutex hub) elsewhere. youpipe's bench shapes sit in neither pathological regime: measured effect ≈ 0 (±2.5 %).

Resolution (same day): pin lifted — `youpipe-sys` moved to `parking_lot = "0.13"` and the whole graph resolves 0.13.0 (crossfire rides along; `cargo tree --workspace -i parking_lot` verified). Fast gates (nextest --all-features 507/507, doctest, clippy --all-features --all-targets -D warnings, both example check profiles) and the miri gate re-ran green on the bumped tree. The unpin needs no same-session A/B first: the controlled A/B (fresh draws, versions verified in-binary) had already read flat-to-improved on the previously flagged ids.
