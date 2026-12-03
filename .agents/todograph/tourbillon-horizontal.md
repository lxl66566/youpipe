---
id: tourbillon-horizontal
description: Decide whether the custom horizontal cross-library harness (1281-line rounds/JSON exporter) should stay outside tourbillon
status: done
priority: 2
type: task
created_at: 2026-12-02T19:36:20.611563688Z
updated_at: 2026-12-03T19:29:23.209502494Z
done_at: 2026-12-03T19:29:23.209502494Z
---
`crates/youpipe/benches/horizontal/unix.rs` keeps its own rounds loop, JSON export and `perf/plot-horizontal.py` contract; it is not criterion either, so the tourbillon migration left it untouched. Options: keep it (its multi-library table is not an A/B shape), or re-express the cross-library rows as solo benches and let tourbillon own the sampling while a small exporter maps the JSON schema.

Decide before touching it: the plot pipeline consumes `perf/horizontal/results.json`, and the harness deliberately rotates libraries within a round to cancel drift.

## 2026-12-03 decision

Stay outside tourbillon. 0.4.0 adds tag filters, `--track-env`, drift metrics and an extended JSON document, but no multi-library rotation: a tourbillon row is one body, and the cross-library table needs every library measured per round in rotating order, with the `perf/horizontal/results.json` plot contract. Re-express only if the plot pipeline is retired or tourbillon grows multi-arm rotation.