---
id: stream-term-visit-amortization
description: Sharded terminal claim pays a ~700 ns per-visit preamble amortized over the shard depth only (8 items at 32 workers)
status: done
priority: 1
type: task
created_at: 2026-12-09T11:59:04.97652857Z
updated_at: 2026-12-09T12:50:00.000000000Z
done_at: 2026-12-09T12:50:00.000000000Z
---
100K `sharded_term/single_unordered_cheap` re-attribution (docs/src/dev/benchmarks/attribution.md, ce4a5d7): the collector's `MpscReceiver::try_recv_batch` is 80-81 % of the wall at 0.252 calls/item, half of them the 0-claim that ends the per-shard loop; the same draw's 2-worker pin reads 21.9 ns/item vs 115.5 at 32 workers because two 128-slot shards amortize the visit over the 64-item claim cap. The shard-depth tiers (Slots(16)/ClaimCap(64)) cannot recover it (falsified: deeper shards hand one racing producer a run the pass walks past). Reopening needs either a cheaper visit -- a contiguous-run claim protocol for a single-producer shard ring (fork-side: no stamp walk, or a batch SPSC flavor; the existing spsc flavor has no batch op) -- or fewer visits, which is the worker-grant question in `stream-division-delivery-cap`. Gate on the 100K `sharded_term` rows with the same-binary replay interleave plus the `workers2`/`multi2` controls. Do not retry a depth tier or a seq-less slot (both closed).

## 2026-12-09 resolution: falsified, no code written

The ~700 ns per-visit preamble is NOT the stamp walk. `ShardSet::drain_pass_batched` calls the youpipe wrapper, and `ChannelShared::try_recv_batch` is one ring claim **plus `senders.fire_n(n)`** -- the wake the claim owes the shard's parked producer -- inside the same probe, so the 80-81 %-of-wall reading spans the unpark.

`perf record -F 4000 -g` on `sharded_term/single_unordered_cheap/100000/sharded` (`--no-ab`, `taskset -c 1-31`), per frame group on the collector thread (shares of its cycles; nested frames, ~10 % unresolved `[k]`): `Thread::unpark` -> `futex_wake` + syscall glue 15-16 %, kernel wakeup (`wake_up_q`/`try_to_wake_up`/`ttwu_queue_wakelist`/`select_task_rq_fair`/`futex_wake_mark`) 14-18 %, `RegistryMulti::_fire_n` 2.4 %, ring walk (`pop_batch` + the ONE cursor store) **1.5 %**, drain harness ~6 %. Process-wide `perf stat` (6.4 M items): 1.71 M futex syscalls = 0.267/item (one wake + one wait per 8-item visit) and 3.59 s system time of 6.45 s CPU.

Both reopening branches are closed:

- **(a) stamp-free contiguous-run claim**: unsound on the ring it targets. `array_queue_mpsc::_try_push` CASes the `sender` cursor *before* writing value + Release stamp, so the cursor publishes claims, not publications, and the stamp is the only readiness signal (`pop_batch` stops on an unpublished slot for exactly that window; `pop`/`_read` spins on it). Adding the arm means changing the claim/publish protocol. The sound shape is the SPSC ring (value write, then one packed-cursor store = the publication), which has no batch op and cannot be wired into the shards cheaply: it needs fork-side `pop_batch`/`try_push_batch` + the loom gate the MPMC/MPSC twins carry, and the shards migrated off `mpsc::Array`, which the spawn path cannot express (`SendItem: Clone` is load-bearing, `spsc` senders are deliberately `!Clone`; the ring cache is flavor-keyed).
- **(b) the payoff**: even a stamp-free claim recovers <=1.5 % of the collector thread, well under 1 ns/item of the 115.5 ns/item cell -- the visit's cost is the owed unpark, which no claim protocol can remove.

Readings, table and reproduce commands in docs/src/dev/benchmarks/attribution.md "The visit cost is the owed producer wake (2026-12-09)"; falsification entry in docs/src/dev/dead-ends.md. The visit count stays the only lever and is the division decision that closed `stream-division-delivery-cap`. Reopening needs a changed park/wake protocol at the shard boundary (or a batch API that removes the per-visit unpark, e.g. one wake covering several shards), not a cheaper claim.
