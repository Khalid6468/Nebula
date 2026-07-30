# 06 — WAL and ARIES Recovery

## Goal

Durable commits and crash restart via Analysis / Redo / Undo.

## Invariants

1. WAL rule via `FlushGuard` before dirty page writeback.
2. Per-txn undo chain through `PrevLSN`.
3. Commit durability uses **group commit** (batched fsync), still covering each commit LSN.
4. Redo skips if `pageLSN >= rec.LSN`.
5. Undo writes CLRs.
6. Checkpoint records encode a DPT; Analysis sets redo start from DPT min LSN when present.

## Group commit

Concurrent `Flush(lsn)` waiters share one `fsync`:

1. Waiter enqueues `(wantLSN, doneCh)`
2. First waiter is leader; sleeps a short window (~1ms) to gather peers
3. Leader write+fsync through `max(wantLSN)`, wakes the cohort

Why: `fsync` dominates commit latency. Fifty commits in the same window → one fsync, not fifty.

## Catalog durability

System catalog heaps are logged like user heaps.

## Further reading

- ARIES (Mohan et al.)
- CMU 15-445 — Logging & Recovery
- Group commit / `synchronous_commit` discussions in Postgres
