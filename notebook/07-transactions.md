# 07 — Transactions and Locking

## Goal

Atomicity + isolation via strict 2PL, WAL, and **runtime undo on ABORT**.

## Invariants

1. Locks held until commit/abort (strict 2PL).
2. Deadlock detection via wait-for graph; lock wait timeout as backstop.
3. **ABORT** walks the txn’s `PrevLSN` undo chain (`recovery.UndoTxnFrom`) and writes CLRs before the Abort record.
4. Relation locks (`LockRelation`) protect table-level access; catalog DDL takes exclusive locks on all system relations.

## Design choices

- Row locks keyed by `(table, PageID, SlotID)`.
- Relation locks use sentinel `(InvalidPageID, 0xFFFF)`.
- Auto-commit wraps single statements without explicit `BEGIN`.

## Gaps closed

- Runtime abort undo (not only crash recovery undo)
- Index maintenance on UPDATE/DELETE (delete old key, insert new)

## Further reading

- CMU 15-445 — Concurrency Control
- ARIES undo / CLR rules
