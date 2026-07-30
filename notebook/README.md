# NebulaStore Notebook

Living reference notes written as each subsystem is built.

## How to use

Each topic file follows:

- **Goal** — problem this subsystem solves
- **Invariants** — must always be true
- **Design choices** — what we picked and why
- **Gotchas** — traps and bugs worth remembering
- **Tested scenarios** — what tests prove
- **Further reading** — CMU 15-445 / Petrov / papers

## Index

| File | Topic |
|------|-------|
| [00-overview.md](00-overview.md) | System picture and production bar |
| [01-pages-and-disk.md](01-pages-and-disk.md) | Pages, DiskManager, fsync |
| [02-buffer-pool.md](02-buffer-pool.md) | Buffer pool, pin/unpin, Clock |
| [03-heap-and-tuples.md](03-heap-and-tuples.md) | Slotted pages, RIDs, heap |
| [04-catalog.md](04-catalog.md) | Schemas and system catalog |
| [05-btree.md](05-btree.md) | B+Tree indexes |
| [06-wal-recovery.md](06-wal-recovery.md) | WAL and ARIES |
| [07-transactions.md](07-transactions.md) | Txns, locks, deadlock |
| [08-execution.md](08-execution.md) | Volcano executor |
| [09-sql-and-planning.md](09-sql-and-planning.md) | Parse, bind, plan |
| [10-ops-and-durability.md](10-ops-and-durability.md) | REPL, crash drills |
| [11-multi-db-and-catalog-sql.md](11-multi-db-and-catalog-sql.md) | Multi-DB + catalog SQL |
| [12-observability.md](12-observability.md) | Trace, stats, EXPLAIN |

## Rule

If a component cannot be explained from its notebook page alone, the notes are not done.
