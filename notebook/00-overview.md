# 00 — Overview

## Goal

Build NebulaStore: a single-node, production-grade SQL RDBMS in Go with real durability, concurrency, and recovery semantics.

## Layer cake

```
Routing / server (v1: local REPL; multi-node later)
  → Lexer / Parser
  → Binder (names → catalog objects)
  → Planner / Optimizer
  → Executor (Volcano iterators)
  → Transaction manager + Lock manager
  → WAL / Log manager + Recovery (ARIES)
  → Catalog
  → Table heap + B+Tree indexes
  → Buffer pool manager
  → Disk manager
  → OS files + device
```

## Production-grade bar

- True ACID under strict 2PL
- WAL with steal/no-force done correctly; full ARIES (Analysis / Redo / Undo)
- Crash safety proven with process-kill style tests
- Index + heap remain consistent across crashes and aborts
- No “make durable later” TODOs on mutating paths once WAL exists

Out of core v1 (does not weaken the core): multi-node, replication, full SQL standard.

## Foundational types (`internal/common`)

| Type / const | Meaning |
|--------------|---------|
| `PAGE_SIZE = 4096` | Unit of I/O and buffer frames |
| `PageID uint32` | Logical page address; `offset = PageID * PAGE_SIZE` |
| `InvalidPageID = 0` | Sentinel; never a normal data page |
| `FrameID` | Buffer-pool frame slot (internal only) |
| `LSN` | Log sequence number (WAL logical clock) |
| `TxnID` | Transaction id |
| `RID` | `(PageID, SlotID)` physical row address |

## Further reading

- CMU 15-445/645 — course overview & storage lectures
- Alex Petrov, *Database Internals* — Parts I–II
