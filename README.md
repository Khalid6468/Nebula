# NebulaStore

A from-scratch, single-node, production-grade SQL RDBMS in Go.

NebulaStore is a learning-and-building project aimed at real engine semantics: fixed-size pages, buffer pool, heap + B+Tree, WAL with ARIES recovery, strict 2PL transactions, and a SQL execution path — not a toy demo.

## Architecture

```
SQL client / REPL
    → Parser → Binder → Planner → Executor
    → Transactions (2PL) + WAL
    → Catalog / Table Heap / B+Tree
    → Buffer Pool
    → Disk Manager
    → OS files
```

## Status (phases)

| Phase | Component              | Status    |
|-------|------------------------|-----------|
| 0     | Scaffold + notebook    | done      |
| 1     | Disk Manager           | done      |
| 2     | Buffer Pool            | done      |
| 3     | Slotted pages + Heap   | done      |
| 4     | Catalog                | done      |
| 5     | B+Tree                 | done      |
| 6     | WAL + ARIES            | done      |
| 7     | Transactions + 2PL     | done      |
| 8     | Volcano executor       | done      |
| 9     | SQL parse/bind/plan    | done      |
| 10    | REPL + durability path | done      |

## Quick start

```bash
go test ./...
go run ./cmd/nebulasql --data ./data
```

`--data` is a **server data root**. Default DB is `defaultdb`. Example:

```sql
CREATE DATABASE appdb;
USE appdb;
CREATE TABLE users (id INT, name VARCHAR(64));
SHOW TABLES;
SELECT * FROM nebula_class;
SHOW DATABASES;
```

## Notebook

Living study notes live under [`notebook/`](notebook/). Read [`notebook/README.md`](notebook/README.md) first.

## Design defaults (performance-relevant)

- **Page size:** 4 KiB (`common.PAGE_SIZE`)
- **Buffer replacement:** Clock (not LRU-K — see notebook 02)
- **Commit durability:** group-committed WAL fsync
- **Concurrency:** strict 2PL + B+Tree latch crabbing
- **Catalog:** WAL-protected system heaps
- **Query pipeline:** Parse (AST) → Bind → Plan → Execute
- **Page allocation:** append-only + free-list reuse

## Module

```
github.com/Khalid6468/nebulastore
```
