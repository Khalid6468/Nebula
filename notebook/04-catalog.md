# 04 — Catalog (WAL-protected system tables)

## Goal

Track relations, attributes, and indexes in **system heaps** that participate in WAL — not a side JSON file.

## System relations

| Relation | OID | Purpose |
|----------|-----|---------|
| `nebula_class` | 1 | relation oid, name, first_page, kind |
| `nebula_attribute` | 2 | table_oid, attnum, name, type, typelen |
| `nebula_index` | 3 | index oid, name, table_oid, column, root_page, unique |

Bootstrap metadata (class/attr/index first pages + `nextOID`) lives in **page 0 bytes [2048, …)** beside the freelist region `[0, 2048)`.

## Invariants

1. Catalog DDL mutates system heaps under **exclusive relation locks** on all three system tables.
2. Catalog DML is WAL-logged (`RecInsert` / `RecDelete` / `RecUpdate`) like user data.
3. In-memory cache is a read-through view; mutations update heaps first.
4. System tables cannot be dropped.

## Concurrency

- `LockCatalogShared` for binder lookups during user queries (via relation locks when needed).
- `LockCatalogExclusive` for CREATE/DROP TABLE/INDEX.
- User table access uses `LockRelation` + row locks.

## Gotchas

- Freelist and bootstrap share page 0 — freelist must not overwrite bytes ≥ 2048.
- Bootstrap itself on first open is flushed with `FlushAll` + header sync before serving traffic.

## Further reading

- PostgreSQL system catalogs
- CMU 15-445 — catalog / metadata
