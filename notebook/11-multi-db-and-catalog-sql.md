# 11 — Multi-database and catalog SQL

## Goal

Support multiple databases under one data root, and make metadata introspectable.

## Layout

```text
<data-root>/
  defaultdb/
    nebulastore.db
    nebulastore.wal
  appdb/
    ...
```

`--data` for the REPL/server is the **root**, not a single DB file directory.

Default database on first open: `defaultdb`.

## SQL surface

| Command | Meaning |
|---------|---------|
| `CREATE DATABASE name` | Create dir + bootstrap empty catalog |
| `DROP DATABASE name` | Remove dir (not allowed if currently `USE`d) |
| `USE name` | Switch session database |
| `SHOW DATABASES` | List DBs; marks `(current)` |
| `SHOW TABLES` | User tables in current DB |
| `SHOW TABLES ALL` | User + system (`nebula_*`) |
| `SHOW INDEXES [FROM t]` | Index metadata |
| `SELECT ... FROM nebula_class / nebula_attribute / nebula_index` | Read-only catalog SQL |

## Invariants

1. System catalogs are **readable** via SQL, **not writable** (`INSERT`/`UPDATE`/`DELETE`/`DROP` rejected).
2. `USE` is refused while a user transaction is open.
3. Database names: `[a-zA-Z_][a-zA-Z0-9_]*`.
4. Table names may not use the reserved `nebula_` prefix.

## Further reading

- Postgres: databases vs schemas; `pg_catalog`
- MySQL: `SHOW DATABASES` / `information_schema`
