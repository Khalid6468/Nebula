# 10 — Ops and Durability

## Goal

Run NebulaStore as a usable process and verify durability across reopen / crash-style recovery.

## How to run

```bash
go test ./...
go run ./cmd/nebulasql --data ./data
```

## Crash drill (manual)

1. Start REPL, `CREATE TABLE`, `INSERT`, `COMMIT`.
2. Kill the process (`Ctrl+C` after commit is clean; for hard crash use `kill -9` on a long-running server holding open txns).
3. Reopen — recovery replays WAL; committed data must remain.

## Design choices

- Data dir contains `nebulastore.db`, `nebulastore.wal` (catalog lives inside the DB as system heaps).
- Buffer pool flush on clean shutdown.

## Performance knobs to revisit with you

1. **Group commit** — batch fsync across committing txns (huge commit TPS win).
2. **LRU-K vs Clock** — if working set has scan pollution.
3. **WAL buffering / segment rotation** — long-running deployments.

## Further reading

- Postgres `fsync` / `synchronous_commit` docs (conceptual parallel)
