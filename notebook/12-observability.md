# 12 — Fine-Grain Observability

## Goal

Make the engine inspectable from SQL: counters for cheap aggregates, a session
trace ring for ordered timelines, and `EXPLAIN` / `EXPLAIN ANALYZE` for plans.

## Surfaces

```sql
SET trace_level = OFF | LOGICAL | STORAGE | ALL;
SHOW TRACE;
SHOW TRACE CLEAR;
SHOW STATS;

EXPLAIN SELECT ...;
EXPLAIN ANALYZE SELECT ...;
```

REPL helpers:

```text
.trace on          -- STORAGE
.trace off
.trace all
```

Prompt shows `trace=STORAGE` when enabled.

## Trace levels

| Level | Emits |
|-------|--------|
| OFF | Counters only |
| LOGICAL | parse/bind/plan/exec, txn begin/commit/abort |
| STORAGE | + disk, BPM, B+Tree crab/split |
| ALL | + locks, WAL append/flush/group-commit, latches |

## Structure dumps (live state)

Trace answers “what happened.” These answer “what does it look like *now*?”

```sql
SHOW BUFFER POOL;       -- frames: page_id, pin, dirty, lsn, clock bits
SHOW PAGE TABLE;        -- page_id → frame_id
SHOW TRANSACTIONS;      -- active txn table
SHOW LOCKS;             -- granted locks + waiting queues
SHOW PAGE 4;            -- slotted header + slot array + record hex
SHOW PAGE 4 SLOT 0;     -- one RID: offset/length/hex
SHOW BTREE idx_t_id;    -- full index: nodes, keys → rid/child
SHOW BTREE idx_t_id PAGE 7;  -- one B+Tree page
SHOW WAL STATUS;            -- next_lsn, flushed_lsn, buffer, group-commit waiters
SHOW WAL;                   -- all log records
SHOW WAL LIMIT 20;          -- last N records
SHOW CHECKPOINT;            -- latest checkpoint + DPT + live dirty pages
```

`SHOW PAGE` prefers the **buffer** copy (so you see dirty in-memory state), otherwise reads **disk**.
`SHOW BTREE` walks from the catalog root with latch-free peek/fetch and pretty-prints encoded keys (INT/BOOL/VARCHAR).
`SHOW WAL` peeks durable + unflushed buffer without forcing a flush. `SHOW CHECKPOINT` shows the last `CHECKPOINT` record's dirty-page table and the buffer pool's current dirty pages (`live_dpt`).

## How to read a trace


### Insert (STORAGE)

```sql
SET trace_level = STORAGE;
SHOW TRACE CLEAR;
INSERT INTO t VALUES (1, 'a');
SHOW TRACE;
```

Look for: `bpm.new` / `bpm.fetch_miss` → `disk.read` or `disk.alloc` → `bpm.unpin`.
That is pin → I/O → unpin for the heap page.

### Index lookup (STORAGE)

```sql
CREATE INDEX idx ON t (id);
SHOW TRACE CLEAR;
SELECT * FROM t WHERE id = 1;
SHOW TRACE;
```

Expect `btree.crab_step` walking root→leaf, plus BPM hits/misses for index pages
and the heap RID fetch.

### Abort / locks (ALL)

```sql
SET trace_level = ALL;
BEGIN;
-- conflicting lock from another session...
SHOW TRACE;  -- look for lock.wait / lock.deadlock / txn.abort
```

### Group commit (ALL)

Under concurrent commits, `wal.group_commit` carries `cohort=K` — how many
waiters rode one fsync.

## Counters (`SHOW STATS`)

Always-on atomic counters (`bpm_hits`, `disk_reads`, `wal_flushes`,
`lock_waits`, …). Use them when you care about volume, not order.

`EXPLAIN ANALYZE` prints stmt-scoped deltas for the interesting subset.

## Invariants

1. Tracing is session-scoped; OFF must not allocate ring events.
2. Counters keep running at every level.
3. `SHOW TRACE CLEAR` does not reset counters.
4. Hot paths check `Enabled(kind)` before building events.

## Design choices

- SQL/REPL first (no Prometheus in v1).
- `observe.Publisher` passed into disk/BPM/WAL/txn to avoid import cycles.
- One shared `*observe.Session` on `Server` across `USE` databases.

## Gotchas

- Recovery / catalog bootstrap also increments counters when opening a DB.
- `SHOW TRACE` after a long session can be noisy — clear between experiments.
- `EXPLAIN` does not run the query; `EXPLAIN ANALYZE` does (and commits auto-txns).

## Tested scenarios

- Golden: `SET STORAGE` + `INSERT`/`SELECT` assert expected event kinds.
- `EXPLAIN` / `EXPLAIN ANALYZE` plan text + timing.
- Level OFF leaves the ring empty while counters still move.

## Further reading

- CMU 15-445 buffer pool / latch crabbing lectures
- PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` as a UX inspiration
