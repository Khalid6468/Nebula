# 02 — Buffer Pool

## Goal

Cache disk pages in a fixed set of in-memory frames. Provide pin/unpin, dirty tracking, and eviction via Clock replacement.

## Invariants

1. A pinned page (`PinCount > 0`) is never evicted.
2. Evicting a dirty page writes it to disk first (and obeys WAL flush guard when set).
3. `FetchPage` / `NewPage` return a page with `PinCount >= 1`.
4. FrameIDs never leak outside the buffer package.
5. Pool size is fixed at construction; thrashing is possible if the working set exceeds pool size.

## Design choices

- **Clock (second-chance)** replacer — cheap O(1) approximation of LRU; excellent default.
- **FlushGuard callback** — WAL rule before dirty writeback.
- Page-level RW latches for B+Tree crabbing.

## Clock vs LRU-K (why we are not implementing LRU-K)

| | Clock | LRU-K |
|--|-------|-------|
| Idea | Circular hand; clear ref bit on first pass, evict on second | Keep K recent access timestamps; evict by oldest K-th access |
| Cost | Tiny metadata (1 bit/frame) | More memory + bookkeeping |
| Strength | Simple, fast, good enough for most OLTP | Resists sequential-scan pollution better |
| Weakness | Can be approximate under weird access patterns | Overkill until Clock is proven insufficient |

We already use **Clock**. LRU-K was only ever mentioned as an optional later upgrade if scans thrash the pool — **not** a required piece of a production engine. Postgres historically used clock-sweep variants for shared buffers for the same reason: low overhead, good practical behavior.

## Gotchas

- Forgetting to unpin leaks frames until `ErrNoFrame`.
- Dirty bit is sticky until flush.

## Tested scenarios

- New → unpin dirty → evict via third page → fetch restores bytes
- All frames pinned → `NewPage` returns `ErrNoFrame`
- Clock skips pinned frames

## Further reading

- CMU 15-445 — Buffer Pools
- Petrov — caching / buffer management
