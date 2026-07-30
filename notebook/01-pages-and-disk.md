# 01 — Pages and Disk Manager

## Goal

Own the `PageID ↔ file offset` mapping and move exactly `PAGE_SIZE` bytes to/from the database file. Higher layers never open the DB file themselves.

## Invariants

1. Every `ReadPage` / `WritePage` transfers exactly `PAGE_SIZE` bytes.
2. `offset = PageID * PAGE_SIZE`.
3. Never allocate, read, or write `InvalidPageID` (0) as a normal page.
4. `WritePage` is **not** durability; `Sync` (`fsync`) is.
5. After successful ops, file size is a multiple of `PAGE_SIZE`.
6. First valid allocated page id is `1`. Allocating page `N` requires file size ≥ `(N+1) * PAGE_SIZE` under the `PageID * PAGE_SIZE` addressing scheme (page-0 slot reserved).

## Design choices

- **Single DB data file** for heap/index pages; WAL will use a separate log file.
- **Append-only allocation + free-list reuse** for deallocated pages.
- **No fsync inside `WritePage`** — callers that need durability call `Sync`.
- Page 0 slot reserved for freelist / bootstrap metadata (not a typed Nebula page).
- **Typed pages** (after page 0): common 16-byte header `magic|kind|flags|pad|lsn`, then format-specific body.
  - `HEAP` — slotted records
  - `BTREE_LEAF` / `BTREE_INTERNAL` — index nodes
  - Kind is set at page init under the page latch; not a substitute for catalog ownership.

## API

```go
ReadPage(pageID, data []byte) error   // len(data) == PAGE_SIZE
WritePage(pageID, data []byte) error  // no fsync
AllocatePage() (PageID, error)
DeallocatePage(pageID PageID) error   // returns id to free list
Sync() error
Close() error
NumPages() uint32
```

## Gotchas

- Empty file + allocate page 1 → file must grow to at least `2 * PAGE_SIZE` (slots 0 and 1).
- OS `write` can return early; always loop until full page written.
- `fsync` every write destroys throughput; durability policy lives above DiskManager.
- Free-list must persist (or be rebuilt) for production — v1 stores free list in memory and persists via a simple freelist page later if needed; for Phase 1 free list is in-memory and rebuilt empty on reopen (append-only still correct; deallocated space reused only within a process lifetime until freelist persistence is added).

## Tested scenarios

- Allocate → write → read round-trip
- Reject `InvalidPageID`
- Reject wrong buffer lengths
- Sync + reopen preserves bytes
- Free list reuse after deallocate

## Further reading

- CMU 15-445 — Storage Models / Disk Manager (BusTub P0)
- Petrov — storage hierarchy, pages
