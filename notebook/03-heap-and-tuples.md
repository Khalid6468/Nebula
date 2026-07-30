# 03 — Heap and Tuples

## Goal

Store variable-length rows in slotted pages; address them with stable `RID=(PageID,SlotID)`.

## Invariants

1. Tuple bytes live in slotted pages; indexes never store raw row bytes as primary location.
2. Deleted slots are tombstoned (`length=0xFFFF`) and reusable.
3. Heap pages reserve the last 4 bytes for a next-page pointer; `freeEnd` starts at `PAGE_SIZE-4`.
4. Serialize/deserialize is schema-driven (Int64, Bool, Varchar).

## Design choices

- Slotted page over packed page for variable-length updates.
- Unordered heap + secondary B+Tree (later) rather than clustered index for v1.
- In-place update when new size ≤ old; otherwise delete+insert (RID may change).

## Gotchas

- Growing updates can invalidate RIDs stored in secondary indexes — index maintenance must follow.
- Forgetting heap trailer reservation lets tuples overwrite the next-page link.

## Further reading

- CMU 15-445 — Storage models / slotted pages
- Petrov — page layouts
