# 05 — B+Tree (with latch coupling)

## Goal

Secondary indexes mapping keys → RIDs, correctly under concurrent readers/writers.

## Latch coupling (crabbing)

Hold at most two page latches on the descent path:

1. Latch child
2. Release parent

**Reads:** S-latch crabbing from root to leaf. Retry if the page we thought was root now has a parent (root split raced).

**Writes (optimistic):** S-crab to leaf, release path, X-latch leaf. If the leaf has room → insert. If split needed → fall back to exclusive path.

**Writes (exclusive / split):** X-crab from root under `rootMu`. Release an ancestor only when the child is **safe** (enough free space that a split cannot propagate through it). Unsafe ancestors stay latched until the split is installed.

`rootMu` protects the `Root` PageID so root splits don’t lose concurrent searchers.

## Invariants

1. Never hold more than parent+child during a normal crab step.
2. Latch order is always root → leaf (no upward latch acquisition) → deadlock-free with respect to page latches.
3. Unique indexes still reject duplicates under the leaf X-latch.

## Further reading

- CMU 15-445 — B+Tree concurrency / latch crabbing
- Graefe, “A Survey of B-Tree Locking Techniques”
