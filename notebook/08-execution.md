# 08 — Execution (Volcano)

## Goal

Execute plans as composable iterators: `Init` / `Next` / `Close`.

## Invariants

1. `Next` returns `(nil, nil)` at end of stream.
2. Parent operators pull from children (demand-driven).
3. Filters may be pushed into scans.

## Design choices

- Operators: `SeqScan`, `IndexScan`, `Projection`, `Limit`, `NestedLoopJoin`.
- Engine currently inlines many SQL paths and uses these operators as the formal Volcano layer for joins/projection composition going forward.

## Further reading

- Volcano paper (Graefe)
- CMU 15-445 — Query Execution
