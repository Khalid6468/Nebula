# 09 — SQL Parse / Bind / Plan

## Goal

Turn SQL text into an executable physical plan through a real query pipeline:

```
SQL text → Parser (AST / query tree) → Binder → Planner → Executor
```

## Parser

Produces a **query tree** (`parser.Node`), not a flat bag of strings:

- Statements: `CreateTableStmt`, `InsertStmt`, `SelectStmt`, …
- Expressions: `ColumnRef`, `Literal`, `BinaryExpr`, `CastExpr`

## Binder

Walks the tree against the catalog:

1. Resolve table/column **names → OIDs / column indices**
2. Type-check expressions (WHERE must be boolean)
3. Insert **implicit casts** (e.g. string literal → INT for `id = '1'`)
4. Reject unknown names / arity mismatches

Output: `binder.BoundStatement` + `BoundExpr` with `Eval`.

## Planner

Consumes the **bound** tree only:

- Equality `col = const` + matching index → `PlanIndexScan`
- Otherwise → `PlanSeqScan`
- DDL/DML map 1:1 to plan kinds

## Invariants

1. Executor never sees unresolved names.
2. Planner never reparses SQL or re-looks up types from raw strings.
3. Catalog locks protect concurrent DDL vs DML on metadata.

## Further reading

- Postgres parser/analyzer/planner stages
- CMU 15-445 — Query Optimization (intro)
