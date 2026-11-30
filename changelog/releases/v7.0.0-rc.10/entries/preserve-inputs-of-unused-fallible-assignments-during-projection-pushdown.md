---
title: Preserve inputs of unused fallible assignments during projection pushdown
type: bugfix
authors:
  - mavam
created: 2026-11-28T13:55:13.454345Z
---

Projection pushdown now keeps input fields referenced by unused assignments
whose right-hand side may fail at runtime.

Previously, selecting away an assigned field could drop columns that the
assignment still read, causing conditional expressions to take a different
branch or fail differently than without projection pushdown:

```tql
from_file "events.parquet" { read_parquet }
set unused = "s".slice(stride=-1) if hidden? == null
select id
```

Because the assignment still executes, `hidden` is now retained in the
projection pushed to the source.
