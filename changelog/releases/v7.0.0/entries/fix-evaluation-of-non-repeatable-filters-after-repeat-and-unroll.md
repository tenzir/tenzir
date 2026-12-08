---
title: Fix evaluation of non-repeatable filters after repeat and unroll
type: bugfix
authors:
  - mavam
created: 2026-11-28T15:34:56.860805Z
---

Filters with non-repeatable expressions after `repeat` or `unroll` now stay
behind the operator and evaluate once per output event instead of once per
input event.

Previously, predicates such as `where random() < 0.5` were pushed ahead of
`repeat`, causing all copies produced from a single input event to be kept or
dropped together:

```tql
from {x: 1}
repeat 20000
where random() < 0.5
summarize n=count()
```

In addition, `unroll` now checks expression duplicability explicitly rather
than relying only on infallibility (which missed expressions such as `move`),
and predicates behind `repeat 0` and infinite `repeat` stay behind `repeat` so
dropped or infinitely replayed inputs keep their expected behavior.
