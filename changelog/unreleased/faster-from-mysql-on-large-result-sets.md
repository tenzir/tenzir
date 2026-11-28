---
title: Faster from_mysql on large result sets
type: bugfix
authors:
  - jachris
created: 2026-11-27T14:23:47.124058Z
---

Reading large result sets with `from_mysql` is now faster. While such a query runs, other pipelines on the same node also see less delay in their network traffic.
