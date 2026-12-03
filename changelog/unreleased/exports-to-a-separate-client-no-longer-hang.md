---
title: Exports to a separate client no longer hang
type: bugfix
authors:
  - tobim
created: 2026-12-03T16:30:00.000000Z
---

Pipelines such as `tenzir 'export | head 1'` that run in a separate client process no longer hang without results. When a batch of stored events contained a field without a value in any of its events, the node failed to encode the batch for the client and dropped it, so the client waited forever. The same failure made `write_bitz` stop with `invalid Bitz union alternative count`.
