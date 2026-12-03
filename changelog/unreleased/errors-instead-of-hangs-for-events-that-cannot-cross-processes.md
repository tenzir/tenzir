---
title: Errors instead of hangs for events that cannot cross processes
type: bugfix
authors:
  - tobim
created: 2026-12-03T17:00:00.000000Z
---

When a batch of events failed to encode or decode on its way between a client process and a node, for example for `tenzir 'export | head 1'` or a pipeline that ends in `import`, the batch was dropped silently and the pipeline waited forever. The pipeline now fails with the error `failed to encode events` or `failed to decode events`, and a note with the reason.
