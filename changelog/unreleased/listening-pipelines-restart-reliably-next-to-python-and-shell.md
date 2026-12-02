---
title: Listening pipelines restart reliably next to python and shell
type: bugfix
authors:
  - zedoraps
created: 2026-12-01T17:22:39.496402Z
---

Pipelines that listen on a port, such as `from_fluent_bit`, `accept_tcp`, or `accept_http`, now restart reliably while `python` or `shell` operators run elsewhere on the node.

Previously, processes started by `python` and `shell` kept a hold on the listening ports of other pipelines. When such a pipeline restarted, for example after an update in the platform, it failed to bind its port until the node was restarted.
