---
title: Capturing with from_nic no longer slows down other pipelines
type: bugfix
authors:
  - jachris
created: 2026-11-27T14:15:18.75607Z
---

Capturing packets with `from_nic` on a busy interface no longer delays the network traffic of other pipelines on the same node. Previously, connections of operators such as `accept_tcp` or `from_http` could respond noticeably slower while a capture was running.
