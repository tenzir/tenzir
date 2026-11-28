---
title: Busy NATS connections no longer slow down other pipelines
type: bugfix
authors:
  - jachris
created: 2026-11-27T14:12:09.91616Z
---

A busy `from_nats` or `to_nats` connection no longer delays the network traffic of pipelines on the same node that do not use NATS. This also fixes a race when opening or closing NATS connections that could crash the node in rare cases.
