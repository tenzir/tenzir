---
title: Waiting from_kafka pipelines no longer slow down others
type: bugfix
authors:
  - jachris
created: 2026-11-26T18:08:30.36214Z
---

A `from_kafka` pipeline that waits for new messages, for example on a quiet topic, no longer delays the network traffic of other pipelines on the same node. Previously, such a pipeline could hold up connections of other operators, such as `accept_tcp` or `from_http`, for up to 100 milliseconds at a time, over and over.
