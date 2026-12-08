---
title: No crash with concurrent HTTP requests into parallel pipelines
type: bugfix
authors:
  - tobim
created: 2026-11-27T12:00:00.000000Z
---

Pipelines that start with `accept_http` no longer crash with a segmentation
fault under sustained load from several concurrent clients when the operators
after it run in parallel. The same applies to the other operators that emit
events from several connections at once, such as `accept_tcp`.
