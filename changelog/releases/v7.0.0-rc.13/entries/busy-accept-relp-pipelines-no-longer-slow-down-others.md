---
title: Busy accept_relp pipelines no longer slow down others
type: bugfix
authors:
  - jachris
created: 2026-11-27T16:37:10.088779Z
---

An `accept_relp` pipeline that receives a lot of traffic no longer delays the network traffic of other pipelines on the same node. Previously, connections of other operators, such as `accept_tcp` or `from_http`, could respond noticeably slower under heavy RELP load.
