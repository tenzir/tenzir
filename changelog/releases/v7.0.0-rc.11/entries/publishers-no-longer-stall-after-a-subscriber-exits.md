---
title: Publishers no longer stall after a subscriber exits
type: bugfix
authors:
  - aljazerzen
created: 2026-11-30T10:55:19.016899Z
---

A pipeline that used `publish` could stop delivering events permanently when a `subscribe` pipeline in another process exited, for example after `subscribe "topic" | head 10` reached its limit. The publisher waited forever for that subscriber to acknowledge a batch, and other subscribers of the topic stopped receiving events. Publishers now continue as soon as the node notices that the subscriber is gone.
