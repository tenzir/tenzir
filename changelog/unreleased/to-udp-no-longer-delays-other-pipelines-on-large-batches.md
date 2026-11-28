---
title: to_udp no longer delays other pipelines on large batches
type: bugfix
authors:
  - jachris
created: 2026-11-27T14:03:05.409155Z
---

Sending a large batch of events with `to_udp` no longer holds up the network traffic of other pipelines on the same node. Previously, connections of other operators, such as `accept_tcp` or `from_http`, had to wait until every datagram of the batch was sent.
