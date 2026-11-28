---
title: Lower CPU usage of from_nic on busy interfaces
type: bugfix
authors:
  - jachris
created: 2026-11-26T17:22:15.915506Z
---

Capturing packets with `from_nic` on a busy interface now uses far less CPU. Previously, the cost of each captured packet grew with the number of packets waiting for the next batch, which could make the capture fall behind and slow down other pipelines on the same node.
