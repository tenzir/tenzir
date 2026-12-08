---
title: Platform telemetry follows the platform's cadence
type: change
authors:
  - jachris
created: 2026-12-07T17:41:23.266719Z
---

Pipelines that report to the platform now sample and send their telemetry as
often as the platform asks. Before it sends anything, a deployment or a
standalone `tenzir` run with platform credentials asks the platform how often
to sample its pipelines and how often to send what it sampled, and asks again
whenever it reconnects. An error that a pipeline reports goes out at once
rather than with the next batch.

A platform that does not answer the question keeps the previous cadence of one
sample and one batch per second.
