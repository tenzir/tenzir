---
title: Reliable to_stdout and save_stdout output
type: bugfix
authors:
  - jachris
created: 2026-11-26T17:54:24.062458Z
---

The `to_stdout` and `save_stdout` operators no longer race with themselves when writing to a pipe or terminal. Previously, consecutive writes could run concurrently with the handling of earlier ones, which could crash the process in rare cases.

When you redirect stdout to a file, waiting for a slow disk no longer delays the network traffic of other pipelines on the same node.
