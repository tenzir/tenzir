---
title: No internal error after a pipeline fails during startup
type: bugfix
authors:
  - jachris
created: 2026-12-01T16:28:35.266198Z
---

A pipeline whose operator reports an error while starting, such as an invalid function argument, no longer occasionally follows that error with an `unexpected internal error` about `ready_for_shutdown`.
