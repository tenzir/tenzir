---
title: Faster from_splunk on large result sets
type: bugfix
authors:
  - jachris
created: 2026-11-27T09:10:09.106376Z
---

Reading large search results with `from_splunk` is now much faster. Previously, processing slowed down drastically as the number of results that Splunk returned at once grew.
