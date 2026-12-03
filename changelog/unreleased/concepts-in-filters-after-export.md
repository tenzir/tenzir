---
title: Concepts in filters after `export`
type: bugfix
authors:
  - tobim
created: 2026-12-03T17:30:00.000000Z
---

Filters after `export` that use a concept, such as `export | where net.domain == "example.org"`, match events again. Previously, they returned no events and warned that the events lack the field, because the filter ran a second time on every event and treated the concept as a field name.

The filter also no longer warns about schemas that lack a field it uses. Like events on disk, events that are not written yet now match only if their schema has the fields of the filter.
