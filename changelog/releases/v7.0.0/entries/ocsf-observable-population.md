---
title: OCSF observable population
type: feature
authors:
  - zedoraps
created: 2026-10-20T21:23:55.279974Z
---

The new `ocsf_populate_observables` function populates an OCSF event's
`observables` from schema-declared fields:

```tql
this = this.ocsf_populate_observables()
```

The default types are hostnames, IP addresses, email addresses, URLs, hashes,
user names, file paths, and command lines.
Pass a list, such as
`this.ocsf_populate_observables(["IP Address", "Email Address"])`, to
select types.
Names must match the OCSF enum captions exactly, including case, spaces, and
punctuation. Observable paths retain array indexes.
The function keeps one entry per path. The first existing entry wins,
regardless of its type or value, and repeated calls add no duplicates.
Input that the function cannot populate, such as an event with an unknown OCSF
version or class, produces a warning and stays unchanged.
Enum completion remains separate in `ocsf_derive`.
