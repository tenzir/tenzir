---
title: Deprecated features are removed
type: breaking
authors:
  - IyeOnline
created: 2026-12-07T20:19:55.902232Z
---

Tenzir v7 removes the features that earlier versions deprecated. Pipelines that
still use them fail to compile. Replace them as follows:

| Removed                                          | Replacement                                         |
| :----------------------------------------------- | :-------------------------------------------------- |
| `str(x)`                                         | `string(x)`                                         |
| `contains(x, y)`                                 | `search(x, y)`                                      |
| `type_of(x).kind`                                | `type_kind(x)`                                      |
| `x.?y`                                           | `x.y?`                                              |
| `xs.where(x, x > 1)` and `xs.map(x, x + 1)`      | `xs.where(x => x > 1)` and `xs.map(x => x + 1)`     |
| The `ocsf_cast`, `ocsf_trim`, and `ocsf_derive` operators | `this = ocsf_cast(this)` and the like      |
| `ocsf::cast`, `package::add`, and other `module::name` spellings of builtins | `ocsf_cast`, `package_add`, and so on |
| `parallel _fuse=true` and `parallel _fuse=false` | `parallel fuse="parallel"` and `parallel fuse="none"` |
| `parallel route_by=…`                            | Omit it                                             |
| `summarize …, options={frequency: …}`            | `options={emit: …, mode: "reset"}`                  |
| `read_syslog octet_counting=…`                   | Omit it; `read_syslog` detects the framing          |
| `sigma "path"`                                   | `sigma path="path"`                                 |

`type_kind` names the numeric kinds `int`, `uint`, and `float`, where
`type_of(x).kind` returned `int64`, `uint64`, and `double`. Update comparisons
against these names when you switch.

The OCSF functions return `null` for events whose class or version they cannot
resolve, where the operators dropped such events.

`to_clickhouse` no longer creates tables or databases. It always appends to an
existing table, so its `mode`, `primary`, `json`, and `low_cardinality`
arguments are gone. Create the table ahead of time, for example with
`from_clickhouse sql="CREATE TABLE …"`.

`parse_time` no longer assumes the year 1970 when the format has no year and no
`reference` is set. It returns `null` with a warning instead. Set `reference`
to the time to take the year from.
