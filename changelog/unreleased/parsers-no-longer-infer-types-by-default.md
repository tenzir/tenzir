---
title: Parsers no longer infer types by default
type: breaking
author: IyeOnline
created: 2026-11-24T00:00:00Z
---

Parsers now keep unparsed values as strings instead of guessing their types.
For example, `read_kv` turns `port=443 src=10.0.0.1` into this event:

```tql
{
  port: "443",
  src: "10.0.0.1",
}
```

Previously, `port` became an integer and `src` an IP address. A schema still
assigns types to the fields it declares.

Values that the input format already types stay typed. Numbers, booleans, and
nulls in JSON or YAML keep their types, and only values that the format
represents as strings, such as an IP address in a JSON string, remain strings.

The `raw` parsing option is deprecated. To get the previous behavior back, use
the new `infer_types` option:

```tql
// Before:
read_kv
read_kv raw=true

// After:
read_kv infer_types=true
read_kv
```

This applies to all `read_*` and `parse_*` operators and functions that offered
`raw`, as well as to `from_splunk`, `from_sentinelone_data_lake`, and
`from_fluent_bit`. Operators that read JSON from APIs, such as `from_velociraptor`,
`from_microsoft_graph`, `from_microsoft_365_activity`, and `accept_splunk`, also
keep strings as strings.

Check pipelines that fill or query contexts. A lookup table filled from parsed
data now holds IP addresses as strings, which no longer match events that carry
typed IP addresses, and the reverse. Add `infer_types=true` to the parser, or
convert the field explicitly, for example with `ip(ip_address)`.
