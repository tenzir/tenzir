---
title: RFC 3164 syslog headers across line breaks
type: bugfix
authors:
  - mavam
created: 2026-12-02T07:57:59.369751Z
---

The `parse_syslog` function and the `read_syslog` operator with octet-counted
framing no longer take the hostname, `app_name`, or `process_id` of an RFC 3164
message from a later line. Previously, `<34>Oct 11 22:14:15 host\nsu: msg`
yielded `app_name: "su"` and `content: "msg"`, while newline-framed
`read_syslog` treated the second line as content.

The header now ends at the first line break, and everything after it stays in
`content`, including the line break:

```tql
from {x: "<34>Oct 11 22:14:15 host\nsu: msg"}
this = x.parse_syslog()
select hostname, app_name, content
```

```tql
{
  hostname: null,
  app_name: null,
  content: "host\nsu: msg",
}
```

The first line must contain a complete timestamp by itself. A message whose
timestamp continues on a later line, such as `<34>Oct\n11 22:14:15 host su: msg`,
is no longer recognized as RFC 3164. If the first line already holds a valid
timestamp, such as the date in `<34>2026-04-14\n08:45:52Z host su: msg`, the
parser uses it and keeps the time on the next line in `content`.

The same applies to Cisco headers: a message identifier such as `%FOO-5-BAR:`
on the next line stays in `content`. Cisco forms that require the identifier,
such as `<166>Sep 01 2026 16:46:57:\n%ASA-6-302014: Teardown`, are no longer
recognized as Cisco.

With octet-counted framing, `read_syslog` now emits every frame as an event of
its own. Previously, a frame that failed to parse was appended to the previous
message. Such a frame now becomes an event with a `syslog_message` field, or a
PRI-only event with `accept_pri_only=true`.
