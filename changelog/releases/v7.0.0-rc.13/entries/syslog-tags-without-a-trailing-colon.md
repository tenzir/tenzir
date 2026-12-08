---
title: Syslog tags without a trailing colon
type: bugfix
authors:
  - mavam
created: 2026-11-30T16:58:28.77452Z
---

The `read_syslog` operator and the `parse_syslog` function now recognize the
tag of an RFC 3164 message when the sender omits the colon after it, as Cisco
ISE does. Previously, `app_name` was `null` and the tag remained at the start
of `content`:

```tql
from {x: "<181>Nov 30 16:56:30 ise-psn01 CISE_RADIUS_Accounting 0032763176 NOTICE Radius-Accounting: start"}
this = x.parse_syslog()
select hostname, app_name, content
```

```tql
{
  hostname: "ise-psn01",
  app_name: "CISE_RADIUS_Accounting",
  content: "0032763176 NOTICE Radius-Accounting: start",
}
```

Without a colon, the first word becomes the tag only if it contains a letter
and more text follows on the same line. Numbers, numeric dates such as
`2026-11-30`, IP addresses, and `-` stay in `content`, and a bracketed prefix
such as `[ERROR]` is not treated as a tag.

Hostnames can no longer contain `[`. A message without a hostname, such as
`<34>Oct 11 22:14:15 sshd[42] Accepted password for sam`, now yields
`app_name: "sshd"` and `process_id: "42"` instead of the hostname `sshd[42]`.
Bracketed hostnames such as `[192.0.2.1]` are no longer recognized. As in
rsyslog and syslog-ng, a message without a tag now loses the first word of its
free-form text to `app_name`.
