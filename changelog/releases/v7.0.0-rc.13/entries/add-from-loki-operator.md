---
title: Query and stream logs from Grafana Loki with `from_loki`
type: feature
authors:
  - mavam
created: 2026-11-28T22:21:28Z
---

The new `from_loki` source operator queries and streams logs and metrics from a
live Grafana Loki 4 or Grafana Cloud Logs server over HTTP
(`GET /loki/api/v1/query_range` for range queries and `/loki/api/v1/query` when
`time=` is specified).

`from_loki` defaults to forward timestamp order and a 1-hour lookback window
when `start` and `end` are omitted. It transpiles downstream `where` predicates
on `timestamp`, `labels.<name>`, `line`, and `tenant`, along with trailing
`head` limits, directly into LogQL stream selectors, line filters, time bounds,
and `X-Scope-OrgID` headers. Plain stream-selector `query=` arguments compose
with downstream filters, log pipelines push time bounds and limits, metric
queries run verbatim, and setting `pushdown=false` with `query=` keeps all
downstream stages local in Tenzir.

`from_loki` requests Loki's categorized JSON response format to preserve
stream labels, parsed labels, and `structured_metadata` distinctly, paginates
automatically across Loki's per-query entry cap (`page_size`) in both `forward`
and `backward` directions with boundary-timestamp tie deduplication, supports
single-tenant and federated multi-tenant queries (`tenant=["team-a", "team-b"]`),
and streams new entries continuously with `live=true`, `poll_interval`, and
bounded arrival lateness (`delay`, default `5s`).

```tql
from_loki "https://loki.example.com",
  headers={Authorization: "Bearer " + secret("loki-token")}
where tenant == "team-a" and labels.app == "nginx" and "error" in line
where timestamp >= 2026-11-01T00:00:00Z and timestamp < 2026-11-02T00:00:00Z
head 100
```
