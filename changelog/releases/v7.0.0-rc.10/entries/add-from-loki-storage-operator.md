---
title: Read Grafana Loki 4 archives directly from object storage with `from_loki_storage`
type: feature
authors:
  - mavam
created: 2026-11-28T12:54:52Z
---

The new `from_loki_storage` operator reads Grafana Loki 4 archives directly
from object storage (`s3://`, `gs://`, `az://`, `abfs://`, Azure Blob/ADLS
`https://`, and `file://` or local paths) without running a Loki server.

`from_loki_storage` decodes TSDB v2–v4 indexes (including gzip-compressed
`.tsdb.gz` files and optional local caching via `index_cache`), reads MemChunk
v1–v4 objects across all Loki codecs (`none`, `gzip`, `lz4`, `snappy`, `flate`,
`zstd`) with v4 structured metadata and CRC32C verification (`verify_checksums`),
deduplicates replicated chunks (`deduplicate`), and falls back cleanly to direct
chunk scanning when no `index/` directory is present.

It also reads Loki 4 delete-request stores in both SQLite
(`delete_requests.sqlite.gz`) and BoltDB (`delete_requests.gz`) formats to
filter deleted lines out by default (`deletes="apply"`), annotate matching
lines with `deleted_by` (`deletes="annotate"`), or ignore them
(`deletes="ignore"`), and provides `mode="delete_requests"` and
`mode="inventory"` views. Downstream `where` predicates on `timestamp`,
`tenant`, and `labels.<k>` push down into period, TSDB posting, page marker,
and chunk pruning.

```tql
from_loki_storage "s3://loki-archive",
  query=r#"{env="prod"}"#,
  start=2026-11-01T00:00:00Z
where labels.app == "nginx"
```
