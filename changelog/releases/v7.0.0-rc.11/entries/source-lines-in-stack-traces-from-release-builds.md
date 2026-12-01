---
title: Source lines in stack traces from release builds
type: change
authors:
  - tobim
created: 2026-11-27T13:53:02.656407Z
---

Stack traces and profiles from Tenzir release builds can now resolve to source files and line numbers, including calls the compiler inlined. The packages, Python wheels, and container images stay the same size: the line tables live in a public bucket, keyed by the build ID of each binary, and debuginfod-aware tools such as `gdb`, `perf`, and `eu-addr2line` fetch them on demand:

```sh
export DEBUGINFOD_URLS="https://storage.googleapis.com/tenzir-dist-public/debuginfo/release https://storage.googleapis.com/tenzir-dist-public/debuginfo/nightly"
perf report -i perf.data
```

The line tables of releases remain available for a year, and those of nightly builds for four weeks. They carry no source code, types, or variables. The binaries keep their symbol tables, so backtraces show function names without any setup, as before.
