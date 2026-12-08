---
title: Nix flake installs the release binaries
type: change
authors:
  - tobim
created: 2026-12-08T14:29:43.659127Z
---

`nix shell github:tenzir/tenzir` and `nix run github:tenzir/tenzir` now work. The flake in this repository installs the static release binaries instead of building from source, so it includes every plugin and the complete `tenzir` command line, including `tenzir up` and the platform commands. The flake follows the newest release, release candidates included, and supports x86_64 and aarch64 Linux and Apple Silicon macOS. Its development shell provides `tenzir` as well.

To build Tenzir from source, use CMake.
