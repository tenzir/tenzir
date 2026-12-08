---
title: Fix default CA certificate discovery on macOS
type: bugfix
authors:
  - mavam
created: 2026-11-30T05:36:51.105464Z
---

Tenzir now discovers the system CA certificate bundle at `/etc/ssl/cert.pem` on macOS and exports the resolved `tenzir.cacert` bundle via `SSL_CERT_FILE` when unset, fixing TLS verification failures on stock macOS without Nix.
