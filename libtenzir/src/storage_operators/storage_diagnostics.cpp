//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage_diagnostics.hpp"

namespace tenzir {

auto make_storage_diagnostic(severity sev, std::string message,
                             storage::Error const& error)
  -> diagnostic_builder {
  auto builder = diagnostic_builder{sev, std::move(message)};
  builder = std::move(builder).note("{}", error.format());
  switch (error.kind) {
    case storage::ErrorKind::unauthenticated:
      builder = std::move(builder).hint(
        "verify that credentials are configured and not expired");
      break;
    case storage::ErrorKind::forbidden:
      builder = std::move(builder).hint(
        "check that the configured identity has permission for this operation "
        "and that the bucket region (`?region=...`) is correct");
      break;
    case storage::ErrorKind::bucket_not_found:
      builder = std::move(builder).hint(
        "verify that the bucket or container exists and that the endpoint and "
        "region (`?region=...`) are correct");
      break;
    case storage::ErrorKind::precondition_failed:
      builder = std::move(builder).hint(
        "the remote object was modified concurrently");
      break;
    default:
      break;
  }
  return builder;
}

auto emit_storage_error(std::string message, storage::Error const& error,
                        diagnostic_handler& dh, severity sev) -> void {
  make_storage_diagnostic(sev, std::move(message), error).emit(dh);
}

auto emit_storage_uri_warnings(std::span<std::string const> warnings,
                               diagnostic_handler& dh) -> void {
  for (auto const& warning : warnings) {
    diagnostic::warning("{}", warning).emit(dh);
  }
}

} // namespace tenzir
