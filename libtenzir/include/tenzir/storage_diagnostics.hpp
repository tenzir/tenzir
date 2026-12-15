//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/diagnostics.hpp"
#include "tenzir/storage/error.hpp"

#include <span>
#include <string>

namespace tenzir {

/// Builds a secret-safe diagnostic from a `storage::Error`.
///
/// Intentionally omits any URL source-span excerpt so literal credentials or
/// SAS tokens inside a pipeline's URL argument are never rendered into stderr.
auto make_storage_diagnostic(severity sev, std::string message,
                             storage::Error const& error) -> diagnostic_builder;

/// Emits a secret-safe diagnostic for `error` on `dh`.
auto emit_storage_error(std::string message, storage::Error const& error,
                        diagnostic_handler& dh, severity sev = severity::error)
  -> void;

/// Emits non-fatal URI parsing warnings without attaching URL source excerpts.
auto emit_storage_uri_warnings(std::span<std::string const> warnings,
                               diagnostic_handler& dh) -> void;

} // namespace tenzir
