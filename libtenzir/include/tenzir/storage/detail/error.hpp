//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/option.hpp"
#include "tenzir/storage/error.hpp"

#include <cstddef>
#include <string>
#include <string_view>

namespace tenzir::storage::detail {

/// Strips userinfo, query string, and fragment from a URL so embedded
/// credentials, SAS tokens, or presigned signatures cannot leak.
auto sanitize_url(std::string_view url) -> std::string;

/// Sanitizes an object key for safe diagnostic inclusion in Error::location.
auto sanitize_key(std::string_view key, size_t max_length = 256) -> std::string;

/// Validates raw against the exact allowlist of known error codes for provider.
/// Returns empty if raw is empty, the canonical allowlisted code if known, or
/// "unknown" for any unrecognized or untrusted value.
auto normalize_provider_code(Provider provider, std::string_view raw)
  -> std::string;

/// Validates a provider request ID against a strict opaque token pattern
/// ([A-Za-z0-9._+/-]{1,128} with no '=', ':', '?', '&', or whitespace).
/// Returns an empty string if raw does not match.
auto sanitize_request_id(std::string_view raw, size_t max_length = 128)
  -> std::string;

/// Returns a static, secret-free human-readable category summary for kind.
auto static_error_detail(Provider provider, ErrorKind kind) -> std::string;

/// Builds a secret-safe location string for provider, container_or_root, and
/// optional key.
auto make_location(Provider provider, std::string_view container_or_root,
                   std::string_view key = {}) -> std::string;

/// Sanitizes text by stripping URL userinfo/query parameters, redacting
/// credential/token/JSON secret patterns, collapsing control characters, and
/// truncating to max_length bytes.
auto sanitize_detail(std::string_view raw, size_t max_length = 512)
  -> std::string;

/// Formats a static-category transport or credential failure detail with an
/// optional numeric error code, without copying untrusted raw text.
auto transport_detail(std::string_view category, Option<int> error_code
                                                 = None{}) -> std::string;

/// Constructs a structured error with default retryability for kind.
auto make_error(ErrorKind kind, Provider provider, Op op, std::string location,
                std::string detail, bool maybe_applied = false) -> Error;

/// Constructs a standardized cancelled error.
auto make_cancelled_error(Provider provider, Op op, std::string location,
                          bool maybe_applied = false) -> Error;

/// Constructs a standardized timeout error.
auto make_timeout_error(Provider provider, Op op, std::string location,
                        bool maybe_applied = false) -> Error;

/// Returns true if key/size represent an empty directory placeholder stub
/// (zero-byte key ending with '/').
auto is_directory_marker(std::string_view key, uint64_t size) -> bool;

} // namespace tenzir::storage::detail
