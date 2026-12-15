//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/option.hpp"
#include "tenzir/storage/types.hpp"

#include <fmt/format.h>

#include <string>
#include <string_view>

namespace tenzir::storage {

/// Storage operation that produced an error.
enum class Op {
  open,
  head,
  get,
  open_read,
  read,
  put,
  open_write,
  write,
  commit,
  abort,
  list,
  remove,
  remove_many,
  copy,
};

/// Returns the snake_case identifier for op.
auto to_string(Op op) -> std::string_view;

/// Returns whether op mutates remote or local storage state.
auto is_mutating(Op op) -> bool;

/// Structured category for every storage failure.
enum class ErrorKind {
  not_found,
  not_modified,
  bucket_not_found,
  already_exists,
  precondition_failed,
  unauthenticated,
  forbidden,
  rate_limited,
  timeout,
  cancelled,
  limit_exceeded,
  invalid_argument,
  unsupported,
  transport,
  unavailable,
  corrupt,
  backend,
};

/// Returns the snake_case identifier for kind.
auto to_string(ErrorKind kind) -> std::string_view;

/// Returns whether kind is transient and generally eligible for retry.
auto is_default_retryable(ErrorKind kind) -> bool;

/// Flat, secret-safe error returned by every tenzir::storage operation.
///
/// location is assembled exclusively from non-secret identifiers (scheme,
/// sanitized authority, bucket/container, sanitized key). detail contains
/// either a static category string (for transport/credential errors) or an HTTP
/// error summary sanitized of URL userinfo, query parameters, tokens, and keys.
struct Error {
  ErrorKind kind;
  Provider provider;
  Op op;
  std::string location = {};
  Option<int> http_status = None{};
  std::string code = {};
  std::string request_id = {};
  std::string detail = {};
  bool retryable = false;
  bool maybe_applied = false;

  /// Formats the error as a concise, single-line secret-safe summary.
  auto format() const -> std::string;
};

} // namespace tenzir::storage

template <>
struct fmt::formatter<tenzir::storage::Op> : fmt::formatter<std::string_view> {
  auto format(tenzir::storage::Op value, format_context& ctx) const
    -> format_context::iterator {
    return fmt::formatter<std::string_view>::format(
      tenzir::storage::to_string(value), ctx);
  }
};

template <>
struct fmt::formatter<tenzir::storage::ErrorKind>
  : fmt::formatter<std::string_view> {
  auto format(tenzir::storage::ErrorKind value, format_context& ctx) const
    -> format_context::iterator {
    return fmt::formatter<std::string_view>::format(
      tenzir::storage::to_string(value), ctx);
  }
};

template <>
struct fmt::formatter<tenzir::storage::Error>
  : fmt::formatter<std::string_view> {
  auto format(tenzir::storage::Error const& value, format_context& ctx) const
    -> format_context::iterator {
    return fmt::formatter<std::string_view>::format(value.format(), ctx);
  }
};
