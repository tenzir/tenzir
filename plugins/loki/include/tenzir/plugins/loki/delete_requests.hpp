//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/chunk.hpp"
#include "tenzir/plugins/loki/logql.hpp"

#include <tenzir/option.hpp>
#include <tenzir/result.hpp>
#include <tenzir/si_literals.hpp>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::plugins::loki {

/// A single Loki delete request decoded from either SQLite or BoltDB.
struct DeleteRequest {
  std::string request_id;
  std::string tenant;
  std::string query;
  int64_t start_ms = 0;
  int64_t end_ms = 0;
  int64_t created_at_ms = 0;
  /// `"received"`, `"processed"`, or `"<N>% Complete"`.
  std::string status;
  Option<StreamSelector> selector;
  bool has_line_filter = false;
  bool has_unsupported_pipeline = false;
  std::string parse_error;

  auto start_time() const -> Option<time> {
    return ms_to_time(start_ms);
  }

  auto end_time() const -> Option<time> {
    return ms_to_time(end_ms);
  }

  auto created_at_time() const -> Option<time> {
    return ms_to_time(created_at_ms);
  }

  /// True when the delete request's full LogQL expression (stream selector plus
  /// any `|=`, `!=`, `|~`, `!~` line filters) can be evaluated exactly.
  auto is_exact() const noexcept -> bool {
    return selector.has_value() and not has_unsupported_pipeline;
  }

  /// Returns true if this delete request matches the given stream labels and
  /// tenant (ignoring timestamp bounds and line filters).
  auto matches_stream(std::string_view entry_tenant,
                      std::span<Label const> stream_labels) const -> bool;

  /// Returns true if `timestamp_ns` falls within `[start_ms, end_ms]`
  /// (inclusive, matching Loki's `ts.Before(start) || ts.After(end)` check).
  auto matches_timestamp(int64_t timestamp_ns) const noexcept -> bool;

  /// Evaluates all parsed LogQL line filters (`|=`, `!=`, `|~`, `!~`) against
  /// `line`. Returns true when no line filters are present.
  auto matches_line(std::string_view line) const -> bool;
};

/// Result of parsing a delete-requests database, including any non-fatal
/// warnings (such as delete requests containing unsupported LogQL pipeline
/// stages beyond line filters).
struct ParsedDeleteRequests {
  std::vector<DeleteRequest> requests;
  std::vector<std::string> warnings;
};

/// Parses a Loki SQLite delete-requests DB (`delete_requests.sqlite` or
/// `delete_requests.sqlite.gz`) in memory without external dependencies.
auto parse_delete_requests_sqlite(std::span<std::byte const> raw_bytes,
                                  size_t max_uncompressed_bytes = 256_Mi)
  -> Result<ParsedDeleteRequests, std::string>;

/// Parses a Loki BoltDB delete-requests DB (`delete_requests` or
/// `delete_requests.gz`) in memory without external dependencies.
auto parse_delete_requests_boltdb(std::span<std::byte const> raw_bytes,
                                  bool verify = true,
                                  size_t max_uncompressed_bytes = 256_Mi)
  -> Result<ParsedDeleteRequests, std::string>;

/// Auto-detects SQLite vs BoltDB (raw or gzip-compressed) and parses delete
/// requests.
auto parse_delete_requests_auto(std::span<std::byte const> raw_bytes,
                                bool verify = true,
                                size_t max_uncompressed_bytes = 256_Mi)
  -> Result<ParsedDeleteRequests, std::string>;

} // namespace tenzir::plugins::loki
