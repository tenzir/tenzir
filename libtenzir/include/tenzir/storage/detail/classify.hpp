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
#include "tenzir/storage/types.hpp"

#include <cstdint>
#include <string_view>

namespace tenzir::storage::detail {

/// Parsed HTTP Content-Range "bytes <start>-<end>/<total>".
struct ParsedContentRange {
  uint64_t start = 0;
  uint64_t end = 0;
  uint64_t total = 0;
};

/// Parses a complete HTTP byte Content-Range header "bytes
/// <start>-<end>/<total>".
auto parse_content_range(std::string_view header) -> Option<ParsedContentRange>;

/// Parses the total size from an HTTP Content-Range header such as
/// "bytes 0-9/42" or "bytes */0".
auto parse_content_range_total(std::string_view header) -> Option<uint64_t>;

/// Classifies an S3 HTTP status and error code into a structured ErrorKind.
auto classify_s3_error(int http_status, std::string_view error_code, Op op,
                       Option<PutCondition> condition = None{}) -> ErrorKind;

/// Returns whether S3ObjectWriter::commit should use a single-request
/// PutObject rather than a multipart upload.
auto s3_commit_uses_single_put(bool has_upload_id, uint64_t buffered_bytes)
  -> bool;

/// Classifies a Google Cloud StatusCode integer into a structured ErrorKind.
auto classify_gcs_status(int status_code, Op op,
                         Option<PutCondition> condition = None{}) -> ErrorKind;

/// Classifies an Azure HTTP status and error code into a structured ErrorKind.
auto classify_azure_error(int http_status, std::string_view error_code, Op op,
                          Option<PutCondition> condition = None{}) -> ErrorKind;

} // namespace tenzir::storage::detail
