//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/option.hpp"
#include "tenzir/time.hpp"
#include "tenzir/variant.hpp"

#include <fmt/format.h>
#include <folly/CancellationToken.h>

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tenzir::storage {

/// Storage provider backing an ObjectStore.
enum class Provider {
  memory,
  s3,
  gcs,
  azure,
};

/// Returns the lowercase provider name.
auto to_string(Provider provider) -> std::string_view;

/// Opaque object version tag assigned by storage.
///
/// An ETag on S3 and Azure, a decimal generation number on GCS, or a monotonic
/// token in memory. Tags support equality comparison only.
class Tag {
public:
  explicit Tag(std::string value) : value_{std::move(value)} {
  }

  auto value() const -> std::string_view {
    return value_;
  }

  friend auto operator==(Tag const&, Tag const&) -> bool = default;

private:
  std::string value_;
};

/// Half-open byte range [offset, offset + length), or [offset, EOF) when
/// length is None.
struct ByteRange {
  uint64_t offset = 0;
  Option<uint64_t> length = None{};
};

/// Metadata describing a single stored object.
///
/// size always reports the total byte size of the object (even when returned
/// from a ranged get).
struct ObjectInfo {
  std::string key = {};
  uint64_t size = 0;
  Option<Tag> tag = None{};
  Option<time> last_modified = None{};
  Option<std::string> content_type = None{};
};

/// Per-call execution controls shared by every storage operation.
struct CallOptions {
  Option<std::chrono::steady_clock::time_point> deadline = None{};
  folly::CancellationToken cancel_token{};
};

/// Computes a steady-clock deadline timeout from now.
auto deadline_after(std::chrono::steady_clock::duration timeout)
  -> std::chrono::steady_clock::time_point;

/// Returns the remaining duration until options.deadline, or None if no
/// deadline is set. A non-positive duration means the deadline has elapsed.
auto remaining_time(CallOptions const& options)
  -> Option<std::chrono::steady_clock::duration>;

/// Returns true if options.deadline is set and has already elapsed.
auto is_expired(CallOptions const& options) -> bool;

/// Returns true if options.cancel_token has been cancelled.
auto is_cancelled(CallOptions const& options) -> bool;

/// Options for single-shot object reads.
struct GetOptions {
  Option<ByteRange> range = None{};
  Option<Tag> if_match = None{};
  Option<Tag> if_none_match = None{};
  /// Optional upper bound on returned payload size. Exceeding it fails with
  /// ErrorKind::limit_exceeded without buffering unbounded bytes.
  Option<uint64_t> max_bytes = None{};
};

/// Object payload paired with its metadata.
struct ObjectData {
  std::string bytes;
  ObjectInfo info;
};

/// Unconditional write: creates or overwrites the target key.
struct Unconditional {
  friend auto operator==(Unconditional, Unconditional) -> bool = default;
};

/// Write only if no object currently exists at the target key.
struct IfAbsent {
  friend auto operator==(IfAbsent, IfAbsent) -> bool = default;
};

/// Write only if the current object carries tag.
struct IfMatch {
  Tag tag;

  friend auto operator==(IfMatch const&, IfMatch const&) -> bool = default;
};

/// Precondition applied to a write.
using PutCondition = variant<Unconditional, IfAbsent, IfMatch>;

/// Options for single-shot object writes.
struct PutOptions {
  PutCondition condition = Unconditional{};
  Option<std::string> content_type = None{};
};

/// Options for single-page object listing.
struct ListOptions {
  std::string prefix = {};
  Option<std::string> delimiter = None{};
  Option<uint32_t> max_keys = None{};
  Option<std::string> page_token = None{};
};

/// One page returned by ObjectStore::list.
struct ListPage {
  std::vector<ObjectInfo> objects;
  std::vector<std::string> common_prefixes;
  Option<std::string> next_page_token = None{};
};

/// Plain resolved TLS settings for cloud storage clients.
struct TlsConfig {
  bool verify_peer = true;
  Option<std::string> ca_file = None{};
  Option<std::string> ca_path = None{};
};

/// Plain resolved HTTP/HTTPS proxy settings for cloud storage clients.
struct ProxyConfig {
  std::string scheme = "http";
  std::string host = {};
  uint16_t port = 0;
  Option<std::string> username = None{};
  Option<std::string> password = None{};
  /// Comma-separated bypass entries matching NO_PROXY syntax.
  Option<std::string> no_proxy = None{};
};

} // namespace tenzir::storage

template <>
struct fmt::formatter<tenzir::storage::Provider>
  : fmt::formatter<std::string_view> {
  auto format(tenzir::storage::Provider value, format_context& ctx) const
    -> format_context::iterator {
    return fmt::formatter<std::string_view>::format(
      tenzir::storage::to_string(value), ctx);
  }
};
