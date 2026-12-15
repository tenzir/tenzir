//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/detail/classify.hpp"

#include <charconv>

namespace tenzir::storage::detail {

auto parse_content_range(std::string_view header)
  -> Option<ParsedContentRange> {
  if (not header.starts_with("bytes ")) {
    return None{};
  }
  auto rest = header.substr(6);
  auto dash = rest.find('-');
  auto slash = rest.find('/');
  if (dash == std::string_view::npos or slash == std::string_view::npos
      or slash <= dash + 1) {
    return None{};
  }
  auto parse_u64 = [](std::string_view s) -> Option<uint64_t> {
    if (s.empty()) {
      return None{};
    }
    auto value = uint64_t{0};
    auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), value);
    if (ec != std::errc{} or end != s.data() + s.size()) {
      return None{};
    }
    return value;
  };
  auto start = parse_u64(rest.substr(0, dash));
  auto end = parse_u64(rest.substr(dash + 1, slash - dash - 1));
  auto total = parse_u64(rest.substr(slash + 1));
  if (not start or not end or not total or *end < *start or *end >= *total) {
    return None{};
  }
  return ParsedContentRange{.start = *start, .end = *end, .total = *total};
}

auto parse_content_range_total(std::string_view header) -> Option<uint64_t> {
  auto slash = header.rfind('/');
  if (slash == std::string_view::npos or slash + 1 >= header.size()) {
    return None{};
  }
  auto tail = header.substr(slash + 1);
  if (tail == "*") {
    return None{};
  }
  auto value = uint64_t{0};
  auto [end, ec]
    = std::from_chars(tail.data(), tail.data() + tail.size(), value);
  if (ec != std::errc{} or end != tail.data() + tail.size()) {
    return None{};
  }
  return value;
}

} // namespace tenzir::storage::detail
