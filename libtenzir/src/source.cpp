// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/hash/hash_append.hpp>
#include <tenzir/hash/sha.hpp>
#include <tenzir/source.hpp>

#include <algorithm>

namespace tenzir {

auto Source::line_starts() const -> std::span<const size_t> {
  std::call_once(lines_once_, [this] {
    auto starts = std::vector<size_t>{0};
    for (auto from = size_t{};;) {
      auto newline = text.find('\n', from);
      if (newline == std::string::npos) {
        break;
      }
      from = newline + 1;
      starts.push_back(from);
    }
    line_starts_ = std::move(starts);
  });
  return line_starts_;
}

auto Source::line_at(size_t offset) const -> Option<Line> {
  if (offset > text.size()) {
    return None{};
  }
  auto starts = line_starts();
  auto next = std::ranges::upper_bound(starts, offset);
  auto current = std::prev(next);
  auto end = next == starts.end() ? text.size() : *next - 1;
  return Line{static_cast<size_t>(current - starts.begin()), offset - *current,
              std::string_view{text}.substr(*current, end - *current)};
}

auto Source::fingerprint() const -> Fingerprint const& {
  std::call_once(fingerprint_once_, [this] {
    auto hash = sha256{};
    hash_append(hash, origin, text);
    fingerprint_ = hash.finish();
  });
  return fingerprint_;
}

} // namespace tenzir
