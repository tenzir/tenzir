//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2023 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/location.hpp"
#include "tenzir/option.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir {

struct Source {
private:
  struct Token {};

public:
  /// Creates a new immutable Source object with a unique ID in it.
  static auto new_source(std::string text, std::string origin, bool eager_split)
    -> Arc<const Source> {
    static auto id_generator = std::atomic<SourceId>{1};
    const auto id = id_generator.fetch_add(1);
    return Arc<const Source>{
      std::in_place_type<Source>, id,          std::move(text),
      std::move(origin),          eager_split, Token{},
    };
  }

  /// The source id used in `location::source_index`.
  SourceId index = 0;

  /// The TQL source text.
  std::string text;

  /// A description of where the text comes from, e.g., `<input>`, a config
  /// file path, or a package name.
  std::string origin;

  /// Byte offsets of line starts, including the empty line after a final LF.
  auto line_starts() const -> std::span<const size_t>;

  struct Line {
    size_t index;  // Zero-based.
    size_t column; // Zero-based byte offset within the line.
    std::string_view text;
  };

  /// The line containing `offset`. An LF belongs to the line it terminates.
  auto line_at(size_t offset) const -> Option<Line>;

  /// Identifies this origin and its exact source bytes across compilations.
  using Fingerprint = std::array<std::byte, 32>;
  auto fingerprint() const -> Fingerprint const&;

  Source(SourceId index, std::string text, std::string origin, bool eager_split,
         Token)
    : index{index}, text{std::move(text)}, origin{std::move(origin)} {
    if (eager_split) {
      line_starts();
    }
  }

private:
  mutable std::once_flag lines_once_;
  mutable std::vector<size_t> line_starts_;
  mutable std::once_flag fingerprint_once_;
  mutable Fingerprint fingerprint_;
};

} // namespace tenzir
