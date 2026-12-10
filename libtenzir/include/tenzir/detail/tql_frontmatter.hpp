//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2021 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/option.hpp"

#include <string_view>

namespace tenzir::detail {

struct tql_frontmatter {
  std::string_view yaml;
  std::string_view body;
  bool terminated;
};

/// Split at complete delimiter lines. Keep views into the original source so
/// that package diagnostics can refer to byte offsets in the file.
inline auto split_tql_frontmatter(std::string_view source)
  -> Option<tql_frontmatter> {
  auto delimiter_size = [](std::string_view text) -> size_t {
    if (text.starts_with("---\n")) {
      return 4;
    }
    if (text.starts_with("---\r\n")) {
      return 5;
    }
    return 0;
  };
  auto opening = delimiter_size(source);
  if (opening == 0) {
    return None{};
  }
  auto yaml = source.substr(opening);
  auto rest = yaml;
  while (not rest.empty()) {
    if (auto closing = delimiter_size(rest)) {
      return tql_frontmatter{yaml.substr(0, yaml.size() - rest.size()),
                             rest.substr(closing), true};
    }
    auto newline = rest.find('\n');
    if (newline == rest.npos) {
      break;
    }
    rest.remove_prefix(newline + 1);
  }
  return tql_frontmatter{yaml, source.substr(source.size()), false};
}

} // namespace tenzir::detail
