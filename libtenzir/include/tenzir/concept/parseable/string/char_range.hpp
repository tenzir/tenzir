//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2016 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/concept/parseable/core/parser.hpp"
#include "tenzir/concept/parseable/detail/char_helpers.hpp"

namespace tenzir {

/// Parses a single ASCII character in a given contiguous range.
template <char From, char To>
class char_range_parser : public parser_base<char_range_parser<From, To>> {
public:
  using attribute = char;

  template <class Iterator, class Attribute>
  bool parse(Iterator& f, const Iterator& l, Attribute& a) const {
    if (f == l or not check(*f)) {
      return false;
    }
    detail::absorb(a, *f);
    ++f;
    return true;
  }

private:
  static bool check(char c) {
    return From <= c and c <= To;
  }
};

namespace parsers {

auto const a_z = char_range_parser<'a', 'z'>{};
auto const A_Z = char_range_parser<'A', 'Z'>{};

} // namespace parsers
} // namespace tenzir
