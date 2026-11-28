//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2016 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/concept/printable/print.hpp"
#include "tenzir/concept/support/unused_type.hpp"

namespace tenzir {
namespace detail {

/// Prints a delimited Iterator range.
template <class T, class Delimiter, class InputIterator, class OutputIterator>
bool print_delimited(InputIterator begin, InputIterator end,
                     OutputIterator&& out) {
  static auto const printer = make_printer<T>{};
  static auto const delim = Delimiter{};
  if (begin == end) {
    return true;
  }
  if (not printer.print(out, *begin)) {
    return false;
  }
  while (++begin != end) {
    if (not(delim.print(out, unused) and printer.print(out, *begin))) {
      return false;
    }
  }
  return true;
}

/// Prints a delimited Iterator range.
template <class InputIterator, class OutputIterator, class Delimiter>
bool print_delimited(InputIterator begin, InputIterator end,
                     OutputIterator&& out, const Delimiter& delim) {
  if (begin == end) {
    return true;
  }
  if (not print(out, *begin)) {
    return false;
  }
  while (++begin != end) {
    if (not(print(out, delim) and print(out, *begin))) {
      return false;
    }
  }
  return true;
}

} // namespace detail
} // namespace tenzir
