//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2016 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/concept/support/unused_type.hpp"

#include <string>
#include <vector>

namespace tenzir {
namespace detail {

inline void absorb(unused_type, char) {
  // nop
}

inline void absorb(char& x, char c) {
  x = c;
}

inline void absorb(std::string& str, char c) {
  str += c;
}

inline void absorb(std::vector<char>& xs, char c) {
  xs.push_back(c);
}

} // namespace detail
} // namespace tenzir
