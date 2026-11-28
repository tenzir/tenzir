//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2021 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <span>

namespace tenzir {

// TODO: Did not implement all comparison and relational operators as it is
// tedious and not needed yet in this codebase.
// See https://brevzin.github.io/c++/2020/03/30/span-comparisons/
template <class T, std::size_t LHSExtent, class U, std::size_t RHSExtent>
constexpr bool operator==(const std::span<T, LHSExtent>& lhs,
                          const std::span<U, RHSExtent>& rhs) {
  return std::equal(lhs.begin(), lhs.end(), rhs.begin(), rhs.end());
}

template <class T, std::size_t LHSExtent, class U, std::size_t RHSExtent>
constexpr bool operator!=(const std::span<T, LHSExtent>& lhs,
                          const std::span<U, RHSExtent>& rhs) {
  return not(lhs == rhs);
}
} // namespace tenzir
