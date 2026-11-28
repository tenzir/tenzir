//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2021 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/detail/type_traits.hpp"

#include "tenzir/test/test.hpp"

#include <variant>

namespace {
template <class... Ts>
struct fake_list {};

template <template <class...> class TList>
constexpr auto check() {
  static_assert(tenzir::detail::contains_type_v<TList<int, double>, double>);
  static_assert(not tenzir::detail::contains_type_v<TList<int, double>, char>);
}
} // namespace

TEST("contains_type") {
  ::check<std::variant>();
  ::check<std::tuple>();
  ::check<fake_list>();
}
