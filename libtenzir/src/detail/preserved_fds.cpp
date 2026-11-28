//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/detail/preserved_fds.hpp"

namespace tenzir::detail {

preserved_fds::preserved_fds(std::vector<int> pfds) : fds(std::move(pfds)) {
}
auto preserved_fds::get_used_handles() -> std::vector<int>& {
  return fds;
}

} // namespace tenzir::detail
