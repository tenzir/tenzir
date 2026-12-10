//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2021 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <filesystem>
#include <string>
#include <string_view>

namespace tenzir::detail {

inline auto path_from_utf8(std::string_view utf8) -> std::filesystem::path {
  return std::filesystem::path{std::u8string{utf8.begin(), utf8.end()}};
}

inline auto path_to_utf8(const std::filesystem::path& path) -> std::string {
  const auto utf8 = path.u8string();
  return {utf8.begin(), utf8.end()};
}

} // namespace tenzir::detail
