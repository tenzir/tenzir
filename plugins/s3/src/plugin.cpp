//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2023 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/plugin.hpp>

namespace tenzir::plugins::s3 {

namespace {

class registrar final : public plugin {
public:
  auto name() const -> std::string override {
    return "s3";
  }
};

} // namespace
} // namespace tenzir::plugins::s3
TENZIR_REGISTER_PLUGIN(tenzir::plugins::s3::registrar)
