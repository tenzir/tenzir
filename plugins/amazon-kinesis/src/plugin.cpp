//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/plugin.hpp>

namespace tenzir::plugins::amazon_kinesis {

namespace {

class registrar final : public plugin {
public:
  auto name() const -> std::string override {
    return "amazon-kinesis";
  }
};

} // namespace

} // namespace tenzir::plugins::amazon_kinesis

TENZIR_REGISTER_PLUGIN(tenzir::plugins::amazon_kinesis::registrar)
