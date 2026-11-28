//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2022 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "web/fwd.hpp"

#include <tenzir/command.hpp>

#include <caf/actor_system.hpp>

namespace tenzir::plugins::web {

auto server_command(const tenzir::invocation&, caf::actor_system&)
  -> caf::message;

} // namespace tenzir::plugins::web
