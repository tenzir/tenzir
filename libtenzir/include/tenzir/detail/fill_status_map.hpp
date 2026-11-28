//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2018 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/aliases.hpp"

#include <caf/fwd.hpp>

namespace tenzir::detail {

/// Fills `xs` state from `self`.
void fill_status_map(record& xs, caf::scheduled_actor* self);

} // namespace tenzir::detail
