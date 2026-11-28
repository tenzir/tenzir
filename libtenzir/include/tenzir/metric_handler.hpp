//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/actors.hpp"
#include "tenzir/aliases.hpp"
#include "tenzir/uuid.hpp"

#include <caf/typed_actor.hpp>

namespace tenzir {

struct operator_metric;

class metric_handler {
public:
  metric_handler() = default;
  metric_handler(metrics_receiver_actor receiver, uint64_t operator_index,
                 const type& metric_type);

  auto emit(record&& r) -> void;

private:
  metrics_receiver_actor receiver_ = {};
  uint64_t op_index_ = {};
  uuid metrics_id_ = uuid::random();
};

} // namespace tenzir
