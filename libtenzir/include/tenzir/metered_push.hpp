//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/async.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/detail/narrow.hpp"

#include <concepts>
#include <type_traits>
#include <utility>

namespace tenzir {

/// Reports the events that a reader pushes as its ingress.
///
/// Readers wrap the push they are given, so that every place that pushes
/// reports without having to know about it. The meter is the reader's
/// `ingress_events` meter, which it makes in `start`.
class IngressPush final : public Push<nova::Events> {
public:
  IngressPush(Push<nova::Events>& push, Meter meter)
    : push_{push}, meter_{std::move(meter)} {
  }

  auto operator()(nova::Events output) -> Task<void> override {
    auto const events = detail::narrow<uint64_t>(output.active_count());
    co_await push_(std::move(output));
    meter_.add(events);
  }

private:
  Push<nova::Events>& push_;
  Meter meter_;
};

/// The push of a reader that is a template over its output: one that reports
/// ingress if it produces events of the columnar model, and the push it was
/// given otherwise.
template <class Output>
using MeteredPush = std::conditional_t<std::same_as<Output, nova::Events>,
                                       IngressPush, Push<Output>&>;

template <class Output>
auto metered(Push<Output>& push, Meter const& meter) -> MeteredPush<Output> {
  if constexpr (std::same_as<Output, nova::Events>) {
    return IngressPush{push, meter};
  } else {
    TENZIR_UNUSED(meter);
    return push;
  }
}

/// Reports the bytes that a writer pushes as its egress. The meter is the
/// writer's `egress_bytes` meter, which it makes in `start`.
class EgressPush final : public Push<chunk_ptr> {
public:
  EgressPush(Push<chunk_ptr>& push, Meter meter)
    : push_{push}, meter_{std::move(meter)} {
  }

  auto operator()(chunk_ptr output) -> Task<void> override {
    auto const bytes = output ? output->size() : 0;
    co_await push_(std::move(output));
    meter_.add(bytes);
  }

private:
  Push<chunk_ptr>& push_;
  Meter meter_;
};

} // namespace tenzir
