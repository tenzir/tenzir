//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/storage/types.hpp"

#include <chrono>
#include <cstdint>

namespace tenzir::storage {

/// Shared exponential backoff configuration for storage operations.
struct RetryPolicy {
  /// Number of retries after the initial attempt. Zero disables retries.
  uint32_t max_retries = 0;
  std::chrono::milliseconds initial_delay{100};
  std::chrono::milliseconds max_delay{5000};
  double multiplier = 2.0;
  /// Symmetric jitter fraction in [0.0, 1.0]. Zero disables jitter.
  double jitter = 0.25;

  static constexpr auto disabled() -> RetryPolicy {
    return RetryPolicy{.max_retries = 0};
  }

  static constexpr auto standard() -> RetryPolicy {
    return RetryPolicy{.max_retries = 3};
  }
};

/// Returns whether a write with condition may be retried automatically.
///
/// Conditional writes (IfAbsent, IfMatch) MUST NOT be retried: if an attempt
/// applied before a transport or timeout failure, retrying would fail its own
/// precondition and falsely report conflict.
auto allows_retry(PutCondition const& condition) -> bool;

} // namespace tenzir::storage
