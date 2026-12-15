//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/types.hpp"

#include "tenzir/detail/assert.hpp"

namespace tenzir::storage {

auto to_string(Provider provider) -> std::string_view {
  switch (provider) {
    case Provider::memory:
      return "memory";
    case Provider::s3:
      return "s3";
    case Provider::gcs:
      return "gcs";
    case Provider::azure:
      return "azure";
  }
  TENZIR_UNREACHABLE();
}

auto deadline_after(std::chrono::steady_clock::duration timeout)
  -> std::chrono::steady_clock::time_point {
  using Clock = std::chrono::steady_clock;
  auto const now = Clock::now();
  if (timeout > Clock::time_point::max() - now) {
    return Clock::time_point::max();
  }
  return now + timeout;
}

auto remaining_time(CallOptions const& options)
  -> Option<std::chrono::steady_clock::duration> {
  if (not options.deadline) {
    return None{};
  }
  auto const now = std::chrono::steady_clock::now();
  if (*options.deadline <= now) {
    return std::chrono::steady_clock::duration::zero();
  }
  return *options.deadline - now;
}

auto is_expired(CallOptions const& options) -> bool {
  if (not options.deadline) {
    return false;
  }
  return std::chrono::steady_clock::now() >= *options.deadline;
}

auto is_cancelled(CallOptions const& options) -> bool {
  return options.cancel_token.isCancellationRequested();
}

} // namespace tenzir::storage
