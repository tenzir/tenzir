//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/retry.hpp"

#include "tenzir/storage/detail/retry.hpp"

#include <algorithm>
#include <cmath>
#include <condition_variable>
#include <mutex>
#include <random>

namespace tenzir::storage {

auto allows_retry(PutCondition const& condition) -> bool {
  return is<Unconditional>(condition);
}

namespace detail {

auto should_retry(Error const& error) -> bool {
  return error.retryable;
}

auto compute_backoff(RetryPolicy const& policy, uint32_t attempt,
                     Option<uint64_t> jitter_seed)
  -> std::chrono::milliseconds {
  if (policy.initial_delay <= std::chrono::milliseconds::zero()
      or policy.max_delay <= std::chrono::milliseconds::zero()) {
    return std::chrono::milliseconds::zero();
  }
  auto base = static_cast<double>(policy.initial_delay.count());
  // Both the blocking and coroutine paths convert delays to steady-clock
  // ticks. Bound the conversion before rounding to an integral duration.
  constexpr auto max_delay
    = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::duration::max());
  auto cap = static_cast<double>(std::min(policy.max_delay, max_delay).count());
  auto mult = policy.multiplier > 0.0 ? policy.multiplier : 1.0;
  // Cap exponent to avoid floating-point infinity.
  auto exp = std::min<uint32_t>(attempt, 30u);
  auto delay = std::min(cap, base * std::pow(mult, static_cast<double>(exp)));
  auto jitter = std::clamp(policy.jitter, 0.0, 1.0);
  if (jitter > 0.0) {
    auto seed = jitter_seed ? *jitter_seed
                            : static_cast<uint64_t>(std::random_device{}());
    auto rng = std::mt19937_64{seed};
    auto dist
      = std::uniform_real_distribution<double>{1.0 - jitter, 1.0 + jitter};
    delay = std::clamp(delay * dist(rng), 0.0, cap);
  }
  return std::chrono::milliseconds{static_cast<int64_t>(std::llround(delay))};
}

auto cancellable_sleep(std::chrono::milliseconds delay,
                       CallOptions const& options) -> bool {
  if (is_cancelled(options) or is_expired(options)) {
    return false;
  }
  if (delay <= std::chrono::milliseconds::zero()) {
    return true;
  }
  auto wake_at = deadline_after(delay);
  if (options.deadline and *options.deadline < wake_at) {
    wake_at = *options.deadline;
  }
  auto mutex = std::mutex{};
  auto cv = std::condition_variable{};
  auto cancelled = false;
  auto cb = folly::CancellationCallback{
    options.cancel_token,
    [&] {
      {
        auto lock = std::scoped_lock{mutex};
        cancelled = true;
      }
      cv.notify_all();
    },
  };
  auto lock = std::unique_lock{mutex};
  cv.wait_until(lock, wake_at, [&] {
    return cancelled;
  });
  if (cancelled or is_cancelled(options) or is_expired(options)) {
    return false;
  }
  return true;
}

} // namespace detail
} // namespace tenzir::storage
