//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/async/task.hpp"
#include "tenzir/option.hpp"
#include "tenzir/result.hpp"
#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/retry.hpp"

#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/WithCancellation.h>

#include <chrono>
#include <concepts>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace tenzir::storage::detail {

/// Returns whether error is eligible for retry.
auto should_retry(Error const& error) -> bool;

/// Computes the backoff duration for 0-based retry attempt.
auto compute_backoff(RetryPolicy const& policy, uint32_t attempt,
                     Option<uint64_t> jitter_seed = None{})
  -> std::chrono::milliseconds;

/// Sleeps synchronously for up to delay, waking immediately if
/// options.cancel_token is cancelled or options.deadline elapses.
auto cancellable_sleep(std::chrono::milliseconds delay,
                       CallOptions const& options) -> bool;

/// Runs a synchronous operation returning Result<T, Error> under policy,
/// accumulating maybe_applied across every failed attempt.
template <class F>
  requires std::invocable<F&, CallOptions const&>
auto retry_sync(RetryPolicy const& policy, CallOptions const& options,
                bool allow_retry, F&& fn)
  -> std::invoke_result_t<F&, CallOptions const&> {
  auto attempt = uint32_t{0};
  auto any_maybe_applied = false;
  while (true) {
    auto result = std::invoke(fn, options);
    if (result.is_ok()) {
      return result;
    }
    auto err = std::move(result).unwrap_err();
    any_maybe_applied = any_maybe_applied or err.maybe_applied;
    err.maybe_applied = any_maybe_applied;
    if (not allow_retry or attempt >= policy.max_retries
        or not should_retry(err)) {
      return Err{std::move(err)};
    }
    if (is_cancelled(options)) {
      return Err{make_cancelled_error(err.provider, err.op, err.location,
                                      any_maybe_applied)};
    }
    if (is_expired(options)) {
      return Err{make_timeout_error(err.provider, err.op, err.location,
                                    any_maybe_applied)};
    }
    auto delay = compute_backoff(policy, attempt);
    if (not cancellable_sleep(delay, options)) {
      if (is_cancelled(options)) {
        return Err{make_cancelled_error(err.provider, err.op, err.location,
                                        any_maybe_applied)};
      }
      return Err{make_timeout_error(err.provider, err.op, err.location,
                                    any_maybe_applied)};
    }
    ++attempt;
  }
}

/// Runs an asynchronous operation returning Task<Result<T, Error>> under
/// policy, sleeping with cancellation-aware coroutine timers between retries
/// and accumulating maybe_applied across every failed attempt.
template <class F>
  requires std::invocable<F&, CallOptions const&>
auto retry_async(RetryPolicy policy, CallOptions options, bool allow_retry,
                 F fn, bool retry_if_maybe_applied = true)
  -> std::invoke_result_t<F&, CallOptions const&> {
  auto ambient = co_await folly::coro::co_current_cancellation_token;
  auto merged = folly::cancellation_token_merge(ambient, options.cancel_token);
  auto attempt = uint32_t{0};
  auto any_maybe_applied = false;
  while (true) {
    auto result = co_await std::invoke(fn, options);
    if (result.is_ok()) {
      co_return result;
    }
    auto err = std::move(result).unwrap_err();
    any_maybe_applied = any_maybe_applied or err.maybe_applied;
    err.maybe_applied = any_maybe_applied;
    if (not allow_retry or attempt >= policy.max_retries
        or not should_retry(err)
        or (not retry_if_maybe_applied and any_maybe_applied)) {
      co_return Err{std::move(err)};
    }
    if (merged.isCancellationRequested()) {
      if (ambient.isCancellationRequested()) {
        co_yield folly::coro::co_stopped_may_throw;
      }
      co_return Err{make_cancelled_error(err.provider, err.op, err.location,
                                         any_maybe_applied)};
    }
    auto remaining = remaining_time(options);
    if (remaining
        and *remaining <= std::chrono::steady_clock::duration::zero()) {
      co_return Err{make_timeout_error(err.provider, err.op, err.location,
                                       any_maybe_applied)};
    }
    auto delay = compute_backoff(policy, attempt);
    auto sleep_duration = std::chrono::steady_clock::duration{delay};
    auto hits_deadline = false;
    if (remaining and *remaining <= sleep_duration) {
      sleep_duration = *remaining;
      hits_deadline = true;
    }
    auto slept = co_await folly::coro::co_awaitTry(
      folly::coro::co_withCancellation(merged, sleep_for(sleep_duration)));
    if (slept.template hasException<folly::OperationCancelled>()) {
      if (ambient.isCancellationRequested()) {
        co_yield folly::coro::co_stopped_may_throw;
      }
      co_return Err{make_cancelled_error(err.provider, err.op, err.location,
                                         any_maybe_applied)};
    }
    if (slept.hasException()) {
      slept.throwUnlessValue();
    }
    if (hits_deadline or is_expired(options)) {
      co_return Err{make_timeout_error(err.provider, err.op, err.location,
                                       any_maybe_applied)};
    }
    ++attempt;
  }
}

} // namespace tenzir::storage::detail
