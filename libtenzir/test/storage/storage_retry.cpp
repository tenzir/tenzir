//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/detail/retry.hpp"
#include "tenzir/storage/retry.hpp"
#include "tenzir/test/test.hpp"

#include <folly/CancellationToken.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>

#include <atomic>
#include <chrono>
#include <thread>

namespace tenzir::storage {
namespace {

using namespace std::chrono_literals;

TEST("extreme call deadlines and retry delays do not overflow") {
  using Clock = std::chrono::steady_clock;
  auto far = deadline_after(Clock::duration::max());
  check(far == Clock::time_point::max());
  auto past = CallOptions{.deadline = Clock::time_point::min()};
  check(is_expired(past));
  check(*remaining_time(past) <= Clock::duration::zero());
  auto policy = RetryPolicy{.initial_delay = std::chrono::milliseconds::max(),
                            .max_delay = std::chrono::milliseconds::max(),
                            .jitter = 0.0};
  auto delay = detail::compute_backoff(policy, 1);
  check(delay > 0ms);
  check(delay <= std::chrono::duration_cast<std::chrono::milliseconds>(
          Clock::duration::max()));
}

TEST("allows_retry disables automatic retries for conditional puts") {
  check_eq(RetryPolicy{}.max_retries, uint32_t{0});
  check_eq(RetryPolicy::disabled().max_retries, uint32_t{0});
  check_eq(RetryPolicy::standard().max_retries, uint32_t{3});
  check(allows_retry(Unconditional{}));
  check(not allows_retry(IfAbsent{}));
  check(not allows_retry(IfMatch{.tag = Tag{"etag"}}));
}

TEST("compute_backoff grows exponentially and respects max_delay and jitter") {
  auto policy = RetryPolicy{
    .max_retries = 5,
    .initial_delay = 50ms,
    .max_delay = 250ms,
    .multiplier = 2.0,
    .jitter = 0.0,
  };
  check_eq(detail::compute_backoff(policy, 0), 50ms);
  check_eq(detail::compute_backoff(policy, 1), 100ms);
  check_eq(detail::compute_backoff(policy, 2), 200ms);
  check_eq(detail::compute_backoff(policy, 3), 250ms);
  check_eq(detail::compute_backoff(policy, 10), 250ms);
  policy.jitter = 0.25;
  for (uint64_t seed = 1; seed <= 16; ++seed) {
    auto d = detail::compute_backoff(policy, 1, seed);
    check(d >= 75ms and d <= 125ms);
  }
}

TEST("retry_sync retries transient errors and stops on non-retryable or "
     "conditional") {
  auto policy = RetryPolicy{
    .max_retries = 3,
    .initial_delay = 1ms,
    .max_delay = 5ms,
    .multiplier = 2.0,
    .jitter = 0.0,
  };
  auto calls = 0;
  auto res = detail::retry_sync(
    policy, CallOptions{}, true, [&](CallOptions const&) -> Result<int, Error> {
      ++calls;
      if (calls < 3) {
        return Err{detail::make_error(ErrorKind::unavailable, Provider::s3,
                                      Op::get, "s3://b/k", "temporary outage")};
      }
      return 42;
    });
  require(res.is_ok());
  check_eq(res.unwrap(), 42);
  check_eq(calls, 3);
  calls = 0;
  auto non_ret = detail::retry_sync(
    policy, CallOptions{}, true, [&](CallOptions const&) -> Result<int, Error> {
      ++calls;
      return Err{detail::make_error(ErrorKind::not_found, Provider::s3, Op::get,
                                    "s3://b/k", "missing")};
    });
  require(non_ret.is_err());
  check_eq(non_ret.unwrap_err().kind, ErrorKind::not_found);
  check_eq(calls, 1);
  // Conditional put (allow_retry = false) NEVER retries even on retryable error!
  calls = 0;
  auto cond = detail::retry_sync(
    policy, CallOptions{}, allows_retry(IfAbsent{}),
    [&](CallOptions const&) -> Result<int, Error> {
      ++calls;
      return Err{detail::make_error(ErrorKind::timeout, Provider::s3, Op::put,
                                    "s3://b/k", "timed out", true)};
    });
  require(cond.is_err());
  check_eq(cond.unwrap_err().kind, ErrorKind::timeout);
  check(cond.unwrap_err().maybe_applied);
  check_eq(calls, 1);
}

TEST("retry_sync wakes promptly on cancellation and deadline expiry") {
  auto policy = RetryPolicy{
    .max_retries = 5,
    .initial_delay = 5000ms,
    .max_delay = 5000ms,
    .multiplier = 1.0,
    .jitter = 0.0,
  };
  auto src = folly::CancellationSource{};
  auto canceller = std::thread{[&] {
    std::this_thread::sleep_for(25ms);
    src.requestCancellation();
  }};
  auto started = std::chrono::steady_clock::now();
  auto res = detail::retry_sync(
    policy, CallOptions{.cancel_token = src.getToken()}, true,
    [](CallOptions const&) -> Result<int, Error> {
      return Err{detail::make_error(ErrorKind::unavailable, Provider::s3,
                                    Op::get, "s3://b/k", "busy")};
    });
  canceller.join();
  auto elapsed = std::chrono::steady_clock::now() - started;
  require(res.is_err());
  check_eq(res.unwrap_err().kind, ErrorKind::cancelled);
  check(elapsed < 1000ms);
  started = std::chrono::steady_clock::now();
  auto timed = detail::retry_sync(
    policy, CallOptions{.deadline = deadline_after(30ms)}, true,
    [](CallOptions const&) -> Result<int, Error> {
      return Err{detail::make_error(ErrorKind::rate_limited, Provider::s3,
                                    Op::get, "s3://b/k", "slow down")};
    });
  elapsed = std::chrono::steady_clock::now() - started;
  require(timed.is_err());
  check_eq(timed.unwrap_err().kind, ErrorKind::timeout);
  check(elapsed < 1000ms);
}

TEST("retry_async retries transiently and cancels promptly") {
  auto policy = RetryPolicy{
    .max_retries = 3,
    .initial_delay = 2ms,
    .max_delay = 10ms,
    .multiplier = 2.0,
    .jitter = 0.0,
  };
  folly::coro::blockingWait([&]() -> Task<void> {
    auto calls = 0;
    auto ok = co_await detail::retry_async(
      policy, CallOptions{}, true,
      [&](CallOptions const&) -> Task<Result<int, Error>> {
        ++calls;
        if (calls < 2) {
          co_return Err{detail::make_error(ErrorKind::transport, Provider::gcs,
                                           Op::get, "gs://b/k", "reset")};
        }
        co_return 99;
      });
    require(ok.is_ok());
    check_eq(ok.unwrap(), 99);
    check_eq(calls, 2);
    auto slow_policy = RetryPolicy{
      .max_retries = 3,
      .initial_delay = 5000ms,
      .max_delay = 5000ms,
      .multiplier = 1.0,
      .jitter = 0.0,
    };
    auto src = folly::CancellationSource{};
    auto t = std::thread{[&] {
      std::this_thread::sleep_for(25ms);
      src.requestCancellation();
    }};
    auto started = std::chrono::steady_clock::now();
    auto cancelled = co_await detail::retry_async(
      slow_policy, CallOptions{.cancel_token = src.getToken()}, true,
      [](CallOptions const&) -> Task<Result<int, Error>> {
        co_return Err{detail::make_error(ErrorKind::unavailable,
                                         Provider::azure, Op::get,
                                         "https://a/c/k", "503")};
      });
    t.join();
    auto elapsed = std::chrono::steady_clock::now() - started;
    require(cancelled.is_err());
    check_eq(cancelled.unwrap_err().kind, ErrorKind::cancelled);
    check(elapsed < 1000ms);
  }());
}

TEST("retry_sync and retry_async accumulate maybe_applied across attempts") {
  auto policy = RetryPolicy{
    .max_retries = 3,
    .initial_delay = 1ms,
    .max_delay = 5ms,
    .multiplier = 2.0,
    .jitter = 0.0,
  };
  // Attempt 1 fails with maybe_applied=true (timeout); attempt 2 returns
  // non-retryable not_found with maybe_applied=false -> final error MUST keep
  // maybe_applied=true!
  auto calls = 0;
  auto sync_res = detail::retry_sync(
    policy, CallOptions{}, true, [&](CallOptions const&) -> Result<int, Error> {
      ++calls;
      if (calls == 1) {
        return Err{detail::make_error(ErrorKind::timeout, Provider::s3, Op::put,
                                      "s3://b/k", "timeout", true)};
      }
      return Err{detail::make_error(ErrorKind::not_found, Provider::s3, Op::put,
                                    "s3://b/k", "missing", false)};
    });
  require(sync_res.is_err());
  check_eq(sync_res.unwrap_err().kind, ErrorKind::not_found);
  check(sync_res.unwrap_err().maybe_applied);
  // Async retry: attempt 1 sets maybe_applied=true, then cancellation occurs
  // during backoff -> cancelled error MUST preserve maybe_applied=true!
  auto slow_policy = RetryPolicy{
    .max_retries = 3,
    .initial_delay = 5000ms,
    .max_delay = 5000ms,
    .multiplier = 1.0,
    .jitter = 0.0,
  };
  folly::coro::blockingWait([&]() -> Task<void> {
    auto src = folly::CancellationSource{};
    auto t = std::thread{[&] {
      std::this_thread::sleep_for(25ms);
      src.requestCancellation();
    }};
    auto res = co_await detail::retry_async(
      slow_policy, CallOptions{.cancel_token = src.getToken()}, true,
      [](CallOptions const&) -> Task<Result<int, Error>> {
        co_return Err{detail::make_error(ErrorKind::timeout, Provider::gcs,
                                         Op::put, "gs://b/k", "timeout", true)};
      });
    t.join();
    require(res.is_err());
    check_eq(res.unwrap_err().kind, ErrorKind::cancelled);
    check(res.unwrap_err().maybe_applied);
  }());
}

} // namespace
} // namespace tenzir::storage
