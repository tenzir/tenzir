//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/async_object_store.hpp"

#include "tenzir/async/blocking_executor.hpp"
#include "tenzir/async/result.hpp"
#include "tenzir/async/semaphore.hpp"
#include "tenzir/detail/scope_guard.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/detail/retry.hpp"

#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/DetachOnCancel.h>
#include <folly/coro/Timeout.h>
#include <folly/coro/WithCancellation.h>
#include <folly/futures/Future.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <limits>
#include <memory>
#include <tuple>
#include <utility>
#include <vector>

namespace tenzir::storage {

namespace {

constexpr auto max_timeout_duration
  = std::chrono::duration_cast<folly::HighResDuration>(
    std::chrono::hours{24 * 365});

/// Destroying a reader can close an HTTP stream. Destroying a writer can issue
/// an abort request with its own deadline. Neither belongs on the event loop.
template <class T>
auto drop_stream(Box<T> stream) noexcept -> void {
  try {
    // spawn_blocking enqueues eagerly. Drop the wait handle, not the stream.
    std::ignore = spawn_blocking([stream = std::move(stream)] {});
  } catch (...) {
    // If submission fails, the local owner still performs RAII cleanup.
  }
}

/// Runs a blocking callable on BlockingExecutor under retry_async, merging
/// ambient coroutine cancellation with CallOptions::cancel_token and enforcing
/// CallOptions::deadline via folly::coro::timeout + detachOnCancel.
template <class F>
auto run_blocking_op(Provider provider, RetryPolicy retry, Op op,
                     std::string location, bool allow_retry,
                     CallOptions options, F fn,
                     bool retry_if_maybe_applied = true)
  -> Task<std::invoke_result_t<F&, CallOptions const&>> {
  using ResultType = std::invoke_result_t<F&, CallOptions const&>;
  auto const mutating = is_mutating(op);
  co_return co_await detail::retry_async(
    retry, std::move(options), allow_retry,
    [provider, op, location = std::move(location), mutating,
     fn = std::move(fn)](
      CallOptions const& attempt_options) mutable -> Task<ResultType> {
      auto ambient = co_await folly::coro::co_current_cancellation_token;
      if (ambient.isCancellationRequested()) {
        co_yield folly::coro::co_stopped_may_throw;
      }
      if (attempt_options.cancel_token.isCancellationRequested()) {
        co_return Err{
          detail::make_cancelled_error(provider, op, location, false)};
      }
      auto remaining = remaining_time(attempt_options);
      if (remaining
          and *remaining <= std::chrono::steady_clock::duration::zero()) {
        co_return Err{
          detail::make_timeout_error(provider, op, location, false)};
      }
      auto local_cancel = folly::CancellationSource{};
      auto cancel_on_exit = tenzir::detail::scope_guard{[&]() noexcept {
        local_cancel.requestCancellation();
      }};
      auto wait_token = folly::cancellation_token_merge(
        ambient, attempt_options.cancel_token);
      auto blocking_options = CallOptions{
        .deadline = attempt_options.deadline,
        .cancel_token
        = folly::cancellation_token_merge(wait_token, local_cancel.getToken()),
      };
      auto work = folly::coro::detachOnCancel(spawn_blocking(
        [fn, blocking_options = std::move(blocking_options)]() mutable {
          return fn(blocking_options);
        }));
      auto awaited = AsyncResult<ResultType>{};
      if (remaining) {
        auto clamped = std::min(
          std::chrono::duration_cast<folly::HighResDuration>(*remaining),
          max_timeout_duration);
        awaited = co_await async_result(folly::coro::co_withCancellation(
          wait_token, folly::coro::timeout(std::move(work), clamped)));
      } else {
        awaited = co_await async_result(
          folly::coro::co_withCancellation(wait_token, std::move(work)));
      }
      if (awaited.is_exception()
          and awaited.exception()
                .template is_compatible_with<folly::FutureTimeout>()) {
        local_cancel.requestCancellation();
        co_return Err{
          detail::make_timeout_error(provider, op, location, mutating)};
      }
      if (awaited.is_cancelled()) {
        local_cancel.requestCancellation();
        if (ambient.isCancellationRequested()) {
          co_yield folly::coro::co_stopped_may_throw;
        }
        co_return Err{
          detail::make_cancelled_error(provider, op, location, mutating)};
      }
      cancel_on_exit.disable();
      co_return std::move(awaited).value();
    },
    retry_if_maybe_applied);
}

/// Acquires an async Semaphore gate (never occupying a BlockingExecutor thread
/// while waiting for an earlier detached blocking call to finish), then runs
/// fn on BlockingExecutor while holding the permit until the worker returns.
///
/// If the caller times out or cancels mid-flight, sets *indeterminate_flag
/// (when non-null) so subsequent operations fail deterministically.
template <class StatePtr, class F>
auto run_serialized_blocking(StatePtr state, Semaphore& gate,
                             std::atomic<bool>* indeterminate_flag,
                             Provider provider, Op op, std::string location,
                             CallOptions options, F fn)
  -> Task<std::invoke_result_t<F&, CallOptions const&>> {
  using ResultType = std::invoke_result_t<F&, CallOptions const&>;
  auto const mutating = is_mutating(op);
  auto ambient = co_await folly::coro::co_current_cancellation_token;
  if (ambient.isCancellationRequested()) {
    co_yield folly::coro::co_stopped_may_throw;
  }
  // Cancellation or deadline expiry BEFORE underlying blocking work starts
  // leaves the reader/writer position deterministic — do NOT mark
  // indeterminate_flag here.
  if (options.cancel_token.isCancellationRequested()) {
    co_return Err{detail::make_cancelled_error(provider, op, location, false)};
  }
  auto wait_token
    = folly::cancellation_token_merge(ambient, options.cancel_token);
  auto remaining = remaining_time(options);
  if (remaining and *remaining <= std::chrono::steady_clock::duration::zero()) {
    co_return Err{detail::make_timeout_error(provider, op, location, false)};
  }
  // Acquire serialization gate asynchronously before touching BlockingExecutor.
  auto acquired = AsyncResult<SemaphorePermit>{};
  if (remaining) {
    auto clamped
      = std::min(std::chrono::duration_cast<folly::HighResDuration>(*remaining),
                 max_timeout_duration);
    acquired = co_await async_result(folly::coro::co_withCancellation(
      wait_token, folly::coro::timeout(gate.acquire(), clamped)));
  } else {
    acquired = co_await async_result(
      folly::coro::co_withCancellation(wait_token, gate.acquire()));
  }
  if (acquired.is_exception()
      and acquired.exception()
            .template is_compatible_with<folly::FutureTimeout>()) {
    co_return Err{detail::make_timeout_error(provider, op, location, false)};
  }
  if (acquired.is_cancelled()) {
    if (ambient.isCancellationRequested()) {
      co_yield folly::coro::co_stopped_may_throw;
    }
    co_return Err{detail::make_cancelled_error(provider, op, location, false)};
  }
  auto permit = std::move(acquired).value();
  // Recheck cancellation and deadline after acquiring the semaphore and BEFORE
  // launching blocking I/O so we still avoid invalidating untouched state.
  if (ambient.isCancellationRequested()) {
    permit.release();
    co_yield folly::coro::co_stopped_may_throw;
  }
  if (options.cancel_token.isCancellationRequested()) {
    permit.release();
    co_return Err{detail::make_cancelled_error(provider, op, location, false)};
  }
  if (auto rem_after = remaining_time(options);
      rem_after and *rem_after <= std::chrono::steady_clock::duration::zero()) {
    permit.release();
    co_return Err{detail::make_timeout_error(provider, op, location, false)};
  }
  // Both the worker and the waiter must finish before the next operation
  // starts. In particular, the worker may return before the waiter learns
  // that it lost a race with cancellation and marks the stream invalid.
  // Destroy the permit before the state that owns its semaphore.
  struct HeldPermit {
    StatePtr state;
    SemaphorePermit permit;
  };
  auto held
    = Arc<HeldPermit>{std::in_place, std::move(state), std::move(permit)};
  auto local_cancel = folly::CancellationSource{};
  auto cancel_on_exit = tenzir::detail::scope_guard{[&]() noexcept {
    if (indeterminate_flag != nullptr) {
      indeterminate_flag->store(true, std::memory_order_release);
    }
    local_cancel.requestCancellation();
  }};
  auto blocking_options = CallOptions{
    .deadline = options.deadline,
    .cancel_token
    = folly::cancellation_token_merge(wait_token, local_cancel.getToken()),
  };
  auto work = folly::coro::detachOnCancel(
    spawn_blocking([held, fn = std::move(fn),
                    blocking_options = std::move(blocking_options)]() mutable {
      return fn(blocking_options);
    }));
  auto rem2 = remaining_time(options);
  auto awaited = AsyncResult<ResultType>{};
  if (rem2) {
    auto dur = std::max(std::chrono::steady_clock::duration::zero(), *rem2);
    auto clamped
      = std::min(std::chrono::duration_cast<folly::HighResDuration>(dur),
                 max_timeout_duration);
    awaited = co_await async_result(folly::coro::co_withCancellation(
      wait_token, folly::coro::timeout(std::move(work), clamped)));
  } else {
    awaited = co_await async_result(
      folly::coro::co_withCancellation(wait_token, std::move(work)));
  }
  if (awaited.is_exception()
      and awaited.exception()
            .template is_compatible_with<folly::FutureTimeout>()) {
    if (indeterminate_flag != nullptr) {
      indeterminate_flag->store(true, std::memory_order_release);
    }
    local_cancel.requestCancellation();
    co_return Err{detail::make_timeout_error(provider, op, location, mutating)};
  }
  if (awaited.is_cancelled()) {
    if (indeterminate_flag != nullptr) {
      indeterminate_flag->store(true, std::memory_order_release);
    }
    local_cancel.requestCancellation();
    if (ambient.isCancellationRequested()) {
      co_yield folly::coro::co_stopped_may_throw;
    }
    co_return Err{
      detail::make_cancelled_error(provider, op, location, mutating)};
  }
  cancel_on_exit.disable();
  co_return std::move(awaited).value();
}

} // namespace

// ── AsyncObjectReader ───────────────────────────────────────────────────────

struct AsyncObjectReader::State {
  State(Box<ObjectReader> r, std::string loc, RetryPolicy pol)
    : reader{std::move(r)},
      info{reader->info()},
      provider{reader->provider()},
      location{std::move(loc)},
      retry{pol} {
  }

  ~State() {
    drop_stream(std::move(reader));
  }

  mutable Semaphore gate{1};
  mutable std::atomic<bool> indeterminate{false};
  mutable Box<ObjectReader> reader;
  ObjectInfo info;
  Provider provider;
  std::string location;
  RetryPolicy retry;

  static auto
  read_chunk(Arc<State const> state, size_t max_bytes, CallOptions options)
    -> Task<Result<chunk_ptr, Error>> {
    auto const prov = state->provider;
    auto loc = state->location;
    auto const retry = state->retry;
    return detail::retry_async(
      retry, std::move(options), true,
      [state = std::move(state), prov, loc = std::move(loc),
       max_bytes](CallOptions const& opts) -> Task<Result<chunk_ptr, Error>> {
        auto& gate = state->gate;
        auto* indet = &state->indeterminate;
        co_return co_await run_serialized_blocking(
          state, gate, indet, prov, Op::read, loc, opts,
          [state, max_bytes](
            CallOptions const& call_opts) -> Result<chunk_ptr, Error> {
            if (state->indeterminate.load(std::memory_order_acquire)) {
              return Err{detail::make_error(
                ErrorKind::backend, state->provider, Op::read, state->location,
                "reader invalidated after cancelled or timed-out read")};
            }
            if (max_bytes == 0) {
              return chunk::make_empty();
            }
            auto buf = std::vector<std::byte>(max_bytes);
            auto res = state->reader->read(buf, call_opts);
            if (res.is_err()) {
              auto const kind = res.unwrap_err().kind;
              if (kind == ErrorKind::cancelled
                  or (kind == ErrorKind::timeout and is_expired(call_opts))) {
                state->indeterminate.store(true, std::memory_order_release);
              }
              return Err{std::move(res).unwrap_err()};
            }
            auto n = std::move(res).unwrap();
            if (n == 0) {
              return chunk::make_empty();
            }
            buf.resize(n);
            return chunk::make(std::move(buf));
          });
      });
  }
};

AsyncObjectReader::AsyncObjectReader(Box<ObjectReader> reader,
                                     std::string location, RetryPolicy retry)
  : state_{std::in_place, std::move(reader), std::move(location), retry} {
}

auto AsyncObjectReader::provider() const -> Provider {
  return state_->provider;
}

auto AsyncObjectReader::info() const -> ObjectInfo const& {
  return state_->info;
}

auto AsyncObjectReader::read(size_t max_bytes, CallOptions options)
  -> Task<Result<chunk_ptr, Error>> {
  return State::read_chunk(state_, max_bytes, std::move(options));
}

auto AsyncObjectReader::read_all(Option<uint64_t> max_bytes,
                                 CallOptions options)
  -> Task<Result<std::string, Error>> {
  // Capture state_ eagerly before returning a lazy Task so destroying a
  // temporary AsyncObjectReader before co_await never dangles.
  auto state = state_;
  auto impl = [](Arc<State const> st, Option<uint64_t> limit,
                 CallOptions call_opts) -> Task<Result<std::string, Error>> {
    using namespace si_literals;
    auto const prov = st->provider;
    auto const loc = st->location;
    auto out = std::string{};
    while (true) {
      auto next_size = size_t{64_Ki};
      if (limit) {
        if (out.size() > *limit) {
          co_return Err{detail::make_error(ErrorKind::limit_exceeded, prov,
                                           Op::read, loc,
                                           "object exceeds max_bytes limit")};
        }
        auto const remaining = *limit - out.size();
        auto const cap = remaining < std::numeric_limits<uint64_t>::max()
                           ? std::min<uint64_t>(next_size, remaining + 1)
                           : static_cast<uint64_t>(next_size);
        next_size = static_cast<size_t>(cap);
      }
      auto part = co_await State::read_chunk(st, next_size, call_opts);
      if (part.is_err()) {
        co_return Err{std::move(part).unwrap_err()};
      }
      auto chunk = std::move(part).unwrap();
      if (not chunk or chunk->size() == 0) {
        co_return out;
      }
      if (limit and out.size() + chunk->size() > *limit) {
        co_return Err{detail::make_error(ErrorKind::limit_exceeded, prov,
                                         Op::read, loc,
                                         "object exceeds max_bytes limit")};
      }
      out.append(reinterpret_cast<char const*>(chunk->data()), chunk->size());
    }
  };
  return impl(std::move(state), max_bytes, std::move(options));
}

// ── AsyncObjectWriter ───────────────────────────────────────────────────────

struct AsyncObjectWriter::State {
  State(Box<ObjectWriter> w, std::string loc, RetryPolicy pol)
    : writer{std::move(w)},
      provider{writer->provider()},
      location{std::move(loc)},
      retry{pol} {
  }

  ~State() {
    drop_stream(std::move(writer));
  }

  mutable Semaphore gate{1};
  mutable std::atomic<bool> failed{false};
  mutable Box<ObjectWriter> writer;
  Provider provider;
  std::string location;
  RetryPolicy retry;
};

AsyncObjectWriter::AsyncObjectWriter(Box<ObjectWriter> writer,
                                     std::string location, RetryPolicy retry)
  : state_{std::in_place, std::move(writer), std::move(location), retry} {
}

auto AsyncObjectWriter::provider() const -> Provider {
  return state_->provider;
}

auto AsyncObjectWriter::write(chunk_ptr bytes, CallOptions options)
  -> Task<Result<void, Error>> {
  auto state = state_;
  auto const prov = state->provider;
  auto loc = state->location;
  auto& gate = state->gate;
  auto* failed = &state->failed;
  return run_serialized_blocking(
    state, gate, failed, prov, Op::write, std::move(loc), std::move(options),
    [state,
     bytes = std::move(bytes)](CallOptions const& opts) -> Result<void, Error> {
      if (state->failed.load(std::memory_order_acquire)) {
        return Err{detail::make_error(
          ErrorKind::invalid_argument, state->provider, Op::write,
          state->location, "writer is permanently failed; call abort()")};
      }
      // Even an empty write must check the underlying writer's closed state.
      auto span = bytes
                    ? std::span<std::byte const>{bytes->data(), bytes->size()}
                    : std::span<std::byte const>{};
      auto res = state->writer->write(span, opts);
      if (res.is_err()) {
        state->failed.store(true, std::memory_order_release);
      }
      return res;
    });
}

auto AsyncObjectWriter::write(std::string bytes, CallOptions options)
  -> Task<Result<void, Error>> {
  return write(chunk::make(std::move(bytes)), std::move(options));
}

auto AsyncObjectWriter::commit(CallOptions options)
  -> Task<Result<ObjectInfo, Error>> {
  auto state = state_;
  auto const prov = state->provider;
  auto loc = state->location;
  auto& gate = state->gate;
  auto* failed = &state->failed;
  return run_serialized_blocking(
    state, gate, failed, prov, Op::commit, std::move(loc), std::move(options),
    [state](CallOptions const& opts) -> Result<ObjectInfo, Error> {
      if (state->failed.load(std::memory_order_acquire)) {
        return Err{detail::make_error(
          ErrorKind::invalid_argument, state->provider, Op::commit,
          state->location, "writer is permanently failed; call abort()")};
      }
      auto res = state->writer->commit(opts);
      if (res.is_err()) {
        state->failed.store(true, std::memory_order_release);
      }
      return res;
    });
}

auto AsyncObjectWriter::abort(CallOptions options)
  -> Task<Result<void, Error>> {
  auto state = state_;
  auto const prov = state->provider;
  auto loc = state->location;
  auto const retry = state->retry;
  return detail::retry_async(
    retry, std::move(options), true,
    [state = std::move(state), prov, loc = std::move(loc)](
      CallOptions const& opts) -> Task<Result<void, Error>> {
      auto& gate = state->gate;
      // Abort is always allowed even when state->failed is true.
      co_return co_await run_serialized_blocking(
        state, gate, nullptr, prov, Op::abort, loc, opts,
        [state](CallOptions const& call_opts) -> Result<void, Error> {
          return state->writer->abort(call_opts);
        });
    });
}

// ── AsyncObjectStore ────────────────────────────────────────────────────────

AsyncObjectStore::AsyncObjectStore(Arc<ObjectStore const> store,
                                   RetryPolicy retry)
  : store_{std::move(store)}, retry_{retry} {
}

auto AsyncObjectStore::store() const -> Arc<ObjectStore const> const& {
  return store_;
}

auto AsyncObjectStore::retry_policy() const -> RetryPolicy const& {
  return retry_;
}

auto AsyncObjectStore::provider() const -> Provider {
  return store_->provider();
}

auto AsyncObjectStore::describe(std::string_view key) const -> std::string {
  return store_->describe(key);
}

auto AsyncObjectStore::head(std::string key, CallOptions options) const
  -> Task<Result<ObjectInfo, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(key);
  return run_blocking_op(
    prov, retry_, Op::head, std::move(loc), true, std::move(options),
    [store = std::move(store), key = std::move(key)](CallOptions const& opts) {
      return store->head(key, opts);
    });
}

auto AsyncObjectStore::get(std::string key, GetOptions get_options,
                           CallOptions options) const
  -> Task<Result<ObjectData, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(key);
  return run_blocking_op(
    prov, retry_, Op::get, std::move(loc), true, std::move(options),
    [store = std::move(store), key = std::move(key),
     get_options = std::move(get_options)](CallOptions const& opts) {
      return store->get(key, get_options, opts);
    });
}

auto AsyncObjectStore::open_read(std::string key, ReadOptions read_options,
                                 CallOptions options) const
  -> Task<Result<AsyncObjectReader, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(key);
  // Hand retries to AsyncObjectReader (non-blocking async backoff) and disable
  // sync per-chunk retries on the underlying ObjectReader to avoid multiplying
  // retry attempts across layers.
  auto const reader_retry = read_options.retry.value_or(retry_);
  read_options.retry = RetryPolicy::disabled();
  return run_blocking_op(
    prov, retry_, Op::open_read, loc, true, std::move(options),
    [store = std::move(store), key = std::move(key),
     read_options = std::move(read_options), loc, reader_retry](
      CallOptions const& opts) -> Result<AsyncObjectReader, Error> {
      TRY(auto reader, store->open_read(key, read_options, opts));
      return AsyncObjectReader{std::move(reader), loc, reader_retry};
    });
}

auto AsyncObjectStore::put(std::string key, chunk_ptr bytes,
                           PutOptions put_options, CallOptions options) const
  -> Task<Result<ObjectInfo, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(key);
  auto const allow = allows_retry(put_options.condition);
  return run_blocking_op(
    prov, retry_, Op::put, std::move(loc), allow, std::move(options),
    [store = std::move(store), key = std::move(key), bytes = std::move(bytes),
     put_options = std::move(put_options)](CallOptions const& opts) {
      auto span = bytes
                    ? std::span<std::byte const>{bytes->data(), bytes->size()}
                    : std::span<std::byte const>{};
      return store->put(key, span, put_options, opts);
    });
}

auto AsyncObjectStore::put(std::string key, std::string bytes,
                           PutOptions put_options, CallOptions options) const
  -> Task<Result<ObjectInfo, Error>> {
  return put(std::move(key), chunk::make(std::move(bytes)),
             std::move(put_options), std::move(options));
}

auto AsyncObjectStore::open_write(std::string key, WriteOptions write_options,
                                  CallOptions options) const
  -> Task<Result<AsyncObjectWriter, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(key);
  auto const writer_retry = write_options.retry.value_or(retry_);
  write_options.retry = writer_retry;
  auto const allow = allows_retry(write_options.condition);
  return run_blocking_op(
    prov, retry_, Op::open_write, loc, allow, std::move(options),
    [store = std::move(store), key = std::move(key),
     write_options = std::move(write_options), loc, writer_retry](
      CallOptions const& opts) -> Result<AsyncObjectWriter, Error> {
      TRY(auto writer, store->open_write(key, write_options, opts));
      return AsyncObjectWriter{std::move(writer), loc, writer_retry};
    });
}

auto AsyncObjectStore::list(ListOptions list_options, CallOptions options) const
  -> Task<Result<ListPage, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(list_options.prefix);
  return run_blocking_op(
    prov, retry_, Op::list, std::move(loc), true, std::move(options),
    [store = std::move(store),
     list_options = std::move(list_options)](CallOptions const& opts) {
      return store->list(list_options, opts);
    });
}

auto AsyncObjectStore::list_all(std::string prefix, CallOptions options) const
  -> Task<Result<std::vector<ObjectInfo>, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(prefix);
  return run_blocking_op(prov, retry_, Op::list, std::move(loc), true,
                         std::move(options),
                         [store = std::move(store),
                          prefix = std::move(prefix)](CallOptions const& opts) {
                           return store->list_all(prefix, opts);
                         });
}

auto AsyncObjectStore::remove(std::string key, CallOptions options) const
  -> Task<Result<void, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(key);
  return run_blocking_op(
    prov, retry_, Op::remove, std::move(loc), true, std::move(options),
    [store = std::move(store), key = std::move(key)](CallOptions const& opts) {
      return store->remove(key, opts);
    });
}

auto AsyncObjectStore::remove_many(std::vector<std::string> keys,
                                   CallOptions options) const
  -> Task<Result<void, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe();
  return run_blocking_op(prov, retry_, Op::remove_many, std::move(loc), true,
                         std::move(options),
                         [store = std::move(store),
                          keys = std::move(keys)](CallOptions const& opts) {
                           return store->remove_many(keys, opts);
                         });
}

auto AsyncObjectStore::copy(std::string src_key, std::string dst_key,
                            CallOptions options) const
  -> Task<Result<ObjectInfo, Error>> {
  auto store = store_;
  auto const prov = store->provider();
  auto loc = store->describe(dst_key);
  // Never retry after an indeterminate copy (maybe_applied == true): a retry
  // could re-read a newer source version and overwrite the already-copied
  // destination.
  return run_blocking_op(
    prov, retry_, Op::copy, std::move(loc), true, std::move(options),
    [store = std::move(store), src_key = std::move(src_key),
     dst_key = std::move(dst_key)](CallOptions const& opts) {
      return store->copy(src_key, dst_key, opts);
    },
    /*retry_if_maybe_applied=*/false);
}

} // namespace tenzir::storage
