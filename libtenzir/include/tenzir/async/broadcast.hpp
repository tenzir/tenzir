//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/async/bounded_queue.hpp"
#include "tenzir/async/task.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/scope_guard.hpp"

#include <folly/concurrency/AtomicSharedPtr.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

namespace tenzir {

enum class BroadcastMode { buffered, latest };

/// Bounded fanout with independently owned, move-only receivers.
///
/// buffered drops new values when a receiver is full and permits concurrent
/// publishers without taking the registry lock.
/// Publishers must have joined before close(); accepted values precede closure.
/// latest serializes delivery, coalesces concurrent publications, and
/// permits close() during delivery, including reentrant close from a receiver.
/// It needs two queue slots: one pending value and one assigned to a suspended
/// receive. Closing replaces unread values in this mode.
///
/// A receiver retains its queue and only a weak link to the registry.
/// Destroying or cancelling it detaches immediately; closing it detaches it
/// but keeps what it holds. Destroying the broadcaster closes its receivers;
/// closing with a final value delivers that value before EOF and retains it
/// for subscriptions created after closure.
template <class T, BroadcastMode Mode = BroadcastMode::buffered>
class Broadcast {
  struct Message {
    Option<T> value;
    bool final = false;
  };
  struct Queue : BoundedQueue<Message> {
    using BoundedQueue<Message>::BoundedQueue;
    // The values that did not fit, since the receiver last took the count.
    std::atomic<uint64_t> dropped = 0;

    auto deliver(Message const& message) -> void {
      if (message.final) {
        // Sender closure is serialized with publication in both modes.
        if (deliveries.fetch_or(closed) == 0) {
          if constexpr (Mode == BroadcastMode::latest) {
            std::ignore = this->try_dequeue();
          }
          this->force_enqueue(message);
        }
        return;
      }
      auto current = deliveries.load();
      do {
        if (current & closed) {
          return;
        }
      } while (not deliveries.compare_exchange_weak(current, current + 1));
      // Enqueue may resume a receiver that closes us inline. The last
      // publisher completes that close, without waiting on itself.
      auto done = detail::scope_guard{[this]() noexcept {
        if (deliveries.fetch_sub(1) == closed + 1) {
          this->force_enqueue(Message{None{}, true});
        }
      }};
      if constexpr (Mode == BroadcastMode::latest) {
        std::ignore = this->try_dequeue();
      }
      auto accepted = this->try_enqueue(message);
      if constexpr (Mode == BroadcastMode::latest) {
        TENZIR_ASSERT(accepted);
      } else if (not accepted) {
        dropped.fetch_add(1, std::memory_order_relaxed);
      }
    }

    auto close() -> void {
      if (deliveries.fetch_or(closed) == 0) {
        this->force_enqueue(Message{None{}, true});
      }
    }

  private:
    // Admission and closure must be one atomic decision, even for publishers
    // that took a snapshot of the registry before this queue detached.
    static constexpr auto closed = uint64_t{1} << 63;
    std::atomic<uint64_t> deliveries = 0;
  };
  using Readers = std::vector<std::weak_ptr<Queue>>;

  struct State {
    explicit State(uint32_t capacity) : capacity{capacity} {
      TENZIR_ASSERT(capacity > 0);
      TENZIR_ASSERT(Mode != BroadcastMode::latest or capacity == 2);
    }

    auto subscribe(Option<uint32_t> queue_capacity) -> Arc<Queue> {
      TENZIR_ASSERT(Mode != BroadcastMode::latest or not queue_capacity);
      auto queue = Arc<Queue>{queue_capacity.value_or(capacity)};
      auto lock = std::unique_lock{mutex};
      if (closed) {
        auto final = Message{terminal, true};
        lock.unlock();
        queue->deliver(final);
      } else {
        auto current = readers.load();
        auto next = current ? *current : Readers{};
        next.emplace_back(Arc{queue}.into_shared());
        readers.store(std::make_shared<Readers const>(std::move(next)));
      }
      return queue;
    }

    auto detach(Queue const* queue) -> void {
      auto lock = std::unique_lock{mutex};
      if (auto current = readers.load()) {
        auto next = *current;
        std::erase_if(next, [&](auto const& entry) {
          auto value = entry.lock();
          return not value or value.get() == queue;
        });
        readers.store(next.empty()
                        ? nullptr
                        : std::make_shared<Readers const>(std::move(next)));
      }
    }

    static auto deliver(Readers const& readers, Message const& message)
      -> void {
      for (auto const& reader : readers) {
        if (auto queue = reader.lock()) {
          queue->deliver(message);
        }
      }
    }

    auto publish(T const& value) -> void {
      if constexpr (Mode == BroadcastMode::buffered) {
        if (auto current = readers.load()) {
          deliver(*current, Message{value});
        }
      } else {
        auto lock = std::unique_lock{mutex};
        if (not closed) {
          pending = Message{value};
          drain(lock);
        }
      }
    }

    auto close(Option<T> final) -> void {
      auto lock = std::unique_lock{mutex};
      if (closed) {
        return;
      }
      closed = true;
      terminal = std::move(final);
      auto message = Message{terminal, true};
      if constexpr (Mode == BroadcastMode::latest) {
        pending = std::move(message);
        drain(lock);
      } else {
        auto current = readers.exchange(nullptr);
        lock.unlock();
        if (current) {
          deliver(*current, message);
        }
      }
    }

    auto drain(std::unique_lock<std::mutex>& lock) -> void {
      if (publishing) {
        return;
      }
      publishing = true;
      while (pending) {
        auto message = *std::exchange(pending, None{});
        auto current
          = message.final ? readers.exchange(nullptr) : readers.load();
        lock.unlock();
        if (current) {
          deliver(*current, message);
        }
        lock.lock();
      }
      publishing = false;
    }

    uint32_t capacity;
    // Registry changes and latest-value delivery are serialized, but never hold
    // the mutex while waking receivers: resumed code may detach or publish.
    std::mutex mutex;
    folly::atomic_shared_ptr<Readers const> readers;
    bool closed = false;
    Option<T> terminal;
    bool publishing = false;
    Option<Message> pending;
  };

public:
  class Receiver {
  public:
    Receiver() = default;
    ~Receiver() {
      reset();
    }
    Receiver(Receiver&& other) noexcept
      : queue_{std::exchange(other.queue_, None{})},
        close_queue_{std::move(other.close_queue_)},
        state_{std::move(other.state_)} {
    }
    auto operator=(Receiver&& other) noexcept -> Receiver& {
      if (this != &other) {
        reset();
        queue_ = std::exchange(other.queue_, None{});
        close_queue_ = std::move(other.close_queue_);
        state_ = std::move(other.state_);
      }
      return *this;
    }
    Receiver(Receiver const&) = delete;
    auto operator=(Receiver const&) -> Receiver& = delete;

    /// One receive may be in flight; join it before moving or destroying the
    /// receiver. Cancellation detaches this receiver.
    auto recv() -> Task<Option<T>> {
      if (not queue_) {
        co_return None{};
      }
      auto detach = detail::scope_guard{[&]() noexcept {
        reset();
      }};
      co_await folly::coro::co_safe_point;
      auto message = co_await (*queue_)->dequeue();
      detach.disable();
      if (message.final) {
        // Put back without its value, so that every later receive ends too.
        (*queue_)->force_enqueue(Message{None{}, true});
      }
      co_return std::move(message.value);
    }

    /// Detaches this receiver and ends it after already admitted deliveries.
    /// May run while a receive is in flight or being cancelled.
    auto close() -> void {
      if (auto queue = close_queue_.lock()) {
        if (auto state = state_.lock()) {
          state->detach(queue.get());
        }
        queue->close();
      }
    }

    /// How many values this receiver lost because its queue was full, since
    /// the last call.
    auto take_dropped() -> uint64_t {
      if (not queue_) {
        return 0;
      }
      return (*queue_)->dropped.exchange(0, std::memory_order_relaxed);
    }

  private:
    friend class Broadcast;
    auto reset() -> void {
      if (queue_) {
        if (auto state = state_.lock()) {
          state->detach(&**queue_);
        }
        queue_ = None{};
      }
    }
    Option<Arc<Queue>> queue_;
    // Cancellation releases queue_. Both weak references remain immutable
    // while close() can run, so it can acquire its own strong references.
    std::weak_ptr<Queue> close_queue_;
    std::weak_ptr<State> state_;
  };

  explicit Broadcast(uint32_t capacity = 2) : state_{std::in_place, capacity} {
  }
  ~Broadcast() {
    state_->close(None{});
  }
  Broadcast(Broadcast const&) = delete;
  auto operator=(Broadcast const&) -> Broadcast& = delete;

  /// A receiver with a queue of `queue_capacity` values, or of the broadcast's
  /// capacity. Only `buffered` takes a capacity of its own: a smaller queue
  /// drops more of what a receiver falls behind on, but pins less of it.
  auto subscribe(Option<uint32_t> queue_capacity = None{}) -> Receiver {
    auto receiver = Receiver{};
    receiver.queue_ = state_->subscribe(queue_capacity);
    receiver.close_queue_ = Arc{*receiver.queue_}.into_shared();
    receiver.state_ = Arc{state_}.into_shared();
    return receiver;
  }
  auto has_receivers() const -> bool {
    return state_->readers.load() != nullptr;
  }
  auto publish(T const& value) -> void {
    auto state = state_;
    state->publish(value);
  }
  auto close(T final) -> void {
    auto state = state_;
    state->close(std::move(final));
  }
  /// Ends its receivers once they received what was published before.
  auto close() -> void {
    auto state = state_;
    state->close(None{});
  }

private:
  // Receivers use weak backlinks to detach safely after the sender is gone.
  Arc<State> state_;
};

} // namespace tenzir
