//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/option.hpp"

#include <tenzir/async.hpp>
#include <tenzir/async/notify.hpp>
#include <tenzir/async/task.hpp>
#include <tenzir/box.hpp>
#include <tenzir/logger.hpp>

#include <fmt/format.h>
#include <folly/coro/Collect.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/Task.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/EventHandler.h>
#include <folly/portability/Fcntl.h>
#include <folly/portability/Unistd.h>
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafkacpp.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#if defined(__linux__)
#  include <sys/eventfd.h>
#endif

namespace tenzir::plugins::kafka {

namespace detail {

/// File descriptors used to wake the queue waiter from librdkafka callbacks.
struct WakeupFd {
  int read = -1;
  int write = -1;
};

/// RAII wrapper for a raw librdkafka queue handle.
class QueueHandle {
public:
  static auto from_consumer(rd_kafka_t* client) -> QueueHandle {
    return QueueHandle{rd_kafka_queue_get_consumer(client)};
  }

  QueueHandle() = default;
  explicit QueueHandle(rd_kafka_queue_t* queue) : queue_{queue} {
  }

  ~QueueHandle() {
    reset();
  }

  QueueHandle(QueueHandle const&) = delete;
  auto operator=(QueueHandle const&) -> QueueHandle& = delete;

  QueueHandle(QueueHandle&& other) noexcept
    : queue_{std::exchange(other.queue_, nullptr)} {
  }

  auto operator=(QueueHandle&& other) noexcept -> QueueHandle& {
    if (this == &other) {
      return *this;
    }
    reset();
    queue_ = std::exchange(other.queue_, nullptr);
    return *this;
  }

  explicit operator bool() const {
    return queue_ != nullptr;
  }

  [[nodiscard]] auto get() const -> rd_kafka_queue_t* {
    return queue_;
  }

  [[nodiscard]] auto release() -> rd_kafka_queue_t* {
    return std::exchange(queue_, nullptr);
  }

private:
  auto reset() -> void {
    if (queue_ != nullptr) {
      rd_kafka_queue_destroy(queue_);
      queue_ = nullptr;
    }
  }

  rd_kafka_queue_t* queue_ = nullptr;
};

/// Formats a readable POSIX error string for diagnostics.
inline auto posix_error(std::string_view operation, int err) -> std::string {
  auto const code = std::error_code(err, std::generic_category());
  return fmt::format("{}: {}", operation, code.message());
}

/// Creates a non-blocking wakeup fd (eventfd on Linux, pipe elsewhere).
inline auto make_wakeup_fd() -> Result<WakeupFd, std::string> {
#if defined(__linux__)
  auto const fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (fd == -1) {
    return Err{posix_error("eventfd", errno)};
  }
  return WakeupFd{fd, fd};
#else
  int fds[2] = {-1, -1};
  if (::pipe(fds) == -1) {
    return Err{posix_error("pipe", errno)};
  }
  auto set_non_blocking = [](int fd) -> std::string {
    auto flags = ::fcntl(fd, F_GETFL, 0);
    if (flags == -1) {
      return posix_error("fcntl(F_GETFL)", errno);
    }
    if (::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1) {
      return posix_error("fcntl(F_SETFL)", errno);
    }
    if (::fcntl(fd, F_SETFD, FD_CLOEXEC) == -1) {
      return posix_error("fcntl(F_SETFD)", errno);
    }
    return std::string{};
  };
  if (auto err = set_non_blocking(fds[0]); not err.empty()) {
    ::close(fds[0]);
    ::close(fds[1]);
    return Err{std::move(err)};
  }
  if (auto err = set_non_blocking(fds[1]); not err.empty()) {
    ::close(fds[0]);
    ::close(fds[1]);
    return Err{std::move(err)};
  }
  return WakeupFd{fds[0], fds[1]};
#endif
}

/// Closes wakeup descriptors once; Linux eventfd uses the same descriptor twice.
inline auto close_wakeup_fd(WakeupFd const& fd) -> void {
  if (fd.read != -1 and fd.read == fd.write) {
    ::close(fd.read);
    return;
  }
  if (fd.read != -1) {
    ::close(fd.read);
  }
  if (fd.write != -1) {
    ::close(fd.write);
  }
}

/// Drains all pending bytes from the wakeup fd.
inline auto drain_fd(int fd) noexcept -> void {
  if (fd == -1) {
    return;
  }
  std::uint8_t buffer[64];
  for (;;) {
    auto const n = ::read(fd, buffer, sizeof(buffer));
    if (n > 0) {
      continue;
    }
    if (n == 0) {
      break;
    }
    if (errno == EAGAIN or errno == EWOULDBLOCK) {
      break;
    }
    break;
  }
}

} // namespace detail

/// Integrates librdkafka queue wakeups with folly coroutines.
///
/// librdkafka writes to an eventfd when the consumer queue becomes non-empty.
/// The event base only drains that fd and wakes the consumer. Consuming never
/// blocks, so the consumer may run on any executor.
class AsyncConsumerQueue final : private folly::EventHandler {
public:
  /// Move-only ownership wrapper for one `rd_kafka_message_t*`.
  class Message {
  public:
    Message() = default;

    explicit Message(rd_kafka_message_t* message) : message_{message} {
    }

    ~Message() {
      reset();
    }

    Message(Message const&) = delete;
    auto operator=(Message const&) -> Message& = delete;

    Message(Message&& other) noexcept
      : message_{std::exchange(other.message_, nullptr)} {
    }

    auto operator=(Message&& other) noexcept -> Message& {
      if (this == &other) {
        return *this;
      }
      reset();
      message_ = std::exchange(other.message_, nullptr);
      return *this;
    }

    /// Returns true when a message handle is present.
    explicit operator bool() const {
      return message_ != nullptr;
    }

    /// Returns the librdkafka message error code.
    [[nodiscard]] auto err() const -> rd_kafka_resp_err_t {
      if (not message_) {
        return RD_KAFKA_RESP_ERR__BAD_MSG;
      }
      return message_->err;
    }

    /// Returns a readable error string for the current message state.
    [[nodiscard]] auto errstr() const -> std::string {
      if (not message_) {
        return "invalid kafka message handle";
      }
      return std::string{rd_kafka_message_errstr(message_)};
    }

    /// Returns payload bytes, or an error when the message is malformed.
    [[nodiscard]] auto payload() const
      -> Result<std::span<const std::byte>, std::string> {
      if (not message_) {
        return Err{std::string{"missing kafka message handle"}};
      }
      if (message_->len == 0) {
        return std::span<const std::byte>{};
      }
      if (message_->payload == nullptr) {
        return Err{
          std::string{"kafka message payload is null with non-zero length"},
        };
      }
      auto* data = static_cast<const std::byte*>(message_->payload);
      return std::span<const std::byte>{data, message_->len};
    }

    /// A null Kafka value is a tombstone; a non-null empty value is not.
    [[nodiscard]] auto is_tombstone() const -> bool {
      return message_ and not message_->payload and message_->len == 0;
    }

    /// Borrow the last header value; a null value falls back to payload framing.
    auto last_header(char const* name)
      -> Result<Option<std::span<std::byte const>>, std::string> {
      auto* headers = static_cast<rd_kafka_headers_t*>(nullptr);
      auto err = rd_kafka_message_headers(message_, &headers);
      if (err == RD_KAFKA_RESP_ERR__NOENT) {
        return None{};
      }
      if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        return Err{std::string{rd_kafka_err2str(err)}};
      }
      auto const* value = static_cast<void const*>(nullptr);
      auto size = size_t{0};
      err = rd_kafka_header_get_last(headers, name, &value, &size);
      if (err == RD_KAFKA_RESP_ERR__NOENT
          or (err == RD_KAFKA_RESP_ERR_NO_ERROR and not value)) {
        return None{};
      }
      if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        return Err{std::string{rd_kafka_err2str(err)}};
      }
      return Option<std::span<std::byte const>>{
        std::span{static_cast<std::byte const*>(value), size}};
    }

    /// Returns the message payload length in bytes.
    [[nodiscard]] auto len() const -> size_t {
      return message_ ? message_->len : 0;
    }

    /// Returns the source partition id.
    [[nodiscard]] auto partition() const -> int32_t {
      return message_ ? message_->partition : -1;
    }

    /// Returns the source topic name.
    [[nodiscard]] auto topic() const -> std::string {
      if (not message_ or not message_->rkt) {
        return {};
      }
      return rd_kafka_topic_name(message_->rkt);
    }

    /// Returns the source offset for this message.
    [[nodiscard]] auto offset() const -> int64_t {
      return message_ ? message_->offset : 0;
    }

  private:
    /// Destroys the wrapped librdkafka message handle if present.
    auto reset() noexcept -> void {
      if (message_ != nullptr) {
        rd_kafka_message_destroy(message_);
        message_ = nullptr;
      }
    }

    rd_kafka_message_t* message_ = nullptr;
  };

  /// Result of waiting for and draining a message batch.
  struct MessageBatch {
    std::vector<Message> messages;
    bool timed_out = false;
  };

  /// Returns how a queue-notification wait completed.
  enum class NotificationWaitResult { notified, timed_out, stopped };

  // Construction stays funneled through this factory: it performs fallible
  // setup (consumer handle lookup, queue acquisition, and wakeup-fd creation)
  // before constructing the object. Keeping the constructor non-public avoids
  // bypassing these checks and creating a partially initialized queue wrapper.
  static auto
  make(folly::EventBase& event_base, RdKafka::KafkaConsumer& consumer)
    -> Result<Box<AsyncConsumerQueue>, std::string> {
    auto const client = consumer.c_ptr();
    if (client == nullptr) {
      return Err{std::string{"kafka consumer is missing underlying handle"}};
    }
    auto queue = detail::QueueHandle::from_consumer(client);
    if (not queue) {
      return Err{std::string{"failed to acquire consumer queue"}};
    }
    auto fds = detail::make_wakeup_fd();
    if (fds.is_err()) {
      return Err{std::move(fds).unwrap_err()};
    }
    auto wakeup_fd = std::move(fds).unwrap();
    auto result = Box<AsyncConsumerQueue>::from_non_null(
      std::unique_ptr<AsyncConsumerQueue>{
        new AsyncConsumerQueue(event_base, queue.release(), wakeup_fd)});
    return result;
  }

  ~AsyncConsumerQueue() override {
    request_stop();
    // Unregistering on the event base's thread also waits out a
    // `handlerReady()` that is running there, which uses this object.
    event_base_.runImmediatelyOrRunInEventBaseThreadAndWait([this] {
      unregisterHandler();
    });
    disable_events();
    detail::close_wakeup_fd(wakeup_fd_);
    if (queue_ != nullptr) {
      rd_kafka_queue_destroy(queue_);
    }
  }

  AsyncConsumerQueue(AsyncConsumerQueue const&) = delete;
  auto operator=(AsyncConsumerQueue const&) -> AsyncConsumerQueue& = delete;
  AsyncConsumerQueue(AsyncConsumerQueue&&) = delete;
  auto operator=(AsyncConsumerQueue&&) -> AsyncConsumerQueue& = delete;

  /// Drains up to `max_messages`, waiting for queue activity if there is none.
  ///
  /// With a `timeout`, gives up waiting after that long. Draining also serves
  /// librdkafka callbacks, such as rebalances. Never blocks the thread.
  [[nodiscard]] auto
  next_batch(size_t max_messages, Option<std::chrono::milliseconds> timeout
                                  = None{}) -> folly::coro::Task<MessageBatch> {
    TENZIR_ASSERT(max_messages > 0);
    // One deadline for the whole call: a wakeup that only serves a callback,
    // such as a rebalance, yields no message and must not restart the wait.
    auto deadline = Option<std::chrono::steady_clock::time_point>{};
    if (timeout) {
      deadline = std::chrono::steady_clock::now() + *timeout;
    }
    while (not is_stopped()) {
      auto messages = std::vector<Message>{};
      messages.reserve(max_messages);
      auto token = co_await folly::coro::co_current_cancellation_token;
      if (token.isCancellationRequested()) {
        request_stop();
        break;
      }
      consume_available_into(max_messages, messages);
      if (not messages.empty()) {
        co_return MessageBatch{
          .messages = std::move(messages),
          .timed_out = false,
        };
      }
      auto remaining = Option<std::chrono::milliseconds>{};
      if (deadline) {
        auto left = std::chrono::ceil<std::chrono::milliseconds>(
          *deadline - std::chrono::steady_clock::now());
        if (left <= std::chrono::milliseconds::zero()) {
          co_return MessageBatch{
            .messages = {},
            .timed_out = true,
          };
        }
        remaining = left;
      }
      auto wait_result = co_await wait_for_notification(remaining);
      if (wait_result == NotificationWaitResult::timed_out) {
        co_return MessageBatch{
          .messages = {},
          .timed_out = true,
        };
      }
      if (wait_result == NotificationWaitResult::stopped) {
        break;
      }
    }
    co_return MessageBatch{
      .messages = {},
      .timed_out = false,
    };
  }

  auto request_stop() -> void {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    ready_.notify_one();
    disable_events();
  }

  /// Returns whether a stop was requested.
  auto is_stopped() const -> bool {
    return stopped_.load(std::memory_order_acquire);
  }

private:
  AsyncConsumerQueue(folly::EventBase& event_base, rd_kafka_queue_t* queue,
                     detail::WakeupFd wakeup_fd)
    : folly::EventHandler(&event_base),
      event_base_{event_base},
      queue_{queue},
      wakeup_fd_{wakeup_fd} {
    static constexpr auto token = std::uint64_t{1};
    rd_kafka_queue_io_event_enable(queue_, wakeup_fd_.write, &token,
                                   sizeof(token));
    // Registration belongs on the event base's thread.
    event_base_.runImmediatelyOrRunInEventBaseThreadAndWait([this] {
      initHandler(&event_base_, folly::NetworkSocket::fromFd(wakeup_fd_.read));
      registerHandler(EventHandler::READ | EventHandler::PERSIST);
    });
  }

  auto handlerReady(uint16_t events) noexcept -> void override {
    if ((events & EventHandler::READ) == 0) {
      return;
    }
    detail::drain_fd(wakeup_fd_.read);
    // NOTE: Do not call rd_kafka_poll() here. With the high-level consumer,
    // recursive queue serving can assert in librdkafka. Consuming here would
    // also put the consumer's work on a shared event base.
    if (not is_stopped()) {
      ready_.notify_one();
    }
  }

  /// Waits for a queue wakeup or stop notification, at most for `timeout`.
  auto wait_for_notification(Option<std::chrono::milliseconds> timeout)
    -> folly::coro::Task<NotificationWaitResult> {
    if (is_stopped()) {
      co_return NotificationWaitResult::stopped;
    }
    if (not timeout) {
      co_await ready_.wait();
    } else {
      // A cancelled `Notify::wait()` consumes no notification, so a wakeup that
      // loses the race stays pending for the next wait.
      auto [slept, woke] = co_await folly::coro::collectAnyNoDiscard(
        sleep_for(*timeout), ready_.wait());
      if (not woke.hasValue()) {
        auto const& token = co_await folly::coro::co_current_cancellation_token;
        if (token.isCancellationRequested()) {
          co_yield folly::coro::co_stopped_may_throw;
        }
        co_return NotificationWaitResult::timed_out;
      }
    }
    co_return is_stopped() ? NotificationWaitResult::stopped
                           : NotificationWaitResult::notified;
  }

  /// Appends up to `max_messages` in one librdkafka batch call, without
  /// waiting for more to arrive. Returns how many it appended.
  [[nodiscard]] auto
  consume_batch_into(size_t max_messages, std::vector<Message>& messages)
    -> size_t {
    TENZIR_ASSERT(max_messages > 0);
    if (queue_ == nullptr) {
      return 0;
    }
    if (batch_consume_buffer_.size() < max_messages) {
      batch_consume_buffer_.resize(max_messages, nullptr);
    }
    auto consumed = rd_kafka_consume_batch_queue(
      queue_, 0, batch_consume_buffer_.data(), max_messages);
    if (consumed == 0) {
      return 0;
    }
    if (consumed < 0) {
      auto* fallback = rd_kafka_consume_queue(queue_, 0);
      if (fallback == nullptr) {
        return 0;
      }
      messages.emplace_back(fallback);
      return 1;
    }
    auto count = static_cast<size_t>(consumed);
    auto appended = size_t{0};
    messages.reserve(messages.size() + count);
    for (size_t i = 0; i < count; ++i) {
      auto* raw = batch_consume_buffer_[i];
      batch_consume_buffer_[i] = nullptr;
      if (raw == nullptr) {
        continue;
      }
      messages.emplace_back(raw);
      ++appended;
    }
    return appended;
  }

  /// Drains all immediately available messages into `messages`.
  auto consume_available_into(size_t max_messages,
                              std::vector<Message>& messages) -> void {
    if (max_messages == 0) {
      return;
    }
    auto target_size = messages.size() + max_messages;
    while (messages.size() < target_size) {
      auto remaining = target_size - messages.size();
      if (consume_batch_into(remaining, messages) == 0) {
        break;
      }
    }
  }

  /// Unhooks librdkafka queue wakeups from the eventfd.
  auto disable_events() noexcept -> void {
    if (queue_ != nullptr) {
      rd_kafka_queue_io_event_enable(queue_, -1, nullptr, 0);
    }
  }

  folly::EventBase& event_base_;
  rd_kafka_queue_t* queue_ = nullptr;
  detail::WakeupFd wakeup_fd_{};
  // Invariant: `next_batch()` is single-consumer in the current operator
  // pipeline, so this scratch storage is never touched concurrently.
  mutable std::vector<rd_kafka_message_t*> batch_consume_buffer_;
  std::atomic<bool> stopped_ = false;
  /// Signaled by queue wakeups and by `request_stop()`.
  Notify ready_;
};

} // namespace tenzir::plugins::kafka
