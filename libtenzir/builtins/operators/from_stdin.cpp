//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/arc.hpp"
#include "tenzir/as_bytes.hpp"
#include "tenzir/async.hpp"
#include "tenzir/async/blocking_executor.hpp"
#include "tenzir/async/notify.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/pipeline_metrics.hpp"
#include "tenzir/plugin/register.hpp"

#include <folly/FileUtil.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/BoundedQueue.h>
#include <folly/coro/ViaIfAsync.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/AsyncPipe.h>
#include <folly/net/NetworkSocket.h>
#include <sys/stat.h>

#include <cerrno>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <memory>
#include <unistd.h>
#include <utility>
#include <vector>

namespace tenzir::plugins::from_stdin {

namespace {

constexpr auto buffer_size = size_t{1} << 20; // 1 MiB
constexpr auto queue_capacity = uint32_t{16};

using ChunkQueue = folly::coro::BoundedQueue<chunk_ptr>;

struct FromStdinArgs {
  located<ir::pipeline> pipe;
};

struct LoadStdinArgs {
  location self;
};

struct ReadCB : folly::AsyncReader::ReadCallback {
  // NOTE: The callback may be triggered multiple times before the read loop
  // resumes, so we queue all chunks instead of keeping only the latest one.
  std::deque<chunk_ptr> chunks;
  Notify notify;
  bool done = false;

  auto isBufferMovable() noexcept -> bool override {
    return true;
  }

  auto maxBufferSize() const -> size_t override {
    return buffer_size;
  }

  void
  readBufferAvailable(std::unique_ptr<folly::IOBuf> buf) noexcept override {
    auto range = buf->coalesce();
    auto view = as_bytes(range);
    chunks.push_back(chunk::make(view, [buf = std::move(buf)]() noexcept {}));
    notify.notify_one();
  }

  void getReadBuffer(void**, size_t*) noexcept override {
    TENZIR_ASSERT(false, "unreachable with isBufferMovable=true");
  }

  void readDataAvailable(size_t) noexcept override {
    TENZIR_ASSERT(false, "unreachable with isBufferMovable=true");
  }

  void readEOF() noexcept override {
    done = true;
    notify.notify_one();
  }

  void readErr(folly::AsyncSocketException const&) noexcept override {
    done = true;
    notify.notify_one();
  }
};

/// Whether reads from stdin never block, which holds for regular files, block
/// devices, and the null device.
///
/// Event loops cannot wait for these: kqueue never reports the end of a
/// regular file, and epoll rejects regular files.
auto stdin_never_blocks() -> bool {
  struct stat st{};
  if (::fstat(STDIN_FILENO, &st) != 0) {
    return false;
  }
  if (S_ISREG(st.st_mode) or S_ISBLK(st.st_mode)) {
    return true;
  }
  struct stat null{};
  return S_ISCHR(st.st_mode) and ::stat("/dev/null", &null) == 0
         and st.st_rdev == null.st_rdev;
}

auto read_stdin_blocking(Arc<ChunkQueue> queue, diagnostic_handler& dh)
  -> Task<void> {
  while (true) {
    auto result = co_await spawn_blocking([] {
      auto buffer = std::vector<std::byte>(buffer_size);
      auto bytes = folly::readNoInt(STDIN_FILENO, buffer.data(), buffer.size());
      auto err = bytes < 0 ? errno : 0;
      buffer.resize(bytes > 0 ? bytes : 0);
      return std::pair{err, std::move(buffer)};
    });
    auto& [err, buffer] = result;
    if (err != 0) {
      diagnostic::error("failed to read from stdin")
        .note("errno {}: {}", err, std::strerror(err))
        .emit(dh);
      break;
    }
    if (buffer.empty()) {
      break;
    }
    co_await queue->enqueue(chunk::make(std::move(buffer)));
  }
  co_await queue->enqueue(chunk_ptr{});
}

auto read_stdin(Arc<ChunkQueue> queue, diagnostic_handler& dh,
                folly::EventBase* evb) -> Task<void> {
  if (stdin_never_blocks()) {
    co_await read_stdin_blocking(std::move(queue), dh);
    co_return;
  }
  const auto fail = [&](auto&& emit) -> Task<void> {
    emit();
    co_await queue->enqueue(chunk_ptr{});
  };
  // Set stdin to non-blocking for event-driven IO.
  auto orig_flags = ::fcntl(STDIN_FILENO, F_GETFL, 0);
  if (orig_flags < 0) {
    auto err = errno;
    co_await fail([&] {
      diagnostic::error("failed to get stdin flags")
        .note("errno {}: {}", err, std::strerror(err))
        .emit(dh);
    });
    co_return;
  }
  auto rc = ::fcntl(STDIN_FILENO, F_SETFL, orig_flags | O_NONBLOCK);
  if (rc < 0) {
    auto err = errno;
    co_await fail([&] {
      diagnostic::error("failed to enable non-blocking mode")
        .note("errno {}: {}", err, std::strerror(err))
        .emit(dh);
    });
    co_return;
  }
  auto guard = folly::makeGuard([orig_flags] {
    ::fcntl(STDIN_FILENO, F_SETFL, orig_flags);
  });
  auto reader = folly::AsyncPipeReader::newReader(
    evb, folly::NetworkSocket::fromFd(STDIN_FILENO));
  // Prevent AsyncPipeReader cleanup from closing the process-global stdin.
  reader->setCloseCallback([](folly::NetworkSocket) {});
  auto cb = ReadCB{};
  reader->setReadCB(&cb);
  if (not reader->isHandlerRegistered()) {
    reader->setReadCB(nullptr);
    co_await fail([&] {
      diagnostic::error("stdin is not eventable")
        .note("from_stdin requires eventable stdin")
        .emit(dh);
    });
    co_return;
  }
  // The callback object lives on this coroutine frame, so unregister it on
  // every exit path before `cb` is destroyed.
  auto cb_guard = folly::makeGuard([&reader] {
    reader->setReadCB(nullptr);
  });
  while (true) {
    while (not cb.chunks.empty()) {
      auto item = std::move(cb.chunks.front());
      cb.chunks.pop_front();
      if (not queue->try_enqueue(std::move(item))) {
        // Queue is full — pause the reader to apply backpressure.
        reader->setReadCB(nullptr);
        co_await queue->enqueue(std::move(item));
        reader->setReadCB(&cb);
        if (not reader->isHandlerRegistered()) {
          reader->setReadCB(nullptr);
          co_await fail([&] {
            diagnostic::error("async stdin re-registration failed").emit(dh);
          });
          co_return;
        }
      }
    }
    if (cb.done) {
      break;
    }
    // Check again to avoid waiting if callback pushed while processing.
    if (cb.done or not cb.chunks.empty()) {
      continue;
    }
    co_await cb.notify.wait();
  }
  co_await queue->enqueue(chunk_ptr{});
}

class LoadStdin final : public Operator<void, chunk_ptr> {
public:
  explicit LoadStdin(LoadStdinArgs args) {
    TENZIR_UNUSED(args);
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
    bytes_read_counter_
      = ctx.make_counter(MetricsLabel{"operator", "load_stdin"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    auto executor = ctx.io_executor();
    // The callback and its queue are confined to this event-base thread.
    auto* evb = executor->getEventBase();
    ctx.spawn_task(folly::coro::co_withExecutor(
      evb, read_stdin(chunk_queue_, ctx.dh(), evb)));
    co_return;
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    if (done_) {
      co_await wait_forever();
    }
    co_return co_await chunk_queue_->dequeue();
  }

  auto process_task(Any result, Push<chunk_ptr>& push, OpCtx&)
    -> Task<void> override {
    TENZIR_ASSERT(result.has_value());
    auto chunk = std::move(result).as<chunk_ptr>();
    if (not chunk) {
      done_ = true;
      co_return;
    }
    const auto bytes = chunk->size();
    co_await push(std::move(chunk));
    if (bytes > 0) {
      bytes_read_counter_.add(bytes);
      transport_bytes_in_.add(bytes);
    }
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  bool done_ = false;
  MetricsCounter bytes_read_counter_;
  Meter transport_bytes_in_;
  mutable Arc<ChunkQueue> chunk_queue_{std::in_place, queue_capacity};
};

template <class Output>
class FromStdin final : public Operator<void, Output> {
public:
  explicit FromStdin(FromStdinArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
    auto pipe = args_.pipe.inner;
    bytes_read_counter_
      = ctx.make_counter(MetricsLabel{"operator", "from_stdin"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    events_read_counter_
      = ctx.make_counter(MetricsLabel{"operator", "from_stdin"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::events);
    if (not co_await ctx.plan_and_spawn_sub<chunk_ptr>(caf::none,
                                                       std::move(pipe))) {
      done_ = true;
      co_return;
    }
    auto executor = ctx.io_executor();
    // The callback and its queue are confined to this event-base thread.
    auto* evb = executor->getEventBase();
    ctx.spawn_task(folly::coro::co_withExecutor(
      evb, read_stdin(chunk_queue_, ctx.dh(), evb)));
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    if (done_) {
      co_await wait_forever();
    }
    if (stdin_closed_) {
      // Wait for the sub-pipeline to flush all remaining output.
      co_await sub_finished_->wait();
      co_return chunk_ptr{};
    }
    co_return co_await chunk_queue_->dequeue();
  }

  auto process_task(Any result, Push<Output>&, OpCtx& ctx)
    -> Task<void> override {
    TENZIR_ASSERT(result.has_value());
    auto sub = ctx.get_sub(caf::none);
    if (not sub) {
      done_ = true;
      co_return;
    }
    auto chunk = std::move(result).as<chunk_ptr>();
    if (not chunk) {
      if (stdin_closed_) {
        // Sub-pipeline finished flushing.
        done_ = true;
        co_return;
      }
      auto& pipeline = as<SubHandle<chunk_ptr>>(*sub);
      co_await pipeline.close();
      stdin_closed_ = true;
      co_return;
    }
    const auto bytes = chunk->size();
    auto& pipeline = as<SubHandle<chunk_ptr>>(*sub);
    auto push_result = co_await pipeline.push(std::move(chunk));
    if (push_result.is_err()) {
      done_ = true;
      co_return;
    }
    if (bytes > 0) {
      bytes_read_counter_.add(bytes);
      transport_bytes_in_.add(bytes);
    }
  }

  auto finish_sub(SubKeyView, Push<Output>&, OpCtx&) -> Task<void> override {
    sub_finished_->notify_one();
    co_return;
  }

  auto process_sub(SubKeyView, Output slice, Push<Output>& push, OpCtx&)
    -> Task<void> override {
    auto const rows = [&] {
      if constexpr (std::same_as<Output, nova::Events>) {
        return slice.active_count();
      } else {
        return slice.rows();
      }
    }();
    co_await push(std::move(slice));
    events_read_counter_.add(rows);
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  FromStdinArgs args_;
  bool done_ = false;
  bool stdin_closed_ = false;
  MetricsCounter bytes_read_counter_;
  MetricsCounter events_read_counter_;
  Meter transport_bytes_in_;
  mutable Arc<Notify> sub_finished_{std::in_place};
  mutable Arc<ChunkQueue> chunk_queue_{std::in_place, queue_capacity};
};

class LoadStdinPlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "load_stdin";
  }

  auto describe() const -> Description override {
    auto d = Describer<LoadStdinArgs, LoadStdin>{};
    d.operator_location(&LoadStdinArgs::self);
    return d.without_optimize();
  }
};

class FromStdinPlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "from_stdin";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromStdinArgs, FromStdin<table_slice>,
                       FromStdin<nova::Events>>{};
    auto pipe_arg
      = d.pipeline(&FromStdinArgs::pipe, SubOptimize::from_downstream);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      TRY(auto pipe, ctx.get(pipe_arg));
      auto output = pipe.inner.infer_type(tag_v<chunk_ptr>, ctx);
      if (output.is_error()) {
        return {};
      }
      // FIXME: `spawn_sub` cannot spawn pipelines returning void.
      if (output->is_not<table_slice>() and output->is_not<nova::Events>()) {
        diagnostic::error("pipeline must return events")
          .primary(pipe.source.subloc(0, 1))
          .emit(ctx);
      }
      return {};
    });
    d.spawner([pipe_arg]<class Input>(DescribeCtx& ctx)
                -> failure_or<Option<SpawnWith<FromStdinArgs, Input>>> {
      if constexpr (not std::same_as<Input, void>) {
        return {};
      } else {
        TRY(auto pipe, ctx.get(pipe_arg));
        TRY(auto output, pipe.inner.infer_type(tag_v<chunk_ptr>, ctx));
        return match(
          output,
          [](tag<nova::Events>) -> Option<SpawnWith<FromStdinArgs, Input>> {
            return SpawnWith<FromStdinArgs, void>{
              [](FromStdinArgs args) -> Box<Operator<void, nova::Events>> {
                return FromStdin<nova::Events>{std::move(args)};
              }};
          },
          [](auto) -> Option<SpawnWith<FromStdinArgs, Input>> {
            return SpawnWith<FromStdinArgs, void>{
              [](FromStdinArgs args) -> Box<Operator<void, table_slice>> {
                return FromStdin<table_slice>{std::move(args)};
              }};
          });
      }
    });
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::from_stdin

TENZIR_REGISTER_PLUGIN(tenzir::plugins::from_stdin::LoadStdinPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::from_stdin::FromStdinPlugin)
