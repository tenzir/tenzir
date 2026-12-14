//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async.hpp"
#include "tenzir/async/blocking_executor.hpp"
#include "tenzir/tql2/resolve.hpp"

#include <tenzir/arc.hpp>
#include <tenzir/compile_ctx.hpp>
#include <tenzir/detail/posix.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/pipeline_metrics.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/session.hpp>
#include <tenzir/tql2/parser.hpp>

#include <folly/CancellationToken.h>
#include <folly/FileUtil.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BoundedQueue.h>
#include <folly/coro/Error.h>
#include <folly/coro/Nothrow.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/AsyncPipe.h>
#include <folly/io/async/AsyncSocketException.h>
#include <folly/net/NetworkSocket.h>
#include <sys/stat.h>

#include <fcntl.h>
#include <memory>
#include <string>
#include <unistd.h>

namespace tenzir::plugins::to_stdout {

namespace {

constexpr auto error_queue_capacity = uint32_t{1};

struct ToStdoutArgs {
  location self;
  Option<located<ir::pipeline>> pipe;
};

struct SaveStdoutArgs {
  location self;
};

auto make_default_printer(base_ctx ctx, location self)
  -> failure_or<ir::pipeline> {
  auto sessions = session_provider::make(ctx.dh(), ctx.reg());
  TRY(auto pipe, parse_pipeline_with_location_override("write_tql", self,
                                                       sessions.as_session()));
  TRY(resolve_entities(pipe, ExternPrelude::empty(), ctx));
  auto root = compile_ctx::make_root(ctx);
  return std::move(pipe).compile(root);
}

class StdoutNonblockingGuard {
public:
  StdoutNonblockingGuard() = default;
  StdoutNonblockingGuard(StdoutNonblockingGuard const&) = delete;
  auto operator=(StdoutNonblockingGuard const&)
    -> StdoutNonblockingGuard& = delete;
  StdoutNonblockingGuard(StdoutNonblockingGuard&& other) noexcept
    : active_{std::exchange(other.active_, false)},
      orig_flags_{std::exchange(other.orig_flags_, -1)} {
  }
  auto operator=(StdoutNonblockingGuard&& other) noexcept
    -> StdoutNonblockingGuard& {
    if (this != &other) {
      restore();
      active_ = std::exchange(other.active_, false);
      orig_flags_ = std::exchange(other.orig_flags_, -1);
    }
    return *this;
  }
  ~StdoutNonblockingGuard() {
    restore();
  }

  auto activate() -> Option<std::string> {
    TENZIR_ASSERT(not active_);
    auto orig_flags = ::fcntl(STDOUT_FILENO, F_GETFL, 0);
    if (orig_flags < 0) {
      return fmt::format("failed to get stdout flags: {}",
                         detail::describe_errno());
    }
    if (::fcntl(STDOUT_FILENO, F_SETFL, orig_flags | O_NONBLOCK) < 0) {
      return fmt::format("failed to enable non-blocking mode for stdout: {}",
                         detail::describe_errno());
    }
    active_ = true;
    orig_flags_ = orig_flags;
    return {};
  }

  auto restore() -> void {
    if (not active_) {
      return;
    }
    TENZIR_ASSERT(orig_flags_ >= 0);
    ::fcntl(STDOUT_FILENO, F_SETFL, orig_flags_);
    active_ = false;
    orig_flags_ = -1;
  }

private:
  bool active_ = false;
  int orig_flags_ = -1;
};

/// Whether stdout is a regular file or block device. Writes to these never
/// report `EAGAIN`, so an event base would wait for the disk.
auto stdout_waits_for_disk() -> bool {
  struct stat st{};
  if (::fstat(STDOUT_FILENO, &st) != 0) {
    return false;
  }
  return S_ISREG(st.st_mode) or S_ISBLK(st.st_mode);
}

auto write_buffer(folly::AsyncPipeWriter& writer,
                  std::unique_ptr<folly::IOBuf> buffer)
  -> Task<Option<std::string>> {
  using ResultQueue = folly::coro::BoundedQueue<Option<std::string>>;

  class WriteCallback final : public folly::AsyncWriter::WriteCallback {
  public:
    explicit WriteCallback(Arc<ResultQueue> result_queue)
      : result_queue_{std::move(result_queue)} {
    }

    void writeSuccess() noexcept override {
      std::ignore = result_queue_->try_enqueue(Option<std::string>{});
      delete this;
    }

    void
    writeErr(size_t, folly::AsyncSocketException const& ex) noexcept override {
      std::ignore = result_queue_->try_enqueue(Option<std::string>{ex.what()});
      delete this;
    }

  private:
    Arc<ResultQueue> result_queue_;
  };

  auto result_queue = Arc<ResultQueue>{std::in_place, 1};
  auto write_callback = std::make_unique<WriteCallback>(result_queue);
  writer.write(std::move(buffer), write_callback.get());
  std::ignore = write_callback.release();
  co_return co_await result_queue->dequeue();
}

/// Writes chunks to stdout without blocking an I/O thread.
///
/// Pipes, terminals, and sockets go through an `AsyncPipeWriter`, which must
/// only be used and destroyed on the event base it was created for. Regular
/// files and block devices go through the blocking pool instead.
///
/// Writes must not overlap: each one completes before the next one starts.
class StdoutWriter {
public:
  StdoutWriter() = default;
  StdoutWriter(StdoutWriter const&) = delete;
  auto operator=(StdoutWriter const&) -> StdoutWriter& = delete;
  StdoutWriter(StdoutWriter&&) noexcept = default;
  auto operator=(StdoutWriter&&) noexcept -> StdoutWriter& = default;

  ~StdoutWriter() {
    close();
  }

  /// Prepares stdout for writing, or returns why that failed.
  auto open(folly::EventBase& evb) -> Option<std::string> {
    TENZIR_ASSERT(not is_open());
    if (stdout_waits_for_disk()) {
      blocking_ = true;
      return None{};
    }
    if (auto error = nonblocking_.activate()) {
      return error;
    }
    evb_ = folly::getKeepAliveToken(evb);
    writer_ = folly::AsyncPipeWriter::newWriter(
      &evb, folly::NetworkSocket::fromFd(STDOUT_FILENO));
    // Avoid closing the process-global stdout when the writer shuts down.
    writer_->setCloseCallback([](folly::NetworkSocket) {});
    return None{};
  }

  auto is_open() const -> bool {
    return blocking_ or writer_ != nullptr;
  }

  /// Writes the chunk completely, or returns why that failed.
  auto write(chunk_ptr chunk) -> Task<Option<std::string>> {
    TENZIR_ASSERT(chunk);
    TENZIR_ASSERT(is_open());
    if (blocking_) {
      auto write_all = [chunk = std::move(chunk)]() -> Option<std::string> {
        if (folly::writeFull(STDOUT_FILENO, chunk->data(), chunk->size()) < 0) {
          return detail::describe_errno();
        }
        return None{};
      };
      co_return co_await spawn_blocking(std::move(write_all));
    }
    // Copy here rather than on the event base.
    auto buffer = folly::IOBuf::copyBuffer(chunk->data(), chunk->size());
    co_return co_await folly::coro::co_withExecutor(
      evb_, write_buffer(*writer_, std::move(buffer)));
  }

  /// Releases stdout. Must not overlap with a write.
  auto close() -> void {
    blocking_ = false;
    if (writer_) {
      // The writer unregisters from its event base when destroyed, which only
      // that event base's thread may do. Until then, it may still flush
      // buffered output, so stdout stays non-blocking until it is gone.
      evb_->runInEventBaseThread(
        [writer = std::move(writer_), nonblocking
                                      = std::move(nonblocking_)]() mutable {
          writer.reset();
          nonblocking.restore();
        });
      evb_.reset();
    }
    nonblocking_.restore();
  }

private:
  bool blocking_ = false;
  StdoutNonblockingGuard nonblocking_;
  folly::Executor::KeepAlive<folly::EventBase> evb_;
  folly::AsyncPipeWriter::UniquePtr writer_;
};

template <class Events>
class ToStdout final : public Operator<Events, void> {
public:
  explicit ToStdout(ToStdoutArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    transport_bytes_out_ = ctx.make_meter(MeterKind::transport_bytes_out);
    auto pipe = ir::pipeline{};
    if (args_.pipe) {
      pipe = std::move(args_.pipe->inner);
    } else {
      auto default_printer = make_default_printer(ctx, args_.self);
      if (not default_printer) {
        done_ = true;
        co_return;
      }
      pipe = std::move(*default_printer);
    }
    bytes_write_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_stdout"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    events_write_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_stdout"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::events);
    if (auto error = stdout_.open(*ctx.io_executor()->getEventBase())) {
      diagnostic::error("{}", *error).primary(args_.self).emit(ctx);
      done_ = true;
      co_return;
    }
    if (not co_await ctx.plan_and_spawn_sub<Events>(caf::none,
                                                    std::move(pipe))) {
      done_ = true;
      co_return;
    }
    TENZIR_ASSERT(ctx.get_sub(caf::none));
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_return co_await folly::coro::co_nothrow(queue_->dequeue());
  }

  auto process_task(Any result, OpCtx& ctx) -> Task<void> override {
    auto* error = result.try_as<std::string>();
    TENZIR_ASSERT(error);
    diagnostic::error("failed to write to stdout: {}", *error)
      .primary(args_.self)
      .emit(ctx);
    done_ = true;
    co_return;
  }

  auto process(Events input, OpCtx& ctx) -> Task<void> override {
    if (done_) {
      co_return;
    }
    auto sub = ctx.get_sub(caf::none);
    if (not sub) {
      done_ = true;
      co_return;
    }
    auto const rows = [&] {
      if constexpr (std::same_as<Events, nova::Events>) {
        return input.active_count();
      } else {
        return input.rows();
      }
    }();
    auto& pipeline = as<SubHandle<Events>>(*sub);
    auto push_result = co_await pipeline.push(std::move(input));
    if (push_result.is_err()) {
      done_ = true;
      co_return;
    }
    events_write_counter_.add(rows);
  }

  auto process_sub(SubKeyView, chunk_ptr chunk, OpCtx&) -> Task<void> override {
    if (not stdout_.is_open()) {
      co_return;
    }
    const auto bytes = chunk->size();
    auto error = co_await stdout_.write(std::move(chunk));
    if (error) {
      auto write_error = std::move(*error);
      // Only the first write error matters; blocking here would let concurrent
      // `process_sub()` calls stall behind an already queued error.
      std::ignore = queue_->try_enqueue(std::move(write_error));
    } else {
      bytes_write_counter_.add(bytes);
      transport_bytes_out_.add(bytes);
    }
    co_return;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> override {
    if (auto sub = ctx.get_sub(caf::none)) {
      auto& pipeline = as<SubHandle<Events>>(*sub);
      co_await pipeline.close();
      // `continue_` keeps the executor alive until the subpipeline drains and
      // reports `finish_sub()`.
      co_return FinalizeBehavior::continue_;
    }
    stdout_.close();
    co_return FinalizeBehavior::done;
  }

  auto finish_sub(SubKeyView, OpCtx&) -> Task<void> override {
    stdout_.close();
    done_ = true;
    co_return;
  }

private:
  using ErrorQueue = folly::coro::BoundedQueue<std::string>;

  ToStdoutArgs args_;
  StdoutWriter stdout_;
  // `process_sub()` reports the first stdout write error back to the main
  // loop, which owns the operator lifecycle state.
  mutable Box<ErrorQueue> queue_{std::in_place, error_queue_capacity};
  MetricsCounter bytes_write_counter_;
  MetricsCounter events_write_counter_;
  Meter transport_bytes_out_;
  bool done_ = false;
};

class SaveStdout final : public Operator<chunk_ptr, void> {
public:
  explicit SaveStdout(SaveStdoutArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    transport_bytes_out_ = ctx.make_meter(MeterKind::transport_bytes_out);
    bytes_write_counter_
      = ctx.make_counter(MetricsLabel{"operator", "save_stdout"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    if (auto error = stdout_.open(*ctx.io_executor()->getEventBase())) {
      diagnostic::error("{}", *error).primary(args_.self).emit(ctx);
      done_ = true;
    }
    co_return;
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_return co_await folly::coro::co_nothrow(queue_->dequeue());
  }

  auto process_task(Any result, OpCtx& ctx) -> Task<void> override {
    auto* error = result.try_as<std::string>();
    TENZIR_ASSERT(error);
    diagnostic::error("failed to write to stdout: {}", *error)
      .primary(args_.self)
      .emit(ctx);
    done_ = true;
    co_return;
  }

  auto process(chunk_ptr chunk, OpCtx&) -> Task<void> override {
    if (done_ or not stdout_.is_open()) {
      co_return;
    }
    const auto bytes = chunk->size();
    auto error = co_await stdout_.write(std::move(chunk));
    if (error) {
      auto write_error = std::move(*error);
      // Only the first write error matters; blocking here would let concurrent
      // `process()` calls stall behind an already queued error.
      std::ignore = queue_->try_enqueue(std::move(write_error));
    } else {
      bytes_write_counter_.add(bytes);
      transport_bytes_out_.add(bytes);
    }
    co_return;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

  auto finalize(OpCtx&) -> Task<FinalizeBehavior> override {
    stdout_.close();
    co_return FinalizeBehavior::done;
  }

private:
  using ErrorQueue = folly::coro::BoundedQueue<std::string>;

  SaveStdoutArgs args_;
  StdoutWriter stdout_;
  // `process()` reports the first stdout write error back to the main loop,
  // which owns the operator lifecycle state.
  mutable Box<ErrorQueue> queue_{std::in_place, error_queue_capacity};
  MetricsCounter bytes_write_counter_;
  Meter transport_bytes_out_;
  bool done_ = false;
};

class SaveStdoutPlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "save_stdout";
  }

  auto describe() const -> Description override {
    auto d = Describer<SaveStdoutArgs, SaveStdout>{};
    d.operator_location(&SaveStdoutArgs::self);
    return d.invariant_order_filter();
  }
};

class ToStdoutPlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "to_stdout";
  }

  auto describe() const -> Description override {
    auto d
      = Describer<ToStdoutArgs, ToStdout<table_slice>, ToStdout<nova::Events>>{};
    d.operator_location(&ToStdoutArgs::self);
    auto pipe_arg
      = d.pipeline(&ToStdoutArgs::pipe, SubOptimize::from_downstream);
    // `validate` runs without an input type. Check the pipeline here so that it
    // receives the actual input type during type inference.
    d.spawner([pipe_arg]<class Input>(DescribeCtx& ctx)
                -> failure_or<Option<SpawnWith<ToStdoutArgs, Input>>> {
      if constexpr (std::same_as<Input, table_slice>
                    or std::same_as<Input, nova::Events>) {
        auto pipe = ctx.get(pipe_arg);
        if (not pipe) {
          return None{};
        }
        TRY(auto output, pipe->inner.infer_type(tag_v<Input>, ctx));
        if (output.template is_not<chunk_ptr>()) {
          diagnostic::error("pipeline must return bytes")
            .primary(pipe->source.subloc(0, 1))
            .emit(ctx);
          return failure::promise();
        }
      }
      return None{};
    });
    return d.invariant_order_filter();
  }
};

} // namespace

} // namespace tenzir::plugins::to_stdout

TENZIR_REGISTER_PLUGIN(tenzir::plugins::to_stdout::SaveStdoutPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::to_stdout::ToStdoutPlugin)
