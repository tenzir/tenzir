//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "zmq/source_message.hpp"
#include "zmq/transport.hpp"

#include <tenzir/async.hpp>
#include <tenzir/async/blocking_executor.hpp>
#include <tenzir/async/channel.hpp>
#include <tenzir/atomic.hpp>
#include <tenzir/co_match.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/error.hpp>
#include <tenzir/ir.hpp>
#include <tenzir/nova/const_eval.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/operator/stream_source_spawner.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/pipeline_metrics.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/tql2/eval.hpp>
#include <tenzir/tql2/plugin.hpp>

#include <fmt/format.h>
#include <folly/CancellationToken.h>

#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <variant>

using namespace std::chrono_literals;

namespace tenzir::plugins::zmq {

namespace {

constexpr auto message_queue_capacity = uint32_t{16};
constexpr auto receive_timeout = 100ms;

auto render_caf_error(const caf::error& err) -> std::string {
  return fmt::to_string(err);
}

auto render_socket_error(const transport::Socket& socket, const caf::error& err)
  -> std::string {
  if (not socket.last_error().empty()) {
    return socket.last_error();
  }
  return render_caf_error(err);
}

struct SourceArgs {
  located<std::string> endpoint;
  Option<ast::expression> prefix;
  bool keep_prefix = false;
  located<ir::pipeline> parser;
};

using MessageSender = Sender<SourceMessage>;
using MessageReceiver = Receiver<SourceMessage>;

namespace legacy {

struct Runtime {
  explicit Runtime(transport::Socket socket) : socket{std::move(socket)} {
  }

  transport::Socket socket;
  Atomic<bool> stop_requested = false;
};

template <transport::ConnectionMode Mode>
class ZmqSource final : public Operator<void, table_slice> {
public:
  explicit ZmqSource(SourceArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    if constexpr (Mode == transport::ConnectionMode::connect) {
      bytes_read_counter_
        = ctx.make_counter(MetricsLabel{"operator", "from_zmq"},
                           MetricsDirection::read, MetricsVisibility::external_,
                           MetricsUnit::bytes);
      events_read_counter_
        = ctx.make_counter(MetricsLabel{"operator", "from_zmq"},
                           MetricsDirection::read, MetricsVisibility::external_,
                           MetricsUnit::events);
    } else {
      bytes_read_counter_
        = ctx.make_counter(MetricsLabel{"operator", "accept_zmq"},
                           MetricsDirection::read, MetricsVisibility::external_,
                           MetricsUnit::bytes);
      events_read_counter_
        = ctx.make_counter(MetricsLabel{"operator", "accept_zmq"},
                           MetricsDirection::read, MetricsVisibility::external_,
                           MetricsUnit::events);
    }
    endpoint_ = transport::normalize_endpoint(args_.endpoint.inner);
    if (args_.prefix) {
      auto prefix = const_eval(*args_.prefix, ctx);
      if (not prefix) {
        request_stop();
        co_return;
      }
      auto* str = try_as<std::string>(prefix->inner);
      if (not str) {
        request_stop();
        diagnostic::error("`prefix` must be a constant string")
          .primary(args_.prefix->get_location())
          .emit(ctx);
        co_return;
      }
      prefix_ = *str;
    }
    auto [sender, receiver] = channel<SourceMessage>(message_queue_capacity);
    message_receiver_ = std::make_shared<MessageReceiver>(std::move(receiver));
    auto runtime = std::make_shared<Runtime>(
      transport::Socket{transport::SocketRole::subscriber});
    if (auto err = runtime->socket.set_subscription_prefix(prefix_); not err) {
      request_stop();
      diagnostic::error("failed to configure ZeroMQ subscription for `{}`: {}",
                        endpoint_,
                        render_socket_error(runtime->socket, err.error()))
        .primary(args_.endpoint.source)
        .emit(ctx);
      co_return;
    }
    if (auto err = runtime->socket.open(Mode, endpoint_); not err) {
      request_stop();
      diagnostic::error("failed to open ZeroMQ socket for `{}`: {}", endpoint_,
                        render_socket_error(runtime->socket, err.error()))
        .primary(args_.endpoint.source)
        .emit(ctx);
      co_return;
    }
    runtime_ = runtime;
    ctx.spawn_task(read_loop(runtime, std::move(sender)));
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    TENZIR_UNUSED(dh);
    TENZIR_ASSERT(message_receiver_);
    co_return co_await message_receiver_->recv();
  }

  auto process_task(Any result, Push<table_slice>&, OpCtx& ctx)
    -> Task<void> override {
    auto* message = result.try_as<Option<SourceMessage>>();
    if (not message) {
      co_return;
    }
    if (message->is_none()) {
      // The read loop terminated and dropped its sender.
      co_return;
    }
    co_await co_match(
      std::move(**message),
      [&](ReceiveError error) -> Task<void> {
        diagnostic::error("failed to receive ZeroMQ message")
          .primary(args_.endpoint.source)
          .note("{}", error.message)
          .emit(ctx);
        request_stop();
        co_return;
      },
      [&](chunk_ptr payload) -> Task<void> {
        if (stop_requested_) {
          // PUB/SUB gives us no delivery acknowledgements, so if shutdown
          // starts before this payload enters the parser subpipeline we can
          // safely drop it and behave as if it was never received.
          co_return;
        }
        const auto bytes = payload->size();
        if (not args_.keep_prefix and not prefix_.empty()) {
          auto stripped = transport::strip_prefix(std::move(payload), prefix_);
          if (not stripped) {
            diagnostic::warning("failed to strip ZeroMQ prefix")
              .primary(args_.endpoint.source)
              .note("{}", render(stripped.error()))
              .emit(ctx);
            co_return;
          }
          payload = std::move(*stripped);
        }
        auto parser = args_.parser.inner;
        TENZIR_ASSERT(next_sub_id_ <= static_cast<uint64_t>(
                        std::numeric_limits<int64_t>::max()));
        auto key = data{int64_t{static_cast<int64_t>(next_sub_id_++)}};
        if (not co_await ctx.plan_and_spawn_sub<chunk_ptr>(key,
                                                           std::move(parser))) {
          request_stop();
          co_return;
        }
        auto sub = ctx.get_sub(make_view(key));
        if (not sub) {
          request_stop();
          co_return;
        }
        ++active_parsers_;
        auto& sub_pipeline = as<SubHandle<chunk_ptr>>(*sub);
        auto push_result = co_await sub_pipeline.push(std::move(payload));
        if (push_result.is_err()) {
          request_stop();
        } else if (bytes > 0) {
          bytes_read_counter_.add(bytes);
        }
        co_await sub_pipeline.close();
      });
  }

  auto process_sub(SubKeyView, table_slice slice, Push<table_slice>& push,
                   OpCtx&) -> Task<void> override {
    auto const rows = slice.rows();
    co_await push(std::move(slice));
    events_read_counter_.add(rows);
  }

  auto finish_sub(SubKeyView, Push<table_slice>&, OpCtx&)
    -> Task<void> override {
    TENZIR_ASSERT(active_parsers_ > 0);
    --active_parsers_;
    co_return;
  }

  auto stop(OpCtx&) -> Task<void> override {
    request_stop();
    co_return;
  }

  auto state() -> OperatorState override {
    return is_done() ? OperatorState::done : OperatorState::normal;
  }

private:
  auto request_stop() -> void {
    if (stop_requested_) {
      return;
    }
    stop_requested_ = true;
    if (runtime_) {
      runtime_->stop_requested.store(true, std::memory_order_release);
    }
  }

  auto is_done() const -> bool {
    return stop_requested_;
  }

  static auto read_loop(std::shared_ptr<Runtime> runtime, MessageSender sender)
    -> Task<void> {
    // Each receive must be an individual `spawn_blocking` call with a bounded
    // timeout: a downstream-initiated shutdown (e.g., `head`) only cancels the
    // operator scope without calling `stop()`, so the loop has to observe
    // cancellation between polls to terminate.
    auto token = co_await folly::coro::co_current_cancellation_token;
    while (not token.isCancellationRequested()
           and not runtime->stop_requested.load(std::memory_order_acquire)) {
      auto message = co_await spawn_blocking([&runtime] {
        return runtime->socket.receive(receive_timeout);
      });
      if (message) {
        co_await sender.send(SourceMessage{std::move(*message)});
        continue;
      }
      if (message == ec::timeout) {
        continue;
      }
      co_await sender.send(SourceMessage{
        ReceiveError{render_socket_error(runtime->socket, message.error())}});
      break;
    }
  }

  SourceArgs args_;
  std::string endpoint_;
  std::string prefix_;
  std::shared_ptr<Runtime> runtime_;
  std::shared_ptr<MessageReceiver> message_receiver_;
  bool stop_requested_ = false;
  size_t active_parsers_ = 0;
  uint64_t next_sub_id_ = 0;
  MetricsCounter bytes_read_counter_;
  MetricsCounter events_read_counter_;
};

} // namespace legacy

template <transport::ConnectionMode Mode>
class ZmqSource final : public Operator<void, nova::Events> {
public:
  explicit ZmqSource(SourceArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
    if (ctx.checkpoint_settings()) {
      diagnostic::error("ZeroMQ sources do not support checkpointing")
        .primary(args_.endpoint.source)
        .emit(ctx);
      co_return;
    }
    auto label = Mode == transport::ConnectionMode::connect
                   ? MetricsLabel{"operator", "from_zmq"}
                   : MetricsLabel{"operator", "accept_zmq"};
    bytes_read_counter_
      = ctx.make_counter(label, MetricsDirection::read,
                         MetricsVisibility::external_, MetricsUnit::bytes);
    events_read_counter_
      = ctx.make_counter(label, MetricsDirection::read,
                         MetricsVisibility::external_, MetricsUnit::events);
    if (args_.prefix) {
      auto value = nova::const_eval(*args_.prefix,
                                    nova::InstantiateCtx{ctx.dh(), ctx.reg()});
      if (not value) {
        co_return;
      }
      auto* prefix = try_as<nova::String>(*value);
      if (not prefix) {
        diagnostic::error("`prefix` must be a constant string")
          .primary(args_.prefix->get_location())
          .emit(ctx);
        co_return;
      }
      prefix_ = *prefix;
    }
    auto opened = co_await spawn_blocking(
      [endpoint = transport::normalize_endpoint(args_.endpoint.inner),
       prefix = prefix_]() -> caf::expected<transport::Socket> {
        auto socket = transport::Socket{transport::SocketRole::subscriber};
        TRY(socket.set_subscription_prefix(prefix));
        TRY(socket.open(Mode, endpoint));
        return socket;
      });
    if (not opened) {
      diagnostic::error("failed to open ZeroMQ socket")
        .primary(args_.endpoint.source)
        .note("{}", render(opened.error()))
        .emit(ctx);
      co_return;
    }
    auto [sender, receiver] = channel<SourceMessage>(message_queue_capacity);
    message_receiver_.emplace(std::move(receiver));
    read_done_ = false;
    ctx.spawn_task(
      read_loop(std::move(*opened), std::move(sender), stop_.getToken()));
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    TENZIR_UNUSED(dh);
    TENZIR_ASSERT(message_receiver_);
    co_return co_await message_receiver_->recv();
  }

  auto process_task(Any result, Push<nova::Events>&, OpCtx& ctx)
    -> Task<void> override {
    auto message = std::move(result).as<Option<SourceMessage>>();
    if (not message) {
      read_done_ = true;
      co_return;
    }
    co_await co_match(
      std::move(*message),
      [&](ReceiveError error) -> Task<void> {
        diagnostic::error("failed to receive ZeroMQ message")
          .primary(args_.endpoint.source)
          .note("{}", error.message)
          .emit(ctx);
        co_return;
      },
      [&](chunk_ptr payload) -> Task<void> {
        auto const bytes = payload->size();
        if (not args_.keep_prefix and not prefix_.empty()) {
          auto stripped = transport::strip_prefix(std::move(payload), prefix_);
          if (not stripped) {
            diagnostic::warning("failed to strip ZeroMQ prefix")
              .primary(args_.endpoint.source)
              .note("{}", render(stripped.error()))
              .emit(ctx);
            co_return;
          }
          payload = std::move(*stripped);
        }
        TENZIR_ASSERT(next_sub_id_ <= static_cast<uint64_t>(
                        std::numeric_limits<int64_t>::max()));
        auto key = data{static_cast<int64_t>(next_sub_id_++)};
        if (not co_await ctx.plan_and_spawn_sub<chunk_ptr>(
              key, args_.parser.inner)) {
          stop_.requestCancellation();
          co_return;
        }
        auto sub = ctx.get_sub(make_view(key));
        TENZIR_ASSERT(sub);
        auto& parser = as<SubHandle<chunk_ptr>>(*sub);
        auto result = co_await parser.push(std::move(payload));
        if (result.is_err()) {
          stop_.requestCancellation();
        } else {
          bytes_read_counter_.add(bytes);
          transport_bytes_in_.add(bytes);
        }
        co_await parser.close();
      });
  }

  auto process_sub(SubKeyView, nova::Events events, Push<nova::Events>& push,
                   OpCtx&) -> Task<void> override {
    events_read_counter_.add(events.active_count());
    co_await push(std::move(events));
  }

  auto stop(OpCtx&) -> Task<void> override {
    stop_.requestCancellation();
    co_return;
  }

  auto state() -> OperatorState override {
    // A stop request only quiesces the reader. Complete after its sender closes
    // and the receiver has drained all payloads accepted before shutdown.
    return read_done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  static auto read_loop(transport::Socket socket, MessageSender sender,
                        folly::CancellationToken stop) -> Task<void> {
    auto token = folly::cancellation_token_merge(
      co_await folly::coro::co_current_cancellation_token, stop);
    while (not token.isCancellationRequested()) {
      // The pool queue and returned future synchronize each ownership handoff,
      // providing the barriers libzmq requires for socket migration. Keep the
      // socket inside the worker so cancellation cannot destroy it during poll.
      auto received
        = co_await spawn_blocking([socket = std::move(socket)]() mutable {
            auto message = socket.receive(receive_timeout);
            return std::pair{std::move(socket), std::move(message)};
          });
      socket = std::move(received.first);
      auto& message = received.second;
      if (message) {
        co_await sender.send(SourceMessage{std::move(*message)});
      } else if (message != ec::timeout) {
        co_await sender.send(SourceMessage{
          ReceiveError{render_socket_error(socket, message.error())}});
        co_return;
      }
    }
  }

  SourceArgs args_;
  std::string prefix_;
  mutable Option<MessageReceiver> message_receiver_;
  folly::CancellationSource stop_;
  bool read_done_ = true;
  uint64_t next_sub_id_ = 0;
  MetricsCounter bytes_read_counter_;
  MetricsCounter events_read_counter_;
  Meter transport_bytes_in_;
};

template <transport::ConnectionMode Mode>
class ZmqSourcePlugin : public virtual OperatorPlugin {
public:
  explicit ZmqSourcePlugin(std::string name) : name_{std::move(name)} {
  }

  auto name() const -> std::string override {
    return name_;
  }

  auto describe() const -> Description override {
    auto d = Describer<SourceArgs, legacy::ZmqSource<Mode>, ZmqSource<Mode>>{};
    d.concurrent_output();
    auto endpoint_arg = d.positional("endpoint", &SourceArgs::endpoint);
    auto prefix_arg = d.named("prefix", &SourceArgs::prefix, "string");
    auto keep_prefix_arg = d.named("keep_prefix", &SourceArgs::keep_prefix);
    auto parser_arg
      = d.pipeline(&SourceArgs::parser, SubOptimize::from_downstream);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      TENZIR_UNUSED(keep_prefix_arg);
      TRY(auto endpoint, ctx.get(endpoint_arg));
      if (endpoint.inner.empty()) {
        diagnostic::error("endpoint must not be empty")
          .primary(endpoint.source)
          .emit(ctx);
      }
      if (auto prefix = ctx.get(prefix_arg)) {
        auto noop_dh = null_diagnostic_handler{};
        auto value = const_eval(*prefix, base_ctx{noop_dh, ctx.reg()});
        if (not value or not is<std::string>(value->inner)) {
          diagnostic::error("`prefix` must be a constant string")
            .primary(prefix->get_location())
            .emit(ctx);
        }
      }
      TRY(auto parser, ctx.get(parser_arg));
      auto output = parser.inner.infer_type(tag_v<chunk_ptr>, ctx);
      if (output.is_error()) {
        return {};
      }
      if (output->template is_not<table_slice>()
          and output->template is_not<nova::Events>()) {
        diagnostic::error("pipeline must return events")
          .primary(parser.source.subloc(0, 1))
          .emit(ctx);
      }
      return {};
    });
    d.spawner(make_stream_source_spawner<SourceArgs, legacy::ZmqSource<Mode>,
                                         ZmqSource<Mode>>(parser_arg));
    return d.without_optimize();
  }

private:
  std::string name_;
};

class FromZmqPlugin final
  : public ZmqSourcePlugin<transport::ConnectionMode::connect> {
public:
  FromZmqPlugin() : ZmqSourcePlugin{"from_zmq"} {
  }
};

class AcceptZmqPlugin final
  : public ZmqSourcePlugin<transport::ConnectionMode::bind> {
public:
  AcceptZmqPlugin() : ZmqSourcePlugin{"accept_zmq"} {
  }
};

} // namespace

} // namespace tenzir::plugins::zmq

TENZIR_REGISTER_PLUGIN(tenzir::plugins::zmq::FromZmqPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::zmq::AcceptZmqPlugin)
