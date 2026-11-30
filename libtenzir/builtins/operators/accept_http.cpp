//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/arc.hpp"
#include "tenzir/async/bounded_queue.hpp"
#include "tenzir/async/mutex.hpp"
#include "tenzir/async/oneshot.hpp"
#include "tenzir/async/semaphore.hpp"
#include "tenzir/atomic.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/co_match.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/inspect_enum_str.hpp"
#include "tenzir/detail/narrow.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/http.hpp"
#include "tenzir/http_server.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/operator/stream_source_spawner.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/option.hpp"
#include "tenzir/pipeline_metrics.hpp"
#include "tenzir/plugin/register.hpp"
#include "tenzir/startup_argument.hpp"
#include "tenzir/tls_options.hpp"
#include "tenzir/variant.hpp"

#include <folly/io/IOBuf.h>
#include <folly/io/async/SSLContext.h>
#include <proxygen/lib/http/HTTPMessage.h>
#include <proxygen/lib/http/coro/HTTPCoroSession.h>
#include <proxygen/lib/http/coro/HTTPFixedSource.h>
#include <proxygen/lib/http/coro/HTTPSourceReader.h>
#include <proxygen/lib/http/coro/server/HTTPServer.h>
#include <proxygen/lib/utils/URL.h>

#include <chrono>
#include <cstddef>
#include <limits>
#include <thread>
#include <utility>

namespace tenzir::plugins::accept_http {

namespace {

struct AcceptHttpArgs {
  StartupArgument<nova::Secret> endpoint;
  Option<located<data>> responses;
  Option<located<uint64_t>> max_request_size;
  Option<located<uint64_t>> max_connections;
  Option<located<data>> tls;
  located<ir::pipeline> parser;
  let_id request;
  location operator_location = location::unknown;

  auto get_max_request_size() const -> size_t {
    if (not max_request_size) {
      return static_cast<size_t>(10 * 1024 * 1024);
    }
    return detail::narrow<size_t>(max_request_size->inner);
  }

  auto get_max_connections() const -> uint64_t {
    return max_connections ? max_connections->inner : uint64_t{10};
  }
};

struct RequestMetadata {
  std::string client_ip;
  std::vector<std::pair<std::string, std::string>> headers;
  std::vector<std::pair<std::string, std::string>> query;
  std::string path;
  std::string fragment;
  std::string method;
  std::string version;
};

struct Response {
  uint16_t status = 200;
  std::string content_type;
  std::string body;
};

using ResponseSignal = Oneshot<uint16_t>;

struct RequestStarted {
  uint64_t request_id;
  RequestMetadata metadata;
  std::string content_encoding;
  Arc<ResponseSignal> response_signal;
};

struct RequestBody {
  uint64_t request_id;
  chunk_ptr chunk;
};

struct RequestFinished {
  uint64_t request_id;
};

// needed to make Message default-constructable
struct Noop {};

using Message = variant<Noop, RequestStarted, RequestBody, RequestFinished>;
using MessageQueue = BoundedQueue<Message>;

auto make_request_metadata(proxygen::HTTPMessage const& request)
  -> RequestMetadata {
  auto result = RequestMetadata{};
  result.client_ip = std::string{request.getClientIP()};
  request.getHeaders().forEach([&](const std::string& k, const std::string& v) {
    result.headers.emplace_back(k, v);
  });
  for (auto const& [k, v] : request.getQueryParams()) {
    result.query.emplace_back(k, v);
  }
  result.path = std::string{request.getPathAsStringPiece()};
  auto const& url = request.getURL();
  if (auto hash = url.find('#'); hash != std::string::npos) {
    result.fragment = url.substr(hash + 1);
  }
  result.method = request.getMethodString();
  for (auto& c : result.method) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  auto const [major, minor] = request.getHTTPVersion();
  result.version = std::to_string(static_cast<int>(major)) + "."
                   + std::to_string(static_cast<int>(minor));
  return result;
}

auto make_request_context(RequestMetadata const& metadata) -> record {
  auto headers = record{};
  for (auto const& [key, value] : metadata.headers) {
    headers[key] = value;
  }
  auto query = record{};
  for (auto const& [key, value] : metadata.query) {
    query[key] = value;
  }
  return record{
    {"headers", std::move(headers)}, {"query", std::move(query)},
    {"path", metadata.path},         {"fragment", metadata.fragment},
    {"method", metadata.method},     {"version", metadata.version},
  };
}

auto get_response_for_path(AcceptHttpArgs const& args, std::string_view path)
  -> Response {
  auto res = Response{};
  if (not args.responses) {
    return res;
  }
  auto const* responses = try_as<record>(args.responses->inner);
  if (not responses) {
    return res;
  }
  auto it = responses->find(std::string{path});
  if (it == responses->end()) {
    return res;
  }
  auto const* entry = try_as<record>(it->second);
  if (not entry) {
    return res;
  }
  auto code_it = entry->find("code");
  auto content_type_it = entry->find("content_type");
  auto body_it = entry->find("body");
  if (code_it == entry->end() or content_type_it == entry->end()
      or body_it == entry->end()) {
    return res;
  }
  auto const* code_i64 = try_as<int64_t>(code_it->second);
  auto const* content_type = try_as<std::string>(content_type_it->second);
  auto const* body = try_as<std::string>(body_it->second);
  if (not code_i64 or not content_type or not body) {
    return res;
  }
  res.status = detail::narrow<uint16_t>(*code_i64);
  res.content_type = *content_type;
  res.body = *body;
  return res;
}

class RequestHandler final : public proxygen::coro::HTTPHandler {
public:
  RequestHandler(AcceptHttpArgs args, Arc<MessageQueue> queue,
                 Arc<Atomic<uint64_t>> request_id_gen,
                 Arc<Semaphore> active_connections)
    : args_{std::move(args)},
      queue_{std::move(queue)},
      request_id_gen_{std::move(request_id_gen)},
      active_connections_{std::move(active_connections)} {
  }

  auto handleRequest(folly::EventBase*, proxygen::coro::HTTPSessionContextPtr,
                     proxygen::coro::HTTPSourceHolder request_source)
    -> folly::coro::Task<proxygen::coro::HTTPSourceHolder> override {
    auto permit = active_connections_->try_acquire();
    if (not permit) {
      co_return proxygen::coro::HTTPFixedSource::makeFixedResponse(503);
    }
    auto request_id = request_id_gen_->fetch_add(1, std::memory_order_relaxed);
    std::string path;
    auto bytes_received = size_t{};
    Arc<ResponseSignal> response_signal{std::in_place};
    auto started = false;
    auto reader = proxygen::coro::HTTPSourceReader{std::move(request_source)};
    reader
      .onHeadersAsync([&](std::unique_ptr<proxygen::HTTPMessage> msg,
                          bool is_final, bool) -> folly::coro::Task<bool> {
        if (not is_final) {
          // Ignore informational 1xx headers and wait for final headers.
          co_return proxygen::coro::HTTPSourceReader::Continue;
        }
        TENZIR_ASSERT(not started);
        started = true;
        auto metadata = make_request_metadata(*msg);
        path = metadata.path;
        auto content_length_header = std::string_view{
          msg->getHeaders().getSingleOrEmpty("Content-Length")};
        if (auto content_length
            = http_server::parse_number<size_t>(content_length_header);
            content_length and *content_length > args_.get_max_request_size()) {
          response_signal->send(413); // payload too large
          co_return proxygen::coro::HTTPSourceReader::Cancel;
        }
        auto encoding
          = std::string{msg->getHeaders().getSingleOrEmpty("Content-Encoding")};
        co_await queue_->enqueue(
          RequestStarted{.request_id = request_id,
                         .metadata = std::move(metadata),
                         .content_encoding = std::move(encoding),
                         .response_signal = response_signal});
        co_return proxygen::coro::HTTPSourceReader::Continue;
      })
      .onBodyAsync([&](quic::BufQueue queue, bool) -> folly::coro::Task<bool> {
        TENZIR_ASSERT(started);
        if (response_signal->has_sent()) {
          co_return proxygen::coro::HTTPSourceReader::Cancel;
        }

        if (not queue.empty()) {
          auto iobuf = queue.move();
          iobuf->coalesce();
          if (bytes_received + iobuf->length() > args_.get_max_request_size()) {
            response_signal->send(413); // payload too large
            co_return proxygen::coro::HTTPSourceReader::Cancel;
          }
          bytes_received += iobuf->length();
          auto payload = chunk::copy(
            std::span{reinterpret_cast<std::byte const*>(iobuf->data()),
                      iobuf->length()});
          co_await queue_->enqueue(
            RequestBody{.request_id = request_id, .chunk = std::move(payload)});
        }
        co_return proxygen::coro::HTTPSourceReader::Continue;
      })
      .onError([&](proxygen::coro::HTTPSourceReader::ErrorContext,
                   const proxygen::coro::HTTPError&) {
        response_signal->send(400);
      });
    // read request
    co_await reader.read(
      detail::narrow<uint32_t>(args_.get_max_request_size()));
    // notify request finished
    co_await queue_->enqueue(RequestFinished{request_id});
    // send response
    auto res_status = co_await response_signal->recv();
    // The Baton inside Oneshot resumes us inline on whatever thread called
    // send(), which is the executor fiber (via finish_sub).  We must
    // reschedule back to the proxygen IO EventBase before touching the
    // queue or returning the response, because proxygen writes the
    // response on this coroutine's executor.
    co_await folly::coro::co_reschedule_on_current_executor;
    auto response = proxygen::coro::HTTPSourceHolder{};
    if (res_status != 200) {
      response = proxygen::coro::HTTPFixedSource::makeFixedResponse(res_status);
    } else {
      auto configured = get_response_for_path(args_, path);
      response = http_server::make_response(
        configured.status, configured.content_type, configured.body);
    }
    co_return http_server::track_response_delivery(
      std::move(response),
      [queue = queue_, active_connections = active_connections_,
       permit = std::move(*permit)]() mutable {
        TENZIR_UNUSED(active_connections);
        permit.release();
        queue->force_enqueue(Noop{});
      });
  }

private:
  AcceptHttpArgs args_;
  Arc<MessageQueue> queue_;
  Arc<Atomic<uint64_t>> request_id_gen_;
  Arc<Semaphore> active_connections_;
};

namespace legacy {

class AcceptHttp final : public Operator<void, table_slice> {
public:
  explicit AcceptHttp(AcceptHttpArgs args)
    : args_{std::move(args)},
      active_connections_{std::in_place, args_.get_max_connections()} {
  }

  ~AcceptHttp() noexcept override {
    force_stop();
  }
  AcceptHttp(AcceptHttp const&) = delete;
  AcceptHttp(AcceptHttp&&) noexcept = default;
  auto operator=(AcceptHttp const&) -> AcceptHttp& = delete;
  auto operator=(AcceptHttp&&) -> AcceptHttp& = delete;

  auto start(OpCtx& ctx) -> Task<void> override {
    auto config = co_await make_config(ctx);
    if (not config) {
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    auto request_id_gen = Arc<Atomic<uint64_t>>{std::in_place, uint64_t{0}};
    auto request_handler = std::make_shared<RequestHandler>(
      args_, message_queue_, request_id_gen, active_connections_);
    auto server = co_await http_server::Server::start(
      std::move(config.unwrap()), std::move(request_handler));
    if (server.is_err()) {
      diagnostic::error("failed to start HTTP server: {}",
                        std::move(server).unwrap_err())
        .primary(args_.endpoint)
        .emit(ctx);
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    server_ = std::move(server).unwrap();
    // Forceful cancellation still bypasses the graceful drain path.
    ctx.spawn_task([this]() -> Task<void> {
      co_await catch_cancellation(wait_forever());
      force_stop();
    });
    events_read_counter_
      = ctx.make_counter(MetricsLabel{"operator", "accept_http"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::events);
    lifecycle_ = Lifecycle::running;
    co_return;
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    TENZIR_UNUSED(dh);
    co_return co_await message_queue_->dequeue();
  }

  auto process_task(Any result, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    TENZIR_UNUSED(push);
    auto message = std::move(result).as<Message>();
    co_await co_match(
      std::move(message),
      [&](RequestStarted msg) -> Task<void> {
        auto pipeline = args_.parser.inner;
        // Bind the request context in the parser subpipeline for this request
        pipeline.bind(args_.request, make_request_context(msg.metadata));
        auto request_dh = null_diagnostic_handler{};
        auto plan = ir::make_plan(std::move(pipeline), tag_v<chunk_ptr>,
                                  base_ctx{request_dh, ctx.reg()});
        if (not plan) {
          diagnostic::warning("failed to prepare parser pipeline for request")
            .primary(args_.endpoint)
            .note("request path: {}", msg.metadata.path)
            .emit(ctx);
          msg.response_signal->send(500); // internal server error
          co_return;
        }
        auto decompressor
          = Option<std::shared_ptr<arrow::util::Decompressor>>{None{}};
        if (not msg.content_encoding.empty()) {
          decompressor = http::make_decompressor(msg.content_encoding, ctx);
        }
        auto request_id = msg.request_id;
        auto bytes_read = ctx.make_counter(
          MetricsLabel{"client_ip", MetricsLabel::FixedString::truncate(
                                      msg.metadata.client_ip)},
          MetricsDirection::read, MetricsVisibility::external_,
          MetricsUnit::bytes);
        {
          auto active_requests = co_await active_requests_.lock();
          active_requests->emplace(
            request_id, ActiveRequest{.metadata = std::move(msg.metadata),
                                      .decompressor = std::move(decompressor),
                                      .finished = msg.response_signal,
                                      .bytes_read = std::move(bytes_read)});
        }
        co_await ctx.spawn_sub(request_id, std::move(*plan),
                               DiagnosticBehavior::ErrorToWarning);
      },
      [&](RequestBody body) -> Task<void> {
        auto chunk = std::move(body.chunk);
        {
          auto active_requests = co_await active_requests_.lock();
          auto it = active_requests->find(body.request_id);
          if (it == active_requests->end()) {
            // Request was dropped (e.g. pipeline substitution failed).
            co_return;
          }
          auto& req = it->second;
          if (req.drop_body) {
            co_return;
          }
          if (req.decompressor) {
            auto remaining = args_.get_max_request_size() - req.output_bytes;
            auto input_span = std::span<std::byte const>{
              reinterpret_cast<std::byte const*>(chunk->data()), chunk->size()};
            auto decompressed = http::decompress_chunk(
              **req.decompressor, input_span, ctx.dh(), remaining);
            if (decompressed.is_err()) {
              req.drop_body = true;
              req.finished->send(std::move(decompressed).unwrap_err());
              co_return;
            }
            chunk = chunk::make(std::move(decompressed).unwrap());
          }
          if (req.output_bytes + chunk->size() > args_.get_max_request_size()) {
            diagnostic::warning("request body exceeds `max_request_size`")
              .primary(args_.endpoint)
              .note("request path: {}", req.metadata.path)
              .note("rejecting request body")
              .emit(ctx);
            req.drop_body = true;
            req.finished->send(413); // payload too large
            co_return;
          }
          req.bytes_read.add(chunk->size());
          req.output_bytes += chunk->size();
        }
        if (auto sub = ctx.get_sub(body.request_id)) {
          auto& parser = as<SubHandle<chunk_ptr>>(*sub);
          auto push_result = co_await parser.push(std::move(chunk));
          if (push_result.is_err()) {
            auto active_requests = co_await active_requests_.lock();
            if (auto it = active_requests->find(body.request_id);
                it != active_requests->end()) {
              it->second.drop_body = true;
            }
          }
        }
      },
      [&](RequestFinished msg) -> Task<void> {
        if (auto sub = ctx.get_sub(msg.request_id)) {
          auto& parser = as<SubHandle<chunk_ptr>>(*sub);
          co_await parser.close();
        }
      },
      [&](Noop) -> Task<void> {
        co_return;
      });
  }

  auto process_sub(SubKeyView key, table_slice slice, Push<table_slice>& push,
                   OpCtx& ctx) -> Task<void> override {
    TENZIR_UNUSED(ctx, key);
    auto const rows = slice.rows();
    co_await push(std::move(slice));
    events_read_counter_.add(rows);
  }

  auto finish_sub(SubKeyView key, Push<table_slice>&, OpCtx&)
    -> Task<void> override {
    auto request_id = as<uint64_t>(key);
    {
      auto active_requests = co_await active_requests_.lock();
      auto it = active_requests->find(request_id);
      if (it == active_requests->end()) {
        co_return;
      }
      // notify the handler to respond
      it->second.finished->send(200);
      active_requests->erase(request_id);
    }
    co_return;
  }

  auto finish_sub(SubKeyView key, failure error, Push<table_slice>& push,
                  OpCtx& ctx) -> Task<void> override {
    TENZIR_UNUSED(error);
    co_await finish_sub(key, push, ctx);
  }

  auto finalize(Push<table_slice>& push, OpCtx& ctx)
    -> Task<FinalizeBehavior> override {
    TENZIR_UNUSED(push);
    if (lifecycle_ == Lifecycle::done) {
      co_return FinalizeBehavior::done;
    }
    begin_draining(ctx);
    maybe_finish_draining();
    co_return lifecycle_ == Lifecycle::done ? FinalizeBehavior::done
                                            : FinalizeBehavior::continue_;
  }

  auto stop(OpCtx& ctx) -> Task<void> override {
    begin_draining(ctx);
    maybe_finish_draining();
    co_return;
  }

  auto state() -> OperatorState override {
    maybe_finish_draining();
    return lifecycle_ == Lifecycle::done ? OperatorState::done
                                         : OperatorState::normal;
  }

private:
  enum class Lifecycle {
    starting,
    running,
    draining,
    done,
  };

  struct ActiveRequest {
    RequestMetadata metadata;
    // Non-null only when the request carries a supported Content-Encoding.
    Option<std::shared_ptr<arrow::util::Decompressor>> decompressor;
    size_t output_bytes = 0;
    bool drop_body = false;
    Arc<ResponseSignal> finished;
    MetricsCounter bytes_read;
  };

  static constexpr auto drain_timeout = std::chrono::seconds{5};

  MetricsCounter events_read_counter_;
  Lifecycle lifecycle_ = Lifecycle::starting;
  Option<std::chrono::steady_clock::time_point> drain_deadline_ = None{};

  void force_stop() {
    if (lifecycle_ == Lifecycle::done) {
      return;
    }
    lifecycle_ = Lifecycle::done;
    drain_deadline_ = None{};
    if (server_) {
      (*server_)->force_stop();
      server_ = None{};
    }
  }

  auto begin_draining(OpCtx& ctx) -> void {
    if (lifecycle_ != Lifecycle::running) {
      return;
    }
    lifecycle_ = Lifecycle::draining;
    drain_deadline_ = std::chrono::steady_clock::now() + drain_timeout;
    ctx.spawn_task([queue = message_queue_,
                    deadline = *drain_deadline_]() mutable -> Task<void> {
      co_await sleep_until(deadline);
      queue->force_enqueue(Noop{});
    });
    if (server_) {
      (*server_)->drain();
    }
  }

  auto maybe_finish_draining() -> void {
    if (lifecycle_ != Lifecycle::draining) {
      return;
    }
    if (drain_deadline_
        and std::chrono::steady_clock::now() >= *drain_deadline_) {
      force_stop();
      return;
    }
    // A connection holds its permit from the moment it is accepted until its
    // handler returns, i.e. until the response has been sent. While the permit
    // is held the connection may still have request messages queued or a
    // request in flight, so a full set of available permits is a sufficient
    // signal that all accepted work has drained.
    if (active_connections_->available_permits()
          != detail::narrow<size_t>(args_.get_max_connections())
        or not message_queue_->empty()) {
      return;
    }
    drain_deadline_ = None{};
    if (server_) {
      (*server_)->finish();
      server_ = None{};
    }
    lifecycle_ = Lifecycle::done;
  }

  auto make_config(OpCtx& ctx) const
    -> Task<Option<proxygen::coro::HTTPServer::Config>> {
    auto resolved_endpoint
      = co_await args_.endpoint.evaluate_string(ctx, "endpoint");
    if (not resolved_endpoint) {
      co_return None{};
    }
    auto config
      = http_server::make_config(*resolved_endpoint,
                                 args_.endpoint.get_location(), args_.tls,
                                 ctx.actor_system().config(), ctx.dh());
    if (not config) {
      co_return None{};
    }
    co_return std::move(*config);
  }

  // --- config ---
  AcceptHttpArgs args_;
  // --- transient ---
  mutable Arc<MessageQueue> message_queue_{std::in_place, uint32_t{64}};
  Option<Box<http_server::Server>> server_;
  Mutex<std::unordered_map<uint64_t, ActiveRequest>> active_requests_{{}};
  Arc<Semaphore> active_connections_;
};

} // namespace legacy

class AcceptHttp final : public Operator<void, nova::Events> {
public:
  explicit AcceptHttp(AcceptHttpArgs args)
    : args_{std::move(args)},
      active_connections_{std::in_place, args_.get_max_connections()} {
  }

  ~AcceptHttp() noexcept override {
    force_stop();
  }
  AcceptHttp(AcceptHttp const&) = delete;
  AcceptHttp(AcceptHttp&&) noexcept = default;
  auto operator=(AcceptHttp const&) -> AcceptHttp& = delete;
  auto operator=(AcceptHttp&&) -> AcceptHttp& = delete;

  auto start(OpCtx& ctx) -> Task<void> override {
    transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
    auto config = co_await make_config(ctx);
    if (not config) {
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    auto request_id_gen = Arc<Atomic<uint64_t>>{std::in_place, uint64_t{0}};
    auto request_handler = std::make_shared<RequestHandler>(
      args_, message_queue_, request_id_gen, active_connections_);
    auto server = co_await http_server::Server::start(
      std::move(config.unwrap()), std::move(request_handler));
    if (server.is_err()) {
      diagnostic::error("failed to start HTTP server: {}",
                        std::move(server).unwrap_err())
        .primary(args_.endpoint)
        .emit(ctx);
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    server_ = std::move(server).unwrap();
    // Forceful cancellation still bypasses the graceful drain path.
    ctx.spawn_task([this]() -> Task<void> {
      co_await catch_cancellation(wait_forever());
      force_stop();
    });
    events_read_counter_
      = ctx.make_counter(MetricsLabel{"operator", "accept_http"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::events);
    lifecycle_ = Lifecycle::running;
    co_return;
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    TENZIR_UNUSED(dh);
    co_return co_await message_queue_->dequeue();
  }

  auto process_task(Any result, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    TENZIR_UNUSED(push);
    auto message = std::move(result).as<Message>();
    co_await co_match(
      std::move(message),
      [&](RequestStarted msg) -> Task<void> {
        auto pipeline = args_.parser.inner;
        // Bind the request context in the parser subpipeline for this request
        pipeline.bind(args_.request, make_request_context(msg.metadata));
        auto request_dh = null_diagnostic_handler{};
        auto plan = ir::make_plan(std::move(pipeline), tag_v<chunk_ptr>,
                                  base_ctx{request_dh, ctx.reg()});
        if (not plan) {
          diagnostic::warning("failed to prepare parser pipeline for request")
            .primary(args_.endpoint)
            .note("request path: {}", msg.metadata.path)
            .emit(ctx);
          msg.response_signal->send(500); // internal server error
          co_return;
        }
        auto decompressor
          = Option<std::shared_ptr<arrow::util::Decompressor>>{None{}};
        if (not msg.content_encoding.empty()) {
          decompressor = http::make_decompressor(msg.content_encoding, ctx);
        }
        auto request_id = msg.request_id;
        auto bytes_read = ctx.make_counter(
          MetricsLabel{"client_ip", MetricsLabel::FixedString::truncate(
                                      msg.metadata.client_ip)},
          MetricsDirection::read, MetricsVisibility::external_,
          MetricsUnit::bytes);
        {
          auto active_requests = co_await active_requests_.lock();
          active_requests->emplace(
            request_id, ActiveRequest{.metadata = std::move(msg.metadata),
                                      .decompressor = std::move(decompressor),
                                      .finished = msg.response_signal,
                                      .bytes_read = std::move(bytes_read)});
        }
        co_await ctx.spawn_sub(request_id, std::move(*plan),
                               DiagnosticBehavior::ErrorToWarning);
      },
      [&](RequestBody body) -> Task<void> {
        auto chunk = std::move(body.chunk);
        // What arrived, before decompression.
        auto const input_bytes = chunk->size();
        {
          auto active_requests = co_await active_requests_.lock();
          auto it = active_requests->find(body.request_id);
          if (it == active_requests->end()) {
            // Request was dropped (e.g. pipeline substitution failed).
            co_return;
          }
          auto& req = it->second;
          if (req.drop_body) {
            co_return;
          }
          if (req.decompressor) {
            auto remaining = args_.get_max_request_size() - req.output_bytes;
            auto input_span = std::span<std::byte const>{
              reinterpret_cast<std::byte const*>(chunk->data()), chunk->size()};
            auto decompressed = http::decompress_chunk(
              **req.decompressor, input_span, ctx.dh(), remaining);
            if (decompressed.is_err()) {
              req.drop_body = true;
              req.finished->send(std::move(decompressed).unwrap_err());
              co_return;
            }
            chunk = chunk::make(std::move(decompressed).unwrap());
          }
          if (req.output_bytes + chunk->size() > args_.get_max_request_size()) {
            diagnostic::warning("request body exceeds `max_request_size`")
              .primary(args_.endpoint)
              .note("request path: {}", req.metadata.path)
              .note("rejecting request body")
              .emit(ctx);
            req.drop_body = true;
            req.finished->send(413); // payload too large
            co_return;
          }
          req.bytes_read.add(chunk->size());
          req.input_bytes += input_bytes;
          req.output_bytes += chunk->size();
        }
        if (auto sub = ctx.get_sub(body.request_id)) {
          auto& parser = as<SubHandle<chunk_ptr>>(*sub);
          auto push_result = co_await parser.push(std::move(chunk));
          if (push_result.is_err()) {
            auto active_requests = co_await active_requests_.lock();
            if (auto it = active_requests->find(body.request_id);
                it != active_requests->end()) {
              it->second.drop_body = true;
            }
          }
        }
      },
      [&](RequestFinished msg) -> Task<void> {
        if (auto sub = ctx.get_sub(msg.request_id)) {
          auto& parser = as<SubHandle<chunk_ptr>>(*sub);
          co_await parser.close();
        }
      },
      [&](Noop) -> Task<void> {
        co_return;
      });
  }

  auto process_sub(SubKeyView key, nova::Events slice, Push<nova::Events>& push,
                   OpCtx& ctx) -> Task<void> override {
    TENZIR_UNUSED(ctx, key);
    auto const rows = slice.active_count();
    co_await push(std::move(slice));
    events_read_counter_.add(rows);
  }

  auto finish_sub(SubKeyView key, Push<nova::Events>&, OpCtx&)
    -> Task<void> override {
    co_await finish_request(as<uint64_t>(key), true);
  }

  auto finish_sub(SubKeyView key, failure error, Push<nova::Events>&, OpCtx&)
    -> Task<void> override {
    TENZIR_UNUSED(error);
    co_await finish_request(as<uint64_t>(key), false);
  }

  auto finalize(Push<nova::Events>& push, OpCtx& ctx)
    -> Task<FinalizeBehavior> override {
    TENZIR_UNUSED(push);
    if (lifecycle_ == Lifecycle::done) {
      co_return FinalizeBehavior::done;
    }
    begin_draining(ctx);
    maybe_finish_draining();
    co_return lifecycle_ == Lifecycle::done ? FinalizeBehavior::done
                                            : FinalizeBehavior::continue_;
  }

  auto stop(OpCtx& ctx) -> Task<void> override {
    begin_draining(ctx);
    maybe_finish_draining();
    co_return;
  }

  auto state() -> OperatorState override {
    maybe_finish_draining();
    return lifecycle_ == Lifecycle::done ? OperatorState::done
                                         : OperatorState::normal;
  }

  auto snapshot(Serde&) -> void override {
    // A request gets its response only after its events went downstream, so a
    // checkpoint may commit the events of a request that is still in flight.
    // A restored operator cannot answer it, and the client that retries the
    // request delivers its events twice.
    diagnostic::error("accept_http does not support checkpoints yet")
      .primary(args_.operator_location)
      .throw_();
  }

private:
  enum class Lifecycle {
    starting,
    running,
    draining,
    done,
  };

  struct ActiveRequest {
    RequestMetadata metadata;
    // Non-null only when the request carries a supported Content-Encoding.
    Option<std::shared_ptr<arrow::util::Decompressor>> decompressor;
    // The body bytes that arrived, before decompression.
    size_t input_bytes = 0;
    size_t output_bytes = 0;
    bool drop_body = false;
    Arc<ResponseSignal> finished;
    MetricsCounter bytes_read;
  };

  static constexpr auto drain_timeout = std::chrono::seconds{5};

  /// Answers a request whose parser finished. Only the body of a request that
  /// was parsed in full counts as transport, not one that was rejected.
  auto finish_request(uint64_t request_id, bool parsed) -> Task<void> {
    auto active_requests = co_await active_requests_.lock();
    auto it = active_requests->find(request_id);
    if (it == active_requests->end()) {
      co_return;
    }
    if (parsed and not it->second.drop_body) {
      transport_bytes_in_.add(it->second.input_bytes);
    }
    // notify the handler to respond
    it->second.finished->send(200);
    active_requests->erase(it);
  }

  MetricsCounter events_read_counter_;
  Lifecycle lifecycle_ = Lifecycle::starting;
  Option<std::chrono::steady_clock::time_point> drain_deadline_ = None{};

  void force_stop() {
    if (lifecycle_ == Lifecycle::done) {
      return;
    }
    lifecycle_ = Lifecycle::done;
    drain_deadline_ = None{};
    if (server_) {
      (*server_)->force_stop();
      server_ = None{};
    }
  }

  auto begin_draining(OpCtx& ctx) -> void {
    if (lifecycle_ != Lifecycle::running) {
      return;
    }
    lifecycle_ = Lifecycle::draining;
    drain_deadline_ = std::chrono::steady_clock::now() + drain_timeout;
    ctx.spawn_task([queue = message_queue_,
                    deadline = *drain_deadline_]() mutable -> Task<void> {
      co_await sleep_until(deadline);
      queue->force_enqueue(Noop{});
    });
    if (server_) {
      (*server_)->drain();
    }
  }

  auto maybe_finish_draining() -> void {
    if (lifecycle_ != Lifecycle::draining) {
      return;
    }
    if (drain_deadline_
        and std::chrono::steady_clock::now() >= *drain_deadline_) {
      force_stop();
      return;
    }
    // A connection holds its permit from the moment it is accepted until its
    // handler returns, i.e. until the response has been sent. While the permit
    // is held the connection may still have request messages queued or a
    // request in flight, so a full set of available permits is a sufficient
    // signal that all accepted work has drained.
    if (active_connections_->available_permits()
          != detail::narrow<size_t>(args_.get_max_connections())
        or not message_queue_->empty()) {
      return;
    }
    drain_deadline_ = None{};
    if (server_) {
      (*server_)->finish();
      server_ = None{};
    }
    lifecycle_ = Lifecycle::done;
  }

  auto make_config(OpCtx& ctx) const
    -> Task<Option<proxygen::coro::HTTPServer::Config>> {
    auto resolved_endpoint
      = co_await args_.endpoint.evaluate_string(ctx, "endpoint");
    if (not resolved_endpoint) {
      co_return None{};
    }
    auto config
      = http_server::make_config(*resolved_endpoint,
                                 args_.endpoint.get_location(), args_.tls,
                                 ctx.actor_system().config(), ctx.dh());
    if (not config) {
      co_return None{};
    }
    co_return std::move(*config);
  }

  // --- config ---
  AcceptHttpArgs args_;
  // --- transient ---
  mutable Arc<MessageQueue> message_queue_{std::in_place, uint32_t{64}};
  Option<Box<http_server::Server>> server_;
  Mutex<std::unordered_map<uint64_t, ActiveRequest>> active_requests_{{}};
  Arc<Semaphore> active_connections_;
  Meter transport_bytes_in_;
};

class AcceptHttpPlugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "accept_http";
  }

  auto describe() const -> Description override {
    auto d = Describer<AcceptHttpArgs, legacy::AcceptHttp, AcceptHttp>{};
    d.concurrent_output();
    d.positional("endpoint", &AcceptHttpArgs::endpoint);
    auto responses_arg
      = d.named("responses", &AcceptHttpArgs::responses, "record");
    auto max_request_size_arg
      = d.named("max_request_size", &AcceptHttpArgs::max_request_size);
    auto max_connections_arg
      = d.named("max_connections", &AcceptHttpArgs::max_connections);
    auto tls_validator
      = tls_options{{.tls_default = false, .is_server = true}}.add_to_describer(
        d, &AcceptHttpArgs::tls);
    auto parser_arg
      = d.pipeline(&AcceptHttpArgs::parser, SubOptimize::from_downstream,
                   {{"request", &AcceptHttpArgs::request}});
    d.operator_location(&AcceptHttpArgs::operator_location);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      tls_validator(ctx);
      if (auto responses = ctx.get(responses_arg)) {
        auto const* rec = try_as<record>(responses->inner);
        if (not rec) {
          diagnostic::error("`responses` must be a record")
            .primary(responses->source)
            .emit(ctx);
        } else if (rec->empty()) {
          diagnostic::error("`responses` must not be empty")
            .primary(responses->source)
            .emit(ctx);
        } else {
          for (auto const& [path, value] : *rec) {
            auto const* entry = try_as<record>(value);
            if (not entry) {
              diagnostic::error("`responses.{}` must be a record", path)
                .primary(responses->source)
                .emit(ctx);
              continue;
            }
            auto code_it = entry->find("code");
            if (code_it == entry->end() or not is<int64_t>(code_it->second)) {
              diagnostic::error("`responses.{}.code` must be `int`", path)
                .primary(responses->source)
                .emit(ctx);
              continue;
            }
            auto content_type_it = entry->find("content_type");
            if (content_type_it == entry->end()
                or not is<std::string>(content_type_it->second)) {
              diagnostic::error("`responses.{}.content_type` must be `string`",
                                path)
                .primary(responses->source)
                .emit(ctx);
              continue;
            }
            auto body_it = entry->find("body");
            if (body_it == entry->end()
                or not is<std::string>(body_it->second)) {
              diagnostic::error("`responses.{}.body` must be `string`", path)
                .primary(responses->source)
                .emit(ctx);
              continue;
            }
            auto const* code_i64 = try_as<int64_t>(code_it->second);
            if (not code_i64 or *code_i64 < 100 or *code_i64 >= 600) {
              diagnostic::error("got invalid http status code `{}`", *code_i64)
                .primary(responses->source)
                .emit(ctx);
              continue;
            }
          }
        }
      }
      if (auto max_request_size = ctx.get(max_request_size_arg)) {
        if (max_request_size->inner == 0) {
          diagnostic::error("`max_request_size` must be greater than 0")
            .primary(max_request_size->source)
            .emit(ctx);
        } else if (max_request_size->inner > static_cast<uint64_t>(
                     std::numeric_limits<uint32_t>::max())) {
          diagnostic::error("`max_request_size` is too large")
            .primary(max_request_size->source)
            .note("maximum supported value: {}",
                  std::numeric_limits<uint32_t>::max())
            .emit(ctx);
        }
      }
      if (auto max_connections = ctx.get(max_connections_arg)) {
        if (max_connections->inner == 0) {
          diagnostic::error("`max_connections` must be greater than 0")
            .primary(max_connections->source)
            .emit(ctx);
        } else if (max_connections->inner > static_cast<uint64_t>(
                     std::numeric_limits<uint32_t>::max())) {
          diagnostic::error("`max_connections` is too large")
            .primary(max_connections->source)
            .note("maximum supported value: {}",
                  std::numeric_limits<uint32_t>::max())
            .emit(ctx);
        }
      }
      TRY(auto parser, ctx.get(parser_arg));
      auto output = parser.inner.infer_type(tag_v<chunk_ptr>, ctx);
      if (output.is_error()) {
        return {};
      }
      if (output->is_not<table_slice>() and output->is_not<nova::Events>()) {
        diagnostic::error("pipeline must return events")
          .primary(parser.source.subloc(0, 1))
          .emit(ctx);
      }
      return {};
    });
    d.spawner(
      make_stream_source_spawner<AcceptHttpArgs, legacy::AcceptHttp, AcceptHttp>(
        parser_arg));
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::accept_http

TENZIR_REGISTER_PLUGIN(tenzir::plugins::accept_http::AcceptHttpPlugin)
