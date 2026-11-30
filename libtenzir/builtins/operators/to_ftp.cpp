//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async.hpp"

#include <tenzir/async/curl.hpp>
#include <tenzir/co_match.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/pipeline_metrics.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/secret_resolution.hpp>
#include <tenzir/tls_options.hpp>

#include <folly/coro/BoundedQueue.h>

namespace tenzir::plugins::to_ftp {

namespace {

constexpr auto upload_queue_capacity = size_t{16};
constexpr auto upload_message_queue_capacity = uint32_t{16};

struct ToFtpArgs {
  StartupArgument<nova::Secret> url;
  Option<located<data>> tls;
  located<ir::pipeline> printer;
};

struct UploadChunk {
  chunk_ptr chunk;
};

struct UploadInputDone {};

struct UploadAbort {
  bool terminal = false;
};

using UploadMessage = variant<UploadChunk, UploadInputDone, UploadAbort>;
using UploadMessageQueue = folly::coro::BoundedQueue<UploadMessage>;

auto add_default_ftp_scheme(std::string& url) -> void {
  if (not url.starts_with("ftp://") and not url.starts_with("ftps://")) {
    url.insert(0, "ftp://");
  }
}

auto make_tls_options(std::string_view url, Option<located<data>> const& tls)
  -> tls_options {
  if (tls) {
    return tls_options{*tls, {.is_server = false}};
  }
  auto tls_default = url.starts_with("ftps://");
  return tls_options{located{data{tls_default}, location::unknown},
                     {.is_server = false}};
}

auto resolve_url(OpCtx& ctx, ToFtpArgs const& args, std::string& resolved_url)
  -> Task<bool> {
  resolved_url.clear();
  auto value = co_await args.url.evaluate_string(ctx, "url");
  if (not value) {
    co_return false;
  }
  resolved_url = std::move(*value);
  if (resolved_url.empty()) {
    diagnostic::error("`url` must not be empty").primary(args.url).emit(ctx);
    co_return false;
  }
  add_default_ftp_scheme(resolved_url);
  co_return true;
}

template <class Input>
class ToFtp final : public Operator<Input, void> {
public:
  explicit ToFtp(ToFtpArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    transport_bytes_out_ = ctx.make_meter(MeterKind::transport_bytes_out);
    if (not co_await resolve_url(ctx, args_, resolved_url_)) {
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    auto tls = make_tls_options(resolved_url_, args_.tls);
    if (auto valid
        = tls.validate(resolved_url_, args_.url.get_location(), ctx.dh());
        not valid) {
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    auto pipeline = args_.printer.inner;
    auto resolved_tls = tls.resolve(ctx.actor_system().config(), ctx);
    if (not resolved_tls) {
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    session_.emplace(CurlSession::make(ctx.io_executor()));
    auto& easy = session_->easy();
    if (not curl::try_set(easy, CURLOPT_DEFAULT_PROTOCOL, "ftp")) {
      diagnostic::error("failed to configure FTP upload")
        .primary(args_.url.get_location())
        .note("failed to set curl option `CURLOPT_DEFAULT_PROTOCOL`")
        .emit(ctx);
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    if (not curl::try_set(easy, CURLOPT_URL, resolved_url_)) {
      diagnostic::error("failed to configure FTP upload")
        .primary(args_.url.get_location())
        .note("failed to set curl option `CURLOPT_URL`")
        .emit(ctx);
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    if (not curl::try_set(easy, CURLOPT_UPLOAD, 1L)) {
      diagnostic::error("failed to configure FTP upload")
        .primary(args_.url.get_location())
        .note("failed to set curl option `CURLOPT_UPLOAD`")
        .emit(ctx);
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    if (auto err = resolved_tls->apply_to(easy, resolved_url_); err.valid()) {
      diagnostic::error("failed to configure FTP upload")
        .primary(args_.url.get_location())
        .note("{}", err)
        .emit(ctx);
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    bytes_write_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_ftp"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    events_write_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_ftp"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::events);
    auto code = easy.set([](std::span<const std::byte>) {});
    if (code != curl::easy::code::ok) {
      diagnostic::error("failed to configure FTP upload")
        .primary(args_.url.get_location())
        .note("curl error: {}", curl::to_string(code))
        .emit(ctx);
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    if (not co_await ctx.plan_and_spawn_sub<Input>(caf::none,
                                                   std::move(pipeline))) {
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    upload_task_.emplace(ctx.spawn_task(upload_loop(ctx)));
    co_return;
  }

  auto process(Input input, OpCtx& ctx) -> Task<void> override {
    if (lifecycle_ != Lifecycle::running) {
      co_return;
    }
    auto sub = ctx.get_sub(caf::none);
    if (not sub) {
      lifecycle_ = Lifecycle::draining;
      co_await request_upload_abort(true);
      co_await finish_upload_task();
      co_return;
    }
    auto const rows = [&] {
      if constexpr (std::same_as<Input, nova::Events>) {
        return input.active_count();
      } else {
        return input.rows();
      }
    }();
    auto& printer = as<SubHandle<Input>>(*sub);
    auto push_result = co_await printer.push(std::move(input));
    if (push_result.is_err()) {
      // A closed printer input can be an intentional early shutdown, e.g., from
      // `head`. Let `finish_sub()` close the upload with EOF instead of
      // turning already-produced printer output into a local abort.
      lifecycle_ = Lifecycle::draining;
      co_return;
    }
    events_write_counter_.add(rows);
  }

  auto process_sub(SubKeyView, chunk_ptr chunk, OpCtx&) -> Task<void> override {
    if (not chunk or chunk->size() == 0) {
      co_return;
    }
    co_await upload_messages_->enqueue(UploadChunk{std::move(chunk)});
  }

  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> override {
    if (lifecycle_ == Lifecycle::done) {
      co_return FinalizeBehavior::done;
    }
    if (lifecycle_ == Lifecycle::running) {
      lifecycle_ = Lifecycle::draining;
      if (auto sub = ctx.get_sub(caf::none)) {
        auto& printer = as<SubHandle<Input>>(*sub);
        co_await printer.close();
        co_return FinalizeBehavior::continue_;
      }
      co_await request_upload_done();
      co_await finish_upload_task();
      co_return FinalizeBehavior::done;
    }
    co_return lifecycle_ == Lifecycle::done ? FinalizeBehavior::done
                                            : FinalizeBehavior::continue_;
  }

  auto finish_sub(SubKeyView, OpCtx&) -> Task<void> override {
    if (lifecycle_ == Lifecycle::done) {
      co_return;
    }
    co_await upload_messages_->enqueue(UploadInputDone{});
    co_await finish_upload_task();
  }

  auto state() -> OperatorState override {
    return lifecycle_ == Lifecycle::done ? OperatorState::done
                                         : OperatorState::normal;
  }

private:
  auto request_upload_done() -> Task<void> {
    if (not upload_task_) {
      co_return;
    }
    co_await upload_messages_->enqueue(UploadInputDone{});
  }

  auto request_upload_abort(bool terminal) -> Task<void> {
    if (not upload_task_) {
      co_return;
    }
    co_await upload_messages_->enqueue(UploadAbort{.terminal = terminal});
  }

  auto finish_upload_task() -> Task<void> {
    if (not upload_task_) {
      lifecycle_ = Lifecycle::done;
      co_return;
    }
    auto upload_task = std::move(*upload_task_);
    upload_task_.reset();
    co_await upload_task.join();
    lifecycle_ = Lifecycle::done;
  }

  auto upload_loop(OpCtx& ctx) -> Task<void> {
    TENZIR_ASSERT(session_);
    auto upload = session_->start_upload(upload_queue_capacity);
    auto uploaded_anything = false;
    auto local_abort = false;
    auto accepting_chunks = true;
    auto finish = [&]() -> Task<void> {
      auto upload_result = co_await upload.result();
      emit_upload_result(ctx, upload_result, uploaded_anything, local_abort);
    };
    while (true) {
      auto message = co_await upload_messages_->dequeue();
      auto done = co_await co_match(
        std::move(message),
        [&](UploadChunk message) -> Task<bool> {
          if (not accepting_chunks) {
            co_return false;
          }
          const auto bytes = message.chunk->size();
          if (co_await upload.push(std::move(message.chunk))) {
            uploaded_anything = true;
            bytes_write_counter_.add(bytes);
            transport_bytes_out_.add(bytes);
            co_return false;
          }
          accepting_chunks = false;
          co_return false;
        },
        [&](UploadInputDone) -> Task<bool> {
          if (not local_abort) {
            upload.close();
          }
          co_await finish();
          co_return true;
        },
        [&](UploadAbort abort) -> Task<bool> {
          local_abort = true;
          accepting_chunks = false;
          upload.abort();
          if (not abort.terminal) {
            co_return false;
          }
          co_await finish();
          co_return true;
        });
      if (done) {
        co_return;
      }
    }
  }

  auto emit_upload_result(OpCtx& ctx, CurlUploadResult& upload_result,
                          bool uploaded_anything, bool local_abort) -> void {
    if (upload_result.is_ok()) {
      auto const& done = upload_result.unwrap();
      if (done.status == CurlTransferStatus::finished and done.response_code
          and uploaded_anything) {
        auto response_code = *done.response_code;
        if (response_code < 200 or response_code > 299) {
          diagnostic::error("FTP upload failed")
            .primary(args_.url.get_location())
            .note("FTP response code: {}", response_code)
            .emit(ctx);
        }
      }
    }
    if (upload_result.is_err() and not local_abort) {
      diagnostic::error("FTP upload failed")
        .primary(args_.url.get_location())
        .note("curl error: {}", to_string(upload_result.unwrap_err()))
        .emit(ctx);
    }
  }

  enum class Lifecycle {
    running,
    draining,
    done,
  };

  Option<CurlSession> session_;
  Option<AsyncHandle<void>> upload_task_;
  mutable Box<UploadMessageQueue> upload_messages_{
    std::in_place,
    upload_message_queue_capacity,
  };
  ToFtpArgs args_;
  std::string resolved_url_;
  MetricsCounter bytes_write_counter_;
  MetricsCounter events_write_counter_;
  Meter transport_bytes_out_;
  Lifecycle lifecycle_ = Lifecycle::running;
};

class ToFtpPlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "to_ftp";
  }

  auto describe() const -> Description override {
    auto d = Describer<ToFtpArgs, ToFtp<table_slice>, ToFtp<nova::Events>>{};
    d.positional("url", &ToFtpArgs::url);
    auto tls_validator
      = tls_options{{.is_server = false}}.add_to_describer(d, &ToFtpArgs::tls);
    auto printer_arg
      = d.pipeline(&ToFtpArgs::printer, SubOptimize::from_downstream);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      tls_validator(ctx);
      return {};
    });
    // Validation has no input type; the spawner checks the printer with the
    // actual Arrow or Nova input type.
    d.spawner([printer_arg]<class Input>(DescribeCtx& ctx)
                -> failure_or<Option<SpawnWith<ToFtpArgs, Input>>> {
      if constexpr (std::same_as<Input, table_slice>
                    or std::same_as<Input, nova::Events>) {
        TRY(auto printer, ctx.get(printer_arg));
        TRY(auto output, printer.inner.infer_type(tag_v<Input>, ctx));
        if (output.template is_not<chunk_ptr>()) {
          diagnostic::error("pipeline must return bytes")
            .primary(printer.source.subloc(0, 1))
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

} // namespace tenzir::plugins::to_ftp

TENZIR_REGISTER_PLUGIN(tenzir::plugins::to_ftp::ToFtpPlugin)
