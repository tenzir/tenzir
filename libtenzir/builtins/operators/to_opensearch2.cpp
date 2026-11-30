//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/arc.hpp>
#include <tenzir/async/request_window.hpp>
#include <tenzir/box.hpp>
#include <tenzir/concept/printable/tenzir/json.hpp>
#include <tenzir/detail/base64.hpp>
#include <tenzir/detail/eval_as.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/http.hpp>
#include <tenzir/http_pool.hpp>
#include <tenzir/nova/bitmap_iteration.hpp>
#include <tenzir/nova/eval.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/nova_json_printer.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/option.hpp>
#include <tenzir/pipeline_metrics.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/secret_resolution.hpp>
#include <tenzir/tls_options.hpp>
#include <tenzir/tql2/eval.hpp>
#include <tenzir/try.hpp>

#include <arrow/util/compression.h>
#include <boost/url/parse.hpp>
#include <boost/url/url.hpp>
#include <fmt/core.h>
#include <folly/coro/BoundedQueue.h>
#include <proxygen/lib/utils/URL.h>

#include <span>
#include <utility>
#include <vector>

namespace tenzir::plugins::opensearch2 {
namespace {

struct ToOpenSearchArgs {
  StartupArgument<nova::Secret> url;
  ast::expression action;
  Option<ast::expression> index;
  Option<ast::expression> doc;
  Option<ast::expression> id;
  Option<StartupArgument<nova::Secret>> user;
  Option<StartupArgument<nova::Secret>> passwd;
  Option<located<data>> tls;
  Option<location> include_nulls;
  located<uint64_t> max_content_length{5'000'000, location::unknown};
  located<duration> buffer_timeout{std::chrono::seconds{5}, location::unknown};
  located<uint64_t> parallel{8, location::unknown};
  Option<location> compress = {location::unknown};
  location operator_location = location::unknown;
};

class json_builder {
public:
  json_builder(json_printer_options printer_opts, uint64_t max_size,
               bool compress)
    : printer_{printer_opts}, nova_printer_{printer_opts}, max_size_{max_size} {
    if (compress) {
      auto codec = arrow::util::Codec::Create(
        arrow::Compression::type::GZIP,
        arrow::util::Codec::UseDefaultCompressionLevel());
      TENZIR_ASSERT(codec.ok());
      codec_ = codec.MoveValueUnsafe();
    }
  }

  enum class state {
    ok,
    full,
    event_too_large,
  };

  auto
  create_metadata(std::string_view action, Option<Option<std::string_view>> idx,
                  Option<Option<std::string_view>> id,
                  const ToOpenSearchArgs& args) -> Option<diagnostic> {
    constexpr auto supported_actions
      = std::array{"create", "delete", "index", "update", "upsert"};
    const auto valid_action
      = std::ranges::find(supported_actions, action) != end(supported_actions);
    if (not valid_action) {
      return diagnostic::warning("unsupported action `{}`", action)
        .primary(args.action)
        .note("skipping event")
        .hint("supported actions: {}", fmt::join(supported_actions, ","))
        .done();
    }
    const auto has_idx = idx and *idx and not(*idx)->empty();
    const auto has_id = id and *id and not(*id)->empty();
    const auto needs_id
      = action == "delete" or action == "update" or action == "upsert";
    if (needs_id and not has_id) {
      return diagnostic::warning("action `{}` requires `id`, but got `null`",
                                 action)
        .primary(args.action)
        .note("skipping event")
        .done();
    }
    element_text_ += "{";
    auto it = std::back_inserter(element_text_);
    printer_.print(it, action == "upsert" ? "update" : action);
    element_text_ += ":{";
    if (has_idx) {
      element_text_ += "\"_index\":";
      printer_.print(it, **idx);
    }
    if (has_id) {
      if (has_idx) {
        element_text_ += ',';
      }
      element_text_ += "\"_id\":";
      printer_.print(it, **id);
    }
    element_text_ += "}}\n";
    return None{};
  }

  auto create_doc(std::string_view action, auto doc) {
    if (action == "delete") {
      return;
    }
    if (action == "update" or action == "upsert") {
      element_text_ += R"({"doc":)";
    }
    if constexpr (std::same_as<decltype(doc), nova::RowView<nova::Record>>) {
      nova_printer_.print(doc);
      auto bytes = nova_printer_.bytes();
      element_text_.append(reinterpret_cast<char const*>(bytes.data()),
                           bytes.size());
    } else {
      auto it = std::back_inserter(element_text_);
      printer_.print(it, doc);
    }
    if (action == "update") {
      element_text_ += "}";
    } else if (action == "upsert") {
      element_text_ += R"(,"doc_as_upsert":true})";
    }
    element_text_ += '\n';
  }

  auto finish_event() -> state {
    last_element_size_ = std::ssize(element_text_);
    if (last_element_size_ > max_size_) {
      element_text_.clear();
      return state::event_too_large;
    }
    if (std::ssize(body_) + last_element_size_ <= max_size_) {
      if (body_.empty()) {
        std::swap(body_, element_text_);
      } else {
        body_ += element_text_;
        element_text_.clear();
      }
      event_count_ += 1;
      item_sizes_.push_back(last_element_size_);
      return state::ok;
    }
    return state::full;
  }

  auto has_contents() const -> bool {
    return not body_.empty();
  }

  auto last_element_size() const -> uint64_t {
    return last_element_size_;
  }

  auto event_count() const -> uint64_t {
    return event_count_;
  }

  /// The size of the last yielded body before compression.
  auto payload_size() const -> uint64_t {
    return payload_size_;
  }

  /// The size of each item of the last yielded body before compression, in
  /// the order of the body.
  auto take_item_sizes() -> std::vector<uint64_t> {
    return std::exchange(yielded_item_sizes_, {});
  }

  auto yield(diagnostic_handler& dh) -> std::string_view {
    TENZIR_ASSERT(not body_.empty());
    auto const pending_event = not element_text_.empty();
    payload_size_ = body_.size();
    if (not codec_) {
      std::swap(body_, result_);
    } else {
      auto in_size = detail::narrow_cast<int64_t>(body_.size());
      auto* in_ptr = reinterpret_cast<uint8_t*>(body_.data());
      auto max_size = codec_->MaxCompressedLen(in_size, in_ptr);
      result_.resize(max_size);
      auto res = codec_->Compress(in_size, in_ptr,
                                  detail::narrow_cast<int64_t>(result_.size()),
                                  reinterpret_cast<uint8_t*>(result_.data()));
      if (not res.ok()) {
        diagnostic::error("compression failure: {}", res.status().ToString())
          .emit(dh);
        return {};
      }
      TENZIR_ASSERT(*res < max_size);
      result_.resize(*res);
    }
    yielded_item_sizes_ = std::exchange(item_sizes_, {});
    if (pending_event) {
      item_sizes_.push_back(element_text_.size());
    }
    std::swap(body_, element_text_);
    element_text_.clear();
    event_count_ = pending_event ? 1 : 0;
    return result_;
  }

private:
  json_printer printer_;
  nova::json_printer nova_printer_;
  uint64_t max_size_{};
  std::string element_text_;
  std::string body_;
  std::string result_;
  std::unique_ptr<arrow::util::Codec> codec_;
  uint64_t last_element_size_{};
  uint64_t event_count_{};
  uint64_t payload_size_{};
  /// The size of each item in `body_`.
  std::vector<uint64_t> item_sizes_;
  std::vector<uint64_t> yielded_item_sizes_;
};

auto to_option_string_view(auto value) -> Option<Option<std::string_view>> {
  if (not value) {
    return None{};
  }
  if (not *value) {
    return Option<std::string_view>{None{}};
  }
  return Option<std::string_view>{std::string_view{**value}};
}

template <class Input>
class ToOpenSearch final : public Operator<Input, void> {
public:
  explicit ToOpenSearch(ToOpenSearchArgs args)
    : args_{std::move(args)},
      builder_{
        {
          .style = no_style(),
          .oneline = true,
          .omit_null_fields = not args_.include_nulls,
          .omit_empty_records = false,
          .omit_empty_lists = false,
        },
        args_.max_content_length.inner,
        args_.compress.is_some(),
      },
      window_{args_.parallel.inner} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    if constexpr (std::same_as<Input, nova::Events>) {
      egress_events_ = ctx.make_meter(MeterKind::egress_events);
      egress_bytes_ = ctx.make_meter(MeterKind::egress_bytes);
      transport_bytes_out_ = ctx.make_meter(MeterKind::transport_bytes_out);
      auto prepare
        = [&](ast::expression const& expression,
              Option<nova::Evaluator>& target) -> Task<failure_or<void>> {
        CO_TRY(auto evaluator, co_await nova::Evaluator::make(expression, ctx));
        target = std::move(evaluator);
        co_return {};
      };
      if (not co_await prepare(args_.action, action_)) {
        co_return;
      }
      // GCC can evaluate operands of a compound co_await condition before
      // their short-circuit guards. Check optional arguments separately.
      if (args_.id) {
        if (not co_await prepare(*args_.id, id_)) {
          co_return;
        }
      }
      if (args_.index) {
        if (not co_await prepare(*args_.index, index_)) {
          co_return;
        }
      }
      if (args_.doc) {
        if (not co_await prepare(*args_.doc, doc_)) {
          co_return;
        }
      }
    }
    auto url = co_await args_.url.evaluate_string(ctx, "url");
    if (not url) {
      co_return;
    }
    auto resolved_url = std::move(*url);
    auto user = std::string{};
    auto password = std::string{};
    if (args_.user) {
      auto value = co_await args_.user->evaluate_string(ctx, "user");
      if (not value) {
        co_return;
      }
      user = std::move(*value);
    }
    if (args_.passwd) {
      auto value = co_await args_.passwd->evaluate_string(ctx, "passwd");
      if (not value) {
        co_return;
      }
      password = std::move(*value);
    }
    auto parsed_url = boost::urls::parse_uri_reference(resolved_url);
    if (not parsed_url) {
      diagnostic::error("failed to parse url").primary(args_.url).emit(ctx);
      co_return;
    }
    auto final_url = boost::urls::url{*parsed_url};
    if (final_url.segments().empty()
        or final_url.segments().back() != "_bulk") {
      final_url.segments().push_back("_bulk");
    }
    url_ = std::string{final_url.buffer()};
    auto tls_needed
      = http::normalize_url_and_tls(args_.tls, url_, args_.url.get_location(),
                                    ctx, ctx.actor_system().config());
    if (tls_needed.is_error()) {
      co_return;
    }
    auto loc = args_.operator_location;
    auto config = HttpPoolConfig{
      .tls = {},
      // Fan concurrent requests out over multiple connections instead of
      // serializing head-of-line on one HTTP/1.1 connection, so that
      // `parallel` delivers actual concurrency.
      .max_concurrent_streams_per_connection = 1,
      .on_retry =
        [dh = &ctx.dh(), loc](std::string_view message) {
          diagnostic::warning("{}", message).primary(loc).emit(*dh);
        },
    };
    if (*tls_needed) {
      auto tls_opts = tls_options::from_optional(args_.tls);
      auto tls = tls_opts.resolve(ctx.actor_system().config(), ctx);
      if (tls.is_error()) {
        co_return;
      }
      auto client_tls = HttpClientTls::make(std::move(*tls),
                                            proxygen::URL{url_}.getHost(), ctx);
      if (client_tls.is_error()) {
        co_return;
      }
      config.tls = std::move(*client_tls);
    }
    auto pool = HttpPool::make(ctx.io_executor(), url_, config);
    if (pool.is_err()) {
      diagnostic::error("failed to initialize HTTP client: {}",
                        std::move(pool).unwrap_err())
        .primary(args_.url)
        .emit(ctx);
      co_return;
    }
    pool_ = std::move(pool).unwrap();
    if (args_.user or args_.passwd) {
      auto token = detail::base64::encode(fmt::format("{}:{}", user, password));
      http::set(headers_, "Authorization", fmt::format("Basic {}", token));
    }
    http::set(headers_, "Content-Type", "application/json");
    if (args_.compress) {
      http::set(headers_, "Content-Encoding", "gzip");
    }
    bytes_write_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_opensearch"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    events_write_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_opensearch"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::events);
  }

  auto process(Input input, OpCtx& ctx) -> Task<void> override {
    if constexpr (std::same_as<Input, nova::Events>) {
      auto docs = doc_ ? doc_->eval(input, nova::EvalCtx{ctx.dh()})
                       : nova::Array<nova::Data>{input.data};
      auto rows = [&]() -> generator<nova::RowView<nova::Data>> {
        for (auto row : nova::storage::true_bits(input.mask)) {
          co_yield docs.get(row);
        }
      };
      co_await process_rows(
        rows(),
        eval_string("id",
                    args_.id ? args_.id->get_location() : location::unknown,
                    id_, input, ctx),
        eval_string("index",
                    args_.index ? args_.index->get_location()
                                : location::unknown,
                    index_, input, ctx),
        eval_string("action", args_.action.get_location(), action_, input, ctx),
        ctx);
    } else {
      input = resolve_enumerations(std::move(input));
      constexpr auto null_values
        = []() -> generator<Option<view3<std::string>>> {
        co_yield None{};
      };
      auto id = args_.id
                  ? detail::eval_as<string_type>("id", *args_.id, input, ctx)
                  : null_values();
      auto idx
        = args_.index
            ? detail::eval_as<string_type>("index", *args_.index, input, ctx)
            : null_values();
      auto act
        = detail::eval_as<string_type>("action", args_.action, input, ctx);
      auto docs
        = eval(args_.doc ? *args_.doc
                         : ast::expression{ast::this_{args_.operator_location}},
               input, ctx);
      co_await process_rows(docs.values3(), std::move(id), std::move(idx),
                            std::move(act), ctx);
    }
  }

private:
  auto eval_string(std::string_view name, location source,
                   Option<nova::Evaluator>& evaluator,
                   nova::Events const& input, OpCtx& ctx)
    -> generator<Option<std::string_view>> {
    if (not evaluator) {
      co_yield None{};
      co_return;
    }
    auto values = evaluator->eval(input, nova::EvalCtx{ctx.dh()});
    for (auto row : nova::storage::true_bits(input.mask)) {
      auto value = values.get(row);
      if (auto string = try_as<nova::RowView<nova::String>>(value)) {
        co_yield **string;
      } else {
        if (not is<nova::RowView<nova::Null>>(value)) {
          match(value, [&]<class T>(nova::RowView<T>) {
            diagnostic::warning("`{}` must be `string`, got `{}`", name,
                                nova::Type<T>::static_name)
              .primary(source)
              .emit(ctx);
          });
        }
        co_yield None{};
      }
    }
  }

  auto process_rows(auto docs, auto id, auto idx, auto act, OpCtx& ctx)
    -> Task<void> {
    using RecordView
      = std::conditional_t<std::same_as<Input, nova::Events>,
                           nova::RowView<nova::Record>, view3<record>>;
    for (auto&& doc : docs) {
      auto* ptr = try_as<RecordView>(doc);
      auto action = act.next();
      auto actual_id = id.next();
      auto actual_idx = idx.next();
      if (not ptr) {
        diagnostic::warning("`doc` evaluated to non-record, skipping event")
          .primary(args_.doc
                     ? *args_.doc
                     : ast::expression{ast::this_{args_.operator_location}})
          .emit(ctx);
        continue;
      }
      if (not action or not action.value()) {
        diagnostic::warning("`action` evaluated to `null`, skipping event")
          .primary(args_.action)
          .emit(ctx);
        continue;
      }
      if (auto diag = builder_.create_metadata(
            **action, to_option_string_view(actual_idx),
            to_option_string_view(actual_id), args_)) {
        ctx.dh().emit(std::move(*diag));
        continue;
      }
      builder_.create_doc(**action, *ptr);
      switch (builder_.finish_event()) {
        using enum json_builder::state;
        case ok: {
          if (next_timeout_.is_none()) {
            next_timeout_
              = std::chrono::steady_clock::now() + args_.buffer_timeout.inner;
            if (not timer_armed_) {
              arm_flush_timer(ctx);
            }
          }
          break;
        }
        case full: {
          co_await send_request(ctx);
          if (builder_.has_contents()) {
            next_timeout_
              = std::chrono::steady_clock::now() + args_.buffer_timeout.inner;
            if (not timer_armed_) {
              arm_flush_timer(ctx);
            }
          } else {
            next_timeout_ = None{};
          }
          break;
        }
        case event_too_large: {
          diagnostic::warning("event too large for given `max_content_length`")
            .note("serialized event size was `{}`",
                  builder_.last_element_size())
            .primary(args_.max_content_length)
            .emit(ctx);
          break;
        }
      }
    }
  }

public:
  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    TENZIR_UNUSED(dh);
    co_return co_await wakeup_queue_->dequeue();
  }

  auto process_task(Any result, OpCtx& ctx) -> Task<void> override {
    if (result.try_as<RequestDone>()) {
      // A request completed while the operator was otherwise idle; report its
      // outcome now instead of at the next flush, checkpoint, or finalization.
      poll(ctx);
      co_return;
    }
    TENZIR_ASSERT(result.try_as<FlushTimeout>());
    timer_armed_ = false;
    if (next_timeout_ and std::chrono::steady_clock::now() >= *next_timeout_) {
      if (builder_.has_contents()) {
        co_await send_request(ctx);
      }
      next_timeout_ = None{};
    }
    if (next_timeout_) {
      // The timer was armed for a buffer that has since been flushed early;
      // re-arm it for the buffer that started afterwards.
      arm_flush_timer(ctx);
    }
  }

  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> override {
    if (builder_.has_contents()) {
      co_await send_request(ctx);
    }
    co_await drain(ctx);
    co_return FinalizeBehavior::done;
  }

  auto prepare_snapshot(OpCtx& ctx) -> Task<void> override {
    if (builder_.has_contents()) {
      co_await send_request(ctx);
    }
    co_await drain(ctx);
    next_timeout_ = None{};
  }

private:
  /// Wakeup marker delivered to `await_task()` through `wakeup_queue_`.
  struct FlushTimeout {};

  /// Wakeup marker signaling that an in-flight request completed.
  struct RequestDone {};

  /// The outcome of one bulk request, handed back by the request task.
  struct Completion {
    Result<http::Response, std::string> result;
    uint64_t bytes;
    /// The size of the request body, which may be compressed.
    uint64_t sent;
    uint64_t events;
    /// The size of each item of the request before compression, in order.
    std::vector<uint64_t> item_sizes;
  };

  /// Spawns a task that sleeps until the current buffer deadline and then
  /// enqueues a `FlushTimeout` wakeup.
  auto arm_flush_timer(OpCtx& ctx) -> void {
    TENZIR_ASSERT(next_timeout_);
    timer_armed_ = true;
    ctx.spawn_task([queue = wakeup_queue_,
                    deadline = *next_timeout_]() mutable -> Task<void> {
      co_await sleep_until(deadline);
      co_await queue->enqueue(Any{FlushTimeout{}});
    });
  }

  /// Waits for all in-flight requests and reports their outcome.
  auto drain(OpCtx& ctx) -> Task<void> {
    co_await window_.drain([&](Completion completion) {
      handle_completion(std::move(completion), ctx);
    });
  }

  /// Reports the outcome of every request that has already completed.
  auto poll(OpCtx& ctx) -> void {
    window_.poll([&](Completion completion) {
      handle_completion(std::move(completion), ctx);
    });
  }

  auto send_request(OpCtx& ctx) -> Task<void> {
    TENZIR_ASSERT(pool_);
    auto const events = builder_.event_count();
    auto body = std::string{builder_.yield(ctx.dh())};
    if (body.empty()) {
      co_return;
    }
    // The bytes written are the payload before compression.
    auto const bytes = builder_.payload_size();
    auto item_sizes = builder_.take_item_sizes();
    // The bytes sent are the body as it goes out.
    auto const sent = static_cast<uint64_t>(body.size());
    auto headers = headers_;
    http::set(headers, "Content-Length", fmt::to_string(body.size()));
    co_await window_.acquire([&](Completion completion) {
      handle_completion(std::move(completion), ctx);
    });
    window_.spawn(
      ctx,
      [pool = &**pool_, body = std::move(body), headers = std::move(headers),
       bytes, sent, events,
       item_sizes = std::move(item_sizes)]() mutable -> Task<Completion> {
        auto result = co_await pool->post(std::move(body), std::move(headers));
        co_return Completion{
          .result = std::move(result),
          .bytes = bytes,
          .sent = sent,
          .events = events,
          .item_sizes = std::move(item_sizes),
        };
      },
      [queue = wakeup_queue_]() mutable {
        // Best-effort: when the wakeup queue is full, other wakeups are
        // already pending, so the driver polls the window soon anyway.
        std::ignore = queue->try_enqueue(Any{RequestDone{}});
      });
  }

  auto handle_completion(Completion completion, OpCtx& ctx) -> void {
    if (completion.result.is_err()) {
      diagnostic::error("HTTP request failed: {}",
                        std::move(completion.result).unwrap_err())
        .primary(args_.operator_location)
        .emit(ctx);
      return;
    }
    auto response = std::move(completion.result).unwrap();
    if (not response.is_status_success()) {
      diagnostic::error("issue sending data. HTTP response code `{}`",
                        response.status_code)
        .note("response body: {}", response.body)
        .primary(args_.operator_location)
        .emit(ctx);
      return;
    }
    // The bulk request went out and was accepted, whatever its reply says.
    bytes_write_counter_.add(completion.bytes);
    events_write_counter_.add(completion.events);
    auto json = from_json(response.body);
    auto const* r = json ? try_as<record>(&*json) : nullptr;
    auto const errors = [&] {
      if (not r) {
        return false;
      }
      auto it = r->find("errors");
      return it != r->end() and as<bool>(it->second);
    }();
    if constexpr (std::same_as<Input, nova::Events>) {
      transport_bytes_out_.add(completion.sent);
      if (errors) {
        meter_accepted_items(*r, completion.item_sizes);
      } else {
        egress_events_.add(completion.events);
        egress_bytes_.add(completion.bytes);
      }
    }
    if (errors) {
      diagnostic::error("issue sending data")
        .note("response body: {}", response.body)
        .primary(args_.operator_location)
        .emit(ctx);
    }
  }

  /// Meters as egress the items of a bulk request that its reply does not
  /// mark as failed. The reply lists one result per item, in request order.
  auto meter_accepted_items(record const& reply,
                            std::span<uint64_t const> item_sizes) -> void {
    auto it = reply.find("items");
    auto const* items = it != reply.end() ? try_as<list>(&it->second) : nullptr;
    if (not items or items->size() != item_sizes.size()) {
      // Without a result per item, it is unknown which ones were accepted.
      return;
    }
    auto events = uint64_t{0};
    auto bytes = uint64_t{0};
    for (auto i = size_t{0}; i < items->size(); ++i) {
      // Each result is an object with the action as its only key.
      auto const* item = try_as<record>(&(*items)[i]);
      if (not item or item->size() != 1) {
        continue;
      }
      auto const* result = try_as<record>(&item->begin()->second);
      if (not result or result->contains("error")) {
        continue;
      }
      events += 1;
      bytes += item_sizes[i];
    }
    egress_events_.add(events);
    egress_bytes_.add(bytes);
  }

  ToOpenSearchArgs args_;
  Option<nova::Evaluator> action_;
  Option<nova::Evaluator> id_;
  Option<nova::Evaluator> index_;
  Option<nova::Evaluator> doc_;
  json_builder builder_;
  /// Bounds the bulk requests this instance keeps in flight.
  RequestWindow<Completion> window_;
  Option<Box<HttpPool>> pool_ = None{};
  std::string url_;
  std::vector<http::Header> headers_;
  MetricsCounter bytes_write_counter_;
  MetricsCounter events_write_counter_;
  Meter egress_events_;
  Meter egress_bytes_;
  Meter transport_bytes_out_;
  Option<std::chrono::steady_clock::time_point> next_timeout_;
  /// Whether a flush-timer task is outstanding. Bounds the number of live
  /// timer tasks to one; a timer that fires for an already-flushed buffer
  /// re-arms itself for the deadline of the buffer that replaced it.
  bool timer_armed_ = false;
  /// Wakeup messages for `await_task()`. Helper tasks enqueue, only the
  /// operator driver dequeues and updates state; operator members are never
  /// touched from concurrently running tasks.
  mutable Arc<folly::coro::BoundedQueue<Any>> wakeup_queue_{std::in_place, 16};
};

class ToOpenSearchPlugin : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "to_opensearch";
  }

  auto describe() const -> Description override {
    auto d = Describer<ToOpenSearchArgs, ToOpenSearch<table_slice>,
                       ToOpenSearch<nova::Events>>{};
    d.positional("url", &ToOpenSearchArgs::url);
    d.named("action", &ToOpenSearchArgs::action, "string");
    d.named("index", &ToOpenSearchArgs::index, "string");
    d.named("id", &ToOpenSearchArgs::id, "string");
    d.named("doc", &ToOpenSearchArgs::doc, "record");
    d.named("user", &ToOpenSearchArgs::user);
    d.named("passwd", &ToOpenSearchArgs::passwd);
    d.named("include_nulls", &ToOpenSearchArgs::include_nulls);
    auto max_content_length = d.named_optional(
      "max_content_length", &ToOpenSearchArgs::max_content_length);
    auto buffer_timeout
      = d.named_optional("buffer_timeout", &ToOpenSearchArgs::buffer_timeout);
    auto parallel = d.named_optional("parallel", &ToOpenSearchArgs::parallel);
    d.named("compress", &ToOpenSearchArgs::compress);
    d.operator_location(&ToOpenSearchArgs::operator_location);
    auto tls_validator = tls_options{
      {.is_server = false}}.add_to_describer(d, &ToOpenSearchArgs::tls);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      tls_validator(ctx);
      if (auto value = ctx.get(max_content_length)) {
        if (value->inner == 0) {
          diagnostic::error("`max_content_length` must be positive")
            .primary(value->source)
            .emit(ctx);
        }
      }
      if (auto value = ctx.get(buffer_timeout)) {
        if (value->inner <= duration::zero()) {
          diagnostic::error("`buffer_timeout` must be positive")
            .primary(value->source)
            .emit(ctx);
        }
      }
      if (auto value = ctx.get(parallel)) {
        if (value->inner == 0) {
          diagnostic::error("`parallel` must be at least 1")
            .primary(value->source)
            .emit(ctx);
        }
      }
      return {};
    });
    // Every instance buffers, connects, and sends on its own: it owns its own
    // HTTP connection pool and bulk buffer. The bulk API applies every request
    // independently and gives no ordering guarantee across requests, so
    // replicating the operator does not weaken a guarantee that a single
    // instance provided. Note that `parallel` bounds the in-flight requests
    // per instance, so the pipeline-wide bound is `parallel` times the degree
    // of parallelism.
    d.parallelizable();
    return d.invariant_order_filter();
  }
};

class ToElasticsearchPlugin final : public ToOpenSearchPlugin {
public:
  auto name() const -> std::string override {
    return "to_elasticsearch";
  }
};

} // namespace
} // namespace tenzir::plugins::opensearch2

TENZIR_REGISTER_PLUGIN(tenzir::plugins::opensearch2::ToOpenSearchPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::opensearch2::ToElasticsearchPlugin)
