//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2023 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "kafka/librdkafka_utils.hpp"
#include "kafka/operator_args.hpp"
#include "tenzir/async.hpp"
#include "tenzir/aws_iam.hpp"
#include "tenzir/concept/printable/tenzir/json2.hpp"
#include "tenzir/option.hpp"

#include <tenzir/as_bytes.hpp>
#include <tenzir/async/task.hpp>
#include <tenzir/atomic.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/nova/bitmap_iteration.hpp>
#include <tenzir/nova/eval.hpp>
#include <tenzir/nova_json_printer.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/tql2/entity_path.hpp>
#include <tenzir/tql2/eval.hpp>
#include <tenzir/tql2/plugin.hpp>
#include <tenzir/view3.hpp>

#include <fmt/format.h>
#include <folly/coro/Sleep.h>
#include <librdkafka/rdkafkacpp.h>

#include <chrono>
#include <memory>
#include <random>
#include <span>
#include <string_view>
#include <vector>

namespace tenzir::plugins::kafka {

namespace {

/// Number of successfully enqueued records between non-blocking producer polls.
constexpr auto producer_poll_interval = size_t{4096};

/// Returns a `json_printer2` if `expr` is a plain `print_json` or
/// `print_ndjson` call with constant boolean options, enabling the optimized
/// serialization path that bypasses expression evaluation entirely.
auto try_make_json_printer(ast::expression const& expr)
  -> Option<json_printer_options> {
  auto const* const call = try_as<ast::function_call>(expr);
  if (not call) {
    return None{};
  }
  if (not call->fn.ref.resolved()) {
    return None{};
  }
  auto const& segments = call->fn.ref.segments();
  if (segments.size() != 1) {
    return None{};
  }
  auto compact = false;
  if (segments.front() == "print_ndjson") {
    compact = true;
  } else if (segments.front() != "print_json") {
    return None{};
  }
  // The first argument must be `this` (the positional argument).
  if (call->args.empty() or not is<ast::this_>(call->args.front())) {
    return None{};
  }
  // Parse any named options from the remaining arguments.
  auto strip = false;
  auto strip_null_fields = false;
  auto strip_nulls_in_lists = false;
  auto strip_empty_records = false;
  auto strip_empty_lists = false;
  for (auto const& arg : std::span{call->args}.subspan(1)) {
    auto const* const assignment = try_as<ast::assignment>(arg);
    if (not assignment) {
      return None{};
    }
    auto fp = ast::field_path::try_from(assignment->left);
    if (not fp or fp->path().size() != 1) {
      return None{};
    }
    // The value must be the boolean constant `true`.
    auto const* const val = try_as<ast::constant>(assignment->right);
    if (not val) {
      return None{};
    }
    auto const* const flag = try_as<bool>(val->value);
    if (not flag or not *flag) {
      return None{};
    }
    auto const name = fp->path().front().id.name;
    if (name == "strip") {
      strip = true;
    } else if (name == "strip_null_fields") {
      strip_null_fields = true;
    } else if (name == "strip_nulls_in_lists") {
      strip_nulls_in_lists = true;
    } else if (name == "strip_empty_records") {
      strip_empty_records = true;
    } else if (name == "strip_empty_lists") {
      strip_empty_lists = true;
    } else {
      return None{};
    }
  }
  return json_printer_options{
    .style = no_style(),
    .oneline = compact,
    .omit_null_fields = strip_null_fields or strip,
    .omit_nulls_in_lists = strip_nulls_in_lists or strip,
    .omit_empty_records = strip_empty_records or strip,
    .omit_empty_lists = strip_empty_lists or strip,
  };
}

/// Stores process-wide `to_kafka` defaults from `kafka.yaml`.
auto sink_global_defaults() -> record& {
  static auto defaults = record{};
  return defaults;
}

/// Returns the codec that `to_kafka` compresses messages with by default.
///
/// zstd yields the best ratio for JSON-like payloads, but it is an optional
/// librdkafka feature, and librdkafka rejects codecs it was built without.
/// lz4 is always bundled, so it serves as the fallback.
auto default_compression_type() -> std::string {
  auto conf = std::unique_ptr<RdKafka::Conf>{
    RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL),
  };
  auto error = std::string{};
  if (conf
      and conf->set("compression.type", "zstd", error)
            == RdKafka::Conf::CONF_OK) {
    return "zstd";
  }
  return "lz4";
}

/// Builds the default `message=` expression used by `to_kafka`.
auto default_message_expression() -> ast::expression {
  auto function
    = ast::entity{{ast::identifier{"print_ndjson", location::unknown}}};
  // Invariant: defaults bypass parser resolution in `OperatorPlugin`, so the
  // entity reference must be pre-resolved here.
  function.ref
    = entity_path{std::string{entity_pkg_std}, {"print_ndjson"}, entity_ns::fn};
  return ast::function_call{
    std::move(function),
    {ast::this_{location::unknown}},
    location::unknown,
    true,
  };
}

/// Parsed arguments for `to_kafka`.
struct ToKafkaArgs {
  std::string topic;
  ast::expression message = default_message_expression();
  Option<located<std::string>> key;
  Option<located<time>> timestamp;
  Option<StartupArgument<nova::Record>> options;
  Option<located<std::string>> aws_region;
  Option<StartupArgument<nova::Record>> aws_iam;
};

/// How often an idle sink serves delivery reports.
constexpr auto delivery_poll_interval = std::chrono::seconds{1};

/// What the idle sink wakes up for.
struct PollDeliveries {};

class AsyncKafkaProducer {
public:
  AsyncKafkaProducer(std::string topic, ast::expression message_expr,
                     Option<ResolvedAwsIamAuth> auth,
                     producer_configuration cfg,
                     Box<RdKafka::Producer> producer)
    : topic_{std::move(topic)},
      message_expr_{std::move(message_expr)},
      auth_{std::move(auth)},
      cfg_{std::move(cfg)},
      producer_{std::move(producer)},
      printer_options_{try_make_json_printer(message_expr_)} {
    if (printer_options_) {
      printer_.emplace(*printer_options_);
    }
  }

  /// Serializes and produces all rows from `input` as Kafka messages.
  /// Returns false on fatal error.
  auto process(table_slice const& input, std::string_view key,
               int64_t timestamp_ms, OpCtx& ctx) -> Task<failure_or<void>> {
    if (printer_) {
      // Optimized path: bypass expression evaluation for plain print_json /
      // print_ndjson calls and serialize each row directly via json_printer2.
      for (auto row : values3(input)) {
        printer_->load_new(row);
        CO_TRY(co_await produce(printer_->bytes(), key, timestamp_ms, ctx));
      }
    } else {
      // Expression evaluation path: evaluate the message= expression and
      // iterate the resulting string/blob series.
      const auto& messages = eval(message_expr_, input, ctx);
      for (const auto& series : messages) {
        const auto impl = [&](const auto& array) -> Task<failure_or<void>> {
          for (auto row = int64_t{0}; row < array.length(); ++row) {
            if (array.IsNull(row)) {
              diagnostic::warning("expected `string` or `blob`, got `null`")
                .primary(message_expr_)
                .emit(ctx);
              continue;
            }
            CO_TRY(co_await produce(as_bytes(array.Value(row)), key,
                                    timestamp_ms, ctx));
          }
          co_return {};
        };
        if (auto strings = series.as<string_type>()) {
          CO_TRY(co_await impl(*strings->array));
          continue;
        }
        if (auto blob = series.as<blob_type>()) {
          CO_TRY(co_await impl(*blob->array));
          continue;
        }
        diagnostic::warning("expected `string` or `blob`, got `{}`",
                            series.type.kind())
          .primary(message_expr_)
          .emit(ctx);
      }
    }
    if (produced_since_poll_ > 0) {
      producer_->poll(0);
      produced_since_poll_ = 0;
    }
    co_return {};
  }

  /// Serializes and produces the active rows from an event batch.
  auto process(nova::Events const& input, nova::Evaluator* evaluator,
               std::string_view key, int64_t timestamp_ms, OpCtx& ctx)
    -> Task<failure_or<void>> {
    if (printer_) {
      auto printer = nova::json_printer{*printer_options_};
      for (auto row : nova::storage::true_bits(input.mask)) {
        printer.print(input.data.get(row));
        CO_TRY(co_await produce(printer.bytes(), key, timestamp_ms, ctx));
      }
    } else if (evaluator) {
      auto messages = evaluator->eval(input, nova::EvalCtx{ctx.dh()});
      for (auto row : nova::storage::true_bits(input.mask)) {
        auto message = messages.get(row);
        auto valid = match(
          message,
          [&](nova::RowView<nova::String> text) -> Task<failure_or<void>> {
            co_return co_await produce(as_bytes(*text), key, timestamp_ms, ctx);
          },
          [&](nova::RowView<nova::Blob> bytes) -> Task<failure_or<void>> {
            co_return co_await produce(*bytes, key, timestamp_ms, ctx);
          },
          [&](nova::RowView<nova::Null>) -> Task<failure_or<void>> {
            diagnostic::warning("expected `string` or `blob`, got `null`")
              .primary(message_expr_)
              .emit(ctx);
            co_return {};
          },
          [&](auto const&) -> Task<failure_or<void>> {
            diagnostic::warning("expected `string` or `blob`")
              .primary(message_expr_)
              .emit(ctx);
            co_return {};
          });
        CO_TRY(co_await std::move(valid));
      }
    }
    if (produced_since_poll_ > 0) {
      producer_->poll(0);
      produced_since_poll_ = 0;
    }
    co_return {};
  }

  /// Serves pending delivery reports without blocking.
  auto poll() -> void {
    producer_->poll(0);
  }

  /// Waits for queued messages to drain or for cancellation after an error.
  auto flush(diagnostic_handler& dh) -> Task<void> {
    while (true) {
      auto result = producer_->flush(0);
      const auto pending = producer_->outq_len();
      if (result == RdKafka::ERR_NO_ERROR and pending == 0) {
        co_return;
      }
      if (result != RdKafka::ERR_NO_ERROR
          and result != RdKafka::ERR__TIMED_OUT) {
        auto out = diagnostic::error(
                     "failed to flush produced Kafka messages for `{}`", topic_)
                     .note("reason={}", RdKafka::err2str(result))
                     .note("outbound.messages.pending={}", pending);
        out = add_connection_and_auth_notes(std::move(out));
        out = add_connectivity_hint(std::move(out));
        std::move(out).emit(dh);
        co_await wait_forever();
        TENZIR_UNREACHABLE();
      }
      co_await folly::coro::sleep(std::chrono::milliseconds{10});
    }
  }

private:
  /// Produces one Kafka record and drains delivery state on backpressure.
  auto produce(std::span<const std::byte> bytes, std::string_view key,
               int64_t timestamp_ms, OpCtx& ctx) -> Task<failure_or<void>> {
    while (true) {
      auto result = producer_->produce(
        topic_, RdKafka::Topic::PARTITION_UA, RdKafka::Producer::RK_MSG_COPY,
        const_cast<char*>(reinterpret_cast<const char*>(bytes.data())),
        bytes.size(), key.empty() ? nullptr : key.data(), key.size(),
        timestamp_ms, nullptr);
      switch (result) {
        case RdKafka::ERR_NO_ERROR: {
          // Counted once delivered, by the delivery callback.
          ++produced_since_poll_;
          if (produced_since_poll_ >= producer_poll_interval) {
            producer_->poll(0);
            produced_since_poll_ = 0;
          }
          co_return {};
        }
        case RdKafka::ERR__QUEUE_FULL: {
          // Constant wait with uniform jitter to avoid thundering herd.
          constexpr auto base_ms = 10;
          constexpr auto jitter_ms = 10;
          static_assert(jitter_ms >= base_ms);
          thread_local auto rng = std::mt19937{std::random_device{}()};
          const auto delay_ms
            = base_ms
              + std::uniform_int_distribution<int>{-jitter_ms, jitter_ms}(rng);
          co_await folly::coro::sleep(std::chrono::milliseconds{delay_ms});
          producer_->poll(0);
          continue;
        }
        default: {
          auto out
            = diagnostic::error("failed to produce kafka message for `{}`: {}",
                                topic_, RdKafka::err2str(result));
          out = add_connection_and_auth_notes(std::move(out));
          out = add_connectivity_hint(std::move(out));
          std::move(out).emit(ctx);
          co_return failure::promise();
        }
      }
    }
  }

  auto add_connection_and_auth_notes(diagnostic_builder out) const
    -> diagnostic_builder {
    auto* conf = cfg_.conf ? cfg_.conf.get() : nullptr;
    out = add_kafka_connection_diagnostic_notes(std::move(out), conf);
    if (cfg_.oauth_callback) {
      out = std::move(out).note("oauth.callback_servicing=producer_poll");
    }
    if (auth_ and auth_->options and auth_->credentials) {
      out = add_kafka_aws_iam_diagnostic_notes(std::move(out),
                                               auth_->credentials);
    }
    return out;
  }

  auto add_connectivity_hint(diagnostic_builder out) const
    -> diagnostic_builder {
    if (auth_ and auth_->options and auth_->credentials) {
      return std::move(out).hint(
        "verify bootstrap broker reachability, TLS trust/cert setup, and "
        "IAM/SASL settings (region, mechanism, and assume-role inputs)");
    }
    return std::move(out).hint(
      "verify bootstrap broker reachability and that "
      "`security.protocol`/`sasl.mechanism` match broker requirements");
  }

  std::string topic_;
  ast::expression message_expr_;
  Option<ResolvedAwsIamAuth> auth_;
  producer_configuration cfg_;      // destroyed after producer_
  Box<RdKafka::Producer> producer_; // destroyed first (declared after cfg_)
  Option<json_printer_options> printer_options_;
  Option<json_printer2> printer_;
  size_t produced_since_poll_ = 0;
};

/// Streaming sink operator that serializes events and produces Kafka messages.
class ToKafka final : public Operator<table_slice, void> {
public:
  explicit ToKafka(ToKafkaArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    write_bytes_counter_ = ctx.make_counter(
      MetricsLabel{
        "operator",
        "to_kafka",
      },
      MetricsDirection::write, MetricsVisibility::external_,
      MetricsUnit::bytes);
    write_events_counter_ = ctx.make_counter(
      MetricsLabel{
        "operator",
        "to_kafka",
      },
      MetricsDirection::write, MetricsVisibility::external_,
      MetricsUnit::events);
    auto aws_region = args_.aws_region
                        ? Option<located<std::string>>{*args_.aws_region}
                        : None{};
    auto auth = co_await resolve_aws_iam_auth(
      args_.aws_iam, std::move(aws_region), ctx,
      AwsIamRegionRequirement::required_with_iam);
    if (not auth) {
      done_.store(true, std::memory_order_release);
      co_return;
    }
    auth_ = *auth;
    auto config = sink_global_defaults();
    auto cfg = make_producer_configuration(config, auth->options,
                                           auth->credentials, ctx.dh());
    if (not cfg) {
      diagnostic::error("failed to create kafka configuration: {}", cfg.error())
        .emit(ctx);
      done_.store(true, std::memory_order_release);
      co_return;
    }
    auto user_options = co_await evaluate_options(
      args_.options, auth->options.has_value(), ctx);
    if (not user_options) {
      done_.store(true, std::memory_order_release);
      co_return;
    }
    if (auth->options) {
      user_options->inner["sasl.mechanism"] = nova::String{"OAUTHBEARER"};
    }
    if (not configure_producer(*cfg, *user_options, ctx.dh())) {
      done_.store(true, std::memory_order_release);
      co_return;
    }
    if (auto counted
        = count_deliveries(*cfg, write_bytes_counter_, write_events_counter_);
        not counted) {
      diagnostic::error("failed to create kafka configuration: {}",
                        counted.error())
        .emit(ctx);
      done_.store(true, std::memory_order_release);
      co_return;
    }
    auto error = std::string{};
    TENZIR_ASSERT(cfg->conf);
    auto* raw_producer = RdKafka::Producer::create(cfg->conf.get(), error);
    if (raw_producer == nullptr) {
      diagnostic::error("failed to create kafka producer: {}", error).emit(ctx);
      done_.store(true, std::memory_order_release);
      co_return;
    }
    producer_.emplace(args_.topic, args_.message, auth_, std::move(*cfg),
                      Box<RdKafka::Producer>::from_non_null(
                        std::unique_ptr<RdKafka::Producer>{raw_producer}));
  }

  auto process(table_slice input, OpCtx& ctx) -> Task<void> override {
    if (done_.load(std::memory_order_acquire) or input.rows() == 0
        or not producer_) {
      co_return;
    }
    if (not co_await producer_->process(input,
                                        args_.key ? args_.key->inner : "",
                                        compute_timestamp_ms(), ctx)) {
      done_.store(true, std::memory_order_release);
    }
  }

  auto prepare_snapshot(OpCtx& ctx) -> Task<void> override {
    if (producer_) {
      co_await producer_->flush(ctx.dh());
    }
  }

  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> override {
    if (producer_) {
      co_await producer_->flush(ctx.dh());
    }
    co_return FinalizeBehavior::done;
  }

  auto state() -> OperatorState override {
    return done_.load(std::memory_order_acquire) ? OperatorState::done
                                                 : OperatorState::normal;
  }

private:
  auto compute_timestamp_ms() const -> int64_t {
    if (args_.timestamp and args_.timestamp->inner != time{}) {
      return std::chrono::duration_cast<std::chrono::milliseconds>(
               args_.timestamp->inner.time_since_epoch())
        .count();
    }
    return int64_t{0};
  }

  ToKafkaArgs args_;
  Option<ResolvedAwsIamAuth> auth_;
  Option<AsyncKafkaProducer> producer_;
  MetricsCounter write_bytes_counter_;
  MetricsCounter write_events_counter_;
  Atomic<bool> done_{false};
};

class ToKafkaEvents final : public Operator<nova::Events, void> {
public:
  explicit ToKafkaEvents(ToKafkaArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    if (not try_make_json_printer(args_.message)) {
      auto evaluator = co_await nova::Evaluator::make(args_.message, ctx);
      if (not evaluator) {
        done_.store(true, std::memory_order_release);
        co_return;
      }
      evaluator_ = std::move(*evaluator);
    }
    write_bytes_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_kafka"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    write_events_counter_
      = ctx.make_counter(MetricsLabel{"operator", "to_kafka"},
                         MetricsDirection::write, MetricsVisibility::external_,
                         MetricsUnit::events);
    auto aws_region = args_.aws_region
                        ? Option<located<std::string>>{*args_.aws_region}
                        : None{};
    auto auth = co_await resolve_aws_iam_auth(
      args_.aws_iam, std::move(aws_region), ctx,
      AwsIamRegionRequirement::required_with_iam);
    if (not auth) {
      done_.store(true, std::memory_order_release);
      co_return;
    }
    auto cfg = make_producer_configuration(
      sink_global_defaults(), auth->options, auth->credentials, ctx.dh());
    if (not cfg) {
      diagnostic::error("failed to create kafka configuration: {}", cfg.error())
        .emit(ctx);
      done_.store(true, std::memory_order_release);
      co_return;
    }
    auto user_options = co_await evaluate_options(
      args_.options, auth->options.has_value(), ctx);
    if (not user_options) {
      done_.store(true, std::memory_order_release);
      co_return;
    }
    if (auth->options) {
      user_options->inner["sasl.mechanism"] = nova::String{"OAUTHBEARER"};
    }
    if (not configure_producer(*cfg, *user_options, ctx.dh())) {
      done_.store(true, std::memory_order_release);
      co_return;
    }
    // A message counts once the brokers acknowledged it, like for the
    // counters.
    if (auto counted = count_deliveries(
          *cfg, write_bytes_counter_, write_events_counter_,
          DeliveryMeters{
            .egress_events = ctx.make_meter(MeterKind::egress_events),
            .egress_bytes = ctx.make_meter(MeterKind::egress_bytes),
            .transport_bytes_out
            = ctx.make_meter(MeterKind::transport_bytes_out),
          });
        not counted) {
      diagnostic::error("failed to create kafka configuration: {}",
                        counted.error())
        .emit(ctx);
      done_.store(true, std::memory_order_release);
      co_return;
    }
    auto error = std::string{};
    TENZIR_ASSERT(cfg->conf);
    auto* raw_producer = RdKafka::Producer::create(cfg->conf.get(), error);
    if (raw_producer == nullptr) {
      diagnostic::error("failed to create kafka producer: {}", error).emit(ctx);
      done_.store(true, std::memory_order_release);
      co_return;
    }
    producer_.emplace(args_.topic, args_.message, *auth, std::move(*cfg),
                      Box<RdKafka::Producer>::from_non_null(
                        std::unique_ptr<RdKafka::Producer>{raw_producer}));
  }

  auto process(nova::Events input, OpCtx& ctx) -> Task<void> override {
    if (done_.load(std::memory_order_acquire) or not input.mask.any()
        or not producer_) {
      co_return;
    }
    if (not co_await producer_->process(
          input, evaluator_ ? &*evaluator_ : nullptr,
          args_.key ? args_.key->inner : "", timestamp_ms(), ctx)) {
      done_.store(true, std::memory_order_release);
    }
  }

  /// Wakes the operator up periodically while no input arrives, so that
  /// delivery reports, and with them the bytes and events written, do not
  /// wait for the next batch.
  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_await folly::coro::sleep(delivery_poll_interval);
    co_return Any{PollDeliveries{}};
  }

  auto process_task(Any, OpCtx&) -> Task<void> override {
    if (producer_) {
      producer_->poll();
    }
    co_return;
  }

  auto prepare_snapshot(OpCtx& ctx) -> Task<void> override {
    if (producer_) {
      co_await producer_->flush(ctx.dh());
    }
  }

  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> override {
    if (producer_) {
      co_await producer_->flush(ctx.dh());
    }
    co_return FinalizeBehavior::done;
  }

  auto state() -> OperatorState override {
    return done_.load(std::memory_order_acquire) ? OperatorState::done
                                                 : OperatorState::normal;
  }

private:
  auto timestamp_ms() const -> int64_t {
    if (args_.timestamp and args_.timestamp->inner != time{}) {
      return std::chrono::duration_cast<std::chrono::milliseconds>(
               args_.timestamp->inner.time_since_epoch())
        .count();
    }
    return 0;
  }

  ToKafkaArgs args_;
  Option<nova::Evaluator> evaluator_;
  Option<AsyncKafkaProducer> producer_;
  MetricsCounter write_bytes_counter_;
  MetricsCounter write_events_counter_;
  Atomic<bool> done_{false};
};

/// Plugin entrypoint that parses `to_kafka` arguments and creates operators.
class ToKafkaPlugin final : public virtual OperatorPlugin {
public:
  auto initialize(const record& unused_plugin_config,
                  const record& global_config) -> caf::error override {
    if (not unused_plugin_config.empty()) {
      return diagnostic::error("`{}.yaml` is unused; Use `kafka.yaml` instead",
                               this->name())
        .to_error();
    }
    auto defaults = record{};
    [&] {
      auto ptr = global_config.find("plugins");
      if (ptr == global_config.end()) {
        return;
      }
      const auto* plugin_config = try_as<record>(&ptr->second);
      if (not plugin_config) {
        return;
      }
      auto kafka_config_ptr = plugin_config->find("kafka");
      if (kafka_config_ptr == plugin_config->end()) {
        return;
      }
      const auto* kafka_config = try_as<record>(&kafka_config_ptr->second);
      if (not kafka_config or kafka_config->empty()) {
        return;
      }
      defaults = flatten(*kafka_config);
    }();
    if (not defaults.contains("bootstrap.servers")) {
      defaults["bootstrap.servers"] = "localhost";
    }
    if (not defaults.contains("client.id")) {
      defaults["client.id"] = "tenzir";
    }
    // Compress produced messages by default to reduce the bytes sent over the
    // network. Consumers decompress transparently. librdkafka treats
    // `compression.codec` as an alias of `compression.type`, so a setting
    // under either name takes precedence, and so do the `options` that
    // `to_kafka` applies on top of these defaults.
    if (not defaults.contains("compression.type")
        and not defaults.contains("compression.codec")) {
      defaults["compression.type"] = default_compression_type();
    }
    sink_global_defaults() = std::move(defaults);
    return caf::none;
  }

  auto name() const -> std::string override {
    return "to_kafka";
  }

  auto describe() const -> Description override {
    auto d = Describer<ToKafkaArgs, ToKafka, ToKafkaEvents>{};
    d.positional("topic", &ToKafkaArgs::topic);
    d.named_optional("message", &ToKafkaArgs::message, "blob|string");
    d.named("key", &ToKafkaArgs::key);
    d.named("timestamp", &ToKafkaArgs::timestamp);
    d.named("options", &ToKafkaArgs::options);
    d.named("aws_region", &ToKafkaArgs::aws_region);
    d.named("aws_iam", &ToKafkaArgs::aws_iam);
    // Every instance runs its own producer. Without a key, the partitioner
    // spreads messages over the topic's partitions and Kafka orders them only
    // within a partition, so replicating the operator does not weaken any
    // guarantee that a single instance provided. The operator itself is
    // strictly sequential: all concurrency comes from the executor.
    //
    // A key changes that. It is one constant for the whole run, so every
    // message hashes to the same partition, where a single producer did
    // preserve input order. Independent producers would interleave their
    // requests and lose it — and since all messages target one partition,
    // replication would not buy any throughput either.
    d.parallelizable([](const ToKafkaArgs& args) {
      return not args.key;
    });
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::kafka

TENZIR_REGISTER_PLUGIN(tenzir::plugins::kafka::ToKafkaPlugin)
