//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2023 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "kafka/from_kafka.hpp"

#include "kafka/async_consumer.hpp"
#include "kafka/avro_registry.hpp"
#include "kafka/eof_tracker.hpp"
#include "kafka/librdkafka_utils.hpp"
#include "kafka/message_builder.hpp"
#include "kafka/offset_commit.hpp"
#include "kafka/operator_args.hpp"
#include "tenzir/async.hpp"
#include "tenzir/async/blocking_executor.hpp"
#include "tenzir/async/notify.hpp"
#include "tenzir/aws_iam.hpp"
#include "tenzir/detail/enum.hpp"
#include "tenzir/detail/scope_guard.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/json_parser.hpp"
#include "tenzir/option.hpp"
#include "tenzir/si_literals.hpp"

#include <tenzir/nova/event_builder.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/series_builder.hpp>
#include <tenzir/tql2/plugin.hpp>

#include <folly/OperationCancelled.h>
#include <folly/coro/BoundedQueue.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/ViaIfAsync.h>
#include <folly/executors/IOExecutor.h>
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafkacpp.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <limits>
#include <memory>
#include <mutex>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace tenzir::plugins::kafka {

namespace {

using namespace std::chrono_literals;
using namespace tenzir::si_literals;

constexpr auto max_offset_commit_retries = size_t{10};
constexpr auto offset_commit_retry_delay = 100ms;

/// Diagnostic handler that buffers diagnostics for later retrieval.
/// Unlike `collecting_diagnostic_handler`, this supports draining without
/// consuming the handler, so it can be reused across multiple batches.
class BufferingDiagnosticHandler final : public diagnostic_handler {
public:
  void emit(diagnostic diag) override {
    collected_.push_back(std::move(diag));
  }
  auto drain() -> std::vector<diagnostic> {
    auto result = std::move(collected_);
    collected_.clear();
    return result;
  }
  auto empty() const -> bool {
    return collected_.empty();
  }

private:
  std::vector<diagnostic> collected_;
};

/// Concurrent stage layout (executor domains on the right):
///
///   ┌───────────────────────────────┐
///   │ poll loop (`fetch_loop`)      │                [CPU executor]
///   │   1 subscribed source; the    │
///   │   broker assigns partitions   │
///   └───────────────────────────────┘
///                   │
///                   │ MessageBatch
///                   ▼
///            runtime_.message_queue                  [bounded queue]
///                   │
///                   ▼
///   ┌───────────────────────────────────────┐
///   │ build_loop                            │        [CPU executor]
///   │   build_table_slice → TableSliceFrame │
///   └───────────────────────────────────────┘
///                   │
///                   │ TableSliceFrame
///                   ▼
///             runtime_.table_slice_queue             [bounded queue]
///                   │
///                   ▼
///   ┌───────────────────────────────┐
///   │ await_task / process_task     │                [operator]
///   └───────────────────────────────┘
///                   │
///                   ▼ push
///
/// Invariants:
/// 1. Backpressure is bounded by both `runtime_.message_queue` capacity and
///    `prefetch_bytes` accounting (`runtime_.in_flight_fetch_bytes`).
/// 2. Both stages are single coroutines and both queues are FIFO, so slices
///    reach the runner in source-arrival order without any reordering.
/// 3. Source polling (`fetch_wait_timeout`) is independent from slice
///    flush latency (`batch_timeout`) to avoid timeout-coupling stalls.
/// 4. Source ingress is typically the bottleneck. The two stages pipeline
///    polling against parsing, but scaling parsing beyond that is the
///    executor's job: it replicates the whole operator, and each instance
///    then consumes its own share of the partitions.
/// 5. Per-partition record order is preserved by Kafka and by the single
///    source loop, but there is no global cross-partition order.
///
/// Source granularity is one subscription (one consumer), for exact and regex
/// topics alike: the broker owns partition assignment, and regex matching is
/// resolved broker-side and dynamically. Measured locally, the fetch stage is
/// bound by the consumer's single in-flight fetch request per broker — not by
/// queue draining — so larger per-partition fetches (see the throughput
/// defaults below) are the first lever. More fetch parallelism comes from
/// running the operator at a higher degree: the instances are members of one
/// group, so the broker splits the partitions across them.
/// `RuntimeState::sources` stays a vector to leave room for several
/// subscriptions per instance.

/// Maximum adaptive wait floor for source poll timeout backoff.
constexpr auto fetch_wait_backoff_floor = 16ms;

/// Number of consecutive idle timeouts before doubling fetch wait.
constexpr auto fetch_wait_backoff_after = 8uz;

/// Stores process-wide `from_kafka` defaults from `kafka.yaml`.
auto source_global_defaults() -> record& {
  static auto defaults = record{};
  return defaults;
}

/// Returns high-throughput defaults for librdkafka consumer queueing/polling.
auto from_kafka_throughput_defaults()
  -> const std::array<std::pair<std::string, std::string>, 5>& {
  using entry = std::pair<std::string, std::string>;
  // Performance note: these defaults intentionally bias towards low broker-side
  // holdback (`fetch.min.bytes=1`, `fetch.wait.max.ms=500`) while increasing
  // client queue depth. The subscribed consumer keeps roughly one fetch
  // request in flight per broker, so its drain rate is bound by bytes per
  // fetch round trip: local 1M/4M-message runs against a single broker showed
  // `max.partition.fetch.bytes=8Mi` roughly doubles throughput over the 1Mi
  // value tuned for the earlier consumer-per-partition layout.
  static const auto defaults = std::array<entry, 5>{
    entry{"fetch.min.bytes", std::to_string(1)},
    entry{"fetch.wait.max.ms", std::to_string(500)},
    entry{"max.partition.fetch.bytes", std::to_string(8_Mi)},
    entry{"queued.min.messages", std::to_string(200_k)},
    entry{"queued.max.messages.kbytes", std::to_string(256_k)},
  };
  return defaults;
}

/// Adds high-throughput defaults unless explicitly configured via `kafka.yaml`.
/// User-supplied `from_kafka options={...}` are still applied afterwards.
auto apply_from_kafka_throughput_defaults(record& config) -> void {
  for (auto const& [key, value] : from_kafka_throughput_defaults()) {
    if (config.contains(key)) {
      continue;
    }
    config[key] = value;
  }
}

/// Enumerates batching behavior for emitting processed Kafka records.
TENZIR_ENUM(OptimizationMode, ordered, unordered);

/// Parses `offset=` values, including symbolic names and tail offsets.
auto parse_offset_value(located<data> const& input, int64_t& offset) -> bool {
  return match(
    input.inner,
    [&](std::string const& value) -> bool {
      return offset_parser()(value, offset);
    },
    [&](int64_t value) -> bool {
      if (value >= 0) {
        offset = value;
      } else {
        offset = RdKafka::Consumer::OffsetTail(-value);
      }
      return true;
    },
    [&](uint64_t value) -> bool {
      constexpr auto max = std::numeric_limits<int64_t>::max();
      if (value > static_cast<uint64_t>(max)) {
        return false;
      }
      offset = static_cast<int64_t>(value);
      return true;
    },
    [&](auto const&) -> bool {
      return false;
    });
}

auto is_topic_regex(std::string_view topic) -> bool {
  return topic.starts_with('^');
}

auto append_json_object(simdjson::ondemand::object object,
                        nova::EventBuilder::Record row, diagnostic_handler& dh)
  -> void;

/// Recursively writes a single simdjson value into an event builder field or
/// list. Emits warnings on malformed values and falls back to `null`.
auto append_json_value(auto&& val, auto&& out, diagnostic_handler& dh) -> void {
  auto type = val.type();
  if (type.error()) {
    diagnostic::warning("failed to parse a JSON value").emit(dh);
    out.null();
    return;
  }
  switch (type.value_unsafe()) {
    case simdjson::ondemand::json_type::null: {
      out.null();
      return;
    }
    case simdjson::ondemand::json_type::boolean: {
      auto result = val.get_bool();
      if (result.error()) {
        diagnostic::warning("failed to parse a JSON boolean").emit(dh);
        out.null();
        return;
      }
      out.data(result.value_unsafe());
      return;
    }
    case simdjson::ondemand::json_type::number: {
      auto kind = val.get_number_type();
      if (kind.error()) {
        diagnostic::warning("failed to parse a JSON number").emit(dh);
        out.null();
        return;
      }
      switch (kind.value_unsafe()) {
        case simdjson::ondemand::number_type::floating_point_number: {
          out.data(val.get_double().value_unsafe());
          return;
        }
        case simdjson::ondemand::number_type::signed_integer: {
          out.data(val.get_int64().value_unsafe());
          return;
        }
        case simdjson::ondemand::number_type::unsigned_integer: {
          out.data(val.get_uint64().value_unsafe());
          return;
        }
        case simdjson::ondemand::number_type::big_integer: {
          // Does not fit into 64 bits; store the raw token as a string.
          out.data(std::string_view{val.raw_json_token()});
          return;
        }
      }
      TENZIR_UNREACHABLE();
    }
    case simdjson::ondemand::json_type::string: {
      auto str = val.get_string();
      if (str.error()) {
        diagnostic::warning("failed to parse a JSON string").emit(dh);
        out.null();
        return;
      }
      out.data_unparsed(str.value_unsafe());
      return;
    }
    case simdjson::ondemand::json_type::array: {
      auto arr = val.get_array();
      if (arr.error()) {
        diagnostic::warning("failed to parse a JSON array").emit(dh);
        out.null();
        return;
      }
      auto elements = out.list();
      for (auto element : arr.value_unsafe()) {
        if (element.error()) {
          diagnostic::warning("failed to parse a JSON array element").emit(dh);
          elements.null();
          continue;
        }
        append_json_value(element.value_unsafe(), elements, dh);
      }
      return;
    }
    case simdjson::ondemand::json_type::object: {
      auto obj = val.get_object();
      if (obj.error()) {
        diagnostic::warning("failed to parse a JSON object").emit(dh);
        out.null();
        return;
      }
      append_json_object(obj.value_unsafe(), out.record(), dh);
      return;
    }
    case simdjson::ondemand::json_type::unknown: {
      diagnostic::warning("failed to parse a JSON value").emit(dh);
      out.null();
      return;
    }
  }
  TENZIR_UNREACHABLE();
}

/// Writes the fields of a JSON object into `row`.
auto append_json_object(simdjson::ondemand::object object,
                        nova::EventBuilder::Record row, diagnostic_handler& dh)
  -> void {
  for (auto pair : object) {
    if (pair.error()) {
      diagnostic::warning("failed to parse a JSON key-value pair").emit(dh);
      continue;
    }
    auto key = pair.unescaped_key();
    if (key.error()) {
      diagnostic::warning("failed to parse a JSON key").emit(dh);
      continue;
    }
    auto value = pair.value();
    if (value.error()) {
      diagnostic::warning("failed to parse a JSON object value").emit(dh);
      continue;
    }
    append_json_value(value.value_unsafe(), row.field(key.value_unsafe()), dh);
  }
}

/// Copies a decoded Avro value into a record or list field.
auto append_avro(data const& value, auto out) -> void {
  match(value, [&](auto const& v) {
    using V = std::remove_cvref_t<decltype(v)>;
    if constexpr (std::same_as<V, caf::none_t>) {
      out.null();
    } else if constexpr (std::same_as<V, record>) {
      auto row = out.record();
      for (auto const& [name, field] : v) {
        append_avro(field, row.field(name));
      }
    } else if constexpr (std::same_as<V, list>) {
      auto values = out.list();
      for (auto const& element : v) {
        append_avro(element, values);
      }
    } else if constexpr (std::same_as<V, map>) {
      auto row = out.record();
      for (auto const& [key, field] : v) {
        if (auto const* name = try_as<std::string>(&key)) {
          append_avro(field, row.field(*name));
        }
      }
    } else if constexpr (std::same_as<V, blob>) {
      out.data(blob_view{v});
    } else if constexpr (std::same_as<V, enumeration>) {
      out.data(static_cast<uint64_t>(v));
    } else if constexpr (std::same_as<V, pattern> or std::same_as<V, secret>) {
      out.null();
    } else {
      out.data(v);
    }
  });
}

/// The librdkafka option that enables static consumer-group membership.
constexpr auto static_membership_option = std::string_view{"group.instance.id"};

/// Returns whether the `options` expression may set `key`. Expressions whose
/// keys are only known at startup, e.g., package bindings or spreads, may set
/// any key.
auto may_set_option(ast::expression const& expr, std::string_view key) -> bool {
  return match(
    *expr.kind,
    [&](ast::record const& x) {
      return std::ranges::any_of(x.items, [&](ast::record::item const& item) {
        return match(
          item,
          [&](ast::record::field const& field) {
            return field.name.name == key;
          },
          [](ast::spread const&) {
            return true;
          });
      });
    },
    [&](ast::constant const& x) {
      auto const* rec = try_as<record>(&x.value);
      return not rec or rec->contains(key);
    },
    [](auto const&) {
      return true;
    });
}

/// Evaluates the user-supplied librdkafka options at startup and validates
/// them.
auto evaluate_source_options(FromKafkaArgs const& args, bool aws_iam,
                             OpCtx& ctx)
  -> Task<failure_or<located<nova::Record>>> {
  CO_TRY(auto options, co_await evaluate_options(args.options, aws_iam, ctx));
  if (options.inner.contains("enable.auto.commit")) {
    diagnostic::error("`enable.auto.commit` must not be specified")
      .primary(options.source)
      .note("`enable.auto.commit` is enforced to be `false`")
      .emit(ctx);
    co_return failure::promise();
  }
  co_return options;
}

/// Returns whether the operator may run as several replicated instances.
///
/// Replication makes the instances members of one consumer group, which is
/// only semantics-preserving when nothing ties the run to a single consumer.
auto can_replicate(FromKafkaArgs const& args) -> bool {
  // `count` limits each instance separately, so N instances would emit N
  // times as many messages as requested.
  if (args.count) {
    return false;
  }
  // An explicit start offset is re-applied per consumer whenever a partition
  // is assigned, and each consumer only remembers the partitions it committed
  // itself. A partition moving between instances would therefore rewind to
  // `beginning` or skip ahead to `end` instead of resuming from the group's
  // committed offset. `stored` is exempt: it means "resume from the commit",
  // which is what every instance should do anyway.
  if (args.offset) {
    auto offset = int64_t{};
    if (not parse_offset_value(*args.offset, offset)
        or offset != RdKafka::Topic::OFFSET_STORED) {
      return false;
    }
  }
  // Static membership names one specific member of the group. Instances
  // sharing that name are duplicates that the broker fences, so the run
  // cannot make progress.
  if ((args.options
       and may_set_option(args.options->expression(), static_membership_option))
      or source_global_defaults().contains(static_membership_option)) {
    return false;
  }
  return true;
}

/// Represents one polled Kafka message batch plus control metadata.
struct MessageBatch {
  Option<uint64_t> assignment_generation;
  /// The assignment generation before the first message was polled.
  uint64_t fetch_generation = 0;
  std::vector<AsyncConsumerQueue::Message> messages;
  std::vector<Option<Arc<AvroDecoder>>> avro_decoders;
  std::vector<size_t> avro_payload_offsets;
  std::vector<diagnostic> diagnostics;
  std::vector<TopicPartition> eof_partitions;
  Option<std::string> fatal_error;
  Option<ObservedAssignmentChange> assignment_change;
  bool reached_count = false;
  size_t payload_bytes = 0;
};

/// Represents one built table-slice frame plus commit metadata.
struct TableSliceFrame {
  Option<uint64_t> assignment_generation;
  uint64_t fetch_generation = 0;
  std::vector<table_slice> slices;
  TopicPartitionOffsets max_offsets;
  size_t message_count = 0;
  std::vector<TopicPartition> eof_partitions;
  Option<std::string> fatal_error;
  Option<ObservedAssignmentChange> assignment_change;
  std::vector<diagnostic> diagnostics;
  Option<size_t> reserved_bytes;
};

/// Result wrapper returned by `await_task()` to `process_task()`.
struct TableSliceResult {
  Option<TableSliceFrame> frame;
  bool end_of_stream = false;
};

struct EventsFrame {
  Option<uint64_t> assignment_generation;
  uint64_t fetch_generation = 0;
  std::vector<nova::Events> events;
  TopicPartitionOffsets max_offsets;
  size_t message_count = 0;
  std::vector<TopicPartition> eof_partitions;
  Option<std::string> fatal_error;
  Option<ObservedAssignmentChange> assignment_change;
  std::vector<diagnostic> diagnostics;
  Option<size_t> reserved_bytes;
  /// The payload bytes of the messages that became the events.
  uint64_t payload_bytes = 0;
};

struct EventsResult {
  Option<EventsFrame> frame;
  bool end_of_stream = false;
};

/// Report a record-local error without cancelling consumption of later offsets.
auto skipped_avro_message(AsyncConsumerQueue::Message const& message,
                          std::string const& error, location source)
  -> diagnostic {
  return diagnostic::warning(
           "skipping malformed Avro message in topic {} partition {} at offset "
           "{}: {}",
           message.topic(), message.partition(), message.offset(), error)
    .primary(source)
    .done();
}

/// Converts one message batch into a `TableSliceFrame`.
///
/// The `process_payload` callback receives each message's raw payload as a
/// `std::span<const std::byte>` and feeds it into the appropriate builder.
///
/// When `flush` is true, all buffered data is finalized into slices (used in
/// ordered mode to preserve per-batch ordering). Otherwise, only data that
/// exceeds the builder's internal thresholds is yielded (used in unordered
/// mode for higher throughput).
template <typename F>
auto build_table_slice(MessageBatch& batch, multi_series_builder& builder,
                       bool flush, F&& process_payload) -> TableSliceFrame {
  auto frame = TableSliceFrame{};
  frame.fetch_generation = batch.fetch_generation;
  frame.eof_partitions = std::move(batch.eof_partitions);
  frame.fatal_error = std::move(batch.fatal_error);
  frame.assignment_change = batch.assignment_change;
  for (auto& message : batch.messages) {
    auto payload_bytes = message.payload();
    if (payload_bytes.is_err()) {
      frame.fatal_error = fmt::format("invalid kafka payload in partition {} "
                                      "at offset {}: {}",
                                      message.partition(), message.offset(),
                                      std::move(payload_bytes).unwrap_err());
      break;
    }
    auto payload = std::move(payload_bytes).unwrap();
    process_payload(payload);
    frame.max_offsets[TopicPartition{message.topic(), message.partition()}]
      = message.offset();
    ++frame.message_count;
  }
  if (flush) {
    frame.slices = builder.finalize_as_table_slice();
  } else {
    auto ready = builder.yield_ready_as_table_slice();
    frame.slices = std::move(ready.slices);
  }
  return frame;
}

auto build_avro_slice(MessageBatch& batch) -> TableSliceFrame {
  auto frame = TableSliceFrame{};
  frame.assignment_generation = batch.assignment_generation;
  frame.fetch_generation = batch.fetch_generation;
  frame.eof_partitions = std::move(batch.eof_partitions);
  frame.fatal_error = std::move(batch.fatal_error);
  frame.assignment_change = batch.assignment_change;
  if (frame.fatal_error) {
    return frame;
  }
  auto builder = series_builder{};
  auto schema = Option<type>{};
  auto buffered_bytes = size_t{0};
  auto flush = [&] {
    buffered_bytes = 0;
    auto slices = builder.finish_as_table_slice("tenzir.kafka.avro");
    frame.slices.append_range(slices | std::views::as_rvalue);
  };
  for (auto i = size_t{0}; i < batch.messages.size(); ++i) {
    auto const& message = batch.messages[i];
    if (batch.avro_decoders[i]) {
      auto payload
        = message.payload().unwrap().subspan(batch.avro_payload_offsets[i]);
      auto decoded = (*batch.avro_decoders[i])->decode(payload, true);
      if (not decoded) {
        frame.fatal_error = fmt::format(
          "failed to decode Avro in topic {} partition {} at offset {}: {}",
          message.topic(), message.partition(), message.offset(),
          std::move(decoded).unwrap_err());
        return frame;
      }
      auto value = std::move(decoded).unwrap();
      if (not schema or *schema != value.schema) {
        flush();
        schema = std::move(value.schema);
        builder = series_builder{&*schema};
      }
      if (buffered_bytes + value.approx_bytes > 16_Mi) {
        flush();
      }
      buffered_bytes += value.approx_bytes;
      builder.data(std::move(value.value));
      if (builder.length() >= 1024) {
        flush();
      }
    }
    frame.max_offsets[TopicPartition{message.topic(), message.partition()}]
      = message.offset();
    ++frame.message_count;
  }
  flush();
  return frame;
}

/// Streaming source operator that consumes Kafka records asynchronously.
class FromKafka final : public Operator<void, table_slice> {
public:
  explicit FromKafka(FromKafkaArgs args) : args_{std::move(args)} {
  }
  FromKafka(FromKafka&& other) noexcept
    : args_{std::move(other.args_)},
      optimization_mode_{other.optimization_mode_},
      worker_batch_size_{other.worker_batch_size_},
      emitted_messages_{other.emitted_messages_},
      pending_commit_offsets_{std::move(other.pending_commit_offsets_)},
      pending_commit_generation_{other.pending_commit_generation_},
      pending_fetch_generation_{other.pending_fetch_generation_},
      consumer_closed_{other.consumer_closed_},
      eof_tracker_{std::move(other.eof_tracker_)},
      done_{other.done_} {
    runtime_.sources = std::move(other.runtime_.sources);
    runtime_.message_queue = std::move(other.runtime_.message_queue);
    runtime_.table_slice_queue = std::move(other.runtime_.table_slice_queue);
    runtime_.message_queue_closed.store(
      other.runtime_.message_queue_closed.load());
    runtime_.live_fetchers.store(other.runtime_.live_fetchers.load());
    runtime_.builder_running.store(other.runtime_.builder_running.load());
    runtime_.pipeline_stop_requested.store(
      other.runtime_.pipeline_stop_requested.load());
    runtime_.in_flight_fetch_bytes = other.runtime_.in_flight_fetch_bytes;
    runtime_.in_flight_avro_batches = other.runtime_.in_flight_avro_batches;
    runtime_.scheduled_messages.store(other.runtime_.scheduled_messages.load());
  }
  auto operator=(FromKafka&&) -> FromKafka& = delete;
  FromKafka(FromKafka const&) = delete;
  auto operator=(FromKafka const&) -> FromKafka& = delete;

  auto start(OpCtx& ctx) -> Task<void> override {
    if (done_) {
      co_return;
    }
    read_bytes_counter_ = ctx.make_counter(
      MetricsLabel{
        "operator",
        "from_kafka",
      },
      MetricsDirection::read, MetricsVisibility::external_, MetricsUnit::bytes);
    read_events_counter_ = ctx.make_counter(
      MetricsLabel{
        "operator",
        "from_kafka",
      },
      MetricsDirection::read, MetricsVisibility::external_,
      MetricsUnit::events);
    auto aws_region = args_.aws_region
                        ? Option<located<std::string>>{*args_.aws_region}
                        : None{};
    auto auth = co_await resolve_aws_iam_auth(
      args_.aws_iam, std::move(aws_region), ctx,
      AwsIamRegionRequirement::required_with_iam);
    if (not auth) {
      done_ = true;
      co_return;
    }
    auto offset = resolve_start_offset(ctx);
    if (not offset) {
      done_ = true;
      co_return;
    }
    if (is_topic_regex(args_.topic) and args_.exit) {
      diagnostic::error("`exit` is incompatible with regex topic subscriptions")
        .primary(*args_.exit)
        .emit(ctx);
      done_ = true;
      co_return;
    }
    auto registry = Option<Box<AvroRegistry>>{};
    if (args_.schema_registry) {
      auto const* plugin = plugins::find<AvroDecoderPlugin>("avro.decoder");
      if (not plugin) {
        diagnostic::error("Avro decoding requires the avro plugin")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto evaluated_url = co_await args_.schema_registry->evaluate_string(
        ctx, "schema_registry");
      if (not evaluated_url) {
        co_return;
      }
      auto url = std::move(*evaluated_url);
      auto headers = std::vector<http::Header>{};
      if (args_.schema_registry_headers) {
        auto evaluated = co_await args_.schema_registry_headers->evaluate(ctx);
        if (not evaluated) {
          co_return;
        }
        auto made = http::make_headers(
          located{std::move(*evaluated),
                  args_.schema_registry_headers->get_location()},
          ctx.dh());
        if (not made) {
          co_return;
        }
        headers = std::move(*made);
      }
      if (url.empty()) {
        diagnostic::error("`schema_registry` must not be empty")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto config = http::make_http_pool_config(
        args_.schema_registry_tls, url, args_.schema_registry->get_location(),
        ctx.dh(), 30s, ctx.actor_system().config());
      if (not config) {
        co_return;
      }
      config->max_retry_count = http::default_max_retry_count;
      auto parsed = Option<folly::Uri>{};
      try {
        parsed.emplace(url);
      } catch (std::invalid_argument const&) {
        diagnostic::error("invalid `schema_registry` URL")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      if (parsed->host().empty()) {
        diagnostic::error("`schema_registry` URL must contain a host")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      if (not parsed->query().empty() or not parsed->fragment().empty()) {
        diagnostic::error(
          "`schema_registry` must not contain a query or fragment")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto base_path = parsed->path();
      while (base_path.ends_with('/')) {
        base_path.pop_back();
      }
      auto pool = HttpPool::make(ctx.io_executor(), url, std::move(*config));
      if (pool.is_err()) {
        diagnostic::error("unusable `schema_registry` URL: {}",
                          std::move(pool).unwrap_err())
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto cpu = co_await folly::coro::co_current_executor;
      registry.emplace(Box<AvroRegistry>{
        std::in_place, std::move(pool).unwrap(), std::move(base_path),
        std::move(headers), *plugin, folly::getKeepAliveToken(cpu)});
    }
    if (not co_await make_subscription_source(ctx, *auth, *offset)) {
      done_ = true;
      co_return;
    }
    initialize_runtime_state();
    auto avro_queues = std::shared_ptr<AvroQueues>{};
    if (registry) {
      avro_queues = std::make_shared<AvroQueues>();
      ctx.spawn_task(resolve_avro_loop(std::move(*registry), avro_queues));
    }
    for (auto source_index = size_t{0}; source_index < runtime_.sources.size();
         ++source_index) {
      ctx.spawn_task(fetch_loop(source_index, avro_queues));
    }
    ctx.spawn_task(build_loop());
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    if (done_) {
      co_await wait_forever();
      TENZIR_UNREACHABLE();
    }
    if (not runtime_.table_slice_queue) {
      co_return TableSliceResult{
        .frame = None{},
        .end_of_stream = true,
      };
    }
    try {
      auto token = co_await folly::coro::co_current_cancellation_token;
      if (token.isCancellationRequested()) {
        request_pipeline_stop();
        co_return TableSliceResult{
          .frame = None{},
          .end_of_stream = true,
        };
      }
      auto next = co_await runtime_.table_slice_queue->dequeue();
      if (not next) {
        co_return TableSliceResult{
          .frame = None{},
          .end_of_stream = true,
        };
      }
      co_return TableSliceResult{
        .frame = std::move(*next),
      };
    } catch (folly::OperationCancelled const&) {
      request_pipeline_stop();
      co_return TableSliceResult{
        .frame = None{},
        .end_of_stream = true,
      };
    }
  }

  auto process_task(Any result, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    auto task_result = std::move(result).as<TableSliceResult>();
    if (task_result.end_of_stream) {
      done_ = true;
      request_pipeline_stop();
      co_await close_source_consumer(ctx.dh());
      co_return;
    }
    TENZIR_ASSERT(task_result.frame);
    auto& frame = *task_result.frame;
    auto release_budget = tenzir::detail::scope_guard{[&]() noexcept {
      if (frame.reserved_bytes) {
        release_prefetch_budget(*frame.reserved_bytes);
      }
    }};
    if (frame.assignment_generation
        and *frame.assignment_generation
              != runtime_.sources[0]
                   .source_consumer->consumer_cfg.assignment_generation->load(
                     std::memory_order_acquire)) {
      frame.fatal_error = "Kafka assignment changed before Avro batch delivery";
    }
    if (args_.schema_registry and frame.fatal_error) {
      diagnostic::error("{}", *frame.fatal_error)
        .primary(args_.schema_registry->get_location())
        .emit(ctx);
      done_ = true;
      request_pipeline_stop();
      co_return;
    }
    for (auto& d : frame.diagnostics) {
      std::move(d).modify().emit(ctx);
    }
    for (auto& slice : frame.slices) {
      auto const rows = slice.rows();
      co_await push(std::move(slice));
      read_events_counter_.add(rows);
    }
    if (frame.message_count > 0) {
      if (frame.assignment_generation
          and *frame.assignment_generation
                != runtime_.sources[0]
                     .source_consumer->consumer_cfg.assignment_generation->load(
                       std::memory_order_acquire)) {
        diagnostic::error("Kafka assignment changed during Avro batch delivery")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        done_ = true;
        request_pipeline_stop();
        co_return;
      }
      record_pending_offsets(frame.max_offsets, frame.fetch_generation);
    }
    // Between recording this frame's offsets and committing them, because the
    // frame that reports a rebalance also carries the messages fetched before
    // it. Committing first would submit offsets for partitions this consumer
    // has just lost, which at best wastes the call and at worst stores a
    // position over the progress of whoever owns those partitions now.
    // Dropping them first leaves the commit with only offsets it may write.
    if (frame.assignment_change) {
      if (auto current = current_assignment_generation()) {
        refresh_assigned_partitions(
          ctx.dh(), to_assignment_refresh(*frame.assignment_change, *current));
      }
    }
    if (frame.message_count > 0) {
      pending_commit_generation_ = frame.assignment_generation;
      co_await commit_pending_offsets(&ctx.dh());
      emitted_messages_ += frame.message_count;
    }
    for (auto const& partition : frame.eof_partitions) {
      if (args_.exit and not is_topic_regex(args_.topic)
          and not eof_tracker_.assigned().contains(partition)) {
        // An EOF for a partition we do not know about means our view of the
        // assignment is stale, not that the partition is someone else's.
        refresh_assigned_partitions(ctx.dh(), AssignmentRefresh::stale);
      }
      mark_partition_eof(partition);
    }
    if (frame.fatal_error) {
      diagnostic::error("{}", *frame.fatal_error).emit(ctx);
      done_ = true;
      request_pipeline_stop();
    }
    if (args_.count and emitted_messages_ >= args_.count->inner) {
      // Don't set done_ here; let the pipeline drain so the build_loop
      // can finalize and flush any buffered data from the builder.
      request_pipeline_stop();
    }
  }

  auto post_commit(OpCtx& ctx) -> Task<void> override {
    co_await commit_pending_offsets(&ctx.dh());
  }

  /// The result of one attempt to commit a set of offsets.
  struct CommitAttempt {
    /// The error of the call as a whole.
    RdKafka::ErrorCode error = RdKafka::ERR_NO_ERROR;
    /// The partitions the broker blamed, with their own error.
    ///
    /// A partition missing from this map was not blamed, which
    /// `commit_outcome` reads together with `error` to tell "committed" from
    /// "nothing was judged".
    std::unordered_map<TopicPartition, RdKafka::ErrorCode, TopicPartitionHash>
      partitions;
    /// Whether the assignment changed underneath a generation-checked commit.
    bool assignment_changed = false;
    /// Whether a revoke preceded the submission of any other commit.
    bool revoked = false;
  };

  /// Submits one commit of `offsets` and collects the per-partition verdicts.
  ///
  /// The commit goes through a private queue so that submission can happen
  /// under the assignment mutex, serialized with the rebalance callback. With
  /// a pending generation — the Avro path, whose decoded batches are only
  /// valid for the assignment that produced them — any rebalance since then
  /// reports `assignment_changed`. Otherwise, a revoke after `revoked`, the
  /// generation of the latest revoke when the caller dropped stale offsets,
  /// reports `revoked`: the offsets may belong to a partition that is moving
  /// to another member, and the broker does not check ownership on commits.
  /// A rebalance therefore either precedes the commit, which then reports it,
  /// or follows its submission.
  auto commit_offsets_once(
    RdKafka::KafkaConsumer& consumer, consumer_configuration& config,
    std::vector<std::unique_ptr<RdKafka::TopicPartition>> const& offsets,
    uint64_t revoked) const -> Task<CommitAttempt> {
    auto raw_offsets = std::vector<RdKafka::TopicPartition*>{};
    raw_offsets.reserve(offsets.size());
    for (auto const& offset : offsets) {
      raw_offsets.push_back(offset.get());
    }
    auto generation = pending_commit_generation_;
    auto token = co_await folly::coro::co_current_cancellation_token;
    // This blocks until the callback runs, so it must not occupy an executor
    // thread: a slow or unreachable coordinator would stall unrelated
    // pipelines for the duration of the request timeout.
    co_return co_await spawn_blocking(
      [&consumer, &config, &raw_offsets, generation, revoked, token] {
        // The callback only runs when this worker polls its private queue.
        // Destroy the queue before its callback state, including on cancel.
        struct CommitResult {
          bool complete = false;
          RdKafka::ErrorCode error = RdKafka::ERR_NO_ERROR;
          std::unordered_map<TopicPartition, RdKafka::ErrorCode,
                             TopicPartitionHash>
            partitions;
        };
        auto completed = CommitResult{};
        auto queue = detail::QueueHandle{rd_kafka_queue_new(consumer.c_ptr())};
        auto* offsets = rd_kafka_topic_partition_list_new(
          static_cast<int>(raw_offsets.size()));
        auto destroy_offsets = tenzir::detail::scope_guard{[&]() noexcept {
          rd_kafka_topic_partition_list_destroy(offsets);
        }};
        for (auto* partition : raw_offsets) {
          auto* entry = rd_kafka_topic_partition_list_add(
            offsets, partition->topic().c_str(), partition->partition());
          entry->offset = partition->offset();
        }
        auto callback
          = +[](rd_kafka_t*, rd_kafka_resp_err_t error,
                rd_kafka_topic_partition_list_t* partitions, void* opaque) {
              auto& result = *static_cast<CommitResult*>(opaque);
              result.error = static_cast<RdKafka::ErrorCode>(error);
              if (partitions) {
                for (auto i = 0; i < partitions->cnt; ++i) {
                  auto const& partition = partitions->elems[i];
                  if (partition.err == RD_KAFKA_RESP_ERR_NO_ERROR) {
                    continue;
                  }
                  result.partitions.emplace(
                    TopicPartition{partition.topic, partition.partition},
                    static_cast<RdKafka::ErrorCode>(partition.err));
                }
              }
              result.complete = true;
            };
        {
          auto guard = std::scoped_lock{*config.assignment_mutex};
          if (token.isCancellationRequested()) {
            throw folly::OperationCancelled{};
          }
          if (generation
              and *generation
                    != config.assignment_generation->load(
                      std::memory_order_acquire)) {
            return CommitAttempt{
              .error = RdKafka::ERR__STATE,
              .partitions = {},
              .assignment_changed = true,
            };
          }
          if (not generation and config.revoke_generation
              and config.revoke_generation->load(std::memory_order_acquire)
                    != revoked) {
            return CommitAttempt{
              .error = RdKafka::ERR__STATE,
              .partitions = {},
              .revoked = true,
            };
          }
          // Only submission is serialized with assignment callbacks. A commit
          // submitted before a revoke reaches the coordinator ahead of the
          // rejoin and carries the generation it was sent under, which the
          // broker fences, so it cannot land on top of a new owner's progress.
          auto error = rd_kafka_commit_queue(consumer.c_ptr(), offsets,
                                             queue.get(), callback, &completed);
          if (error != RD_KAFKA_RESP_ERR_NO_ERROR) {
            return CommitAttempt{
              .error = static_cast<RdKafka::ErrorCode>(error),
              .partitions = {},
              .assignment_changed = false,
            };
          }
        }
        while (not completed.complete) {
          if (token.isCancellationRequested()) {
            throw folly::OperationCancelled{};
          }
          rd_kafka_queue_poll_callback(queue.get(), 100);
        }
        auto changed = generation
                       and *generation
                             != config.assignment_generation->load(
                               std::memory_order_acquire);
        return CommitAttempt{
          .error = completed.error,
          .partitions = std::move(completed.partitions),
          .assignment_changed = changed,
        };
      });
  }

  /// Commits the offsets of every emitted message, partition by partition.
  ///
  /// Each attempt only resubmits what is still outstanding, so one partition
  /// that cannot be committed neither holds back the offsets that can nor
  /// consumes their retry budget. Offsets that will never commit are dropped:
  /// their messages get reprocessed by whichever member owns the partition
  /// next, which is the at-least-once guarantee the operator already gives.
  auto commit_pending_offsets(diagnostic_handler* dh = nullptr) -> Task<void> {
    auto const revoked = drop_stale_pending_offsets();
    if (consumer_closed_ or pending_commit_offsets_.empty()
        or runtime_.sources.empty()
        or not runtime_.sources[0].source_consumer) {
      co_return;
    }
    auto& source_consumer = *runtime_.sources[0].source_consumer;
    auto& consumer = *source_consumer.consumer;
    // Ownership is re-read here rather than inferred from the frame being
    // processed: a frame fetched before a rebalance can arrive after it while
    // the notification of the change travels in a later frame, so the frame
    // itself carries no hint that its offsets went stale. See
    // `committable_partitions` for why unowned offsets stay pending.
    auto owned = query_assigned_partitions(dh);
    auto outstanding = committable_partitions(pending_commit_offsets_, owned);
    auto dropped = std::vector<std::string>{};
    auto last_error = RdKafka::ERR_NO_ERROR;
    for (auto attempt = size_t{0};
         attempt <= max_offset_commit_retries and not outstanding.empty();
         ++attempt) {
      if (attempt > 0) {
        co_await folly::coro::sleep(offset_commit_retry_delay);
      }
      auto offsets = std::vector<std::unique_ptr<RdKafka::TopicPartition>>{};
      offsets.reserve(outstanding.size());
      for (auto const& partition : outstanding) {
        offsets.emplace_back(RdKafka::TopicPartition::create(
          partition.topic, partition.partition,
          pending_commit_offsets_.at(partition)));
      }
      auto result = co_await commit_offsets_once(
        consumer, source_consumer.consumer_cfg, offsets, revoked);
      if (result.revoked) {
        // Every pending offset predates that revoke, see
        // `record_pending_offsets`, so none of them may commit.
        drop_stale_pending_offsets();
        outstanding.clear();
        break;
      }
      if (result.assignment_changed) {
        // The generation-checked path must not commit across a reassignment:
        // the offsets describe messages this instance no longer owns.
        pending_commit_offsets_.clear();
        pending_commit_generation_.reset();
        pending_fetch_generation_.reset();
        if (dh) {
          diagnostic::error(
            "Kafka assignment changed while committing Avro offsets")
            .primary(args_.schema_registry->get_location())
            .emit(*dh);
        }
        done_ = true;
        request_pipeline_stop();
        co_return;
      }
      last_error = result.error;
      auto retry = TopicPartitionSet{};
      auto settled = size_t{0};
      for (auto const& offset : offsets) {
        auto partition = TopicPartition{offset->topic(), offset->partition()};
        auto const blamed = result.partitions.find(partition);
        auto const partition_error = blamed != result.partitions.end()
                                       ? blamed->second
                                       : RdKafka::ERR_NO_ERROR;
        switch (commit_outcome(last_error, partition_error)) {
          case CommitOutcome::committed: {
            pending_commit_offsets_.erase(partition);
            if (source_consumer.consumer_cfg.committed_partitions) {
              // Lets the rebalance callback resume from committed offsets for
              // partitions whose progress stems from this run.
              source_consumer.consumer_cfg.committed_partitions->insert(
                partition.topic, partition.partition);
            }
            ++settled;
            break;
          }
          case CommitOutcome::retry: {
            retry.insert(std::move(partition));
            break;
          }
          case CommitOutcome::drop: {
            // Only a per-partition verdict drops an offset, so the entry
            // always carries the reason for its own demise.
            dropped.push_back(fmt::format("{}[{}] ({})", partition.topic,
                                          partition.partition,
                                          RdKafka::err2str(partition_error)));
            pending_commit_offsets_.erase(partition);
            ++settled;
            break;
          }
        }
      }
      outstanding = std::move(retry);
      if (settled == 0 and not is_retryable_commit_error(last_error)) {
        // The call failed without blaming any partition, and repeating it
        // cannot change that. Leave the offsets pending for the next commit
        // rather than spending the whole retry budget on every batch.
        break;
      }
    }
    if (outstanding.empty()) {
      pending_commit_generation_.reset();
    }
    if (pending_commit_offsets_.empty()) {
      // Offsets of currently unowned partitions remain pending after a
      // successful commit, and the generation must outlive them so that
      // `record_pending_offsets` can still discard them after a revoke.
      pending_fetch_generation_.reset();
    }
    if (not dropped.empty()) {
      // Warned once, because the offsets are gone rather than carried into the
      // next commit.
      warn_commit_failure(dh,
                          "gave up committing offsets, their messages will be "
                          "reprocessed",
                          tenzir::detail::join(dropped, ", "));
    }
    if (not outstanding.empty()) {
      // These stay pending, so the next commit picks them up again.
      auto labels = std::vector<std::string>{};
      labels.reserve(outstanding.size());
      for (auto const& partition : outstanding) {
        labels.push_back(fmt::format("{}[{}] ({})", partition.topic,
                                     partition.partition,
                                     RdKafka::err2str(last_error)));
      }
      warn_commit_failure(dh, "failed to commit offsets, retrying later",
                          tenzir::detail::join(labels, ", "));
    }
  }

  /// Reports one offset-commit problem, with or without a diagnostic handler.
  auto warn_commit_failure(diagnostic_handler* dh, std::string_view what,
                           std::string const& partitions) const -> void {
    if (dh) {
      diagnostic::warning("from_kafka: {}", what)
        .note("topic partitions: {}", partitions)
        .emit(*dh);
      return;
    }
    TENZIR_WARN("from_kafka: {} for topic partition(s) {}", what, partitions);
  }

  /// Leaves the consumer group so the coordinator can reassign partitions
  /// without waiting for the session timeout.
  auto close_source_consumer(diagnostic_handler& dh) -> Task<void> {
    if (consumer_closed_ or runtime_.sources.empty()
        or not runtime_.sources[0].source_consumer) {
      co_return;
    }
    if (runtime_.live_fetchers.load() > 0 or runtime_.builder_running.load()) {
      // A cancelled run can reach end-of-stream while loops still wind down;
      // closing would race their consume calls, so leave the group via the
      // session timeout instead.
      co_return;
    }
    // Flush consumed progress first; committing is impossible after close.
    co_await commit_pending_offsets(&dh);
    consumer_closed_ = true;
    auto* consumer = &*runtime_.sources[0].source_consumer->consumer;
    auto const err = co_await spawn_blocking([consumer] {
      return consumer->close();
    });
    if (err != RdKafka::ERR_NO_ERROR) {
      diagnostic::warning("from_kafka: failed to close consumer: {}",
                          RdKafka::err2str(err))
        .emit(dh);
    }
  }

  auto snapshot(Serde& serde) -> void override {
    // Persist only recovery state that reflects consumed progress.
    serde("emitted_messages", emitted_messages_);
    serde("pending_commit_offsets", pending_commit_offsets_);
  }

  /// Stops background tasks as soon as the runner asks this source to stop.
  auto stop(OpCtx&) -> Task<void> override {
    request_pipeline_stop();
    co_return;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  /// Queue item type for source-stage handoff.
  using MessageQueue = folly::coro::BoundedQueue<Option<MessageBatch>>;

  struct AvroQueues {
    MessageQueue requests{1};
    folly::coro::BoundedQueue<MessageBatch> replies{1};
    folly::CancellationSource stop;
  };

  /// Queue item type for build-stage handoff.
  using TableSliceQueue = folly::coro::BoundedQueue<Option<TableSliceFrame>>;

  /// Bundles one configured consumer with callback-lifetime ownership.
  struct SourceConsumer {
    consumer_configuration consumer_cfg;
    Box<RdKafka::KafkaConsumer> consumer;
  };

  /// Owns one subscribed source (consumer plus async queue wrapper).
  struct SubscriptionSource {
    Option<SourceConsumer> source_consumer;
    Option<Box<AsyncConsumerQueue>> queue;
    uint64_t observed_assignment_generation = 0;
    bool paused = false;
  };

  /// Owns mutable runtime state for source/build/emit stages.
  struct RuntimeState {
    // Holds exactly one element today; see the granularity note above.
    std::vector<SubscriptionSource> sources;
    std::shared_ptr<MessageQueue> message_queue;
    std::shared_ptr<TableSliceQueue> table_slice_queue;
    std::atomic<bool> message_queue_closed = false;
    std::atomic<size_t> live_fetchers = 0;
    std::atomic<bool> builder_running = false;
    std::atomic<bool> pipeline_stop_requested = false;
    std::mutex prefetch_budget_mutex;
    size_t in_flight_fetch_bytes = 0;
    size_t in_flight_avro_batches = 0;
    Notify prefetch_budget_notify;
    std::atomic<uint64_t> scheduled_messages = 0;
  };

  /// Tracks adaptive polling state while collecting one source batch.
  struct FetchPollState {
    duration base_poll_wait = default_fetch_wait_timeout;
    duration poll_wait = default_fetch_wait_timeout;
    size_t consecutive_empty_timeouts = 0;
    Option<std::chrono::steady_clock::time_point> batch_deadline;
  };

  /// Parses and validates the configured consumer start offset.
  auto resolve_start_offset(OpCtx& ctx) const -> Option<int64_t> {
    auto offset = int64_t{RdKafka::Topic::OFFSET_STORED};
    if (args_.offset and not parse_offset_value(*args_.offset, offset)) {
      diagnostic::error("invalid `offset` value")
        .primary(args_.offset->source)
        .note("must be `beginning`, `end`, `stored`, `<offset>`, or "
              "`-<offset>`")
        .emit(ctx);
      return None{};
    }
    return offset;
  }

  /// Creates one Kafka consumer with resolved options and callback ownership.
  auto make_source_consumer(OpCtx& ctx, record const& config,
                            ResolvedAwsIamAuth const& auth, int64_t offset)
    -> Task<Option<SourceConsumer>> {
    auto cfg = make_consumer_configuration(config, auth.options,
                                           auth.credentials, offset, ctx.dh());
    if (not cfg) {
      diagnostic::error("failed to create kafka configuration: {}", cfg.error())
        .emit(ctx);
      co_return None{};
    }
    auto source_cfg = std::move(*cfg);
    auto user_options
      = co_await evaluate_source_options(args_, auth.options.has_value(), ctx);
    if (not user_options) {
      co_return None{};
    }
    if (auth.options) {
      user_options->inner["sasl.mechanism"] = nova::String{"OAUTHBEARER"};
    }
    if (not configure_consumer(source_cfg, *user_options, ctx.dh())) {
      co_return None{};
    }
    TENZIR_ASSERT(source_cfg.conf);
    auto error = std::string{};
    auto* raw_consumer
      = RdKafka::KafkaConsumer::create(source_cfg.conf.get(), error);
    if (raw_consumer == nullptr) {
      diagnostic::error("failed to create kafka consumer: {}", error).emit(ctx);
      co_return None{};
    }
    auto source_consumer = SourceConsumer{
      .consumer_cfg = std::move(source_cfg),
      .consumer = Box<RdKafka::KafkaConsumer>::from_non_null(
        std::unique_ptr<RdKafka::KafkaConsumer>{raw_consumer}),
    };
    if (source_consumer.consumer_cfg.oauth_callback) {
      if (source_consumer.consumer_cfg.oauth_sasl_queue_enabled) {
        // Primary path: once the SASL queue was enabled on the configuration,
        // bind it to librdkafka's background queue so OAUTH refresh callbacks
        // progress independently from explicit `poll()` calls.
        auto* err
          = source_consumer.consumer->sasl_background_callbacks_enable();
        if (err == nullptr) {
          source_consumer.consumer_cfg.oauth_background_callbacks_active = true;
        } else {
          auto err_guard = std::unique_ptr<RdKafka::Error>{err};
          source_consumer.consumer_cfg.oauth_background_setup_note
            = fmt::format("sasl_background_callbacks_enable failed: {}",
                          err_guard->str());
          // Fallback: nothing else services the dedicated SASL queue once
          // background callbacks are unavailable, so forward it to the
          // consumer queue that the fetch loop drains continuously. The
          // consume calls then run the OAUTH refresh callback and the first
          // token can still be minted.
          auto* client = source_consumer.consumer->c_ptr();
          auto* sasl_queue
            = client != nullptr ? rd_kafka_queue_get_sasl(client) : nullptr;
          if (sasl_queue != nullptr) {
            if (auto* consumer_queue = rd_kafka_queue_get_consumer(client)) {
              rd_kafka_queue_forward(sasl_queue, consumer_queue);
              rd_kafka_queue_destroy(consumer_queue);
              source_consumer.consumer_cfg.oauth_background_setup_note
                += "; servicing OAUTH refresh callbacks via the consumer "
                   "queue";
            }
            rd_kafka_queue_destroy(sasl_queue);
          }
        }
      } else if (source_consumer.consumer_cfg.oauth_background_setup_note
                   .empty()) {
        source_consumer.consumer_cfg.oauth_background_setup_note
          = "sasl queue is disabled";
      }
    }
    co_return source_consumer;
  }

  /// Builds one source that lets librdkafka manage the topic subscription.
  auto make_subscription_source(OpCtx& ctx, ResolvedAwsIamAuth const& auth,
                                int64_t offset) -> Task<bool> {
    auto config = source_global_defaults();
    if (not config.contains("group.id")) {
      config["group.id"] = "tenzir";
    }
    apply_from_kafka_throughput_defaults(config);
    config["enable.auto.commit"] = "false";
    if (args_.exit) {
      config["enable.partition.eof"] = "true";
    }
    runtime_.sources.clear();
    eof_tracker_.clear();
    auto source_consumer
      = co_await make_source_consumer(ctx, config, auth, offset);
    if (not source_consumer) {
      co_return false;
    }
    auto subscribe_err = source_consumer->consumer->subscribe(
      std::vector<std::string>{args_.topic});
    if (subscribe_err != RdKafka::ERR_NO_ERROR) {
      diagnostic::error("failed to subscribe to topic `{}`: {}", args_.topic,
                        RdKafka::err2str(subscribe_err))
        .emit(ctx);
      co_return false;
    }
    auto* evb = ctx.io_executor()->getEventBase();
    auto queue = AsyncConsumerQueue::make(*evb, *source_consumer->consumer);
    if (queue.is_err()) {
      diagnostic::error("failed to create async consumer queue for topic "
                        "`{}`: {}",
                        args_.topic, std::move(queue).unwrap_err())
        .emit(ctx);
      co_return false;
    }
    auto source = SubscriptionSource{};
    source.source_consumer = std::move(*source_consumer);
    source.queue.emplace(std::move(queue).unwrap());
    runtime_.sources.emplace_back(std::move(source));
    co_return true;
  }

  /// Initializes per-run runtime queues, counters, and stage parameters.
  auto initialize_runtime_state() -> void {
    auto parsed_optimization
      = from_string<OptimizationMode>(args_._optimization);
    TENZIR_ASSERT(parsed_optimization);
    // Avro failures must be observed before any later offsets are committed.
    optimization_mode_ = args_.schema_registry ? OptimizationMode::ordered
                                               : *parsed_optimization;
    worker_batch_size_ = resolve_worker_batch_size();
    auto fetch_capacity = static_cast<uint32_t>(std::min<uint64_t>(
      args_._prefetch_batches, std::numeric_limits<uint32_t>::max()));
    TENZIR_ASSERT(fetch_capacity > 0);
    runtime_.message_queue = std::make_shared<MessageQueue>(fetch_capacity);
    runtime_.table_slice_queue
      = std::make_shared<TableSliceQueue>(fetch_capacity);
    runtime_.scheduled_messages.store(emitted_messages_);
    runtime_.message_queue_closed.store(false);
    runtime_.live_fetchers.store(runtime_.sources.size());
    runtime_.builder_running.store(true);
    runtime_.pipeline_stop_requested.store(false);
    {
      auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
      runtime_.in_flight_fetch_bytes = 0;
      runtime_.in_flight_avro_batches = 0;
    }
  }

  /// Computes the configured worker-side batch size.
  auto resolve_worker_batch_size() const -> size_t {
    auto batch_size = args_._worker_batch_size;
    if (batch_size == 0) {
      batch_size = args_.batch_size;
    }
    if (batch_size == 0) {
      batch_size = 1;
    }
    return static_cast<size_t>(batch_size);
  }

  /// Returns the next source-batch cap, honoring any `count=` limit.
  auto fetch_batch_size_limit() const -> size_t {
    auto limit = static_cast<uint64_t>(worker_batch_size_);
    if (args_.count) {
      auto scheduled
        = runtime_.scheduled_messages.load(std::memory_order_relaxed);
      if (scheduled >= args_.count->inner) {
        return 0;
      }
      auto remaining = args_.count->inner - scheduled;
      limit = std::min(limit, remaining);
    }
    if (limit == 0) {
      limit = 1;
    }
    return static_cast<size_t>(limit);
  }

  /// Attempts to reserve one output-message slot under `count=` backpressure.
  auto try_reserve_message_slot() const -> bool {
    if (not args_.count) {
      runtime_.scheduled_messages.fetch_add(1, std::memory_order_relaxed);
      return true;
    }
    auto limit = args_.count->inner;
    auto scheduled
      = runtime_.scheduled_messages.load(std::memory_order_relaxed);
    while (scheduled < limit) {
      if (runtime_.scheduled_messages.compare_exchange_weak(
            scheduled, scheduled + 1, std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }

  /// Requests all pipeline stages to stop and wakes budget waiters.
  auto request_pipeline_stop() const -> void {
    if (runtime_.pipeline_stop_requested.exchange(true)) {
      return;
    }
    for (auto& source : runtime_.sources) {
      if (source.queue and not args_.schema_registry) {
        (*source.queue)->request_stop();
      }
    }
    runtime_.prefetch_budget_notify.notify_one();
  }

  /// Returns whether any pipeline stage requested shutdown.
  auto is_pipeline_stopping() const -> bool {
    return runtime_.pipeline_stop_requested.load();
  }

  /// Waits until enough byte budget is available for one queued source batch.
  auto acquire_prefetch_budget(size_t bytes) const -> Task<bool> {
    if (bytes == 0) {
      co_return true;
    }
    while (not is_pipeline_stopping()) {
      if (try_acquire_prefetch_budget(bytes)) {
        co_return true;
      }
      co_await runtime_.prefetch_budget_notify.wait();
    }
    co_return false;
  }

  auto try_acquire_prefetch_budget(size_t bytes) const -> bool {
    auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
    if (args_.schema_registry
        and runtime_.in_flight_avro_batches >= args_._prefetch_batches) {
      return false;
    }
    // Allow one oversized batch when no other batch is tracked.
    if (runtime_.in_flight_fetch_bytes == 0
        or (bytes <= args_._prefetch_bytes
            and runtime_.in_flight_fetch_bytes
                  <= args_._prefetch_bytes - bytes)) {
      runtime_.in_flight_fetch_bytes += bytes;
      if (args_.schema_registry) {
        ++runtime_.in_flight_avro_batches;
      }
      return true;
    }
    return false;
  }

  /// Releases budget after processing, including Avro delivery and commit.
  auto release_prefetch_budget(size_t bytes) const noexcept -> void {
    if (bytes == 0 and not args_.schema_registry) {
      return;
    }
    {
      auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
      if (args_.schema_registry) {
        TENZIR_ASSERT(runtime_.in_flight_avro_batches > 0);
        --runtime_.in_flight_avro_batches;
      }
      if (bytes >= runtime_.in_flight_fetch_bytes) {
        runtime_.in_flight_fetch_bytes = 0;
      } else {
        runtime_.in_flight_fetch_bytes -= bytes;
      }
    }
    runtime_.prefetch_budget_notify.notify_one();
  }

  /// Enqueues the shutdown sentinel for the builder.
  auto close_message_queue() const -> Task<void> {
    if (not runtime_.message_queue) {
      co_return;
    }
    auto expected = false;
    if (not runtime_.message_queue_closed.compare_exchange_strong(expected,
                                                                  true)) {
      co_return;
    }
    co_await runtime_.message_queue->enqueue(None{});
  }

  /// Describes a consumer error delivered in place of a message.
  static auto kafka_error_message(AsyncConsumerQueue::Message const& message)
    -> std::string {
    if (message.err() == RD_KAFKA_RESP_ERR__MAX_POLL_EXCEEDED) {
      // librdkafka has already left the group, so the partitions this member
      // held go to another member and its pending offsets can never commit.
      return fmt::format("Kafka consumer left its group because it did not "
                         "poll within `max.poll.interval.ms`: `{}`",
                         message.errstr());
    }
    return fmt::format("unexpected kafka error: `{}`", message.errstr());
  }

  /// Converts polled Kafka messages into one source payload batch.
  auto
  to_fetched_batch(std::vector<AsyncConsumerQueue::Message> fetched_messages,
                   Option<ObservedAssignmentChange> assignment_change) const
    -> Option<MessageBatch> {
    auto batch = MessageBatch{};
    batch.assignment_change = assignment_change;
    batch.messages.reserve(fetched_messages.size());
    auto reached_count = false;
    for (auto& message : fetched_messages) {
      switch (message.err()) {
        case RD_KAFKA_RESP_ERR_NO_ERROR: {
          if (not try_reserve_message_slot()) {
            reached_count = true;
            break;
          }
          batch.payload_bytes += message.len();
          batch.messages.push_back(std::move(message));
          break;
        }
        case RD_KAFKA_RESP_ERR__PARTITION_EOF: {
          if (args_.exit) {
            batch.eof_partitions.push_back(
              TopicPartition{message.topic(), message.partition()});
          }
          break;
        }
        default: {
          batch.fatal_error = kafka_error_message(message);
          request_pipeline_stop();
          break;
        }
      }
      if (batch.fatal_error) {
        break;
      }
      if (reached_count) {
        break;
      }
    }
    batch.reached_count = reached_count;
    if (batch.messages.empty() and batch.eof_partitions.empty()
        and not batch.fatal_error and not batch.assignment_change
        and not batch.reached_count) {
      return None{};
    }
    return batch;
  }

  /// Returns the assignment generation the consumer is on right now.
  auto current_assignment_generation() const -> Option<uint64_t> {
    if (runtime_.sources.empty() or not runtime_.sources[0].source_consumer) {
      return None{};
    }
    auto const& generation
      = runtime_.sources[0].source_consumer->consumer_cfg.assignment_generation;
    if (not generation) {
      return None{};
    }
    return generation->load(std::memory_order_acquire);
  }

  /// Returns the generation that the most recent revoke produced, or 0.
  auto last_revoke_generation() const -> uint64_t {
    if (runtime_.sources.empty() or not runtime_.sources[0].source_consumer) {
      return 0;
    }
    auto const& revoke
      = runtime_.sources[0].source_consumer->consumer_cfg.revoke_generation;
    return revoke ? revoke->load(std::memory_order_acquire) : 0;
  }

  /// Returns the rebalance event that changed the source assignment, if any.
  ///
  /// Tracked for every subscription, not just `exit=true` ones: a rebalance
  /// also decides which uncommitted offsets are still this member's to commit.
  auto take_assignment_change(SubscriptionSource& source) const
    -> Option<ObservedAssignmentChange> {
    if (not source.source_consumer) {
      return None{};
    }
    auto const& cfg = source.source_consumer->consumer_cfg;
    auto const& generation = cfg.assignment_generation;
    if (not generation or not cfg.last_assignment_change) {
      return None{};
    }
    auto current = generation->load(std::memory_order_acquire);
    if (current == source.observed_assignment_generation) {
      return None{};
    }
    source.observed_assignment_generation = current;
    // The acquire above pairs with the release in the rebalance callback, so
    // the kind belonging to this generation is visible here. The generation
    // travels with it, because the event outlives the assignment it describes.
    return ObservedAssignmentChange{
      .kind = cfg.last_assignment_change->load(std::memory_order_relaxed),
      .generation = current,
    };
  }

  /// Returns true without consuming a pending assignment-change notification.
  auto has_assignment_change(SubscriptionSource const& source) const -> bool {
    if (not source.source_consumer) {
      return false;
    }
    auto const& generation
      = source.source_consumer->consumer_cfg.assignment_generation;
    if (not generation) {
      return false;
    }
    auto current = generation->load(std::memory_order_acquire);
    return current != source.observed_assignment_generation;
  }

  /// Collects one source poll window with adaptive timeout/backoff behavior.
  auto collect_fetch_window(AsyncConsumerQueue& queue, size_t max_messages,
                            SubscriptionSource const& source) const
    -> Task<std::vector<AsyncConsumerQueue::Message>> {
    auto pending_messages = std::vector<AsyncConsumerQueue::Message>{};
    pending_messages.reserve(max_messages);
    auto min_wait = std::chrono::duration_cast<duration>(1ms);
    auto state = FetchPollState{};
    state.base_poll_wait = std::max(args_._fetch_wait_timeout, min_wait);
    state.poll_wait = state.base_poll_wait;
    // Allow backoff to grow up to the batch flush horizon, so partial batches
    // do not spin in short timeout polls while waiting for additional records.
    auto poll_wait_cap = std::max(
      state.base_poll_wait,
      std::max(args_._batch_timeout,
               std::chrono::duration_cast<duration>(fetch_wait_backoff_floor)));
    while (pending_messages.size() < max_messages
           and not is_pipeline_stopping()) {
      auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(
        state.poll_wait);
      if (not pending_messages.empty()) {
        TENZIR_ASSERT(state.batch_deadline);
        auto now = std::chrono::steady_clock::now();
        if (now >= *state.batch_deadline) {
          break;
        }
        auto remaining = *state.batch_deadline - now;
        wait = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::min<std::chrono::steady_clock::duration>(remaining,
                                                        state.poll_wait));
        if (wait <= 0ms) {
          wait = 1ms;
        }
      }
      auto batch = co_await queue.next_batch(
        max_messages - pending_messages.size(), wait);
      // `next_batch` does not suspend while messages are available. Explicitly
      // reschedule afterwards so one source cannot monopolize an executor
      // thread and prevent other Kafka sources from ever starting.
      co_await folly::coro::co_reschedule_on_current_executor;
      if (batch.messages.empty()) {
        if (batch.timed_out) {
          ++state.consecutive_empty_timeouts;
          // Once we already have some data in the current source window, back
          // off on every timeout and keep waiting until the flush deadline.
          auto should_backoff
            = not pending_messages.empty()
              or state.consecutive_empty_timeouts >= fetch_wait_backoff_after;
          if (should_backoff) {
            state.poll_wait = std::min(poll_wait_cap, state.poll_wait * 2);
          }
          if (not pending_messages.empty()) {
            TENZIR_ASSERT(state.batch_deadline);
            if (std::chrono::steady_clock::now() < *state.batch_deadline) {
              continue;
            }
            break;
          }
          if (has_assignment_change(source)) {
            break;
          }
          continue;
        }
        break;
      }
      state.consecutive_empty_timeouts = 0;
      state.poll_wait = state.base_poll_wait;
      pending_messages.append_range(batch.messages | std::views::as_rvalue);
      if (not state.batch_deadline) {
        state.batch_deadline = std::chrono::steady_clock::now()
                               + std::max(args_._batch_timeout, min_wait);
      }
    }
    co_return pending_messages;
  }

  auto set_consumer_paused(SubscriptionSource& source, bool paused) const
    -> Option<std::string> {
    auto& consumer = *source.source_consumer->consumer;
    auto& config = source.source_consumer->consumer_cfg;
    auto partitions = std::vector<RdKafka::TopicPartition*>{};
    auto cleanup = tenzir::detail::scope_guard{[&]() noexcept {
      RdKafka::TopicPartition::destroy(partitions);
    }};
    // The rebalance callback pauses partitions it assigns while the flag is
    // set. Only this source polls the consumer, so the callback cannot run
    // concurrently today; the lock keeps the flag and the assignment it covers
    // consistent should that ever change.
    auto guard = std::unique_lock<std::mutex>{};
    if (config.assignment_mutex) {
      guard = std::unique_lock{*config.assignment_mutex};
    }
    if (config.pause_requested) {
      config.pause_requested->store(paused, std::memory_order_relaxed);
    }
    auto error = consumer.assignment(partitions);
    if (error == RdKafka::ERR_NO_ERROR and not partitions.empty()) {
      error = paused ? consumer.pause(partitions) : consumer.resume(partitions);
      if (error == RdKafka::ERR_NO_ERROR) {
        for (auto* partition : partitions) {
          if (partition->err() != RdKafka::ERR_NO_ERROR) {
            error = partition->err();
            break;
          }
        }
      }
    }
    if (error != RdKafka::ERR_NO_ERROR) {
      return fmt::format("failed to {} Kafka partitions: {}",
                         paused ? "pause" : "resume", RdKafka::err2str(error));
    }
    source.paused = paused;
    return None{};
  }

  /// Service group callbacks without collecting more data under backpressure.
  ///
  /// Data is fatal: the pause discards what librdkafka fetched before it, and
  /// the rebalance callback pauses partitions that it assigns meanwhile, so
  /// data only arrives if pausing failed. A change of the assignment is fatal
  /// unless `allow_rebalance` is set, because decoded Avro batches are only
  /// valid for the assignment that produced them. Otherwise, the rebalance
  /// surfaces through the next fetch window as usual.
  auto poll_paused(SubscriptionSource& source,
                   std::vector<TopicPartition>& eof_partitions,
                   std::chrono::milliseconds wait = 100ms,
                   bool allow_rebalance = false) const
    -> Task<Option<std::string>> {
    co_await folly::coro::co_safe_point;
    auto& generation
      = *source.source_consumer->consumer_cfg.assignment_generation;
    auto before = generation.load(std::memory_order_acquire);
    auto pause_error = set_consumer_paused(source, true);
    auto polled = co_await (*source.queue)->next_batch(1, wait);
    co_await folly::coro::co_reschedule_on_current_executor;
    if (not allow_rebalance
        and generation.load(std::memory_order_acquire) != before) {
      co_return "Kafka assignment changed while resolving Avro schemas";
    }
    for (auto& message : polled.messages) {
      if (message.err() == RD_KAFKA_RESP_ERR__PARTITION_EOF) {
        if (args_.exit) {
          auto partition = TopicPartition{message.topic(), message.partition()};
          if (std::ranges::find(eof_partitions, partition)
              == eof_partitions.end()) {
            eof_partitions.push_back(std::move(partition));
          }
        }
        continue;
      }
      if (message.err() != RD_KAFKA_RESP_ERR_NO_ERROR) {
        co_return kafka_error_message(message);
      }
      // A newly assigned partition may deliver data if pausing it failed.
      // Stop instead of committing offsets past data never delivered.
      co_return "received Kafka data while partitions were paused";
    }
    co_return pause_error;
  }

  /// How long the fetcher waits for capacity before it pauses and polls.
  ///
  /// Pausing discards the data that librdkafka prefetched for the paused
  /// partitions, which it fetches again after resuming. Under sustained
  /// backpressure, capacity often frees up within moments, and pausing on
  /// every such wait would fetch most data several times. The grace period
  /// stays well within `max.poll.interval.ms`, so that the consumer still
  /// polls in time.
  auto pause_grace(SubscriptionSource const& source) const
    -> std::chrono::milliseconds {
    auto interval = std::chrono::milliseconds{300'000};
    auto const& conf = source.source_consumer->consumer_cfg.conf;
    auto value = std::string{};
    if (conf
        and conf->get("max.poll.interval.ms", value)
              == RdKafka::Conf::CONF_OK) {
      auto ms = int64_t{0};
      auto const* end = value.data() + value.size();
      if (auto [ptr, ec] = std::from_chars(value.data(), end, ms);
          ec == std::errc{} and ptr == end and ms > 0) {
        interval = std::chrono::milliseconds{ms};
      }
    }
    return std::min(std::chrono::milliseconds{1'000}, interval / 4);
  }

  /// Waits a moment for budget or queue space to free up.
  ///
  /// Until `grace_deadline`, this only sleeps briefly. After it, the wait
  /// pauses the assignment and polls, see `poll_paused`.
  auto wait_for_capacity(SubscriptionSource& source,
                         std::chrono::steady_clock::time_point grace_deadline,
                         std::vector<TopicPartition>& eof_partitions,
                         bool allow_rebalance) const
    -> Task<Option<std::string>> {
    // A stopped queue returns from polls right away, which would spin while
    // a batch that carries an error waits for downstream to deliver it.
    if (std::chrono::steady_clock::now() < grace_deadline
        or (*source.queue)->is_stopped()) {
      co_await folly::coro::sleep(5ms);
      co_return None{};
    }
    co_return co_await poll_paused(source, eof_partitions, 100ms,
                                   allow_rebalance);
  }

  /// Enqueues one source batch while honoring prefetch-byte budget.
  ///
  /// With a `paused_source`, waiting for budget or queue space pauses the
  /// assignment and keeps polling, so that the consumer stays in its group
  /// for as long as downstream backpressure lasts. Waits shorter than
  /// `pause_grace` do neither, see there. See `poll_paused` for
  /// `allow_rebalance`.
  auto enqueue_fetched_batch(MessageBatch fetched,
                             SubscriptionSource* paused_source = nullptr,
                             bool allow_rebalance = false) const -> Task<bool> {
    read_bytes_counter_.add(static_cast<uint64_t>(fetched.payload_bytes));
    auto const grace_deadline
      = paused_source
          ? std::chrono::steady_clock::now() + pause_grace(*paused_source)
          : std::chrono::steady_clock::time_point{};
    auto reserved_bytes = fetched.payload_bytes;
    if (reserved_bytes > 0 or args_.schema_registry) {
      auto acquired = false;
      if (paused_source) {
        while (not is_pipeline_stopping() or fetched.fatal_error) {
          if (try_acquire_prefetch_budget(reserved_bytes)) {
            acquired = true;
            break;
          }
          if (auto error = co_await wait_for_capacity(
                *paused_source, grace_deadline, fetched.eof_partitions,
                allow_rebalance)) {
            fetched.fatal_error = std::move(error);
          }
        }
      } else {
        acquired = co_await acquire_prefetch_budget(reserved_bytes);
      }
      if (not acquired) {
        co_return false;
      }
      if (is_pipeline_stopping() and not fetched.fatal_error) {
        release_prefetch_budget(reserved_bytes);
        co_return false;
      }
    }
    auto release_budget = tenzir::detail::scope_guard{
      [this, reserved_bytes]() noexcept {
        release_prefetch_budget(reserved_bytes);
      },
    };
    auto has_fatal = fetched.fatal_error.has_value();
    auto reached_count = fetched.reached_count;
    if (paused_source) {
      while (not runtime_.message_queue->try_enqueue(std::move(fetched))) {
        if (auto error = co_await wait_for_capacity(
              *paused_source, grace_deadline, fetched.eof_partitions,
              allow_rebalance)) {
          fetched.fatal_error = std::move(error);
          has_fatal = true;
        }
        if (is_pipeline_stopping() and not fetched.fatal_error) {
          co_return false;
        }
      }
    } else {
      co_await runtime_.message_queue->enqueue(std::move(fetched));
    }
    release_budget.disable();
    if (has_fatal or reached_count) {
      request_pipeline_stop();
      co_return false;
    }
    co_return not is_pipeline_stopping();
  }

  /// Resolves schemas on its own task; the fetcher keeps polling while paused.
  auto resolve_avro_loop(Box<AvroRegistry> registry,
                         std::shared_ptr<AvroQueues> queues) const
    -> Task<void> {
    auto parent = co_await folly::coro::co_current_cancellation_token;
    auto token
      = folly::cancellation_token_merge(parent, queues->stop.getToken());
    try {
      co_await folly::coro::co_withCancellation(
        token, resolve_avro_batches(std::move(registry), queues));
    } catch (folly::OperationCancelled const&) {
      if (parent.isCancellationRequested()) {
        throw;
      }
    }
  }

  auto resolve_avro_batches(Box<AvroRegistry> registry,
                            std::shared_ptr<AvroQueues> queues) const
    -> Task<void> {
    while (auto fetched = co_await queues->requests.dequeue()) {
      if (not fetched->fatal_error) {
        auto prepare = [&]() -> Task<Result<void, std::string>> {
          for (auto& message : fetched->messages) {
            if (message.is_tombstone()) {
              fetched->avro_decoders.emplace_back(None{});
              fetched->avro_payload_offsets.push_back(0);
              continue;
            }
            CO_TRY(auto payload, message.payload());
            CO_TRY(auto header, message.last_header("__value_schema_id"));
            CO_TRY(auto envelope, avro_envelope(payload, header));
            CO_TRY(auto decoder,
                   co_await registry->resolve(envelope.schema_path));
            fetched->avro_decoders.emplace_back(std::move(decoder));
            fetched->avro_payload_offsets.push_back(envelope.payload_offset);
          }
          co_return {};
        };
        auto prepared = co_await prepare();
        if (not prepared) {
          auto const& message
            = fetched->messages[fetched->avro_decoders.size()];
          fetched->fatal_error
            = fmt::format("failed to resolve Avro schema in topic {} "
                          "partition {} at offset {}: {}",
                          message.topic(), message.partition(),
                          message.offset(), std::move(prepared).unwrap_err());
        }
      }
      co_await queues->replies.enqueue(std::move(*fetched));
    }
  }

  /// Polls one subscribed source and hands message batches to the build stage.
  auto fetch_loop(size_t source_index,
                  std::shared_ptr<AvroQueues> avro_queues) const -> Task<void> {
    auto retire = tenzir::detail::scope_guard{[this]() noexcept {
      runtime_.live_fetchers.fetch_sub(1);
    }};
    auto finish_fetcher = [this, &retire]() -> Task<void> {
      if (runtime_.live_fetchers.load() == 1) {
        co_await close_message_queue();
      }
      retire.trigger();
      co_return;
    };
    if (not runtime_.message_queue or source_index >= runtime_.sources.size()) {
      co_await finish_fetcher();
      co_return;
    }
    auto& source = runtime_.sources[source_index];
    if (not source.queue) {
      co_await finish_fetcher();
      co_return;
    }
    try {
      while (not is_pipeline_stopping()) {
        auto max_messages = fetch_batch_size_limit();
        if (max_messages == 0) {
          request_pipeline_stop();
          break;
        }
        auto generation_before
          = source.source_consumer->consumer_cfg.assignment_generation->load(
            std::memory_order_acquire);
        auto pending_messages
          = co_await collect_fetch_window(**source.queue, max_messages, source);
        if (pending_messages.empty() and is_pipeline_stopping()) {
          break;
        }
        auto assignment_change = take_assignment_change(source);
        if (pending_messages.empty() and not assignment_change) {
          continue;
        }
        auto fetched
          = to_fetched_batch(std::move(pending_messages), assignment_change);
        if (not fetched) {
          continue;
        }
        fetched->fetch_generation = generation_before;
        if (avro_queues) {
          auto generation
            = source.source_consumer->consumer_cfg.assignment_generation->load(
              std::memory_order_acquire);
          fetched->assignment_generation = generation;
          // The first assignment is expected during the initial poll. Any
          // additional change can invalidate records already in this window.
          if (generation_before != generation
              and (generation_before != 0 or generation > 1)) {
            fetched->fatal_error
              = "Kafka assignment changed while collecting an Avro batch";
          }
        }
        auto resume = tenzir::detail::scope_guard{[&]() noexcept {
          if (avro_queues or source.paused) {
            std::ignore = set_consumer_paused(source, false);
          }
        }};
        if (avro_queues and not fetched->fatal_error) {
          auto polling_error = set_consumer_paused(source, true);
          if (not polling_error) {
            co_await avro_queues->requests.enqueue(std::move(*fetched));
            auto eof_partitions = std::vector<TopicPartition>{};
            auto token = co_await folly::coro::co_current_cancellation_token;
            while (true) {
              try {
                fetched
                  = co_await avro_queues->replies.co_try_dequeue_for(100ms);
                break;
              } catch (folly::OperationCancelled const&) {
                if (token.isCancellationRequested()) {
                  throw;
                }
              }
              if (is_pipeline_stopping()) {
                avro_queues->stop.requestCancellation();
                fetched.reset();
                break;
              }
              if (auto error
                  = co_await poll_paused(source, eof_partitions, 0ms)) {
                polling_error = std::move(error);
              }
            }
            if (not fetched) {
              break;
            }
            fetched->eof_partitions.append_range(eof_partitions
                                                 | std::views::as_rvalue);
          }
          if (polling_error) {
            fetched->fatal_error = std::move(polling_error);
          }
        }
        auto keep_fetching = co_await enqueue_fetched_batch(
          std::move(*fetched), &source, not avro_queues);
        if (keep_fetching and (avro_queues or source.paused)) {
          auto error = set_consumer_paused(source, false);
          resume.disable();
          if (error) {
            auto failed = MessageBatch{};
            failed.fatal_error = std::move(error);
            std::ignore = co_await enqueue_fetched_batch(
              std::move(failed), &source, not avro_queues);
            break;
          }
        }
        if (not keep_fetching) {
          break;
        }
      }
    } catch (folly::OperationCancelled const&) {
      request_pipeline_stop();
    }
    if (avro_queues) {
      avro_queues->stop.requestCancellation();
      runtime_.message_queue_closed.store(true);
      auto sentinel_sent = false;
      // Reaching count or EOF stops fetching, not group maintenance. Keep
      // polling until every accepted frame has been delivered and committed.
      auto eof_partitions = std::vector<TopicPartition>{};
      while (true) {
        if (not sentinel_sent) {
          sentinel_sent = runtime_.message_queue->try_enqueue(None{});
        }
        auto drained = false;
        {
          auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
          drained = runtime_.in_flight_avro_batches == 0
                    and not runtime_.builder_running.load();
        }
        if (drained) {
          break;
        }
        if (auto error = co_await poll_paused(source, eof_partitions)) {
          auto frame = TableSliceFrame{};
          frame.fatal_error = std::move(error);
          co_await runtime_.table_slice_queue->enqueue(std::move(frame));
          break;
        }
      }
    }
    co_await finish_fetcher();
    if (avro_queues) {
      co_await runtime_.table_slice_queue->enqueue(None{});
    }
  }

  /// Runs one CPU-stage worker that builds slices from source batches.
  auto build_loop() const -> Task<void> {
    if (not runtime_.message_queue or not runtime_.table_slice_queue) {
      runtime_.builder_running.store(false);
      co_return;
    }
    auto diag_handler = BufferingDiagnosticHandler{};
    auto* builder_ptr = static_cast<multi_series_builder*>(nullptr);
    auto standalone_builder = Option<multi_series_builder>{};
    auto builder_opts = multi_series_builder::options{};
    builder_opts.settings.ordered
      = optimization_mode_ == OptimizationMode::ordered;
    builder_opts.settings.raw = not args_._infer_types;
    auto parser = Option<json::ndjson_parser>{};
    if (args_._json) {
      parser.emplace("json", diag_handler, builder_opts);
      builder_ptr = &parser->builder;
    } else {
      auto opts = builder_opts;
      opts.settings.default_schema_name = "tenzir.kafka";
      standalone_builder.emplace(std::move(opts), diag_handler);
      builder_ptr = &*standalone_builder;
    }
    // Reusable padded buffer for the JSON path: avoids a per-message
    // malloc/memcpy/free by growing to the high-water mark and reusing
    // the allocation across messages.
    auto padded_buf = std::vector<char>{};
    auto ct = co_await folly::coro::co_current_cancellation_token;
    try {
      while (true) {
        auto next = Option<MessageBatch>{};
        auto timed_out = false;
        try {
          next = co_await runtime_.message_queue->co_try_dequeue_for(
            std::chrono::duration_cast<folly::Duration>(
              builder_opts.settings.timeout));
        } catch (folly::OperationCancelled const&) {
          if (ct.isCancellationRequested()) {
            throw;
          }
          // Dequeue timed out — flush ready builder events and keep waiting.
          // Note: co_await is not permitted inside a catch handler, so we set
          // a flag and handle the flush after the try/catch block.
          timed_out = true;
        }
        if (timed_out) {
          auto ready = builder_ptr->yield_ready_as_table_slice();
          if (not ready.slices.empty() or not diag_handler.empty()) {
            auto flush_frame = TableSliceFrame{};
            flush_frame.slices = std::move(ready.slices);
            if (not diag_handler.empty()) {
              flush_frame.diagnostics = diag_handler.drain();
            }
            co_await runtime_.table_slice_queue->enqueue(
              std::move(flush_frame));
          }
          continue;
        }
        if (not next) {
          break;
        }
        auto fetched = std::move(*next);
        auto release_budget = tenzir::detail::scope_guard{
          [this, bytes = fetched.payload_bytes]() noexcept {
            release_prefetch_budget(bytes);
          },
        };
        auto flush = optimization_mode_ == OptimizationMode::ordered;
        auto frame
          = args_.schema_registry ? build_avro_slice(fetched)
            : args_._json
              ? build_table_slice(
                  fetched, parser->builder, flush,
                  [&](std::span<const std::byte> payload) {
                    auto const needed
                      = payload.size() + simdjson::SIMDJSON_PADDING;
                    if (padded_buf.size() < needed) {
                      padded_buf.resize(needed);
                    }
                    std::memcpy(padded_buf.data(),
                                reinterpret_cast<char const*>(payload.data()),
                                payload.size());
                    auto padded_view = simdjson::padded_string_view{
                      padded_buf.data(), payload.size(), padded_buf.size()};
                    parser->parse(padded_view);
                  })
              : build_table_slice(
                  fetched, *standalone_builder, flush,
                  [&](std::span<const std::byte> payload) {
                    auto const* chars
                      = reinterpret_cast<char const*>(payload.data());
                    auto sv = std::string_view{chars, payload.size()};
                    standalone_builder->record().field("message").data(
                      std::string{sv});
                  });
        // Attach buffered diagnostics to the frame.
        if (not diag_handler.empty()) {
          frame.diagnostics = diag_handler.drain();
        }
        if (args_.schema_registry) {
          frame.reserved_bytes = fetched.payload_bytes;
        } else {
          release_budget.trigger();
        }
        co_await runtime_.table_slice_queue->enqueue(std::move(frame));
        if (args_.schema_registry) {
          release_budget.disable();
        }
      }
      // Flush remaining data from the builder.
      auto final_slices = builder_ptr->finalize_as_table_slice();
      if (not final_slices.empty()) {
        auto frame = TableSliceFrame{};
        frame.slices = std::move(final_slices);
        co_await runtime_.table_slice_queue->enqueue(std::move(frame));
      }
    } catch (folly::OperationCancelled const&) {
      request_pipeline_stop();
    }
    runtime_.builder_running.store(false);
    if (not args_.schema_registry and runtime_.table_slice_queue) {
      co_await runtime_.table_slice_queue->enqueue(None{});
    }
  }

  /// Drops pending offsets fetched before the most recent revoke.
  ///
  /// Returns the generation of that revoke. Commits run this too, because a
  /// checkpoint or the end of the stream can commit without a new batch.
  auto drop_stale_pending_offsets() -> uint64_t {
    auto const revoked = last_revoke_generation();
    if (pending_fetch_generation_ and *pending_fetch_generation_ < revoked) {
      pending_commit_offsets_.clear();
      pending_fetch_generation_.reset();
    }
    return revoked;
  }

  /// Moves per-partition offsets from one emitted batch into commit state.
  ///
  /// Offsets fetched before the most recent revoke are dropped, also when the
  /// partition came back since: another member may have owned it in between
  /// and committed further, and committing these would move the group's
  /// position backwards. Their messages get reprocessed instead.
  auto record_pending_offsets(TopicPartitionOffsets const& offsets,
                              uint64_t fetch_generation) -> void {
    auto const revoked = drop_stale_pending_offsets();
    if (fetch_generation < revoked) {
      // Routine after a rebalance, so this is not worth a diagnostic.
      TENZIR_VERBOSE("from_kafka: dropped offsets of a batch fetched before "
                     "the latest revoke");
      return;
    }
    for (auto const& [partition, offset] : offsets) {
      pending_commit_offsets_[partition] = offset + 1;
    }
    if (not pending_fetch_generation_) {
      pending_fetch_generation_ = fetch_generation;
    }
  }

  /// Reads the set of partitions the consumer owns right now.
  ///
  /// Returns `None` when there is no consumer to ask or librdkafka refused to
  /// answer, which callers must distinguish from an empty assignment.
  auto query_assigned_partitions(diagnostic_handler* dh) const
    -> Option<TopicPartitionSet> {
    if (runtime_.sources.empty() or not runtime_.sources[0].source_consumer) {
      return None{};
    }
    auto partitions = std::vector<RdKafka::TopicPartition*>{};
    auto err
      = runtime_.sources[0].source_consumer->consumer->assignment(partitions);
    auto guard = tenzir::detail::scope_guard{[&]() noexcept {
      RdKafka::TopicPartition::destroy(partitions);
    }};
    if (err != RdKafka::ERR_NO_ERROR) {
      if (dh) {
        diagnostic::warning("from_kafka: failed to get current assignment: {}",
                            RdKafka::err2str(err))
          .emit(*dh);
      }
      return None{};
    }
    auto assigned = TopicPartitionSet{};
    for (auto* partition : partitions) {
      if (partition == nullptr or partition->partition() < 0) {
        continue;
      }
      // A regex subscription spans topics, so only an exact subscription can
      // rule a partition out by name.
      if (not is_topic_regex(args_.topic)
          and partition->topic() != args_.topic) {
        continue;
      }
      assigned.insert(
        TopicPartition{partition->topic(), partition->partition()});
    }
    return assigned;
  }

  /// Re-reads the consumer's assignment and acts on what it now owns.
  ///
  /// `why` says how far the result may be trusted: a revoke leaves the
  /// consumer without partitions until the matching assign arrives, and under
  /// the eager rebalance protocol that means without *any* partitions, so
  /// concluding the run from it would truncate the stream.
  auto refresh_assigned_partitions(diagnostic_handler& dh,
                                   AssignmentRefresh why) -> void {
    auto queried = query_assigned_partitions(&dh);
    if (not queried) {
      return;
    }
    auto assigned = std::move(*queried);
    if (why == AssignmentRefresh::assigned) {
      drop_offsets_of_lost_partitions(assigned);
    }
    if (not args_.exit or is_topic_regex(args_.topic)) {
      return;
    }
    auto finished = false;
    switch (why) {
      case AssignmentRefresh::assigned:
        finished = eof_tracker_.assign(std::move(assigned));
        break;
      case AssignmentRefresh::revoked:
        eof_tracker_.revoke(std::move(assigned));
        break;
      case AssignmentRefresh::stale:
        finished = eof_tracker_.resync(std::move(assigned));
        break;
    }
    if (finished) {
      request_eof_exit();
    }
  }

  /// Forgets the uncommitted offsets of partitions this member no longer owns.
  ///
  /// Only the owner of a partition may commit its offset, so an offset left
  /// over from a previous assignment can never be stored — it would just fail
  /// every commit it joins. The member that took the partition over resumes
  /// from the group's committed offset and commits its own progress, so those
  /// messages are reprocessed rather than lost.
  auto drop_offsets_of_lost_partitions(TopicPartitionSet const& assigned)
    -> void {
    auto dropped = size_t{0};
    for (auto it = pending_commit_offsets_.begin();
         it != pending_commit_offsets_.end();) {
      if (assigned.contains(it->first)) {
        ++it;
        continue;
      }
      it = pending_commit_offsets_.erase(it);
      ++dropped;
    }
    if (dropped > 0) {
      // Routine during a rebalance, so this is not worth a diagnostic.
      TENZIR_VERBOSE("from_kafka: dropped uncommitted offsets for {} partition "
                     "(s) that left this consumer",
                     dropped);
    }
  }

  /// Tracks partition EOF notifications and marks the source done if complete.
  auto mark_partition_eof(TopicPartition const& partition) -> void {
    if (not args_.exit) {
      return;
    }
    if (eof_tracker_.mark_eof(partition)) {
      request_eof_exit();
    }
  }

  /// Winds the run down after every assigned partition reached its end.
  auto request_eof_exit() -> void {
    // Don't set done_ here; let the pipeline drain so the build_loop
    // can finalize and flush any buffered data from the builder.
    request_pipeline_stop();
  }

  FromKafkaArgs args_;
  OptimizationMode optimization_mode_ = OptimizationMode::ordered;
  size_t worker_batch_size_ = 1;
  mutable RuntimeState runtime_;
  // Number of records emitted so far; used for `count=` resumption.
  size_t emitted_messages_ = 0;
  // Invariant: committed offsets are stored as "next offset to consume".
  TopicPartitionOffsets pending_commit_offsets_;
  // Runtime-only: generations belong to one consumer instance, not snapshots.
  Option<uint64_t> pending_commit_generation_;
  // The fetch generation of the oldest offset in `pending_commit_offsets_`.
  Option<uint64_t> pending_fetch_generation_;
  // Set once the group membership was closed; commits are impossible after.
  bool consumer_closed_ = false;
  // Decides when every partition this instance owns reached its end. Only
  // maintained for `exit=true`, and refreshed lazily: on a rebalance, and when
  // an EOF for a partition outside the known assignment arrives.
  EofTracker eof_tracker_;
  mutable MetricsCounter read_bytes_counter_;
  mutable MetricsCounter read_events_counter_;
  bool done_ = false;
};

class FromKafkaEvents final : public Operator<void, nova::Events> {
public:
  explicit FromKafkaEvents(FromKafkaArgs args) : args_{std::move(args)} {
  }
  FromKafkaEvents(FromKafkaEvents&& other) noexcept
    : args_{std::move(other.args_)},
      optimization_mode_{other.optimization_mode_},
      worker_batch_size_{other.worker_batch_size_},
      emitted_messages_{other.emitted_messages_},
      pending_commit_offsets_{std::move(other.pending_commit_offsets_)},
      pending_commit_generation_{other.pending_commit_generation_},
      pending_fetch_generation_{other.pending_fetch_generation_},
      consumer_closed_{other.consumer_closed_},
      eof_tracker_{std::move(other.eof_tracker_)},
      connected_options_{std::move(other.connected_options_)},
      commit_offsets_{other.commit_offsets_},
      done_{other.done_} {
    runtime_.sources = std::move(other.runtime_.sources);
    runtime_.message_queue = std::move(other.runtime_.message_queue);
    runtime_.table_slice_queue = std::move(other.runtime_.table_slice_queue);
    runtime_.message_queue_closed.store(
      other.runtime_.message_queue_closed.load());
    runtime_.live_fetchers.store(other.runtime_.live_fetchers.load());
    runtime_.builder_running.store(other.runtime_.builder_running.load());
    runtime_.pipeline_stop_requested.store(
      other.runtime_.pipeline_stop_requested.load());
    runtime_.in_flight_fetch_bytes = other.runtime_.in_flight_fetch_bytes;
    runtime_.in_flight_avro_batches = other.runtime_.in_flight_avro_batches;
    runtime_.scheduled_messages.store(other.runtime_.scheduled_messages.load());
  }
  auto operator=(FromKafkaEvents&&) -> FromKafkaEvents& = delete;
  FromKafkaEvents(FromKafkaEvents const&) = delete;
  auto operator=(FromKafkaEvents const&) -> FromKafkaEvents& = delete;

  auto start(OpCtx& ctx) -> Task<void> override {
    events_in_ = ctx.make_meter(args_.internal ? MeterKind::internal_events_in
                                               : MeterKind::ingress_events);
    bytes_in_ = ctx.make_meter(args_.internal ? MeterKind::internal_bytes_in
                                              : MeterKind::ingress_bytes);
    if (not args_.internal) {
      transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
    }
    if (done_) {
      co_return;
    }
    read_bytes_counter_ = ctx.make_counter(
      MetricsLabel{
        "operator",
        MetricsLabel::FixedString::truncate(args_.operator_name),
      },
      MetricsDirection::read, MetricsVisibility::external_, MetricsUnit::bytes);
    read_events_counter_ = ctx.make_counter(
      MetricsLabel{
        "operator",
        MetricsLabel::FixedString::truncate(args_.operator_name),
      },
      MetricsDirection::read, MetricsVisibility::external_,
      MetricsUnit::events);
    if (args_.connector) {
      auto connection = co_await args_.connector->connect(ctx);
      if (not connection) {
        done_ = true;
        co_return;
      }
      args_.topic = std::move(connection->topic);
      connected_options_ = std::move(connection->options);
      commit_offsets_ = connection->commit_offsets;
    }
    auto aws_region = args_.aws_region
                        ? Option<located<std::string>>{*args_.aws_region}
                        : None{};
    auto auth = co_await resolve_aws_iam_auth(
      args_.aws_iam, std::move(aws_region), ctx,
      AwsIamRegionRequirement::required_with_iam);
    if (not auth) {
      done_ = true;
      co_return;
    }
    auto offset = resolve_start_offset(ctx);
    if (not offset) {
      done_ = true;
      co_return;
    }
    if (is_topic_regex(args_.topic) and args_.exit) {
      diagnostic::error("`exit` is incompatible with regex topic subscriptions")
        .primary(*args_.exit)
        .emit(ctx);
      done_ = true;
      co_return;
    }
    auto registry = Option<Box<AvroRegistry>>{};
    if (args_.schema_registry) {
      auto const* plugin = plugins::find<AvroDecoderPlugin>("avro.decoder");
      if (not plugin) {
        diagnostic::error("Avro decoding requires the avro plugin")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto evaluated_url = co_await args_.schema_registry->evaluate_string(
        ctx, "schema_registry");
      if (not evaluated_url) {
        co_return;
      }
      auto url = std::move(*evaluated_url);
      auto headers = std::vector<http::Header>{};
      if (args_.schema_registry_headers) {
        auto evaluated = co_await args_.schema_registry_headers->evaluate(ctx);
        if (not evaluated) {
          co_return;
        }
        auto made = http::make_headers(
          located{std::move(*evaluated),
                  args_.schema_registry_headers->get_location()},
          ctx.dh());
        if (not made) {
          co_return;
        }
        headers = std::move(*made);
      }
      if (url.empty()) {
        diagnostic::error("`schema_registry` must not be empty")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto config = http::make_http_pool_config(
        args_.schema_registry_tls, url, args_.schema_registry->get_location(),
        ctx.dh(), 30s, ctx.actor_system().config());
      if (not config) {
        co_return;
      }
      config->max_retry_count = http::default_max_retry_count;
      auto parsed = Option<folly::Uri>{};
      try {
        parsed.emplace(url);
      } catch (std::invalid_argument const&) {
        diagnostic::error("invalid `schema_registry` URL")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      if (parsed->host().empty()) {
        diagnostic::error("`schema_registry` URL must contain a host")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      if (not parsed->query().empty() or not parsed->fragment().empty()) {
        diagnostic::error(
          "`schema_registry` must not contain a query or fragment")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto base_path = parsed->path();
      while (base_path.ends_with('/')) {
        base_path.pop_back();
      }
      auto pool = HttpPool::make(ctx.io_executor(), url, std::move(*config));
      if (pool.is_err()) {
        diagnostic::error("unusable `schema_registry` URL: {}",
                          std::move(pool).unwrap_err())
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        co_return;
      }
      auto cpu = co_await folly::coro::co_current_executor;
      registry.emplace(Box<AvroRegistry>{
        std::in_place, std::move(pool).unwrap(), std::move(base_path),
        std::move(headers), *plugin, folly::getKeepAliveToken(cpu)});
    }
    if (not co_await make_subscription_source(ctx, *auth, *offset)) {
      done_ = true;
      co_return;
    }
    initialize_runtime_state();
    auto avro_queues = std::shared_ptr<AvroQueues>{};
    if (registry) {
      avro_queues = std::make_shared<AvroQueues>();
      ctx.spawn_task(resolve_avro_loop(std::move(*registry), avro_queues));
    }
    for (auto source_index = size_t{0}; source_index < runtime_.sources.size();
         ++source_index) {
      ctx.spawn_task(fetch_loop(source_index, avro_queues));
    }
    ctx.spawn_task(build_loop());
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    if (done_) {
      co_await wait_forever();
      TENZIR_UNREACHABLE();
    }
    if (not runtime_.table_slice_queue) {
      co_return EventsResult{
        .frame = None{},
        .end_of_stream = true,
      };
    }
    try {
      auto token = co_await folly::coro::co_current_cancellation_token;
      if (token.isCancellationRequested()) {
        request_pipeline_stop();
        co_return EventsResult{
          .frame = None{},
          .end_of_stream = true,
        };
      }
      auto next = co_await runtime_.table_slice_queue->dequeue();
      if (not next) {
        co_return EventsResult{
          .frame = None{},
          .end_of_stream = true,
        };
      }
      co_return EventsResult{
        .frame = std::move(*next),
      };
    } catch (folly::OperationCancelled const&) {
      request_pipeline_stop();
      co_return EventsResult{
        .frame = None{},
        .end_of_stream = true,
      };
    }
  }

  auto process_task(Any result, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    auto task_result = std::move(result).as<EventsResult>();
    if (task_result.end_of_stream) {
      done_ = true;
      request_pipeline_stop();
      co_await close_source_consumer(ctx.dh());
      co_return;
    }
    TENZIR_ASSERT(task_result.frame);
    auto& frame = *task_result.frame;
    auto release_budget = tenzir::detail::scope_guard{[&]() noexcept {
      if (frame.reserved_bytes) {
        release_prefetch_budget(*frame.reserved_bytes);
      }
    }};
    if (frame.assignment_generation
        and *frame.assignment_generation
              != runtime_.sources[0]
                   .source_consumer->consumer_cfg.assignment_generation->load(
                     std::memory_order_acquire)) {
      frame.fatal_error = "Kafka assignment changed before Avro batch delivery";
    }
    if (args_.schema_registry and frame.fatal_error) {
      diagnostic::error("{}", *frame.fatal_error)
        .primary(args_.schema_registry->get_location())
        .emit(ctx);
      done_ = true;
      request_pipeline_stop();
      co_return;
    }
    for (auto& d : frame.diagnostics) {
      std::move(d).modify().emit(ctx);
    }
    for (auto& slice : frame.events) {
      auto const rows = slice.active_count();
      co_await push(std::move(slice));
      read_events_counter_.add(rows);
      events_in_.add(static_cast<uint64_t>(rows));
    }
    // Only the messages that became events count, once they are emitted, so
    // that what a stop drops before then counts when it is read again.
    bytes_in_.add(frame.payload_bytes);
    transport_bytes_in_.add(frame.payload_bytes);
    if (frame.message_count > 0) {
      if (frame.assignment_generation
          and *frame.assignment_generation
                != runtime_.sources[0]
                     .source_consumer->consumer_cfg.assignment_generation->load(
                       std::memory_order_acquire)) {
        diagnostic::error("Kafka assignment changed during Avro batch delivery")
          .primary(args_.schema_registry->get_location())
          .emit(ctx);
        done_ = true;
        request_pipeline_stop();
        co_return;
      }
      record_pending_offsets(frame.max_offsets, frame.fetch_generation);
    }
    // Between recording this frame's offsets and committing them, because the
    // frame that reports a rebalance also carries the messages fetched before
    // it. Committing first would submit offsets for partitions this consumer
    // has just lost, which at best wastes the call and at worst stores a
    // position over the progress of whoever owns those partitions now.
    // Dropping them first leaves the commit with only offsets it may write.
    if (frame.assignment_change) {
      if (auto current = current_assignment_generation()) {
        refresh_assigned_partitions(
          ctx.dh(), to_assignment_refresh(*frame.assignment_change, *current));
      }
    }
    if (frame.message_count > 0) {
      pending_commit_generation_ = frame.assignment_generation;
      co_await commit_pending_offsets(&ctx.dh());
      emitted_messages_ += frame.message_count;
    }
    for (auto const& partition : frame.eof_partitions) {
      if (args_.exit and not is_topic_regex(args_.topic)
          and not eof_tracker_.assigned().contains(partition)) {
        // An EOF for a partition we do not know about means our view of the
        // assignment is stale, not that the partition is someone else's.
        refresh_assigned_partitions(ctx.dh(), AssignmentRefresh::stale);
      }
      mark_partition_eof(partition);
    }
    if (frame.fatal_error) {
      diagnostic::error("{}", *frame.fatal_error).emit(ctx);
      done_ = true;
      request_pipeline_stop();
    }
    if (args_.count and emitted_messages_ >= args_.count->inner) {
      // Don't set done_ here; let the pipeline drain so the build_loop
      // can finalize and flush any buffered data from the builder.
      request_pipeline_stop();
    }
  }

  auto post_commit(OpCtx& ctx) -> Task<void> override {
    co_await commit_pending_offsets(&ctx.dh());
  }

  /// The result of one attempt to commit a set of offsets.
  struct CommitAttempt {
    /// The error of the call as a whole.
    RdKafka::ErrorCode error = RdKafka::ERR_NO_ERROR;
    /// The partitions the broker blamed, with their own error.
    ///
    /// A partition missing from this map was not blamed, which
    /// `commit_outcome` reads together with `error` to tell "committed" from
    /// "nothing was judged".
    std::unordered_map<TopicPartition, RdKafka::ErrorCode, TopicPartitionHash>
      partitions;
    /// Whether the assignment changed underneath a generation-checked commit.
    bool assignment_changed = false;
    /// Whether a revoke preceded the submission of any other commit.
    bool revoked = false;
  };

  /// Submits one commit of `offsets` and collects the per-partition verdicts.
  ///
  /// The commit goes through a private queue so that submission can happen
  /// under the assignment mutex, serialized with the rebalance callback. With
  /// a pending generation — the Avro path, whose decoded batches are only
  /// valid for the assignment that produced them — any rebalance since then
  /// reports `assignment_changed`. Otherwise, a revoke after `revoked`, the
  /// generation of the latest revoke when the caller dropped stale offsets,
  /// reports `revoked`: the offsets may belong to a partition that is moving
  /// to another member, and the broker does not check ownership on commits.
  /// A rebalance therefore either precedes the commit, which then reports it,
  /// or follows its submission.
  auto commit_offsets_once(
    RdKafka::KafkaConsumer& consumer, consumer_configuration& config,
    std::vector<std::unique_ptr<RdKafka::TopicPartition>> const& offsets,
    uint64_t revoked) const -> Task<CommitAttempt> {
    auto raw_offsets = std::vector<RdKafka::TopicPartition*>{};
    raw_offsets.reserve(offsets.size());
    for (auto const& offset : offsets) {
      raw_offsets.push_back(offset.get());
    }
    auto generation = pending_commit_generation_;
    auto token = co_await folly::coro::co_current_cancellation_token;
    // This blocks until the callback runs, so it must not occupy an executor
    // thread: a slow or unreachable coordinator would stall unrelated
    // pipelines for the duration of the request timeout.
    co_return co_await spawn_blocking(
      [&consumer, &config, &raw_offsets, generation, revoked, token] {
        // The callback only runs when this worker polls its private queue.
        // Destroy the queue before its callback state, including on cancel.
        struct CommitResult {
          bool complete = false;
          RdKafka::ErrorCode error = RdKafka::ERR_NO_ERROR;
          std::unordered_map<TopicPartition, RdKafka::ErrorCode,
                             TopicPartitionHash>
            partitions;
        };
        auto completed = CommitResult{};
        auto queue = detail::QueueHandle{rd_kafka_queue_new(consumer.c_ptr())};
        auto* offsets = rd_kafka_topic_partition_list_new(
          static_cast<int>(raw_offsets.size()));
        auto destroy_offsets = tenzir::detail::scope_guard{[&]() noexcept {
          rd_kafka_topic_partition_list_destroy(offsets);
        }};
        for (auto* partition : raw_offsets) {
          auto* entry = rd_kafka_topic_partition_list_add(
            offsets, partition->topic().c_str(), partition->partition());
          entry->offset = partition->offset();
        }
        auto callback
          = +[](rd_kafka_t*, rd_kafka_resp_err_t error,
                rd_kafka_topic_partition_list_t* partitions, void* opaque) {
              auto& result = *static_cast<CommitResult*>(opaque);
              result.error = static_cast<RdKafka::ErrorCode>(error);
              if (partitions) {
                for (auto i = 0; i < partitions->cnt; ++i) {
                  auto const& partition = partitions->elems[i];
                  if (partition.err == RD_KAFKA_RESP_ERR_NO_ERROR) {
                    continue;
                  }
                  result.partitions.emplace(
                    TopicPartition{partition.topic, partition.partition},
                    static_cast<RdKafka::ErrorCode>(partition.err));
                }
              }
              result.complete = true;
            };
        {
          auto guard = std::scoped_lock{*config.assignment_mutex};
          if (token.isCancellationRequested()) {
            throw folly::OperationCancelled{};
          }
          if (generation
              and *generation
                    != config.assignment_generation->load(
                      std::memory_order_acquire)) {
            return CommitAttempt{
              .error = RdKafka::ERR__STATE,
              .partitions = {},
              .assignment_changed = true,
            };
          }
          if (not generation and config.revoke_generation
              and config.revoke_generation->load(std::memory_order_acquire)
                    != revoked) {
            return CommitAttempt{
              .error = RdKafka::ERR__STATE,
              .partitions = {},
              .revoked = true,
            };
          }
          // Only submission is serialized with assignment callbacks. A commit
          // submitted before a revoke reaches the coordinator ahead of the
          // rejoin and carries the generation it was sent under, which the
          // broker fences, so it cannot land on top of a new owner's progress.
          auto error = rd_kafka_commit_queue(consumer.c_ptr(), offsets,
                                             queue.get(), callback, &completed);
          if (error != RD_KAFKA_RESP_ERR_NO_ERROR) {
            return CommitAttempt{
              .error = static_cast<RdKafka::ErrorCode>(error),
              .partitions = {},
              .assignment_changed = false,
            };
          }
        }
        while (not completed.complete) {
          if (token.isCancellationRequested()) {
            throw folly::OperationCancelled{};
          }
          rd_kafka_queue_poll_callback(queue.get(), 100);
        }
        auto changed = generation
                       and *generation
                             != config.assignment_generation->load(
                               std::memory_order_acquire);
        return CommitAttempt{
          .error = completed.error,
          .partitions = std::move(completed.partitions),
          .assignment_changed = changed,
        };
      });
  }

  /// Commits the offsets of every emitted message, partition by partition.
  ///
  /// Each attempt only resubmits what is still outstanding, so one partition
  /// that cannot be committed neither holds back the offsets that can nor
  /// consumes their retry budget. Offsets that will never commit are dropped:
  /// their messages get reprocessed by whichever member owns the partition
  /// next, which is the at-least-once guarantee the operator already gives.
  auto commit_pending_offsets(diagnostic_handler* dh = nullptr) -> Task<void> {
    auto const revoked = drop_stale_pending_offsets();
    if (consumer_closed_ or pending_commit_offsets_.empty()
        or runtime_.sources.empty()
        or not runtime_.sources[0].source_consumer) {
      co_return;
    }
    auto& source_consumer = *runtime_.sources[0].source_consumer;
    auto& consumer = *source_consumer.consumer;
    // Ownership is re-read here rather than inferred from the frame being
    // processed: a frame fetched before a rebalance can arrive after it while
    // the notification of the change travels in a later frame, so the frame
    // itself carries no hint that its offsets went stale. See
    // `committable_partitions` for why unowned offsets stay pending.
    auto owned = query_assigned_partitions(dh);
    auto outstanding = committable_partitions(pending_commit_offsets_, owned);
    auto dropped = std::vector<std::string>{};
    auto last_error = RdKafka::ERR_NO_ERROR;
    for (auto attempt = size_t{0};
         attempt <= max_offset_commit_retries and not outstanding.empty();
         ++attempt) {
      if (attempt > 0) {
        co_await folly::coro::sleep(offset_commit_retry_delay);
      }
      auto offsets = std::vector<std::unique_ptr<RdKafka::TopicPartition>>{};
      offsets.reserve(outstanding.size());
      for (auto const& partition : outstanding) {
        offsets.emplace_back(RdKafka::TopicPartition::create(
          partition.topic, partition.partition,
          pending_commit_offsets_.at(partition)));
      }
      auto result = co_await commit_offsets_once(
        consumer, source_consumer.consumer_cfg, offsets, revoked);
      if (result.revoked) {
        // Every pending offset predates that revoke, see
        // `record_pending_offsets`, so none of them may commit.
        drop_stale_pending_offsets();
        outstanding.clear();
        break;
      }
      if (result.assignment_changed) {
        // The generation-checked path must not commit across a reassignment:
        // the offsets describe messages this instance no longer owns.
        pending_commit_offsets_.clear();
        pending_commit_generation_.reset();
        pending_fetch_generation_.reset();
        if (dh) {
          diagnostic::error(
            "Kafka assignment changed while committing Avro offsets")
            .primary(args_.schema_registry->get_location())
            .emit(*dh);
        }
        done_ = true;
        request_pipeline_stop();
        co_return;
      }
      last_error = result.error;
      auto retry = TopicPartitionSet{};
      auto settled = size_t{0};
      for (auto const& offset : offsets) {
        auto partition = TopicPartition{offset->topic(), offset->partition()};
        auto const blamed = result.partitions.find(partition);
        auto const partition_error = blamed != result.partitions.end()
                                       ? blamed->second
                                       : RdKafka::ERR_NO_ERROR;
        switch (commit_outcome(last_error, partition_error)) {
          case CommitOutcome::committed: {
            pending_commit_offsets_.erase(partition);
            if (source_consumer.consumer_cfg.committed_partitions) {
              // Lets the rebalance callback resume from committed offsets for
              // partitions whose progress stems from this run.
              source_consumer.consumer_cfg.committed_partitions->insert(
                partition.topic, partition.partition);
            }
            ++settled;
            break;
          }
          case CommitOutcome::retry: {
            retry.insert(std::move(partition));
            break;
          }
          case CommitOutcome::drop: {
            // Only a per-partition verdict drops an offset, so the entry
            // always carries the reason for its own demise.
            dropped.push_back(fmt::format("{}[{}] ({})", partition.topic,
                                          partition.partition,
                                          RdKafka::err2str(partition_error)));
            pending_commit_offsets_.erase(partition);
            ++settled;
            break;
          }
        }
      }
      outstanding = std::move(retry);
      if (settled == 0 and not is_retryable_commit_error(last_error)) {
        // The call failed without blaming any partition, and repeating it
        // cannot change that. Leave the offsets pending for the next commit
        // rather than spending the whole retry budget on every batch.
        break;
      }
    }
    if (outstanding.empty()) {
      pending_commit_generation_.reset();
    }
    if (pending_commit_offsets_.empty()) {
      // Offsets of currently unowned partitions remain pending after a
      // successful commit, and the generation must outlive them so that
      // `record_pending_offsets` can still discard them after a revoke.
      pending_fetch_generation_.reset();
    }
    if (not dropped.empty()) {
      // Warned once, because the offsets are gone rather than carried into the
      // next commit.
      warn_commit_failure(dh,
                          "gave up committing offsets, their messages will be "
                          "reprocessed",
                          tenzir::detail::join(dropped, ", "));
    }
    if (not outstanding.empty()) {
      // These stay pending, so the next commit picks them up again.
      auto labels = std::vector<std::string>{};
      labels.reserve(outstanding.size());
      for (auto const& partition : outstanding) {
        labels.push_back(fmt::format("{}[{}] ({})", partition.topic,
                                     partition.partition,
                                     RdKafka::err2str(last_error)));
      }
      warn_commit_failure(dh, "failed to commit offsets, retrying later",
                          tenzir::detail::join(labels, ", "));
    }
  }

  /// Reports one offset-commit problem, with or without a diagnostic handler.
  auto warn_commit_failure(diagnostic_handler* dh, std::string_view what,
                           std::string const& partitions) const -> void {
    if (dh) {
      diagnostic::warning("from_kafka: {}", what)
        .note("topic partitions: {}", partitions)
        .emit(*dh);
      return;
    }
    TENZIR_WARN("from_kafka: {} for topic partition(s) {}", what, partitions);
  }

  /// Leaves the consumer group so the coordinator can reassign partitions
  /// without waiting for the session timeout.
  auto close_source_consumer(diagnostic_handler& dh) -> Task<void> {
    if (consumer_closed_ or runtime_.sources.empty()
        or not runtime_.sources[0].source_consumer) {
      co_return;
    }
    if (runtime_.live_fetchers.load() > 0 or runtime_.builder_running.load()) {
      // A cancelled run can reach end-of-stream while loops still wind down;
      // closing would race their consume calls, so leave the group via the
      // session timeout instead.
      co_return;
    }
    // Flush consumed progress first; committing is impossible after close.
    co_await commit_pending_offsets(&dh);
    consumer_closed_ = true;
    auto* consumer = &*runtime_.sources[0].source_consumer->consumer;
    auto const err = co_await spawn_blocking([consumer] {
      return consumer->close();
    });
    if (err != RdKafka::ERR_NO_ERROR) {
      diagnostic::warning("from_kafka: failed to close consumer: {}",
                          RdKafka::err2str(err))
        .emit(dh);
    }
  }

  auto snapshot(Serde& serde) -> void override {
    // Persist only recovery state that reflects consumed progress.
    serde("emitted_messages", emitted_messages_);
    serde("pending_commit_offsets", pending_commit_offsets_);
  }

  /// Stops background tasks as soon as the runner asks this source to stop.
  auto stop(OpCtx&) -> Task<void> override {
    request_pipeline_stop();
    co_return;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  /// Queue item type for source-stage handoff.
  using MessageQueue = folly::coro::BoundedQueue<Option<MessageBatch>>;

  struct AvroQueues {
    MessageQueue requests{1};
    folly::coro::BoundedQueue<MessageBatch> replies{1};
    folly::CancellationSource stop;
  };

  /// Queue item type for build-stage handoff.
  using EventsQueue = folly::coro::BoundedQueue<Option<EventsFrame>>;

  /// Bundles one configured consumer with callback-lifetime ownership.
  struct SourceConsumer {
    consumer_configuration consumer_cfg;
    Box<RdKafka::KafkaConsumer> consumer;
    // After `consumer`, so that it goes first.
    std::shared_ptr<void> credentials_watch;
  };

  /// Owns one subscribed source (consumer plus async queue wrapper).
  struct SubscriptionSource {
    Option<SourceConsumer> source_consumer;
    Option<Box<AsyncConsumerQueue>> queue;
    uint64_t observed_assignment_generation = 0;
    bool paused = false;
  };

  /// Owns mutable runtime state for source/build/emit stages.
  struct RuntimeState {
    // Holds exactly one element today; see the granularity note above.
    std::vector<SubscriptionSource> sources;
    std::shared_ptr<MessageQueue> message_queue;
    std::shared_ptr<EventsQueue> table_slice_queue;
    std::atomic<bool> message_queue_closed = false;
    std::atomic<size_t> live_fetchers = 0;
    std::atomic<bool> builder_running = false;
    std::atomic<bool> pipeline_stop_requested = false;
    std::mutex prefetch_budget_mutex;
    size_t in_flight_fetch_bytes = 0;
    size_t in_flight_avro_batches = 0;
    Notify prefetch_budget_notify;
    std::atomic<uint64_t> scheduled_messages = 0;
  };

  /// Tracks adaptive polling state while collecting one source batch.
  struct FetchPollState {
    duration base_poll_wait = default_fetch_wait_timeout;
    duration poll_wait = default_fetch_wait_timeout;
    size_t consecutive_empty_timeouts = 0;
    Option<std::chrono::steady_clock::time_point> batch_deadline;
  };

  /// Parses and validates the configured consumer start offset.
  auto resolve_start_offset(OpCtx& ctx) const -> Option<int64_t> {
    auto offset = int64_t{RdKafka::Topic::OFFSET_STORED};
    if (args_.offset and not parse_offset_value(*args_.offset, offset)) {
      diagnostic::error("invalid `offset` value")
        .primary(args_.offset->source)
        .note("must be `beginning`, `end`, `stored`, `<offset>`, or "
              "`-<offset>`")
        .emit(ctx);
      return None{};
    }
    return offset;
  }

  /// Creates one Kafka consumer with resolved options and callback ownership.
  auto make_source_consumer(OpCtx& ctx, record const& config,
                            ResolvedAwsIamAuth const& auth, int64_t offset)
    -> Task<Option<SourceConsumer>> {
    auto cfg = make_consumer_configuration(config, auth.options,
                                           auth.credentials, offset, ctx.dh());
    if (not cfg) {
      diagnostic::error("failed to create kafka configuration: {}", cfg.error())
        .emit(ctx);
      co_return None{};
    }
    auto source_cfg = std::move(*cfg);
    auto user_options
      = co_await evaluate_source_options(args_, auth.options.has_value(), ctx);
    if (not user_options) {
      co_return None{};
    }
    if (auth.options) {
      user_options->inner["sasl.mechanism"] = nova::String{"OAUTHBEARER"};
    }
    if (connected_options_) {
      for (auto const& [key, value] : *connected_options_) {
        user_options->inner[key] = value;
      }
    }
    if (not configure_consumer(source_cfg, *user_options, ctx.dh())) {
      co_return None{};
    }
    TENZIR_ASSERT(source_cfg.conf);
    auto error = std::string{};
    auto* raw_consumer
      = RdKafka::KafkaConsumer::create(source_cfg.conf.get(), error);
    if (raw_consumer == nullptr) {
      diagnostic::error("failed to create kafka consumer: {}", error).emit(ctx);
      co_return None{};
    }
    auto source_consumer = SourceConsumer{
      .consumer_cfg = std::move(source_cfg),
      .consumer = Box<RdKafka::KafkaConsumer>::from_non_null(
        std::unique_ptr<RdKafka::KafkaConsumer>{raw_consumer}),
      .credentials_watch = {},
    };
    if (args_.connector) {
      source_consumer.credentials_watch
        = args_.connector->watch(*raw_consumer->c_ptr());
    }
    if (source_consumer.consumer_cfg.oauth_callback) {
      if (source_consumer.consumer_cfg.oauth_sasl_queue_enabled) {
        // Primary path: once the SASL queue was enabled on the configuration,
        // bind it to librdkafka's background queue so OAUTH refresh callbacks
        // progress independently from explicit `poll()` calls.
        auto* err
          = source_consumer.consumer->sasl_background_callbacks_enable();
        if (err == nullptr) {
          source_consumer.consumer_cfg.oauth_background_callbacks_active = true;
        } else {
          auto err_guard = std::unique_ptr<RdKafka::Error>{err};
          source_consumer.consumer_cfg.oauth_background_setup_note
            = fmt::format("sasl_background_callbacks_enable failed: {}",
                          err_guard->str());
          // Fallback: nothing else services the dedicated SASL queue once
          // background callbacks are unavailable, so forward it to the
          // consumer queue that the fetch loop drains continuously. The
          // consume calls then run the OAUTH refresh callback and the first
          // token can still be minted.
          auto* client = source_consumer.consumer->c_ptr();
          auto* sasl_queue
            = client != nullptr ? rd_kafka_queue_get_sasl(client) : nullptr;
          if (sasl_queue != nullptr) {
            if (auto* consumer_queue = rd_kafka_queue_get_consumer(client)) {
              rd_kafka_queue_forward(sasl_queue, consumer_queue);
              rd_kafka_queue_destroy(consumer_queue);
              source_consumer.consumer_cfg.oauth_background_setup_note
                += "; servicing OAUTH refresh callbacks via the consumer "
                   "queue";
            }
            rd_kafka_queue_destroy(sasl_queue);
          }
        }
      } else if (source_consumer.consumer_cfg.oauth_background_setup_note
                   .empty()) {
        source_consumer.consumer_cfg.oauth_background_setup_note
          = "sasl queue is disabled";
      }
    }
    co_return source_consumer;
  }

  /// Builds one source that lets librdkafka manage the topic subscription.
  auto make_subscription_source(OpCtx& ctx, ResolvedAwsIamAuth const& auth,
                                int64_t offset) -> Task<bool> {
    auto config = args_.connector ? record{{"client.id", "tenzir"}}
                                  : source_global_defaults();
    if (not config.contains("group.id")) {
      config["group.id"] = "tenzir";
    }
    apply_from_kafka_throughput_defaults(config);
    config["enable.auto.commit"] = "false";
    if (args_.exit) {
      config["enable.partition.eof"] = "true";
    }
    runtime_.sources.clear();
    eof_tracker_.clear();
    auto source_consumer
      = co_await make_source_consumer(ctx, config, auth, offset);
    if (not source_consumer) {
      co_return false;
    }
    auto subscribe_err = source_consumer->consumer->subscribe(
      std::vector<std::string>{args_.topic});
    if (subscribe_err != RdKafka::ERR_NO_ERROR) {
      diagnostic::error("failed to subscribe to topic `{}`: {}", args_.topic,
                        RdKafka::err2str(subscribe_err))
        .emit(ctx);
      co_return false;
    }
    auto* evb = ctx.io_executor()->getEventBase();
    auto queue = AsyncConsumerQueue::make(*evb, *source_consumer->consumer);
    if (queue.is_err()) {
      diagnostic::error("failed to create async consumer queue for topic "
                        "`{}`: {}",
                        args_.topic, std::move(queue).unwrap_err())
        .emit(ctx);
      co_return false;
    }
    auto source = SubscriptionSource{};
    source.source_consumer = std::move(*source_consumer);
    source.queue.emplace(std::move(queue).unwrap());
    runtime_.sources.emplace_back(std::move(source));
    co_return true;
  }

  /// Initializes per-run runtime queues, counters, and stage parameters.
  auto initialize_runtime_state() -> void {
    auto parsed_optimization
      = from_string<OptimizationMode>(args_._optimization);
    TENZIR_ASSERT(parsed_optimization);
    // Registry failures must be observed before later offsets are committed.
    optimization_mode_ = args_.schema_registry ? OptimizationMode::ordered
                                               : *parsed_optimization;
    worker_batch_size_ = resolve_worker_batch_size();
    auto fetch_capacity = static_cast<uint32_t>(std::min<uint64_t>(
      args_._prefetch_batches, std::numeric_limits<uint32_t>::max()));
    TENZIR_ASSERT(fetch_capacity > 0);
    runtime_.message_queue = std::make_shared<MessageQueue>(fetch_capacity);
    runtime_.table_slice_queue = std::make_shared<EventsQueue>(fetch_capacity);
    runtime_.scheduled_messages.store(emitted_messages_);
    runtime_.message_queue_closed.store(false);
    runtime_.live_fetchers.store(runtime_.sources.size());
    runtime_.builder_running.store(true);
    runtime_.pipeline_stop_requested.store(false);
    {
      auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
      runtime_.in_flight_fetch_bytes = 0;
      runtime_.in_flight_avro_batches = 0;
    }
  }

  /// Computes the configured worker-side batch size.
  auto resolve_worker_batch_size() const -> size_t {
    auto batch_size = args_._worker_batch_size;
    if (batch_size == 0) {
      batch_size = args_.batch_size;
    }
    if (batch_size == 0) {
      batch_size = 1;
    }
    return static_cast<size_t>(batch_size);
  }

  /// Returns the next source-batch cap, honoring any `count=` limit.
  auto fetch_batch_size_limit() const -> size_t {
    auto limit = static_cast<uint64_t>(worker_batch_size_);
    if (args_.count) {
      auto scheduled
        = runtime_.scheduled_messages.load(std::memory_order_relaxed);
      if (scheduled >= args_.count->inner) {
        return 0;
      }
      auto remaining = args_.count->inner - scheduled;
      limit = std::min(limit, remaining);
    }
    if (limit == 0) {
      limit = 1;
    }
    return static_cast<size_t>(limit);
  }

  /// Attempts to reserve one output-message slot under `count=` backpressure.
  auto try_reserve_message_slot() const -> bool {
    if (not args_.count) {
      runtime_.scheduled_messages.fetch_add(1, std::memory_order_relaxed);
      return true;
    }
    auto limit = args_.count->inner;
    auto scheduled
      = runtime_.scheduled_messages.load(std::memory_order_relaxed);
    while (scheduled < limit) {
      if (runtime_.scheduled_messages.compare_exchange_weak(
            scheduled, scheduled + 1, std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }

  /// Requests all pipeline stages to stop and wakes budget waiters.
  auto request_pipeline_stop() const -> void {
    if (runtime_.pipeline_stop_requested.exchange(true)) {
      return;
    }
    for (auto& source : runtime_.sources) {
      if (source.queue and not args_.schema_registry) {
        (*source.queue)->request_stop();
      }
    }
    runtime_.prefetch_budget_notify.notify_one();
  }

  /// Returns whether any pipeline stage requested shutdown.
  auto is_pipeline_stopping() const -> bool {
    return runtime_.pipeline_stop_requested.load();
  }

  /// Waits until enough byte budget is available for one queued source batch.
  auto acquire_prefetch_budget(size_t bytes) const -> Task<bool> {
    if (bytes == 0) {
      co_return true;
    }
    while (not is_pipeline_stopping()) {
      if (try_acquire_prefetch_budget(bytes)) {
        co_return true;
      }
      co_await runtime_.prefetch_budget_notify.wait();
    }
    co_return false;
  }

  auto try_acquire_prefetch_budget(size_t bytes) const -> bool {
    auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
    if (args_.schema_registry
        and runtime_.in_flight_avro_batches >= args_._prefetch_batches) {
      return false;
    }
    // Allow one oversized batch when no other batch is tracked.
    if (runtime_.in_flight_fetch_bytes == 0
        or (bytes <= args_._prefetch_bytes
            and runtime_.in_flight_fetch_bytes
                  <= args_._prefetch_bytes - bytes)) {
      runtime_.in_flight_fetch_bytes += bytes;
      if (args_.schema_registry) {
        ++runtime_.in_flight_avro_batches;
      }
      return true;
    }
    return false;
  }

  /// Releases budget after processing, including Avro delivery and commit.
  auto release_prefetch_budget(size_t bytes) const noexcept -> void {
    if (bytes == 0 and not args_.schema_registry) {
      return;
    }
    {
      auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
      if (args_.schema_registry) {
        TENZIR_ASSERT(runtime_.in_flight_avro_batches > 0);
        --runtime_.in_flight_avro_batches;
      }
      if (bytes >= runtime_.in_flight_fetch_bytes) {
        runtime_.in_flight_fetch_bytes = 0;
      } else {
        runtime_.in_flight_fetch_bytes -= bytes;
      }
    }
    runtime_.prefetch_budget_notify.notify_one();
  }

  /// Enqueues the shutdown sentinel for the builder.
  auto close_message_queue() const -> Task<void> {
    if (not runtime_.message_queue) {
      co_return;
    }
    auto expected = false;
    if (not runtime_.message_queue_closed.compare_exchange_strong(expected,
                                                                  true)) {
      co_return;
    }
    co_await runtime_.message_queue->enqueue(None{});
  }

  /// Describes a consumer error delivered in place of a message.
  static auto kafka_error_message(AsyncConsumerQueue::Message const& message)
    -> std::string {
    if (message.err() == RD_KAFKA_RESP_ERR__MAX_POLL_EXCEEDED) {
      // librdkafka has already left the group, so the partitions this member
      // held go to another member and its pending offsets can never commit.
      return fmt::format("Kafka consumer left its group because it did not "
                         "poll within `max.poll.interval.ms`: `{}`",
                         message.errstr());
    }
    return fmt::format("unexpected kafka error: `{}`", message.errstr());
  }

  /// Converts polled Kafka messages into one source payload batch.
  auto
  to_fetched_batch(std::vector<AsyncConsumerQueue::Message> fetched_messages,
                   Option<ObservedAssignmentChange> assignment_change) const
    -> Option<MessageBatch> {
    auto batch = MessageBatch{};
    batch.assignment_change = assignment_change;
    batch.messages.reserve(fetched_messages.size());
    auto reached_count = false;
    for (auto& message : fetched_messages) {
      switch (message.err()) {
        case RD_KAFKA_RESP_ERR_NO_ERROR: {
          if (not try_reserve_message_slot()) {
            reached_count = true;
            break;
          }
          batch.payload_bytes += message.len();
          batch.messages.push_back(std::move(message));
          break;
        }
        case RD_KAFKA_RESP_ERR__PARTITION_EOF: {
          if (args_.exit) {
            batch.eof_partitions.push_back(
              TopicPartition{message.topic(), message.partition()});
          }
          break;
        }
        default: {
          batch.fatal_error = kafka_error_message(message);
          request_pipeline_stop();
          break;
        }
      }
      if (batch.fatal_error) {
        break;
      }
      if (reached_count) {
        break;
      }
    }
    batch.reached_count = reached_count;
    if (batch.messages.empty() and batch.eof_partitions.empty()
        and not batch.fatal_error and not batch.assignment_change
        and not batch.reached_count) {
      return None{};
    }
    return batch;
  }

  /// Returns the assignment generation the consumer is on right now.
  auto current_assignment_generation() const -> Option<uint64_t> {
    if (runtime_.sources.empty() or not runtime_.sources[0].source_consumer) {
      return None{};
    }
    auto const& generation
      = runtime_.sources[0].source_consumer->consumer_cfg.assignment_generation;
    if (not generation) {
      return None{};
    }
    return generation->load(std::memory_order_acquire);
  }

  /// Returns the generation that the most recent revoke produced, or 0.
  auto last_revoke_generation() const -> uint64_t {
    if (runtime_.sources.empty() or not runtime_.sources[0].source_consumer) {
      return 0;
    }
    auto const& revoke
      = runtime_.sources[0].source_consumer->consumer_cfg.revoke_generation;
    return revoke ? revoke->load(std::memory_order_acquire) : 0;
  }

  /// Returns the rebalance event that changed the source assignment, if any.
  ///
  /// Tracked for every subscription, not just `exit=true` ones: a rebalance
  /// also decides which uncommitted offsets are still this member's to commit.
  auto take_assignment_change(SubscriptionSource& source) const
    -> Option<ObservedAssignmentChange> {
    if (not source.source_consumer) {
      return None{};
    }
    auto const& cfg = source.source_consumer->consumer_cfg;
    auto const& generation = cfg.assignment_generation;
    if (not generation or not cfg.last_assignment_change) {
      return None{};
    }
    auto current = generation->load(std::memory_order_acquire);
    if (current == source.observed_assignment_generation) {
      return None{};
    }
    source.observed_assignment_generation = current;
    // The acquire above pairs with the release in the rebalance callback, so
    // the kind belonging to this generation is visible here. The generation
    // travels with it, because the event outlives the assignment it describes.
    return ObservedAssignmentChange{
      .kind = cfg.last_assignment_change->load(std::memory_order_relaxed),
      .generation = current,
    };
  }

  /// Returns true without consuming a pending assignment-change notification.
  auto has_assignment_change(SubscriptionSource const& source) const -> bool {
    if (not source.source_consumer) {
      return false;
    }
    auto const& generation
      = source.source_consumer->consumer_cfg.assignment_generation;
    if (not generation) {
      return false;
    }
    auto current = generation->load(std::memory_order_acquire);
    return current != source.observed_assignment_generation;
  }

  /// Collects one source poll window with adaptive timeout/backoff behavior.
  auto collect_fetch_window(AsyncConsumerQueue& queue, size_t max_messages,
                            SubscriptionSource const& source) const
    -> Task<std::vector<AsyncConsumerQueue::Message>> {
    auto pending_messages = std::vector<AsyncConsumerQueue::Message>{};
    pending_messages.reserve(max_messages);
    auto min_wait = std::chrono::duration_cast<duration>(1ms);
    auto state = FetchPollState{};
    state.base_poll_wait = std::max(args_._fetch_wait_timeout, min_wait);
    state.poll_wait = state.base_poll_wait;
    // Allow backoff to grow up to the batch flush horizon, so partial batches
    // do not spin in short timeout polls while waiting for additional records.
    auto poll_wait_cap = std::max(
      state.base_poll_wait,
      std::max(args_._batch_timeout,
               std::chrono::duration_cast<duration>(fetch_wait_backoff_floor)));
    while (pending_messages.size() < max_messages
           and not is_pipeline_stopping()) {
      auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(
        state.poll_wait);
      if (not pending_messages.empty()) {
        TENZIR_ASSERT(state.batch_deadline);
        auto now = std::chrono::steady_clock::now();
        if (now >= *state.batch_deadline) {
          break;
        }
        auto remaining = *state.batch_deadline - now;
        wait = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::min<std::chrono::steady_clock::duration>(remaining,
                                                        state.poll_wait));
        if (wait <= 0ms) {
          wait = 1ms;
        }
      }
      auto batch = co_await queue.next_batch(
        max_messages - pending_messages.size(), wait);
      // `next_batch` does not suspend while messages are available. Explicitly
      // reschedule afterwards so one source cannot monopolize an executor
      // thread and prevent other Kafka sources from ever starting.
      co_await folly::coro::co_reschedule_on_current_executor;
      if (batch.messages.empty()) {
        if (batch.timed_out) {
          ++state.consecutive_empty_timeouts;
          // Once we already have some data in the current source window, back
          // off on every timeout and keep waiting until the flush deadline.
          auto should_backoff
            = not pending_messages.empty()
              or state.consecutive_empty_timeouts >= fetch_wait_backoff_after;
          if (should_backoff) {
            state.poll_wait = std::min(poll_wait_cap, state.poll_wait * 2);
          }
          if (not pending_messages.empty()) {
            TENZIR_ASSERT(state.batch_deadline);
            if (std::chrono::steady_clock::now() < *state.batch_deadline) {
              continue;
            }
            break;
          }
          if (has_assignment_change(source)) {
            break;
          }
          continue;
        }
        break;
      }
      state.consecutive_empty_timeouts = 0;
      state.poll_wait = state.base_poll_wait;
      pending_messages.append_range(batch.messages | std::views::as_rvalue);
      if (not state.batch_deadline) {
        state.batch_deadline = std::chrono::steady_clock::now()
                               + std::max(args_._batch_timeout, min_wait);
      }
    }
    co_return pending_messages;
  }

  auto set_consumer_paused(SubscriptionSource& source, bool paused) const
    -> Option<std::string> {
    auto& consumer = *source.source_consumer->consumer;
    auto& config = source.source_consumer->consumer_cfg;
    auto partitions = std::vector<RdKafka::TopicPartition*>{};
    auto cleanup = tenzir::detail::scope_guard{[&]() noexcept {
      RdKafka::TopicPartition::destroy(partitions);
    }};
    // The rebalance callback pauses partitions it assigns while the flag is
    // set. Only this source polls the consumer, so the callback cannot run
    // concurrently today; the lock keeps the flag and the assignment it covers
    // consistent should that ever change.
    auto guard = std::unique_lock<std::mutex>{};
    if (config.assignment_mutex) {
      guard = std::unique_lock{*config.assignment_mutex};
    }
    if (config.pause_requested) {
      config.pause_requested->store(paused, std::memory_order_relaxed);
    }
    auto error = consumer.assignment(partitions);
    if (error == RdKafka::ERR_NO_ERROR and not partitions.empty()) {
      error = paused ? consumer.pause(partitions) : consumer.resume(partitions);
      if (error == RdKafka::ERR_NO_ERROR) {
        for (auto* partition : partitions) {
          if (partition->err() != RdKafka::ERR_NO_ERROR) {
            error = partition->err();
            break;
          }
        }
      }
    }
    if (error != RdKafka::ERR_NO_ERROR) {
      return fmt::format("failed to {} Kafka partitions: {}",
                         paused ? "pause" : "resume", RdKafka::err2str(error));
    }
    source.paused = paused;
    return None{};
  }

  /// Service group callbacks without collecting more data under backpressure.
  ///
  /// Data is fatal: the pause discards what librdkafka fetched before it, and
  /// the rebalance callback pauses partitions that it assigns meanwhile, so
  /// data only arrives if pausing failed. A change of the assignment is fatal
  /// unless `allow_rebalance` is set, because decoded Avro batches are only
  /// valid for the assignment that produced them. Otherwise, the rebalance
  /// surfaces through the next fetch window as usual.
  auto poll_paused(SubscriptionSource& source,
                   std::vector<TopicPartition>& eof_partitions,
                   std::chrono::milliseconds wait = 100ms,
                   bool allow_rebalance = false) const
    -> Task<Option<std::string>> {
    co_await folly::coro::co_safe_point;
    auto& generation
      = *source.source_consumer->consumer_cfg.assignment_generation;
    auto before = generation.load(std::memory_order_acquire);
    auto pause_error = set_consumer_paused(source, true);
    auto polled = co_await (*source.queue)->next_batch(1, wait);
    co_await folly::coro::co_reschedule_on_current_executor;
    if (not allow_rebalance
        and generation.load(std::memory_order_acquire) != before) {
      co_return "Kafka assignment changed while resolving Avro schemas";
    }
    for (auto& message : polled.messages) {
      if (message.err() == RD_KAFKA_RESP_ERR__PARTITION_EOF) {
        if (args_.exit) {
          auto partition = TopicPartition{message.topic(), message.partition()};
          if (std::ranges::find(eof_partitions, partition)
              == eof_partitions.end()) {
            eof_partitions.push_back(std::move(partition));
          }
        }
        continue;
      }
      if (message.err() != RD_KAFKA_RESP_ERR_NO_ERROR) {
        co_return kafka_error_message(message);
      }
      // A newly assigned partition may deliver data if pausing it failed.
      // Stop instead of committing offsets past data never delivered.
      co_return "received Kafka data while partitions were paused";
    }
    co_return pause_error;
  }

  /// How long the fetcher waits for capacity before it pauses and polls.
  ///
  /// Pausing discards the data that librdkafka prefetched for the paused
  /// partitions, which it fetches again after resuming. Under sustained
  /// backpressure, capacity often frees up within moments, and pausing on
  /// every such wait would fetch most data several times. The grace period
  /// stays well within `max.poll.interval.ms`, so that the consumer still
  /// polls in time.
  auto pause_grace(SubscriptionSource const& source) const
    -> std::chrono::milliseconds {
    auto interval = std::chrono::milliseconds{300'000};
    auto const& conf = source.source_consumer->consumer_cfg.conf;
    auto value = std::string{};
    if (conf
        and conf->get("max.poll.interval.ms", value)
              == RdKafka::Conf::CONF_OK) {
      auto ms = int64_t{0};
      auto const* end = value.data() + value.size();
      if (auto [ptr, ec] = std::from_chars(value.data(), end, ms);
          ec == std::errc{} and ptr == end and ms > 0) {
        interval = std::chrono::milliseconds{ms};
      }
    }
    return std::min(std::chrono::milliseconds{1'000}, interval / 4);
  }

  /// Waits a moment for budget or queue space to free up.
  ///
  /// Until `grace_deadline`, this only sleeps briefly. After it, the wait
  /// pauses the assignment and polls, see `poll_paused`.
  auto wait_for_capacity(SubscriptionSource& source,
                         std::chrono::steady_clock::time_point grace_deadline,
                         std::vector<TopicPartition>& eof_partitions,
                         bool allow_rebalance) const
    -> Task<Option<std::string>> {
    // A stopped queue returns from polls right away, which would spin while
    // a batch that carries an error waits for downstream to deliver it.
    if (std::chrono::steady_clock::now() < grace_deadline
        or (*source.queue)->is_stopped()) {
      co_await folly::coro::sleep(5ms);
      co_return None{};
    }
    co_return co_await poll_paused(source, eof_partitions, 100ms,
                                   allow_rebalance);
  }

  /// Enqueues one source batch while honoring prefetch-byte budget.
  ///
  /// With a `paused_source`, waiting for budget or queue space pauses the
  /// assignment and keeps polling, so that the consumer stays in its group
  /// for as long as downstream backpressure lasts. Waits shorter than
  /// `pause_grace` do neither, see there. See `poll_paused` for
  /// `allow_rebalance`.
  auto enqueue_fetched_batch(MessageBatch fetched,
                             SubscriptionSource* paused_source = nullptr,
                             bool allow_rebalance = false) const -> Task<bool> {
    read_bytes_counter_.add(static_cast<uint64_t>(fetched.payload_bytes));
    auto const grace_deadline
      = paused_source
          ? std::chrono::steady_clock::now() + pause_grace(*paused_source)
          : std::chrono::steady_clock::time_point{};
    auto reserved_bytes = fetched.payload_bytes;
    if (reserved_bytes > 0 or args_.schema_registry) {
      auto acquired = false;
      if (paused_source) {
        while (not is_pipeline_stopping() or fetched.fatal_error) {
          if (try_acquire_prefetch_budget(reserved_bytes)) {
            acquired = true;
            break;
          }
          if (auto error = co_await wait_for_capacity(
                *paused_source, grace_deadline, fetched.eof_partitions,
                allow_rebalance)) {
            fetched.fatal_error = std::move(error);
          }
        }
      } else {
        acquired = co_await acquire_prefetch_budget(reserved_bytes);
      }
      if (not acquired) {
        co_return false;
      }
      if (is_pipeline_stopping() and not fetched.fatal_error) {
        release_prefetch_budget(reserved_bytes);
        co_return false;
      }
    }
    auto release_budget = tenzir::detail::scope_guard{
      [this, reserved_bytes]() noexcept {
        release_prefetch_budget(reserved_bytes);
      },
    };
    auto has_fatal = fetched.fatal_error.has_value();
    auto reached_count = fetched.reached_count;
    if (paused_source) {
      while (not runtime_.message_queue->try_enqueue(std::move(fetched))) {
        if (auto error = co_await wait_for_capacity(
              *paused_source, grace_deadline, fetched.eof_partitions,
              allow_rebalance)) {
          fetched.fatal_error = std::move(error);
          has_fatal = true;
        }
        if (is_pipeline_stopping() and not fetched.fatal_error) {
          co_return false;
        }
      }
    } else {
      co_await runtime_.message_queue->enqueue(std::move(fetched));
    }
    release_budget.disable();
    if (has_fatal or reached_count) {
      request_pipeline_stop();
      co_return false;
    }
    co_return not is_pipeline_stopping();
  }

  /// Resolves schemas on its own task; the fetcher keeps polling while paused.
  auto resolve_avro_loop(Box<AvroRegistry> registry,
                         std::shared_ptr<AvroQueues> queues) const
    -> Task<void> {
    auto parent = co_await folly::coro::co_current_cancellation_token;
    auto token
      = folly::cancellation_token_merge(parent, queues->stop.getToken());
    try {
      co_await folly::coro::co_withCancellation(
        token, resolve_avro_batches(std::move(registry), queues));
    } catch (folly::OperationCancelled const&) {
      if (parent.isCancellationRequested()) {
        throw;
      }
    }
  }

  auto resolve_avro_batches(Box<AvroRegistry> registry,
                            std::shared_ptr<AvroQueues> queues) const
    -> Task<void> {
    while (auto fetched = co_await queues->requests.dequeue()) {
      if (not fetched->fatal_error) {
        auto prepare = [&]() -> Task<Result<void, std::string>> {
          for (auto& message : fetched->messages) {
            if (message.is_tombstone()) {
              fetched->avro_decoders.emplace_back(None{});
              fetched->avro_payload_offsets.push_back(0);
              continue;
            }
            CO_TRY(auto payload, message.payload());
            CO_TRY(auto header, message.last_header("__value_schema_id"));
            auto envelope_result = avro_envelope(payload, header);
            if (not envelope_result) {
              fetched->diagnostics.push_back(skipped_avro_message(
                message, std::move(envelope_result).unwrap_err(),
                args_.schema_registry->get_location()));
              // Like tombstones, malformed records emit no event but still
              // count towards the limit and advance the committable offset.
              fetched->avro_decoders.emplace_back(None{});
              fetched->avro_payload_offsets.push_back(0);
              continue;
            }
            auto envelope = std::move(envelope_result).unwrap();
            CO_TRY(auto decoder,
                   co_await registry->resolve(envelope.schema_path));
            fetched->avro_decoders.emplace_back(std::move(decoder));
            fetched->avro_payload_offsets.push_back(envelope.payload_offset);
          }
          co_return {};
        };
        auto prepared = co_await prepare();
        if (not prepared) {
          auto const& message
            = fetched->messages[fetched->avro_decoders.size()];
          fetched->fatal_error
            = fmt::format("failed to resolve Avro schema in topic {} "
                          "partition {} at offset {}: {}",
                          message.topic(), message.partition(),
                          message.offset(), std::move(prepared).unwrap_err());
        }
      }
      co_await queues->replies.enqueue(std::move(*fetched));
    }
  }

  /// Polls one subscribed source and hands message batches to the build stage.
  auto fetch_loop(size_t source_index,
                  std::shared_ptr<AvroQueues> avro_queues) const -> Task<void> {
    auto retire = tenzir::detail::scope_guard{[this]() noexcept {
      runtime_.live_fetchers.fetch_sub(1);
    }};
    auto finish_fetcher = [this, &retire]() -> Task<void> {
      if (runtime_.live_fetchers.load() == 1) {
        co_await close_message_queue();
      }
      retire.trigger();
      co_return;
    };
    if (not runtime_.message_queue or source_index >= runtime_.sources.size()) {
      co_await finish_fetcher();
      co_return;
    }
    auto& source = runtime_.sources[source_index];
    if (not source.queue) {
      co_await finish_fetcher();
      co_return;
    }
    try {
      while (not is_pipeline_stopping()) {
        auto max_messages = fetch_batch_size_limit();
        if (max_messages == 0) {
          request_pipeline_stop();
          break;
        }
        auto generation_before
          = source.source_consumer->consumer_cfg.assignment_generation->load(
            std::memory_order_acquire);
        auto pending_messages
          = co_await collect_fetch_window(**source.queue, max_messages, source);
        if (pending_messages.empty() and is_pipeline_stopping()) {
          break;
        }
        auto assignment_change = take_assignment_change(source);
        if (pending_messages.empty() and not assignment_change) {
          continue;
        }
        auto fetched
          = to_fetched_batch(std::move(pending_messages), assignment_change);
        if (not fetched) {
          continue;
        }
        fetched->fetch_generation = generation_before;
        if (avro_queues) {
          auto generation
            = source.source_consumer->consumer_cfg.assignment_generation->load(
              std::memory_order_acquire);
          fetched->assignment_generation = generation;
          // The first assignment is expected during the initial poll. Any
          // additional change can invalidate records already in this window.
          if (generation_before != generation
              and (generation_before != 0 or generation > 1)) {
            fetched->fatal_error
              = "Kafka assignment changed while collecting an Avro batch";
          }
        }
        auto resume = tenzir::detail::scope_guard{[&]() noexcept {
          if (avro_queues or source.paused) {
            std::ignore = set_consumer_paused(source, false);
          }
        }};
        if (avro_queues and not fetched->fatal_error) {
          auto polling_error = set_consumer_paused(source, true);
          if (not polling_error) {
            co_await avro_queues->requests.enqueue(std::move(*fetched));
            auto eof_partitions = std::vector<TopicPartition>{};
            auto token = co_await folly::coro::co_current_cancellation_token;
            while (true) {
              try {
                fetched
                  = co_await avro_queues->replies.co_try_dequeue_for(100ms);
                break;
              } catch (folly::OperationCancelled const&) {
                if (token.isCancellationRequested()) {
                  throw;
                }
              }
              if (is_pipeline_stopping()) {
                avro_queues->stop.requestCancellation();
                fetched.reset();
                break;
              }
              if (auto error
                  = co_await poll_paused(source, eof_partitions, 0ms)) {
                polling_error = std::move(error);
              }
            }
            if (not fetched) {
              break;
            }
            fetched->eof_partitions.append_range(eof_partitions
                                                 | std::views::as_rvalue);
          }
          if (polling_error) {
            fetched->fatal_error = std::move(polling_error);
          }
        }
        auto keep_fetching = co_await enqueue_fetched_batch(
          std::move(*fetched), &source, not avro_queues);
        if (keep_fetching and (avro_queues or source.paused)) {
          auto error = set_consumer_paused(source, false);
          resume.disable();
          if (error) {
            auto failed = MessageBatch{};
            failed.fatal_error = std::move(error);
            std::ignore = co_await enqueue_fetched_batch(
              std::move(failed), &source, not avro_queues);
            break;
          }
        }
        if (not keep_fetching) {
          break;
        }
      }
    } catch (folly::OperationCancelled const&) {
      request_pipeline_stop();
    }
    if (avro_queues) {
      avro_queues->stop.requestCancellation();
      runtime_.message_queue_closed.store(true);
      auto sentinel_sent = false;
      // Reaching count or EOF stops fetching, not group maintenance. Keep
      // polling until every accepted frame has been delivered and committed.
      auto eof_partitions = std::vector<TopicPartition>{};
      while (true) {
        if (not sentinel_sent) {
          sentinel_sent = runtime_.message_queue->try_enqueue(None{});
        }
        auto drained = false;
        {
          auto guard = std::scoped_lock{runtime_.prefetch_budget_mutex};
          drained = runtime_.in_flight_avro_batches == 0
                    and not runtime_.builder_running.load();
        }
        if (drained) {
          break;
        }
        if (auto error = co_await poll_paused(source, eof_partitions)) {
          auto frame = EventsFrame{};
          frame.fatal_error = std::move(error);
          co_await runtime_.table_slice_queue->enqueue(std::move(frame));
          break;
        }
      }
    }
    co_await finish_fetcher();
    if (avro_queues) {
      co_await runtime_.table_slice_queue->enqueue(None{});
    }
  }

  /// Runs one CPU-stage worker that builds events from source batches.
  auto build_loop() const -> Task<void> {
    if (not runtime_.message_queue or not runtime_.table_slice_queue) {
      runtime_.builder_running.store(false);
      co_return;
    }
    auto builder_dh = BufferingDiagnosticHandler{};
    auto settings = nova::EventBuilder::Settings{};
    settings.default_schema_name = args_.schema_registry ? "tenzir.kafka.avro"
                                   : not args_.schema_name.empty()
                                     ? args_.schema_name
                                   : args_._json ? "tenzir.unknown"
                                                 : "tenzir.kafka";
    settings.infer_types = args_._infer_types;
    settings.infer_unparsed_under = args_.infer_under;
    auto builder = nova::EventBuilder::make(std::move(settings), builder_dh);
    if (not builder) {
      runtime_.builder_running.store(false);
      co_await runtime_.table_slice_queue->enqueue(None{});
      co_return;
    }
    auto parser = simdjson::ondemand::parser{};
    try {
      while (auto next = co_await runtime_.message_queue->dequeue()) {
        auto fetched = std::move(*next);
        auto release_budget = tenzir::detail::scope_guard{
          [this, bytes = fetched.payload_bytes]() noexcept {
            release_prefetch_budget(bytes);
          },
        };
        auto frame = EventsFrame{};
        frame.diagnostics = std::move(fetched.diagnostics);
        frame.assignment_generation = fetched.assignment_generation;
        frame.fetch_generation = fetched.fetch_generation;
        frame.eof_partitions = std::move(fetched.eof_partitions);
        frame.fatal_error = std::move(fetched.fatal_error);
        frame.assignment_change = fetched.assignment_change;
        if (args_.schema_registry and frame.fatal_error) {
          frame.reserved_bytes = fetched.payload_bytes;
          co_await runtime_.table_slice_queue->enqueue(std::move(frame));
          release_budget.disable();
          continue;
        }
        auto buffered_avro_bytes = size_t{0};
        // The payload bytes of the messages in the builder that became
        // events, which count once the events are emitted.
        auto event_bytes = uint64_t{0};
        auto avro_schema = Option<type>{};
        auto flush_avro = [&]() -> Task<void> {
          if (builder->length() > 0) {
            auto ready = EventsFrame{};
            ready.assignment_generation = fetched.assignment_generation;
            ready.events.push_back(builder->finish());
            ready.payload_bytes = std::exchange(event_bytes, uint64_t{0});
            // Commit offsets only after the entire fetched batch is decoded.
            co_await runtime_.table_slice_queue->enqueue(std::move(ready));
          }
          buffered_avro_bytes = 0;
        };
        for (auto i = size_t{0}; i < fetched.messages.size(); ++i) {
          auto& message = fetched.messages[i];
          auto payload = message.payload();
          if (payload.is_err()) {
            frame.fatal_error = fmt::format(
              "invalid kafka payload in partition {} at offset {}: {}",
              message.partition(), message.offset(),
              std::move(payload).unwrap_err());
            break;
          }
          auto bytes = std::move(payload).unwrap();
          if (args_.schema_registry) {
            if (fetched.avro_decoders[i]) {
              auto avro_payload
                = bytes.subspan(fetched.avro_payload_offsets[i]);
              auto decoded
                = (*fetched.avro_decoders[i])->decode(avro_payload, true);
              if (not decoded) {
                frame.diagnostics.push_back(
                  skipped_avro_message(message, std::move(decoded).unwrap_err(),
                                       args_.schema_registry->get_location()));
                frame.max_offsets[TopicPartition{message.topic(),
                                                 message.partition()}]
                  = message.offset();
                ++frame.message_count;
                continue;
              }
              auto value = std::move(decoded).unwrap();
              if (not avro_schema or *avro_schema != value.schema) {
                co_await flush_avro();
                avro_schema = std::move(value.schema);
              }
              if (buffered_avro_bytes + value.approx_bytes > 16_Mi) {
                co_await flush_avro();
              }
              buffered_avro_bytes += value.approx_bytes;
              if (auto const* decoded_record = try_as<record>(&value.value)) {
                auto event = builder->event();
                for (auto const& [name, field] : *decoded_record) {
                  append_avro(field, event.field(name));
                }
              } else {
                append_avro(value.value, builder->event().field("value"));
              }
              event_bytes += bytes.size();
              if (builder->length() >= 1024) {
                co_await flush_avro();
              }
            }
          } else {
            auto text = std::string_view{
              reinterpret_cast<char const*>(bytes.data()), bytes.size()};
            if (args_._json) {
              auto const length_before = builder->length();
              auto json = simdjson::padded_string{text};
              auto documents = simdjson::ondemand::document_stream{};
              auto error = parser
                             .iterate_many(json.data(), json.size(),
                                           std::max(json.size(), size_t{10_Mi}))
                             .get(documents);
              if (error) {
                diagnostic::warning("invalid JSON: {}", error_message(error))
                  .emit(builder_dh);
              } else {
                for (auto document : documents) {
                  if (document.error()) {
                    diagnostic::warning("invalid JSON: {}",
                                        error_message(document.error()))
                      .emit(builder_dh);
                    break;
                  }
                  auto object = document.get_object();
                  if (object.error()) {
                    diagnostic::warning("expected a JSON object")
                      .emit(builder_dh);
                    continue;
                  }
                  append_json_object(object.value_unsafe(), builder->event(),
                                     builder_dh);
                }
              }
              if (builder->length() > length_before) {
                event_bytes += bytes.size();
              }
            } else {
              builder->event().field("message").data(text);
              event_bytes += bytes.size();
            }
          }
          frame.max_offsets[TopicPartition{message.topic(), message.partition()}]
            = message.offset();
          ++frame.message_count;
        }
        if (builder->length() > 0) {
          frame.events.push_back(builder->finish());
          frame.payload_bytes = std::exchange(event_bytes, uint64_t{0});
        }
        if (not builder_dh.empty()) {
          frame.diagnostics.append_range(builder_dh.drain()
                                         | std::views::as_rvalue);
        }
        if (args_.schema_registry) {
          frame.reserved_bytes = fetched.payload_bytes;
        }
        co_await runtime_.table_slice_queue->enqueue(std::move(frame));
        if (args_.schema_registry) {
          release_budget.disable();
        }
      }
      if (builder->length() > 0) {
        auto frame = EventsFrame{};
        frame.events.push_back(builder->finish());
        co_await runtime_.table_slice_queue->enqueue(std::move(frame));
      }
    } catch (folly::OperationCancelled const&) {
      request_pipeline_stop();
    }
    runtime_.builder_running.store(false);
    if (not args_.schema_registry) {
      co_await runtime_.table_slice_queue->enqueue(None{});
    }
  }

  /// Drops pending offsets fetched before the most recent revoke.
  ///
  /// Returns the generation of that revoke. Commits run this too, because a
  /// checkpoint or the end of the stream can commit without a new batch.
  auto drop_stale_pending_offsets() -> uint64_t {
    auto const revoked = last_revoke_generation();
    if (pending_fetch_generation_ and *pending_fetch_generation_ < revoked) {
      pending_commit_offsets_.clear();
      pending_fetch_generation_.reset();
    }
    return revoked;
  }

  /// Moves per-partition offsets from one emitted batch into commit state.
  ///
  /// Offsets fetched before the most recent revoke are dropped, also when the
  /// partition came back since: another member may have owned it in between
  /// and committed further, and committing these would move the group's
  /// position backwards. Their messages get reprocessed instead.
  auto record_pending_offsets(TopicPartitionOffsets const& offsets,
                              uint64_t fetch_generation) -> void {
    if (not commit_offsets_) {
      return;
    }
    auto const revoked = drop_stale_pending_offsets();
    if (fetch_generation < revoked) {
      // Routine after a rebalance, so this is not worth a diagnostic.
      TENZIR_VERBOSE("from_kafka: dropped offsets of a batch fetched before "
                     "the latest revoke");
      return;
    }
    for (auto const& [partition, offset] : offsets) {
      pending_commit_offsets_[partition] = offset + 1;
    }
    if (not pending_fetch_generation_) {
      pending_fetch_generation_ = fetch_generation;
    }
  }

  /// Reads the set of partitions the consumer owns right now.
  ///
  /// Returns `None` when there is no consumer to ask or librdkafka refused to
  /// answer, which callers must distinguish from an empty assignment.
  auto query_assigned_partitions(diagnostic_handler* dh) const
    -> Option<TopicPartitionSet> {
    if (runtime_.sources.empty() or not runtime_.sources[0].source_consumer) {
      return None{};
    }
    auto partitions = std::vector<RdKafka::TopicPartition*>{};
    auto err
      = runtime_.sources[0].source_consumer->consumer->assignment(partitions);
    auto guard = tenzir::detail::scope_guard{[&]() noexcept {
      RdKafka::TopicPartition::destroy(partitions);
    }};
    if (err != RdKafka::ERR_NO_ERROR) {
      if (dh) {
        diagnostic::warning("from_kafka: failed to get current assignment: {}",
                            RdKafka::err2str(err))
          .emit(*dh);
      }
      return None{};
    }
    auto assigned = TopicPartitionSet{};
    for (auto* partition : partitions) {
      if (partition == nullptr or partition->partition() < 0) {
        continue;
      }
      // A regex subscription spans topics, so only an exact subscription can
      // rule a partition out by name.
      if (not is_topic_regex(args_.topic)
          and partition->topic() != args_.topic) {
        continue;
      }
      assigned.insert(
        TopicPartition{partition->topic(), partition->partition()});
    }
    return assigned;
  }

  /// Re-reads the consumer's assignment and acts on what it now owns.
  ///
  /// `why` says how far the result may be trusted: a revoke leaves the
  /// consumer without partitions until the matching assign arrives, and under
  /// the eager rebalance protocol that means without *any* partitions, so
  /// concluding the run from it would truncate the stream.
  auto refresh_assigned_partitions(diagnostic_handler& dh,
                                   AssignmentRefresh why) -> void {
    auto queried = query_assigned_partitions(&dh);
    if (not queried) {
      return;
    }
    auto assigned = std::move(*queried);
    if (why == AssignmentRefresh::assigned) {
      drop_offsets_of_lost_partitions(assigned);
    }
    if (not args_.exit or is_topic_regex(args_.topic)) {
      return;
    }
    auto finished = false;
    switch (why) {
      case AssignmentRefresh::assigned:
        finished = eof_tracker_.assign(std::move(assigned));
        break;
      case AssignmentRefresh::revoked:
        eof_tracker_.revoke(std::move(assigned));
        break;
      case AssignmentRefresh::stale:
        finished = eof_tracker_.resync(std::move(assigned));
        break;
    }
    if (finished) {
      request_eof_exit();
    }
  }

  /// Forgets the uncommitted offsets of partitions this member no longer owns.
  ///
  /// Only the owner of a partition may commit its offset, so an offset left
  /// over from a previous assignment can never be stored — it would just fail
  /// every commit it joins. The member that took the partition over resumes
  /// from the group's committed offset and commits its own progress, so those
  /// messages are reprocessed rather than lost.
  auto drop_offsets_of_lost_partitions(TopicPartitionSet const& assigned)
    -> void {
    auto dropped = size_t{0};
    for (auto it = pending_commit_offsets_.begin();
         it != pending_commit_offsets_.end();) {
      if (assigned.contains(it->first)) {
        ++it;
        continue;
      }
      it = pending_commit_offsets_.erase(it);
      ++dropped;
    }
    if (dropped > 0) {
      // Routine during a rebalance, so this is not worth a diagnostic.
      TENZIR_VERBOSE("from_kafka: dropped uncommitted offsets for {} partition "
                     "(s) that left this consumer",
                     dropped);
    }
  }

  /// Tracks partition EOF notifications and marks the source done if complete.
  auto mark_partition_eof(TopicPartition const& partition) -> void {
    if (not args_.exit) {
      return;
    }
    if (eof_tracker_.mark_eof(partition)) {
      request_eof_exit();
    }
  }

  /// Winds the run down after every assigned partition reached its end.
  auto request_eof_exit() -> void {
    // Don't set done_ here; let the pipeline drain so the build_loop
    // can finalize and flush any buffered data from the builder.
    request_pipeline_stop();
  }

  FromKafkaArgs args_;
  OptimizationMode optimization_mode_ = OptimizationMode::ordered;
  size_t worker_batch_size_ = 1;
  mutable RuntimeState runtime_;
  // Number of records emitted so far; used for `count=` resumption.
  size_t emitted_messages_ = 0;
  // Invariant: committed offsets are stored as "next offset to consume".
  TopicPartitionOffsets pending_commit_offsets_;
  // Runtime-only: generations belong to one consumer instance, not snapshots.
  Option<uint64_t> pending_commit_generation_;
  // The fetch generation of the oldest offset in `pending_commit_offsets_`.
  Option<uint64_t> pending_fetch_generation_;
  // Set once the group membership was closed; commits are impossible after.
  bool consumer_closed_ = false;
  // Decides when every partition this instance owns reached its end. Only
  // maintained for `exit=true`, and refreshed lazily: on a rebalance, and when
  // an EOF for a partition outside the known assignment arrives.
  EofTracker eof_tracker_;
  // What the connector said to connect with, if there is one.
  Option<nova::Record> connected_options_;
  // Whether the connector wants the offsets committed.
  bool commit_offsets_ = true;
  mutable MetricsCounter read_bytes_counter_;
  mutable MetricsCounter read_events_counter_;
  /// The ingress meters, or the internal ones if the cluster is internal.
  Meter events_in_;
  Meter bytes_in_;
  /// Counts nothing if the cluster is internal.
  Meter transport_bytes_in_;
  bool done_ = false;
};

/// Plugin entrypoint that parses `from_kafka` arguments and builds operators.
class FromKafkaPlugin final : public virtual OperatorPlugin {
public:
  auto initialize(record const& unused_plugin_config,
                  record const& global_config) -> caf::error override {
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
      auto const* plugin_config = try_as<record>(&ptr->second);
      if (not plugin_config) {
        return;
      }
      auto kafka_config_ptr = plugin_config->find("kafka");
      if (kafka_config_ptr == plugin_config->end()) {
        return;
      }
      auto const* kafka_config = try_as<record>(&kafka_config_ptr->second);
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
    source_global_defaults() = std::move(defaults);
    return caf::none;
  }

  auto name() const -> std::string override {
    return "from_kafka";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromKafkaArgs, FromKafka, FromKafkaEvents>{};
    d.positional("topic", &FromKafkaArgs::topic);
    d.named("count", &FromKafkaArgs::count);
    auto exit_arg = d.named("exit", &FromKafkaArgs::exit);
    auto offset_arg = d.named("offset", &FromKafkaArgs::offset);
    auto optimization_arg
      = d.named_optional("_optimization", &FromKafkaArgs::_optimization);
    d.named("options", &FromKafkaArgs::options);
    d.named("aws_region", &FromKafkaArgs::aws_region);
    d.named("aws_iam", &FromKafkaArgs::aws_iam);
    auto batch_size_arg
      = d.named_optional("batch_size", &FromKafkaArgs::batch_size);
    auto worker_batch_size_arg = d.named_optional(
      "_worker_batch_size", &FromKafkaArgs::_worker_batch_size);
    auto prefetch_batches_arg = d.named_optional(
      "_prefetch_batches", &FromKafkaArgs::_prefetch_batches);
    auto prefetch_bytes_arg
      = d.named_optional("_prefetch_bytes", &FromKafkaArgs::_prefetch_bytes);
    auto batch_timeout_arg
      = d.named_optional("_batch_timeout", &FromKafkaArgs::_batch_timeout);
    auto fetch_wait_timeout_arg = d.named_optional(
      "_fetch_wait_timeout", &FromKafkaArgs::_fetch_wait_timeout);
    auto schema_registry_arg
      = d.named("schema_registry", &FromKafkaArgs::schema_registry);
    auto schema_headers_arg = d.named("schema_registry_headers",
                                      &FromKafkaArgs::schema_registry_headers);
    auto schema_tls_arg
      = d.named("schema_registry_tls", &FromKafkaArgs::schema_registry_tls);
    auto json_arg = d.named_optional("_json", &FromKafkaArgs::_json);
    if (infers_types_by_default()) {
      d.named_flag_with_setter(
        "_raw", _::operator_plugin::Setter<located<bool>>{
                  [](Any& args, located<bool> value) {
                    if (value.inner) {
                      args.as<FromKafkaArgs>()._infer_types = false;
                    }
                  }});
    } else {
      d.named_optional("_infer_types", &FromKafkaArgs::_infer_types);
    }
    d.validate([=](DescribeCtx& ctx) -> Empty {
      auto registry = ctx.get(schema_registry_arg);
      if (registry) {
        if (auto json = ctx.get(json_arg); json and *json) {
          diagnostic::error(
            "`schema_registry` and `_json` are mutually exclusive")
            .primary(registry->get_location())
            .emit(ctx);
        }
      } else {
        if (auto headers = ctx.get(schema_headers_arg)) {
          diagnostic::error(
            "`schema_registry_headers` requires `schema_registry`")
            .primary(headers->get_location())
            .emit(ctx);
        }
        if (auto tls = ctx.get(schema_tls_arg)) {
          diagnostic::error("`schema_registry_tls` requires `schema_registry`")
            .primary(tls->source)
            .emit(ctx);
        }
      }
      auto mode = OptimizationMode::ordered;
      if (auto optimization = ctx.get(optimization_arg); optimization) {
        auto parsed = from_string<OptimizationMode>(*optimization);
        if (not parsed) {
          diagnostic::error("invalid `_optimization` value `{}`", *optimization)
            .primary(
              ctx.get_location(optimization_arg).value_or(location::unknown))
            .note("must be either `ordered` or `unordered`")
            .emit(ctx);
          return {};
        }
        mode = *parsed;
      }
      if (auto batch_size = ctx.get(batch_size_arg); batch_size) {
        if (*batch_size == 0) {
          diagnostic::error("`batch_size` must be greater than zero")
            .primary(
              ctx.get_location(batch_size_arg).value_or(location::unknown))
            .emit(ctx);
          return {};
        }
      }
      if (auto worker_batch_size = ctx.get(worker_batch_size_arg);
          worker_batch_size) {
        if (*worker_batch_size == 0) {
          diagnostic::error("`_worker_batch_size` must be greater than zero")
            .primary(ctx.get_location(worker_batch_size_arg)
                       .value_or(location::unknown))
            .emit(ctx);
          return {};
        }
      }
      if (auto prefetch_batches = ctx.get(prefetch_batches_arg);
          prefetch_batches) {
        if (*prefetch_batches == 0) {
          diagnostic::error("`_prefetch_batches` must be greater than zero")
            .primary(
              ctx.get_location(prefetch_batches_arg).value_or(location::unknown))
            .emit(ctx);
          return {};
        }
      }
      if (auto prefetch_bytes = ctx.get(prefetch_bytes_arg); prefetch_bytes) {
        if (*prefetch_bytes == 0) {
          diagnostic::error("`_prefetch_bytes` must be greater than zero")
            .primary(
              ctx.get_location(prefetch_bytes_arg).value_or(location::unknown))
            .emit(ctx);
          return {};
        }
      }
      if (auto batch_timeout = ctx.get(batch_timeout_arg); batch_timeout) {
        if (*batch_timeout <= duration::zero()) {
          diagnostic::error("`_batch_timeout` must be a positive duration")
            .primary(
              ctx.get_location(batch_timeout_arg).value_or(location::unknown))
            .emit(ctx);
          return {};
        }
      }
      if (auto fetch_wait_timeout = ctx.get(fetch_wait_timeout_arg);
          fetch_wait_timeout) {
        if (*fetch_wait_timeout <= duration::zero()) {
          diagnostic::error("`_fetch_wait_timeout` must be a positive duration")
            .primary(ctx.get_location(fetch_wait_timeout_arg)
                       .value_or(location::unknown))
            .emit(ctx);
          return {};
        }
      }
      if (auto offset = ctx.get(offset_arg); offset) {
        auto parsed = int64_t{};
        if (not parse_offset_value(*offset, parsed)) {
          diagnostic::error("invalid `offset` value")
            .primary(offset->source)
            .note("must be `beginning`, `end`, `stored`, `<offset>`, or "
                  "`-<offset>`")
            .emit(ctx);
          return {};
        }
      }
      if (mode == OptimizationMode::unordered) {
        if (ctx.get(exit_arg)) {
          diagnostic::error(
            "`_optimization=\"unordered\"` is incompatible with `exit`")
            .primary(
              ctx.get_location(optimization_arg).value_or(location::unknown))
            .emit(ctx);
          return {};
        }
      }
      return {};
    });
    // Every instance joins the same consumer group, so the broker splits the
    // subscribed partitions among them and each message is delivered exactly
    // once. Instances that end up without a partition finish immediately.
    // See `can_replicate` for the arguments that keep the operator sequential.
    d.parallelizable(can_replicate);
    return d.without_optimize();
  }
};

} // namespace

auto make_from_kafka_events(FromKafkaArgs args)
  -> Box<Operator<void, nova::Events>> {
  return Box<Operator<void, nova::Events>>{FromKafkaEvents{std::move(args)}};
}

} // namespace tenzir::plugins::kafka

TENZIR_REGISTER_PLUGIN(tenzir::plugins::kafka::FromKafkaPlugin)
