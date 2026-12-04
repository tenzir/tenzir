//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/query.hpp"

#include <tenzir/arc.hpp>
#include <tenzir/async/blocking_executor.hpp>
#include <tenzir/async/bounded_queue.hpp>
#include <tenzir/async/task.hpp>
#include <tenzir/box.hpp>
#include <tenzir/checked_math.hpp>
#include <tenzir/co_match.hpp>
#include <tenzir/defaults.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/detail/string.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/http.hpp>
#include <tenzir/http_pool.hpp>
#include <tenzir/nova/array_builder.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/operator/optimization.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/option.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/pushdown/planner.hpp>
#include <tenzir/pushdown/read.hpp>
#include <tenzir/si_literals.hpp>
#include <tenzir/startup_argument.hpp>
#include <tenzir/tls_options.hpp>
#include <tenzir/try.hpp>
#include <tenzir/version.hpp>

#include <fmt/format.h>
#include <folly/CancellationToken.h>
#include <folly/coro/WithCancellation.h>
#include <loki/push.hpp>
#include <proxygen/lib/http/HTTPMethod.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tenzir::plugins::loki {

namespace {

using namespace std::chrono_literals;
using namespace tenzir::si_literals;

constexpr auto default_page_size = int64_t{5'000};
constexpr auto min_page_size = int64_t{2};
constexpr auto max_page_size = int64_t{1'000'000};
constexpr auto min_step_duration = duration{1ms};
constexpr auto default_poll_interval = 1s;
constexpr auto default_live_delay = 5s;
constexpr auto default_lookback = 1h;
constexpr auto default_lookback_ns
  = std::chrono::duration_cast<std::chrono::nanoseconds>(default_lookback)
      .count();
constexpr auto max_response_bytes = size_t{128_Mi};
constexpr auto max_decoded_bytes = size_t{256_Mi};
constexpr auto max_materialized_batch_bytes = size_t{4_Mi};
constexpr auto message_queue_capacity = uint32_t{8};

using Headers = std::vector<http::Header>;

auto now_ns() -> int64_t {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
           std::chrono::system_clock::now().time_since_epoch())
    .count();
}

/// Validates and extracts a `tenant=` argument (`string` or `list<string>`).
auto parse_tenant_arg(data const& value, location source,
                      diagnostic_handler& dh)
  -> failure_or<std::vector<std::string>> {
  auto out = std::vector<std::string>{};
  auto check_tenant = [&](std::string const& tenant) -> failure_or<void> {
    if (not is_valid_tenant_id(tenant)) {
      diagnostic::error("invalid `tenant` value `{}`", tenant)
        .primary(source)
        .hint("tenant IDs must be 1–150 bytes of `[a-zA-Z0-9!\\-_.*'()]` and "
              "must not be `.` or `..`")
        .emit(dh);
      return failure::promise();
    }
    return {};
  };
  if (auto const* s = try_as<std::string>(value)) {
    TRY(check_tenant(*s));
    out.push_back(*s);
    return out;
  }
  if (auto const* lst = try_as<list>(value)) {
    for (auto const& item : *lst) {
      auto const* s = try_as<std::string>(item);
      if (not s) {
        diagnostic::error("`tenant` list elements must be strings")
          .primary(source)
          .emit(dh);
        return failure::promise();
      }
      TRY(check_tenant(*s));
      if (not std::ranges::contains(out, *s)) {
        out.push_back(*s);
      }
    }
    if (out.empty()) {
      diagnostic::error("`tenant` list must not be empty")
        .primary(source)
        .emit(dh);
      return failure::promise();
    }
    return out;
  }
  auto inferred = type::infer(value);
  diagnostic::error("expected `string` or `list<string>` for `tenant`")
    .primary(source, "got `{}`", inferred ? inferred->kind() : type_kind{})
    .emit(dh);
  return failure::promise();
}

/// Returns true if `headers=` may set `X-Scope-OrgID` at runtime.
/// Fails closed (returns true) when the expression is not a plain literal
/// record of direct fields (e.g. contains a record spread `...` or a dynamic
/// expression) so `where tenant` is kept local rather than risking a runtime
/// conflict with a resolved `X-Scope-OrgID` header.
auto headers_may_set_org_id(Option<StartupArgument<nova::Record>> const& arg)
  -> bool {
  if (not arg) {
    return false;
  }
  auto const& expr = arg->expression();
  if (auto const* rec = try_as<ast::record>(expr)) {
    for (auto const& item : rec->items) {
      auto const* field = try_as<ast::record::field>(item);
      if (not field) {
        // Record spread or unresolved item: cannot prove `X-Scope-OrgID` is
        // absent at plan time.
        return true;
      }
      if (detail::ascii_icase_equal(field->name.name, "x-scope-orgid")) {
        return true;
      }
    }
    return false;
  }
  if (auto const* c = try_as<ast::constant>(expr)) {
    auto const* r = try_as<record>(c->value);
    if (not r) {
      return true;
    }
    for (auto const& [name, _] : *r) {
      if (detail::ascii_icase_equal(name, "x-scope-orgid")) {
        return true;
      }
    }
    return false;
  }
  // Unresolved or dynamic expression: fail closed.
  return true;
}

struct FromLokiArgs {
  StartupArgument<nova::Secret> url;
  Option<located<std::string>> query;
  Option<located<data>> tenant;
  Option<located<time>> start;
  Option<located<time>> end;
  Option<located<time>> time_point;
  Option<located<std::string>> direction;
  Option<located<duration>> step;
  Option<located<int64_t>> page_size;
  Option<located<bool>> live;
  Option<located<duration>> poll_interval;
  Option<located<duration>> delay;
  Option<StartupArgument<nova::Record>> headers;
  Option<located<data>> tls;
  Option<located<duration>> timeout;
  Option<located<duration>> connection_timeout;
  Option<located<uint64_t>> max_retry_count;
  Option<located<duration>> retry_delay;
  Option<located<bool>> pushdown;
  location operator_location = location::unknown;
  OptimizationArgs<opt::Plan, opt::Projection> optimization;
};

auto make_plan_input(FromLokiArgs const& args) -> LokiPlanInput {
  auto input = LokiPlanInput{
    .raw_query = args.query ? Option<std::string>{args.query->inner} : None{},
    .has_explicit_tenant = args.tenant.has_value(),
    .has_static_org_id_header = headers_may_set_org_id(args.headers),
    .live = args.live ? args.live->inner : false,
    .instant = args.time_point.has_value(),
  };
  if (args.start) {
    input.explicit_start_ns = args.start->inner.time_since_epoch().count();
  }
  if (args.end) {
    input.explicit_end_ns = args.end->inner.time_since_epoch().count();
  }
  return input;
}

auto make_planner(FromLokiArgs const& args)
  -> pushdown::Planner<LokiQueryPlan> {
  return {
    .target = "Loki",
    .plan = [input = make_plan_input(args)](
              std::span<ir::QueryStage const> stages,
              std::monostate const*) -> Result<LokiQueryPlan, std::string> {
      return plan_loki_query(input, stages);
    },
  };
}

/// Top-level fields selected for stream output (`tenzir.loki`).
struct StreamFieldSelection {
  bool timestamp = true;
  bool labels = true;
  bool line = true;
  bool structured_metadata = true;
  bool tenant = true;
};

/// Top-level fields selected for metric output (`tenzir.loki.metric`).
struct MetricFieldSelection {
  bool timestamp = true;
  bool labels = true;
  bool value = true;
  bool tenant = true;
};

auto compute_stream_fields(Option<ir::OptimizeProjection> const& projection)
  -> StreamFieldSelection {
  auto cols = pushdown::read_projection(projection, {});
  if (not cols) {
    return StreamFieldSelection{};
  }
  auto sel = StreamFieldSelection{
    .timestamp = false,
    .labels = false,
    .line = false,
    .structured_metadata = false,
    .tenant = false,
  };
  for (auto const& name : *cols) {
    if (name == "timestamp") {
      sel.timestamp = true;
    } else if (name == "labels") {
      sel.labels = true;
    } else if (name == "line") {
      sel.line = true;
    } else if (name == "structured_metadata") {
      sel.structured_metadata = true;
    } else if (name == "tenant") {
      sel.tenant = true;
    }
  }
  return sel;
}

auto compute_metric_fields(Option<ir::OptimizeProjection> const& projection)
  -> MetricFieldSelection {
  auto cols = pushdown::read_projection(projection, {});
  if (not cols) {
    return MetricFieldSelection{};
  }
  auto sel = MetricFieldSelection{
    .timestamp = false,
    .labels = false,
    .value = false,
    .tenant = false,
  };
  for (auto const& name : *cols) {
    if (name == "timestamp") {
      sel.timestamp = true;
    } else if (name == "labels") {
      sel.labels = true;
    } else if (name == "value") {
      sel.value = true;
    } else if (name == "tenant") {
      sel.tenant = true;
    }
  }
  return sel;
}

auto write_merged_labels(nova::FieldBuilder builder,
                         std::vector<Label> const& stream_labels,
                         std::vector<Label> const& parsed_labels) -> void {
  auto labels_rec = builder.record();
  if (parsed_labels.empty()) {
    for (auto const& label : stream_labels) {
      labels_rec.field(label.name).data(std::string_view{label.value});
    }
    return;
  }
  // Both vectors are sorted by name. Merge in sorted order with `parsed`
  // overriding colliding keys to match Loki pipeline label mutation semantics.
  auto si = size_t{0};
  auto pi = size_t{0};
  while (si < stream_labels.size() and pi < parsed_labels.size()) {
    if (stream_labels[si].name < parsed_labels[pi].name) {
      labels_rec.field(stream_labels[si].name)
        .data(std::string_view{stream_labels[si].value});
      ++si;
    } else if (parsed_labels[pi].name < stream_labels[si].name) {
      labels_rec.field(parsed_labels[pi].name)
        .data(std::string_view{parsed_labels[pi].value});
      ++pi;
    } else {
      labels_rec.field(parsed_labels[pi].name)
        .data(std::string_view{parsed_labels[pi].value});
      ++si;
      ++pi;
    }
  }
  while (si < stream_labels.size()) {
    labels_rec.field(stream_labels[si].name)
      .data(std::string_view{stream_labels[si].value});
    ++si;
  }
  while (pi < parsed_labels.size()) {
    labels_rec.field(parsed_labels[pi].name)
      .data(std::string_view{parsed_labels[pi].value});
    ++pi;
  }
}

auto build_stream_events(std::span<QueryStreamRow const> rows,
                         StreamFieldSelection const& fields) -> nova::Events {
  auto builder = nova::ArrayBuilder<nova::Record>{};
  for (auto const& row : rows) {
    auto rec = builder.record();
    if (fields.timestamp) {
      rec.field("timestamp").data(time{duration{row.timestamp_ns}});
    }
    if (fields.labels) {
      write_merged_labels(rec.field("labels"), row.stream->labels,
                          row.parsed_labels);
    }
    if (fields.line) {
      rec.field("line").data(std::string_view{row.line});
    }
    if (fields.structured_metadata) {
      if (row.structured_metadata.empty()) {
        rec.field("structured_metadata").null();
      } else {
        auto sm_rec = rec.field("structured_metadata").record();
        for (auto const& pair : row.structured_metadata) {
          sm_rec.field(pair.name).data(std::string_view{pair.value});
        }
      }
    }
    if (fields.tenant) {
      if (row.stream->tenant) {
        rec.field("tenant").data(std::string_view{*row.stream->tenant});
      } else {
        rec.field("tenant").null();
      }
    }
  }
  auto const length = builder.length();
  auto data = std::move(builder).finish();
  return nova::Events{
    std::move(data),
    nova::storage::BitMap{length, true},
    nova::Events::Meta::make_empty(length, "tenzir.loki"),
  };
}

auto build_metric_events(std::span<QueryMetricRow const> rows,
                         MetricFieldSelection const& fields) -> nova::Events {
  auto builder = nova::ArrayBuilder<nova::Record>{};
  for (auto const& row : rows) {
    auto rec = builder.record();
    if (fields.timestamp) {
      rec.field("timestamp").data(time{duration{row.timestamp_ns}});
    }
    if (fields.labels) {
      auto labels_rec = rec.field("labels").record();
      for (auto const& label : row.metric->labels) {
        labels_rec.field(label.name).data(std::string_view{label.value});
      }
    }
    if (fields.value) {
      rec.field("value").data(row.value);
    }
    if (fields.tenant) {
      if (row.metric->tenant) {
        rec.field("tenant").data(std::string_view{*row.metric->tenant});
      } else {
        rec.field("tenant").null();
      }
    }
  }
  auto const length = builder.length();
  auto data = std::move(builder).finish();
  return nova::Events{
    std::move(data),
    nova::storage::BitMap{length, true},
    nova::Events::Meta::make_empty(length, "tenzir.loki.metric"),
  };
}

/// Evaluates `headers=` at startup without emitting source-line excerpts that
/// could leak inline credentials or secret values into diagnostics.
auto resolve_query_headers(OpCtx& ctx, FromLokiArgs const& args,
                           bool has_managed_tenant, bool tenant_from_pushdown,
                           Headers& resolved_headers,
                           Option<std::vector<std::string>>& static_org_tenants)
  -> Task<failure_or<void>> {
  if (not args.headers) {
    co_return {};
  }
  CO_TRY(auto headers, co_await args.headers->evaluate(ctx));
  auto seen_org_id = false;
  auto invalid = false;
  for (auto const& [name, _] : headers) {
    if (not is_valid_header_name(name)) {
      diagnostic::error("`from_loki` received an invalid HTTP header name")
        .note("HTTP header names must contain RFC 9110 token characters only")
        .emit(ctx);
      invalid = true;
      continue;
    }
    if (is_query_reserved_header(name, has_managed_tenant)) {
      auto diag
        = diagnostic::error("`from_loki` header `{}` is reserved", name);
      if (detail::ascii_icase_equal(name, "x-scope-orgid")) {
        if (tenant_from_pushdown) {
          diag = std::move(diag).note(
            "`X-Scope-OrgID` conflicts with a pushed `where tenant` filter");
          if (args.query) {
            diag = std::move(diag).hint(
              "remove `X-Scope-OrgID` from `headers` or set `pushdown=false`");
          } else {
            diag = std::move(diag).hint(
              "remove `X-Scope-OrgID` from `headers`, or pass `query=` with "
              "`pushdown=false`");
          }
        } else {
          diag = std::move(diag).note(
            "`X-Scope-OrgID` is managed by `from_loki` when `tenant` is "
            "specified");
        }
      } else {
        diag = std::move(diag).note("this header is managed by `from_loki`");
      }
      std::move(diag).emit(ctx);
      invalid = true;
      continue;
    }
    if (detail::ascii_icase_equal(name, "x-scope-orgid")) {
      if (seen_org_id) {
        diagnostic::error(
          "`from_loki` received duplicate `X-Scope-OrgID` headers")
          .emit(ctx);
        invalid = true;
      }
      seen_org_id = true;
    }
  }
  if (invalid) {
    co_return failure::promise();
  }
  resolved_headers.reserve(headers.size());
  for (auto const& [name, value] : headers) {
    auto resolved_value = std::string{};
    if (auto const* str = try_as<nova::String>(&value)) {
      resolved_value = *str;
    } else if (auto const* secret = try_as<nova::Secret>(&value)) {
      auto revealed
        = nova::reveal_string(*secret, name, location::unknown, ctx.dh());
      if (not revealed) {
        co_return failure::promise();
      }
      resolved_value = std::move(*revealed);
    } else {
      diagnostic::error(
        "`from_loki` header `{}` value must be `string` or `secret`", name)
        .emit(ctx);
      invalid = true;
      continue;
    }
    if (not is_valid_header_value(resolved_value)) {
      diagnostic::error("`from_loki` HTTP header `{}` contains invalid control "
                        "characters",
                        name)
        .emit(ctx);
      invalid = true;
      continue;
    }
    if (detail::ascii_icase_equal(name, "x-scope-orgid")) {
      auto parsed = parse_query_org_id(resolved_value);
      if (parsed.is_err()) {
        diagnostic::error(
          "`from_loki` has an invalid Loki tenant ID in `X-Scope-OrgID` header")
          .note("tenant IDs must be 1..150 bytes of ASCII letters, digits, or "
                "`!`, `-`, `_`, `.`, `*`, `'`, `(`, `)`, optionally separated "
                "by `|`, and must not be `.` or `..`")
          .emit(ctx);
        invalid = true;
        continue;
      }
      static_org_tenants = std::move(parsed).unwrap();
    }
    resolved_headers.push_back({name, std::move(resolved_value)});
  }
  if (invalid) {
    co_return failure::promise();
  }
  co_return {};
}

struct BatchMessage {
  nova::Events events;
  uint64_t bytes = 0;
};

struct BytesMessage {
  uint64_t bytes = 0;
};

struct WarningMessage {
  std::string message;
};

struct ErrorMessage {
  std::string message;
  std::string hint;
  bool note_absorbed = false;
  uint64_t bytes = 0;
};

struct DoneMessage {};

using Message = variant<BatchMessage, BytesMessage, WarningMessage,
                        ErrorMessage, DoneMessage>;
// Multiple tasks produce onto this queue (`run_query_task`, `HttpPool`
// `on_retry`, and `stop()`), so use MPSC (`SingleProducer = false`).
using MessageQueue = BoundedQueue<Message, false, true>;

struct HttpFetchResult {
  uint16_t status_code = 0;
  std::string body;
};

struct HttpFetchFailure {
  std::string message;
  std::string hint;
  bool note_absorbed = false;
  uint64_t bytes = 0;
};

auto map_http_status_error(uint16_t status_code) -> HttpFetchFailure {
  if (status_code == 400) {
    return {
      .message
      = "`from_loki`: Loki rejected query request with HTTP status 400",
      .hint = "check LogQL syntax, label selectors, and time range",
      .note_absorbed = true,
    };
  }
  if (status_code == 401 or status_code == 403) {
    return {
      .message = fmt::format("`from_loki`: Loki authentication or "
                             "authorization failed with HTTP "
                             "status {}",
                             status_code),
      .hint = "check authentication headers and `tenant` / `X-Scope-OrgID` "
              "configuration",
    };
  }
  if (status_code == 404) {
    return {
      .message = "`from_loki`: Loki query endpoint not found (HTTP status 404)",
      .hint = "check the endpoint URL path (typically "
              "`/loki/api/v1/query_range`)",
    };
  }
  if (status_code == 429) {
    return {
      .message
      = "`from_loki`: Loki rate-limited query request with HTTP status 429",
      .hint = "the retry budget is exhausted; narrow the query or increase "
              "`retry_delay` / `max_retry_count`",
    };
  }
  if (status_code >= 500 and status_code <= 599) {
    return {
      .message = fmt::format("`from_loki`: Loki server error with HTTP status "
                             "{}",
                             status_code),
      .hint = "the retry budget is exhausted; check Loki service health",
    };
  }
  return {
    .message = fmt::format("`from_loki`: Loki query request returned "
                           "unexpected HTTP status {}",
                           status_code),
    .hint = "check that the URL targets a Grafana Loki HTTP query endpoint",
  };
}

/// Fetches one HTTP GET response with bounded body buffering, immediate
/// cancellation on non-200 status codes, and no post-header replay on terminal
/// responses (matching `to_loki`).
auto fetch_query_response(HttpPool& pool, std::string target,
                          Headers const& headers)
  -> Task<Result<HttpFetchResult, HttpFetchFailure>> {
  auto response_status = Option<uint16_t>{None{}};
  auto body = std::string{};
  auto bytes_received = uint64_t{0};
  auto too_large = false;
  auto make_headers = [headers, &response_status]()
    -> Task<Result<std::vector<http::Header>, std::string>> {
    if (response_status.has_value()) {
      co_return Err{std::string{"response status already received"}};
    }
    co_return headers;
  };
  auto callbacks = HttpStreamCallbacks{
    .on_headers =
      [&](http::Response const& resp) {
        if (resp.status_code >= 200) {
          response_status = resp.status_code;
          body.clear();
          bytes_received = 0;
          too_large = false;
        }
      },
    .on_body = [&](std::string chunk) -> Task<bool> {
      bytes_received += chunk.size();
      // Abort reading non-200 error bodies immediately so oversized or
      // secret-echoing error responses are never buffered in memory.
      if (response_status and *response_status != 200) {
        co_return true;
      }
      if (chunk.size() > max_response_bytes - body.size()) {
        too_large = true;
        co_return true;
      }
      body += chunk;
      co_return false;
    },
    .on_retry =
      [&]() {
        response_status = None{};
        body.clear();
        bytes_received = 0;
        too_large = false;
      },
    // Never replay once final non-retryable headers have arrived (e.g. a
    // terminal HTTP 400 followed by an immediate disconnect or empty body).
    .retry_after_headers = false,
  };
  auto result
    = co_await pool.stream_request(proxygen::HTTPMethod::GET, std::move(target),
                                   std::string{}, std::move(make_headers),
                                   std::move(callbacks));
  if (too_large) {
    co_return Err{HttpFetchFailure{
      .message = "`from_loki`: Loki query response exceeds 128 MiB limit",
      .hint = "reduce `page_size` or narrow the query time range",
      .bytes = bytes_received,
    }};
  }
  if (response_status and *response_status != 200) {
    auto err = map_http_status_error(*response_status);
    err.bytes = bytes_received;
    co_return Err{std::move(err)};
  }
  if (result.is_err()) {
    co_return Err{HttpFetchFailure{
      .message = fmt::format("`from_loki`: Loki query request failed: {}",
                             classify_transport_error(result.unwrap_err())),
      .hint = "check network connectivity, TLS settings, and Loki server "
              "availability",
      .bytes = bytes_received,
    }};
  }
  auto const final_status = result.unwrap().status_code;
  if (final_status != 200) {
    auto err = map_http_status_error(final_status);
    err.bytes = bytes_received;
    co_return Err{std::move(err)};
  }
  co_return HttpFetchResult{
    .status_code = final_status,
    .body = std::move(body),
  };
}

struct QueryTaskConfig {
  Box<HttpPool> pool;
  NormalizedQueryUrl endpoint;
  Headers headers;
  std::string logql;
  QueryDirection direction = QueryDirection::forward;
  Option<duration> step;
  uint64_t page_size = static_cast<uint64_t>(default_page_size);
  bool live = false;
  duration poll_interval = default_poll_interval;
  duration live_delay = default_live_delay;
  Option<int64_t> explicit_start_ns;
  Option<int64_t> explicit_end_ns;
  Option<int64_t> pushed_start_ns;
  Option<int64_t> pushed_end_ns;
  Option<int64_t> time_ns;
  Option<uint64_t> total_limit;
  TenantAttribution tenant_attribution;
  StreamFieldSelection stream_fields;
  MetricFieldSelection metric_fields;
};

/// Decodes a Loki JSON payload on the blocking executor so large responses
/// never stall async I/O or operator threads.
auto decode_http_payload(HttpFetchResult fetched,
                         TenantAttribution const& attribution)
  -> Task<Result<DecodedQueryResponse, std::string>> {
  co_return co_await spawn_blocking(
    [body = std::move(fetched.body),
     attribution]() -> Result<DecodedQueryResponse, std::string> {
      return decode_query_json(body, attribution, max_decoded_bytes);
    });
}

auto enqueue_stream_chunks(std::span<QueryStreamRow const> rows,
                           StreamFieldSelection const& fields,
                           uint64_t body_bytes, MessageQueue& queue)
  -> Task<void> {
  if (rows.empty()) {
    if (body_bytes > 0) {
      co_await queue.enqueue(BytesMessage{.bytes = body_bytes});
    }
    co_return;
  }
  auto const max_rows
    = std::max<size_t>(defaults::import::table_slice_size, size_t{1});
  auto credited_bytes = body_bytes;
  auto offset = size_t{0};
  while (offset < rows.size()) {
    auto const remaining = rows.subspan(offset);
    auto const count = next_stream_batch_count(
      remaining, max_rows, max_materialized_batch_bytes, fields.labels,
      fields.line, fields.structured_metadata, fields.tenant);
    co_await queue.enqueue(BatchMessage{
      .events = build_stream_events(remaining.first(count), fields),
      .bytes = std::exchange(credited_bytes, uint64_t{0}),
    });
    offset += count;
  }
}

auto enqueue_metric_chunks(std::span<QueryMetricRow const> rows,
                           MetricFieldSelection const& fields,
                           uint64_t body_bytes, MessageQueue& queue)
  -> Task<void> {
  if (rows.empty()) {
    if (body_bytes > 0) {
      co_await queue.enqueue(BytesMessage{.bytes = body_bytes});
    }
    co_return;
  }
  auto const max_rows
    = std::max<size_t>(defaults::import::table_slice_size, size_t{1});
  auto credited_bytes = body_bytes;
  auto offset = size_t{0};
  while (offset < rows.size()) {
    auto const remaining = rows.subspan(offset);
    auto const count = next_metric_batch_count(remaining, max_rows,
                                               max_materialized_batch_bytes,
                                               fields.labels, fields.tenant);
    co_await queue.enqueue(BatchMessage{
      .events = build_metric_events(remaining.first(count), fields),
      .bytes = std::exchange(credited_bytes, uint64_t{0}),
    });
    offset += count;
  }
}

auto run_query_task(QueryTaskConfig cfg, Arc<MessageQueue> queue)
  -> Task<void> {
  // Instant query mode (`time=` -> `/loki/api/v1/query`): single request.
  if (cfg.endpoint.kind == QueryEndpointKind::instant_query) {
    auto req = QueryRequestParams{
      .query = cfg.logql,
      .time_ns = cfg.time_ns,
      .limit = cfg.total_limit ? std::min(cfg.page_size, *cfg.total_limit)
                               : cfg.page_size,
      .direction = cfg.direction,
    };
    auto target = build_query_target(cfg.endpoint, req);
    auto fetched = co_await fetch_query_response(*cfg.pool, std::move(target),
                                                 cfg.headers);
    if (fetched.is_err()) {
      auto err = std::move(fetched).unwrap_err();
      co_await queue->enqueue(ErrorMessage{
        .message = std::move(err.message),
        .hint = std::move(err.hint),
        .note_absorbed = err.note_absorbed,
        .bytes = err.bytes,
      });
      co_await queue->enqueue(DoneMessage{});
      co_return;
    }
    auto resp = std::move(fetched).unwrap();
    auto const body_bytes = resp.body.size();
    auto decoded
      = co_await decode_http_payload(std::move(resp), cfg.tenant_attribution);
    if (decoded.is_err()) {
      co_await queue->enqueue(ErrorMessage{
        .message
        = fmt::format("`from_loki`: {}", std::move(decoded).unwrap_err()),
        .bytes = body_bytes,
      });
      co_await queue->enqueue(DoneMessage{});
      co_return;
    }
    co_await co_match(
      std::move(decoded).unwrap(),
      [&](DecodedStreams streams) -> Task<void> {
        std::ranges::stable_sort(streams.rows, {},
                                 &QueryStreamRow::timestamp_ns);
        auto rows = std::span<QueryStreamRow const>{streams.rows};
        if (cfg.total_limit and rows.size() > *cfg.total_limit) {
          rows = rows.first(*cfg.total_limit);
        }
        co_await enqueue_stream_chunks(rows, cfg.stream_fields, body_bytes,
                                       *queue);
      },
      [&](DecodedMetrics metrics) -> Task<void> {
        auto rows = std::span<QueryMetricRow const>{metrics.rows};
        if (cfg.total_limit and rows.size() > *cfg.total_limit) {
          rows = rows.first(*cfg.total_limit);
        }
        co_await enqueue_metric_chunks(rows, cfg.metric_fields, body_bytes,
                                       *queue);
      });
    co_await queue->enqueue(DoneMessage{});
    co_return;
  }
  // Bounded range query (`live=false`): compute default 1h source window
  // BEFORE intersecting with pushed `where timestamp` bounds.
  if (not cfg.live) {
    auto range
      = resolve_query_time_range(cfg.explicit_start_ns, cfg.explicit_end_ns,
                                 cfg.pushed_start_ns, cfg.pushed_end_ns,
                                 now_ns(), default_lookback_ns);
    if (range.is_err()) {
      co_await queue->enqueue(ErrorMessage{
        .message
        = fmt::format("`from_loki`: {}", std::move(range).unwrap_err()),
        .hint = "specify an explicit `start` timestamp",
      });
      co_await queue->enqueue(DoneMessage{});
      co_return;
    }
    auto const resolved = range.unwrap();
    if (resolved.empty) {
      co_await queue->enqueue(DoneMessage{});
      co_return;
    }
    auto const start_ns = resolved.start_ns;
    auto const end_ns = resolved.end_ns;
    auto paginator = QueryPaginator{cfg.direction, cfg.page_size, start_ns,
                                    end_ns, cfg.total_limit};
    while (true) {
      auto [req_start, req_end, req_limit] = paginator.next_page_params();
      auto req = QueryRequestParams{
        .query = cfg.logql,
        .start_ns = req_start,
        .end_ns = req_end,
        .limit = req_limit,
        .direction = cfg.direction,
        .step = cfg.step,
      };
      auto target = build_query_target(cfg.endpoint, req);
      auto fetched = co_await fetch_query_response(*cfg.pool, std::move(target),
                                                   cfg.headers);
      if (fetched.is_err()) {
        auto err = std::move(fetched).unwrap_err();
        co_await queue->enqueue(ErrorMessage{
          .message = std::move(err.message),
          .hint = std::move(err.hint),
          .note_absorbed = err.note_absorbed,
          .bytes = err.bytes,
        });
        co_await queue->enqueue(DoneMessage{});
        co_return;
      }
      auto resp = std::move(fetched).unwrap();
      auto const body_bytes = resp.body.size();
      auto decoded
        = co_await decode_http_payload(std::move(resp), cfg.tenant_attribution);
      if (decoded.is_err()) {
        co_await queue->enqueue(ErrorMessage{
          .message
          = fmt::format("`from_loki`: {}", std::move(decoded).unwrap_err()),
          .bytes = body_bytes,
        });
        co_await queue->enqueue(DoneMessage{});
        co_return;
      }
      auto stop_loop = false;
      co_await co_match(
        std::move(decoded).unwrap(),
        [&](DecodedMetrics metrics) -> Task<void> {
          // Enforce half-open `[start_ns, end_ns)` on range metric results
          // because Loki evaluates a step right at `end`.
          std::erase_if(metrics.rows, [&](QueryMetricRow const& row) {
            return row.timestamp_ns < start_ns or row.timestamp_ns >= end_ns;
          });
          auto rows = std::span<QueryMetricRow const>{metrics.rows};
          if (cfg.total_limit and rows.size() > *cfg.total_limit) {
            rows = rows.first(*cfg.total_limit);
          }
          co_await enqueue_metric_chunks(rows, cfg.metric_fields, body_bytes,
                                         *queue);
          stop_loop = true;
        },
        [&](DecodedStreams streams) -> Task<void> {
          auto page = paginator.consume_page(std::move(streams), req_limit);
          if (page.is_err()) {
            co_await queue->enqueue(ErrorMessage{
              .message
              = fmt::format("`from_loki`: {}", std::move(page).unwrap_err()),
              .hint = "increase `page_size` or narrow the query to fewer "
                      "streams",
              .bytes = body_bytes,
            });
            stop_loop = true;
            co_return;
          }
          auto result = std::move(page).unwrap();
          co_await enqueue_stream_chunks(result.rows, cfg.stream_fields,
                                         body_bytes, *queue);
          if (result.action == PageAction::done) {
            stop_loop = true;
          }
        });
      if (stop_loop) {
        break;
      }
    }
    co_await queue->enqueue(DoneMessage{});
    co_return;
  }
  // Live polling mode (`live=true`): poll `[cursor, now - delay)` with bounded
  // lateness, advancing `cursor` to `poll_end` after each drained window so
  // idle streams never accumulate unbounded query ranges and late arrivals
  // within `delay` are never skipped.
  auto const delay_ns
    = std::chrono::duration_cast<std::chrono::nanoseconds>(cfg.live_delay)
        .count();
  auto const live_start
    = cfg.explicit_start_ns and cfg.pushed_start_ns
        ? Option<int64_t>{std::max(*cfg.explicit_start_ns,
                                   *cfg.pushed_start_ns)}
        : (cfg.explicit_start_ns ? cfg.explicit_start_ns : cfg.pushed_start_ns);
  auto initial_start_ns = int64_t{0};
  if (live_start) {
    initial_start_ns = *live_start;
  } else {
    initial_start_ns = checked_sub(now_ns(), delay_ns)
                         .value_or(std::numeric_limits<int64_t>::min());
  }
  auto paginator = QueryPaginator{QueryDirection::forward, cfg.page_size,
                                  initial_start_ns, None{}, cfg.total_limit};
  while (paginator.remaining_limit() != uint64_t{0}) {
    auto const poll_end_ns = checked_sub(now_ns(), delay_ns);
    if (not poll_end_ns
        or (paginator.cursor_start_ns()
            and *poll_end_ns <= *paginator.cursor_start_ns())) {
      co_await sleep_for(cfg.poll_interval);
      continue;
    }
    paginator.set_live_end(*poll_end_ns);
    auto window_drained = false;
    while (paginator.remaining_limit() != uint64_t{0}) {
      auto [req_start, req_end, req_limit] = paginator.next_page_params();
      auto req = QueryRequestParams{
        .query = cfg.logql,
        .start_ns = req_start,
        .end_ns = req_end,
        .limit = req_limit,
        .direction = QueryDirection::forward,
      };
      auto target = build_query_target(cfg.endpoint, req);
      auto fetched = co_await fetch_query_response(*cfg.pool, std::move(target),
                                                   cfg.headers);
      if (fetched.is_err()) {
        auto err = std::move(fetched).unwrap_err();
        co_await queue->enqueue(ErrorMessage{
          .message = std::move(err.message),
          .hint = std::move(err.hint),
          .note_absorbed = err.note_absorbed,
          .bytes = err.bytes,
        });
        co_await queue->enqueue(DoneMessage{});
        co_return;
      }
      auto resp = std::move(fetched).unwrap();
      auto const body_bytes = resp.body.size();
      auto decoded
        = co_await decode_http_payload(std::move(resp), cfg.tenant_attribution);
      if (decoded.is_err()) {
        co_await queue->enqueue(ErrorMessage{
          .message
          = fmt::format("`from_loki`: {}", std::move(decoded).unwrap_err()),
          .bytes = body_bytes,
        });
        co_await queue->enqueue(DoneMessage{});
        co_return;
      }
      auto abort_live = false;
      auto poll_done = false;
      co_await co_match(
        std::move(decoded).unwrap(),
        [&](DecodedMetrics const&) -> Task<void> {
          co_await queue->enqueue(ErrorMessage{
            .message = "`from_loki`: `live=true` does not support metric "
                       "queries",
            .hint = "use a log stream selector query for `live=true` or set "
                    "`live=false` for metric queries",
            .bytes = body_bytes,
          });
          abort_live = true;
        },
        [&](DecodedStreams streams) -> Task<void> {
          auto page = paginator.consume_page(std::move(streams), req_limit);
          if (page.is_err()) {
            co_await queue->enqueue(ErrorMessage{
              .message
              = fmt::format("`from_loki`: {}", std::move(page).unwrap_err()),
              .hint = "increase `page_size` or narrow the query to fewer "
                      "streams",
              .bytes = body_bytes,
            });
            abort_live = true;
            co_return;
          }
          auto result = std::move(page).unwrap();
          co_await enqueue_stream_chunks(result.rows, cfg.stream_fields,
                                         body_bytes, *queue);
          if (result.action == PageAction::done) {
            poll_done = true;
          }
        });
      if (abort_live) {
        co_await queue->enqueue(DoneMessage{});
        co_return;
      }
      if (poll_done) {
        window_drained = true;
        break;
      }
    }
    if (paginator.remaining_limit() == uint64_t{0}) {
      break;
    }
    if (window_drained) {
      paginator.finish_live_poll(*poll_end_ns);
    }
    co_await sleep_for(cfg.poll_interval);
  }
  co_await queue->enqueue(DoneMessage{});
}

class FromLokiEvents final : public Operator<void, nova::Events> {
public:
  explicit FromLokiEvents(FromLokiArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    bytes_read_
      = ctx.make_counter(MetricsLabel{"operator", "from_loki"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    events_read_
      = ctx.make_counter(MetricsLabel{"operator", "from_loki"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::events);
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    auto plan
      = pushdown::replan(make_planner(args_), args_.optimization.stages());
    auto url = co_await args_.url.evaluate_string(ctx, "url");
    if (not url) {
      done_ = true;
      co_return;
    }
    auto const is_instant = args_.time_point.has_value();
    auto normalized = normalize_query_url(*url, is_instant);
    if (normalized.is_err()) {
      auto err = std::move(normalized).unwrap_err();
      auto diag = diagnostic::error("{}", err.message);
      if (not err.hint.empty()) {
        diag = std::move(diag).hint("{}", err.hint);
      }
      std::move(diag).emit(ctx);
      done_ = true;
      co_return;
    }
    auto endpoint = std::move(normalized).unwrap();
    auto managed_tenants = Option<std::vector<std::string>>{};
    auto tenant_from_pushdown = false;
    if (args_.tenant) {
      auto parsed
        = parse_tenant_arg(args_.tenant->inner, args_.tenant->source, ctx.dh());
      if (not parsed) {
        done_ = true;
        co_return;
      }
      managed_tenants = std::move(*parsed);
    } else if (plan.pushed_tenants) {
      managed_tenants = *plan.pushed_tenants;
      tenant_from_pushdown = true;
    }
    auto headers = Headers{};
    auto static_org_tenants = Option<std::vector<std::string>>{};
    if (auto res = co_await resolve_query_headers(
          ctx, args_, managed_tenants.has_value(), tenant_from_pushdown,
          headers, static_org_tenants);
        res.is_error()) {
      done_ = true;
      co_return;
    }
    if (plan.empty) {
      done_ = true;
      co_return;
    }
    if (not plan.has_valid_selector()) {
      diagnostic::error("`from_loki`: Loki requires a LogQL stream selector")
        .hint("pass `query=` (e.g. `query=r#\"{app=\"nginx\"}\"#`) or filter "
              "on `labels.<name>` with `where`")
        .emit(ctx);
      done_ = true;
      co_return;
    }
    http::set(headers, "Accept", "application/json");
    http::set(headers, "X-Loki-Response-Encoding-Flags", "categorize-labels");
    if (not http::find(headers, "user-agent")) {
      http::set(headers, "User-Agent",
                fmt::format("Tenzir/{}", version::version));
    }
    auto attribution = TenantAttribution{};
    auto apply_tenants = [&](std::vector<std::string> const& list) {
      if (list.size() == 1) {
        attribution.single_tenant = list.front();
      } else if (list.size() > 1) {
        attribution.federated_tenants = list;
      }
    };
    if (managed_tenants and not managed_tenants->empty()) {
      http::set(headers, "X-Scope-OrgID",
                format_tenant_header(*managed_tenants));
      apply_tenants(*managed_tenants);
    } else if (static_org_tenants and not static_org_tenants->empty()) {
      apply_tenants(*static_org_tenants);
    }
    // Sanitize the URL to `scheme://host[:port]` and check URL-scheme vs `tls`
    // conflicts without source-line excerpts so runtime TLS validation can
    // never leak credentials from inline or `secret()` URLs into diagnostics.
    auto tls_url = sanitize_url_for_tls(endpoint.url);
    if (args_.tls) {
      auto const url_is_https = tls_url.starts_with("https://");
      auto const tls_enables
        = is<record>(args_.tls->inner)
          or (is<bool>(args_.tls->inner) and as<bool>(args_.tls->inner));
      auto const tls_disables
        = is<bool>(args_.tls->inner) and not as<bool>(args_.tls->inner);
      if ((url_is_https and tls_disables)
          or (not url_is_https and tls_enables)) {
        diagnostic::error("`from_loki`: conflicting TLS settings")
          .note("URL scheme `{}` conflicts with `tls` {} TLS",
                url_is_https ? "https" : "http",
                tls_enables ? "enabling" : "disabling")
          .emit(ctx);
        done_ = true;
        co_return;
      }
    }
    auto config
      = http::make_http_pool_config(args_.tls, tls_url, location::unknown,
                                    ctx.dh(), get_timeout(),
                                    ctx.actor_system().config());
    if (config.is_error()) {
      done_ = true;
      co_return;
    }
    config->connection_timeout = get_connection_timeout();
    config->max_retry_count = get_max_retry_count();
    config->retry_delay = get_retry_delay();
    auto queue = Arc<MessageQueue>{std::in_place, message_queue_capacity};
    queue_ = queue;
    config->on_retry = [queue](std::string_view message) mutable {
      std::ignore = queue->try_enqueue(
        WarningMessage{fmt::format("`from_loki`: {}", message)});
    };
    auto pool
      = HttpPool::make(ctx.io_executor(), endpoint.url, std::move(*config));
    if (pool.is_err()) {
      diagnostic::error("`from_loki`: failed to initialize HTTP client: {}",
                        classify_transport_error(pool.unwrap_err()))
        .emit(ctx);
      done_ = true;
      co_return;
    }
    auto const is_live = args_.live ? args_.live->inner : false;
    auto const direction
      = args_.direction ? parse_query_direction(args_.direction->inner).value()
                        : QueryDirection::forward;
    auto const page_size = static_cast<uint64_t>(
      args_.page_size ? args_.page_size->inner : default_page_size);
    auto const poll_interval = args_.poll_interval ? args_.poll_interval->inner
                                                   : default_poll_interval;
    auto const live_delay
      = args_.delay ? args_.delay->inner : default_live_delay;
    auto task_cfg = QueryTaskConfig{
      .pool = std::move(pool).unwrap(),
      .endpoint = std::move(endpoint),
      .headers = std::move(headers),
      .logql = plan.render_logql(),
      .direction = direction,
      .step = args_.step ? Option<duration>{args_.step->inner} : None{},
      .page_size = page_size,
      .live = is_live,
      .poll_interval = poll_interval,
      .live_delay = live_delay,
      .explicit_start_ns = plan.explicit_start_ns,
      .explicit_end_ns = plan.explicit_end_ns,
      .pushed_start_ns = plan.pushed_start_ns,
      .pushed_end_ns = plan.pushed_end_ns,
      .time_ns
      = args_.time_point
          ? Option<int64_t>{args_.time_point->inner.time_since_epoch().count()}
          : None{},
      .total_limit = plan.limit,
      .tenant_attribution = std::move(attribution),
      .stream_fields = compute_stream_fields(args_.optimization.projection),
      .metric_fields = compute_metric_fields(args_.optimization.projection),
    };
    ctx.spawn_task([cfg = std::move(task_cfg), queue = std::move(queue),
                    cancel = cancel_.getToken()]() mutable -> Task<void> {
      auto token = folly::cancellation_token_merge(
        co_await folly::coro::co_current_cancellation_token, cancel);
      co_await folly::coro::co_withCancellation(
        token, run_query_task(std::move(cfg), std::move(queue)));
    });
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    TENZIR_UNUSED(dh);
    TENZIR_ASSERT(queue_);
    co_return Any{co_await (*queue_)->dequeue()};
  }

  auto process_task(Any result, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    auto msg = std::move(result).as<Message>();
    co_await co_match(
      std::move(msg),
      [&](BatchMessage batch) -> Task<void> {
        if (done_) {
          co_return;
        }
        if (batch.bytes > 0) {
          bytes_read_.add(batch.bytes);
          ingress_bytes_.add(batch.bytes);
          transport_bytes_in_.add(batch.bytes);
        }
        if (auto const rows = batch.events.active_count(); rows > 0) {
          events_read_.add(rows);
          co_await push(std::move(batch.events));
          ingress_events_.add(rows);
        }
      },
      [&](BytesMessage bytes) -> Task<void> {
        if (not done_ and bytes.bytes > 0) {
          bytes_read_.add(bytes.bytes);
          ingress_bytes_.add(bytes.bytes);
          transport_bytes_in_.add(bytes.bytes);
        }
        co_return;
      },
      [&](WarningMessage warning) -> Task<void> {
        if (not done_) {
          // Omit source-line excerpts on runtime warnings so inline
          // credentials on single-line pipelines are never echoed.
          diagnostic::warning("{}", warning.message).emit(ctx);
        }
        co_return;
      },
      [&](ErrorMessage err) -> Task<void> {
        if (not done_) {
          if (err.bytes > 0) {
            bytes_read_.add(err.bytes);
          }
          // Omit source-line excerpts on runtime errors so inline credentials
          // on single-line pipelines are never echoed.
          auto diag = diagnostic::error("{}", err.message);
          if (err.note_absorbed and not args_.optimization.stages().empty()) {
            diag = std::move(diag).note(
              "Loki computes the stages that `from_loki` took over with its "
              "own semantics");
            if (args_.query) {
              diag = std::move(diag).hint(
                "use `pushdown=false` to run them in Tenzir");
            } else {
              diag = std::move(diag).hint(
                "pass `query=` with `pushdown=false` to run them in Tenzir");
            }
          }
          if (not err.hint.empty()) {
            diag = std::move(diag).hint("{}", err.hint);
          }
          std::move(diag).emit(ctx);
        }
        done_ = true;
        cancel_.requestCancellation();
        co_return;
      },
      [&](DoneMessage) -> Task<void> {
        done_ = true;
        co_return;
      });
  }

  auto stop(OpCtx&) -> Task<void> override {
    cancel_.requestCancellation();
    if (queue_) {
      std::ignore = (*queue_)->try_enqueue(DoneMessage{});
    }
    done_ = true;
    co_return;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

  auto snapshot(Serde&) -> void override {
    diagnostic::error("`from_loki` does not support checkpoints yet").throw_();
  }

private:
  auto get_timeout() const -> std::chrono::milliseconds {
    if (args_.timeout) {
      return ceil_milliseconds(args_.timeout->inner);
    }
    return http::default_timeout;
  }

  auto get_connection_timeout() const -> std::chrono::milliseconds {
    if (args_.connection_timeout) {
      return ceil_milliseconds(args_.connection_timeout->inner);
    }
    return http::default_connection_timeout;
  }

  auto get_max_retry_count() const -> uint32_t {
    if (args_.max_retry_count) {
      return detail::narrow<uint32_t>(args_.max_retry_count->inner);
    }
    return http::default_max_retry_count;
  }

  auto get_retry_delay() const -> std::chrono::milliseconds {
    if (args_.retry_delay) {
      return ceil_milliseconds(args_.retry_delay->inner);
    }
    return http::default_retry_delay;
  }

  FromLokiArgs args_;
  mutable Option<Arc<MessageQueue>> queue_;
  folly::CancellationSource cancel_;
  MetricsCounter bytes_read_;
  MetricsCounter events_read_;
  Meter ingress_bytes_;
  Meter transport_bytes_in_;
  Meter ingress_events_;
  bool done_ = false;
};

class FromLokiPlugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "from_loki";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromLokiArgs, FromLokiEvents>{};
    auto url_arg = d.positional("url", &FromLokiArgs::url);
    auto query_arg = d.named("query", &FromLokiArgs::query);
    auto tenant_arg
      = d.named("tenant", &FromLokiArgs::tenant, "string|list<string>");
    auto start_arg = d.named("start", &FromLokiArgs::start);
    auto end_arg = d.named("end", &FromLokiArgs::end);
    auto time_arg = d.named("time", &FromLokiArgs::time_point);
    auto direction_arg = d.named("direction", &FromLokiArgs::direction);
    auto step_arg = d.named("step", &FromLokiArgs::step);
    auto page_size_arg = d.named("page_size", &FromLokiArgs::page_size);
    auto live_arg = d.named("live", &FromLokiArgs::live);
    auto poll_interval_arg
      = d.named("poll_interval", &FromLokiArgs::poll_interval);
    auto delay_arg = d.named("delay", &FromLokiArgs::delay);
    d.named("headers", &FromLokiArgs::headers, "record");
    auto tls_validator = tls_options{
      {.is_server = false}}.add_to_describer(d, &FromLokiArgs::tls);
    auto timeout_arg = d.named("timeout", &FromLokiArgs::timeout);
    auto connection_timeout_arg
      = d.named("connection_timeout", &FromLokiArgs::connection_timeout);
    auto max_retry_count_arg
      = d.named("max_retry_count", &FromLokiArgs::max_retry_count);
    auto retry_delay_arg = d.named("retry_delay", &FromLokiArgs::retry_delay);
    d.operator_location(&FromLokiArgs::operator_location);
    d.optimization(&FromLokiArgs::optimization);
    auto pushdown_arg = d.named("pushdown", &FromLokiArgs::pushdown);
    d.query_plan([](FromLokiArgs const& args,
                    ir::QueryChain const& chain) -> ir::Absorption {
      if (args.pushdown and not args.pushdown->inner) {
        return ir::Absorption{.prefix = 0, .declined = "`pushdown=false`"};
      }
      return pushdown::absorb(chain, make_planner(args));
    });
    d.validate([=](DescribeCtx& ctx) -> Empty {
      tls_validator(ctx);
      auto const live = ctx.get(live_arg);
      auto const is_live = live and live->inner;
      auto const step = ctx.get(step_arg);
      auto const instant = ctx.get(time_arg);
      auto const is_instant = instant.has_value();
      auto const start = ctx.get(start_arg);
      auto const end = ctx.get(end_arg);
      auto const dir = ctx.get(direction_arg);
      auto const q = ctx.get(query_arg);
      auto const pd = ctx.get(pushdown_arg);
      if (auto u = ctx.get(url_arg)) {
        if (auto const* c = try_as<ast::constant>(u->expression())) {
          if (auto const* s = try_as<std::string>(c->value)) {
            auto normalized = normalize_query_url(*s, is_instant);
            if (normalized.is_err()) {
              // Omit source excerpts on URL validation errors so inline URL
              // credentials on single-line invocations never echo into stderr.
              auto err = std::move(normalized).unwrap_err();
              auto diag = diagnostic::error("{}", err.message);
              if (not err.hint.empty()) {
                diag = std::move(diag).hint("{}", err.hint);
              }
              std::move(diag).emit(ctx);
            }
          }
        }
      }
      if (q and detail::trim(q->inner).empty()) {
        diagnostic::error("`query` must not be empty")
          .primary(q->source)
          .emit(ctx);
      }
      if (pd and not pd->inner and not ctx.get_location(query_arg)) {
        diagnostic::error("`pushdown=false` requires `query=`")
          .primary(pd->source)
          .hint("pass a LogQL selector via `query=` when setting "
                "`pushdown=false`")
          .emit(ctx);
      }
      if (auto t = ctx.get(tenant_arg)) {
        std::ignore = parse_tenant_arg(t->inner, t->source, ctx);
      }
      if (is_instant) {
        if (start) {
          diagnostic::error("`time` and `start` are mutually exclusive")
            .primary(instant->source)
            .primary(start->source)
            .emit(ctx);
        }
        if (end) {
          diagnostic::error("`time` and `end` are mutually exclusive")
            .primary(instant->source)
            .primary(end->source)
            .emit(ctx);
        }
        if (step) {
          diagnostic::error("`time` and `step` are mutually exclusive")
            .primary(instant->source)
            .primary(step->source)
            .emit(ctx);
        }
        if (is_live) {
          diagnostic::error("`time` and `live=true` are mutually exclusive")
            .primary(instant->source)
            .primary(live->source)
            .emit(ctx);
        }
        if (dir) {
          diagnostic::error("`time` and `direction` are mutually exclusive")
            .primary(instant->source)
            .primary(dir->source)
            .emit(ctx);
        }
      }
      if (start and end and start->inner >= end->inner) {
        diagnostic::error("`start` must be earlier than `end`")
          .primary(start->source)
          .primary(end->source)
          .emit(ctx);
      }
      auto parsed_dir = Option<QueryDirection>{};
      if (dir) {
        parsed_dir = parse_query_direction(dir->inner);
        if (not parsed_dir) {
          diagnostic::error("invalid `direction` value `{}`", dir->inner)
            .primary(dir->source)
            .hint("must be `forward` or `backward`")
            .emit(ctx);
        }
      }
      if (step and step->inner < min_step_duration) {
        diagnostic::error("`step` must be at least 1ms")
          .primary(step->source)
          .emit(ctx);
      }
      if (auto ps = ctx.get(page_size_arg)) {
        if (ps->inner < min_page_size) {
          diagnostic::error("`page_size` must be at least {}", min_page_size)
            .primary(ps->source)
            .emit(ctx);
        } else if (ps->inner > max_page_size) {
          diagnostic::error("`page_size` must be at most {}", max_page_size)
            .primary(ps->source)
            .emit(ctx);
        }
      }
      if (is_live) {
        if (end) {
          diagnostic::error("`live=true` and `end` are mutually exclusive")
            .primary(live->source)
            .primary(end->source)
            .emit(ctx);
        }
        if (parsed_dir == QueryDirection::backward) {
          diagnostic::error("`live=true` requires `direction=\"forward\"`")
            .primary(dir->source)
            .secondary(live->source)
            .emit(ctx);
        }
        if (step) {
          diagnostic::error("`live=true` cannot be used with `step`")
            .primary(step->source)
            .secondary(live->source)
            .emit(ctx);
        }
      }
      if (auto pi = ctx.get(poll_interval_arg)) {
        if (not is_live) {
          diagnostic::error("`poll_interval` requires `live=true`")
            .primary(pi->source)
            .emit(ctx);
        }
        if (pi->inner <= duration::zero()) {
          diagnostic::error("`poll_interval` must be a positive duration")
            .primary(pi->source)
            .emit(ctx);
        }
      }
      if (auto dl = ctx.get(delay_arg)) {
        if (not is_live) {
          diagnostic::error("`delay` requires `live=true`")
            .primary(dl->source)
            .emit(ctx);
        }
        if (dl->inner < duration::zero()) {
          diagnostic::error("`delay` must be a non-negative duration")
            .primary(dl->source)
            .emit(ctx);
        }
      }
      if (auto value = ctx.get(timeout_arg);
          value and value->inner <= duration::zero()) {
        diagnostic::error("`timeout` must be a positive duration")
          .primary(value->source)
          .emit(ctx);
      }
      if (auto value = ctx.get(connection_timeout_arg);
          value and value->inner <= duration::zero()) {
        diagnostic::error("`connection_timeout` must be a positive duration")
          .primary(value->source)
          .emit(ctx);
      }
      if (auto value = ctx.get(max_retry_count_arg);
          value and value->inner > std::numeric_limits<uint32_t>::max()) {
        diagnostic::error("`max_retry_count` must be <= {}",
                          std::numeric_limits<uint32_t>::max())
          .primary(value->source)
          .emit(ctx);
      }
      if (auto value = ctx.get(retry_delay_arg);
          value and value->inner < duration::zero()) {
        diagnostic::error("`retry_delay` must be a non-negative duration")
          .primary(value->source)
          .emit(ctx);
      }
      return {};
    });
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::loki

TENZIR_REGISTER_PLUGIN(tenzir::plugins::loki::FromLokiPlugin)
