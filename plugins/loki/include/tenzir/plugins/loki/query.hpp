//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/chunk.hpp"
#include "tenzir/plugins/loki/logql.hpp"

#include <tenzir/arc.hpp>
#include <tenzir/ir.hpp>
#include <tenzir/option.hpp>
#include <tenzir/result.hpp>
#include <tenzir/si_literals.hpp>
#include <tenzir/time.hpp>
#include <tenzir/variant.hpp>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

namespace tenzir::plugins::loki {

using namespace tenzir::si_literals;

/// Loki HTTP query endpoint kind selected by range vs instant (`time=`) mode.
enum class QueryEndpointKind {
  query_range,
  instant_query,
};

/// Result order for Loki log queries.
enum class QueryDirection {
  forward,
  backward,
};

/// Normalized Loki HTTP query endpoint URL with client fragments stripped and
/// original percent-encoded path segments and non-Loki query parameters intact.
struct NormalizedQueryUrl {
  /// Full normalized URL suitable for `HttpPool::make` (lowercase `http`/
  /// `https` scheme, fragment stripped).
  std::string url;
  /// Percent-encoded path (e.g. `/loki/api/v1/query_range` or
  /// `/tenant%2Fblue/loki/api/v1/query_range`).
  std::string encoded_path;
  /// Raw non-Loki query segments preserved verbatim from the user's URL
  /// (including valueless flags such as `debug`).
  std::vector<std::string> raw_base_params;
  QueryEndpointKind kind = QueryEndpointKind::query_range;

  auto operator==(NormalizedQueryUrl const&) const -> bool = default;
};

/// Secret-free URL validation error for `from_loki`.
struct QueryUrlError {
  std::string message;
  std::string hint;
};

/// Parameters serialized onto a single Loki HTTP query request target.
struct QueryRequestParams {
  std::string query;
  Option<int64_t> start_ns;
  Option<int64_t> end_ns;
  Option<int64_t> time_ns;
  Option<uint64_t> limit;
  QueryDirection direction = QueryDirection::forward;
  Option<duration> step;
};

/// A single LogQL stream label matcher produced by TQL transpilation.
struct LogQlMatcher {
  std::string label;
  MatchOp op = MatchOp::eq;
  std::string value;

  auto operator==(LogQlMatcher const&) const -> bool = default;
};

/// A single LogQL line filter produced by TQL transpilation.
struct LogQlLineFilter {
  LineFilterOp op = LineFilterOp::contains;
  std::string pattern;

  auto operator==(LogQlLineFilter const&) const -> bool = default;
};

/// Static operator inputs that govern TQL-to-LogQL pushdown planning.
struct LokiPlanInput {
  Option<std::string> raw_query;
  bool has_explicit_tenant = false;
  bool has_static_org_id_header = false;
  Option<int64_t> explicit_start_ns;
  Option<int64_t> explicit_end_ns;
  bool live = false;
  bool instant = false;
};

/// Planned Loki query generated from static arguments and absorbed TQL stages.
struct LokiQueryPlan {
  /// Raw LogQL when `query=` was a log pipeline or metric query that must not
  /// be rewritten; `None` when rendering from `matchers` + `line_filters`.
  Option<std::string> raw_query;
  std::vector<LogQlMatcher> matchers;
  std::vector<LogQlLineFilter> line_filters;
  /// Explicit `start=`/`end=` bounds from operator arguments (half-open).
  Option<int64_t> explicit_start_ns;
  Option<int64_t> explicit_end_ns;
  /// Half-open `[pushed_start_ns, pushed_end_ns)` bounds extracted from
  /// absorbed `where timestamp ...` predicates. Kept separate from explicit
  /// bounds so default 1h lookback computes from the source window BEFORE
  /// intersecting with pushed `where` predicates.
  Option<int64_t> pushed_start_ns;
  Option<int64_t> pushed_end_ns;
  /// Tenants pushed from `where tenant == ...` or `where tenant in [...]`.
  Option<std::vector<std::string>> pushed_tenants;
  /// Total row limit pushed from trailing `head N`.
  Option<uint64_t> limit;
  /// True when the query is provably unsatisfiable (zero rows).
  bool empty = false;

  /// Returns true if `raw_query` is set or `matchers` satisfies Loki's rule of
  /// having at least one matcher that does not match the empty string.
  auto has_valid_selector() const -> bool;

  /// Renders the LogQL query string.
  auto render_logql() const -> std::string;
};

/// Resolved half-open `[start_ns, end_ns)` query range.
struct ResolvedTimeRange {
  int64_t start_ns = 0;
  int64_t end_ns = 0;
  bool empty = false;

  auto operator==(ResolvedTimeRange const&) const -> bool = default;
};

/// Governs authoritative tenant attribution while decoding Loki responses.
struct TenantAttribution {
  /// Authoritative single tenant when querying exactly one tenant. Stored
  /// stream labels are never allowed to override this value.
  Option<std::string> single_tenant;
  /// Allowed tenant IDs for multi-tenant federated queries (`a|b`). Only
  /// Loki's federation `__tenant_id__` label matching one of these entries is
  /// accepted.
  std::vector<std::string> federated_tenants;
};

/// Shared per-stream or per-series metadata referenced by every row belonging
/// to that stream without deep-copying label maps per row.
struct StreamMeta {
  std::vector<Label> labels;
  Option<std::string> tenant;

  auto operator==(StreamMeta const&) const -> bool = default;
};

/// One decoded log row returned by Loki (`resultType == "streams"`).
struct QueryStreamRow {
  int64_t timestamp_ns = 0;
  Arc<StreamMeta const> stream;
  /// Optional per-entry parsed labels from Loki's `categorize-labels` response
  /// (empty for plain stream queries without LogQL parser stages).
  std::vector<Label> parsed_labels;
  std::string line;
  std::vector<Label> structured_metadata;

  auto operator==(QueryStreamRow const& other) const -> bool {
    return timestamp_ns == other.timestamp_ns and *stream == *other.stream
           and parsed_labels == other.parsed_labels and line == other.line
           and structured_metadata == other.structured_metadata;
  }
};

/// One decoded metric sample returned by Loki (`matrix` or `vector`).
struct QueryMetricRow {
  int64_t timestamp_ns = 0;
  Arc<StreamMeta const> metric;
  double value = 0.0;

  auto operator==(QueryMetricRow const& other) const -> bool {
    return timestamp_ns == other.timestamp_ns and *metric == *other.metric
           and value == other.value;
  }
};

/// Decoded stream page carrying both normalized rows and raw server entry count.
struct DecodedStreams {
  std::vector<QueryStreamRow> rows;
  size_t raw_entry_count = 0;
};

/// Decoded metric samples (`matrix` or `vector`).
struct DecodedMetrics {
  std::vector<QueryMetricRow> rows;
};

using DecodedQueryResponse = variant<DecodedStreams, DecodedMetrics>;

/// Whether the paginator should fetch another page or stop.
enum class PageAction {
  continue_next_page,
  done,
};

/// Result of feeding one decoded stream page into `QueryPaginator`.
struct PageResult {
  std::vector<QueryStreamRow> rows;
  PageAction action = PageAction::done;
};

/// Normalizes a Loki query API URL for either range (`instant=false`) or
/// instant (`instant=true`, `time=`) mode.
///
/// Requires `http` or `https` (case-insensitive, written back lowercased) with
/// a non-empty host, strips client fragments, preserves percent-encoded base
/// path segments and non-Loki query flags, rejects `/loki/api/v1/push` and
/// object-storage/local schemes, and checks path compatibility with `instant`.
auto normalize_query_url(std::string_view url, bool instant = false)
  -> Result<NormalizedQueryUrl, QueryUrlError>;

/// Percent-encodes a query parameter component leaving only RFC 3986
/// unreserved characters (`[A-Za-z0-9\-._~]`) unescaped so `;` and other
/// delimiters are safe for Go `net/url.ParseQuery`.
auto encode_query_component(std::string_view value) -> std::string;

/// Parses `direction=` argument values (`forward` or `backward`).
auto parse_query_direction(std::string_view value) -> Option<QueryDirection>;

/// Formats a `QueryDirection` for Loki's `direction` query parameter.
auto to_string(QueryDirection dir) -> std::string_view;

/// Formats a positive duration (`>= 1ms`) for Loki's `step` query parameter
/// without emitting unsupported `us`/`ns` suffixes.
auto format_loki_duration(duration value) -> std::string;

/// Formats a Unix epoch nanosecond timestamp for Loki's `start`, `end`, and
/// `time` query parameters. Uses RFC3339Nano for timestamps near or before the
/// Unix epoch (`< 10'000'000'000` ns) so Loki never misinterprets <= 10-digit
/// integers as seconds.
auto format_loki_timestamp(int64_t timestamp_ns) -> std::string;

/// Parses an exact JSON decimal Unix-epoch seconds token (e.g.
/// `1767225600.001`) into signed nanoseconds without `double` rounding loss.
auto parse_metric_timestamp_token(std::string_view token)
  -> Result<int64_t, std::string>;

/// Builds the percent-encoded origin-form request target for a Loki query.
auto build_query_target(NormalizedQueryUrl const& endpoint,
                        QueryRequestParams const& params) -> std::string;

/// Returns whether `name` is managed by `from_loki` and cannot be set in
/// `headers=`. Reserves `Host`, `Transfer-Encoding`, `Content-Length`,
/// `Accept`, `X-Loki-Response-Encoding-Flags`, and when `has_tenant` is true,
/// `X-Scope-OrgID`.
auto is_query_reserved_header(std::string_view name, bool has_tenant) -> bool;

/// Validates a `X-Scope-OrgID` query header containing one tenant ID or
/// `|`-delimited tenant IDs (`team-a|team-b`).
auto is_valid_query_org_id(std::string_view value) -> bool;

/// Parses a validated `X-Scope-OrgID` query header into tenant IDs.
auto parse_query_org_id(std::string_view value)
  -> Result<std::vector<std::string>, std::string>;

/// Formats validated tenant IDs into Loki's `X-Scope-OrgID` header (`a|b`),
/// deduplicating while preserving first-seen order.
auto format_tenant_header(std::span<std::string const> tenants) -> std::string;

/// Formats `value` as a Go/LogQL double-quoted string literal.
auto format_logql_string(std::string_view value) -> std::string;

/// Returns true if `name` is a reserved LogQL / PromQL keyword that must not
/// be emitted as an unquoted label matcher name.
auto is_logql_keyword(std::string_view name) -> bool;

/// Plans `stages` into a `LokiQueryPlan` from static arguments and AST syntax.
auto plan_loki_query(LokiPlanInput const& input,
                     std::span<ir::QueryStage const> stages)
  -> Result<LokiQueryPlan, std::string>;

/// Decodes a Loki HTTP API JSON response (`streams`, `matrix`, or `vector`),
/// including Loki's `categorize-labels` nested 3-tuple format
/// `{"structuredMetadata": {...}, "parsed": {...}}`, enforcing an explicit
/// decoded-byte budget and authoritative tenant attribution.
/// Never echoes raw response bodies in error messages.
auto decode_query_json(std::string_view body,
                       TenantAttribution const& attribution,
                       size_t max_decoded_bytes = 256_Mi)
  -> Result<DecodedQueryResponse, std::string>;

/// Strips userinfo, path, query, and fragment from a normalized HTTP(S) URL so
/// only `scheme://host[:port]` is passed to TLS option validation.
auto sanitize_url_for_tls(std::string_view url) -> std::string;

/// Resolves the effective half-open `[start_ns, end_ns)` time range from
/// explicit operator bounds, pushed `where timestamp` bounds, and `now_ns`.
/// Computes the default lookback window from explicit bounds (or `now_ns`)
/// BEFORE intersecting with pushed `where` bounds so e.g. `end=12:00` plus
/// `where timestamp < 11:30` narrows to `[11:00, 11:30)` rather than shifting
/// the lower bound to `10:30`.
auto resolve_query_time_range(Option<int64_t> explicit_start_ns,
                              Option<int64_t> explicit_end_ns,
                              Option<int64_t> pushed_start_ns,
                              Option<int64_t> pushed_end_ns, int64_t now_ns,
                              int64_t default_lookback_ns)
  -> Result<ResolvedTimeRange, std::string>;

/// Estimates the materialized byte footprint of one stream row when expanded
/// into a columnar event batch.
auto estimate_stream_row_bytes(QueryStreamRow const& row,
                               bool include_labels = true,
                               bool include_line = true,
                               bool include_structured_metadata = true,
                               bool include_tenant = true) noexcept -> size_t;

/// Estimates the materialized byte footprint of one metric row when expanded
/// into a columnar event batch.
auto estimate_metric_row_bytes(QueryMetricRow const& row,
                               bool include_labels = true,
                               bool include_tenant = true) noexcept -> size_t;

/// Returns the prefix length (>= 1 for non-empty input) of `rows` that fits
/// within both `max_rows` and `max_bytes`.
auto next_stream_batch_count(std::span<QueryStreamRow const> rows,
                             size_t max_rows, size_t max_bytes,
                             bool include_labels = true,
                             bool include_line = true,
                             bool include_structured_metadata = true,
                             bool include_tenant = true) noexcept -> size_t;

/// Returns the prefix length (>= 1 for non-empty input) of `rows` that fits
/// within both `max_rows` and `max_bytes`.
auto next_metric_batch_count(std::span<QueryMetricRow const> rows,
                             size_t max_rows, size_t max_bytes,
                             bool include_labels = true,
                             bool include_tenant = true) noexcept -> size_t;

/// Stateful cursor, boundary-timestamp tie deduplicator, and loop guard for
/// multi-page and live-polling Loki stream queries.
class QueryPaginator {
public:
  QueryPaginator(QueryDirection direction, uint64_t page_size,
                 Option<int64_t> start_ns, Option<int64_t> end_ns,
                 Option<uint64_t> total_limit);

  /// Returns `(start_ns, end_ns, limit)` for the next HTTP request.
  auto next_page_params() const
    -> std::tuple<Option<int64_t>, Option<int64_t>, uint64_t>;

  /// Consumes one decoded stream page returned for `requested_limit`.
  auto consume_page(DecodedStreams page, uint64_t requested_limit)
    -> Result<PageResult, std::string>;

  /// Sets the upper bound for the current live poll cycle `[cursor, end_ns)`.
  auto set_live_end(int64_t end_ns) -> void;

  /// Advances the live cursor to `end_ns` once the current live poll window
  /// `[cursor, end_ns)` has been completely drained (including empty polls),
  /// retiring stale boundary dedup entries strictly below `end_ns`.
  auto finish_live_poll(int64_t end_ns) -> void;

  auto remaining_limit() const noexcept -> Option<uint64_t> {
    return remaining_;
  }

  auto cursor_start_ns() const noexcept -> Option<int64_t> {
    return cursor_start_ns_;
  }

  auto cursor_end_ns() const noexcept -> Option<int64_t> {
    return cursor_end_ns_;
  }

  auto boundary_retained_count() const noexcept -> size_t {
    return boundary_total_;
  }

private:
  struct BoundaryKey {
    Arc<StreamMeta const> stream;
    std::vector<Label> parsed_labels;
    std::string line;
    std::vector<Label> structured_metadata;

    auto operator==(BoundaryKey const& other) const -> bool {
      return *stream == *other.stream and parsed_labels == other.parsed_labels
             and line == other.line
             and structured_metadata == other.structured_metadata;
    }
  };

  struct BoundaryKeyHash {
    auto operator()(BoundaryKey const& key) const noexcept -> size_t;
  };

  QueryDirection direction_;
  uint64_t page_size_;
  Option<int64_t> window_start_ns_;
  Option<int64_t> window_end_ns_;
  Option<int64_t> cursor_start_ns_;
  Option<int64_t> cursor_end_ns_;
  Option<uint64_t> remaining_;
  Option<int64_t> boundary_ts_;
  std::unordered_map<BoundaryKey, size_t, BoundaryKeyHash> boundary_counts_;
  size_t boundary_total_ = 0;
};

} // namespace tenzir::plugins::loki
