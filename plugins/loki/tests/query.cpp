//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/query.hpp"

#include <tenzir/diagnostics.hpp>
#include <tenzir/test/registry.hpp>
#include <tenzir/test/test.hpp>
#include <tenzir/tql2/parser.hpp>
#include <tenzir/tql2/registry.hpp>
#include <tenzir/tql2/resolve.hpp>

#include <cmath>
#include <limits>
#include <string>
#include <vector>

using namespace tenzir;
using namespace tenzir::plugins::loki;
using namespace std::chrono_literals;

namespace {

auto parse_filter_stage(std::string_view expr_src, bool resolve = true)
  -> ir::QueryStage {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto session = provider.as_session();
  auto parsed = parse_expression_with_location_override(
    expr_src, location::unknown, session);
  REQUIRE(parsed);
  if (resolve) {
    REQUIRE(resolve_entities(*parsed, ExternPrelude::empty(), session));
  }
  return ir::QueryStage{.kind = ir::QueryStage::Filter{std::move(*parsed)}};
}

auto make_limit_stage(uint64_t count) -> ir::QueryStage {
  return ir::QueryStage{.kind = ir::QueryStage::Limit{.count = count}};
}

} // namespace

TEST("URL normalization, encoding preservation, scheme casing, and target") {
  auto bare = normalize_query_url("http://loki.local:3100");
  REQUIRE(bare.is_ok());
  CHECK_EQUAL(bare.unwrap().encoded_path, "/loki/api/v1/query_range");
  CHECK(bare.unwrap().kind == QueryEndpointKind::query_range);
  // Uppercase HTTPS scheme must be written back lowercase for TLS helpers.
  auto upper = normalize_query_url("HTTPS://loki.example.com/#secret-frag");
  REQUIRE(upper.is_ok());
  CHECK(upper.unwrap().url.starts_with("https://"));
  CHECK_EQUAL(upper.unwrap().encoded_path, "/loki/api/v1/query_range");
  CHECK(upper.unwrap().url.find('#') == std::string::npos);
  // Encoded path segments, valueless query flags, and percent-encoded managed
  // parameter filtering (`%71uery` -> `query` is stripped while `keep=a%2Fb`
  // stays verbatim).
  auto encoded_base = normalize_query_url(
    "https://proxy.example.com/tenant%2Fblue/"
    "?debug&%71uery=evil&%73tart=1&extra=1&keep=a%2Fb&query=old#frag");
  REQUIRE(encoded_base.is_ok());
  CHECK_EQUAL(encoded_base.unwrap().encoded_path,
              "/tenant%2Fblue/loki/api/v1/query_range");
  REQUIRE_EQUAL(encoded_base.unwrap().raw_base_params.size(), size_t{3});
  CHECK_EQUAL(encoded_base.unwrap().raw_base_params[0], "debug");
  CHECK_EQUAL(encoded_base.unwrap().raw_base_params[1], "extra=1");
  CHECK_EQUAL(encoded_base.unwrap().raw_base_params[2], "keep=a%2Fb");
  // TLS URL sanitization strips userinfo, path, query, and fragment.
  CHECK_EQUAL(sanitize_url_for_tls("HTTPS://user:SECRET@loki.example.com:3100/"
                                   "path?token=SECRET#frag"),
              "https://loki.example.com:3100");
  // Instant endpoint vs range endpoint checks.
  CHECK(normalize_query_url("http://127.0.0.1:3100/loki/api/v1/query", false)
          .is_err());
  auto instant_ok
    = normalize_query_url("http://127.0.0.1:3100/loki/api/v1/query/", true);
  REQUIRE(instant_ok.is_ok());
  CHECK_EQUAL(instant_ok.unwrap().encoded_path, "/loki/api/v1/query");
  CHECK(instant_ok.unwrap().kind == QueryEndpointKind::instant_query);
  auto instant_base
    = normalize_query_url("http://127.0.0.1:3100/tenant%2Fa", true);
  REQUIRE(instant_base.is_ok());
  CHECK_EQUAL(instant_base.unwrap().encoded_path,
              "/tenant%2Fa/loki/api/v1/query");
  CHECK(
    normalize_query_url("http://127.0.0.1:3100/loki/api/v1/query_range", true)
      .is_err());
  // Push endpoint rejected cleanly.
  auto push_err
    = normalize_query_url("http://127.0.0.1:3100/loki/api/v1/push", false);
  REQUIRE(push_err.is_err());
  CHECK(push_err.unwrap_err().hint.find("to_loki") != std::string::npos);
  // Reject object storage and local paths with hint toward from_loki_storage
  // and never echo the raw URL in error messages.
  for (auto const* bad :
       {"s3://my-secret-bucket/loki", "gs://my-gcs-bucket/loki",
        "az://my-az-container/loki", "abfs://cont@acct/loki",
        "file:///var/loki/chunks", "/var/loki/chunks"}) {
    auto res = normalize_query_url(bad);
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().hint.find("from_loki_storage") != std::string::npos);
    CHECK(res.unwrap_err().message.find(bad) == std::string::npos);
  }
  auto ftp = normalize_query_url("ftp://user:supersecret@host/loki");
  REQUIRE(ftp.is_err());
  CHECK(ftp.unwrap_err().message.find("supersecret") == std::string::npos);
  // Target encoding must form-encode `;` as `%3B` (Go net/url.ParseQuery
  // rejects unescaped `;`) and preserve valueless flags and encoded path.
  auto target = build_query_target(
    encoded_base.unwrap(), QueryRequestParams{
                             .query = R"({app="nginx"} |= "a;b")",
                             .start_ns = int64_t{1'767'225'600'000'000'000},
                             .end_ns = int64_t{1'767'225'660'000'000'000},
                             .limit = uint64_t{50},
                             .direction = QueryDirection::backward,
                             .step = 1min,
                           });
  CHECK(target.starts_with("/tenant%2Fblue/loki/api/v1/"
                           "query_range?debug&extra=1&keep=a%2Fb&query="));
  CHECK(target.find("%3B") != std::string::npos);
  CHECK(target.find(';') == std::string::npos);
  CHECK(target.find("&start=1767225600000000000&end=1767225660000000000"
                    "&limit=50&direction=backward&step=60s")
        != std::string::npos);
  CHECK(target.find('#') == std::string::npos);
}

TEST("timestamp formatting, step formatting, and exact metric timestamp "
     "parse") {
  // Near-epoch and negative timestamps use RFC3339Nano so Loki never
  // misinterprets <= 10-digit integers as Unix seconds.
  CHECK_EQUAL(format_loki_timestamp(0), "1970-01-01T00:00:00Z");
  CHECK_EQUAL(format_loki_timestamp(-500'000'000), "1969-12-31T23:59:59.5Z");
  CHECK_EQUAL(format_loki_timestamp(1'000'000'123),
              "1970-01-01T00:00:01.000000123Z");
  CHECK_EQUAL(format_loki_timestamp(9'999'999'999),
              "1970-01-01T00:00:09.999999999Z");
  CHECK_EQUAL(format_loki_timestamp(10'000'000'000), "10000000000");
  CHECK_EQUAL(format_loki_timestamp(1'767'225'600'000'000'000),
              "1767225600000000000");
  // Step formatting never emits unsupported `us`/`ns` suffixes.
  CHECK_EQUAL(format_loki_duration(60s), "60s");
  CHECK_EQUAL(format_loki_duration(500ms), "500ms");
  CHECK_EQUAL(format_loki_duration(1500ms), "1500ms");
  CHECK_EQUAL(format_loki_duration(duration{1'001'500'000}), "1.0015");
  // Exact decimal seconds -> ns without IEEE-754 double rounding loss.
  auto exact_ms = parse_metric_timestamp_token("1767225600.001");
  REQUIRE(exact_ms.is_ok());
  CHECK_EQUAL(exact_ms.unwrap(), int64_t{1'767'225'600'001'000'000});
  auto exact_int = parse_metric_timestamp_token("1767225600");
  REQUIRE(exact_int.is_ok());
  CHECK_EQUAL(exact_int.unwrap(), int64_t{1'767'225'600'000'000'000});
  auto exact_neg = parse_metric_timestamp_token("-0.5");
  REQUIRE(exact_neg.is_ok());
  CHECK_EQUAL(exact_neg.unwrap(), int64_t{-500'000'000});
  auto exact_sci = parse_metric_timestamp_token("1.7672256e9");
  REQUIRE(exact_sci.is_ok());
  CHECK_EQUAL(exact_sci.unwrap(), int64_t{1'767'225'600'000'000'000});
  auto exact_max = parse_metric_timestamp_token("9223372036.854775807");
  REQUIRE(exact_max.is_ok());
  CHECK_EQUAL(exact_max.unwrap(), std::numeric_limits<int64_t>::max());
  auto exact_min = parse_metric_timestamp_token("-9223372036.854775808");
  REQUIRE(exact_min.is_ok());
  CHECK_EQUAL(exact_min.unwrap(), std::numeric_limits<int64_t>::min());
  CHECK(parse_metric_timestamp_token("9223372036.854775808").is_err());
  CHECK(parse_metric_timestamp_token("-9223372036.854775809").is_err());
  CHECK(parse_metric_timestamp_token("99999999999999999999").is_err());
  CHECK(parse_metric_timestamp_token("abc").is_err());
}

TEST("header reservation and multi-tenant X-Scope-OrgID validation") {
  CHECK(is_query_reserved_header("Host", false));
  CHECK(is_query_reserved_header("host", false));
  CHECK(is_query_reserved_header("Transfer-Encoding", false));
  CHECK(is_query_reserved_header("Content-Length", false));
  CHECK(is_query_reserved_header("Accept", false));
  CHECK(is_query_reserved_header("X-Loki-Response-Encoding-Flags", false));
  CHECK(is_query_reserved_header("x-loki-response-encoding-flags", false));
  CHECK(not is_query_reserved_header("Authorization", false));
  CHECK(not is_query_reserved_header("X-Scope-OrgID", false));
  CHECK(is_query_reserved_header("X-Scope-OrgID", true));
  CHECK(is_query_reserved_header("x-scope-orgid", true));
  CHECK(is_valid_query_org_id("team-a"));
  CHECK(is_valid_query_org_id("team-a|team-b|org_1"));
  CHECK(not is_valid_query_org_id(""));
  CHECK(not is_valid_query_org_id("|team-a"));
  CHECK(not is_valid_query_org_id("team-a|"));
  CHECK(not is_valid_query_org_id("team-a||team-b"));
  CHECK(not is_valid_query_org_id("team-a|.."));
  CHECK(not is_valid_query_org_id("team a"));
  auto parsed = parse_query_org_id("team-a|team-b");
  REQUIRE(parsed.is_ok());
  REQUIRE_EQUAL(parsed.unwrap().size(), size_t{2});
  CHECK_EQUAL(parsed.unwrap()[0], "team-a");
  CHECK_EQUAL(parsed.unwrap()[1], "team-b");
  // Repeated tenant IDs deduplicate to single-tenant attribution.
  auto dup_parsed = parse_query_org_id("team-a|team-a");
  REQUIRE(dup_parsed.is_ok());
  REQUIRE_EQUAL(dup_parsed.unwrap().size(), size_t{1});
  CHECK_EQUAL(dup_parsed.unwrap()[0], "team-a");
  auto tenants = std::vector<std::string>{"team-a", "team-b", "team-a"};
  CHECK_EQUAL(format_tenant_header(tenants), "team-a|team-b");
}

TEST("LogQL transpilation of where predicates, head, and composable query=") {
  auto stages = std::vector<ir::QueryStage>{
    parse_filter_stage(R"(labels.app == "nginx")"),
    parse_filter_stage(R"(labels["env"] != "dev")"),
    parse_filter_stage(R"(labels.host.match_regex("^web-[0-9]+$"))"),
    parse_filter_stage(R"("timeout" in line)"),
    parse_filter_stage(R"(not ("healthcheck" in line))"),
    parse_filter_stage(R"(line.match_regex("status=5[0-9]{2}"))"),
    parse_filter_stage(R"(tenant in ["team-a", "team-b"])"),
    parse_filter_stage(
      R"(timestamp >= 2026-01-01T00:00:00Z and timestamp < 2026-01-01T01:00:00Z)"),
    make_limit_stage(25),
  };
  auto plan = plan_loki_query(LokiPlanInput{}, stages);
  REQUIRE(plan.is_ok());
  auto const& p = plan.unwrap();
  CHECK(not p.empty);
  CHECK(p.has_valid_selector());
  CHECK_EQUAL(
    p.render_logql(),
    R"#({app="nginx", env!="dev", host=~".*(?-s:^web-[0-9]+$).*"} |= "timeout" != "healthcheck" |~ "(?-s:status=5[0-9]{2})")#");
  REQUIRE(p.pushed_tenants.has_value());
  REQUIRE_EQUAL(p.pushed_tenants->size(), size_t{2});
  CHECK_EQUAL((*p.pushed_tenants)[0], "team-a");
  CHECK_EQUAL((*p.pushed_tenants)[1], "team-b");
  REQUIRE(p.limit.has_value());
  CHECK_EQUAL(*p.limit, uint64_t{25});
  REQUIRE(p.pushed_start_ns.has_value());
  REQUIRE(p.pushed_end_ns.has_value());
  CHECK_EQUAL(*p.pushed_end_ns - *p.pushed_start_ns, duration{1h}.count());
  // Composable stream selector `query=` pushes additional filters + head.
  auto composed = plan_loki_query(
    LokiPlanInput{.raw_query = std::string{R"({app="nginx"})"}},
    std::vector<ir::QueryStage>{
      parse_filter_stage(R"(labels.env == "prod")"),
      parse_filter_stage(R"("err" in line)"),
      make_limit_stage(10),
    });
  REQUIRE(composed.is_ok());
  CHECK_EQUAL(composed.unwrap().render_logql(),
              R"({app="nginx", env="prod"} |= "err")");
  CHECK_EQUAL(*composed.unwrap().limit, uint64_t{10});
  // Base selector with a LogQL keyword identifier stays unquoted when composed.
  auto kw_composed = plan_loki_query(
    LokiPlanInput{.raw_query = std::string{R"({rate="api"})"}},
    std::vector<ir::QueryStage>{
      parse_filter_stage(R"(labels.env == "prod")"),
    });
  REQUIRE(kw_composed.is_ok());
  CHECK_EQUAL(kw_composed.unwrap().render_logql(),
              R"({rate="api", env="prod"})");
  // Log pipeline `query=` pushes timestamp bounds and head, keeping label/line
  // filters local.
  auto pipe_plan = plan_loki_query(
    LokiPlanInput{.raw_query = std::string{R"({app="nginx"} | json)"}},
    std::vector<ir::QueryStage>{
      parse_filter_stage(
        R"(timestamp >= 2026-01-01T00:00:00Z and timestamp < 2026-01-01T02:00:00Z)"),
      make_limit_stage(15),
    });
  REQUIRE(pipe_plan.is_ok());
  CHECK_EQUAL(pipe_plan.unwrap().render_logql(), R"({app="nginx"} | json)");
  CHECK_EQUAL(*pipe_plan.unwrap().limit, uint64_t{15});
  CHECK(pipe_plan.unwrap().pushed_start_ns.has_value());
  CHECK(pipe_plan.unwrap().pushed_end_ns.has_value());
  CHECK(plan_loki_query(LokiPlanInput{.raw_query
                                      = std::string{R"({app="nginx"} | json)"}},
                        std::vector<ir::QueryStage>{
                          parse_filter_stage(R"(labels.env == "prod")")})
          .is_err());
  // Metric query declines all downstream stages.
  CHECK(
    plan_loki_query(
      LokiPlanInput{.raw_query
                    = std::string{R"(sum(rate({app="api"}[5m])) by (level))"}},
      std::vector<ir::QueryStage>{make_limit_stage(5)})
      .is_err());
}

TEST("LogQL planner soundness: keywords, stdlib resolution, metadata, nulls") {
  // Unresolved / non-std function calls are declined.
  auto unresolved = parse_filter_stage(R"(line.match_regex("err"))", false);
  CHECK(plan_loki_query(LokiPlanInput{}, std::span{&unresolved, 1}).is_err());
  // LogQL lexer keywords as label names are declined.
  CHECK(is_logql_keyword("or"));
  CHECK(is_logql_keyword("BY"));
  CHECK(is_logql_keyword("sum"));
  CHECK(is_logql_keyword("json"));
  CHECK(not is_logql_keyword("app"));
  for (auto const* kw_expr : {R"(labels["or"] == "x")", R"(labels.by == "x")",
                              R"(labels.sum == "x")"}) {
    CHECK(
      plan_loki_query(LokiPlanInput{},
                      std::vector<ir::QueryStage>{parse_filter_stage(kw_expr)})
        .is_err());
  }
  // `structured_metadata.*` is always kept local so colliding stream labels
  // cannot cause false matches in Loki's unqualified `| k="v"` stage.
  CHECK(plan_loki_query(LokiPlanInput{},
                        std::vector<ir::QueryStage>{parse_filter_stage(
                          R"(structured_metadata.trace_id == "t1")")})
          .is_err());
  // Null / empty / negated-regex label predicates stay local to preserve
  // absent vs empty-string parity with TQL.
  for (auto const* expr :
       {R"(labels.app != "")", R"(labels.app == "")", R"(labels.app == null)",
        R"(labels.app != null)", R"(not labels.app.match_regex("bad"))",
        R"(labels.app.match_regex("a*"))"}) {
    CHECK(plan_loki_query(LokiPlanInput{},
                          std::vector<ir::QueryStage>{parse_filter_stage(expr)})
            .is_err());
  }
  // `ignore_case=true` on `search`/`contains` stays local for exact Unicode
  // case folding (`Straße` <-> `STRASSE`).
  CHECK(plan_loki_query(LokiPlanInput{},
                        std::vector<ir::QueryStage>{parse_filter_stage(
                          R"(line.search("STRASSE", ignore_case=true))")})
          .is_err());
  // Negative-only matcher fails Loki's non-empty selector invariant.
  auto neg_only = plan_loki_query(
    LokiPlanInput{},
    std::vector<ir::QueryStage>{parse_filter_stage(R"(labels.app != "dev")")});
  REQUIRE(neg_only.is_ok());
  CHECK(not neg_only.unwrap().has_valid_selector());
  // Go string escaping of quotes, backslashes, and newlines.
  auto esc_plan = plan_loki_query(
    LokiPlanInput{}, std::vector<ir::QueryStage>{
                       parse_filter_stage(R"(labels.app == "a\"b\\c")"),
                       parse_filter_stage(R"("line1\nline2" in line)"),
                     });
  REQUIRE(esc_plan.is_ok());
  CHECK_EQUAL(esc_plan.unwrap().render_logql(),
              R"({app="a\"b\\c"} |= "line1\nline2")");
  // Instant mode declines timestamp bounds; live mode declines upper bounds.
  CHECK(plan_loki_query(LokiPlanInput{.instant = true},
                        std::vector<ir::QueryStage>{parse_filter_stage(
                          R"(timestamp >= 2026-01-01T00:00:00Z)")})
          .is_err());
  CHECK(plan_loki_query(LokiPlanInput{.live = true},
                        std::vector<ir::QueryStage>{parse_filter_stage(
                          R"(timestamp < 2026-01-01T01:00:00Z)")})
          .is_err());
  CHECK(plan_loki_query(LokiPlanInput{.live = true},
                        std::vector<ir::QueryStage>{parse_filter_stage(
                          R"(timestamp >= 2026-01-01T00:00:00Z)")})
          .is_ok());
}

TEST("decode categorized Loki JSON, authoritative tenant attribution, and "
     "budget") {
  // Real Loki `categorize-labels` nested 3-tuple format + out-of-order JSON
  // keys + shared `Arc<StreamMeta const>` across rows.
  auto const streams_json = R"({
    "data": {
      "result": [
        {
          "values": [
            ["1700000000000000000", "hello"],
            ["1700000001000000000", "world", {
              "structuredMetadata": {"trace_id": "t1", "env": "sm-val"},
              "parsed": {"level": "error"}
            }]
          ],
          "stream": {"env": "prod", "app": "api", "__tenant_id__": "team-a"}
        }
      ],
      "resultType": "streams"
    },
    "status": "success"
  })";
  auto fed = TenantAttribution{.federated_tenants = {"team-a", "team-b"}};
  auto decoded = decode_query_json(streams_json, fed);
  REQUIRE(decoded.is_ok());
  auto const* streams = try_as<DecodedStreams>(decoded.unwrap());
  REQUIRE(streams != nullptr);
  REQUIRE_EQUAL(streams->raw_entry_count, size_t{2});
  REQUIRE_EQUAL(streams->rows.size(), size_t{2});
  // Rows in the same stream share one `StreamMeta` allocation.
  CHECK_EQUAL(&*streams->rows[0].stream, &*streams->rows[1].stream);
  CHECK_EQUAL(streams->rows[0].timestamp_ns,
              int64_t{1'700'000'000'000'000'000});
  CHECK_EQUAL(streams->rows[0].line, "hello");
  REQUIRE(streams->rows[0].stream->tenant.has_value());
  CHECK_EQUAL(*streams->rows[0].stream->tenant, "team-a");
  REQUIRE_EQUAL(streams->rows[0].stream->labels.size(), size_t{2});
  CHECK_EQUAL(streams->rows[0].stream->labels[0].name, "app");
  CHECK_EQUAL(streams->rows[0].stream->labels[1].name, "env");
  CHECK(streams->rows[0].structured_metadata.empty());
  CHECK(streams->rows[0].parsed_labels.empty());
  REQUIRE_EQUAL(streams->rows[1].structured_metadata.size(), size_t{2});
  CHECK_EQUAL(streams->rows[1].structured_metadata[0].name, "env");
  CHECK_EQUAL(streams->rows[1].structured_metadata[0].value, "sm-val");
  CHECK_EQUAL(streams->rows[1].structured_metadata[1].name, "trace_id");
  CHECK_EQUAL(streams->rows[1].structured_metadata[1].value, "t1");
  REQUIRE_EQUAL(streams->rows[1].parsed_labels.size(), size_t{1});
  CHECK_EQUAL(streams->rows[1].parsed_labels[0].name, "level");
  CHECK_EQUAL(streams->rows[1].parsed_labels[0].value, "error");
  // Single-tenant attribution is authoritative: stored `__tenant_id__` cannot
  // hijack `tenant`.
  auto const forged_json = R"({
    "status": "success",
    "data": {
      "resultType": "streams",
      "result": [{
        "stream": {"app": "api", "__tenant_id__": "team-evil"},
        "values": [["1700000000000000000", "line"]]
      }]
    }
  })";
  auto single_attr = TenantAttribution{.single_tenant = std::string{"team-a"}};
  auto single_dec = decode_query_json(forged_json, single_attr);
  REQUIRE(single_dec.is_ok());
  auto const& single_row = as<DecodedStreams>(single_dec.unwrap()).rows[0];
  REQUIRE(single_row.stream->tenant.has_value());
  CHECK_EQUAL(*single_row.stream->tenant, "team-a");
  // Federated query ignores forged `__tenant_id__` outside requested set.
  auto fed_forged = decode_query_json(forged_json, fed);
  REQUIRE(fed_forged.is_ok());
  CHECK(not as<DecodedStreams>(fed_forged.unwrap()).rows[0].stream->tenant);
  // Unauthenticated query never populates `tenant` from stream labels.
  auto no_tenant_dec = decode_query_json(forged_json, TenantAttribution{});
  REQUIRE(no_tenant_dec.is_ok());
  CHECK(not as<DecodedStreams>(no_tenant_dec.unwrap()).rows[0].stream->tenant);
  // Flat non-categorized 3-tuple is rejected.
  auto const flat_tuple = R"({
    "status": "success",
    "data": {
      "resultType": "streams",
      "result": [{
        "stream": {"app": "api"},
        "values": [["1700000000000000000", "line", {"trace_id": "flat"}]]
      }]
    }
  })";
  CHECK(decode_query_json(flat_tuple, TenantAttribution{}).is_err());
  // Matrix with exact fractional-ms timestamp `1767225600.001`.
  auto const matrix_json = R"({
    "status": "success",
    "data": {
      "resultType": "matrix",
      "result": [
        {
          "metric": {"level": "error"},
          "values": [
            [1767225600.001, "12.5"],
            [1767225660.5, "+Inf"],
            [1767225720, "NaN"]
          ]
        }
      ]
    }
  })";
  auto mat = decode_query_json(
    matrix_json, TenantAttribution{.single_tenant = std::string{"tenant-1"}});
  REQUIRE(mat.is_ok());
  auto const* metrics = try_as<DecodedMetrics>(mat.unwrap());
  REQUIRE(metrics != nullptr);
  REQUIRE_EQUAL(metrics->rows.size(), size_t{3});
  CHECK_EQUAL(metrics->rows[0].timestamp_ns,
              int64_t{1'767'225'600'001'000'000});
  CHECK_EQUAL(metrics->rows[0].value, 12.5);
  CHECK_EQUAL(*metrics->rows[0].metric->tenant, "tenant-1");
  CHECK_EQUAL(metrics->rows[1].timestamp_ns,
              int64_t{1'767'225'660'500'000'000});
  CHECK(std::isinf(metrics->rows[1].value) and metrics->rows[1].value > 0);
  CHECK(std::isnan(metrics->rows[2].value));
  // Vector response.
  auto const vector_json = R"({
    "status": "success",
    "data": {
      "resultType": "vector",
      "result": [
        {"metric": {"app": "web"}, "value": [1767225600.001, "42"]}
      ]
    }
  })";
  auto vec = decode_query_json(vector_json, TenantAttribution{});
  REQUIRE(vec.is_ok());
  auto const* vmetrics = try_as<DecodedMetrics>(vec.unwrap());
  REQUIRE(vmetrics != nullptr);
  REQUIRE_EQUAL(vmetrics->rows.size(), size_t{1});
  CHECK_EQUAL(vmetrics->rows[0].timestamp_ns,
              int64_t{1'767'225'600'001'000'000});
  CHECK_EQUAL(vmetrics->rows[0].value, 42.0);
  // Decoded-byte budget is enforced.
  CHECK(decode_query_json(streams_json, fed, 64).is_err());
  // Error response must never echo backend error text.
  auto const err_json
    = R"({"status":"error","error":"Bearer super-secret-token leaked"})";
  auto err_res = decode_query_json(err_json, TenantAttribution{});
  REQUIRE(err_res.is_err());
  CHECK(err_res.unwrap_err().find("super-secret-token") == std::string::npos);
}

TEST("QueryPaginator pagination, boundary ties, loop guard, and live idle "
     "advance") {
  auto shared_stream = Arc<StreamMeta const>{
    std::in_place,
    StreamMeta{.labels = {Label{.name = "app", .value = "api"}}},
  };
  auto make_row = [&](int64_t ts, std::string line) {
    return QueryStreamRow{
      .timestamp_ns = ts,
      .stream = shared_stream,
      .line = std::move(line),
    };
  };
  // Forward pagination with boundary tie & intra-page multiplicity.
  auto fwd = QueryPaginator{QueryDirection::forward, 3, int64_t{100},
                            int64_t{500}, None{}};
  auto [s1, e1, l1] = fwd.next_page_params();
  CHECK_EQUAL(*s1, int64_t{100});
  CHECK_EQUAL(*e1, int64_t{500});
  CHECK_EQUAL(l1, uint64_t{3});
  auto p1 = fwd.consume_page(
    DecodedStreams{
      .rows = {make_row(100, "a"), make_row(200, "b1"), make_row(200, "b1")},
      .raw_entry_count = 3,
    },
    l1);
  REQUIRE(p1.is_ok());
  CHECK(p1.unwrap().action == PageAction::continue_next_page);
  REQUIRE_EQUAL(p1.unwrap().rows.size(), size_t{3});
  auto [s2, e2, l2] = fwd.next_page_params();
  CHECK_EQUAL(*s2, int64_t{200});
  CHECK_EQUAL(*e2, int64_t{500});
  auto p2 = fwd.consume_page(
    DecodedStreams{
      .rows = {make_row(200, "b1"), make_row(200, "b1"), make_row(300, "c")},
      .raw_entry_count = 2,
    },
    l2);
  REQUIRE(p2.is_ok());
  CHECK(p2.unwrap().action == PageAction::done);
  REQUIRE_EQUAL(p2.unwrap().rows.size(), size_t{1});
  CHECK_EQUAL(p2.unwrap().rows[0].line, "c");
  // Backward pagination advances `end` to `last_ts + 1`.
  auto bwd = QueryPaginator{QueryDirection::backward, 2, int64_t{100},
                            int64_t{500}, None{}};
  auto bp1 = bwd.consume_page(
    DecodedStreams{
      .rows = {make_row(400, "z"), make_row(300, "y1")},
      .raw_entry_count = 2,
    },
    2);
  REQUIRE(bp1.is_ok());
  CHECK(bp1.unwrap().action == PageAction::continue_next_page);
  auto [bs2, be2, bl2] = bwd.next_page_params();
  CHECK_EQUAL(*bs2, int64_t{100});
  CHECK_EQUAL(*be2, int64_t{301});
  auto bp2 = bwd.consume_page(
    DecodedStreams{
      .rows = {make_row(300, "y1"), make_row(300, "y2")},
      .raw_entry_count = 1,
    },
    bl2);
  REQUIRE(bp2.is_ok());
  CHECK(bp2.unwrap().action == PageAction::done);
  REQUIRE_EQUAL(bp2.unwrap().rows.size(), size_t{1});
  CHECK_EQUAL(bp2.unwrap().rows[0].line, "y2");
  // Identical nanosecond loop guard.
  auto stuck = QueryPaginator{QueryDirection::forward, 2, int64_t{100},
                              int64_t{500}, None{}};
  CHECK(stuck
          .consume_page(
            DecodedStreams{
              .rows = {make_row(200, "x1"), make_row(200, "x2")},
              .raw_entry_count = 2,
            },
            2)
          .is_err());
  // Satisfying `total_limit` on the identical-ns page succeeds cleanly.
  auto limited = QueryPaginator{QueryDirection::forward, 2, int64_t{100},
                                int64_t{500}, uint64_t{2}};
  auto lp1 = limited.consume_page(
    DecodedStreams{
      .rows = {make_row(200, "x1"), make_row(200, "x2")},
      .raw_entry_count = 2,
    },
    2);
  REQUIRE(lp1.is_ok());
  CHECK(lp1.unwrap().action == PageAction::done);
  REQUIRE_EQUAL(lp1.unwrap().rows.size(), size_t{2});
  // Live polling idle cursor advancement + boundary cleanup + late-arrival
  // capture under bounded `delay`.
  auto live = QueryPaginator{QueryDirection::forward, 10, int64_t{1'000},
                             None{}, None{}};
  // Poll 1: [1000, 2000) returns entry at 1500.
  live.set_live_end(2'000);
  auto live_p1 = live.consume_page(
    DecodedStreams{.rows = {make_row(1'500, "first")}, .raw_entry_count = 1},
    10);
  REQUIRE(live_p1.is_ok());
  CHECK(live_p1.unwrap().action == PageAction::done);
  CHECK_EQUAL(live.boundary_retained_count(), size_t{1});
  live.finish_live_poll(2'000);
  CHECK_EQUAL(*live.cursor_start_ns(), int64_t{2'000});
  CHECK_EQUAL(live.boundary_retained_count(), size_t{0});
  // Poll 2 (idle): [2000, 3000) returns 0 entries; cursor still advances!
  live.set_live_end(3'000);
  auto live_p2 = live.consume_page(DecodedStreams{}, 10);
  REQUIRE(live_p2.is_ok());
  CHECK(live_p2.unwrap().rows.empty());
  live.finish_live_poll(3'000);
  CHECK_EQUAL(*live.cursor_start_ns(), int64_t{3'000});
  // Poll 3: late entry at 3200 arrives once `now - delay` reaches 4000.
  live.set_live_end(4'000);
  auto [ls3, le3, ll3] = live.next_page_params();
  CHECK_EQUAL(*ls3, int64_t{3'000});
  CHECK_EQUAL(*le3, int64_t{4'000});
  auto live_p3 = live.consume_page(
    DecodedStreams{.rows = {make_row(3'200, "late-ok")}, .raw_entry_count = 1},
    ll3);
  REQUIRE(live_p3.is_ok());
  REQUIRE_EQUAL(live_p3.unwrap().rows.size(), size_t{1});
  CHECK_EQUAL(live_p3.unwrap().rows[0].line, "late-ok");
}

TEST("resolve_query_time_range computes default 1h window before "
     "intersection") {
  constexpr auto hour_ns
    = std::chrono::duration_cast<std::chrono::nanoseconds>(1h).count();
  constexpr auto half_hour_ns
    = std::chrono::duration_cast<std::chrono::nanoseconds>(30min).count();
  constexpr auto t_12_00 = int64_t{1'767'268'800'000'000'000};
  constexpr auto t_11_30 = t_12_00 - half_hour_ns;
  constexpr auto t_11_00 = t_12_00 - hour_ns;
  constexpr auto t_10_30 = t_11_00 - half_hour_ns;
  constexpr auto now = t_12_00 + hour_ns;
  // Explicit `end=12:00` (no `start`) + `where timestamp < 11:30` narrows
  // `[11:00, 12:00)` to `[11:00, 11:30)` rather than shifting start to `10:30`.
  auto r1
    = resolve_query_time_range(None{}, t_12_00, None{}, t_11_30, now, hour_ns);
  REQUIRE(r1.is_ok());
  CHECK(not r1.unwrap().empty);
  CHECK_EQUAL(r1.unwrap().start_ns, t_11_00);
  CHECK_EQUAL(r1.unwrap().end_ns, t_11_30);
  // Explicit `end=12:00` + `where timestamp < 10:30` yields an empty range.
  auto r2
    = resolve_query_time_range(None{}, t_12_00, None{}, t_10_30, now, hour_ns);
  REQUIRE(r2.is_ok());
  CHECK(r2.unwrap().empty);
  // No explicit bounds + upper bound only narrows `[now - 1h, now)`.
  auto r3 = resolve_query_time_range(None{}, None{}, None{}, now - half_hour_ns,
                                     now, hour_ns);
  REQUIRE(r3.is_ok());
  CHECK(not r3.unwrap().empty);
  CHECK_EQUAL(r3.unwrap().start_ns, now - hour_ns);
  CHECK_EQUAL(r3.unwrap().end_ns, now - half_hour_ns);
  // No explicit bounds + explicit `where` lower and upper bounds use `[T1, T2)`.
  auto r4
    = resolve_query_time_range(None{}, None{}, t_10_30, t_11_30, now, hour_ns);
  REQUIRE(r4.is_ok());
  CHECK(not r4.unwrap().empty);
  CHECK_EQUAL(r4.unwrap().start_ns, t_10_30);
  CHECK_EQUAL(r4.unwrap().end_ns, t_11_30);
}

TEST("materialized batch sizing bounds large shared-label expansion") {
  // Simulate a stream whose shared labels expand to ~16 KiB per row.
  auto big_labels = std::vector<Label>{};
  for (auto i = 0; i < 16; ++i) {
    big_labels.push_back(Label{
      .name = fmt::format("lbl_{}", i),
      .value = std::string(1024, 'x'),
    });
  }
  auto shared = Arc<StreamMeta const>{
    std::in_place,
    StreamMeta{.labels = std::move(big_labels)},
  };
  auto rows = std::vector<QueryStreamRow>{};
  rows.reserve(500);
  for (auto i = 0; i < 500; ++i) {
    rows.push_back(QueryStreamRow{
      .timestamp_ns = int64_t{1'700'000'000'000'000'000} + i,
      .stream = shared,
      .line = "short line",
    });
  }
  auto batches = size_t{0};
  auto total_emitted = size_t{0};
  auto offset = size_t{0};
  constexpr auto cap = size_t{4_Mi};
  while (offset < rows.size()) {
    auto remaining = std::span<QueryStreamRow const>{rows}.subspan(offset);
    auto const n = next_stream_batch_count(remaining, 5'000, cap);
    REQUIRE(n >= 1);
    REQUIRE(n < 500);
    auto batch_bytes = size_t{0};
    for (auto i = size_t{0}; i < n; ++i) {
      batch_bytes += estimate_stream_row_bytes(remaining[i]);
    }
    CHECK(batch_bytes <= cap);
    offset += n;
    total_emitted += n;
    ++batches;
  }
  CHECK_EQUAL(total_emitted, size_t{500});
  CHECK(batches >= 2);
  // A single row larger than `max_bytes` still emits 1 row (never stalls).
  auto tiny_cap_n = next_stream_batch_count(rows, 5'000, 128);
  CHECK_EQUAL(tiny_cap_n, size_t{1});
}
