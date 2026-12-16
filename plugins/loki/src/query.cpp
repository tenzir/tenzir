//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/query.hpp"

#include "tenzir/plugins/loki/push.hpp"

#include <tenzir/checked_math.hpp>
#include <tenzir/data.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/detail/string.hpp>
#include <tenzir/pushdown/time_window.hpp>
#include <tenzir/tql2/ast.hpp>

#include <boost/url/parse.hpp>
#include <boost/url/url.hpp>
#include <fmt/chrono.h>
#include <fmt/format.h>
#include <re2/re2.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <ranges>
#include <simdjson.h>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

namespace tenzir::plugins::loki {

namespace {

using namespace std::string_view_literals;

constexpr auto default_query_range_path = "/loki/api/v1/query_range"sv;
constexpr auto instant_query_path = "/loki/api/v1/query"sv;
constexpr auto push_api_path = "/loki/api/v1/push"sv;
constexpr auto ns_per_second = int64_t{1'000'000'000};
constexpr auto ns_per_ms = int64_t{1'000'000};
/// Threshold below which numeric nanoseconds have <= 10 digits (or are
/// negative), which Loki's `ParseTime` would misparse as Unix seconds.
constexpr auto loki_epoch_ambiguity_threshold_ns = int64_t{10'000'000'000};
constexpr auto upper_hex = std::string_view{"0123456789ABCDEF"};

auto is_loki_query_param(std::string_view key) -> bool {
  return key == "query" or key == "start" or key == "end" or key == "time"
         or key == "limit" or key == "direction" or key == "step";
}

auto is_object_storage_scheme(std::string_view lower_scheme) -> bool {
  return lower_scheme == "s3" or lower_scheme == "gs" or lower_scheme == "az"
         or lower_scheme == "abfs" or lower_scheme == "abfss"
         or lower_scheme == "file";
}

auto is_local_filesystem_path(std::string_view url) -> bool {
  return url.starts_with('/') or url.starts_with("./") or url.starts_with("../")
         or url.starts_with("~/");
}

auto is_unreserved_uri_char(unsigned char ch) -> bool {
  return detail::ascii_isalnum(ch) or ch == '-' or ch == '.' or ch == '_'
         or ch == '~';
}

auto decode_hex_nibble(char c) -> int {
  if (c >= '0' and c <= '9') {
    return c - '0';
  }
  if (c >= 'a' and c <= 'f') {
    return 10 + (c - 'a');
  }
  if (c >= 'A' and c <= 'F') {
    return 10 + (c - 'A');
  }
  return -1;
}

/// Decodes a `application/x-www-form-urlencoded` query key for matching
/// against Loki-managed parameter names (e.g. `%71uery` -> `query`).
auto percent_decode_query_key(std::string_view raw) -> std::string {
  auto out = std::string{};
  out.reserve(raw.size());
  for (auto i = size_t{0}; i < raw.size(); ++i) {
    if (raw[i] == '+') {
      out.push_back(' ');
    } else if (raw[i] == '%' and i + 2 < raw.size()) {
      auto const hi = decode_hex_nibble(raw[i + 1]);
      auto const lo = decode_hex_nibble(raw[i + 2]);
      if (hi >= 0 and lo >= 0) {
        out.push_back(static_cast<char>((hi << 4) | lo));
        i += 2;
      } else {
        out.push_back(raw[i]);
      }
    } else {
      out.push_back(raw[i]);
    }
  }
  return out;
}

auto match_op_str(MatchOp op) -> std::string_view {
  switch (op) {
    case MatchOp::eq:
      return "="sv;
    case MatchOp::neq:
      return "!="sv;
    case MatchOp::regex_eq:
      return "=~"sv;
    case MatchOp::regex_neq:
      return "!~"sv;
  }
  TENZIR_UNREACHABLE();
}

auto line_filter_op_str(LineFilterOp op) -> std::string_view {
  switch (op) {
    case LineFilterOp::contains:
      return "|="sv;
    case LineFilterOp::not_contains:
      return "!="sv;
    case LineFilterOp::regex_eq:
      return "|~"sv;
    case LineFilterOp::regex_neq:
      return "!~"sv;
  }
  TENZIR_UNREACHABLE();
}

auto matcher_matches_empty(LogQlMatcher const& m) -> bool {
  switch (m.op) {
    case MatchOp::eq:
      return m.value.empty();
    case MatchOp::neq:
      return not m.value.empty();
    case MatchOp::regex_eq:
    case MatchOp::regex_neq: {
      auto opts = re2::RE2::Options{};
      opts.set_log_errors(false);
      opts.set_dot_nl(true);
      auto compiled = re2::RE2{m.value, opts};
      if (not compiled.ok()) {
        return true;
      }
      auto const full = re2::RE2::FullMatch("", compiled);
      return m.op == MatchOp::regex_eq ? full : not full;
    }
  }
  TENZIR_UNREACHABLE();
}

enum class RawQueryKind {
  none,
  stream_selector,
  log_pipeline,
  metric_or_other,
};

struct ClassifiedRawQuery {
  RawQueryKind kind = RawQueryKind::none;
  std::vector<LogQlMatcher> base_matchers;
};

auto classify_raw_query(Option<std::string> const& raw_query)
  -> ClassifiedRawQuery {
  if (not raw_query) {
    return {.kind = RawQueryKind::none};
  }
  auto const trimmed = detail::trim(*raw_query);
  if (trimmed.empty() or not trimmed.starts_with('{')) {
    return {.kind = RawQueryKind::metric_or_other};
  }
  auto strict = parse_stream_selector(trimmed, false);
  if (strict.is_ok()) {
    // Only rewrite selectors whose base matcher names are plain ASCII
    // identifiers (`[a-zA-Z_][a-zA-Z0-9_]*`). Quoted UTF-8 label selectors
    // stay verbatim as a log pipeline (still pushing time bounds and head).
    auto const all_identifiers = std::ranges::all_of(
      strict.unwrap().matchers, [](LabelMatcher const& m) {
        return is_valid_label_name(m.name);
      });
    if (not all_identifiers) {
      return {.kind = RawQueryKind::log_pipeline};
    }
    auto out = ClassifiedRawQuery{.kind = RawQueryKind::stream_selector};
    out.base_matchers.reserve(strict.unwrap().matchers.size());
    for (auto const& m : strict.unwrap().matchers) {
      out.base_matchers.push_back(LogQlMatcher{
        .label = m.name,
        .op = m.op,
        .value = m.value,
      });
    }
    return out;
  }
  // A range vector such as `{app="api"}[5m]` is not a standalone log pipeline.
  if (trimmed.ends_with(']')) {
    return {.kind = RawQueryKind::metric_or_other};
  }
  auto lenient = parse_stream_selector(trimmed, true);
  if (lenient.is_ok()) {
    return {.kind = RawQueryKind::log_pipeline};
  }
  return {.kind = RawQueryKind::metric_or_other};
}

enum class TargetFieldKind {
  other,
  timestamp,
  tenant,
  line,
  label,
};

struct TargetField {
  TargetFieldKind kind = TargetFieldKind::other;
  std::string key;
};

auto extract_string_const(ast::expression const& expr) -> Option<std::string> {
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* s = try_as<std::string>(c->value)) {
      return *s;
    }
  }
  return None{};
}

auto extract_bool_const(ast::expression const& expr) -> Option<bool> {
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* b = try_as<bool>(c->value)) {
      return *b;
    }
  }
  return None{};
}

auto extract_time_const(ast::expression const& expr) -> Option<time> {
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* t = try_as<time>(c->value)) {
      return *t;
    }
  }
  return None{};
}

auto extract_string_list_const(ast::expression const& expr)
  -> Option<std::vector<std::string>> {
  auto out = std::vector<std::string>{};
  if (auto const* c = try_as<ast::constant>(expr)) {
    auto const* lst = try_as<tenzir::list>(c->value);
    if (not lst) {
      return None{};
    }
    out.reserve(lst->size());
    for (auto const& item : *lst) {
      auto const* s = try_as<std::string>(item);
      if (not s) {
        return None{};
      }
      out.push_back(*s);
    }
    return out;
  }
  if (auto const* lst = try_as<ast::list>(expr)) {
    out.reserve(lst->items.size());
    for (auto const& item : lst->items) {
      auto const* elem = try_as<ast::expression>(item);
      if (not elem) {
        return None{};
      }
      auto s = extract_string_const(*elem);
      if (not s) {
        return None{};
      }
      out.push_back(std::move(*s));
    }
    return out;
  }
  return None{};
}

/// Identifies `timestamp`, `tenant`, `line`, `labels.<k>`, or `labels["<k>"]`.
/// `structured_metadata.<k>` is intentionally left as `other` (evaluated
/// locally) because Loki's unqualified `| k="v"` filter also matches stream
/// labels sharing the same key name.
auto classify_target_field(ast::expression const& expr) -> TargetField {
  if (auto const* rf = try_as<ast::root_field>(expr)) {
    if (rf->id.name == "timestamp") {
      return {.kind = TargetFieldKind::timestamp};
    }
    if (rf->id.name == "tenant") {
      return {.kind = TargetFieldKind::tenant};
    }
    if (rf->id.name == "line") {
      return {.kind = TargetFieldKind::line};
    }
    return {};
  }
  if (auto const* fa = try_as<ast::field_access>(expr)) {
    if (auto const* left = try_as<ast::root_field>(fa->left)) {
      if (left->id.name == "labels") {
        return {.kind = TargetFieldKind::label, .key = fa->name.name};
      }
    }
    return {};
  }
  if (auto const* idx = try_as<ast::index_expr>(expr)) {
    if (auto const* left = try_as<ast::root_field>(idx->expr)) {
      if (left->id.name == "labels") {
        if (auto key = extract_string_const(idx->index)) {
          return {.kind = TargetFieldKind::label, .key = std::move(*key)};
        }
      }
    }
  }
  return {};
}

constexpr auto flip_comparison(ast::binary_op op) -> ast::binary_op {
  switch (op) {
    case ast::binary_op::lt:
      return ast::binary_op::gt;
    case ast::binary_op::leq:
      return ast::binary_op::geq;
    case ast::binary_op::gt:
      return ast::binary_op::lt;
    case ast::binary_op::geq:
      return ast::binary_op::leq;
    default:
      return op;
  }
}

auto is_pushable_loki_key(std::string_view key) -> bool {
  return is_valid_label_name(key) and not key.starts_with("__")
         and not is_logql_keyword(key);
}

auto compile_tql_regex(std::string_view pattern, bool case_insensitive)
  -> Option<std::unique_ptr<re2::RE2>> {
  auto opts = re2::RE2::Options{};
  opts.set_log_errors(false);
  opts.set_dot_nl(false);
  opts.set_case_sensitive(not case_insensitive);
  auto re = std::make_unique<re2::RE2>(pattern, opts);
  if (not re->ok()) {
    return None{};
  }
  return re;
}

auto build_anchored_substring_regex(std::string_view pattern) -> std::string {
  // Loki label regexes are anchored with `DotNL=true`, whereas TQL
  // `match_regex` is unanchored with `DotNL=false`. Wrap the pattern in
  // `(?-s:...)` surrounded by `.*` so both anchoring and `.` behavior match.
  return fmt::format(".*(?-s:{}).*", pattern);
}

auto build_line_regex(std::string_view pattern, bool case_insensitive)
  -> std::string {
  // Always set `-s` explicitly so `.` never matches `\n` regardless of server
  // defaults.
  return case_insensitive ? fmt::format("(?i-s:{})", pattern)
                          : fmt::format("(?-s:{})", pattern);
}

auto join_regex_alternatives(std::span<std::string const> values)
  -> std::string {
  auto pattern = std::string{};
  for (auto i = size_t{0}; i < values.size(); ++i) {
    if (i > 0) {
      pattern.push_back('|');
    }
    pattern += re2::RE2::QuoteMeta(values[i]);
  }
  return pattern;
}

auto restrict_pushed_tenants(LokiQueryPlan& plan,
                             std::vector<std::string> candidates) -> bool {
  auto deduped = std::vector<std::string>{};
  deduped.reserve(candidates.size());
  for (auto& tenant : candidates) {
    if (not is_valid_tenant_id(tenant)) {
      return false;
    }
    if (not std::ranges::contains(deduped, tenant)) {
      deduped.push_back(std::move(tenant));
    }
  }
  if (deduped.empty()) {
    plan.empty = true;
    plan.pushed_tenants = std::vector<std::string>{};
    return true;
  }
  if (not plan.pushed_tenants) {
    plan.pushed_tenants = std::move(deduped);
    return true;
  }
  std::erase_if(*plan.pushed_tenants, [&](std::string const& existing) {
    return not std::ranges::contains(deduped, existing);
  });
  if (plan.pushed_tenants->empty()) {
    plan.empty = true;
  }
  return true;
}

auto apply_time_bound_window(pushdown::TimeWindow& window,
                             pushdown::TimeWindow const& delta, bool live)
  -> bool {
  if (live and delta.end.has_value()) {
    return false;
  }
  window = pushdown::intersect(window, delta);
  return true;
}

/// Returns the resolved standard-library function name for `call`, or `None`
/// for unresolved or user-defined / non-std functions.
auto std_function_name(ast::function_call const& call)
  -> Option<std::string_view> {
  auto const& ref = call.fn.ref;
  if (not ref.resolved() or ref.pkg() != entity_pkg_std
      or ref.segments().size() != 1) {
    return None{};
  }
  return ref.segments().front();
}

auto add_function_conjunct(ast::function_call const& call, bool negated,
                           bool allow_logql_rewrite, LokiQueryPlan& plan,
                           bool& rewrote_logql) -> bool {
  if (not allow_logql_rewrite) {
    return false;
  }
  auto const fn_name = std_function_name(call);
  if (not fn_name) {
    return false;
  }
  if (*fn_name == "match_regex") {
    // TQL `std::match_regex(input, regex)` accepts exactly two positional args.
    if (call.args.size() != 2) {
      return false;
    }
    auto pattern = extract_string_const(call.args[1]);
    if (not pattern) {
      return false;
    }
    auto compiled = compile_tql_regex(*pattern, false);
    if (not compiled) {
      return false;
    }
    auto const field = classify_target_field(call.args[0]);
    if (field.kind == TargetFieldKind::line) {
      plan.line_filters.push_back(LogQlLineFilter{
        .op = negated ? LineFilterOp::regex_neq : LineFilterOp::regex_eq,
        .pattern = build_line_regex(*pattern, false),
      });
      rewrote_logql = true;
      return true;
    }
    if (field.kind == TargetFieldKind::label) {
      // Keep negated label regexes local so absent (`null`) vs empty (`""`)
      // label semantics never diverge from TQL (`not null` is falsy whereas
      // `not false` is true).
      if (negated or not is_pushable_loki_key(field.key)) {
        return false;
      }
      // If `pattern` matches `""`, Loki's `=~` would match absent labels,
      // diverging from TQL where `null.match_regex(...)` is null (falsy).
      if (re2::RE2::PartialMatch("", **compiled)) {
        return false;
      }
      plan.matchers.push_back(LogQlMatcher{
        .label = field.key,
        .op = MatchOp::regex_eq,
        .value = build_anchored_substring_regex(*pattern),
      });
      rewrote_logql = true;
      return true;
    }
    return false;
  }
  if (*fn_name == "contains" or *fn_name == "search") {
    if (call.args.size() < 2) {
      return false;
    }
    auto const field = classify_target_field(call.args[0]);
    if (field.kind != TargetFieldKind::line) {
      return false;
    }
    auto needle = extract_string_const(call.args[1]);
    if (not needle) {
      return false;
    }
    auto exact = false;
    auto ignore_case = false;
    for (auto i = size_t{2}; i < call.args.size(); ++i) {
      auto const* assign = try_as<ast::assignment>(call.args[i]);
      if (not assign) {
        return false;
      }
      auto const* name_field = try_as<ast::root_field>(assign->left);
      if (not name_field) {
        return false;
      }
      auto flag = extract_bool_const(assign->right);
      if (not flag) {
        return false;
      }
      if (name_field->id.name == "exact") {
        exact = *flag;
      } else if (name_field->id.name == "ignore_case") {
        ignore_case = *flag;
      } else {
        return false;
      }
    }
    if (ignore_case) {
      // TQL `search(..., ignore_case=true)` uses full Unicode case folding
      // (e.g. `ß` <-> `ss`), which Go/Loki RE2 `(?i)` does not match. Keep
      // case-insensitive searches local for exact parity.
      return false;
    }
    if (not exact) {
      plan.line_filters.push_back(LogQlLineFilter{
        .op = negated ? LineFilterOp::not_contains : LineFilterOp::contains,
        .pattern = std::move(*needle),
      });
      rewrote_logql = true;
      return true;
    }
    auto quoted = re2::RE2::QuoteMeta(*needle);
    plan.line_filters.push_back(LogQlLineFilter{
      .op = negated ? LineFilterOp::regex_neq : LineFilterOp::regex_eq,
      .pattern = build_line_regex("\\A" + quoted + "\\z", false),
    });
    rewrote_logql = true;
    return true;
  }
  if (*fn_name == "starts_with" or *fn_name == "ends_with") {
    if (call.args.size() != 2) {
      return false;
    }
    auto const field = classify_target_field(call.args[0]);
    if (field.kind != TargetFieldKind::line) {
      return false;
    }
    auto affix = extract_string_const(call.args[1]);
    if (not affix) {
      return false;
    }
    auto quoted = re2::RE2::QuoteMeta(*affix);
    auto body = *fn_name == "starts_with" ? ("\\A" + quoted) : (quoted + "\\z");
    plan.line_filters.push_back(LogQlLineFilter{
      .op = negated ? LineFilterOp::regex_neq : LineFilterOp::regex_eq,
      .pattern = build_line_regex(body, false),
    });
    rewrote_logql = true;
    return true;
  }
  return false;
}

auto add_or_conjunct(ast::expression const& expr, LokiPlanInput const& input,
                     bool allow_logql_rewrite, LokiQueryPlan& plan,
                     bool& rewrote_logql) -> bool {
  auto branches = std::vector<ast::expression const*>{};
  auto flatten
    = [&](this auto const& self, ast::expression const& node) -> void {
    if (auto const* bin = try_as<ast::binary_expr>(node);
        bin and bin->op == ast::binary_op::or_) {
      self(bin->left);
      self(bin->right);
      return;
    }
    branches.push_back(&node);
  };
  flatten(expr);
  if (branches.size() < 2) {
    return false;
  }
  // Pattern 1: All branches are `labels.<k> == "<non-empty>"` for one key.
  if (allow_logql_rewrite) {
    auto label_key = Option<std::string>{};
    auto label_values = std::vector<std::string>{};
    auto all_same_label = true;
    for (auto const* branch : branches) {
      auto const* bin = try_as<ast::binary_expr>(*branch);
      if (not bin or bin->op != ast::binary_op::eq) {
        all_same_label = false;
        break;
      }
      auto left = classify_target_field(bin->left);
      auto right = classify_target_field(bin->right);
      auto use_left = left.kind == TargetFieldKind::label;
      auto const& field = use_left ? left : right;
      auto const& val_expr = use_left ? bin->right : bin->left;
      auto val = extract_string_const(val_expr);
      if (field.kind != TargetFieldKind::label
          or not is_pushable_loki_key(field.key) or not val or val->empty()) {
        all_same_label = false;
        break;
      }
      if (not label_key) {
        label_key = field.key;
      } else if (*label_key != field.key) {
        all_same_label = false;
        break;
      }
      if (not std::ranges::contains(label_values, *val)) {
        label_values.push_back(std::move(*val));
      }
    }
    if (all_same_label and label_key) {
      plan.matchers.push_back(LogQlMatcher{
        .label = *label_key,
        .op = label_values.size() == 1 ? MatchOp::eq : MatchOp::regex_eq,
        .value = label_values.size() == 1
                   ? label_values.front()
                   : join_regex_alternatives(label_values),
      });
      rewrote_logql = true;
      return true;
    }
  }
  // Pattern 2: All branches are `tenant == "<valid>"` when tenant can push.
  if (not input.has_explicit_tenant and not input.has_static_org_id_header) {
    auto tenant_values = std::vector<std::string>{};
    auto all_tenants = true;
    for (auto const* branch : branches) {
      auto const* bin = try_as<ast::binary_expr>(*branch);
      if (not bin or bin->op != ast::binary_op::eq) {
        all_tenants = false;
        break;
      }
      auto left = classify_target_field(bin->left);
      auto right = classify_target_field(bin->right);
      auto use_left = left.kind == TargetFieldKind::tenant;
      auto const& field = use_left ? left : right;
      auto const& val_expr = use_left ? bin->right : bin->left;
      auto val = extract_string_const(val_expr);
      if (field.kind != TargetFieldKind::tenant or not val
          or not is_valid_tenant_id(*val)) {
        all_tenants = false;
        break;
      }
      tenant_values.push_back(std::move(*val));
    }
    if (all_tenants) {
      return restrict_pushed_tenants(plan, std::move(tenant_values));
    }
  }
  // Pattern 3: All branches are `"sub" in line` -> `|~ "(?-s:sub1|sub2)"`.
  if (allow_logql_rewrite) {
    auto line_subs = std::vector<std::string>{};
    auto all_line_subs = true;
    for (auto const* branch : branches) {
      auto const* bin = try_as<ast::binary_expr>(*branch);
      if (not bin or bin->op != ast::binary_op::in) {
        all_line_subs = false;
        break;
      }
      auto needle = extract_string_const(bin->left);
      auto field = classify_target_field(bin->right);
      if (not needle or field.kind != TargetFieldKind::line) {
        all_line_subs = false;
        break;
      }
      line_subs.push_back(std::move(*needle));
    }
    if (all_line_subs) {
      plan.line_filters.push_back(LogQlLineFilter{
        .op = LineFilterOp::regex_eq,
        .pattern = build_line_regex(join_regex_alternatives(line_subs), false),
      });
      rewrote_logql = true;
      return true;
    }
  }
  return false;
}

auto add_conjunct(ast::expression const& expr, bool negated,
                  LokiPlanInput const& input, bool allow_logql_rewrite,
                  LokiQueryPlan& plan, pushdown::TimeWindow& window,
                  bool& rewrote_logql) -> bool {
  if (not expr.kind) {
    return false;
  }
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* b = try_as<bool>(c->value)) {
      auto const truth = negated ? not *b : *b;
      if (not truth) {
        plan.empty = true;
      }
      return true;
    }
    return false;
  }
  if (auto const* un = try_as<ast::unary_expr>(expr)) {
    if (un->op == ast::unary_op::not_) {
      return add_conjunct(un->expr, not negated, input, allow_logql_rewrite,
                          plan, window, rewrote_logql);
    }
    return false;
  }
  if (auto const* call = try_as<ast::function_call>(expr)) {
    return add_function_conjunct(*call, negated, allow_logql_rewrite, plan,
                                 rewrote_logql);
  }
  auto const* bin = try_as<ast::binary_expr>(expr);
  if (not bin) {
    return false;
  }
  using enum ast::binary_op;
  if (bin->op == and_ and not negated) {
    return add_conjunct(bin->left, false, input, allow_logql_rewrite, plan,
                        window, rewrote_logql)
           and add_conjunct(bin->right, false, input, allow_logql_rewrite, plan,
                            window, rewrote_logql);
  }
  if (bin->op == or_ and not negated) {
    return add_or_conjunct(expr, input, allow_logql_rewrite, plan,
                           rewrote_logql);
  }
  if (bin->op == in) {
    if (allow_logql_rewrite) {
      if (auto needle = extract_string_const(bin->left);
          needle
          and classify_target_field(bin->right).kind == TargetFieldKind::line) {
        plan.line_filters.push_back(LogQlLineFilter{
          .op = negated ? LineFilterOp::not_contains : LineFilterOp::contains,
          .pattern = std::move(*needle),
        });
        rewrote_logql = true;
        return true;
      }
    }
    auto const field = classify_target_field(bin->left);
    auto values = extract_string_list_const(bin->right);
    if (not values) {
      return false;
    }
    if (field.kind == TargetFieldKind::tenant) {
      if (negated or input.has_explicit_tenant
          or input.has_static_org_id_header) {
        return false;
      }
      return restrict_pushed_tenants(plan, std::move(*values));
    }
    if (field.kind == TargetFieldKind::label and allow_logql_rewrite) {
      if (not is_pushable_loki_key(field.key)) {
        return false;
      }
      if (values->empty()) {
        if (not negated) {
          plan.empty = true;
        }
        return true;
      }
      for (auto const& v : *values) {
        if (v.empty()) {
          return false;
        }
      }
      // Exact for non-empty values even when `labels.<k>` is absent:
      // in TQL `null in ["v"]` is `false` so `not (null in ["v"])` is
      // `true`, matching Loki's missing-label `""` semantics for `!=`
      // and `!~`.
      auto const op = values->size() == 1
                        ? (negated ? MatchOp::neq : MatchOp::eq)
                        : (negated ? MatchOp::regex_neq : MatchOp::regex_eq);
      auto rendered
        = values->size() == 1 ? (*values)[0] : join_regex_alternatives(*values);
      plan.matchers.push_back(LogQlMatcher{
        .label = field.key,
        .op = op,
        .value = std::move(rendered),
      });
      rewrote_logql = true;
      return true;
    }
    return false;
  }
  auto const left_field = classify_target_field(bin->left);
  auto const right_field = classify_target_field(bin->right);
  if (left_field.kind == TargetFieldKind::other
      and right_field.kind == TargetFieldKind::other) {
    return false;
  }
  auto const use_left = left_field.kind != TargetFieldKind::other;
  auto const& field = use_left ? left_field : right_field;
  auto const& rhs = use_left ? bin->right : bin->left;
  auto op = use_left ? bin->op : flip_comparison(bin->op);
  if (negated) {
    switch (op) {
      case eq:
        op = neq;
        break;
      case neq:
        op = eq;
        break;
      case lt:
        op = geq;
        break;
      case leq:
        op = gt;
        break;
      case gt:
        op = leq;
        break;
      case geq:
        op = lt;
        break;
      default:
        return false;
    }
  }
  if (field.kind == TargetFieldKind::timestamp) {
    if (input.instant or op == neq) {
      return false;
    }
    auto instant = extract_time_const(rhs);
    if (not instant) {
      return false;
    }
    auto const synth = ast::expression{ast::binary_expr{
      ast::expression{ast::root_field{ast::identifier{"timestamp", {}}, false}},
      op,
      ast::expression{ast::constant{*instant, {}}},
    }};
    auto const delta = pushdown::time_window(synth, "timestamp");
    if (not delta.begin and not delta.end) {
      return false;
    }
    return apply_time_bound_window(window, delta, input.live);
  }
  if (field.kind == TargetFieldKind::tenant) {
    if (op != eq or input.has_explicit_tenant
        or input.has_static_org_id_header) {
      return false;
    }
    auto val = extract_string_const(rhs);
    if (not val or not is_valid_tenant_id(*val)) {
      return false;
    }
    return restrict_pushed_tenants(plan, {std::move(*val)});
  }
  if (field.kind == TargetFieldKind::line) {
    if (not allow_logql_rewrite or (op != eq and op != neq)) {
      return false;
    }
    auto val = extract_string_const(rhs);
    if (not val) {
      return false;
    }
    plan.line_filters.push_back(LogQlLineFilter{
      .op = op == eq ? LineFilterOp::regex_eq : LineFilterOp::regex_neq,
      .pattern
      = build_line_regex("\\A" + re2::RE2::QuoteMeta(*val) + "\\z", false),
    });
    rewrote_logql = true;
    return true;
  }
  if (field.kind == TargetFieldKind::label) {
    if (not allow_logql_rewrite or (op != eq and op != neq)
        or not is_pushable_loki_key(field.key)) {
      return false;
    }
    // Keep `== null`, `!= null`, `== ""`, and `!= ""` local so absent vs
    // empty-string labels never diverge between pushed and unpushed execution.
    // For non-empty string literals `"v"`, TQL evaluates `null == "v"` as
    // `false` and `null != "v"` as `true`, matching Loki's missing-label
    // `""` semantics for `=` and `!=` identically.
    auto val = extract_string_const(rhs);
    if (not val or val->empty()) {
      return false;
    }
    plan.matchers.push_back(LogQlMatcher{
      .label = field.key,
      .op = op == eq ? MatchOp::eq : MatchOp::neq,
      .value = std::move(*val),
    });
    rewrote_logql = true;
    return true;
  }
  return false;
}

auto parse_int64_strict(std::string_view text) -> Option<int64_t> {
  if (text.empty()) {
    return None{};
  }
  auto value = int64_t{0};
  auto const* begin = text.data();
  auto const* end = begin + text.size();
  auto const [ptr, ec] = std::from_chars(begin, end, value);
  if (ec != std::errc{} or ptr != end) {
    return None{};
  }
  return value;
}

auto parse_prom_float(std::string_view text) -> Option<double> {
  if (text.empty()) {
    return None{};
  }
  if (text == "NaN" or text == "nan" or text == "+NaN" or text == "-NaN") {
    return std::numeric_limits<double>::quiet_NaN();
  }
  if (text == "+Inf" or text == "Inf" or text == "+inf" or text == "inf") {
    return std::numeric_limits<double>::infinity();
  }
  if (text == "-Inf" or text == "-inf") {
    return -std::numeric_limits<double>::infinity();
  }
  auto copy = std::string{text};
  char* end = nullptr;
  auto const val = std::strtod(copy.c_str(), &end);
  if (end != copy.c_str() + copy.size()) {
    return None{};
  }
  return val;
}

class MemoryBudget {
public:
  explicit MemoryBudget(size_t limit) : limit_{limit} {
  }

  auto charge(size_t bytes) -> Result<void, std::string> {
    if (bytes > limit_ - used_) {
      return Err{
        std::string{"Loki query response exceeds decoded memory limit"}};
    }
    used_ += bytes;
    return {};
  }

private:
  size_t limit_;
  size_t used_ = 0;
};

auto parse_ondemand_string_map(simdjson::ondemand::object obj,
                               std::vector<Label>& out, MemoryBudget& budget)
  -> Result<void, std::string> {
  out.clear();
  for (auto field_res : obj) {
    auto field = simdjson::ondemand::field{};
    if (std::move(field_res).get(field) != simdjson::SUCCESS) {
      return Err{std::string{"malformed object field in Loki JSON response"}};
    }
    auto key_sv = std::string_view{};
    if (field.unescaped_key().get(key_sv) != simdjson::SUCCESS) {
      return Err{std::string{"invalid key in Loki JSON response"}};
    }
    auto key = std::string{key_sv};
    auto val_sv = std::string_view{};
    if (field.value().get_string().get(val_sv) != simdjson::SUCCESS) {
      return Err{std::string{"expected string value in Loki JSON response"}};
    }
    TRY(budget.charge(key.size() + val_sv.size() + sizeof(Label)));
    out.push_back(Label{.name = std::move(key), .value = std::string{val_sv}});
  }
  std::ranges::sort(out, {}, &Label::name);
  return {};
}

auto parse_ondemand_stream_meta(simdjson::ondemand::object obj,
                                TenantAttribution const& attribution,
                                MemoryBudget& budget)
  -> Result<Arc<StreamMeta const>, std::string> {
  auto meta = StreamMeta{};
  meta.tenant = attribution.single_tenant;
  auto const is_federated = not attribution.federated_tenants.empty();
  for (auto field_res : obj) {
    auto field = simdjson::ondemand::field{};
    if (std::move(field_res).get(field) != simdjson::SUCCESS) {
      return Err{std::string{"malformed label object in Loki JSON response"}};
    }
    auto key_sv = std::string_view{};
    if (field.unescaped_key().get(key_sv) != simdjson::SUCCESS) {
      return Err{std::string{"invalid label key in Loki JSON response"}};
    }
    auto key = std::string{key_sv};
    auto val_sv = std::string_view{};
    if (field.value().get_string().get(val_sv) != simdjson::SUCCESS) {
      return Err{std::string{"expected string label value in Loki response"}};
    }
    // Only accept Loki's federation attribution label `__tenant_id__` during
    // multi-tenant queries, and only when it matches one of the requested
    // tenants. Single-tenant and unauthenticated queries keep authoritative
    // tenant attribution immune to stored/raw-query labels.
    if (is_federated and key == "__tenant_id__") {
      if (std::ranges::contains(attribution.federated_tenants, val_sv)) {
        meta.tenant = std::string{val_sv};
      }
      continue;
    }
    TRY(budget.charge(key.size() + val_sv.size() + sizeof(Label)));
    meta.labels.push_back(
      Label{.name = std::move(key), .value = std::string{val_sv}});
  }
  std::ranges::sort(meta.labels, {}, &Label::name);
  TRY(budget.charge(sizeof(StreamMeta)));
  return Arc<StreamMeta const>{std::in_place, std::move(meta)};
}

auto parse_categorized_tuple_extra(simdjson::ondemand::value extra_val,
                                   std::vector<Label>& structured_metadata,
                                   std::vector<Label>& parsed_labels,
                                   MemoryBudget& budget)
  -> Result<void, std::string> {
  auto type = simdjson::ondemand::json_type{};
  if (extra_val.type().get(type) != simdjson::SUCCESS) {
    return Err{std::string{"malformed third element in Loki stream entry"}};
  }
  if (type == simdjson::ondemand::json_type::null) {
    return {};
  }
  if (type != simdjson::ondemand::json_type::object) {
    return Err{
      std::string{"expected metadata object in Loki stream entry tuple"}};
  }
  auto obj = simdjson::ondemand::object{};
  if (extra_val.get_object().get(obj) != simdjson::SUCCESS) {
    return Err{
      std::string{"expected metadata object in Loki stream entry tuple"}};
  }
  // Loki's `X-Loki-Response-Encoding-Flags: categorize-labels` encodes the
  // third tuple element as `{"structuredMetadata": {...}, "parsed": {...}}`.
  for (auto field_res : obj) {
    auto field = simdjson::ondemand::field{};
    if (std::move(field_res).get(field) != simdjson::SUCCESS) {
      return Err{
        std::string{"malformed categorized metadata in Loki stream entry"}};
    }
    auto key_sv = std::string_view{};
    if (field.unescaped_key().get(key_sv) != simdjson::SUCCESS) {
      return Err{
        std::string{"invalid categorized metadata key in Loki stream entry"}};
    }
    auto const key = std::string{key_sv};
    auto sub = field.value();
    auto sub_type = simdjson::ondemand::json_type{};
    if (sub.type().get(sub_type) != simdjson::SUCCESS) {
      return Err{std::string{"malformed categorized metadata value in Loki "
                             "stream entry"}};
    }
    if (key == "structuredMetadata") {
      if (sub_type == simdjson::ondemand::json_type::null) {
        continue;
      }
      if (sub_type != simdjson::ondemand::json_type::object) {
        return Err{std::string{"expected `structuredMetadata` object in Loki "
                               "stream entry"}};
      }
      auto sm_obj = simdjson::ondemand::object{};
      if (sub.get_object().get(sm_obj) != simdjson::SUCCESS) {
        return Err{std::string{"expected `structuredMetadata` object in Loki "
                               "stream entry"}};
      }
      TRY(parse_ondemand_string_map(sm_obj, structured_metadata, budget));
    } else if (key == "parsed") {
      if (sub_type == simdjson::ondemand::json_type::null) {
        continue;
      }
      if (sub_type != simdjson::ondemand::json_type::object) {
        return Err{
          std::string{"expected `parsed` object in Loki stream entry"}};
      }
      auto parsed_obj = simdjson::ondemand::object{};
      if (sub.get_object().get(parsed_obj) != simdjson::SUCCESS) {
        return Err{
          std::string{"expected `parsed` object in Loki stream entry"}};
      }
      TRY(parse_ondemand_string_map(parsed_obj, parsed_labels, budget));
    } else {
      return Err{std::string{"unexpected field in Loki categorized stream "
                             "entry metadata"}};
    }
  }
  return {};
}

auto hash_combine(size_t& seed, size_t value) noexcept -> void {
  seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
}

auto hash_labels(std::vector<Label> const& labels) noexcept -> size_t {
  auto seed = size_t{0};
  for (auto const& label : labels) {
    hash_combine(seed, std::hash<std::string_view>{}(label.name));
    hash_combine(seed, std::hash<std::string_view>{}(label.value));
  }
  return seed;
}

} // namespace

auto LokiQueryPlan::has_valid_selector() const -> bool {
  if (raw_query) {
    return not detail::trim(*raw_query).empty();
  }
  return std::ranges::any_of(matchers, [](LogQlMatcher const& m) {
    return not matcher_matches_empty(m);
  });
}

auto LokiQueryPlan::render_logql() const -> std::string {
  if (raw_query) {
    return *raw_query;
  }
  auto out = std::string{"{"};
  for (auto i = size_t{0}; i < matchers.size(); ++i) {
    if (i > 0) {
      out.append(", ");
    }
    // Loki's LogQL matcher grammar requires an unquoted IDENTIFIER on the left
    // of `=`/`!=`/`=~`/`!~`; quoting e.g. `{"rate"="api"}` triggers HTTP 400.
    TENZIR_ASSERT(is_valid_label_name(matchers[i].label));
    out.append(matchers[i].label);
    out.append(match_op_str(matchers[i].op));
    out.append(format_logql_string(matchers[i].value));
  }
  out.push_back('}');
  for (auto const& lf : line_filters) {
    out.push_back(' ');
    out.append(line_filter_op_str(lf.op));
    out.push_back(' ');
    out.append(format_logql_string(lf.pattern));
  }
  return out;
}

auto normalize_query_url(std::string_view url, bool instant)
  -> Result<NormalizedQueryUrl, QueryUrlError> {
  if (url.empty()) {
    return Err{QueryUrlError{.message = "URL must not be empty"}};
  }
  if (is_local_filesystem_path(url)) {
    return Err{QueryUrlError{
      .message = "`from_loki` queries a live Loki HTTP API, not local storage",
      .hint = "use `from_loki_storage` to read Loki archives directly from "
              "object storage or local files",
    }};
  }
  if (auto const sep = url.find("://"); sep != std::string_view::npos) {
    auto const lower = detail::ascii_tolower(url.substr(0, sep));
    if (is_object_storage_scheme(lower)) {
      return Err{QueryUrlError{
        .message
        = "`from_loki` queries a live Loki HTTP API, not object storage",
        .hint = "use `from_loki_storage` to read Loki archives directly from "
                "object storage or local files",
      }};
    }
  }
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed) {
    return Err{QueryUrlError{.message = "expected a valid HTTP(S) URL"}};
  }
  auto const scheme = detail::ascii_tolower(parsed->scheme());
  if (scheme != "http" and scheme != "https") {
    return Err{QueryUrlError{
      .message = "URL scheme must be `http` or `https`",
      .hint = is_object_storage_scheme(scheme)
                ? "use `from_loki_storage` to read Loki archives directly from "
                  "object storage or local files"
                : "",
    }};
  }
  if (not parsed->has_authority() or parsed->encoded_host().empty()) {
    return Err{QueryUrlError{.message = "URL must contain a host"}};
  }
  auto normalized = boost::urls::url{*parsed};
  // Write back lowercased scheme so downstream TLS helpers recognize `HTTPS://`.
  normalized.set_scheme(scheme);
  // Fragments are client-only per RFC 3986 / RFC 9110 and must never be sent.
  normalized.remove_fragment();
  // Operate on the percent-encoded path so encoded base segments such as
  // `/tenant%2Fblue` are preserved verbatim.
  auto const raw_ep = normalized.encoded_path();
  auto trimmed = std::string{raw_ep.data(), raw_ep.size()};
  while (not trimmed.empty() and trimmed.back() == '/') {
    trimmed.pop_back();
  }
  if (trimmed.ends_with(push_api_path)) {
    return Err{QueryUrlError{
      .message = "`from_loki` cannot query Loki's push endpoint "
                 "`/loki/api/v1/push`",
      .hint = "pass the Loki base URL, or use `to_loki` to push logs",
    }};
  }
  auto encoded_path = std::string{};
  auto kind = instant ? QueryEndpointKind::instant_query
                      : QueryEndpointKind::query_range;
  if (instant) {
    if (trimmed.ends_with(default_query_range_path)) {
      return Err{QueryUrlError{
        .message = "`time` queries the instant endpoint `/loki/api/v1/query`, "
                   "not `/loki/api/v1/query_range`",
        .hint = "pass the Loki base URL or `/loki/api/v1/query`",
      }};
    }
    if (trimmed.ends_with(instant_query_path)) {
      encoded_path = trimmed;
    } else {
      encoded_path = trimmed + std::string{instant_query_path};
    }
  } else {
    if (trimmed.ends_with(instant_query_path)) {
      return Err{QueryUrlError{
        .message = "instant endpoint `/loki/api/v1/query` requires `time=`",
        .hint = "pass `time=` for an instant query, or pass the Loki base URL "
                "or `/loki/api/v1/query_range`",
      }};
    }
    if (trimmed.ends_with(default_query_range_path)) {
      encoded_path = trimmed;
    } else {
      encoded_path = trimmed + std::string{default_query_range_path};
    }
  }
  // Preserve raw non-Loki query parameters (including valueless flags like
  // `?debug` and original percent-encoding) without round-trip rewriting.
  auto raw_base_params = std::vector<std::string>{};
  auto const raw_eq = normalized.encoded_query();
  auto const eq_sv = std::string_view{raw_eq.data(), raw_eq.size()};
  if (not eq_sv.empty()) {
    auto pos = size_t{0};
    while (pos <= eq_sv.size()) {
      auto const amp = eq_sv.find('&', pos);
      auto const seg = amp == std::string_view::npos
                         ? eq_sv.substr(pos)
                         : eq_sv.substr(pos, amp - pos);
      if (not seg.empty()) {
        auto const eq_pos = seg.find('=');
        auto const raw_key
          = eq_pos == std::string_view::npos ? seg : seg.substr(0, eq_pos);
        auto const decoded_key = percent_decode_query_key(raw_key);
        if (not is_loki_query_param(decoded_key)) {
          raw_base_params.emplace_back(seg);
        }
      }
      if (amp == std::string_view::npos) {
        break;
      }
      pos = amp + 1;
    }
  }
  normalized.set_encoded_path(encoded_path);
  return NormalizedQueryUrl{
    .url = std::string{normalized.buffer()},
    .encoded_path = std::move(encoded_path),
    .raw_base_params = std::move(raw_base_params),
    .kind = kind,
  };
}

auto encode_query_component(std::string_view value) -> std::string {
  auto out = std::string{};
  out.reserve(value.size());
  for (auto ch : value) {
    auto const byte = static_cast<unsigned char>(ch);
    if (is_unreserved_uri_char(byte)) {
      out.push_back(ch);
    } else {
      out.push_back('%');
      out.push_back(upper_hex[byte >> 4]);
      out.push_back(upper_hex[byte & 0x0f]);
    }
  }
  return out;
}

auto parse_query_direction(std::string_view value) -> Option<QueryDirection> {
  if (value == "forward") {
    return QueryDirection::forward;
  }
  if (value == "backward") {
    return QueryDirection::backward;
  }
  return None{};
}

auto to_string(QueryDirection dir) -> std::string_view {
  switch (dir) {
    case QueryDirection::forward:
      return "forward"sv;
    case QueryDirection::backward:
      return "backward"sv;
  }
  TENZIR_UNREACHABLE();
}

auto format_loki_duration(duration value) -> std::string {
  auto const ns = value.count();
  TENZIR_ASSERT(ns >= ns_per_ms);
  if (ns % ns_per_second == 0) {
    return fmt::format("{}s", ns / ns_per_second);
  }
  if (ns % ns_per_ms == 0) {
    return fmt::format("{}ms", ns / ns_per_ms);
  }
  // Sub-millisecond fractional remainder: emit exact decimal seconds accepted
  // by Loki/Prometheus rather than unsupported `us`/`ns` suffixes.
  auto const secs = ns / ns_per_second;
  auto frac = fmt::format("{:09d}", ns % ns_per_second);
  while (not frac.empty() and frac.back() == '0') {
    frac.pop_back();
  }
  return fmt::format("{}.{}", secs, frac);
}

auto format_loki_timestamp(int64_t timestamp_ns) -> std::string {
  if (timestamp_ns >= loki_epoch_ambiguity_threshold_ns) {
    return fmt::to_string(timestamp_ns);
  }
  auto const parts = split_timestamp_ns(timestamp_ns);
  auto const tp = std::chrono::sys_seconds{std::chrono::seconds{parts.seconds}};
  if (parts.nanos == 0) {
    return fmt::format("{:%FT%T}Z", tp);
  }
  auto frac = fmt::format("{:09d}", parts.nanos);
  while (not frac.empty() and frac.back() == '0') {
    frac.pop_back();
  }
  return fmt::format("{:%FT%T}.{}Z", tp, frac);
}

auto parse_metric_timestamp_token(std::string_view token)
  -> Result<int64_t, std::string> {
  auto s = detail::trim(token);
  if (s.empty()) {
    return Err{std::string{"empty metric timestamp in Loki response"}};
  }
  auto negative = false;
  auto pos = size_t{0};
  if (s[pos] == '-') {
    negative = true;
    ++pos;
  }
  if (pos >= s.size()) {
    return Err{std::string{"invalid metric timestamp in Loki response"}};
  }
  auto digits = std::string{};
  digits.reserve(s.size());
  auto int_len = size_t{0};
  while (pos < s.size() and s[pos] >= '0' and s[pos] <= '9') {
    digits.push_back(s[pos++]);
    ++int_len;
  }
  auto frac_len = size_t{0};
  if (pos < s.size() and s[pos] == '.') {
    ++pos;
    auto const frac_start = pos;
    while (pos < s.size() and s[pos] >= '0' and s[pos] <= '9') {
      digits.push_back(s[pos++]);
    }
    frac_len = pos - frac_start;
    if (frac_len == 0) {
      return Err{std::string{"invalid metric timestamp in Loki response"}};
    }
  }
  if (int_len == 0 and frac_len == 0) {
    return Err{std::string{"invalid metric timestamp in Loki response"}};
  }
  auto exp = int64_t{0};
  if (pos < s.size() and (s[pos] == 'e' or s[pos] == 'E')) {
    ++pos;
    if (pos >= s.size()) {
      return Err{std::string{"invalid metric timestamp in Loki response"}};
    }
    auto exp_neg = false;
    if (s[pos] == '-' or s[pos] == '+') {
      exp_neg = s[pos] == '-';
      ++pos;
    }
    if (pos >= s.size() or s[pos] < '0' or s[pos] > '9') {
      return Err{std::string{"invalid metric timestamp in Loki response"}};
    }
    while (pos < s.size() and s[pos] >= '0' and s[pos] <= '9') {
      if (exp < 1000) {
        exp = exp * 10 + (s[pos] - '0');
      }
      ++pos;
    }
    if (exp_neg) {
      exp = -exp;
    }
  }
  if (pos != s.size()) {
    return Err{std::string{"invalid metric timestamp in Loki response"}};
  }
  auto first_nz = digits.find_first_not_of('0');
  if (first_nz == std::string::npos) {
    return int64_t{0};
  }
  auto sig = std::string_view{digits}.substr(first_nz);
  // Shift decimal point right by 9 digits to convert seconds -> nanoseconds.
  auto const eff_exp = exp - static_cast<int64_t>(frac_len) + 9;
  auto const max_pos
    = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  auto const max_neg = max_pos + uint64_t{1};
  auto const limit = negative ? max_neg : max_pos;
  auto mag = uint64_t{0};
  if (eff_exp >= 0) {
    if (static_cast<int64_t>(sig.size()) + eff_exp > 20) {
      return Err{std::string{"metric timestamp out of range in Loki response"}};
    }
    for (auto ch : sig) {
      auto const digit = static_cast<uint64_t>(ch - '0');
      if (mag > (limit - digit) / 10) {
        return Err{
          std::string{"metric timestamp out of range in Loki response"}};
      }
      mag = mag * 10 + digit;
    }
    for (auto i = int64_t{0}; i < eff_exp; ++i) {
      if (mag > limit / 10) {
        return Err{
          std::string{"metric timestamp out of range in Loki response"}};
      }
      mag *= 10;
    }
  } else {
    auto const drop = static_cast<size_t>(-eff_exp);
    auto round_up = false;
    if (drop < sig.size()) {
      auto const keep = sig.substr(0, sig.size() - drop);
      auto const rem = sig.substr(sig.size() - drop);
      if (keep.size() > 20) {
        return Err{
          std::string{"metric timestamp out of range in Loki response"}};
      }
      for (auto ch : keep) {
        auto const digit = static_cast<uint64_t>(ch - '0');
        if (mag > (limit - digit) / 10) {
          return Err{
            std::string{"metric timestamp out of range in Loki response"}};
        }
        mag = mag * 10 + digit;
      }
      if (rem[0] > '5') {
        round_up = true;
      } else if (rem[0] == '5') {
        auto const rest_nonzero
          = rem.substr(1).find_first_not_of('0') != std::string_view::npos;
        round_up = rest_nonzero or (mag % 2 == 1);
      }
    } else if (drop == sig.size()) {
      if (sig[0] > '5') {
        round_up = true;
      } else if (sig[0] == '5') {
        round_up
          = sig.substr(1).find_first_not_of('0') != std::string_view::npos;
      }
    }
    if (round_up) {
      if (mag == limit) {
        return Err{
          std::string{"metric timestamp out of range in Loki response"}};
      }
      ++mag;
    }
  }
  if (negative) {
    if (mag == max_neg) {
      return std::numeric_limits<int64_t>::min();
    }
    return -static_cast<int64_t>(mag);
  }
  return static_cast<int64_t>(mag);
}

auto build_query_target(NormalizedQueryUrl const& endpoint,
                        QueryRequestParams const& params) -> std::string {
  auto out = endpoint.encoded_path;
  auto first = true;
  auto append_raw = [&](std::string_view raw) {
    out.push_back(first ? '?' : '&');
    first = false;
    out.append(raw);
  };
  auto append_kv = [&](std::string_view key, std::string_view val) {
    out.push_back(first ? '?' : '&');
    first = false;
    out.append(key);
    out.push_back('=');
    out.append(encode_query_component(val));
  };
  for (auto const& raw : endpoint.raw_base_params) {
    append_raw(raw);
  }
  append_kv("query", params.query);
  if (endpoint.kind == QueryEndpointKind::query_range) {
    if (params.start_ns) {
      append_kv("start", format_loki_timestamp(*params.start_ns));
    }
    if (params.end_ns) {
      append_kv("end", format_loki_timestamp(*params.end_ns));
    }
    if (params.limit) {
      append_kv("limit", fmt::to_string(*params.limit));
    }
    append_kv("direction", to_string(params.direction));
    if (params.step) {
      append_kv("step", format_loki_duration(*params.step));
    }
  } else {
    if (params.time_ns) {
      append_kv("time", format_loki_timestamp(*params.time_ns));
    }
    if (params.limit) {
      append_kv("limit", fmt::to_string(*params.limit));
    }
  }
  return out;
}

auto is_query_reserved_header(std::string_view name, bool has_tenant) -> bool {
  constexpr auto always_reserved = std::array{
    "accept"sv,
    "content-length"sv,
    "host"sv,
    "transfer-encoding"sv,
    "x-loki-response-encoding-flags"sv,
  };
  if (std::ranges::any_of(always_reserved, [name](std::string_view header) {
        return detail::ascii_icase_equal(name, header);
      })) {
    return true;
  }
  return has_tenant and detail::ascii_icase_equal(name, "x-scope-orgid"sv);
}

auto parse_query_org_id(std::string_view value)
  -> Result<std::vector<std::string>, std::string> {
  if (value.empty()) {
    return Err{std::string{"tenant ID must not be empty"}};
  }
  auto out = std::vector<std::string>{};
  auto pos = size_t{0};
  while (pos <= value.size()) {
    auto const bar = value.find('|', pos);
    auto const seg = bar == std::string_view::npos
                       ? value.substr(pos)
                       : value.substr(pos, bar - pos);
    if (not is_valid_tenant_id(seg)) {
      return Err{std::string{"invalid Loki tenant ID in `X-Scope-OrgID`"}};
    }
    if (not std::ranges::contains(out, seg)) {
      out.emplace_back(seg);
    }
    if (bar == std::string_view::npos) {
      break;
    }
    pos = bar + 1;
  }
  return out;
}

auto is_valid_query_org_id(std::string_view value) -> bool {
  return parse_query_org_id(value).is_ok();
}

auto format_tenant_header(std::span<std::string const> tenants) -> std::string {
  auto seen = std::unordered_set<std::string_view>{};
  auto out = std::string{};
  for (auto const& tenant : tenants) {
    TENZIR_ASSERT(is_valid_tenant_id(tenant));
    if (not seen.insert(tenant).second) {
      continue;
    }
    if (not out.empty()) {
      out.push_back('|');
    }
    out.append(tenant);
  }
  return out;
}

auto format_logql_string(std::string_view value) -> std::string {
  return quote_label_string(value);
}

auto is_logql_keyword(std::string_view name) -> bool {
  constexpr auto keywords = std::array{
    "absent_over_time"sv,
    "and"sv,
    "approx_topk"sv,
    "atan2"sv,
    "avg"sv,
    "avg_over_time"sv,
    "bool"sv,
    "bottomk"sv,
    "by"sv,
    "bytes_over_time"sv,
    "bytes_rate"sv,
    "count"sv,
    "count_over_time"sv,
    "count_values"sv,
    "decolorize"sv,
    "drop"sv,
    "first_over_time"sv,
    "group"sv,
    "group_left"sv,
    "group_right"sv,
    "ignoring"sv,
    "inf"sv,
    "json"sv,
    "keep"sv,
    "label_format"sv,
    "last_over_time"sv,
    "limit_ratio"sv,
    "limitk"sv,
    "line_format"sv,
    "logfmt"sv,
    "max"sv,
    "max_over_time"sv,
    "min"sv,
    "min_over_time"sv,
    "nan"sv,
    "offset"sv,
    "on"sv,
    "or"sv,
    "pattern"sv,
    "quantile"sv,
    "quantile_over_time"sv,
    "rate"sv,
    "rate_counter"sv,
    "regexp"sv,
    "scalar"sv,
    "sort"sv,
    "sort_desc"sv,
    "stddev"sv,
    "stddev_over_time"sv,
    "stdvar"sv,
    "stdvar_over_time"sv,
    "sum"sv,
    "sum_over_time"sv,
    "topk"sv,
    "unless"sv,
    "unpack"sv,
    "unwrap"sv,
    "vector"sv,
    "without"sv,
  };
  return std::ranges::any_of(keywords, [name](std::string_view kw) {
    return detail::ascii_icase_equal(name, kw);
  });
}

auto plan_loki_query(LokiPlanInput const& input,
                     std::span<ir::QueryStage const> stages)
  -> Result<LokiQueryPlan, std::string> {
  auto plan = LokiQueryPlan{};
  plan.raw_query = input.raw_query;
  plan.explicit_start_ns = input.explicit_start_ns;
  plan.explicit_end_ns = input.explicit_end_ns;
  if (stages.empty()) {
    if (plan.explicit_start_ns and plan.explicit_end_ns
        and *plan.explicit_start_ns >= *plan.explicit_end_ns) {
      plan.empty = true;
    }
    return plan;
  }
  auto classified = classify_raw_query(input.raw_query);
  if (classified.kind == RawQueryKind::metric_or_other) {
    return Err{std::string{"metric `query` is executed verbatim"}};
  }
  auto const allow_logql_rewrite
    = classified.kind == RawQueryKind::none
      or classified.kind == RawQueryKind::stream_selector;
  if (classified.kind == RawQueryKind::stream_selector) {
    plan.matchers = std::move(classified.base_matchers);
  }
  auto rewrote_logql = false;
  auto window = pushdown::TimeWindow{};
  auto limited = false;
  for (auto const& stage : stages) {
    if (limited and not is<ir::QueryStage::Limit>(stage.kind)) {
      return Err{std::string{"stages after `head` cannot be pushed to Loki"}};
    }
    auto err = match(
      stage.kind,
      [&](ir::QueryStage::Filter const& filter) -> Option<std::string> {
        for (auto const& conjunct : ir::split_conjunction(filter.predicate)) {
          if (not add_conjunct(conjunct, false, input, allow_logql_rewrite,
                               plan, window, rewrote_logql)) {
            return std::string{"LogQL cannot represent the filter predicate"};
          }
        }
        return None{};
      },
      [&](ir::QueryStage::Limit const& lim) -> Option<std::string> {
        plan.limit = plan.limit ? std::min(*plan.limit, lim.count) : lim.count;
        limited = true;
        if (*plan.limit == 0) {
          plan.empty = true;
        }
        return None{};
      },
      [](ir::QueryStage::Sort const&) -> Option<std::string> {
        return std::string{"Loki returns entries ordered by timestamp only"};
      },
      [](ir::QueryStage::Aggregate const&) -> Option<std::string> {
        return std::string{"`summarize` is executed locally in Tenzir"};
      },
      [](auto const&) -> Option<std::string> {
        return std::string{"Loki returns fixed log stream fields"};
      });
    if (err) {
      return Err{std::move(*err)};
    }
  }
  if (rewrote_logql) {
    // Render the composed selector + pushed matchers/line filters.
    plan.raw_query = None{};
  }
  if (window.empty()) {
    plan.empty = true;
  } else {
    if (window.begin) {
      plan.pushed_start_ns = window.begin->time_since_epoch().count();
    }
    if (window.end) {
      auto const inclusive_end = window.end->time_since_epoch().count();
      if (inclusive_end == std::numeric_limits<int64_t>::max()) {
        return Err{std::string{"upper timestamp bound overflows Loki "
                               "half-open range"}};
      }
      plan.pushed_end_ns = inclusive_end + 1;
    }
  }
  // Check statically provable empty intersections between explicit and pushed
  // bounds without disturbing default lookback computation.
  auto const eff_start = plan.explicit_start_ns and plan.pushed_start_ns
                           ? Option<int64_t>{std::max(*plan.explicit_start_ns,
                                                      *plan.pushed_start_ns)}
                           : (plan.explicit_start_ns ? plan.explicit_start_ns
                                                     : plan.pushed_start_ns);
  auto const eff_end
    = plan.explicit_end_ns and plan.pushed_end_ns
        ? Option<int64_t>{std::min(*plan.explicit_end_ns, *plan.pushed_end_ns)}
        : (plan.explicit_end_ns ? plan.explicit_end_ns : plan.pushed_end_ns);
  if (eff_start and eff_end and *eff_start >= *eff_end) {
    plan.empty = true;
  }
  return plan;
}

auto sanitize_url_for_tls(std::string_view url) -> std::string {
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed) {
    return {};
  }
  auto sanitized = boost::urls::url{*parsed};
  sanitized.set_scheme(detail::ascii_tolower(parsed->scheme()));
  sanitized.remove_userinfo();
  sanitized.set_encoded_path("");
  sanitized.remove_query();
  sanitized.remove_fragment();
  return std::string{sanitized.buffer()};
}

auto resolve_query_time_range(Option<int64_t> explicit_start_ns,
                              Option<int64_t> explicit_end_ns,
                              Option<int64_t> pushed_start_ns,
                              Option<int64_t> pushed_end_ns, int64_t now_ns,
                              int64_t default_lookback_ns)
  -> Result<ResolvedTimeRange, std::string> {
  auto eff_start = int64_t{0};
  auto eff_end = int64_t{0};
  if (explicit_start_ns or explicit_end_ns) {
    // Compute the source's own default window from explicit bounds FIRST, then
    // intersect with pushed `where timestamp` bounds so `end=12:00 | where
    // timestamp < 11:30` narrows `[11:00, 12:00)` to `[11:00, 11:30)` instead
    // of shifting `start` to `10:30`.
    auto const base_end = explicit_end_ns.value_or(now_ns);
    auto base_start = int64_t{0};
    if (explicit_start_ns) {
      base_start = *explicit_start_ns;
    } else {
      auto computed = checked_sub(base_end, default_lookback_ns);
      if (not computed) {
        return Err{std::string{"default 1h lookback window underflowed "
                               "minimum timestamp"}};
      }
      base_start = *computed;
    }
    eff_start
      = pushed_start_ns ? std::max(base_start, *pushed_start_ns) : base_start;
    eff_end = pushed_end_ns ? std::min(base_end, *pushed_end_ns) : base_end;
  } else if (pushed_start_ns) {
    // No explicit `start=`/`end=`, and downstream `where` supplies a lower
    // bound: honor `[pushed_start, pushed_end ?: now)`.
    eff_start = *pushed_start_ns;
    eff_end = pushed_end_ns.value_or(now_ns);
  } else {
    // No explicit bounds and no lower `where` bound: default source window is
    // `[now - lookback, now)`, intersected with any upper `where` bound.
    auto const base_end = now_ns;
    auto computed = checked_sub(base_end, default_lookback_ns);
    if (not computed) {
      return Err{std::string{"default 1h lookback window underflowed "
                             "minimum timestamp"}};
    }
    eff_start = *computed;
    eff_end = pushed_end_ns ? std::min(base_end, *pushed_end_ns) : base_end;
  }
  return ResolvedTimeRange{
    .start_ns = eff_start,
    .end_ns = eff_end,
    .empty = eff_start >= eff_end,
  };
}

auto estimate_stream_row_bytes(QueryStreamRow const& row, bool include_labels,
                               bool include_line,
                               bool include_structured_metadata,
                               bool include_tenant) noexcept -> size_t {
  auto bytes = size_t{64};
  if (include_labels) {
    for (auto const& label : row.stream->labels) {
      bytes += label.name.size() + label.value.size() + 16;
    }
    for (auto const& label : row.parsed_labels) {
      bytes += label.name.size() + label.value.size() + 16;
    }
  }
  if (include_line) {
    bytes += row.line.size() + 16;
  }
  if (include_structured_metadata) {
    for (auto const& pair : row.structured_metadata) {
      bytes += pair.name.size() + pair.value.size() + 16;
    }
  }
  if (include_tenant and row.stream->tenant) {
    bytes += row.stream->tenant->size() + 16;
  }
  return bytes;
}

auto estimate_metric_row_bytes(QueryMetricRow const& row, bool include_labels,
                               bool include_tenant) noexcept -> size_t {
  auto bytes = size_t{64};
  if (include_labels) {
    for (auto const& label : row.metric->labels) {
      bytes += label.name.size() + label.value.size() + 16;
    }
  }
  if (include_tenant and row.metric->tenant) {
    bytes += row.metric->tenant->size() + 16;
  }
  return bytes;
}

auto next_stream_batch_count(std::span<QueryStreamRow const> rows,
                             size_t max_rows, size_t max_bytes,
                             bool include_labels, bool include_line,
                             bool include_structured_metadata,
                             bool include_tenant) noexcept -> size_t {
  if (rows.empty()) {
    return 0;
  }
  auto const row_cap = std::max<size_t>(max_rows, 1);
  auto count = size_t{1};
  auto total_bytes
    = estimate_stream_row_bytes(rows[0], include_labels, include_line,
                                include_structured_metadata, include_tenant);
  while (count < rows.size() and count < row_cap) {
    auto const row_bytes
      = estimate_stream_row_bytes(rows[count], include_labels, include_line,
                                  include_structured_metadata, include_tenant);
    if (total_bytes > max_bytes or row_bytes > max_bytes - total_bytes) {
      break;
    }
    total_bytes += row_bytes;
    ++count;
  }
  return count;
}

auto next_metric_batch_count(std::span<QueryMetricRow const> rows,
                             size_t max_rows, size_t max_bytes,
                             bool include_labels, bool include_tenant) noexcept
  -> size_t {
  if (rows.empty()) {
    return 0;
  }
  auto const row_cap = std::max<size_t>(max_rows, 1);
  auto count = size_t{1};
  auto total_bytes
    = estimate_metric_row_bytes(rows[0], include_labels, include_tenant);
  while (count < rows.size() and count < row_cap) {
    auto const row_bytes
      = estimate_metric_row_bytes(rows[count], include_labels, include_tenant);
    if (total_bytes > max_bytes or row_bytes > max_bytes - total_bytes) {
      break;
    }
    total_bytes += row_bytes;
    ++count;
  }
  return count;
}

auto decode_query_json(std::string_view body,
                       TenantAttribution const& attribution,
                       size_t max_decoded_bytes)
  -> Result<DecodedQueryResponse, std::string> {
  auto budget = MemoryBudget{max_decoded_bytes};
  auto padded = simdjson::padded_string{body.data(), body.size()};
  auto parser = simdjson::ondemand::parser{};
  auto doc = simdjson::ondemand::document{};
  if (parser.iterate(padded).get(doc) != simdjson::SUCCESS) {
    return Err{std::string{"failed to parse Loki response as JSON"}};
  }
  auto root = simdjson::ondemand::object{};
  if (doc.get_object().get(root) != simdjson::SUCCESS) {
    return Err{std::string{"expected Loki JSON response to be an object"}};
  }
  auto status_sv = std::string_view{};
  if (root.find_field_unordered("status").get_string().get(status_sv)
      != simdjson::SUCCESS) {
    return Err{std::string{"missing `status` in Loki JSON response"}};
  }
  if (status_sv == "error") {
    return Err{std::string{"Loki query returned an error status"}};
  }
  if (status_sv != "success") {
    return Err{std::string{"unexpected `status` in Loki JSON response"}};
  }
  auto data_obj = simdjson::ondemand::object{};
  if (root.find_field_unordered("data").get_object().get(data_obj)
      != simdjson::SUCCESS) {
    return Err{std::string{"missing `data` object in Loki JSON response"}};
  }
  auto rt_sv = std::string_view{};
  if (data_obj.find_field_unordered("resultType").get_string().get(rt_sv)
      != simdjson::SUCCESS) {
    return Err{std::string{"missing `resultType` in Loki JSON response"}};
  }
  auto const result_type = std::string{rt_sv};
  auto result_arr = simdjson::ondemand::array{};
  if (data_obj.find_field_unordered("result").get_array().get(result_arr)
      != simdjson::SUCCESS) {
    return Err{std::string{"missing `result` array in Loki JSON response"}};
  }
  if (result_type == "streams") {
    auto decoded = DecodedStreams{};
    for (auto stream_res : result_arr) {
      auto stream_obj = simdjson::ondemand::object{};
      if (stream_res.get_object().get(stream_obj) != simdjson::SUCCESS) {
        return Err{
          std::string{"expected stream object in Loki JSON `streams` result"}};
      }
      auto labels_obj = simdjson::ondemand::object{};
      if (stream_obj.find_field_unordered("stream").get_object().get(labels_obj)
          != simdjson::SUCCESS) {
        return Err{
          std::string{"missing `stream` labels object in Loki JSON response"}};
      }
      TRY(auto stream_meta,
          parse_ondemand_stream_meta(labels_obj, attribution, budget));
      auto values_arr = simdjson::ondemand::array{};
      if (stream_obj.find_field_unordered("values").get_array().get(values_arr)
          != simdjson::SUCCESS) {
        return Err{std::string{"missing `values` array in Loki JSON stream"}};
      }
      for (auto entry_res : values_arr) {
        auto tuple_arr = simdjson::ondemand::array{};
        if (entry_res.get_array().get(tuple_arr) != simdjson::SUCCESS) {
          return Err{
            std::string{"expected entry array in Loki JSON stream `values`"}};
        }
        auto it = tuple_arr.begin();
        auto const end = tuple_arr.end();
        if (it == end) {
          return Err{std::string{"truncated entry tuple in Loki JSON stream"}};
        }
        auto ts_str = std::string_view{};
        if ((*it).get_string().get(ts_str) != simdjson::SUCCESS) {
          return Err{
            std::string{"expected string timestamp in Loki JSON stream"}};
        }
        auto ts_ns = parse_int64_strict(ts_str);
        if (not ts_ns) {
          return Err{
            std::string{"invalid nanosecond timestamp in Loki JSON stream"}};
        }
        ++it;
        if (it == end) {
          return Err{std::string{"truncated entry tuple in Loki JSON stream"}};
        }
        auto line_str = std::string_view{};
        if ((*it).get_string().get(line_str) != simdjson::SUCCESS) {
          return Err{std::string{"expected string line in Loki JSON stream"}};
        }
        auto line_copy = std::string{line_str};
        TRY(budget.charge(line_copy.size() + sizeof(QueryStreamRow)));
        ++it;
        auto metadata = std::vector<Label>{};
        auto parsed_labels = std::vector<Label>{};
        if (it != end) {
          auto extra_val = simdjson::ondemand::value{};
          if ((*it).get(extra_val) != simdjson::SUCCESS) {
            return Err{
              std::string{"malformed metadata element in Loki JSON stream"}};
          }
          TRY(parse_categorized_tuple_extra(extra_val, metadata, parsed_labels,
                                            budget));
        }
        decoded.rows.push_back(QueryStreamRow{
          .timestamp_ns = *ts_ns,
          .stream = stream_meta,
          .parsed_labels = std::move(parsed_labels),
          .line = std::move(line_copy),
          .structured_metadata = std::move(metadata),
        });
        ++decoded.raw_entry_count;
      }
    }
    return DecodedQueryResponse{std::move(decoded)};
  }
  if (result_type == "matrix") {
    auto decoded = DecodedMetrics{};
    for (auto series_res : result_arr) {
      auto series_obj = simdjson::ondemand::object{};
      if (series_res.get_object().get(series_obj) != simdjson::SUCCESS) {
        return Err{
          std::string{"expected series object in Loki JSON `matrix` result"}};
      }
      auto metric_obj = simdjson::ondemand::object{};
      if (series_obj.find_field_unordered("metric").get_object().get(metric_obj)
          != simdjson::SUCCESS) {
        return Err{
          std::string{"missing `metric` labels object in Loki JSON response"}};
      }
      TRY(auto metric_meta,
          parse_ondemand_stream_meta(metric_obj, attribution, budget));
      auto values_arr = simdjson::ondemand::array{};
      if (series_obj.find_field_unordered("values").get_array().get(values_arr)
          != simdjson::SUCCESS) {
        return Err{
          std::string{"missing `values` array in Loki JSON matrix series"}};
      }
      for (auto sample_res : values_arr) {
        auto pair_arr = simdjson::ondemand::array{};
        if (sample_res.get_array().get(pair_arr) != simdjson::SUCCESS) {
          return Err{std::string{"expected sample pair in Loki JSON matrix"}};
        }
        auto it = pair_arr.begin();
        auto const end = pair_arr.end();
        if (it == end) {
          return Err{std::string{"truncated sample in Loki JSON matrix"}};
        }
        auto ts_val = simdjson::ondemand::value{};
        if ((*it).get(ts_val) != simdjson::SUCCESS) {
          return Err{
            std::string{"invalid metric timestamp in Loki JSON matrix"}};
        }
        auto ts_type = simdjson::ondemand::json_type{};
        if (ts_val.type().get(ts_type) != simdjson::SUCCESS
            or ts_type != simdjson::ondemand::json_type::number) {
          return Err{
            std::string{"expected numeric metric timestamp in Loki response"}};
        }
        auto const ts_tok = ts_val.raw_json_token();
        TRY(auto ts_ns, parse_metric_timestamp_token(ts_tok));
        ++it;
        if (it == end) {
          return Err{std::string{"truncated sample in Loki JSON matrix"}};
        }
        auto val_str = std::string_view{};
        if ((*it).get_string().get(val_str) != simdjson::SUCCESS) {
          return Err{
            std::string{"expected string metric value in Loki JSON matrix"}};
        }
        auto val = parse_prom_float(val_str);
        if (not val) {
          return Err{std::string{"invalid float value in Loki JSON matrix"}};
        }
        TRY(budget.charge(sizeof(QueryMetricRow)));
        decoded.rows.push_back(QueryMetricRow{
          .timestamp_ns = ts_ns,
          .metric = metric_meta,
          .value = *val,
        });
      }
    }
    return DecodedQueryResponse{std::move(decoded)};
  }
  if (result_type == "vector") {
    auto decoded = DecodedMetrics{};
    for (auto sample_res : result_arr) {
      auto sample_obj = simdjson::ondemand::object{};
      if (sample_res.get_object().get(sample_obj) != simdjson::SUCCESS) {
        return Err{
          std::string{"expected sample object in Loki JSON `vector` result"}};
      }
      auto metric_obj = simdjson::ondemand::object{};
      if (sample_obj.find_field_unordered("metric").get_object().get(metric_obj)
          != simdjson::SUCCESS) {
        return Err{
          std::string{"missing `metric` labels object in Loki JSON response"}};
      }
      TRY(auto metric_meta,
          parse_ondemand_stream_meta(metric_obj, attribution, budget));
      auto pair_arr = simdjson::ondemand::array{};
      if (sample_obj.find_field_unordered("value").get_array().get(pair_arr)
          != simdjson::SUCCESS) {
        return Err{
          std::string{"missing `value` pair in Loki JSON vector sample"}};
      }
      auto it = pair_arr.begin();
      auto const end = pair_arr.end();
      if (it == end) {
        return Err{std::string{"truncated sample in Loki JSON vector"}};
      }
      auto ts_val = simdjson::ondemand::value{};
      if ((*it).get(ts_val) != simdjson::SUCCESS) {
        return Err{std::string{"invalid metric timestamp in Loki JSON vector"}};
      }
      auto ts_type = simdjson::ondemand::json_type{};
      if (ts_val.type().get(ts_type) != simdjson::SUCCESS
          or ts_type != simdjson::ondemand::json_type::number) {
        return Err{
          std::string{"expected numeric metric timestamp in Loki response"}};
      }
      auto const ts_tok = ts_val.raw_json_token();
      TRY(auto ts_ns, parse_metric_timestamp_token(ts_tok));
      ++it;
      if (it == end) {
        return Err{std::string{"truncated sample in Loki JSON vector"}};
      }
      auto val_str = std::string_view{};
      if ((*it).get_string().get(val_str) != simdjson::SUCCESS) {
        return Err{
          std::string{"expected string metric value in Loki JSON vector"}};
      }
      auto val = parse_prom_float(val_str);
      if (not val) {
        return Err{std::string{"invalid float value in Loki JSON vector"}};
      }
      TRY(budget.charge(sizeof(QueryMetricRow)));
      decoded.rows.push_back(QueryMetricRow{
        .timestamp_ns = ts_ns,
        .metric = std::move(metric_meta),
        .value = *val,
      });
    }
    return DecodedQueryResponse{std::move(decoded)};
  }
  return Err{std::string{"unsupported `resultType` in Loki JSON response"}};
}

auto QueryPaginator::BoundaryKeyHash::operator()(
  BoundaryKey const& key) const noexcept -> size_t {
  auto seed = hash_labels(key.stream->labels);
  if (key.stream->tenant) {
    hash_combine(seed, std::hash<std::string_view>{}(*key.stream->tenant));
  }
  hash_combine(seed, hash_labels(key.parsed_labels));
  hash_combine(seed, std::hash<std::string_view>{}(key.line));
  hash_combine(seed, hash_labels(key.structured_metadata));
  return seed;
}

QueryPaginator::QueryPaginator(QueryDirection direction, uint64_t page_size,
                               Option<int64_t> start_ns, Option<int64_t> end_ns,
                               Option<uint64_t> total_limit)
  : direction_{direction},
    page_size_{std::max<uint64_t>(page_size, 2)},
    window_start_ns_{start_ns},
    window_end_ns_{end_ns},
    cursor_start_ns_{start_ns},
    cursor_end_ns_{end_ns},
    remaining_{total_limit} {
}

auto QueryPaginator::next_page_params() const
  -> std::tuple<Option<int64_t>, Option<int64_t>, uint64_t> {
  auto limit = page_size_;
  if (remaining_) {
    auto const needed
      = checked_add(*remaining_, static_cast<uint64_t>(boundary_total_))
          .value_or(page_size_);
    limit = std::min(page_size_, std::max<uint64_t>(needed, 1));
  }
  return {cursor_start_ns_, cursor_end_ns_, limit};
}

auto QueryPaginator::consume_page(DecodedStreams page, uint64_t requested_limit)
  -> Result<PageResult, std::string> {
  auto const raw_count = page.raw_entry_count;
  if (page.rows.empty()) {
    return PageResult{.rows = {}, .action = PageAction::done};
  }
  if (direction_ == QueryDirection::forward) {
    std::ranges::stable_sort(page.rows, {}, &QueryStreamRow::timestamp_ns);
  } else {
    std::ranges::stable_sort(page.rows, std::greater<>{},
                             &QueryStreamRow::timestamp_ns);
  }
  auto const raw_first_ts = page.rows.front().timestamp_ns;
  auto const raw_last_ts = page.rows.back().timestamp_ns;
  auto emitted = std::vector<QueryStreamRow>{};
  emitted.reserve(page.rows.size());
  auto page_boundary_seen
    = std::unordered_map<BoundaryKey, size_t, BoundaryKeyHash>{};
  auto crossed_window = false;
  for (auto const& row : page.rows) {
    auto const ts = row.timestamp_ns;
    if (direction_ == QueryDirection::forward) {
      if (window_start_ns_ and ts < *window_start_ns_) {
        continue;
      }
      if (window_end_ns_ and ts >= *window_end_ns_) {
        crossed_window = true;
        break;
      }
    } else {
      if (window_end_ns_ and ts >= *window_end_ns_) {
        continue;
      }
      if (window_start_ns_ and ts < *window_start_ns_) {
        crossed_window = true;
        break;
      }
    }
    if (boundary_ts_) {
      if ((direction_ == QueryDirection::forward and ts < *boundary_ts_)
          or (direction_ == QueryDirection::backward and ts > *boundary_ts_)) {
        continue;
      }
      if (ts == *boundary_ts_) {
        auto key = BoundaryKey{
          .stream = row.stream,
          .parsed_labels = row.parsed_labels,
          .line = row.line,
          .structured_metadata = row.structured_metadata,
        };
        auto const occ = ++page_boundary_seen[key];
        auto const it = boundary_counts_.find(key);
        if (it != boundary_counts_.end() and occ <= it->second) {
          continue;
        }
      }
    }
    emitted.push_back(row);
    if (remaining_) {
      --(*remaining_);
      if (*remaining_ == 0) {
        return PageResult{.rows = std::move(emitted),
                          .action = PageAction::done};
      }
    }
  }
  if (crossed_window) {
    return PageResult{.rows = std::move(emitted), .action = PageAction::done};
  }
  if (boundary_ts_) {
    auto const regressed
      = (direction_ == QueryDirection::forward and raw_last_ts < *boundary_ts_)
        or (direction_ == QueryDirection::backward
            and raw_last_ts > *boundary_ts_);
    if (regressed) {
      if (raw_count < requested_limit) {
        return PageResult{.rows = std::move(emitted),
                          .action = PageAction::done};
      }
      return Err{std::string{"Loki pagination cursor failed to advance"}};
    }
  }
  if (not boundary_ts_ or raw_last_ts != *boundary_ts_) {
    boundary_ts_ = raw_last_ts;
    boundary_counts_.clear();
    boundary_total_ = 0;
    for (auto const& row : page.rows) {
      if (row.timestamp_ns != raw_last_ts) {
        continue;
      }
      if (window_start_ns_ and row.timestamp_ns < *window_start_ns_) {
        continue;
      }
      if (window_end_ns_ and row.timestamp_ns >= *window_end_ns_) {
        continue;
      }
      auto key = BoundaryKey{
        .stream = row.stream,
        .parsed_labels = row.parsed_labels,
        .line = row.line,
        .structured_metadata = row.structured_metadata,
      };
      ++boundary_counts_[std::move(key)];
      ++boundary_total_;
    }
  } else {
    for (auto const& [key, count] : page_boundary_seen) {
      auto& existing = boundary_counts_[key];
      if (count > existing) {
        boundary_total_ += (count - existing);
        existing = count;
      }
    }
  }
  if (direction_ == QueryDirection::forward) {
    cursor_start_ns_ = cursor_start_ns_
                         ? std::max(*cursor_start_ns_, raw_last_ts)
                         : raw_last_ts;
  } else {
    if (raw_last_ts == std::numeric_limits<int64_t>::max()) {
      return Err{std::string{"Loki backward pagination cursor overflowed "
                             "maximum timestamp"}};
    }
    auto const next_end = raw_last_ts + 1;
    cursor_end_ns_
      = cursor_end_ns_ ? std::min(*cursor_end_ns_, next_end) : next_end;
  }
  if (raw_count < requested_limit) {
    return PageResult{.rows = std::move(emitted), .action = PageAction::done};
  }
  if (raw_first_ts == raw_last_ts
      and (boundary_total_ >= page_size_ or emitted.empty())) {
    return Err{fmt::format("Loki pagination cannot advance: page of {} "
                           "entries shares an identical nanosecond timestamp",
                           raw_count)};
  }
  if (direction_ == QueryDirection::forward and window_end_ns_
      and *cursor_start_ns_ >= *window_end_ns_) {
    return PageResult{.rows = std::move(emitted), .action = PageAction::done};
  }
  if (direction_ == QueryDirection::backward and window_start_ns_
      and *cursor_end_ns_ <= *window_start_ns_) {
    return PageResult{.rows = std::move(emitted), .action = PageAction::done};
  }
  return PageResult{.rows = std::move(emitted),
                    .action = PageAction::continue_next_page};
}

auto QueryPaginator::set_live_end(int64_t end_ns) -> void {
  window_end_ns_ = end_ns;
  cursor_end_ns_ = end_ns;
}

auto QueryPaginator::finish_live_poll(int64_t end_ns) -> void {
  // The half-open `[cursor, end_ns)` window has been drained completely, so
  // advance the cursor to `end_ns` (preventing idle window growth) and drop
  // stale boundary dedup entries strictly below `end_ns`.
  if (not cursor_start_ns_ or end_ns > *cursor_start_ns_) {
    cursor_start_ns_ = end_ns;
  }
  if (boundary_ts_ and *boundary_ts_ < end_ns) {
    boundary_ts_ = None{};
    boundary_counts_.clear();
    boundary_total_ = 0;
  }
}

} // namespace tenzir::plugins::loki
