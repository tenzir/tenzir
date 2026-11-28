//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/filter.hpp"

#include <tenzir/data.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/tql2/ast.hpp>
#include <tenzir/variant.hpp>

#include <fmt/format.h>
#include <re2/re2.h>

#include <algorithm>
#include <limits>
#include <utility>

namespace tenzir::plugins::loki {

namespace {

constexpr auto ns_per_ms = int64_t{1'000'000};

constexpr auto floor_div(int64_t a, int64_t b) noexcept -> int64_t {
  TENZIR_ASSERT(b > 0);
  auto q = a / b;
  auto r = a % b;
  if (r < 0) {
    --q;
  }
  return q;
}

constexpr auto ceil_div(int64_t a, int64_t b) noexcept -> int64_t {
  TENZIR_ASSERT(b > 0);
  auto q = a / b;
  auto r = a % b;
  if (r > 0) {
    ++q;
  }
  return q;
}

enum class FieldKind {
  other,
  timestamp,
  tenant,
  label,
};

struct TargetField {
  FieldKind kind = FieldKind::other;
  std::string label_name;
};

auto extract_string_constant(ast::expression const& expr)
  -> Option<std::string> {
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* s = try_as<std::string>(c->value)) {
      return *s;
    }
  }
  return None{};
}

auto extract_time_constant_ns(ast::expression const& expr) -> Option<int64_t> {
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* t = try_as<tenzir::time>(c->value)) {
      return t->time_since_epoch().count();
    }
  }
  return None{};
}

auto extract_bool_constant(ast::expression const& expr) -> Option<bool> {
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* b = try_as<bool>(c->value)) {
      return *b;
    }
  }
  return None{};
}

/// Identifies `timestamp`, `tenant`, `labels.<k>`, or `labels["<k>"]`.
auto classify_field(ast::expression const& expr) -> TargetField {
  if (auto const* rf = try_as<ast::root_field>(expr)) {
    if (rf->id.name == "timestamp") {
      return {.kind = FieldKind::timestamp};
    }
    if (rf->id.name == "tenant") {
      return {.kind = FieldKind::tenant};
    }
    return {};
  }
  if (auto const* fa = try_as<ast::field_access>(expr)) {
    if (auto const* left_rf = try_as<ast::root_field>(fa->left)) {
      if (left_rf->id.name == "labels") {
        return {.kind = FieldKind::label, .label_name = fa->name.name};
      }
    }
    return {};
  }
  if (auto const* idx = try_as<ast::index_expr>(expr)) {
    if (auto const* left_rf = try_as<ast::root_field>(idx->expr)) {
      if (left_rf->id.name == "labels") {
        if (auto key = extract_string_constant(idx->index)) {
          return {.kind = FieldKind::label, .label_name = std::move(*key)};
        }
      }
    }
    return {};
  }
  return {};
}

/// Extracts a constant list of strings from either a constant-folded `list` or
/// an `ast::list` literal. Returns `None` if any element is non-constant, a
/// spread, or null (so null-matching `in` stays conservative).
auto extract_string_list(ast::expression const& expr)
  -> Option<std::vector<std::string>> {
  auto out = std::vector<std::string>{};
  if (auto const* c = try_as<ast::constant>(expr)) {
    auto const* lst = try_as<tenzir::list>(c->value);
    if (not lst) {
      return None{};
    }
    for (auto const& item : *lst) {
      if (is<caf::none_t>(item)) {
        return None{};
      }
      if (auto const* s = try_as<std::string>(item)) {
        out.push_back(*s);
      }
    }
    return out;
  }
  if (auto const* lst = try_as<ast::list>(expr)) {
    for (auto const& item : lst->items) {
      auto const* elem = try_as<ast::expression>(item);
      if (not elem) {
        return None{};
      }
      auto const* c = try_as<ast::constant>(*elem);
      if (not c or is<caf::none_t>(c->value)) {
        return None{};
      }
      if (auto const* s = try_as<std::string>(c->value)) {
        out.push_back(*s);
      }
    }
    return out;
  }
  return None{};
}

constexpr auto flip_op(ast::binary_op op) -> ast::binary_op {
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

auto tighten_min(Option<int64_t>& target, int64_t value) -> void {
  if (not target or value > *target) {
    target = value;
  }
}

auto tighten_max(Option<int64_t>& target, int64_t value) -> void {
  if (not target or value < *target) {
    target = value;
  }
}

auto apply_time_comparison(PushdownConstraints& out, ast::binary_op op,
                           int64_t rhs_ns) -> void {
  switch (op) {
    case ast::binary_op::eq:
      tighten_min(out.min_time_ns, rhs_ns);
      tighten_max(out.max_time_ns, rhs_ns);
      break;
    case ast::binary_op::geq:
      tighten_min(out.min_time_ns, rhs_ns);
      break;
    case ast::binary_op::gt:
      if (rhs_ns == std::numeric_limits<int64_t>::max()) {
        out.impossible = true;
      } else {
        tighten_min(out.min_time_ns, rhs_ns + 1);
      }
      break;
    case ast::binary_op::leq:
      tighten_max(out.max_time_ns, rhs_ns);
      break;
    case ast::binary_op::lt:
      if (rhs_ns == std::numeric_limits<int64_t>::min()) {
        out.impossible = true;
      } else {
        tighten_max(out.max_time_ns, rhs_ns - 1);
      }
      break;
    default:
      break;
  }
  if (out.min_time_ns and out.max_time_ns
      and *out.min_time_ns > *out.max_time_ns) {
    out.impossible = true;
  }
}

auto restrict_tenants(PushdownConstraints& out,
                      std::unordered_set<std::string> set) -> void {
  if (not out.allowed_tenants) {
    out.allowed_tenants = std::move(set);
  } else {
    for (auto it = out.allowed_tenants->begin();
         it != out.allowed_tenants->end();) {
      if (not set.contains(*it)) {
        it = out.allowed_tenants->erase(it);
      } else {
        ++it;
      }
    }
  }
  for (auto const& excluded : out.excluded_tenants) {
    out.allowed_tenants->erase(excluded);
  }
  if (out.allowed_tenants->empty()) {
    out.impossible = true;
  }
}

auto add_label_matcher(PushdownConstraints& out, std::string name, MatchOp op,
                       std::string value) -> void {
  // Never push internal Loki reserved labels (`__name__`, `__loki_tenant__`,
  // etc.) into TSDB postings.
  if (name.starts_with("__")) {
    return;
  }
  auto matcher = make_matcher(std::move(name), op, std::move(value));
  if (matcher) {
    out.label_matchers.push_back(std::move(matcher).unwrap());
  }
}

auto extract_expr(ast::expression const& expr, PushdownConstraints& out)
  -> void;

auto extract_or(ast::binary_expr const& bin, PushdownConstraints& out) -> void {
  auto left_c = PushdownConstraints{};
  auto right_c = PushdownConstraints{};
  extract_expr(bin.left, left_c);
  extract_expr(bin.right, right_c);
  if (left_c.impossible and right_c.impossible) {
    out.impossible = true;
    return;
  }
  if (left_c.impossible) {
    out.intersect_with(right_c);
    return;
  }
  if (right_c.impossible) {
    out.intersect_with(left_c);
    return;
  }
  // Union time bounds only if both branches bound the same side.
  if (left_c.min_time_ns and right_c.min_time_ns) {
    tighten_min(out.min_time_ns,
                std::min(*left_c.min_time_ns, *right_c.min_time_ns));
  }
  if (left_c.max_time_ns and right_c.max_time_ns) {
    tighten_max(out.max_time_ns,
                std::max(*left_c.max_time_ns, *right_c.max_time_ns));
  }
  // Union allowed tenants if both branches restrict tenants.
  if (left_c.allowed_tenants and right_c.allowed_tenants) {
    auto combined = *left_c.allowed_tenants;
    combined.insert(right_c.allowed_tenants->begin(),
                    right_c.allowed_tenants->end());
    restrict_tenants(out, std::move(combined));
  }
  if (out.min_time_ns and out.max_time_ns
      and *out.min_time_ns > *out.max_time_ns) {
    out.impossible = true;
  }
}

auto extract_not(ast::expression const& inner, PushdownConstraints& out)
  -> void {
  auto const* bin = try_as<ast::binary_expr>(inner);
  if (not bin) {
    return;
  }
  auto left_field = classify_field(bin->left);
  auto right_field = classify_field(bin->right);
  auto field = left_field.kind != FieldKind::other ? left_field : right_field;
  auto const& rhs
    = left_field.kind != FieldKind::other ? bin->right : bin->left;
  auto op = left_field.kind != FieldKind::other ? bin->op : flip_op(bin->op);
  if (field.kind == FieldKind::timestamp) {
    auto ts = extract_time_constant_ns(rhs);
    if (not ts) {
      return;
    }
    switch (op) {
      case ast::binary_op::lt:
        apply_time_comparison(out, ast::binary_op::geq, *ts);
        break;
      case ast::binary_op::leq:
        apply_time_comparison(out, ast::binary_op::gt, *ts);
        break;
      case ast::binary_op::gt:
        apply_time_comparison(out, ast::binary_op::leq, *ts);
        break;
      case ast::binary_op::geq:
        apply_time_comparison(out, ast::binary_op::lt, *ts);
        break;
      default:
        break;
    }
    return;
  }
  if (field.kind == FieldKind::tenant and op == ast::binary_op::eq) {
    if (auto s = extract_string_constant(rhs)) {
      out.excluded_tenants.insert(*s);
      if (out.allowed_tenants) {
        out.allowed_tenants->erase(*s);
        if (out.allowed_tenants->empty()) {
          out.impossible = true;
        }
      }
    }
    return;
  }
  if (field.kind == FieldKind::label and op == ast::binary_op::eq) {
    if (auto s = extract_string_constant(rhs); s and not s->empty()) {
      add_label_matcher(out, field.label_name, MatchOp::neq, std::move(*s));
    }
  }
}

auto extract_function_call(ast::function_call const& call,
                           PushdownConstraints& out) -> void {
  if (call.fn.path.empty() or call.fn.path.back().name != "match_regex") {
    return;
  }
  if (call.args.size() < 2) {
    return;
  }
  auto field = classify_field(call.args[0]);
  if (field.kind != FieldKind::label) {
    return;
  }
  auto pattern = extract_string_constant(call.args[1]);
  if (not pattern) {
    return;
  }
  auto case_insensitive = false;
  for (auto i = size_t{2}; i < call.args.size(); ++i) {
    auto const* assign = try_as<ast::assignment>(call.args[i]);
    if (not assign) {
      return;
    }
    auto const* name_field = try_as<ast::root_field>(assign->left);
    if (not name_field) {
      return;
    }
    auto const& arg_name = name_field->id.name;
    if (arg_name == "case_insensitive") {
      auto flag = extract_bool_constant(assign->right);
      if (not flag) {
        return;
      }
      case_insensitive = *flag;
    } else {
      return;
    }
  }
  // TQL `match_regex` is unanchored substring search; wrap as `.*(?:pat).*`
  // for anchored LogQL RE2 matching (preserving `(?i)` when requested).
  auto anchored = case_insensitive ? fmt::format("(?i).*(?:{}).*", *pattern)
                                   : fmt::format(".*(?:{}).*", *pattern);
  add_label_matcher(out, field.label_name, MatchOp::regex_eq,
                    std::move(anchored));
}

auto extract_expr(ast::expression const& expr, PushdownConstraints& out)
  -> void {
  if (not expr.kind) {
    return;
  }
  if (auto const* c = try_as<ast::constant>(expr)) {
    if (auto const* b = try_as<bool>(c->value); b and not *b) {
      out.impossible = true;
    }
    return;
  }
  if (auto const* un = try_as<ast::unary_expr>(expr)) {
    if (un->op == ast::unary_op::not_) {
      extract_not(un->expr, out);
    }
    return;
  }
  if (auto const* call = try_as<ast::function_call>(expr)) {
    extract_function_call(*call, out);
    return;
  }
  auto const* bin = try_as<ast::binary_expr>(expr);
  if (not bin) {
    return;
  }
  if (bin->op == ast::binary_op::and_) {
    extract_expr(bin->left, out);
    extract_expr(bin->right, out);
    return;
  }
  if (bin->op == ast::binary_op::or_) {
    extract_or(*bin, out);
    return;
  }
  if (bin->op == ast::binary_op::in) {
    auto field = classify_field(bin->left);
    auto values = extract_string_list(bin->right);
    if (not values) {
      return;
    }
    if (field.kind == FieldKind::tenant) {
      auto set
        = std::unordered_set<std::string>{values->begin(), values->end()};
      restrict_tenants(out, std::move(set));
      return;
    }
    if (field.kind == FieldKind::label) {
      if (values->empty()) {
        out.impossible = true;
        return;
      }
      // If any empty string is in the set, stay conservative (let local filter
      // handle it).
      for (auto const& v : *values) {
        if (v.empty()) {
          return;
        }
      }
      if (values->size() == 1) {
        add_label_matcher(out, field.label_name, MatchOp::eq, (*values)[0]);
        return;
      }
      auto pattern = std::string{};
      for (auto i = size_t{0}; i < values->size(); ++i) {
        if (i > 0) {
          pattern.push_back('|');
        }
        pattern += re2::RE2::QuoteMeta((*values)[i]);
      }
      add_label_matcher(out, field.label_name, MatchOp::regex_eq,
                        std::move(pattern));
    }
    return;
  }
  auto left_field = classify_field(bin->left);
  auto right_field = classify_field(bin->right);
  if (left_field.kind == FieldKind::other
      and right_field.kind == FieldKind::other) {
    return;
  }
  auto use_left = left_field.kind != FieldKind::other;
  auto const& field = use_left ? left_field : right_field;
  auto const& rhs = use_left ? bin->right : bin->left;
  auto op = use_left ? bin->op : flip_op(bin->op);
  if (field.kind == FieldKind::timestamp) {
    if (auto ts = extract_time_constant_ns(rhs)) {
      apply_time_comparison(out, op, *ts);
    }
    return;
  }
  if (field.kind == FieldKind::tenant) {
    auto s = extract_string_constant(rhs);
    if (not s) {
      return;
    }
    if (op == ast::binary_op::eq) {
      auto set = std::unordered_set<std::string>{};
      set.insert(std::move(*s));
      restrict_tenants(out, std::move(set));
    } else if (op == ast::binary_op::neq) {
      out.excluded_tenants.insert(*s);
      if (out.allowed_tenants) {
        out.allowed_tenants->erase(*s);
        if (out.allowed_tenants->empty()) {
          out.impossible = true;
        }
      }
    }
    return;
  }
  if (field.kind == FieldKind::label) {
    auto s = extract_string_constant(rhs);
    if (not s) {
      return;
    }
    // Leave `== ""` and `!= ""` residual: in TQL an absent label is `null`,
    // where `null != ""` is `true`, whereas Loki's `k!=""` rejects absent
    // labels.
    if (s->empty()) {
      return;
    }
    if (op == ast::binary_op::eq) {
      add_label_matcher(out, field.label_name, MatchOp::eq, std::move(*s));
    } else if (op == ast::binary_op::neq) {
      add_label_matcher(out, field.label_name, MatchOp::neq, std::move(*s));
    }
  }
}

} // namespace

auto ceil_ns_to_ms(int64_t ns) noexcept -> int64_t {
  return ceil_div(ns, ns_per_ms);
}

auto floor_ns_to_ms(int64_t ns) noexcept -> int64_t {
  return floor_div(ns, ns_per_ms);
}

auto PushdownConstraints::min_time_ms() const noexcept -> Option<int64_t> {
  if (not min_time_ns) {
    return None{};
  }
  return floor_div(*min_time_ns, ns_per_ms);
}

auto PushdownConstraints::max_time_ms() const noexcept -> Option<int64_t> {
  if (not max_time_ns) {
    return None{};
  }
  return ceil_div(*max_time_ns, ns_per_ms);
}

auto PushdownConstraints::allows_tenant(std::string_view tenant) const -> bool {
  if (impossible) {
    return false;
  }
  auto key = std::string{tenant};
  if (excluded_tenants.contains(key)) {
    return false;
  }
  if (allowed_tenants and not allowed_tenants->contains(key)) {
    return false;
  }
  return true;
}

auto PushdownConstraints::intersect_with(PushdownConstraints const& other)
  -> void {
  if (other.impossible) {
    impossible = true;
  }
  if (other.min_time_ns) {
    tighten_min(min_time_ns, *other.min_time_ns);
  }
  if (other.max_time_ns) {
    tighten_max(max_time_ns, *other.max_time_ns);
  }
  if (min_time_ns and max_time_ns and *min_time_ns > *max_time_ns) {
    impossible = true;
  }
  for (auto const& ex : other.excluded_tenants) {
    excluded_tenants.insert(ex);
    if (allowed_tenants) {
      allowed_tenants->erase(ex);
      if (allowed_tenants->empty()) {
        impossible = true;
      }
    }
  }
  if (other.allowed_tenants) {
    restrict_tenants(*this, *other.allowed_tenants);
  }
  label_matchers.insert(label_matchers.end(), other.label_matchers.begin(),
                        other.label_matchers.end());
}

auto extract_pushdown(std::span<ast::expression const> filters)
  -> PushdownConstraints {
  auto result = PushdownConstraints{};
  for (auto const& expr : filters) {
    extract_expr(expr, result);
    if (result.impossible) {
      break;
    }
  }
  return result;
}

} // namespace tenzir::plugins::loki
