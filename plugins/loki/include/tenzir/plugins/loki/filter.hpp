//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/logql.hpp"

#include <tenzir/option.hpp>
#include <tenzir/tql2/ast.hpp>

#include <cstdint>
#include <span>
#include <string>
#include <unordered_set>
#include <vector>

namespace tenzir::plugins::loki {

/// Sound over-approximation of pushed-down TQL `where` predicates used to prune
/// Loki index periods, tenants, TSDB postings, chunk page markers, and chunk
/// keys.
///
/// Every original TQL predicate is still enforced locally via
/// `pushdown::apply_read`, so pushdown only ever prunes guaranteed non-matches.
struct PushdownConstraints {
  /// Inclusive nanosecond lower/upper timestamp bounds.
  Option<int64_t> min_time_ns;
  Option<int64_t> max_time_ns;

  /// When set, only these tenants can match.
  Option<std::unordered_set<std::string>> allowed_tenants;

  /// Tenants known to be excluded (`tenant != "x"`).
  std::unordered_set<std::string> excluded_tenants;

  /// Label matchers pushed into TSDB postings and stream filtering.
  std::vector<LabelMatcher> label_matchers;

  /// True when the pushed constraints are provably unsatisfiable (e.g.,
  /// `min_time_ns > max_time_ns`, empty tenant intersection, or `x in []`).
  bool impossible = false;

  /// Converts inclusive nanosecond bounds to inclusive millisecond bounds for
  /// Loki chunk keys and TSDB queries (rounding outward so no overlapping chunk
  /// is ever dropped).
  auto min_time_ms() const noexcept -> Option<int64_t>;
  auto max_time_ms() const noexcept -> Option<int64_t>;

  /// Returns true if `tenant` is permitted by `allowed_tenants` and
  /// `excluded_tenants`.
  auto allows_tenant(std::string_view tenant) const -> bool;

  /// Tightens `this` with another set of constraints (logical AND).
  auto intersect_with(PushdownConstraints const& other) -> void;
};

/// Converts an inclusive nanosecond lower bound to the tightest millisecond
/// lower bound (`ceil(ns / 1e6)`), so a millisecond interval `[a_ms, b_ms]`
/// overlaps `[start_ns, +inf)` iff `b_ms >= ceil_ns_to_ms(start_ns)`.
auto ceil_ns_to_ms(int64_t ns) noexcept -> int64_t;

/// Converts an inclusive nanosecond upper bound to the tightest millisecond
/// upper bound (`floor(ns / 1e6)`), so a millisecond interval `[a_ms, b_ms]`
/// overlaps `(-inf, end_ns]` iff `a_ms <= floor_ns_to_ms(end_ns)`.
auto floor_ns_to_ms(int64_t ns) noexcept -> int64_t;

/// Extracts sound pushdown constraints from TQL filter expressions (such as
/// `args.optimization.filter`).
auto extract_pushdown(std::span<ast::expression const> filters)
  -> PushdownConstraints;

} // namespace tenzir::plugins::loki
