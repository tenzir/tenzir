//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/chunk.hpp"

#include <tenzir/arc.hpp>
#include <tenzir/option.hpp>
#include <tenzir/result.hpp>

#include <re2/re2.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::plugins::loki {

/// LogQL / PromQL label comparison operator.
enum class MatchOp {
  eq,        // =
  neq,       // !=
  regex_eq,  // =~
  regex_neq, // !~
};

/// LogQL line filter operator (`|=`, `!=`, `|~`, `!~`).
enum class LineFilterOp {
  contains,     // |=
  not_contains, // !=
  regex_eq,     // |~
  regex_neq,    // !~
};

/// A single compiled label matcher (`name op value`).
struct LabelMatcher {
  std::string name;
  MatchOp op = MatchOp::eq;
  std::string value;
  /// Compiled RE2 matcher for `regex_eq` and `regex_neq` (`dot_nl` enabled,
  /// evaluated with `FullMatch` to match LogQL/PromQL anchored semantics).
  Option<Arc<re2::RE2 const>> regex;

  /// Returns true if `label_value` satisfies this matcher.
  auto matches(std::string_view label_value) const -> bool;

  /// Returns true if an absent / empty label value satisfies this matcher.
  auto matches_empty() const -> bool {
    return matches("");
  }
};

/// A single compiled LogQL line filter (`|=`, `!=`, `|~`, `!~`).
struct LineFilter {
  LineFilterOp op = LineFilterOp::contains;
  std::string pattern;
  /// Compiled RE2 matcher for `regex_eq` and `regex_neq` (`dot_nl` enabled,
  /// evaluated with `PartialMatch` to match LogQL unanchored line semantics).
  Option<Arc<re2::RE2 const>> regex;

  auto matches(std::string_view line) const -> bool;
};

/// Constructs and validates a `LabelMatcher`, compiling RE2 for regex ops.
auto make_matcher(std::string name, MatchOp op, std::string value)
  -> Result<LabelMatcher, std::string>;

/// Constructs and validates a `LineFilter`, compiling RE2 for regex ops.
auto make_line_filter(LineFilterOp op, std::string pattern)
  -> Result<LineFilter, std::string>;

/// Parsed LogQL stream selector `{k1="v1", ...}` plus optional line filters.
struct StreamSelector {
  std::vector<LabelMatcher> matchers;
  std::vector<LineFilter> line_filters;
  /// True when any line filter or pipeline stage follows `}`.
  bool has_line_filter = false;
  /// True when a pipeline stage beyond `|=`, `!=`, `|~`, `!~` follows `}`.
  bool has_unsupported_pipeline = false;
  /// Raw trailing text after `}` (or the unsupported suffix).
  std::string trailing_pipeline;

  /// Evaluates all label matchers against a label set (missing labels match
  /// as `""`).
  auto matches(std::span<Label const> labels) const -> bool;

  /// Evaluates all parsed line filters against `line`.
  auto matches_line(std::string_view line) const -> bool;
};

/// Parses a LogQL stream selector (`{k="v", ...}`).
///
/// When `allow_trailing_pipeline` is false, any non-whitespace tokens after `}`
/// are rejected with an error. When true (used for delete requests), leading
/// `|=`, `!=`, `|~`, and `!~` line filters are compiled into `line_filters`,
/// and any further unsupported pipeline stages set `has_unsupported_pipeline`.
auto parse_stream_selector(std::string_view input, bool allow_trailing_pipeline
                                                   = false)
  -> Result<StreamSelector, std::string>;

} // namespace tenzir::plugins::loki
