//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/diagnostics.hpp"
#include "tenzir/option.hpp"
#include "tenzir/pipeline.hpp"
#include "tenzir/tql2/ast.hpp"

namespace tenzir {

/// Creates a record that maps `path` to `value`.
///
/// # Examples
//
/// ["foo", "bar"] -> {"foo": {"bar": value}}
/// [] -> value
[[nodiscard]] auto consume_path(std::span<const ast::field_path::segment> path,
                                series value) -> series;

enum class assign_position {
  front,
  back,
};

[[nodiscard]] auto assign(std::span<const ast::field_path::segment> left,
                          series right, series input, diagnostic_handler& dh,
                          assign_position position) -> series;

[[nodiscard]] auto
assign(const ast::selector& left, series right, const table_slice& input,
       diagnostic_handler& dh, assign_position position = assign_position::back)
  -> std::vector<table_slice>;

[[nodiscard]] auto
assign(const ast::field_path& left, series right, const table_slice& input,
       diagnostic_handler& dh, assign_position position = assign_position::back)
  -> table_slice;

[[nodiscard]] auto assign(const ast::meta& left, const series& right,
                          const table_slice& input, diagnostic_handler& diag)
  -> std::vector<table_slice>;

[[nodiscard]] auto resolve_move_keyword(ast::assignment assignment)
  -> std::pair<ast::assignment, std::vector<ast::field_path>>;

/// Rejects `move` in a branch of a conditional expression, such as `move x` in
/// `a = move x if c` or `a = y else move x`.
///
/// `resolve_move_keyword` reports a moved field regardless of where the `move`
/// appears, so a `move` in a branch that is not taken would still drop its
/// field.
///
/// Only Tenzir v7 and later reject it.
[[nodiscard]] auto
validate_move_keyword(ast::assignment assignment, diagnostic_handler& dh)
  -> failure_or<void>;

/// Validates that the left-hand side of an assignment describes a selector.
///
/// Emits a diagnostic and fails for expressions that cannot be assigned to.
/// This includes `$` variables, which only bind names to constant values.
[[nodiscard]] auto resolve_assignment_left(const ast::assignment& assignment,
                                           diagnostic_handler& dh)
  -> failure_or<ast::selector>;

/// Drops `fields` from `slice`, warning about fields that do not exist.
///
/// Redundant entries, such as dropping the same field twice or dropping both a
/// record and a field within it, are silently ignored. The `drop` operator
/// reports them when the pipeline is compiled.
[[nodiscard]] auto
drop(const table_slice& slice, std::span<const ast::field_path> fields,
     diagnostic_handler& dh) -> table_slice;

} // namespace tenzir
