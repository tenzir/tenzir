//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/expression.hpp"
#include "tenzir/nova/eval.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/option.hpp"
#include "tenzir/taxonomies.hpp"
#include "tenzir/tql2/ast.hpp"
#include "tenzir/tql2/registry.hpp"
#include "tenzir/type.hpp"

#include <string>
#include <string_view>
#include <unordered_map>

namespace tenzir::nova {

/// Filters events with an index-side expression the way the partition stores
/// evaluate it, without converting the events. For every schema, concepts
/// resolve to the fields that the schema has, and a predicate on a field that
/// the schema lacks matches nothing instead of warning about it.
class ExportFilter {
public:
  ExportFilter(expression expr, taxonomies taxonomies);

  /// Narrows the mask of `events` to the rows that match.
  auto apply(Events events, diagnostic_handler& dh) -> Events;

private:
  /// A schema and the structural type ID of its rows, as `type_id(this)`
  /// computes it. Different structures can share a schema when not all of
  /// their fields have a type.
  struct CacheKey {
    type schema;
    std::string type_id;

    friend auto operator==(CacheKey const&, CacheKey const&) -> bool = default;
  };

  struct CacheKeyHash {
    auto operator()(CacheKey const& key) const -> size_t;
  };

  /// Returns the filter for rows of one schema and structure, or `None` if no
  /// such row can match.
  auto prepare(type const& schema, std::string_view type_id,
               diagnostic_handler& dh) -> Option<Evaluator>&;

  expression expr_;
  taxonomies taxonomies_;
  Arc<registry const> registry_;
  std::unordered_map<CacheKey, Option<Evaluator>, CacheKeyHash> evaluators_;
};

/// Translates an expression that `tailor` bound to a schema into TQL, or
/// returns `None` if TQL cannot express one of its predicates. The schema name
/// and the structural type ID of its rows are known, so predicates on them
/// fold into constants.
auto bound_expression_to_ast(expression const& expr, type const& schema,
                             std::string_view type_id)
  -> Option<ast::expression>;

} // namespace tenzir::nova
