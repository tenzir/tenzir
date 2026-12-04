//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/nova/export_filter.hpp"

#include "tenzir/data.hpp"
#include "tenzir/location.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/eval_ctx.hpp"
#include "tenzir/nova/instantiate_ctx.hpp"
#include "tenzir/nova/schema_discovery.hpp"
#include "tenzir/nova/structured_storage.hpp"
#include "tenzir/nova/type_id.hpp"
#include "tenzir/offset.hpp"

#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::nova {

namespace {

auto make_binary(ast::expression left, ast::binary_op op, ast::expression right)
  -> ast::expression {
  return ast::expression{
    ast::binary_expr{std::move(left), op, std::move(right)}};
}

auto make_not(ast::expression expr) -> ast::expression {
  return ast::expression{ast::unary_expr{
    located{ast::unary_op::not_, location::unknown}, std::move(expr)}};
}

auto make_constant(data value) -> Option<ast::expression> {
  if (is<pattern>(value)) {
    return None{};
  }
  return ast::expression{
    ast::constant::make(located{std::move(value), location::unknown})};
}

auto make_meta(ast::meta_kind kind) -> ast::expression {
  return ast::expression{ast::meta{kind, location::unknown}};
}

/// The path to the leaf field that `column` flattens. Field names may contain
/// dots, so this addresses every record level separately instead of splitting a
/// flattened key.
auto make_field_path(type const& schema_type, size_t column)
  -> Option<ast::expression> {
  // A `data_extractor` carries the type of its leaf, so the path comes from
  // the schema that `tailor` bound it to.
  auto const* schema = try_as<record_type>(&schema_type);
  if (not schema) {
    return None{};
  }
  auto const index = schema->resolve_flat_index(column);
  auto prefix = offset{};
  auto result = Option<ast::expression>{};
  for (auto position : index) {
    prefix.push_back(position);
    auto name = ast::identifier{std::string{schema->field(prefix).name},
                                location::unknown};
    if (result) {
      result = ast::expression{ast::field_access{
        std::move(*result), location::unknown, false, std::move(name)}};
    } else {
      result = ast::expression{ast::root_field{std::move(name)}};
    }
  }
  return result;
}

auto make_relation(ast::expression lhs, relational_operator op,
                   ast::expression rhs) -> ast::expression {
  switch (op) {
    using enum relational_operator;
    case equal:
      return make_binary(std::move(lhs), ast::binary_op::eq, std::move(rhs));
    case not_equal:
      return make_binary(std::move(lhs), ast::binary_op::neq, std::move(rhs));
    case less:
      return make_binary(std::move(lhs), ast::binary_op::lt, std::move(rhs));
    case less_equal:
      return make_binary(std::move(lhs), ast::binary_op::leq, std::move(rhs));
    case greater:
      return make_binary(std::move(lhs), ast::binary_op::gt, std::move(rhs));
    case greater_equal:
      return make_binary(std::move(lhs), ast::binary_op::geq, std::move(rhs));
    case in:
      return make_binary(std::move(lhs), ast::binary_op::in, std::move(rhs));
    case not_in:
      return make_not(
        make_binary(std::move(lhs), ast::binary_op::in, std::move(rhs)));
    case ni:
      return make_binary(std::move(rhs), ast::binary_op::in, std::move(lhs));
    case not_ni:
      return make_not(
        make_binary(std::move(rhs), ast::binary_op::in, std::move(lhs)));
  }
  TENZIR_UNREACHABLE();
}

auto translate(expression const& expr, type const& schema,
               std::string_view type_id) -> Option<ast::expression>;

template <class Connective>
auto translate_connective(Connective const& xs, ast::binary_op op,
                          type const& schema, std::string_view type_id)
  -> Option<ast::expression> {
  auto result = Option<ast::expression>{};
  for (auto const& x : xs) {
    auto translated = translate(x, schema, type_id);
    if (not translated) {
      return None{};
    }
    result = result
               ? make_binary(std::move(*result), op, std::move(*translated))
               : std::move(*translated);
  }
  return result;
}

auto translate_predicate(predicate const& pred, type const& schema,
                         std::string_view type_id) -> Option<ast::expression> {
  // `normalize` moves extractors to the left-hand side.
  auto const* rhs = try_as<data>(&pred.rhs);
  if (not rhs) {
    return None{};
  }
  if (auto const* extractor = try_as<data_extractor>(&pred.lhs)) {
    auto path = make_field_path(schema, extractor->column);
    auto value = make_constant(*rhs);
    if (not path or not value) {
      return None{};
    }
    return make_relation(std::move(*path), pred.op, std::move(*value));
  }
  if (auto const* extractor = try_as<meta_extractor>(&pred.lhs)) {
    switch (extractor->kind) {
      case meta_extractor::schema:
        return make_constant(
          data{evaluate(data{std::string{schema.name()}}, pred.op, *rhs)});
      case meta_extractor::schema_id:
        return make_constant(
          data{evaluate(data{std::string{type_id}}, pred.op, *rhs)});
      case meta_extractor::import_time: {
        auto value = make_constant(*rhs);
        if (not value) {
          return None{};
        }
        return make_relation(make_meta(ast::meta_kind::import_time), pred.op,
                             std::move(*value));
      }
      case meta_extractor::internal: {
        auto value = make_constant(*rhs);
        if (not value) {
          return None{};
        }
        return make_relation(make_meta(ast::meta_kind::internal), pred.op,
                             std::move(*value));
      }
    }
  }
  return None{};
}

auto translate(expression const& expr, type const& schema,
               std::string_view type_id) -> Option<ast::expression> {
  return match(
    expr,
    [](caf::none_t) -> Option<ast::expression> {
      return None{};
    },
    [&](conjunction const& xs) {
      return translate_connective(xs, ast::binary_op::and_, schema, type_id);
    },
    [&](disjunction const& xs) {
      return translate_connective(xs, ast::binary_op::or_, schema, type_id);
    },
    [&](negation const& x) -> Option<ast::expression> {
      auto translated = translate(x.expr(), schema, type_id);
      if (not translated) {
        return None{};
      }
      return make_not(std::move(*translated));
    },
    [&](predicate const& x) {
      return translate_predicate(x, schema, type_id);
    });
}

/// A legacy type for rows that share their structure but have none as a whole.
/// Every top-level field gets its own type, or `null` if it has none, so that
/// predicates on it match nothing.
auto field_wise_schema(Events const& events,
                       std::vector<storage::Index> const& rows) -> type {
  auto fields = std::vector<record_type::field_view>{};
  auto primary = events.data.to_primary();
  auto const& records = *as<storage::RecordStorage>(primary.storage());
  auto const shape = records.shape_indices.get(rows.front());
  if (shape < 0) {
    return type{record_type{fields}};
  }
  auto selected = storage::BitMap::Mutable{events.length()};
  for (auto row : rows) {
    selected.set(row, true);
  }
  auto const in_rows = std::move(selected).finish();
  for (auto index : records.shape_table.fields(shape)) {
    auto const& column = records.arrays[static_cast<size_t>(index)];
    auto field_type = type{null_type{}};
    auto discovery = SchemaDiscovery{};
    auto present = in_rows & column.present;
    if (auto discovered = discovery.discover(column.data, present)) {
      auto const ids = std::move(discovered).unwrap();
      auto unique = Option<size_t>{};
      auto consistent = true;
      for (auto row : storage::true_bits(present)) {
        auto const id = ids[static_cast<size_t>(row)];
        if (unique and *unique != id) {
          consistent = false;
          break;
        }
        unique = id;
      }
      if (unique and consistent) {
        field_type = discovery.types()[*unique];
      }
    }
    fields.emplace_back(records.names_by_index[static_cast<size_t>(index)],
                        field_type);
  }
  return type{record_type{fields}};
}

} // namespace

auto bound_expression_to_ast(expression const& expr, type const& schema,
                             std::string_view type_id)
  -> Option<ast::expression> {
  return translate(expr, schema, type_id);
}

ExportFilter::ExportFilter(expression expr, taxonomies taxonomies)
  : expr_{std::move(expr)},
    taxonomies_{std::move(taxonomies)},
    registry_{global_registry()} {
}

auto ExportFilter::CacheKeyHash::operator()(CacheKey const& key) const
  -> size_t {
  auto result = std::hash<type>{}(key.schema);
  result ^= std::hash<std::string>{}(key.type_id) + 0x9e3779b9 + (result << 6)
            + (result >> 2);
  return result;
}

auto ExportFilter::prepare(type const& schema, std::string_view type_id,
                           diagnostic_handler& dh) -> Option<Evaluator>& {
  auto key = CacheKey{schema, std::string{type_id}};
  if (auto it = evaluators_.find(key); it != evaluators_.end()) {
    return it->second;
  }
  auto evaluator = [&]() -> Option<Evaluator> {
    // The same steps as for a partition: resolve concepts, then bind the
    // fields. A schema that binds nothing has no matching rows.
    auto resolved = resolve(taxonomies_, expr_, schema);
    if (not resolved) {
      return None{};
    }
    auto normalized = normalize_and_validate(std::move(*resolved));
    if (not normalized) {
      return None{};
    }
    auto bound = tailor(std::move(*normalized), schema);
    if (not bound) {
      return None{};
    }
    auto translated = bound_expression_to_ast(*bound, schema, type_id);
    if (not translated) {
      diagnostic::warning("failed to filter events of schema `{}`",
                          schema.name())
        .note("cannot evaluate `{}` on events in memory", *bound)
        .emit(dh);
      return None{};
    }
    auto prepared
      = Evaluator::make(std::move(*translated), InstantiateCtx{dh, *registry_});
    if (not prepared) {
      return None{};
    }
    return std::move(*prepared);
  }();
  return evaluators_.emplace(std::move(key), std::move(evaluator)).first->second;
}

auto ExportFilter::apply(Events events, diagnostic_handler& dh) -> Events {
  if (not events.mask.any()) {
    return events;
  }
  auto keep = storage::BitMap::Mutable{events.length()};
  // The structural type ID of every row, as `type_id(this)` computes it.
  auto const ids = nova::type_id(Array<Data>{events.data}, events.mask);
  auto evaluate
    = [&](type const& schema, std::vector<storage::Index> const& rows) {
        auto& evaluator = prepare(schema, *ids.get(rows.front()), dh);
        if (not evaluator) {
          return;
        }
        auto selected = events;
        auto mask = storage::BitMap::Mutable{events.length()};
        for (auto row : rows) {
          mask.set(row, true);
        }
        selected.mask = std::move(mask).finish();
        auto result = evaluator->eval(selected, EvalCtx{dh});
        auto predicate = result.get_alternative<Bool>();
        if (not predicate) {
          return;
        }
        auto matches = selected.mask & predicate->present
                       & as<storage::BitMap>(predicate->data.storage());
        for (auto row : storage::true_bits(matches)) {
          keep.set(row, true);
        }
      };
  if (auto groups = group_by_schema(events)) {
    for (auto const& group : groups.unwrap()) {
      // Rows with the same fields may still belong to different schemas.
      auto rows_by_name
        = std::unordered_map<std::string_view, std::vector<storage::Index>>{};
      for (auto row : group.rows) {
        rows_by_name[*events.meta.name.get(row)].push_back(row);
      }
      for (auto const& [name, rows] : rows_by_name) {
        evaluate(type{name, group.schema}, rows);
      }
    }
  } else {
    // Some rows have no legacy type, for example because of a list whose
    // elements have different types. Type their fields one by one instead.
    auto rows_by_structure
      = std::map<std::pair<std::string_view, std::string_view>,
                 std::vector<storage::Index>>{};
    for (auto row : storage::true_bits(events.mask)) {
      rows_by_structure[{*events.meta.name.get(row), *ids.get(row)}].push_back(
        row);
    }
    for (auto const& [key, rows] : rows_by_structure) {
      evaluate(type{key.first, field_wise_schema(events, rows)}, rows);
    }
  }
  events.mask = std::move(keep).finish();
  return events;
}

} // namespace tenzir::nova
