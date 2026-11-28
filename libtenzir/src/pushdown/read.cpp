//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/pushdown/read.hpp"

#include "tenzir/nova/structured_storage.hpp"
#include "tenzir/tql2/filter.hpp"

#include <algorithm>
#include <string_view>

namespace tenzir::pushdown {

namespace {

class RequiredFieldCollector final
  : public ast::visitor<RequiredFieldCollector> {
public:
  template <class T>
  auto visit(T& x) -> void {
    enter(x);
  }

  auto visit(ast::assignment& x) -> void {
    // The left side of a named argument is a label, not a field.
    visit(x.right);
  }

  auto visit(ast::index_expr& x) -> void {
    // A runtime index may select any field below its container.
    if (not is<ast::constant>(x.index)) {
      if (auto base = ast::field_path::try_from(x.expr)) {
        add(std::move(*base), true);
      } else {
        visit(x.expr);
      }
      visit(x.index);
      return;
    }
    enter(x);
  }

  auto visit(ast::expression& expr) -> void {
    if (auto path = ast::field_path::try_from(expr)) {
      add(std::move(*path), false);
      return;
    }
    enter(expr);
  }

  std::vector<RequiredField> fields;

private:
  auto add(ast::field_path path, bool subtree) -> void {
    auto name = [](ast::field_path::segment const& segment) {
      return std::string_view{segment.id.name};
    };
    auto same = [&](RequiredField const& field) {
      return field.subtree == subtree
             and std::ranges::equal(field.path.path(), path.path(), {}, name,
                                    name);
    };
    if (std::ranges::any_of(fields, same)) {
      return;
    }
    fields.push_back({std::move(path), subtree});
  }
};

} // namespace

auto required_fields(ast::expression const& expr)
  -> std::vector<RequiredField> {
  auto collector = RequiredFieldCollector{};
  auto copy = expr;
  collector.visit(copy);
  return std::move(collector.fields);
}

auto read_projection(Option<ir::OptimizeProjection> projection,
                     std::vector<ast::expression> const& filter)
  -> Option<std::vector<std::string>> {
  for (auto const& expr : filter) {
    ir::add_refs_to_projection(projection, expr);
  }
  if (not projection) {
    return {};
  }
  auto result = std::vector<std::string>{};
  for (auto const& field : *projection) {
    if (field.path().empty()) {
      return {};
    }
    auto name = field.path().front().id.name;
    if (std::ranges::find(result, name) == result.end()) {
      result.push_back(name);
    }
  }
  return result;
}

auto read_projection_paths(Option<ir::OptimizeProjection> projection,
                           std::vector<ast::expression> const& filter)
  -> Option<ir::OptimizeProjection> {
  for (auto const& expr : filter) {
    ir::add_refs_to_projection(projection, expr);
  }
  if (projection and std::ranges::any_of(*projection, [](auto const& field) {
        return field.path().empty();
      })) {
    return {};
  }
  return projection;
}

auto make_projection_tree(Option<ir::OptimizeProjection> projection)
  -> Option<Arc<nova::ProjectionTree const>> {
  auto paths = read_projection_paths(std::move(projection), {});
  if (not paths) {
    return None{};
  }
  auto tree = nova::ProjectionTree{};
  for (auto const& field : *paths) {
    auto segments = std::vector<std::string_view>{};
    segments.reserve(field.path().size());
    for (auto const& segment : field.path()) {
      segments.push_back(segment.id.name);
    }
    tree.add_path(segments);
    if (tree.root().is_all()) {
      return None{};
    }
  }
  return Arc<nova::ProjectionTree const>{std::move(tree)};
}

auto apply_read(table_slice slice, std::vector<ast::expression> const& filter,
                Option<uint64_t>& remaining, base_ctx ctx) -> table_slice {
  for (auto const& expr : filter) {
    if (slice.rows() == 0) {
      break;
    }
    slice = filter2(slice, expr, ctx, false);
  }
  if (remaining) {
    slice = head(std::move(slice), *remaining);
    *remaining -= slice.rows();
  }
  return slice;
}

auto apply_read(nova::Events events, std::span<nova::Evaluator> filters,
                Option<uint64_t>& remaining, diagnostic_handler& dh)
  -> nova::Events {
  for (auto& filter : filters) {
    if (not events.mask.any()) {
      break;
    }
    auto result = filter.eval(events, nova::EvalCtx{dh});
    auto predicate = result.get_alternative<nova::Bool>();
    auto present = predicate ? events.mask & predicate->present
                             : nova::storage::BitMap{events.length(), false};
    // A `null` predicate filters the row out without warning, like `where`:
    // `null` is an absent value, not a type error.
    auto null_predicate = result.get_alternative<nova::Null>();
    auto null_present = null_predicate
                          ? events.mask & null_predicate->present
                          : nova::storage::BitMap{events.length(), false};
    if (events.mask.and_not(present).and_not(null_present).any()) {
      diagnostic::warning("expected `bool`").primary(filter.location()).emit(dh);
    }
    events.mask = predicate
                    ? std::move(present)
                        & as<nova::storage::BitMap>(predicate->data.storage())
                    : nova::storage::BitMap{events.length(), false};
  }
  if (remaining) {
    auto count = detail::narrow<uint64_t>(events.active_count());
    if (count > *remaining) {
      events.mask
        = std::move(events.mask)
            .keep_first(detail::narrow<nova::storage::Index>(*remaining));
      count = *remaining;
    }
    *remaining -= count;
  }
  return events;
}

auto skip_rows(nova::Events events, uint64_t& count) -> nova::Events {
  if (count == 0) {
    return events;
  }
  auto const active = detail::narrow<uint64_t>(events.active_count());
  auto const skipped = std::min(active, count);
  events.mask = events.mask.and_not(
    events.mask.keep_first(detail::narrow<nova::storage::Index>(skipped)));
  count -= skipped;
  return events;
}

auto project(nova::Events events, ir::OptimizeProjection const& projection)
  -> nova::Events {
  if (std::ranges::any_of(projection, [](auto const& field) {
        return field.path().empty();
      })) {
    return events;
  }
  auto data = std::move(events.data).to_primary();
  auto const& storage = *as<nova::storage::RecordStorage>(data.storage());
  auto dropped = std::vector<std::string>{};
  for (auto const& [name, _] : storage.names) {
    auto const view = std::string_view{name};
    auto keep = std::ranges::any_of(projection, [&](auto const& field) {
      return field.path().front().id.name == view;
    });
    if (not keep) {
      dropped.emplace_back(view);
    }
  }
  if (not dropped.empty()) {
    auto names = std::vector<std::string_view>{dropped.begin(), dropped.end()};
    // Dropping the fields from every physical row, not only the active ones,
    // lets the record array forget them entirely.
    auto all_rows = nova::storage::BitMap{data.length(), true};
    data = std::move(data).without_fields(names, std::move(all_rows));
  }
  events.data = std::move(data);
  return events;
}

} // namespace tenzir::pushdown
