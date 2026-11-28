//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/compile_ctx.hpp"
#include "tenzir/detail/serialize.hpp"
#include "tenzir/pipeline.hpp"
#include "tenzir/plugin/register.hpp"
#include "tenzir/pushdown/read.hpp"
#include "tenzir/series_builder.hpp"
#include "tenzir/test/registry.hpp"
#include "tenzir/test/test.hpp"
#include "tenzir/tql2/parser.hpp"
#include "tenzir/tql2/resolve.hpp"

#include <caf/binary_deserializer.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>

using namespace tenzir;

namespace {

auto expression_from(std::string_view text) -> ast::expression {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto s = session{provider};
  auto expr
    = parse_expression_with_location_override(text, location::unknown, s);
  REQUIRE(expr);
  return std::move(*expr);
}

auto projection_from(std::string_view text) -> Option<ir::OptimizeProjection> {
  auto field = ast::field_path::try_from(expression_from(text));
  REQUIRE(field);
  auto result = ir::OptimizeProjection{};
  result.push_back(std::move(*field));
  return result;
}

auto projection_from(std::initializer_list<std::string_view> fields)
  -> Option<ir::OptimizeProjection> {
  auto result = Option<ir::OptimizeProjection>{ir::OptimizeProjection{}};
  for (auto field : fields) {
    ir::add_to_projection(result, projection_from(field)->front());
  }
  return result;
}

auto projection_paths(Option<ir::OptimizeProjection> const& projection)
  -> std::vector<std::vector<std::string>> {
  REQUIRE(projection);
  auto result = std::vector<std::vector<std::string>>{};
  for (auto const& field : *projection) {
    auto path = std::vector<std::string>{};
    for (auto const& segment : field.path()) {
      path.push_back(segment.id.name);
    }
    result.push_back(std::move(path));
  }
  return result;
}

auto compile_reader(base_ctx ctx) -> ir::pipeline {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto ast = parse_pipeline_with_location_override(
    "read_feather", location::unknown, provider.as_session());
  REQUIRE(ast);
  REQUIRE(resolve_entities(*ast, ExternPrelude::empty(), ctx));
  auto root = compile_ctx::make_root(ctx);
  auto compiled = std::move(*ast).compile(root);
  REQUIRE(compiled);
  auto instantiated = ir::instantiate(std::move(*compiled), ctx);
  REQUIRE(instantiated);
  return std::move(*instantiated);
}

auto serialize(auto const& value) -> caf::byte_buffer {
  auto result = caf::byte_buffer{};
  REQUIRE(detail::serialize(result, value));
  return result;
}

auto slice_from(int64_t start) -> table_slice {
  auto builder = series_builder{};
  for (auto i = start; i < start + 3; ++i) {
    builder.record().field("id").data(i);
  }
  return builder.finish_assert_one_slice("test.read");
}

} // namespace

TEST("reader projection includes filter columns and retains top-level "
     "records") {
  auto filter = std::vector<ast::expression>{};
  filter.push_back(expression_from("nested.x >= 4"));
  auto result = pushdown::read_projection(projection_from("id"), filter);
  REQUIRE(result);
  CHECK_EQUAL(*result, (std::vector<std::string>{"id", "nested"}));
  result = pushdown::read_projection(projection_from("nested.x"), {});
  REQUIRE(result);
  CHECK_EQUAL(*result, (std::vector<std::string>{"nested"}));
}

TEST("named arguments label parameters rather than reference fields") {
  auto expr = expression_from("x.starts_with(\"a\", ignore_case=y)");
  auto refs = ast::collect_refs(expr);
  REQUIRE(refs);
  REQUIRE_EQUAL(refs->field_paths.size(), size_t{2});
  CHECK_EQUAL(refs->field_paths[0].path()[0].id.name, "x");
  CHECK_EQUAL(refs->field_paths[1].path()[0].id.name, "y");
  auto projection = Option<ir::OptimizeProjection>{ir::OptimizeProjection{}};
  ir::add_refs_to_projection(projection, expression_from("x.starts_with(\"a\", "
                                                         "ignore_case=true)"));
  CHECK_EQUAL(projection_paths(projection),
              (std::vector<std::vector<std::string>>{{"x"}}));
}

TEST("reader projection tracks function arguments and stays conservative on "
     "whole events and dynamic indices") {
  auto filter = std::vector<ast::expression>{};
  filter.push_back(expression_from("string(other) == \"4\""));
  auto columns = pushdown::read_projection(projection_from("id"), filter);
  REQUIRE(columns);
  CHECK_EQUAL(*columns, (std::vector<std::string>{"id", "other"}));
  filter.clear();
  filter.push_back(expression_from("string(this) == \"4\""));
  CHECK(not pushdown::read_projection(projection_from("id"), filter));
  filter.clear();
  filter.push_back(expression_from("xs[i] == 1"));
  CHECK(not pushdown::read_projection(projection_from("id"), filter));
  CHECK(not pushdown::read_projection(projection_from("this"), {}));
  CHECK(not pushdown::read_projection({}, {}));
}

TEST("path-preserving reader projection keeps nested paths and filter "
     "fields") {
  auto filter = std::vector<ast::expression>{};
  filter.push_back(expression_from("nested.y >= 4"));
  auto result
    = pushdown::read_projection_paths(projection_from("nested.x"), filter);
  CHECK_EQUAL(projection_paths(result), (std::vector<std::vector<std::string>>{
                                          {"nested", "x"}, {"nested", "y"}}));
  filter.clear();
  filter.push_back(expression_from("string(nested.y) == \"4\""));
  result = pushdown::read_projection_paths(projection_from("nested.x"), filter);
  CHECK_EQUAL(projection_paths(result), (std::vector<std::vector<std::string>>{
                                          {"nested", "x"}, {"nested", "y"}}));
  filter.clear();
  filter.push_back(expression_from("string(this) == \"4\""));
  CHECK(not pushdown::read_projection_paths(projection_from("id"), filter));
  filter.clear();
  filter.push_back(expression_from("xs[i] == 1"));
  CHECK(not pushdown::read_projection_paths(projection_from("id"), filter));
  CHECK(not pushdown::read_projection_paths(projection_from("this"), {}));
  CHECK(not pushdown::read_projection_paths({}, {}));
}

TEST("reader limit counts matching rows across batches") {
  auto filter = std::vector<ast::expression>{};
  filter.push_back(expression_from("id >= 4"));
  auto remaining = Option<uint64_t>{3};
  auto dh = collecting_diagnostic_handler{};
  CHECK_EQUAL(pushdown::apply_read(slice_from(0), filter, remaining,
                                   base_ctx{dh, test::builtin_registry()})
                .rows(),
              0u);
  CHECK_EQUAL(*remaining, 3u);
  CHECK_EQUAL(pushdown::apply_read(slice_from(3), filter, remaining,
                                   base_ctx{dh, test::builtin_registry()})
                .rows(),
              2u);
  CHECK_EQUAL(*remaining, 1u);
  CHECK_EQUAL(pushdown::apply_read(slice_from(6), filter, remaining,
                                   base_ctx{dh, test::builtin_registry()})
                .rows(),
              1u);
  CHECK_EQUAL(*remaining, 0u);
  CHECK_EQUAL(pushdown::apply_read(slice_from(9), filter, remaining,
                                   base_ctx{dh, test::builtin_registry()})
                .rows(),
              0u);
}

TEST("projection intersection treats unrestricted requests as the identity") {
  auto projection = Option<ir::OptimizeProjection>{};
  ir::intersect_projection(projection, None{});
  CHECK(not projection);
  ir::intersect_projection(projection, projection_from("id"));
  CHECK_EQUAL(projection_paths(projection),
              projection_paths(projection_from("id")));
  ir::intersect_projection(projection, None{});
  CHECK_EQUAL(projection_paths(projection),
              projection_paths(projection_from("id")));
  ir::intersect_projection(projection, projection_from("id"));
  CHECK_EQUAL(projection_paths(projection),
              projection_paths(projection_from("id")));
}

TEST("projection intersection narrows fields and preserves empty projections") {
  auto projection = projection_from({"id", "name"});
  ir::intersect_projection(projection, projection_from("id"));
  CHECK_EQUAL(projection_paths(projection),
              projection_paths(projection_from("id")));
  ir::intersect_projection(projection, projection_from("name"));
  REQUIRE(projection);
  CHECK(projection->empty());
  ir::intersect_projection(projection, None{});
  REQUIRE(projection);
  CHECK(projection->empty());
  projection = projection_from("id");
  ir::intersect_projection(projection, ir::OptimizeProjection{});
  REQUIRE(projection);
  CHECK(projection->empty());
}

TEST("projection intersection retains the narrower nested path in either "
     "order") {
  auto broad = projection_from({"nested", "id"});
  auto narrow = projection_from({"nested.x", "nested.y", "unused"});
  auto expected = projection_paths(projection_from({"nested.x", "nested.y"}));
  auto result = broad;
  ir::intersect_projection(result, narrow);
  CHECK_EQUAL(projection_paths(result), expected);
  result = narrow;
  ir::intersect_projection(result, broad);
  CHECK_EQUAL(projection_paths(result), expected);
  ir::intersect_projection(result, narrow);
  CHECK_EQUAL(projection_paths(result), expected);
  result = projection_from("nested.x");
  ir::intersect_projection(result, projection_from("nested.y"));
  REQUIRE(result);
  CHECK(result->empty());
}

TEST("projection intersection compares path segments rather than dotted "
     "names") {
  auto projection = projection_from("this[\"nested.x\"]");
  ir::intersect_projection(projection, projection_from("nested.x"));
  REQUIRE(projection);
  CHECK(projection->empty());
  projection = projection_from("this");
  ir::intersect_projection(projection, projection_from("nested.x"));
  CHECK_EQUAL(projection_paths(projection),
              projection_paths(projection_from("nested.x")));
}

TEST("refined reader projection includes accumulated filter dependencies") {
  auto projection = projection_from({"id", "unused"});
  ir::intersect_projection(projection, projection_from("id"));
  auto filter = std::vector<ast::expression>{};
  filter.push_back(expression_from("nested.x >= 4"));
  filter.push_back(expression_from("other == 1"));
  auto columns = pushdown::read_projection(projection, filter);
  REQUIRE(columns);
  CHECK_EQUAL(*columns, (std::vector<std::string>{"id", "nested", "other"}));
}

TEST("runtime reader planning preserves pushed hints including after "
     "serialization") {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto ctx = base_ctx{dh, provider.as_session().reg()};
  auto filter = ir::OptimizeFilter{};
  filter.push_back(ir::FilterClause::make(expression_from("nested.x >= 4"),
                                          test::builtin_registry()));
  auto optimized = compile_reader(ctx).optimize(
    ir::OptimizeRequest{.filter = std::move(filter),
                        .order = EventOrder::ordered,
                        .limit = uint64_t{2},
                        .projection = projection_from("id")},
    ir::OptimizeCtx{.reg = test::builtin_registry()});
  auto pipe = std::move(optimized.replacement);
  REQUIRE_EQUAL(pipe.operators.size(), 1u);
  auto expected = serialize(pipe.operators.front());
  for (auto roundtrip : {false, true}) {
    auto input = pipe;
    if (roundtrip) {
      auto bytes = serialize(input);
      input = ir::pipeline{};
      auto deserializer = caf::binary_deserializer{bytes};
      REQUIRE(deserializer.apply(input));
    }
    auto plan = ir::make_plan(std::move(input), tag_v<chunk_ptr>, ctx);
    REQUIRE(plan);
    REQUIRE_EQUAL(plan->operators.size(), 1u);
    CHECK_EQUAL(serialize(plan->operators.front().op), expected);
  }
}

TEST("repeated reader optimization accumulates all inputs across "
     "serialization") {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto ctx = base_ctx{dh, provider.as_session().reg()};
  auto first = ir::FilterClause::make(expression_from("nested.x >= 4"),
                                      test::builtin_registry());
  auto second = ir::FilterClause::make(expression_from("id <= 7"),
                                       test::builtin_registry());
  auto expected = compile_reader(ctx).optimize(
    ir::OptimizeRequest{.filter = {first, second},
                        .order = EventOrder::unordered,
                        .limit = uint64_t{2},
                        .projection = projection_from("id")},
    ir::OptimizeCtx{.reg = test::builtin_registry()});
  auto initial = compile_reader(ctx).optimize(
    ir::OptimizeRequest{.filter = {first},
                        .order = EventOrder::unordered,
                        .limit = uint64_t{5},
                        .projection = projection_from({"id", "unused"})},
    ir::OptimizeCtx{.reg = test::builtin_registry()});
  REQUIRE(initial.filter.empty());
  auto bytes = serialize(initial.replacement);
  auto restored = ir::pipeline{};
  auto deserializer = caf::binary_deserializer{bytes};
  REQUIRE(deserializer.apply(restored));
  auto refined = std::move(restored).optimize(
    ir::OptimizeRequest{.filter = {second},
                        .order = EventOrder::ordered,
                        .limit = uint64_t{2},
                        .projection = projection_from("id")},
    ir::OptimizeCtx{.reg = test::builtin_registry()});
  REQUIRE(refined.filter.empty());
  CHECK_EQUAL(serialize(refined.replacement), serialize(expected.replacement));
  // Neither a larger limit nor an unrestricted projection undoes acceptance.
  auto final = std::move(refined.replacement)
                 .optimize(ir::OptimizeRequest{.filter = {},
                                               .order = EventOrder::ordered,
                                               .limit = uint64_t{9}},
                           ir::OptimizeCtx{.reg = test::builtin_registry()});
  CHECK_EQUAL(serialize(final.replacement), serialize(expected.replacement));
}

TEST("repeated reader optimization refines an existing projection") {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto ctx = base_ctx{dh, provider.as_session().reg()};
  auto optimize
    = [](ir::pipeline pipe, Option<ir::OptimizeProjection> projection) {
        return std::move(pipe)
          .optimize(ir::OptimizeRequest{.filter = {},
                                        .order = EventOrder::ordered,
                                        .projection = std::move(projection)},
                    ir::OptimizeCtx{.reg = test::builtin_registry()})
          .replacement;
      };
  auto expected = optimize(compile_reader(ctx), projection_from("nested.x"));
  for (auto initial : {Option<ir::OptimizeProjection>{},
                       projection_from({"nested", "unused"})}) {
    auto pipe = optimize(compile_reader(ctx), std::move(initial));
    pipe = optimize(std::move(pipe), projection_from("nested.x"));
    CHECK_EQUAL(serialize(pipe), serialize(expected));
  }
}

namespace {

auto required(std::string_view source) -> std::vector<std::string> {
  auto result = std::vector<std::string>{};
  for (auto const& field : pushdown::required_fields(expression_from(source))) {
    auto names = std::vector<std::string>{};
    for (auto const& segment : field.path.path()) {
      names.push_back(segment.id.name);
    }
    result.push_back(
      fmt::format("{}{}", fmt::join(names, "."), field.subtree ? "/*" : ""));
  }
  return result;
}

} // namespace

TEST("required fields follow the references of an expression") {
  using strings = std::vector<std::string>;
  CHECK_EQUAL(required("a == 1 and b.c > a"), (strings{"a", "b.c"}));
  // Named arguments are labels.
  CHECK_EQUAL(required("a.starts_with(\"x\", ignore_case=true)"),
              (strings{"a"}));
  // Function calls read their arguments.
  CHECK_EQUAL(required("a.trim() == b"), (strings{"a", "b"}));
  // Bases that are not paths contribute their references.
  CHECK_EQUAL(required("xs[0] == 1"), (strings{"xs"}));
  CHECK_EQUAL(required("a.trim().length() == 1"), (strings{"a"}));
  // A computed index may read anything below its container.
  CHECK_EQUAL(required("r[k] == 1"), (strings{"r/*", "k"}));
  // A constant index names a field.
  CHECK_EQUAL(required("r[\"k\"] == 1"), (strings{"r.k"}));
  // The whole event is the empty path.
  CHECK_EQUAL(required("this == {}"), (strings{""}));
}
