//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/compile_ctx.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/ir_expr_props.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/pipeline.hpp"
#include "tenzir/plugin/register.hpp"
#include "tenzir/session.hpp"
#include "tenzir/substitute_ctx.hpp"
#include "tenzir/test/registry.hpp"
#include "tenzir/test/test.hpp"
#include "tenzir/tql2/ast.hpp"
#include "tenzir/tql2/parser.hpp"
#include "tenzir/tql2/resolve.hpp"

#include <fmt/format.h>

#include <array>
#include <concepts>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using namespace tenzir;

namespace {

auto parse(std::string_view source) -> ast::expression {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto ctx = provider.as_session();
  auto expr
    = parse_expression_with_location_override(source, location::unknown, ctx);
  REQUIRE(expr);
  REQUIRE(resolve_entities(*expr, ExternPrelude::empty(), ctx));
  return std::move(*expr);
}

auto parse_unresolved(std::string_view source) -> ast::expression {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto ctx = provider.as_session();
  auto expr
    = parse_expression_with_location_override(source, location::unknown, ctx);
  REQUIRE(expr);
  return std::move(*expr);
}

auto make_clause(std::string_view source) -> ir::FilterClause {
  return ir::FilterClause::make(parse(source), test::builtin_registry());
}

auto make_chain(std::vector<std::string_view> const& sources)
  -> ir::OptimizeFilter {
  auto filter = ir::OptimizeFilter{};
  filter.reserve(sources.size());
  for (auto source : sources) {
    filter.push_back(make_clause(source));
  }
  return filter;
}

auto render_chain(ir::OptimizeFilter const& filter) -> std::string {
  auto result = std::string{};
  for (auto const& clause : filter) {
    result += fmt::format("{:?}\n", clause.expr());
  }
  return result;
}

auto render_sources(std::vector<std::string_view> const& sources)
  -> std::string {
  return render_chain(make_chain(sources));
}

auto field_path_from(std::string_view source) -> ast::field_path {
  auto path = ast::field_path::try_from(parse(source));
  REQUIRE(path);
  return std::move(*path);
}

auto projection_from(std::initializer_list<std::string_view> fields)
  -> Option<ir::OptimizeProjection> {
  auto result = Option<ir::OptimizeProjection>{ir::OptimizeProjection{}};
  for (auto field : fields) {
    ir::add_to_projection(result, field_path_from(field));
  }
  return result;
}

auto projection_names(Option<ir::OptimizeProjection> const& projection)
  -> Option<std::vector<std::string>> {
  if (not projection) {
    return None{};
  }
  auto result = std::vector<std::string>{};
  for (auto const& path : *projection) {
    auto segments = std::vector<std::string_view>{};
    for (auto const& seg : path.path()) {
      segments.push_back(seg.id.name);
    }
    result.push_back(fmt::format("{}", fmt::join(segments, ".")));
  }
  return result;
}

auto optimize_pipeline(std::string_view source, bool can_any_op_reorder = false)
  -> ir::pipeline {
  auto dh = collecting_diagnostic_handler{};
  auto const& reg = test::builtin_registry();
  auto provider = session_provider::make(dh, reg);
  auto ctx = base_ctx{dh, reg};
  auto ast = parse_pipeline_with_location_override(source, location::unknown,
                                                   provider.as_session());
  REQUIRE(ast);
  REQUIRE(resolve_entities(*ast, ExternPrelude::empty(), ctx));
  auto compiled = std::move(*ast).compile(compile_ctx::make_root(ctx));
  REQUIRE(compiled);
  auto instantiated = ir::instantiate(std::move(*compiled), ctx);
  REQUIRE(instantiated);
  return ir::optimize(std::move(*instantiated),
                      ir::OptimizeCtx{
                        .reg = reg,
                        .can_any_op_reorder = can_any_op_reorder,
                      });
}

struct EmptyArgs {};

static_assert(not std::default_initializable<ir::FilterClause>);
static_assert(ir::PushdownTraits{}.barrier == ir::FilterBarrier::opaque);
static_assert(not ir::PushdownTraits{}.preserves_prefix);

} // namespace

TEST("keep_all limit truth table covers all cardinality and barrier "
     "combinations") {
  using enum ir::OutputCardinality;
  using FB = ir::FilterBarrier;
  CHECK(not ir::PushdownTraits{.cardinality = exactly_one}.duplicates());
  CHECK(not ir::PushdownTraits{.cardinality = exactly_one}.drops());
  CHECK(not ir::PushdownTraits{.cardinality = at_most_one}.duplicates());
  CHECK(ir::PushdownTraits{.cardinality = at_most_one}.drops());
  CHECK(ir::PushdownTraits{.cardinality = at_least_one}.duplicates());
  CHECK(not ir::PushdownTraits{.cardinality = at_least_one}.drops());
  CHECK(ir::PushdownTraits{.cardinality = any}.duplicates());
  CHECK(ir::PushdownTraits{.cardinality = any}.drops());
  CHECK(not ir::PushdownTraits{.cardinality = none}.duplicates());
  CHECK(ir::PushdownTraits{.cardinality = none}.drops());
  auto const cardinalities
    = std::array{exactly_one, at_most_one, at_least_one, any, none};
  auto const barriers
    = std::array{FB::none, FB::cross_event, FB::non_terminating, FB::opaque};
  for (auto card : cardinalities) {
    for (auto bar : barriers) {
      for (auto preserves_prefix : {false, true}) {
        for (auto kept_empty : {false, true}) {
          auto const traits = ir::PushdownTraits{
            .cardinality = card,
            .barrier = bar,
            .preserves_prefix = preserves_prefix,
          };
          auto const filter
            = kept_empty ? ir::OptimizeFilter{} : make_chain({"x == 1"});
          auto const actual = ir::keep_all(filter, traits, uint64_t{7});
          CHECK(actual.pushed.empty());
          CHECK_EQUAL(actual.kept.size(), filter.size());
          auto expected = Option<uint64_t>{None{}};
          if (bar == FB::opaque) {
            expected = None{};
          } else if (card == none) {
            expected = uint64_t{0};
          } else if (kept_empty and preserves_prefix
                     and (card == exactly_one or card == at_least_one)) {
            expected = uint64_t{7};
          }
          CHECK_EQUAL(actual.limit, expected);
        }
      }
    }
  }
}

TEST("ExprProps::can_duplicate enforces duplicability and cost tiers") {
  auto const& reg = test::builtin_registry();
  auto const plain = ir::analyze(parse("x.y"), reg);
  auto const cheap = ir::analyze(parse("x + 1"), reg);
  auto const expensive = ir::analyze(parse("x.parse_json()"), reg);
  auto const volatile_expr = ir::analyze(parse("random() < 0.5"), reg);
  auto const stable_expr = ir::analyze(parse("now() > t"), reg);
  auto const move_expr = ir::analyze(parse("(move x) == 1"), reg);
  auto const secret_expr = ir::analyze(parse("secret(\"k\") == x"), reg);
  // Zero extra copies is always allowed.
  CHECK(plain.can_duplicate(0));
  CHECK(cheap.can_duplicate(0));
  CHECK(expensive.can_duplicate(0));
  CHECK(volatile_expr.can_duplicate(0));
  // Plain expressions duplicate unboundedly.
  CHECK(plain.can_duplicate(1));
  CHECK(plain.can_duplicate(5));
  // Cheap expressions duplicate at most once.
  CHECK(cheap.can_duplicate(1));
  CHECK(not cheap.can_duplicate(2));
  // Expensive or non-duplicable expressions never duplicate.
  CHECK(not expensive.can_duplicate(1));
  CHECK(not volatile_expr.can_duplicate(1));
  CHECK(not stable_expr.can_duplicate(1));
  CHECK(not move_expr.can_duplicate(1));
  CHECK(not secret_expr.can_duplicate(1));
}

TEST("partition_filter barriers and OutputCardinality::none short-circuit "
     "before rewrite") {
  auto const& reg = test::builtin_registry();
  using enum ir::OutputCardinality;
  using FB = ir::FilterBarrier;
  auto calls = size_t{0};
  auto const counting_rewrite
    = [&](ir::FilterClause const&) -> ir::FilterRewrite {
    ++calls;
    return ir::FilterRewrite::pass_through();
  };
  for (auto bar : {FB::cross_event, FB::non_terminating, FB::opaque}) {
    auto const traits = ir::PushdownTraits{
      .cardinality = exactly_one,
      .barrier = bar,
      .preserves_prefix = true,
    };
    auto part = ir::partition_filter(make_chain({"x == 1"}), traits, reg,
                                     counting_rewrite, uint64_t{5});
    CHECK(part.pushed.empty());
    CHECK_EQUAL(part.kept.size(), size_t{1});
    CHECK(not part.limit);
    CHECK_EQUAL(calls, size_t{0});
    // Empty filter: cross_event and non_terminating forward limit; opaque does
    // not.
    auto empty_part
      = ir::partition_filter({}, traits, reg, counting_rewrite, uint64_t{5});
    auto const expect_limit
      = bar == FB::cross_event or bar == FB::non_terminating;
    CHECK_EQUAL(empty_part.limit,
                expect_limit ? Option<uint64_t>{5} : Option<uint64_t>{None{}});
  }
  // `OutputCardinality::none` keeps all predicates and emits fresh `limit = 0`
  // without invoking the rewriter.
  auto const drops_traits = ir::PushdownTraits::stateless(none);
  auto drops_part
    = ir::partition_filter(make_chain({"x.slice(stride=-1) == \"\""}),
                           drops_traits, reg, counting_rewrite, uint64_t{5});
  CHECK(drops_part.pushed.empty());
  CHECK_EQUAL(drops_part.kept.size(), size_t{1});
  CHECK_EQUAL(drops_part.limit, Option<uint64_t>{0});
  CHECK_EQUAL(calls, size_t{0});
}

TEST("partition_filter decision table across cardinalities and AST forms") {
  auto const& reg = test::builtin_registry();
  using enum ir::OutputCardinality;
  auto const exactly_one_t = ir::PushdownTraits::one_to_one();
  auto const at_least_one_t = ir::PushdownTraits::stateless(at_least_one);
  auto const at_most_one_t = ir::PushdownTraits::stateless(at_most_one);
  auto const any_t = ir::PushdownTraits::stateless(any);
  // `exactly_one`, first in chain: allows volatile, stable, fallible, move, and
  // outer scoped `$var` when not in `touched.let_ids`.
  auto dvar = ast::dollar_var{ast::identifier{"$n", location::unknown}};
  dvar.let = let_id{7};
  auto dollar_clause = ir::FilterClause::make(ast::expression{ast::binary_expr{
                                                parse("x"),
                                                ast::binary_op::eq,
                                                std::move(dvar),
                                              }},
                                              reg);
  auto p1 = ir::partition_filter(
    ir::OptimizeFilter{
      make_clause("random() < 0.5"),
      make_clause("now() > t"),
      make_clause("x.slice(stride=-1) == \"\""),
      make_clause("(move y) == 1"),
      dollar_clause,
    },
    exactly_one_t, reg, uint64_t{4});
  CHECK_EQUAL(p1.pushed.size(), size_t{5});
  CHECK(p1.kept.empty());
  CHECK_EQUAL(p1.limit, Option<uint64_t>{4});
  // `touched.let_ids` blocks the scoped `$var` while allowing other clauses.
  auto const touched_let = ast::ExprRefs{.let_ids = {let_id{7}}};
  auto p_let = ir::partition_filter(
    ir::OptimizeFilter{dollar_clause, make_clause("y == 1")}, exactly_one_t,
    reg, touched_let, uint64_t{4});
  CHECK_EQUAL(render_chain(p_let.pushed), render_sources({"y == 1"}));
  CHECK_EQUAL(p_let.kept.size(), size_t{1});
  CHECK(not p_let.limit);
  // `has_non_value` (unresolved call) and `has_bare_assignment` are blocked
  // even for `exactly_one`, without invoking the rewriter.
  auto rewrite_calls = size_t{0};
  auto const count_rw = [&](ir::FilterClause const&) -> ir::FilterRewrite {
    ++rewrite_calls;
    return ir::FilterRewrite::pass_through();
  };
  auto const unresolved_clause
    = ir::FilterClause::make(parse_unresolved("no_such_fn(x) == 1"), reg);
  auto const bare_assign_clause
    = ir::FilterClause::make(parse("(x = 1) else false"), reg);
  auto p_bad = ir::partition_filter(ir::OptimizeFilter{unresolved_clause,
                                                       bare_assign_clause,
                                                       make_clause("z == 1")},
                                    exactly_one_t, reg, count_rw, uint64_t{3});
  CHECK_EQUAL(render_chain(p_bad.pushed), render_sources({"z == 1"}));
  CHECK_EQUAL(p_bad.kept.size(), size_t{2});
  CHECK_EQUAL(rewrite_calls, size_t{1});
  CHECK(not p_bad.limit);
  // `at_least_one`: allows deterministic fallible when first in chain; blocks
  // non-duplicable; after a kept clause, requires both duplicable and
  // infallible.
  auto p_o2m_first = ir::partition_filter(
    make_chain({"x.slice(stride=-1) == \"\"", "random() < 0.5",
                "y.slice(stride=-1) == \"\"", "z == 1"}),
    at_least_one_t, reg, uint64_t{10});
  CHECK_EQUAL(render_chain(p_o2m_first.pushed),
              render_sources({"x.slice(stride=-1) == \"\"", "z == 1"}));
  CHECK_EQUAL(render_chain(p_o2m_first.kept),
              render_sources({"random() < 0.5", "y.slice(stride=-1) == \"\""}));
  CHECK(not p_o2m_first.limit);
  auto p_o2m_all = ir::partition_filter(make_chain({"x == 1"}), at_least_one_t,
                                        reg, uint64_t{10});
  CHECK_EQUAL(p_o2m_all.limit, Option<uint64_t>{10});
  // `at_most_one`: requires `is_tql_infallible()` on every clause (allows
  // `move`, blocks `slice` and `random`), and never forwards limit.
  auto p_z1 = ir::partition_filter(make_chain({"(move y) == 1",
                                               "x.slice(stride=-1) == \"\"",
                                               "random() < 0.5", "z == 1"}),
                                   at_most_one_t, reg, uint64_t{10});
  CHECK_EQUAL(render_chain(p_z1.pushed),
              render_sources({"(move y) == 1", "z == 1"}));
  CHECK_EQUAL(render_chain(p_z1.kept),
              render_sources({"x.slice(stride=-1) == \"\"", "random() < 0.5"}));
  CHECK(not p_z1.limit);
  // `any`: requires both `is_duplicable()` and `is_tql_infallible()` on every
  // clause, and never forwards limit.
  auto p_z2m = ir::partition_filter(make_chain({"(move y) == 1",
                                                "x.slice(stride=-1) == \"\"",
                                                "random() < 0.5", "z == 1"}),
                                    any_t, reg, uint64_t{10});
  CHECK_EQUAL(render_chain(p_z2m.pushed), render_sources({"z == 1"}));
  CHECK_EQUAL(render_chain(p_z2m.kept),
              render_sources({"(move y) == 1", "x.slice(stride=-1) == \"\"",
                              "random() < 0.5"}));
  CHECK(not p_z2m.limit);
}

TEST("rewritten clauses enforce candidate legality") {
  auto const& reg = test::builtin_registry();
  using enum ir::OutputCardinality;
  auto const clause = make_clause("x == 1");
  CHECK(clause.props().is_duplicable());
  CHECK(clause.props().is_tql_infallible());
  auto const vol_clause = make_clause("random() < 0.5");
  CHECK(not vol_clause.props().is_duplicable());
  CHECK(not vol_clause.props().is_tql_infallible());
  CHECK_EQUAL(vol_clause.props(), ir::analyze(vol_clause.expr(), reg));
  // A rewrite that simplifies a fallible clause into an infallible one may
  // cross `at_most_one`, while a rewrite that introduces fallibility cannot.
  auto const z1 = ir::PushdownTraits::stateless(at_most_one);
  auto p_fixed = ir::partition_filter(
    make_chain({"x.slice(stride=-1) == \"\""}), z1, reg,
    [](ir::FilterClause const&) {
      return ir::FilterRewrite::rewritten(parse("x == 1"));
    });
  CHECK_EQUAL(render_chain(p_fixed.pushed), render_sources({"x == 1"}));
  CHECK(p_fixed.kept.empty());
  auto p_broke = ir::partition_filter(
    make_chain({"x == 1"}), z1, reg, [](ir::FilterClause const&) {
      return ir::FilterRewrite::rewritten(parse("x.slice(stride=-1) == \"\""));
    });
  CHECK(p_broke.pushed.empty());
  CHECK_EQUAL(render_chain(p_broke.kept), render_sources({"x == 1"}));
  // A rewrite that turns a duplicable clause into a non-duplicable one is
  // rejected across `at_least_one`.
  auto const o2m = ir::PushdownTraits::stateless(at_least_one);
  auto p_vol = ir::partition_filter(
    make_chain({"x == 1"}), o2m, reg, [](ir::FilterClause const&) {
      return ir::FilterRewrite::rewritten(parse("random() < 0.5"));
    });
  CHECK(p_vol.pushed.empty());
  CHECK_EQUAL(render_chain(p_vol.kept), render_sources({"x == 1"}));
}

TEST("Describer::pushdown defaults fail-closed and implements presets") {
  auto const& reg = test::builtin_registry();
  auto run_desc = [&](Description const& desc, ir::OptimizeRequest req) {
    auto dh = collecting_diagnostic_handler{};
    auto ctx = DescribeCtx{{}, {}, {}, desc, location::unknown, dh, reg};
    return (*desc.optimizer)(ctx, std::move(req));
  };
  // Default-constructed `PushdownSpec{}` must be a genuine fail-closed barrier.
  auto d_default = Describer<EmptyArgs>{}.pushdown(PushdownSpec{});
  auto r_default = run_desc(d_default, ir::OptimizeRequest{
                                         .filter = make_chain({"x == 1"}),
                                         .order = EventOrder::unordered,
                                         .limit = uint64_t{5},
                                         .projection = projection_from({"a"}),
                                       });
  CHECK_EQUAL(r_default.order, EventOrder::ordered);
  CHECK(r_default.filter_upstream.empty());
  CHECK_EQUAL(r_default.filter_self.size(), size_t{1});
  CHECK(not r_default.limit_upstream);
  CHECK(not r_default.projection_upstream);
  // `transparent()` forwards filter, order, limit, and projection.
  auto d_trans = Describer<EmptyArgs>{}.transparent();
  auto r_trans = run_desc(d_trans, ir::OptimizeRequest{
                                     .filter = make_chain({"x == 1"}),
                                     .order = EventOrder::unordered,
                                     .limit = uint64_t{5},
                                     .projection = projection_from({"a"}),
                                   });
  CHECK_EQUAL(r_trans.order, EventOrder::unordered);
  CHECK_EQUAL(r_trans.filter_upstream.size(), size_t{1});
  CHECK(r_trans.filter_self.empty());
  CHECK_EQUAL(r_trans.limit_upstream, Option<uint64_t>{5});
  CHECK_EQUAL(projection_names(r_trans.projection_upstream),
              Option{std::vector<std::string>{"a"}});
  // `invariant_filter()` and `invariant_order_filter()` push filters without
  // forwarding limits or projections.
  auto r_inv_f = run_desc(Describer<EmptyArgs>{}.invariant_filter(),
                          ir::OptimizeRequest{
                            .filter = make_chain({"x == 1"}),
                            .order = EventOrder::unordered,
                            .limit = uint64_t{5},
                            .projection = projection_from({"a"}),
                          });
  CHECK_EQUAL(r_inv_f.order, EventOrder::ordered);
  CHECK_EQUAL(r_inv_f.filter_upstream.size(), size_t{1});
  CHECK(not r_inv_f.limit_upstream);
  CHECK(not r_inv_f.projection_upstream);
  auto r_inv_of = run_desc(Describer<EmptyArgs>{}.invariant_order_filter(),
                           ir::OptimizeRequest{
                             .filter = make_chain({"x == 1"}),
                             .order = EventOrder::unordered,
                             .limit = uint64_t{5},
                             .projection = projection_from({"a"}),
                           });
  CHECK_EQUAL(r_inv_of.order, EventOrder::unordered);
  CHECK_EQUAL(r_inv_of.filter_upstream.size(), size_t{1});
  CHECK(not r_inv_of.limit_upstream);
  CHECK(not r_inv_of.projection_upstream);
  // `invariant_order()` keeps filters/limits/projections blocked while
  // forwarding `req.order`.
  auto r_inv_o = run_desc(Describer<EmptyArgs>{}.invariant_order(),
                          ir::OptimizeRequest{
                            .filter = make_chain({"x == 1"}),
                            .order = EventOrder::unordered,
                            .limit = uint64_t{5},
                            .projection = projection_from({"a"}),
                          });
  CHECK_EQUAL(r_inv_o.order, EventOrder::unordered);
  CHECK(r_inv_o.filter_upstream.empty());
  CHECK_EQUAL(r_inv_o.filter_self.size(), size_t{1});
  CHECK(not r_inv_o.limit_upstream);
  CHECK(not r_inv_o.projection_upstream);
  // `field_local(None)` blocks all filters and projection, yet forwards `limit`
  // when no filter stays behind (`drop_null_fields` with no args + `head`).
  auto d_all = Describer<EmptyArgs>{}.field_local(
    [](DescribeCtx&) -> Option<std::vector<ast::field_path>> {
      return None{};
    });
  auto r_all_empty = run_desc(d_all, ir::OptimizeRequest{
                                       .filter = {},
                                       .order = EventOrder::unordered,
                                       .limit = uint64_t{3},
                                       .projection = projection_from({"a"}),
                                     });
  CHECK_EQUAL(r_all_empty.order, EventOrder::unordered);
  CHECK_EQUAL(r_all_empty.limit_upstream, Option<uint64_t>{3});
  CHECK(not r_all_empty.projection_upstream);
  auto r_all_filt = run_desc(d_all, ir::OptimizeRequest{
                                      .filter = make_chain({"x == 1"}),
                                      .order = EventOrder::unordered,
                                      .limit = uint64_t{3},
                                      .projection = projection_from({"a"}),
                                    });
  CHECK(r_all_filt.filter_upstream.empty());
  CHECK_EQUAL(r_all_filt.filter_self.size(), size_t{1});
  CHECK(not r_all_filt.limit_upstream);
  // `produced_fields` strips descendants, preserves parent of nested paths, and
  // populates `Optimization::produced`, while `read_exprs` adds read refs.
  auto d_prod = Describer<EmptyArgs>{}.pushdown([](DescribeCtx&) {
    auto spec = PushdownSpec::stateless(ir::OutputCardinality::exactly_one);
    spec.produced_fields.push_back(field_path_from("out.val"));
    spec.read_exprs.push_back(parse("in_key"));
    return spec;
  });
  auto r_prod
    = run_desc(d_prod, ir::OptimizeRequest{
                         .filter = make_chain({"out.val == 1", "other == 2"}),
                         .order = EventOrder::ordered,
                         .limit = uint64_t{2},
                         .projection = projection_from({"out.val.sub", "keep"}),
                       });
  CHECK_EQUAL(render_chain(r_prod.filter_upstream),
              render_sources({"other == 2"}));
  CHECK_EQUAL(render_chain(r_prod.filter_self),
              render_sources({"out.val == 1"}));
  CHECK(not r_prod.limit_upstream);
  CHECK_EQUAL(r_prod.produced.size(), size_t{1});
  CHECK_EQUAL(projection_names(r_prod.projection_upstream),
              (Option{std::vector<std::string>{"keep", "out.val", "in_key"}}));
}

TEST("simplify_filter preserves cached FilterClause props and refreshes on "
     "nested mutations") {
  auto const& reg = test::builtin_registry();
  // Clause 0 mutates via nested constant folding (`x == 1 + 2` -> `x == 3`),
  // clause 1 simplifies to `true` and drops, clause 2 is unchanged (`y == 4`),
  // clause 3 hits a non-rewritable call (`merge(a, b).c == 1`, unchanged).
  auto chain = make_chain(
    {"x == 1 + 2", "1 + 1 == 2 or z == 1", "y == 4", "merge(a, b).c == 1"});
  CHECK_EQUAL(chain[0].props().node_count, uint32_t{5});
  auto simplified = ir::simplify_filter(std::move(chain), reg);
  REQUIRE_EQUAL(simplified.size(), size_t{3});
  for (auto const& clause : simplified) {
    CHECK_EQUAL(clause.props(), ir::analyze(clause.expr(), reg));
  }
  CHECK_EQUAL(simplified[0].props().node_count, uint32_t{3});
  CHECK_EQUAL(simplified[1].props().node_count, uint32_t{3});
  // Invalid call and `false` short-circuiting keep exact properties.
  auto invalid
    = ir::simplify_filter(make_chain({"int(x, base=3) == 1", "x == 1", "false",
                                      "int(y, base=3) == 1", "y == 1"}),
                          reg);
  REQUIRE_EQUAL(invalid.size(), size_t{3});
  for (auto const& clause : invalid) {
    CHECK_EQUAL(clause.props(), ir::analyze(clause.expr(), reg));
  }
  // `select_matching({a: x} if c else {a: y}, "^a$").a == rhs` exercises
  // `rewrite_value`'s reservation and final `commit` budget rejection with no
  // preceding outer fold. `select_matching` emits a single `true`-guard case
  // wrapping the base with `.a`, and `rewrite_value` builds the case plus
  // `null`-fallback disjunction (two copies of the RHS):
  // - With a 511-node RHS (`make_sum(8)`), reservation (~10) and candidate
  //   (~1040) both fit within 4096 and `commit` rewrites the call away.
  // - With a 2047-node RHS (`make_sum(10)`), reservation (~10) passes while
  //   `commit` rejects the ~4110-node candidate against the remaining budget,
  //   leaving the outer AST and cached `props()` intact (and checked by
  //   `TENZIR_ASSERT_EXPENSIVE` on `simplify_filter`'s unchanged path).
  auto make_sum = [&](int levels) {
    auto expr = parse("k");
    for (auto i = 0; i < levels; ++i) {
      expr = ast::binary_expr{expr, ast::binary_op::add, expr};
    }
    return expr;
  };
  auto const make_if_eq = [&](ast::expression rhs) {
    return ast::expression{ast::binary_expr{
      parse("select_matching({a: x} if c else {a: y}, \"^a$\").a"),
      ast::binary_op::eq,
      std::move(rhs),
    }};
  };
  auto small_expr = make_if_eq(make_sum(8));
  auto small_out
    = ir::simplify_filter({ir::FilterClause::make(small_expr, reg)}, reg);
  REQUIRE_EQUAL(small_out.size(), size_t{1});
  CHECK(not small_out[0].props().has_function_call);
  CHECK_EQUAL(small_out[0].props(), ir::analyze(small_out[0].expr(), reg));
  auto big_expr = make_if_eq(make_sum(10));
  auto const orig_big_clause = ir::FilterClause::make(big_expr, reg);
  CHECK(orig_big_clause.props().has_function_call);
  auto rejected_budget
    = ir::simplify_filter({orig_big_clause, make_clause("z == 1")}, reg);
  REQUIRE_EQUAL(rejected_budget.size(), size_t{2});
  CHECK_EQUAL(fmt::format("{:?}", rejected_budget[0].expr()),
              fmt::format("{:?}", orig_big_clause.expr()));
  CHECK_EQUAL(rejected_budget[0].props(), orig_big_clause.props());
  CHECK(rejected_budget[0].props().has_function_call);
  CHECK_EQUAL(rejected_budget[1].props(),
              ir::analyze(rejected_budget[1].expr(), reg));
}

TEST("FilterClause enforces logical-const precondition in partition_filter") {
  auto const& reg = test::builtin_registry();
  auto const clause = make_clause("x == 1");
  CHECK(clause.props().is_duplicable());
  CHECK_EQUAL(clause.props(), ir::analyze(clause.expr(), reg));
#if TENZIR_ENABLE_ASSERTIONS
  auto caught = false;
  try {
    (void)ir::partition_filter(
      make_chain({"x == 1"}), ir::PushdownTraits::one_to_one(), reg,
      [&](ir::FilterClause const& c) -> ir::FilterRewrite {
        // Deliberately violate the logical-const precondition via `unique_ptr`
        // non-const propagation to verify `TENZIR_ASSERT_EXPENSIVE` catches it.
        as<ast::binary_expr>(*c.expr().kind).right = parse("random()");
        return ir::FilterRewrite::pass_through();
      });
  } catch (panic_exception const&) {
    caught = true;
  }
  CHECK(caught);
#endif
}

TEST("partition_filter_by_substitution enforces traits and derives limit") {
  auto const& reg = test::builtin_registry();
  using enum ir::OutputCardinality;
  auto const rename = [](ast::field_path const& fp) -> Option<ast::expression> {
    if (fp.path().size() == 1 and fp.path().front().id.name == "a") {
      return parse("b + 1");
    }
    return fp.inner();
  };
  // Barrier keeps all clauses without substituting and withholds opaque limit.
  auto bar = ir::partition_filter_by_substitution(make_chain({"a == 1"}),
                                                  ir::PushdownTraits{
                                                    .cardinality = exactly_one,
                                                    .barrier
                                                    = ir::FilterBarrier::opaque,
                                                    .preserves_prefix = true,
                                                  },
                                                  reg, rename, {}, uint64_t{5});
  CHECK(bar.pushed.empty());
  CHECK_EQUAL(render_chain(bar.kept), render_sources({"a == 1"}));
  CHECK(not bar.limit);
  // `exactly_one`: forwards limit when every clause pushes, drops limit when
  // any clause stays behind (e.g., second read of cheap `b + 1`).
  auto ok
    = ir::partition_filter_by_substitution(make_chain({"a == 1"}),
                                           ir::PushdownTraits::one_to_one(),
                                           reg, rename, {}, uint64_t{5});
  CHECK_EQUAL(render_chain(ok.pushed), render_sources({"b + 1 == 1"}));
  CHECK(ok.kept.empty());
  CHECK_EQUAL(ok.limit, Option<uint64_t>{5});
  auto kept
    = ir::partition_filter_by_substitution(make_chain({"a == 1", "a == 2"}),
                                           ir::PushdownTraits::one_to_one(),
                                           reg, rename, {}, uint64_t{5});
  CHECK_EQUAL(render_chain(kept.pushed), render_sources({"b + 1 == 1"}));
  CHECK_EQUAL(render_chain(kept.kept), render_sources({"a == 2"}));
  CHECK(not kept.limit);
  // `at_least_one`: blocks non-duplicable clause before substituting.
  auto dup = ir::partition_filter_by_substitution(
    make_chain({"random() < 0.5", "a == 1"}),
    ir::PushdownTraits::stateless(at_least_one), reg, rename, {}, uint64_t{5});
  CHECK_EQUAL(render_chain(dup.pushed), render_sources({"b + 1 == 1"}));
  CHECK_EQUAL(render_chain(dup.kept), render_sources({"random() < 0.5"}));
  CHECK(not dup.limit);
  // Metadata substitutions obey the same copy and expensive-op budgets.
  auto const id_fields
    = [](ast::field_path const& fp) -> Option<ast::expression> {
    return fp.inner();
  };
  auto const cheap_meta = [](ast::meta const& m) -> Option<ast::expression> {
    if (m.kind == ast::meta::name) {
      return parse("b + 1");
    }
    return ast::expression{m};
  };
  auto meta_copy = ir::partition_filter_by_substitution(
    make_chain({"@name == 1", "@name == 2"}), ir::PushdownTraits::one_to_one(),
    reg, id_fields, cheap_meta, uint64_t{5});
  CHECK_EQUAL(render_chain(meta_copy.pushed), render_sources({"b + 1 == 1"}));
  CHECK_EQUAL(render_chain(meta_copy.kept), render_sources({"@name == 2"}));
  CHECK(not meta_copy.limit);
  auto const expensive_meta
    = [](ast::meta const& m) -> Option<ast::expression> {
    if (m.kind == ast::meta::name) {
      return parse("raw.parse_json()");
    }
    return ast::expression{m};
  };
  auto meta_exp = ir::partition_filter_by_substitution(
    make_chain({"@name == 1"}), ir::PushdownTraits::one_to_one(), reg,
    id_fields, expensive_meta, uint64_t{5});
  CHECK(meta_exp.pushed.empty());
  CHECK_EQUAL(render_chain(meta_exp.kept), render_sources({"@name == 1"}));
  CHECK(not meta_exp.limit);
}

TEST("ordered sort guards local top-K bound when a predicate stays behind") {
  auto const& reg = test::builtin_registry();
  auto compile_sort = [&] {
    auto dh = collecting_diagnostic_handler{};
    auto provider = session_provider::make(dh, reg);
    auto ctx = base_ctx{dh, reg};
    auto ast = parse_pipeline_with_location_override(
      "sort x", location::unknown, provider.as_session());
    REQUIRE(ast);
    REQUIRE(resolve_entities(*ast, ExternPrelude::empty(), ctx));
    auto compiled = std::move(*ast).compile(compile_ctx::make_root(ctx));
    REQUIRE(compiled);
    auto instantiated = ir::instantiate(std::move(*compiled), ctx);
    REQUIRE(instantiated);
    return std::move(*instantiated);
  };
  // Ordinary predicate moves upstream and installs local top-K bound on sort.
  auto ordinary = compile_sort().optimize(
    ir::OptimizeRequest{
      .filter = make_chain({"y == 1"}),
      .order = EventOrder::ordered,
      .limit = uint64_t{3},
      .projection = projection_from({"z"}),
    },
    ir::OptimizeCtx{.reg = reg});
  CHECK_EQUAL(render_chain(ordinary.filter), render_sources({"y == 1"}));
  CHECK(not ordinary.limit);
  REQUIRE_EQUAL(ordinary.replacement.operators.size(), size_t{1});
  auto ordinary_stage
    = ordinary.replacement.operators.front()->query_stage({.reg = reg});
  REQUIRE(ordinary_stage);
  auto const* ordinary_sort
    = try_as<ir::QueryStage::Sort>(ordinary_stage->kind);
  REQUIRE(ordinary_sort);
  CHECK_EQUAL(ordinary_sort->bound, Option<uint64_t>{3});
  // Blocked bare-assignment clause stays behind sort, withholds the local top-K
  // bound, and keeps references of both partitions in the upstream projection.
  auto blocked = compile_sort().optimize(
    ir::OptimizeRequest{
      .filter = {make_clause("(a = k) else false"), make_clause("y == 1")},
      .order = EventOrder::ordered,
      .limit = uint64_t{3},
      .projection = projection_from({"z"}),
    },
    ir::OptimizeCtx{.reg = reg});
  CHECK_EQUAL(render_chain(blocked.filter), render_sources({"y == 1"}));
  CHECK(not blocked.limit);
  REQUIRE_EQUAL(blocked.replacement.operators.size(), size_t{2});
  auto blocked_stage
    = blocked.replacement.operators.front()->query_stage({.reg = reg});
  REQUIRE(blocked_stage);
  auto const* blocked_sort = try_as<ir::QueryStage::Sort>(blocked_stage->kind);
  REQUIRE(blocked_sort);
  CHECK(not blocked_sort->bound);
  CHECK_EQUAL(projection_names(blocked.projection),
              (Option{std::vector<std::string>{"z", "y", "k", "x"}}));
}

TEST("join allows direct non-growing move above 4096 nodes without "
     "duplicating an oversized inferred copy") {
  // Build >4096-node ORs of congruent key comparisons for both `into=r`
  // (`pass_through`) and default `left.*` prefix-stripping (`rewritten`).
  auto pred_into = std::string{"id == 0"};
  auto pred_default = std::string{"left.id == 0"};
  for (auto i = 1; i < 1100; ++i) {
    pred_into += fmt::format(" or id == {}", i);
    pred_default += fmt::format(" or left.id == {}", i);
  }
  auto const& reg = test::builtin_registry();
  REQUIRE_GREATER(ir::analyze(parse(pred_into), reg).node_count,
                  ir::max_rewritten_predicate_size);
  REQUIRE_GREATER(ir::analyze(parse(pred_default), reg).node_count,
                  ir::max_rewritten_predicate_size);
  for (auto const& source : {
         fmt::format("export | join id == uid, kind=\"left\", into=r {{ export "
                     "}} | where {}",
                     pred_into),
         fmt::format("export | join id == uid, kind=\"left\" {{ export }} | "
                     "where {}",
                     pred_default),
       }) {
    auto optimized = optimize_pipeline(source);
    auto const dump = fmt::format("{:?}", optimized);
    // Left `export` receives the >4096 predicate directly (no `where_ir` left
    // behind `join`), while the right `export` inside `join` does NOT receive
    // an oversized inferred copy.
    CHECK(not dump.contains("where_ir"));
    auto const first_pos = dump.find("constant int64 1099");
    REQUIRE_NOT_EQUAL(first_pos, std::string::npos);
    CHECK_EQUAL(dump.find("constant int64 1099", first_pos + 1),
                std::string::npos);
  }
}

TEST("unresolved operator arguments inside each stay safe under "
     "can_any_op_reorder") {
  // Parallelism > 1 sets `can_any_op_reorder = true`, calling
  // `GenericIr::max_parallelism()` before `optimize()`. Unresolved `each`
  // subpipelines must neither panic nor push predicates or limits past
  // unresolved operators.
  for (auto source : {
         "export | each $w=w { export | replace x, what=$w, with=\"\" | where "
         "x == \"a\" | head 2 }",
         "export | each $k=k { export | dns_lookup ip, result=this[$k] | where "
         "x == 1 | head 2 }",
         "export | each $f=f { export | drop this[$f] | where x == 1 | head 2 "
         "}",
         "export | each $w=w { export | join id, within=$w { export } | where "
         "id == 1 | head 2 }",
       }) {
    auto opt = optimize_pipeline(source, /*can_any_op_reorder=*/true);
    auto const dump = fmt::format("{:?}", opt);
    CHECK(dump.contains("where_ir"));
    CHECK(not dump.contains("limit: 2"));
  }
}
