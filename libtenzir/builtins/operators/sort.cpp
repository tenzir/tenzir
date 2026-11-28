//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2023 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/builtins/sort.hpp"

#include "tenzir/compile_ctx.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/plugin.hpp"
#include "tenzir/substitute_ctx.hpp"
#include "tenzir/table_slice.hpp"
#include "tenzir/tql2/plugin.hpp"

#include <algorithm>

namespace tenzir::plugins::sort {

namespace {

auto describe_sort() -> Description {
  auto d = Describer<SortArgs>{};
  d.name("sort");
  d.operator_location(&SortArgs::keyword);
  d.optional_variadic("expr", &SortArgs::exprs, "any");
  return d.only_arguments();
}

using SortArguments = OperatorArguments<SortArgs, describe_sort>;

class SortIr final : public ir::Operator {
public:
  SortIr() = default;

  explicit SortIr(SortArguments args) : args_{std::move(args)} {
  }

  auto name() const -> std::string override {
    return "sort";
  }

  auto main_location() const -> location override {
    return args_.main_location();
  }

  auto substitute(substitute_ctx ctx, bool instantiate)
    -> failure_or<void> override {
    return args_.substitute(ctx, instantiate);
  }

  auto infer_type(element_type_tag input, base_ctx ctx) const
    -> failure_or<element_type_tag> override {
    if (input.is_not<nova::Events>() and input.is_not<table_slice>()) {
      diagnostic::error("operator expects events")
        .primary(main_location())
        .emit(ctx);
      return failure::promise();
    }
    return input;
  }

  auto spawn(element_type_tag input, registry const&) const
    -> AnyOperator override {
    if (input.is<nova::Events>()) {
      return make_sort(args_.get(), limit_);
    }
    TENZIR_ASSERT(input.is<table_slice>());
    return legacy::make_sort(args_.get());
  }

  auto optimize(ir::OptimizeRequest req,
                ir::OptimizeCtx const& octx) && -> ir::OptimizeResult override {
    if (req.order == EventOrder::unordered) {
      // With no ordering requirement, `sort` is a no-op; all downstream hints
      // pass through unchanged.
      return {
        .filter = std::move(req.filter),
        .order = EventOrder::unordered,
        .replacement = {},
        .limit = req.limit,
        .projection = std::move(req.projection),
      };
    }
    auto const traits = ir::PushdownTraits::one_to_one(
      /*preserves_prefix=*/false);
    auto part = ir::partition_filter(std::move(req.filter), traits, octx.reg);
    // Absorb `req.limit` into the local top-K bound only if no predicate stays
    // behind `sort`; a retained predicate could reject the first K sorted rows
    // and underproduce. Never pass a prefix limit upstream of a retained sort.
    if (part.kept.empty() and req.limit) {
      limit_ = limit_ ? std::min(*limit_, *req.limit) : req.limit;
    }
    for (auto const& clause : part.pushed) {
      ir::add_refs_to_projection(req.projection, clause.expr());
    }
    for (auto const& clause : part.kept) {
      ir::add_refs_to_projection(req.projection, clause.expr());
    }
    auto args = args_.get();
    if (args.exprs.empty()) {
      req.projection = None{};
    }
    for (auto const& expr : args.exprs) {
      ir::add_refs_to_projection(req.projection, expr);
    }
    auto replacement = ir::pipeline{};
    replacement.operators.push_back(std::move(*this).move());
    for (auto& clause : part.kept) {
      replacement.operators.push_back(
        make_where_ir(std::move(clause), octx.reg));
    }
    return {
      .filter = std::move(part.pushed),
      .order = EventOrder::unordered,
      .replacement = std::move(replacement),
      .limit = part.limit,
      .projection = std::move(req.projection),
    };
  }

  auto query_stage(ir::OptimizeCtx const&) const
    -> Option<ir::QueryStage> override {
    // Only keys that read a field directly describe the order, since a
    // source names fields but not expressions.
    auto args = args_.get();
    if (args.exprs.empty()) {
      return None{};
    }
    auto sort = ir::QueryStage::Sort{.keys = {}, .bound = limit_};
    for (auto const& expr : args.exprs) {
      auto const* unary = try_as<ast::unary_expr>(expr);
      auto descending = unary and unary->op == ast::unary_op::neg;
      auto path = ast::field_path::try_from(descending ? unary->expr : expr);
      if (not path or path->path().empty()) {
        return None{};
      }
      auto field = std::vector<std::string>{};
      for (auto const& segment : path->path()) {
        if (segment.has_question_mark) {
          return None{};
        }
        field.push_back(segment.id.name);
      }
      sort.keys.push_back({
        .field = std::move(field),
        .descending = descending,
      });
    }
    return ir::QueryStage{std::move(sort)};
  }

  friend auto inspect(auto& f, SortIr& x) -> bool {
    return f.object(x).fields(f.field("args", x.args_),
                              f.field("limit", x.limit_));
  }

private:
  SortArguments args_;
  Option<uint64_t> limit_;
};

class plugin2 final : public virtual operator_compiler_plugin {
public:
  auto name() const -> std::string override {
    return "sort";
  }

  auto compile(ast::invocation inv, compile_ctx ctx) const
    -> failure_or<ir::CompileResult> override {
    TRY(auto args, SortArguments::parse(std::move(inv), ctx));
    return SortIr{std::move(args)};
  }
};

} // namespace

} // namespace tenzir::plugins::sort

TENZIR_REGISTER_PLUGIN(tenzir::plugins::sort::plugin2)
TENZIR_REGISTER_PLUGIN(
  tenzir::inspection_plugin<tenzir::ir::Operator, tenzir::plugins::sort::SortIr>)
