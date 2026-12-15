//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/compile_ctx.hpp"
#include "tenzir/detail/scope_guard.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/panic.hpp"
#include "tenzir/pipeline.hpp"
#include "tenzir/plugin/register.hpp"
#include "tenzir/substitute_ctx.hpp"
#include "tenzir/tql2/plugin.hpp"

#include <string_view>

namespace tenzir::plugins::strict_quiet {

namespace {

/// `strict { … }`: warnings within the block become errors.
struct Strict {
  static constexpr auto name = std::string_view{"strict"};
  static constexpr auto warnings = ir::WarningPolicy::promote;
};

/// `quiet { … }`: warnings within the block are dropped.
///
/// Experimental: suppress runtime warnings until selective diagnostic handling
/// and dead-letter queues have a defined contract.
struct Quiet {
  static constexpr auto name = std::string_view{"quiet"};
  static constexpr auto warnings = ir::WarningPolicy::suppress;
};

struct DiagnosticScopeArgs {};

template <class Traits>
auto describe_diagnostic_scope() -> Description {
  auto d = Describer<DiagnosticScopeArgs>{};
  d.name(std::string{Traits::name});
  // `DiagnosticScopeIr::optimize()` optimizes the subpipeline itself, as it
  // must not let anything cross the block's boundary.
  d.pipeline(SubOptimize::off);
  d.inline_pipeline();
  return d.only_arguments();
}

/// Applies a warning policy to the runtime diagnostics of a subpipeline.
///
/// The block is no operator of its own at runtime. Planning lowers its
/// subpipeline into the enclosing plan, within a diagnostic domain that
/// applies the policy. Plan-time diagnostics are not affected.
template <class Traits>
class DiagnosticScopeIr final : public ir::Operator {
public:
  using Arguments
    = OperatorArguments<DiagnosticScopeArgs, describe_diagnostic_scope<Traits>>;

  DiagnosticScopeIr() = default;

  explicit DiagnosticScopeIr(Arguments args) : args_{std::move(args)} {
  }

  auto name() const -> std::string override {
    return fmt::format("{}_ir", Traits::name);
  }

  auto copy() const -> Box<ir::Operator> override {
    return DiagnosticScopeIr{args_};
  }

  auto move() && -> Box<ir::Operator> override {
    return DiagnosticScopeIr{std::move(args_)};
  }

  auto infer_type(element_type_tag input, base_ctx ctx) const
    -> failure_or<element_type_tag> override {
    auto pipe = args_.pipe();
    TENZIR_ASSERT(pipe);
    return pipe->inner.infer_type(input, ctx);
  }

  auto substitute(substitute_ctx ctx, bool instantiate)
    -> failure_or<void> override {
    return args_.substitute(ctx, instantiate);
  }

  auto optimize(ir::OptimizeRequest req,
                const ir::OptimizeCtx& octx) && -> ir::OptimizeResult override {
    // The block is a full optimization barrier in both directions. Moving a
    // predicate, a limit, or a projection across it would change which
    // diagnostics occur and how the block treats them. So optimize the
    // subpipeline as if nothing followed it.
    auto pipe = args_.pipe();
    TENZIR_ASSERT(pipe);
    auto sub = std::move(pipe->inner)
                 .optimize(
                   ir::OptimizeRequest{
                     .filter = {},
                     .order = EventOrder::ordered,
                     .limit = None{},
                     .projection = None{},
                   },
                   octx);
    // Filters that the subpipeline would push upstream stay inside the block.
    pipe->inner = std::move(sub.replacement);
    pipe->inner.prepend(std::move(sub.filter), octx.reg);
    // Filters from downstream stay behind the block.
    auto replacement = ir::pipeline{};
    replacement.operators.push_back(std::move(*this).move());
    replacement.append(std::move(req.filter), octx.reg);
    return {
      .filter = {},
      .order = EventOrder::ordered,
      .replacement = std::move(replacement),
    };
  }

  auto spawn(element_type_tag, registry const&) const -> AnyOperator override {
    panic("`{}` must be lowered into the plan before spawning", Traits::name);
  }

  auto plan(ir::PlanBuilder& builder, ir::PlanPorts input,
            diagnostic_handler& dh) && -> failure_or<ir::PlanPorts> override {
    auto pipe = args_.take_pipe();
    builder.push_domain_scope(Traits::warnings, args_.main_location());
    auto guard = detail::scope_guard([&]() noexcept {
      builder.pop_domain_scope();
    });
    return builder.lower_pipeline(std::move(pipe.inner), std::move(input), dh);
  }

  auto main_location() const -> location override {
    return args_.main_location();
  }

  friend auto inspect(auto& f, DiagnosticScopeIr& x) -> bool {
    return f.apply(x.args_);
  }

private:
  Arguments args_;
};

template <class Traits>
class Plugin final : public virtual operator_compiler_plugin {
public:
  auto name() const -> std::string override {
    return std::string{Traits::name};
  }

  auto compile(ast::invocation inv, compile_ctx ctx) const
    -> failure_or<ir::CompileResult> override {
    TRY(auto args,
        DiagnosticScopeIr<Traits>::Arguments::parse(std::move(inv), ctx));
    return DiagnosticScopeIr<Traits>{std::move(args)};
  }
};

using StrictPlugin = Plugin<Strict>;
using QuietPlugin = Plugin<Quiet>;
using StrictIrPlugin
  = inspection_plugin<ir::Operator, DiagnosticScopeIr<Strict>>;
using QuietIrPlugin = inspection_plugin<ir::Operator, DiagnosticScopeIr<Quiet>>;

} // namespace

} // namespace tenzir::plugins::strict_quiet

TENZIR_REGISTER_PLUGIN(tenzir::plugins::strict_quiet::StrictPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::strict_quiet::QuietPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::strict_quiet::StrictIrPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::strict_quiet::QuietIrPlugin)
