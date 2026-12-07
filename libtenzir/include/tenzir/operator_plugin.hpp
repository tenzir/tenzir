//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/any.hpp"
#include "tenzir/argument_parser2.hpp"
#include "tenzir/async.hpp"
#include "tenzir/compile_ctx.hpp"
#include "tenzir/concepts.hpp"
#include "tenzir/data.hpp"
#include "tenzir/detail/type_list.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/let_id.hpp"
#include "tenzir/operator/optimization.hpp"
#include "tenzir/option.hpp"
#include "tenzir/startup_argument.hpp"
#include "tenzir/substitute_ctx.hpp"
#include "tenzir/tql2/plugin.hpp"

#include <functional>
#include <limits>
#include <mutex>
#include <span>
#include <string_view>

namespace tenzir {

namespace _::operator_plugin {

// Secrets resolve only at startup, so operators take them as
// `StartupArgument<nova::Secret>` instead of `located<secret>`.
using LocatedTypes = detail::tl_concat_t<
  detail::tl_map_t<detail::tl_filter_not_type_t<
                     detail::tl_filter_not_type_t<data::types, pattern>, secret>,
                   as_located>,
  caf::type_list<located<ir::pipeline>, ast::expression, ast::field_path,
                 ast::lambda_expr, located<data>>>;

template <class T>
concept LocatedType = detail::tl_contains_v<LocatedTypes, T>;

using BareTypes = detail::tl_filter_not_type_t<
  detail::tl_map_t<detail::tl_filter_t<argument_parser_full_types, is_located>,
                   detail::value_type_of>,
  secret>;

using ArgTypes = detail::tl_concat_t<LocatedTypes, BareTypes>;

template <class T>
concept ArgType = detail::tl_contains_v<ArgTypes, T> or is_startup_argument<T>;

template <class T>
using Setter = std::function<void(Any&, T)>;

template <class T>
struct AsSetter : std::type_identity<Setter<T>> {};

using Setters = detail::tl_map_t<LocatedTypes, AsSetter>;

using AnySetter = detail::tl_apply_t<Setters, variant>;

struct Positional {
  Positional(std::string name, std::string type, AnySetter setter)
    : name{std::move(name)}, type{std::move(type)}, setter{std::move(setter)} {
  }

  std::string name;
  std::string type;
  AnySetter setter;
};

struct Named {
  Named(std::vector<std::string> names, std::string type, AnySetter setter,
        bool required)
    : names{std::move(names)},
      type{std::move(type)},
      setter{std::move(setter)},
      required{required} {
    TENZIR_ASSERT(not this->names.empty());
  }

  Named(std::string name, std::string type, AnySetter setter, bool required)
    : Named(std::vector{std::move(name)}, std::move(type), std::move(setter),
            required) {
  }

  std::vector<std::string> names;
  std::string type;
  AnySetter setter;
  bool required = false;
};

/// Renders `positional` and `named` the way usage strings show them, e.g.
/// `count:int, [ignore_case=bool]`. Arguments whose names start with `_` are
/// hidden.
auto usage_arguments(std::span<const Positional> positional,
                     Option<size_t> first_optional,
                     std::span<const Named> named) -> std::string;

/// Specification for a let binding to inject into a subpipeline.
struct LetBinding {
  std::string name;
  Setter<let_id> setter;
};

/// Declares how to optimize a subpipeline.
enum class SubOptimize {
  /// The subpipeline's output becomes the operator's output.
  /// Example: `from_tcp { read_ndjson }`, `parallel { ... }`.
  from_downstream,
  /// The subpipeline's output becomes the operator's output, but the operator
  /// also reads that output or emits events that bypass it. Only the ordering
  /// that downstream requires enters the subpipeline. Downstream filters,
  /// limits, and projections stay behind the operator.
  /// Example: `from_http url, paginate=... { read_json }`.
  order_from_downstream,
  /// The subpipeline is a self-contained side-channel fed the same input
  /// stream. Optimize independently (empty filter, ordered), reinsert
  /// residual filters, and require the stronger ordering of downstream
  /// and the subpipeline.
  /// Example: `fork { discard }`.
  fork,
  /// Don't optimize at all. Should be used for work-in-progress operators only.
  off,
};

struct Pipeline {
  Pipeline(Option<Setter<located<ir::pipeline>>> setter,
           std::vector<LetBinding> let_bindings, bool required,
           SubOptimize sub_optimize)
    : setter{std::move(setter)},
      let_bindings{std::move(let_bindings)},
      required{required},
      sub_optimize{sub_optimize} {
  }

  /// Assigns the compiled subpipeline to a member of `Args`, or `None` if the
  /// operator reads it from the `ArgumentStore` instead. Materializing it is
  /// a deep copy, so operators that lower the subpipeline themselves keep it
  /// out of `Args`.
  Option<Setter<located<ir::pipeline>>> setter;
  std::vector<LetBinding> let_bindings;
  bool required = false;
  SubOptimize sub_optimize = SubOptimize::off;
  /// Whether the subpipeline is instantiated together with the enclosing
  /// pipeline. Operators that spawn their subpipeline at runtime keep it
  /// uninstantiated and bind it themselves.
  bool instantiate = false;
};

template <class Args, class Input, class Output,
          bool MultipleOutputPorts = false>
using SpawnFn
  = std::function<auto(Args)->Box<Operator<Input, Output, MultipleOutputPorts>>>;

template <class Input, class Output, bool MultipleOutputPorts = false>
using Spawn = SpawnFn<Any, Input, Output, MultipleOutputPorts>;

// Variant for different operator spawn functions (matches AnyOperator).
using AnySpawn
  = variant<Spawn<void, void>, Spawn<void, chunk_ptr>, Spawn<void, table_slice>,
            Spawn<void, nova::Events>, Spawn<chunk_ptr, chunk_ptr>,
            Spawn<chunk_ptr, table_slice>, Spawn<chunk_ptr, nova::Events>,
            Spawn<table_slice, chunk_ptr>, Spawn<table_slice, table_slice>,
            Spawn<table_slice, table_slice, true>, Spawn<table_slice, void>,
            Spawn<nova::Events, chunk_ptr>, Spawn<nova::Events, nova::Events>,
            Spawn<nova::Events, nova::Events, true>, Spawn<nova::Events, void>,
            Spawn<chunk_ptr, void>, Spawn<FileHandle, nova::Events>>;

template <class Args, class Input>
using SpawnWith
  = variant<SpawnFn<Args, Input, void>, SpawnFn<Args, Input, chunk_ptr>,
            SpawnFn<Args, Input, table_slice>,
            SpawnFn<Args, Input, nova::Events>>;

/// Whether `Spawn<Input, Output>` is a valid `AnySpawn`/`AnyOperator`
/// element-type transition. Not every `(Input, Output)` combination that
/// `SpawnWith<Args, Input>` can hold is a real one (e.g.
/// `table_slice -> nova::Events` is not, since only `void`, `chunk_ptr`, and
/// `nova::Events` inputs may produce `nova::Events`).
template <class Input, class Output>
concept valid_spawn = requires(Spawn<Input, Output> spawn, AnySpawn any) {
  any = std::move(spawn);
};

// FIXME: Do we need this?
class Empty {
public:
  Empty() = default;

  explicit(false) Empty(None) {
  }
};

class DescribeCtx;

using Spawner = std::function<
  auto(element_type_tag input, DescribeCtx& ctx)->failure_or<Option<AnySpawn>>>;

using Validator = std::function<auto(DescribeCtx&)->Empty>;

struct Optimization {
  /// Ordering requirement of the upstream.
  EventOrder order = EventOrder::ordered;
  /// Filter that should be pushed into upstream.
  ir::OptimizeFilter filter_upstream = {};
  /// Filter that remains after this operator.
  ir::OptimizeFilter filter_self = {};
  /// Removes the operator.
  bool drop = false;
  /// Limit that should be pushed into upstream. See `ir::OptimizeRequest::limit`
  /// for the semantics. An incoming limit may only be forwarded if
  /// `filter_self` is empty; a fresh limit may always be emitted.
  Option<uint64_t> limit_upstream = {};
  /// Projection that should be pushed into upstream. See
  /// `ir::OptimizeRequest::projection` for the semantics. The references of
  /// `filter_self` are added automatically, except those within `produced`.
  Option<ir::OptimizeProjection> projection_upstream = {};
  /// Fields that the operator assigns on every output event, so upstream never
  /// needs to produce them for `filter_self`. The operator must still retain
  /// whatever it reads itself, such as the parent of a nested assignment.
  std::vector<ast::field_path> produced = {};
};

using Optimizer
  = std::function<auto(DescribeCtx&, ir::OptimizeRequest)->Optimization>;

/// Extracts partition-key expressions from a materialized argument bundle.
/// The returned expressions are evaluated at runtime against each incoming
/// table slice so rows with equal key values route to the same parallel
/// instance. Set by `Describer::partition_keys`.
using PartitionKeys
  = std::function<auto(const Any&)->std::vector<ast::expression>>;

using MaxParallelism = std::function<auto(const Any&)->size_t>;

/// Consumed optimization hints materialized into an operator's runtime
/// `OptimizationArgs` bundle. Uses raw `ast::expression` predicates rather than
/// optimizer-internal `FilterClause`s so spawning never reconstructs or
/// re-analyzes `ExprProps`.
struct ConsumedOptimization {
  std::vector<ast::expression> filter = {};
  EventOrder order = EventOrder::ordered;
  Option<uint64_t> limit = None{};
  Option<ir::OptimizeProjection> projection = None{};
};

/// Declarative pushdown specification for `Describer`-based operators.
///
/// Defaults to a genuine fail-closed barrier (`FilterBarrier::opaque`,
/// `reads_all_fields = true`, `requires_ordered_input = true`, no limit
/// forwarded). Use `PushdownSpec::stateless(cardinality)` as the starting point
/// for stateless per-event operators.
struct PushdownSpec {
  /// Stream cardinality, filter barrier, and prefix-order guarantee.
  ir::PushdownTraits traits = {};
  /// Specific input fields read by the operator (added to upstream projection).
  std::vector<ast::field_path> read_fields = {};
  /// Arbitrary expressions evaluated against the input event (their referenced
  /// fields are added to upstream projection).
  std::vector<ast::expression> read_exprs = {};
  /// When true, the operator may read any input field, clearing upstream
  /// projection to `None`.
  bool reads_all_fields = true;
  /// Fields modified in place whose prior values may still matter to downstream
  /// consumers or diagnostics: blocks filters overlapping these paths without
  /// stripping them from upstream projection or reporting `produced`.
  std::vector<ast::field_path> written_fields = {};
  /// Fields newly produced/overwritten by the operator: blocks filters
  /// overlapping these paths, strips descendants from upstream projection (via
  /// `ir::project_assignment`, keeping nested parents), and populates
  /// `Optimization::produced`.
  std::vector<ast::field_path> produced_fields = {};
  /// When true, the operator may modify any field, keeping all downstream
  /// filters behind it (still deriving limits via `ir::keep_all`).
  bool writes_all_fields = false;
  /// When true, forces upstream input to remain `EventOrder::ordered`; when
  /// false, forwards `req.order`. Distinct from
  /// `PushdownTraits::preserves_prefix`, which governs limit forwarding.
  bool requires_ordered_input = true;

  /// Fail-closed barrier (`order = ordered`, all filters kept, no limit, no
  /// projection). Set `.requires_ordered_input = false` to forward `req.order`.
  static auto barrier() -> PushdownSpec {
    return {};
  }

  /// Stateless per-event starting point (`FilterBarrier::none`,
  /// `reads_all_fields = false`, `requires_ordered_input = false`).
  ///
  /// Callers must declare every input field the operator reads via
  /// `read_fields`, `read_exprs`, or `reads_all_fields = true`.
  static auto stateless(ir::OutputCardinality cardinality,
                        bool preserves_prefix = true) -> PushdownSpec {
    return {
      .traits = ir::PushdownTraits::stateless(cardinality, preserves_prefix),
      .reads_all_fields = false,
      .requires_ordered_input = false,
    };
  }
};

/// Evaluates `spec` against `ctx` and `req` to produce an `Optimization`.
auto apply_pushdown_spec(PushdownSpec spec, DescribeCtx& ctx,
                         ir::OptimizeRequest req) -> Optimization;

struct Description {
  std::string name;
  std::string docs;
  std::function<auto()->Any> make_args;
  std::vector<Positional> positional;
  Option<Pipeline> pipeline;
  Option<size_t> first_optional;
  Option<size_t> variadic_index;
  std::vector<Named> named;
  Option<Validator> validator;
  Option<Optimizer> optimizer;
  Option<Setter<std::vector<ast::expression>>> set_filter;
  Option<Setter<Option<uint64_t>>> set_limit;
  Option<Setter<Option<ir::OptimizeProjection>>> set_projection;
  Option<Setter<location>> set_operator_location;
  Option<Setter<EventOrder>> set_order;
  /// Rewrites an aggregation over the operator's output into one over its
  /// input. Set by `Describer::rewrite_aggregate`.
  Option<std::function<auto(DescribeCtx&, ir::QueryStage::Aggregate)
                         ->Option<ir::QueryStage::Aggregate>>>
    rewrite_aggregate;
  /// Takes over the stages behind the operator. Set by
  /// `Describer::query_plan`.
  Option<std::function<auto(const Any&, const ir::QueryChain&)->ir::Absorption>>
    accepts_plan;
  /// Sets the stages that the operator took over. Set by binding `opt::Plan`.
  Option<Setter<Option<ir::QueryPlan>>> set_plan;
  /// Describes the operator as a stage that a source before it may take
  /// over. Set by `Describer::query_stage`.
  Option<std::function<auto(DescribeCtx&)->Option<ir::QueryStage>>> query_stage;
  // FIXME: Document.
  Option<Spawner> spawner;
  std::vector<AnySpawn> spawns;
  Option<MaxParallelism> max_parallelism;
  Option<PartitionKeys> partition_keys;
  bool concurrent_output = false;
};

class OperatorPlugin : public virtual operator_compiler_plugin {
public:
  virtual auto describe() const -> Description = 0;

  /// Whether only a deployment offers the operator, because it needs what a
  /// deployment provides. Other processes, such as a node, remove it.
  virtual auto deployment_only() const -> bool {
    return false;
  }

  auto describe_shared() const -> std::shared_ptr<const Description>;

  auto compile(ast::invocation inv, compile_ctx ctx) const
    -> failure_or<ir::CompileResult> final;

private:
  mutable std::once_flag desc_init_flag_;
  mutable std::shared_ptr<const Description> cached_desc_;
};

enum class ArgumentType { positional, named, pipeline };

template <class Args, ArgType T>
class Argument {
public:
  Argument() = default;

  Argument(ArgumentType type, size_t index) : type_{type}, index_{index} {
    if (type == ArgumentType::pipeline) {
      TENZIR_ASSERT(index == 0);
    }
  }

  auto type() const -> ArgumentType {
    return type_;
  }

  auto index() const -> size_t {
    return index_;
  }

  // TODO
  auto positive() -> Argument;
  auto non_negative() -> Argument;

private:
  ArgumentType type_ = ArgumentType::positional;
  size_t index_ = 0;
};

template <class Args, class T>
auto make_setter(T Args::* ptr) -> auto {
  using Value = decltype(std::invoke([] {
    if constexpr (detail::is_specialization_of<Option, T>::value
                  or detail::is_specialization_of<Option, T>::value) {
      return tag_v<typename T::value_type>;
    } else {
      return tag_v<T>;
    }
  }))::type;
  if constexpr (is_startup_argument<Value>) {
    return Setter<ast::expression>{[ptr](Any& args, ast::expression value) {
      (&args.as<Args>())->*ptr = Value{std::move(value)};
    }};
  } else if constexpr (std::same_as<T, Option<location>>
                       or std::same_as<T, Option<location>>) {
    return Setter<located<bool>>{[ptr](Any& args, located<bool> value) {
      if (value.inner) {
        (&args.as<Args>())->*ptr = value.source;
      } else {
        if constexpr (std::same_as<T, Option<location>>) {
          (&args.as<Args>())->*ptr = None{};
        } else {
          (&args.as<Args>())->*ptr = None{};
        }
      }
    }};
  } else if constexpr (std::same_as<T, bool>) {
    return Setter<located<bool>>{[ptr](Any& args, located<bool> value) {
      (&args.as<Args>())->*ptr = value.inner;
    }};
  } else if constexpr (argument_parser_bare_type<Value>) {
    return Setter<located<Value>>{[ptr](Any& args, located<Value> value) {
      (&args.as<Args>())->*ptr = std::move(value.inner);
    }};
  } else if constexpr (std::same_as<Value, ir::pipeline>) {
    // Pipeline arguments come as located<ir::pipeline>, extract the inner value.
    return Setter<located<ir::pipeline>>{
      [ptr](Any& args, located<ir::pipeline> value) {
        (&args.as<Args>())->*ptr = std::move(value.inner);
      }};
  } else {
    return Setter<Value>{[ptr](Any& args, Value value) {
      (&args.as<Args>())->*ptr = std::move(value);
    }};
  }
}

template <class Args, class T>
auto make_variadic_setter(std::vector<T> Args::* ptr) -> auto {
  using Value = T;
  if constexpr (is_startup_argument<Value>) {
    return Setter<ast::expression>{[ptr](Any& args, ast::expression value) {
      ((&args.as<Args>())->*ptr).push_back(Value{std::move(value)});
    }};
  } else if constexpr (argument_parser_bare_type<Value>) {
    return Setter<located<Value>>{[ptr](Any& args, located<Value> value) {
      ((&args.as<Args>())->*ptr).push_back(std::move(value.inner));
    }};
  } else {
    return Setter<Value>{[ptr](Any& args, Value value) {
      ((&args.as<Args>())->*ptr).push_back(std::move(value));
    }};
  }
}

/// Represents an argument that is not yet fully evaluated.
struct Incomplete {
  Incomplete() = default;

  explicit Incomplete(ast::expression expr) : expr{std::move(expr)} {
  }

  ast::expression expr;

  friend auto inspect(auto& f, Incomplete& x) -> bool {
    return f.apply(x.expr);
  }
};

using ArgWithIncomplete
  = detail::tl_concat_t<LocatedTypes, detail::type_list<Incomplete>>;

using Arg = detail::tl_apply_t<ArgWithIncomplete, variant>;

/// Named argument with its index in the description and its value.
struct NamedArg {
  NamedArg() = default;

  NamedArg(size_t index, Arg value) : index{index}, value{std::move(value)} {
  }

  size_t index = 0;
  Arg value;

  friend auto inspect(auto& f, NamedArg& x) -> bool {
    return f.object(x).fields(f.field("index", x.index),
                              f.field("value", x.value));
  }
};

struct PipelineArg {
  located<ir::pipeline> pipeline;
  // Index by the id position in the description, so we can pass it to the
  // correct setter.
  std::map<size_t, let_id> let_ids;

  friend auto inspect(auto& f, PipelineArg& x) -> bool {
    return f.object(x).fields(f.field("pipeline", x.pipeline),
                              f.field("let_ids", x.let_ids));
  }
};

class DescribeCtx {
public:
  DescribeCtx(std::span<const Arg> args, std::span<const NamedArg> named_args,
              Option<const PipelineArg> pipeline, const Description& desc,
              location operator_location, diagnostic_handler& dh,
              registry const& reg)
    : args_{args},
      named_args_{named_args},
      pipeline_{std::move(pipeline)},
      desc_{&desc},
      operator_location_{operator_location},
      dh_{&dh},
      reg_{reg} {
  }

  /// Returns the parsed argument value or `None{}` if the caller omitted
  /// the argument. This also applies to omitted `named_optional(...)`
  /// arguments, even when the destination member in `Args` has a default
  /// initializer. Validation callbacks must apply args-struct defaults
  /// explicitly when they need an effective value.
  template <class Args, class T>
  auto get(Argument<Args, T> arg) -> Option<T> {
    const Arg* value = nullptr;
    switch (arg.type()) {
      case ArgumentType::named: {
        for (const auto& named : named_args_) {
          if (named.index == arg.index()) {
            value = &named.value;
            break;
          }
        }
        if (not value) {
          return None{};
        }
        break;
      }
      case ArgumentType::positional: {
        if (arg.index() >= args_.size()) {
          return None{};
        }
        value = &args_[arg.index()];
        break;
      }
      case ArgumentType::pipeline: {
        if (not pipeline_) {
          return None{};
        }
        if constexpr (std::same_as<T, located<ir::pipeline>>) {
          return pipeline_->pipeline;
        } else {
          return None{};
        }
      }
    }
    // Check if still incomplete
    if (is<Incomplete>(*value)) {
      return None{};
    }
    // Extract the value
    return match(
      *value,
      [](const Incomplete&) -> Option<T> {
        TENZIR_UNREACHABLE();
      },
      []<class U>(const located<U>& v) -> Option<T> {
        if constexpr (std::same_as<T, U>) {
          return v.inner;
        } else if constexpr (std::same_as<T, located<U>>) {
          return v;
        } else {
          return None{};
        }
      },
      []<class U>(const U& v) -> Option<T> {
        if constexpr (std::same_as<T, U>) {
          return v;
        } else if constexpr (is_startup_argument<T>
                             and std::same_as<U, ast::expression>) {
          return T{v};
        } else {
          return None{};
        }
      });
  }

  template <class Args, class T>
  auto get_all(Argument<Args, T> arg) -> std::vector<Option<T>> {
    auto result = std::vector<Option<T>>{};
    if (arg.type() != ArgumentType::positional or not desc_->variadic_index
        or arg.index() != *desc_->variadic_index) {
      result.push_back(get(arg));
      return result;
    }
    for (auto i = arg.index(); i < args_.size(); ++i) {
      result.push_back(get_impl<T>(args_[i]));
    }
    return result;
  }

  template <class Args, class T>
  auto get_location(Argument<Args, T> arg) -> Option<location> {
    const Arg* value = nullptr;
    switch (arg.type()) {
      case ArgumentType::named: {
        for (const auto& named : named_args_) {
          if (named.index == arg.index()) {
            value = &named.value;
            break;
          }
        }
        if (not value) {
          return None{};
        }
        break;
      }
      case ArgumentType::positional: {
        if (arg.index() >= args_.size()) {
          return None{};
        }
        value = &args_[arg.index()];
        break;
      }
      case ArgumentType::pipeline: {
        if (not pipeline_) {
          return None{};
        }
        return pipeline_->pipeline.source;
      }
    }
    return match(
      *value,
      [](const Incomplete& v) -> Option<location> {
        return v.expr.get_location();
      },
      []<class U>(const located<U>& v) -> Option<location> {
        return v.source;
      },
      [](const auto& v) -> Option<location> {
        return v.get_location();
      });
  }

  template <class Args, class T>
  auto get_locations(Argument<Args, T> arg) -> std::vector<location> {
    auto result = std::vector<location>{};
    if (arg.type() != ArgumentType::positional or not desc_->variadic_index
        or arg.index() != *desc_->variadic_index) {
      if (auto loc = get_location(arg)) {
        result.push_back(*loc);
      }
      return result;
    }
    for (auto i = arg.index(); i < args_.size(); ++i) {
      if (auto loc = get_location_impl(args_[i])) {
        result.push_back(*loc);
      }
    }
    return result;
  }

  auto operator_location() const -> location {
    return operator_location_;
  }

  /// Returns the let_ids bound by the pipeline's let bindings, in declaration
  /// order. Empty if there is no pipeline or no let bindings.
  auto pipeline_let_ids() const -> std::vector<let_id> {
    if (not pipeline_ or not desc_->pipeline) {
      return {};
    }
    auto result = std::vector<let_id>{};
    for (const auto& [_, id] : pipeline_->let_ids) {
      result.push_back(id);
    }
    for (const auto& let : pipeline_->pipeline.inner.lets) {
      result.push_back(let.id);
    }
    return result;
  }

  explicit(false) operator diagnostic_handler&() {
    return *dh_;
  }

  explicit(false) operator base_ctx() {
    return base_ctx{*dh_, reg_};
  }

  /// The registry that the pipeline was compiled against.
  auto reg() const -> registry const& {
    return reg_;
  }

private:
  template <class T>
  static auto get_impl(const Arg& value) -> Option<T> {
    if (is<Incomplete>(value)) {
      return None{};
    }
    return match(
      value,
      [](const Incomplete&) -> Option<T> {
        TENZIR_UNREACHABLE();
      },
      []<class U>(const located<U>& v) -> Option<T> {
        if constexpr (std::same_as<T, U>) {
          return v.inner;
        } else if constexpr (std::same_as<T, located<U>>) {
          return v;
        } else {
          return None{};
        }
      },
      []<class U>(const U& v) -> Option<T> {
        if constexpr (std::same_as<T, U>) {
          return v;
        } else if constexpr (is_startup_argument<T>
                             and std::same_as<U, ast::expression>) {
          return T{v};
        } else {
          return None{};
        }
      });
  }

  static auto get_location_impl(const Arg& value) -> Option<location> {
    return match(
      value,
      [](const Incomplete& v) -> Option<location> {
        return v.expr.get_location();
      },
      []<class U>(const located<U>& v) -> Option<location> {
        return v.source;
      },
      [](const auto& v) -> Option<location> {
        return v.get_location();
      });
  }

  std::span<const Arg> args_;
  std::span<const NamedArg> named_args_;
  Option<const PipelineArg> pipeline_;
  const Description* desc_;
  location operator_location_;
  diagnostic_handler* dh_;
  Ref<registry const> reg_;
};

/// Renders the usage string for `desc`, for example `head [n:int]`.
auto get_usage(const Description& desc) -> std::string;

/// Storage for the arguments of an operator invocation.
///
/// `parse()` matches the arguments of an invocation against a `Description`,
/// but leaves their values as unevaluated expressions. `substitute()` resolves
/// them as soon as the referenced `let` bindings are known, after which
/// `materialize()` yields the typed argument bundle.
///
/// `GenericIr` uses this to implement `OperatorPlugin`. Bespoke `ir::Operator`
/// implementations should use `OperatorArguments` instead, which pairs this
/// class with a statically known description.
class ArgumentStore {
public:
  ArgumentStore() = default;

  /// Parses `args` against `desc`, emitting usage and docs diagnostics.
  static auto parse(const Description& desc, ast::entity op,
                    std::vector<ast::expression> args, compile_ctx ctx)
    -> failure_or<ArgumentStore>;

  /// Resolves the arguments that have become constant and validates them.
  auto substitute(const Description& desc, substitute_ctx ctx, bool instantiate)
    -> failure_or<void>;

  /// Materializes the typed argument bundle.
  ///
  /// All arguments must be resolved, which is guaranteed after `substitute()`
  /// was called with `instantiate == true`. Arguments that the operator
  /// receives as an `ast::expression` need no resolution and are available
  /// right after parsing.
  ///
  /// `consumed` holds the parts of the optimization request that the operator
  /// took over from downstream, which the description maps onto `Args`, and
  /// `plan` the stages that it took over, if any.
  auto materialize(const Description& desc, ConsumedOptimization consumed = {},
                   Option<ir::QueryPlan> plan = None{}) const -> Any;

  /// Returns whether `materialize` can run, which requires every argument
  /// that the operator does not receive as an expression to be resolved. This
  /// is not yet the case when an enclosing operator optimizes a subpipeline
  /// before instantiating it.
  auto is_resolved(const Description& desc) const -> bool;

  /// Creates a context for the description's callbacks.
  auto describe_ctx(const Description& desc, diagnostic_handler& dh,
                    registry const& reg) const -> DescribeCtx;

  /// The entity that the operator was invoked with.
  auto op() const -> const ast::entity& {
    return op_;
  }

  auto main_location() const -> location {
    return op_.get_location();
  }

  /// The expression of positional argument `index`, if the argument stays an
  /// expression rather than being evaluated to a value. This is the case for
  /// every argument whose setter takes an `ast::expression`, and it avoids
  /// materializing all arguments to look at one of them.
  auto positional_expression(size_t index) const
    -> Option<const ast::expression&> {
    if (index >= args_.size()) {
      return None{};
    }
    if (const auto* incomplete = try_as<Incomplete>(args_[index])) {
      return incomplete->expr;
    }
    return None{};
  }

  /// The compiled subpipeline argument, if the invocation had one.
  auto pipeline() const -> const Option<PipelineArg>& {
    return pipeline_;
  }

  auto pipeline() -> Option<PipelineArg>& {
    return pipeline_;
  }

  friend auto inspect(auto& f, ArgumentStore& x) -> bool {
    return f.object(x).fields(f.field("op", x.op_), f.field("args", x.args_),
                              f.field("named_args", x.named_args_),
                              f.field("pipeline", x.pipeline_));
  }

private:
  /// The entity that this operator was created for.
  ast::entity op_;

  /// Contains expression for positional arguments that are not yet evaluated.
  std::vector<Arg> args_;

  /// Contains named arguments with their indices.
  std::vector<NamedArg> named_args_;

  /// Pre-compiled pipeline with source location and let_ids.
  Option<PipelineArg> pipeline_;
};

/// Parses the arguments of a bespoke `ir::Operator` into a typed bundle.
///
/// `Describe` is an invocable that returns the operator's `Description`,
/// usually built with a `Describer`. It is invoked at most once.
///
/// Hold this as a member of an `ir::Operator` implementation, forward
/// `substitute()` to it, and use `get()` to obtain the typed arguments once
/// they are resolved. Operators that only need argument parsing should be an
/// `OperatorPlugin` instead; this class exists for operators that also
/// customize planning or optimization in ways a `Description` cannot express.
template <class Args, auto Describe>
  requires std::same_as<std::invoke_result_t<decltype(Describe)>, Description>
class OperatorArguments {
public:
  OperatorArguments() = default;

  /// The description of the operator, created on first use.
  static auto description() -> const Description& {
    static const auto desc = std::invoke([] {
      auto result = Describe();
      TENZIR_ASSERT(not result.name.empty(),
                    "description of a bespoke operator must set a name");
      if (result.docs.empty()) {
        result.docs
          = "https://tenzir.com/docs/reference/operators/" + result.name;
      }
      return result;
    });
    return desc;
  }

  /// Parses the arguments of `inv`, emitting usage and docs diagnostics.
  static auto parse(ast::invocation inv, compile_ctx ctx)
    -> failure_or<OperatorArguments> {
    TRY(auto store, ArgumentStore::parse(description(), std::move(inv.op),
                                         std::move(inv.args), ctx));
    return OperatorArguments{std::move(store)};
  }

  /// Resolves the arguments that have become constant and validates them.
  auto substitute(substitute_ctx ctx, bool instantiate) -> failure_or<void> {
    return store_.substitute(description(), ctx, instantiate);
  }

  /// Returns whether all non-expression arguments are resolved and ready for
  /// `get()`.
  auto is_resolved() const -> bool {
    return store_.is_resolved(description());
  }

  /// Materializes the typed arguments.
  ///
  /// All arguments must be resolved, which is guaranteed after instantiation.
  /// This copies the subpipeline, if any; use `take_pipe()` when lowering it.
  auto get() const -> Args {
    return store_.materialize(description()).template as<Args>();
  }

  /// Moves the compiled subpipeline out of the arguments.
  auto take_pipe() -> located<ir::pipeline> {
    TENZIR_ASSERT(store_.pipeline());
    return std::move(store_.pipeline()->pipeline);
  }

  /// The entity that the operator was invoked with.
  auto op() const -> const ast::entity& {
    return store_.op();
  }

  auto main_location() const -> location {
    return store_.main_location();
  }

  /// The expression of positional argument `index`, without materializing;
  /// see `ArgumentStore::positional_expression`.
  auto positional_expression(size_t index) const
    -> Option<const ast::expression&> {
    return store_.positional_expression(index);
  }

  /// The compiled subpipeline argument, if the invocation had one.
  ///
  /// Unlike the arguments themselves, the subpipeline is available directly
  /// after parsing, which makes it usable during type inference.
  auto pipe() -> Option<located<ir::pipeline>&> {
    if (not store_.pipeline()) {
      return None{};
    }
    return store_.pipeline()->pipeline;
  }

  auto pipe() const -> Option<const located<ir::pipeline>&> {
    if (not store_.pipeline()) {
      return None{};
    }
    return store_.pipeline()->pipeline;
  }

  friend auto inspect(auto& f, OperatorArguments& x) -> bool {
    return f.apply(x.store_);
  }

private:
  explicit OperatorArguments(ArgumentStore store) : store_{std::move(store)} {
  }

  ArgumentStore store_;
};

/// For some types, we do not want to implicitly default to a generic string.
/// If your code fails to compile because of this constraint, add a third
/// parameter which describes the argument "type".
template <class T>
  requires(not concepts::one_of<T, ast::expression, list, located<list>>)
static constexpr char const* type_default = "";

template <class T>
static constexpr char const* type_default<StartupArgument<T>> = [] {
  if constexpr (std::same_as<T, nova::Secret>) {
    return "string";
  } else if constexpr (std::same_as<T, nova::Data>) {
    return "any";
  } else {
    return nova::Type<T>::static_name.data();
  }
}();

template <class Args, class... Impls>
class Describer {
public:
  explicit Describer(std::string docs = "") {
    desc_.docs = std::move(docs);
    desc_.make_args = []() -> Any {
      return Args{};
    };
    (impl<Impls>(), ...);
  }

  explicit Describer(Args initial, std::string docs = "") {
    desc_.docs = std::move(docs);
    desc_.make_args = [initial = std::move(initial)]() -> Any {
      return initial;
    };
    (impl<Impls>(), ...);
  }

  /// Add an operator implementation.
  template <class Impl>
  auto impl() -> void {
    std::invoke(
      [&]<class Input, class Output, bool MultipleOutputPorts>(
        Operator<Input, Output, MultipleOutputPorts>*) {
        desc_.spawns.push_back(Spawn<Input, Output, MultipleOutputPorts>{
          [](Any args) -> Box<Operator<Input, Output, MultipleOutputPorts>> {
            return Impl{std::move(args).as<Args>()};
          }});
      },
      static_cast<Impl*>(nullptr));
  }

  auto docs(std::string url) -> void {
    desc_.docs = std::move(url);
  }

  /// Sets the operator name used in usage strings and diagnostics.
  ///
  /// `OperatorPlugin` derives the name from its `operator_name()`, so this is
  /// only needed in combination with `OperatorArguments`.
  auto name(std::string name) -> void {
    desc_.name = std::move(name);
  }

  /// Declare that a single instance may push output concurrently, such as
  /// from multiple `process_sub` callbacks. This prevents output channel fusing
  /// independently of whether the operator can be replicated.
  auto concurrent_output() -> void {
    desc_.concurrent_output = true;
  }

  /// Permit any number of parallel instances.
  auto parallelizable() -> void {
    desc_.max_parallelism = [](const Any&) -> size_t {
      return std::numeric_limits<size_t>::max();
    };
  }

  /// Limit the number of instances based on parsed arguments. The result must
  /// be at least one; a cap above one enables parallel execution.
  template <class F>
    requires std::convertible_to<std::invoke_result_t<F, const Args&>, size_t>
  auto max_parallelism(F cap) -> void {
    desc_.max_parallelism = [cap = std::move(cap)](const Any& args) -> size_t {
      return cap(args.as<Args>());
    };
  }

  /// Declares that the subpipeline is part of the enclosing pipeline and is
  /// therefore instantiated together with it, instead of being bound and
  /// instantiated by the operator at runtime.
  auto inline_pipeline() -> void {
    TENZIR_ASSERT(desc_.pipeline);
    desc_.pipeline->instantiate = true;
  }

  /// Declare that parallelizability depends on the parsed arguments.
  ///
  /// `predicate` receives the `Args` bundle and returns whether the operator
  /// may be replicated. A false result limits it to one instance.
  template <class F>
    requires std::convertible_to<std::invoke_result_t<F, const Args&>, bool>
  auto parallelizable(F predicate) -> void {
    desc_.max_parallelism
      = [predicate = std::move(predicate)](const Any& args) -> size_t {
      return predicate(args.as<Args>()) ? std::numeric_limits<size_t>::max()
                                        : 1;
    };
  }

  /// Declare partition-key expressions for this operator.
  ///
  /// `extract` receives the parsed `Args` bundle and returns the list of
  /// expressions the planner uses to hash-partition the operator's input
  /// across parallel instances. Rows with equal key values always land on
  /// the same instance. See `ir::Operator::partition_keys()`.
  ///
  /// Declaring partition keys does not imply `parallelizable()` — the
  /// operator must be marked explicitly.
  template <class F>
    requires std::convertible_to<std::invoke_result_t<F, const Args&>,
                                 std::vector<ast::expression>>
  auto partition_keys(F extract) -> void {
    desc_.partition_keys = [extract = std::move(extract)](
                             const Any& args) -> std::vector<ast::expression> {
      return extract(args.as<Args>());
    };
  }

  // TODO: Implement callable-based positional for custom type transformations.
  // template <class F>
  // auto positional(std::string name, F&& f);

  template <ArgType T>
  auto positional(std::string name, T Args::* ptr,
                  std::string type = type_default<T>) -> Argument<Args, T> {
    // TODO: Check exact type?
    if (desc_.variadic_index) {
      panic("cannot add positional argument after variadic argument");
    }
    if (desc_.first_optional) {
      panic("cannot have required positional after optional positional");
    }
    auto index = desc_.positional.size();
    desc_.positional.push_back(Positional{
      std::move(name),
      std::move(type),
      make_setter(ptr),
    });
    return Argument<Args, T>{ArgumentType::positional, index};
  }

  template <ArgType T>
  auto positional(std::string name, Option<T> Args::* ptr,
                  std::string type = type_default<T>) -> Argument<Args, T> {
    if (desc_.variadic_index) {
      panic("cannot add positional argument after variadic argument");
    }
    if (not desc_.first_optional) {
      desc_.first_optional = desc_.positional.size();
    }
    auto index = desc_.positional.size();
    desc_.positional.push_back(Positional{
      std::move(name),
      std::move(type),
      make_setter(ptr),
    });
    return Argument<Args, T>{ArgumentType::positional, index};
  }

  template <ArgType T>
  auto optional_positional(std::string name, T Args::* ptr,
                           std::string type = type_default<T>)
    -> Argument<Args, T> {
    if (desc_.variadic_index) {
      panic("cannot add positional argument after variadic argument");
    }
    if (not desc_.first_optional) {
      desc_.first_optional = desc_.positional.size();
    }
    auto index = desc_.positional.size();
    desc_.positional.push_back(Positional{
      std::move(name),
      std::move(type),
      make_setter(ptr),
    });
    return Argument<Args, T>{ArgumentType::positional, index};
  }

  /// Adds a required subpipeline argument that is not part of `Args`.
  ///
  /// Use this with `OperatorArguments` and read the subpipeline through
  /// `pipe()` or `take_pipe()`, which avoids the deep copy that
  /// materializing it into `Args` would incur.
  auto pipeline(SubOptimize sub_optimize)
    -> Argument<Args, located<ir::pipeline>> {
    TENZIR_ASSERT(not desc_.pipeline);
    desc_.pipeline = Pipeline{
      None{},
      {},
      true,
      sub_optimize,
    };
    return Argument<Args, located<ir::pipeline>>{ArgumentType::pipeline, 0};
  }

  auto pipeline(located<ir::pipeline> Args::* ptr, SubOptimize sub_optimize)
    -> Argument<Args, located<ir::pipeline>> {
    TENZIR_ASSERT(not desc_.pipeline);
    desc_.pipeline = Pipeline{
      make_setter(ptr),
      {},
      true,
      sub_optimize,
    };
    return Argument<Args, located<ir::pipeline>>{ArgumentType::pipeline, 0};
  }

  auto
  pipeline(Option<located<ir::pipeline>> Args::* ptr, SubOptimize sub_optimize)
    -> Argument<Args, located<ir::pipeline>> {
    TENZIR_ASSERT(not desc_.pipeline);
    desc_.pipeline = Pipeline{
      make_setter(ptr),
      {},
      false,
      sub_optimize,
    };
    return Argument<Args, located<ir::pipeline>>{ArgumentType::pipeline, 0};
  }

  /// Pipeline with let bindings that are injected into the subpipeline.
  /// Usage: `d.pipeline(&Args::pipe, sub_output, {{"var", &Args::let}, ...})`
  auto pipeline(
    located<ir::pipeline> Args::* ptr, SubOptimize sub_optimize,
    std::initializer_list<std::pair<std::string_view, let_id Args::*>> bindings)
    -> Argument<Args, located<ir::pipeline>> {
    TENZIR_ASSERT(not desc_.pipeline);
    auto let_bindings = std::vector<LetBinding>{};
    for (const auto& [name, member_ptr] : bindings) {
      let_bindings.push_back(
        {std::string{name}, [member_ptr](Any& args, let_id id) {
           (&args.as<Args>())->*member_ptr = id;
         }});
    }
    desc_.pipeline = Pipeline{
      make_setter(ptr),
      std::move(let_bindings),
      true,
      sub_optimize,
    };
    return Argument<Args, located<ir::pipeline>>{ArgumentType::pipeline, 0};
  }

  auto pipeline(
    Option<located<ir::pipeline>> Args::* ptr, SubOptimize sub_optimize,
    std::initializer_list<std::pair<std::string_view, let_id Args::*>> bindings)
    -> Argument<Args, located<ir::pipeline>> {
    TENZIR_ASSERT(not desc_.pipeline);
    auto let_bindings = std::vector<LetBinding>{};
    for (const auto& [name, member_ptr] : bindings) {
      let_bindings.push_back(
        {std::string{name}, [member_ptr](Any& args, let_id id) {
           (&args.as<Args>())->*member_ptr = id;
         }});
    }
    desc_.pipeline = Pipeline{
      make_setter(ptr),
      std::move(let_bindings),
      false,
      sub_optimize,
    };
    return Argument<Args, located<ir::pipeline>>{ArgumentType::pipeline, 0};
  }

  /// Adds a variadic positional argument (requires at least one value).
  template <ArgType T>
  auto variadic(std::string name, std::vector<T> Args::* ptr,
                const std::string& type = type_default<T>)
    -> Argument<Args, T> {
    if (desc_.variadic_index) {
      panic("cannot have multiple variadic positional arguments");
    }
    auto index = desc_.positional.size();
    desc_.variadic_index = index;
    // Append "..." to the type string to indicate variadic
    auto variadic_type = type.empty() ? "..." : type + "...";
    desc_.positional.push_back(Positional{
      std::move(name),
      std::move(variadic_type),
      make_variadic_setter(ptr),
    });
    return Argument<Args, T>{ArgumentType::positional, index};
  }

  /// Adds an optional variadic positional argument (accepts zero or more values).
  template <ArgType T>
  auto optional_variadic(std::string name, std::vector<T> Args::* ptr,
                         const std::string& type = type_default<T>)
    -> Argument<Args, T> {
    if (desc_.variadic_index) {
      panic("cannot have multiple variadic positional arguments");
    }
    if (not desc_.first_optional) {
      desc_.first_optional = desc_.positional.size();
    }
    auto index = desc_.positional.size();
    desc_.variadic_index = index;
    // Append "..." to the type string to indicate variadic
    auto variadic_type = type.empty() ? "..." : type + "...";
    desc_.positional.push_back(Positional{
      std::move(name),
      std::move(variadic_type),
      make_variadic_setter(ptr),
    });
    return Argument<Args, T>{ArgumentType::positional, index};
  }

  /// Adds a required named argument.
  template <ArgType T>
  auto
  named(std::string name, T Args::* ptr, std::string type = type_default<T>)
    -> Argument<Args, T> {
    return named(std::vector{std::move(name)}, ptr, std::move(type));
  }

  /// Adds a required named argument with multiple aliases.
  template <ArgType T>
  auto named(std::vector<std::string> names, T Args::* ptr,
             std::string type = type_default<T>) -> Argument<Args, T> {
    auto index = desc_.named.size();
    desc_.named.push_back(Named{
      std::move(names),
      std::move(type),
      make_setter(ptr),
      true,
    });
    return Argument<Args, T>{ArgumentType::named, index};
  }

  template <ArgType T, class Name>
    requires std::constructible_from<std::string_view, Name>
  auto named(std::initializer_list<Name> names, T Args::* ptr,
             std::string type = type_default<T>) -> Argument<Args, T> {
    auto names_vec = std::vector<std::string>{};
    names_vec.reserve(names.size());
    for (auto name : names) {
      names_vec.emplace_back(name);
    }
    return named(names_vec, ptr, std::move(type));
  }

  /// Adds an optional named argument.
  template <ArgType T>
  auto named(std::string name, Option<T> Args::* ptr,
             std::string type = type_default<T>) -> Argument<Args, T> {
    auto index = desc_.named.size();
    desc_.named.push_back(Named{
      std::move(name),
      std::move(type),
      make_setter(ptr),
      false,
    });
    return Argument<Args, T>{ArgumentType::named, index};
  }

  /// Adds an optional named argument with a default value.
  template <ArgType T>
  auto named_optional(std::string name, T Args::* ptr,
                      std::string type = type_default<T>) -> Argument<Args, T> {
    auto index = desc_.named.size();
    desc_.named.push_back(Named{
      std::move(name),
      std::move(type),
      make_setter(ptr),
      false,
    });
    return Argument<Args, T>{ArgumentType::named, index};
  }

  /// Adds an optional boolean flag.
  auto named(std::string name, bool Args::* ptr, std::string type = "")
    -> Argument<Args, bool> {
    auto index = desc_.named.size();
    desc_.named.push_back(Named{
      std::move(name),
      std::move(type),
      make_setter(ptr),
      false,
    });
    return Argument<Args, bool>{ArgumentType::named, index};
  }

  /// Adds an optional location flag.
  auto named(std::string name, Option<location> Args::* ptr,
             std::string type = "") -> Argument<Args, bool> {
    auto index = desc_.named.size();
    desc_.named.push_back(Named{
      std::move(name),
      std::move(type),
      make_setter(ptr),
      false,
    });
    return Argument<Args, bool>{ArgumentType::named, index};
  }

  /// Low-level named arg registration with a custom setter.
  template <ArgType T>
  auto
  named_with_setter(std::string name, Setter<located<T>> setter,
                    bool required = false, std::string type = type_default<T>)
    -> Argument<Args, T> {
    auto index = desc_.named.size();
    desc_.named.push_back(Named{
      std::move(name),
      std::move(type),
      std::move(setter),
      required,
    });
    return Argument<Args, T>{ArgumentType::named, index};
  }

  /// Low-level boolean flag registration with a custom setter.
  auto named_flag_with_setter(std::string name, Setter<located<bool>> setter)
    -> Argument<Args, bool> {
    auto index = desc_.named.size();
    desc_.named.push_back(Named{
      std::move(name),
      std::string{},
      std::move(setter),
      false,
    });
    return Argument<Args, bool>{ArgumentType::named, index};
  }

  auto validate(Validator validator) -> void {
    desc_.validator = std::move(validator);
  }

  /// Customize the spawning logic of the operator.
  ///
  /// This is particularly useful when the output type of the operator depends
  /// on a subpipeline, but it can also be used to customize the spawning logic
  /// based on other parameters.
  ///
  /// The given spawner `s` needs to be templated-callable. The template
  /// parameter is the input type (void, bytes, or events). It can then return
  /// one of three things:
  /// - `failure` if the operator can not be spawned with that type and when a
  ///   custom diagnostic is to be emitted.
  /// - `None` if we don't know yet whether the operator can be be spawned for
  ///   that input type, OR if we don't want to customize the logic for a given
  ///   case. If this remains the case after instantiation, then a generic error
  ///   message will be produced.
  /// - `SpawnWith<Args, Input>`, where `Input` is the template parameter. This
  ///   is a variant of spawning functions for all possible output types. Return
  ///   this if the operator can be spawned for that input type.
  ///
  /// When returning `None`, then the normal spawning logic (that uses the
  /// template parameters of `Describer` to get the implementation types) will
  /// be used instead.
  ///
  /// Note that this function will also be used for type inference. There should
  /// be no side effects besides potentially emitting diagnostics. A
  /// spawner that is callable with `nova::Events` also handles that input type;
  /// otherwise, the normal implementation selection handles it.
  template <class Spawner>
    requires requires(Spawner& s, DescribeCtx& ctx) {
      {
        s.template operator()<void>(ctx)
      } -> std::same_as<failure_or<Option<SpawnWith<Args, void>>>>;
      {
        s.template operator()<chunk_ptr>(ctx)
      } -> std::same_as<failure_or<Option<SpawnWith<Args, chunk_ptr>>>>;
      {
        s.template operator()<table_slice>(ctx)
      } -> std::same_as<failure_or<Option<SpawnWith<Args, table_slice>>>>;
    }
  auto spawner(Spawner spawner) -> void {
    desc_.spawner = [spawner = std::move(spawner)](
                      element_type_tag input,
                      DescribeCtx& ctx) -> failure_or<Option<AnySpawn>> {
      return match(
        input, [&]<class Input>(tag<Input>) -> failure_or<Option<AnySpawn>> {
          if constexpr (requires {
                          {
                            spawner.template operator()<Input>(ctx)
                          } -> std::same_as<
                            failure_or<Option<SpawnWith<Args, Input>>>>;
                        }) {
            auto result = spawner.template operator()<Input>(ctx);
            TRY(auto option, std::move(result));
            TRY(auto spawn, std::move(option));
            return match(
              spawn,
              [&]<class Output, bool MultipleOutputPorts>(

                SpawnFn<Args, Input, Output, MultipleOutputPorts>& spawn)
                -> AnySpawn {
                if constexpr (valid_spawn<Input, Output>) {
                  return
                    [spawn = std::move(spawn)](Any args)
                      -> Box<Operator<Input, Output, MultipleOutputPorts>> {
                      return spawn(args.as<Args>());
                    };
                } else {
                  // `SpawnWith<Args, Input>` covers every classic
                  // `Output` plus `nova::Events`, but not every
                  // `(Input, Output)` combination is a real operator
                  // element-type transition (e.g. `table_slice ->
                  // nova::Events` does not exist in
                  // `AnyOperator`/`AnySpawn`). A `Spawner` must
                  // simply never return this alternative for such an
                  // `Input`.
                  TENZIR_UNREACHABLE();
                }
              });
          } else {
            // `Spawner` is only required to be callable for the classic
            // element types. nova::Events falls through to the generic
            // `Describer<Args, Impls...>` spawn path when it is not supported.
            return None{};
          }
        });
    };
  }

  /// Registers a member of `Args` to be populated with the operators location.
  auto operator_location(location Args::* ptr) {
    TENZIR_ASSERT(not desc_.set_operator_location);
    desc_.set_operator_location = make_setter(ptr);
  }

  /// Binds selected runtime optimization inputs without choosing rewrite
  /// policy. Accepted filters are removed before the policy callback runs. The
  /// callback handles only the remaining request; use `without_optimize()` for
  /// a barrier. A limit requires filter consumption because it counts matching
  /// events, not raw input rows. Limit-only binding is deliberately
  /// unsupported.
  template <OptimizationInput... Inputs>
    requires(not OptimizationArgs<Inputs...>::template contains<opt::Limit>
             or OptimizationArgs<Inputs...>::template contains<opt::Filter>)
  auto optimization(OptimizationArgs<Inputs...> Args::* ptr) -> void {
    using Bundle = OptimizationArgs<Inputs...>;
    if constexpr (Bundle::template contains<opt::Order>) {
      TENZIR_ASSERT(not desc_.set_order);
      desc_.set_order = [ptr](Any& args, EventOrder value) {
        (args.as<Args>().*ptr).order = value;
      };
    }
    if constexpr (Bundle::template contains<opt::Plan>) {
      TENZIR_ASSERT(not desc_.set_plan);
      desc_.set_plan = [ptr](Any& args, Option<ir::QueryPlan> value) {
        (args.as<Args>().*ptr).plan = std::move(value);
      };
    }
    if constexpr (Bundle::template contains<opt::Filter>) {
      TENZIR_ASSERT(not desc_.set_filter);
      desc_.set_filter = [ptr](Any& args, std::vector<ast::expression> value) {
        (args.as<Args>().*ptr).filter = std::move(value);
      };
    }
    if constexpr (Bundle::template contains<opt::Limit>) {
      TENZIR_ASSERT(not desc_.set_limit);
      desc_.set_limit = [ptr](Any& args, Option<uint64_t> value) {
        (args.as<Args>().*ptr).limit = value;
      };
    }
    if constexpr (Bundle::template contains<opt::Projection>) {
      TENZIR_ASSERT(not desc_.set_projection);
      desc_.set_projection
        = [ptr](Any& args, Option<ir::OptimizeProjection> value) {
            (args.as<Args>().*ptr).projection = std::move(value);
          };
    }
  }

  /// Lets the operator pass an aggregation that follows it to the operator
  /// before it, as in `ir::Operator::rewrite_aggregate`, whose contract the
  /// callback must meet. The callback returns the aggregation over the
  /// operator's input whose result equals that of the given aggregation over
  /// its output, or `None`, typically through `ir::rewrite_aggregate`.
  ///
  /// The callback sees the parsed arguments, but not the filters, limits, or
  /// projections that the operator absorbed. The optimizer does not call it
  /// while the operator has absorbed a filter, a limit, or stages, or has
  /// unresolved arguments. It does not exclude operators with a pipeline
  /// argument, whose effects the callback must account for. Diagnostics of
  /// the callback are discarded, so it declines by returning `None`.
  template <class F>
    requires concepts::invokable_r<Option<ir::QueryStage::Aggregate>, F&,
                                   DescribeCtx&, ir::QueryStage::Aggregate>
  auto rewrite_aggregate(F rewrite) -> void {
    TENZIR_ASSERT(not desc_.rewrite_aggregate);
    desc_.rewrite_aggregate = std::move(rewrite);
  }

  /// Lets the operator take over a prefix of the stages behind it, as in
  /// `ir::Operator::absorb`, if `accepts` returns it for the operator's
  /// arguments and the chain. Requires binding `opt::Plan`.
  ///
  /// The callback decides from the arguments and the syntax of the stages
  /// alone. The operator must compute every stage that it accepts, with the
  /// semantics of its target, and receives them in `opt::Plan::plan`. The
  /// optimizer does not call it while the operator has unresolved arguments,
  /// and the operator is a barrier for later optimization passes once it took
  /// over a stage. Diagnostics of the callback are discarded.
  template <class F>
    requires concepts::invokable_r<ir::Absorption, F&, const Args&,
                                   const ir::QueryChain&>
  auto query_plan(F accepts) -> void {
    TENZIR_ASSERT(not desc_.accepts_plan);
    desc_.accepts_plan
      = [accepts = std::move(accepts)](const Any& args,
                                       const ir::QueryChain& chain) mutable {
          return accepts(args.as<Args>(), chain);
        };
  }

  /// Describes the operator as a stage that a source before it may take over,
  /// as in `ir::Operator::query_stage`, whose contract the callback must meet.
  /// The optimizer does not call it while the operator has absorbed a filter,
  /// a limit, or stages, or has unresolved arguments. Diagnostics of
  /// the callback are discarded, so it declines by returning `None`.
  template <class F>
    requires concepts::invokable_r<Option<ir::QueryStage>, F&, DescribeCtx&>
  auto query_stage(F describe) -> void {
    TENZIR_ASSERT(not desc_.query_stage);
    desc_.query_stage = std::move(describe);
  }

  /// Overrides the default optimization behavior.
  ///
  /// The callback receives the current description context and the request of
  /// the downstream operators: the ordering they require, the incoming filter
  /// chain, and an optional limit and projection. The returned `Optimization`
  /// controls the required upstream order, whether the operator may be dropped,
  /// how the filter chain is split into a pushed and remaining part, and which
  /// limit and projection travel further upstream.
  template <class F>
    requires concepts::invokable_r<Optimization, F&, DescribeCtx&,
                                   ir::OptimizeRequest>
  auto optimize(F&& f) -> Description {
    desc_.optimizer = std::forward<F>(f);
    return std::move(desc_);
  }

  /// Overrides the default optimization behavior with a callback that only
  /// sees the required order and the filter chain. Such an operator forwards
  /// neither limit nor projection.
  template <class F>
    requires concepts::invokable_r<Optimization, F&, DescribeCtx&, EventOrder,
                                   ir::OptimizeFilter>
  auto optimize(F&& f) -> Description {
    desc_.optimizer
      = [f = std::forward<F>(f)](
          DescribeCtx& ctx, ir::OptimizeRequest req) mutable -> Optimization {
      return f(ctx, req.order, std::move(req.filter));
    };
    return std::move(desc_);
  }

  /// Declares this operator's pushdown semantics via a `PushdownSpec`
  /// callback, routing filter partitioning, limit forwarding, and projection
  /// derivation through the centralized `ir::partition_filter` logic.
  ///
  /// Unlike the free function `pushdown::add_pushdown(d, ...)`, which lets
  /// sources absorb downstream query stages, this method declares what
  /// optimization hints may pass through an intermediate operator.
  template <class F>
    requires concepts::invokable_r<PushdownSpec, F&, DescribeCtx&>
  auto pushdown(F&& make_spec) -> Description {
    return optimize(
      [make_spec = std::forward<F>(make_spec)](
        DescribeCtx& ctx, ir::OptimizeRequest req) mutable -> Optimization {
        return apply_pushdown_spec(make_spec(ctx), ctx, std::move(req));
      });
  }

  /// Overload of `pushdown` for operators whose `PushdownSpec` does not depend
  /// on `DescribeCtx`.
  auto pushdown(PushdownSpec spec) -> Description {
    return optimize(
      [spec = std::move(spec)](DescribeCtx& ctx,
                               ir::OptimizeRequest req) -> Optimization {
        return apply_pushdown_spec(spec, ctx, std::move(req));
      });
  }

  /// Finalizes a description that is only used for argument parsing.
  ///
  /// Operators that use `OperatorArguments` implement `optimize()` themselves,
  /// so no optimizer is registered.
  auto only_arguments() -> Description {
    return std::move(desc_);
  }

  /// Declares this operator an optimization barrier.
  ///
  /// The filters are not propagated.
  /// Upstream is required to produce ordered events.
  /// This concerns the optimization walk only. Stages still reach the
  /// operator through `query_plan`, `query_stage`, and `rewrite_aggregate`.
  auto without_optimize() -> Description {
    return pushdown(PushdownSpec::barrier());
  }

  /// Declares that the operator is invariant to filtering.
  ///
  /// Filter from downstream will be pushed upstream.
  /// Upstream is required to produce ordered events.
  auto invariant_filter() -> Description {
    auto spec = PushdownSpec::stateless(ir::OutputCardinality::exactly_one,
                                        /*preserves_prefix=*/false);
    spec.reads_all_fields = true;
    spec.requires_ordered_input = true;
    return pushdown(std::move(spec));
  }

  /// Declares that the operator is invariant to ordering and filtering.
  auto invariant_order_filter() -> Description {
    auto spec = PushdownSpec::stateless(ir::OutputCardinality::exactly_one,
                                        /*preserves_prefix=*/false);
    spec.reads_all_fields = true;
    spec.requires_ordered_input = false;
    return pushdown(std::move(spec));
  }

  /// Declares that the operator forwards events 1:1, in order, and modifies
  /// at most the fields returned by `touched_fields`, which it also reads.
  ///
  /// Predicates that reference a touched field (or a pipeline `let`) stay
  /// behind the operator; all others move upstream. A carried limit passes
  /// through when no predicate stays behind, because the first N outputs stem
  /// from exactly the first N inputs. The downstream projection passes
  /// through, extended by the touched fields so that upstream still
  /// materializes them. Returning `None` from `touched_fields` means that
  /// every field may change: all predicates stay behind and no projection is
  /// forwarded.
  template <class F>
    requires concepts::invokable_r<Option<std::vector<ast::field_path>>, F&,
                                   DescribeCtx&>
  auto field_local(F&& touched_fields) -> Description {
    return pushdown([touched_fields = std::forward<F>(touched_fields)](
                      DescribeCtx& ctx) mutable -> PushdownSpec {
      auto spec = PushdownSpec::stateless(ir::OutputCardinality::exactly_one);
      auto fields = touched_fields(ctx);
      if (not fields) {
        spec.reads_all_fields = true;
        spec.writes_all_fields = true;
        return spec;
      }
      spec.read_fields = *fields;
      spec.written_fields = std::move(*fields);
      return spec;
    });
  }

  /// Declares that the operator forwards events 1:1, in order, and unchanged.
  /// All downstream hints pass through.
  auto transparent() -> Description {
    return pushdown(
      PushdownSpec::stateless(ir::OutputCardinality::exactly_one));
  }

  /// Declares that the operator is invariant to ordering.
  ///
  /// Filters are not propagated upstream.
  auto invariant_order() -> Description {
    auto spec = PushdownSpec::barrier();
    spec.requires_ordered_input = false;
    return pushdown(std::move(spec));
  }

  /// Declares that the operator can always consume unordered upstream input.
  ///
  /// Filters are not propagated upstream.
  auto unordered() -> Description {
    return optimize(
      [](DescribeCtx&, EventOrder, ir::OptimizeFilter filter) -> Optimization {
        return {
          .order = EventOrder::unordered,
          .filter_self = std::move(filter),
        };
      });
  }

private:
  Description desc_;
};

} // namespace _::operator_plugin

using _::operator_plugin::Argument;
using _::operator_plugin::ArgumentStore;
using _::operator_plugin::DescribeCtx;
using _::operator_plugin::Describer;
using _::operator_plugin::Description;
using _::operator_plugin::Empty;
using _::operator_plugin::OperatorArguments;
using _::operator_plugin::OperatorPlugin;
using _::operator_plugin::Optimization;
using _::operator_plugin::Optimizer;
using _::operator_plugin::PushdownSpec;
using _::operator_plugin::Spawn;
using _::operator_plugin::SpawnFn;
using _::operator_plugin::SpawnWith;
using _::operator_plugin::SubOptimize;

/// Removes the operators that only a deployment offers, for a process that
/// does not run one.
auto remove_deployment_only_operators() -> void;

} // namespace tenzir
