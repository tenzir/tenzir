# TQL operators

Implementing TQL operator plugins in Tenzir.

Use the executor API in [executor.md](./executor.md) for operator
implementations.

## Plugin declaration

Use `OperatorPlugin` and `Describer` to register operators:

```cpp
struct Args {
  located<uint64_t> capacity = {};
  Option<located<std::string>> policy;
};

class plugin final : public virtual OperatorPlugin {
public:
  auto describe() const -> Description override {
    auto d = Describer<Args, Impl>{};
    auto cap = d.positional("capacity", &Args::capacity);
    d.validate([cap](DescribeCtx& ctx) -> Empty {
      TRY(auto c, ctx.get(cap));
      if (c.inner == 0) {
        diagnostic::error("capacity must be greater than zero")
          .primary(c.source).emit(ctx);
      }
      return {};
    });
    return d.without_optimize();
  }
};
```

Use `located<T>` when diagnostics need the source location. Use
`Option<located<T>>` for optional named arguments.

`DescribeCtx::get()` returns an empty option when the caller omitted an
argument or when the argument is not yet resolved (for example, inside an
uninstantiated `each` subpipeline), even if the target `Args` member has a
default initializer. Apply defaults explicitly in validation callbacks.

Declare pushdown semantics with `d.pushdown(...)` (taking a `PushdownSpec` or a
`DescribeCtx& -> PushdownSpec` callback) or one of the presets built on it:

- `PushdownSpec` defaults fail-closed (`FilterBarrier::opaque`,
  `reads_all_fields = true`, `requires_ordered_input = true`, no limit
  forwarded):
  - `traits`: `ir::PushdownTraits` (`OutputCardinality`, `FilterBarrier`,
    `preserves_prefix`).
  - `read_fields` / `read_exprs` / `reads_all_fields`: input fields and
    expressions read by the operator (extended into upstream projection;
    `reads_all_fields = true` clears projection to `None`).
  - `written_fields`: fields modified in place whose prior values may still
    matter (blocks overlapping filters without stripping them from upstream
    projection or populating `Optimization::produced`).
  - `produced_fields`: fields newly created/overwritten (blocks overlapping
    filters, strips descendants from upstream projection while retaining nested
    parents, and populates `Optimization::produced`).
  - `writes_all_fields`: keeps all downstream filters behind the operator while
    still deriving limits via `ir::keep_all`.
  - `requires_ordered_input`: forces upstream `EventOrder::ordered` when true
    (distinct from `traits.preserves_prefix`, which governs limit forwarding).
- Factories: `PushdownSpec::barrier()` (fail-closed; set
  `.requires_ordered_input = false` to forward `req.order`) and
  `PushdownSpec::stateless(ir::OutputCardinality, bool preserves_prefix = true)`
  (sets `FilterBarrier::none`, `reads_all_fields = false`,
  `requires_ordered_input = false` — callers must declare every input field read
  via `read_fields`, `read_exprs`, or `reads_all_fields = true`).
- Unresolved arguments: distinguish omitted from unresolved via
  `ctx.get_location(arg)` vs. `ctx.get(arg)` and return `PushdownSpec::barrier()`
  when a supplied argument (such as a dynamic target field inside `each`) cannot
  be resolved yet.
- Presets: `d.without_optimize()` (full barrier), `d.invariant_order()`
  (barrier that forwards `req.order`), `d.unordered()` (barrier that requests
  `EventOrder::unordered`), `d.transparent()` (1:1 pass-through),
  `d.field_local(touched_fields)` (1:1, reads/writes returned fields; `None`
  blocks filters and projection while forwarding limits without kept filters),
  `d.invariant_filter()` (pushes filters, requires ordered input, no limit or
  projection), `d.invariant_order_filter()` (pushes filters, forwards order, no
  limit or projection). Unlike `pushdown::add_pushdown(d, ...)` (which lets
  sources absorb downstream query stages), `d.pushdown(...)` governs what
  optimization hints pass through an intermediate operator.

Declare only consumed runtime inputs; bind separately from rewrite policy:

```cpp
// <tenzir/operator/optimization.hpp>
struct Args {
  OptimizationArgs<opt::Filter, opt::Limit, opt::Projection> optimization;
};
d.optimization(&Args::optimization);
return d.without_optimize();
```

- Access `args.optimization.filter`, `.limit`, `.projection`, or `.order`.
  Order-only: `OptimizationArgs<opt::Order>`. Rewrite-only: no bundle.
- Binding enables no propagation. Keep user arguments outside the bundle.
- Runtime `opt::Filter` (and internal `ConsumedOptimization`) holds raw
  `std::vector<ast::expression>`, whereas optimizer-internal `ir::OptimizeFilter`
  holds `ir::FilterClause` (pairing each expression with its cached
  `ir::ExprProps`).
- Filters: enforce every accepted predicate in order; push exact translations,
  evaluate the rest with `filter2`. The approximations that the pushdown IR
  names count as exact: case-insensitive matching, `match_regex`, and `ip`
  literals compared against string columns (see `database-operators.md`).
- Limits: require filter binding; count after filtering. Push into SQL only
  with the entire chain. Track progress separately from immutable arguments.
- Projections: `None` means all fields; empty means none. Retain filter and
  computation dependencies.

Examples: `from_clickhouse`, `export`. Document supported modes, pushed/local
predicates, and `--dump-opt-ir` verification in the source's `## Optimizations`
reference section, between arguments and examples.

Use `d.spawner(...)` only when validation or instantiation depends on the input
type.

## Bespoke IR operators

An operator that customizes planning or optimization beyond what a
`Description` expresses implements `ir::Operator` itself. Parse its arguments
with `OperatorArguments` instead of `argument_parser2`:

```cpp
auto describe_my_op() -> Description {
  auto d = Describer<Args>{};
  d.name("my_op");
  d.operator_location(&Args::keyword);
  d.positional("capacity", &Args::capacity);
  d.pipeline(SubOptimize::off);
  d.inline_pipeline();
  return d.only_arguments();
}

using MyArguments = OperatorArguments<Args, describe_my_op>;
```

Hold `MyArguments` as the operator's state, forward `substitute()` to it, and
call `get()` for the typed arguments. Arguments that are constants only resolve
during substitution, so `infer_type()` may only use the operator location, the
subpipeline via `pipe()`, and arguments declared as `ast::expression`.

Declare the subpipeline without a member pointer and read it through `pipe()`
or `take_pipe()`. Materializing it into `Args` deep-copies the subpipeline on
every `get()`, which is quadratic in the nesting depth. Call
`d.inline_pipeline()` when the subpipeline is part of the enclosing pipeline
instead of being bound at runtime.

In bespoke `optimize()` overrides:

- Guard unresolved arguments first: check `args_.is_resolved()` and fall back
  to the default barrier (`std::move(*this).ir::Operator::optimize(...)`) when
  an argument is unresolved (such as inside `each`).
- Declare stream semantics via `ir::PushdownTraits` (`OutputCardinality`,
  `FilterBarrier`, `preserves_prefix`; defaults fail-closed, or use
  `PushdownTraits::one_to_one(...)` / `PushdownTraits::stateless(...)`) and
  partition `req.filter` through `ir::partition_filter`,
  `ir::partition_filter_by_substitution`, or `ir::keep_all`. Do not hand-roll
  filter-splitting loops.
- Treat each `ir::FilterClause` as logically immutable: read `clause.expr()`
  and cached `clause.props()` without mutating `*clause.expr().kind`, return
  `FilterRewrite::{keep,pass_through,rewritten}` from rewrite callbacks, and
  construct new clauses with `ir::FilterClause::make(...)` or extract the raw
  AST with `std::move(clause).take_expr()` when persisting filters into IR
  fields.

## Reader auto-detection

When you add a parser, account for `read_auto` in the same change. If the format
can be identified reliably, add automatic detection and integration tests under
`test/tests/operators/read_auto`. Include incremental-input coverage when
applicable. Otherwise, explain in the change description why automatic
detection is unsafe.

## Seekable readers

To read directly from a seekable file instead of a byte stream, add an
`Operator<FileHandle, nova::Events>` (`<tenzir/file_handle.hpp>`) to the
reader's `Describer` implementations; see `ReadParquetFile` in
`read_parquet.cpp`.

## Diagnostics

If diagnostics need the operator location, store it in `Args` and register it:

```cpp
d.operator_location(&Args::operator_location);
```

Prefer adding a primary location over rewriting diagnostic messages to mention
the operator.

## Secret resolution

Take arguments that may hold secrets as `StartupArgument<T>`, such as
`StartupArgument<nova::Secret>`, and evaluate them in `start`:

```cpp
auto url = co_await args_.url.evaluate_string(ctx, "url");
```
