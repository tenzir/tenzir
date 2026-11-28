# TQL Functions

Implementing TQL functions in Tenzir.

## Function Plugin Structure

```cpp
class my_function : public virtual function_plugin {
  auto name() const -> std::string override {
    return "my_function";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto volatility() const -> Volatility override {
    return Volatility::immutable;
  }

  auto fallibility() const -> Fallibility override {
    return Fallibility::warns;
  }

  auto cost() const -> Cost override {
    return Cost::cheap;
  }

  auto make_function(invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    // Parse arguments and return function
  }
};

TENZIR_REGISTER_PLUGIN(my_function)
```

Optimizer metadata overrides (`<tenzir/tql2/function_properties.hpp>`):

- `volatility() -> Volatility`: `immutable` (pure function of arguments),
  `stable` (external state or wall-clock time such as `now`, `file_contents`,
  `secret`), or `volatile_` (varies per call such as `random`, `uuid`,
  `encrypt_hpke`). Defaults via `is_deterministic()` (`immutable` /
  `volatile_`).
- `fallibility() -> Fallibility`: per-row runtime fallibility assuming valid
  call instantiation — `total` (no errors or warnings), `warns` (warnings only,
  never fails TQL), or `fails` (may fail TQL; conservative default).
- `cost() -> Cost`: `cheap` (O(1) scalar work, duplicable once) or `expensive`
  (parsers, regex, allocations, never duplicated; do not return `Cost::plain`).
  Defaults via `is_cheap()` (`cheap` / `expensive`).

## Argument Parsing

Use `argument_parser2::function()`:

```cpp
auto make_function(invocation inv, session ctx) const
  -> failure_or<function_ptr> override {
  auto expr = ast::expression{};
  auto opt = std::optional<located<int64_t>>{};
  TRY(argument_parser2::function(name())
        .positional("x", expr, "any")
        .named("limit", opt)
        .parse(inv, ctx));
  // Return function_use
}
```

## Function Implementation

Return `function_use::make()` with a lambda:

```cpp
return function_use::make([expr = std::move(expr)](
                            evaluator eval, session ctx) -> multi_series {
  const auto evaluated = eval(expr);
  return map_series(evaluated, [&](series arg) {
    return match(
      *arg.array,
      [&](const arrow::StringArray& array) -> series {
        auto b = string_type::make_arrow_builder(arrow_memory_pool());
        for (auto row : values3(array)) {
          if (not row) {
            check(b->AppendNull());
            continue;
          }
          check(b->Append(process(*row)));
        }
        return series{string_type{}, finish(*b)};
      },
      [&](const auto&) {
        diagnostic::warning("expected `string`, but got `{}`", arg.type.kind())
          .primary(expr)
          .emit(ctx);
        return series::null(null_type{}, arg.length());
      });
  });
});
```

## Key Points

- Use `map_series` with `match` on the array to handle different types
- Iterate values with `values3(array)` free function (see [data-access.md](./data-access.md))
- Handle nulls explicitly with `if (not row) { check(b->AppendNull()); continue; }`
- Build output using Arrow builders with `check()`
- Return `series{type, finish(builder)}`
