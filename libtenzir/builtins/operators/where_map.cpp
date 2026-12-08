//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2021 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/concept/printable/tenzir/json.hpp"
#include "tenzir/config.hpp"
#include "tenzir/nova/array.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/broadcast.hpp"
#include "tenzir/nova/data_array_builder.hpp"
#include "tenzir/nova/eval.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/nova/function_plugin.hpp"
#include "tenzir/nova/lambda.hpp"
#include "tenzir/nova/type_system.hpp"

#include <tenzir/arrow_utils.hpp>
#include <tenzir/async.hpp>
#include <tenzir/compile_ctx.hpp>
#include <tenzir/concept/convertible/to.hpp>
#include <tenzir/concept/parseable/string/char_class.hpp>
#include <tenzir/concept/parseable/tenzir/expression.hpp>
#include <tenzir/concept/parseable/tenzir/pipeline.hpp>
#include <tenzir/concept/parseable/to.hpp>
#include <tenzir/detail/debug_writer.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/error.hpp>
#include <tenzir/expression.hpp>
#include <tenzir/logger.hpp>
#include <tenzir/modules.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/pipeline.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/series_builder.hpp>
#include <tenzir/substitute_ctx.hpp>
#include <tenzir/tql2/ast.hpp>
#include <tenzir/tql2/eval.hpp>
#include <tenzir/tql2/filter.hpp>
#include <tenzir/tql2/plugin.hpp>
#include <tenzir/tql2/set.hpp>
#include <tenzir/try.hpp>
#include <tenzir/type.hpp>

#include <arrow/compute/api.h>
#include <arrow/type.h>
#include <arrow/util/bitmap_writer.h>
#include <caf/actor_from_state.hpp>
#include <caf/expected.hpp>

#include <limits>

namespace tenzir::plugins::where {

namespace {

struct arguments {
  ast::expression field;
  ast::lambda_expr lambda;

  static auto parse(const std::string& name, const std::string& lambda_name,
                    const std::string& lambda_hint,
                    const function_invocation& inv, session ctx)
    -> failure_or<arguments> {
    auto dh = collecting_diagnostic_handler{};
    auto sp = session_provider::make(dh, ctx.reg());
    auto args = arguments{};
    if (argument_parser2::function(name)
          .positional("list", args.field, "list")
          .positional(lambda_name, args.lambda, lambda_hint)
          .parse(inv, sp.as_session())) {
      if (not args.lambda.is_unary()) {
        diagnostic::error("expected unary lambda for `{}`", name)
          .primary(args.lambda)
          .hint("binary lambdas are only supported for `sort(..., cmp=...)`")
          .emit(ctx);
        return failure::promise();
      }
      std::move(dh).forward_to(ctx);
      return args;
    }
    auto diags = std::exchange(dh, {}).collect();
    auto expr = ast::expression{};
    if (version::major < 7
        and argument_parser2::function(name)
              .positional("list", args.field, "list")
              .positional("x", expr, "any")
              .positional("expr", args.lambda.body, "any")
              .parse(inv, sp.as_session())) {
      diagnostic::warning("deprecated; please use a lambda expression instead")
        .primary(expr.get_location().combine(args.lambda.body))
        .hint("instead of `x, y`, provide `x => y`")
        .emit(ctx);
      std::move(dh).forward_to(ctx);
      auto* field = try_as<ast::root_field>(expr);
      if (not field or field->has_question_mark) {
        diagnostic::error("expected identifier").primary(expr).emit(ctx);
        return failure::promise();
      }
      args.lambda.params = {std::move(field->id)};
      return args;
    }
    for (auto& diag : diags) {
      ctx.dh().emit(std::move(diag));
    }
    return failure::promise();
  }
};

auto make_where_function(function_invocation inv, session ctx)
  -> failure_or<function_ptr> {
  TRY(auto args,
      arguments::parse("where", "predicate", "any => bool", inv, ctx));
  return function_use::make(
    [args = std::move(args)](function_plugin::evaluator eval, session ctx) {
      auto field_offset = int64_t{0};
      return map_series(eval(args.field), [&](series field) -> multi_series {
        auto current_field_offset = field_offset;
        field_offset += field.length();
        return match(
          field.type,
          [&](const null_type&) -> series {
            return field;
          },
          [&](const list_type&) -> series {
            const auto lists = check(field.as<list_type>());
            const auto list_values
              = series{lists.type.value_type(), lists.array->values()};
            // We deliberately use a `std::vector<bool>` instead of a
            // `null_bitmap` here: the latter only offers linear-time random
            // access, which would make the element selection below quadratic
            // in the number of list elements per batch.
            auto ids = std::vector<bool>{};
            auto all_true = true;
            auto all_false = true;
            const auto offset_begin = lists.array->value_offset(0);
            const auto offset_end
              = lists.array->value_offset(lists.array->length());
            ids.reserve(offset_end - offset_begin);
            // TODO: Technically, this call to `evaluate` can cause warnings, as
            // lists may contain bogus values in the value array where the list
            // itself is `null`. This is very unlikely to happen in practice,
            // and one proper fix for this would be passing in a null bitmap to
            // the call to evaluate to indicate which rows not to evaluate.
            for (const auto& result :
                 eval(args.lambda, lists, current_field_offset)) {
              match(
                result.type,
                [&](const bool_type&) {
                  const auto pred = check(result.as<bool_type>());
                  if (pred.array->true_count() == pred.length()) {
                    all_false = false;
                    ids.insert(ids.end(), pred.length(), true);
                    return;
                  }
                  all_true = false;
                  if (pred.array->true_count() == 0) {
                    ids.insert(ids.end(), pred.length(), false);
                    return;
                  }
                  all_false = false;
                  for (const auto& elem : *pred.array) {
                    ids.push_back(elem.value_or(false));
                  }
                },
                [&](const null_type&) {
                  all_true = false;
                  ids.insert(ids.end(), result.length(), false);
                },
                [&](const auto&) {
                  diagnostic::warning("expected `bool`, got `{}`",
                                      result.type.kind())
                    .primary(args.lambda.body)
                    .emit(ctx);
                  all_true = false;
                  ids.insert(ids.end(), result.length(), false);
                });
            }
            TENZIR_ASSERT_EQ(offset_end - offset_begin,
                             detail::narrow<int64_t>(ids.size()));
            if (all_true) {
              return field;
            }
            if (all_false) {
              auto builder = series_builder{field.type};
              for (int64_t i = 0; i < lists.length(); ++i) {
                builder.list();
              }
              return builder.finish_assert_one_array();
            }
            auto builder = series_builder{field.type};
            match(list_values.type, [&](const auto&) {
              for (int64_t i = 0; i < lists.length(); ++i) {
                if (lists.array->IsNull(i)) {
                  builder.null();
                  continue;
                }
                auto list_builder = builder.list();
                const auto offset = lists.array->value_offset(i);
                const auto length = lists.array->value_length(i);
                for (auto j = offset; j < offset + length; ++j) {
                  if (not ids[j - offset_begin]) {
                    continue;
                  }
                  if (list_values.array->IsNull(j)) {
                    list_builder.null();
                    continue;
                  }
                  list_builder.data(view_at(*list_values.array, j));
                }
              }
            });
            return builder.finish_assert_one_array();
          },
          [&](const auto&) -> series {
            diagnostic::warning("expected `list`, got `{}`", field.type.kind())
              .primary(args.field)
              .emit(ctx);
            return series::null(null_type{}, field.length());
          });
      });
    });
}

struct where_result_part {
  struct part_slice_info {
    size_t part{};
    size_t slice_start{};
    size_t slice_end{};

    auto size() const -> size_t {
      return slice_end - slice_start;
    }
  };
  std::vector<part_slice_info> slices;
  arrow::Int32Builder offset_builder{tenzir::arrow_memory_pool()};
  arrow::TypedBufferBuilder<bool> null_builder{tenzir::arrow_memory_pool()};
  int64_t null_count = 0;
  int64_t event_count = 0;

  auto physical_size() const -> size_t {
    auto sum = size_t{0};
    for (const auto& slice : slices) {
      sum += slice.size();
    }
    return sum;
  }

  auto add_null() -> void {
    ++event_count;
    ++null_count;
    check(null_builder.Append(false));
    if (offset_builder.length() == 0) {
      check(offset_builder.Append(0));
    }
    check(offset_builder.Append(
      offset_builder.GetValue(offset_builder.length() - 1)));
  }

  auto add_empty() -> void {
    ++event_count;
    check(null_builder.Append(true));
    if (offset_builder.length() == 0) {
      check(offset_builder.Append(0));
    }
    check(offset_builder.Append(
      offset_builder.GetValue(offset_builder.length() - 1)));
  }

  auto add_list(size_t current_part_index, int64_t n) -> void {
    ++event_count;
    check(null_builder.Append(true));
    if (offset_builder.length() == 0) {
      check(offset_builder.Append(0));
    }
    check(offset_builder.Append(
      offset_builder.GetValue(offset_builder.length() - 1) + n));
    if (slices.empty() or current_part_index != slices.back().part) {
      slices.emplace_back(current_part_index, 0, n);
      return;
    }
    slices.back().slice_end += n;
  }
};

auto make_map_function(function_invocation inv, session ctx)
  -> failure_or<function_ptr> {
  TRY(auto args, arguments::parse("map", "function", "any -> any", inv, ctx));
  return function_use::make([args = std::move(args)](
                              function_plugin::evaluator eval, session ctx) {
    auto field_offset = int64_t{0};
    return map_series(eval(args.field), [&](series field) -> multi_series {
      auto current_field_offset = field_offset;
      field_offset += field.length();
      if (field.as<null_type>()) {
        return field;
      }
      auto field_list = field.as<list_type>();
      if (not field_list) {
        diagnostic::warning("expected `list`, but got `{}`", field.type.kind())
          .primary(args.field)
          .emit(ctx);
        return series::null(null_type{}, field.length());
      }
      // Handle all-empty lists. The `eval` call below would return an empty
      // multi-series for it. The list array may be a slice of a larger backing
      // array, so we must use the offsets to determine the actual values range.
      auto const values_start = field_list->array->value_offset(0);
      auto const values_end
        = field_list->array->value_offset(field_list->array->length());
      auto values_length = values_end - values_start;
      if (values_length == 0) {
        /// TODO: theoretically it would be good to return the expected result
        /// type here. However, we have no real way of obtaining it, given that
        /// we dont have a value to run the lambda on. For _some_ cases it would
        /// be possible to statically analyze the type.
        /// As a reasonable stopgap, we simply return a list[null] array.
        const auto t = type{list_type{null_type{}}};
        auto b = series_builder{&t};
        for (auto v : values3(*field_list->array)) {
          if (not v) {
            b.null();
            continue;
          }
          b.list();
        }
        return b.finish_assert_one_array();
      }
      auto ms = eval(args.lambda, *field_list, current_field_offset);
      TENZIR_ASSERT(not ms.parts().empty());
      // If there were no conflicts in the result, we are in the happy case
      // Here we just need to take that slice and re-join it with the offsets
      // from the input.
      const auto n_parts = ms.parts().size();
      if (n_parts == 1) {
        auto& values = ms.parts().front();
        return make_list_series_with_offsets(
          values, rebase_list_array_buffers(*field_list->array));
      }
      // If there is more than one part, we need to rebuild batches by merging
      // the parts that should be part of the same event/list and splitting
      // others.
      //
      // The strategy is:
      // * Iterate all events of the input
      //    * collect the largest possible slices of `ms` and the offsets we
      //      would have in those slices
      //    * Conflicts within a list are detected by keeping track of a
      //      `running_ms_offset` and comparing that against the current
      //      `field_offset`.
      //    * If there is a conflict, we collect slices of multiple parts
      //    * Those slices get merged in the end
      // Every part of the result is made up of one or more slices that need
      // to be merged and an offset builder
      // TODO:
      // * In the spirit of creating the largest possible batches, the
      //   implementation causes null lists and empty lists to be changed to
      //   the type of the next/previous non-empty list. That is not entirely
      //   correct, but seems like an acceptable tradeoff.
      // * we could do the slicing early instead of storing indices to slice by
      // * strictly speaking the entire `result_assembly_info` isn't necessary,
      //   but it greatly reduces confusion.
      auto result_assembly_info = std::vector<where_result_part>{};
      result_assembly_info.reserve(3);
      // Putting this starting info in early, allows us to safely use `back()`
      result_assembly_info.emplace_back();
      auto current_part_index = size_t{0};
      auto current_part_offset = int64_t{0};
      auto running_ms_offset = ms.part(0).length();
      const auto current_part_length = [&]() {
        return ms.part(current_part_index).length();
      };
      const auto advance_current_input_part = [&]() {
        ++current_part_index;
        current_part_offset = 0;
        if (current_part_index < n_parts) {
          running_ms_offset += current_part_length();
        }
      };
      struct list_info_t {
        int64_t event_start_offset;
        int64_t event_list_size;
        int64_t event_end_offset;
      };
      const auto n_events = field_list->length();
      auto consume_remainder = false;
      for (int64_t event_index = 0; event_index < n_events; ++event_index) {
        // A list that is null is not part of the offsets and has no length.
        // We just collect a null in this case, which will be included in the
        // current result part. Its arguable if this differently typed null is
        // correct, but it makes for larger parts.
        if (field_list->array->IsNull(event_index)) {
          result_assembly_info.back().add_null();
          continue;
        }
        const auto event_start_offset
          = field_list->array->value_offset(event_index) - values_start;
        const auto event_list_size
          = static_cast<int64_t>(field_list->array->value_length(event_index));
        const auto event_end_offset = event_start_offset + event_list_size;
        // If the current event is fully covered by the current part
        if (event_list_size == 0) {
          result_assembly_info.back().add_empty();
          continue;
        }
        if (event_end_offset <= running_ms_offset) {
          current_part_offset += event_list_size;
          result_assembly_info.back().add_list(current_part_index,
                                               event_list_size);
          // If the end of the list perfectly aligns with a ms.part boundary
          if (consume_remainder) {
            continue;
          }
          if (event_end_offset == running_ms_offset) {
            // If its the last event, we dont append anything
            if (event_index == n_events - 1) {
              break;
            }
            // This is special handling to consume trailing null/empty lists
            // from the input. It will continue the `event_index` loop appending
            // nulls/empty lists, but not creating any new parts. This
            // effectively merges all trailing null/empty lists into the last
            // part.
            if (running_ms_offset == ms.length()) {
              consume_remainder = true;
              continue;
            }
            // We advance the current part and create a new result part.
            advance_current_input_part();
            // We create a new result part
            result_assembly_info.emplace_back();
          }
          continue;
        }
        // We need to create a new assembly for the merge.
        if (result_assembly_info.back().physical_size() > 0) {
          result_assembly_info.emplace_back();
        } else {
          // It is possible that we were already building a non-physical (all
          // null/empty) part here. In that case, we need to clear the current
          // empty slice.
          if (result_assembly_info.back().slices.size() != 0) {
            TENZIR_ASSERT(result_assembly_info.back().slices.size() == 1);
            TENZIR_ASSERT(result_assembly_info.back().slices.front().size()
                          == 0);
            result_assembly_info.back().slices.clear();
          }
        }
        // Build up the merging part.
        auto& merging_part = result_assembly_info.back();
        merging_part.event_count += 1;
        // Because we only resolve conflicts with a single element, we know that
        // there is only two offsets for this: 0 and the sizeof the list.
        // We write the first (0) offset only conditionally, because there may
        // already be an empty list stored in it.
        if (merging_part.offset_builder.length() == 0) {
          check(merging_part.offset_builder.Append(0));
        }
        check(merging_part.offset_builder.Append(event_list_size));
        // Additionally, we know that it will not be null, because otherwise we
        // wouldn't have reached this point.
        check(merging_part.null_builder.Append(true));
        // Now we collect parts of ms until we have enough elements for this event
        auto remaining_length = event_list_size;
        do {
          const auto take_from_current = std::min(
            remaining_length, current_part_length() - current_part_offset);
          remaining_length -= take_from_current;
          TENZIR_ASSERT(take_from_current > 0);
          merging_part.slices.emplace_back(
            current_part_index, current_part_offset,
            current_part_offset + take_from_current);
          current_part_offset += take_from_current;
          TENZIR_ASSERT(current_part_offset <= current_part_length());
          if (current_part_offset == current_part_length()) {
            advance_current_input_part();
          }
        } while (remaining_length != 0);
        TENZIR_ASSERT(remaining_length == 0);
      }
      TENZIR_ASSERT(running_ms_offset == ms.length());
      // Finally, we assemble the result from the info we built
      auto result = std::vector<series>{};
      result.reserve(result_assembly_info.size());
      auto to_merge = multi_series{};
      for (auto& p : result_assembly_info) {
        TENZIR_ASSERT(p.null_builder.length() == p.event_count);
        TENZIR_ASSERT(p.null_builder.length() > 0);
        TENZIR_ASSERT(p.offset_builder.length() != 1);
        to_merge.clear();
        for (auto& [idx, start, end] : p.slices) {
          to_merge.append(ms.part(idx).slice(start, end));
        }
        auto [merged_series, merge_status, conflicts] = to_merge.to_series(
          multi_series::to_series_strategy::take_largest_from_start_null_rest);
        TENZIR_ASSERT(merge_status
                      != multi_series::to_series_result::status::fail);
        auto offsets = check(p.offset_builder.Finish());
        auto validity = check(p.null_builder.FinishWithLength(p.event_count));
        result.emplace_back(list_type{merged_series.type},
                            check(arrow::ListArray::FromArrays(
                              *offsets, *merged_series.array,
                              arrow_memory_pool(), std::move(validity),
                              p.null_count)));
        if (merge_status != multi_series::to_series_result::status::ok) {
          /// This produces prettier error messages for the common case
          auto kinds = std::set<type_kind>{};
          for (const auto& c : conflicts) {
            kinds.insert(c.kind());
          }
          auto primary = std::string{};
          auto note = std::string{};
          if (kinds.size() == 1) {
            primary = fmt::format("`{}` are incompatible",
                                  fmt::join(conflicts, "`, `"));
            note = fmt::format("all entries that are not compatible with `{}` "
                               "will be "
                               "`null`",
                               merged_series.type);
          } else {
            primary
              = fmt::format("`{}` are incompatible", fmt::join(kinds, "`, `"));
            note = fmt::format("all entries that are not compatible with `{}` "
                               "will be "
                               "`null`",
                               merged_series.type.kind());
          }
          diagnostic::warning(
            "lambda must evaluate to compatible types within the same list")
            .primary(args.lambda.body, primary)
            .note(note)
            .emit(ctx);
        }
      }
      return multi_series{std::move(result)};
    });
  });
}

class Where final : public Operator<table_slice, table_slice> {
public:
  explicit Where(ast::expression expr) : expr_{std::move(expr)} {
  }

  auto process(table_slice input, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    auto output = filter2(input, expr_, ctx, false);
    if (output.rows() > 0) {
      co_await push(std::move(output));
    }
  }

  friend auto inspect(auto& f, Where& x) -> bool {
    return f.apply(x.expr_);
  }

private:
  ast::expression expr_;
};

struct WhereArgs {
  location keyword;
  ast::expression predicate;
};

auto describe_where() -> Description {
  auto d = Describer<WhereArgs>{};
  d.name("where");
  d.operator_location(&WhereArgs::keyword);
  d.positional("predicate", &WhereArgs::predicate, "bool");
  return d.only_arguments();
}

using WhereArguments = OperatorArguments<WhereArgs, describe_where>;

/// Runtime operator for `where` on `nova::Events`: evaluates the predicate
/// against the input's active rows and keeps the rows where it is `true`.
/// Rows are never physically filtered out; only the mask narrows, so the
/// record array is passed through untouched.
class WhereEvents final : public Operator<nova::Events, nova::Events> {
public:
  explicit WhereEvents(ast::expression expr)
    : expr_location_{expr.get_location()}, expr_{std::move(expr)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    auto evaluator = co_await nova::Evaluator::make(std::move(expr_), ctx);
    if (not evaluator) {
      co_return;
    }
    evaluator_.emplace(std::move(*evaluator));
  }

  auto process(nova::Events input, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    TENZIR_ASSERT(evaluator_);
    auto result = evaluator_->eval(input, nova::EvalCtx{ctx.dh()});
    // Resolves both the uniformly-boolean and the mixed-type case: the
    // returned mask marks the rows that actually are `bool`.
    auto predicate = result.get_alternative<nova::Bool>();
    auto present = predicate ? input.mask & predicate->present
                             : nova::storage::BitMap{input.length(), false};
    // A `null` predicate filters the row out without warning: `null` is an
    // absent value, not a type error.
    auto null_predicate = result.get_alternative<nova::Null>();
    auto null_present = null_predicate
                          ? input.mask & null_predicate->present
                          : nova::storage::BitMap{input.length(), false};
    if (input.mask.and_not(present).and_not(null_present).any()) {
      diagnostic::warning("expected `bool`")
        .primary(expr_location_)
        .emit(ctx.dh());
    }
    if (not predicate) {
      co_return;
    }
    static_assert(nova::Type<nova::Bool>::PhysicalStorage::size == 1,
                  "implementation assumes bool is bitmap");
    auto kept = std::move(present)
                & as<nova::storage::BitMap>(predicate->data.storage());
    if (not kept.any()) {
      co_return;
    }
    input.mask = std::move(kept);
    co_await push(std::move(input));
  }

  friend auto inspect(auto& f, WhereEvents& x) -> bool {
    return f.object(x).fields(f.field("expr_location", x.expr_location_),
                              f.field("expr", x.expr_));
  }

private:
  location expr_location_;
  ast::expression expr_;
  Option<nova::Evaluator> evaluator_;
};

// TODO: Don't want to write this fully ourselves.
class where_ir final : public ir::Operator {
public:
  where_ir() = default;

  explicit where_ir(WhereArguments args) : args_{std::move(args)} {
  }

  auto name() const -> std::string override {
    return "where_ir";
  }

  auto main_location() const -> location override {
    // The predicate, which is what the user wrote even for a `where` that the
    // optimizer materialized without a keyword. A predicate that a package
    // operator took as an argument lies in the caller's source, though, where
    // it would be looked up under the callee's call site, so the keyword
    // stands in for it there.
    auto const keyword = args_.main_location();
    auto const predicate = args_.positional_expression(0)
                             .map([](const ast::expression& expr) {
                               return expr.get_location();
                             })
                             .value_or(location::unknown);
    if (not keyword or keyword.same_origin(predicate)) {
      return predicate;
    }
    return keyword;
  }

  auto substitute(substitute_ctx ctx, bool instantiate)
    -> failure_or<void> override {
    return args_.substitute(ctx, instantiate);
  }

  auto spawn(element_type_tag input, registry const&) const
    -> AnyOperator override {
    if (input.is<nova::Events>()) {
      return WhereEvents{args_.get().predicate}.with_name("where");
    }
    TENZIR_ASSERT(input.is<table_slice>());
    return Where{args_.get().predicate}.with_name("where");
  }

  auto infer_type(element_type_tag input, base_ctx ctx) const
    -> failure_or<element_type_tag> override {
    if (input.is<nova::Events>()) {
      return tag_v<nova::Events>;
    }
    if (input.is_not<table_slice>()) {
      // TODO: Do not duplicate these messages across the codebase.
      diagnostic::error("operator expects events")
        .primary(args_.main_location())
        .emit(ctx);
      return failure::promise();
    }
    return tag_v<table_slice>;
  }

  auto optimize(ir::OptimizeRequest req,
                const ir::OptimizeCtx& octx) && -> ir::OptimizeResult override {
    // TODO: Shall we avoid optimizing if it doesn't make sense?
    // The predicate joins the front of the filter chain, so a limit still
    // counts events after the whole chain and passes unchanged. The projection
    // must cover what the predicate references.
    auto predicate = args_.get().predicate;
    ir::add_refs_to_projection(req.projection, predicate);
    // `where a and b` keeps the same events as `where a | where b`, so the
    // operands join the chain separately and upstream operators can move each
    // of them on its own, see `split_conjunction`.
    auto conjuncts = ir::split_conjunction(std::move(predicate));
    req.filter.insert_range(
      req.filter.begin(), conjuncts | std::views::as_rvalue
                            | std::views::transform([&](ast::expression expr) {
                                return ir::FilterClause::make(std::move(expr),
                                                              octx.reg);
                              }));
    return {
      .filter = std::move(req.filter),
      .order = req.order,
      .replacement = {},
      .limit = req.limit,
      .projection = std::move(req.projection),
    };
  }

  auto max_parallelism() const -> size_t override {
    return std::numeric_limits<size_t>::max();
  }

  auto query_stage(ir::OptimizeCtx const&) const
    -> Option<ir::QueryStage> override {
    return ir::QueryStage{ir::QueryStage::Filter{
      args_.get().predicate,
    }};
  }

  friend auto inspect(auto& f, where_ir& x) -> bool {
    return f.apply(x.args_);
  }

private:
  WhereArguments args_;
};

TENZIR_REGISTER_PLUGIN(inspection_plugin<ir::Operator, where_ir>)

namespace {

struct ListWhereArgs {
  nova::ValueArgument list;
  nova::LambdaArgument predicate;
};

class ListWhereFunction final {
public:
  static auto eval(ListWhereArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    using namespace nova;
    auto const& present = frame.mask();
    auto list = args.list.data.get_alternative<List>();
    auto null = args.list.data.get_alternative<Null>();
    auto active = list ? list->present & present
                       : storage::BitMap{present.length(), false};
    auto invalid = present.and_not(active);
    if (null) {
      invalid = std::move(invalid).and_not(null->present);
    }
    if (invalid.any()) {
      diagnostic::warning("expected `list`, got a different type")
        .primary(args.list.source)
        .emit(frame);
    }
    if (not list or not active.any()) {
      return frame.null();
    }
    auto evaluated = frame.eval_elements(args.predicate, *list);
    auto const& elements = evaluated.list;
    auto const& predicates = evaluated.results;
    auto selected
      = broadcast_mask(std::span{elements.spans().begin(),
                                 static_cast<std::size_t>(elements.length())},
                       active, predicates.length());
    auto boolean = predicates.get_alternative<Bool>();
    auto null_predicate = predicates.get_alternative<Null>();
    auto boolean_present = boolean
                             ? boolean->present
                             : storage::BitMap{predicates.length(), false};
    auto null_present = null_predicate
                          ? null_predicate->present
                          : storage::BitMap{predicates.length(), false};
    if (selected.and_not(boolean_present).and_not(null_present).any()) {
      diagnostic::warning("expected `bool`")
        .primary(args.predicate.body())
        .emit(frame);
    }
    auto kept = boolean ? selected & boolean_present
                            & as<storage::BitMap>(boolean->data.storage())
                        : storage::BitMap{predicates.length(), false};
    auto builder = ArrayBuilder<List>{};
    for (auto i = storage::Index{0}; i < frame.length(); ++i) {
      if (not active.get(i)) {
        builder.skip();
        continue;
      }
      auto result = builder.list();
      auto const& span = elements.spans()[i];
      for (auto j = span.begin; j < span.end; ++j) {
        if (kept.get(j)) {
          append_row(result, elements.values().get(j));
        }
      }
    }
    return Array<Data>{builder.finish()}.null_where(present.and_not(active));
  }
};

} // namespace

class where_plugin final : public virtual function_plugin,
                           public virtual nova::FunctionPlugin,
                           public virtual operator_compiler_plugin {
public:
  auto name() const -> std::string override {
    return "where";
  }

  auto compile(ast::invocation inv, compile_ctx ctx) const
    -> failure_or<ir::CompileResult> override {
    TRY(auto args, WhereArguments::parse(std::move(inv), ctx));
    return where_ir{std::move(args)};
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<ListWhereArgs, ListWhereFunction>{};
    d.positional("list", &ListWhereArgs::list, "list");
    d.positional("predicate", &ListWhereArgs::predicate, "any => bool");
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    return make_where_function(std::move(inv), ctx);
  }
};

namespace {

struct MapArgs {
  nova::ValueArgument list;
  nova::LambdaArgument lambda;
};

class MapFunction final {
public:
  static auto eval(MapArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    using namespace nova;
    auto const& present = frame.mask();
    auto const& subject = args.list;
    auto list = subject.data.get_alternative<List>();
    auto null = subject.data.get_alternative<Null>();
    auto active = list ? list->present & present
                       : storage::BitMap{present.length(), false};
    auto invalid = present.and_not(active);
    if (null) {
      invalid = std::move(invalid).and_not(null->present);
    }
    if (invalid.any()) {
      diagnostic::warning("expected `list`, got a different type")
        .primary(subject.source)
        .emit(frame);
    }
    if (not list or not active.any()) {
      return frame.null();
    }
    // The frame expands the mask and the captures to the element rows,
    // applies the lambda, and hands back the flattened results with the spans
    // that re-nest them without a copy.
    auto evaluated = frame.eval_elements(args.lambda, *list);
    auto mapped = Array<Data>{
      Array<List>{evaluated.list.spans(), std::move(evaluated.results)}};
    // Rows that were not mapped (a null or non-list subject) become nulls.
    return std::move(mapped).null_where(present.and_not(active));
  }
};

} // namespace

class map_plugin final : public nova::FunctionPlugin {
public:
  auto name() const -> std::string override {
    return "map";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<MapArgs, MapFunction>{};
    d.positional("list", &MapArgs::list, "list");
    d.positional("function", &MapArgs::lambda, "any -> any");
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    return make_map_function(std::move(inv), ctx);
  }
};

} // namespace
} // namespace tenzir::plugins::where

TENZIR_REGISTER_PLUGIN(tenzir::plugins::where::where_plugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::where::map_plugin)
