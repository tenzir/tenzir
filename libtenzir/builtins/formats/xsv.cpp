//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/arrow_table_slice.hpp"
#include "tenzir/arrow_utils.hpp"
#include "tenzir/async.hpp"
#include "tenzir/async/pusher.hpp"
#include "tenzir/async/task.hpp"
#include "tenzir/config.hpp"
#include "tenzir/detail/base64.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/detail/string_literal.hpp"
#include "tenzir/detail/to_xsv_sep.hpp"
#include "tenzir/metered_push.hpp"
#include "tenzir/modules.hpp"
#include "tenzir/multi_series_builder.hpp"
#include "tenzir/multi_series_builder_argument_parser.hpp"
#include "tenzir/nova/array.hpp"
#include "tenzir/nova/array_builder.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/event_builder.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/nova/function_plugin.hpp"
#include "tenzir/nova/materialize.hpp"
#include "tenzir/nova/type_system.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/read_detection.hpp"
#include "tenzir/tql2/eval.hpp"
#include "tenzir/tql2/plugin.hpp"
#include "tenzir/tql2/plugin_api.hpp"
#include "tenzir/unicode.hpp"
#include "tenzir/view.hpp"
#include "tenzir/view3.hpp"

#include <arrow/record_batch.h>
#include <caf/error.hpp>
#include <fmt/core.h>

#include <algorithm>
#include <string_view>

namespace tenzir::plugins::xsv {
namespace {

struct xsv_printer_options {
  located<std::string> field_separator = {};
  located<std::string> list_separator = {};
  located<std::string> null_value = {};
  bool no_header = {};

  auto add(argument_parser2& parser) -> void {
    if (field_separator.inner.empty()) {
      /// XSV case, nothing is set
      parser.named("field_separator", field_separator);
      parser.named("list_separator", list_separator);
      parser.named("null_value", null_value);
    } else {
      /// Configured case
      TENZIR_ASSERT(not list_separator.inner.empty());
      parser.named_optional("list_separator", list_separator);
      parser.named_optional("null_value", null_value);
    }
    if (not no_header) {
      parser.named("no_header", no_header);
    }
  }

  auto validate(diagnostic_handler& dh) -> failure_or<void> {
    TRY(check_no_substrings(dh, {{"field_separator", field_separator},
                                 {"list_separator", list_separator},
                                 {"null_value", null_value}}));
    TRY(check_non_empty("field_separator", field_separator, dh));
    TRY(check_non_empty("list_separator", list_separator, dh));
    return {};
  }

  friend auto inspect(auto& f, xsv_printer_options& x) -> bool {
    return f.object(x).fields(f.field("field_separator", x.field_separator),
                              f.field("field_separator", x.list_separator),
                              f.field("null_value", x.null_value),
                              f.field("no_header", x.no_header));
  }
};

struct xsv_parser_options {
  std::string name = {};
  std::string field_separator = {};
  std::string list_separator = {};
  std::string null_value = {};
  std::string quotes = "\"\'";
  bool auto_expand = {};
  bool auto_fill = {};
  bool allow_comments = {};
  Option<std::vector<std::string>> header = None{};
  multi_series_builder::options builder_options = {};

  friend auto inspect(auto& f, xsv_parser_options& x) -> bool {
    return f.object(x).fields(
      f.field("name", x.name), f.field("field_separator", x.field_separator),
      f.field("list_separator", x.list_separator),
      f.field("null_value", x.null_value), f.field("quotes", x.quotes),
      f.field("auto_expand", x.auto_expand), f.field("auto_fill", x.auto_fill),
      f.field("allow_comments", x.allow_comments), f.field("header", x.header),
      f.field("builder_options", x.builder_options));
  }
};

/// How to treat a field name that occurs more than once in a header.
enum class duplicate_fields {
  /// Warn, for headers that come from the data.
  warn,
  /// Fail, for headers that are known statically.
  reject,
};

auto check_duplicate_fields(std::vector<std::string> fields, location loc,
                            duplicate_fields duplicates, diagnostic_handler& dh)
  -> failure_or<void> {
  std::ranges::sort(fields);
  auto found = false;
  for (auto it = std::ranges::adjacent_find(fields); it != fields.end();
       it = std::ranges::adjacent_find(std::next(it), fields.end())) {
    found = true;
    diagnostic::builder(duplicates == duplicate_fields::reject
                          ? severity::error
                          : severity::warning,
                        "duplicate field name `{}` in header", *it)
      .primary(loc)
      .emit(dh);
  }
  if (found and duplicates == duplicate_fields::reject) {
    return failure::promise();
  }
  return {};
}

auto warn_on_duplicate_fields(std::vector<std::string> fields, location loc,
                              diagnostic_handler& dh) -> void {
  (void)check_duplicate_fields(std::move(fields), loc, duplicate_fields::warn,
                               dh);
}

auto parse_header(std::string_view line, location loc,
                  const xsv_parser_options& args,
                  const detail::quoting_escaping_policy& quoting,
                  diagnostic_handler& dh,
                  duplicate_fields duplicates = duplicate_fields::warn)
  -> failure_or<std::vector<std::string>> {
  auto fields = std::vector<std::string>{};
  auto field_text = std::string_view{};
  while (auto split = quoting.split_at_unquoted(line, args.field_separator)) {
    std::tie(field_text, line) = *split;
    fields.emplace_back(quoting.unquote_unescape(field_text));
  }
  fields.emplace_back(quoting.unquote_unescape(line));
  if (fields.empty() and not args.auto_expand) {
    diagnostic::error("failed to parse header").primary(loc).emit(dh);
    return failure::promise();
  }
  TRY(check_duplicate_fields(fields, loc, duplicates, dh));
  return fields;
}

/// Converts the constant value of the `header` argument, located at `loc`.
auto header_from_data(data& header_data, location loc,
                      const xsv_parser_options& opts,
                      const detail::quoting_escaping_policy& quoting_options,
                      diagnostic_handler& dh,
                      duplicate_fields duplicates = duplicate_fields::warn)
  -> failure_or<std::vector<std::string>> {
  using ret_t = failure_or<std::vector<std::string>>;
  return match(
    header_data,
    [&](const std::string& s) -> ret_t {
      return parse_header(s, loc, opts, quoting_options, dh, duplicates);
    },
    [&](list& l) -> ret_t {
      if (l.empty() and not opts.auto_expand) {
        diagnostic::error("`header` list is empty").primary(loc).emit(dh);
        return failure::promise();
      }
      auto fields = std::vector<std::string>{};
      fields.reserve(l.size());
      for (auto& v : l) {
        const auto good = match(
          v,
          [&fields](std::string& s) {
            fields.push_back(std::move(s));
            return true;
          },
          [&](auto& v) {
            auto t = type::infer(v);
            diagnostic::error("expected `list<string>`, but got `{}` in list",
                              t ? t->kind() : type_kind{})
              .primary(loc)
              .emit(dh);
            return false;
          });
        if (not good) {
          return failure::promise();
        }
      }
      TRY(check_duplicate_fields(fields, loc, duplicates, dh));
      return fields;
    },
    [&](const auto&) -> ret_t {
      const auto t = type::infer(header_data);
      diagnostic::error("`header` must be a `string` or `list<string>`")
        .primary(loc, "got `{}`", t ? t->kind() : type_kind{})
        .emit(dh);
      return failure::promise();
    });
}

auto extract_header(ast::expression& header_expr,
                    const xsv_parser_options& opts,
                    const detail::quoting_escaping_policy& quoting_options,
                    session ctx) -> failure_or<std::vector<std::string>> {
  TRY(auto header_data, const_eval(header_expr, ctx));
  return header_from_data(header_data.inner, header_expr.get_location(), opts,
                          quoting_options, ctx);
}

/// Checks that the separators, the null value, and the quote characters of an
/// XSV parser do not conflict.
auto validate_xsv_parser_separators(
  const Option<located<std::string>>& field_separator,
  const Option<located<std::string>>& list_separator,
  const Option<located<std::string>>& null_value,
  const Option<located<std::string>>& quotes, diagnostic_handler& dh)
  -> failure_or<void> {
  constexpr static auto npos = std::string::npos;
  constexpr static auto overlap = [](const Option<located<std::string>>& lhs,
                                     const Option<located<std::string>>& rhs) {
    return not lhs->inner.empty() and not rhs->inner.empty()
           and (lhs->inner.find(rhs->inner) != npos
                or rhs->inner.find(lhs->inner) != npos);
  };
  if (list_separator and overlap(field_separator, list_separator)) {
    diagnostic::error("`field_sep` and `list_sep` must not overlap")
      .note("field_sep=`{}`, list_sep=`{}`", field_separator->inner,
            list_separator->inner)
      .primary(field_separator->source)
      .primary(list_separator->source)
      .emit(dh);
    return failure::promise();
  }
  if (overlap(field_separator, null_value)) {
    diagnostic::error("`field_sep` and `null_value` must not overlap")
      .note("field_sep=`{}`, null_value=`{}`", field_separator->inner,
            null_value->inner)
      .primary(field_separator->source)
      .primary(null_value->source)
      .emit(dh);
    return failure::promise();
  }
  if (list_separator and overlap(list_separator, null_value)) {
    diagnostic::error("`list_sep` and `null_value` must not overlap")
      .note("list_sep=`{}`, null_value=`{}`", list_separator->inner,
            null_value->inner)
      .primary(null_value->source)
      .primary(list_separator->source)
      .emit(dh);
    return failure::promise();
  }
  for (const auto q : quotes->inner) {
    if (field_separator->inner.find(q) != npos) {
      diagnostic::error("quote character `{}`conflicts with "
                        "`field_sep=\"{}\"`",
                        q, field_separator->inner)
        .primary(quotes->source)
        .primary(null_value->source)
        .emit(dh);
      return failure::promise();
    }
    if (list_separator and list_separator->inner.find(q) != npos) {
      diagnostic::error("quote character `{}` conflicts with "
                        "`list_sep=\"{}\"`",
                        q, list_separator->inner)
        .primary(quotes->source)
        .primary(list_separator->source)
        .emit(dh);
      return failure::promise();
    }
    if (null_value->inner.find(q) != npos) {
      diagnostic::error("quote character `{}` conflicts with "
                        "`null_value=\"{}\"`",
                        q, null_value->inner)
        .primary(quotes->source)
        .primary(null_value->source)
        .emit(dh);
      return failure::promise();
    }
  }
  return {};
}

struct xsv_common_parser_options_parser : multi_series_builder_argument_parser {
  xsv_common_parser_options_parser(std::string name,
                                   std::string field_sep_default,
                                   std::string list_sep_default,
                                   std::string null_value_default)
    : name_{std::move(name)},
      field_separator_{
        located{std::string{field_sep_default}, location::unknown}},
      list_separator_{
        located{std::string{list_sep_default}, location::unknown}},
      null_value_{located{std::move(null_value_default), location::unknown}},
      mode_{mode::special_optional} {
    settings_.merge = true;
  }

  xsv_common_parser_options_parser(std::string name) : name_{std::move(name)} {
    settings_.merge = true;
  }

  auto add_to_parser(argument_parser2& parser, merge_option add_merge_option,
                     bool header_required) -> void {
    if (mode_ == mode::special_optional) {
      TENZIR_ASSERT(list_separator_);
      TENZIR_ASSERT(null_value_);
      parser.named_optional("list_separator", *list_separator_);
      parser.named_optional("null_value", *null_value_);
    } else {
      field_separator_ = located{"REQUIRED", location::unknown};
      list_separator_ = located{"REQUIRED", location::unknown};
      null_value_ = located{"REQUIRED", location::unknown};
      parser.named("field_separator", *field_separator_);
      parser.named("list_separator", *list_separator_);
      parser.named("null_value", *null_value_);
    }
    if (header_required) {
      parser.named("header", header_expression_.emplace(),
                   "list<string>|string");
    } else {
      parser.named("header", header_expression_, "list<string>|string");
    }
    parser.named("quotes", quotes_);
    parser.named("comments", allow_comments_);
    parser.named("auto_expand", auto_expand_);
    parser.named("auto_fill", auto_fill_);
    multi_series_builder_argument_parser::add_policy_to_parser(parser);
    multi_series_builder_argument_parser::add_settings_to_parser(
      parser, true, add_merge_option);
  }

  auto get_options(session ctx) -> failure_or<xsv_parser_options> {
    TRY(validate_xsv_parser_separators(field_separator_, list_separator_,
                                       null_value_, quotes_, ctx));
    TRY(auto opts, multi_series_builder_argument_parser::get_options(ctx));
    auto header = Option<std::vector<std::string>>{};
    auto ret = xsv_parser_options{
      .name = "xsv",
      .field_separator = field_separator_->inner,
      .list_separator = list_separator_->inner,
      .null_value = null_value_->inner,
      .quotes = quotes_->inner,
      .auto_expand = auto_expand_,
      .auto_fill = auto_fill_,
      .allow_comments = allow_comments_,
      .header = header,
      .builder_options = std::move(opts),
    };
    auto quoting_options = detail::quoting_escaping_policy{
      .quotes = ret.quotes,
      .backslashes_escape = true,
      .doubled_quotes_escape = true,
    };
    if (header_expression_) {
      TRY(header,
          extract_header(*header_expression_, ret, quoting_options, ctx));
    } else if (header_string_) {
      TRY(header, parse_header(header_string_->inner, header_string_->source,
                               ret, quoting_options, ctx));
    }
    ret.header = std::move(header);
    return ret;
  }
  enum class mode {
    all_required,
    special_optional,
  };

protected:
  std::string name_;
  bool allow_comments_{};
  Option<located<std::string>> header_string_{};
  Option<ast::expression> header_expression_{};
  Option<located<std::string>> field_separator_{};
  Option<located<std::string>> list_separator_{};
  Option<located<std::string>> null_value_{};
  Option<located<std::string>> quotes_
    = located{xsv_parser_options{}.quotes, location::unknown};
  bool auto_expand_{};
  bool auto_fill_{};
  mode mode_ = mode::all_required;
};

// ── Args structs for the new executor ──────────────────────────────────────

struct WriteXsvArgs {
  located<std::string> field_separator;
  located<std::string> list_separator;
  located<std::string> null_value;
  bool no_header = false;
};

struct ReadXsvArgs {
  // Core separators — required for read_xsv, pre-filled for csv/tsv/ssv.
  located<std::string> field_separator;
  located<std::string> list_separator;
  located<std::string> null_value;
  // Optional parsing knobs.
  located<std::string> quotes = {"\"'", location::unknown};
  bool auto_expand = false;
  bool auto_fill = false;
  bool allow_comments = false;
  Option<ast::expression> header;
  // multi_series_builder policy (from docs).
  Option<located<std::string>> schema;
  Option<located<std::string>> selector;
  // multi_series_builder settings (from docs).
  bool schema_only = false;
  bool infer_types = infers_types_by_default();
  Option<located<std::string>> unflatten_separator;
  Option<located<bool>> merge;
  Option<duration> batch_timeout;
  Option<int64_t> batch_size;
  // Internal: used in diagnostic messages; set at Describer construction time.
  std::string name = "xsv";
  OptimizationArgs<opt::Order> optimization;
  location operator_location;
};

// Handles for args that the validate() callback needs to inspect.
struct ReadXsvCommonHandles {
  Argument<ReadXsvArgs, located<std::string>> quotes;
  Argument<ReadXsvArgs, ast::expression> header;
  Argument<ReadXsvArgs, located<std::string>> schema;
  Argument<ReadXsvArgs, located<std::string>> selector;
  Argument<ReadXsvArgs, bool> schema_only;
  Argument<ReadXsvArgs, located<std::string>> unflatten_separator;
  Argument<ReadXsvArgs, int64_t> batch_size;
};

/// Adds all common read_xsv optional args to the Describer (everything
/// except field/list/null separators, which callers add themselves).
/// Returns handles for the args needed by the validate() callback.
template <class... Impls>
auto add_read_xsv_args(Describer<ReadXsvArgs, Impls...>& d)
  -> ReadXsvCommonHandles {
  auto quotes_arg = d.named_optional("quotes", &ReadXsvArgs::quotes);
  d.named("auto_expand", &ReadXsvArgs::auto_expand);
  d.named("auto_fill", &ReadXsvArgs::auto_fill);
  d.named("comments", &ReadXsvArgs::allow_comments);
  auto header_arg
    = d.named("header", &ReadXsvArgs::header, "list<string>|string");
  auto schema_arg = d.named("schema", &ReadXsvArgs::schema);
  auto selector_arg = d.named("selector", &ReadXsvArgs::selector);
  auto so_arg = d.named("schema_only", &ReadXsvArgs::schema_only);
  if (infers_types_by_default()) {
    d.named_flag_with_setter("raw", _::operator_plugin::Setter<located<bool>>{
                                      [](Any& args, located<bool> value) {
                                        if (value.inner) {
                                          args.as<ReadXsvArgs>().infer_types
                                            = false;
                                        }
                                      }});
  } else {
    d.named("infer_types", &ReadXsvArgs::infer_types);
  }
  auto unflatten_arg
    = d.named("unflatten_separator", &ReadXsvArgs::unflatten_separator);
  d.named("merge", &ReadXsvArgs::merge);
  d.named("_batch_timeout", &ReadXsvArgs::batch_timeout);
  auto batch_size_arg = d.named("_batch_size", &ReadXsvArgs::batch_size);
  d.operator_location(&ReadXsvArgs::operator_location);
  return {quotes_arg, header_arg,    schema_arg,    selector_arg,
          so_arg,     unflatten_arg, batch_size_arg};
}

auto validate_quote_conflicts(
  DescribeCtx& ctx, const located<std::string>& quotes,
  const located<std::string>& field_separator,
  const Option<located<std::string>>& list_separator,
  const Option<located<std::string>>& null_value) -> void {
  for (const char q : quotes.inner) {
    if (field_separator.inner.find(q) != std::string::npos) {
      diagnostic::error("quote character `{}` conflicts with "
                        "`field_separator=\"{}\"`",
                        q, field_separator.inner)
        .primary(quotes.source)
        .primary(field_separator.source)
        .emit(ctx);
    }
    if (list_separator and list_separator->inner.find(q) != std::string::npos) {
      diagnostic::error("quote character `{}` conflicts with "
                        "`list_separator=\"{}\"`",
                        q, list_separator->inner)
        .primary(quotes.source)
        .primary(list_separator->source)
        .emit(ctx);
    }
    if (null_value and null_value->inner.find(q) != std::string::npos) {
      diagnostic::error("quote character `{}` conflicts with "
                        "`null_value=\"{}\"`",
                        q, null_value->inner)
        .primary(quotes.source)
        .primary(null_value->source)
        .emit(ctx);
    }
  }
}

auto validate_multi_series_builder_args(DescribeCtx& ctx,
                                        const ReadXsvCommonHandles& common)
  -> void {
  if (auto sc = ctx.get(common.schema)) {
    if (sc->inner.empty()) {
      diagnostic::error("`schema` must not be empty")
        .primary(sc->source)
        .emit(ctx);
    } else if (ctx.get(common.selector).has_value()) {
      diagnostic::error("`schema` and `selector` are mutually exclusive")
        .primary(sc->source)
        .emit(ctx);
    }
  }
  if (auto so = ctx.get(common.schema_only);
      so.has_value() and *so and not ctx.get(common.schema).has_value()
      and not ctx.get(common.selector).has_value()) {
    diagnostic::error("`schema_only` requires `schema` or `selector`").emit(ctx);
  }
  if (auto u = ctx.get(common.unflatten_separator);
      u.has_value() and u->inner.empty()) {
    diagnostic::error("`unflatten_separator` must not be empty")
      .primary(u->source)
      .emit(ctx);
  }
  if (auto b = ctx.get(common.batch_size); b and *b <= 0) {
    diagnostic::error("`_batch_size` must be greater than zero")
      .primary(ctx.get_location(common.batch_size).value_or(location::unknown))
      .emit(ctx);
  }
}

// WriteXsv and ReadXsv are defined after xsv_printer_impl and parse_line.
struct xsv_printer_impl {
  xsv_printer_impl(std::string_view sep, std::string_view list_sep,
                   std::string_view null)
    : sep{sep}, list_sep{list_sep}, null{null} {
  }

  template <typename It>
  auto print_header(It& out, const view3<record>& x) const noexcept -> bool {
    auto first = true;
    for (const auto& [k, _] : x) {
      if (not first) {
        out = fmt::format_to(out, "{}", sep);
      } else {
        first = false;
      }
      visitor{out, *this}(k);
    }
    return true;
  }

  template <typename It>
  auto print_values(It& out, const view3<record>& x) const noexcept -> bool {
    auto first = true;
    for (const auto& [_, v] : x) {
      if (not first) {
        out = fmt::format_to(out, "{}", sep);
      } else {
        first = false;
      }
      match(v, visitor{out, *this});
    }
    return true;
  }

  template <class Iterator>
  struct visitor {
    visitor(Iterator& out, const xsv_printer_impl& printer)
      : out{out}, printer{printer} {
    }

    auto operator()(caf::none_t) noexcept -> bool {
      if (not printer.null.empty()) {
        sequence_empty = false;
        out = std::copy(printer.null.begin(), printer.null.end(), out);
      }
      return true;
    }

    auto operator()(view3<pattern>) noexcept -> bool {
      TENZIR_UNREACHABLE();
    }

    auto operator()(view3<map>) noexcept -> bool {
      TENZIR_UNREACHABLE();
    }

    auto operator()(view3<record>) noexcept -> bool {
      TENZIR_UNREACHABLE();
    }

    template <typename T>
    auto operator()(const T& scalar) noexcept -> bool {
      sequence_empty = false;
      auto formatted = std::string{};
      if constexpr (std::same_as<T, int64_t>) {
        formatted = std::to_string(scalar);
      } else if constexpr (std::same_as<T, view3<std::string>>) {
        formatted = scalar;
      } else {
        formatted = fmt::format("{}", data_view{scalar});
      }
      auto needs_quoting = formatted.find(printer.sep) != formatted.npos;
      needs_quoting |= formatted.find(printer.list_sep) != formatted.npos;
      needs_quoting |= formatted == printer.null;
      constexpr static auto escaper = [](auto& f, auto out) {
        switch (*f) {
          default:
            *out++ = *f++;
            return;
          case '\\':
            *out++ = '\\';
            *out++ = '\\';
            break;
          case '"':
            *out++ = '\\';
            *out++ = '"';
            break;
          case '\n':
            *out++ = '\\';
            *out++ = 'n';
            break;
          case '\r':
            *out++ = '\\';
            *out++ = 'r';
            break;
        }
        ++f;
        return;
      };
      constexpr static auto p = printers::escape(escaper);
      if (needs_quoting) {
        *out++ = '"';
      }
      TENZIR_ASSERT(p.print(out, formatted));
      if (needs_quoting) {
        *out++ = '"';
      }
      return true;
    }

    auto operator()(view3<blob> x) noexcept -> bool {
      return (*this)(detail::base64::encode(x));
    }

    auto operator()(const view3<list>& x) noexcept -> bool {
      sequence_empty = true;
      for (const auto& v : x) {
        if (not sequence_empty) {
          out = fmt::format_to(out, "{}", printer.list_sep);
        }
        if (not match(v, *this)) {
          return false;
        }
      }
      return true;
    }

    Iterator& out;
    const xsv_printer_impl& printer;
    bool sequence_empty{true};
  };

  std::string_view sep;
  std::string_view list_sep;
  std::string_view null;
};

/// Whether `parse_line` gives a line `null` values for the fields that
/// `auto_expand` added for earlier lines, but that the line lacks.
enum class ExpandedFields {
  /// Fill them, so that all lines share one header.
  fill,
  /// Omit them, so that every line only gets fields for its own values.
  omit,
};

/// Parses `line` into `builder`. The first `original_field_count` entries of
/// `fields` are the header; `auto_expand` appends names for excess values.
auto parse_line(std::string_view line, std::vector<std::string>& fields,
                const size_t original_field_count,
                const ExpandedFields expanded_fields, auto builder,
                const xsv_parser_options& args, const size_t line_counter,
                const detail::quoting_escaping_policy& quoting,
                diagnostic_handler& dh) -> void {
  auto field_at = [&](size_t index) {
    if constexpr (std::same_as<decltype(builder), nova::EventBuilder::Record>) {
      return builder.field(fields[index]);
    } else {
      return builder.unflattened_field(fields[index]);
    }
  };
  auto field_idx = size_t{0};
  auto field_text = std::string_view{};
  auto trailing_empty_field = false;
  for (field_idx = 0; true; ++field_idx) {
    const auto has_value = not line.empty() or trailing_empty_field;
    trailing_empty_field = false;
    if (not has_value) {
      if (field_idx < original_field_count) {
        if (not args.auto_fill) {
          diagnostic::warning("{} parser found too few values in a line",
                              args.name)
            .note("line {} has {} values, but should have {} values",
                  line_counter, field_idx, original_field_count)
            .hint("use `auto_fill=true` to silently fill missing values with "
                  "`null`")
            .emit(dh);
        }
        field_at(field_idx).null();
        continue;
      } else {
        break;
      }
    } else if (field_idx >= fields.size()) {
      if (args.auto_expand) {
        size_t unnamed_idx = 1;
        while (true) {
          auto name = fmt::format("unnamed{}", unnamed_idx);
          if (std::ranges::find(fields, name) == fields.end()) {
            fields.push_back(name);
            break;
          } else {
            ++unnamed_idx;
          }
        }
      } else {
        auto excess_values = 1;
        auto it = size_t{0};
        while ((it = quoting.find_not_in_quotes(
                  line, args.field_separator, it + args.field_separator.size()))
               != line.npos) {
          ++excess_values;
        }
        diagnostic::warning("{} parser skipped excess values in a line",
                            args.name)
          .note("line {}: {} extra values were skipped", line_counter,
                excess_values)
          .hint("use `auto_expand=true` to add fields for excess values")
          .emit(dh);
        break;
      }
    }
    auto field = field_at(field_idx);
    if (auto split = quoting.split_at_unquoted(line, args.field_separator)) {
      std::tie(field_text, line) = *split;
      trailing_empty_field = line.empty();
    } else {
      field_text = line;
      line = std::string_view{};
    }
    const auto add_value
      = [&quoting](std::string_view text, std::string_view null_value,
                   auto& builder) {
          if (text == null_value) {
            builder.null();
          } else {
            builder.data_unparsed(quoting.unquote_unescape(text));
          }
        };
    if (args.list_separator.empty()) {
      add_value(field_text, args.null_value, field);
    } else {
      if (auto split
          = quoting.split_at_unquoted(field_text, args.list_separator)) {
        auto list = field.list();
        // Iterate the list
        do {
          auto list_element_text = std::string_view{};
          std::tie(list_element_text, field_text) = *split;
          add_value(list_element_text, args.null_value, list);
        } while (
          (split = quoting.split_at_unquoted(field_text, args.list_separator)));
        // Add the final element (for which the split would have failed)
        add_value(field_text, args.null_value, list);
      } else {
        add_value(field_text, args.null_value, field);
      }
    }
  }
  if (expanded_fields == ExpandedFields::fill) {
    for (; field_idx < fields.size(); ++field_idx) {
      field_at(field_idx).null();
    }
  }
}

auto collect_xsv_header(nova::Array<nova::Record> const& records,
                        nova::storage::BitMap const& active,
                        nova::storage::Index baseline, std::string_view prefix,
                        std::vector<std::string>& out,
                        std::vector<std::string>& record_paths) -> void {
  for (auto [name, value] : records.get(baseline)) {
    auto path = fmt::format("{}{}", prefix, name);
    auto field = records.field(name);
    TENZIR_ASSERT(field);
    auto nested = field->data.get_alternative<nova::Record>();
    auto nested_active = nested ? active & field->present & nested->present
                                : nova::storage::BitMap{active.length(), false};
    match(value, [&]<class T>(nova::RowView<T>) {
      if constexpr (std::same_as<T, nova::Record>) {
        TENZIR_ASSERT(nested);
        record_paths.push_back(path);
        collect_xsv_header(nested->data, nested_active, baseline,
                           fmt::format("{}.", path), out, record_paths);
      } else if constexpr (std::same_as<T, nova::Null>) {
        if (nested_active.any()) {
          auto const first = *nova::storage::true_bits(nested_active).begin();
          record_paths.push_back(path);
          collect_xsv_header(nested->data, nested_active, first,
                             fmt::format("{}.", path), out, record_paths);
        } else {
          out.push_back(std::move(path));
        }
      } else {
        out.push_back(std::move(path));
      }
    });
  }
}

/// Flattens `record` into its leaf fields. Without a `header`, a `null` nested
/// record is a single field, like any other `null`. With one, it expands to the
/// columns of the header below its path.
auto flatten_xsv_row(
  nova::RowView<nova::Record> record, std::string_view prefix,
  Option<std::vector<std::string>> const& header,
  Option<std::vector<std::string>> const& record_paths,
  std::vector<std::pair<std::string, nova::RowView<nova::Data>>>& out) -> void {
  for (auto [name, value] : record) {
    auto path = fmt::format("{}{}", prefix, name);
    match(value, [&]<class T>(nova::RowView<T> nested) {
      if constexpr (std::same_as<T, nova::Record>) {
        flatten_xsv_row(nested, fmt::format("{}.", path), header, record_paths,
                        out);
      } else if constexpr (std::same_as<T, nova::Null>) {
        auto expanded = false;
        if (header) {
          auto const descendant_prefix = fmt::format("{}.", path);
          for (auto const& column : *header) {
            if (column.starts_with(descendant_prefix)) {
              out.emplace_back(column, value);
              expanded = true;
            }
          }
        }
        auto const known_record
          = record_paths
            and std::ranges::find(*record_paths, path) != record_paths->end();
        if (not expanded and not known_record) {
          out.emplace_back(std::move(path), value);
        }
      } else {
        out.emplace_back(std::move(path), value);
      }
    });
  }
}

template <class Iterator, class T>
auto print_xsv_scalar(Iterator& out, T const& value,
                      xsv_printer_impl const& printer) -> void {
  auto formatted = std::string{};
  if constexpr (std::same_as<T, std::int64_t>) {
    formatted = std::to_string(value);
  } else if constexpr (std::same_as<T, std::string_view>) {
    formatted = value;
  } else {
    formatted = fmt::format("{}", data_view{value});
  }
  auto needs_quoting = formatted.find(printer.sep) != formatted.npos;
  needs_quoting |= formatted.find(printer.list_sep) != formatted.npos;
  needs_quoting |= formatted == printer.null;
  constexpr static auto escaper = [](auto& f, auto out) {
    switch (*f) {
      default:
        *out++ = *f++;
        return;
      case '\\':
        *out++ = '\\';
        *out++ = '\\';
        break;
      case '"':
        *out++ = '\\';
        *out++ = '"';
        break;
      case '\n':
        *out++ = '\\';
        *out++ = 'n';
        break;
      case '\r':
        *out++ = '\\';
        *out++ = 'r';
        break;
    }
    ++f;
  };
  constexpr static auto p = printers::escape(escaper);
  if (needs_quoting) {
    *out++ = '"';
  }
  TENZIR_ASSERT(p.print(out, formatted));
  if (needs_quoting) {
    *out++ = '"';
  }
}

/// Prints a single field value and returns whether it printed anything. Records
/// cannot be represented within lists, so they print as `{..}` and set
/// `found_records_in_lists` for the caller to warn.
template <class Iterator>
auto print_xsv_value(Iterator& out, nova::RowView<nova::Data> value,
                     xsv_printer_impl const& printer,
                     bool& found_records_in_lists) -> bool {
  return match(value, [&]<class T>(nova::RowView<T> x) -> bool {
    if constexpr (std::same_as<T, nova::Null>) {
      out = std::copy(printer.null.begin(), printer.null.end(), out);
      return not printer.null.empty();
    } else if constexpr (std::same_as<T, nova::List>) {
      // Like the legacy printer, separate an element only from an earlier one
      // that printed something, and skip empty lists entirely. An element that
      // prints nothing otherwise still takes its place after the first one.
      auto printed = false;
      for (auto element : x) {
        auto const empty_list = match(element, []<class U>(nova::RowView<U> y) {
          if constexpr (std::same_as<U, nova::List>) {
            return y.length() == 0;
          } else {
            return false;
          }
        });
        if (empty_list) {
          continue;
        }
        if (printed) {
          out = fmt::format_to(out, "{}", printer.list_sep);
        }
        printed
          |= print_xsv_value(out, element, printer, found_records_in_lists);
      }
      return printed;
    } else {
      if constexpr (std::same_as<T, nova::Record>) {
        print_xsv_scalar(out, std::string_view{"{..}"}, printer);
        found_records_in_lists = true;
      } else if constexpr (std::same_as<T, nova::Blob>) {
        print_xsv_scalar(out, detail::base64::encode(*x), printer);
      } else if constexpr (std::same_as<T, nova::Secret>) {
        print_xsv_scalar(out, std::string_view{"***"}, printer);
      } else {
        print_xsv_scalar(out, *x, printer);
      }
      return true;
    }
  });
}

} // namespace

// ── WriteXsv ────────────────────────────────────────────────────────────────

class WriteXsvEvents final : public Operator<nova::Events, chunk_ptr> {
public:
  explicit WriteXsvEvents(WriteXsvArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    egress_events_ = ctx.make_meter(MeterKind::egress_events);
    egress_bytes_ = ctx.make_meter(MeterKind::egress_bytes);
    co_return;
  }

  auto snapshot(Serde& serde) -> void override {
    serde("header", header_);
    serde("record_paths", record_paths_);
    serde("failed", failed_);
    serde("warned_records_in_lists", warned_records_in_lists_);
  }

  auto process(nova::Events input, Push<chunk_ptr>& downstream, OpCtx& ctx)
    -> Task<void> override {
    auto push = EgressPush{downstream, egress_bytes_};
    if (failed_) {
      co_return;
    }
    auto metadata = chunk_metadata{.content_type = content_type()};
    auto printer = xsv_printer_impl{
      args_.field_separator.inner,
      args_.list_separator.inner,
      args_.null_value.inner,
    };
    auto buffer = std::vector<char>{};
    auto out = std::back_inserter(buffer);
    if (not header_ and input.mask.any()) {
      auto const first = *nova::storage::true_bits(input.mask).begin();
      auto header = std::vector<std::string>{};
      auto record_paths = std::vector<std::string>{};
      collect_xsv_header(input.data, input.mask, first, "", header,
                         record_paths);
      header_ = std::move(header);
      record_paths_ = std::move(record_paths);
      if (not args_.no_header) {
        print_header(out, *header_, printer);
        out = fmt::format_to(out, "\n");
      }
    }
    for (auto index : nova::storage::true_bits(input.mask)) {
      auto fields
        = std::vector<std::pair<std::string, nova::RowView<nova::Data>>>{};
      flatten_xsv_row(input.data.get(index), "", header_, record_paths_,
                      fields);
      if (not args_.no_header and header_) {
        auto names = std::vector<std::string>{};
        names.reserve(fields.size());
        for (auto const& [name, _] : fields) {
          names.push_back(name);
        }
        if (*header_ != names) {
          diagnostic::error("multiple record shapes are not supported when "
                            "header is enabled")
            .emit(ctx);
          failed_ = true;
          co_return;
        }
      }
      auto first = true;
      auto found_records_in_lists = false;
      for (auto const& [_, value] : fields) {
        if (not first) {
          out = fmt::format_to(out, "{}", args_.field_separator.inner);
        } else {
          first = false;
        }
        print_xsv_value(out, value, printer, found_records_in_lists);
      }
      if (found_records_in_lists and not warned_records_in_lists_) {
        diagnostic::warning("records in lists cannot be written to CSV")
          .emit(ctx);
        warned_records_in_lists_ = true;
      }
      out = fmt::format_to(out, "\n");
    }
    if (not buffer.empty()) {
      co_await push(chunk::make(std::move(buffer), std::move(metadata)));
    }
    // A batch leaves only as a whole, so its rows count once it has.
    egress_events_.add(static_cast<uint64_t>(input.active_count()));
  }

private:
  template <class Iterator>
  static auto print_header(Iterator& out, std::vector<std::string> const& names,
                           xsv_printer_impl const& printer) -> void {
    auto first = true;
    for (auto const& name : names) {
      if (not first) {
        out = fmt::format_to(out, "{}", printer.sep);
      } else {
        first = false;
      }
      print_xsv_scalar(out, std::string_view{name}, printer);
    }
  }

  auto content_type() const -> std::string {
    if (args_.field_separator.inner == ",") {
      return "text/csv";
    }
    if (args_.field_separator.inner == "\t") {
      return "text/tab-separated-values";
    }
    return "text/plain";
  }

  WriteXsvArgs args_;
  Option<std::vector<std::string>> header_;
  Option<std::vector<std::string>> record_paths_;
  bool failed_ = false;
  bool warned_records_in_lists_ = false;
  Meter egress_events_;
  Meter egress_bytes_;
};

class WriteXsv final : public Operator<table_slice, chunk_ptr> {
public:
  explicit WriteXsv(WriteXsvArgs args) : args_{std::move(args)} {
  }

  auto process(table_slice input, Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<void> override {
    if (failed_) {
      co_return;
    }
    if (not args_.no_header) {
      if (not schema_) {
        schema_ = input.schema();
      } else if (*schema_ != input.schema()) {
        diagnostic::error(
          "multiple schemas are not supported when header is enabled")
          .note("got schema `{}` after schema `{}`", input.schema(), *schema_)
          .emit(ctx);
        failed_ = true;
        co_return;
      }
    }
    auto metadata = chunk_metadata{.content_type = content_type()};
    auto printer = xsv_printer_impl{
      args_.field_separator.inner,
      args_.list_separator.inner,
      args_.null_value.inner,
    };
    auto buffer = std::vector<char>{};
    auto out_iter = std::back_inserter(buffer);
    auto resolved_slice = flatten(resolve_enumerations(input)).slice;
    auto array = check(to_record_batch(resolved_slice)->ToStructArray());
    for (const auto& row : values3(*array)) {
      TENZIR_ASSERT(row);
      if (first_ and not args_.no_header) {
        printer.print_header(out_iter, *row);
        first_ = false;
        out_iter = fmt::format_to(out_iter, "\n");
      }
      const auto ok = printer.print_values(out_iter, *row);
      TENZIR_ASSERT(ok);
      out_iter = fmt::format_to(out_iter, "\n");
    }
    co_await push(chunk::make(std::move(buffer), std::move(metadata)));
  }

private:
  auto content_type() const -> std::string {
    if (args_.field_separator.inner == ",") {
      return "text/csv";
    }
    if (args_.field_separator.inner == "\t") {
      return "text/tab-separated-values";
    }
    return "text/plain";
  }

  WriteXsvArgs args_;
  bool first_ = true;
  bool failed_ = false;
  Option<type> schema_;
};

// ── ReadXsv ─────────────────────────────────────────────────────────────────

template <class Output>
class ReadXsv final : public Operator<chunk_ptr, Output> {
public:
  explicit ReadXsv(ReadXsvArgs args)
    : args_{std::move(args)}, pusher_{[&] {
        if constexpr (std::same_as<Output, nova::Events>) {
          return BatchTimeout{args_.batch_timeout.value_or(
            multi_series_builder::options{}.settings.timeout)};
        } else {
          return SeriesPusher{};
        }
      }()} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    quoting_ = detail::quoting_escaping_policy{
      .quotes = args_.quotes.inner,
      .backslashes_escape = true,
      .doubled_quotes_escape = true,
    };
    if constexpr (std::same_as<Output, nova::Events>) {
      if (args_.merge) {
        diagnostic::warning("`merge` has no effect with `--nova`")
          .primary(args_.merge->source)
          .emit(ctx.dh());
      }
    }
    // ── Build multi_series_builder options from args_ ─────────────────────────
    auto msb_opts = multi_series_builder::options{};
    msb_opts.settings.default_schema_name
      = fmt::format("tenzir.{}", args_.name);
    msb_opts.settings.schema_only = args_.schema_only;
    msb_opts.settings.merge = args_.merge ? args_.merge->inner : true;
    msb_opts.settings.raw = not args_.infer_types;
    if (args_.unflatten_separator) {
      msb_opts.settings.unnest_separator = args_.unflatten_separator->inner;
    }
    if (args_.batch_timeout) {
      msb_opts.settings.timeout = *args_.batch_timeout;
    }
    if (args_.batch_size) {
      msb_opts.settings.desired_batch_size = *args_.batch_size;
    }
    if (args_.schema and args_.selector) {
      diagnostic::error("`schema` and `selector` are mutually exclusive")
        .emit(ctx.dh());
      co_return;
    }
    if (args_.schema) {
      if constexpr (std::same_as<Output, table_slice>) {
        auto schema = modules::get_schema(args_.schema->inner);
        if (not schema) {
          if (args_.schema_only) {
            diagnostic::error("schema `{}` does not exist, but `schema_only` "
                              "was specified",
                              args_.schema->inner)
              .primary(args_.schema->source)
              .emit(ctx.dh());
            co_return;
          }
          diagnostic::warning("schema `{}` does not exist", args_.schema->inner)
            .primary(args_.schema->source)
            .hint("if you know the input's shape, define the schema")
            .emit(ctx.dh());
        }
      }
      msb_opts.policy
        = multi_series_builder::policy_schema{args_.schema->inner};
    } else if (args_.selector) {
      auto parsed = parse_selector_value(args_.selector->inner);
      if (not parsed) {
        diagnostic::error("invalid selector `{}`", args_.selector->inner)
          .primary(args_.selector->source)
          .emit(ctx.dh());
        co_return;
      }
      msb_opts.policy = std::move(*parsed);
    }
    // ── Build xsv_parser_options from args_ ───────────────────────────────────
    msb_opts.settings.ordered = args_.optimization.order == EventOrder::ordered;
    opts_ = xsv_parser_options{
      .name = args_.name,
      .field_separator = args_.field_separator.inner,
      .list_separator = args_.list_separator.inner,
      .null_value = args_.null_value.inner,
      .quotes = args_.quotes.inner,
      .auto_expand = args_.auto_expand,
      .auto_fill = args_.auto_fill,
      .allow_comments = args_.allow_comments,
      .header = {},
      .builder_options = std::move(msb_opts),
    };
    // ── Eagerly evaluate the header expression if provided ───────────────────
    if (args_.header) {
      auto result = const_eval(*args_.header, ctx);
      if (not result) {
        co_return;
      }
      auto header_data = std::move(result->inner);
      auto maybe_header = match(
        header_data,
        [&](const std::string& s) -> failure_or<std::vector<std::string>> {
          return parse_header(s, args_.header->get_location(), opts_, quoting_,
                              ctx.dh());
        },
        [&](list& l) -> failure_or<std::vector<std::string>> {
          if (l.empty() and not args_.auto_expand) {
            diagnostic::error("`header` list is empty")
              .primary(*args_.header)
              .emit(ctx.dh());
            return failure::promise();
          }
          auto fields = std::vector<std::string>{};
          fields.reserve(l.size());
          for (auto& v : l) {
            if (auto* s = try_as<std::string>(v)) {
              fields.push_back(std::move(*s));
            } else {
              const auto t = type::infer(v);
              diagnostic::error("expected `list<string>`, got `{}` in `header` "
                                "list",
                                t ? t->kind() : type_kind{})
                .primary(*args_.header)
                .emit(ctx.dh());
              return failure::promise();
            }
          }
          warn_on_duplicate_fields(fields, args_.header->get_location(),
                                   ctx.dh());
          return fields;
        },
        [&](const auto&) -> failure_or<std::vector<std::string>> {
          const auto t = type::infer(header_data);
          diagnostic::error("`header` must be a `string` or `list<string>`")
            .primary(*args_.header, "got `{}`", t ? t->kind() : type_kind{})
            .emit(ctx.dh());
          return failure::promise();
        });
      if (not maybe_header) {
        co_return;
      }
      header_ = std::move(*maybe_header);
      original_field_count_ = header_->size();
      opts_.header = *header_;
    }
    // ── Build diagnostic handler and MSB ─────────────────────────────────────
    dh_ = std::make_unique<transforming_diagnostic_handler>(
      ctx.dh(), [this](diagnostic d) {
        if (line_counter_ == 0) {
          if (not d.has_location()) {
            d.annotations.emplace_back(true, std::string{},
                                       args_.schema ? args_.schema->source
                                                    : args_.operator_location);
          }
          return d;
        }
        d.message = fmt::format("{} parser: {}", opts_.name, d.message);
        d.notes.emplace(d.notes.begin(), diagnostic_note_kind::note,
                        fmt::format("line {}", line_counter_));
        if (args_.operator_location and not d.has_location()) {
          d.annotations.emplace_back(true, std::string{},
                                     args_.operator_location);
        }
        return d;
      });
    if constexpr (std::same_as<Output, nova::Events>) {
      auto settings = nova::event_builder_settings(opts_.builder_options);
      settings.infer_numbers = true;
      auto builder = nova::EventBuilder::make(std::move(settings), *dh_);
      if (not builder) {
        co_return;
      }
      msb_ = std::move(*builder);
    } else {
      msb_ = multi_series_builder(opts_.builder_options, *dh_);
    }
    co_return;
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_await pusher_.wait();
    co_return {};
  }

  auto process_task(Any, Push<Output>& downstream, OpCtx&)
    -> Task<void> override {
    MeteredPush<Output> push = metered(downstream, ingress_events_);
    if (not msb_) {
      co_return;
    }
    co_await push_ready(push);
  }

  auto process(chunk_ptr input, Push<Output>& downstream, OpCtx&)
    -> Task<void> override {
    if (not msb_) {
      co_return;
    }
    ingress_bytes_.add(input->size());
    MeteredPush<Output> push = metered(downstream, ingress_events_);
    auto& dh = *dh_;
    const auto* begin = reinterpret_cast<const char*>(input->data());
    const auto* const end = begin + input->size();
    if (ended_on_carriage_return_ and *begin == '\n') {
      ++begin;
    }
    ended_on_carriage_return_ = false;
    auto now = multi_series_builder::clock::now();
    for (const auto* current = begin; current != end; ++current) {
      if (*current != '\n' and *current != '\r') {
        continue;
      }
      if (buffer_.empty()) {
        process_line({begin, current}, dh);
      } else {
        buffer_.append(begin, current);
        process_line(buffer_, dh);
        buffer_.clear();
      }
      co_await push_ready(push, now);
      if (*current == '\r') {
        if (current + 1 == end) {
          ended_on_carriage_return_ = true;
        } else if (*(current + 1) == '\n') {
          ++current;
        }
      }
      begin = current + 1;
    }
    buffer_.append(begin, end);
    co_await push_ready(push, now);
  }

  auto finalize(Push<Output>& downstream, OpCtx&)
    -> Task<FinalizeBehavior> override {
    MeteredPush<Output> push = metered(downstream, ingress_events_);
    if (not msb_) {
      co_return FinalizeBehavior::done;
    }
    if (not buffer_.empty()) {
      process_line(buffer_, *dh_);
      buffer_.clear();
    }
    co_await flush(push);
    co_return FinalizeBehavior::done;
  }

  auto prepare_snapshot(Push<Output>& downstream, OpCtx&)
    -> Task<void> override {
    MeteredPush<Output> push = metered(downstream, ingress_events_);
    if (not msb_) {
      co_return;
    }
    co_await flush(push);
  }

private:
  auto flush(Push<Output>& push) -> Task<void> {
    if constexpr (std::same_as<Output, nova::Events>) {
      pusher_.reset();
      if (msb_->length() > 0) {
        co_await push(msb_->finish());
      }
    } else {
      for (auto& slice : msb_->finalize_as_table_slice()) {
        co_await push(std::move(slice));
      }
    }
  }

  auto push_ready(Push<Output>& push,
                  multi_series_builder::clock::time_point now
                  = multi_series_builder::clock::now()) -> Task<void> {
    if constexpr (std::same_as<Output, nova::Events>) {
      if (std::cmp_greater_equal(
            msb_->length(), opts_.builder_options.settings.desired_batch_size)
          or pusher_.poll(msb_->length(), now)) {
        co_await flush(push);
      }
    } else {
      co_await pusher_.push(msb_->yield_ready_as_table_slice(now), push);
    }
  }

  auto process_line(std::string_view line, diagnostic_handler& dh) -> void {
    ++line_counter_;
    if (line.empty()) {
      return;
    }
    if (opts_.allow_comments and line.front() == '#') {
      return;
    }
    if (not header_) {
      auto parsed = parse_header(line, location::unknown, opts_, quoting_, dh);
      if (not parsed) {
        return;
      }
      header_ = std::move(*parsed);
      original_field_count_ = header_->size();
      opts_.header = *header_;
      return;
    }
    auto r = [&] {
      if constexpr (std::same_as<Output, nova::Events>) {
        return msb_->event();
      } else {
        return msb_->record();
      }
    }();
    parse_line(line, *header_, *original_field_count_, ExpandedFields::fill, r,
               opts_, line_counter_, quoting_, dh);
  }

  ReadXsvArgs args_;
  std::string buffer_;
  bool ended_on_carriage_return_ = false;
  Option<std::vector<std::string>> header_;
  Option<size_t> original_field_count_;
  size_t line_counter_ = 0;
  xsv_parser_options opts_;
  detail::quoting_escaping_policy quoting_;
  std::unique_ptr<transforming_diagnostic_handler> dh_;
  Option<std::conditional_t<std::same_as<Output, nova::Events>,
                            nova::EventBuilder, multi_series_builder>>
    msb_;
  std::conditional_t<std::same_as<Output, nova::Events>, BatchTimeout,
                     SeriesPusher>
    pusher_;
  Meter ingress_bytes_;
  Meter ingress_events_;
};

class read_xsv : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "read_xsv";
  }

  auto describe() const -> Description override {
    auto d
      = Describer<ReadXsvArgs, ReadXsv<table_slice>, ReadXsv<nova::Events>>{};
    auto field_sep = d.named("field_separator", &ReadXsvArgs::field_separator);
    auto list_sep = d.named("list_separator", &ReadXsvArgs::list_separator);
    auto null_val = d.named("null_value", &ReadXsvArgs::null_value);
    auto common = add_read_xsv_args(d);
    d.validate(
      [field_sep, list_sep, null_val, common](DescribeCtx& ctx) -> Empty {
        TRY(auto fs, ctx.get(field_sep));
        TRY(auto ls, ctx.get(list_sep));
        TRY(auto nv, ctx.get(null_val));
        auto& dh = ctx;
        (void)check_non_empty("field_separator", fs, dh);
        (void)check_no_substrings(dh, {{"field_separator", fs},
                                       {"list_separator", ls},
                                       {"null_value", nv}});
        auto qs = ctx.get(common.quotes).value_or(ReadXsvArgs{}.quotes);
        validate_quote_conflicts(ctx, qs, fs, Option{ls}, Option{nv});
        validate_multi_series_builder_args(ctx, common);
        return {};
      });
    d.optimization(&ReadXsvArgs::optimization);
    return d.without_optimize();
  }
};

template <detail::string_literal Name, detail::string_literal Sep,
          detail::string_literal ListSep, detail::string_literal Null,
          detail::string_literal... mimes>
class configured_read_xsv_plugin final : public virtual operator_factory_plugin,
                                         public virtual ReadOperatorPlugin {
public:
  auto name() const -> std::string override {
    return fmt::format("read_{}", Name);
  }

  auto describe() const -> Description override {
    // Pre-fill separator defaults; field_separator is fixed and not exposed.
    auto defaults = ReadXsvArgs{};
    defaults.field_separator = {std::string{Sep}, location::unknown};
    defaults.list_separator = {std::string{ListSep}, location::unknown};
    defaults.null_value = {std::string{Null}, location::unknown};
    defaults.name = std::string{Name};
    auto d
      = Describer<ReadXsvArgs, ReadXsv<table_slice>, ReadXsv<nova::Events>>{
        std::move(defaults)};
    auto list_sep
      = d.named_optional("list_separator", &ReadXsvArgs::list_separator);
    auto null_val = d.named_optional("null_value", &ReadXsvArgs::null_value);
    auto common = add_read_xsv_args(d);
    d.validate([list_sep, null_val, common,
                fixed_sep = std::string{Sep}](DescribeCtx& ctx) -> Empty {
      auto fs_loc = located{fixed_sep, location::unknown};
      auto ls = ctx.get(list_sep);
      auto nv = ctx.get(null_val);
      if (ls) {
        (void)check_no_substrings(ctx, {{"field_separator", fs_loc},
                                        {"list_separator", *ls}});
      }
      if (nv) {
        (void)check_no_substrings(ctx, {{"field_separator", fs_loc},
                                        {"null_value", *nv}});
      }
      auto effective_ls
        = ls.value_or(located{std::string{ListSep}, location::unknown});
      auto effective_nv
        = nv.value_or(located{std::string{Null}, location::unknown});
      (void)check_no_substrings(ctx, {{"list_separator", effective_ls},
                                      {"null_value", effective_nv}});
      auto qs = ctx.get(common.quotes).value_or(ReadXsvArgs{}.quotes);
      validate_quote_conflicts(ctx, qs, fs_loc, effective_ls, effective_nv);
      validate_multi_series_builder_args(ctx, common);
      return {};
    });
    d.optimization(&ReadXsvArgs::optimization);
    return d.without_optimize();
  }

  auto read_properties() const -> read_properties_t override {
    return {.extensions = {std::string{Name}}, .mime_types = {mimes...}};
  }

  auto read_detection_candidates() const
    -> std::vector<read_detection_candidate> override {
    // Space-separated tables are indistinguishable from free-form prose:
    // any text whose lines have stable word counts qualifies. Users must
    // select `read_ssv` explicitly.
    if constexpr (std::string_view{Name.str()} == "ssv") {
      return {};
    }
    return {
      read_detection::candidate(name(), read_detection::specificity::delimited,
                                detect_xsv),
    };
  }

private:
  static auto detect_xsv(read_detection_input input) -> read_detection_result {
    namespace rd = read_detection;
    if (not unicode::is_valid_utf8(input.bytes)) {
      if (not input.eof and unicode::is_valid_utf8_prefix(input.bytes)) {
        return rd::need_more();
      }
      return rd::reject();
    }
    // Tokenize with the same quoting policy the reader uses so that
    // detection counts fields exactly like the parser does.
    auto const quoting = detail::quoting_escaping_policy{
      .quotes = ReadXsvArgs{}.quotes.inner,
      .backslashes_escape = true,
      .doubled_quotes_escape = true,
    };
    auto count_fields = [&](std::string_view line) {
      auto count = size_t{1};
      while (auto split
             = quoting.split_at_unquoted(line, std::string_view{Sep.str()})) {
        ++count;
        line = split->second;
      }
      return count;
    };
    // Only complete lines are evidence; a line split at a chunk boundary
    // would skew the field count.
    auto sample = rd::sample_lines(input, 3);
    std::erase_if(sample.complete, [](std::string_view& line) {
      line = detail::trim_front(line);
      return line.empty();
    });
    if (sample.complete.empty()) {
      return input.eof ? rd::reject() : rd::need_more();
    }
    auto fields = count_fields(sample.complete.front());
    if (fields < 2) {
      return rd::reject();
    }
    for (auto line : sample.complete) {
      if (count_fields(line) != fields) {
        return rd::reject();
      }
    }
    if (sample.complete.size() == 1 and not input.eof) {
      return rd::need_more();
    }
    return rd::match();
  }
};

class write_xsv : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "write_xsv";
  }

  auto describe() const -> Description override {
    auto d = Describer<WriteXsvArgs, WriteXsv, WriteXsvEvents>{};
    auto field_sep = d.named("field_separator", &WriteXsvArgs::field_separator);
    auto list_sep = d.named("list_separator", &WriteXsvArgs::list_separator);
    auto null_val = d.named("null_value", &WriteXsvArgs::null_value);
    d.named("no_header", &WriteXsvArgs::no_header);
    d.validate([field_sep, list_sep, null_val](DescribeCtx& ctx) -> Empty {
      TRY(auto fs, ctx.get(field_sep));
      TRY(auto ls, ctx.get(list_sep));
      TRY(auto nv, ctx.get(null_val));
      auto& dh = ctx;
      (void)check_non_empty("field_separator", fs, dh);
      (void)check_non_empty("list_separator", ls, dh);
      (void)check_no_substrings(dh, {{"field_separator", fs},
                                     {"list_separator", ls},
                                     {"null_value", nv}});
      return {};
    });
    return d.without_optimize();
  }
};

template <detail::string_literal Name, detail::string_literal Sep,
          detail::string_literal ListSep, detail::string_literal Null>
class configured_write_xsv_plugin final
  : public virtual operator_factory_plugin,
    public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return fmt::format("write_{}", Name);
  }

  auto describe() const -> Description override {
    // Pre-fill separator defaults; field_separator is fixed and not exposed.
    auto d = Describer<WriteXsvArgs, WriteXsv, WriteXsvEvents>{WriteXsvArgs{
      .field_separator = {std::string{Sep}, location::unknown},
      .list_separator = {std::string{ListSep}, location::unknown},
      .null_value = {std::string{Null}, location::unknown},
    }};
    auto list_sep
      = d.named_optional("list_separator", &WriteXsvArgs::list_separator);
    auto null_val = d.named_optional("null_value", &WriteXsvArgs::null_value);
    d.named("no_header", &WriteXsvArgs::no_header);
    d.validate([list_sep, null_val,
                fixed_sep = std::string{Sep}](DescribeCtx& ctx) -> Empty {
      auto fs_loc = located{fixed_sep, location::unknown};
      auto ls = ctx.get(list_sep);
      auto nv = ctx.get(null_val);
      if (ls) {
        (void)check_non_empty("list_separator", *ls, ctx);
        (void)check_no_substrings(ctx, {{"field_separator", fs_loc},
                                        {"list_separator", *ls}});
      }
      if (nv) {
        (void)check_no_substrings(ctx, {{"field_separator", fs_loc},
                                        {"null_value", *nv}});
      }
      auto effective_ls
        = ls.value_or(located{std::string{ListSep}, location::unknown});
      auto effective_nv
        = nv.value_or(located{std::string{Null}, location::unknown});
      (void)check_no_substrings(ctx, {{"list_separator", effective_ls},
                                      {"null_value", effective_nv}});
      return {};
    });
    return d.without_optimize();
  }

  auto write_properties() const -> write_properties_t override {
    return {.extensions = {std::string{Name}}};
  }
};

template <detail::string_literal Sep, detail::string_literal ListSep,
          detail::string_literal Null>
struct ParseXsvArgs {
  nova::ValueArgument input;
  located<std::string> field_separator = {std::string{Sep}, location::unknown};
  located<std::string> list_separator
    = {std::string{ListSep}, location::unknown};
  located<std::string> null_value = {std::string{Null}, location::unknown};
  nova::ConstantArgument header;
  located<std::string> quotes
    = {xsv_parser_options{}.quotes, location::unknown};
  bool allow_comments = false;
  bool auto_expand = false;
  bool auto_fill = false;
  nova::EventBuilder::Settings settings;
  location call;
  // Derived from the arguments above in `validate`.
  xsv_parser_options opts;
  detail::quoting_escaping_policy quoting;
};

/// Checks the arguments of an XSV parsing function and derives the parser
/// options from them.
template <class Args>
auto validate_parse_xsv_args(Args& args, std::string name,
                             diagnostic_handler& dh) -> failure_or<void> {
  TRY(validate_xsv_parser_separators(args.field_separator, args.list_separator,
                                     args.null_value, args.quotes, dh));
  args.opts = xsv_parser_options{
    .name = std::move(name),
    .field_separator = args.field_separator.inner,
    .list_separator = args.list_separator.inner,
    .null_value = args.null_value.inner,
    .quotes = args.quotes.inner,
    .auto_expand = args.auto_expand,
    .auto_fill = args.auto_fill,
    .allow_comments = args.allow_comments,
  };
  args.quoting = detail::quoting_escaping_policy{
    .quotes = args.opts.quotes,
    .backslashes_escape = true,
    .doubled_quotes_escape = true,
  };
  auto header = nova::materialize_legacy(args.header.inner);
  // The header is a constant, so a repeated field name is a mistake.
  TRY(args.opts.header,
      header_from_data(header, args.header.source, args.opts, args.quoting, dh,
                       duplicate_fields::reject));
  args.settings.infer_numbers = true;
  return {};
}

template <class Args>
struct ParseXsvFunction {
  static auto eval(Args const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    auto const& mask = frame.mask();
    auto const length = mask.length();
    auto strings = args.input.data.template get_alternative<nova::String>();
    auto nulls = args.input.data.template get_alternative<nova::Null>();
    auto const string_rows = strings ? mask & strings->present
                                     : nova::storage::BitMap{length, false};
    auto const null_rows
      = nulls ? mask & nulls->present : nova::storage::BitMap{length, false};
    if (auto invalid = mask.and_not(string_rows).and_not(null_rows);
        invalid.any()) {
      auto const row = *nova::storage::true_bits(invalid).begin();
      match(args.input.data.get(row), [&]<class T>(nova::RowView<T>) {
        diagnostic::warning("expected `string`, got `{}`",
                            nova::Type<T>::static_name)
          .primary(args.input.source)
          .emit(frame);
      });
    }
    auto dh = transforming_diagnostic_handler{
      frame, [call = args.call](diagnostic d) {
        if (call and not d.has_location()) {
          d.annotations.emplace_back(true, std::string{}, call);
        }
        return d;
      }};
    auto builder = nova::EventBuilder::make_prevalidated(args.settings, dh);
    TENZIR_ASSERT(args.opts.header);
    auto const field_count = args.opts.header->size();
    // `auto_expand` appends the names for excess values to `header`, which
    // keeps them for later rows. Every row omits the names it has no values
    // for, so that its fields do not depend on the other rows.
    auto header = *args.opts.header;
    for (auto index : nova::storage::bitmap_iteration(mask)) {
      if (not index) {
        builder.skip();
        continue;
      }
      if (not string_rows.get(*index)) {
        builder.value().null();
        continue;
      }
      parse_line(*strings->data.get(*index), header, field_count,
                 ExpandedFields::omit, builder.value().record(), args.opts, 0,
                 args.quoting, dh);
    }
    return builder.finish_data();
  }
};

auto make_xsv_parsing_function(ast::expression input, xsv_parser_options opts,
                               detail::quoting_escaping_policy quoting_options)
  -> function_ptr {
  return function_use::make(
    [input = std::move(input), original_field_count = opts.header->size(),
     opts = std::move(opts), quoting = std::move(quoting_options)](
      function_plugin::evaluator eval, session ctx) mutable {
      return map_series(eval(input), [&](series data) -> multi_series {
        if (data.type.kind().is<null_type>()) {
          return data;
        }
        auto strings = try_as<arrow::StringArray>(&*data.array);
        if (not strings) {
          diagnostic::warning("expected `string`, got `{}`", data.type.kind())
            .primary(input)
            .emit(ctx);
          return series::null(null_type{}, data.length());
        }
        auto builder = multi_series_builder{opts.builder_options, ctx};
        for (auto&& line : values(string_type{}, *strings)) {
          if (not line) {
            builder.null();
            continue;
          }
          parse_line(*line, *opts.header, original_field_count,
                     ExpandedFields::fill, builder.record(), opts, 0, quoting,
                     ctx);
        }
        return multi_series{builder.finalize()};
      });
    });
}

/// Registers the arguments that all XSV parsing functions share.
template <class Args>
auto add_parse_xsv_args(nova::FunctionDescriber<Args, ParseXsvFunction<Args>>& d)
  -> nova::EventBuilderValidator<Args> {
  d.named("header", &Args::header, "list<string>|string");
  d.named_optional("quotes", &Args::quotes);
  d.named_optional("comments", &Args::allow_comments);
  d.named_optional("auto_expand", &Args::auto_expand);
  d.named_optional("auto_fill", &Args::auto_fill);
  d.call_location(&Args::call);
  return nova::add_event_builder_to_describer(d, &Args::settings);
}

class parse_xsv final : public virtual nova::FunctionPlugin {
  using Args = ParseXsvArgs<"", "", "">;

  auto name() const -> std::string override {
    return "parse_xsv";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<Args, ParseXsvFunction<Args>>{};
    d.positional("input", &Args::input, "string");
    d.named("field_separator", &Args::field_separator);
    d.named("list_separator", &Args::list_separator);
    d.named("null_value", &Args::null_value);
    auto builder = add_parse_xsv_args(d);
    d.validate([builder](Args& args,
                         nova::FunctionValidateCtx& ctx) -> failure_or<void> {
      TRY(builder(args, ctx));
      return validate_parse_xsv_args(args, "xsv", ctx);
    });
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto input = ast::expression{};
    auto parser = argument_parser2::function(name());
    parser.positional("input", input, "string");
    auto opt_parser = xsv_common_parser_options_parser{name()};
    opt_parser.add_to_parser(
      parser, multi_series_builder_argument_parser::merge_option::hidden, true);
    TRY(parser.parse(inv, ctx));
    TRY(auto opts, opt_parser.get_options(ctx));
    opts.name = "xsv";
    auto quoting_options = detail::quoting_escaping_policy{
      .quotes = opts.quotes,
      .backslashes_escape = true,
      .doubled_quotes_escape = true,
    };
    return make_xsv_parsing_function(std::move(input), std::move(opts),
                                     std::move(quoting_options));
  }
};

template <detail::string_literal Name, detail::string_literal Sep,
          detail::string_literal ListSep, detail::string_literal Null>
class configured_parse_xsv_plugin final : public virtual nova::FunctionPlugin {
  using Args = ParseXsvArgs<Sep, ListSep, Null>;

public:
  auto name() const -> std::string override {
    return fmt::format("parse_{}", Name);
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<Args, ParseXsvFunction<Args>>{};
    d.positional("input", &Args::input, "string");
    d.named_optional("list_separator", &Args::list_separator);
    d.named_optional("null_value", &Args::null_value);
    auto builder = add_parse_xsv_args(d);
    d.validate([builder](Args& args,
                         nova::FunctionValidateCtx& ctx) -> failure_or<void> {
      TRY(builder(args, ctx));
      return validate_parse_xsv_args(args, std::string{Name}, ctx);
    });
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto input = ast::expression{};
    auto parser = argument_parser2::function(name());
    parser.positional("input", input, "string");
    auto opt_parser = xsv_common_parser_options_parser{
      name(),
      std::string{Sep},
      std::string{ListSep},
      std::string{Null.str()},
    };
    opt_parser.add_to_parser(
      parser, multi_series_builder_argument_parser::merge_option::hidden, true);
    TRY(parser.parse(inv, ctx));
    TRY(auto opts, opt_parser.get_options(ctx));
    opts.name = Name.str();
    auto quoting_options = detail::quoting_escaping_policy{
      .quotes = opts.quotes,
      .backslashes_escape = true,
      .doubled_quotes_escape = true,
    };
    return make_xsv_parsing_function(std::move(input), std::move(opts),
                                     std::move(quoting_options));
  }
};

template <detail::string_literal Sep, detail::string_literal ListSep,
          detail::string_literal Null>
struct PrintXsvArgs {
  nova::ValueArgument input;
  located<std::string> field_separator = {std::string{Sep}, location::unknown};
  located<std::string> list_separator
    = {std::string{ListSep}, location::unknown};
  located<std::string> null_value = {std::string{Null}, location::unknown};
  location call;
};

auto print_xsv_rows(nova::ValueArgument const& input,
                    xsv_printer_impl const& printer, nova::EvalFrame frame)
  -> nova::Array<nova::Data> {
  auto const& mask = frame.mask();
  auto const length = mask.length();
  auto records = input.data.get_alternative<nova::Record>();
  auto nulls = input.data.get_alternative<nova::Null>();
  auto const record_rows
    = records ? mask & records->present : nova::storage::BitMap{length, false};
  auto const null_rows
    = nulls ? mask & nulls->present : nova::storage::BitMap{length, false};
  if (auto invalid = mask.and_not(record_rows).and_not(null_rows);
      invalid.any()) {
    auto const row = *nova::storage::true_bits(invalid).begin();
    match(input.data.get(row), [&]<class T>(nova::RowView<T>) {
      diagnostic::warning("expected `record`, got `{}`",
                          nova::Type<T>::static_name)
        .primary(input.source)
        .emit(frame);
    });
  }
  auto builder = nova::ArrayBuilder<nova::Data>{};
  auto buffer = std::string{};
  auto fields
    = std::vector<std::pair<std::string, nova::RowView<nova::Data>>>{};
  auto found_records_in_lists = false;
  for (auto index : nova::storage::bitmap_iteration(mask)) {
    if (not index) {
      builder.skip();
      continue;
    }
    if (not record_rows.get(*index)) {
      builder.null();
      continue;
    }
    // Without a header, every row prints only its own fields, so a `null`
    // nested record prints as a single `null` value, independent of the other
    // rows.
    fields.clear();
    flatten_xsv_row(records->data.get(*index), "", None{}, None{}, fields);
    buffer.clear();
    auto out = std::back_inserter(buffer);
    auto first = true;
    for (auto const& [_, value] : fields) {
      if (not first) {
        out = fmt::format_to(out, "{}", printer.sep);
      } else {
        first = false;
      }
      print_xsv_value(out, value, printer, found_records_in_lists);
    }
    builder.data(std::string_view{buffer});
  }
  if (found_records_in_lists) {
    diagnostic::warning("records in lists cannot be printed")
      .primary(input.source)
      .emit(frame);
  }
  return builder.finish();
}

template <class Args>
struct PrintXsvFunction {
  static auto eval(Args const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    auto printer = xsv_printer_impl{
      args.field_separator.inner,
      args.list_separator.inner,
      args.null_value.inner,
    };
    return print_xsv_rows(args.input, printer, frame);
  }
};

auto make_xsv_printing_function(ast::expression input, xsv_printer_options opts)
  -> function_ptr {
  return function_use::make([input = std::move(input), opts = std::move(opts)](
                              function_plugin::evaluator eval, session ctx) {
    return map_series(eval(input), [&](series data) -> multi_series {
      if (data.type.kind().is<null_type>()) {
        return series::null(string_type{}, data.length());
      }
      if (data.type.kind() != type{record_type{}}.kind()) {
        diagnostic::warning("expected `record`, got `{}`", data.type.kind())
          .primary(input)
          .emit(ctx);
        return series::null(string_type{}, data.length());
      }
      const auto struct_array
        = std::dynamic_pointer_cast<arrow::StructArray>(data.array);
      TENZIR_ASSERT(struct_array);
      auto [flattend_type, flattend_array, _]
        = flatten(data.type, struct_array, ".");
      auto [resolved_type, resolved_array]
        = resolve_enumerations(as<record_type>(flattend_type), flattend_array);
      auto builder = type_to_arrow_builder_t<string_type>{};
      auto printer = xsv_printer_impl{
        opts.field_separator.inner,
        opts.list_separator.inner,
        opts.null_value.inner,
      };
      auto buffer = std::string{};
      for (auto row : values3(*resolved_array)) {
        if (not row) {
          check(builder.AppendNull());
          continue;
        }
        buffer.clear();
        auto out = std::back_inserter(buffer);
        printer.print_values(out, *row);
        check(builder.Append(buffer));
      }
      return series{string_type{}, check(builder.Finish())};
    });
  });
}

class print_xsv final : public virtual nova::FunctionPlugin {
  using Args = PrintXsvArgs<"", "", "">;

  auto name() const -> std::string override {
    return "print_xsv";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<Args, PrintXsvFunction<Args>>{};
    d.positional("input", &Args::input, "record");
    d.named("field_separator", &Args::field_separator);
    d.named("list_separator", &Args::list_separator);
    d.named("null_value", &Args::null_value);
    d.call_location(&Args::call);
    d.validate([](Args& args, diagnostic_handler& dh) -> failure_or<void> {
      return xsv_printer_options{
        .field_separator = args.field_separator,
        .list_separator = args.list_separator,
        .null_value = args.null_value,
      }
        .validate(dh);
    });
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto input = ast::expression{};
    auto opts = xsv_printer_options{
      .no_header = true,
    };
    auto parser = argument_parser2::function(name());
    parser.positional("input", input, "record");
    opts.add(parser);
    TRY(parser.parse(inv, ctx));
    TRY(opts.validate(ctx));
    return make_xsv_printing_function(std::move(input), std::move(opts));
  }
};

template <detail::string_literal Name, detail::string_literal Sep,
          detail::string_literal ListSep, detail::string_literal Null>
class configured_print_xsv_plugin final : public virtual nova::FunctionPlugin {
  using Args = PrintXsvArgs<Sep, ListSep, Null>;

public:
  auto name() const -> std::string override {
    return fmt::format("print_{}", Name);
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<Args, PrintXsvFunction<Args>>{};
    d.positional("input", &Args::input, "record");
    d.named_optional("list_separator", &Args::list_separator);
    d.named_optional("null_value", &Args::null_value);
    d.call_location(&Args::call);
    d.validate([](Args& args, diagnostic_handler& dh) -> failure_or<void> {
      // Defaults point at the call, like in the legacy implementation.
      for (auto* arg :
           {&args.field_separator, &args.list_separator, &args.null_value}) {
        if (not arg->source) {
          arg->source = args.call;
        }
      }
      return xsv_printer_options{
        .field_separator = args.field_separator,
        .list_separator = args.list_separator,
        .null_value = args.null_value,
      }
        .validate(dh);
    });
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto input = ast::expression{};
    auto opts = xsv_printer_options{
      .field_separator = located{std::string{Sep}, inv.call.get_location()},
      .list_separator = located{std::string{ListSep}, inv.call.get_location()},
      .null_value = located{std::string{Null}, inv.call.get_location()},
      .no_header = true,
    };
    auto parser = argument_parser2::function(name());
    parser.positional("input", input, "record");
    opts.add(parser);
    TRY(parser.parse(inv, ctx));
    TRY(opts.validate(ctx));
    return make_xsv_printing_function(std::move(input), std::move(opts));
  }
};

using read_csv = configured_read_xsv_plugin<"csv", ",", ";", "", "text/csv">;
using read_tsv = configured_read_xsv_plugin<"tsv", "\t", ",", "-",
                                            "text/tab-separated-values">;
using read_ssv = configured_read_xsv_plugin<"ssv", " ", ",", "-">;
using write_csv = configured_write_xsv_plugin<"csv", ",", ";", "">;
using write_tsv = configured_write_xsv_plugin<"tsv", "\t", ",", "-">;
using write_ssv = configured_write_xsv_plugin<"ssv", " ", ",", "-">;
using parse_csv = configured_parse_xsv_plugin<"csv", ",", ";", "">;
using parse_tsv = configured_parse_xsv_plugin<"tsv", "\t", ",", "-">;
using parse_ssv = configured_parse_xsv_plugin<"ssv", " ", ",", "-">;
using print_csv = configured_print_xsv_plugin<"csv", ",", ";", "">;
using print_tsv = configured_print_xsv_plugin<"tsv", "\t", ",", "-">;
using print_ssv = configured_print_xsv_plugin<"ssv", " ", ",", "-">;

} // namespace tenzir::plugins::xsv

TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::read_xsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::read_csv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::read_tsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::read_ssv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::write_xsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::write_csv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::write_tsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::write_ssv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::parse_xsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::parse_csv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::parse_tsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::parse_ssv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::print_xsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::print_csv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::print_tsv)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::xsv::print_ssv)
