//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2023 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/arrow_table_slice.hpp>
#include <tenzir/async/pusher.hpp>
#include <tenzir/concept/parseable/tenzir/data.hpp>
#include <tenzir/concept/parseable/to.hpp>
#include <tenzir/metered_push.hpp>
#include <tenzir/multi_series_builder.hpp>
#include <tenzir/multi_series_builder_argument_parser.hpp>
#include <tenzir/nova/array.hpp>
#include <tenzir/nova/bitmap.hpp>
#include <tenzir/nova/bitmap_iteration.hpp>
#include <tenzir/nova/eval.hpp>
#include <tenzir/nova/event_builder.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/nova/function_plugin.hpp>
#include <tenzir/nova/materialize.hpp>
#include <tenzir/nova/type_system.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/series_builder.hpp>
#include <tenzir/tql2/eval.hpp>
#include <tenzir/tql2/plugin.hpp>

#include <string_view>

// Both Boost.Regex and RE2 are used:
//  - Boost.Regex is used for actual grokking
//  - RE2 is used for parsing the patterns we're given
//
// RE2 can't be used for both, because it doesn't support all the regex features
// the built-in patterns need.
//
// Boost.Regex _could_ be used for both, but it's slow, so we're using RE2 where
// we can.
#include <boost/regex.hpp>
#include <caf/make_copy_on_write.hpp>
#include <re2/re2.h>

#include <algorithm>
#include <ranges>
#include <span>
#include <tuple>

namespace caf {
template <>
struct inspector_access<boost::regex> : inspector_access_base<boost::regex> {
  template <typename Inspector>
  static auto apply(Inspector& f, boost::regex& x) {
    auto str = x.str();
    auto result = f.apply(str);
    if constexpr (Inspector::is_loading) {
      x.assign(str);
    }
    return result;
  }
};
} // namespace caf

namespace tenzir::plugins::grok {

namespace {

constexpr std::string_view builtin_patterns_strings[] =
#include "./grok-patterns/patterns.inc"
  ;

enum class capture_type {
  // The three options below (string, int, float)
  // are grok standard options

  // %{::string}
  string,
  // %{::int}
  integer,
  // %{::float}
  floating,

  // Tenzir extension: use simple_data_parser to infer types
  infer,

  // Replacement fields without a NAME, only a SYNTAX
  unnamed,

  // "implicit" named regex capture group,
  // without %{...},
  // but with (?<NAME>...) or (?'NAME'...)
  // Also used when no explicit CONVERSION is set
  implicit,
};

template <typename Inspector>
bool inspect(Inspector& f, capture_type& x) {
  return detail::inspect_enum_str(
    f, x, {"string", "integer", "floating", "infer", "unnamed", "implicit"});
}

struct pattern_store;

struct pattern {
  pattern() = default;

  explicit pattern(std::string p, location loc = location::unknown)
    : raw_pattern(std::move(p)), loc{std::move(loc)} {
  }
  explicit pattern(located<std::string> p)
    : pattern{std::move(p.inner), std::move(p.source)} {
  }

  // Resolve this pattern, using `patterns` pattern store.
  //
  // Replaces %{replacement fields} in `raw_pattern` with the corresponding
  // pattern found in `patterns`. Stores the complete regex in
  // `resolved_pattern`, and all the found named captures (both implicit regex
  // ones like `(?<NAME>EXPRESSION)` and replacement fields) in `named_captures`.
  void resolve(const pattern_store& patterns, bool allow_recursion);

  friend auto inspect(auto& f, pattern& x) -> bool {
    return f.object(x)
      .pretty_name("grok_pattern")
      .fields(f.field("raw", x.raw_pattern),
              f.field("resolved", x.resolved_pattern),
              f.field("named_captures", x.named_captures));
  }

  // The grok pattern itself
  std::string raw_pattern;
  location loc;
  // Resolved regex
  Option<boost::regex> resolved_pattern{None{}};
  // List of all the named captures in `resolved_pattern`
  std::vector<std::pair<std::string, capture_type>> named_captures{};
};

struct pattern_store : public caf::ref_counted {
  pattern_store() = default;

  explicit pattern_store(std::span<const std::string_view> input, location loc,
                         diagnostic_handler& dh) {
    add_multiple(input, loc, dh);
  }

  auto copy() const -> pattern_store* {
    return new pattern_store{patterns};
  }

  void add_multiple(std::span<const std::string_view> input, location loc,
                    diagnostic_handler& dh) {
    for (auto&& in : input) {
      for (auto&& line : detail::split(in, "\n")) {
        add_single(line, loc, dh);
      }
    }
    resolve_all();
  }

  void add_multiple(tenzir::record r, location loc, diagnostic_handler& dh) {
    for (auto& [k, v] : r) {
      if (auto* pv = try_as<std::string>(v)) {
        add_single(k, std::move(*pv), loc, dh);
      } else {
        auto t = type::infer(v);
        diagnostic::error(
          "pattern definition must be a record `string: string`")
          .primary(loc, "pattern `{}` was type `{}`", k,
                   t ? t->kind() : type_kind{})
          .emit(dh);
      }
    }
    resolve_all();
  }

  void
  add_multiple(std::string_view input, location loc, diagnostic_handler& dh) {
    for (auto&& line : detail::split(input, "\n")) {
      add_single(line, loc, dh);
    }
    resolve_all();
  }

  void resolve_all() {
    for (auto& [name, pattern] : patterns) {
      if (pattern.resolved_pattern) {
        continue;
      }
      pattern.resolve(*this, true);
    }
  }

  friend auto inspect(auto& f, pattern_store& x) -> bool {
    return f.apply(x.patterns);
  }

  std::unordered_map<std::string, pattern> patterns{};

private:
  pattern_store(const std::unordered_map<std::string, pattern>& other)
    : patterns(other) {
  }

  void add_single(std::string_view line, location loc, diagnostic_handler& dh);
  void add_single(std::string_view key, std::string pattern, location loc,
                  diagnostic_handler& dh);
};

void pattern::resolve(const pattern_store& patterns, bool allow_recursion) {
  auto is_escaped = []<typename T>(const T* pattern_begin,
                                   const T* match_begin) {
    int backslash_count = 0;
    auto end = std::make_reverse_iterator(pattern_begin);
    for (auto it = std::make_reverse_iterator(match_begin); it != end; ++it) {
      if (*it != '\\') {
        break;
      }
      ++backslash_count;
    }
    // If the number of backslashes before the pattern is odd
    //  (like "\(?<foo>..." or "\\\(?<foo>...")
    //  -> '(' is actually escaped
    //  -> not a named capture, skip
    return (backslash_count % 2) == 1;
  };
  // First, find all "implicit named captures":
  // (?<NAME>EXPRESSION), (?P<NAME>EXPRESSION), or (?'NAME'EXPRESSION),
  // and add them to the list of named captures
  //
  // Boost.Regex doesn't give us a way of iterating through all the named
  // captures in a match_result, and retrieving their names.
  // Only the hashes of the names are stored, so we can only query by-name.
  // We can't query the list of all the names of the captures.
  // Thus, we need to maintain a list of named captures ourselves.
  {
    static const auto expr
      = re2::RE2(R"((\(\?(?:P?<(\w+)>|'(\w+)')))", re2::RE2::Quiet);
    TENZIR_ASSERT(expr.ok());
    re2::StringPiece str_re2{raw_pattern.data(), raw_pattern.size()};
    re2::StringPiece capture{}, name{};
    while (re2::RE2::FindAndConsume(&str_re2, expr, &capture, &name)) {
      if (is_escaped(raw_pattern.data(), capture.data())) {
        continue;
      }
      named_captures.emplace_back(std::string{name}, capture_type::implicit);
    }
  }
  // Then, find all "replacement fields"
  // %{SYNTAX:NAME:CONVERSION},
  // and resolve them
  {
    static const auto expr = re2::RE2("(%{.*?})", re2::RE2::Quiet);
    TENZIR_ASSERT(expr.ok());
    std::string result_pattern{};
    re2::StringPiece str_re2{raw_pattern.data(), raw_pattern.size()};
    const auto* previous_match_end = str_re2.begin();
    re2::StringPiece replacement_field{};
    while (re2::RE2::FindAndConsume(&str_re2, expr, &replacement_field)) {
      if (is_escaped(raw_pattern.data(), replacement_field.data())) {
        continue;
      }
      // RE2 is slow with subpattern captures:
      //  -> get the part inside the {braces} manually
      auto replacement_field_inner
        = replacement_field.substr(2, replacement_field.size() - 3);
      if (replacement_field_inner.empty()) {
        diagnostic::error("invalid replacement field")
          .note("empty fields are disallowed")
          .hint("field: `{}`", std::string{replacement_field})
          .throw_();
      }
      auto elems = detail::split(
        {replacement_field_inner.data(), replacement_field_inner.size()}, ":");
      TENZIR_ASSERT(not elems.empty());
      if (elems.size() > 3) {
        diagnostic::error("invalid replacement field")
          .note("up to three :colon-delimited: fields allowed")
          .hint("field: `{}`", std::string{replacement_field})
          .throw_();
      }
      if (elems[0].empty()) {
        diagnostic::error("invalid replacement field")
          .note("SYNTAX-field can't be empty")
          .hint("field: `{}`", std::string{replacement_field})
          .throw_();
      }
      // Find matching pattern for SYNTAX
      auto syntax = std::string{elems[0]};
      auto subpattern_it = patterns.patterns.find(syntax);
      if (subpattern_it == patterns.patterns.end()) {
        diagnostic::error("invalid replacement field")
          .note("SYNTAX not found")
          .hint("field: `{}`, SYNTAX: `{}`", std::string{replacement_field},
                syntax)
          .throw_();
      }
      auto& subpattern = subpattern_it->second;
      if (not subpattern.resolved_pattern) {
        // SYNTAX hasn't been resolved, recurse
        //
        // Nasty const_cast to allow us to take `patterns` by const-ref.
        //
        // This code path will only be reached when resolving patterns that may
        // reference one another, either built-in or user-provided ones.
        // In these cases, we have exclusive ownership of `patterns`,
        // so we're free to modify it, despite the CoW semantics of `patterns`.
        //
        // If we don't have exclusive ownership, we're resolving the
        // user-provided pattern used for parsing input. That pattern can only
        // reference other patterns that either exist and have already been
        // resolved, or don't exist at all. We thus can never reach here.
        TENZIR_ASSERT(allow_recursion);
        TENZIR_ASSERT(patterns.get_reference_count() == 1);
        const_cast<pattern&>(subpattern).resolve(patterns, allow_recursion);
      }
      auto name = elems.size() > 1 ? std::string{elems[1]} : "";
      if (name.starts_with('[')) {
        // Elastic Common Schema name:
        // [foo][bar] -> foo.bar
        auto parser = +(ignore(parsers::ch<'['>) >> +(parsers::printable - ']')
                        >> ignore(parsers::ch<']'>))
                      >> ~ignore(parsers::ch<'?'>); // Sometimes there's a '?'
                                                    // at the end of the field.
                                                    // I have no idea what that
                                                    // means, so just ignore it.
        std::vector<std::string> items;
        auto f = name.begin();
        bool s = parser(f, name.end(), items);
        if (not s or f != name.end()) {
          diagnostic::error("invalid replacement field")
            .note("invalid NAME")
            .hint("field: `{}`, NAME: `{}`", std::string{replacement_field},
                  name)
            .throw_();
        }
        name = fmt::to_string(fmt::join(items, "."));
      }
      // Handle CONVERSION field, default to `implicit`,
      // which will be turned to `infer` or `string`, based on the `--raw` flag
      capture_type conversion{capture_type::implicit};
      if (elems.size() > 2) {
        if (elems[2] == "infer") {
          conversion = capture_type::infer;
        } else if (elems[2] == "string") {
          conversion = capture_type::string;
        } else if (elems[2] == "int") {
          conversion = capture_type::integer;
        } else if (elems[2] == "long") {
          conversion = capture_type::integer;
        } else if (elems[2] == "float") {
          conversion = capture_type::floating;
        } else {
          diagnostic::error("invalid replacement field")
            .note("invalid CONVERSION")
            .hint("field: `{}`, CONVERSION: `{}`",
                  std::string{replacement_field}, elems[2])
            .throw_();
        }
      }
      const auto get_duplicate_capture_name = [&](const std::string& name) {
        auto&& r = named_captures | std::views::keys;
        return std::ranges::find(r, name).base();
      };
      // Replace the replacement field
      result_pattern.append(previous_match_end, replacement_field.begin());
      if (not name.empty()) {
        // NAME given, save it to named_captures,
        // and replace with (?<NAME>EXPRESSION)
        //
        // Replace any possible previous occurrence with the same name
        // in `named_captures`
        if (auto duplicate_it = get_duplicate_capture_name(name);
            duplicate_it != named_captures.end()) {
          named_captures.erase(duplicate_it);
        }
        named_captures.emplace_back(name, conversion);
        auto replacement
          = fmt::format("(?<{}>{})", name, subpattern.resolved_pattern->str());
        result_pattern.append(replacement);
      } else {
        // No NAME given, use SYNTAX as the name
        if (auto duplicate_it = get_duplicate_capture_name(syntax);
            duplicate_it != named_captures.end()) {
          named_captures.erase(duplicate_it);
        }
        named_captures.emplace_back(syntax, capture_type::unnamed);
        auto replacement = fmt::format("(?<{}>{})", syntax,
                                       subpattern.resolved_pattern->str());
        result_pattern.append(replacement);
      }
      // We'll also have all the same named captures as the subpattern,
      // except if they have a name that we already have saved:
      // we don't want subpattern captures to overwrite anything we have in the
      // main pattern.
      //
      // We expect `named_captures` to be quite small, so O(n) lookup is okay
      std::ranges::copy_if(subpattern.named_captures,
                           std::back_inserter(named_captures),
                           [&](const auto& capture) {
                             return get_duplicate_capture_name(capture.first)
                                    == named_captures.end();
                           });
      previous_match_end = replacement_field.end();
    }
    result_pattern.append(previous_match_end, str_re2.end());
    resolved_pattern.emplace(result_pattern, boost::regex_constants::no_except);
    if (resolved_pattern->empty()) {
      diagnostic::error("invalid regular expression")
        .hint("regex: `{}`", result_pattern)
        .throw_();
    }
  }
}

void pattern_store::add_single(std::string_view key, std::string pat,
                               location loc, diagnostic_handler& dh) {
  const auto [it, inserted]
    = patterns.insert_or_assign(std::string{key}, pattern{std::move(pat), loc});
  if (not inserted) {
    diagnostic::warning(
      "grok pattern `{}` is already defined and will be overwritten", key)
      .primary(loc)
      .emit(dh);
  }
}

void pattern_store::add_single(std::string_view line, location loc,
                               diagnostic_handler& dh) {
  if (line.empty()) {
    return;
  }
  if (line.starts_with('#')) {
    return;
  }
  auto parts = detail::split(line, " ", 1);
  if (parts.size() < 2) {
    diagnostic::error("pattern definition should have the form `NAME PATTERN`")
      .primary(loc)
      .emit(dh);
  }
  return add_single(parts[0], std::string{parts[1]}, loc, dh);
}

auto& get_builtin_pattern_store(diagnostic_handler& dh) {
  // Using CoW to avoid copying the builtin patterns unless we need to
  static auto store = caf::make_copy_on_write<pattern_store>(
    std::span{builtin_patterns_strings}, location::unknown, dh);
  return store;
}

class grok_parser final {
public:
  grok_parser() = default;

  using pattern_definitions_type
    = Option<std::variant<located<std::string>, located<record>>>;

  grok_parser(pattern_definitions_type pattern_definitions,
              located<std::string> pattern, bool indexed_captures,
              bool include_unnamed, multi_series_builder::options opts,
              diagnostic_handler& dh)
    : patterns_{get_builtin_pattern_store(dh)},
      input_pattern_{std::move(pattern)},
      indexed_captures_{indexed_captures},
      include_unnamed_{include_unnamed},
      opts_{std::move(opts)} {
    if (pattern_definitions) {
      match(*pattern_definitions, [&](auto& def) {
        patterns_.unshared().add_multiple(std::move(def.inner), def.source, dh);
      });
    }
    TENZIR_ASSERT_EXPENSIVE(std::ranges::all_of(
      patterns_->patterns | std::views::values, [](const auto& p) -> bool {
        return p.resolved_pattern.has_value();
      }));
    input_pattern_.resolve(*patterns_, false);
    TENZIR_ASSERT(input_pattern_.resolved_pattern);
  }

  auto parse_line(multi_series_builder& builder, diagnostic_handler& dh,
                  std::string_view line) const -> bool {
    auto matches = boost::cmatch{};
    try {
      if (not boost::regex_match(line.begin(), line.end(), matches,
                                 *input_pattern_.resolved_pattern)) {
        diagnostic::warning("pattern could not be matched")
          .hint("input: `{}`", line)
          .hint("pattern: `{}`", input_pattern_.resolved_pattern->str())
          .primary(input_pattern_.loc)
          .emit(dh);
        builder.null();
        return false;
      }
    } catch (const boost::regex_error& e) {
      if (e.code() != boost::regex_constants::error_complexity) {
        throw;
      }
      diagnostic::warning("failed to apply grok pattern due to its complexity")
        .note("example input: {:?}", line)
        .hint("try to simplify or optimize your grok pattern")
        .hint("pattern: `{}`", input_pattern_.resolved_pattern->str())
        .primary(input_pattern_.loc)
        .emit(dh);
      builder.null();
      return false;
    }
    auto record = builder.record();
    auto add_field = [&](std::string_view name, const boost::csub_match& match,
                         capture_type type) {
      if (not match.matched) {
        if (type != capture_type::unnamed or include_unnamed_) {
          record.field(name).null();
        }
        return;
      }
      switch (type) {
        case capture_type::unnamed:
          if (not include_unnamed_) {
            return;
          }
          [[fallthrough]];
        case capture_type::implicit:
          record.field(name).data_unparsed(match.str());
          return;
        case capture_type::infer:
          record.field(name).data_unparsed(
            std::string_view{match.first, match.second});
          return;
        case capture_type::string:
          record.field(name).data(std::string{match.first, match.second});
          return;
        case capture_type::integer:
          if (auto r = to<int64_t>(match.str())) {
            record.field(name).data(*r);
            return;
          }
          // TODO: Should this be a warning?
          record.field(name).null();
          return;
        case capture_type::floating:
          if (auto r = to<double>(match.str())) {
            record.field(name).data(*r);
            return;
          }
          record.field(name).null();
          return;
      }
      TENZIR_UNREACHABLE();
    };
    if (indexed_captures_) {
      for (int i = 0; i < static_cast<int>(
                        input_pattern_.resolved_pattern->mark_count() + 1);
           ++i) {
        const auto& match = matches[i];
        // Find the same capture as a named capture,
        // to get the name and conversion type to use.
        // If there isn't a matching named capture,
        // use the (stringified) index as the field name
        if (auto named_capture_it
            = std::ranges::find_if(input_pattern_.named_captures,
                                   [&](const auto& elem) {
                                     const auto& other_match
                                       = matches[elem.first];
                                     return match == other_match;
                                   });
            named_capture_it != input_pattern_.named_captures.end()) {
          const auto& [name, type] = *named_capture_it;
          TENZIR_ASSERT(not name.empty());
          add_field(name, match, type);
        } else {
          const auto type = capture_type::implicit;
          add_field(std::to_string(i), match, type);
        }
      }
    } else {
      for (auto&& [name, type] : input_pattern_.named_captures) {
        TENZIR_ASSERT(not name.empty());
        add_field(name, matches[name], type);
      }
    }
    return true;
  }

  auto string_fields(std::string_view unflatten_separator) const
    -> std::vector<std::vector<std::string>> {
    auto result = std::vector<std::vector<std::string>>{};
    for (auto const& [name, type] : input_pattern_.named_captures) {
      if (type != capture_type::string) {
        continue;
      }
      auto path = std::vector<std::string>{};
      if (unflatten_separator.empty()) {
        path.push_back(name);
      } else {
        for (auto segment : detail::split(name, unflatten_separator)) {
          path.emplace_back(segment);
        }
      }
      result.push_back(std::move(path));
    }
    return result;
  }

  auto parse_line(nova::EventBuilder& builder, diagnostic_handler& dh,
                  std::string_view line) const -> bool {
    auto matches = boost::cmatch{};
    try {
      if (not boost::regex_match(line.begin(), line.end(), matches,
                                 *input_pattern_.resolved_pattern)) {
        diagnostic::warning("pattern could not be matched")
          .hint("input: `{}`", line)
          .hint("pattern: `{}`", input_pattern_.resolved_pattern->str())
          .primary(input_pattern_.loc)
          .emit(dh);
        return false;
      }
    } catch (boost::regex_error const& error) {
      if (error.code() != boost::regex_constants::error_complexity) {
        throw;
      }
      diagnostic::warning("failed to apply grok pattern due to its complexity")
        .note("example input: {:?}", line)
        .hint("try to simplify or optimize your grok pattern")
        .hint("pattern: `{}`", input_pattern_.resolved_pattern->str())
        .primary(input_pattern_.loc)
        .emit(dh);
      return false;
    }
    auto event = builder.event();
    auto add_field = [&](std::string_view name,
                         boost::csub_match const& capture, capture_type type) {
      if (type == capture_type::unnamed and not include_unnamed_) {
        return;
      }
      if (not capture.matched) {
        event.field(name).null();
        return;
      }
      auto value = std::string_view{capture.first, capture.second};
      switch (type) {
        case capture_type::unnamed:
        case capture_type::implicit:
        case capture_type::infer:
          event.field(name).data_unparsed(value);
          return;
        case capture_type::string:
          event.field(name).data(value);
          return;
        case capture_type::integer:
          if (auto parsed = to<int64_t>(value)) {
            event.field(name).data(*parsed);
          } else {
            event.field(name).null();
          }
          return;
        case capture_type::floating:
          if (auto parsed = to<double>(value)) {
            event.field(name).data(*parsed);
          } else {
            event.field(name).null();
          }
          return;
      }
      TENZIR_UNREACHABLE();
    };
    if (indexed_captures_) {
      auto count = input_pattern_.resolved_pattern->mark_count() + 1;
      for (auto index = size_t{0}; index < count; ++index) {
        auto const& capture = matches[index];
        auto named = std::ranges::find_if(
          input_pattern_.named_captures, [&](auto const& item) {
            return capture == matches[item.first];
          });
        if (named != input_pattern_.named_captures.end()) {
          add_field(named->first, capture, named->second);
        } else {
          add_field(std::to_string(index), capture, capture_type::implicit);
        }
      }
    } else {
      for (auto const& [name, type] : input_pattern_.named_captures) {
        add_field(name, matches[name], type);
      }
    }
    return true;
  }

  auto parse_strings(const arrow::StringArray& input,
                     diagnostic_handler& dh) const -> std::vector<series> {
    auto tdh = transforming_diagnostic_handler{
      dh, [](auto diag) {
        diag.message = fmt::format("grok parser: {}", diag.message);
        return diag;
      }};
    auto builder = multi_series_builder{opts_, tdh};
    for (auto&& line : values(string_type{}, input)) {
      if (not line) {
        builder.null();
        continue;
      }
      parse_line(builder, tdh, *line);
    }
    return builder.finalize();
  }

  friend auto inspect(auto& f, grok_parser& x) -> bool {
    auto get_patterns = [&x]() -> decltype(auto) {
      return *x.patterns_;
    };
    auto set_patterns = [&x](auto p) {
      x.patterns_ = caf::make_copy_on_write<pattern_store>(p);
      return true;
    };
    return f.object(x)
      .pretty_name("grok_parser")
      .fields(f.field("patterns", get_patterns, set_patterns),
              f.field("input_pattern", x.input_pattern_),
              f.field("indexed_captures", x.indexed_captures_),
              f.field("include_unnamed", x.include_unnamed_),
              f.field("opts", x.opts_));
  }

private:
  // FIXME: The CoW semantics aren't really being taken advantage of here,
  // because inspect() has to create a copy of this every time.
  caf::intrusive_cow_ptr<pattern_store> patterns_{
    caf::make_copy_on_write<pattern_store>()};
  pattern input_pattern_{};
  bool indexed_captures_{false};
  bool include_unnamed_{false};
  multi_series_builder::options opts_;
};

auto extract_pattern_definitions(Option<located<data>> expr,
                                 diagnostic_handler& dh)
  -> failure_or<grok_parser::pattern_definitions_type> {
  if (not expr) {
    return grok_parser::pattern_definitions_type{};
  }
  auto loc = expr->source;
  return match(
    expr->inner,
    [&](std::string const& s)
      -> failure_or<grok_parser::pattern_definitions_type> {
      return located{std::string{s}, loc};
    },
    [&](record const& r) -> failure_or<grok_parser::pattern_definitions_type> {
      return located{record{r}, loc};
    },
    [&](auto const& v) -> failure_or<grok_parser::pattern_definitions_type> {
      auto t = type::infer(v);
      diagnostic::error("`pattern_definitions` must be `{}` or `{}`",
                        type{string_type{}}.kind(), type{record_type{}}.kind())
        .primary(loc, "got `{}`", t ? t->kind() : type_kind{})
        .emit(dh);
      return failure::promise();
    });
}

auto extract_pattern_definitions(Option<ast::expression> expr, session ctx)
  -> failure_or<grok_parser::pattern_definitions_type> {
  if (not expr) {
    return grok_parser::pattern_definitions_type{};
  }
  TRY(auto d, const_eval(*expr, ctx));
  return extract_pattern_definitions(Option{std::move(d)}, ctx);
}

auto make_grok_parser(located<std::string> pattern,
                      Option<located<data>> pattern_definitions,
                      bool indexed_captures, bool include_unnamed,
                      multi_series_builder::options opts,
                      diagnostic_handler& dh) -> failure_or<grok_parser> {
  TRY(auto pattern_defs,
      extract_pattern_definitions(std::move(pattern_definitions), dh));
  try {
    return grok_parser{std::move(pattern_defs), std::move(pattern),
                       indexed_captures,        include_unnamed,
                       std::move(opts),         dh};
  } catch (diagnostic& diag) {
    std::move(diag).modify().emit(dh);
    return failure::promise();
  }
}

struct ReadGrokArgs {
  location operator_location = location::unknown;
  located<std::string> pattern;
  Option<located<data>> pattern_definitions;
  bool indexed_captures = false;
  bool include_unnamed = false;
  multi_series_builder::options msb_options = {};
};

class ReadGrok final : public Operator<chunk_ptr, table_slice> {
public:
  explicit ReadGrok(ReadGrokArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    auto noop_dh = null_diagnostic_handler{};
    auto parser = make_grok_parser(
      args_.pattern,
      args_.pattern_definitions ? Option{*args_.pattern_definitions} : None{},
      args_.indexed_captures, args_.include_unnamed, args_.msb_options,
      noop_dh);
    if (not parser) {
      co_return;
    }
    dh_.emplace(ctx.dh(), [loc = args_.operator_location](diagnostic diag) {
      if (not diag.has_location()) {
        diag.annotations.emplace_back(true, std::string{}, loc);
      }
      return diag;
    });
    parser_.emplace(std::move(*parser));
    builder_.emplace(args_.msb_options, *dh_);
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_await pusher_.wait();
    co_return {};
  }

  auto process_task(Any, Push<table_slice>& push, OpCtx&)
    -> Task<void> override {
    TENZIR_ASSERT(builder_);
    co_await pusher_.push(builder_->yield_ready_as_table_slice(), push);
  }

  auto process(chunk_ptr input, Push<table_slice>& push, OpCtx&)
    -> Task<void> override {
    if (not parser_ or not builder_) {
      co_return;
    }
    auto* begin = reinterpret_cast<char const*>(input->data());
    auto const* end = begin + input->size();
    if (ended_on_carriage_return_ and *begin == '\n') {
      ++begin;
    }
    ended_on_carriage_return_ = false;
    auto now = multi_series_builder::clock::now();
    for (auto current = begin; current != end; ++current) {
      if (*current != '\n' and *current != '\r') {
        continue;
      }
      if (buffer_.empty()) {
        process_line({begin, current});
      } else {
        buffer_.append(begin, current);
        process_line(buffer_);
        buffer_.clear();
      }
      co_await pusher_.push(builder_->yield_ready_as_table_slice(now), push);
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
    co_await pusher_.push(builder_->yield_ready_as_table_slice(now), push);
  }

  auto finalize(Push<table_slice>& push, OpCtx&)
    -> Task<FinalizeBehavior> override {
    if (not parser_ or not builder_) {
      co_return FinalizeBehavior::done;
    }
    if (not buffer_.empty()) {
      process_line(buffer_);
      buffer_.clear();
    }
    for (auto& slice : builder_->finalize_as_table_slice()) {
      co_await push(std::move(slice));
    }
    co_return FinalizeBehavior::done;
  }

  auto prepare_snapshot(Push<table_slice>& push, OpCtx&)
    -> Task<void> override {
    TENZIR_ASSERT(builder_);
    for (auto& slice : builder_->finalize_as_table_slice()) {
      co_await push(std::move(slice));
    }
  }

  auto snapshot(Serde& serde) -> void override {
    serde("buffer", buffer_);
    serde("ended_on_carriage_return", ended_on_carriage_return_);
  }

private:
  auto process_line(std::string_view line) -> void {
    TENZIR_ASSERT(parser_);
    TENZIR_ASSERT(builder_);
    TENZIR_ASSERT(dh_);
    if (not parser_->parse_line(*builder_, *dh_, line)) {
      builder_->remove_last();
    }
  }

  ReadGrokArgs args_;
  Option<grok_parser> parser_;
  Option<transforming_diagnostic_handler> dh_;
  Option<multi_series_builder> builder_;
  std::string buffer_;
  bool ended_on_carriage_return_ = false;
  SeriesPusher pusher_;
};

class ReadGrokEvents final : public Operator<chunk_ptr, nova::Events> {
public:
  explicit ReadGrokEvents(ReadGrokArgs args)
    : args_{std::move(args)}, timeout_{args_.msb_options.settings.timeout} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    dh_.emplace(ctx.dh(), [loc = args_.operator_location](diagnostic diag) {
      if (not diag.has_location()) {
        diag.annotations.emplace_back(true, std::string{}, loc);
      }
      return diag;
    });
    auto noop_dh = null_diagnostic_handler{};
    auto parser = make_grok_parser(
      args_.pattern,
      args_.pattern_definitions ? Option{*args_.pattern_definitions} : None{},
      args_.indexed_captures, args_.include_unnamed, args_.msb_options,
      noop_dh);
    if (not parser) {
      done_ = true;
      co_return;
    }
    parser_ = std::move(parser).unwrap();
    auto settings = nova::event_builder_settings(args_.msb_options);
    settings.infer_numbers = true;
    settings.string_fields
      = parser_->string_fields(settings.unflatten_separator);
    auto builder = nova::EventBuilder::make(std::move(settings), *dh_);
    if (not builder) {
      done_ = true;
      co_return;
    }
    builder_ = std::move(builder).unwrap();
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_await timeout_.wait();
    co_return {};
  }

  auto process_task(Any, Push<nova::Events>& downstream, OpCtx&)
    -> Task<void> override {
    auto push = IngressPush{downstream, ingress_events_};
    if (timeout_.poll(rows())) {
      co_await flush(push);
    }
  }

  auto process(chunk_ptr input, Push<nova::Events>& downstream, OpCtx&)
    -> Task<void> override {
    if (done_ or not input or input->size() == 0) {
      co_return;
    }
    ingress_bytes_.add(input->size());
    auto push = IngressPush{downstream, ingress_events_};
    auto const* begin = reinterpret_cast<char const*>(input->data());
    auto const* const end = begin + input->size();
    if (ended_on_carriage_return_ and *begin == '\n') {
      ++begin;
    }
    ended_on_carriage_return_ = false;
    for (auto const* current = begin; current != end; ++current) {
      if (*current != '\n' and *current != '\r') {
        continue;
      }
      if (buffer_.empty()) {
        process_line({begin, current});
      } else {
        buffer_.append(begin, current);
        process_line(buffer_);
        buffer_.clear();
      }
      if (std::cmp_greater_equal(
            rows(), args_.msb_options.settings.desired_batch_size)) {
        co_await flush(push);
      }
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
    if (timeout_.poll(rows())) {
      co_await flush(push);
    }
  }

  auto finalize(Push<nova::Events>& downstream, OpCtx&)
    -> Task<FinalizeBehavior> override {
    auto push = IngressPush{downstream, ingress_events_};
    if (not builder_) {
      co_return FinalizeBehavior::done;
    }
    if (not buffer_.empty()) {
      process_line(buffer_);
      buffer_.clear();
    }
    co_await flush(push);
    co_return FinalizeBehavior::done;
  }

  auto prepare_snapshot(Push<nova::Events>& downstream, OpCtx&)
    -> Task<void> override {
    auto push = IngressPush{downstream, ingress_events_};
    co_await flush(push);
  }

  auto snapshot(Serde& serde) -> void override {
    serde("buffer", buffer_);
    serde("ended_on_carriage_return", ended_on_carriage_return_);
    serde("done", done_);
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  auto rows() const -> size_t {
    return builder_ ? static_cast<size_t>(builder_->length()) : 0;
  }

  auto flush(Push<nova::Events>& push) -> Task<void> {
    if (rows() == 0) {
      co_return;
    }
    auto events = builder_->finish();
    timeout_.reset();
    co_await push(std::move(events));
  }

  auto process_line(std::string_view line) -> void {
    std::ignore = parser_->parse_line(*builder_, *dh_, line);
  }

  ReadGrokArgs args_;
  BatchTimeout timeout_;
  Option<grok_parser> parser_;
  Option<transforming_diagnostic_handler> dh_;
  Option<nova::EventBuilder> builder_;
  std::string buffer_;
  bool ended_on_carriage_return_ = false;
  bool done_ = false;
  Meter ingress_bytes_;
  Meter ingress_events_;
};

class read_grok_plugin : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "read_grok";
  }

  auto describe() const -> Description override {
    auto defaults = ReadGrokArgs{};
    defaults.msb_options.settings.default_schema_name = "tenzir.grok";
    auto d
      = Describer<ReadGrokArgs, ReadGrok, ReadGrokEvents>{std::move(defaults)};
    d.operator_location(&ReadGrokArgs::operator_location);
    auto pattern = d.positional("pattern", &ReadGrokArgs::pattern);
    auto pattern_definitions
      = d.named("pattern_definitions", &ReadGrokArgs::pattern_definitions,
                "record|string");
    auto indexed_captures
      = d.named("indexed_captures", &ReadGrokArgs::indexed_captures);
    auto include_unnamed
      = d.named("include_unnamed", &ReadGrokArgs::include_unnamed);
    auto msb = add_msb_to_describer(d, &ReadGrokArgs::msb_options);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      msb(ctx);
      nova::validate_event_builder_options(msb, ctx);
      auto grok_pattern = ctx.get(pattern);
      if (not grok_pattern) {
        return {};
      }
      auto opts = multi_series_builder::options{};
      opts.settings.default_schema_name = "tenzir.grok";
      std::ignore
        = make_grok_parser(*grok_pattern, ctx.get(pattern_definitions),
                           ctx.get(indexed_captures).value_or(false),
                           ctx.get(include_unnamed).value_or(false),
                           std::move(opts), ctx);
      return {};
    });
    return d.without_optimize();
  }
};

struct ParseGrokArgs {
  nova::ValueArgument input;
  located<std::string> pattern;
  Option<nova::ConstantArgument> pattern_definitions;
  bool indexed_captures = false;
  bool include_unnamed = false;
  nova::EventBuilder::Settings settings;
  /// The parser, built from the constant arguments in `validate`.
  Option<grok_parser> parser;
  location call;
};

struct ParseGrokFunction {
  static auto eval(ParseGrokArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    TENZIR_ASSERT(args.parser);
    auto const& mask = frame.mask();
    auto const length = args.input.data.length();
    auto strings = args.input.data.get_alternative<nova::String>();
    auto nulls = args.input.data.get_alternative<nova::Null>();
    auto accepted = nova::storage::BitMap{length, false};
    if (strings) {
      accepted = accepted | strings->present;
    }
    if (nulls) {
      accepted = accepted | nulls->present;
    }
    if (auto invalid = mask.and_not(accepted); invalid.any()) {
      auto row = *nova::storage::true_bits(invalid).begin();
      match(args.input.data.get(row), [&]<class T>(nova::RowView<T>) {
        diagnostic::warning("expected string, got `{}`",
                            nova::Type<T>::static_name)
          .primary(args.input.source)
          .emit(frame);
      });
    }
    auto dh = transforming_diagnostic_handler{
      frame.dh(), [call = args.call](diagnostic diag) {
        diag.message = fmt::format("grok parser: {}", diag.message);
        if (call and not diag.has_location()) {
          diag.annotations.emplace_back(true, std::string{}, call);
        }
        return diag;
      }};
    auto builder = nova::EventBuilder::make_prevalidated(args.settings, dh);
    for (auto row = nova::storage::Index{0}; row < length; ++row) {
      if (not mask.get(row)) {
        builder.skip();
        continue;
      }
      if (not strings or not strings->present.get(row)) {
        builder.value().null();
        continue;
      }
      auto const line = std::string_view{*strings->data.get(row)};
      if (not args.parser->parse_line(builder, dh, line)) {
        // The parser emitted the warning, but did not start a row.
        builder.value().null();
      }
    }
    return builder.finish_data();
  }
};

class parse_grok_plugin final : public virtual nova::FunctionPlugin {
public:
  auto name() const -> std::string override {
    return "parse_grok";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<ParseGrokArgs, ParseGrokFunction>{};
    d.positional("input", &ParseGrokArgs::input, "string");
    d.positional("pattern", &ParseGrokArgs::pattern);
    d.named("pattern_definitions", &ParseGrokArgs::pattern_definitions,
            "record|string");
    d.named("indexed_captures", &ParseGrokArgs::indexed_captures);
    d.named("include_unnamed", &ParseGrokArgs::include_unnamed);
    d.call_location(&ParseGrokArgs::call);
    auto event_builder
      = nova::add_event_builder_to_describer(d, &ParseGrokArgs::settings);
    d.validate(
      [event_builder](ParseGrokArgs& args,
                      nova::FunctionValidateCtx& ctx) -> failure_or<void> {
        TRY(event_builder(args, ctx));
        auto pattern_definitions = Option<located<data>>{};
        if (args.pattern_definitions) {
          pattern_definitions
            = located{nova::materialize_legacy(args.pattern_definitions->inner),
                      args.pattern_definitions->source};
        }
        TRY(auto parser,
            make_grok_parser(args.pattern, std::move(pattern_definitions),
                             args.indexed_captures, args.include_unnamed,
                             multi_series_builder::options{}, ctx));
        args.settings.infer_numbers = true;
        args.settings.string_fields
          = parser.string_fields(args.settings.unflatten_separator);
        args.parser = std::move(parser);
        return {};
      });
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto input = ast::expression{};
    auto pattern = located<std::string>{};
    auto indexed_captures = false;
    auto include_unnamed = false;
    auto pattern_definitions_expression = Option<ast::expression>{};

    auto parser = argument_parser2::function("parse_grok");
    parser.positional("input", input, "string");
    parser.positional("pattern", pattern);
    parser.named("pattern_definitions", pattern_definitions_expression,
                 "record|string");
    parser.named("indexed_captures", indexed_captures);
    parser.named("include_unnamed", include_unnamed);
    auto msb_parser = multi_series_builder_argument_parser{};
    msb_parser.add_policy_to_parser(parser);
    msb_parser.add_settings_to_parser(
      parser, true, multi_series_builder_argument_parser::merge_option::hidden);
    TRY(parser.parse(inv, ctx));
    TRY(auto pattern_definitions,
        extract_pattern_definitions(std::move(pattern_definitions_expression),
                                    ctx));
    TRY(auto msb_opts, msb_parser.get_options(ctx));
    try {
      auto p = grok_parser{
        std::move(pattern_definitions),
        std::move(pattern),
        indexed_captures,
        include_unnamed,
        std::move(msb_opts),
        ctx.dh(),
      };
      return function_use::make([input = std::move(input), parser
                                                           = std::move(p)](
                                  evaluator eval, session ctx) -> multi_series {
        return map_series(eval(input), [&](series values) -> multi_series {
          if (values.type.kind().is<null_type>()) {
            return values;
          }
          auto strings = try_as<arrow::StringArray>(&*values.array);
          if (not strings) {
            diagnostic::warning("expected string, got `{}`", values.type.kind())
              .primary(input)
              .emit(ctx);
            return series::null(null_type{}, values.length());
          }
          auto output = parser.parse_strings(*strings, ctx.dh());
          return multi_series{std::move(output)};
        });
      });
    } catch (diagnostic& diag) {
      std::move(diag).modify().emit(ctx);
      return failure::promise();
    } catch (...) {
      throw;
    }
  }
};

} // namespace

} // namespace tenzir::plugins::grok

TENZIR_REGISTER_PLUGIN(tenzir::plugins::grok::read_grok_plugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::grok::parse_grok_plugin)
