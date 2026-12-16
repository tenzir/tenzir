//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors

#include "tenzir/package.hpp"

#include "tenzir/concept/parseable/core.hpp"
#include "tenzir/concept/parseable/string/char_class.hpp"
#include "tenzir/config.hpp"
#include "tenzir/data.hpp"
#include "tenzir/detail/narrow.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/detail/tql_frontmatter.hpp"
#include "tenzir/file.hpp"
#include "tenzir/location.hpp"
#include "tenzir/module.hpp"
#include "tenzir/source.hpp"
#include "tenzir/tql2/ast.hpp"
#include "tenzir/tql2/parser.hpp"
#include "tenzir/tql2/registry.hpp"
#include "tenzir/tql2/resolve.hpp"
#include "tenzir/tql2/tokens.hpp"
#include "tenzir/type.hpp"

#include <caf/typed_event_based_actor.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <limits>
#include <ranges>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>

namespace tenzir {

namespace {

// Similar to the regular TQL identifier parser, but it also allows dashes
// because they are used in many package names in the library before we
// introduced user defined operators in packages.
auto is_valid_package_identifier(std::string_view value) -> bool {
  constexpr auto package_identifier_tail = parsers::alnum | '_' | '-';
  constexpr auto package_identifier_head = parsers::alpha | '_';
  constexpr auto package_identifier
    = package_identifier_head >> *package_identifier_tail;
  if (not package_identifier(value)) {
    return false;
  }
  // Code calls a package by its module name, so the tokenizer has to read
  // that as one identifier, rather than as a keyword such as `if` or `_`.
  auto module = package_module_name(value);
  auto tokens = tokenize_permissive(module);
  return tokens.size() == 1 and tokens.front().kind == token_kind::identifier
         and tokens.front().end == module.size();
}

auto should_ignore_package_key(std::string_view section, std::string_view key)
  -> bool {
  // `metadata` is package-spec data for external tools, `snippets` is a legacy
  // library field superseded by `examples`, `keywords` is the free-form list
  // that catalogs find and filter packages by, superseding `categories`, and
  // `labels` comes from configured pipelines.
  return (section == "package"
          and (key == "metadata" or key == "snippets" or key == "keywords"))
         or (section == "pipeline" and key == "labels");
}

auto unknown_package_key_error(std::string_view section, std::string_view key)
  -> caf::error {
  return diagnostic::error("unknown key `{}` in {} definition", key, section)
    .note("invalid package definition")
    .hint("use the top-level `metadata` key for package data")
    .to_error();
}

auto check_unknown_package_key(std::string_view section, std::string_view key)
  -> caf::expected<void> {
  if (should_ignore_package_key(section, key)) {
    return {};
  }
  return unknown_package_key_error(section, key);
}

} // namespace

#define TRY_CONVERT_TO_STRING(name, field)                                     \
  if (key == #name) {                                                          \
    const auto* null = try_as<caf::none_t>(&value);                            \
    if (null) {                                                                \
      result.field = None{};                                                   \
      continue;                                                                \
    }                                                                          \
    /* Convert back to yaml because we don't have access to the raw input      \
       here, and that has the highest chance of round-tripping correctly. */   \
    auto maybe_string = to_yaml(materialize(value));                           \
    if (not maybe_string) {                                                    \
      return diagnostic::error("failed to convert " #name " to string")        \
        .note("due to error: {}", maybe_string.error())                        \
        .to_error();                                                           \
    }                                                                          \
    result.field = *maybe_string;                                              \
    continue;                                                                  \
  }

#define TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT_2(name, name_key)                 \
  if (key == std::string_view{name_key}) {                                     \
    const auto* null = try_as<caf::none_t>(&value);                            \
    if (null) {                                                                \
      result.name = None{};                                                    \
      continue;                                                                \
    }                                                                          \
    const auto* id = try_as<std::string_view>(&value);                         \
    if (not id) {                                                              \
      return diagnostic::error(#name " must be a string")                      \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    result.name = std::string{*id};                                            \
    continue;                                                                  \
  }

#define TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(name)                             \
  TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT_2(name, #name)

#define TRY_ASSIGN_STRING_TO_RESULT(name)                                      \
  if (key == #name) {                                                          \
    const auto* id = try_as<std::string_view>(&value);                         \
    if (not id) {                                                              \
      return diagnostic::error(#name " must be a string")                      \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    result.name = std::string{*id};                                            \
    continue;                                                                  \
  }

#define TRY_ASSIGN_BOOL_TO_RESULT(name)                                        \
  if (key == #name) {                                                          \
    const auto* x = try_as<view<bool>>(&value);                                \
    if (not x) {                                                               \
      return diagnostic::error(#name " must be a bool").to_error();            \
    }                                                                          \
    result.name = *x;                                                          \
    continue;                                                                  \
  }

#define TRY_ASSIGN_RECORD_TO_RESULT(name)                                      \
  if (key == #name) {                                                          \
    auto const* x = try_as<view<record>>(&value);                              \
    if (not x) {                                                               \
      return diagnostic::error(#name " must be a record")                      \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    result.name = materialize(*x);                                             \
    continue;                                                                  \
  }

#define TRY_ASSIGN_MAP_TO_RESULT(name, value_type)                             \
  if (key == #name) {                                                          \
    const auto* x = try_as<view<record>>(&value);                              \
    if (not x) {                                                               \
      return diagnostic::error(#name " must be a record")                      \
        .note("got {}", value)                                                 \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    for (auto const& [key, value] : *x) {                                      \
      auto const* value_record = try_as<view<record>>(&value);                 \
      if (not value_record) {                                                  \
        return diagnostic::error(#name " values must be records")              \
          .note("while parsing key {} for field " #name, key)                  \
          .note("invalid package definition")                                  \
          .to_error();                                                         \
      }                                                                        \
      auto parsed_value = value_type::parse(*value_record);                    \
      if (not parsed_value) {                                                  \
        return diagnostic::error(parsed_value.error())                         \
          .note("while parsing key {} for field " #name, key)                  \
          .note("invalid package definition")                                  \
          .to_error();                                                         \
      }                                                                        \
      result.name[std::string{key}] = *parsed_value;                           \
    }                                                                          \
    continue;                                                                  \
  }

#define TRY_ASSIGN_NESTED_MAP_TO_RESULT(name, value_type)                      \
  if (key == #name) {                                                          \
    const auto* x = try_as<view<record>>(&value);                              \
    if (not x) {                                                               \
      return diagnostic::error(#name " must be a record")                      \
        .note("got {}", value)                                                 \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    for (auto const& [key, value] : *x) {                                      \
      auto const* value_record = try_as<view<record>>(&value);                 \
      if (not value_record) {                                                  \
        return diagnostic::error(#name " values must be records")              \
          .note("while parsing key {} for field " #name, key)                  \
          .note("invalid package definition")                                  \
          .to_error();                                                         \
      }                                                                        \
      auto parsed_value = value_type::parse(*value_record);                    \
      if (not parsed_value) {                                                  \
        return diagnostic::error(parsed_value.error())                         \
          .note("while parsing key {} for field " #name, key)                  \
          .note("invalid package definition")                                  \
          .to_error();                                                         \
      }                                                                        \
      auto components = detail::split(key, "::");                              \
      TENZIR_ASSERT(not components.empty());                                   \
      auto path = std::vector<std::string>{};                                  \
      std::transform(components.begin(), components.end(),                     \
                     std::back_inserter(path), [](auto component) {            \
                       return std::string{component};                          \
                     });                                                       \
      result.name[std::move(path)] = *parsed_value;                            \
    }                                                                          \
    continue;                                                                  \
  }

#define TRY_ASSIGN_STRINGMAP_TO_RESULT(name)                                   \
  if (key == #name) {                                                          \
    const auto* x = try_as<view<record>>(&value);                              \
    if (not x) {                                                               \
      return diagnostic::error(#name " must be a record")                      \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    for (auto const& [key, value] : *x) {                                      \
      auto const* value_string = try_as<std::string_view>(&value);             \
      if (not value_string) {                                                  \
        return diagnostic::error(#name " values must be strings")              \
          .note("while parsing key {} for field " #name, key)                  \
          .note("invalid package definition")                                  \
          .to_error();                                                         \
      }                                                                        \
      result.name[std::string{key}] = std::string{*value_string};              \
    }                                                                          \
    continue;                                                                  \
  }

#define TRY_ASSIGN_STRINGMAP_CONVERSION_TO_RESULT(name)                        \
  if (key == #name) {                                                          \
    const auto* x = try_as<view<record>>(&value);                              \
    if (not x) {                                                               \
      return diagnostic::error(#name " must be a record")                      \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    for (auto const& [key, value] : *x) {                                      \
      /* Convert back to yaml because we don't have access to the raw input    \
         here, and that has the highest chance of round-tripping correctly. */ \
      auto maybe_string = to_yaml(materialize(value));                         \
      if (not maybe_string) {                                                  \
        return diagnostic::error("failed to convert " #name " to string")      \
          .note("due to error: {}", maybe_string.error())                      \
          .to_error();                                                         \
      }                                                                        \
      result.name[std::string{key}] = *maybe_string;                           \
    }                                                                          \
    continue;                                                                  \
  }

#define REQUIRED_FIELD(path)                                                   \
  if (result.path.empty()) {                                                   \
    return diagnostic::error(#path " must be provided")                        \
      .note("invalid package definition")                                      \
      .to_error();                                                             \
  }

#define TRY_ASSIGN_STRUCTURE_TO_RESULT(name, type)                             \
  if (key == #name) {                                                          \
    const auto* x = try_as<view<record>>(&value);                              \
    if (not x) {                                                               \
      return diagnostic::error(#name " values must be records")                \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    auto parsed = type::parse(*x);                                             \
    if (not parsed) {                                                          \
      return diagnostic::error(parsed.error())                                 \
        .note("while parsing key {} for field " #name, key)                    \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    result.name = *parsed;                                                     \
    continue;                                                                  \
  }

#define TRY_ASSIGN_LIST(name, inner_type, target)                              \
  if (key == #name) {                                                          \
    const auto* item_list = try_as<view<list>>(&value);                        \
    if (not item_list) {                                                       \
      return diagnostic::error(#name " must be a list")                        \
        .note("got a {} instead", type::infer(materialize(value)))             \
        .to_error();                                                           \
    }                                                                          \
    size_t pos = 0;                                                            \
    for (auto item_view : *item_list) {                                        \
      const auto* item_record = try_as<view<record>>(&item_view);              \
      if (not item_record) {                                                   \
        return diagnostic::error("list item must be a record")                 \
          .note("while trying to parse item {} of list " #name, pos)           \
          .note("got a {} instead", type::infer(materialize(item_view)))       \
          .to_error();                                                         \
      }                                                                        \
      auto item = inner_type::parse(*item_record);                             \
      if (not item) {                                                          \
        return diagnostic::error(item.error())                                 \
          .note("invalid package definition")                                  \
          .to_error();                                                         \
      }                                                                        \
      (target).push_back(*item);                                               \
      ++pos;                                                                   \
    }                                                                          \
    continue;                                                                  \
  }

#define TRY_ASSIGN_LIST_TO_RESULT(name, inner_type)                            \
  TRY_ASSIGN_LIST(name, inner_type, result.name)

#define TRY_ASSIGN_VECTOR_OF_STRING(name)                                      \
  if (key == #name) {                                                          \
    const auto* null = try_as<caf::none_t>(&value);                            \
    if (null) {                                                                \
      continue;                                                                \
    }                                                                          \
    const auto* lst = try_as<view<list>>(&value);                              \
    if (not lst) {                                                             \
      return diagnostic::error(#name " must be a list")                        \
        .note("invalid package definition")                                    \
        .to_error();                                                           \
    }                                                                          \
    for (const auto& elem : *lst) {                                            \
      const auto* str = try_as<std::string_view>(elem);                        \
      if (not str) {                                                           \
        return diagnostic::error(#name " must be a list of strings")           \
          .note("invalid package definition")                                  \
          .to_error();                                                         \
      }                                                                        \
      result.name.emplace_back(*str);                                          \
    }                                                                          \
    continue;                                                                  \
  }

auto package_input::parse(const view<record>& data)
  -> caf::expected<package_input> {
  auto result = package_input{};
  for (const auto& [key, value] : data) {
    TRY_ASSIGN_STRING_TO_RESULT(name)
    TRY_ASSIGN_STRING_TO_RESULT(type)
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(description)
    TRY_CONVERT_TO_STRING(default, default_);
    return unknown_package_key_error("input", key);
  }
  REQUIRED_FIELD(name);
  return result;
}

auto package_operator_parameter::parse(const view<record>& data)
  -> caf::expected<package_operator_parameter> {
  auto result = package_operator_parameter{};
  for (const auto& [key, value] : data) {
    TRY_ASSIGN_STRING_TO_RESULT(name)
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(type)
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(description)
    if (key == "default") {
      // Keep explicit `default: null` for operator parameters, because this is
      // distinct from omitting the default altogether.
      auto maybe_string = to_yaml(materialize(value));
      if (not maybe_string) {
        return diagnostic::error("failed to convert default to string")
          .note("due to error: {}", maybe_string.error())
          .to_error();
      }
      result.default_ = *maybe_string;
      continue;
    }
    return unknown_package_key_error("operator parameter", key);
  }
  REQUIRED_FIELD(name);
  return result;
}

auto package_source::parse(const view<record>& data)
  -> caf::expected<package_source> {
  auto result = package_source{};
  for (const auto& [key, value] : data) {
    TRY_ASSIGN_STRING_TO_RESULT(repository)
    TRY_ASSIGN_STRING_TO_RESULT(directory)
    TRY_ASSIGN_STRING_TO_RESULT(revision)
    return unknown_package_key_error("source", key);
  }
  REQUIRED_FIELD(repository)
  REQUIRED_FIELD(directory)
  REQUIRED_FIELD(revision)
  return result;
}

namespace {

/// Fails if `value`, which states a version, is a number, as YAML reads an
/// unquoted `1.2`.
auto require_quoted_version(data_view const& value) -> caf::expected<void> {
  if (try_as<double>(&value) or try_as<int64_t>(&value)
      or try_as<uint64_t>(&value)) {
    return diagnostic::error("a version must be a string")
      .hint("quote it: YAML reads an unquoted `1.2` as a number")
      .to_error();
  }
  return {};
}

/// Fails if `value`, a package's `min_tenzir_version`, is no version such as
/// `7.1.0`, or one newer than this Tenzir. Only `major.minor.patch` counts, so
/// that a pre-release runs the packages written for its release.
auto check_min_tenzir_version(data_view const& value) -> caf::expected<void> {
  TRY(require_quoted_version(value));
  auto malformed = [&] {
    return diagnostic::error("`min_tenzir_version` must be a version such as "
                             "`7.1.0`")
      .note("got {}", value)
      .to_error();
  };
  // A key without a value is malformed too: it must not read as no minimum.
  auto const* text = try_as<std::string_view>(&value);
  if (not text) {
    return malformed();
  }
  // Whether `text` is what may follow the `-` or the `+` of a version.
  auto is_identifiers = [](std::string_view text) {
    if (text.empty()) {
      return false;
    }
    for (auto part : std::views::split(text, '.')) {
      if (part.empty()) {
        return false;
      }
      for (auto c : part) {
        auto const known = (c >= '0' and c <= '9') or (c >= 'a' and c <= 'z')
                           or (c >= 'A' and c <= 'Z') or c == '-';
        if (not known) {
          return false;
        }
      }
    }
    return true;
  };
  // Without what follows `major.minor.patch`: a pre-release or build metadata.
  // Neither counts in the comparison, but both must be well-formed.
  auto core = text->substr(0, text->find_first_of("-+"));
  auto rest = text->substr(core.size());
  if (rest.starts_with('-')) {
    auto const build = rest.find('+');
    if (not is_identifiers(rest.substr(1, build - 1))) {
      return malformed();
    }
    rest = build == std::string_view::npos ? std::string_view{}
                                           : rest.substr(build);
  }
  if (rest.starts_with('+') and not is_identifiers(rest.substr(1))) {
    return malformed();
  }
  auto required = std::array<uint64_t, 3>{};
  auto index = size_t{0};
  for (auto part : std::views::split(core, '.')) {
    auto digits = std::string_view{part.begin(), part.end()};
    if (index == required.size() or digits.empty()) {
      return malformed();
    }
    // As in a version, `07` is no number.
    if (digits.size() > 1 and digits.front() == '0') {
      return malformed();
    }
    auto const* end = digits.data() + digits.size();
    auto [ptr, ec] = std::from_chars(digits.data(), end, required[index]);
    if (ec != std::errc{} or ptr != end) {
      return malformed();
    }
    ++index;
  }
  if (index != required.size()) {
    return malformed();
  }
  auto const current
    = std::array<uint64_t, 3>{version::major, version::minor, version::patch};
  if (required > current) {
    return diagnostic::error("package requires Tenzir {} or newer", core)
      .note("this is Tenzir {}", version::version)
      .hint("upgrade Tenzir, or use an older release of the package")
      .to_error();
  }
  return {};
}

} // namespace

auto PackageDependency::parse(data_view const& data)
  -> caf::expected<PackageDependency> {
  auto result = PackageDependency{};
  if (auto const* version = try_as<std::string_view>(&data)) {
    result.version = std::string{*version};
    return result;
  }
  TRY(require_quoted_version(data));
  auto const* fields = try_as<view<record>>(&data);
  if (not fields) {
    return diagnostic::error("a dependency must be a version requirement or "
                             "a record")
      .note("got {}", data)
      .to_error();
  }
  for (auto const& [key, value] : *fields) {
    if (key == "version") {
      TRY(require_quoted_version(value));
    }
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(version);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(git);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(rev);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(path);
    return diagnostic::error("unknown key `{}` in dependency", key)
      .note("a dependency takes `version`, `git`, `rev` and `path`")
      .to_error();
  }
  if (result.rev and not result.git) {
    return diagnostic::error("a dependency with a `rev` needs the `git` "
                             "repository it is a revision of")
      .to_error();
  }
  return result;
}

auto parse_package_dependencies(data_view const& data)
  -> caf::expected<PackageDependencies> {
  auto result = PackageDependencies{};
  // An empty `dependencies:` holds a null.
  if (is<caf::none_t>(data)) {
    return result;
  }
  auto const* dependencies = try_as<view<record>>(&data);
  if (not dependencies) {
    return diagnostic::error("dependencies must be a record")
      .note("got {}", data)
      .note("invalid package definition")
      .to_error();
  }
  for (auto const& [dependency, spec] : *dependencies) {
    if (not is_valid_package_identifier(dependency)) {
      return diagnostic::error("invalid package id `{}` in dependencies",
                               dependency)
        .note("invalid package definition")
        .to_error();
    }
    auto parsed = PackageDependency::parse(spec);
    if (not parsed) {
      return diagnostic::error(parsed.error())
        .note("while parsing dependency {}", dependency)
        .note("invalid package definition")
        .to_error();
    }
    result.emplace(std::string{dependency}, std::move(*parsed));
  }
  return result;
}

auto package_config::parse(const view<record>& data)
  -> caf::expected<package_config> {
  auto result = package_config{};
  for (const auto& [key, value] : data) {
    TRY_CONVERT_TO_STRING(version, version);
    TRY_ASSIGN_STRUCTURE_TO_RESULT(source, package_source);
    TRY_ASSIGN_STRINGMAP_CONVERSION_TO_RESULT(inputs);
    TRY_ASSIGN_RECORD_TO_RESULT(overrides);
    TRY_ASSIGN_RECORD_TO_RESULT(metadata);
    TRY_ASSIGN_BOOL_TO_RESULT(disabled);
    return unknown_package_key_error("config", key);
  }
  return result;
}

namespace {

template <class Value>
auto parse_operator_parameter_list(std::string_view field_name,
                                   const Value& value)
  -> caf::expected<std::vector<package_operator_parameter>> {
  auto result = std::vector<package_operator_parameter>{};
  if (is<caf::none_t>(value)) {
    return result;
  }
  const auto* lst = try_as<view<list>>(&value);
  if (not lst) {
    return diagnostic::error("{} must be a list", field_name)
      .note("invalid package definition")
      .to_error();
  }
  result.reserve(lst->size());
  for (const auto& elem : *lst) {
    const auto* rec = try_as<view<record>>(elem);
    if (not rec) {
      return diagnostic::error("{} entries must be records", field_name)
        .note("invalid package definition")
        .to_error();
    }
    TRY(auto param, package_operator_parameter::parse(*rec));
    result.push_back(std::move(param));
  }
  return result;
}

auto is_field_path_type(const package_operator_parameter& param) -> bool {
  return param.type and detail::ascii_icase_equal(*param.type, "field");
}

auto lower_parameter_type_def(ast::type_def const& def,
                              package_operator_parameter const& param,
                              std::string_view op_id, diagnostic_handler& dh)
  -> failure_or<type> {
  return match(
    def,
    [&](ast::type_name const& name) -> failure_or<type> {
      if (auto result = translate_builtin_type(name.id.name)) {
        return *result;
      }
      diagnostic::error("invalid type `{}` for parameter `{}` in operator `{}`",
                        *param.type, param.name, op_id)
        .primary(name.id)
        .note("type aliases are not allowed")
        .emit(dh);
      return failure::promise();
    },
    [&](ast::record_def const&) -> failure_or<type> {
      diagnostic::error("invalid type `{}` for parameter `{}` in operator `{}`",
                        *param.type, param.name, op_id)
        .note("record types are not supported")
        .emit(dh);
      return failure::promise();
    },
    [&](ast::list_def const& list) -> failure_or<type> {
      TRY(auto value_type,
          lower_parameter_type_def(list.type, param, op_id, dh));
      return type{list_type{std::move(value_type)}};
    });
}

auto parse_parameter_value_type(package_operator_parameter const& param,
                                std::string_view op_id, session ctx,
                                diagnostic_handler& dh,
                                source_origin type_origin = location::unknown)
  -> failure_or<Option<type>> {
  if (not param.type or is_field_path_type(param)) {
    return Option<type>{};
  }
  auto parsed
    = parse_type_def_with_location_override(*param.type, type_origin, ctx);
  if (parsed.is_error()) {
    diagnostic::error("invalid type `{}` for parameter `{}` in operator `{}`",
                      *param.type, param.name, op_id)
      .emit(dh);
    return failure::promise();
  }
  auto value_type = lower_parameter_type_def(*parsed, param, op_id, dh);
  if (value_type.is_error()) {
    return failure::promise();
  }
  return Option<type>{std::move(*value_type)};
}

auto materialize_default_value(data& value, Option<type> const& value_type)
  -> void {
  if (not value_type or not is<int64_type>(*value_type)) {
    return;
  }
  auto* unsigned_value = try_as<uint64_t>(&value);
  if (not unsigned_value) {
    return;
  }
  if (*unsigned_value
      > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return;
  }
  value = detail::narrow<int64_t>(*unsigned_value);
}

auto load_tql_with_frontmatter(std::string_view input)
  -> caf::expected<record> {
  auto rec = record{};
  // Search optional frontmatter, but allow a `#!` shebang lines before that.
  auto input_ = input;
  while (input_.starts_with("#!")) {
    auto after_shebang = input_.find('\n');
    if (after_shebang == std::string_view::npos) {
      // Unexpected, but we let the real parser handle this.
      break;
    }
    input_.remove_prefix(after_shebang + 1);
  }
  if (auto block = detail::split_tql_frontmatter(input_)) {
    if (not block->terminated) {
      return caf::make_error(ec::parse_error,
                             "missing end marker of tql frontmatter");
    }
    auto metadata = from_yaml(block->yaml);
    if (not metadata) {
      return metadata.error();
    }
    auto* maybe_rec = try_as<record>(*metadata);
    if (not maybe_rec) {
      return caf::make_error(ec::parse_error,
                             "tql frontmatter is not a record");
    }
    rec = *maybe_rec;
    input_ = detail::trim_front(block->body);
  }
  rec.emplace("definition", std::string{input_});
  return rec;
}

} // namespace

auto package_operator::parse(const view<record>& data)
  -> caf::expected<package_operator> {
  auto result = package_operator{};
  auto positional_source = Option<std::string>{};
  auto named_source = Option<std::string>{};
  auto assign_parameters
    = [&](std::string_view field_name, const auto& field_value,
          std::vector<package_operator_parameter>& target,
          Option<std::string>& source) -> caf::expected<void> {
    if (source) {
      return diagnostic::error("`{}` already defined (previously via `{}`)",
                               field_name, *source)
        .note("invalid package definition")
        .to_error();
    }
    TRY(auto parsed, parse_operator_parameter_list(field_name, field_value));
    target = std::move(parsed);
    source = std::string{field_name};
    return {};
  };
  for (const auto& [key, value] : data) {
    if (key == "definition") {
      const auto* id = try_as<std::string_view>(&value);
      if (not id) {
        return diagnostic::error("definition must be a string")
          .note("invalid package definition")
          .to_error();
      }
      auto src
        = Source::new_source(std::string{*id}, "<package operator>", false);
      result.file_source = src;
      result.tql_body = src->text;
      continue;
    }
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(description);
    if (key == "args") {
      if (is<caf::none_t>(value)) {
        continue;
      }
      if (const auto* args_record = try_as<view<record>>(&value)) {
        for (const auto& [subkey, subvalue] : *args_record) {
          if (subkey == "positional") {
            if (auto assigned
                = assign_parameters("args.positional", subvalue,
                                    result.args.positional, positional_source);
                not assigned) {
              return assigned.error();
            }
            continue;
          }
          if (subkey == "named") {
            if (auto assigned = assign_parameters(
                  "args.named", subvalue, result.args.named, named_source);
                not assigned) {
              return assigned.error();
            }
            continue;
          }
          return unknown_package_key_error("operator args", subkey);
        }
        continue;
      }
      if (try_as<view<list>>(&value)) {
        if (auto assigned = assign_parameters(
              "args", value, result.args.positional, positional_source);
            not assigned) {
          return assigned.error();
        }
        continue;
      }
      return diagnostic::error("`args` must be a record or list")
        .note("invalid package definition")
        .to_error();
    }
    return unknown_package_key_error("operator", key);
  }
  if (not result.file_source) {
    return diagnostic::error("definition must be provided")
      .note("invalid package definition")
      .to_error();
  }
  return result;
}

auto package_operator::parse(Arc<const Source> source)
  -> caf::expected<package_operator> {
  auto sv = std::string_view{source->text};
  TRY(auto rec, load_tql_with_frontmatter(sv));
  TRY(auto result, parse(make_view(rec)));
  result.file_source = std::move(source);
  // Skip optional shebang lines, mirroring load_tql_with_frontmatter.
  while (sv.starts_with("#!")) {
    auto n = sv.find('\n');
    if (n == std::string_view::npos) {
      break;
    }
    sv.remove_prefix(n + 1);
  }
  if (auto block = detail::split_tql_frontmatter(sv)) {
    if (block->terminated) {
      result.frontmatter = block->yaml;
      auto body = block->body;
      // Skip any leading whitespace that load_tql_with_frontmatter trims.
      auto first_nonspace = body.find_first_not_of(" \t\n\r");
      result.tql_body = first_nonspace == std::string_view::npos
                          ? body.substr(body.size())
                          : body.substr(first_nonspace);
    } else {
      result.tql_body = sv;
    }
  } else {
    result.tql_body = sv;
  }
  return result;
}

auto package_pipeline::parse(const view<record>& data)
  -> caf::expected<package_pipeline> {
  auto result = package_pipeline{};
  for (const auto& [key, value] : data) {
    TRY_ASSIGN_STRING_TO_RESULT(definition);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(name);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(description);
    TRY_ASSIGN_BOOL_TO_RESULT(disabled);
    TRY_ASSIGN_BOOL_TO_RESULT(unstoppable);
    if (key == "restart-on-error") {
      if (is<caf::none_t>(value)) {
        continue;
      }
      // As a convenience for users, we also allow a string here and try to
      // parse the inner value in that case.
      auto value_copy = materialize(value);
      if (const auto* as_string = try_as<std::string_view>(&value)) {
        auto inner_value = from_yaml(*as_string);
        if (not inner_value) {
          return diagnostic::error("failed to parse `restart-on-error` field")
            .note("error {}", inner_value.error())
            .to_error();
        }
        value_copy = *inner_value;
      }
      const auto* on_off = try_as<bool>(&value_copy);
      const auto* retry_delay = try_as<duration>(&value_copy);
      if (not on_off and not retry_delay) {
        return diagnostic::error("`restart-on-error` must be a "
                                 "be a "
                                 "bool or a positive duration")
          .note("got `{}`", value)
          .to_error();
      }
      if (on_off) {
        result.restart_on_error
          = *on_off
              ? Option<duration>{defaults::packaged_pipeline_restart_on_error}
              : Option<duration>{None{}};
        continue;
      }
      TENZIR_ASSERT(retry_delay);
      if (*retry_delay < duration::zero()) {
        return diagnostic::error("`restart-on-error` cannot be negative")
          .to_error();
      }
      result.restart_on_error = *retry_delay;
      continue;
    }
    TRY(check_unknown_package_key("pipeline", key));
  }
  REQUIRED_FIELD(definition)
  return result;
}

auto package_pipeline::parse(const view<record>& data, std::string_view)
  -> caf::expected<package_pipeline> {
  return parse(data);
}

auto package_pipeline::parse(std::string_view input)
  -> caf::expected<package_pipeline> {
  TRY(auto rec, load_tql_with_frontmatter(input));
  return parse(make_view(rec));
}

auto package_context::parse(const view<record>& data)
  -> caf::expected<package_context> {
  auto result = package_context{};
  for (const auto& [key, value] : data) {
    TRY_ASSIGN_STRING_TO_RESULT(type);
    TRY_ASSIGN_BOOL_TO_RESULT(disabled);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(description);
    TRY_ASSIGN_STRINGMAP_TO_RESULT(arguments);
    if (key == "args") {
      const auto* x = try_as<view<record>>(&value);
      if (not x) {
        return diagnostic::error("args must be a record")
          .note("invalid package definition")
          .to_error();
      }
      for (auto const& [key, value] : *x) {
        auto const* value_string = try_as<std::string_view>(&value);
        if (not value_string) {
          return diagnostic::error("args values must be strings")
            .note("while parsing key {} for field args", key)
            .note("invalid package definition")
            .to_error();
        }
        result.arguments[std::string{key}] = std::string{*value_string};
      }
      continue;
    }
    return unknown_package_key_error("context", key);
  }
  REQUIRED_FIELD(type)
  return result;
}

auto package_example::parse(const view<record>& data)
  -> caf::expected<package_example> {
  auto result = package_example{};
  for (const auto& [key, value] : data) {
    TRY_ASSIGN_STRING_TO_RESULT(definition);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(name);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(description);
    return unknown_package_key_error("example", key);
  }
  REQUIRED_FIELD(definition)
  return result;
}

auto package_example::parse(std::string_view input)
  -> caf::expected<package_example> {
  TRY(auto rec, load_tql_with_frontmatter(input));
  return parse(make_view(rec));
}

auto package::parse(const view<record>& data) -> caf::expected<package> {
  // Before anything else: a package for a newer Tenzir may use keys that this
  // one does not know, and should say so rather than fail on one of them.
  for (const auto& [key, value] : data) {
    if (key == "min_tenzir_version") {
      TRY(check_min_tenzir_version(value));
    }
  }
  auto result = package{};
  for (const auto& [key, value] : data) {
    if (key == "min_tenzir_version") {
      // Checked above, and of no further use to the engine.
      continue;
    }
    TRY_ASSIGN_STRING_TO_RESULT(id);
    TRY_ASSIGN_STRING_TO_RESULT(name);
    if (key == "version") {
      TRY(require_quoted_version(value));
    }
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(version);
    if (key == "dependencies") {
      TRY(result.dependencies, parse_package_dependencies(value));
      continue;
    }
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(author);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(description);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(package_icon);
    TRY_ASSIGN_OPTIONAL_STRING_TO_RESULT(author_icon);
    TRY_ASSIGN_VECTOR_OF_STRING(categories);
    TRY_ASSIGN_MAP_TO_RESULT(inputs, package_input);
    TRY_ASSIGN_NESTED_MAP_TO_RESULT(operators, package_operator);
    TRY_ASSIGN_MAP_TO_RESULT(pipelines, package_pipeline);
    TRY_ASSIGN_MAP_TO_RESULT(contexts, package_context);
    TRY_ASSIGN_STRUCTURE_TO_RESULT(config, package_config);
    TRY_ASSIGN_LIST_TO_RESULT(examples, package_example);
    TRY_ASSIGN_STRING_TO_RESULT(lets);
    TRY(check_unknown_package_key("package", key));
  }
  REQUIRED_FIELD(id)
  REQUIRED_FIELD(name)
  if (not is_valid_package_identifier(result.id)) {
    return diagnostic::error("invalid package id `{}` (must match "
                             "[A-Za-z_][A-Za-z0-9_-]* and not be a TQL "
                             "keyword)",
                             result.id)
      .to_error();
  }
  if (result.config) {
    for (auto& [name, _] : result.config->inputs) {
      if (not result.inputs.contains(name)) {
        return diagnostic::error("undeclared input value")
          .note("input {} is not part of package {}", name, result.id)
          .to_error();
      }
    }
    if (result.config->disabled) {
      for (auto& [_, pipeline] : result.pipelines) {
        pipeline.disabled = true;
      }
      for (auto& [_, context] : result.contexts) {
        context.disabled = true;
      }
    }
  }
  return result;
}

auto package::parse(const view<record>& data, std::string_view)
  -> caf::expected<package> {
  return parse(data);
}

auto package_module_name(std::string_view package_id) -> std::string {
  auto sanitized = std::string{package_id};
  std::replace(sanitized.begin(), sanitized.end(), '-', '_');
  return sanitized;
}

namespace {

auto yaml_to_record(std::string_view yaml, std::string_view file,
                    diagnostic_handler& dh) -> failure_or<record> {
  auto data = from_yaml(yaml);
  if (not data) {
    diagnostic::error("failed to parse yaml")
      .note("trying to load {}", file)
      .note("error: {}", data.error())
      .emit(dh);
    return failure::promise();
  }
  auto* record = try_as<tenzir::record>(&*data);
  if (not record) {
    diagnostic::error("expected a record")
      .note("trying to load {}", file)
      .emit(dh);
    return failure::promise();
  }
  return *record;
}

template <class Type>
auto parse_package_part(std::string content, std::string const& file,
                        diagnostic_handler& dh) -> failure_or<Type> {
  caf::expected<Type> result = caf::make_error(ec::unspecified);
  if constexpr (std::same_as<Type, package_operator>) {
    auto source = Source::new_source(std::move(content), file, false);
    result = Type::parse(std::move(source));
  } else {
    result = Type::parse(content);
  }
  if (not result) {
    diagnostic::error("{}", result.error()).note("from file: {}", file).emit(dh);
    return failure::promise();
  }
  return *result;
}

/// The files of `files` below `dir`, with their paths relative to it, that end
/// in `.tql`. Only direct children unless `recursive`.
auto tql_files_in(package_files const& files, std::string_view dir,
                  bool recursive)
  -> std::vector<std::pair<std::string_view, std::string const&>> {
  auto result = std::vector<std::pair<std::string_view, std::string const&>>{};
  auto prefix = fmt::format("{}/", dir);
  for (auto const& [path, content] : files) {
    if (not path.starts_with(prefix) or not path.ends_with(".tql")) {
      continue;
    }
    auto relative = std::string_view{path}.substr(prefix.size());
    if (not recursive and relative.contains('/')) {
      continue;
    }
    result.emplace_back(relative, content);
  }
  return result;
}

} // namespace

auto read_package_files(std::filesystem::path const& dir,
                        diagnostic_handler& dh, PackageContents contents)
  -> failure_or<package_files> {
  auto result = package_files{};
  auto had_errors = false;
  auto read = [&](std::filesystem::path const& file) {
    auto content = read_file(file, {.source = FileSource::stream});
    if (not content) {
      diagnostic::error("failed to load file")
        .note("trying to load {}", file)
        .note("error: {}", content.unwrap_err())
        .emit(dh);
      had_errors = true;
      return;
    }
    auto ec = std::error_code{};
    auto relative = std::filesystem::relative(file, dir, ec);
    TENZIR_ASSERT(not ec);
    auto const& bytes = content.unwrap();
    auto text = std::string{
      bytes.empty() ? "" : reinterpret_cast<char const*>(bytes.data()),
      bytes.size()};
    result.emplace(relative.generic_string(), std::move(text));
  };
  for (auto name : {"package.yaml", "config.yaml", "constants.tql"}) {
    auto file = dir / name;
    auto ec = std::error_code{};
    if (std::filesystem::exists(file, ec)) {
      read(file);
    } else if (ec) {
      diagnostic::error("{}", ec).note("for file {}", file).emit(dh);
      had_errors = true;
    }
  }
  auto read_tql
    = [&](std::string_view name, bool recursive) -> failure_or<void> {
    auto subdir = dir / name;
    auto ec = std::error_code{};
    if (not std::filesystem::exists(subdir, ec)) {
      if (ec) {
        diagnostic::error("{}", ec)
          .note("while trying to load {}", subdir)
          .emit(dh);
        had_errors = true;
      }
      return {};
    }
    try {
      auto is_tql = [](std::filesystem::directory_entry const& entry) {
        return entry.path().extension() == ".tql";
      };
      if (recursive) {
        for (auto const& entry :
             std::filesystem::recursive_directory_iterator{subdir}) {
          if (is_tql(entry)) {
            read(entry.path());
          }
        }
      } else {
        for (auto const& entry : std::filesystem::directory_iterator{subdir}) {
          if (is_tql(entry)) {
            read(entry.path());
          }
        }
      }
    } catch (const std::exception& e) {
      diagnostic::error("{}", e)
        .note("while trying to load {} in {}", name, subdir)
        .emit(dh);
      return failure::promise();
    }
    return {};
  };
  if (contents != PackageContents::entities) {
    TRY(read_tql("pipelines", true));
  }
  TRY(read_tql("operators", true));
  TRY(read_tql("examples", false));
  if (had_errors) {
    return failure::promise();
  }
  return result;
}

auto package::load(const std::filesystem::path& dir, diagnostic_handler& dh,
                   PackageContents contents) -> failure_or<package> {
  TRY(auto files, read_package_files(dir, dh, contents));
  return load(files, dir.string(), dir.filename().string(), dh, contents);
}

auto package::load(package_files const& files, std::string_view origin,
                   std::string_view default_id, diagnostic_handler& dh,
                   PackageContents contents) -> failure_or<package> {
  bool had_errors = false;
  // Diagnostics name a file by where the package comes from.
  auto file_name = [&](std::string_view path) {
    return fmt::format("{}/{}", origin, path);
  };
  auto const* package_yaml = files.find("package.yaml") != files.end()
                               ? &files.find("package.yaml")->second
                               : nullptr;
  if (not package_yaml) {
    diagnostic::error("package.yaml does not exist")
      .note("in package directory {}", origin)
      .emit(dh);
    return failure::promise();
  }
  TRY(auto package_record,
      yaml_to_record(*package_yaml, file_name("package.yaml"), dh));
  const auto id_provided = package_record.contains("id");
  if (not id_provided) {
    if (default_id.empty()) {
      diagnostic::error("cannot derive package id from directory without name")
        .note("while loading package from {}", origin)
        .emit(dh);
      return failure::promise();
    }
    if (not is_valid_package_identifier(default_id)) {
      diagnostic::error("invalid package id `{}` derived from directory name",
                        default_id)
        .note("directory {}", origin)
        .note("package ids must match [A-Za-z_][A-Za-z0-9_-]* and not be a "
              "TQL keyword")
        .emit(dh);
      return failure::promise();
    }
    package_record.emplace(std::string{"id"}, data{std::string{default_id}});
  }
  if (contents == PackageContents::deployment) {
    // A deployment runs the pipelines and contexts of its configuration, not
    // those of its packages.
    if (package_record.contains("pipelines")
        or package_record.contains("contexts")
        or not tql_files_in(files, "pipelines", true).empty()) {
      diagnostic::error("a package in a configuration may not contain "
                        "pipelines or contexts")
        .note("in {}", origin)
        .emit(dh);
      had_errors = true;
    }
    if (package_record.contains("config") or files.contains("config.yaml")) {
      diagnostic::error("a package in a configuration may not contain a "
                        "`config.yaml` or a `config` key")
        .note("in {}", origin)
        .emit(dh);
      had_errors = true;
    }
    // Its operators come from `operators/` and its constants from
    // `constants.tql`, never from its manifest.
    if (package_record.contains("operators")) {
      diagnostic::error("a package in a configuration may not define "
                        "operators in its `package.yaml`")
        .note("in {}", origin)
        .hint("put each operator in a file in `operators/` instead")
        .emit(dh);
      had_errors = true;
    }
    if (package_record.contains("lets")) {
      diagnostic::error("a package in a configuration may not define "
                        "constants in its `package.yaml`")
        .note("in {}", origin)
        .hint("put the constants in `constants.tql` instead")
        .emit(dh);
      had_errors = true;
    }
    if (had_errors) {
      return failure::promise();
    }
  }
  if (contents != PackageContents::full) {
    package_record.erase("pipelines");
    package_record.erase("contexts");
  }
  auto parsed_package = package::parse(make_view(package_record));
  if (not parsed_package) {
    diagnostic::error("failed to parse package.yaml")
      .note("in package directory {}", origin)
      .note("encountered error {}", parsed_package.error())
      .emit(dh);
    return failure::promise();
  }
  if (parsed_package->id.find('-') != std::string::npos) {
    diagnostic::warning("package id `{}` contains '-' characters; normalized "
                        "module name will be `{}`",
                        parsed_package->id,
                        package_module_name(parsed_package->id))
      .emit(dh);
  }
  // Support storing the `config` part in a separate file in the same
  // directory.
  if (auto config_file = files.find("config.yaml");
      config_file != files.end()) {
    if (parsed_package->config.has_value()) {
      diagnostic::error(
        "invalid package definition: found both an inline config "
        "section and a separate 'config.yaml'")
        .note("in package directory {}/", origin)
        .emit(dh);
      had_errors = true;
    }
    TRY(auto config_record,
        yaml_to_record(config_file->second, file_name("config.yaml"), dh));
    auto parsed_config = package_config::parse(make_view(config_record));
    if (not parsed_config) {
      diagnostic::error("failed to parse package config")
        .note("in package directory {}/", origin)
        .note("got error: {}", parsed_config.error())
        .emit(dh);
      had_errors = true;
    } else {
      parsed_package->config = std::move(*parsed_config);
    }
  }
  if (contents == PackageContents::full) {
    for (auto [relative, content] : tql_files_in(files, "pipelines", true)) {
      auto file = file_name(fmt::format("pipelines/{}", relative));
      if (auto pipeline
          = parse_package_part<package_pipeline>(content, file, dh)) {
        auto id = relative;
        id.remove_suffix(std::string_view{".tql"}.size());
        parsed_package->pipelines.emplace(std::string{id},
                                          std::move(*pipeline));
      }
    }
  }
  for (auto [relative, content] : tql_files_in(files, "operators", true)) {
    auto file = file_name(fmt::format("operators/{}", relative));
    auto operator_ = parse_package_part<package_operator>(content, file, dh);
    if (not operator_) {
      continue;
    }
    auto stem = relative;
    stem.remove_suffix(std::string_view{".tql"}.size());
    auto path = std::vector<std::string>{};
    for (auto component : detail::split(stem, "/")) {
      path.emplace_back(component);
    }
    TENZIR_ASSERT(not path.empty());
    bool valid = true;
    for (const auto& seg : path) {
      if (not token::parsers::identifier(seg)) {
        diagnostic::error("invalid operator path segment `{}` (must "
                          "match [A-Za-z_][A-Za-z0-9_]*)",
                          seg)
          .note("in operator file {}", file)
          .emit(dh);
        valid = false;
        break;
      }
    }
    if (not valid) {
      had_errors = true;
      continue;
    }
    parsed_package->operators.emplace(std::move(path), std::move(*operator_));
  }
  for (auto [relative, content] : tql_files_in(files, "examples", false)) {
    auto file = file_name(fmt::format("examples/{}", relative));
    if (auto example_
        = parse_package_part<package_example>(content, file, dh)) {
      parsed_package->examples.push_back(std::move(*example_));
    }
  }
  if (auto constants = files.find("constants.tql"); constants != files.end()) {
    parsed_package->lets = constants->second;
  }
  if (had_errors) {
    return failure::promise();
  }
  return *parsed_package;
}

auto package_source::to_record() const -> record {
  return record{
    {"repository", repository},
    {"directory", directory},
    {"revision", revision},
  };
}

auto package_config::to_record() const -> record {
  auto inputs_map = record{};
  for (auto [key, value] : inputs) {
    inputs_map[key] = value;
  }
  auto result = record{
    {"inputs", std::move(inputs_map)},
    {"overrides", overrides},
    {"disabled", disabled},
  };
  if (source) {
    result["source"] = source->to_record();
  }
  if (version) {
    result["version"] = *version;
  }
  if (not metadata.empty()) {
    result["metadata"] = metadata;
  }
  return result;
}

auto PackageDependency::to_record() const -> record {
  auto result = record{};
  for (auto const& [key, value] :
       {std::pair{"version", &version}, std::pair{"git", &git},
        std::pair{"rev", &rev}, std::pair{"path", &path}}) {
    if (*value) {
      result[key] = **value;
    }
  }
  return result;
}

auto package_input::to_record() const -> record {
  auto result = record{
    {"name", name},
    {"description", description},
    {"type", type},
  };
  if (default_) {
    result["default"] = default_;
  }
  return result;
}

auto package_context::to_record() const -> record {
  auto arguments_record = record{};
  for (auto const& [key, value] : arguments) {
    arguments_record[key] = value;
  }
  return record{
    {"type", type},
    {"description", description},
    {"arguments", arguments_record},
    {"disabled", disabled},
  };
}

auto package_example::to_record() const -> record {
  return record{
    {"name", name},
    {"description", description},
    {"definition", definition},
  };
}

auto package_operator_parameter::to_record() const -> record {
  auto result = record{
    {"name", name},
    {"description", description},
  };
  if (type) {
    result["type"] = *type;
  }
  if (default_) {
    result["default"] = default_;
  }
  return result;
}

auto package_operator::to_record() const -> record {
  auto positional_list = list{};
  positional_list.reserve(args.positional.size());
  for (const auto& arg : args.positional) {
    positional_list.emplace_back(arg.to_record());
  }
  auto named_list = list{};
  named_list.reserve(args.named.size());
  for (const auto& opt : args.named) {
    named_list.emplace_back(opt.to_record());
  }
  auto args_record = record{
    {"positional", std::move(positional_list)},
    {"named", std::move(named_list)},
  };
  auto result = record{
    {"description", description},
    {"definition", std::string{tql_body}},
    {"args", std::move(args_record)},
  };
  return result;
}

auto package_pipeline::to_record() const -> record {
  auto result = record{
    {"name", name},
    {"description", description},
    {"definition", definition},
    {"disabled", disabled},
    {"unstoppable", unstoppable},
  };
  if (restart_on_error) {
    result["restart-on-error"] = restart_on_error;
  }
  return result;
}

auto package::to_record() const -> record {
  record info_record;
  info_record["id"] = id;
  info_record["name"] = name;
  if (version) {
    info_record["version"] = *version;
  }
  if (not dependencies.empty()) {
    auto dependencies_record = record{};
    for (auto const& [dependency, spec] : dependencies) {
      dependencies_record[dependency] = spec.to_record();
    }
    info_record["dependencies"] = std::move(dependencies_record);
  }
  info_record["author"] = author;
  info_record["description"] = description;
  info_record["author_icon"] = author_icon;
  info_record["package_icon"] = package_icon;
  auto cats = list{};
  cats.reserve(categories.size());
  for (const auto& cat : categories) {
    cats.emplace_back(cat);
  }
  info_record["categories"] = std::move(cats);
  if (config) {
    info_record["config"] = config->to_record();
  }
  auto operators_record = record{};
  for (auto const& [operator_path, operator_] : operators) {
    auto operator_id = fmt::format("{}", fmt::join(operator_path, "::"));
    operators_record[operator_id] = operator_.to_record();
  }
  info_record["operators"] = std::move(operators_record);
  auto pipelines_record = record{};
  for (auto const& [pipeline_id, pipeline] : pipelines) {
    pipelines_record[pipeline_id] = pipeline.to_record();
  }
  info_record["pipelines"] = std::move(pipelines_record);
  auto contexts_record = record{};
  for (auto const& [context_id, context] : contexts) {
    contexts_record[context_id] = context.to_record();
  }
  info_record["contexts"] = std::move(contexts_record);
  auto examples_list = list{};
  examples_list.reserve(examples.size());
  for (auto const& example : examples) {
    examples_list.emplace_back(example.to_record());
  }
  info_record["examples"] = std::move(examples_list);
  auto inputs_record = record{};
  for (auto const& [input_name, input] : inputs) {
    inputs_record[input_name] = input.to_record();
  }
  info_record["inputs"] = std::move(inputs_record);
  if (not lets.empty()) {
    info_record["lets"] = lets;
  }
  return info_record;
}

auto build_package_operator_module(const package& pkg, diagnostic_handler& dh,
                                   registry const& reg, SourceMap* source_map)
  -> failure_or<std::unique_ptr<module_def>> {
  auto module = std::make_unique<module_def>();
  auto module_name = package_module_name(pkg.id);
  auto& pkg_entry = module->defs[module_name];
  TENZIR_ASSERT(not pkg_entry.mod);
  pkg_entry.mod = std::make_unique<module_def>();
  auto* pkg_mod = pkg_entry.mod.get();
  auto provider = session_provider::make(dh, reg);
  auto ctx = provider.as_session();
  auto ensure_module
    = [&](module_def& root_mod, const auto& path) -> module_def* {
    module_def* current = &root_mod;
    for (const auto& path_segment : path) {
      auto& set = current->defs[std::string{path_segment}];
      if (not set.mod) {
        set.mod = std::make_unique<module_def>();
      }
      current = set.mod.get();
    }
    return current;
  };
  auto make_constant_expression = [](data value) -> ast::expression {
    auto constant_value = match(
      std::move(value),
      [](pattern const&) -> ast::constant::kind {
        TENZIR_UNREACHABLE();
      },
      []<class T>(T&& x) -> ast::constant::kind
        requires(not std::same_as<std::decay_t<T>, pattern>)
      {
        return std::forward<T>(x);
      });
    return ast::expression{
      ast::constant{std::move(constant_value), location::unknown}};
  };
  for (const auto& [op_name, op] : pkg.operators) {
    auto op_id = fmt::format("{}", fmt::join(op_name, "::"));
    // Use the operator's own source (full .tql file) when available; otherwise
    // create a source from just the TQL definition string.
    auto [source, tql_origin]
      = [&]() -> std::pair<Arc<const Source>, source_origin> {
      if (op.file_source) {
        auto tql_off = static_cast<uint32_t>(op.tql_body.data()
                                             - (*op.file_source)->text.data());
        return {*op.file_source,
                location_offset{(*op.file_source)->index, tql_off}};
      }
      auto src
        = Source::new_source(std::string{op.tql_body},
                             fmt::format("<packages/{}:{}>", pkg.id, op_id),
                             true);
      return {src, source_origin{src->index}};
    }();
    if (source_map != nullptr) {
      source_map->add_source(source);
    }
    // Returns the source_origin for a YAML field value in the frontmatter.
    // Searches for `key: value`, `key: "value"`, or `key: 'value'` to avoid
    // false matches in description fields that happen to contain the same text.
    auto locate_yaml_value
      = [&](std::string_view key, std::string_view value) -> source_origin {
      if (not op.file_source or op.frontmatter.empty()) {
        return location::unknown;
      }
      auto fm = op.frontmatter;
      auto fm_off
        = static_cast<uint32_t>(fm.data() - (*op.file_source)->text.data());
      auto search_from = size_t{0};
      while (search_from < fm.size()) {
        auto key_pos = fm.find(key, search_from);
        if (key_pos == std::string_view::npos) {
          break;
        }
        // Reject if key is a suffix of a longer identifier (e.g. "datatype")
        if (key_pos > 0) {
          auto prev = static_cast<unsigned char>(fm[key_pos - 1]);
          if (std::isalnum(prev) || prev == '_' || prev == '-') {
            search_from = key_pos + 1;
            continue;
          }
        }
        // Key must be followed immediately by ":"
        auto after_key = key_pos + key.size();
        if (after_key >= fm.size() || fm[after_key] != ':') {
          search_from = key_pos + 1;
          continue;
        }
        // Skip ":" and horizontal whitespace to reach the value start
        auto val_start = after_key + 1;
        while (val_start < fm.size()
               && (fm[val_start] == ' ' || fm[val_start] == '\t')) {
          ++val_start;
        }
        if (val_start >= fm.size()) {
          search_from = key_pos + 1;
          continue;
        }
        auto source_id = (*op.file_source)->index;
        // Unquoted: key: value
        if (fm.substr(val_start).starts_with(value)) {
          return location_offset{source_id,
                                 fm_off + static_cast<uint32_t>(val_start)};
        }
        // Double-quoted: key: "value"
        if (fm[val_start] == '"'
            && fm.substr(val_start + 1).starts_with(value)) {
          return location_offset{source_id,
                                 fm_off + static_cast<uint32_t>(val_start + 1)};
        }
        // Single-quoted: key: 'value'
        if (fm[val_start] == '\''
            && fm.substr(val_start + 1).starts_with(value)) {
          return location_offset{source_id,
                                 fm_off + static_cast<uint32_t>(val_start + 1)};
        }
        search_from = key_pos + 1;
      }
      return location::unknown;
    };
    auto parse_default_expression = [&](const package_operator_parameter& param,
                                        Option<type> const& value_type)
      -> failure_or<Option<ast::expression>> {
      if (not param.default_) {
        return Option<ast::expression>{};
      }
      auto yaml_data = from_yaml(*param.default_);
      if (not yaml_data) {
        diagnostic::error("failed to parse default value for parameter '{}'",
                          param.name)
          .note("default value: {}", *param.default_)
          .note("error: {}", yaml_data.error())
          .emit(dh);
        return failure::promise();
      }
      if (is_field_path_type(param) and not is<caf::none_t>(*yaml_data)) {
        const auto* str = try_as<std::string>(&*yaml_data);
        auto default_origin = str ? locate_yaml_value("default", *str)
                                  : source_origin{location::unknown};
        auto invalid_selector = [&] {
          auto d = diagnostic::error("default value for field parameter `{}` "
                                     "must be "
                                     "`null` or a selector",
                                     param.name);
          if (const auto* loff = try_as<location_offset>(&default_origin)) {
            auto val_end = loff->begin_offset
                           + static_cast<uint32_t>(str ? str->size() : 0u);
            d = std::move(d).primary(
              location{loff->begin_offset, val_end, loff->source_id});
          }
          std::move(d).note("default value: {}", *param.default_).emit(dh);
          return failure::promise();
        };
        if (not str) {
          return invalid_selector();
        }
        auto expr
          = parse_expression_with_location_override(*str, default_origin, ctx);
        if (expr.is_error()) {
          return invalid_selector();
        }
        if (not ast::selector::try_from(ast::expression{*expr})) {
          return invalid_selector();
        }
        return Option<ast::expression>{std::move(*expr)};
      }
      materialize_default_value(*yaml_data, value_type);
      auto expr = make_constant_expression(std::move(*yaml_data));
      return Option<ast::expression>{std::move(expr)};
    };
    auto parsed = parse(op.tql_body, tql_origin, ctx);
    if (not parsed) {
      diagnostic::error("failed to parse operator `{}` in package `{}`",
                        fmt::join(op_name, "::"), pkg.id)
        .emit(dh);
      return failure::promise();
    }
    auto pipe = std::move(*parsed);
    auto start_idx = size_t{0};
    if (op_name.size() - start_idx < 1) {
      diagnostic::error("invalid operator path in package `{}`: {}", pkg.id,
                        fmt::join(op_name, "::"))
        .emit(dh);
      return failure::promise();
    }
    auto head_span = std::span<const std::string>{op_name}.subspan(
      start_idx, op_name.size() - start_idx - 1);
    auto* parent = ensure_module(*pkg_mod, head_span);
    auto& set = parent->defs[op_name.back()];
    // Create user_defined_operator with parameter information
    auto udo
      = user_defined_operator{std::move(pipe), std::move(source), {}, {}};
    auto seen_names = std::unordered_set<std::string>{};
    seen_names.reserve(op.args.positional.size() + op.args.named.size());
    auto seen_optional_positional = false;
    // Convert positional args
    for (const auto& arg : op.args.positional) {
      if (not seen_names.insert(arg.name).second) {
        diagnostic::error("duplicate parameter `{}` in operator `{}`", arg.name,
                          fmt::join(op_name, "::"))
          .emit(dh);
        return failure::promise();
      }
      auto type_origin = arg.type ? locate_yaml_value("type", *arg.type)
                                  : source_origin{location::unknown};
      auto value_type
        = parse_parameter_value_type(arg, op_id, ctx, dh, type_origin);
      if (value_type.is_error()) {
        return failure::promise();
      }
      auto default_expr = parse_default_expression(arg, *value_type);
      if (default_expr.is_error()) {
        return failure::promise();
      }
      if (default_expr->has_value()) {
        seen_optional_positional = true;
      } else if (seen_optional_positional) {
        diagnostic::error("positional parameter `{}` must not follow an "
                          "optional positional parameter",
                          arg.name)
          .emit(dh);
        return failure::promise();
      }
      udo.positional_params.push_back({
        arg.name,
        arg.type.value_or(""),
        arg.description,
        std::move(*default_expr),
        std::move(*value_type),
      });
    }
    // Convert named options
    for (const auto& opt : op.args.named) {
      if (not seen_names.insert(opt.name).second) {
        diagnostic::error("duplicate parameter `{}` in operator `{}`", opt.name,
                          fmt::join(op_name, "::"))
          .emit(dh);
        return failure::promise();
      }
      auto type_origin = opt.type ? locate_yaml_value("type", *opt.type)
                                  : source_origin{location::unknown};
      auto value_type
        = parse_parameter_value_type(opt, op_id, ctx, dh, type_origin);
      if (value_type.is_error()) {
        return failure::promise();
      }
      auto default_expr = parse_default_expression(opt, *value_type);
      if (default_expr.is_error()) {
        return failure::promise();
      }
      udo.named_params.push_back({
        opt.name,
        opt.type.value_or(""),
        opt.description,
        std::move(*default_expr),
        std::move(*value_type),
      });
    }
    set.op = operator_def{std::move(udo)};
  }
  if (pkg_mod->defs.empty()) {
    pkg_entry.mod.reset();
    module->defs.erase(module_name);
  }
  return module;
}

namespace {

/// Rewrites bare sibling references (`$a`) inside a package `let` body to
/// qualified self-references (`<pkg>::$a`) so they resolve through the same
/// lazy package-let machinery as cross-package references. A binding may only
/// reference earlier ones; forward or unknown references are errors.
class sibling_rewriter : public ast::visitor<sibling_rewriter> {
public:
  sibling_rewriter(
    std::string module_name, const std::unordered_set<std::string>& declared,
    const std::unordered_map<std::string, tenzir::location>& names,
    diagnostic_handler& dh)
    : module_name_{std::move(module_name)},
      declared_{declared},
      names_{names},
      dh_{dh} {
  }

  void visit(ast::expression& x) {
    if (auto* var = try_as<ast::dollar_var>(x)) {
      auto name = std::string{var->name_without_dollar()};
      if (declared_.contains(name)) {
        // Rewrite the bare sibling reference to its qualified self-reference.
        auto path = std::vector<ast::identifier>{
          ast::identifier{module_name_, var->id.location}};
        x = ast::pkg_dollar_var{std::move(path), var->id};
        return;
      }
      reject_undeclared(name, var->get_location());
      return;
    }
    if (auto* var = try_as<ast::pkg_dollar_var>(x);
        var and refers_to_self(*var)) {
      // A reference spelled with this package's own module name (e.g.
      // `pkg::$a`) is a sibling reference in disguise, so the same ordering
      // rules apply; otherwise the qualified spelling could bypass the
      // forward-reference check. It is already in its final form, so we only
      // validate it instead of rewriting.
      auto name = std::string{var->name_without_dollar()};
      if (not declared_.contains(name)) {
        reject_undeclared(name, var->get_location());
      }
      return;
    }
    enter(x);
  }

  template <class T>
  void visit(T& x) {
    enter(x);
  }

  bool failed = false;

private:
  /// Whether `var` refers to a binding in this package's own namespace.
  auto refers_to_self(const ast::pkg_dollar_var& var) const -> bool {
    return var.path.size() == 1 and var.path.front().name == module_name_;
  }

  /// Emits a forward-reference or unknown-variable error for `$name`.
  void reject_undeclared(const std::string& name, tenzir::location loc) {
    if (names_.contains(name)) {
      diagnostic::error("`${}` is referenced before it is defined", name)
        .primary(loc)
        .emit(dh_);
    } else {
      diagnostic::error("unknown variable `${}`", name).primary(loc).emit(dh_);
    }
    failed = true;
  }

  std::string module_name_;
  const std::unordered_set<std::string>& declared_;
  const std::unordered_map<std::string, tenzir::location>& names_;
  diagnostic_handler& dh_;
};

} // namespace

auto build_package_lets(const package& pkg, module_def& pkg_mod,
                        diagnostic_handler& dh, registry const& reg,
                        SourceMap* source_map) -> failure_or<void> {
  if (pkg.lets.empty()) {
    return {};
  }
  auto provider = session_provider::make(dh, reg);
  auto session = provider.as_session();
  auto origin = pkg.lets_origin.unwrap_or_else([&] {
    return fmt::format("<packages/{}/constants.tql>", pkg.id);
  });
  auto source = Source::new_source(pkg.lets, std::move(origin), true);
  if (source_map != nullptr) {
    source_map->add_source(source);
  }
  TRY(auto parsed, parse(pkg.lets, source_origin{source->index}, session));
  const auto module_name = package_module_name(pkg.id);
  // Validate that the file contains only `let` bindings and collect the names.
  // Duplicate names are rejected: package `let`s share a single flat registry
  // namespace, so a repeated name would overwrite the entry a sibling
  // reference already points to, breaking sequential `let` semantics.
  auto names = std::unordered_map<std::string, tenzir::location>{};
  for (const auto& stmt : parsed.body) {
    const auto* let = std::get_if<ast::let_stmt>(&stmt);
    if (not let) {
      diagnostic::error("`constants.tql` may only contain `let` bindings")
        .primary(match(stmt,
                       [](const auto& s) {
                         return s.get_location();
                       }))
        .note("in package `{}`", pkg.id)
        .emit(dh);
      return failure::promise();
    }
    auto name = std::string{let->name_without_dollar()};
    auto [it, inserted]
      = names.try_emplace(std::move(name), let->name.location);
    if (not inserted) {
      diagnostic::error("duplicate package binding `${}`", it->first)
        .primary(let->name.location)
        .secondary(it->second, "previously defined here")
        .note("in package `{}`", pkg.id)
        .emit(dh);
      return failure::promise();
    }
  }
  // Store each binding's expression unevaluated, rewriting bare sibling
  // references to qualified self-references. A binding may only reference
  // earlier ones; the value is const-evaluated lazily at each use site, where
  // the full registry is available.
  auto declared = std::unordered_set<std::string>{};
  for (auto& stmt : parsed.body) {
    auto* let = std::get_if<ast::let_stmt>(&stmt);
    TENZIR_ASSERT(let);
    auto rewriter = sibling_rewriter{module_name, declared, names, dh};
    rewriter.visit(let->expr);
    if (rewriter.failed) {
      return failure::promise();
    }
    auto name = std::string{let->name_without_dollar()};
    pkg_mod.defs[name].let_def = std::move(let->expr);
    declared.insert(std::move(name));
  }
  return {};
}

auto build_package_module(const package& pkg, diagnostic_handler& dh,
                          registry const& reg, SourceMap* source_map)
  -> failure_or<std::unique_ptr<module_def>> {
  TRY(auto module, build_package_operator_module(pkg, dh, reg, source_map));
  // Operators and lets live in the same package module but in different
  // namespaces within an entity set, so add the value entities directly to the
  // package's submodule instead of building and merging a separate module.
  auto module_name = package_module_name(pkg.id);
  auto& pkg_mod = module->defs[module_name].mod;
  if (not pkg_mod) {
    pkg_mod = std::make_unique<module_def>();
  }
  TRY(build_package_lets(pkg, *pkg_mod, dh, reg, source_map));
  if (pkg_mod->defs.empty()) {
    module->defs.erase(module_name);
  }
  return module;
}

auto extern_prelude(PackageDependencies const& dependencies) -> ExternPrelude {
  auto result = ExternPrelude::empty();
  for (auto const& [id, _] : dependencies) {
    auto module = package_module_name(id);
    result.add(module, module);
  }
  return result;
}

namespace {

/// Resolves the operator bodies, the defaults of their parameters, and the
/// `let` bindings in `mod`, letting them name what `prelude` holds.
auto resolve_package_module(module_def& mod, ExternPrelude const& prelude,
                            base_ctx ctx) -> failure_or<void> {
  auto result = failure_or<void>{};
  for (auto& [name, set] : mod.defs) {
    if (set.op) {
      if (auto* udo = try_as<user_defined_operator>(&set.op->inner())) {
        if (not resolve_entities(udo->definition, prelude, ctx)) {
          result = failure::promise();
        }
        for (auto* params : {&udo->positional_params, &udo->named_params}) {
          for (auto& param : *params) {
            if (param.default_value
                and not resolve_entities(*param.default_value, prelude, ctx)) {
              result = failure::promise();
            }
          }
        }
      }
    }
    if (set.let_def and not resolve_entities(*set.let_def, prelude, ctx)) {
      result = failure::promise();
    }
    if (set.mod and not resolve_package_module(*set.mod, prelude, ctx)) {
      result = failure::promise();
    }
  }
  return result;
}

/// The indices of `packages` in an order where each comes after the packages
/// it uses, or a failure if some of them use each other.
auto dependency_order(std::span<package const> packages, diagnostic_handler& dh)
  -> failure_or<std::vector<size_t>> {
  auto index = std::unordered_map<std::string, size_t>{};
  for (auto i = size_t{0}; i < packages.size(); ++i) {
    index.emplace(packages[i].id, i);
  }
  enum class Mark { none, visiting, done };
  auto marks = std::vector<Mark>(packages.size(), Mark::none);
  auto order = std::vector<size_t>{};
  auto path = std::vector<std::string>{};
  auto visit = [&](this auto const& self, size_t i) -> failure_or<void> {
    if (marks[i] == Mark::done) {
      return {};
    }
    path.push_back(packages[i].id);
    if (marks[i] == Mark::visiting) {
      auto cycle = std::ranges::find(path, packages[i].id);
      diagnostic::error("packages depend on each other: `{}`",
                        fmt::join(cycle, path.end(), "` uses `"))
        .emit(dh);
      return failure::promise();
    }
    marks[i] = Mark::visiting;
    for (auto const& [dependency, _] : packages[i].dependencies) {
      auto it = index.find(dependency);
      if (it != index.end()) {
        TRY(self(it->second));
      }
    }
    path.pop_back();
    marks[i] = Mark::done;
    order.push_back(i);
    return {};
  };
  for (auto i = size_t{0}; i < packages.size(); ++i) {
    TRY(visit(i));
  }
  return order;
}

/// Resolves the code in `modules`, which `packages` build, letting each
/// package name itself and what it declares.
///
/// A package is resolved after the packages it uses, so that a binding it
/// takes from one of them is resolved already, against what that package may
/// name. Every package's names are known first, unresolved, so that a package
/// may refer to its own operators and bindings in any order.
auto resolve_declared(std::span<package const> packages,
                      std::vector<std::unique_ptr<module_def>>& modules,
                      registry const& reg, diagnostic_handler& dh)
  -> failure_or<void> {
  auto result = failure_or<void>{};
  for (auto const& pkg : packages) {
    if (pkg.dependencies.contains(pkg.id)) {
      diagnostic::error("package `{}` uses itself", pkg.id).emit(dh);
      result = failure::promise();
    }
    if (not require_dependencies(fmt::format("package `{}`", pkg.id),
                                 pkg.dependencies, packages, dh)) {
      result = failure::promise();
    }
  }
  TRY(result);
  TRY(auto order, dependency_order(packages, dh));
  auto names = reg.clone();
  auto publish = [&](module_def const& module) {
    for (auto const& [name, set] : module.defs) {
      if (set.mod) {
        names->replace_module(std::string{entity_pkg_packages}, name,
                              std::make_unique<module_def>(set.mod->clone()));
      }
    }
  };
  for (auto const& module : modules) {
    if (module) {
      publish(*module);
    }
  }
  // A package that uses one that failed is not resolved, so that only the
  // failure itself is reported.
  auto failed = std::unordered_set<std::string>{};
  for (auto i : order) {
    auto const& pkg = packages[i];
    if (std::ranges::any_of(pkg.dependencies, [&](auto const& dependency) {
          return failed.contains(dependency.first);
        })) {
      failed.insert(pkg.id);
      continue;
    }
    if (not modules[i]) {
      continue;
    }
    auto module = package_module_name(pkg.id);
    auto prelude = extern_prelude(pkg.dependencies);
    prelude.add(module, module);
    auto resolved = true;
    for (auto& [name, set] : modules[i]->defs) {
      if (set.mod
          and not resolve_package_module(*set.mod, prelude,
                                         base_ctx{dh, *names})) {
        resolved = false;
      }
    }
    if (resolved) {
      publish(*modules[i]);
    } else {
      failed.insert(pkg.id);
    }
  }
  if (not failed.empty()) {
    return failure::promise();
  }
  return {};
}

} // namespace

auto require_dependencies(std::string_view user,
                          PackageDependencies const& dependencies,
                          std::span<package const> packages,
                          diagnostic_handler& dh) -> failure_or<void> {
  auto result = failure_or<void>{};
  for (auto const& [dependency, _] : dependencies) {
    if (std::ranges::none_of(packages, [&](package const& pkg) {
          return pkg.id == dependency;
        })) {
      diagnostic::error("{} uses `{}`, which is not installed", user,
                        dependency)
        .emit(dh);
      result = failure::promise();
    }
  }
  return result;
}

auto add_packages(registry& reg, std::span<package const> packages,
                  diagnostic_handler& dh, SourceMap* source_map,
                  PackageVisibility visibility) -> failure_or<void> {
  auto had_errors = false;
  auto normalized_to_id = std::unordered_map<std::string, std::string>{};
  // The module each package builds, if it has operators or bindings.
  auto modules = std::vector<std::unique_ptr<module_def>>(packages.size());
  for (auto i = size_t{0}; i < packages.size(); ++i) {
    auto const& pkg = packages[i];
    // Also for a package without operators or bindings: whoever names it
    // would get the module of the other one.
    auto normalized = package_module_name(pkg.id);
    auto [norm_it, inserted] = normalized_to_id.try_emplace(normalized, pkg.id);
    if (not inserted and norm_it->second != pkg.id) {
      diagnostic::error("package '{}' conflicts with '{}' after "
                        "normalization "
                        "to '{}'",
                        pkg.id, norm_it->second, normalized)
        .emit(dh);
      had_errors = true;
      continue;
    }
    if (pkg.operators.empty() and pkg.lets.empty()) {
      continue;
    }
    auto module = build_package_module(pkg, dh, reg, source_map);
    if (not module) {
      had_errors = true;
      continue;
    }
    if (not(*module)->defs.empty()) {
      modules[i] = std::move(*module);
    }
  }
  if (had_errors) {
    return failure::promise();
  }
  if (visibility == PackageVisibility::declared) {
    TRY(resolve_declared(packages, modules, reg, dh));
  }
  for (auto& module : modules) {
    if (not module) {
      continue;
    }
    for (auto& [name, set] : module->defs) {
      if (not set.mod) {
        TENZIR_ASSERT(not set.fn and not set.op);
        continue;
      }
      reg.replace_module(std::string{entity_pkg_packages}, name,
                         std::move(set.mod));
    }
  }
  return {};
}

} // namespace tenzir
