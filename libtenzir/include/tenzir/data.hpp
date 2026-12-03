//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2016 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/aliases.hpp"
#include "tenzir/blob.hpp"
#include "tenzir/concept/convertible/to.hpp"
#include "tenzir/concept/printable/print.hpp"
#include "tenzir/concept/printable/tenzir/json_printer_options.hpp"
#include "tenzir/defaults.hpp"
#include "tenzir/detail/debug_writer.hpp"
#include "tenzir/detail/operators.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/detail/type_list.hpp"
#include "tenzir/detail/type_traits.hpp"
#include "tenzir/ip.hpp"
#include "tenzir/merge_lists.hpp"
#include "tenzir/option.hpp"
#include "tenzir/pattern.hpp"
#include "tenzir/secret.hpp"
#include "tenzir/subnet.hpp"
#include "tenzir/time.hpp"
#include "tenzir/variant.hpp"
#include "tenzir/variant_traits.hpp"

#include <caf/expected.hpp>
#include <caf/fwd.hpp>
#include <caf/none.hpp>

#include <chrono>
#include <filesystem>
#include <string>
#include <string_view>
#include <type_traits>

namespace tenzir {

class data;

namespace detail {

struct invalid_data_type {};

template <class T>
concept complete_type = requires { sizeof(T); };

template <class T>
constexpr auto to_data_type() {
  if constexpr (std::is_floating_point_v<T>) {
    return double{};
  } else if constexpr (std::is_same_v<T, bool>) {
    return bool{};
  } else if constexpr (std::is_unsigned_v<T>) {
    // TODO (ch7585): Define enumeration and count as strong typedefs to
    //                avoid error-prone heuristics like this one.
    if constexpr (sizeof(T) == 1) {
      return enumeration{};
    } else {
      return uint64_t{};
    }
  } else if constexpr (detail::is_any_v<T, caf::none_t, int64_t, duration, time,
                                        pattern, ip, subnet, list, map, record,
                                        blob, secret>) {
    return T{};
  } else if constexpr (complete_type<T>) {
    if constexpr (std::is_convertible_v<T, std::string>) {
      return std::string{};
    } else {
      return invalid_data_type{};
    }
  } else {
    return invalid_data_type{};
  }
}

} // namespace detail

/// Converts a C++ type to the corresponding Tenzir data type.
/// @relates data
template <class T>
using to_data_type = decltype(detail::to_data_type<std::decay_t<T>>());

/// A type-erased represenation of various types of data.
/// @note Be careful when constructing a `vector<data>` from a single `list`.
/// Brace-initialization may behave unexpectedly, creating a nested vector
/// instead of copying the elements of the list for gcc only. This happens for
/// two reasons:
/// - `data` can be implicitly constructed from `list`, which is exactly
///   `vector<data>`. This is not easily fixable, because `data` is a
///   `variant<list, ...>`, which is implicitly constructible from `list` by
///   design.
/// - Core Working Group (CWG) issue #2137 has not been fixed in clang yet.
///   c.f. https://wg21.cmeerw.net/cwg/issue2137, causing brace-initialization
///   to erroneously behave like other means of construction.
class data : detail::totally_ordered<data>, detail::addable<data> {
public:
  // clang-format off
  using types = detail::type_list<
    caf::none_t,
    bool,
    int64_t,
    uint64_t,
    double,
    duration,
    time,
    std::string,
    pattern,
    ip,
    subnet,
    enumeration,
    list,
    map,
    record,
    blob,
    secret
  >;
  // clang-format on

  /// The sum type of all possible builtin types.
  using variant = detail::tl_apply_t<types, tenzir::variant>;

  /// Default-constructs empty data.
  data() = default;

  data(const data&) = default;
  data& operator=(const data&) = default;
  data(data&&) noexcept = default;
  data& operator=(data&&) noexcept = default;
  ~data() noexcept = default;

  /// Constructs data from optional data.
  /// @param x The optional data instance.
  template <class T>
  data(Option<T> x) : data{x ? std::move(*x) : data{}} {
    // nop
  }

  /// Constructs data from an Option, mapping None to null.
  template <class T>
    requires(not std::is_reference_v<T>
             and not std::same_as<to_data_type<T>, detail::invalid_data_type>)
  data(Option<T> x) : data{x ? data{std::move(*x)} : data{}} {
    // nop
  }

  /// Constructs data from a `std::chrono::duration`.
  /// @param x The duration to construct data from.
  template <class Rep, class Period>
  data(std::chrono::duration<Rep, Period> x) : data_{duration{x}} {
    // nop
  }

  /// Constructs data.
  /// @param x The instance to construct data from.
  template <class T>
    requires(not std::same_as<to_data_type<T>, detail::invalid_data_type>)
  data(T&& x) : data_{to_data_type<T>(std::forward<T>(x))} {
    // nop
  }

  friend bool operator==(const data& lhs, const data& rhs);
  friend bool operator<(const data& lhs, const data& rhs);

  // These operators need to be templates so they're instantiated at a later
  // point in time, because there'd be a cyclic dependency otherwise.
  // tenzir::variant<Ts...> is just a placeholder for tenzir::data_view here.

  template <class... Ts>
  friend bool operator==(const data& lhs, const tenzir::variant<Ts...>& rhs) {
    return is_equal(lhs, rhs);
  }

  template <class... Ts>
  friend bool operator==(const tenzir::variant<Ts...>& lhs, const data& rhs) {
    return is_equal(lhs, rhs);
  }

  template <class... Ts>
  friend bool operator!=(const data& lhs, const tenzir::variant<Ts...>& rhs) {
    return not is_equal(lhs, rhs);
  }

  template <class... Ts>
  friend bool operator!=(const tenzir::variant<Ts...>& lhs, const data& rhs) {
    return not is_equal(lhs, rhs);
  }

  friend flatbuffers::Offset<fbs::Data>
  pack(flatbuffers::FlatBufferBuilder& builder, const data& value);

  friend caf::error unpack(const fbs::Data& from, data& to);

  /// @cond PRIVATE

  [[nodiscard]] variant& get_data() {
    return data_;
  }

  [[nodiscard]] const variant& get_data() const {
    return data_;
  }

  template <class Inspector>
  friend auto inspect(Inspector& f, data& x) -> bool {
    if (auto dbg = as_debug_writer(f); dbg and is<time>(x.data_)) {
      // Time printing is not reliable across platforms otherwise.
      return dbg->fmt_value("time {}", x);
    }
    return f.apply(x.data_);
  }

  /// @endcond

private:
  variant data_;
};

template <>
class variant_traits<data> {
public:
  using impl = variant_traits<data::variant>;

  static constexpr auto count = impl::count;

  static auto index(const data& x) -> size_t {
    return impl::index(x.get_data());
  }

  template <size_t I>
  static auto get(const data& x) -> decltype(auto) {
    return impl::get<I>(x.get_data());
  }
};

// -- helpers -----------------------------------------------------------------

/// @returns `true` if *x is a *basic* data.
/// @relates data
bool is_basic(const data& x);

/// @returns `true` if *x is a *complex* data.
/// @relates data
bool is_complex(const data& x);

/// @returns `true` if *x is a *recursive* data.
/// @relates data
bool is_recursive(const data& x);

/// @returns `true` if *x is a *container* data.
/// @relates data
bool is_container(const data& x);

/// @returns The maximum nesting depth any field in the record `r`.
size_t depth(const record& r);

/// Flattens a record recursively.
record flatten(const record& r);

/// Flattens a record recursively according to a record type such
/// that only nested records are lifted into parent list.
/// @param r The record to flatten.
/// @param rt The record type according to which *r* should be flattened.
/// @returns The flattened record if the nested structure of *r* is a valid
///          subset of *rt*.
Option<record> flatten(const record& r, const record_type& rt);
Option<data> flatten(const data& x, const type& t);

/// Merges one record into another such that the source overwrites potential
/// keys in the destination.
/// @param src The record to merge into *dst*.
/// @param dst The result record containing the merged result.
/// @param merge_lists Whether to merge or overwrite lists.
void merge(const record& src, record& dst,
           enum policy::merge_lists merge_lists);

/// Evaluates a data predicate.
/// @param lhs The LHS of the predicate.
/// @param op The relational operator.
/// @param rhs The RHS of the predicate.
bool evaluate(const data& lhs, relational_operator op, const data& rhs);

/// Tries to find the entry with the dot-sperated `path`. If one of the parents
/// is not a record, but it does exist, an error is returned. Otherwise, returns
/// `nullptr` if the path does not resolve.
/// @pre `!path.empty()`
inline auto descend(const record* r, std::string_view path)
  -> caf::expected<const data*> {
  TENZIR_ASSERT(not path.empty());
  auto names = detail::split(path, ".");
  TENZIR_ASSERT(not names.empty());
  auto current = r;
  for (auto& name : names) {
    auto last = &name == &names.back();
    auto it = current->find(name);
    if (it == current->end()) {
      // Field not found.
      return nullptr;
    }
    auto& field = it->second;
    if (last) {
      // Path was completely processed.
      return &field;
    }
    current = try_as<record>(&field);
    if (not current) {
      // This is not a record, but path continues.
      return caf::make_error(
        ec::lookup_error,
        fmt::format("expected {} to be a record",
                    fmt::join(std::span{names.data(), &name}, ".")));
    }
  }
  TENZIR_UNREACHABLE();
}

/// Tries to find the entry with the dot-sperated `path` with the given type.
/// Attempts to convert the entry, if possible.
/// @pre `!path.empty()`
template <class T>
auto try_get(const record& r, std::string_view path)
  -> caf::expected<Option<T>> {
  auto result = descend(&r, path);
  if (not result) {
    // Error.
    return std::move(result.error());
  }
  if (not *result) {
    // Entry not found.
    return None{};
  }
  if constexpr (std::is_unsigned_v<T> and not std::is_same_v<T, bool>
                and sizeof(T) == sizeof(uint64_t)) {
    // The configuration carries every number as a signed one.
    if (auto const* x = try_as<int64_t>(*result)) {
      if (*x < 0) {
        return caf::make_error(
          ec::convert_error,
          fmt::format("'{}' must not be negative, but is {}", path, *x));
      }
      return Option<T>{static_cast<T>(*x)};
    }
  }
  // Attempt conversion.
  return match(**result, [&](auto& x) -> caf::expected<Option<T>> {
    using U = std::remove_cvref_t<decltype(x)>;
    if constexpr (std::is_same_v<U, T>) {
      return x;
    } else if constexpr (convertible<U, T>) {
      return to<T>(x);
    } else {
      return caf::make_error(
        ec::convert_error,
        fmt::format("'{}' has type {}, which cannot be converted to {}", path,
                    typeid(U).name(), typeid(T).name()));
    }
  });
}

/// Tries to find the entry with the dot-sperated `path` with the given type.
/// Does not attempt to perform any conversions.
/// @pre `!path.empty()`
template <class T>
auto try_get_only(const record& r, std::string_view path)
  -> caf::expected<T const*> {
  auto result = descend(&r, path);
  if (not result) {
    return std::move(result.error());
  }
  if (not *result) {
    return nullptr;
  }
  return match(**result, [&](auto& x) -> caf::expected<T const*> {
    using U = std::remove_cvref_t<decltype(x)>;
    if constexpr (std::is_same_v<U, T>) {
      return &x;
    } else {
      return caf::make_error(
        ec::type_clash, fmt::format("'{}' has type {} but expected {}", path,
                                    typeid(U).name(), typeid(T).name()));
    }
  });
}

template <class T>
auto try_get_or(const record& r, std::string_view path, const T& fallback)
  -> caf::expected<T> {
  auto result = try_get<T>(r, path);
  if (not result.has_value()) {
    return std::move(result.error());
  }
  if (not result->has_value()) {
    return fallback;
  }
  return std::move(**result);
}

/// Tries to find the entry with the dot-sperated `path` with the given type.
/// Does not attempt to perform any conversions. Returns `nullptr` if the path
/// does not exist.
/// @pre `!path.empty()`
template <typename T>
  requires detail::tl_contains<data::types, T>::value
auto get_if(const record* r, std::string_view path) -> const T* {
  auto result = descend(r, path);
  if (not result or not *result) {
    return nullptr;
  }
  if (auto ptr = try_as<T>(*result)) {
    return ptr;
  }
  return nullptr;
}

template <typename T>
auto get_if(record* r, std::string_view path) -> T* {
  auto result = get_if<T>(static_cast<const record*>(r), path);
  return const_cast<T*>(result); // NOLINT
}

/// Finds the entry with the dot-sperated `path` or returns the `fallback`
/// value.
/// @pre `!path.empty()`
template <class T>
  requires(not std::convertible_to<T, std::string_view>)
auto get_or(const record& r, std::string_view path, T const& fallback)
  -> T const& {
  TENZIR_ASSERT(not path.empty());
  auto result = get_if<T>(&r, path);
  if (result) {
    return *result;
  }
  return fallback;
}

template <class T>
  requires(not std::is_reference_v<T>)
auto get_or(const record& r, std::string_view path, T&& fallback)
  -> T const& = delete;

inline auto get_or(const record& r, std::string_view path,
                   std::string_view fallback) -> std::string_view {
  auto result = get_if<std::string>(&r, path);
  if (result) {
    return *result;
  }
  return fallback;
}

/// Finds the entry with the dot-seperated `path`, asserting that it exists.
/// @pre `!path.empty()`
template <typename T>
T const& get(record const& r, std::string_view path) {
  auto result = get_if<T>(&r, path);
  TENZIR_ASSERT(result);
  return *result;
}

template <typename T>
T& get(record& r, std::string_view path) {
  auto result = get_if<T>(&r, path);
  TENZIR_ASSERT(result);
  return *result;
}

// -- convertible -------------------------------------------------------------

template <class T, class... Opts>
data to_data(const T& x, Opts&&... opts) {
  data d;
  if (convert(x, d, std::forward<Opts>(opts)...)) {
    return d;
  }
  return {};
}

caf::error convert(const record& xs, caf::dictionary<caf::config_value>& ys);
caf::error convert(const record& xs, caf::config_value& cv);
caf::error convert(const data& d, caf::config_value& cv);

bool convert(const caf::dictionary<caf::config_value>& xs, record& ys);
bool convert(const caf::dictionary<caf::config_value>& xs, data& y);
bool convert(const caf::config_value& x, data& y);

// -- strip ------------------------------------------------------------

/// Remove empty sub-records from the tree.
/// Example:
///   { a = 13, b = {}, c = { d = {} } }
/// is changed into:
///   { a = 13 }
record strip(const record& xs);

// -- JSON -------------------------------------------------------------

/// Prints data as JSON.
/// @param x The data instance.
/// @returns The JSON representation of *x*, or an error.
caf::expected<data> from_json(std::string_view x);

/// Prints data as JSON.
/// @param x The data instance.
/// @param opts Options to the JSON printer.
/// @returns The JSON representation of *x*, or an error.
caf::expected<std::string>
to_json(const data& x, json_printer_options opts = {});

// -- YAML -------------------------------------------------------------

/// Parses YAML into a data.
/// @param str The string containing the YAML content
/// @returns The parsed YAML as data, or an error.
caf::expected<data> from_yaml(std::string_view str);

/// Parses a YAML stream that may contain multiple documents.
/// Unlike `from_yaml`, which parses only the first document of a stream, this
/// function returns every document. Errors reference the zero-based index of
/// the offending document where available.
/// @param str The string containing the YAML stream.
/// @returns One data instance per YAML document, or an error.
caf::expected<std::vector<data>> from_yaml_documents(std::string_view str);

/// Loads YAML from a file.
/// @param file The file to load.
/// @returns The parsed YAML or an error.
caf::expected<data> load_yaml(const std::filesystem::path& file);

/// Loads all *.yml and *.yaml files in a given directory.
/// @param dir The directory to traverse recursively.
/// @param max_recursion The maximum number of nested directories to traverse
/// before aborting.
/// @returns The parsed YAML, one `data` instance per file, or an error.
caf::expected<std::vector<std::pair<std::filesystem::path, data>>>
load_yaml_dir(const std::filesystem::path& dir, size_t max_recursion
                                                = defaults::max_recursion);

/// Prints data as YAML.
/// @param x The data instance.
/// @returns The YAML representation of *x*, or an error.
caf::expected<std::string> to_yaml(const data& x);

} // namespace tenzir

#include "tenzir/concept/printable/tenzir/data.hpp" // IWYU pragma: keep

namespace fmt {

template <>
struct formatter<tenzir::data> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx) {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto format(const tenzir::data& value, FormatContext& ctx) const {
    auto out = ctx.out();
    tenzir::print(out, value);
    return out;
  }
};

} // namespace fmt
