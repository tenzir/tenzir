//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/ocsf.hpp"

#include "tenzir/collect.hpp"
#include "tenzir/concept/printable/tenzir/json2.hpp"
#include "tenzir/config.hpp"
#include "tenzir/detail/narrow.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/modules.hpp"
#include "tenzir/nova/array_builder.hpp"
#include "tenzir/nova/array_merge.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/nova/function_plugin.hpp"
#include "tenzir/nova/materialize.hpp"
#include "tenzir/nova_json_printer.hpp"
#include "tenzir/ocsf_enums.hpp"
#include "tenzir/ocsf_observables.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/pipeline.hpp"
#include "tenzir/plugin/register.hpp"
#include "tenzir/series_builder.hpp"
#include "tenzir/tql2/plugin.hpp"
#include "tenzir/value_path.hpp"
#include "tenzir/view3.hpp"

#include <arrow/type_fwd.h>
#include <boost/unordered/unordered_flat_map.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

#include <limits>
#include <unordered_map>

namespace tenzir::plugins::ocsf {
namespace {

class string_list {
public:
  string_list() = default;

  string_list(const arrow::StringArray* array, int64_t begin, int64_t length)
    : array_{array}, begin_{begin}, length_{length} {
    if (length > 0) {
      TENZIR_ASSERT(array_);
    }
  }

  auto operator==(const string_list& other) const -> bool {
    if (length_ != other.length_) {
      return false;
    }
    for (auto i = int64_t{0}; i < length_; ++i) {
      if (view_at(*array_, begin_ + i)
          != view_at(*other.array_, other.begin_ + i)) {
        return false;
      }
    }
    return true;
  }

  auto contains(std::string_view name) const -> bool {
    for (auto i = int64_t{0}; i < length_; ++i) {
      if (view_at(*array_, begin_ + i) == name) {
        return true;
      }
    }
    return false;
  }

  auto materialize() const -> std::vector<std::string> {
    auto result = std::vector<std::string>{};
    result.reserve(length_);
    for (auto i = int64_t{0}; i < length_; ++i) {
      auto value = view_at(*array_, begin_ + i);
      result.emplace_back(value ? std::string{*value} : std::string{});
    }
    return result;
  }

private:
  const arrow::StringArray* array_{nullptr};
  int64_t begin_{0};
  int64_t length_{0};
};

/// Returns a callable `int64_t -> string_list` for the given array.
auto make_string_list_function(std::shared_ptr<arrow::ListArray> list) -> auto {
  if (list) {
    TENZIR_ASSERT(is<arrow::StringArray>(*list->values()));
  }
  return [list = std::move(list)](int64_t i) {
    if (not list or list->IsNull(i)) {
      return string_list{};
    }
    auto offset = list->value_offset(i);
    auto length = list->value_length(i);
    return string_list{
      static_cast<arrow::StringArray*>(&*list->values()),
      offset,
      length,
    };
  };
}

/// Caches the null arrays created when back-filling missing schema fields, so
/// that repeated batches with the same layout share a single set of buffers
/// instead of allocating fresh ones per batch. Entries depend on the enabled
/// profiles and extensions, so the cache is invalidated when those change.
struct null_fill_cache {
  std::vector<std::string> profiles;
  std::vector<std::string> extensions;
  std::unordered_map<type, std::pair<type, std::shared_ptr<arrow::Array>>>
    arrays;
};

class caster {
public:
  caster(location self, diagnostic_handler& dh, string_list profiles,
         string_list extensions, bool preserve_variants, bool null_fill,
         bool timestamp_to_ms, null_fill_cache& cache)
    : self_{self},
      dh_{dh},
      profiles_{profiles},
      extensions_{extensions},
      preserve_variants_{preserve_variants},
      null_fill_{null_fill},
      timestamp_to_ms_{timestamp_to_ms},
      cache_{cache} {
  }

  auto cast(const table_slice& slice, const type& ty, std::string_view name)
    -> table_slice {
    auto array = check(to_record_batch(slice)->ToStructArray());
    TENZIR_ASSERT(array);
    auto result
      = cast(series{slice.schema(),
                    std::static_pointer_cast<arrow::Array>(std::move(array))},
             ty, value_path{});
    auto schema = type{name, result.type};
    return table_slice{
      record_batch_from_struct_array(schema.to_arrow_schema(),
                                     as<arrow::StructArray>(*result.array)),
      std::move(schema),
    };
  }

private:
  template <basic_type Type>
  auto cast_type(const Type& ty) -> Type {
    return ty;
  }

  auto cast_type(const record_type& ty) -> record_type {
    auto fields = std::vector<record_type::field_view>{};
    for (const auto& [field_name, field_ty] : ty.fields()) {
      if (is_enabled(field_ty)) {
        fields.emplace_back(field_name, cast_type(field_ty));
      }
    }
    return record_type{fields};
  }

  auto cast_type(const list_type& ty) -> list_type {
    return list_type{cast_type(ty.value_type())};
  }

  auto cast_type(const enumeration_type&) -> enumeration_type {
    TENZIR_UNREACHABLE();
  }

  auto cast_type(const map_type&) -> map_type {
    TENZIR_UNREACHABLE();
  }

  auto cast_type(const type& ty) -> type {
    if (ty.attribute("variant")) {
      // Preserve the schema's own attributes (`variant`, `must_be_record`, ...)
      // on the result so that downstream consumers (e.g. `to_clickhouse`) can
      // still identify this as a variant field, even though its actual shape
      // is not statically known.
      auto attributes = collect(ty.attributes());
      if (not preserve_variants_) {
        return type{string_type{}, std::move(attributes)};
      }
      // We don't know the actual type, so we just use `null`.
      return type{null_type{}, std::move(attributes)};
    }
    if (timestamp_to_ms_ and ty.attribute("epochtime")) {
      TENZIR_ASSERT(ty.kind().is<time_type>());
      return type{int64_type{}};
    }
    return match(ty, [&](const auto& ty) {
      return type{cast_type(ty)};
    });
  }

  template <basic_type Type>
  auto cast(basic_series<Type> input, const Type&, value_path path)
    -> basic_series<Type> {
    TENZIR_UNUSED(path);
    return input;
  }

  auto cast(series input, const type& ty, value_path path) -> series {
    auto nullify_empty_records
      = ty.attribute("nullify_empty_records").has_value();
    if (ty.attribute("variant")) {
      TENZIR_ASSERT(is<null_type>(ty));
      // Preserve the schema's own attributes (`variant`, `must_be_record`,
      // ...) on every value returned below, so that downstream consumers
      // (e.g. `to_clickhouse`) can still identify this as a variant field
      // regardless of what concrete shape (or absence of data) it ends up
      // with. These attributes belong to `ty` (the target schema's declared
      // type), not to `input.type` (the source data's type), which never
      // carried them to begin with.
      auto attributes = collect(ty.attributes());
      if (ty.attribute("must_be_record")
          and not input.type.kind().is_any<null_type, record_type>()
          // Strings are also allowed so that `ocsf_apply` is idempotent.
          and (preserve_variants_ or not input.type.kind().is<string_type>())) {
        diagnostic::warning("expected type `record` for `{}`, but got `{}`",
                            path, input.type.kind())
          .primary(self_)
          .emit(dh_);
        auto result_ty = preserve_variants_
                           ? type{null_type{}, std::move(attributes)}
                           : type{string_type{}, std::move(attributes)};
        return series{result_ty, check(arrow::MakeArrayOfNull(
                                   result_ty.to_arrow_type(), input.length(),
                                   tenzir::arrow_memory_pool()))};
      }
      if (not preserve_variants_) {
        auto result = print_json(input, nullify_empty_records);
        return series{type{result.type, std::move(attributes)},
                      std::move(result.array)};
      }
      if (nullify_empty_records) {
        if (auto* record_ty = try_as<record_type>(input.type)) {
          if (record_ty->num_fields() == 0) {
            auto result = series::null(record_type{}, input.length());
            return series{type{result.type, std::move(attributes)},
                          std::move(result.array)};
          }
        }
      }
      return series{type{input.type, std::move(attributes)},
                    std::move(input.array)};
    }
    if (ty.attribute("epochtime")) {
      TENZIR_ASSERT(is<time_type>(ty));
      if (timestamp_to_ms_) {
        const auto& array = as<arrow::TimestampArray>(*input.array);
        auto b = arrow::Int64Builder{tenzir::arrow_memory_pool()};
        check(b.Reserve(array.length()));
        for (auto val : values(time_type{}, array)) {
          b.UnsafeAppendOrNull(
            val
              .transform([](time x) {
                return time_point_cast<std::chrono::milliseconds>(x)
                  .time_since_epoch()
                  .count();
              })
              .to_std());
        }
        return series{int64_type{}, finish(b)};
      }
    }
    auto result = match(
      std::tie(*input.array, ty),
      [&]<class Type>(const type_to_arrow_array_t<Type>&,
                      const Type& ty) -> series {
        return cast(
          basic_series<Type>{
            as<Type>(input.type),
            std::static_pointer_cast<type_to_arrow_array_t<Type>>(input.array),
          },
          ty, path);
      },
      [&](const arrow::UInt64Array& array, const int64_type&) -> series {
        auto int_builder = arrow::Int64Builder{tenzir::arrow_memory_pool()};
        check(int_builder.Reserve(array.length()));
        auto warned = false;
        for (auto i = int64_t{0}; i < array.length(); ++i) {
          if (array.IsNull(i)) {
            check(int_builder.AppendNull());
          } else {
            auto value = array.Value(i);
            if (not std::in_range<int64_t>(value)) {
              if (not warned) {
                diagnostic::warning("integer in `{}` exceeds maximum", path)
                  .note("found {}", value)
                  .primary(self_)
                  .emit(dh_);
                warned = true;
              }
              check(int_builder.AppendNull());
            } else {
              check(int_builder.Append(static_cast<int64_t>(value)));
            }
          }
        }
        return series{int64_type{}, finish(int_builder)};
      },
      [&]<class Array, class Type>(const Array& array, const Type& ty) -> series
        requires(not std::same_as<Array, type_to_arrow_array_t<Type>>)
      {
        if constexpr (not std::same_as<Array, arrow::NullArray>) {
          diagnostic::warning("expected type `{}` for `{}`, but got `{}`",
                              type_kind::of<Type>, path,
                              type_kind::of<type_from_arrow_t<Array>>)
            .primary(self_)
            .emit(dh_);
        }
        auto cast_ty = cast_type(ty);
        return series{cast_ty, check(arrow::MakeArrayOfNull(
                                 cast_ty.to_arrow_type(), array.length(),
                                 tenzir::arrow_memory_pool()))};
      });
    return result;
  }

  auto cast(basic_series<enumeration_type>, const enumeration_type&, value_path)
    -> basic_series<enumeration_type> {
    TENZIR_UNREACHABLE();
  }

  auto cast(basic_series<map_type>, const map_type&, value_path)
    -> basic_series<map_type> {
    TENZIR_UNREACHABLE();
  }

  auto cast(basic_series<list_type> input, const list_type& ty, value_path path)
    -> basic_series<list_type> {
    auto values = cast(series{input.type.value_type(), input.array->values()},
                       ty.value_type(), path.list());
    return dangerously_rejoin_list_series(values, *input.array);
  }

  auto is_profile_enabled(const type& ty) -> bool {
    auto profile = ty.attribute("profile");
    if (profile) {
      return profiles_.contains(*profile);
    }
    auto profiles = ty.attribute("profiles");
    if (not profiles) {
      return true;
    }
    for (auto name : detail::split(*profiles, "|")) {
      if (profiles_.contains(name)) {
        return true;
      }
    }
    return false;
  }

  auto is_extension_enabled(const type& ty) -> bool {
    auto extension = ty.attribute("extension");
    return not extension or extensions_.contains(*extension);
  }

  auto is_profile_extension_enabled(const type& ty) -> bool {
    auto profile_extensions = ty.attribute("profile_extensions");
    if (not profile_extensions) {
      return true;
    }
    for (auto profile_extension : detail::split(*profile_extensions, "|")) {
      auto [profile, extension] = detail::split_once(profile_extension, ":");
      TENZIR_ASSERT(not profile.empty());
      TENZIR_ASSERT(not extension.empty());
      if (profiles_.contains(profile) and extensions_.contains(extension)) {
        return true;
      }
    }
    return false;
  }

  auto is_enabled(const type& ty) -> bool {
    return is_profile_enabled(ty) and is_extension_enabled(ty)
           and is_profile_extension_enabled(ty);
  }

  auto cast(basic_series<record_type> input, const record_type& ty,
            value_path path) -> basic_series<record_type> {
    auto fields = std::vector<record_type::field_view>{};
    auto field_arrays = arrow::ArrayVector{};
    for (auto&& field : ty.fields()) {
      if (not is_enabled(field.type)) {
        continue;
      }
      auto field_series = input.field(field.name);
      if (field_series) {
        auto casted
          = cast(std::move(*field_series), field.type, path.field(field.name));
        field_arrays.push_back(std::move(casted.array));
        fields.emplace_back(field.name, std::move(casted.type));
        continue;
      }
      if (null_fill_) {
        // No warning if the a target field does not exist.
        auto [it, inserted] = cache_.arrays.try_emplace(field.type);
        auto& [cast_ty, nulls] = it->second;
        if (inserted) {
          cast_ty = cast_type(field.type);
        }
        // We need the exact length because the arrays end up as top-level
        // record batch columns, which may not be longer than the batch.
        if (not nulls or nulls->length() != input.array->length()) {
          nulls = check(arrow::MakeArrayOfNull(cast_ty.to_arrow_type(),
                                               input.array->length(),
                                               tenzir::arrow_memory_pool()));
        }
        fields.emplace_back(field.name, cast_ty);
        field_arrays.push_back(nulls);
        continue;
      }
    }
    for (const auto& field : input.array->struct_type()->fields()) {
      // Warn for fields that do not exist in the target type.
      auto field_path = path.field(field->name());
      auto field_index = ty.resolve_field(field->name());
      if (field_index) {
        auto field_type = ty.field(*field_index).type;
        auto profile = field_type.attribute("profile");
        if (profile and not profiles_.contains(*profile)) {
          diagnostic::warning("dropping `{}` because profile `{}` is not "
                              "enabled",
                              field_path, *profile)
            .primary(self_)
            .emit(dh_);
        }
        auto profiles = field_type.attribute("profiles");
        if (profiles and not is_profile_enabled(field_type)) {
          diagnostic::warning("dropping `{}` because none of the profiles "
                              "`{}` are enabled",
                              field_path, *profiles)
            .primary(self_)
            .emit(dh_);
        }
        auto extension = field_type.attribute("extension");
        if (extension and not extensions_.contains(*extension)) {
          diagnostic::warning("dropping `{}` because extension `{}` is not "
                              "enabled",
                              field_path, *extension)
            .primary(self_)
            .emit(dh_);
        }
        auto profile_extensions = field_type.attribute("profile_extensions");
        if (profile_extensions
            and not is_profile_extension_enabled(field_type)) {
          diagnostic::warning("dropping `{}` because no profile/extension pair "
                              "in `{}` is enabled",
                              field_path, *profile_extensions)
            .primary(self_)
            .emit(dh_);
        }
      } else {
        // We only include the field path in the note here so that we do not
        // get flooded with diagnostics in case there are many invalid fields.
        diagnostic::warning("dropping field which does not exist in schema",
                            field_path)
          .note("found `{}`", field_path)
          .primary(self_)
          .emit(dh_);
      }
    }
    auto arrow_fields = arrow::FieldVector{};
    arrow_fields.reserve(fields.size());
    for (auto& field : fields) {
      arrow_fields.push_back(field.type.to_arrow_field(field.name));
    }
    return {
      record_type{fields},
      make_struct_array(input.length(), input.array->null_bitmap(),
                        arrow_fields, field_arrays),
    };
  }

  auto print_json(series input, bool nullify_empty_records)
    -> basic_series<string_type> {
    if (auto strings = input.as<string_type>()) {
      // Keep strings as they are (assuming they are already JSON).
      return std::move(*strings);
    }
    auto builder = arrow::StringBuilder{};
    if (nullify_empty_records) {
      if (auto record_ty = try_as<record_type>(input.type)) {
        if (record_ty->num_fields() == 0) {
          check(builder.AppendNulls(input.length()));
          return {string_type{}, finish(builder)};
        }
      }
    }
    input = resolve_enumerations(std::move(input));
    auto printer = json_printer2{{.style = no_style(), .oneline = true}};
    for (auto value : values3(*input.array)) {
      if (is<caf::none_t>(value)) {
        // Preserve nulls instead of rendering them as a string.
        check(builder.AppendNull());
        continue;
      }
      printer.load_new(value);
      auto bytes = printer.bytes();
      check(builder.Append(reinterpret_cast<const char*>(bytes.data()),
                           detail::narrow<int32_t>(bytes.size())));
    }
    return {string_type{}, finish(builder)};
  }

  location self_;
  diagnostic_handler& dh_;
  string_list profiles_;
  string_list extensions_;
  bool preserve_variants_;
  bool null_fill_;
  bool timestamp_to_ms_;
  null_fill_cache& cache_;
};

struct metadata {
  std::shared_ptr<arrow::StringArray> version_array;
  std::shared_ptr<arrow::Int64Array> class_array;
  std::shared_ptr<arrow::StructArray> metadata_array;
};

auto extract_metadata(const table_slice& slice, location self,
                      diagnostic_handler& dh) -> Option<metadata> {
  auto ty = as<record_type>(slice.schema());
  auto metadata_index = ty.resolve_field("metadata");
  if (not metadata_index) {
    diagnostic::warning("dropping events where `metadata` does not exist")
      .primary(self)
      .emit(dh);
    return {};
  }
  auto metadata_array = std::dynamic_pointer_cast<arrow::StructArray>(
    to_record_batch(slice)->column(detail::narrow<int>(*metadata_index)));
  if (not metadata_array) {
    diagnostic::warning("dropping events where `metadata` is not a record")
      .primary(self)
      .emit(dh);
    return {};
  }
  auto version_index = metadata_array->struct_type()->GetFieldIndex("version");
  if (version_index == -1) {
    diagnostic::warning(
      "dropping events where `metadata.version` does not exist")
      .primary(self)
      .emit(dh);
    return {};
  }
  auto version_array = std::dynamic_pointer_cast<arrow::StringArray>(
    check(metadata_array->GetFlattenedField(version_index,
                                            tenzir::arrow_memory_pool())));
  if (not version_array) {
    diagnostic::warning(
      "dropping events where `metadata.version` is not a string")
      .primary(self)
      .emit(dh);
    return {};
  }
  auto class_index = ty.resolve_field("class_uid");
  if (not class_index) {
    diagnostic::warning("dropping events where `class_uid` does not exist")
      .primary(self)
      .emit(dh);
    return {};
  }
  auto class_array = std::dynamic_pointer_cast<arrow::Int64Array>(
    to_record_batch(slice)->column(detail::narrow<int>(*class_index)));
  if (not class_array) {
    diagnostic::warning("dropping events where `class_uid` is not an integer")
      .primary(self)
      .emit(dh);
    return {};
  }
  return metadata{
    .version_array = std::move(version_array),
    .class_array = std::move(class_array),
    .metadata_array = std::move(metadata_array),
  };
}

auto mangle_version(std::string_view version) -> std::string {
  auto result = std::string{};
  result.reserve(1 + version.size());
  result += 'v';
  for (auto c : version) {
    if (('0' <= c and c <= '9') or ('a' <= c and c <= 'z')
        or ('A' <= c and c <= 'Z') or c == '_') {
      result += c;
    } else if (c == '.' or c == '-') {
      result += '_';
    } else {
      // ignore
    }
  }
  return result;
}

/// Returns whether `name` is the caption of an "Other" enum value, whose
/// sibling carries a data source specific value. Class-specific `type_uid`
/// enums prefix the caption with the class name.
auto is_other(std::string_view name) -> bool {
  return name == "Other" or name.ends_with(": Other");
}

auto mangle_class_name(std::string_view class_name) -> std::string {
  auto result = std::string{};
  for (auto c : class_name) {
    if (c == ' ') {
      result += '_';
    } else {
      result += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
  }
  return result;
}

class trimmer {
public:
  trimmer(bool drop_optional, bool drop_recommended)
    : drop_optional_{drop_optional}, drop_recommended_{drop_recommended} {
  }

  auto trim(const table_slice& slice, const type& ty) -> table_slice {
    auto result = trim(series{slice}, ty);
    return table_slice{
      record_batch_from_struct_array(result.type.to_arrow_schema(),
                                     as<arrow::StructArray>(*result.array)),
      std::move(result.type),
    };
  }

private:
  template <class Type>
    requires(basic_type<Type> or std::same_as<Type, enumeration_type>)
  auto trim(basic_series<Type> input, const Type& ty) -> basic_series<Type> {
    TENZIR_UNUSED(ty);
    return input;
  }

  auto trim(basic_series<map_type> input, const map_type& ty)
    -> basic_series<map_type> {
    TENZIR_UNUSED(input, ty);
    TENZIR_UNREACHABLE();
  }

  auto trim(basic_series<list_type> input, const list_type& ty)
    -> basic_series<list_type> {
    auto values = trim(series{input.type.value_type(), input.array->values()},
                       ty.value_type());
    return dangerously_rejoin_list_series(values, *input.array);
  }

  auto trim(series input, const type& ty) -> series {
    if (ty.attribute("variant")) {
      // Do not attempt trimming in variant fields.
      return input;
    }
    auto name = input.type.name();
    auto attributes = collect(input.type.attributes());
    return match(
      std::tie(input, ty),
      [&]<class Type>(basic_series<Type> input, const Type& ty) -> series {
        auto result = trim(std::move(input), ty);
        return series{
          type{name, result.type, std::move(attributes)},
          std::move(result.array),
        };
      },
      [&]<class Actual, class Expected>(basic_series<Actual>,
                                        const Expected&) -> series {
        // TODO: Figure out what to do in this case.
        return input;
      });
  }

  auto trim(basic_series<record_type> input, const record_type& ty)
    -> basic_series<record_type> {
    auto fields = std::vector<series_field>{};
    for (auto&& field : input.fields()) {
      auto field_ty = ty.field(field.name);
      if (not field_ty) {
        // TODO: Field does not exist according to OCSF.
        continue;
      }
      if (should_drop(*field_ty)) {
        continue;
      }
      fields.emplace_back(field.name, trim(std::move(field.data), *field_ty));
    }
    return make_record_series(fields, *input.array);
  }

  auto should_drop(const type& ty) const -> bool {
    if (drop_optional_ and ty.attribute("optional")) {
      return true;
    }
    if (drop_recommended_ and ty.attribute("recommended")) {
      return true;
    }
    return false;
  }

  bool drop_optional_{};
  bool drop_recommended_{};
};

struct ocsf_schema {
  ocsf_schema(class type type, std::string_view class_name,
              std::string mangled_class_name)
    : type{std::move(type)},
      class_name{class_name},
      mangled_class_name{std::move(mangled_class_name)} {
  }

  class type type;
  std::string_view class_name;
  std::string mangled_class_name;
};

/// Returns the schema of the given OCSF version and class, if there is one.
/// Shared by the runtime and the optimizer, so that both agree on which events
/// resolve.
auto find_ocsf_schema(std::string_view version, int64_t class_uid)
  -> Option<ocsf_schema> {
  auto parsed_version = parse_ocsf_version(version);
  if (not parsed_version) {
    return None{};
  }
  auto class_name = ocsf_class_name(*parsed_version, class_uid);
  if (not class_name) {
    return None{};
  }
  auto mangled_class_name = mangle_class_name(*class_name);
  auto ty = modules::get_schema(
    fmt::format("_ocsf.{}.{}", mangle_version(version), mangled_class_name));
  if (not ty) {
    return None{};
  }
  return ocsf_schema{
    std::move(*ty),
    *class_name,
    std::move(mangled_class_name),
  };
}

auto get_ocsf_schema(Option<std::string_view> version,
                     Option<int64_t> class_uid, location self,
                     diagnostic_handler& dh,
                     std::string_view action = "dropping events")
  -> Option<ocsf_schema> {
  if (not version) {
    diagnostic::warning("{} where `metadata.version` is null", action)
      .primary(self)
      .emit(dh);
    return {};
  }
  auto parsed_version = parse_ocsf_version(*version);
  if (not parsed_version) {
    diagnostic::warning("{} with unknown OCSF version", action)
      .primary(self)
      .note("found {:?}", *version)
      .emit(dh);
    return {};
  }
  if (not class_uid) {
    diagnostic::warning("{} where `class_uid` is null", action)
      .primary(self)
      .emit(dh);
    return {};
  }
  auto class_name = ocsf_class_name(*parsed_version, *class_uid);
  if (not class_name) {
    diagnostic::warning("{} where `class_uid` is unknown", action)
      .primary(self)
      .note("could not find class for value `{}`", *class_uid)
      .emit(dh);
    return {};
  }
  auto schema = find_ocsf_schema(*version, *class_uid);
  if (not schema) {
    diagnostic::warning("could not find schema for the given event")
      .primary(self)
      .note("tried to find version {:?} for class {:?}", *version, *class_name)
      .emit(dh);
  }
  return schema;
}

auto process_trim_slice(const table_slice& slice, location self,
                        diagnostic_handler& dh, bool drop_optional,
                        bool drop_recommended) -> std::vector<table_slice> {
  auto result = std::vector<table_slice>{};
  if (slice.rows() == 0) {
    result.emplace_back();
    return result;
  }
  auto metadata = extract_metadata(slice, self, dh);
  if (not metadata) {
    result.emplace_back();
    return result;
  }
  auto& version_array = metadata->version_array;
  auto& class_array = metadata->class_array;
  // Figure out longest slices that share:
  // - metadata.version
  // - class_uid
  // We do not take profiles or extensions into account here because that is
  // not strictly needed for trimming.
  auto begin = int64_t{0};
  auto end = begin;
  auto version = view_at(*version_array, begin);
  auto class_uid = view_at(*class_array, begin);
  auto process = [&]() {
    auto schema = get_ocsf_schema(version, class_uid, self, dh);
    if (not schema) {
      result.emplace_back();
      return;
    }
    result.push_back(trimmer{drop_optional, drop_recommended}.trim(
      subslice(slice, begin, end), schema->type));
  };
  for (; end < class_array->length(); ++end) {
    auto next_version = view_at(*version_array, end);
    auto next_class_uid = view_at(*class_array, end);
    if (next_version == version and next_class_uid == class_uid) {
      continue;
    }
    process();
    begin = end;
    version = next_version;
    class_uid = next_class_uid;
  }
  process();
  return result;
}

auto process_derive_slice(const table_slice& slice, location self,
                          diagnostic_handler& dh) -> std::vector<table_slice>;

auto process_cast_slice(const table_slice& slice, location self,
                        diagnostic_handler& dh, bool preserve_variants,
                        bool null_fill, bool timestamp_to_ms,
                        null_fill_cache& cache) -> std::vector<table_slice> {
  auto result = std::vector<table_slice>{};
  if (slice.rows() == 0) {
    result.emplace_back();
    return result;
  }
  auto metadata = extract_metadata(slice, self, dh);
  if (not metadata) {
    result.emplace_back();
    return result;
  }
  auto& version_array = metadata->version_array;
  auto& class_array = metadata->class_array;
  auto& metadata_array = metadata->metadata_array;
  auto profiles_at = std::invoke([&]() {
    auto profiles_index
      = metadata_array->struct_type()->GetFieldIndex("profiles");
    if (profiles_index == -1) {
      return make_string_list_function(nullptr);
    }
    auto profiles_array = check(metadata_array->GetFlattenedField(
      profiles_index, tenzir::arrow_memory_pool()));
    if (dynamic_cast<arrow::NullArray*>(&*profiles_array)) {
      return make_string_list_function(nullptr);
    };
    auto profiles_lists
      = std::dynamic_pointer_cast<arrow::ListArray>(std::move(profiles_array));
    if (not profiles_lists) {
      diagnostic::warning("ignoring profiles for events where "
                          "`metadata.profiles` is not a list")
        .primary(self)
        .emit(dh);
      return make_string_list_function(nullptr);
    }
    if (dynamic_cast<arrow::NullArray*>(&*profiles_lists->values())) {
      return make_string_list_function(nullptr);
    }
    if (not dynamic_cast<arrow::StringArray*>(&*profiles_lists->values())) {
      diagnostic::warning("ignoring profiles for events where "
                          "`metadata.profiles` is not a list of strings")
        .primary(self)
        .emit(dh);
      return make_string_list_function(nullptr);
    }
    // Optimize the case where we know that all lists are trivially empty.
    if (profiles_lists->value_offset(0)
        == profiles_lists->value_offset(profiles_lists->length())) {
      return make_string_list_function(nullptr);
    }
    return make_string_list_function(profiles_lists);
  });
  auto extensions_at = std::invoke([&] {
    auto extensions_index
      = metadata_array->struct_type()->GetFieldIndex("extensions");
    if (extensions_index == -1) {
      return make_string_list_function(nullptr);
    }
    auto extensions_array = check(metadata_array->GetFlattenedField(
      extensions_index, tenzir::arrow_memory_pool()));
    if (dynamic_cast<arrow::NullArray*>(&*extensions_array)) {
      return make_string_list_function(nullptr);
    };
    auto extensions_lists = std::dynamic_pointer_cast<arrow::ListArray>(
      std::move(extensions_array));
    if (not extensions_lists) {
      diagnostic::warning("ignoring extensions for events where "
                          "`metadata.extensions` is not a list")
        .primary(self)
        .emit(dh);
      return make_string_list_function(nullptr);
    }
    if (dynamic_cast<arrow::NullArray*>(&*extensions_lists->values())) {
      return make_string_list_function(nullptr);
    }
    auto* extensions_structs
      = dynamic_cast<arrow::StructArray*>(&*extensions_lists->values());
    if (not extensions_structs) {
      diagnostic::warning("ignoring extensions for events where "
                          "`metadata.extensions` is not a list of records")
        .primary(self)
        .emit(dh);
      return make_string_list_function(nullptr);
    }
    auto name_index = extensions_structs->struct_type()->GetFieldIndex("name");
    if (name_index == -1) {
      diagnostic::warning("ignoring extensions for events where "
                          "`metadata.extensions[].name` does not exist")
        .primary(self)
        .emit(dh);
      return make_string_list_function(nullptr);
    }
    auto name_array = check(extensions_structs->GetFlattenedField(
      name_index, tenzir::arrow_memory_pool()));
    if (not dynamic_cast<arrow::StringArray*>(&*name_array)) {
      diagnostic::warning("ignoring extensions for events where "
                          "`metadata.extensions[].name` is not a string")
        .primary(self)
        .emit(dh);
      return make_string_list_function(nullptr);
    }
    auto name_lists = dangerously_rejoin_list_series(
      series{string_type{}, name_array}, *extensions_lists);
    return make_string_list_function(std::move(name_lists.array));
  });
  // Figure out longest slices that share:
  // - metadata.version
  // - metadata.profiles
  // - class_uid
  // - metadata.extensions[].name
  // Since we only support extensions that are served by the OCSF server
  // for the corresponding version, we know that they have a
  // non-conflicting name and there is no need to take their version into
  // account (although we could check for consistency with the event).
  auto begin = int64_t{0};
  auto end = begin;
  auto version = view_at(*version_array, begin);
  auto class_uid = view_at(*class_array, begin);
  auto profiles = profiles_at(begin);
  auto extensions = extensions_at(begin);
  auto process = [&]() {
    auto schema = get_ocsf_schema(version, class_uid, self, dh);
    if (not schema) {
      result.emplace_back();
      return;
    }
    auto extension = schema->type.attribute("extension");
    if (extension and not extensions.contains(*extension)) {
      diagnostic::warning("dropping event for class {:?} because extension "
                          "{:?} is not enabled",
                          schema->class_name, *extension)
        .primary(self)
        .emit(dh);
      result.emplace_back();
      return;
    }
    auto type_name = "ocsf." + schema->mangled_class_name;
    if (null_fill) {
      auto current_profiles = profiles.materialize();
      auto current_extensions = extensions.materialize();
      if (cache.profiles != current_profiles
          or cache.extensions != current_extensions) {
        cache.arrays.clear();
        cache.profiles = std::move(current_profiles);
        cache.extensions = std::move(current_extensions);
      }
    }
    result.push_back(
      caster{self, dh, profiles, extensions, preserve_variants, null_fill,
             timestamp_to_ms, cache}
        .cast(subslice(slice, begin, end), schema->type, type_name));
  };
  for (; end < class_array->length(); ++end) {
    auto next_version = view_at(*version_array, end);
    auto next_class_uid = view_at(*class_array, end);
    auto next_profiles = profiles_at(end);
    auto next_extensions = extensions_at(end);
    if (next_version == version and next_class_uid == class_uid
        and next_profiles == profiles and extensions == next_extensions) {
      continue;
    }
    process();
    begin = end;
    version = next_version;
    class_uid = next_class_uid;
    profiles = next_profiles;
    extensions = next_extensions;
  }
  process();
  return result;
}

class deriver {
public:
  deriver(location self, diagnostic_handler& dh) : self_{self}, dh_{dh} {
  }

  auto derive(const table_slice& slice, const type& ty) -> table_slice {
    auto result = derive(series{slice}, ty, value_path{});
    return table_slice{
      record_batch_from_struct_array(result.type.to_arrow_schema(),
                                     as<arrow::StructArray>(*result.array)),
      std::move(result.type),
    };
  }

private:
  template <class Type>
    requires(basic_type<Type> or std::same_as<Type, enumeration_type>)
  auto derive(basic_series<Type> input, const Type& ty, value_path path)
    -> basic_series<Type> {
    TENZIR_UNUSED(ty, path);
    return input;
  }

  auto derive(basic_series<map_type> input, const map_type& ty, value_path path)
    -> basic_series<map_type> {
    TENZIR_UNUSED(input, ty, path);
    TENZIR_UNREACHABLE();
  }

  auto derive(basic_series<list_type> input, const list_type& ty,
              value_path path) -> basic_series<list_type> {
    auto values = derive(input.list_values(), ty.value_type(), path.list());
    return make_list_series_with_offsets(
      values, rebase_list_array_buffers(*input.array));
  }

  auto derive(series input, const type& ty, value_path path) -> series {
    if (ty.attribute("variant")) {
      // Do not attempt derivation in variant fields.
      return input;
    }
    auto name = input.type.name();
    auto attributes = collect(input.type.attributes());
    return match(
      std::tie(input, ty),
      [&]<class Type>(basic_series<Type> input, const Type& ty) -> series {
        auto result = derive(std::move(input), ty, path);
        return series{
          type{name, result.type, std::move(attributes)},
          std::move(result.array),
        };
      },
      [&]<class Actual, class Expected>(basic_series<Actual>,
                                        const Expected&) -> series {
        // TODO: Figure out what to do in this case.
        return input;
      });
  }

  auto derive(basic_series<record_type> input, const record_type& ty,
              value_path path) -> basic_series<record_type> {
    auto fields = std::vector<series_field>{};
    // Build schema lookup and sibling-to-enum map in a single pass.
    auto schema_fields = boost::unordered_flat_map<std::string_view, type>{};
    auto sibling_to_enum
      = boost::unordered_flat_map<std::string_view, std::string_view>{};
    for (auto&& [name, field_ty] : ty.fields()) {
      schema_fields[name] = field_ty;
      if (auto sibling = field_ty.attribute("sibling")) {
        sibling_to_enum[*sibling] = name;
      }
    }
    // Build input lookup for fast field access.
    auto input_lookup = boost::unordered_flat_map<std::string_view, series>{};
    for (auto&& field : input.fields()) {
      input_lookup[field.name] = field.data;
    }
    // Phase 1: Pre-compute derived values for enum/sibling pairs.
    auto derived_enums = boost::unordered_flat_map<std::string_view, series>{};
    auto derived_siblings
      = boost::unordered_flat_map<std::string_view, series>{};
    for (auto&& [name, field_ty] : ty.fields()) {
      auto enum_attr = field_ty.attribute("enum");
      if (not enum_attr) {
        continue; // Skip non-enums.
      }
      auto sibling_attr = field_ty.attribute("sibling");
      if (not sibling_attr) {
        // Schema invariant violated - enum without sibling attribute.
        // Skip this field pair; other enum fields may still be valid.
        continue;
      }
      auto int_name = name;
      auto string_name = *sibling_attr;
      auto int_path = path.field(int_name);
      auto string_path = path.field(string_name);
      auto int_it = input_lookup.find(int_name);
      auto string_it = input_lookup.find(string_name);
      if (int_it != input_lookup.end() and string_it != input_lookup.end()) {
        // Both exist - derive bidirectionally (preserves validation).
        auto [derived_enum, derived_sibling] = derive_bidirectionally(
          int_it->second, string_it->second, *enum_attr, int_path, string_path);
        derived_enums[int_name] = std::move(derived_enum);
        derived_siblings[string_name] = std::move(derived_sibling);
      } else if (int_it != input_lookup.end()) {
        // Only enum exists - derive sibling.
        derived_siblings[string_name]
          = derive_string_from_int(int_it->second, *enum_attr, int_path);
      } else if (string_it != input_lookup.end()) {
        // Only sibling exists - derive enum.
        derived_enums[int_name]
          = derive_int_from_string(string_it->second, *enum_attr, string_path);
      }
    }
    // Phase 2: Emit fields in original input order.
    auto processed = boost::unordered_flat_set<std::string_view>{};
    for (auto&& field : input.fields()) {
      if (processed.contains(field.name)) {
        continue;
      }
      auto schema_it = schema_fields.find(field.name);
      if (schema_it == schema_fields.end()) {
        // Non-schema field: pass through as-is without recursive derivation.
        // This is intentional - only fields defined in the OCSF schema
        // participate in enum derivation. Custom fields are preserved unchanged.
        fields.emplace_back(field.name, field.data);
        processed.insert(field.name);
        continue;
      }
      const auto& field_ty = schema_it->second;
      auto enum_attr = field_ty.attribute("enum");
      if (enum_attr) {
        // This is an enum field.
        auto sibling_attr = field_ty.attribute("sibling");
        if (not sibling_attr) {
          // Treat as regular field if schema invariant is violated.
          fields.emplace_back(field.name,
                              derive(std::move(field.data), field_ty,
                                     path.field(field.name)));
          processed.insert(field.name);
          continue;
        }
        auto int_name = field.name;
        auto string_name = *sibling_attr;
        // Get the enum value (use pre-computed if available).
        auto enum_value = [&]() -> Option<series> {
          if (auto it = derived_enums.find(int_name);
              it != derived_enums.end()) {
            return std::move(it->second);
          }
          return None{};
        }();
        // Get the derived sibling value if sibling not in input.
        auto sibling_value = [&]() -> Option<series> {
          if (not input_lookup.contains(string_name)) {
            if (auto sib_it = derived_siblings.find(string_name);
                sib_it != derived_siblings.end()) {
              return std::move(sib_it->second);
            }
          }
          return None{};
        }();
        // Emit in alphabetical order to match ocsf_cast schema ordering.
        if (int_name < string_name) {
          // Emit enum first, then sibling.
          fields.emplace_back(int_name,
                              enum_value ? std::move(*enum_value) : field.data);
          processed.insert(int_name);
          if (sibling_value) {
            fields.emplace_back(string_name, std::move(*sibling_value));
            processed.insert(string_name);
          }
        } else {
          // Emit sibling first, then enum.
          if (sibling_value) {
            fields.emplace_back(string_name, std::move(*sibling_value));
            processed.insert(string_name);
          }
          fields.emplace_back(int_name,
                              enum_value ? std::move(*enum_value) : field.data);
          processed.insert(int_name);
        }
      } else if (auto rev_it = sibling_to_enum.find(field.name);
                 rev_it != sibling_to_enum.end()) {
        // This is a sibling field.
        auto string_name = field.name;
        auto int_name = rev_it->second;
        // Get the derived enum value if enum not in input.
        auto enum_value = [&]() -> Option<series> {
          if (not input_lookup.contains(int_name)) {
            if (auto enum_it = derived_enums.find(int_name);
                enum_it != derived_enums.end()) {
              return std::move(enum_it->second);
            }
          }
          return None{};
        }();
        // Get the sibling value (use pre-computed if available).
        auto sibling_value = [&]() -> series {
          if (auto it = derived_siblings.find(string_name);
              it != derived_siblings.end()) {
            return std::move(it->second);
          }
          return field.data;
        }();
        // Emit in alphabetical order to match ocsf_cast schema ordering.
        if (int_name < string_name) {
          // Emit enum first, then sibling.
          if (enum_value) {
            fields.emplace_back(int_name, std::move(*enum_value));
            processed.insert(int_name);
          }
          fields.emplace_back(string_name, std::move(sibling_value));
          processed.insert(string_name);
        } else {
          // Emit sibling first, then enum.
          fields.emplace_back(string_name, std::move(sibling_value));
          processed.insert(string_name);
          if (enum_value) {
            fields.emplace_back(int_name, std::move(*enum_value));
            processed.insert(int_name);
          }
        }
      } else {
        // Regular field - recurse for nested records.
        fields.emplace_back(field.name, derive(std::move(field.data), field_ty,
                                               path.field(field.name)));
        processed.insert(field.name);
      }
    }
    return make_record_series(fields, *input.array);
  }

  auto derive_string_from_int(const series& int_field, std::string_view enum_id,
                              value_path int_path) -> series {
    if (int_field.as<list_type>()) {
      return string_list_from_int_list(int_field, enum_id, int_path);
    }
    return string_from_int(int_field, enum_id, int_path);
  }

  auto derive_int_from_string(const series& string_field,
                              std::string_view enum_id, value_path string_path)
    -> series {
    if (string_field.as<list_type>()) {
      return int_list_from_string_list(string_field, enum_id, string_path);
    }
    return int_from_string(string_field, enum_id, string_path);
  }

  auto same_list_layout(const arrow::ListArray& lhs,
                        const arrow::ListArray& rhs) -> bool {
    TENZIR_ASSERT_EQ(lhs.length(), rhs.length());
    if (lhs.null_count() != rhs.null_count()) {
      return false;
    }
    for (auto i = int64_t{0}; i < lhs.length(); ++i) {
      if (lhs.value_length(i) != rhs.value_length(i)
          or lhs.IsValid(i) != rhs.IsValid(i)) {
        return false;
      }
    }
    return true;
  }

  auto string_list_from_int_list(const series& int_field,
                                 std::string_view enum_id, value_path int_path)
    -> basic_series<list_type> {
    if (int_field.as<null_type>()) {
      return basic_series<list_type>::null(list_type{string_type{}},
                                           int_field.length());
    }
    auto int_list = int_field.as<list_type>();
    if (not int_list) {
      diagnostic::warning("expected field `{}` to be `list<int>`, but got `{}`",
                          int_path, int_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return basic_series<list_type>::null(list_type{string_type{}},
                                           int_field.length());
    }
    auto int_values = int_list->list_values();
    if (not int_values.as<int64_type>()) {
      diagnostic::warning("expected field `{}` to be `list<int>`, but got `{}`",
                          int_path, int_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return basic_series<list_type>::null(list_type{string_type{}},
                                           int_field.length());
    }
    auto string_values = string_from_int(int_values, enum_id, int_path.list());
    return make_list_series_with_offsets(
      string_values, rebase_list_array_buffers(*int_list->array));
  }

  auto
  int_list_from_string_list(const series& string_field,
                            std::string_view enum_id, value_path string_path)
    -> basic_series<list_type> {
    if (string_field.as<null_type>()) {
      return basic_series<list_type>::null(list_type{int64_type{}},
                                           string_field.length());
    }
    auto string_list = string_field.as<list_type>();
    if (not string_list) {
      diagnostic::warning("expected field `{}` to be `list<string>`, but got "
                          "`{}`",
                          string_path, string_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return basic_series<list_type>::null(list_type{int64_type{}},
                                           string_field.length());
    }
    auto string_values = string_list->list_values();
    if (not string_values.as<string_type>()) {
      diagnostic::warning("expected field `{}` to be `list<string>`, but got "
                          "`{}`",
                          string_path, string_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return basic_series<list_type>::null(list_type{int64_type{}},
                                           string_field.length());
    }
    auto int_values
      = int_from_string(string_values, enum_id, string_path.list());
    return make_list_series_with_offsets(
      int_values, rebase_list_array_buffers(*string_list->array));
  }

  auto
  derive_bidirectionally(const series& int_field, const series& string_field,
                         std::string_view enum_id, value_path int_path,
                         value_path string_path) -> std::pair<series, series> {
    auto int_array = int_field.as<int64_type>();
    if (not int_array) {
      if (int_field.as<null_type>()) {
        return {
          derive_int_from_string(string_field, enum_id, string_path),
          string_field,
        };
      }
      if (auto int_list = int_field.as<list_type>()) {
        auto string_list = string_field.as<list_type>();
        if (not string_list) {
          if (string_field.as<null_type>()) {
            return {
              int_field,
              derive_string_from_int(int_field, enum_id, int_path),
            };
          }
          diagnostic::warning("field `{}` must be `list<string>`, but got `{}`",
                              string_path, string_field.type.kind())
            .primary(self_)
            .emit(dh_);
          return {int_field, string_field};
        }
        auto int_values = int_list->list_values().as<int64_type>();
        auto string_values = string_list->list_values().as<string_type>();
        if (not int_values or not string_values) {
          diagnostic::warning("fields `{}` and `{}` must be `list<int>` and "
                              "`list<string>`",
                              int_path, string_path)
            .primary(self_)
            .emit(dh_);
          return {int_field, string_field};
        }
        if (not same_list_layout(*int_list->array, *string_list->array)) {
          diagnostic::warning("found inconsistent list layout between `{}` "
                              "and `{}`",
                              int_path, string_path)
            .primary(self_)
            .emit(dh_);
          return {int_field, string_field};
        }
        auto [derived_ints, derived_strings]
          = derive_bidirectionally(*int_values, *string_values, enum_id,
                                   int_path.list(), string_path.list());
        return {
          make_list_series_with_offsets(
            derived_ints, rebase_list_array_buffers(*int_list->array)),
          make_list_series_with_offsets(
            derived_strings, rebase_list_array_buffers(*string_list->array)),
        };
      }
      diagnostic::warning("field `{}` must be `int`, but got `{}`", int_path,
                          int_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return {int_field, string_field};
    }
    auto string_array = string_field.as<string_type>();
    if (not string_array) {
      if (string_field.as<null_type>()) {
        return {
          int_field,
          derive_string_from_int(int_field, enum_id, int_path),
        };
      }
      diagnostic::warning("field `{}` must be `string`, but got `{}`",
                          string_path, string_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return {int_field, string_field};
    }
    return derive_bidirectionally(*int_array, *string_array, enum_id, int_path,
                                  string_path);
  }

  auto derive_bidirectionally(const basic_series<int64_type>& int_field,
                              const basic_series<string_type>& string_field,
                              std::string_view enum_id, value_path int_path,
                              value_path string_path)
    -> std::pair<basic_series<int64_type>, basic_series<string_type>> {
    const auto& enum_lookup = check(get_ocsf_int_to_string(enum_id)).get();
    const auto& reverse_lookup = check(get_ocsf_string_to_int(enum_id)).get();
    auto int_builder = arrow::Int64Builder{tenzir::arrow_memory_pool()};
    auto string_builder = arrow::StringBuilder{};
    check(int_builder.Reserve(int_field.length()));
    check(string_builder.Reserve(string_field.length()));
    for (auto i = int64_t{0}; i < int_field.length(); ++i) {
      auto int_value = int_field.at(i);
      auto string_value = string_field.at(i);
      // Determine final values based on derivation rules
      auto int_result = int_value;
      auto string_result = string_value;
      if (int_value and string_value) {
        // Both present - just validate consistency
        auto expected_string = enum_lookup.find(*int_value);
        if (expected_string == enum_lookup.end()) {
          diagnostic::warning("found invalid value for `{}`", int_path)
            .primary(self_)
            .note("got {}", *int_value)
            .emit(dh_);
        }
        // When the integer maps to "Other" (typically 99), the string sibling
        // is explicitly a free-form, source-specific value per the OCSF spec.
        // Do not validate it against the enum lookup or check consistency.
        auto other = expected_string != enum_lookup.end()
                     and is_other(expected_string->second);
        if (not other) {
          auto expected_int = reverse_lookup.find(*string_value);
          if (expected_int == reverse_lookup.end()) {
            diagnostic::warning("found invalid value for `{}`", string_path)
              .primary(self_)
              .note("got {:?}", *string_value)
              .emit(dh_);
          }
          if (expected_string != enum_lookup.end()
              and expected_int != reverse_lookup.end()) {
            if (*int_value != expected_int->second
                or *string_value != expected_string->second) {
              diagnostic::warning("found inconsistency between `{}` and `{}`",
                                  int_path, string_path)
                .primary(self_)
                .note("got {} ({:?}) and {:?} ({})", *int_value,
                      expected_string->second, *string_value,
                      expected_int->second)
                .emit(dh_);
            }
          }
        }
      } else if (int_value and not string_value) {
        // Derive string from int
        auto it = enum_lookup.find(*int_value);
        if (it != enum_lookup.end()) {
          string_result = it->second;
        } else {
          diagnostic::warning("found invalid value for field `{}`", int_path)
            .primary(self_)
            .note("got {}", *int_value)
            .emit(dh_);
        }
      } else if (string_value and not int_value) {
        // Derive int from string
        auto it = reverse_lookup.find(*string_value);
        if (it != reverse_lookup.end()) {
          int_result = it->second;
        } else {
          diagnostic::warning("found invalid value for field `{}`", string_path)
            .primary(self_)
            .note("got {:?}", *string_value)
            .emit(dh_);
        }
      } else {
        // Both are null. Keep them as-is, no warning.
      }
      if (int_result) {
        check(int_builder.Append(*int_result));
      } else {
        check(int_builder.AppendNull());
      }
      if (string_result) {
        check(string_builder.Append(*string_result));
      } else {
        check(string_builder.AppendNull());
      }
    }
    return {finish(int_builder), finish(string_builder)};
  }

  auto string_from_int(const series& int_field, std::string_view enum_id,
                       value_path int_path) -> basic_series<string_type> {
    if (int_field.as<null_type>()) {
      return basic_series<string_type>::null(int_field.length());
    }
    auto enum_int_array = int_field.as<int64_type>();
    if (not enum_int_array) {
      diagnostic::warning("expected field `{}` to be `int`, but got `{}`",
                          int_path, int_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return basic_series<string_type>::null(int_field.length());
    }
    const auto& int_to_string = check(get_ocsf_int_to_string(enum_id)).get();
    auto string_builder = arrow::StringBuilder{};
    check(string_builder.Reserve(int_field.length()));
    for (auto i = int64_t{0}; i < int_field.length(); ++i) {
      if (auto value = enum_int_array->at(i)) {
        auto it = int_to_string.find(*value);
        if (it != int_to_string.end()) {
          check(string_builder.Append(it->second));
        } else {
          diagnostic::warning("found invalid value for `{}`", int_path)
            .primary(self_)
            .note("got {}", *value)
            .emit(dh_);
          check(string_builder.AppendNull());
        }
      } else {
        check(string_builder.AppendNull());
      }
    }
    return finish(string_builder);
  }

  auto int_from_string(const series& string_field, std::string_view enum_id,
                       value_path string_path) -> basic_series<int64_type> {
    if (string_field.as<null_type>()) {
      return basic_series<int64_type>::null(string_field.length());
    }
    auto sibling_string_array = string_field.as<string_type>();
    if (not sibling_string_array) {
      diagnostic::warning("expected field `{}` to be `string`, but got `{}`",
                          string_path, string_field.type.kind())
        .primary(self_)
        .emit(dh_);
      return basic_series<int64_type>::null(string_field.length());
    }
    const auto& string_to_int = check(get_ocsf_string_to_int(enum_id)).get();
    auto int_builder = arrow::Int64Builder{tenzir::arrow_memory_pool()};
    check(int_builder.Reserve(string_field.length()));
    for (auto i = int64_t{0}; i < string_field.length(); ++i) {
      if (auto value = sibling_string_array->at(i)) {
        auto it = string_to_int.find(*value);
        if (it != string_to_int.end()) {
          check(int_builder.Append(it->second));
        } else {
          diagnostic::warning("found invalid value for `{}`", string_path)
            .primary(self_)
            .note("got {:?}", *value)
            .emit(dh_);
          check(int_builder.AppendNull());
        }
      } else {
        check(int_builder.AppendNull());
      }
    }
    return finish(int_builder);
  }

  location self_;
  diagnostic_handler& dh_;
};

auto process_derive_slice(const table_slice& slice, location self,
                          diagnostic_handler& dh) -> std::vector<table_slice> {
  auto result = std::vector<table_slice>{};
  if (slice.rows() == 0) {
    result.emplace_back();
    return result;
  }
  auto metadata = extract_metadata(slice, self, dh);
  if (not metadata) {
    result.emplace_back();
    return result;
  }
  auto& version_array = metadata->version_array;
  auto& class_array = metadata->class_array;
  // Figure out longest slices that share:
  // - metadata.version
  // - class_uid
  auto begin = int64_t{0};
  auto end = begin;
  auto version = view_at(*version_array, begin);
  auto class_uid = view_at(*class_array, begin);
  auto process = [&]() {
    auto schema = get_ocsf_schema(version, class_uid, self, dh);
    if (not schema) {
      result.emplace_back();
      return;
    }
    result.push_back(
      deriver{self, dh}.derive(subslice(slice, begin, end), schema->type));
  };
  for (; end < class_array->length(); ++end) {
    auto next_version = view_at(*version_array, end);
    auto next_class_uid = view_at(*class_array, end);
    if (next_version == version and next_class_uid == class_uid) {
      continue;
    }
    process();
    begin = end;
    version = next_version;
    class_uid = next_class_uid;
  }
  process();
  return result;
}

namespace nova_ocsf {

using namespace nova;

auto field(RowView<Record> record, std::string_view name)
  -> Option<RowView<Data>> {
  for (auto [key, value] : record) {
    if (key == name) {
      return value;
    }
  }
  return None{};
}

struct Group {
  ocsf_schema schema;
  std::string version;
  int64_t class_uid;
  std::vector<std::string> profiles;
  std::vector<std::string> extensions;
  storage::BitMap rows;
};

/// Why `read_ocsf_names` ignored the names of an event.
enum class NamesProblem {
  none,
  not_a_list,
  not_records,
  missing_name,
  not_strings,
};

/// Reads the names in `metadata.profiles`, or in `metadata.extensions` if
/// `extension` is set, from `value`. Ignores all names if they are malformed.
/// Shared by the runtime and the optimizer, so that both agree on which fields
/// are enabled.
auto read_ocsf_names(Option<RowView<Data>> value, bool extension)
  -> std::pair<std::vector<std::string>, NamesProblem> {
  auto names = std::vector<std::string>{};
  if (not value or is<RowView<Null>>(*value)) {
    return {std::move(names), NamesProblem::none};
  }
  auto list = try_as<RowView<List>>(*value);
  if (not list) {
    return {std::vector<std::string>{}, NamesProblem::not_a_list};
  }
  for (auto item : *list) {
    if (is<RowView<Null>>(item)) {
      continue;
    }
    if (extension) {
      auto record = try_as<RowView<Record>>(item);
      if (not record) {
        return {std::vector<std::string>{}, NamesProblem::not_records};
      }
      auto name = field(*record, "name");
      if (not name) {
        return {std::vector<std::string>{}, NamesProblem::missing_name};
      }
      item = *name;
      if (is<RowView<Null>>(item)) {
        continue;
      }
    }
    auto text = try_as<RowView<String>>(item);
    if (not text) {
      return {std::vector<std::string>{}, NamesProblem::not_strings};
    }
    names.emplace_back(**text);
  }
  return {std::move(names), NamesProblem::none};
}

auto groups(Array<Record> const& input, storage::BitMap& active, location self,
            diagnostic_handler& dh, bool with_profiles = false,
            std::string_view action = "dropping events") -> std::vector<Group> {
  auto result = std::vector<Group>{};
  auto masks = std::vector<storage::BitMap::Mutable>{};
  auto accepted = storage::BitMap::Mutable{input.length()};
  for (auto row : storage::true_bits(active)) {
    auto record = input.get(row);
    auto meta = field(record, "metadata");
    auto metadata = meta ? try_as<RowView<Record>>(*meta) : nullptr;
    if (not metadata) {
      diagnostic::warning("{} where `metadata` {}", action,
                          meta ? "is not a record" : "does not exist")
        .primary(self)
        .emit(dh);
      continue;
    }
    auto version = field(*metadata, "version");
    auto class_uid = field(record, "class_uid");
    auto version_value = Option<std::string_view>{};
    auto class_value = Option<int64_t>{};
    if (not version
        or (not is<RowView<Null>>(*version)
            and not is<RowView<String>>(*version))) {
      diagnostic::warning("{} where `metadata.version` {}", action,
                          version ? "is not a string" : "does not exist")
        .primary(self)
        .emit(dh);
      continue;
    }
    if (not class_uid
        or (not is<RowView<Null>>(*class_uid)
            and not is<RowView<Int>>(*class_uid))) {
      diagnostic::warning("{} where `class_uid` {}", action,
                          class_uid ? "is not an integer" : "does not exist")
        .primary(self)
        .emit(dh);
      continue;
    }
    if (auto value = try_as<RowView<String>>(*version)) {
      version_value = **value;
    }
    if (auto value = try_as<RowView<Int>>(*class_uid)) {
      class_value = **value;
    }
    auto read_names = [&](std::string_view name, bool extension) {
      auto [names, problem]
        = read_ocsf_names(field(*metadata, name), extension);
      switch (problem) {
        case NamesProblem::none:
          break;
        case NamesProblem::not_a_list:
          diagnostic::warning("ignoring {} for events where `metadata.{}` is "
                              "not "
                              "a list",
                              name, name)
            .primary(self)
            .emit(dh);
          break;
        case NamesProblem::not_records:
          diagnostic::warning(
            "ignoring extensions for events where `metadata.extensions` is "
            "not a list of records")
            .primary(self)
            .emit(dh);
          break;
        case NamesProblem::missing_name:
          diagnostic::warning("ignoring extensions for events where "
                              "`metadata.extensions[].name` does not exist")
            .primary(self)
            .emit(dh);
          break;
        case NamesProblem::not_strings:
          diagnostic::warning(
            "{}", extension ? "ignoring extensions for events where "
                              "`metadata.extensions[].name` is not a string"
                            : "ignoring profiles for events where "
                              "`metadata.profiles` is not a list of strings")
            .primary(self)
            .emit(dh);
          break;
      }
      return std::move(names);
    };
    auto profiles = with_profiles ? read_names("profiles", false)
                                  : std::vector<std::string>{};
    auto extensions = with_profiles ? read_names("extensions", true)
                                    : std::vector<std::string>{};
    auto it = std::ranges::find_if(result, [&](Group const& group) {
      return version_value and class_value and group.version == *version_value
             and group.class_uid == *class_value and group.profiles == profiles
             and group.extensions == extensions;
    });
    if (it != result.end()) {
      masks[it - result.begin()].set(row, true);
      accepted.set(row, true);
      continue;
    }
    auto schema = get_ocsf_schema(version_value, class_value, self, dh, action);
    if (not schema) {
      continue;
    }
    if (with_profiles) {
      if (auto extension = schema->type.attribute("extension");
          extension
          and std::ranges::find(extensions, *extension) == extensions.end()) {
        diagnostic::warning("dropping event for class {:?} because extension "
                            "{:?} is not enabled",
                            schema->class_name, *extension)
          .primary(self)
          .emit(dh);
        continue;
      }
    }
    result.push_back({std::move(*schema), std::string{*version_value},
                      *class_value, std::move(profiles), std::move(extensions),
                      storage::BitMap{input.length(), false}});
    masks.emplace_back(input.length());
    masks.back().set(row, true);
    accepted.set(row, true);
  }
  for (auto i = size_t{0}; i < result.size(); ++i) {
    result[i].rows = std::move(masks[i]).finish();
  }
  active = std::move(accepted).finish();
  return result;
}

template <class F>
auto map_lists(Array<Data> input, storage::BitMap const& rows, F transform)
  -> Array<Data> {
  return std::move(input).map_alternative<List>([&](auto list) {
    auto selected = rows & list.present;
    if (not selected.any()) {
      return std::move(list.data);
    }
    auto primary = list.data.to_primary();
    auto storage = as<nova::storage::ListStorage>(primary.storage());
    auto elements = nova::storage::BitMap::Mutable{storage.values().length()};
    for (auto row : nova::storage::true_bits(selected)) {
      auto span = storage.spans()[row];
      for (auto index = span.begin; index < span.end; ++index) {
        elements.set(index, true);
      }
    }
    auto values = transform(storage.values(), std::move(elements).finish());
    return Array<List>{storage.spans(), std::move(values)};
  });
}

auto trim_record(Array<Record> input, record_type const& schema,
                 storage::BitMap const& rows, bool optional, bool recommended)
  -> Array<Record>;

auto trim_value(Array<Data> input, type const& schema,
                storage::BitMap const& rows, bool optional, bool recommended)
  -> Array<Data> {
  if (schema.attribute("variant")) {
    return input;
  }
  if (auto record = try_as<record_type>(schema)) {
    return std::move(input).map_alternative<Record>([&](auto records) {
      return trim_record(std::move(records.data), *record,
                         rows & records.present, optional, recommended);
    });
  }
  if (auto list = try_as<list_type>(schema)) {
    return map_lists(std::move(input), rows, [&](auto values, auto elements) {
      return trim_value(std::move(values), list->value_type(), elements,
                        optional, recommended);
    });
  }
  return input;
}

auto trim_record(Array<Record> input, record_type const& schema,
                 storage::BitMap const& rows, bool optional, bool recommended)
  -> Array<Record> {
  if (not rows.any()) {
    return input;
  }
  input = std::move(input).to_primary();
  auto source = as<storage::RecordStorage>(input.storage());
  auto removed = std::vector<std::string_view>{};
  auto updates
    = std::vector<std::pair<std::string_view, Array<Record>::MaskedArray>>{};
  for (auto const& [name, index] : (*source).names) {
    auto target = schema.field(name);
    if (not target or (optional and target->attribute("optional"))
        or (recommended and target->attribute("recommended"))) {
      removed.push_back(name);
      continue;
    }
    auto field = (*source).arrays[index];
    field.data = trim_value(std::move(field.data), *target,
                            rows & field.present, optional, recommended);
    updates.emplace_back(name, std::move(field));
  }
  auto trimmed = std::move(input).without_fields(removed, rows);
  if (updates.empty()) {
    return trimmed;
  }
  return std::move(trimmed).with_fields(Array<Record>::from_fields(updates));
}

auto trim(Array<Record> input, storage::BitMap& rows, location self,
          diagnostic_handler& dh, bool optional, bool recommended)
  -> Array<Record> {
  for (auto& group : groups(input, rows, self, dh)) {
    input = trim_record(std::move(input), as<record_type>(group.schema.type),
                        group.rows, optional, recommended);
  }
  return input;
}

struct CastOptions {
  bool encode_variants;
  bool null_fill;
  bool timestamp_to_ms;
  bool validate;
};

/// Returns whether a field of type `ty` is enabled for an event with the given
/// profiles and extensions.
auto enabled(type const& ty, std::span<std::string const> profiles,
             std::span<std::string const> extensions) -> bool {
  auto has = [](auto const& names, std::string_view name) {
    return std::ranges::find(names, name) != names.end();
  };
  if (auto profile = ty.attribute("profile");
      profile and not has(profiles, *profile)) {
    return false;
  }
  if (auto alternatives = ty.attribute("profiles")) {
    auto found = false;
    for (auto profile : detail::split(*alternatives, "|")) {
      found |= has(profiles, profile);
    }
    if (not found) {
      return false;
    }
  }
  if (auto extension = ty.attribute("extension");
      extension and not has(extensions, *extension)) {
    return false;
  }
  if (auto pairs = ty.attribute("profile_extensions")) {
    for (auto pair : detail::split(*pairs, "|")) {
      auto [profile, extension] = detail::split_once(pair, ":");
      if (has(profiles, profile) and has(extensions, extension)) {
        return true;
      }
    }
    return false;
  }
  return true;
}

auto enabled(type const& ty, Group const& group) -> bool {
  return enabled(ty, group.profiles, group.extensions);
}

auto null_rows(Array<Data> const& array) -> storage::BitMap {
  return match(
    array,
    [&](Array<Null> const&) {
      return storage::BitMap{array.length(), true};
    },
    [](UnionArray const& alternatives) {
      return alternatives.alternative_mask<Null>();
    },
    [&]<data_type Tag>(Array<Tag> const&) {
      return storage::BitMap{array.length(), false};
    });
}

auto non_null_rows(Array<Record> const& input, std::string_view path)
  -> storage::BitMap {
  auto const none = storage::BitMap{input.length(), false};
  auto [name, rest] = detail::split_once(path, ".");
  auto field = input.field(name);
  if (not field) {
    return none;
  }
  auto set = field->present.and_not(null_rows(field->data));
  if (rest.empty()) {
    return set;
  }
  return match(
    field->data,
    [&](Array<Record> const& records) {
      return std::move(set) & non_null_rows(records, rest);
    },
    [&](UnionArray const& alternatives) {
      auto records = alternatives.get_alternative<Record>();
      if (not records) {
        return none;
      }
      return std::move(set) & records->present
             & non_null_rows(records->data, rest);
    },
    [&]<data_type Tag>(Array<Tag> const&) {
      return none;
    });
}

auto check_constraints(Array<Record> const& input, type const& schema,
                       storage::BitMap const& rows, Group const& group,
                       location self, diagnostic_handler& dh, value_path path)
  -> void {
  auto subject = [&] {
    return path.root_field()
             ? fmt::format("`{}`", path)
             : fmt::format("class {:?}", group.schema.class_name);
  };
  auto check = [&](std::string_view constraint, bool exactly_one) {
    auto names = detail::split(constraint, "|");
    auto some = storage::BitMap{input.length(), false};
    auto several = storage::BitMap{input.length(), false};
    for (auto name : names) {
      auto set = non_null_rows(input, name);
      several = std::move(several) | (some & set);
      some = std::move(some) | std::move(set);
    }
    // The deduplicator ignores notes, so the message must differ.
    if (rows.and_not(some).any()) {
      diagnostic::warning("{} needs {} of `{}`, but has none", subject(),
                          exactly_one ? "exactly one" : "at least one",
                          fmt::join(names, "`, `"))
        .primary(self)
        .emit(dh);
    }
    if (exactly_one and (rows & several).any()) {
      diagnostic::warning("{} needs exactly one of `{}`, but has more than one",
                          subject(), fmt::join(names, "`, `"))
        .primary(self)
        .emit(dh);
    }
  };
  if (auto constraint = schema.attribute("at_least_one")) {
    check(*constraint, false);
  }
  if (auto constraint = schema.attribute("just_one")) {
    check(*constraint, true);
  }
}

auto cast_record(Array<Record> input, type const& schema,
                 storage::BitMap const& rows, Group const& group,
                 CastOptions options, location self, diagnostic_handler& dh,
                 value_path path) -> Array<Record>;

auto cast_value(Array<Data> input, type const& schema,
                storage::BitMap const& rows, Group const& group,
                CastOptions options, location self, diagnostic_handler& dh,
                value_path path) -> Array<Data> {
  if (not rows.any()) {
    return input;
  }
  auto invalid = storage::BitMap::Mutable{input.length()};
  auto changed = storage::BitMap::Mutable{input.length()};
  auto builder = ArrayBuilder<Data>{};
  auto printer = nova::json_printer{{.style = no_style(), .oneline = true}};
  auto variant = schema.attribute("variant").has_value();
  for (auto row : storage::true_bits(rows)) {
    auto value = input.get(row);
    if (is<RowView<Null>>(value)) {
      continue;
    }
    auto replace = [&](auto value) {
      builder.skip_n(row - builder.length());
      builder.data(value);
      changed.set(row, true);
    };
    if (variant) {
      if (schema.attribute("must_be_record") and not is<RowView<Record>>(value)
          and (not options.encode_variants or not is<RowView<String>>(value))) {
        match(value, [&]<class T>(RowView<T>) {
          diagnostic::warning("expected type `record` for `{}`, but got `{}`",
                              path, Type<T>::static_name)
            .primary(self)
            .emit(dh);
        });
        invalid.set(row, true);
        continue;
      }
      if (schema.attribute("nullify_empty_records")) {
        if (auto record = try_as<RowView<Record>>(value);
            record and record->begin() == record->end()) {
          invalid.set(row, true);
          continue;
        }
      }
      if (options.encode_variants and not is<RowView<String>>(value)) {
        printer.print(value);
        auto bytes = printer.bytes();
        replace(std::string_view{reinterpret_cast<char const*>(bytes.data()),
                                 bytes.size()});
      }
      continue;
    }
    match(value, [&]<class T>(RowView<T> value) {
      auto correct = [&] {
        if constexpr (std::same_as<T, Record>) {
          return is<record_type>(schema);
        } else if constexpr (std::same_as<T, List>) {
          return is<list_type>(schema);
        } else if constexpr (std::same_as<T, Null> or std::same_as<T, Secret>) {
          return false;
        } else {
          return is<data_to_type_t<T>>(schema);
        }
      }();
      if constexpr (std::same_as<T, UInt>) {
        if (is<int64_type>(schema)) {
          if (std::in_range<int64_t>(*value)) {
            replace(static_cast<int64_t>(*value));
          } else {
            diagnostic::warning("integer in `{}` exceeds maximum", path)
              .note("found {}", *value)
              .primary(self)
              .emit(dh);
            invalid.set(row, true);
          }
          return;
        }
      }
      if (not correct) {
        diagnostic::warning("expected type `{}` for `{}`, but got `{}`",
                            schema.kind(), path, Type<T>::static_name)
          .primary(self)
          .emit(dh);
        invalid.set(row, true);
      } else if constexpr (std::same_as<T, Time>) {
        if (options.timestamp_to_ms and schema.attribute("epochtime")) {
          replace(
            std::chrono::time_point_cast<std::chrono::milliseconds>(*value)
              .time_since_epoch()
              .count());
        }
      }
    });
  }
  auto replacements = std::move(changed).finish();
  if (replacements.any()) {
    builder.skip_n(input.length() - builder.length());
    input = with_merged({input, storage::BitMap{input.length(), true}},
                        {builder.finish(), std::move(replacements)});
  }
  input = std::move(input).null_where(std::move(invalid).finish());
  if (variant) {
    return input;
  }
  if (is<record_type>(schema)) {
    return std::move(input).map_alternative<Record>([&](auto records) {
      return cast_record(std::move(records.data), schema,
                         rows & records.present, group, options, self, dh,
                         path);
    });
  }
  if (auto list = try_as<list_type>(schema)) {
    return map_lists(std::move(input), rows, [&](auto values, auto elements) {
      return cast_value(std::move(values), list->value_type(), elements, group,
                        options, self, dh, path.list());
    });
  }
  return input;
}

auto cast_record(Array<Record> input, type const& schema,
                 storage::BitMap const& rows, Group const& group,
                 CastOptions options, location self, diagnostic_handler& dh,
                 value_path path) -> Array<Record> {
  if (not rows.any()) {
    return input;
  }
  auto const& record = as<record_type>(schema);
  input = std::move(input).to_primary();
  auto source = as<storage::RecordStorage>(input.storage());
  auto removed = std::vector<std::string_view>{};
  for (auto const& [name, index] : (*source).names) {
    if (not(rows & (*source).arrays[index].present).any()) {
      continue;
    }
    auto target = record.field(name);
    if (not target) {
      diagnostic::warning("dropping field which does not exist in schema")
        .note("found `{}`", path.field(name))
        .primary(self)
        .emit(dh);
      removed.push_back(name);
    } else if (not enabled(*target, group)) {
      auto profile = target->attribute("profile");
      auto profiles = target->attribute("profiles");
      auto extension = target->attribute("extension");
      if (profile
          and std::ranges::find(group.profiles, *profile)
                == group.profiles.end()) {
        diagnostic::warning("dropping `{}` because profile `{}` is not enabled",
                            path.field(name), *profile)
          .primary(self)
          .emit(dh);
      }
      if (profiles
          and std::ranges::none_of(
            detail::split(*profiles, "|"), [&](auto name) {
              return std::ranges::find(group.profiles, name)
                     != group.profiles.end();
            })) {
        diagnostic::warning("dropping `{}` because none of the profiles `{}` "
                            "are enabled",
                            path.field(name), *profiles)
          .primary(self)
          .emit(dh);
      }
      if (extension
          and std::ranges::find(group.extensions, *extension)
                == group.extensions.end()) {
        diagnostic::warning("dropping `{}` because extension `{}` is not "
                            "enabled",
                            path.field(name), *extension)
          .primary(self)
          .emit(dh);
      }
      if (auto pairs = target->attribute("profile_extensions");
          pairs
          and std::ranges::none_of(detail::split(*pairs, "|"), [&](auto pair) {
                auto [profile, extension] = detail::split_once(pair, ":");
                return std::ranges::find(group.profiles, profile)
                         != group.profiles.end()
                       and std::ranges::find(group.extensions, extension)
                             != group.extensions.end();
              })) {
        diagnostic::warning("dropping `{}` because no profile/extension pair "
                            "in `{}` is enabled",
                            path.field(name), *pairs)
          .primary(self)
          .emit(dh);
      }
      removed.push_back(name);
    }
  }
  input = std::move(input).without_fields(removed, rows);
  auto updates
    = std::vector<std::pair<std::string_view, Array<Record>::MaskedArray>>{};
  for (auto const& [name, target] : record.fields()) {
    if (not enabled(target, group)) {
      continue;
    }
    auto value = input.field(name);
    if (value) {
      value->data
        = cast_value(std::move(value->data), target, rows & value->present,
                     group, options, self, dh, path.field(name));
    }
    // Check after casting, which nulls values that do not fit.
    if (options.validate and target.attribute("required")) {
      auto set = value ? value->present.and_not(null_rows(value->data))
                       : storage::BitMap{input.length(), false};
      if (rows.and_not(set).any()) {
        diagnostic::warning("required field `{}` is missing", path.field(name))
          .primary(self)
          .emit(dh);
      }
    }
    if (not value) {
      if (options.null_fill) {
        updates.emplace_back(name, Array<Record>::MaskedArray{
                                     Array<Data>{Array<Null>{
                                       storage::NullStorage{input.length()}}},
                                     rows});
      }
      continue;
    }
    if (options.null_fill) {
      value->data
        = std::move(value->data).null_where(rows.and_not(value->present));
      value->present = value->present | rows;
    }
    updates.emplace_back(name, std::move(*value));
  }
  if (not updates.empty()) {
    input = std::move(input).with_fields(Array<Record>::from_fields(updates));
  }
  if (options.validate) {
    check_constraints(input, schema, rows, group, self, dh, path);
  }
  return input;
}

auto cast(Array<Record> input, storage::BitMap& rows, location self,
          diagnostic_handler& dh, CastOptions options) -> Array<Record> {
  for (auto& group : groups(input, rows, self, dh, true)) {
    input = cast_record(std::move(input), group.schema.type, group.rows, group,
                        options, self, dh, {});
  }
  return input;
}

auto kind(RowView<Data> value) -> std::string_view {
  return match(value, []<class T>(RowView<T>) {
    return Type<T>::static_name;
  });
}

template <class Builder>
auto derive_one(Builder& output, RowView<Data> value, bool to_string,
                std::string_view enum_id, value_path path, location self,
                diagnostic_handler& dh) -> void {
  if (is<RowView<Null>>(value)) {
    output.null();
    return;
  }
  if (auto list = try_as<RowView<List>>(value)) {
    auto result = output.list();
    for (auto item : *list) {
      derive_one(result, item, to_string, enum_id, path.list(), self, dh);
    }
    return;
  }
  if (to_string) {
    auto number = try_as<RowView<Int>>(value);
    if (not number) {
      diagnostic::warning("expected field `{}` to be `int`, but got `{}`", path,
                          kind(value))
        .primary(self)
        .emit(dh);
      output.null();
      return;
    }
    auto const& lookup = check(get_ocsf_int_to_string(enum_id)).get();
    if (auto it = lookup.find(**number); it != lookup.end()) {
      output.data(std::string_view{it->second});
      return;
    }
    diagnostic::warning("found invalid value for `{}`", path)
      .primary(self)
      .note("got {}", **number)
      .emit(dh);
  } else {
    auto text = try_as<RowView<String>>(value);
    if (not text) {
      diagnostic::warning("expected field `{}` to be `string`, but got `{}`",
                          path, kind(value))
        .primary(self)
        .emit(dh);
      output.null();
      return;
    }
    auto const& lookup = check(get_ocsf_string_to_int(enum_id)).get();
    if (auto it = lookup.find(**text); it != lookup.end()) {
      output.data(it->second);
      return;
    }
    diagnostic::warning("found invalid value for `{}`", path)
      .primary(self)
      .note("got {:?}", **text)
      .emit(dh);
  }
  output.null();
}

template <class Builder>
auto derive_pair(Builder& integers, Builder& strings, RowView<Data> number,
                 RowView<Data> text, std::string_view enum_id,
                 value_path number_path, value_path text_path, location self,
                 diagnostic_handler& dh) -> void {
  if (is<RowView<Null>>(number)) {
    derive_one(integers, text, false, enum_id, text_path, self, dh);
    append_row(strings, text);
    return;
  }
  if (is<RowView<Null>>(text)) {
    append_row(integers, number);
    derive_one(strings, number, true, enum_id, number_path, self, dh);
    return;
  }
  if (auto numbers = try_as<RowView<List>>(number)) {
    auto texts = try_as<RowView<List>>(text);
    if (not texts) {
      diagnostic::warning("field `{}` must be `list<string>`, but got `{}`",
                          text_path, kind(text))
        .primary(self)
        .emit(dh);
    } else if (numbers->length() != texts->length()) {
      diagnostic::warning("found inconsistent list layout between `{}` and "
                          "`{}`",
                          number_path, text_path)
        .primary(self)
        .emit(dh);
    } else {
      auto lhs = integers.list();
      auto rhs = strings.list();
      for (auto i = storage::Index{0}; i < numbers->length(); ++i) {
        derive_pair(lhs, rhs, numbers->get(i), texts->get(i), enum_id,
                    number_path.list(), text_path.list(), self, dh);
      }
      return;
    }
    append_row(integers, number);
    append_row(strings, text);
    return;
  }
  auto integer = try_as<RowView<Int>>(number);
  auto string = try_as<RowView<String>>(text);
  if (not integer) {
    diagnostic::warning("field `{}` must be `int`, but got `{}`", number_path,
                        kind(number))
      .primary(self)
      .emit(dh);
  } else if (not string) {
    diagnostic::warning("field `{}` must be `string`, but got `{}`", text_path,
                        kind(text))
      .primary(self)
      .emit(dh);
  } else {
    auto const& forward = check(get_ocsf_int_to_string(enum_id)).get();
    auto const& reverse = check(get_ocsf_string_to_int(enum_id)).get();
    auto expected_string = forward.find(**integer);
    if (expected_string == forward.end()) {
      diagnostic::warning("found invalid value for `{}`", number_path)
        .primary(self)
        .note("got {}", **integer)
        .emit(dh);
    }
    if (expected_string == forward.end()
        or not is_other(expected_string->second)) {
      auto expected_int = reverse.find(**string);
      if (expected_int == reverse.end()) {
        diagnostic::warning("found invalid value for `{}`", text_path)
          .primary(self)
          .note("got {:?}", **string)
          .emit(dh);
      } else if (expected_string != forward.end()
                 and (**integer != expected_int->second
                      or **string != expected_string->second)) {
        diagnostic::warning("found inconsistency between `{}` and `{}`",
                            number_path, text_path)
          .primary(self)
          .note("got {} ({:?}) and {:?} ({})", **integer,
                expected_string->second, **string, expected_int->second)
          .emit(dh);
      }
    }
  }
  append_row(integers, number);
  append_row(strings, text);
}

auto derive_record(Array<Record> input, record_type const& schema,
                   storage::BitMap const& rows, location self,
                   diagnostic_handler& dh, value_path path) -> Array<Record>;

auto derive_value(Array<Data> input, type const& schema,
                  storage::BitMap const& rows, location self,
                  diagnostic_handler& dh, value_path path) -> Array<Data> {
  if (schema.attribute("variant")) {
    return input;
  }
  if (auto record = try_as<record_type>(schema)) {
    return std::move(input).map_alternative<Record>([&](auto records) {
      return derive_record(std::move(records.data), *record,
                           rows & records.present, self, dh, path);
    });
  }
  if (auto list = try_as<list_type>(schema)) {
    return map_lists(std::move(input), rows, [&](auto values, auto elements) {
      return derive_value(std::move(values), list->value_type(), elements, self,
                          dh, path.list());
    });
  }
  return input;
}

auto derive_record(Array<Record> input, record_type const& schema,
                   storage::BitMap const& rows, location self,
                   diagnostic_handler& dh, value_path path) -> Array<Record> {
  if (not rows.any()) {
    return input;
  }
  auto siblings = boost::unordered_flat_set<std::string_view>{};
  for (auto const& [name, ty] : schema.fields()) {
    if (ty.attribute("enum")) {
      if (auto sibling = ty.attribute("sibling")) {
        siblings.insert(*sibling);
      }
    }
  }
  for (auto const& [name, ty] : schema.fields()) {
    auto value = input.field(name);
    auto enum_id = ty.attribute("enum");
    auto sibling = ty.attribute("sibling");
    if (not enum_id or not sibling) {
      if (value and not siblings.contains(name)) {
        value->data
          = derive_value(std::move(value->data), ty, rows & value->present,
                         self, dh, path.field(name));
        input = std::move(input).with_field_overwrite(name, std::move(*value));
      }
      continue;
    }
    auto other = input.field(*sibling);
    auto absent = storage::BitMap{input.length(), false};
    auto selected = rows
                    & ((value ? value->present : absent)
                       | (other ? other->present : absent));
    if (not selected.any()) {
      continue;
    }
    auto nulls = Array<Data>{Array<Null>{storage::NullStorage{input.length()}}};
    // Preserve incompatible list pairs without suppressing other rows. Whether
    // a pair is incompatible depends on its event only, so that the result
    // does not depend on the other events of the batch.
    if (value and other) {
      auto lhs = value->data.get_alternative<List>();
      auto rhs = other->data.get_alternative<List>();
      if (lhs or rhs) {
        auto incompatible = storage::BitMap::Mutable{input.length()};
        auto paired = selected & value->present & other->present;
        for (auto row : storage::true_bits(paired)) {
          auto l = lhs and lhs->present.get(row);
          auto r = rhs and rhs->present.get(row);
          if (l != r
              or (l
                  and lhs->data.get(row).length()
                        != rhs->data.get(row).length())) {
            incompatible.set(row, true);
          }
        }
        auto invalid = std::move(incompatible).finish();
        if (invalid.any()) {
          diagnostic::warning("found inconsistent list layout between `{}` and "
                              "`{}`",
                              path.field(name), path.field(*sibling))
            .primary(self)
            .emit(dh);
          selected = selected.and_not(invalid);
        }
      }
    }
    if (not selected.any()) {
      continue;
    }
    auto integers = ArrayBuilder<Data>{};
    auto strings = ArrayBuilder<Data>{};
    for (auto row : storage::true_bits(selected)) {
      auto lhs = value and value->present.get(row) ? value->data.get(row)
                                                   : nulls.get(row);
      auto rhs = other and other->present.get(row) ? other->data.get(row)
                                                   : nulls.get(row);
      integers.skip_n(row - integers.length());
      strings.skip_n(row - strings.length());
      derive_pair(integers, strings, lhs, rhs, *enum_id, path.field(name),
                  path.field(*sibling), self, dh);
    }
    integers.skip_n(input.length() - integers.length());
    strings.skip_n(input.length() - strings.length());
    auto update = [&](std::string_view key, auto old, Array<Data> replacement) {
      if (old) {
        replacement = with_merged(*old, {std::move(replacement), selected});
      }
      input = std::move(input).with_field_overwrite(
        key,
        {std::move(replacement), selected | (old ? old->present : absent)});
    };
    update(name, std::move(value), integers.finish());
    update(*sibling, std::move(other), strings.finish());
  }
  return input;
}

/// Returns the integer of `name` in `row`, if it holds one.
auto int_at(Array<Record> const& input, std::string_view name,
            storage::Index row) -> Option<int64_t> {
  auto value = input.field(name);
  if (not value or not value->present.get(row)) {
    return None{};
  }
  auto data = value->data.get(row);
  if (auto integer = try_as<RowView<Int>>(data)) {
    return **integer;
  }
  return None{};
}

/// Returns the only value of the enum of the field `name`, which the schema
/// defines for `category_uid` of every class.
auto single_enum_value(record_type const& schema, std::string_view name)
  -> Option<int64_t> {
  auto field = schema.field(name);
  auto enum_id = field ? field->attribute("enum") : None{};
  if (not enum_id) {
    return None{};
  }
  auto const& lookup = check(get_ocsf_int_to_string(*enum_id)).get();
  if (lookup.size() != 1) {
    return None{};
  }
  return lookup.begin()->first;
}

/// Returns the `type_uid` that the schema defines for `activity_id`.
auto expected_type_uid(record_type const& schema, int64_t class_uid,
                       int64_t activity_id) -> Option<int64_t> {
  auto field = schema.field("type_uid");
  auto enum_id = field ? field->attribute("enum") : None{};
  if (not enum_id) {
    return None{};
  }
  auto const& lookup = check(get_ocsf_int_to_string(*enum_id)).get();
  auto result = class_uid * 100 + activity_id;
  if (not lookup.contains(result)) {
    return None{};
  }
  return result;
}

/// Returns the `activity_id` of `row`, falling back to `activity_name`.
auto activity_at(Array<Record> const& input, record_type const& schema,
                 storage::Index row) -> Option<int64_t> {
  if (auto id = int_at(input, "activity_id", row)) {
    return id;
  }
  auto field = schema.field("activity_id");
  auto enum_id = field ? field->attribute("enum") : None{};
  auto name = input.field("activity_name");
  if (not enum_id or not name or not name->present.get(row)) {
    return None{};
  }
  auto data = name->data.get(row);
  auto text = try_as<RowView<String>>(data);
  if (not text) {
    return None{};
  }
  auto const& lookup = check(get_ocsf_string_to_int(*enum_id)).get();
  if (auto it = lookup.find(**text); it != lookup.end()) {
    return it->second;
  }
  return None{};
}

/// Fills `category_uid` and `type_uid` where they are missing or `null`, and
/// warns where `type_uid` differs from `class_uid` and `activity_id`. The
/// enum validation already reports a `category_uid` of another class.
auto derive_uids(Array<Record> input, Group const& group, location self,
                 diagnostic_handler& dh) -> Array<Record> {
  auto const& schema = as<record_type>(group.schema.type);
  auto category = single_enum_value(schema, "category_uid");
  auto fill = [&](std::string_view name, auto expected) {
    auto filled = storage::BitMap::Mutable{input.length()};
    auto builder = ArrayBuilder<Data>{};
    auto mismatch = Option<std::pair<int64_t, int64_t>>{};
    auto old = input.field(name);
    for (auto row : storage::true_bits(group.rows)) {
      auto want = expected(row);
      if (not want) {
        continue;
      }
      auto present = old and old->present.get(row)
                     and not is<RowView<Null>>(old->data.get(row));
      if (present) {
        auto have = int_at(input, name, row);
        if (have and *have != *want and not mismatch) {
          mismatch = std::pair{*have, *want};
        }
        continue;
      }
      builder.skip_n(row - builder.length());
      builder.data(*want);
      filled.set(row, true);
    }
    if (mismatch and name == "type_uid") {
      diagnostic::warning("found inconsistency between `type_uid` and "
                          "`class_uid` and `activity_id`")
        .primary(self)
        .note("got {}, expected {}", mismatch->first, mismatch->second)
        .emit(dh);
    }
    auto mask = std::move(filled).finish();
    if (not mask.any()) {
      return;
    }
    builder.skip_n(input.length() - builder.length());
    auto replacement = builder.finish();
    auto present = mask;
    if (old) {
      replacement = with_merged(*old, {std::move(replacement), mask});
      present = present | old->present;
    }
    input = std::move(input).with_field_overwrite(name, {std::move(replacement),
                                                         std::move(present)});
  };
  fill("category_uid", [&](storage::Index) {
    return category;
  });
  fill("type_uid", [&](storage::Index row) -> Option<int64_t> {
    auto activity = activity_at(input, schema, row);
    if (not activity) {
      return None{};
    }
    return expected_type_uid(schema, group.class_uid, *activity);
  });
  return input;
}

auto derive(Array<Record> input, storage::BitMap& rows, location self,
            diagnostic_handler& dh) -> Array<Record> {
  for (auto& group : groups(input, rows, self, dh)) {
    input = derive_uids(std::move(input), group, self, dh);
    input = derive_record(std::move(input), as<record_type>(group.schema.type),
                          group.rows, self, dh, {});
  }
  return input;
}

using EnumLookup = boost::unordered_flat_map<int64_t, std::string_view>;

/// Returns whether `ocsf_derive` rebuilds `text` exactly from `number`. A
/// missing or null `text` is rebuildable whenever `number` is.
auto rebuildable(RowView<Data> number, Option<RowView<Data>> text,
                 EnumLookup const& lookup) -> bool {
  if (text and is<RowView<Null>>(*text)) {
    text = None{};
  }
  if (auto numbers = try_as<RowView<List>>(number)) {
    auto texts = static_cast<RowView<List> const*>(nullptr);
    if (text) {
      texts = try_as<RowView<List>>(*text);
      if (not texts or texts->length() != numbers->length()) {
        return false;
      }
    }
    for (auto i = storage::Index{0}; i < numbers->length(); ++i) {
      auto item = texts ? Option<RowView<Data>>{texts->get(i)}
                        : Option<RowView<Data>>{None{}};
      if (not rebuildable(numbers->get(i), item, lookup)) {
        return false;
      }
    }
    return true;
  }
  auto integer = try_as<RowView<Int>>(number);
  if (not integer) {
    return false;
  }
  auto expected = lookup.find(**integer);
  if (expected == lookup.end() or is_other(expected->second)) {
    return false;
  }
  if (not text) {
    return true;
  }
  auto string = try_as<RowView<String>>(*text);
  return string and **string == expected->second;
}

auto compact_record(Array<Record> input, record_type const& schema,
                    storage::BitMap const& rows) -> Array<Record>;

auto compact_value(Array<Data> input, type const& schema,
                   storage::BitMap const& rows) -> Array<Data> {
  if (schema.attribute("variant")) {
    return input;
  }
  if (auto record = try_as<record_type>(schema)) {
    return std::move(input).map_alternative<Record>([&](auto records) {
      return compact_record(std::move(records.data), *record,
                            rows & records.present);
    });
  }
  if (auto list = try_as<list_type>(schema)) {
    return map_lists(std::move(input), rows, [&](auto values, auto elements) {
      return compact_value(std::move(values), list->value_type(), elements);
    });
  }
  return input;
}

auto compact_record(Array<Record> input, record_type const& schema,
                    storage::BitMap const& rows) -> Array<Record> {
  if (not rows.any()) {
    return input;
  }
  auto siblings = boost::unordered_flat_set<std::string_view>{};
  for (auto const& [name, ty] : schema.fields()) {
    if (ty.attribute("enum")) {
      if (auto sibling = ty.attribute("sibling")) {
        siblings.insert(*sibling);
      }
    }
  }
  for (auto const& [name, ty] : schema.fields()) {
    auto value = input.field(name);
    if (not value) {
      continue;
    }
    auto enum_id = ty.attribute("enum");
    auto sibling = ty.attribute("sibling");
    if (not enum_id or not sibling) {
      auto nested = is<record_type>(ty) or is<list_type>(ty);
      if (nested and not siblings.contains(name)) {
        value->data
          = compact_value(std::move(value->data), ty, rows & value->present);
        input = std::move(input).with_field_overwrite(name, std::move(*value));
      }
      continue;
    }
    auto other = input.field(*sibling);
    if (not other) {
      continue;
    }
    auto const& lookup = check(get_ocsf_int_to_string(*enum_id)).get();
    auto removable = storage::BitMap::Mutable{input.length()};
    auto candidates = rows & value->present & other->present;
    for (auto row : storage::true_bits(candidates)) {
      if (rebuildable(value->data.get(row), other->data.get(row), lookup)) {
        removable.set(row, true);
      }
    }
    auto mask = std::move(removable).finish();
    if (mask.any()) {
      auto names = std::array{*sibling};
      input = std::move(input).without_fields(names, std::move(mask));
    }
  }
  return input;
}

/// Removes `category_uid` and `type_uid` where `ocsf_derive` rebuilds them.
auto compact_uids(Array<Record> input, Group const& group) -> Array<Record> {
  auto const& schema = as<record_type>(group.schema.type);
  auto category = single_enum_value(schema, "category_uid");
  auto category_rows = storage::BitMap::Mutable{input.length()};
  auto type_rows = storage::BitMap::Mutable{input.length()};
  for (auto row : storage::true_bits(group.rows)) {
    auto category_uid = int_at(input, "category_uid", row);
    if (category_uid and category_uid == category) {
      category_rows.set(row, true);
    }
    auto type_uid = int_at(input, "type_uid", row);
    auto activity_id = int_at(input, "activity_id", row);
    if (type_uid and activity_id
        and type_uid
              == expected_type_uid(schema, group.class_uid, *activity_id)) {
      type_rows.set(row, true);
    }
  }
  auto category_name = std::array{std::string_view{"category_uid"}};
  auto type_name = std::array{std::string_view{"type_uid"}};
  input = std::move(input).without_fields(category_name,
                                          std::move(category_rows).finish());
  return std::move(input).without_fields(type_name,
                                         std::move(type_rows).finish());
}

auto compact(Array<Record> input, storage::BitMap& rows, location self,
             diagnostic_handler& dh, bool uids) -> Array<Record> {
  for (auto& group : groups(input, rows, self, dh)) {
    // Remove the uids last, so that their siblings compare against them.
    input = compact_record(std::move(input), as<record_type>(group.schema.type),
                           group.rows);
    if (uids) {
      input = compact_uids(std::move(input), group);
    }
  }
  return input;
}

auto populate_observables(Array<Record> input, storage::BitMap& rows,
                          tenzir::ocsf::ObservableSelection const& types,
                          location self, diagnostic_handler& dh)
  -> Array<Record> {
  auto found = groups(input, rows, self, dh, false,
                      "skipping observable generation for events");
  auto observable_groups = std::vector<tenzir::ocsf::ObservableGroup>{};
  observable_groups.reserve(found.size());
  for (auto const& group : found) {
    observable_groups.push_back({
      .rows = group.rows,
      .schema = group.schema.type,
      .version = group.version,
    });
  }
  return tenzir::ocsf::append_ocsf_observables(
    std::move(input), observable_groups, types, self, dh);
}

} // namespace nova_ocsf

auto make_dependency_path(std::initializer_list<std::string_view> names)
  -> ast::field_path {
  TENZIR_ASSERT(names.size() > 0);
  auto it = names.begin();
  auto expr = ast::expression{ast::root_field{
    ast::identifier{std::string{*it}, location::unknown}, false}};
  for (++it; it != names.end(); ++it) {
    expr = ast::expression{
      ast::field_access{std::move(expr), location::unknown, false,
                        ast::identifier{std::string{*it}, location::unknown}}};
  }
  auto result = ast::field_path::try_from(std::move(expr));
  TENZIR_ASSERT(result);
  return std::move(*result);
}

struct CastArgs {
  bool encode_variants = false;
  bool null_fill = false;
  bool timestamp_to_ms = false;
  location operator_location;
};

class Cast final : public Operator<table_slice, table_slice> {
public:
  explicit Cast(CastArgs args) : args_{std::move(args)} {
  }

  auto process(table_slice input, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    auto output = process_cast_slice(input, args_.operator_location, ctx.dh(),
                                     not args_.encode_variants, args_.null_fill,
                                     args_.timestamp_to_ms, cache_);
    for (auto&& out : output) {
      co_await push(std::move(out));
    }
  }

private:
  CastArgs args_;
  null_fill_cache cache_;
};

struct TrimArgs {
  bool drop_optional = true;
  bool drop_recommended = false;
  location operator_location;
};

class Trim final : public Operator<table_slice, table_slice> {
public:
  explicit Trim(TrimArgs args) : args_{std::move(args)} {
  }

  auto process(table_slice input, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    auto output
      = process_trim_slice(input, args_.operator_location, ctx.dh(),
                           args_.drop_optional, args_.drop_recommended);
    for (auto&& out : output) {
      co_await push(std::move(out));
    }
  }

private:
  TrimArgs args_;
};

struct DeriveArgs {
  location operator_location;
};

class Derive final : public Operator<table_slice, table_slice> {
public:
  explicit Derive(DeriveArgs args) : args_{std::move(args)} {
  }

  auto process(table_slice input, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    auto output
      = process_derive_slice(input, args_.operator_location, ctx.dh());
    for (auto&& out : output) {
      co_await push(std::move(out));
    }
  }

private:
  DeriveArgs args_;
};

class NovaCast final : public Operator<nova::Events, nova::Events> {
public:
  explicit NovaCast(CastArgs args) : args_{std::move(args)} {
  }

  auto process(nova::Events input, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    input.data = nova_ocsf::cast(
      std::move(input.data), input.mask, args_.operator_location, ctx.dh(),
      {args_.encode_variants, args_.null_fill, args_.timestamp_to_ms, false});
    auto names = nova::ArrayBuilder<nova::String>{};
    for (auto row = nova::storage::Index{0}; row < input.length(); ++row) {
      if (not input.mask.get(row)) {
        names.data(*input.meta.name.get(row));
        continue;
      }
      auto record = input.data.get(row);
      auto metadata = nova_ocsf::field(record, "metadata");
      auto version = nova_ocsf::field(
        as<nova::RowView<nova::Record>>(*metadata), "version");
      auto uid = nova_ocsf::field(record, "class_uid");
      auto parsed
        = parse_ocsf_version(*as<nova::RowView<nova::String>>(*version));
      auto name = ocsf_class_name(*parsed, *as<nova::RowView<nova::Int>>(*uid));
      names.data("ocsf." + mangle_class_name(*name));
    }
    input.meta.name = names.finish();
    co_await push(std::move(input));
  }

private:
  CastArgs args_;
};

class NovaTrim final : public Operator<nova::Events, nova::Events> {
public:
  explicit NovaTrim(TrimArgs args) : args_{std::move(args)} {
  }

  auto process(nova::Events input, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    input.data = nova_ocsf::trim(std::move(input.data), input.mask,
                                 args_.operator_location, ctx.dh(),
                                 args_.drop_optional, args_.drop_recommended);
    co_await push(std::move(input));
  }

private:
  TrimArgs args_;
};

class NovaDerive final : public Operator<nova::Events, nova::Events> {
public:
  explicit NovaDerive(DeriveArgs args) : args_{std::move(args)} {
  }

  auto process(nova::Events input, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    input.data = nova_ocsf::derive(std::move(input.data), input.mask,
                                   args_.operator_location, ctx.dh());
    co_await push(std::move(input));
  }

private:
  DeriveArgs args_;
};

/// Describes the fields of the result of `ocsf_cast` over its input, so that
/// predicates on the result can move to where the input is computed. See
/// `nova::FunctionPlugin::rewrite_field_access`.
///
/// A field of the result depends on the schema that an event resolves to. The
/// descriptions therefore first read the field through `_ocsf_cast_field`,
/// which computes it from the few input fields that it depends on:
/// `metadata.version`, `class_uid`, `metadata.profiles`, `metadata.extensions`,
/// and the field itself. This call computes exactly what `ocsf_cast` does.
/// Once a mapping assigns the version and the class as constants, it
/// describes the field as a plain comparison for the one schema that remains.
namespace ocsf_rewrite {

using namespace nova;

/// The kind that `type_kind` reports for the values that pass a cast to `ty`
/// unchanged, or `None` if values of no kind do.
auto scalar_kind(type const& ty) -> Option<std::string_view> {
  return match(
    ty,
    [](bool_type const&) -> Option<std::string_view> {
      return Type<Bool>::static_name;
    },
    [](int64_type const&) -> Option<std::string_view> {
      return Type<Int>::static_name;
    },
    [](uint64_type const&) -> Option<std::string_view> {
      return Type<UInt>::static_name;
    },
    [](double_type const&) -> Option<std::string_view> {
      return Type<Float>::static_name;
    },
    [](duration_type const&) -> Option<std::string_view> {
      return Type<Duration>::static_name;
    },
    [](time_type const&) -> Option<std::string_view> {
      return Type<Time>::static_name;
    },
    [](string_type const&) -> Option<std::string_view> {
      return Type<String>::static_name;
    },
    [](ip_type const&) -> Option<std::string_view> {
      return Type<Ip>::static_name;
    },
    [](subnet_type const&) -> Option<std::string_view> {
      return Type<Subnet>::static_name;
    },
    [](blob_type const&) -> Option<std::string_view> {
      return Type<Blob>::static_name;
    },
    [](auto const&) -> Option<std::string_view> {
      return None{};
    });
}

/// Whether a field has profile or extension requirements, see `enabled`.
auto has_requirements(type const& ty) -> bool {
  return ty.attribute("profile") or ty.attribute("profiles")
         or ty.attribute("extension") or ty.attribute("profile_extensions");
}

/// The profiles and extensions of an event.
struct Names {
  std::vector<std::string> profiles;
  std::vector<std::string> extensions;
};

/// What a cast makes of a field.
enum class CastPath {
  /// The cast drops the field, or the event does not resolve.
  absent,
  /// The field keeps its value, as below a variant.
  keep,
  /// The field is cast to `leaf`.
  cast,
  /// Whether the cast keeps the field depends on the event's profiles or
  /// extensions, which are unknown.
  unknown,
};

/// Returns what a cast to `schema` makes of the field `path`, for an event
/// with the given profiles and extensions, or with unknown ones.
auto resolve_cast(type const& schema, std::span<std::string const> path,
                  Option<Names const&> names, bool encode_variants)
  -> std::pair<CastPath, Option<type>> {
  if (schema.attribute("extension")) {
    if (not names) {
      return {CastPath::unknown, None{}};
    }
    if (std::ranges::find(names->extensions, *schema.attribute("extension"))
        == names->extensions.end()) {
      return {CastPath::absent, None{}};
    }
  }
  auto current = schema;
  for (auto i = size_t{0}; i < path.size(); ++i) {
    // A field below a value other than a record is `null`, also below a list.
    auto const* record = try_as<record_type>(current);
    if (not record) {
      return {CastPath::absent, None{}};
    }
    auto field = record->field(path[i]);
    if (not field) {
      return {CastPath::absent, None{}};
    }
    if (has_requirements(*field)) {
      if (not names) {
        return {CastPath::unknown, None{}};
      }
      if (not nova_ocsf::enabled(*field, names->profiles, names->extensions)) {
        return {CastPath::absent, None{}};
      }
    }
    if (field->attribute("variant") and i + 1 < path.size()) {
      // An encoded variant is a string, which has no fields.
      return {encode_variants ? CastPath::absent : CastPath::keep, None{}};
    }
    current = std::move(*field);
  }
  return {CastPath::cast, std::move(current)};
}

/// Returns the strings of a list, or `None` if it is not a list of strings.
auto strings_of(ast::expression const& expr)
  -> Option<std::vector<std::string>> {
  auto const* constant = try_as<ast::constant>(expr);
  auto const* values = constant ? try_as<list>(constant->value) : nullptr;
  if (not values) {
    return None{};
  }
  auto result = std::vector<std::string>{};
  for (auto const& value : *values) {
    auto const* text = try_as<std::string>(value);
    if (not text) {
      return None{};
    }
    result.push_back(*text);
  }
  return result;
}

auto strings_of(RowView<Data> value) -> std::vector<std::string> {
  auto result = std::vector<std::string>{};
  if (auto const* items = try_as<RowView<List>>(value)) {
    for (auto item : *items) {
      if (auto const* text = try_as<RowView<String>>(item)) {
        result.emplace_back(**text);
      }
    }
  }
  return result;
}

auto cast_options(std::span<std::string const> names)
  -> nova_ocsf::CastOptions {
  auto const has = [&](std::string_view name) {
    return std::ranges::find(names, name) != names.end();
  };
  return {
    .encode_variants = has("encode_variants"),
    .null_fill = has("null_fill"),
    .timestamp_to_ms = has("timestamp_to_ms"),
    .validate = false,
  };
}

/// Returns the schema that a call's constant version and class resolve to,
/// `None` inside if they resolve to none, or `None` outside if they are not
/// constants.
auto constant_schema(ast::expression const& version,
                     ast::expression const& class_uid)
  -> Option<Option<ocsf_schema>> {
  auto const* v = try_as<ast::constant>(version);
  auto const* c = try_as<ast::constant>(class_uid);
  if (not v or not c) {
    return None{};
  }
  auto const* text = try_as<std::string>(v->value);
  auto const* id = try_as<int64_t>(c->value);
  if (not text or not id) {
    return Option<ocsf_schema>{};
  }
  return Option<ocsf_schema>{find_ocsf_schema(*text, *id)};
}

/// Reads constant profiles and extensions as `ocsf_cast` does, or returns
/// `None` if they are not constants.
auto constant_names(ast::expression const& profiles,
                    ast::expression const& extensions, registry const& reg)
  -> Option<Names> {
  auto const read = [&](ast::expression const& expr,
                        bool extension) -> Option<std::vector<std::string>> {
    // Lists of constants stay list literals.
    auto dh = null_diagnostic_handler{};
    auto array = const_eval_array(expr, InstantiateCtx{dh, reg});
    if (not array) {
      return None{};
    }
    return nova_ocsf::read_ocsf_names(array->get(0), extension).first;
  };
  auto p = read(profiles, false);
  auto e = read(extensions, true);
  if (not p or not e) {
    return None{};
  }
  return Names{std::move(*p), std::move(*e)};
}

/// Builds the expressions of descriptions.
class Builder {
public:
  Builder(location source, registry const& reg) : source_{source}, reg_{reg} {
  }

  auto constant(data value) const -> ast::expression {
    return ast::constant::make(located{std::move(value), source_});
  }

  auto strings(std::span<std::string const> values) const -> ast::expression {
    auto result = list{};
    for (auto const& value : values) {
      result.emplace_back(value);
    }
    return constant(std::move(result));
  }

  auto call(std::string_view name, std::vector<ast::expression> args) const
    -> ast::expression {
    auto result = make_call(name, std::move(args), source_, reg_);
    TENZIR_ASSERT(result);
    return std::move(*result);
  }

  auto binary(ast::expression left, ast::binary_op op,
              ast::expression right) const -> ast::expression {
    return ast::binary_expr{std::move(left), op, std::move(right)};
  }

  auto conjoin(ast::expression left, ast::expression right) const
    -> ast::expression {
    return binary(std::move(left), ast::binary_op::and_, std::move(right));
  }

  /// Whether `type_kind(value)` is one of `kinds`.
  auto has_kind(ast::expression value, std::span<std::string const> kinds) const
    -> ast::expression {
    auto kind = call("type_kind", {std::move(value)});
    if (kinds.size() == 1) {
      return binary(std::move(kind), ast::binary_op::eq,
                    constant(kinds.front()));
    }
    return binary(std::move(kind), ast::binary_op::in, strings(kinds));
  }

  /// The field `names` of `base`, without warnings if it is missing.
  auto quiet(ast::expression const& base,
             std::span<std::string const> names) const -> ast::expression {
    auto segments = std::vector<ast::field_path::segment>{};
    for (auto const& name : names) {
      segments.push_back({ast::identifier{name, source_}, true});
    }
    return access_field(base, segments);
  }

private:
  location source_;
  registry const& reg_;
};

/// Returns the single positional argument and the constant named `bool`
/// arguments of a call, or `None` if an argument is neither.
auto parse_args(ast::function_call const& call)
  -> Option<std::pair<ast::expression, std::vector<std::string>>> {
  auto positional = std::vector<ast::expression>{};
  auto options = std::vector<std::string>{};
  for (auto const& arg : call.args) {
    auto const* assignment = try_as<ast::assignment>(arg);
    if (not assignment) {
      positional.push_back(arg);
      continue;
    }
    auto const* name = try_as<ast::root_field>(assignment->left);
    auto const* value = try_as<ast::constant>(assignment->right);
    auto const* flag = value ? try_as<bool>(value->value) : nullptr;
    if (not name or not flag) {
      return None{};
    }
    if (*flag) {
      options.push_back(name->id.name);
    }
  }
  if (positional.size() != 1) {
    return None{};
  }
  return std::pair{std::move(positional.front()), std::move(options)};
}

auto path_names(std::span<ast::field_path::segment const> path)
  -> std::vector<std::string> {
  auto result = std::vector<std::string>{};
  for (auto const& segment : path) {
    result.push_back(segment.id.name);
  }
  return result;
}

/// Describes `ocsf_cast(x, …).path` as `_ocsf_cast_field(…)`.
auto rewrite_cast_access(ast::function_call const& call,
                         std::span<ast::field_path::segment const> path,
                         FieldRewriteCtx ctx)
  -> Option<std::vector<FieldCase>> {
  // The whole result is a record that the description does not cover.
  auto args = parse_args(call);
  if (path.empty() or not args) {
    return None{};
  }
  auto const& [input, options] = *args;
  auto b = Builder{call.get_location(), *ctx.reg};
  auto names = path_names(path);
  auto value = b.call(
    "_ocsf_cast_field",
    {
      b.quiet(input, std::array{std::string{"metadata"}, std::string{"versio"
                                                                     "n"}}),
      b.quiet(input, std::array{std::string{"class_uid"}}),
      b.quiet(input, std::array{std::string{"metadata"}, std::string{"profile"
                                                                     "s"}}),
      b.quiet(input, std::array{std::string{"metadata"}, std::string{"extension"
                                                                     "s"}}),
      b.quiet(input, names),
      b.strings(names),
      b.strings(options),
    });
  auto result = std::vector<FieldCase>{};
  result.push_back({.guard = b.constant(true), .value = std::move(value)});
  return result;
}

/// The kind of a constant that a comparison may compare a field with.
auto constant_kind(data const& value) -> Option<std::string_view> {
  return match(
    value,
    [](bool) -> Option<std::string_view> {
      return Type<Bool>::static_name;
    },
    [](int64_t) -> Option<std::string_view> {
      return Type<Int>::static_name;
    },
    [](std::string const&) -> Option<std::string_view> {
      return Type<String>::static_name;
    },
    [](ip const&) -> Option<std::string_view> {
      return Type<Ip>::static_name;
    },
    [](subnet const&) -> Option<std::string_view> {
      return Type<Subnet>::static_name;
    },
    [](time const&) -> Option<std::string_view> {
      return Type<Time>::static_name;
    },
    [](duration const&) -> Option<std::string_view> {
      return Type<Duration>::static_name;
    },
    [](auto const&) -> Option<std::string_view> {
      return None{};
    });
}

/// Returns the constants of the right operand of `==` or `in`.
auto constants(ast::binary_op op, ast::expression const& rhs)
  -> Option<std::vector<data>> {
  auto result = std::vector<data>{};
  if (op == ast::binary_op::eq) {
    result.push_back(as<ast::constant>(rhs).as_data());
    return result;
  }
  if (op != ast::binary_op::in) {
    return None{};
  }
  if (auto const* constant = try_as<ast::constant>(rhs)) {
    auto const* values = try_as<list>(constant->value);
    if (not values) {
      return None{};
    }
    result.assign(values->begin(), values->end());
    return result;
  }
  for (auto const& item : as<ast::list>(rhs).items) {
    result.push_back(as<ast::constant>(as<ast::expression>(item)).as_data());
  }
  return result;
}

/// Returns the kind of all `values` if they share one for which comparisons
/// are only `true` for values of the same kind, or for other numbers if the
/// kind is `int`.
auto comparable_kind(std::span<data const> values) -> Option<std::string_view> {
  auto result = Option<std::string_view>{};
  for (auto const& value : values) {
    auto kind = constant_kind(value);
    if (not kind or (result and *result != *kind)) {
      return None{};
    }
    result = kind;
  }
  return result;
}

/// The arguments of `_ocsf_cast_field` whose version and class are constants,
/// resolved to what the cast makes of the field.
struct CastField {
  CastPath path;
  Option<type> leaf;
  nova_ocsf::CastOptions options;
  ast::expression const& value;
};

auto resolve_cast_field(ast::function_call const& call, registry const& reg)
  -> Option<CastField> {
  if (call.args.size() != 7) {
    return None{};
  }
  auto schema = constant_schema(call.args[0], call.args[1]);
  auto path = strings_of(call.args[5]);
  auto options = strings_of(call.args[6]);
  if (not schema or not path or path->empty() or not options) {
    return None{};
  }
  auto const cast = cast_options(*options);
  if (not *schema) {
    return CastField{CastPath::absent, None{}, cast, call.args[4]};
  }
  auto names = constant_names(call.args[2], call.args[3], reg);
  auto [result, leaf] = resolve_cast((*schema)->type, *path,
                                     names ? Option<Names const&>{*names}
                                           : Option<Names const&>{},
                                     cast.encode_variants);
  if (result == CastPath::unknown) {
    return None{};
  }
  return CastField{result, std::move(leaf), cast, call.args[4]};
}

/// Returns the kind of the scalar `leaf` if a cast keeps its values of that
/// kind unchanged, and `None` for other leaves, such as records.
auto kept_kind(CastField const& field) -> Option<std::string_view> {
  if (field.leaf->attribute("variant")) {
    return None{};
  }
  if (field.options.timestamp_to_ms and field.leaf->attribute("epochtime")) {
    return None{};
  }
  return scalar_kind(*field.leaf);
}

/// Whether a cast keeps all values of the variant `leaf` unchanged.
auto keeps_variant(CastField const& field) -> bool {
  return field.leaf->attribute("variant") and not field.options.encode_variants
         and not field.leaf->attribute("must_be_record")
         and not field.leaf->attribute("nullify_empty_records");
}

auto max_int() -> data {
  return static_cast<int64_t>(std::numeric_limits<int64_t>::max());
}

/// Describes `_ocsf_cast_field(…)` for a known schema.
auto rewrite_cast_field(ast::function_call const& call, FieldRewriteCtx ctx)
  -> Option<std::vector<FieldCase>> {
  auto field = resolve_cast_field(call, *ctx.reg);
  if (not field) {
    return None{};
  }
  auto b = Builder{call.get_location(), *ctx.reg};
  auto result = std::vector<FieldCase>{};
  switch (field->path) {
    case CastPath::absent:
      return result;
    case CastPath::keep:
      result.push_back({b.constant(true), field->value});
      return result;
    case CastPath::unknown:
      TENZIR_UNREACHABLE();
    case CastPath::cast:
      break;
  }
  if (keeps_variant(*field)) {
    result.push_back({b.constant(true), field->value});
    return result;
  }
  auto kind = kept_kind(*field);
  if (not kind) {
    return None{};
  }
  auto const kinds = std::array{std::string{*kind}};
  result.push_back({b.has_kind(field->value, kinds), field->value});
  // A cast turns `uint` values that fit into `int`s.
  if (*kind == Type<Int>::static_name) {
    auto const uint = std::array{std::string{Type<UInt>::static_name}};
    result.push_back({
      b.conjoin(b.has_kind(field->value, uint),
                b.binary(field->value, ast::binary_op::leq,
                         b.constant(max_int()))),
      b.call("int", {field->value}),
    });
  }
  return result;
}

/// Describes `_ocsf_cast_field(…) <op> rhs` for a known schema, so that the
/// comparison of the field comes first, where sources see it.
auto rewrite_cast_field_comparison(ast::function_call const& call,
                                   ast::binary_op op,
                                   ast::expression const& rhs,
                                   FieldRewriteCtx ctx)
  -> Option<ast::expression> {
  auto values = constants(op, rhs);
  if (not values) {
    return None{};
  }
  auto kind = comparable_kind(*values);
  auto field = resolve_cast_field(call, *ctx.reg);
  if (not kind or not field or field->path == CastPath::absent) {
    return None{};
  }
  auto b = Builder{call.get_location(), *ctx.reg};
  auto comparison = b.binary(field->value, op, rhs);
  if (field->path == CastPath::keep or keeps_variant(*field)) {
    return comparison;
  }
  auto leaf_kind = kept_kind(*field);
  if (not leaf_kind) {
    return None{};
  }
  auto const integer = *kind == Type<Int>::static_name;
  auto const numeric = *leaf_kind == Type<Int>::static_name
                       or *leaf_kind == Type<UInt>::static_name
                       or *leaf_kind == Type<Float>::static_name;
  // Values of other kinds never compare equal, except numbers.
  if (*leaf_kind != *kind and not(integer and numeric)) {
    return b.constant(false);
  }
  // A cast keeps the values of the field's kind, and turns `uint` values that
  // fit into `int`s. Those that do not fit compare unequal to an `int64`
  // constant anyway. The cast nulls values of other kinds, which compare
  // unequal, too, and secrets, whose comparison is `null`.
  auto kinds = std::vector{std::string{*leaf_kind}};
  if (*leaf_kind == Type<Int>::static_name) {
    kinds.emplace_back(Type<UInt>::static_name);
  }
  return b.conjoin(std::move(comparison), b.has_kind(field->value, kinds));
}

/// A batch of events grouped by the schema that they resolve to.
template <class Key>
struct Grouping {
  std::vector<Key> keys;
  std::vector<storage::BitMap::Mutable> rows;

  auto add(Key key, storage::Index row, storage::Index length) -> void {
    auto it = std::ranges::find(keys, key);
    if (it == keys.end()) {
      keys.push_back(std::move(key));
      rows.emplace_back(length);
      it = keys.end() - 1;
    }
    rows[it - keys.begin()].set(row, true);
  }
};

struct CastKey {
  std::string version;
  int64_t class_uid;
  Names names;

  friend auto operator==(CastKey const& x, CastKey const& y) -> bool {
    return x.version == y.version and x.class_uid == y.class_uid
           and x.names.profiles == y.names.profiles
           and x.names.extensions == y.names.extensions;
  }
};

struct CastFieldArgs {
  ValueArgument version;
  ValueArgument class_uid;
  ValueArgument profiles;
  ValueArgument extensions;
  ValueArgument value;
  ValueArgument path;
  ValueArgument options;
  location call;
};

/// Implements `_ocsf_cast_field(version, class_uid, profiles, extensions,
/// value, path, options)`: the field `path` of the result of casting an event
/// with the given `metadata.version`, `class_uid`, `metadata.profiles`,
/// `metadata.extensions`, and field `value` at `path`, with the given cast
/// options. It never fails and never warns.
struct CastFieldFunction {
  static auto eval(CastFieldArgs const& args, EvalFrame frame) -> Array<Data> {
    auto const length = frame.length();
    auto grouping = Grouping<CastKey>{};
    for (auto row : storage::true_bits(frame.mask())) {
      auto version = args.version.data.get(row);
      auto class_uid = args.class_uid.data.get(row);
      auto const* text = try_as<RowView<String>>(version);
      auto const* id = try_as<RowView<Int>>(class_uid);
      if (not text or not id) {
        continue;
      }
      auto key = CastKey{
        std::string{**text},
        **id,
        {
          nova_ocsf::read_ocsf_names(args.profiles.data.get(row), false).first,
          nova_ocsf::read_ocsf_names(args.extensions.data.get(row), true).first,
        },
      };
      grouping.add(std::move(key), row, length);
    }
    auto result = Array<Data>{Array<Null>{storage::NullStorage{length}}};
    auto dh = null_diagnostic_handler{};
    for (auto i = size_t{0}; i < grouping.keys.size(); ++i) {
      auto& key = grouping.keys[i];
      auto rows = std::move(grouping.rows[i]).finish();
      auto schema = find_ocsf_schema(key.version, key.class_uid);
      if (not schema) {
        continue;
      }
      // The path and options are constants in practice, but may vary.
      auto first = storage::Index{-1};
      for (auto row : storage::true_bits(rows)) {
        first = row;
        break;
      }
      auto const path = strings_of(args.path.data.get(first));
      auto const options
        = cast_options(strings_of(args.options.data.get(first)));
      if (path.empty()) {
        continue;
      }
      auto [outcome, leaf]
        = resolve_cast(schema->type, path, key.names, options.encode_variants);
      auto part = Option<Array<Data>>{};
      switch (outcome) {
        case CastPath::absent:
        case CastPath::unknown:
          break;
        case CastPath::keep:
          part = args.value.data;
          break;
        case CastPath::cast: {
          auto group = nova_ocsf::Group{
            std::move(*schema), key.version,          key.class_uid,
            key.names.profiles, key.names.extensions, rows,
          };
          part = nova_ocsf::cast_value(args.value.data, *leaf, rows, group,
                                       options, args.call, dh, {});
          break;
        }
      }
      if (part) {
        result = with_merged({result, storage::BitMap{length, true}},
                             {std::move(*part), rows});
      }
    }
    return result;
  }
};

/// The plugin of an internal function that only the optimizer emits.
template <class Args, class Function>
class InternalPlugin : public FunctionPlugin {
public:
  auto is_deterministic() const -> bool override {
    return true;
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    TRY(auto array,
        const_eval_array(ast::expression{inv.call}, {ctx.dh(), ctx.reg()}));
    auto value = materialize_legacy(array.get(0));
    return function_use::make(
      [value = std::move(value)](evaluator eval, session ctx) -> multi_series {
        TENZIR_UNUSED(ctx);
        auto builder = series_builder{};
        for (auto i = int64_t{0}; i < eval.length(); ++i) {
          builder.data(value);
        }
        return multi_series{builder.finish()};
      });
  }
};

class CastFieldPlugin final
  : public InternalPlugin<CastFieldArgs, CastFieldFunction> {
public:
  auto name() const -> std::string override {
    return "_ocsf_cast_field";
  }

  /// The call stands in for a field of `ocsf_cast`, and computes only that
  /// field, so that predicates on it may move like those on a converted field.
  auto is_cheap() const -> bool override {
    return true;
  }

  auto describe() const -> FunctionDescription override {
    auto d = FunctionDescriber<CastFieldArgs, CastFieldFunction>{};
    d.positional("version", &CastFieldArgs::version, "any");
    d.positional("class_uid", &CastFieldArgs::class_uid, "any");
    d.positional("profiles", &CastFieldArgs::profiles, "any");
    d.positional("extensions", &CastFieldArgs::extensions, "any");
    d.positional("value", &CastFieldArgs::value, "any");
    d.positional("path", &CastFieldArgs::path, "any");
    d.positional("options", &CastFieldArgs::options, "any");
    d.call_location(&CastFieldArgs::call);
    return std::move(d).finish();
  }

  auto rewrite_field_access(ast::function_call const& call,
                            std::span<ast::field_path::segment const> path,
                            FieldRewriteCtx ctx) const
    -> Option<std::vector<FieldCase>> override {
    if (not path.empty()) {
      return None{};
    }
    return rewrite_cast_field(call, ctx);
  }

  auto rewrite_field_comparison(ast::function_call const& call,
                                std::span<ast::field_path::segment const> path,
                                ast::binary_op op, ast::expression const& rhs,
                                FieldRewriteCtx ctx) const
    -> Option<ast::expression> override {
    if (not path.empty()) {
      return None{};
    }
    return rewrite_cast_field_comparison(call, op, rhs, ctx);
  }
};

} // namespace ocsf_rewrite

enum class NovaTransform { cast, trim, derive, compact, populate_observables };

struct OcsfFunctionArgs {
  nova::ValueArgument x;
  bool encode_variants = false;
  bool null_fill = false;
  bool timestamp_to_ms = false;
  bool drop_optional = true;
  bool drop_recommended = false;
  bool uids = false;
  Option<nova::ConstantArgument> types;
  tenzir::ocsf::ObservableSelection selection;
  location call;
};

template <NovaTransform Mode>
struct OcsfFunction {
  static auto name() -> std::string_view {
    if constexpr (Mode == NovaTransform::cast) {
      return "ocsf_cast";
    } else if constexpr (Mode == NovaTransform::trim) {
      return "ocsf_trim";
    } else if constexpr (Mode == NovaTransform::derive) {
      return "ocsf_derive";
    } else if constexpr (Mode == NovaTransform::compact) {
      return "ocsf_compact";
    } else {
      return "ocsf_populate_observables";
    }
  }

  static auto eval(OcsfFunctionArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    auto records = args.x.data.get_alternative<nova::Record>();
    auto selected = records ? frame.mask() & records->present
                            : nova::storage::BitMap{frame.length(), false};
    auto invalid = frame.mask().and_not(selected);
    if (auto nulls = args.x.data.get_alternative<nova::Null>()) {
      invalid = invalid.and_not(nulls->present);
    }
    if (invalid.any()) {
      diagnostic::warning("{} expects a record", name())
        .primary(args.x.source)
        .emit(frame);
    }
    if constexpr (Mode == NovaTransform::populate_observables) {
      // Populating only adds to an event, so anything that it cannot populate
      // keeps its original value.
      return args.x.data.map_alternative<nova::Record>(
        [&](nova::MaskedArray<nova::Array<nova::Record>> input)
          -> nova::Array<nova::Record> {
          auto rows = frame.mask() & input.present;
          return nova_ocsf::populate_observables(
            std::move(input.data), rows, args.selection, args.call, frame.dh());
        });
    }
    if (not selected.any()) {
      return frame.null();
    }
    auto result = [&] {
      if constexpr (Mode == NovaTransform::cast) {
        return nova_ocsf::cast(
          std::move(records->data), selected, args.call, frame.dh(),
          {args.encode_variants, args.null_fill, args.timestamp_to_ms, true});
      } else if constexpr (Mode == NovaTransform::trim) {
        return nova_ocsf::trim(std::move(records->data), selected, args.call,
                               frame.dh(), args.drop_optional,
                               args.drop_recommended);
      } else if constexpr (Mode == NovaTransform::derive) {
        return nova_ocsf::derive(std::move(records->data), selected, args.call,
                                 frame.dh());
      } else {
        return nova_ocsf::compact(std::move(records->data), selected, args.call,
                                  frame.dh(), args.uids);
      }
    }();
    return nova::Array<nova::Data>{std::move(result)}.null_where(
      frame.mask().and_not(selected));
  }
};

template <NovaTransform Mode>
class OcsfFunctionPlugin final : public nova::FunctionPlugin {
public:
  auto name() const -> std::string override {
    return std::string{OcsfFunction<Mode>::name()};
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<OcsfFunctionArgs, OcsfFunction<Mode>>{};
    d.positional("x", &OcsfFunctionArgs::x, "record");
    d.call_location(&OcsfFunctionArgs::call);
    if constexpr (Mode == NovaTransform::cast) {
      d.named_optional("encode_variants", &OcsfFunctionArgs::encode_variants);
      d.named_optional("null_fill", &OcsfFunctionArgs::null_fill);
      d.named_optional("timestamp_to_ms", &OcsfFunctionArgs::timestamp_to_ms);
    } else if constexpr (Mode == NovaTransform::trim) {
      d.named_optional("drop_optional", &OcsfFunctionArgs::drop_optional);
      d.named_optional("drop_recommended", &OcsfFunctionArgs::drop_recommended);
    } else if constexpr (Mode == NovaTransform::compact) {
      d.named_optional("uids", &OcsfFunctionArgs::uids);
    } else if constexpr (Mode == NovaTransform::populate_observables) {
      d.positional("types", &OcsfFunctionArgs::types, "list<string>");
      d.validate(
        [](OcsfFunctionArgs& args, diagnostic_handler& dh) -> failure_or<void> {
          TRY(args.selection,
              tenzir::ocsf::parse_ocsf_observable_types(args.types, dh));
          return {};
        });
    }
    return std::move(d).finish();
  }

  auto rewrite_field_access(ast::function_call const& call,
                            std::span<ast::field_path::segment const> path,
                            nova::FieldRewriteCtx ctx) const
    -> Option<std::vector<nova::FieldCase>> override {
    if constexpr (Mode == NovaTransform::cast) {
      return ocsf_rewrite::rewrite_cast_access(call, path, ctx);
    } else {
      return None{};
    }
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    // Top-level `let` bindings still use this API. Evaluate constants through
    // the same descriptor and core as runtime expressions.
    TRY(auto array, nova::const_eval_array(ast::expression{inv.call},
                                           {ctx.dh(), ctx.reg()}));
    auto value = nova::materialize_legacy(array.get(0));
    return function_use::make(
      [value = std::move(value)](evaluator eval, session ctx) -> multi_series {
        TENZIR_UNUSED(ctx);
        auto builder = series_builder{};
        for (auto i = int64_t{0}; i < eval.length(); ++i) {
          builder.data(value);
        }
        return multi_series{builder.finish()};
      });
  }
};

class cast_plugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "ocsf::cast";
  }

  auto operator_name() const -> std::string override {
    return "ocsf_cast";
  }

  auto describe() const -> Description override {
    auto d = Describer<CastArgs, Cast, NovaCast>{};
    d.validate([](DescribeCtx& ctx) -> Empty {
      diagnostic::warning("the `ocsf_cast` operator is deprecated")
        .primary(ctx.operator_location())
        .note("the function returns `null` for unresolved events instead of "
              "dropping them")
        .note(
          "the function does not assign `@name` and also validates required "
          "fields and constraints")
        .hint("use the `ocsf_cast` function instead, preserving any named "
              "options")
        .docs("https://tenzir.com/docs/reference/functions/ocsf_cast")
        .emit(ctx);
      return {};
    });
    d.parallelizable();
    d.named("encode_variants", &CastArgs::encode_variants);
    d.named("null_fill", &CastArgs::null_fill);
    d.named("timestamp_to_ms", &CastArgs::timestamp_to_ms);
    d.operator_location(&CastArgs::operator_location);
    // Casting may rewrite every OCSF field and drops events whose version or
    // class cannot be resolved, so filters and limits must not cross it. The
    // caster also inspects all fields for validation diagnostics, including
    // profile/extension fields; preserve that whole-event observation rather
    // than forwarding a projection.
    return d.optimize(
      [](DescribeCtx&, ir::OptimizeRequest req) -> Optimization {
        return {
          .order = req.order,
          .filter_self = std::move(req.filter),
        };
      });
  }
};

class trim_plugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "ocsf::trim";
  }

  auto operator_name() const -> std::string override {
    return "ocsf_trim";
  }

  auto describe() const -> Description override {
    auto d = Describer<TrimArgs, Trim, NovaTrim>{};
    d.validate([](DescribeCtx& ctx) -> Empty {
      diagnostic::warning("the `ocsf_trim` operator is deprecated")
        .primary(ctx.operator_location())
        .note("the function returns `null` for unresolved events instead of "
              "dropping them")
        .hint("use the `ocsf_trim` function instead, preserving any named "
              "options")
        .docs("https://tenzir.com/docs/reference/functions/ocsf_trim")
        .emit(ctx);
      return {};
    });
    d.parallelizable();
    d.named("drop_optional", &TrimArgs::drop_optional);
    d.named("drop_recommended", &TrimArgs::drop_recommended);
    d.operator_location(&TrimArgs::operator_location);
    // Trimming may remove any schema-optional field and drops events whose
    // version or class cannot be resolved, so filters and limits stay behind
    // it. Requested surviving fields pass through; retain schema selectors.
    return d.optimize(
      [](DescribeCtx&, ir::OptimizeRequest req) -> Optimization {
        auto projection = std::move(req.projection);
        ir::add_to_projection(projection, make_dependency_path({"class_uid"}));
        ir::add_to_projection(projection,
                              make_dependency_path({"metadata", "version"}));
        return {
          .order = req.order,
          .filter_self = std::move(req.filter),
          .projection_upstream = std::move(projection),
        };
      });
  }
};

class derive_plugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "ocsf::derive";
  }

  auto operator_name() const -> std::string override {
    return "ocsf_derive";
  }

  auto describe() const -> Description override {
    auto d = Describer<DeriveArgs, Derive, NovaDerive>{};
    d.validate([](DescribeCtx& ctx) -> Empty {
      diagnostic::warning("the `ocsf_derive` operator is deprecated")
        .primary(ctx.operator_location())
        .note("the function returns `null` for unresolved events instead of "
              "dropping them")
        .hint("use the `ocsf_derive` function instead")
        .docs("https://tenzir.com/docs/reference/functions/ocsf_derive")
        .emit(ctx);
      return {};
    });
    d.parallelizable();
    d.operator_location(&DeriveArgs::operator_location);
    // Derivation may change either side of arbitrary schema-defined enum and
    // sibling pairs, and drops events whose version or class cannot be
    // resolved. It validates all enum/sibling pairs recursively, so preserve
    // whole-event input for diagnostics and keep filters and limits behind it.
    return d.optimize(
      [](DescribeCtx&, ir::OptimizeRequest req) -> Optimization {
        return {
          .order = req.order,
          .filter_self = std::move(req.filter),
        };
      });
  }
};

} // namespace
} // namespace tenzir::plugins::ocsf

#if TENZIR_VERSION_MAJOR < 7
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::cast_plugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::trim_plugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::derive_plugin)
#endif
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::ocsf_rewrite::CastFieldPlugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::OcsfFunctionPlugin<
                       tenzir::plugins::ocsf::NovaTransform::cast>)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::OcsfFunctionPlugin<
                       tenzir::plugins::ocsf::NovaTransform::trim>)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::OcsfFunctionPlugin<
                       tenzir::plugins::ocsf::NovaTransform::derive>)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::ocsf::OcsfFunctionPlugin<
                       tenzir::plugins::ocsf::NovaTransform::compact>)
TENZIR_REGISTER_PLUGIN(
  tenzir::plugins::ocsf::OcsfFunctionPlugin<
    tenzir::plugins::ocsf::NovaTransform::populate_observables>)
