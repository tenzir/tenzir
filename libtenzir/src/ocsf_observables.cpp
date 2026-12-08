//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/ocsf_observables.hpp"

#include "tenzir/modules.hpp"
#include "tenzir/nova/array_builder.hpp"
#include "tenzir/nova/array_merge.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/broadcast.hpp"
#include "tenzir/nova/concatenate.hpp"
#include "tenzir/nova/function_plugin.hpp"
#include "tenzir/nova/list_array.hpp"
#include "tenzir/nova/list_util.hpp"
#include "tenzir/nova/stringify.hpp"
#include "tenzir/ocsf_enums.hpp"
#include "tenzir/type.hpp"

#include <boost/unordered/unordered_flat_map.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <iterator>
#include <set>
#include <span>
#include <utility>

namespace tenzir::ocsf {

using namespace nova;

namespace {

constexpr std::pair<std::string_view, int64_t> selectors[]{
#define X(name, id) {name, id},
#include "tenzir/ocsf_observable_types.inc"
#undef X
};

constexpr std::string_view default_types[]{
  "Hostname",   "IP Address", "User Name",    "Email Address",
  "URL String", "Hash",       "Command Line", "File Path",
};

auto find_type(std::string_view name) -> Option<int64_t> {
  auto found = std::ranges::find(selectors, name,
                                 &std::pair<std::string_view, int64_t>::first);
  if (found == std::end(selectors)) {
    return None{};
  }
  return found->second;
}

/// Returns the observable type ID that `schema` declares, or 0.
auto observable_id(type const& schema) -> int64_t {
  auto value = schema.attribute("observable");
  if (not value) {
    return 0;
  }
  auto result = int64_t{0};
  auto [end, error]
    = std::from_chars(value->data(), value->data() + value->size(), result);
  return error == std::errc{} and end == value->data() + value->size() ? result
                                                                       : 0;
}

using ObservablePaths = boost::unordered_flat_set<std::string_view>;
using Captions = boost::unordered_flat_map<int64_t, std::string_view>;

template <data_type Tag>
auto alternative_present(Array<Data> const& array) -> storage::BitMap {
  if (auto alternative = array.get_alternative<Tag>()) {
    return std::move(alternative->present);
  }
  return storage::BitMap{array.length(), false};
}

/// The values of one scalar field, classified and converted once per batch.
struct ScalarColumn {
  /// Holds the text of the `convertible` rows.
  Option<Array<String>> text;
  storage::BitMap convertible;
  storage::BitMap not_scalar;
  storage::BitMap unsupported;

  explicit ScalarColumn(MaskedArray<Array<Data>> const& input) {
    auto const& data = input.data;
    auto const& present = input.present;
    not_scalar
      = present
        & (alternative_present<Record>(data) | alternative_present<List>(data));
    unsupported
      = present
        & (alternative_present<Time>(data) | alternative_present<Duration>(data)
           | alternative_present<Blob>(data)
           | alternative_present<Secret>(data));
    convertible = present.and_not(not_scalar).and_not(unsupported);
    if (auto floats = data.get_alternative<Float>()) {
      auto non_finite = storage::BitMap::Mutable{data.length()};
      auto candidates = convertible & floats->present;
      for (auto row : storage::true_bits(candidates)) {
        if (not std::isfinite(*floats->data.get(row))) {
          non_finite.set(row, true);
        }
      }
      convertible = convertible.and_not(std::move(non_finite).finish());
    }
    if (not convertible.any()) {
      return;
    }
    if (auto strings = data.get_alternative<String>();
        strings and not convertible.and_not(strings->present).any()) {
      text = std::move(strings->data);
    } else {
      text = stringify(data, convertible);
    }
  }

  auto reason(storage::Index row) const -> std::string_view {
    if (not_scalar.get(row)) {
      return "expected a scalar";
    }
    if (unsupported.get(row)) {
      return "unsupported scalar representation";
    }
    return "non-finite floating-point value";
  }
};

/// Collects generated observables column by column.
class ObservableColumns {
public:
  auto emit(std::string_view name, int64_t type, std::string_view caption,
            Option<std::string_view> value) -> void {
    names_.data(name);
    types_.data(type);
    if (value) {
      values_.data(*value);
    } else {
      values_.skip();
    }
    value_present_.emplace_back(value.is_some());
    captions_.data(caption);
  }

  auto length() const -> storage::Index {
    return names_.length();
  }

  auto finish() && -> Array<Data> {
    auto all = storage::BitMap{length(), true};
    auto fields = std::array{
      std::pair<std::string_view, Array<Record>::MaskedArray>{
        "name", {Array<Data>{names_.finish()}, all}},
      std::pair<std::string_view, Array<Record>::MaskedArray>{
        "type_id", {Array<Data>{types_.finish()}, all}},
      std::pair<std::string_view, Array<Record>::MaskedArray>{
        "value", {Array<Data>{values_.finish()}, value_present_.finish()}},
      std::pair<std::string_view, Array<Record>::MaskedArray>{
        "type", {Array<Data>{captions_.finish()}, all}},
    };
    return Array<Data>{Array<Record>::from_fields(fields)};
  }

private:
  ArrayBuilder<String> names_;
  ArrayBuilder<Int> types_;
  ArrayBuilder<String> values_;
  storage::BitMap::Builder value_present_;
  ArrayBuilder<String> captions_;
};

/// The existing `observables` column, resolved once per batch.
class ExistingObservables {
public:
  enum class RowState { unsupported, unchanged, deduplicated };

  explicit ExistingObservables(Option<MaskedArray<Array<Data>>> const& column,
                               storage::Index length)
    : list_rows_{length, false}, unsupported_rows_{length, false} {
    if (not column) {
      return;
    }
    auto lists = column->data.get_alternative<List>();
    if (lists) {
      list_rows_ = column->present & lists->present;
    }
    unsupported_rows_ = column->present.and_not(list_rows_)
                          .and_not(alternative_present<Null>(column->data));
    if (not list_rows_.any()) {
      return;
    }
    lists_ = as<storage::ListStorage>(lists->data.to_primary().storage());
    auto const& values = lists_->values();
    auto records = values.get_alternative<Record>();
    auto record_present
      = records ? records->present : storage::BitMap{values.length(), false};
    bad_elements_ = storage::BitMap{values.length(), true}
                      .and_not(record_present)
                      .and_not(alternative_present<Null>(values));
    name_present_ = storage::BitMap{values.length(), false};
    if (not records) {
      return;
    }
    if (auto name = records->data.field("name")) {
      if (auto strings = name->data.get_alternative<String>()) {
        name_present_ = record_present & name->present & strings->present;
        names_ = std::move(strings->data);
      }
    }
  }

  auto has_lists() const -> bool {
    return lists_.is_some();
  }

  auto list_rows() const -> storage::BitMap const& {
    return list_rows_;
  }

  auto values() const -> Array<Data> const& {
    return lists_->values();
  }

  /// Adds the paths of `row` to `paths`, which must be empty, and marks every
  /// entry after the first one per path as a duplicate.
  auto collect(storage::Index row, ObservablePaths& paths) -> RowState {
    if (unsupported_rows_.get(row)) {
      return RowState::unsupported;
    }
    if (not list_rows_.get(row)) {
      return RowState::unchanged;
    }
    auto entries = span(row);
    for (auto index = entries.begin; index < entries.end; ++index) {
      if (bad_elements_.get(index)) {
        return RowState::unsupported;
      }
    }
    auto duplicates = std::vector<storage::Index>{};
    for (auto index = entries.begin; index < entries.end; ++index) {
      if (name_present_.get(index)
          and not paths.insert(*names_->get(index)).second) {
        duplicates.push_back(index);
      }
    }
    if (duplicates.empty()) {
      return RowState::unchanged;
    }
    duplicates_.emplace(row, std::move(duplicates));
    return RowState::deduplicated;
  }

  /// Calls `f` with the runs of entries of `row` that are not duplicates.
  template <class F>
  auto for_each_retained(storage::Index row, F&& f) const -> void {
    auto entries = span(row);
    auto begin = entries.begin;
    if (auto duplicates = duplicates_.find(row);
        duplicates != duplicates_.end()) {
      for (auto index : duplicates->second) {
        f(storage::Span{begin, index});
        begin = index + 1;
      }
    }
    f(storage::Span{begin, entries.end});
  }

private:
  auto span(storage::Index row) const -> storage::Span {
    return lists_->spans()[row];
  }

  storage::BitMap list_rows_;
  storage::BitMap unsupported_rows_;
  Option<storage::ListStorage> lists_;
  storage::BitMap bad_elements_;
  // List spans may overlap, so an element can be a duplicate in only some rows.
  boost::unordered_flat_map<storage::Index, std::vector<storage::Index>>
    duplicates_;
  storage::BitMap name_present_;
  Option<Array<String>> names_;
};

auto record_schema(type const& definition) -> Option<type> {
  auto object = definition;
  if (auto list = try_as<list_type>(object)) {
    object = list->value_type();
  }
  if (not is<record_type>(object)) {
    return None{};
  }
  return object;
}

struct TraversalStep {
  enum class Kind { scalar, record, list };

  std::string name = {};
  MaskedArray<Array<Data>> input;
  Kind kind;
  int64_t type;
  std::string_view caption = {};
  Option<ScalarColumn> scalar = {};
  storage::BitMap valid = {};
  Option<storage::ListStorage> list = {};
  bool constant_list = false;
  std::vector<TraversalStep> children = {};
};

class PlanCompiler {
public:
  PlanCompiler(std::span<int64_t const> selection, Captions const& captions)
    : selection_{selection}, captions_{captions} {
  }

  auto compile_record(Array<Record> const& input, type const& schema,
                      storage::BitMap const& rows)
    -> std::vector<TraversalStep> {
    auto result = std::vector<TraversalStep>{};
    if (not rows.any()) {
      return result;
    }
    auto bind = [&](std::string_view name) {
      if (name == "unmapped" or name == "observables") {
        return;
      }
      auto definition = as<record_type>(schema).field(name);
      if (not definition or definition->attribute("variant")) {
        return;
      }
      auto value = input.field(name);
      TENZIR_ASSERT(value);
      value->present = value->present & rows;
      if (auto step = compile_value(std::move(*value), *definition)) {
        step->name = name;
        result.push_back(std::move(*step));
      }
    };
    if (auto primary = try_as<storage::RecordStorage>(input.storage())) {
      for (auto name : (**primary).names_by_index) {
        bind(name);
      }
    } else {
      for (auto const& [name, value] : input.get(0)) {
        bind(name);
      }
    }
    std::ranges::sort(result, {}, &TraversalStep::name);
    return result;
  }

private:
  auto selected_id(type const& definition) const -> int64_t {
    auto id = observable_id(definition);
    if (auto schema = record_schema(definition)) {
      // Field annotations can hide the observable of a named object when
      // schema resolution merges their metadata. Read its declaration first.
      if (not schema->name().empty()) {
        if (auto declaration = modules::get_schema(schema->name())) {
          schema = std::move(declaration);
        }
      }
      if (auto object_id = observable_id(*schema)) {
        id = object_id;
      }
    }
    return std::ranges::find(selection_, id) != selection_.end() ? id : 0;
  }

  auto reachable(type const& definition) const -> bool {
    if (selected_id(definition) != 0) {
      return true;
    }
    auto schema = record_schema(definition);
    if (not schema) {
      return false;
    }
    for (auto const& [name, field] : as<record_type>(*schema).fields()) {
      if (name != "unmapped" and name != "observables"
          and not field.attribute("variant") and reachable(field)) {
        return true;
      }
    }
    return false;
  }

  auto compile_value(MaskedArray<Array<Data>> input, type const& definition,
                     bool item = false) -> Option<TraversalStep> {
    if (auto nulls = input.data.get_alternative<Null>()) {
      input.present = input.present.and_not(nulls->present);
    }
    if (not input.present.any()) {
      return None{};
    }
    auto schema = record_schema(definition);
    auto kind = not item and is<list_type>(definition)
                  ? TraversalStep::Kind::list
                : schema ? TraversalStep::Kind::record
                         : TraversalStep::Kind::scalar;
    auto id = kind == TraversalStep::Kind::list ? 0 : selected_id(definition);
    if (kind == TraversalStep::Kind::scalar and id == 0) {
      return None{};
    }
    auto result
      = TraversalStep{.input = std::move(input), .kind = kind, .type = id};
    if (id != 0) {
      auto caption = captions_.find(id);
      TENZIR_ASSERT(caption != captions_.end());
      result.caption = caption->second;
    }
    if (kind == TraversalStep::Kind::scalar) {
      result.scalar.emplace(result.input);
      return result;
    }
    if (kind == TraversalStep::Kind::list) {
      if (auto lists = result.input.data.get_alternative<List>()) {
        result.valid = result.input.present & lists->present;
        if (auto primary
            = try_as<storage::ListStorage>(lists->data.storage())) {
          result.list = *primary;
        } else {
          // Flatten a constant list once, rather than once per parent row.
          auto builder = ArrayBuilder<List>{};
          {
            auto list = builder.list();
            for (auto value : lists->data.get(0)) {
              append_row(list, value);
            }
          }
          result.list = as<storage::ListStorage>(builder.finish().storage());
          result.constant_list = true;
        }
        auto const& values = result.list->values();
        // Every row shares the one flattened constant list.
        auto elements = result.constant_list
                          ? storage::BitMap{values.length(), result.valid.any()}
                          : expand_mask(result.valid, *result.list);
        if (auto child
            = compile_value({values, std::move(elements)}, definition, true)) {
          result.children.push_back(std::move(*child));
        }
      } else {
        result.valid = storage::BitMap{result.input.data.length(), false};
      }
    } else {
      if (auto records = result.input.data.get_alternative<Record>()) {
        result.valid = result.input.present & records->present;
        result.children = compile_record(records->data, *schema, result.valid);
      } else {
        result.valid = storage::BitMap{result.input.data.length(), false};
      }
    }
    if (result.type != 0 or not result.children.empty()) {
      return result;
    }
    // A malformed selected branch still needs its runtime diagnostic, even
    // when no usable child column exists. Valid irrelevant branches are pruned.
    if (result.input.present.and_not(result.valid).any()
        and reachable(definition)) {
      return result;
    }
    return None{};
  }

  std::span<int64_t const> selection_;
  Captions const& captions_;
};

class Extractor {
public:
  Extractor(Array<Record> const& input, storage::BitMap const& rows,
            type const& schema, std::span<int64_t const> selection,
            Captions const& captions, ObservablePaths const& existing,
            ObservableColumns& output, location self, diagnostic_handler& dh)
    : steps_{selection.empty()
               ? std::vector<TraversalStep>{}
               : PlanCompiler{selection, captions}.compile_record(input, schema,
                                                                  rows)},
      existing_{existing},
      output_{output},
      self_{self},
      dh_{dh} {
  }

  /// Emits the observables of `row` that `existing` does not contain yet.
  auto extract(storage::Index row) -> void {
    path_.clear();
    visit_record(steps_, row);
  }

private:
  auto exists() const -> bool {
    return not existing_.empty() and existing_.contains(path_);
  }

  auto warn(std::string_view reason) -> void {
    auto schema_path = std::string{};
    auto indexed = false;
    for (auto character : path_) {
      if (character == '[') {
        indexed = true;
      } else if (character == ']') {
        indexed = false;
      } else if (not indexed) {
        schema_path += character;
      }
    }
    if (warned_fields_.emplace(std::move(schema_path), reason).second) {
      diagnostic::warning("skipping observable field `{}`: {}", path_, reason)
        .primary(self_)
        .emit(dh_);
    }
  }

  auto visit_record(std::span<TraversalStep const> steps, storage::Index row)
    -> void {
    for (auto const& step : steps) {
      if (not step.input.present.get(row)) {
        continue;
      }
      auto size = path_.size();
      if (not path_.empty()) {
        path_ += '.';
      }
      path_ += step.name;
      visit_value(step, row);
      path_.resize(size);
    }
  }

  auto visit_value(TraversalStep const& step, storage::Index row) -> void {
    if (step.kind == TraversalStep::Kind::list) {
      if (not step.valid.get(row)) {
        warn("expected a list");
        return;
      }
      if (step.children.empty()) {
        return;
      }
      auto span = step.list->spans()[step.constant_list ? 0 : row];
      auto size = path_.size();
      for (auto index = span.begin; index < span.end; ++index) {
        if (not step.children.front().input.present.get(index)) {
          continue;
        }
        fmt::format_to(std::back_inserter(path_), "[{}]", index - span.begin);
        visit_value(step.children.front(), index);
        path_.resize(size);
      }
    } else if (step.kind == TraversalStep::Kind::record) {
      if (not step.valid.get(row)) {
        warn("expected a record");
        return;
      }
      if (step.type != 0 and not exists()) {
        output_.emit(path_, step.type, step.caption, None{});
      }
      visit_record(step.children, row);
    } else if (not exists()) {
      auto const& scalar = *step.scalar;
      if (not scalar.convertible.get(row)) {
        warn(scalar.reason(row));
        return;
      }
      output_.emit(path_, step.type, step.caption, *scalar.text->get(row));
    }
  }

  std::vector<TraversalStep> steps_;
  ObservablePaths const& existing_;
  ObservableColumns& output_;
  location self_;
  diagnostic_handler& dh_;
  std::string path_;
  std::set<std::pair<std::string, std::string>> warned_fields_;
};

} // namespace

auto parse_ocsf_observable_types(Option<ConstantArgument> const& selection,
                                 diagnostic_handler& dh)
  -> failure_or<ObservableSelection> {
  if (not selection) {
    auto result = ObservableSelection{
      .types = {},
      .mode = ObservableSelection::Mode::defaults,
    };
    for (auto name : default_types) {
      auto id = find_type(name);
      TENZIR_ASSERT(id, "unknown default observable type `{}`", name);
      result.types.push_back(*id);
    }
    return result;
  }
  auto values = try_as<List>(selection->inner);
  if (not values) {
    diagnostic::error("expected a list of observable type names")
      .primary(*selection)
      .emit(dh);
    return failure::promise();
  }
  auto result = std::vector<int64_t>{};
  auto position = size_t{0};
  for (auto const& value : *values) {
    ++position;
    auto name = try_as<std::string>(value);
    auto id = name ? find_type(*name) : None{};
    if (not id) {
      auto supported = std::string{};
      for (auto const& [name, id] : selectors) {
        if (not supported.empty()) {
          supported += ", ";
        }
        supported += fmt::format("{:?}", name);
      }
      auto error
        = name
            ? diagnostic::error("unknown observable type name {:?}", *name)
            : diagnostic::error("expected a string for observable type name");
      std::move(error)
        .primary(*selection, "list item {}", position)
        .note("available names: {}", supported)
        .emit(dh);
      return failure::promise();
    }
    result.push_back(*id);
  }
  std::ranges::sort(result);
  result.erase(std::unique(result.begin(), result.end()), result.end());
  return ObservableSelection{.types = std::move(result)};
}

namespace {

/// Resolves the observable type captions of `schema`, or warns.
auto observable_captions(type const& schema, location self,
                         diagnostic_handler& dh) -> Option<Captions const&> {
  auto observable_field = as<record_type>(schema).field("observables");
  auto list = observable_field ? try_as<list_type>(*observable_field) : nullptr;
  auto observable = list ? list->value_type() : type{};
  auto record = try_as<record_type>(observable);
  auto type_id = record ? record->field("type_id") : None{};
  auto enum_id = type_id ? type_id->attribute("enum") : None{};
  auto captions = enum_id ? get_ocsf_int_to_string(*enum_id) : None{};
  if (not captions) {
    diagnostic::warning("skipping observable generation: schema has no "
                        "observable type definitions")
      .primary(self)
      .emit(dh);
    return None{};
  }
  return captions->get();
}

/// Resolves the selected types that `captions` defines, or warns when an
/// explicitly selected type is missing.
auto selected_types(ObservableSelection const& selection,
                    Captions const& captions, std::string_view version,
                    location self, diagnostic_handler& dh)
  -> Option<std::vector<int64_t>> {
  if (selection.mode == ObservableSelection::Mode::defaults) {
    auto result = std::vector<int64_t>{};
    for (auto id : selection.types) {
      if (captions.contains(id)) {
        result.push_back(id);
      }
    }
    return result;
  }
  for (auto id : selection.types) {
    if (not captions.contains(id)) {
      auto selector = std::ranges::find(
        selectors, id, &std::pair<std::string_view, int64_t>::second);
      diagnostic::warning("skipping observable generation: type `{}` is "
                          "unavailable in OCSF {}",
                          selector->first, version)
        .primary(self)
        .emit(dh);
      return None{};
    }
  }
  return selection.types;
}

} // namespace

auto append_ocsf_observables(Array<Record> input,
                             std::span<ObservableGroup const> groups,
                             ObservableSelection const& selection,
                             location self, diagnostic_handler& dh)
  -> Array<Record> {
  auto const length = input.length();
  auto old = input.field("observables");
  auto existing = ExistingObservables{old, length};
  auto output = ObservableColumns{};
  // The generated entries of each changed row, as a range of `output`.
  auto generated = std::vector<storage::Span>(length, storage::Span{0, 0});
  auto changed = storage::BitMap::Mutable{length};
  auto paths = ObservablePaths{};
  auto warned_observables = false;
  for (auto const& group : groups) {
    auto captions = observable_captions(*group.schema, self, dh);
    if (not captions) {
      continue;
    }
    auto types = selected_types(selection, *captions, group.version, self, dh);
    if (not types) {
      continue;
    }
    auto extractor
      = Extractor{input, *group.rows, *group.schema, *types, *captions,
                  paths, output,      self,          dh};
    for (auto row : storage::true_bits(*group.rows)) {
      paths.clear();
      auto state = existing.collect(row, paths);
      if (state == ExistingObservables::RowState::unsupported) {
        if (not warned_observables) {
          diagnostic::warning(
            "leaving observables unchanged: expected a list of records or "
            "null")
            .primary(self)
            .emit(dh);
          warned_observables = true;
        }
        continue;
      }
      auto begin = output.length();
      extractor.extract(row);
      auto end = output.length();
      if (begin == end and state == ExistingObservables::RowState::unchanged) {
        continue;
      }
      generated[row] = {begin, end};
      changed.set(row, true);
    }
  }
  auto selected = std::move(changed).finish();
  if (not selected.any()) {
    return input;
  }
  auto entries = std::move(output).finish();
  auto spans = storage::DataOwner<storage::Span[]>::Builder{};
  auto lists = Option<Array<List>>{};
  auto present = storage::BitMap{};
  if (not existing.has_lists()) {
    // Without existing entries, the generated ones are the lists.
    for (auto const& span : generated) {
      spans.emplace_back(span);
    }
    lists.emplace(spans.finish(), std::move(entries));
    present = selected;
  } else {
    // Gather the retained and generated entries of every row from one source
    // that holds the existing entries followed by the generated ones.
    auto const offset = existing.values().length();
    auto chunks = std::array{
      MaskedArray<Array<Data>>{existing.values(),
                               storage::BitMap{offset, true}},
      MaskedArray<Array<Data>>{entries,
                               storage::BitMap{entries.length(), true}},
    };
    auto source = concatenate(chunks);
    auto ranges = std::vector<storage::Span>{};
    auto total = storage::Index{0};
    auto add = [&](storage::Span range) {
      if (range.begin == range.end) {
        return;
      }
      total += range.end - range.begin;
      if (not ranges.empty() and ranges.back().end == range.begin) {
        ranges.back().end = range.end;
      } else {
        ranges.push_back(range);
      }
    };
    auto const& list_rows = existing.list_rows();
    for (auto row = storage::Index{0}; row < length; ++row) {
      auto begin = total;
      if (list_rows.get(row)) {
        existing.for_each_retained(row, add);
      }
      add({generated[row].begin + offset, generated[row].end + offset});
      spans.emplace_back(storage::Span{begin, total});
    }
    lists.emplace(spans.finish(), concatenate_ranges(source, ranges));
    present = list_rows | selected;
  }
  auto replacement = Array<Data>{std::move(*lists)};
  if (old) {
    // The replacement covers every existing list, so only the remaining
    // nulls and unsupported values are merged.
    replacement = with_merged(*old, {std::move(replacement), present});
  }
  auto field_present = old ? old->present | selected : std::move(selected);
  return std::move(input).with_field_overwrite(
    "observables", {std::move(replacement), std::move(field_present)});
}

} // namespace tenzir::ocsf
