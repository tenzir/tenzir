#include "tenzir/nova/record_array_builder.hpp"

#include "tenzir/detail/assert.hpp"
#include "tenzir/nova/data_array_builder.hpp"
#include "tenzir/nova/masked_array_builder.hpp"
#include "tenzir/nova/shape_table.hpp"

#include <string>
#include <string_view>
#include <utility>

namespace tenzir::nova {

struct ArrayBuilder<Record>::Storage {
  struct Field {
    MaskedArrayBuilder<ArrayBuilder<Data>> builder;
    /// The ID of the row that the field last joined. A field can be in the
    /// open row without a value, so the builder's size alone does not tell
    /// whether the open row already lists it.
    uint64_t row_id = 0;
  };

  struct CachedField {
    std::string_view name;
    storage::Index index;
  };

  storage::DataOwner<storage::Index[]>::Builder shape_index_builder;
  ShapeTable shape_table;
  Array<Record>::Names names;
  /// Field names by index, viewing the keys of `names`.
  storage::Vector<std::string_view> field_names;
  /// The first `row_size` entries are the current row's distinct fields in
  /// order. The suffix predicts the next fields from the previous row. Keep
  /// predicting even after a mismatch: only a few fields may have changed.
  /// Names view the stable keys of the node-based `names` map.
  storage::Vector<CachedField> row;
  size_t row_size = 0;
  ShapeTable::ShapeId shape = -1;
  /// Field builders are padded lazily: a field only catches up to the number
  /// of finished rows right before it receives a value, and every field
  /// catches up in `finish()`. Rows without a given field therefore cost
  /// nothing per field until that field is next written, when the absent rows
  /// are appended in bulk.
  storage::Vector<Field> fields;
  /// The ID of the open row. IDs increase with every opened row and are never
  /// reused, unlike row indices after `take_last`.
  uint64_t row_id = 0;
  /// The fields that the open row reserved. Those that the row does not write
  /// become null when it is finished.
  storage::Vector<storage::Index> reserved_fields;
  bool row_open = false;
};

ArrayBuilder<Record>::RecordBuilder::RecordBuilder(ArrayBuilder* parent)
  : parent_{parent} {
}

ArrayBuilder<Record>::ArrayBuilder() : storage_{std::make_unique<Storage>()} {
}
ArrayBuilder<Record>::ArrayBuilder(ArrayBuilder&&) noexcept = default;
auto ArrayBuilder<Record>::operator=(ArrayBuilder&&) noexcept
  -> ArrayBuilder& = default;
ArrayBuilder<Record>::~ArrayBuilder() = default;

auto ArrayBuilder<Record>::record() -> RecordBuilder {
  finish_last_row();
  storage_->row_open = true;
  ++storage_->row_id;
  return RecordBuilder{this};
}

auto ArrayBuilder<Record>::RecordBuilder::field(std::string_view name)
  -> FieldBuilder {
  auto previous = Option<Data>{};
  return take_field(name, previous);
}

auto ArrayBuilder<Record>::RecordBuilder::reserve_field(std::string_view name)
  -> void {
  auto& storage = *parent_->storage_;
  // The value is written when the row is finished, and only if the row did not
  // write one by then. See `finish_last_row`.
  storage.reserved_fields.push_back(join_row(name));
}

auto ArrayBuilder<Record>::RecordBuilder::take_field(std::string_view name,
                                                     Option<Data>& previous)
  -> FieldBuilder {
  previous = None{};
  auto& storage = *parent_->storage_;
  const auto field_index = join_row(name);
  auto& builder = storage.fields[static_cast<std::size_t>(field_index)].builder;
  const auto finished_rows = storage.shape_index_builder.size();
  if (builder.size() > finished_rows) {
    previous = builder.take_last();
    return FieldBuilder{&builder};
  }
  if (const auto missing = finished_rows - builder.size(); missing > 0) {
    builder.skip_n(missing);
  }
  return FieldBuilder{&builder};
}

auto ArrayBuilder<Record>::RecordBuilder::join_row(std::string_view name)
  -> storage::Index {
  auto& storage = *parent_->storage_;
  auto const position = storage.row_size;
  auto const predicted
    = position < storage.row.size() and storage.row[position].name == name;
  auto field = Storage::CachedField{};
  if (predicted) {
    field = storage.row[position];
  } else if (auto const it = storage.names.find(name);
             it != storage.names.end()) {
    field = {it->first, static_cast<storage::Index>(it->second)};
  } else {
    // Only a genuinely new field pays for the owning key string.
    const auto [inserted, did_insert] = storage.names.try_emplace(
      storage::String<>{name}, storage.fields.size());
    TENZIR_ASSERT(did_insert);
    field = {inserted->first, static_cast<storage::Index>(inserted->second)};
    storage.fields.emplace_back();
    storage.field_names.push_back(field.name);
  }
  // After a reorder even a predicted field may be a duplicate.
  auto& row_id = storage.fields[static_cast<std::size_t>(field.index)].row_id;
  if (row_id == storage.row_id) {
    return field.index;
  }
  row_id = storage.row_id;
  if (not predicted) {
    storage.shape = -1;
    if (position == storage.row.size()) {
      storage.row.push_back(field);
    } else {
      storage.row[position] = field;
    }
  }
  ++storage.row_size;
  return field.index;
}

auto ArrayBuilder<Record>::RecordBuilder::open_record_field(
  std::string_view name) -> Option<RecordBuilder> {
  auto& storage = *parent_->storage_;
  const auto it = storage.names.find(name);
  if (it == storage.names.end()) {
    return None{};
  }
  auto& builder = storage.fields[it->second].builder;
  if (builder.size() <= storage.shape_index_builder.size()) {
    return None{};
  }
  return builder.last_value().open_record();
}

auto ArrayBuilder<Record>::RecordBuilder::open_list_record_field(
  std::string_view name) -> Option<RecordBuilder> {
  auto& storage = *parent_->storage_;
  const auto it = storage.names.find(name);
  if (it == storage.names.end()) {
    return None{};
  }
  auto& builder = storage.fields[it->second].builder;
  if (builder.size() <= storage.shape_index_builder.size()) {
    return None{};
  }
  return builder.last_value().open_list_record();
}

auto ArrayBuilder<Record>::reopen() -> Option<RecordBuilder> {
  if (not storage_->row_open) {
    return None{};
  }
  return RecordBuilder{this};
}

auto ArrayBuilder<Record>::finish_last_row() -> void {
  auto& storage = *storage_;
  if (not storage.row_open) {
    return;
  }
  // Reserved fields that the row did not write hold an explicit null, which
  // consumers treat differently from a field without a value. Writing the null
  // only now keeps the row's own writes from replacing it.
  const auto rows = storage.shape_index_builder.size();
  for (const auto index : storage.reserved_fields) {
    auto& builder = storage.fields[static_cast<std::size_t>(index)].builder;
    if (builder.size() > rows) {
      continue;
    }
    if (const auto missing = rows - builder.size(); missing > 0) {
      builder.skip_n(missing);
    }
    builder.value().null();
  }
  storage.reserved_fields.clear();
  if (storage.row_size < storage.row.size()) {
    // The row ended before the predicted suffix.
    storage.row.resize(storage.row_size);
    storage.shape = -1;
  }
  if (storage.shape < 0) {
    storage.shape = ShapeTable::empty_shape;
    for (auto const& field : storage.row) {
      storage.shape
        = storage.shape_table.with_field(storage.shape, field.index);
    }
  }
  storage.shape_index_builder.emplace_back(storage.shape);
  storage.row_size = 0;
  storage.row_open = false;
}

auto ArrayBuilder<Record>::skip() -> void {
  finish_last_row();
  storage_->shape_index_builder.emplace_back(-1);
}

auto ArrayBuilder<Record>::skip_n(storage::Index count) -> void {
  finish_last_row();
  storage_->shape_index_builder.append_n(count, -1);
}

auto ArrayBuilder<Record>::pop_skipped(storage::Index count) -> void {
  TENZIR_ASSERT(not storage_->row_open);
  auto& shapes = storage_->shape_index_builder;
  TENZIR_ASSERT_LEQ(count, shapes.size());
  shapes.truncate(shapes.size() - count);
  pop_padded_fields();
}

auto ArrayBuilder<Record>::pop_padded_fields() -> void {
  // Fields are padded lazily, so give back the rows that they cover.
  const auto rows = storage_->shape_index_builder.size();
  for (auto& field : storage_->fields) {
    if (field.builder.size() > rows) {
      field.builder.pop_absent(field.builder.size() - rows);
    }
  }
}

auto ArrayBuilder<Record>::length() const -> storage::Index {
  return storage_->shape_index_builder.size() + (storage_->row_open ? 1 : 0);
}

auto ArrayBuilder<Record>::take_last() -> Data {
  finish_last_row();
  auto& storage = *storage_;
  TENZIR_ASSERT_GT(storage.shape_index_builder.size(), 0);
  const auto shape = storage.shape_index_builder.back();
  TENZIR_ASSERT_LEQ(0, shape);
  storage.shape_index_builder.pop_back();
  const auto rows = storage.shape_index_builder.size();
  auto result = Record{};
  for (const auto field : storage.shape_table.fields(shape)) {
    const auto index = static_cast<std::size_t>(field);
    auto& builder = storage.fields[index].builder;
    // A requested field that never received a value has no entry for the
    // removed row and reads as null, like in `finish()`.
    result.emplace(std::string{storage.field_names[index]},
                   builder.size() > rows ? builder.take_last() : Data{Null{}});
  }
  pop_padded_fields();
  // The row cache described the removed row.
  storage.shape = -1;
  storage.row.clear();
  return Data{std::move(result)};
}

auto ArrayBuilder<Record>::finish() -> Array<Record> {
  finish_last_row();
  const auto rows = storage_->shape_index_builder.size();
  auto arrays = Array<Record>::MaskedArrays{};
  arrays.reserve(storage_->fields.size());
  for (auto& field : storage_->fields) {
    auto& builder = field.builder;
    TENZIR_ASSERT_LEQ(builder.size(), rows);
    if (const auto missing = rows - builder.size(); missing > 0) {
      builder.skip_n(missing);
    }
    TENZIR_ASSERT_EQ(builder.size(), rows);
    arrays.push_back(builder.finish());
  }
  TENZIR_ASSERT_EQ(storage_->shape_index_builder.size(), rows);
  return Array<Record>{storage::SparseStorage<storage::Index>{
                         storage_->shape_index_builder.finish()},
                       std::move(storage_->shape_table),
                       std::move(storage_->names), std::move(arrays)};
}

} // namespace tenzir::nova
