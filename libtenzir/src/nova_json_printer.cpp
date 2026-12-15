//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/nova_json_printer.hpp"

#include "tenzir/box.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/detail/function.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/si_literals.hpp"

#include <vector>

namespace tenzir::nova {

using namespace si_literals;

/// Resolve columns and escape keys once per batch. Only prepare fields we
/// encounter: the storage may also contain dropped or entirely masked fields.
class json_printer::RecordWriter {
  using Index = storage::Index;
  using RecordData = storage::RecordStorage::Storage;
  using Writer = detail::unique_function<void(Index)>;

  struct Field {
    // Keep these members flat to avoid padding before the aligned writer.
    // The escaped key marks prepared record fields. List elements have no key.
    std::string prefix;
    Option<storage::BitMap const&> nulls;
    Writer write;

    auto is_null(Index row) const -> bool {
      return not write or (nulls and nulls->get(row));
    }
  };

public:
  explicit RecordWriter(json_printer& printer)
    : printer_{printer}, keys_{printer.options_} {
  }

  auto prepare(RecordData const& record) -> Writer {
    // Bound both the plan and the columns we examine, even when several
    // fields share a nested record tree that we decide not to prepare.
    if (record.arrays.size() > fields_left_) {
      return {};
    }
    fields_left_ -= record.arrays.size();
    if (not worth_preparing(record)) {
      return {};
    }
    return [this, &record, fields = std::vector<Field>(record.arrays.size())](
             Index row) mutable {
      auto& out = printer_.builder_;
      out.append('{');
      auto first = true;
      auto const shape = record.shape_indices.get(row);
      for (auto index : record.shape_table.fields(shape)) {
        auto const i = static_cast<size_t>(index);
        auto& field = fields[i];
        auto const& column = record.arrays[i];
        if (field.prefix.empty()) {
          prepare_field(field, record.names_by_index[i], column.data);
        }
        // A missing value in a field that belongs to the shape reads as null.
        auto const null = not column.present.get(row) or field.is_null(row);
        if (null and printer_.options_.omit_null_fields) {
          continue;
        }
        out.append_raw(std::string_view{field.prefix}.substr(first ? 1 : 0));
        first = false;
        if (null) {
          out.append_null();
        } else {
          field.write(row);
        }
      }
      out.append('}');
    };
  }

private:
  static auto worth_preparing(RecordData const& record) -> bool {
    // Preparing a key and its writer paid off at four uses in optimized
    // builds without expensive assertions. Estimate the average from cached
    // presence counts, which include masked rows but need no scan of values.
    auto fields = record.arrays.size();
    auto uses = size_t{0};
    for (auto const& column : record.arrays) {
      auto const count = column.present.true_count();
      if (count == 0) {
        --fields;
      }
      uses += static_cast<size_t>(count);
      if (uses >= 4 * fields) {
        return true;
      }
    }
    return fields == 0;
  }

  auto prepare_field(Field& field, std::string_view name,
                     Array<Data> const& data) -> void {
    keys_.builder_.clear();
    keys_.builder_.append(',');
    keys_.escape_and_append(name);
    keys_.builder_.append(':');
    auto const bytes = keys_.bytes();
    field.prefix.assign(reinterpret_cast<char const*>(bytes.data()),
                        bytes.size());
    prepare_column(field, data);
  }

  auto prepare_column(Field& result, Array<Data> const& data) -> void {
    if (is<Array<Null>>(data)) {
      return;
    }
    // Record fields and list elements use the same nullable columns.
    if (auto const* mixed = try_as<UnionArray>(data)) {
      auto const& alternatives = mixed->fields();
      for (auto const& alt : alternatives) {
        if (is<Array<Null>>(alt.data)) {
          result.nulls = alt.present;
          if (alternatives.size() == 2) {
            auto const other = &alt == &alternatives[0] ? 1 : 0;
            result.write = prepare_values(alternatives[other].data);
            return;
          }
          break;
        }
      }
    }
    result.write = prepare_values(data);
  }

  auto prepare_list(storage::ListStorage const& list) -> Writer {
    if (fields_left_ == 0 or printer_.options_.stringify_heterogeneous_lists) {
      return {};
    }
    // Charge a slot even for lists of lists.
    --fields_left_;
    auto const skip_nulls = printer_.options_.omit_null_fields
                            or printer_.options_.omit_nulls_in_lists;
    // The input owns the spans and values, not the temporary logical array.
    return [this, &spans = list.spans(), &values = list.values(), skip_nulls,
            elements = Option<Field>{}](Index row) mutable {
      auto& out = printer_.builder_;
      auto const [begin, end] = spans[row];
      if (begin == end) {
        out.append_raw("[]");
        return;
      }
      if (not elements) {
        prepare_column(elements.emplace(), values);
      }
      out.append('[');
      auto first = true;
      for (auto i = begin; i < end; ++i) {
        auto const null = elements->is_null(i);
        if (null and skip_nulls) {
          continue;
        }
        if (not first) {
          out.append(',');
        }
        first = false;
        if (null) {
          out.append_null();
        } else {
          elements->write(i);
        }
      }
      out.append(']');
    };
  }

  // The input owns both plain columns and the alternatives of a union.
  auto prepare_values(auto const& values) -> Writer {
    return match(values, [&](auto const& column) -> Writer {
      using Column = std::remove_cvref_t<decltype(column)>;
      if constexpr (std::same_as<Column, Array<Record>>) {
        if (auto* primary = try_as<storage::RecordStorage>(column.storage())) {
          if (auto write = prepare(**primary)) {
            return write;
          }
        }
      } else if constexpr (std::same_as<Column, Array<List>>) {
        if (auto* primary = try_as<storage::ListStorage>(column.storage())) {
          if (auto write = prepare_list(*primary)) {
            return write;
          }
        }
      } else if constexpr (std::same_as<Column, Array<Int>>
                           or std::same_as<Column, Array<UInt>>
                           or std::same_as<Column, Array<Bool>>
                           or std::same_as<Column, Array<String>>) {
        // Matching an erased array produces a temporary logical array. Keep
        // its physical storage by value, not a reference into that temporary.
        return match(column.storage(), [this](auto const& storage) -> Writer {
          return [this, storage](Index row) {
            if constexpr (std::same_as<Column, Array<String>>) {
              printer_.escape_and_append(storage.get(row));
            } else {
              using Value = typename Column::ViewType;
              printer_.builder_.append(static_cast<Value>(storage.get(row)));
            }
          };
        });
      }
      // Keep the row printer for other layouts, mixed values and scalars.
      return [this, &values](Index row) {
        printer_.print_row(values.get(row));
      };
    });
  }

  json_printer& printer_;
  json_printer keys_;
  size_t fields_left_ = 1_Ki;
};

auto json_printer::try_print_lines(Events const& input,
                                   json_printer_options const& options)
  -> chunk_ptr {
  // Preparing a column costs several row visits. Skip it on small batches.
  if (input.active_count() < 8 or not options.oneline or options.tql
      or options.omit_empty_records or options.omit_empty_lists
      or options.trailing_commas.value_or(false) or is_styled(options.style)) {
    return {};
  }
  auto const* records = try_as<storage::RecordStorage>(input.data.storage());
  if (not records) {
    return {};
  }
  auto printer = json_printer{options};
  auto writer = RecordWriter{printer};
  auto write = writer.prepare(**records);
  if (not write) {
    return {};
  }
  storage::for_each_true(input.mask, [&](auto row) {
    write(row);
    printer.builder_.append('\n');
  });
  // Take the view only after moving the builder to its final address.
  auto owner
    = Box<simdjson::builder::string_builder>{std::move(printer.builder_)};
  auto const view = owner->view();
  TENZIR_ASSERT(not view.error());
  auto const bytes = view.value_unsafe();
  return chunk::make(
    bytes.data(), bytes.size(), [owner = std::move(owner)]() noexcept {},
    chunk_metadata{.content_type = "application/x-ndjson"});
}

} // namespace tenzir::nova
