//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/nova/estimate.hpp"

#include "tenzir/detail/assert.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/shape_table.hpp"
#include "tenzir/nova/structured_storage.hpp"
#include "tenzir/nova/type_system.hpp"
#include "tenzir/option.hpp"
#include "tenzir/variant_traits.hpp"

#include <concepts>
#include <cstddef>
#include <type_traits>
#include <utility>
#include <vector>

namespace tenzir::nova {

namespace {

// -- size model ---------------------------------------------------------------

/// The size of one value of a fixed-width type. The widths define the size
/// model, so they are spelled out instead of taken from a representation.
template <fundamental_type Tag>
struct FixedWidth;

template <>
struct FixedWidth<Null> : std::integral_constant<uint64_t, 0> {};

template <>
struct FixedWidth<Bool> : std::integral_constant<uint64_t, 1> {};

template <>
struct FixedWidth<Int> : std::integral_constant<uint64_t, 8> {};

template <>
struct FixedWidth<UInt> : std::integral_constant<uint64_t, 8> {};

template <>
struct FixedWidth<Float> : std::integral_constant<uint64_t, 8> {};

template <>
struct FixedWidth<Ip> : std::integral_constant<uint64_t, 16> {};

template <>
struct FixedWidth<Subnet> : std::integral_constant<uint64_t, 17> {};

template <>
struct FixedWidth<Time> : std::integral_constant<uint64_t, 8> {};

template <>
struct FixedWidth<Duration> : std::integral_constant<uint64_t, 8> {};

/// The types whose values count their length in bytes.
template <class Tag>
concept SizedByLength = std::same_as<Tag, String> or std::same_as<Tag, Blob>
                        or std::same_as<Tag, Secret>;

template <class Tag>
concept HasFixedWidth = requires { FixedWidth<Tag>::value; };

template <class Tag>
struct HasOneSizeRule
  : std::bool_constant<(SizedByLength<Tag> != HasFixedWidth<Tag>)> {};

static_assert(fundamental_type_list::all_of<HasOneSizeRule>,
              "every fundamental type needs a width or a length rule");

auto byte_length(String const& value) -> uint64_t {
  return static_cast<uint64_t>(value.size());
}

auto byte_length(Blob const& value) -> uint64_t {
  return static_cast<uint64_t>(value.size());
}

auto byte_length(Secret const& value) -> uint64_t {
  return static_cast<uint64_t>(value.data.size());
}

auto row_count(storage::BitMap const& rows) -> uint64_t {
  return static_cast<uint64_t>(rows.true_count());
}

// -- owning values ------------------------------------------------------------

auto value_size(Data const& value) -> uint64_t;

auto list_size(List const& values) -> uint64_t {
  auto result = uint64_t{0};
  for (auto const& value : values) {
    result += value_size(value);
  }
  return result;
}

auto record_size(Record const& fields) -> uint64_t {
  auto result = uint64_t{0};
  for (auto const& [_, value] : fields) {
    result += value_size(value);
  }
  return result;
}

auto value_size(Data const& value) -> uint64_t {
  return match(value, []<class T>(T const& x) -> uint64_t {
    if constexpr (std::same_as<T, List>) {
      return list_size(x);
    } else if constexpr (std::same_as<T, Record>) {
      return record_size(x);
    } else if constexpr (SizedByLength<T>) {
      return byte_length(x);
    } else {
      return FixedWidth<T>::value;
    }
  });
}

// -- single rows --------------------------------------------------------------

// Sizing row by row dispatches on the type of every value. It backs the cases
// that the column-wise sums below cannot handle.

auto size_at(Array<Data> const& values, storage::Index row) -> uint64_t;
auto size_at(Array<Record> const& array, storage::Index row) -> uint64_t;
auto size_at(Array<List> const& array, storage::Index row) -> uint64_t;
auto size_at(UnionArray const& array, storage::Index row) -> uint64_t;

template <fundamental_type Tag>
auto size_at(Array<Tag> const& array, storage::Index row) -> uint64_t {
  if constexpr (SizedByLength<Tag>) {
    return static_cast<uint64_t>((*array.get(row)).size());
  } else {
    TENZIR_UNUSED(array, row);
    return FixedWidth<Tag>::value;
  }
}

auto record_size_at(storage::RecordStorage::Storage const& source,
                    storage::Index row) -> uint64_t {
  auto const shape = source.shape_indices.get(row);
  if (shape < 0) {
    return 0;
  }
  auto result = uint64_t{0};
  for (auto const field : source.shape_table.fields(shape)) {
    auto const& column = source.arrays[static_cast<std::size_t>(field)];
    if (column.present.get(row)) {
      result += size_at(column.data, row);
    }
  }
  return result;
}

auto size_at(Array<Record> const& array, storage::Index row) -> uint64_t {
  return match(
    array.storage(),
    [&](storage::RecordStorage const& physical) -> uint64_t {
      return record_size_at(*physical, row);
    },
    [](storage::ConstantStorage<Record, RowView<Record>> const& physical)
      -> uint64_t {
      return record_size(physical.value());
    });
}

auto size_at(Array<List> const& array, storage::Index row) -> uint64_t {
  return match(
    array.storage(),
    [&](storage::ListStorage const& physical) -> uint64_t {
      auto const span = physical.spans()[row];
      auto const& values = physical.values();
      auto result = uint64_t{0};
      for (auto element = span.begin; element < span.end; ++element) {
        result += size_at(values, element);
      }
      return result;
    },
    [](storage::ConstantStorage<List, RowView<List>> const& physical)
      -> uint64_t {
      return list_size(physical.value());
    });
}

auto size_at(UnionArray const& array, storage::Index row) -> uint64_t {
  auto result = uint64_t{0};
  for (auto const& alternative : array.fields()) {
    if (not alternative.present.get(row)) {
      continue;
    }
    result += match(alternative.data,
                    [&]<data_type Tag>(Array<Tag> const& values) -> uint64_t {
                      return size_at(values, row);
                    });
  }
  return result;
}

auto size_at(Array<Data> const& values, storage::Index row) -> uint64_t {
  return match(values, [&](auto const& array) -> uint64_t {
    return size_at(array, row);
  });
}

// -- whole columns ------------------------------------------------------------

auto sum_sizes(Array<Data> const& values, storage::BitMap const& rows)
  -> uint64_t;
auto sum_sizes(Array<Record> const& array, storage::BitMap const& rows)
  -> uint64_t;
auto sum_sizes(Array<List> const& array, storage::BitMap const& rows)
  -> uint64_t;
auto sum_sizes(UnionArray const& array, storage::BitMap const& rows)
  -> uint64_t;

template <fundamental_type Tag>
auto sum_sizes(Array<Tag> const& array, storage::BitMap const& rows)
  -> uint64_t {
  if constexpr (SizedByLength<Tag>) {
    return match(array.storage(), [&](auto const& physical) -> uint64_t {
      if constexpr (requires { physical.value(); }) {
        return byte_length(physical.value()) * row_count(rows);
      } else {
        // Only the span of a row tells its length. The byte buffer does not,
        // because rows can share bytes and leave others unused.
        auto result = uint64_t{0};
        storage::for_each_true(rows, [&](storage::Index row) {
          auto const range = physical.span(row);
          result += static_cast<uint64_t>(range.end - range.begin);
        });
        return result;
      }
    });
  } else {
    TENZIR_UNUSED(array);
    return FixedWidth<Tag>::value * row_count(rows);
  }
}

/// Sums the rows of `values` that both `rows` and `present` select.
template <class Values>
auto sum_present(Values const& values, storage::BitMap const& rows,
                 storage::BitMap const& present) -> uint64_t {
  TENZIR_ASSERT_EQ(rows.length(), present.length());
  // An all-true mask leaves the other one as it is, which covers fully active
  // batches and fields that every row has without building an intersection.
  if (present.as_constant() == true) {
    return sum_sizes(values, rows);
  }
  if (rows.as_constant() == true) {
    return sum_sizes(values, present);
  }
  return sum_sizes(values, rows & present);
}

/// Sums the fields of `shape` over `rows`, which must all have that shape.
auto sum_shape(storage::RecordStorage::Storage const& source,
               ShapeTable::ShapeId shape, storage::BitMap const& rows)
  -> uint64_t {
  auto result = uint64_t{0};
  for (auto const field : source.shape_table.fields(shape)) {
    auto const& column = source.arrays[static_cast<std::size_t>(field)];
    result += sum_present(column.data, rows, column.present);
  }
  return result;
}

/// The number of distinct shapes up to which rows are grouped by shape. Every
/// group takes a bitmap over all rows, so this bounds the scratch memory.
constexpr auto max_grouped_shapes = std::size_t{64};

auto sum_records(storage::RecordStorage::Storage const& source,
                 storage::BitMap const& rows) -> uint64_t {
  TENZIR_ASSERT_EQ(rows.length(), source.shape_indices.length());
  auto const* shapes = source.shape_indices.data();
  // A field counts for a row only if the shape of the row lists it. One scan
  // over the shapes settles the common case, where all rows share a shape and
  // its fields can be summed as whole columns.
  constexpr auto unseen = ShapeTable::ShapeId{-2};
  auto first = unseen;
  auto uniform = true;
  storage::for_each_true(rows, [&](storage::Index row) {
    auto const shape = shapes[row];
    if (first == unseen) {
      first = shape;
    }
    uniform = uniform and shape == first;
  });
  if (uniform) {
    // A negative shape means that no row is selected or that all are absent.
    return first < 0 ? uint64_t{0} : sum_shape(source, first, rows);
  }
  // Otherwise, group the rows by shape and sum every group the same way.
  auto groups
    = std::vector<Option<storage::BitMap::Mutable>>(source.shape_table.size());
  auto group_count = std::size_t{0};
  for (auto const row : storage::true_bits(rows)) {
    auto const shape = shapes[row];
    if (shape < 0) {
      continue;
    }
    auto& group = groups[static_cast<std::size_t>(shape)];
    if (not group) {
      if (group_count == max_grouped_shapes) {
        // Too many shapes to group them, so size the rows one by one.
        auto result = uint64_t{0};
        storage::for_each_true(rows, [&](storage::Index selected) {
          result += record_size_at(source, selected);
        });
        return result;
      }
      group.emplace(rows.length());
      ++group_count;
    }
    group->set(row, true);
  }
  auto result = uint64_t{0};
  for (auto shape = std::size_t{0}; shape < groups.size(); ++shape) {
    auto& group = groups[shape];
    if (not group) {
      continue;
    }
    auto const members = std::move(*group).finish();
    result
      += sum_shape(source, static_cast<ShapeTable::ShapeId>(shape), members);
  }
  return result;
}

auto sum_sizes(Array<Record> const& array, storage::BitMap const& rows)
  -> uint64_t {
  return match(
    array.storage(),
    [&](storage::RecordStorage const& physical) -> uint64_t {
      return sum_records(*physical, rows);
    },
    [&](storage::ConstantStorage<Record, RowView<Record>> const& physical)
      -> uint64_t {
      return record_size(physical.value()) * row_count(rows);
    });
}

auto sum_lists(storage::ListStorage const& lists, storage::BitMap const& rows)
  -> uint64_t {
  TENZIR_ASSERT_EQ(rows.length(), lists.length());
  if (not rows.any()) {
    return 0;
  }
  auto const& spans = lists.spans();
  auto const& values = lists.values();
  // Mark the elements that the selected rows refer to, and count how often
  // they do. Rows need not refer to all elements, nor to distinct ones.
  auto marked = storage::BitMap::Mutable{values.length()};
  auto references = uint64_t{0};
  storage::for_each_true(rows, [&](storage::Index row) {
    auto const span = spans[row];
    marked.set_range(span.begin, span.end, true);
    references += static_cast<uint64_t>(span.end - span.begin);
  });
  auto const elements = std::move(marked).finish();
  if (references == row_count(elements)) {
    // No two rows share an element, so every marked element counts once.
    return sum_sizes(values, elements);
  }
  // Rows share elements, as the rows of a broadcast list do. With a prefix sum
  // over the element sizes, an element counts once per row that refers to it.
  auto prefix
    = std::vector<uint64_t>(static_cast<std::size_t>(values.length()) + 1);
  match(values, [&](auto const& array) -> void {
    storage::for_each_true(elements, [&](storage::Index element) {
      prefix[static_cast<std::size_t>(element) + 1] = size_at(array, element);
    });
  });
  for (auto i = std::size_t{1}; i < prefix.size(); ++i) {
    prefix[i] += prefix[i - 1];
  }
  auto result = uint64_t{0};
  storage::for_each_true(rows, [&](storage::Index row) {
    auto const span = spans[row];
    result += prefix[static_cast<std::size_t>(span.end)]
              - prefix[static_cast<std::size_t>(span.begin)];
  });
  return result;
}

auto sum_sizes(Array<List> const& array, storage::BitMap const& rows)
  -> uint64_t {
  return match(
    array.storage(),
    [&](storage::ListStorage const& physical) -> uint64_t {
      return sum_lists(physical, rows);
    },
    [&](storage::ConstantStorage<List, RowView<List>> const& physical)
      -> uint64_t {
      return list_size(physical.value()) * row_count(rows);
    });
}

auto sum_sizes(UnionArray const& array, storage::BitMap const& rows)
  -> uint64_t {
  auto result = uint64_t{0};
  for (auto const& alternative : array.fields()) {
    result += match(alternative.data,
                    [&]<data_type Tag>(Array<Tag> const& values) -> uint64_t {
                      return sum_present(values, rows, alternative.present);
                    });
  }
  return result;
}

auto sum_sizes(Array<Data> const& values, storage::BitMap const& rows)
  -> uint64_t {
  if (not rows.any()) {
    return 0;
  }
  return match(values, [&](auto const& array) -> uint64_t {
    return sum_sizes(array, rows);
  });
}

} // namespace

auto estimate_bytes(Events const& events) -> uint64_t {
  TENZIR_ASSERT_EQ(events.mask.length(), events.length());
  return sum_sizes(events.data, events.mask);
}

auto estimate_bytes(Array<Data> const& values, storage::BitMap const& rows)
  -> uint64_t {
  TENZIR_ASSERT_EQ(rows.length(), values.length());
  return sum_sizes(values, rows);
}

} // namespace tenzir::nova
