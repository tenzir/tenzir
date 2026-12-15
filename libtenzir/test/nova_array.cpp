//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/allocator.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/hash/hash.hpp"
#include "tenzir/import_conversion.hpp"
#include "tenzir/import_routing.hpp"
#include "tenzir/location.hpp"
#include "tenzir/nova/array.hpp"
#include "tenzir/nova/array_builder.hpp"
#include "tenzir/nova/array_merge.hpp"
#include "tenzir/nova/arrow_export.hpp"
#include "tenzir/nova/arrow_metadata.hpp"
#include "tenzir/nova/bitmap.hpp"
#include "tenzir/nova/bitz.hpp"
#include "tenzir/nova/drop_null_fields.hpp"
#include "tenzir/nova/eval_util.hpp"
#include "tenzir/nova/materialize.hpp"
#include "tenzir/nova/schema_discovery.hpp"
#include "tenzir/nova/shape_table.hpp"
#include "tenzir/nova/storage.hpp"
#include "tenzir/nova/stringify.hpp"
#include "tenzir/nova/type_system.hpp"
#include "tenzir/series.hpp"
#include "tenzir/test/test.hpp"

#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <arrow/util/utf8.h>
#include <caf/binary_serializer.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

using namespace tenzir::nova;

TEST("byte storage rejects oversized writes before accessing their bytes") {
  // A synthetic view exercises the size guard without a multi-gigabyte
  // allocation. Its iterators must only be accessed for the real payload.
  struct SizedView {
    std::string_view bytes;
    size_t reported_size;

    auto size() const -> size_t {
      return reported_size;
    }
    auto begin() const -> char const* {
      REQUIRE_EQUAL(reported_size, bytes.size());
      return bytes.begin();
    }
    auto end() const -> char const* {
      REQUIRE_EQUAL(reported_size, bytes.size());
      return bytes.end();
    }
  };
  auto storage = storage::DenseOffsetBytesStorage<char, SizedView>::Mutable{2};
  auto const max
    = static_cast<size_t>(std::numeric_limits<storage::Index>::max());
  CHECK(not storage.set(0, SizedView{"", max + 1}));
  CHECK(storage.set(0, SizedView{"a", 1}));
  CHECK(not storage.set(0, SizedView{"", max}));
  CHECK(storage.set(1, SizedView{"bc", 2}));
  auto result = std::move(storage).finish();
  CHECK_EQUAL(result.data().length(), 3);
  CHECK_EQUAL(std::string_view(result.data().begin(), 3), "abc");
  CHECK_EQUAL(result.span(0).begin, 0);
  CHECK_EQUAL(result.span(0).end, 1);
  CHECK_EQUAL(result.span(1).begin, 1);
  CHECK_EQUAL(result.span(1).end, 3);
}

namespace {

/// Builds an array for `Tag` from `values` via `.data(v)` and checks that
/// every row reads back its original value at its true index. `.none()` rows
/// are deliberately not covered here: `.none()` produces an intentionally
/// invalid entry, and reading it back via `.get()` is expected to fail an
/// assertion rather than yield an observable value.
template <fundamental_type Tag>
auto check_scalar_roundtrip(std::vector<typename Type<Tag>::ViewType> values)
  -> void {
  static_assert(std::same_as<decltype(std::declval<Array<Tag> const&>().get(0)),
                             RowView<Tag>>);
  static_assert(std::same_as<decltype(*std::declval<RowView<Tag>>()),
                             typename Type<Tag>::ViewType const&>);
  auto builder = ArrayBuilder<Tag>{};
  for (const auto& v : values) {
    builder.data(v);
  }
  auto arr = builder.finish();
  CHECK_EQUAL(arr.length(), static_cast<storage::Index>(values.size()));
  for (auto i = std::size_t{0}; i < values.size(); ++i) {
    CHECK_EQUAL(*arr.get(static_cast<storage::Index>(i)), values[i]);
  }
}

/// Collects the field names of a `RowView<Record>` in shape order.
auto record_field_names(RowView<Record> row) -> std::vector<std::string> {
  auto names = std::vector<std::string>{};
  for (auto [name, value] : row) {
    static_cast<void>(value);
    names.emplace_back(name);
  }
  return names;
}

auto bitmap(std::initializer_list<bool> values) -> storage::BitMap {
  auto result = storage::BitMap::Builder{};
  for (auto value : values) {
    result.emplace_back(value);
  }
  return result.finish();
}

auto make_field_path(std::initializer_list<std::string_view> names)
  -> tenzir::ast::field_path {
  REQUIRE(names.size() > 0);
  auto it = names.begin();
  auto expr = tenzir::ast::expression{tenzir::ast::root_field{
    tenzir::ast::identifier{std::string{*it}, tenzir::location::unknown}}};
  for (++it; it != names.end(); ++it) {
    expr = tenzir::ast::expression{tenzir::ast::field_access{
      std::move(expr),
      tenzir::location::unknown,
      false,
      tenzir::ast::identifier{std::string{*it}, tenzir::location::unknown},
    }};
  }
  auto path = tenzir::ast::field_path::try_from(std::move(expr));
  REQUIRE(path.is_some());
  return std::move(*path);
}

auto as_int(RowView<Data> value) -> std::int64_t {
  return match(
    value,
    [](RowView<Int> x) {
      return *x;
    },
    [](auto) {
      FAIL("expected an int row");
      return std::int64_t{0};
    });
}

auto as_string(RowView<Data> value) -> std::string_view {
  return match(
    value,
    [](RowView<String> x) {
      return *x;
    },
    [](auto) {
      FAIL("expected a string row");
      return std::string_view{};
    });
}

auto is_null(RowView<Data> value) -> bool {
  return match(
    value,
    [](RowView<Null>) {
      return true;
    },
    [](auto) {
      return false;
    });
}

auto is_null(Array<Data> const& array) -> bool {
  return match(
    array,
    [](Array<Null> const&) {
      return true;
    },
    [](auto const&) {
      return false;
    });
}

auto bitmap_data(Array<Bool> const& array) -> storage::BitMap::Word const* {
  return match(array.storage(), [](auto const& bitmap) {
    return bitmap.data().data();
  });
}

auto bitmap_data(ErasedArray const& array) -> storage::BitMap::Word const* {
  constexpr auto index = ErasedDataAlternatives::unique_index_of<Array<Bool>>;
  auto concrete = tenzir::variant_traits<ErasedArray>::get<index>(array);
  return bitmap_data(concrete);
}

} // namespace

TEST("shared owner builder moves nontrivially movable elements on resize") {
  struct Element {
    explicit Element(int& moves) : moves{&moves} {
    }
    Element(Element const&) = default;
    Element(Element&& other) noexcept : moves{other.moves} {
      ++*moves;
    }
    int* moves;
  };
  static_assert(std::is_trivially_copy_constructible_v<Element>);
  static_assert(std::is_trivially_destructible_v<Element>);
  static_assert(not std::is_trivially_move_constructible_v<Element>);
  auto moves = 0;
  auto builder = storage::DataOwner<Element[]>::make_uninitialized(2);
  builder.emplace_back(moves);
  builder.emplace_back(moves);
  builder.reserve_exact(8);
  CHECK_EQUAL(moves, 2);
  CHECK_EQUAL(builder.size(), 2);
  CHECK_EQUAL(builder.capacity(), 8);
  auto result = builder.finish(true);
  CHECK_EQUAL(moves, 4);
  CHECK_EQUAL(result.length(), 2);
  CHECK_EQUAL(result[0].moves, &moves);
  CHECK_EQUAL(result[1].moves, &moves);
}

TEST("shared owner builder preserves move-only resources on resize") {
  auto builder
    = storage::DataOwner<std::unique_ptr<int>[]>::make_uninitialized(1);
  builder.emplace_back(std::make_unique<int>(42));
  auto const* pointer = builder[0].get();
  builder.reserve_exact(8);
  CHECK_EQUAL(builder[0].get(), pointer);
  auto result = builder.finish(true);
  CHECK_EQUAL(result.length(), 1);
  CHECK_EQUAL(result[0].get(), pointer);
  CHECK_EQUAL(*result[0], 42);
}

TEST("adopted scalar owns destruction and supports move-only deleters") {
  auto calls = 0;
  auto resource = std::make_unique<std::string>("external");
  auto* pointer = resource.get();
  auto owner = storage::StructureOwner<std::string>::adopt_mutable(
    pointer,
    [resource = std::move(resource), &calls](std::string* ptr) mutable {
      CHECK_EQUAL(ptr, resource.get());
      CHECK_EQUAL(*ptr, "external");
      ++calls;
      resource.reset();
    });
  auto unique = std::move(owner).as_unique();
  CHECK_EQUAL(unique.get(), pointer);
  auto alias = unique;
  auto copy = std::move(unique).as_unique();
  CHECK_NOT_EQUAL(copy.get(), pointer);
  *copy = "copy";
  CHECK_EQUAL(*alias, "external");
  unique.reset();
  CHECK_EQUAL(calls, 0);
  alias.reset();
  CHECK_EQUAL(calls, 1);
}

TEST("adopted arrays leave element destruction to the deleter") {
  auto calls = 0;
  auto* pointer = new std::string[2]{"first", "second"};
  auto owner = storage::DataOwner<std::string[]>::adopt_mutable(
    pointer, 2, [&calls](std::string* ptr) {
      CHECK_EQUAL(ptr[0], "first");
      CHECK_EQUAL(ptr[1], "second");
      ++calls;
      delete[] ptr;
    });
  auto copy = owner.as_unique();
  CHECK_NOT_EQUAL(copy.begin(), pointer);
  copy[0] = "copy";
  auto alias = owner;
  auto moved = std::move(owner);
  owner = alias;
  alias.reset();
  moved.reset();
  CHECK_EQUAL(calls, 0);
  owner.reset();
  CHECK_EQUAL(calls, 1);
}

TEST("adopted elements are destroyed exactly once by their deleter") {
  struct Element {
    int* destructions;
    ~Element() {
      ++*destructions;
    }
  };
  auto destructions = 0;
  auto owner = storage::DataOwner<Element[]>::adopt_mutable(
    new Element[2]{{&destructions}, {&destructions}}, 2,
    [&destructions](Element* pointer) {
      CHECK_EQUAL(destructions, 0);
      delete[] pointer;
    });
  owner.reset();
  CHECK_EQUAL(destructions, 2);
}

TEST("adopted scalar retains its typed deleter through const ownership") {
  auto calls = 0;
  auto deleter = [&calls](int* pointer) {
    ++calls;
    delete pointer;
  };
  auto owner = storage::DataOwner<int>::adopt_mutable(new int{42}, deleter);
  auto alias = storage::DataOwner<int const>{owner};
  owner.reset();
  CHECK_EQUAL(*alias, 42);
  CHECK_EQUAL(calls, 0);
  alias.reset();
  CHECK_EQUAL(calls, 1);
}

TEST("empty adopted arrays retain their cleanup across copies and moves") {
  for (auto null : {false, true}) {
    auto calls = 0;
    auto* pointer = null ? nullptr : new int[0];
    auto owner = storage::DataOwner<int[]>::adopt_mutable(
      pointer, 0, [&calls, pointer](int* ptr) {
        CHECK_EQUAL(ptr, pointer);
        ++calls;
        delete[] ptr;
      });
    CHECK_EQUAL(owner.length(), 0);
    auto copy = owner;
    auto assigned = storage::DataOwner<int[]>{};
    assigned = copy;
    auto moved = std::move(owner);
    auto move_assigned = storage::DataOwner<int[]>{};
    move_assigned = std::move(assigned);
    copy.reset();
    moved.reset();
    CHECK_EQUAL(calls, 0);
    auto unique = std::move(move_assigned).as_unique();
    unique.reset();
    CHECK_EQUAL(calls, 1);
  }
}

TEST("adopted sparse storage reuses unique and copies shared allocations") {
  auto calls = 0;
  {
    auto owner = storage::DataOwner<int[]>::adopt_mutable(new int[2]{1, 2}, 2,
                                                          [&calls](int* ptr) {
                                                            ++calls;
                                                            delete[] ptr;
                                                          });
    auto* pointer = owner.begin();
    auto source = storage::SparseStorage<int>{std::move(owner)};
    auto unique = storage::SparseStorage<int>::Mutable{std::move(source)};
    CHECK_EQUAL(unique.data(), pointer);
    unique.set(0, 3);
    source = std::move(unique).finish();
    auto alias = source;
    auto copied = storage::SparseStorage<int>::Mutable{std::move(source)};
    CHECK_NOT_EQUAL(copied.data(), pointer);
    copied.set(0, 4);
    CHECK_EQUAL(alias.get(0), 3);
  }
  CHECK_EQUAL(calls, 1);
}

TEST("adopted numeric widths survive concrete and erased arrays") {
  auto check = []<class T>() {
    using Tag
      = std::conditional_t<std::is_floating_point_v<T>, Float,
                           std::conditional_t<std::is_signed_v<T>, Int, UInt>>;
    using Physical = storage::SparseStorage<T>;
    auto calls = 0;
    {
      auto owner = storage::DataOwner<T[]>::adopt_mutable(new T[2]{T{7}, T{42}},
                                                          2, [&calls](T* ptr) {
                                                            ++calls;
                                                            delete[] ptr;
                                                          });
      auto const* pointer = owner.begin();
      auto unique = typename Physical::Mutable{Physical{std::move(owner)}};
      CHECK_EQUAL(unique.data(), pointer);
      auto concrete = Array<Tag>{std::move(unique).finish()};
      CHECK_EQUAL(*concrete.get(1), 42);
      auto erased = ErasedArray{std::move(concrete).as_unique()};
      constexpr auto index
        = ErasedDataAlternatives::unique_index_of<Array<Tag>>;
      {
        auto recovered
          = tenzir::variant_traits<ErasedArray>::get<index>(erased);
        CHECK(tenzir::is<Physical>(recovered.storage()));
        CHECK_EQUAL(*recovered.get(0), 7);
      }
      auto data = Array<Data>{std::move(erased).as_unique()};
      auto alias = data;
      auto copy = std::move(data).as_unique();
      auto recovered = copy.template try_as<Tag>();
      REQUIRE(recovered.is_some());
      CHECK(tenzir::is<Physical>(recovered->storage()));
      CHECK_EQUAL(*recovered->get(1), 42);
      auto mutable_copy = typename Physical::Mutable{
        tenzir::as<Physical>(std::move(*recovered).storage())};
      CHECK_NOT_EQUAL(mutable_copy.data(), pointer);
      mutable_copy.set(1, T{9});
      auto original = alias.template try_as<Tag>();
      REQUIRE(original.is_some());
      CHECK_EQUAL(*original->get(1), 42);
      CHECK_EQUAL(calls, 0);
    }
    CHECK_EQUAL(calls, 1);
  };
  check.operator()<std::int8_t>();
  check.operator()<std::int16_t>();
  check.operator()<std::int32_t>();
  check.operator()<std::int64_t>();
  check.operator()<std::uint8_t>();
  check.operator()<std::uint16_t>();
  check.operator()<std::uint32_t>();
  check.operator()<std::uint64_t>();
  check.operator()<float>();
  check.operator()<double>();
}

TEST("adopted byte storage uniquifies each external buffer") {
  auto check = []<class Char, class View>() {
    using Storage = storage::DenseOffsetBytesStorage<Char, View>;
    auto calls = 0;
    {
      auto data = storage::DataOwner<Char[]>::adopt_mutable(
        new Char[3]{Char{65}, Char{66}, Char{67}}, 3, [&calls](Char* ptr) {
          ++calls;
          delete[] ptr;
        });
      auto ranges = storage::DataOwner<storage::Span[]>::adopt_mutable(
        new storage::Span[1]{{0, 3}}, 1, [&calls](storage::Span* ptr) {
          ++calls;
          delete[] ptr;
        });
      auto const* pointer = data.begin();
      auto source = Storage{std::move(data), std::move(ranges)};
      auto unique = std::move(source).as_unique();
      CHECK_EQUAL(unique.data().begin(), pointer);
      auto alias = unique;
      auto copy = std::move(unique).as_unique();
      CHECK_NOT_EQUAL(copy.data().begin(), pointer);
      CHECK_EQUAL(copy.get(0), alias.get(0));
      auto mutable_copy = typename Storage::Mutable{1};
      mutable_copy.copy_from(alias);
      auto result = std::move(mutable_copy).finish();
      CHECK_EQUAL(result.get(0), alias.get(0));
    }
    CHECK_EQUAL(calls, 2);
  };
  check.operator()<char, std::string_view>();
  check.operator()<std::byte, BlobView>();
}

TEST("nested arrays retain adopted child allocations") {
  auto calls = 0;
  {
    auto values = storage::DataOwner<std::int64_t[]>::adopt_mutable(
      new std::int64_t[1]{42}, 1, [&calls](std::int64_t* ptr) {
        ++calls;
        delete[] ptr;
      });
    auto spans = storage::DataOwner<storage::Span[]>::adopt_mutable(
      new storage::Span[1]{{0, 1}}, 1, [&calls](storage::Span* ptr) {
        ++calls;
        delete[] ptr;
      });
    auto list = Array<List>{
      std::move(spans),
      Array<Data>{storage::SparseStorage<std::int64_t>{std::move(values)}}};
    auto record = Array<Record>::make_empty(1).with_field_overwrite(
      "list", {.data = Array<Data>{std::move(list)},
               .present = storage::BitMap{1, true}});
    auto alternatives = storage::Vector<UnionArray::MaskedArray>{};
    alternatives.push_back(
      {ErasedArray{std::move(record)}, storage::BitMap{1, true}});
    auto indices = storage::DataOwner<storage::Index[]>::adopt_mutable(
      new storage::Index[1]{0}, 1, [&calls](storage::Index* ptr) {
        ++calls;
        delete[] ptr;
      });
    auto source
      = UnionArray{storage::SparseStorage<storage::Index>{std::move(indices)},
                   std::move(alternatives)};
    auto alias = source;
    auto result = std::move(source).null_where(storage::BitMap{1, true});
    CHECK(is_null(result.get(0)));
    CHECK(not is_null(alias.get(0)));
    CHECK_EQUAL(calls, 0);
  }
  CHECK_EQUAL(calls, 3);
}

TEST("shared owner as_unique copies lvalues") {
  auto source = storage::DataOwner<std::string[]>::make_value(2, "value");
  auto const* source_data = source.begin();
  auto result = source.as_unique();
  CHECK_NOT_EQUAL(result.begin(), source_data);
  CHECK_EQUAL(result[0], "value");
  result[0] = "changed";
  CHECK_EQUAL(source[0], "value");
}

TEST("scalar shared owner as_unique copies shared rvalues") {
  auto source = storage::DataOwner<std::string>::make("value");
  auto alias = source;
  auto const* shared_data = source.get();
  auto result = std::move(source).as_unique();
  CHECK_NOT_EQUAL(result.get(), shared_data);
  CHECK_EQUAL(alias.get(), shared_data);
  *result = "changed";
  CHECK_EQUAL(*alias, "value");
}

TEST("shared owner as_unique reuses unique rvalues") {
  auto source = storage::DataOwner<std::int64_t[]>::make_value(2, 42);
  auto const* source_data = source.begin();
  auto result = std::move(source).as_unique();
  CHECK_EQUAL(result.begin(), source_data);
  CHECK(not source);
}

TEST("shared owner as_unique copies shared rvalues") {
  auto source = storage::DataOwner<std::int64_t[]>::make_value(2, 42);
  auto alias = source;
  auto const* shared_data = source.begin();
  auto result = std::move(source).as_unique();
  CHECK_NOT_EQUAL(result.begin(), shared_data);
  CHECK_EQUAL(alias.begin(), shared_data);
  result[0] = 7;
  CHECK_EQUAL(alias[0], 42);
}

TEST("multi-buffer storage as_unique uniquifies every direct owner") {
  auto data = storage::DataOwner<char[]>::make_value(3, 'x');
  auto ranges
    = storage::DataOwner<storage::Span[]>::make_value(1, storage::Span{0, 3});
  auto source
    = storage::DenseStringOffsetStorage{std::move(data), std::move(ranges)};
  auto alias = source;
  auto const* shared_data = source.data().begin();
  auto result = std::move(source).as_unique();
  CHECK_NOT_EQUAL(result.data().begin(), shared_data);
  CHECK_EQUAL(alias.data().begin(), shared_data);
  CHECK_EQUAL(result.get(0), "xxx");
}

TEST("fundamental and data arrays dispatch as_unique") {
  auto builder = ArrayBuilder<Bool>{};
  builder.data(true);
  builder.data(false);
  auto concrete = builder.finish();
  auto erased = Array<Data>{concrete};
  auto alias = erased;
  auto result = std::move(erased).as_unique();
  auto result_bool = result.try_as<Bool>();
  auto alias_bool = alias.try_as<Bool>();
  REQUIRE(result_bool.is_some());
  REQUIRE(alias_bool.is_some());
  CHECK_NOT_EQUAL(bitmap_data(*result_bool), bitmap_data(*alias_bool));
}

TEST("erased array dispatches as_unique") {
  auto builder = ArrayBuilder<Bool>{};
  builder.data(true);
  builder.data(false);
  auto source = ErasedArray{builder.finish()};
  auto alias = source;
  auto result = std::move(source).as_unique();
  CHECK_NOT_EQUAL(bitmap_data(result), bitmap_data(alias));
}

TEST("union array as_unique preserves nested sharing") {
  auto builder = ArrayBuilder<Bool>{};
  builder.data(true);
  builder.data(false);
  auto alternatives = storage::Vector<UnionArray::MaskedArray>{};
  alternatives.push_back({
    .data = ErasedArray{builder.finish()},
    .present = storage::BitMap{2, true},
  });
  auto indices_owner = storage::DataOwner<storage::Index[]>::make_value(2, 0);
  auto source = UnionArray{
    storage::SparseStorage<storage::Index>{std::move(indices_owner)},
    std::move(alternatives),
  };
  auto alias = source;
  auto result = std::move(source).as_unique();
  CHECK_NOT_EQUAL(result.fields().data(), alias.fields().data());
  CHECK_EQUAL(bitmap_data(result.fields()[0].data),
              bitmap_data(alias.fields()[0].data));
}

TEST("list array as_unique only uniquifies its array storage") {
  auto value_builder = ArrayBuilder<Int>{};
  value_builder.data(std::int64_t{42});
  auto spans
    = storage::DataOwner<storage::Span[]>::make_value(1, storage::Span{0, 1});
  auto source
    = Array<List>{std::move(spans), Array<Data>{value_builder.finish()}};
  auto alias = source;
  auto const* nested_spans
    = as<storage::ListStorage>(source.storage()).spans().begin();
  auto result = std::move(source).as_unique();
  CHECK_NOT_EQUAL(&as<storage::ListStorage>(result.storage()).values(),
                  &as<storage::ListStorage>(alias.storage()).values());
  CHECK_EQUAL(as<storage::ListStorage>(result.storage()).spans().begin(),
              nested_spans);
  CHECK_EQUAL(as<storage::ListStorage>(alias.storage()).spans().begin(),
              nested_spans);
}

TEST("list array as_unique reuses unique array storage") {
  auto value_builder = ArrayBuilder<Int>{};
  value_builder.data(std::int64_t{42});
  auto spans
    = storage::DataOwner<storage::Span[]>::make_value(1, storage::Span{0, 1});
  auto source
    = Array<List>{std::move(spans), Array<Data>{value_builder.finish()}};
  auto const* values = &as<storage::ListStorage>(source.storage()).values();
  auto result = std::move(source).as_unique();
  CHECK_EQUAL(&as<storage::ListStorage>(result.storage()).values(), values);
}

TEST("record array as_unique copies shared array storage") {
  auto values = ArrayBuilder<Int>{};
  values.data(std::int64_t{42});
  auto source = Array<Record>::make_empty(1).with_field_overwrite(
    "x", {.data = Array<Data>{values.finish()},
          .present = storage::BitMap{1, true}});
  auto alias = source;
  auto result = std::move(source).as_unique();
  auto extracted = std::move(result).dangerously_extract_field("x");
  REQUIRE(extracted.is_some());
  auto alias_field = alias.field("x");
  REQUIRE(alias_field.is_some());
  CHECK_EQUAL(as_int(alias_field->data.get(0)), 42);
}

TEST("bool array data/none roundtrip") {
  check_scalar_roundtrip<Bool>({true, false, true, true, false});
}

TEST("int array data/none roundtrip") {
  check_scalar_roundtrip<Int>(
    {std::int64_t{-42}, std::int64_t{0}, std::int64_t{7}, std::int64_t{1000}});
}

TEST("uint array data/none roundtrip") {
  check_scalar_roundtrip<UInt>(
    {std::uint64_t{0}, std::uint64_t{42}, std::uint64_t{1000}});
}

TEST("float array data/none roundtrip") {
  check_scalar_roundtrip<Float>({0.0, -1.5, 3.25, 100.0});
}

TEST("string array data/none roundtrip") {
  check_scalar_roundtrip<String>({std::string_view{"hello"},
                                  std::string_view{""},
                                  std::string_view{"a longer string value"}});
}

TEST("duration array data/none roundtrip") {
  check_scalar_roundtrip<Duration>({Duration{std::chrono::seconds{0}},
                                    Duration{std::chrono::seconds{5}},
                                    Duration{std::chrono::milliseconds{-250}}});
}

TEST("null array length tracks null/none calls") {
  auto builder = ArrayBuilder<Null>{};
  builder.null();
  builder.skip();
  builder.null();
  auto arr = builder.finish();
  CHECK_EQUAL(arr.length(), 3);
}

TEST("null array builder resets length after finish") {
  auto builder = ArrayBuilder<Null>{};
  builder.null();
  builder.null();
  auto first = builder.finish();
  CHECK_EQUAL(first.length(), 2);
  builder.null();
  auto second = builder.finish();
  CHECK_EQUAL(second.length(), 1);
}

TEST("record array tracks per-row shapes") {
  auto builder = ArrayBuilder<Record>{};
  auto row0 = builder.record();
  row0.field("a").data(std::int64_t{1});
  auto row1 = builder.record();
  row1.field("a").data(std::int64_t{2});
  row1.field("b").data(std::int64_t{3});
  builder.skip();
  auto arr = builder.finish();
  CHECK_EQUAL(arr.length(), 3);

  auto row0_names = record_field_names(arr.get(0));
  REQUIRE_EQUAL(row0_names.size(), 1u);
  CHECK_EQUAL(row0_names[0], "a");

  auto row1_names = record_field_names(arr.get(1));
  REQUIRE_EQUAL(row1_names.size(), 2u);
  CHECK_EQUAL(row1_names[0], "a");
  CHECK_EQUAL(row1_names[1], "b");

  // Row 2 was built via `.none()`; `Array<Record>::get` asserts on a valid
  // shape index, so it isn't safe to call here. The absence of that call is
  // itself the coverage: row 0 and row 1's shapes above must stay correct
  // regardless of the `.none()` row sitting between records with different
  // shapes and the fully-populated ones.
}

TEST("record array reuses shape definitions for identical field sets") {
  auto builder = ArrayBuilder<Record>{};
  auto row0 = builder.record();
  row0.field("a").data(std::int64_t{1});
  auto row1 = builder.record();
  row1.field("a").data(std::int64_t{2});
  auto arr = builder.finish();
  CHECK_EQUAL(arr.length(), 2);

  auto row0_names = record_field_names(arr.get(0));
  auto row1_names = record_field_names(arr.get(1));
  CHECK_EQUAL(row0_names, row1_names);
}

TEST("shape table bulk-imports requested definitions") {
  auto source = ShapeTable{};
  auto const source_a = source.with_field(ShapeTable::empty_shape, 0);
  auto const source_ac = source.with_field(source_a, 2);
  auto const source_b = source.with_field(ShapeTable::empty_shape, 1);
  auto destination = ShapeTable{};
  auto destination_ac = destination.with_field(ShapeTable::empty_shape, 4);
  destination_ac = destination.with_field(destination_ac, 9);
  auto const field_remap = std::array<storage::Index, 3>{4, 7, 9};
  auto const requested = std::array<ShapeTable::ShapeId, 1>{source_ac};

  auto imported = destination.import_shapes(source, field_remap, requested);
  REQUIRE(imported.contains(source_ac));
  CHECK(not imported.contains(source_a));
  CHECK(not imported.contains(source_b));
  CHECK_EQUAL(imported.at(source_ac), destination_ac);
  CHECK_EQUAL(destination.with_field(imported.at(source_ac), 4),
              destination_ac);
}

TEST("list array tracks empty-list vs none rows") {
  auto builder = ArrayBuilder<List>{};
  auto row0 = builder.list();
  static_cast<void>(row0);
  builder.skip();
  auto row2 = builder.list();
  static_cast<void>(row2);
  auto arr = builder.finish();
  CHECK_EQUAL(arr.length(), 3);

  auto row0_view = arr.get(0);
  CHECK_EQUAL(row0_view.length(), 0);
  CHECK(row0_view.begin() == row0_view.end());

  auto row2_view = arr.get(2);
  CHECK_EQUAL(row2_view.length(), 0);
  CHECK(row2_view.begin() == row2_view.end());
}

TEST("data builders implicitly convert timestamps and strings") {
  auto const timestamp = std::chrono::sys_time<std::chrono::microseconds>{
    std::chrono::microseconds{1234567}};
  auto const text = std::string{"value"};
  auto const expected = tenzir::data{Time{timestamp}};
  auto builder = ArrayBuilder<Data>{};
  builder.data(timestamp);
  builder.data(text);
  builder.data("literal");
  auto array = builder.finish();
  CHECK_EQUAL(materialize_legacy(array.get(0)), expected);
  CHECK_EQUAL(materialize_legacy(array.get(1)), (tenzir::data{text}));
  CHECK_EQUAL(materialize_legacy(array.get(2)),
              (tenzir::data{std::string{"literal"}}));
  auto records = ArrayBuilder<Record>{};
  auto record = records.record();
  record.field("timestamp").data(timestamp);
  record.field("text").data(text);
  auto record_array = records.finish();
  auto field = record_array.field("timestamp");
  REQUIRE(field.is_some());
  CHECK_EQUAL(materialize_legacy(field->data.get(0)), expected);
  auto text_field = record_array.field("text");
  REQUIRE(text_field.is_some());
  CHECK_EQUAL(materialize_legacy(text_field->data.get(0)),
              (tenzir::data{text}));
  auto lists = ArrayBuilder<List>{};
  auto list = lists.list();
  list.data(timestamp);
  list.data(text);
  list.data("literal");
  auto list_array = lists.finish();
  CHECK_EQUAL(materialize_legacy(RowView<Data>{list_array.get(0)}),
              (tenzir::data{tenzir::list{expected, text, "literal"}}));
}

TEST("data array builder switches between alternatives") {
  auto builder = ArrayBuilder<Data>{};
  builder.data(std::int64_t{1});
  builder.data(std::string_view{"value"});
  builder.null();
  builder.data(std::int64_t{2});
  auto arr = builder.finish();
  CHECK_EQUAL(arr.length(), 4);
}

TEST("record array with_field overwrites an existing field in place") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  auto arr = builder.finish();

  auto replacement = ArrayBuilder<Record>{};
  replacement.record().field("x").data(std::int64_t{2});
  auto new_x = *replacement.finish().field("x");

  auto updated = arr.with_field_overwrite("x", new_x);
  CHECK_EQUAL(updated.length(), 1);
  auto x = updated.field("x");
  CHECK(x->present.get(0));
  auto ints = x->data.try_as<Int>();
  REQUIRE(ints.is_some());
  CHECK_EQUAL(*ints->get(0), 2);

  auto original_x = arr.field("x");
  REQUIRE(original_x.is_some());
  auto original_ints = original_x->data.try_as<Int>();
  REQUIRE(original_ints.is_some());
  CHECK_EQUAL(*original_ints->get(0), 1);
}

TEST("record array consuming overwrite detaches shared storage") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  auto original = builder.finish();
  auto consumed_alias = original;
  auto replacement_builder = ArrayBuilder<Record>{};
  replacement_builder.record().field("y").data(std::int64_t{2});
  auto replacement = *replacement_builder.finish().field("y");

  auto updated = std::move(consumed_alias)
                   .with_field_overwrite("y", std::move(replacement));

  CHECK_EQUAL(record_field_names(original.get(0)),
              (std::vector<std::string>{"x"}));
  CHECK(not original.field("y"));
  CHECK_EQUAL(record_field_names(updated.get(0)),
              (std::vector<std::string>{"x", "y"}));
}

TEST("record array dangerously extracts and restores a field") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  auto record = builder.finish();

  auto extracted = std::move(record).dangerously_extract_field("x");

  REQUIRE(extracted.is_some());
  auto values = extracted->data.try_as<Int>();
  REQUIRE(values.is_some());
  CHECK_EQUAL(*values->get(0), 1);
  record = std::move(record).with_field_overwrite("x", std::move(*extracted));
  CHECK_EQUAL(record_field_names(record.get(0)),
              (std::vector<std::string>{"x"}));
}

TEST("record array dangerous extraction detaches shared storage") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  auto original = builder.finish();
  auto record = original;

  auto extracted = std::move(record).dangerously_extract_field("x");

  REQUIRE(extracted.is_some());
  record = std::move(record).with_field_overwrite("x", std::move(*extracted));
  auto original_x = original.field("x");
  REQUIRE(original_x.is_some());
  auto original_values = original_x->data.try_as<Int>();
  REQUIRE(original_values.is_some());
  CHECK_EQUAL(*original_values->get(0), 1);
  CHECK_EQUAL(record_field_names(record.get(0)),
              (std::vector<std::string>{"x"}));
}

TEST("record array consuming overwrite reuses shape index storage") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  auto arr = builder.finish();
  auto replacement_builder = ArrayBuilder<Record>{};
  replacement_builder.record().field("y").data(std::int64_t{10});
  replacement_builder.record().field("y").data(std::int64_t{20});
  auto replacement = *replacement_builder.finish().field("y");
  auto const allocations_before = tenzir::memory::nova_data_allocator()
                                    .stats()
                                    .allocations_cumulative.load();

  auto updated
    = std::move(arr).with_field_overwrite("y", std::move(replacement));

  auto const allocations_after = tenzir::memory::nova_data_allocator()
                                   .stats()
                                   .allocations_cumulative.load();
  CHECK_EQUAL(allocations_after, allocations_before);
  CHECK_EQUAL(record_field_names(updated.get(0)),
              (std::vector<std::string>{"x", "y"}));
  CHECK_EQUAL(record_field_names(updated.get(1)),
              (std::vector<std::string>{"x", "y"}));
}

TEST("nested field assignment consumes uniquely owned records") {
  auto nested_builder = ArrayBuilder<Record>{};
  nested_builder.record().field("a").data(std::int64_t{1});
  nested_builder.record().field("a").data(std::int64_t{2});
  auto outer = Array<Record>::make_empty(2).with_field_overwrite(
    "nested", MaskedArray<Array<Data>>{
                Array<Data>{nested_builder.finish()},
                storage::BitMap{2, true},
              });
  auto replacement_builder = ArrayBuilder<Record>{};
  replacement_builder.record().field("b").data(std::int64_t{10});
  replacement_builder.record().field("b").data(std::int64_t{20});
  auto replacement = *replacement_builder.finish().field("b");
  auto path = make_field_path({"nested", "b"});

  auto dh = tenzir::collecting_diagnostic_handler{};
  auto updated = assign_nested_field(std::move(outer), path.path(),
                                     std::move(replacement), dh);
  CHECK(dh.empty());

  auto nested_field = updated.field("nested");
  REQUIRE(nested_field.is_some());
  auto nested = nested_field->data.try_as<Record>();
  REQUIRE(nested);
  CHECK_EQUAL(record_field_names(nested->get(0)),
              (std::vector<std::string>{"a", "b"}));
  CHECK_EQUAL(record_field_names(nested->get(1)),
              (std::vector<std::string>{"a", "b"}));
}

TEST("record array with_field rewrites shapes for newly present values") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("y").data(std::int64_t{2});
  auto arr = builder.finish();
  auto replacement_builder = ArrayBuilder<Record>{};
  replacement_builder.record().field("x").data(std::int64_t{10});
  replacement_builder.record().field("x").data(std::int64_t{20});
  auto replacement = *replacement_builder.finish().field("x");
  replacement.present = bitmap({false, true});

  auto updated = arr.with_field_overwrite("x", std::move(replacement));

  CHECK_EQUAL(record_field_names(updated.get(0)),
              (std::vector<std::string>{"x"}));
  CHECK_EQUAL(record_field_names(updated.get(1)),
              (std::vector<std::string>{"y", "x"}));
  auto x = updated.field("x");
  REQUIRE(x.is_some());
  CHECK(not x->present.get(0));
  CHECK(x->present.get(1));
  auto values = x->data.try_as<Int>();
  REQUIRE(values.is_some());
  CHECK_EQUAL(*values->get(0), 10);
  CHECK_EQUAL(*values->get(1), 20);
}

TEST("record array with_field adds a new field visible on every row") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  auto arr = builder.finish();

  auto y_source = ArrayBuilder<Record>{};
  y_source.record().field("y").data(std::int64_t{10});
  y_source.record().field("y").data(std::int64_t{20});
  auto new_y = *y_source.finish().field("y");

  auto updated = arr.with_field_overwrite("y", new_y);
  CHECK_EQUAL(updated.length(), 2);
  for (auto i = storage::Index{0}; i < 2; ++i) {
    auto names = record_field_names(updated.get(i));
    REQUIRE_EQUAL(names.size(), 2u);
    CHECK_EQUAL(names[0], "x");
    CHECK_EQUAL(names[1], "y");
  }
  auto y = updated.field("y");
  auto y_ints = y->data.try_as<Int>();
  REQUIRE(y_ints.is_some());
  CHECK_EQUAL(*y_ints->get(0), 10);
  CHECK_EQUAL(*y_ints->get(1), 20);
}

TEST("record array with_field preserves heterogeneous shapes for untouched "
     "fields") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("a").data(std::int64_t{1});
  builder.record().field("b").data(std::int64_t{2});
  auto arr = builder.finish();

  auto z_source = ArrayBuilder<Record>{};
  z_source.record().field("z").data(std::int64_t{100});
  z_source.record().field("z").data(std::int64_t{200});
  auto new_z = *z_source.finish().field("z");

  auto updated = arr.with_field_overwrite("z", new_z);
  CHECK_EQUAL(updated.length(), 2);

  auto row0_names = record_field_names(updated.get(0));
  REQUIRE_EQUAL(row0_names.size(), 2u);
  CHECK_EQUAL(row0_names[0], "a");
  CHECK_EQUAL(row0_names[1], "z");

  auto row1_names = record_field_names(updated.get(1));
  REQUIRE_EQUAL(row1_names.size(), 2u);
  CHECK_EQUAL(row1_names[0], "b");
  CHECK_EQUAL(row1_names[1], "z");
}

TEST("record array with_field replaces record columns") {
  auto old_nested_builder = ArrayBuilder<Record>{};
  for (auto i = std::int64_t{0}; i < 3; ++i) {
    auto row = old_nested_builder.record();
    row.field("a").data(i + 1);
    row.field("b").data(i + 10);
  }
  auto old_nested = old_nested_builder.finish();
  auto outer = Array<Record>::make_empty(3).with_field_overwrite(
    "nested", MaskedArray<Array<Data>>{
                Array<Data>{std::move(old_nested)},
                storage::BitMap{3, true},
              });

  auto new_nested_builder = ArrayBuilder<Record>{};
  new_nested_builder.record().field("a").data(std::int64_t{100});
  new_nested_builder.record().field("a").data(std::int64_t{200});
  new_nested_builder.record().field("a").data(std::int64_t{300});
  auto new_nested = new_nested_builder.finish();
  auto updated
    = outer.with_field_overwrite("nested", MaskedArray<Array<Data>>{
                                             Array<Data>{std::move(new_nested)},
                                             bitmap({false, true, false}),
                                           });

  auto nested_field = updated.field("nested");
  REQUIRE(nested_field.is_some());
  CHECK(not nested_field->present.get(0));
  CHECK(nested_field->present.get(1));
  CHECK(not nested_field->present.get(2));
  auto nested = nested_field->data.try_as<Record>();
  REQUIRE(nested);
  CHECK_EQUAL(record_field_names(nested->get(0)),
              (std::vector<std::string>{"a"}));
  CHECK_EQUAL(record_field_names(nested->get(1)),
              (std::vector<std::string>{"a"}));
  CHECK_EQUAL(record_field_names(nested->get(2)),
              (std::vector<std::string>{"a"}));
  auto a = nested->field("a");
  REQUIRE(a.is_some());
  auto a_values = a->data.try_as<Int>();
  REQUIRE(a_values.is_some());
  CHECK_EQUAL(*a_values->get(0), 100);
  CHECK_EQUAL(*a_values->get(1), 200);
  CHECK_EQUAL(*a_values->get(2), 300);
  CHECK(not nested->field("b"));
}

TEST("record array with_field replaces columns containing null fields") {
  auto old_nested_builder = ArrayBuilder<Record>{};
  old_nested_builder.record();
  old_nested_builder.record().field("x").data(std::int64_t{1});
  auto outer = Array<Record>::make_empty(2).with_field_overwrite(
    "nested", MaskedArray<Array<Data>>{
                Array<Data>{old_nested_builder.finish()},
                storage::BitMap{2, true},
              });
  auto new_nested_builder = ArrayBuilder<Record>{};
  new_nested_builder.record().field("x").null();
  new_nested_builder.record();
  auto updated = outer.with_field_overwrite(
    "nested", MaskedArray<Array<Data>>{
                Array<Data>{new_nested_builder.finish()},
                bitmap({true, false}),
              });

  auto nested_field = updated.field("nested");
  REQUIRE(nested_field.is_some());
  CHECK(nested_field->present.get(0));
  CHECK(not nested_field->present.get(1));
  auto nested = nested_field->data.try_as<Record>();
  REQUIRE(nested);
  CHECK_EQUAL(record_field_names(nested->get(0)),
              (std::vector<std::string>{"x"}));
  CHECK(record_field_names(nested->get(1)).empty());
  auto x = nested->field("x");
  REQUIRE(x.is_some());
  auto nulls = x->data.get_alternative<Null>();
  REQUIRE(nulls.is_some());
  CHECK(nulls->present.get(0));
  CHECK(not x->data.get_alternative<Int>());
}

TEST("record array with_field replaces a column with a different type") {
  auto old_builder = ArrayBuilder<Record>{};
  old_builder.record().field("x").data(std::int64_t{1});
  old_builder.record().field("x").data(std::int64_t{2});
  old_builder.record().field("x").data(std::int64_t{3});
  auto outer = old_builder.finish();
  auto new_builder = ArrayBuilder<Record>{};
  new_builder.record().field("x").data(std::string_view{"a"});
  new_builder.record().field("x").data(std::string_view{"b"});
  new_builder.record().field("x").data(std::string_view{"c"});
  auto replacement = *new_builder.finish().field("x");
  replacement.present = bitmap({false, true, false});
  auto updated = outer.with_field_overwrite("x", std::move(replacement));

  auto x = updated.field("x");
  REQUIRE(x.is_some());
  CHECK(not x->present.get(0));
  CHECK(x->present.get(1));
  CHECK(not x->present.get(2));
  auto strings = x->data.try_as<String>();
  REQUIRE(strings.is_some());
  CHECK_EQUAL(*strings->get(0), "a");
  CHECK_EQUAL(*strings->get(1), "b");
  CHECK_EQUAL(*strings->get(2), "c");
}

TEST("data array null_where uses true bits as null positions") {
  auto builder = ArrayBuilder<Int>{};
  builder.data(std::int64_t{1});
  builder.data(std::int64_t{2});
  builder.data(std::int64_t{3});
  builder.data(std::int64_t{4});
  auto const data = Array<Data>{builder.finish()};

  auto unchanged = data.null_where(storage::BitMap{4, false});
  auto unchanged_ints = unchanged.try_as<Int>();
  REQUIRE(unchanged_ints.is_some());
  CHECK_EQUAL(*unchanged_ints->get(0), 1);
  CHECK_EQUAL(*unchanged_ints->get(3), 4);
  auto all_null = data.null_where(storage::BitMap{4, true});
  CHECK(is_null(all_null));

  auto sparse = data.null_where(bitmap({false, false, false, true}));
  auto const* sparse_union = tenzir::try_as<UnionArray>(sparse);
  REQUIRE(sparse_union);
  CHECK_EQUAL(sparse_union->alternative_index_at(0), 0);
  CHECK_EQUAL(sparse_union->alternative_index_at(1), 0);
  CHECK_EQUAL(sparse_union->alternative_index_at(2), 0);
  CHECK_EQUAL(sparse_union->alternative_index_at(3), 1);
  CHECK_EQUAL(as_int(sparse.get(0)), 1);
  CHECK(is_null(sparse.get(3)));

  auto dense = data.null_where(bitmap({true, true, true, false}));
  auto const* dense_union = tenzir::try_as<UnionArray>(dense);
  REQUIRE(dense_union);
  CHECK_EQUAL(dense_union->alternative_index_at(0), 0);
  CHECK_EQUAL(dense_union->alternative_index_at(1), 0);
  CHECK_EQUAL(dense_union->alternative_index_at(2), 0);
  CHECK_EQUAL(dense_union->alternative_index_at(3), 1);
  CHECK(is_null(dense.get(0)));
  CHECK_EQUAL(as_int(dense.get(3)), 4);

  auto tied = data.null_where(bitmap({true, false, true, false}));
  auto const* tied_union = tenzir::try_as<UnionArray>(tied);
  REQUIRE(tied_union);
  CHECK_EQUAL(tied_union->alternative_index_at(0), 1);
  CHECK_EQUAL(tied_union->alternative_index_at(1), 0);
  CHECK_EQUAL(tied_union->alternative_index_at(2), 1);
  CHECK_EQUAL(tied_union->alternative_index_at(3), 0);
  CHECK(is_null(tied.get(0)));
  CHECK_EQUAL(as_int(tied.get(1)), 2);
}

TEST("union array null_where preserves unmasked indices") {
  auto builder = ArrayBuilder<Data>{};
  builder.data(std::int64_t{1});
  builder.data(std::string_view{"two"});
  builder.data(std::int64_t{3});
  auto const source = builder.finish();
  auto const* source_union = tenzir::try_as<UnionArray>(source);
  REQUIRE(source_union);
  REQUIRE_EQUAL(source_union->fields().size(), 2u);

  auto result = source.null_where(bitmap({false, true, false}));
  auto const* result_union = tenzir::try_as<UnionArray>(result);
  REQUIRE(result_union);
  REQUIRE_EQUAL(result_union->fields().size(), 3u);
  CHECK_EQUAL(result_union->alternative_index_at(0),
              source_union->alternative_index_at(0));
  CHECK_EQUAL(result_union->alternative_index_at(2),
              source_union->alternative_index_at(2));
  CHECK(is_null(result.get(1)));
  CHECK_EQUAL(as_string(source.get(1)), "two");
}

TEST("union array null_where reuses an existing null alternative") {
  auto builder = ArrayBuilder<Int>{};
  builder.data(std::int64_t{1});
  builder.data(std::int64_t{2});
  builder.data(std::int64_t{3});
  auto const data = Array<Data>{builder.finish()};
  auto const source = data.null_where(bitmap({false, true, false}));
  auto const* source_union = tenzir::try_as<UnionArray>(source);
  REQUIRE(source_union);
  REQUIRE_EQUAL(source_union->fields().size(), 2u);

  auto result = source.null_where(bitmap({true, false, false}));
  auto const* result_union = tenzir::try_as<UnionArray>(result);
  REQUIRE(result_union);
  REQUIRE_EQUAL(result_union->fields().size(), 2u);
  CHECK(is_null(result.get(0)));
  CHECK(is_null(result.get(1)));
  CHECK_EQUAL(as_int(result.get(2)), 3);
  CHECK_EQUAL(as_int(source.get(0)), 1);
}

TEST("sparse storage mutable copies shared input before mutation") {
  auto builder = storage::SparseStorage<storage::Index>::Mutable{3};
  builder.set(0, 10);
  builder.set(1, 20);
  builder.set(2, 30);
  auto const source = std::move(builder).finish();
  auto mutable_copy = storage::SparseStorage<storage::Index>::Mutable{source};
  mutable_copy.set(1, 99);
  auto result = std::move(mutable_copy).finish();
  CHECK_EQUAL(source.get(0), 10);
  CHECK_EQUAL(source.get(1), 20);
  CHECK_EQUAL(source.get(2), 30);
  CHECK_EQUAL(result.get(0), 10);
  CHECK_EQUAL(result.get(1), 99);
  CHECK_EQUAL(result.get(2), 30);
}

TEST("array merge recursively merges shared union alternatives") {
  auto old_builder = ArrayBuilder<Data>{};
  old_builder.data(std::int64_t{1});
  old_builder.data(std::string_view{"old-1"});
  old_builder.data(std::int64_t{3});
  old_builder.data(std::string_view{"old-3"});
  auto new_builder = ArrayBuilder<Data>{};
  new_builder.data(std::string_view{"new-0"});
  new_builder.data(std::string_view{"new-1"});
  new_builder.data(std::int64_t{30});
  new_builder.data(std::int64_t{40});
  auto old
    = MaskedArray<Array<Data>>{old_builder.finish(), storage::BitMap{4, true}};
  auto new_ = MaskedArray<Array<Data>>{new_builder.finish(),
                                       bitmap({false, true, true, false})};

  auto merged = with_merged(old, new_);
  auto const* values = tenzir::try_as<UnionArray>(merged);
  REQUIRE(values);
  auto ints = values->get_alternative<Int>();
  REQUIRE(ints.is_some());
  CHECK(ints->present.get(0));
  CHECK(not ints->present.get(1));
  CHECK(ints->present.get(2));
  CHECK(not ints->present.get(3));
  CHECK_EQUAL(*ints->data.get(0), 1);
  CHECK_EQUAL(*ints->data.get(2), 30);
  auto strings = values->get_alternative<String>();
  REQUIRE(strings.is_some());
  CHECK(not strings->present.get(0));
  CHECK(strings->present.get(1));
  CHECK(not strings->present.get(2));
  CHECK(strings->present.get(3));
  CHECK_EQUAL(*strings->data.get(1), "new-1");
  CHECK_EQUAL(*strings->data.get(3), "old-3");
}

TEST("array merge normalizes different physical storages") {
  auto old_storage = storage::DataOwner<std::int8_t[]>::Builder{};
  old_storage.emplace_back(std::int8_t{1});
  old_storage.emplace_back(std::int8_t{2});
  old_storage.emplace_back(std::int8_t{3});
  auto old = MaskedArray<Array<Data>>{
    Array<Data>{
      Array<Int>{storage::SparseStorage<std::int8_t>{old_storage.finish()}}},
    storage::BitMap{3, true},
  };
  auto new_ = MaskedArray<Array<Data>>{
    Array<Data>{Array<Int>{storage::ConstantStorage<std::int64_t>{3, 42}}},
    bitmap({false, true, false}),
  };

  auto merged = with_merged(old, new_);
  auto ints = merged.try_as<Int>();
  REQUIRE(ints.is_some());
  CHECK_EQUAL(*ints->get(0), 1);
  CHECK_EQUAL(*ints->get(1), 42);
  CHECK_EQUAL(*ints->get(2), 3);
  match(
    ints->storage(),
    [](storage::SparseStorage<std::int64_t> const&) {
      CHECK(true);
    },
    [](auto const&) {
      FAIL("expected primary int storage");
    });
}

TEST("array merge copies primary old storage before sparse replacements") {
  auto old_ints_builder = ArrayBuilder<Int>{};
  old_ints_builder.data(std::int64_t{1});
  old_ints_builder.data(std::int64_t{2});
  old_ints_builder.data(std::int64_t{3});
  old_ints_builder.data(std::int64_t{4});
  auto old_ints = MaskedArray<Array<Data>>{
    Array<Data>{old_ints_builder.finish()}, storage::BitMap{4, true}};
  auto new_ints = MaskedArray<Array<Data>>{
    Array<Data>{
      Array<Int>{storage::ConstantStorage<std::int64_t>{4, std::int64_t{42}}}},
    bitmap({false, true, false, true}),
  };
  auto merged = with_merged(old_ints, new_ints);
  auto ints = merged.try_as<Int>();
  REQUIRE(ints.is_some());
  CHECK_EQUAL(*ints->get(0), 1);
  CHECK_EQUAL(*ints->get(1), 42);
  CHECK_EQUAL(*ints->get(2), 3);
  CHECK_EQUAL(*ints->get(3), 42);
  match(
    ints->storage(),
    [](storage::SparseStorage<std::int64_t> const&) {
      CHECK(true);
    },
    [](auto const&) {
      FAIL("expected primary int storage");
    });
  auto old_bools_builder = ArrayBuilder<Bool>{};
  old_bools_builder.data(true);
  old_bools_builder.data(false);
  old_bools_builder.data(false);
  old_bools_builder.data(true);
  auto new_bools_builder = ArrayBuilder<Bool>{};
  new_bools_builder.data(false);
  new_bools_builder.data(true);
  new_bools_builder.data(true);
  new_bools_builder.data(false);
  auto old_bools = MaskedArray<Array<Data>>{
    Array<Data>{old_bools_builder.finish()}, storage::BitMap{4, true}};
  auto new_bools = MaskedArray<Array<Data>>{
    Array<Data>{new_bools_builder.finish()},
    bitmap({false, true, true, false}),
  };
  merged = with_merged(old_bools, new_bools);
  auto bools = merged.try_as<Bool>();
  REQUIRE(bools.is_some());
  CHECK_EQUAL(*bools->get(0), true);
  CHECK_EQUAL(*bools->get(1), true);
  CHECK_EQUAL(*bools->get(2), true);
  CHECK_EQUAL(*bools->get(3), true);
}

TEST("array merge copies primary string storage before appending "
     "replacements") {
  auto old_builder = ArrayBuilder<String>{};
  old_builder.data(std::string_view{"a"});
  old_builder.data(std::string_view{"bb"});
  old_builder.data(std::string_view{"ccc"});
  old_builder.data(std::string_view{"dddd"});
  auto old = MaskedArray<Array<Data>>{Array<Data>{old_builder.finish()},
                                      storage::BitMap{4, true}};
  auto new_ = MaskedArray<Array<Data>>{
    Array<Data>{Array<String>{
      storage::ConstantStorage<std::string, std::string_view>{4, "new"}}},
    bitmap({false, true, false, true}),
  };
  auto merged = with_merged(old, new_);
  auto strings = merged.try_as<String>();
  REQUIRE(strings.is_some());
  CHECK_EQUAL(*strings->get(0), "a");
  CHECK_EQUAL(*strings->get(1), "new");
  CHECK_EQUAL(*strings->get(2), "ccc");
  CHECK_EQUAL(*strings->get(3), "new");
  match(
    strings->storage(),
    [](storage::DenseStringOffsetStorage const& storage) {
      CHECK_EQUAL(storage.data().length(), 13);
    },
    [](auto const&) {
      FAIL("expected primary string storage");
    });
}

TEST("array merge retains zipped string storage fallback") {
  auto old = MaskedArray<Array<Data>>{
    Array<Data>{Array<String>{
      storage::ConstantStorage<std::string, std::string_view>{4, "old"}}},
    storage::BitMap{4, true},
  };
  auto new_builder = ArrayBuilder<String>{};
  new_builder.data(std::string_view{"unused-0"});
  new_builder.data(std::string_view{"new-1"});
  new_builder.data(std::string_view{"unused-2"});
  new_builder.data(std::string_view{"new-3"});
  auto new_ = MaskedArray<Array<Data>>{Array<Data>{new_builder.finish()},
                                       bitmap({false, true, false, true})};
  auto merged = with_merged(old, new_);
  auto strings = merged.try_as<String>();
  REQUIRE(strings.is_some());
  CHECK_EQUAL(*strings->get(0), "old");
  CHECK_EQUAL(*strings->get(1), "new-1");
  CHECK_EQUAL(*strings->get(2), "old");
  CHECK_EQUAL(*strings->get(3), "new-3");
}

TEST("blob array builder round-trips variable length payloads") {
  auto const a = std::array<std::byte, 1>{std::byte{0x00}};
  auto const b = std::array<std::byte, 3>{std::byte{0xde}, std::byte{0xad},
                                          std::byte{0xff}};
  auto builder = ArrayBuilder<Blob>{};
  builder.data(BlobView{a});
  builder.data(BlobView{b});
  builder.data(BlobView{});
  auto blobs = builder.finish();
  REQUIRE_EQUAL(blobs.length(), 3);
  CHECK_EQUAL(*blobs.get(0), BlobView{a});
  CHECK_EQUAL(*blobs.get(1), BlobView{b});
  CHECK_EQUAL((*blobs.get(2)).size(), 0u);
}

TEST("array merge copies primary blob storage before appending replacements") {
  auto const one = std::array<std::byte, 1>{std::byte{0xa0}};
  auto const two = std::array<std::byte, 2>{std::byte{0xb0}, std::byte{0xb1}};
  auto const three = std::array<std::byte, 3>{std::byte{0xc0}, std::byte{0xc1},
                                              std::byte{0xc2}};
  auto const four = std::array<std::byte, 4>{std::byte{0xd0}, std::byte{0xd1},
                                             std::byte{0xd2}, std::byte{0xd3}};
  auto old_builder = ArrayBuilder<Blob>{};
  old_builder.data(BlobView{one});
  old_builder.data(BlobView{two});
  old_builder.data(BlobView{three});
  old_builder.data(BlobView{four});
  auto old = MaskedArray<Array<Data>>{Array<Data>{old_builder.finish()},
                                      storage::BitMap{4, true}};
  auto const replacement = Blob{std::byte{0xee}, std::byte{0xff}};
  auto new_ = MaskedArray<Array<Data>>{
    Array<Data>{
      Array<Blob>{storage::ConstantStorage<Blob, BlobView>{4, replacement}}},
    bitmap({false, true, false, true}),
  };
  auto merged = with_merged(old, new_);
  auto blobs = merged.try_as<Blob>();
  REQUIRE(blobs.is_some());
  CHECK_EQUAL(*blobs->get(0), BlobView{one});
  CHECK_EQUAL(*blobs->get(1), BlobView{replacement});
  CHECK_EQUAL(*blobs->get(2), BlobView{three});
  CHECK_EQUAL(*blobs->get(3), BlobView{replacement});
  match(
    blobs->storage(),
    [](storage::DenseBlobOffsetStorage const& storage) {
      // 1 + 2 + 3 + 4 copied verbatim, plus one shared copy of the
      // two-byte replacement thanks to `set_same_as`.
      CHECK_EQUAL(storage.data().length(), 12);
    },
    [](auto const&) {
      FAIL("expected primary blob storage");
    });
}

TEST("array merge retains zipped blob storage fallback") {
  auto const old_value = Blob{std::byte{0x01}};
  auto old = MaskedArray<Array<Data>>{
    Array<Data>{
      Array<Blob>{storage::ConstantStorage<Blob, BlobView>{4, old_value}}},
    storage::BitMap{4, true},
  };
  auto const unused
    = std::array<std::byte, 2>{std::byte{0x77}, std::byte{0x88}};
  auto const new_1 = std::array<std::byte, 1>{std::byte{0x11}};
  auto const new_3 = std::array<std::byte, 3>{std::byte{0x31}, std::byte{0x32},
                                              std::byte{0x33}};
  auto new_builder = ArrayBuilder<Blob>{};
  new_builder.data(BlobView{unused});
  new_builder.data(BlobView{new_1});
  new_builder.data(BlobView{unused});
  new_builder.data(BlobView{new_3});
  auto new_ = MaskedArray<Array<Data>>{Array<Data>{new_builder.finish()},
                                       bitmap({false, true, false, true})};
  auto merged = with_merged(old, new_);
  auto blobs = merged.try_as<Blob>();
  REQUIRE(blobs.is_some());
  CHECK_EQUAL(*blobs->get(0), BlobView{old_value});
  CHECK_EQUAL(*blobs->get(1), BlobView{new_1});
  CHECK_EQUAL(*blobs->get(2), BlobView{old_value});
  CHECK_EQUAL(*blobs->get(3), BlobView{new_3});
}

TEST("array merge handles union and concrete inputs in both directions") {
  auto union_builder = ArrayBuilder<Data>{};
  union_builder.data(std::int64_t{1});
  union_builder.data(std::string_view{"old"});
  union_builder.data(std::int64_t{3});
  auto ints_builder = ArrayBuilder<Int>{};
  ints_builder.data(std::int64_t{10});
  ints_builder.data(std::int64_t{20});
  ints_builder.data(std::int64_t{30});
  auto old_union = MaskedArray<Array<Data>>{union_builder.finish(),
                                            storage::BitMap{3, true}};
  auto new_ints = MaskedArray<Array<Data>>{Array<Data>{ints_builder.finish()},
                                           bitmap({false, false, true})};

  auto merged = with_merged(old_union, new_ints);
  auto const* values = tenzir::try_as<UnionArray>(merged);
  REQUIRE(values);
  auto ints = values->get_alternative<Int>();
  REQUIRE(ints.is_some());
  CHECK_EQUAL(*ints->data.get(0), 1);
  CHECK_EQUAL(*ints->data.get(2), 30);
  auto strings = values->get_alternative<String>();
  REQUIRE(strings.is_some());
  CHECK(strings->present.get(1));
  CHECK_EQUAL(*strings->data.get(1), "old");

  auto old_ints_builder = ArrayBuilder<Int>{};
  old_ints_builder.data(std::int64_t{1});
  old_ints_builder.data(std::int64_t{2});
  old_ints_builder.data(std::int64_t{3});
  auto new_union_builder = ArrayBuilder<Data>{};
  new_union_builder.data(std::string_view{"new"});
  new_union_builder.data(std::int64_t{20});
  new_union_builder.data(std::string_view{"unused"});
  auto old_ints = MaskedArray<Array<Data>>{
    Array<Data>{old_ints_builder.finish()}, storage::BitMap{3, true}};
  auto new_union = MaskedArray<Array<Data>>{new_union_builder.finish(),
                                            bitmap({true, true, false})};

  merged = with_merged(old_ints, new_union);
  values = tenzir::try_as<UnionArray>(merged);
  REQUIRE(values);
  ints = values->get_alternative<Int>();
  REQUIRE(ints.is_some());
  CHECK(not ints->present.get(0));
  CHECK(ints->present.get(1));
  CHECK(ints->present.get(2));
  CHECK_EQUAL(*ints->data.get(1), 20);
  CHECK_EQUAL(*ints->data.get(2), 3);
  strings = values->get_alternative<String>();
  REQUIRE(strings.is_some());
  CHECK(strings->present.get(0));
  CHECK_EQUAL(*strings->data.get(0), "new");
}

TEST("array merge keeps plain record and int alternatives separate") {
  auto old_builder = ArrayBuilder<Record>{};
  old_builder.record().field("a").data(std::int64_t{1});
  static_cast<void>(old_builder.record());
  old_builder.record().field("b").null();
  auto new_builder = ArrayBuilder<Int>{};
  new_builder.data(std::int64_t{10});
  new_builder.data(std::int64_t{20});
  new_builder.data(std::int64_t{30});
  auto old = MaskedArray<Array<Data>>{Array<Data>{old_builder.finish()},
                                      storage::BitMap{3, true}};
  auto new_ = MaskedArray<Array<Data>>{Array<Data>{new_builder.finish()},
                                       bitmap({false, true, false})};

  auto merged = with_merged(old, new_);
  match(
    merged.get(0),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record), (std::vector<std::string>{"a"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
  CHECK_EQUAL(as_int(merged.get(1)), 20);
  match(
    merged.get(2),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record), (std::vector<std::string>{"b"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });

  auto old_ints_builder = ArrayBuilder<Int>{};
  old_ints_builder.data(std::int64_t{1});
  old_ints_builder.data(std::int64_t{2});
  old_ints_builder.data(std::int64_t{3});
  auto new_records_builder = ArrayBuilder<Record>{};
  new_records_builder.record().field("unused").data(std::int64_t{10});
  new_records_builder.record().field("new").data(std::int64_t{20});
  new_records_builder.record().field("unused").data(std::int64_t{30});
  old = MaskedArray<Array<Data>>{Array<Data>{old_ints_builder.finish()},
                                 storage::BitMap{3, true}};
  new_ = MaskedArray<Array<Data>>{Array<Data>{new_records_builder.finish()},
                                  bitmap({false, true, false})};

  merged = with_merged(old, new_);
  CHECK_EQUAL(as_int(merged.get(0)), 1);
  match(
    merged.get(1),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record),
                  (std::vector<std::string>{"new"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
  CHECK_EQUAL(as_int(merged.get(2)), 3);
}

TEST("array merge handles one-sided record union alternatives") {
  auto old_builder = ArrayBuilder<Data>{};
  old_builder.record().field("old-a").data(std::int64_t{1});
  old_builder.data(std::string_view{"replace"});
  old_builder.record().field("old-b").null();
  auto new_ints_builder = ArrayBuilder<Int>{};
  new_ints_builder.data(std::int64_t{10});
  new_ints_builder.data(std::int64_t{20});
  new_ints_builder.data(std::int64_t{30});
  auto old
    = MaskedArray<Array<Data>>{old_builder.finish(), storage::BitMap{3, true}};
  auto new_ = MaskedArray<Array<Data>>{Array<Data>{new_ints_builder.finish()},
                                       bitmap({false, true, false})};

  auto merged = with_merged(old, new_);
  match(
    merged.get(0),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record),
                  (std::vector<std::string>{"old-a"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
  CHECK_EQUAL(as_int(merged.get(1)), 20);
  match(
    merged.get(2),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record),
                  (std::vector<std::string>{"old-b"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });

  auto old_ints_builder = ArrayBuilder<Int>{};
  old_ints_builder.data(std::int64_t{1});
  old_ints_builder.data(std::int64_t{2});
  old_ints_builder.data(std::int64_t{3});
  auto new_union_builder = ArrayBuilder<Data>{};
  new_union_builder.data(std::string_view{"unused"});
  new_union_builder.record().field("new").data(std::int64_t{20});
  new_union_builder.data(std::string_view{"unused"});
  old = MaskedArray<Array<Data>>{Array<Data>{old_ints_builder.finish()},
                                 storage::BitMap{3, true}};
  new_ = MaskedArray<Array<Data>>{new_union_builder.finish(),
                                  bitmap({false, true, false})};

  merged = with_merged(old, new_);
  CHECK_EQUAL(as_int(merged.get(0)), 1);
  match(
    merged.get(1),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record),
                  (std::vector<std::string>{"new"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
  CHECK_EQUAL(as_int(merged.get(2)), 3);
}

TEST("array merge recurses through shared structured union alternatives") {
  auto old_builder = ArrayBuilder<Data>{};
  auto old_list = old_builder.list();
  old_list.data(std::int64_t{1});
  old_list.data(std::string_view{"old-list"});
  old_builder.record().field("old").data(std::int64_t{11});
  old_builder.list().data(std::int64_t{3});
  old_builder.record().field("keep").data(std::int64_t{13});
  auto new_builder = ArrayBuilder<Data>{};
  new_builder.list().data(std::string_view{"unused"});
  new_builder.record().field("new").data(std::int64_t{21});
  auto new_list = new_builder.list();
  new_list.data(std::string_view{"new-list"});
  new_list.data(std::int64_t{30});
  new_builder.record().field("unused").data(std::int64_t{23});
  auto old
    = MaskedArray<Array<Data>>{old_builder.finish(), storage::BitMap{4, true}};
  auto new_ = MaskedArray<Array<Data>>{new_builder.finish(),
                                       bitmap({false, true, true, false})};

  auto merged = with_merged(old, new_);
  match(
    merged.get(0),
    [](RowView<List> list) {
      REQUIRE_EQUAL(list.length(), 2);
      CHECK_EQUAL(as_int(list.get(0)), 1);
      CHECK_EQUAL(as_string(list.get(1)), "old-list");
    },
    [](auto) {
      FAIL("expected a list row");
    });
  match(
    merged.get(1),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record),
                  (std::vector<std::string>{"new"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
  match(
    merged.get(2),
    [](RowView<List> list) {
      REQUIRE_EQUAL(list.length(), 2);
      CHECK_EQUAL(as_string(list.get(0)), "new-list");
      CHECK_EQUAL(as_int(list.get(1)), 30);
    },
    [](auto) {
      FAIL("expected a list row");
    });
  match(
    merged.get(3),
    [](RowView<Record> record) {
      CHECK_EQUAL(record_field_names(record),
                  (std::vector<std::string>{"keep"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
}

TEST("array merge aligns heterogeneous list values by row") {
  auto old_builder = ArrayBuilder<List>{};
  auto old_0 = old_builder.list();
  old_0.data(std::int64_t{1});
  old_0.data(std::string_view{"old-0"});
  auto old_1 = old_builder.list();
  old_1.data(std::int64_t{2});
  old_1.data(std::string_view{"old-1"});
  auto new_builder = ArrayBuilder<List>{};
  auto new_0 = new_builder.list();
  new_0.data(std::string_view{"unused"});
  new_0.data(std::int64_t{10});
  auto new_1 = new_builder.list();
  new_1.data(std::string_view{"new-1"});
  new_1.data(std::int64_t{20});
  auto old = MaskedArray<Array<Data>>{Array<Data>{old_builder.finish()},
                                      storage::BitMap{2, true}};
  auto new_ = MaskedArray<Array<Data>>{Array<Data>{new_builder.finish()},
                                       bitmap({false, true})};

  auto merged = with_merged(old, new_);
  auto lists = merged.try_as<List>();
  REQUIRE(lists);
  REQUIRE_EQUAL(lists->get(0).length(), 2);
  CHECK_EQUAL(as_int(lists->get(0).get(0)), 1);
  CHECK_EQUAL(as_string(lists->get(0).get(1)), "old-0");
  REQUIRE_EQUAL(lists->get(1).length(), 2);
  CHECK_EQUAL(as_string(lists->get(1).get(0)), "new-1");
  CHECK_EQUAL(as_int(lists->get(1).get(1)), 20);
}

TEST("array merge rebuilds lists with shifted row boundaries") {
  auto old_builder = ArrayBuilder<List>{};
  auto old_0 = old_builder.list();
  old_0.data(std::int64_t{1});
  old_0.data(std::string_view{"old-0"});
  old_builder.list().data(std::int64_t{2});
  auto new_builder = ArrayBuilder<List>{};
  new_builder.list().data(std::int64_t{10});
  auto new_1 = new_builder.list();
  new_1.data(std::string_view{"new-1"});
  new_1.data(std::int64_t{20});
  auto old = MaskedArray<Array<Data>>{Array<Data>{old_builder.finish()},
                                      storage::BitMap{2, true}};
  auto new_ = MaskedArray<Array<Data>>{Array<Data>{new_builder.finish()},
                                       bitmap({false, true})};

  auto merged = with_merged(old, new_);
  auto lists = merged.try_as<List>();
  REQUIRE(lists);
  REQUIRE_EQUAL(lists->get(0).length(), 2);
  CHECK_EQUAL(as_int(lists->get(0).get(0)), 1);
  CHECK_EQUAL(as_string(lists->get(0).get(1)), "old-0");
  REQUIRE_EQUAL(lists->get(1).length(), 2);
  CHECK_EQUAL(as_string(lists->get(1).get(0)), "new-1");
  CHECK_EQUAL(as_int(lists->get(1).get(1)), 20);
}

TEST("array merge preserves absent rows and identity selections") {
  auto old_source = ArrayBuilder<Record>{};
  old_source.record().field("x").data(std::int64_t{1});
  old_source.record().field("x").data(std::int64_t{2});
  old_source.record().field("x").data(std::int64_t{3});
  auto old_x = *old_source.finish().field("x");
  old_x.present = bitmap({true, false, true});
  auto new_source = ArrayBuilder<Record>{};
  new_source.record().field("x").data(std::string_view{"a"});
  new_source.record().field("x").data(std::string_view{"b"});
  new_source.record().field("x").data(std::string_view{"c"});
  auto new_x = *new_source.finish().field("x");
  new_x.present = bitmap({false, false, true});

  auto merged = with_merged(old_x, new_x);
  auto const* alternatives = tenzir::try_as<UnionArray>(merged);
  REQUIRE(alternatives);
  auto ints = alternatives->get_alternative<Int>();
  REQUIRE(ints.is_some());
  CHECK(ints->present.get(0));
  CHECK(not ints->present.get(1));
  CHECK(not ints->present.get(2));
  auto strings = alternatives->get_alternative<String>();
  REQUIRE(strings.is_some());
  CHECK(not strings->present.get(0));
  CHECK(not strings->present.get(1));
  CHECK(strings->present.get(2));

  auto all_old = new_x;
  all_old.present = storage::BitMap{3, false};
  auto old_identity = with_merged(old_x, all_old);
  REQUIRE(old_identity.try_as<Int>().is_some());
  auto all_new = new_x;
  all_new.present = storage::BitMap{3, true};
  auto new_identity = with_merged(old_x, all_new);
  REQUIRE(new_identity.try_as<String>().is_some());
}

TEST("record array with_field replaces list columns") {
  auto old_lists_builder = ArrayBuilder<List>{};
  auto old_0 = old_lists_builder.list();
  old_0.data(std::int64_t{1});
  old_0.data(std::int64_t{2});
  old_lists_builder.list().data(std::int64_t{3});
  static_cast<void>(old_lists_builder.list());
  auto outer = Array<Record>::make_empty(3).with_field_overwrite(
    "xs", MaskedArray<Array<Data>>{
            Array<Data>{old_lists_builder.finish()},
            storage::BitMap{3, true},
          });
  auto new_lists_builder = ArrayBuilder<List>{};
  new_lists_builder.list().data(std::int64_t{10});
  auto new_1 = new_lists_builder.list();
  new_1.data(std::int64_t{20});
  new_1.data(std::int64_t{21});
  new_lists_builder.list().data(std::int64_t{30});
  auto updated = outer.with_field_overwrite(
    "xs", MaskedArray<Array<Data>>{
            Array<Data>{new_lists_builder.finish()},
            bitmap({false, true, false}),
          });

  auto xs_field = updated.field("xs");
  REQUIRE(xs_field.is_some());
  auto xs = xs_field->data.try_as<List>();
  REQUIRE(xs);
  CHECK(not xs_field->present.get(0));
  CHECK(xs_field->present.get(1));
  CHECK(not xs_field->present.get(2));
  CHECK_EQUAL(xs->get(0).length(), 1);
  CHECK_EQUAL(as_int(xs->get(0).get(0)), 10);
  CHECK_EQUAL(xs->get(1).length(), 2);
  CHECK_EQUAL(as_int(xs->get(1).get(0)), 20);
  CHECK_EQUAL(as_int(xs->get(1).get(1)), 21);
  CHECK_EQUAL(xs->get(2).length(), 1);
  CHECK_EQUAL(as_int(xs->get(2).get(0)), 30);
}

TEST("record array with_field replaces records inside lists") {
  auto old_lists_builder = ArrayBuilder<List>{};
  old_lists_builder.list().record().field("old").data(std::int64_t{1});
  old_lists_builder.list().record().field("old").data(std::int64_t{2});
  auto outer = Array<Record>::make_empty(2).with_field_overwrite(
    "xs", MaskedArray<Array<Data>>{
            Array<Data>{old_lists_builder.finish()},
            storage::BitMap{2, true},
          });
  auto new_lists_builder = ArrayBuilder<List>{};
  new_lists_builder.list().record().field("new").data(std::int64_t{10});
  new_lists_builder.list().record().field("new").data(std::int64_t{20});
  auto updated = outer.with_field_overwrite(
    "xs", MaskedArray<Array<Data>>{
            Array<Data>{new_lists_builder.finish()},
            bitmap({false, true}),
          });

  auto xs_field = updated.field("xs");
  REQUIRE(xs_field.is_some());
  auto xs = xs_field->data.try_as<List>();
  REQUIRE(xs);
  REQUIRE_EQUAL(xs->get(0).length(), 1);
  match(
    xs->get(0).get(0),
    [](RowView<Record> row) {
      CHECK_EQUAL(record_field_names(row), (std::vector<std::string>{"new"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
  REQUIRE_EQUAL(xs->get(1).length(), 1);
  match(
    xs->get(1).get(0),
    [](RowView<Record> row) {
      CHECK_EQUAL(record_field_names(row), (std::vector<std::string>{"new"}));
    },
    [](auto) {
      FAIL("expected a record row");
    });
}

TEST("record array with_field replaces the field for an empty update") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  auto outer = builder.finish();
  auto replacement_builder = ArrayBuilder<Record>{};
  replacement_builder.record().field("x").data(std::int64_t{10});
  replacement_builder.record().field("x").data(std::int64_t{20});
  auto replacement = *replacement_builder.finish().field("x");
  replacement.present = storage::BitMap{2, false};
  auto updated = outer.with_field_overwrite("x", std::move(replacement));
  auto x = updated.field("x");
  REQUIRE(x.is_some());
  CHECK(not x->present.get(0));
  CHECK(not x->present.get(1));
  auto values = x->data.try_as<Int>();
  REQUIRE(values.is_some());
  CHECK_EQUAL(*values->get(0), 10);
  CHECK_EQUAL(*values->get(1), 20);
}

TEST("record array without_fields removes a top-level field") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  auto row = builder.record();
  row.field("x").data(std::int64_t{2});
  row.field("y").data(std::int64_t{3});
  auto arr = builder.finish();

  auto names = std::array<std::string_view, 1>{"x"};
  auto updated = arr.without_fields(names, storage::BitMap{arr.length(), true});
  CHECK_EQUAL(updated.length(), 2);

  auto row1_names = record_field_names(updated.get(1));
  REQUIRE_EQUAL(row1_names.size(), 1u);
  CHECK_EQUAL(row1_names[0], "y");

  CHECK(not updated.field("x"));

  auto y = updated.field("y");
  CHECK(y->present.get(1));
  auto y_ints = y->data.try_as<Int>();
  REQUIRE(y_ints.is_some());
  CHECK_EQUAL(*y_ints->get(1), 3);
}

TEST("record array without_fields ignores unknown names") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  auto arr = builder.finish();

  auto names = std::array<std::string_view, 1>{"nope"};
  auto updated = arr.without_fields(names, storage::BitMap{arr.length(), true});
  CHECK_EQUAL(updated.length(), 1);
  auto updated_names = record_field_names(updated.get(0));
  REQUIRE_EQUAL(updated_names.size(), 1u);
  CHECK_EQUAL(updated_names[0], "x");
  auto alias = arr;
  auto moved = std::move(alias).without_fields(names, storage::BitMap{1, true});
  CHECK(&*as<storage::RecordStorage>(moved.storage())
        == &*as<storage::RecordStorage>(arr.storage()));
}

TEST("record array without_fields preserves heterogeneous shapes") {
  auto builder = ArrayBuilder<Record>{};
  auto row0 = builder.record();
  row0.field("a").data(std::int64_t{1});
  row0.field("z").data(std::int64_t{10});
  auto row1 = builder.record();
  row1.field("b").data(std::int64_t{2});
  row1.field("z").data(std::int64_t{20});
  auto arr = builder.finish();

  auto names = std::array<std::string_view, 1>{"z"};
  auto updated = arr.without_fields(names, storage::BitMap{arr.length(), true});
  CHECK_EQUAL(updated.length(), 2);

  auto row0_names = record_field_names(updated.get(0));
  REQUIRE_EQUAL(row0_names.size(), 1u);
  CHECK_EQUAL(row0_names[0], "a");

  auto row1_names = record_field_names(updated.get(1));
  REQUIRE_EQUAL(row1_names.size(), 1u);
  CHECK_EQUAL(row1_names[0], "b");
}

TEST("record array without_fields drops a field present on only some rows") {
  auto builder = ArrayBuilder<Record>{};
  auto row0 = builder.record();
  row0.field("a").data(std::int64_t{1});
  row0.field("b").data(std::int64_t{2});
  auto row1 = builder.record();
  row1.field("a").data(std::int64_t{3});
  auto arr = builder.finish();

  auto names = std::array<std::string_view, 1>{"b"};
  auto updated = arr.without_fields(names, storage::BitMap{arr.length(), true});
  CHECK_EQUAL(updated.length(), 2);

  auto row0_names = record_field_names(updated.get(0));
  REQUIRE_EQUAL(row0_names.size(), 1u);
  CHECK_EQUAL(row0_names[0], "a");

  auto row1_names = record_field_names(updated.get(1));
  REQUIRE_EQUAL(row1_names.size(), 1u);
  CHECK_EQUAL(row1_names[0], "a");
}

TEST("record array without_fields removes multiple fields at once") {
  auto builder = ArrayBuilder<Record>{};
  auto row = builder.record();
  row.field("a").data(std::int64_t{1});
  row.field("b").data(std::int64_t{2});
  row.field("c").data(std::int64_t{3});
  auto arr = builder.finish();

  auto names = std::array<std::string_view, 2>{"a", "c"};
  auto updated = arr.without_fields(names, storage::BitMap{arr.length(), true});
  CHECK_EQUAL(updated.length(), 1);

  auto updated_names = record_field_names(updated.get(0));
  REQUIRE_EQUAL(updated_names.size(), 1u);
  CHECK_EQUAL(updated_names[0], "b");

  CHECK(not updated.field("a"));
  CHECK(not updated.field("c"));
}

TEST("record array without_fields composes with with_field") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  auto arr = builder.finish();

  auto dropped_names = std::array<std::string_view, 1>{"x"};
  auto dropped
    = arr.without_fields(dropped_names, storage::BitMap{arr.length(), true});

  auto replacement = ArrayBuilder<Record>{};
  replacement.record().field("x").data(std::int64_t{99});
  auto new_x = *replacement.finish().field("x");

  auto updated = dropped.with_field_overwrite("x", new_x);
  auto updated_names = record_field_names(updated.get(0));
  REQUIRE_EQUAL(updated_names.size(), 1u);
  CHECK_EQUAL(updated_names[0], "x");

  auto x = updated.field("x");
  CHECK(x->present.get(0));
  auto x_ints = x->data.try_as<Int>();
  REQUIRE(x_ints.is_some());
  CHECK_EQUAL(*x_ints->get(0), 99);
}

TEST("record array without_fields on the empty array") {
  auto arr = Array<Record>::make_empty(3);
  auto names = std::array<std::string_view, 1>{"x"};
  auto updated = arr.without_fields(names, storage::BitMap{arr.length(), true});
  CHECK_EQUAL(updated.length(), 3);
  for (auto i = storage::Index{0}; i < 3; ++i) {
    auto names_at_row = record_field_names(updated.get(i));
    CHECK_EQUAL(names_at_row.size(), 0u);
  }
}

TEST("record array empty factory produces zero fields at requested length") {
  auto arr = Array<Record>::make_empty(3);
  CHECK_EQUAL(arr.length(), 3);
  for (auto i = storage::Index{0}; i < 3; ++i) {
    auto names = record_field_names(arr.get(i));
    CHECK_EQUAL(names.size(), 0u);
  }
}

TEST("record array empty composes with with_field to build fields") {
  auto arr = Array<Record>::make_empty(2);
  auto source = ArrayBuilder<Record>{};
  source.record().field("x").data(std::int64_t{1});
  source.record().field("x").data(std::int64_t{2});
  auto x_column = *source.finish().field("x");
  auto updated = arr.with_field_overwrite("x", x_column);
  CHECK_EQUAL(updated.length(), 2);
  auto names0 = record_field_names(updated.get(0));
  REQUIRE_EQUAL(names0.size(), 1u);
  CHECK_EQUAL(names0[0], "x");
}

TEST("data array builder preserves earlier values once an alternative is "
     "later backfilled with none") {
  // Regression test: `x`'s first value (`1`) is written before this
  // alternative's builder ever needs an offset array (no `.none()` has
  // happened yet). Switching to a different alternative for the second row
  // then calls `.none()` on `x`'s builder for the first time, which must
  // retroactively record row 0's offset -- losing it would silently corrupt
  // `x`'s reported value or crash on read-back.
  auto builder = ArrayBuilder<Data>{};
  builder.data(std::int64_t{1});
  builder.data(2.5);
  auto arr = builder.finish();
  CHECK_EQUAL(arr.length(), 2);
  match(
    arr,
    [](const UnionArray& u) {
      auto int_alt = u.get_alternative<Int>();
      REQUIRE(int_alt.is_some());
      CHECK(int_alt->present.get(0));
      CHECK(not int_alt->present.get(1));
      CHECK_EQUAL(int_alt->data.length(), 2);
      CHECK_EQUAL(*int_alt->data.get(0), 1);
    },
    [](const auto&) {
      REQUIRE(false);
    });
}

namespace {

template <class T>
concept has_list_layout = requires(T const& array) {
  array.values();
  array.spans();
};
static_assert(not has_list_layout<Array<List>>);
static_assert(has_list_layout<storage::ListStorage>);

template <structured_type T>
auto constant_array(storage::Index length, T value) -> Array<T> {
  return Array<T>{
    storage::ConstantStorage<T, RowView<T>>{length, std::move(value)}};
}

} // namespace

TEST("record array empty_where fills rows the record alternative skipped") {
  // Regression test: a `UnionArray`'s `Record` alternative spans every row,
  // but the rows outside its `present` mask carry the absent shape (-1).
  // Taking the alternative and dropping `present` left those rows unreadable:
  // `Array<Record>::get` asserts on a valid shape index.
  auto builder = UnionArrayBuilder{};
  builder.record().field("x").data(std::int64_t{1});
  builder.data(std::int64_t{2});
  builder.record().field("y").data(std::int64_t{3});
  auto values = builder.finish();
  auto alt = values.get_alternative<Record>();
  REQUIRE(alt.is_some());
  CHECK(not alt->present.get(1));
  auto absent = alt->present.make_inverted();
  auto records = std::move(alt->data).empty_where(std::move(absent));
  REQUIRE_EQUAL(records.length(), 3);

  auto row0 = record_field_names(records.get(0));
  REQUIRE_EQUAL(row0.size(), 1u);
  CHECK_EQUAL(row0[0], "x");

  CHECK_EQUAL(record_field_names(records.get(1)).size(), 0u);

  auto row2 = record_field_names(records.get(2));
  REQUIRE_EQUAL(row2.size(), 1u);
  CHECK_EQUAL(row2[0], "y");
}

TEST("record array empty_where empties selected rows and keeps the others") {
  auto builder = ArrayBuilder<Record>{};
  auto row0 = builder.record();
  row0.field("a").data(std::int64_t{1});
  row0.field("b").data(std::int64_t{2});
  builder.record().field("a").data(std::int64_t{3});
  auto arr = builder.finish();

  auto updated = arr.empty_where(bitmap({true, false}));
  CHECK_EQUAL(updated.length(), 2);
  CHECK_EQUAL(record_field_names(updated.get(0)).size(), 0u);

  auto row1 = record_field_names(updated.get(1));
  REQUIRE_EQUAL(row1.size(), 1u);
  CHECK_EQUAL(row1[0], "a");

  // The emptied row must no longer be present in any field column, while the
  // untouched row keeps its value.
  auto a = updated.field("a");
  REQUIRE(a.is_some());
  CHECK(not a->present.get(0));
  CHECK(a->present.get(1));
  auto a_ints = a->data.try_as<Int>();
  REQUIRE(a_ints.is_some());
  CHECK_EQUAL(*a_ints->get(1), 3);

  auto b = updated.field("b");
  REQUIRE(b.is_some());
  CHECK(not b->present.get(0));
}

TEST("record array empty_where handles constant masks") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  auto arr = builder.finish();

  auto none = arr.empty_where(storage::BitMap{arr.length(), false});
  CHECK_EQUAL(none.length(), 2);
  auto kept = record_field_names(none.get(0));
  REQUIRE_EQUAL(kept.size(), 1u);
  CHECK_EQUAL(kept[0], "x");

  auto all = arr.empty_where(storage::BitMap{arr.length(), true});
  CHECK_EQUAL(all.length(), 2);
  for (auto i = storage::Index{0}; i < all.length(); ++i) {
    CHECK_EQUAL(record_field_names(all.get(i)).size(), 0u);
  }
  CHECK(not all.field("x"));
}

TEST("record array empty_where expands constant record storage") {
  auto arr = constant_array(2, Record{{"x", Int{1}}});
  auto updated = arr.empty_where(bitmap({true, false}));
  CHECK(is<storage::RecordStorage>(updated.storage()));
  CHECK_EQUAL(record_field_names(updated.get(0)).size(), 0u);
  auto row1 = record_field_names(updated.get(1));
  REQUIRE_EQUAL(row1.size(), 1u);
  CHECK_EQUAL(row1[0], "x");
  // The source is untouched.
  CHECK_EQUAL(record_field_names(arr.get(0)).size(), 1u);
}

TEST("record array empty_where detaches shared storage") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  auto arr = builder.finish();
  auto alias = arr;
  auto updated = std::move(arr).empty_where(bitmap({true, false}));
  CHECK_EQUAL(record_field_names(updated.get(0)).size(), 0u);

  auto alias_names = record_field_names(alias.get(0));
  REQUIRE_EQUAL(alias_names.size(), 1u);
  CHECK_EQUAL(alias_names[0], "x");
  auto alias_x = alias.field("x");
  REQUIRE(alias_x.is_some());
  CHECK(alias_x->present.get(0));
  auto alias_ints = alias_x->data.try_as<Int>();
  REQUIRE(alias_ints.is_some());
  CHECK_EQUAL(*alias_ints->get(0), 1);
}

TEST("structured constants borrow recursive owning values") {
  auto record
    = Record{{"z", List{Int{42}, Null{}, String{"hello"}}}, {"a", Record{}}};
  auto source = constant_array(3, record);
  auto alias = source;
  CHECK(&source.storage() != &alias.storage());
  auto names = std::vector<std::string>{"z", "a"};
  CHECK_EQUAL(record_field_names(source.get(2)), names);
  auto field = source.field("z");
  REQUIRE(field);
  CHECK_EQUAL(field->present.true_count(), 3);
  auto list = field->data.get_alternative<List>();
  REQUIRE(list);
  CHECK(
    (is<storage::ConstantStorage<List, RowView<List>>>(list->data.storage())));
  CHECK_EQUAL(list->data.get(1).length(), 3);
  CHECK(equal(list->data.get(1).get(0), RowView<Data>{RowView<Int>{42}}));
  auto iterator = source.get(0).begin();
  CHECK_EQUAL((*iterator).first, "z");
  ++iterator;
  CHECK_EQUAL((*iterator).first, "a");
  auto primary = source.to_primary();
  CHECK(is<storage::RecordStorage>(primary.storage()));
  for (auto i = storage::Index{0}; i < source.length(); ++i) {
    CHECK(equal(RowView<Data>{source.get(i)}, RowView<Data>{primary.get(i)}));
  }
  record.emplace("later", Bool{true});
  CHECK(not source.field("later"));
  auto detached = source.as_unique();
  CHECK(&source.storage() != &detached.storage());
  CHECK(equal(RowView<Data>{source.get(0)}, RowView<Data>{detached.get(0)}));
  auto representation = std::move(alias).storage();
  CHECK_EQUAL(source.length(), 3);
  CHECK_EQUAL(match(representation,
                    [](auto const& physical) {
                      return physical.length();
                    }),
              3);
}

TEST("constant lists preserve nested views through erasure and masks") {
  auto value = List{String{"borrowed"}, Record{{"null", Null{}}}, List{},
                    Blob{std::byte{1}, std::byte{2}}};
  auto source = constant_array(3, value);
  auto const& physical
    = as<storage::ConstantStorage<List, RowView<List>>>(source.storage());
  auto row = source.get(2);
  auto string = as<RowView<String>>(row.get(0));
  CHECK_EQUAL((*string).data(), as<String>(physical.value()[0]).data());
  auto blob = as<RowView<Blob>>(row.get(3));
  static_assert(std::same_as<decltype(*blob), BlobView const&>);
  CHECK_EQUAL((*blob).data(), as<Blob>(physical.value()[3]).data());
  auto it = source.get(1).begin();
  CHECK(equal(*it, row.get(0)));
  auto erased = ErasedArray{source};
  CHECK(equal(erased.get(2), RowView<Data>{row}));
  auto data = Array<Data>{source};
  auto primary = source.to_primary();
  CHECK(equal(data.get(1), RowView<Data>{primary.get(1)}));
  auto builder = ArrayBuilder<Data>{};
  append_row(builder, data.get(0));
  CHECK(equal(builder.finish().get(0), data.get(0)));
  auto mask = storage::BitMap::Mutable{3};
  mask.set(1, true);
  auto nullable = data.null_where(std::move(mask).finish());
  CHECK(equal(nullable.get(0), data.get(0)));
  CHECK(is<RowView<Null>>(nullable.get(1)));
  CHECK(equal(nullable.get(2), data.get(2)));
}

TEST("equal nova rows have equal hashes") {
  auto lhs = ArrayBuilder<Data>{};
  lhs.data(int64_t{0});
  lhs.data(int64_t{-42});
  lhs.data(uint64_t{9'007'199'254'740'992});
  auto lhs_record = lhs.record();
  lhs_record.field("a").data(int64_t{1});
  lhs_record.field("b").data(std::string_view{"x"});
  auto lhs_list = lhs.list();
  lhs_list.data(int64_t{1});
  lhs_list.data(std::string_view{"x"});
  auto rhs = ArrayBuilder<Data>{};
  rhs.data(0.0);
  rhs.data(-42.0);
  rhs.data(9'007'199'254'740'992.0);
  auto rhs_record = rhs.record();
  rhs_record.field("b").data(std::string_view{"x"});
  rhs_record.field("a").data(1.0);
  auto rhs_list = rhs.list();
  rhs_list.data(uint64_t{1});
  rhs_list.data(std::string_view{"x"});
  auto lhs_values = lhs.finish();
  auto rhs_values = rhs.finish();
  for (auto i = storage::Index{0}; i < lhs_values.length(); ++i) {
    REQUIRE(equal(lhs_values.get(i), rhs_values.get(i)));
    CHECK_EQUAL(hash(lhs_values.get(i)), hash(rhs_values.get(i)));
  }
}

TEST("nova NaNs compare unequal") {
  auto lhs = ArrayBuilder<Data>{};
  lhs.data(std::numeric_limits<double>::quiet_NaN());
  auto rhs = ArrayBuilder<Data>{};
  rhs.data(-std::numeric_limits<double>::quiet_NaN());
  CHECK(not equal(lhs.finish().get(0), rhs.finish().get(0)));
}

TEST("nova NaNs are equivalent and hash alike") {
  auto lhs = ArrayBuilder<Data>{};
  lhs.data(std::numeric_limits<double>::quiet_NaN());
  lhs.list().data(std::numeric_limits<double>::quiet_NaN());
  lhs.record().field("a").data(std::numeric_limits<double>::quiet_NaN());
  auto rhs = ArrayBuilder<Data>{};
  rhs.data(-std::numeric_limits<double>::quiet_NaN());
  rhs.list().data(-std::numeric_limits<double>::quiet_NaN());
  rhs.record().field("a").data(-std::numeric_limits<double>::quiet_NaN());
  auto const l = lhs.finish();
  auto const r = rhs.finish();
  for (auto i = storage::Index{0}; i < l.length(); ++i) {
    CHECK(not equal(l.get(i), r.get(i)));
    CHECK(equivalent(l.get(i), r.get(i)));
    CHECK(equivalent(l.get(i), l.get(i)));
    CHECK_EQUAL(hash(l.get(i)), hash(r.get(i)));
  }
  // Otherwise, `equivalent` agrees with `equal`.
  auto other = ArrayBuilder<Data>{};
  other.data(int64_t{1});
  other.data(1.0);
  other.data(std::numeric_limits<double>::quiet_NaN());
  auto const o = other.finish();
  CHECK(equivalent(o.get(0), o.get(1)));
  CHECK(not equivalent(o.get(0), o.get(2)));
}

TEST("hash_rows combines per-row hashes of the selected rows") {
  // A typed column and a union column, with an unselected row in between.
  auto ints = ArrayBuilder<Data>{};
  ints.data(int64_t{1});
  ints.data(int64_t{2});
  ints.data(int64_t{3});
  auto mixed = ArrayBuilder<Data>{};
  mixed.data(std::string_view{"a"});
  mixed.data(2.0);
  mixed.null();
  auto const first = ints.finish();
  auto const second = mixed.finish();
  auto builder = storage::BitMap::Builder{};
  builder.emplace_back(true);
  builder.emplace_back(false);
  builder.emplace_back(true);
  auto const rows = std::move(builder).finish();
  auto hashes = std::vector<uint64_t>(2, 0);
  hash_rows(first, rows, hashes);
  hash_rows(second, rows, hashes);
  auto i = size_t{0};
  for (auto row : {storage::Index{0}, storage::Index{2}}) {
    auto expected
      = tenzir::hash(uint64_t{0}, static_cast<uint64_t>(hash(first.get(row))));
    expected
      = tenzir::hash(expected, static_cast<uint64_t>(hash(second.get(row))));
    CHECK_EQUAL(hashes[i++], expected);
  }
}

TEST("empty structured constants and zero row field lookup") {
  for (auto length :
       {storage::Index{0}, storage::Index{1}, storage::Index{3}}) {
    auto lists = constant_array(length, List{});
    auto records = constant_array(length, Record{{"null", Null{}}});
    CHECK_EQUAL(lists.to_primary().length(), length);
    CHECK_EQUAL(records.to_primary().length(), length);
    auto field = records.field("null");
    REQUIRE(field);
    CHECK_EQUAL(field->data.length(), length);
    CHECK_EQUAL(field->present.true_count(), length);
    CHECK(not records.field("missing"));
    if (length > 0) {
      CHECK(lists.get(0).begin() == lists.get(0).end());
      CHECK(is<RowView<Null>>(field->data.get(0)));
    }
  }
}

TEST("constant record updates materialize and detach") {
  auto source = constant_array(3, Record{{"z", Int{1}}, {"a", Null{}}});
  auto alias = source;
  auto mask = storage::BitMap::Mutable{3};
  mask.set(1, true);
  auto update
    = std::array<std::pair<std::string_view, MaskedArray<Array<Data>>>, 1>{
      {{"z", {repeat(Data{Int{7}}, 3), std::move(mask).finish()}}}};
  auto updated = source.with_fields(Array<Record>::from_fields(update));
  CHECK(is<storage::RecordStorage>(updated.storage()));
  CHECK_EQUAL(*as<RowView<Int>>(updated.field("z")->data.get(0)), 1);
  CHECK_EQUAL(*as<RowView<Int>>(updated.field("z")->data.get(1)), 7);
  CHECK_EQUAL(*as<RowView<Int>>(alias.field("z")->data.get(1)), 1);
  auto extracted = std::move(source).dangerously_extract_field("z");
  REQUIRE(extracted);
  CHECK_EQUAL(*as<RowView<Int>>(extracted->data.get(2)), 1);
  auto names = std::array<std::string_view, 1>{"z"};
  auto removed = alias.without_fields(names, storage::BitMap{3, true});
  CHECK_EQUAL(record_field_names(removed.get(1)),
              std::vector<std::string>{"a"});
  CHECK(alias.field("z"));
}

namespace {

using NamedField = std::pair<std::string_view, MaskedArray<Array<Data>>>;

auto int_at(Array<Record> const& records, std::string_view name,
            storage::Index row) -> std::int64_t {
  auto field = records.field(name);
  REQUIRE(field);
  REQUIRE(field->present.get(row));
  return *as<RowView<Int>>(field->data.get(row));
}

auto names_at(Array<Record> const& records, storage::Index row)
  -> std::vector<std::string> {
  return record_field_names(records.get(row));
}

} // namespace

TEST("record from_fields gives each row the fields its masks select") {
  auto const fields = std::array{
    NamedField{"a", {repeat(Data{Int{1}}, 3), bitmap({true, false, true})}},
    NamedField{"b", {repeat(Data{Int{2}}, 3), bitmap({true, true, false})}},
  };
  auto records = Array<Record>::from_fields(fields);
  REQUIRE_EQUAL(records.length(), 3);
  CHECK_EQUAL(names_at(records, 0), (std::vector<std::string>{"a", "b"}));
  CHECK_EQUAL(names_at(records, 1), (std::vector<std::string>{"b"}));
  CHECK_EQUAL(names_at(records, 2), (std::vector<std::string>{"a"}));
}

TEST("record from_fields overwrites a repeated name where it is present") {
  auto const fields = std::array{
    NamedField{"x", {repeat(Data{Int{1}}, 2), bitmap({true, true})}},
    NamedField{"y", {repeat(Data{Int{2}}, 2), bitmap({true, true})}},
    NamedField{"x", {repeat(Data{Int{3}}, 2), bitmap({false, true})}},
  };
  auto records = Array<Record>::from_fields(fields);
  CHECK_EQUAL(names_at(records, 0), (std::vector<std::string>{"x", "y"}));
  CHECK_EQUAL(names_at(records, 1), (std::vector<std::string>{"x", "y"}));
  CHECK_EQUAL(int_at(records, "x", 0), 1);
  CHECK_EQUAL(int_at(records, "x", 1), 3);
}

TEST("record with_fields keeps each row's own field order") {
  auto source = constant_array(2, Record{{"x", Int{1}}, {"y", Int{2}}});
  auto alias = source;
  // Row 0 overwrites `y` and adds `z, w`; row 1 adds `w, z`.
  auto builder = ArrayBuilder<Record>{};
  {
    auto r = builder.record();
    r.field("z").data(std::int64_t{11});
    r.field("y").data(std::int64_t{10});
    r.field("w").data(std::int64_t{12});
  }
  {
    auto r = builder.record();
    r.field("w").data(std::int64_t{13});
    r.field("z").data(std::int64_t{14});
  }
  auto other = builder.finish();
  auto merged = source.with_fields(other);
  CHECK_EQUAL(names_at(merged, 0),
              (std::vector<std::string>{"x", "y", "z", "w"}));
  CHECK_EQUAL(names_at(merged, 1),
              (std::vector<std::string>{"x", "y", "w", "z"}));
  CHECK_EQUAL(int_at(merged, "y", 0), 10);
  CHECK_EQUAL(int_at(merged, "y", 1), 2);
  CHECK_EQUAL(int_at(merged, "z", 0), 11);
  CHECK_EQUAL(int_at(merged, "z", 1), 14);
  CHECK_EQUAL(int_at(merged, "w", 1), 13);
  // The constant source is left untouched.
  CHECK_EQUAL(names_at(alias, 0), (std::vector<std::string>{"x", "y"}));
  CHECK_EQUAL(int_at(alias, "y", 0), 2);
}

TEST("structured merges accept every physical representation pair") {
  auto check = []<structured_type T>(T old_value, T new_value) {
    for (auto old_primary : {false, true}) {
      for (auto new_primary : {false, true}) {
        auto old = constant_array(3, old_value);
        auto replacement = constant_array(3, new_value);
        if (old_primary) {
          old = old.to_primary();
        }
        if (new_primary) {
          replacement = replacement.to_primary();
        }
        auto mask = storage::BitMap::Mutable{3};
        mask.set(1, true);
        auto result
          = with_merged({Array<Data>{old}, storage::BitMap{3, true}},
                        {Array<Data>{replacement}, std::move(mask).finish()});
        CHECK(equal(result.get(0), RowView<Data>{old.get(0)}));
        CHECK(equal(result.get(1), RowView<Data>{replacement.get(1)}));
        CHECK(equal(result.get(2), RowView<Data>{old.get(2)}));
      }
    }
  };
  check(List{Int{1}}, List{Record{{"nested", List{}}}, Null{}});
  check(Record{{"z", List{Int{1}}}},
        Record{{"a", Null{}}, {"z", List{Int{2}}}});
}

TEST("constant record removal preserves unselected rows") {
  auto source = constant_array(3, Record{{"z", Int{1}}, {"a", Null{}}});
  auto mask = storage::BitMap::Mutable{3};
  mask.set(1, true);
  auto names = std::array<std::string_view, 1>{"z"};
  auto removed = source.without_fields(names, std::move(mask).finish());
  auto original_names = std::vector<std::string>{"z", "a"};
  CHECK_EQUAL(record_field_names(removed.get(0)), original_names);
  CHECK_EQUAL(record_field_names(removed.get(1)),
              std::vector<std::string>{"a"});
  CHECK_EQUAL(record_field_names(removed.get(2)), original_names);
  REQUIRE(removed.field("z"));
  CHECK(not removed.field("z")->present.get(1));
  CHECK(removed.field("z")->present.get(2));
  CHECK_EQUAL(record_field_names(source.get(1)), original_names);
}

TEST("row stringification distinguishes invalid blobs from nulls") {
  arrow::util::InitializeUTF8();
  auto check = [](Data value, std::string_view expected) {
    auto result = stringify(RowView<Data>{value});
    REQUIRE(result);
    CHECK_EQUAL(*result, expected);
  };
  check(Null{}, "null");
  check(String{"null"}, "null");
  check(Int{42}, "42");
  check(Blob{}, "");
  check(Blob{std::byte{0x6f}, std::byte{0x6b}}, "ok");
  check(Blob{std::byte{0xc3}, std::byte{0xa9}}, "é");
  check(List{Int{1}, Bool{true}}, "[1,true]");
  for (auto blob :
       {Blob{std::byte{0xff}}, Blob{std::byte{0xc3}}, Blob{std::byte{0x80}}}) {
    auto value = Data{std::move(blob)};
    CHECK(not stringify(RowView<Data>{value}));
  }
}

TEST("constant structured materialization and formatting match primary "
     "storage") {
  auto source = constant_array(2, Record{{"z", List{Int{1}, Null{}, Record{}}},
                                         {"a", String{"text"}}});
  auto primary = source.to_primary();
  CHECK(materialize_legacy(RowView<Data>{source.get(1)})
        == materialize_legacy(RowView<Data>{primary.get(1)}));
  auto constant_strings
    = stringify(Array<Data>{source}, storage::BitMap{2, true});
  auto primary_strings
    = stringify(Array<Data>{primary}, storage::BitMap{2, true});
  CHECK_EQUAL(*constant_strings.get(0), *primary_strings.get(0));
  CHECK_EQUAL(*constant_strings.get(1), *primary_strings.get(1));
}

TEST("constant record overwrite accepts a borrowed field name") {
  auto name = std::string(100, 'x');
  auto source = constant_array(2, Record{{name, Int{1}}});
  auto borrowed_name = (*source.get(0).begin()).first;
  auto updated = std::move(source).with_field_overwrite(
    borrowed_name, {repeat(Data{Int{7}}, 2), storage::BitMap{2, true}});
  auto field = updated.field(name);
  REQUIRE(field);
  CHECK_EQUAL(*as<RowView<Int>>(field->data.get(0)), 7);
  CHECK_EQUAL(*as<RowView<Int>>(field->data.get(1)), 7);
}

static_assert(not std::default_initializable<RowView<List>>);
static_assert(not std::default_initializable<RowView<Record>>);
static_assert(not std::default_initializable<RowView<List>::iterator>);
static_assert(not std::default_initializable<RowView<Record>::iterator>);
static_assert(std::is_nothrow_copy_assignable_v<RowView<List>>);
static_assert(std::is_nothrow_copy_assignable_v<RowView<Record>>);
static_assert(std::is_nothrow_move_assignable_v<RowView<List>>);
static_assert(std::is_nothrow_move_assignable_v<RowView<Record>>);

TEST("structured view variants preserve source identity across assignment") {
  auto check = []<structured_type T>(T value) {
    auto constant = constant_array(2, value);
    auto primary = constant.to_primary();
    auto other = constant_array(2, value);
    auto view = constant.get(0);
    auto saved = view.begin();
    CHECK(saved == view.begin());
    CHECK(saved != other.get(0).begin());
    CHECK(saved != primary.get(0).begin());
    view = primary.get(1);
    CHECK(view.begin() == primary.get(1).begin());
    CHECK(view.begin() != primary.get(0).begin());
    CHECK(saved == constant.get(0).begin());
    CHECK(equal(RowView<Data>{view}, RowView<Data>{constant.get(0)}));
    auto iterator = view.begin();
    iterator = saved;
    CHECK(iterator == constant.get(0).begin());
    view = constant.get(1);
    CHECK(view.begin() == saved);
    ++saved;
    CHECK(saved == constant.get(0).end());
  };
  check(List{Int{1}});
  check(Record{{"field", Int{1}}});
}

static_assert(not ErasedArrayAlternatives::contains<Array<List>>);
static_assert(not ErasedArrayAlternatives::contains<Array<Record>>);
static_assert(ErasedArrayAlternatives::contains<storage::ListStorage>);
static_assert(ErasedArrayAlternatives::contains<storage::RecordStorage>);
static_assert(ErasedArrayAlternatives::contains<
              storage::ConstantStorage<List, RowView<List>>>);
static_assert(ErasedArrayAlternatives::contains<
              storage::ConstantStorage<Record, RowView<Record>>>);

TEST("flattened structured erasure owns physical storage and borrows rows") {
  auto check = []<structured_type T>(T value) {
    for (auto primary : {false, true}) {
      auto source = constant_array(2, value);
      if (primary) {
        source = source.to_primary();
      }
      auto erased = match(std::move(source).storage(), [](auto physical) {
        return ErasedArray{std::move(physical)};
      });
      auto row = tenzir::as<RowView<T>>(erased.get(1));
      auto iterator = row.begin();
      {
        auto logical = tenzir::variant_traits<ErasedArray>::get<
          ErasedDataAlternatives::unique_index_of<Array<T>>>(erased);
        static_assert(
          std::same_as<
            decltype(tenzir::variant_traits<ErasedArray>::get<
                     ErasedDataAlternatives::unique_index_of<Array<T>>>(erased)),
            Array<T>>);
        CHECK(equal(RowView<Data>{logical.get(1)}, RowView<Data>{row}));
      }
      CHECK(iterator == tenzir::as<RowView<T>>(erased.get(1)).begin());
      CHECK(equal(RowView<Data>{row}, RowView<Data>{value}));
      auto data = Array<Data>{std::move(erased)};
      auto data_row = tenzir::as<RowView<T>>(data.get(0));
      auto extracted = data.try_as<T>();
      REQUIRE(extracted);
      CHECK(equal(RowView<Data>{extracted->get(0)}, RowView<Data>{data_row}));
      // Logical extraction returns an independent wrapper. Replacing it must
      // leave views borrowing the erased representation intact.
      extracted = constant_array(2, T{});
      CHECK(equal(RowView<Data>{data_row}, RowView<Data>{value}));
      CHECK(data_row.begin() == tenzir::as<RowView<T>>(data.get(0)).begin());
    }
  };
  check(List{String{std::string(100, 'x')}, Record{{"nested", Null{}}}});
  check(
    Record{{"list", List{String{std::string(100, 'y')}}}, {"null", Null{}}});
}

static_assert([]<class... Ts>(TypeList<Ts...>) {
  return (
    std::is_rvalue_reference_v<decltype(std::declval<Array<Ts>&&>().storage())>
    and ...);
}(data_type_list{}));

TEST("rvalue array storage exposes its own variant") {
  auto check = []<structured_type T>(T value) {
    auto source = constant_array(2, value);
    auto copy = source;
    auto&& physical = std::move(copy).storage();
    CHECK(&physical == &copy.storage());
    CHECK(&physical != &source.storage());
    CHECK(equal(RowView<Data>{source.get(0)}, RowView<Data>{copy.get(0)}));
    auto extracted = Array<T>{
      tenzir::as<storage::ConstantStorage<T, RowView<T>>>(std::move(physical))};
    CHECK(equal(RowView<Data>{source.get(0)}, RowView<Data>{extracted.get(0)}));
  };
  check(List{Int{1}});
  check(Record{{"value", Int{1}}});
}

TEST("physical structured storage shares through erasure and logical "
     "dispatch") {
  auto check = []<structured_type T>(T value) {
    using Physical = typename Type<T>::PrimaryPhysicalStorage;
    auto source = constant_array(2, value).to_primary();
    auto const* backing
      = std::addressof(*tenzir::as<Physical>(source.storage()));
    auto erased = ErasedArray{source};
    auto data = Array<Data>{source};
    auto copy = data;
    auto extracted = copy.try_as<T>();
    REQUIRE(extracted);
    CHECK(std::addressof(*tenzir::as<Physical>(extracted->storage()))
          == backing);
    auto view = tenzir::as<RowView<T>>(data.get(0));
    CHECK(view.begin() == source.get(0).begin());
    CHECK(tenzir::as<RowView<T>>(erased.get(0)).begin() == view.begin());
    auto unique = std::move(*extracted).as_unique();
    CHECK(std::addressof(*tenzir::as<Physical>(unique.storage())) != backing);
    CHECK(equal(RowView<Data>{unique.get(0)}, RowView<Data>{view}));
    // Moving the array and erasing it must preserve the backing a row borrows.
    auto moved = Array<Data>{std::move(source)};
    CHECK(view.begin() == tenzir::as<RowView<T>>(moved.get(0)).begin());
    CHECK(equal(RowView<Data>{view}, RowView<Data>{value}));
  };
  check(List{Record{{"nested", List{Int{42}}}}});
  check(Record{{"nested", Record{{"value", Int{42}}}}, {"list", List{}}});
}

TEST("physical record mutation detaches and retains nested column sharing") {
  auto builder = ArrayBuilder<Record>{};
  for (auto i = 0; i < 2; ++i) {
    auto row = builder.record();
    row.field("nested").record().field("value").data(Int{42});
    row.field("old").data(Int{1});
  }
  auto source = builder.finish();
  auto nested = source.field("nested")->data.try_as<Record>();
  REQUIRE(nested);
  auto const* nested_backing
    = &*tenzir::as<storage::RecordStorage>(nested->storage());
  auto erased = Array<Data>{source};
  auto copy = erased.try_as<Record>();
  REQUIRE(copy);
  auto changed = std::move(*copy).with_field_overwrite(
    "old", {repeat(Data{Int{2}}, 2), storage::BitMap{2, true}});
  CHECK_EQUAL(*tenzir::as<RowView<Int>>(source.field("old")->data.get(0)), 1);
  CHECK_EQUAL(*tenzir::as<RowView<Int>>(changed.field("old")->data.get(0)), 2);
  auto changed_nested = changed.field("nested")->data.try_as<Record>();
  REQUIRE(changed_nested);
  CHECK(&*tenzir::as<storage::RecordStorage>(changed_nested->storage())
        == nested_backing);
}

TEST("consuming list values detaches physical backing") {
  auto source
    = constant_array(2, List{Record{{"value", Int{42}}}}).to_primary();
  auto physical = tenzir::as<storage::ListStorage>(source.storage());
  auto const* original = &physical.values();
  auto values = std::move(physical).values();
  CHECK(&tenzir::as<storage::ListStorage>(source.storage()).values()
        == original);
  CHECK_EQUAL(values.length(), 2);
  CHECK(equal(values.get(0), source.get(0).get(0)));
}

TEST("field-path lookup reads nested record rows") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("nested").record().field("value").data(
    std::int64_t{42});
  builder.record().field("nested").data(std::int64_t{7});
  auto records = builder.finish();
  auto value = lookup_field_path(records.get(0),
                                 make_field_path({"nested", "value"}).path());
  REQUIRE(value.value);
  CHECK_EQUAL(as_int(*value.value), 42);
  CHECK_EQUAL(value.matched_segments, 2u);
  auto missing
    = lookup_field_path(records.get(0), make_field_path({"missing"}).path());
  CHECK(not missing.value);
  CHECK_EQUAL(missing.matched_segments, 0u);
  CHECK(not missing.non_record_type);
  auto scalar = lookup_field_path(records.get(1),
                                  make_field_path({"nested", "value"}).path());
  CHECK(not scalar.value);
  CHECK_EQUAL(scalar.matched_segments, 1u);
  CHECK_EQUAL(*scalar.non_record_type, "int");
}

namespace {

/// A three-row record whose field `nested` is a union: `{a: 1}`, `7`, `{a: 2}`.
auto make_union_nested_record() -> Array<Record> {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("nested").record().field("a").data(std::int64_t{1});
  builder.record().field("nested").data(std::int64_t{7});
  builder.record().field("nested").record().field("a").data(std::int64_t{2});
  return builder.finish();
}

/// Materializes `outer.nested` on `row`, requiring the field to be present.
auto nested_value(Array<Record> const& outer, storage::Index row)
  -> tenzir::data {
  auto field = outer.field("nested");
  REQUIRE(field.is_some());
  REQUIRE(field->present.get(row));
  return materialize_legacy(field->data.get(row));
}

/// Values for a new field `b` on three rows, present where `mask` says so.
auto make_b_values(storage::BitMap mask) -> MaskedArray<Array<Data>> {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("b").data(std::int64_t{10});
  builder.record().field("b").data(std::int64_t{20});
  builder.record().field("b").data(std::int64_t{30});
  auto values = *builder.finish().field("b");
  values.present = std::move(mask);
  return values;
}

} // namespace

TEST("nested field assignment through a union parent replaces non-record "
     "rows with an implicit record") {
  // The `Int` row has no record to descend into and becomes `{b: 20}`.
  auto outer = make_union_nested_record();
  auto path = make_field_path({"nested", "b"});

  auto dh = tenzir::collecting_diagnostic_handler{};
  auto updated = assign_nested_field(
    std::move(outer), path.path(), make_b_values(storage::BitMap{3, true}), dh);
  auto diagnostics = std::move(dh).collect();
  REQUIRE_EQUAL(diagnostics.size(), 1u);
  CHECK_EQUAL(diagnostics[0].message,
              "implicit record for `b` field overwrites `int` value");

  CHECK_EQUAL(nested_value(updated, 0),
              (tenzir::data{tenzir::record{{"a", std::int64_t{1}},
                                           {"b", std::int64_t{10}}}}));
  CHECK_EQUAL(nested_value(updated, 1),
              (tenzir::data{tenzir::record{{"b", std::int64_t{20}}}}));
  CHECK_EQUAL(nested_value(updated, 2),
              (tenzir::data{tenzir::record{{"a", std::int64_t{2}},
                                           {"b", std::int64_t{30}}}}));
}

TEST("nested field assignment through a union parent keeps rows outside the "
     "mask intact") {
  auto outer = make_union_nested_record();
  auto path = make_field_path({"nested", "b"});

  auto dh = tenzir::collecting_diagnostic_handler{};
  auto updated
    = assign_nested_field(std::move(outer), path.path(),
                          make_b_values(bitmap({true, false, false})), dh);
  CHECK(dh.empty());

  CHECK_EQUAL(nested_value(updated, 0),
              (tenzir::data{tenzir::record{{"a", std::int64_t{1}},
                                           {"b", std::int64_t{10}}}}));
  CHECK_EQUAL(nested_value(updated, 1), (tenzir::data{std::int64_t{7}}));
  CHECK_EQUAL(nested_value(updated, 2),
              (tenzir::data{tenzir::record{{"a", std::int64_t{2}}}}));
}

TEST("nested field assignment keeps a plain record parent present outside "
     "the mask") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("nested").record().field("a").data(std::int64_t{1});
  builder.record().field("nested").record().field("a").data(std::int64_t{2});
  builder.record().field("nested").record().field("a").data(std::int64_t{3});
  auto outer = builder.finish();
  auto path = make_field_path({"nested", "b"});

  auto dh = tenzir::collecting_diagnostic_handler{};
  auto updated
    = assign_nested_field(std::move(outer), path.path(),
                          make_b_values(bitmap({false, true, false})), dh);
  CHECK(dh.empty());

  CHECK_EQUAL(nested_value(updated, 0),
              (tenzir::data{tenzir::record{{"a", std::int64_t{1}}}}));
  CHECK_EQUAL(nested_value(updated, 1),
              (tenzir::data{tenzir::record{{"a", std::int64_t{2}},
                                           {"b", std::int64_t{20}}}}));
  CHECK_EQUAL(nested_value(updated, 2),
              (tenzir::data{tenzir::record{{"a", std::int64_t{3}}}}));
}

TEST("nested field assignment prepends new fields and retains existing "
     "positions") {
  auto builder = ArrayBuilder<Record>{};
  auto row = builder.record();
  row.field("x").data(std::int64_t{1});
  row.field("nested").record().field("a").data(std::int64_t{2});
  auto input = builder.finish();
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto assign = [&](std::initializer_list<std::string_view> segments) {
    auto values = ArrayBuilder<Int>{};
    values.data(std::int64_t{3});
    auto path = make_field_path(segments);
    input = assign_nested_field(std::move(input), path.path(),
                                {Array<Data>{values.finish()},
                                 storage::BitMap{1, true}},
                                dh, FieldPosition::front);
  };
  assign({"nested", "b"});
  CHECK_EQUAL(record_field_names(input.get(0)),
              (std::vector<std::string>{"x", "nested"}));
  CHECK_EQUAL(nested_value(input, 0),
              (tenzir::data{tenzir::record{{"b", std::int64_t{3}},
                                           {"a", std::int64_t{2}}}}));
  assign({"new", "b"});
  CHECK_EQUAL(record_field_names(input.get(0)),
              (std::vector<std::string>{"new", "x", "nested"}));
  assign({"nested", "a"});
  CHECK_EQUAL(nested_value(input, 0),
              (tenzir::data{tenzir::record{{"b", std::int64_t{3}},
                                           {"a", std::int64_t{3}}}}));
  CHECK(dh.empty());
}

TEST("shape insertion caches distinguish front and back") {
  auto table = ShapeTable{};
  auto source = table.with_field(ShapeTable::empty_shape, 0);
  auto back = table.with_field(source, 1);
  auto front = table.with_field(source, 1, FieldPosition::front);
  CHECK_EQUAL(table.fields(back)[0], 0);
  CHECK_EQUAL(table.fields(back)[1], 1);
  CHECK_EQUAL(table.fields(front)[0], 1);
  CHECK_EQUAL(table.fields(front)[1], 0);
  CHECK_EQUAL(table.with_field(source, 1), back);
  CHECK_EQUAL(table.with_field(source, 1, FieldPosition::front), front);
  CHECK_EQUAL(table.with_field(back, 1, FieldPosition::front), back);
  CHECK_EQUAL(table.without_field(front, 1), source);
  auto after_removal = table.without_field(back, 0);
  CHECK_EQUAL(table.with_field(after_removal, 0), front);
  CHECK_EQUAL(table.with_field(after_removal, 0, FieldPosition::front), back);
}

TEST("nested drop through a union parent leaves non-record rows untouched") {
  auto outer = make_union_nested_record();
  auto paths = std::vector<tenzir::ast::field_path>{};
  paths.push_back(make_field_path({"nested", "a"}));
  auto tree = DropTree::make(paths);

  auto updated = tree.apply(std::move(outer), storage::BitMap{3, true});

  CHECK_EQUAL(nested_value(updated, 0), (tenzir::data{tenzir::record{}}));
  CHECK_EQUAL(nested_value(updated, 1), (tenzir::data{std::int64_t{7}}));
  CHECK_EQUAL(nested_value(updated, 2), (tenzir::data{tenzir::record{}}));
}

TEST("nested drop through a union parent keeps rows outside the mask intact") {
  auto outer = make_union_nested_record();
  auto paths = std::vector<tenzir::ast::field_path>{};
  paths.push_back(make_field_path({"nested", "a"}));
  auto tree = DropTree::make(paths);

  auto updated = tree.apply(std::move(outer), bitmap({true, false, false}));

  CHECK_EQUAL(nested_value(updated, 0), (tenzir::data{tenzir::record{}}));
  CHECK_EQUAL(nested_value(updated, 1), (tenzir::data{std::int64_t{7}}));
  CHECK_EQUAL(nested_value(updated, 2),
              (tenzir::data{tenzir::record{{"a", std::int64_t{2}}}}));
}

namespace {

/// Materializes field `name` of `row`, requiring it to be present.
auto field_value(Array<Record> const& array, std::string_view name,
                 storage::Index row) -> tenzir::data {
  auto field = array.field(name);
  REQUIRE(field.is_some());
  REQUIRE(field->present.get(row));
  return materialize_legacy(field->data.get(row));
}

} // namespace

TEST("take_last pops fundamental builders and keeps earlier rows") {
  auto ints = ArrayBuilder<Int>{};
  ints.data(1);
  ints.data(2);
  CHECK(materialize_legacy(ints.take_last())
        == materialize_legacy(Data{Int{2}}));
  ints.data(3);
  auto int_array = ints.finish();
  REQUIRE_EQUAL(int_array.length(), 2);
  CHECK_EQUAL(*int_array.get(1), 3);

  auto empty_strings = ArrayBuilder<String>{};
  empty_strings.data("");
  CHECK(materialize_legacy(empty_strings.take_last())
        == materialize_legacy(Data{String{""}}));
  CHECK_EQUAL(empty_strings.finish().length(), 0);

  auto strings = ArrayBuilder<String>{};
  strings.data("keep");
  strings.data("drop");
  CHECK(materialize_legacy(strings.take_last())
        == materialize_legacy(Data{String{"drop"}}));
  strings.data("new");
  auto string_array = strings.finish();
  REQUIRE_EQUAL(string_array.length(), 2);
  CHECK_EQUAL(*string_array.get(0), "keep");
  CHECK_EQUAL(*string_array.get(1), "new");

  auto bools = ArrayBuilder<Bool>{};
  bools.data(true);
  bools.data(true);
  CHECK(materialize_legacy(bools.take_last())
        == materialize_legacy(Data{true}));
  bools.data(false);
  bools.data(true);
  CHECK(materialize_legacy(bools.take_last())
        == materialize_legacy(Data{true}));
  CHECK(materialize_legacy(bools.take_last())
        == materialize_legacy(Data{false}));
  auto bool_array = bools.finish();
  REQUIRE_EQUAL(bool_array.length(), 1);
  CHECK_EQUAL(*bool_array.get(0), true);

  auto nulls = ArrayBuilder<Null>{};
  nulls.null();
  nulls.null();
  CHECK(materialize_legacy(nulls.take_last())
        == materialize_legacy(Data{Null{}}));
  CHECK_EQUAL(nulls.finish().length(), 1);

  auto durations = ArrayBuilder<Duration>{};
  durations.data(std::chrono::seconds{1});
  durations.data(std::chrono::seconds{2});
  CHECK(materialize_legacy(durations.take_last())
        == materialize_legacy(Data{Duration{std::chrono::seconds{2}}}));
  CHECK_EQUAL(durations.finish().length(), 1);
}

TEST("take_last pops a union, a list, and a nested record") {
  auto data_builder = ArrayBuilder<Data>{};
  data_builder.data(std::int64_t{1});
  data_builder.data(std::string_view{"two"});
  CHECK(materialize_legacy(data_builder.take_last())
        == materialize_legacy(Data{String{"two"}}));
  data_builder.data(2.5);
  auto data_array = data_builder.finish();
  REQUIRE_EQUAL(data_array.length(), 2);
  CHECK_EQUAL(materialize_legacy(data_array.get(0)),
              (tenzir::data{std::int64_t{1}}));
  CHECK_EQUAL(materialize_legacy(data_array.get(1)), (tenzir::data{2.5}));

  auto lists = ArrayBuilder<List>{};
  auto first = lists.list();
  first.data(std::int64_t{1});
  auto second = lists.list();
  second.data(std::int64_t{2});
  second.null();
  second.record().field("x").data(std::string_view{"y"});
  auto expected_list = List{};
  expected_list.emplace_back(Int{2});
  expected_list.emplace_back(Null{});
  auto nested = Record{};
  nested.emplace("x", String{"y"});
  expected_list.emplace_back(std::move(nested));
  CHECK(materialize_legacy(lists.take_last())
        == materialize_legacy(Data{std::move(expected_list)}));
  auto third = lists.list();
  third.data(std::int64_t{3});
  auto list_array = lists.finish();
  REQUIRE_EQUAL(list_array.length(), 2);
  CHECK_EQUAL(materialize_legacy(RowView<Data>{list_array.get(1)}),
              (tenzir::data{tenzir::list{std::int64_t{3}}}));

  auto records = ArrayBuilder<Record>{};
  records.record().field("a").data(std::int64_t{1});
  auto row = records.record();
  row.field("a").data(std::int64_t{2});
  row.field("b").record().field("c").data(true);
  auto expected_record = Record{};
  expected_record.emplace("a", Int{2});
  auto inner = Record{};
  inner.emplace("c", true);
  expected_record.emplace("b", std::move(inner));
  CHECK(materialize_legacy(records.take_last())
        == materialize_legacy(Data{std::move(expected_record)}));
  records.record().field("b").data(std::int64_t{3});
  auto record_array = records.finish();
  REQUIRE_EQUAL(record_array.length(), 2);
  CHECK_EQUAL(field_value(record_array, "a", 0),
              (tenzir::data{std::int64_t{1}}));
  CHECK_EQUAL(field_value(record_array, "b", 1),
              (tenzir::data{std::int64_t{3}}));
  auto a = record_array.field("a");
  REQUIRE(a.is_some());
  CHECK(not a->present.get(1));
}

TEST("take_last pops a record with a field that never received a value") {
  auto expected = Record{};
  expected.emplace("a", Null{});
  auto first = ArrayBuilder<Record>{};
  std::ignore = first.record().field("a");
  CHECK(materialize_legacy(first.take_last())
        == materialize_legacy(Data{Record{expected}}));
  CHECK_EQUAL(first.length(), 0);
  // An earlier row holds a value for the field, which must stay untouched.
  auto records = ArrayBuilder<Record>{};
  records.record().field("a").data(std::int64_t{1});
  std::ignore = records.record().field("a");
  CHECK(materialize_legacy(records.take_last())
        == materialize_legacy(Data{std::move(expected)}));
  auto array = records.finish();
  REQUIRE_EQUAL(array.length(), 1);
  CHECK_EQUAL(field_value(array, "a", 0), (tenzir::data{std::int64_t{1}}));
}

TEST("take_last pops every row of a union with alternating types") {
  auto builder = ArrayBuilder<Data>{};
  builder.data(std::int64_t{1});
  builder.data(std::string_view{"a"});
  builder.data(std::int64_t{2});
  builder.data(std::string_view{"b"});
  builder.data(std::int64_t{3});
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{Int{3}}));
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{String{"b"}}));
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{Int{2}}));
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{String{"a"}}));
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{Int{1}}));
  CHECK_EQUAL(builder.length(), 0);
}

TEST("a union stays aligned when rows of other alternatives are taken") {
  auto builder = ArrayBuilder<Data>{};
  builder.data(std::int64_t{1});
  builder.data(std::string_view{"x"});
  builder.data(std::int64_t{2});
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{Int{2}}));
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{String{"x"}}));
  builder.data(std::int64_t{7});
  builder.data(std::string_view{"z"});
  builder.null();
  auto array = builder.finish();
  REQUIRE_EQUAL(array.length(), 4);
  CHECK_EQUAL(materialize_legacy(array.get(0)),
              (tenzir::data{std::int64_t{1}}));
  CHECK_EQUAL(materialize_legacy(array.get(1)),
              (tenzir::data{std::int64_t{7}}));
  CHECK_EQUAL(materialize_legacy(array.get(2)),
              (tenzir::data{std::string{"z"}}));
  CHECK_EQUAL(materialize_legacy(array.get(3)), (tenzir::data{caf::none}));
}

TEST("a union drops absent rows beyond its length when finished") {
  auto builder = ArrayBuilder<Data>{};
  builder.data(std::int64_t{1});
  builder.data(std::int64_t{2});
  builder.data(std::string_view{"x"});
  builder.skip();
  builder.pop_skipped(1);
  // The string alternative keeps the absent rows in front of the taken value,
  // one of which lies beyond the union's length after the second removal.
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{String{"x"}}));
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{Int{2}}));
  // `finish` drops that row, so it cannot shift the string alternative.
  builder.null();
  auto array = builder.finish();
  REQUIRE_EQUAL(array.length(), 2);
  CHECK_EQUAL(materialize_legacy(array.get(0)),
              (tenzir::data{std::int64_t{1}}));
  CHECK_EQUAL(materialize_legacy(array.get(1)), (tenzir::data{caf::none}));
}

TEST("a union stays aligned after taking a value behind long padding") {
  auto builder = ArrayBuilder<Data>{};
  for (auto i = 0; i < 300; ++i) {
    builder.data(std::int64_t{i});
  }
  builder.data(std::string_view{"x"});
  CHECK(materialize_legacy(builder.take_last())
        == materialize_legacy(Data{String{"x"}}));
  for (auto i = 0; i < 200; ++i) {
    CHECK(materialize_legacy(builder.take_last())
          == materialize_legacy(Data{Int{299 - i}}));
  }
  builder.data(std::string_view{"y"});
  builder.data(std::int64_t{-1});
  auto array = builder.finish();
  REQUIRE_EQUAL(array.length(), 102);
  CHECK_EQUAL(materialize_legacy(array.get(99)),
              (tenzir::data{std::int64_t{99}}));
  CHECK_EQUAL(materialize_legacy(array.get(100)),
              (tenzir::data{std::string{"y"}}));
  CHECK_EQUAL(materialize_legacy(array.get(101)),
              (tenzir::data{std::int64_t{-1}}));
}

TEST("overwriting a field in every row takes time linear in the rows") {
  // Each row first writes null and then overwrites it, so the null
  // alternative only ever holds padding. Removing that padding on every
  // overwrite made this quadratic: on the order of 10^10 steps for these
  // rows, which takes minutes. Linear work finishes in milliseconds, so the
  // bound only fails for superlinear work, even on slow builds.
  constexpr auto rows = 200'000;
  auto builder = ArrayBuilder<Record>{};
  const auto start = std::chrono::steady_clock::now();
  for (auto i = 0; i < rows; ++i) {
    auto row = builder.record();
    row.field("a").null();
    row.field("a").data(std::int64_t{i});
  }
  auto array = builder.finish();
  const auto elapsed = std::chrono::steady_clock::now() - start;
  CHECK_LESS(std::chrono::duration_cast<std::chrono::seconds>(elapsed).count(),
             20);
  REQUIRE_EQUAL(array.length(), rows);
  CHECK_EQUAL(field_value(array, "a", 0), (tenzir::data{std::int64_t{0}}));
  CHECK_EQUAL(field_value(array, "a", rows - 1),
              (tenzir::data{std::int64_t{rows - 1}}));
}

TEST("take_last pops a list whose elements alternate between types") {
  auto lists = ArrayBuilder<List>{};
  auto list = lists.list();
  list.data(std::int64_t{1});
  list.record().field("x").data(std::int64_t{2});
  list.data(std::string_view{"three"});
  list.record().field("y").data(std::int64_t{4});
  list.data(std::int64_t{5});
  auto expected = List{};
  expected.emplace_back(Int{1});
  auto first = Record{};
  first.emplace("x", Int{2});
  expected.emplace_back(std::move(first));
  expected.emplace_back(String{"three"});
  auto second = Record{};
  second.emplace("y", Int{4});
  expected.emplace_back(std::move(second));
  expected.emplace_back(Int{5});
  CHECK(materialize_legacy(lists.take_last())
        == materialize_legacy(Data{std::move(expected)}));
  lists.list().data(std::int64_t{6});
  auto array = lists.finish();
  REQUIRE_EQUAL(array.length(), 1);
  CHECK_EQUAL(materialize_legacy(RowView<Data>{array.get(0)}),
              (tenzir::data{tenzir::list{std::int64_t{6}}}));
}

TEST("take_last pops consecutive records with different fields") {
  auto lists = ArrayBuilder<List>{};
  auto list = lists.list();
  list.record().field("x").data(std::int64_t{1});
  list.record().field("y").data(std::int64_t{2});
  list.record().field("x").data(std::int64_t{3});
  auto expected = List{};
  for (auto [name, value] : {std::pair{"x", 1}, {"y", 2}, {"x", 3}}) {
    auto element = Record{};
    element.emplace(name, Int{value});
    expected.emplace_back(std::move(element));
  }
  CHECK(materialize_legacy(lists.take_last())
        == materialize_legacy(Data{std::move(expected)}));
  lists.list().record().field("y").data(std::int64_t{4});
  auto array = lists.finish();
  REQUIRE_EQUAL(array.length(), 1);
  CHECK_EQUAL(
    materialize_legacy(RowView<Data>{array.get(0)}),
    (tenzir::data{tenzir::list{tenzir::record{{"y", std::int64_t{4}}}}}));
}

TEST("record builder keeps the last value of a repeated key") {
  auto builder = ArrayBuilder<Record>{};
  auto row = builder.record();
  row.field("a").data(std::int64_t{1});
  row.field("b").list().data(std::int64_t{1});
  row.field("a").data(std::string_view{"two"});
  row.field("b").record().field("x").data(std::int64_t{2});
  row.field("c").record().field("x").data(std::int64_t{3});
  row.field("c").null();
  builder.record().field("a").data(std::int64_t{3});
  auto array = builder.finish();
  REQUIRE_EQUAL(array.length(), 2);
  CHECK_EQUAL(field_value(array, "a", 0), (tenzir::data{std::string{"two"}}));
  CHECK_EQUAL(field_value(array, "b", 0),
              (tenzir::data{tenzir::record{{"x", std::int64_t{2}}}}));
  CHECK_EQUAL(field_value(array, "c", 0), (tenzir::data{caf::none}));
  CHECK_EQUAL(field_value(array, "a", 1), (tenzir::data{std::int64_t{3}}));
  // The field keeps the position of its first occurrence.
  CHECK_EQUAL(record_field_names(array.get(0)),
              (std::vector<std::string>{"a", "b", "c"}));
}

TEST("record builder lists a requested field once") {
  auto builder = ArrayBuilder<Record>{};
  auto row = builder.record();
  std::ignore = row.field("a");
  row.field("b").data(std::int64_t{1});
  row.field("a").data(std::int64_t{2});
  auto next = builder.record();
  std::ignore = next.field("b");
  // The repeated key matches the previous row's second field.
  next.field("b").data(std::int64_t{3});
  auto array = builder.finish();
  REQUIRE_EQUAL(array.length(), 2);
  CHECK_EQUAL(record_field_names(array.get(0)),
              (std::vector<std::string>{"a", "b"}));
  CHECK_EQUAL(field_value(array, "a", 0), (tenzir::data{std::int64_t{2}}));
  CHECK_EQUAL(record_field_names(array.get(1)),
              (std::vector<std::string>{"b"}));
}

TEST("Arrow schema metadata roundtrips independently of import time") {
  for (auto internal : {false, true}) {
    auto metadata = ArrowMetadata{"schema.test", internal};
    auto schema = metadata.apply(tenzir::type{tenzir::record_type{}});
    auto imported = ArrowMetadata::from_arrow(*schema.to_arrow_schema());
    CHECK_EQUAL(imported.name, metadata.name);
    CHECK_EQUAL(imported.internal, internal);
    auto meta = imported.to_meta(2);
    CHECK_EQUAL(*meta.name.get(1), "schema.test");
    CHECK_EQUAL(*meta.internal.get(1), internal);
    CHECK_EQUAL(*meta.import_time.get(1), tenzir::time{});
  }
}

TEST("Arrow schema metadata supports defaults and legacy names") {
  auto empty = arrow::schema({});
  CHECK_EQUAL(ArrowMetadata::from_arrow(*empty).name, "");
  CHECK_EQUAL(ArrowMetadata::from_arrow(*empty, "undefined").name, "undefined");
  CHECK(not ArrowMetadata::from_arrow(*empty).internal);
  auto legacy = empty->WithMetadata(
    arrow::key_value_metadata({"VAST:name:0"}, {"legacy.schema"}));
  CHECK_EQUAL(ArrowMetadata::from_arrow(*legacy, "undefined").name,
              "legacy.schema");
}

TEST("events convert active rows to table slices") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  builder.record().field("y").data(std::int64_t{3});
  auto events = Events{builder.finish(), bitmap({true, true, false}),
                       Events::Meta::make_empty(3)};

  auto slices = to_table_slices(events);

  REQUIRE_EQUAL(slices.size(), 1u);
  CHECK_EQUAL(slices[0].rows(), 2u);
  auto const& layout = tenzir::as<tenzir::record_type>(slices[0].schema());
  CHECK_EQUAL(layout.num_fields(), 1u);
  CHECK_EQUAL(layout.field(0).name, "x");
  CHECK_EQUAL(layout.field(0).type, tenzir::int64_type{});
}

TEST("events retain schema names when converting to table slices") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  auto names = ArrayBuilder<String>{};
  names.data("schema.one");
  names.data("schema.two");
  auto meta = Events::Meta::make_empty(2);
  meta.name = names.finish();
  auto events = Events{builder.finish(), bitmap({true, true}), std::move(meta)};
  auto slices = to_table_slices(events);

  REQUIRE_EQUAL(slices.size(), 2u);
  CHECK_EQUAL(slices[0].schema().name(), "schema.one");
  CHECK_EQUAL(slices[1].schema().name(), "schema.two");
}

TEST("events retain internal metadata when converting to table slices") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  auto internal = ArrayBuilder<Bool>{};
  internal.data(false);
  internal.data(true);
  auto meta = Events::Meta::make_empty(2, "schema");
  meta.internal = internal.finish();
  auto events = Events{builder.finish(), bitmap({true, true}), std::move(meta)};
  auto slices = to_table_slices(events);

  REQUIRE_EQUAL(slices.size(), 2u);
  CHECK(not slices[0].schema().attribute("internal").has_value());
  CHECK(slices[1].schema().attribute("internal").has_value());
}

TEST("events retain per-row import times in table slices") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(std::int64_t{1});
  builder.record().field("x").data(std::int64_t{2});
  builder.record().field("x").data(std::int64_t{3});
  auto times = ArrayBuilder<Time>{};
  auto first = tenzir::time{std::chrono::seconds{1}};
  auto second = tenzir::time{std::chrono::seconds{2}};
  times.data(first);
  times.data(second);
  times.data(first);
  auto meta = Events::Meta::make_empty(3, "schema");
  meta.import_time = times.finish();
  auto events
    = Events{builder.finish(), bitmap({true, true, true}), std::move(meta)};
  auto slices = to_table_slices(events);

  REQUIRE_EQUAL(slices.size(), 3u);
  CHECK_EQUAL(slices[0].rows(), 1u);
  CHECK_EQUAL(slices[0].import_time(), first);
  CHECK_EQUAL(slices[1].rows(), 1u);
  CHECK_EQUAL(slices[1].import_time(), second);
  CHECK_EQUAL(slices[2].rows(), 1u);
  CHECK_EQUAL(slices[2].import_time(), first);
}

TEST("events convert Arrow-compatible heterogeneous lists to table "
     "slices") {
  auto builder = ArrayBuilder<Record>{};
  auto list = builder.record().field("xs").list();
  list.record().field("a").data(std::int64_t{1});
  list.record().field("b").data(std::int64_t{2});
  auto events
    = Events{builder.finish(), bitmap({true}), Events::Meta::make_empty(1)};
  auto slices = to_table_slices(events);

  REQUIRE_EQUAL(slices.size(), 1u);
  auto output = tenzir::series{slices[0]};
  REQUIRE_EQUAL(output.length(), 1);
  CHECK_EQUAL(tenzir::materialize(output.at(0)),
              (tenzir::data{tenzir::record{
                {"xs",
                 tenzir::list{
                   tenzir::record{{"a", std::int64_t{1}}, {"b", caf::none}},
                   tenzir::record{{"a", caf::none}, {"b", std::int64_t{2}}},
                 }},
              }}));
}

TEST("events stringify heterogeneous lists when converting to table "
     "slices") {
  auto builder = ArrayBuilder<Record>{};
  auto list = builder.record().field("xs").list();
  list.data(std::int64_t{1});
  list.data(std::string_view{"x"});
  list.null();
  list.data(true);
  list.record().field("a").data(std::int64_t{2});
  auto events
    = Events{builder.finish(), bitmap({true}), Events::Meta::make_empty(1)};
  auto slices = to_table_slices(events);
  REQUIRE_EQUAL(slices.size(), 1u);
  auto output = tenzir::series{slices[0]};
  REQUIRE_EQUAL(output.length(), 1);
  CHECK_EQUAL(tenzir::materialize(output.at(0)),
              (tenzir::data{tenzir::record{
                {"xs", tenzir::list{"1", "x", "null", "true", R"({"a":2})"}},
              }}));
}

TEST("events preserve compatible numeric lists when converting to table "
     "slices") {
  auto builder = ArrayBuilder<Record>{};
  auto list = builder.record().field("xs").list();
  list.data(std::int64_t{1});
  list.data(std::uint64_t{2});
  list.null();
  auto events
    = Events{builder.finish(), bitmap({true}), Events::Meta::make_empty(1)};
  auto slices = to_table_slices(events);
  REQUIRE_EQUAL(slices.size(), 1u);
  auto output = tenzir::series{slices[0]};
  REQUIRE_EQUAL(output.length(), 1);
  CHECK_EQUAL(
    tenzir::materialize(output.at(0)),
    (tenzir::data{tenzir::record{
      {"xs", tenzir::list{std::uint64_t{1}, std::uint64_t{2}, caf::none}},
    }}));
}

TEST("events stringify nested list conflicts when converting to table "
     "slices") {
  auto builder = ArrayBuilder<Record>{};
  auto row = builder.record();
  auto records = row.field("records").list();
  records.record().field("value").data(std::int64_t{1});
  records.record().field("value").list().data(std::int64_t{2});
  auto nested = row.field("nested").list().list();
  nested.data(std::int64_t{3});
  nested.data(std::string_view{"four"});
  nested.null();
  auto events
    = Events{builder.finish(), bitmap({true}), Events::Meta::make_empty(1)};
  auto slices = to_table_slices(events);
  REQUIRE_EQUAL(slices.size(), 1u);
  auto output = tenzir::series{slices[0]};
  REQUIRE_EQUAL(output.length(), 1);
  CHECK_EQUAL(tenzir::materialize(output.at(0)),
              (tenzir::data{tenzir::record{
                {"records", tenzir::list{tenzir::record{{"value", "1"}},
                                         tenzir::record{{"value", "[2]"}}}},
                {"nested", tenzir::list{tenzir::list{"3", "four", "null"}}},
              }}));
}

namespace {

auto export_events(Record row, storage::Index count = 1) -> Events {
  return Events{constant_array(count, std::move(row)),
                storage::BitMap{count, true}, Events::Meta::make_empty(count)};
}

auto append_export_row(ArrayBuilder<Record>& builder, Record const& value)
  -> void {
  auto row = builder.record();
  for (auto const& [name, field] : value) {
    append_data(row.field(name), field);
  }
}

auto export_values(std::vector<tenzir::table_slice> const& slices)
  -> std::vector<tenzir::data> {
  auto result = std::vector<tenzir::data>{};
  for (auto const& slice : slices) {
    CHECK(to_record_batch(slice)->ValidateFull().ok());
    auto series = tenzir::series{slice};
    for (auto i = int64_t{0}; i < series.length(); ++i) {
      result.push_back(tenzir::materialize(series.at(i)));
    }
  }
  return result;
}

auto check_export_error(tenzir::collecting_diagnostic_handler& dh,
                        tenzir::location loc)
  -> std::vector<tenzir::diagnostic> {
  auto diagnostics = std::move(dh).collect();
  REQUIRE_EQUAL(diagnostics.size(), 1u);
  CHECK_EQUAL(diagnostics[0].severity, tenzir::severity::error);
  CHECK_EQUAL(diagnostics[0].message,
              "input schema changed while writing Arrow data");
  REQUIRE_EQUAL(diagnostics[0].annotations.size(), 1u);
  CHECK(diagnostics[0].annotations[0].primary);
  CHECK_EQUAL(diagnostics[0].annotations[0].source, loc);
  return diagnostics;
}

} // namespace

TEST("import routing resolves batch-local shapes and metadata") {
  auto first = export_events(Record{{"x", Int{1}}});
  first.meta = Events::Meta::make_empty(1, "events");
  auto builder = ArrayBuilder<Record>{};
  append_export_row(builder, Record{{"unrelated", Int{0}}});
  append_export_row(builder, Record{{"x", Int{2}}});
  auto second = Events{builder.finish(), bitmap({false, true}),
                       Events::Meta::make_empty(2, "events")};
  auto a = tenzir::group_import_shapes(first);
  auto b = tenzir::group_import_shapes(second);
  REQUIRE(a);
  REQUIRE(b);
  REQUIRE_EQUAL(a.unwrap().size(), 1u);
  REQUIRE_EQUAL(b.unwrap().size(), 1u);
  CHECK(a.unwrap()[0].key == b.unwrap()[0].key);
  CHECK(not b.unwrap()[0].mask.get(0));
  CHECK(b.unwrap()[0].mask.get(1));
  second.meta = Events::Meta::make_empty(2, "other");
  auto renamed = tenzir::group_import_shapes(second);
  REQUIRE(renamed);
  CHECK(a.unwrap()[0].key != renamed.unwrap()[0].key);
  auto reordered = export_events(Record{{"y", Int{1}}, {"x", Int{2}}});
  reordered.meta = Events::Meta::make_empty(1, "events");
  auto other_shape = tenzir::group_import_shapes(reordered);
  REQUIRE(other_shape);
  CHECK(a.unwrap()[0].key != other_shape.unwrap()[0].key);
  auto missing_field = export_events(Record{{"x", Null{}}, {"y", Int{1}}});
  missing_field.meta = Events::Meta::make_empty(1, "events");
  auto with_field = tenzir::group_import_shapes(missing_field);
  REQUIRE(with_field);
  CHECK(a.unwrap()[0].key != with_field.unwrap()[0].key);
  auto internal = first;
  internal.meta.internal = Array<Bool>{storage::BitMap{1, true}};
  auto internal_group = tenzir::group_import_shapes(internal);
  REQUIRE(internal_group);
  CHECK(a.unwrap()[0].key != internal_group.unwrap()[0].key);
}

TEST("import conversion refines nulls and splits concrete types") {
  auto buffer = tenzir::ImportConversionBuffer{"events", false};
  auto add = [&](Record row) {
    auto events = export_events(std::move(row));
    events.meta = Events::Meta::make_empty(1, "events");
    return buffer.add(events, events.mask);
  };
  REQUIRE(add(Record{{"x", Null{}}, {"y", Int{1}}}));
  REQUIRE(add(Record{{"x", String{"a"}}, {"y", Null{}}}));
  REQUIRE(add(Record{{"x", Int{2}}, {"y", Int{3}}}));
  REQUIRE(add(Record{{"x", Null{}}, {"y", Null{}}}));
  auto output = buffer.snapshot();
  REQUIRE(output);
  auto const& slices = output.unwrap();
  REQUIRE_EQUAL(buffer.rows(), 4u);
  REQUIRE_EQUAL(slices.size(), 4u);
  CHECK_EQUAL(slices[0].schema(), slices[1].schema());
  CHECK_EQUAL(slices[0].schema(), slices[2].schema());
  CHECK(slices[0].schema() != slices[3].schema());
  CHECK_EQUAL(slices[0].schema().name(), "events");
  CHECK_EQUAL(export_values(slices),
              (std::vector<tenzir::data>{
                tenzir::record{{"x", caf::none}, {"y", Int{1}}},
                tenzir::record{{"x", "a"}, {"y", caf::none}},
                tenzir::record{{"x", caf::none}, {"y", caf::none}},
                tenzir::record{{"x", Int{2}}, {"y", Int{3}}},
              }));
}

TEST("Arrow column export preserves selected scalars and nulls") {
  auto ip = tenzir::ip::v4(uint32_t{0xc0000201});
  auto subnet = tenzir::subnet{ip, 24};
  auto value = Record{
    {"boolean", Bool{true}},
    {"integer", Int{-42}},
    {"unsigned", UInt{43}},
    {"float", Float{1.25}},
    {"string", String{"hello"}},
    {"blob", Blob{std::byte{1}, std::byte{2}}},
    {"ip", ip},
    {"subnet", subnet},
    {"time", Time{std::chrono::seconds{7}}},
    {"duration", Duration{std::chrono::seconds{8}}},
    {"parent", Record{{"ip", ip}, {"subnet", subnet}}},
  };
  auto nulls = Record{};
  for (auto const& [name, field] : value) {
    std::ignore = field;
    nulls.emplace(name, Null{});
  }
  auto builder = ArrayBuilder<Record>{};
  append_export_row(builder, Record{{"ignored", List{Int{1}, String{"bad"}}}});
  append_export_row(builder, value);
  append_export_row(builder, nulls);
  auto source = builder.finish();
  auto baseline = to_table_slices(export_events(value));
  REQUIRE_EQUAL(baseline.size(), 1u);
  auto schema
    = ArrowMetadata{"column.export", true}.apply(baseline[0].schema());
  auto rows = std::array<storage::Index, 2>{2, 1};
  auto batch = to_arrow_record_batch(source, schema, rows);
  REQUIRE(batch);
  CHECK(batch.unwrap()->ValidateFull().ok());
  auto output = tenzir::table_slice{batch.unwrap()};
  CHECK_EQUAL(output.schema(), schema);
  CHECK_EQUAL(export_values({output}),
              (std::vector<tenzir::data>{
                materialize_legacy(RowView<Data>{source.get(2)}),
                materialize_legacy(RowView<Data>{source.get(1)}),
              }));
  auto only_nulls
    = to_arrow_record_batch(source, schema, std::array<storage::Index, 1>{2});
  REQUIRE(only_nulls);
  CHECK(only_nulls.unwrap()->ValidateFull().ok());
  CHECK_EQUAL(export_values({tenzir::table_slice{only_nulls.unwrap()}}),
              (std::vector<tenzir::data>{
                materialize_legacy(RowView<Data>{source.get(2)}),
              }));
  CHECK(not to_arrow_record_batch(source, schema,
                                  std::array<storage::Index, 1>{0}));
  CHECK(not to_arrow_record_batch(source, schema,
                                  std::array<storage::Index, 1>{3}));
}

TEST("Arrow column export repeats constant nested lists and refines nulls") {
  auto row = Record{{"parent", Record{{"x", Int{1}}, {"empty", List{}}}},
                    {"lists", List{List{Int{2}, Null{}}, List{}, Null{}}}};
  auto events = export_events(row, 5);
  auto baseline = to_table_slices(export_events(row));
  REQUIRE_EQUAL(baseline.size(), 1u);
  auto rows = std::array<storage::Index, 3>{4, 0, 2};
  auto batch = to_arrow_record_batch(events.data, baseline[0].schema(), rows);
  REQUIRE(batch);
  auto output = tenzir::table_slice{batch.unwrap()};
  CHECK_EQUAL(export_values({output}),
              (std::vector<tenzir::data>(3, export_values(baseline)[0])));
  auto empty = to_arrow_record_batch(events.data, baseline[0].schema(), {});
  REQUIRE(empty);
  CHECK_EQUAL(empty.unwrap()->num_rows(), 0);
  CHECK(empty.unwrap()->ValidateFull().ok());
}

TEST("import conversion stores mixed list elements as strings") {
  auto buffer = tenzir::ImportConversionBuffer{"events", false};
  auto good = export_events(Record{{"xs", List{Int{1}}}});
  good.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(buffer.add(good, good.mask));
  auto ip = tenzir::ip::v4(uint32_t{0x34d8dc01});
  auto mixed = export_events(Record{
    {"xs", List{Int{1}, String{"x"}, Null{}}},
    {"answers",
     List{Record{{"rdata", String{"example.com"}}}, Record{{"rdata", ip}}}},
    {"nested", List{List{Int{2}, String{"y"}}}},
  });
  mixed.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(buffer.add(mixed, mixed.mask));
  CHECK_EQUAL(buffer.rows(), 2u);
  auto output = buffer.snapshot();
  REQUIRE(output);
  CHECK_EQUAL(export_values(output.unwrap()),
              (std::vector<tenzir::data>{
                tenzir::record{{"xs", tenzir::list{Int{1}}}},
                tenzir::record{
                  {"xs", tenzir::list{"1", "x", caf::none}},
                  {"answers", tenzir::list{"{rdata:\"example.com\"}",
                                           "{rdata:52.216.220.1}"}},
                  {"nested", tenzir::list{tenzir::list{"2", "y"}}},
                },
              }));
}

TEST("import conversion discovers selected nested schemas from columns") {
  auto rows = std::vector<Record>{
    Record{{"ignored", List{Int{1}, String{"invalid"}}}},
    Record{{"parent", Record{{"x", Null{}}}}, {"items", List{}}},
    Record{{"parent", Record{{"x", Int{1}}}}, {"items", List{Null{}, Int{2}}}},
    Record{{"parent", Record{{"x", String{"s"}}}},
           {"items", List{String{"t"}}}},
    Record{{"items", List{List{}, List{Null{}, Int{3}}}}, {"parent", Null{}}},
    Record{{"parent", Record{{"y", Bool{true}}}},
           {"items", List{Record{{"a", Null{}}}, Record{{"a", Int{4}}}}}},
    Record{{"parent", Null{}}, {"items", List{Null{}}}},
  };
  auto builder = ArrayBuilder<Record>{};
  for (auto const& row : rows) {
    append_export_row(builder, row);
  }
  auto events = Events{builder.finish(), storage::BitMap{7, true},
                       Events::Meta::make_empty(7, "events")};
  auto selection = bitmap({false, true, true, true, true, true, true});
  auto batch = tenzir::ImportConversionBuffer{"events", false};
  REQUIRE(batch.add(events, selection));
  auto singles = tenzir::ImportConversionBuffer{"events", false};
  for (auto i = size_t{1}; i < rows.size(); ++i) {
    auto single = export_events(rows[i]);
    single.meta = Events::Meta::make_empty(1, "events");
    REQUIRE(singles.add(single, single.mask));
  }
  auto actual = batch.snapshot();
  auto expected = singles.snapshot();
  REQUIRE(actual);
  REQUIRE(expected);
  CHECK_EQUAL(batch.rows(), 6u);
  CHECK_EQUAL(export_values(actual.unwrap()), export_values(expected.unwrap()));
  auto expanded_schemas = [](auto const& slices) {
    auto result = std::vector<tenzir::type>{};
    for (auto const& slice : slices) {
      result.insert(result.end(), slice.rows(), slice.schema());
    }
    return result;
  };
  CHECK_EQUAL(expanded_schemas(actual.unwrap()),
              expanded_schemas(expected.unwrap()));
}

TEST("import conversion preserves first-fit decisions as schemas refine") {
  auto rows = std::vector<Record>{
    Record{{"x", Int{1}}, {"y", Null{}}},
    Record{{"x", String{"s"}}, {"y", Null{}}},
    Record{{"x", Null{}}, {"y", Int{2}}},
    Record{{"x", String{"t"}}, {"y", String{"u"}}},
    Record{{"x", Null{}}, {"y", Int{3}}},
    Record{{"x", Null{}}, {"y", Null{}}},
    Record{{"x", Int{4}}, {"y", Int{5}}},
  };
  auto builder = ArrayBuilder<Record>{};
  for (auto const& row : rows) {
    append_export_row(builder, row);
  }
  auto events = Events{builder.finish(), storage::BitMap{7, true},
                       Events::Meta::make_empty(7, "events")};
  auto batch = tenzir::ImportConversionBuffer{"events", false};
  REQUIRE(batch.add(events, events.mask));
  auto singles = tenzir::ImportConversionBuffer{"events", false};
  for (auto const& row : rows) {
    auto single = export_events(row);
    single.meta = Events::Meta::make_empty(1, "events");
    REQUIRE(singles.add(single, single.mask));
  }
  auto actual = batch.snapshot();
  auto expected = singles.snapshot();
  REQUIRE(actual);
  REQUIRE(expected);
  CHECK_EQUAL(export_values(actual.unwrap()), export_values(expected.unwrap()));
}

TEST("import conversion ignores incompatible list rows outside selection") {
  auto builder = ArrayBuilder<Record>{};
  append_export_row(builder, Record{{"xs", List{Int{1}, String{"bad"}}}});
  append_export_row(builder, Record{{"xs", List{Int{2}}}});
  append_export_row(builder, Record{{"xs", List{String{"three"}}}});
  auto events = Events{builder.finish(), bitmap({true, true, false}),
                       Events::Meta::make_empty(3, "events")};
  auto buffer = tenzir::ImportConversionBuffer{"events", false};
  REQUIRE(buffer.add(events, bitmap({false, true, false})));
  auto output = buffer.snapshot();
  REQUIRE(output);
  CHECK_EQUAL(export_values(output.unwrap()),
              (std::vector<tenzir::data>{
                tenzir::record{{"xs", tenzir::list{Int{2}}}},
              }));
  // Selecting the mixed row stores its elements as strings, but leaves the
  // homogeneous row next to it untouched.
  REQUIRE(buffer.add(events, events.mask));
  CHECK_EQUAL(buffer.rows(), 3u);
  auto mixed = buffer.snapshot();
  REQUIRE(mixed);
  CHECK_EQUAL(export_values(mixed.unwrap()),
              (std::vector<tenzir::data>{
                tenzir::record{{"xs", tenzir::list{Int{2}}}},
                tenzir::record{{"xs", tenzir::list{Int{2}}}},
                tenzir::record{{"xs", tenzir::list{"1", "bad"}}},
              }));
  CHECK(not buffer.add(events, bitmap({false, false, true})));
  CHECK_EQUAL(buffer.rows(), 3u);
}

TEST("import transport preserves selected values, order, and metadata") {
  auto builder = ArrayBuilder<Record>{};
  append_export_row(builder, Record{{"ignored", String{"backing"}}});
  append_export_row(builder, Record{{"b", List{Int{1}, Null{}, Int{2}}},
                                    {"a", Record{{"present", Null{}}}}});
  auto events = Events{builder.finish(), bitmap({false, true}),
                       Events::Meta::make_empty(2, "events")};
  events.meta.import_time = Array<Time>{
    storage::ConstantStorage<Time>{2, tenzir::time{std::chrono::seconds{7}}}};
  auto bytes = caf::byte_buffer{};
  auto serializer = caf::binary_serializer{bytes};
  REQUIRE(serializer.apply(events));
  auto restored = Events{};
  auto deserializer = caf::binary_deserializer{bytes};
  REQUIRE(deserializer.apply(restored));
  CHECK_EQUAL(restored.length(), 2);
  CHECK_EQUAL(restored.active_count(), 1u);
  CHECK(not restored.mask.get(0));
  CHECK_EQUAL(*restored.meta.name.get(1), "events");
  CHECK_EQUAL(*restored.meta.import_time.get(1),
              tenzir::time{std::chrono::seconds{7}});
  CHECK_EQUAL(record_field_names(restored.data.get(1)),
              (std::vector<std::string>{"b", "a"}));
  CHECK_GREATER(events.approx_held_storage(), size_t{0});
  CHECK_EQUAL(materialize_legacy(RowView<Data>{restored.data.get(1)}),
              (tenzir::data{tenzir::record{
                {"b", tenzir::list{Int{1}, caf::none, Int{2}}},
                {"a", tenzir::record{{"present", caf::none}}},
              }}));
}

TEST("import transport rejects malformed and non-record Bitz payloads") {
  CHECK(not decode_events(std::vector<std::byte>{std::byte{0}}));
  auto payload
    = bitz::encode(bitz::Batch{Array<Int>{storage::ConstantStorage<Int>{1, 42}},
                               storage::BitMap{1, true},
                               Events::Meta::make_empty(1, "events")});
  REQUIRE(payload);
  auto decoded = decode_events(std::move(payload).unwrap());
  REQUIRE(not decoded);
  CHECK_EQUAL(decoded.unwrap_err(), "event batch root must be a record array");
  auto sentinel = decode_events(std::vector<std::byte>{});
  REQUIRE(sentinel);
  CHECK_EQUAL(sentinel.unwrap().active_count(), 0u);
}

TEST("empty event message round-trips as end of stream") {
  auto bytes = caf::byte_buffer{};
  auto serializer = caf::binary_serializer{bytes};
  auto empty = Events{};
  REQUIRE(serializer.apply(empty));
  auto restored = Events{};
  auto deserializer = caf::binary_deserializer{bytes};
  REQUIRE(deserializer.apply(restored));
  CHECK_EQUAL(restored.active_count(), 0u);
}

TEST("event serialization retains an all-inactive batch") {
  auto events = export_events(Record{{"x", Int{42}}});
  events.mask = storage::BitMap{1, false};
  auto bytes = caf::byte_buffer{};
  auto serializer = caf::binary_serializer{bytes};
  REQUIRE(serializer.apply(events));
  auto restored = Events{};
  auto deserializer = caf::binary_deserializer{bytes};
  REQUIRE(deserializer.apply(restored));
  CHECK_EQUAL(restored.length(), 1);
  CHECK_EQUAL(restored.active_count(), 0u);
  CHECK(not restored.mask.get(0));
}

TEST("event transport accepts a frame larger than 64 MiB") {
  auto large = String(65u << 20, 'x');
  auto events = export_events(Record{{"payload", large}});
  auto bytes = caf::byte_buffer{};
  auto serializer = caf::binary_serializer{bytes};
  REQUIRE(serializer.apply(events));
  auto restored = Events{};
  auto deserializer = caf::binary_deserializer{bytes};
  REQUIRE(deserializer.apply(restored));
  REQUIRE_EQUAL(restored.length(), 1);
  auto row = restored.data.get(0);
  auto [name, value] = *row.begin();
  CHECK_EQUAL(name, "payload");
  CHECK_EQUAL(as_string(value), large);
}

TEST("event transport accepts more than one million rows") {
  auto const rows = storage::Index{(1 << 20) + 1};
  auto events
    = Events{Array<Record>::make_empty(rows), storage::BitMap{rows, true},
             Events::Meta::make_empty(rows, "events")};
  auto bytes = caf::byte_buffer{};
  auto serializer = caf::binary_serializer{bytes};
  REQUIRE(serializer.apply(events));
  auto restored = Events{};
  auto deserializer = caf::binary_deserializer{bytes};
  REQUIRE(deserializer.apply(restored));
  CHECK_EQUAL(restored.length(), rows);
  CHECK_EQUAL(restored.active_count(), rows);
}

TEST("import conversion preserves per-row import timestamps") {
  auto builder = ArrayBuilder<Record>{};
  append_export_row(builder, Record{{"x", Int{1}}});
  append_export_row(builder, Record{{"x", Int{2}}});
  auto events = Events{builder.finish(), storage::BitMap{2, true},
                       Events::Meta::make_empty(2, "events")};
  auto times = ArrayBuilder<Time>{};
  times.data(tenzir::time{std::chrono::seconds{1}});
  times.data(tenzir::time{std::chrono::seconds{2}});
  events.meta.import_time = times.finish();
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  REQUIRE(conversion.add(events, events.mask));
  auto slices = conversion.snapshot();
  REQUIRE(slices);
  REQUIRE_EQUAL(slices.unwrap().size(), 2u);
  CHECK_EQUAL(slices.unwrap()[0].import_time(),
              tenzir::time{std::chrono::seconds{1}});
  CHECK_EQUAL(slices.unwrap()[1].import_time(),
              tenzir::time{std::chrono::seconds{2}});
}

TEST("import memory accounting charges backing behind sparse selections") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("payload").data(String(4096, 'x'));
  builder.record().field("payload").data(String{"selected"});
  auto events = Events{builder.finish(), bitmap({false, true}),
                       Events::Meta::make_empty(2, "events")};
  CHECK_GREATER(events.approx_held_storage(), size_t{4096});
}

TEST("event import rejects unredacted secrets") {
  auto events = export_events(Record{{"secret", Secret{}}});
  auto encoded = encode_events(events);
  CHECK(not encoded);
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  CHECK(not conversion.add(events, events.mask));
}

TEST("import redacts nested secrets while preserving masks and metadata") {
  auto builder = ArrayBuilder<Record>{};
  append_export_row(builder, Record{{"value", String{"unchanged"}},
                                    {"items", List{String{"plain"}, Null{}}}});
  append_export_row(builder, Record{{"value", Secret{}},
                                    {"items", List{Secret{}, String{"plain"}}},
                                    {"nested", Record{{"secret", Secret{}}}}});
  auto events = Events{builder.finish(), bitmap({false, true}),
                       Events::Meta::make_empty(2, "redacted")};
  events.meta.import_time = Array<Time>{
    storage::ConstantStorage<Time>{2, tenzir::time{std::chrono::seconds{7}}}};
  auto [changed, redacted] = tenzir::redact_import_secrets(events);
  CHECK(changed);
  CHECK_EQUAL(redacted.length(), 2);
  CHECK_EQUAL(redacted.mask.length(), events.mask.length());
  CHECK_EQUAL(redacted.mask.get(0), events.mask.get(0));
  CHECK_EQUAL(redacted.mask.get(1), events.mask.get(1));
  CHECK_EQUAL(*redacted.meta.name.get(1), "redacted");
  CHECK_EQUAL(*redacted.meta.import_time.get(1),
              *events.meta.import_time.get(1));
  CHECK_EQUAL(materialize_legacy(RowView<Data>{redacted.data.get(1)}),
              (tenzir::data{tenzir::record{
                {"value", "***"},
                {"items", tenzir::list{"***", "plain"}},
                {"nested", tenzir::record{{"secret", "***"}}},
              }}));
  auto wire = encode_events(redacted);
  REQUIRE(wire);
  auto restored = decode_events(wire.unwrap());
  REQUIRE(restored);
  CHECK_EQUAL(restored.unwrap().active_count(), 1u);
  CHECK(not restored.unwrap().mask.get(0));
  CHECK(not encode_events(events));
}

TEST("import redaction retains secret-free backing and constant records") {
  auto events = export_events(Record{{"value", String{"plain"}}});
  events.data = std::move(events.data).to_primary();
  auto [changed, unchanged] = tenzir::redact_import_secrets(events);
  CHECK(not changed);
  CHECK_EQUAL(&*as<storage::RecordStorage>(unchanged.data.storage()),
              &*as<storage::RecordStorage>(events.data.storage()));
  auto constant
    = repeat(Data{Record{{"items", List{Secret{}, String{"plain"}}}}}, 3);
  events.data = *constant.try_as<Record>();
  events.mask = storage::BitMap{3, true};
  events.meta = Events::Meta::make_empty(3, "constant");
  auto result = tenzir::redact_import_secrets(events);
  CHECK(result.first);
  CHECK(not is<storage::RecordStorage>(result.second.data.storage()));
  REQUIRE(encode_events(result.second));
}

TEST("import conversion refines null parents and nested empty lists") {
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  auto first = export_events(Record{{"parent", Null{}}, {"items", List{}}});
  first.meta = Events::Meta::make_empty(1, "events");
  auto second = export_events(Record{{"parent", Record{{"value", Int{7}}}},
                                     {"items", List{Null{}, Int{2}}}});
  second.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(conversion.add(first, first.mask));
  REQUIRE(conversion.add(second, second.mask));
  auto output = conversion.snapshot();
  REQUIRE(output);
  REQUIRE_EQUAL(output.unwrap().size(), 2u);
  CHECK_EQUAL(output.unwrap()[0].schema(), output.unwrap()[1].schema());
  CHECK_EQUAL(
    export_values(output.unwrap()),
    (std::vector<tenzir::data>{
      tenzir::record{{"parent", caf::none}, {"items", tenzir::list{}}},
      tenzir::record{
        {"parent", tenzir::record{{"value", Int{7}}}},
        {"items", tenzir::list{caf::none, Int{2}}},
      },
    }));
}

TEST("import conversion keeps signed and unsigned schemas separate") {
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  auto signed_value = export_events(Record{{"value", Int{1}}});
  signed_value.meta = Events::Meta::make_empty(1, "events");
  auto unsigned_value = export_events(Record{{"value", UInt{1}}});
  unsigned_value.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(conversion.add(signed_value, signed_value.mask));
  REQUIRE(conversion.add(unsigned_value, unsigned_value.mask));
  auto output = conversion.snapshot();
  REQUIRE(output);
  REQUIRE_EQUAL(output.unwrap().size(), 2u);
  CHECK(output.unwrap()[0].schema() != output.unwrap()[1].schema());
}

TEST("import conversion seals unresolved fields as Arrow null") {
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  auto events
    = export_events(Record{{"unknown", Null{}}, {"items", List{Null{}}}});
  events.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(conversion.add(events, events.mask));
  auto output = conversion.snapshot();
  REQUIRE(output);
  REQUIRE_EQUAL(output.unwrap().size(), 1u);
  CHECK_EQUAL(
    output.unwrap()[0].schema(),
    (tenzir::type{
      "events",
      tenzir::record_type{{"unknown", tenzir::null_type{}},
                          {"items", tenzir::list_type{tenzir::null_type{}}}}}));
  CHECK_EQUAL(export_values(output.unwrap()),
              (std::vector<tenzir::data>{tenzir::record{
                {"unknown", caf::none},
                {"items", tenzir::list{caf::none}},
              }}));
}

TEST("fill null types from a reference schema") {
  auto reference = tenzir::type{
    "suricata.tls",
    tenzir::record_type{
      {"sni", tenzir::string_type{}},
      {"port", tenzir::type{"port", tenzir::uint64_type{}}},
      {"action", tenzir::enumeration_type{{"allowed"}, {"blocked"}}},
      {"chain", tenzir::list_type{tenzir::string_type{}}},
      {"ja3", tenzir::record_type{{"hash", tenzir::string_type{}},
                                  {"string", tenzir::string_type{}}}},
      {"client",
       tenzir::record_type{
         {"version", tenzir::string_type{}},
         {"kind", tenzir::enumeration_type{{"a"}, {"b"}}},
       }},
      {"count", tenzir::string_type{}},
    }};
  auto discovered = tenzir::type{tenzir::record_type{
    {"ja3", tenzir::record_type{{"hash", tenzir::string_type{}},
                                {"string", tenzir::null_type{}}}},
    {"sni", tenzir::null_type{}},
    {"port", tenzir::null_type{}},
    {"action", tenzir::null_type{}},
    {"chain", tenzir::list_type{tenzir::null_type{}}},
    {"client", tenzir::null_type{}},
    {"count", tenzir::int64_type{}},
    {"extra", tenzir::null_type{}},
  }};
  CHECK_EQUAL(
    fill_null_types(discovered, reference),
    (tenzir::type{tenzir::record_type{
      {"ja3", tenzir::record_type{{"hash", tenzir::string_type{}},
                                  {"string", tenzir::string_type{}}}},
      {"sni", tenzir::string_type{}},
      {"port", tenzir::uint64_type{}},
      {"action", tenzir::string_type{}},
      {"chain", tenzir::list_type{tenzir::string_type{}}},
      {"client", tenzir::record_type{{"version", tenzir::string_type{}},
                                     {"kind", tenzir::string_type{}}}},
      {"count", tenzir::int64_type{}},
      {"extra", tenzir::null_type{}},
    }}));
}

TEST("import conversion types remaining nulls from the registered schema") {
  auto reference = tenzir::type{
    "suricata.tls",
    tenzir::record_type{
      {"sni", tenzir::string_type{}},
      {"ja3", tenzir::record_type{{"hash", tenzir::string_type{}},
                                  {"string", tenzir::string_type{}}}},
      {"chain", tenzir::list_type{tenzir::string_type{}}},
    }};
  // Each buffer stands for one partition with a different set of null fields.
  auto convert = [&](Record row) {
    auto conversion
      = tenzir::ImportConversionBuffer{"suricata.tls", false, reference};
    auto events = export_events(std::move(row));
    events.meta = Events::Meta::make_empty(1, "suricata.tls");
    REQUIRE(conversion.add(events, events.mask));
    auto output = conversion.snapshot();
    REQUIRE(output);
    REQUIRE_EQUAL(output.unwrap().size(), 1u);
    return std::move(output).unwrap();
  };
  auto sparse = convert(
    Record{{"sni", String{"a.com"}}, {"ja3", Null{}}, {"chain", Null{}}});
  auto dense
    = convert(Record{{"sni", Null{}},
                     {"ja3", Record{{"hash", String{"x"}}, {"string", Null{}}}},
                     {"chain", List{String{"c"}}}});
  CHECK_EQUAL(sparse[0].schema(), dense[0].schema());
  CHECK_EQUAL(sparse[0].schema(), reference);
  CHECK_EQUAL(export_values(sparse), (std::vector<tenzir::data>{tenzir::record{
                                       {"sni", "a.com"},
                                       {"ja3", caf::none},
                                       {"chain", caf::none},
                                     }}));
  CHECK_EQUAL(export_values(dense),
              (std::vector<tenzir::data>{tenzir::record{
                {"sni", caf::none},
                {"ja3", tenzir::record{{"hash", "x"}, {"string", caf::none}}},
                {"chain", tenzir::list{"c"}},
              }}));
}

TEST("import conversion keeps the exact type of the registered schema") {
  auto ja3 = tenzir::type{
    "suricata.component.ja3",
    tenzir::record_type{
      {"hash", tenzir::type{tenzir::string_type{}, {{"index", "hash"}}}},
      {"string", tenzir::string_type{}},
    }};
  auto action = tenzir::type{"action", tenzir::enumeration_type{{"allowed"},
                                                                {"blocked"}}};
  auto reference = tenzir::type{
    "suricata.tls",
    tenzir::record_type{
      {"flow_id", tenzir::type{tenzir::uint64_type{}, {{"index", "hash"}}}},
      {"port", tenzir::type{"port", tenzir::uint64_type{}}},
      {"action", action},
      {"actions", tenzir::list_type{action}},
      {"ja3", ja3},
      {"ja3s", ja3},
    }};
  auto convert = [&](Record row) {
    auto conversion
      = tenzir::ImportConversionBuffer{"suricata.tls", false, reference};
    auto events = export_events(std::move(row));
    events.meta = Events::Meta::make_empty(1, "suricata.tls");
    REQUIRE(conversion.add(events, events.mask));
    auto output = conversion.snapshot();
    REQUIRE(output);
    REQUIRE_EQUAL(output.unwrap().size(), 1u);
    auto selected = conversion.selected_events();
    REQUIRE_EQUAL(selected.size(), 1u);
    CHECK_EQUAL(selected[0].first, output.unwrap()[0].schema());
    return std::move(output).unwrap();
  };
  auto output = convert(Record{
    {"flow_id", UInt{1}},
    {"port", UInt{443}},
    {"action", String{"blocked"}},
    {"actions", List{String{"allowed"}, Null{}}},
    {"ja3", Record{{"hash", String{"x"}}, {"string", Null{}}}},
    {"ja3s", Null{}},
  });
  CHECK_EQUAL(output[0].schema(), reference);
  CHECK_EQUAL(export_values(output),
              (std::vector<tenzir::data>{tenzir::record{
                {"flow_id", uint64_t{1}},
                {"port", uint64_t{443}},
                {"action", tenzir::enumeration{1}},
                {"actions", tenzir::list{tenzir::enumeration{0}, caf::none}},
                {"ja3", tenzir::record{{"hash", "x"}, {"string", caf::none}}},
                {"ja3s", caf::none},
              }}));
  // Strings that name no value of the enumeration stay strings, while the rest
  // of the schema keeps its names and attributes.
  auto unknown = convert(Record{
    {"flow_id", UInt{1}},
    {"port", UInt{443}},
    {"action", String{"dropped"}},
    {"actions", Null{}},
    {"ja3", Null{}},
    {"ja3s", Null{}},
  });
  auto const& schema = as<tenzir::record_type>(unknown[0].schema());
  CHECK_EQUAL(unknown[0].schema().name(), "suricata.tls");
  CHECK_EQUAL(schema.field(0).type,
              (tenzir::type{tenzir::uint64_type{}, {{"index", "hash"}}}));
  CHECK_EQUAL(schema.field(2).type, tenzir::type{tenzir::string_type{}});
  CHECK_EQUAL(schema.field(4).type, ja3);
  CHECK_EQUAL(export_values(unknown)[0], (tenzir::data{tenzir::record{
                                           {"flow_id", uint64_t{1}},
                                           {"port", uint64_t{443}},
                                           {"action", "dropped"},
                                           {"actions", caf::none},
                                           {"ja3", caf::none},
                                           {"ja3s", caf::none},
                                         }}));
}

TEST("import conversion checks enumerations across buffered batches") {
  auto action = tenzir::enumeration_type{{"allowed"}, {"blocked"}};
  auto reference
    = tenzir::type{"suricata.alert", tenzir::record_type{
                                       {"action", action},
                                       {"actions", tenzir::list_type{action}},
                                     }};
  auto conversion
    = tenzir::ImportConversionBuffer{"suricata.alert", false, reference};
  auto add = [&](Record row, storage::Index count) {
    // Constant columns, including the constant list, hold one value for all
    // rows.
    auto events = export_events(std::move(row), count);
    events.meta = Events::Meta::make_empty(count, "suricata.alert");
    REQUIRE(conversion.add(events, events.mask));
  };
  add(Record{{"action", String{"allowed"}},
             {"actions", List{String{"allowed"}, String{"blocked"}}}},
      3);
  auto before = conversion.snapshot();
  REQUIRE(before);
  REQUIRE_EQUAL(before.unwrap().size(), 1u);
  CHECK_EQUAL(before.unwrap()[0].schema(), reference);
  // A later batch with a string that names no value turns that enumeration
  // into a string for all rows of the partition, while the other stays.
  add(Record{{"action", String{"dropped"}},
             {"actions", List{String{"blocked"}}}},
      2);
  auto expected
    = tenzir::type{"suricata.alert", tenzir::record_type{
                                       {"action", tenzir::string_type{}},
                                       {"actions", tenzir::list_type{action}},
                                     }};
  auto after = conversion.snapshot();
  REQUIRE(after);
  REQUIRE_EQUAL(after.unwrap().size(), 2u);
  for (auto const& slice : after.unwrap()) {
    CHECK_EQUAL(slice.schema(), expected);
  }
  for (auto const& [schema, events] : conversion.selected_events()) {
    CHECK_EQUAL(schema, expected);
  }
  auto values = export_values(after.unwrap());
  REQUIRE_EQUAL(values.size(), 5u);
  CHECK_EQUAL(
    values[0],
    (tenzir::data{tenzir::record{
      {"action", "allowed"},
      {"actions", tenzir::list{tenzir::enumeration{0}, tenzir::enumeration{1}}},
    }}));
  CHECK_EQUAL(values[4], (tenzir::data{tenzir::record{
                           {"action", "dropped"},
                           {"actions", tenzir::list{tenzir::enumeration{1}}},
                         }}));
}

TEST("import conversion snapshots do not freeze inference") {
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  auto unknown = export_events(Record{{"value", Null{}}});
  unknown.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(conversion.add(unknown, unknown.mask));
  auto before = conversion.snapshot();
  REQUIRE(before);
  CHECK(tenzir::is<tenzir::null_type>(
    tenzir::as<tenzir::record_type>(before.unwrap()[0].schema()).field(0).type));
  auto concrete = export_events(Record{{"value", String{"known"}}});
  concrete.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(conversion.add(concrete, concrete.mask));
  auto after = conversion.snapshot();
  REQUIRE(after);
  REQUIRE_EQUAL(after.unwrap().size(), 2u);
  CHECK_EQUAL(after.unwrap()[0].schema(), after.unwrap()[1].schema());
  CHECK(tenzir::is<tenzir::string_type>(
    tenzir::as<tenzir::record_type>(after.unwrap()[0].schema()).field(0).type));
}

TEST("import conversion stores invalid UTF-8 blobs in mixed lists as Base64") {
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  auto mixed = export_events(Record{
    {"items", List{Blob{std::byte{0xff}}, Int{1}}},
    {"nested", List{Record{{"b", Blob{std::byte{0xff}}}}, Int{2}}},
    {"valid", List{Blob{std::byte{'a'}}, Int{3}}},
  });
  mixed.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(conversion.add(mixed, mixed.mask));
  auto output = conversion.snapshot();
  REQUIRE(output);
  CHECK_EQUAL(export_values(output.unwrap()),
              (std::vector<tenzir::data>{
                tenzir::record{
                  {"items", tenzir::list{"\"/w==\"", "1"}},
                  {"nested", tenzir::list{"{\"b\":\"/w==\"}", "2"}},
                  {"valid", tenzir::list{"a", "3"}},
                },
              }));
}

TEST("import conversion stringifies incompatible record elements in a list") {
  auto conversion = tenzir::ImportConversionBuffer{"events", false};
  auto mixed = export_events(Record{{
    "items",
    List{Record{{"a", Int{1}}}, Record{{"b", Int{2}}}},
  }});
  mixed.meta = Events::Meta::make_empty(1, "events");
  REQUIRE(conversion.add(mixed, mixed.mask));
  CHECK_EQUAL(conversion.rows(), 1u);
  auto output = conversion.snapshot();
  REQUIRE(output);
  CHECK_EQUAL(export_values(output.unwrap()),
              (std::vector<tenzir::data>{
                tenzir::record{{"items", tenzir::list{"{a:1}", "{b:2}"}}},
              }));
}

TEST("ArrowExportBuilder refines null across batches and accepts later null") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location{10, 20};
  auto nulls = export_events(Record{{"x", Null{}}}, 2);
  auto first = exporter.add(nulls, dh, loc);
  REQUIRE(first);
  CHECK(first->empty());
  auto second = exporter.add(export_events(Record{{"x", Int{42}}}), dh, loc);
  REQUIRE(second);
  REQUIRE_EQUAL(second->size(), 1u);
  CHECK_EQUAL(export_values(*second),
              (std::vector<tenzir::data>{tenzir::record{{"x", caf::none}},
                                         tenzir::record{{"x", caf::none}},
                                         tenzir::record{{"x", int64_t{42}}}}));
  auto third = exporter.add(nulls, dh, loc);
  REQUIRE(third);
  REQUIRE_EQUAL(third->size(), 1u);
  CHECK_EQUAL((*second)[0].schema(), (*third)[0].schema());
  CHECK_EQUAL(export_values(*third),
              (std::vector<tenzir::data>{tenzir::record{{"x", caf::none}},
                                         tenzir::record{{"x", caf::none}}}));
  auto end = exporter.finish(dh, loc);
  REQUIRE(end);
  CHECK(end->empty());
  CHECK(dh.empty());
}

TEST("ArrowExportBuilder recursively refines nested list children") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location::unknown;
  auto first = exporter.add(
    export_events(Record{{"xs", List{List{Null{}}, List{}}}}), dh, loc);
  REQUIRE(first);
  CHECK(first->empty());
  auto second
    = exporter.add(export_events(Record{{"xs", List{List{Int{7}}}}}), dh, loc);
  REQUIRE(second);
  CHECK_EQUAL(
    export_values(*second),
    (std::vector<tenzir::data>{
      tenzir::record{
        {"xs", tenzir::list{tenzir::list{caf::none}, tenzir::list{}}}},
      tenzir::record{{"xs", tenzir::list{tenzir::list{int64_t{7}}}}}}));
  auto third = exporter.add(
    export_events(Record{{"xs", List{List{Null{}}, List{}}}}), dh, loc);
  REQUIRE(third);
  REQUIRE_EQUAL(second->size(), 1u);
  REQUIRE_EQUAL(third->size(), 1u);
  CHECK_EQUAL((*second)[0].schema(), (*third)[0].schema());
  CHECK_EQUAL(export_values(*third).front(), export_values(*second).front());
  CHECK(dh.empty());
}

TEST("ArrowExportBuilder EOF flushes unresolved nulls and empty lists") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location::unknown;
  auto empty = exporter.finish(dh, loc);
  REQUIRE(empty);
  CHECK(empty->empty());
  // Use a fresh stream: finish freezes discovery even when no rows arrived.
  exporter = ArrowExportBuilder{};
  auto first = exporter.add(
    export_events(Record{{"x", Null{}}, {"xs", List{}}}), dh, loc);
  REQUIRE(first);
  CHECK(first->empty());
  auto end = exporter.finish(dh, loc);
  REQUIRE(end);
  CHECK_EQUAL(export_values(*end),
              (std::vector<tenzir::data>{
                tenzir::record{{"x", caf::none}, {"xs", tenzir::list{}}}}));
  CHECK(dh.empty());
}

TEST("ArrowExportBuilder row limit freezes discovery within a batch") {
  auto exporter = ArrowExportBuilder{ArrowExportBuilder::Limits{.rows = 2}};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location{4, 18, 2};
  auto first = exporter.add(export_events(Record{{"x", Null{}}}), dh, loc);
  REQUIRE(first);
  CHECK(first->empty());
  auto second = exporter.add(export_events(Record{{"x", Null{}}}, 3), dh, loc);
  REQUIRE(second);
  CHECK_EQUAL(export_values(*second).size(), 4u);
  auto late = exporter.add(export_events(Record{{"x", Int{1}}}), dh, loc);
  CHECK(not late);
  check_export_error(dh, loc);
}

TEST("ArrowExportBuilder byte limit freezes even one oversized row") {
  auto exporter = ArrowExportBuilder{ArrowExportBuilder::Limits{.bytes = 1}};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location{8, 24, 3};
  auto first = exporter.add(export_events(Record{{"x", Null{}}}), dh, loc);
  REQUIRE(first);
  CHECK_EQUAL(export_values(*first).size(), 1u);
  auto late = exporter.add(export_events(Record{{"x", Int{1}}}), dh, loc);
  CHECK(not late);
  check_export_error(dh, loc);
}

TEST("ArrowExportBuilder byte limit allows discovery before oversized row") {
  auto exporter = ArrowExportBuilder{ArrowExportBuilder::Limits{.bytes = 4096}};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location{8, 24};
  auto first = exporter.add(
    export_events(Record{{"x", Null{}}, {"text", String{"small"}}}), dh, loc);
  REQUIRE(first);
  CHECK(first->empty());
  auto second = exporter.add(
    export_events(Record{{"x", Null{}}, {"text", String(8192, 'x')}}), dh, loc);
  REQUIRE(second);
  CHECK_EQUAL(export_values(*second).size(), 2u);
  auto late = exporter.add(
    export_events(Record{{"x", Int{1}}, {"text", String{"small"}}}), dh, loc);
  CHECK(not late);
  check_export_error(dh, loc);
}

TEST("ArrowExportBuilder rejects late refinement within one batch") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").null();
  builder.record().field("x").null();
  builder.record().field("x").data(int64_t{1});
  auto events = Events{builder.finish(), storage::BitMap{3, true},
                       Events::Meta::make_empty(3)};
  auto exporter = ArrowExportBuilder{ArrowExportBuilder::Limits{.rows = 2}};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location{12, 20};
  CHECK(not exporter.add(events, dh, loc));
  check_export_error(dh, loc);
}

TEST("ArrowExportBuilder rejects field reordering") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location{4, 12};
  auto first = exporter.add(export_events(Record{{"x", Int{1}}, {"y", Int{2}}}),
                            dh, loc);
  REQUIRE(first);
  auto second = exporter.add(
    export_events(Record{{"y", Int{2}}, {"x", Int{1}}}), dh, loc);
  CHECK(not second);
  check_export_error(dh, loc);
}

TEST("ArrowExportBuilder rejects concrete changes and new fields") {
  for (auto const& changed :
       {Record{{"x", String{"incompatible"}}},
        Record{{"x", Int{1}}, {"new", Int{2}}},
        Record{{"new", Int{2}}, {"x", Int{1}}}, Record{}}) {
    auto exporter = ArrowExportBuilder{};
    auto dh = tenzir::collecting_diagnostic_handler{};
    auto loc = tenzir::location{11, 19};
    auto first = exporter.add(export_events(Record{{"x", Int{1}}}), dh, loc);
    REQUIRE(first);
    auto second = exporter.add(export_events(changed), dh, loc);
    CHECK(not second);
    check_export_error(dh, loc);
  }
}

TEST("ArrowExportBuilder rejects schema name and internal metadata changes") {
  for (auto internal : {false, true}) {
    auto exporter = ArrowExportBuilder{};
    auto dh = tenzir::collecting_diagnostic_handler{};
    auto loc = tenzir::location{1, 9};
    auto events = export_events(Record{{"x", Null{}}});
    auto first = exporter.add(events, dh, loc);
    REQUIRE(first);
    CHECK(first->empty());
    if (internal) {
      auto values = ArrayBuilder<Bool>{};
      values.data(true);
      events.meta.internal = values.finish();
    } else {
      auto values = ArrayBuilder<String>{};
      values.data("changed");
      events.meta.name = values.finish();
    }
    auto second = exporter.add(events, dh, loc);
    CHECK(not second);
    auto diagnostics = check_export_error(dh, loc);
    REQUIRE(not diagnostics[0].notes.empty());
    CHECK_EQUAL(diagnostics[0].notes[0].message, "schema metadata changed");
  }
}

TEST("ArrowExportBuilder ignores masked schemas and preserves active row "
     "order") {
  auto builder = ArrayBuilder<Record>{};
  builder.record().field("x").data(int64_t{3});
  builder.record().field("different").data("ignored");
  builder.record().field("x").data(int64_t{1});
  builder.record().field("x").data(int64_t{2});
  auto events = Events{builder.finish(), bitmap({true, false, true, true}),
                       Events::Meta::make_empty(4)};
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto first = exporter.add(events, dh, tenzir::location::unknown);
  REQUIRE(first);
  CHECK_EQUAL(export_values(*first),
              (std::vector<tenzir::data>{tenzir::record{{"x", int64_t{3}}},
                                         tenzir::record{{"x", int64_t{1}}},
                                         tenzir::record{{"x", int64_t{2}}}}));
  events.mask = storage::BitMap{4, false};
  auto empty = exporter.add(events, dh, tenzir::location::unknown);
  REQUIRE(empty);
  CHECK(empty->empty());
  CHECK(dh.empty());
}

TEST("ArrowExportBuilder validates every frozen row before field union") {
  auto baseline = Record{{"x", Int{1}}, {"y", Int{2}}};
  for (auto const& changed :
       {Record{{"x", Int{1}}}, Record{{"y", Int{2}}, {"x", Int{1}}},
        Record{{"x", Int{1}}, {"y", Int{2}}, {"z", Null{}}},
        Record{{"x", String{"wrong"}}, {"y", Int{2}}}}) {
    for (auto separate_batch : {false, true}) {
      auto exporter = ArrowExportBuilder{};
      auto dh = tenzir::collecting_diagnostic_handler{};
      auto loc = tenzir::location{1, 3};
      if (separate_batch) {
        REQUIRE(exporter.add(export_events(baseline), dh, loc));
      }
      auto builder = ArrayBuilder<Record>{};
      append_export_row(builder, baseline);
      append_export_row(builder, baseline);
      append_export_row(builder, changed);
      append_export_row(builder, baseline);
      auto events = Events{builder.finish(), storage::BitMap{4, true},
                           Events::Meta::make_empty(4)};
      CHECK(not exporter.add(events, dh, loc));
      auto diagnostics = check_export_error(dh, loc);
      CHECK_EQUAL(diagnostics[0].notes.size(), 3u);
    }
  }
}

TEST("ArrowExportBuilder validates nested frozen record shapes") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location::unknown;
  auto baseline = Record{{"r", Record{{"x", Int{1}}, {"y", Int{2}}}}};
  REQUIRE(exporter.add(export_events(baseline), dh, loc));
  auto builder = ArrayBuilder<Record>{};
  append_export_row(builder, baseline);
  append_export_row(builder, Record{{"r", Record{{"x", Int{1}}}}});
  auto events = Events{builder.finish(), storage::BitMap{2, true},
                       Events::Meta::make_empty(2)};
  CHECK(not exporter.add(events, dh, loc));
  check_export_error(dh, loc);
}

TEST("ArrowExportBuilder bounds frozen output batches and normalizes nulls") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto loc = tenzir::location::unknown;
  REQUIRE(exporter.add(export_events(Record{{"x", Int{1}}}), dh, loc));
  auto result
    = exporter.add(export_events(Record{{"x", Null{}}}, 3000), dh, loc);
  REQUIRE(result);
  CHECK_EQUAL(result->size(), 3u);
  CHECK_EQUAL(export_values(*result).size(), 3000u);
  for (auto const& slice : *result) {
    CHECK_EQUAL(to_record_batch(slice)->column(0)->type_id(),
                arrow::Type::INT64);
  }
  CHECK(dh.empty());
}

TEST("ArrowExportBuilder preserves internal metadata in frozen batches") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto events = export_events(Record{{"x", Int{7}}}, 2048);
  events.meta.internal = Array<Bool>{storage::BitMap{2048, true}};
  auto output = exporter.add(events, dh, tenzir::location::unknown);
  REQUIRE(output);
  CHECK_EQUAL(export_values(*output).size(), 2048u);
  for (auto const& slice : *output) {
    CHECK(slice.schema().attribute("internal").has_value());
    CHECK(to_record_batch(slice)->ValidateFull().ok());
  }
  CHECK(dh.empty());
}

TEST("ArrowExportBuilder charges field names and schema names per slice") {
  for (auto schema_name : {false, true}) {
    auto exporter
      = ArrowExportBuilder{ArrowExportBuilder::Limits{.bytes = 4096}};
    auto dh = tenzir::collecting_diagnostic_handler{};
    auto loc = tenzir::location::unknown;
    auto field = schema_name ? std::string{"x"} : std::string(8192, 'x');
    auto events = export_events(Record{{field, Null{}}});
    if (schema_name) {
      auto names = ArrayBuilder<String>{};
      names.data(std::string(8192, 's'));
      events.meta.name = names.finish();
    }
    auto first = exporter.add(events, dh, loc);
    REQUIRE(first);
    CHECK_EQUAL(export_values(*first).size(), 1u);
    events.data = export_events(Record{{field, Int{1}}}).data;
    CHECK(not exporter.add(events, dh, loc));
    auto diagnostics = check_export_error(dh, loc);
    REQUIRE_EQUAL(diagnostics[0].notes.size(), 4u);
    CHECK(diagnostics[0].notes.back().message.find("inference window ended")
          != std::string::npos);
  }
}

TEST("ArrowExportBuilder limit note only explains null refinement") {
  for (auto refinement : {false, true}) {
    auto exporter = ArrowExportBuilder{ArrowExportBuilder::Limits{.rows = 1}};
    auto dh = tenzir::collecting_diagnostic_handler{};
    auto loc = tenzir::location::unknown;
    REQUIRE(exporter.add(export_events(Record{{"x", Null{}}}), dh, loc));
    auto changed = refinement ? Record{{"x", Int{1}}} : Record{{"y", Int{1}}};
    CHECK(not exporter.add(export_events(changed), dh, loc));
    auto diagnostics = check_export_error(dh, loc);
    CHECK_EQUAL(diagnostics[0].notes.size(), refinement ? 4u : 3u);
  }
}

TEST("ArrowExportBuilder retains heterogeneous list stringification") {
  auto exporter = ArrowExportBuilder{};
  auto dh = tenzir::collecting_diagnostic_handler{};
  auto events = export_events(Record{
    {"xs", List{Int{1}, String{"x"}, Null{}, true, Record{{"a", Int{2}}}}}});
  for (auto i = 0; i < 2; ++i) {
    auto result = exporter.add(events, dh, tenzir::location::unknown);
    REQUIRE(result);
    CHECK_EQUAL(
      export_values(*result),
      (std::vector<tenzir::data>{tenzir::record{
        {"xs", tenzir::list{"1", "x", "null", "true", R"({"a":2})"}}}}));
  }
  CHECK(dh.empty());
}

TEST("mapping an alternative handles plain arrays and absent types") {
  auto input = Array<Data>{Array<Int>{storage::ConstantStorage<Int>{2, 7}}};
  auto calls = 0;
  auto unchanged = input.map_alternative<Record>([&](auto records) {
    ++calls;
    return std::move(records.data);
  });
  CHECK_EQUAL(calls, 0);
  CHECK_EQUAL(materialize_legacy(unchanged.get(0)), (tenzir::data{int64_t{7}}));
  auto mapped = input.map_alternative<Int>([&](auto ints) {
    ++calls;
    CHECK_EQUAL(ints.present.true_count(), 2);
    return Array<Int>{storage::ConstantStorage<Int>{2, 9}};
  });
  CHECK_EQUAL(calls, 1);
  CHECK_EQUAL(materialize_legacy(mapped.get(1)), (tenzir::data{int64_t{9}}));
  CHECK_EQUAL(materialize_legacy(input.get(1)), (tenzir::data{int64_t{7}}));
}

TEST("mapping a union alternative preserves other values and selection") {
  auto builder = ArrayBuilder<Data>{};
  builder.data(Int{1});
  builder.data(std::string_view{"untouched"});
  builder.null();
  auto input = builder.finish();
  auto calls = 0;
  auto const& before = tenzir::as<UnionArray>(input);
  auto mapped = Array<Data>{before.map_alternative<Int>([&](auto ints) {
    ++calls;
    CHECK_EQUAL(ints.present.true_count(), 1);
    CHECK(ints.present.get(0));
    return Array<Int>{storage::ConstantStorage<Int>{3, 42}};
  })};
  CHECK_EQUAL(calls, 1);
  auto const& after = tenzir::as<UnionArray>(mapped);
  auto before_text = input.get(1);
  auto after_text = mapped.get(1);
  CHECK((*tenzir::as<RowView<String>>(before_text)).data()
        == (*tenzir::as<RowView<String>>(after_text)).data());
  for (auto row = storage::Index{0}; row < 3; ++row) {
    CHECK_EQUAL(before.alternative_index_at(row),
                after.alternative_index_at(row));
    for (auto i = size_t{0}; i < before.fields().size(); ++i) {
      CHECK_EQUAL(before.fields()[i].present.get(row),
                  after.fields()[i].present.get(row));
    }
  }
  CHECK_EQUAL(materialize_legacy(mapped.get(0)), (tenzir::data{int64_t{42}}));
  CHECK_EQUAL(materialize_legacy(mapped.get(1)), (tenzir::data{"untouched"}));
  CHECK_EQUAL(materialize_legacy(mapped.get(2)), (tenzir::data{caf::none}));
  CHECK_EQUAL(materialize_legacy(input.get(0)), (tenzir::data{int64_t{1}}));
  auto unchanged = input.map_alternative<Record>([&](auto records) {
    ++calls;
    return std::move(records.data);
  });
  CHECK_EQUAL(calls, 1);
  CHECK_EQUAL(materialize_legacy(unchanged.get(0)), (tenzir::data{int64_t{1}}));
}

TEST("consuming alternative mapping reuses unique storage and detaches shared "
     "storage") {
  for (auto union_input : {false, true}) {
    for (auto shared : {false, true}) {
      auto builder = ArrayBuilder<Data>{};
      builder.record().field("x").data(Int{1});
      if (union_input) {
        builder.data(std::string_view{"untouched"});
      }
      auto input = builder.finish();
      auto const size = input.length();
      auto const* record_storage = [&] {
        auto records = input.get_alternative<Record>();
        REQUIRE(records);
        return &*tenzir::as<storage::RecordStorage>(records->data.storage());
      }();
      auto const* fields
        = union_input ? tenzir::as<UnionArray>(input).fields().data() : nullptr;
      auto const record_index
        = union_input ? tenzir::as<UnionArray>(input).alternative_index_at(0)
                      : 0;
      auto const string_index
        = union_input ? tenzir::as<UnionArray>(input).alternative_index_at(1)
                      : 0;
      auto alias = tenzir::Option<Array<Data>>{};
      if (shared) {
        alias = input;
      }
      auto calls = 0;
      auto mapped = std::move(input).map_alternative<Record>([&](auto records) {
        ++calls;
        CHECK_EQUAL(records.present.true_count(), 1);
        return std::move(records.data)
          .with_field_overwrite("x",
                                {repeat(Data{Int{9}}, size), records.present});
      });
      CHECK_EQUAL(calls, 1);
      CHECK_EQUAL(materialize_legacy(mapped.get(0)),
                  (tenzir::data{tenzir::record{{"x", int64_t{9}}}}));
      auto records = mapped.get_alternative<Record>();
      REQUIRE(records);
      CHECK_EQUAL(&*tenzir::as<storage::RecordStorage>(records->data.storage())
                    == record_storage,
                  not shared);
      if (alias) {
        CHECK_EQUAL(materialize_legacy(alias->get(0)),
                    (tenzir::data{tenzir::record{{"x", int64_t{1}}}}));
      }
      if (union_input) {
        auto const& result = tenzir::as<UnionArray>(mapped);
        CHECK_EQUAL(result.fields().data() == fields, not shared);
        CHECK_EQUAL(materialize_legacy(mapped.get(1)),
                    tenzir::data{"untouched"});
        CHECK_EQUAL(result.alternative_index_at(0), record_index);
        CHECK_EQUAL(result.alternative_index_at(1), string_index);
      }
    }
  }
}

TEST("consuming an absent alternative leaves shared union storage intact") {
  auto builder = ArrayBuilder<Data>{};
  builder.data(Int{1});
  builder.data(std::string_view{"untouched"});
  auto input = builder.finish();
  auto alias = input;
  auto mapped = std::move(input).map_alternative<Record>([](auto records) {
    FAIL("callback must not run for an absent alternative");
    return std::move(records.data);
  });
  CHECK(tenzir::as<UnionArray>(mapped).fields().data()
        == tenzir::as<UnionArray>(alias).fields().data());
}

TEST("null field removal leaves constant no-op records intact") {
  auto record = Array<Record>{storage::ConstantStorage<Record, RowView<Record>>{
    1000, Record{{"text", String(4096, 'x')},
                 {"nested", Record{{"keep", Int{1}}}},
                 {"list", List{Record{{"null", Null{}}}}}}}};
  using Constant = storage::ConstantStorage<Record, RowView<Record>>;
  auto const* value = &tenzir::as<Constant>(record.storage()).value();
  auto selection = NullFieldSelection{.recursive = true, .children = {}};
  CHECK(not selection.apply(record, storage::BitMap{1000, true}));
  CHECK(&tenzir::as<Constant>(record.storage()).value() == value);
}

TEST("null field removal keeps constant payloads constant") {
  auto record = Array<Record>{storage::ConstantStorage<Record, RowView<Record>>{
    3, Record{{"text", String(4096, 'x')},
              {"null", Null{}},
              {"list", List{Record{{"null", Null{}}}}}}}};
  auto original = record;
  auto active = storage::BitMap::Mutable{3};
  active.set(1, true);
  auto selection = NullFieldSelection{.recursive = true, .children = {}};
  CHECK(selection.apply(record, std::move(active).finish()));
  auto text = record.field("text")->data.try_as<String>();
  REQUIRE(text);
  CHECK((tenzir::is<storage::ConstantStorage<String, std::string_view>>(
    text->storage())));
  auto list = record.field("list")->data.try_as<List>();
  REQUIRE(list);
  CHECK((tenzir::is<storage::ConstantStorage<List, RowView<List>>>(
    list->storage())));
  CHECK(record.field("null")->present.get(0));
  CHECK(not record.field("null")->present.get(1));
  CHECK(record.field("null")->present.get(2));
  CHECK(original.field("null")->present.get(1));
  CHECK_EQUAL(record_field_names(record.get(1)).size(), 2u);
  CHECK_EQUAL(record_field_names(record.get(0)).size(), 3u);
}

TEST("null field removal refreshes the cached record size") {
  constexpr auto length = storage::Index{100'000};
  auto record
    = Array<Record>{storage::ConstantStorage<Record, RowView<Record>>{
                      length, Record{{"null", Null{}},
                                     {"nested", Record{{"null", Null{}},
                                                       {"keep", Int{1}}}}}}}
        .to_primary();
  auto const before = record.approx_bytes();
  auto const nested_before
    = record.field("nested")->data.try_as<Record>()->to_primary().approx_bytes();
  // Removing `null` from every other row turns its constant presence bitmap
  // into an allocated one, at both levels.
  auto active = storage::BitMap::Mutable{length};
  for (auto row = storage::Index{0}; row < length; row += 2) {
    active.set(row, true);
  }
  auto selection = NullFieldSelection{.recursive = true, .children = {}};
  CHECK(selection.apply(record, std::move(active).finish()));
  auto const bitmap_bytes = static_cast<std::size_t>(length) / 8;
  auto const nested_after
    = record.field("nested")->data.try_as<Record>()->approx_bytes();
  CHECK_GREATER_EQUAL(nested_after, nested_before + bitmap_bytes);
  CHECK_GREATER_EQUAL(record.approx_bytes(), before + (2 * bitmap_bytes));
}

TEST("mapping a union alternative refreshes the cached union size") {
  auto builder = ArrayBuilder<Data>{};
  builder.record().field("a").data(Int{1});
  builder.data(Int{7});
  auto input = builder.finish();
  auto const before = input.approx_bytes();
  auto const text = std::string(65'536, 'x');
  auto mapped = std::move(input).map_alternative<Record>([&](auto records) {
    auto replacement = ArrayBuilder<Record>{};
    for (auto row = storage::Index{0}; row < records.data.length(); ++row) {
      replacement.record().field("text").data(std::string_view{text});
    }
    return replacement.finish();
  });
  CHECK_GREATER_EQUAL(mapped.approx_bytes(), before + (2 * text.size()));
}

TEST("null field removal preserves union alternatives and source records") {
  auto builder = ArrayBuilder<Record>{};
  auto first = builder.record().field("p").record();
  first.field("null").null();
  first.field("text").data(std::string_view{"kept"});
  builder.record().field("p").data(Int{7});
  auto last = builder.record().field("p").record();
  last.field("null").null();
  last.field("text").data(std::string_view{"inactive"});
  auto record = builder.finish();
  auto before = record.field("p")->data;
  auto const& before_union = tenzir::as<UnionArray>(before);
  auto before_records = before.get_alternative<Record>();
  REQUIRE(before_records);
  auto before_text = before_records->data.field("text")->data.try_as<String>();
  REQUIRE(before_text);
  auto const* payload
    = tenzir::as<storage::DenseStringOffsetStorage>(before_text->storage())
        .data()
        .begin();
  auto active = storage::BitMap::Mutable{3};
  active.set(0, true);
  auto selection = NullFieldSelection{.recursive = true, .children = {}};
  CHECK(selection.apply(record, std::move(active).finish()));
  auto after = record.field("p")->data;
  auto const& after_union = tenzir::as<UnionArray>(after);
  for (auto row = storage::Index{0}; row < 3; ++row) {
    CHECK_EQUAL(before_union.alternative_index_at(row),
                after_union.alternative_index_at(row));
  }
  auto after_records = after.get_alternative<Record>();
  REQUIRE(after_records);
  CHECK(not after_records->data.field("null")->present.get(0));
  CHECK(after_records->data.field("null")->present.get(2));
  CHECK(before_records->data.field("null")->present.get(0));
  auto after_text = after_records->data.field("text")->data.try_as<String>();
  REQUIRE(after_text);
  CHECK(tenzir::as<storage::DenseStringOffsetStorage>(after_text->storage())
          .data()
          .begin()
        == payload);
  auto missing = NullFieldSelection{};
  missing.children["p"].children["missing"].recursive = true;
  auto const* backing = &after_union.fields();
  CHECK(not missing.apply(record, storage::BitMap{3, true}));
  auto unchanged = record.field("p")->data;
  CHECK(&tenzir::as<UnionArray>(unchanged).fields() == backing);
}

TEST("null field removal reuses unique record storage and detaches shared "
     "records") {
  for (auto shared : {false, true}) {
    auto builder = ArrayBuilder<Record>{};
    auto row = builder.record();
    row.field("keep").data(Int{1});
    row.field("remove").null();
    auto record = builder.finish();
    auto const* backing
      = &*tenzir::as<storage::RecordStorage>(record.storage());
    auto alias = tenzir::Option<Array<Record>>{};
    if (shared) {
      alias = record;
    }
    auto selection = NullFieldSelection{.recursive = true, .children = {}};
    CHECK(selection.apply(record, storage::BitMap{1, true}));
    CHECK_EQUAL(&*tenzir::as<storage::RecordStorage>(record.storage())
                  == backing,
                not shared);
    CHECK_EQUAL(record_field_names(record.get(0)),
                (std::vector<std::string>{"keep"}));
    if (alias) {
      CHECK_EQUAL(record_field_names(alias->get(0)),
                  (std::vector<std::string>{"keep", "remove"}));
    }
  }
}

TEST("recursive drops consume unique children and detach shared children") {
  for (auto null_fields : {false, true}) {
    for (auto shared : {false, true}) {
      auto builder = ArrayBuilder<Record>{};
      auto nested = builder.record().field("p").record();
      nested.field("remove").null();
      nested.field("keep").data(Int{1});
      builder.record().field("p").data(Int{7});
      auto record = builder.finish();
      auto backing = [&] {
        auto field = record.field("p");
        auto child = field->data.get_alternative<Record>();
        return std::pair{
          tenzir::as<UnionArray>(field->data).fields().data(),
          &*tenzir::as<storage::RecordStorage>(child->data.storage())};
      }();
      auto alias = tenzir::Option<Array<Record>>{};
      if (shared) {
        alias = record;
      }
      if (null_fields) {
        auto selection = NullFieldSelection{.recursive = true, .children = {}};
        CHECK(selection.apply(record, storage::BitMap{2, true}));
      } else {
        auto paths = std::vector{make_field_path({"p", "remove"})};
        record = DropTree::make(paths).apply(std::move(record),
                                             storage::BitMap{2, true});
      }
      auto field = record.field("p");
      auto child = field->data.get_alternative<Record>();
      CHECK_EQUAL(tenzir::as<UnionArray>(field->data).fields().data()
                    == backing.first,
                  not shared);
      CHECK_EQUAL(&*tenzir::as<storage::RecordStorage>(child->data.storage())
                    == backing.second,
                  not shared);
      CHECK_EQUAL(record_field_names(child->data.get(0)),
                  (std::vector<std::string>{"keep"}));
      CHECK_EQUAL(materialize_legacy(field->data.get(1)),
                  (tenzir::data{int64_t{7}}));
      if (alias) {
        auto original = alias->field("p")->data.get_alternative<Record>();
        CHECK(original->data.field("remove")->present.get(0));
      }
    }
  }
}

TEST("constant records share field payloads across conversion and null "
     "removal") {
  auto record = constant_array(
    3, Record{{"text", String(4096, 'x')},
              {"bytes", Blob(4096, std::byte{42})},
              {"nested",
               Record{{"remove", Null{}}, {"text", String(4096, 'y')}}}});
  using Constant = storage::ConstantStorage<Record, RowView<Record>>;
  auto const& value = tenzir::as<Constant>(record.storage()).value();
  auto const* text = tenzir::as<String>(value.at("text")).data();
  auto const* bytes = tenzir::as<Blob>(value.at("bytes")).data();
  auto const* nested_text
    = tenzir::as<String>(tenzir::as<Record>(value.at("nested")).at("text"))
        .data();
  auto copy = record;
  CHECK(
    tenzir::as<String>(tenzir::as<Constant>(copy.storage()).value().at("text"))
      .data()
    == text);
  auto converted = record.to_primary();
  auto selection = NullFieldSelection{.recursive = true, .children = {}};
  CHECK(selection.apply(record, bitmap({false, true, false})));
  copy = Array<Record>::make_empty(1);
  for (auto const* array : {&converted, &record}) {
    CHECK(
      (*tenzir::as<RowView<String>>(array->field("text")->data.get(1))).data()
      == text);
    CHECK(
      (*tenzir::as<RowView<Blob>>(array->field("bytes")->data.get(1))).data()
      == bytes);
    auto nested = array->field("nested")->data.get_alternative<Record>();
    CHECK(
      (*tenzir::as<RowView<String>>(nested->data.field("text")->data.get(1)))
        .data()
      == nested_text);
  }
  auto nested = record.field("nested")->data.get_alternative<Record>();
  CHECK(nested->data.field("remove")->present.get(0));
  CHECK(not nested->data.field("remove")->present.get(1));
}

TEST("mapping a shared union preserves untouched constant payloads") {
  auto builder = ArrayBuilder<Data>{};
  builder.record().field("remove").null();
  builder.data(std::string_view{"text"});
  auto input = builder.finish().map_alternative<String>([](auto strings) {
    return Array<String>{storage::ConstantStorage<String, std::string_view>{
      strings.data.length(), String(4096, 'x')}};
  });
  auto const* payload = (*tenzir::as<RowView<String>>(input.get(1))).data();
  auto alias = input;
  auto mapped = std::move(input).map_alternative<Record>([](auto records) {
    auto selection = NullFieldSelection{.recursive = true, .children = {}};
    CHECK(selection.apply(records.data, records.present));
    return std::move(records.data);
  });
  CHECK((*tenzir::as<RowView<String>>(mapped.get(1))).data() == payload);
  CHECK((*tenzir::as<RowView<String>>(alias.get(1))).data() == payload);
  auto records = mapped.get_alternative<Record>();
  CHECK(record_field_names(records->data.get(0)).empty());
  CHECK(alias.get_alternative<Record>()->data.field("remove")->present.get(0));
}

TEST("secrets are equivalent in generic data paths") {
  auto make_secret = [](std::string_view text) {
    auto const bytes = std::as_bytes(std::span{text.data(), text.size()});
    return Secret{tenzir::ecc::cleansing_blob{bytes.begin(), bytes.end()}};
  };
  auto builder = ArrayBuilder<Data>{};
  append_data(builder, Data{make_secret("first")});
  append_data(builder, Data{make_secret("second")});
  auto record = builder.record();
  append_data(record.field("nested"), Data{make_secret("third")});
  auto values = builder.finish();
  REQUIRE_EQUAL(values.length(), 3);
  CHECK(is<RowView<Secret>>(values.get(0)));
  CHECK(is<RowView<Secret>>(values.get(1)));
  CHECK(equal(values.get(0), values.get(1)));
  CHECK_EQUAL(hash(values.get(0)), hash(values.get(1)));
  CHECK(not equal(values.get(0), RowView<Data>{RowView<String>{"***"}}));
}

TEST("constant storage approx_bytes accounts for Arc-backed payloads") {
  auto const text = std::string(65'536, 'x');
  auto const str_arr = repeat(Data{text}, 4);
  CHECK_GREATER_EQUAL(str_arr.approx_bytes(), text.size());
  auto list = List{};
  list.push_back(Data{text});
  auto const list_arr = repeat(Data{list}, 4);
  CHECK_GREATER_EQUAL(list_arr.approx_bytes(), text.size());
  auto rec = Record{};
  rec["short"] = Data{String{"x"}};
  rec["payload"] = Data{std::move(list)};
  auto const rec_storage
    = storage::ConstantStorage<Record, RowView<Record>>{4, std::move(rec)};
  auto const aliased = rec_storage.alias<String, std::string_view>(
    tenzir::as<String>(rec_storage.value().at("short")));
  CHECK_GREATER_EQUAL(rec_storage.approx_bytes(), text.size());
  CHECK_EQUAL(aliased.approx_bytes(), rec_storage.approx_bytes());
  auto builder = ArrayBuilder<Record>{};
  builder.record().field(text).data(Int{1});
  auto const wide_name = builder.finish();
  CHECK_GREATER_EQUAL(wide_name.approx_bytes(), text.size());
  auto shapes = ShapeTable{};
  auto wide_fields = std::vector<storage::Index>(256);
  std::iota(wide_fields.begin(), wide_fields.end(), storage::Index{0});
  auto const base_shape_bytes = shapes.approx_bytes();
  std::ignore = shapes.with_fields(wide_fields);
  CHECK_GREATER_EQUAL(shapes.approx_bytes(),
                      base_shape_bytes
                        + (wide_fields.size() * sizeof(storage::Index)));
}
