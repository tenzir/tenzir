//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/nova/array.hpp"
#include "tenzir/nova/array_builder.hpp"
#include "tenzir/nova/broadcast.hpp"
#include "tenzir/nova/data_array_builder.hpp"
#include "tenzir/nova/estimate.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/nova/shape_table.hpp"
#include "tenzir/nova/slice.hpp"
#include "tenzir/test/test.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

using namespace tenzir::nova;

namespace {

auto bitmap(std::initializer_list<bool> values) -> storage::BitMap {
  auto result = storage::BitMap::Builder{};
  for (auto value : values) {
    result.emplace_back(value);
  }
  return result.finish();
}

/// Builds a column with one row per value.
auto make(std::vector<Data> const& values) -> Array<Data> {
  auto builder = ArrayBuilder<Data>{};
  for (auto const& value : values) {
    append_data(builder, value);
  }
  return builder.finish();
}

auto make_secret(std::string_view text) -> Secret {
  auto const bytes = std::as_bytes(std::span{text.data(), text.size()});
  return Secret{tenzir::ecc::cleansing_blob{bytes.begin(), bytes.end()}};
}

/// Estimates all rows of `values`.
auto estimate_all(Array<Data> const& values) -> uint64_t {
  return estimate_bytes(values, storage::BitMap{values.length(), true});
}

/// Checks that three rows of `value` count three times `size`, and two of
/// them twice, both in constant and in dense storage.
auto check_repeated(Data const& value, uint64_t size) -> void {
  auto const constant = repeat(value, 3);
  auto const dense = make({value, value, value});
  auto const some = bitmap({true, false, true});
  CHECK_EQUAL(estimate_all(constant), 3 * size);
  CHECK_EQUAL(estimate_all(dense), 3 * size);
  CHECK_EQUAL(estimate_bytes(constant, some), 2 * size);
  CHECK_EQUAL(estimate_bytes(dense, some), 2 * size);
}

/// Checks a batch of 200 rows that cycle through `shapes` distinct shapes,
/// both fully active and with every other row deselected.
auto check_shapes(int shapes) -> void {
  auto data = ArrayBuilder<Record>{};
  auto mask = storage::BitMap::Builder{};
  auto all = uint64_t{0};
  auto active = uint64_t{0};
  for (auto i = 0; i < 200; ++i) {
    auto row = data.record();
    // The name of the first field distinguishes the shapes.
    row.field("f" + std::to_string(i % shapes)).data(Int{i});
    auto size = uint64_t{8};
    auto tags = row.field("tags").list();
    tags.data("ab");
    tags.data("c");
    size += 3;
    if (i % 3 == 0) {
      row.field("mixed").data(Int{i});
      size += 8;
    } else if (i % 3 == 1) {
      row.field("mixed").data("xyz");
      size += 3;
    } else {
      row.field("mixed").null();
    }
    row.field("inner").record().field("flag").data(true);
    size += 1;
    mask.emplace_back(i % 2 == 0);
    all += size;
    if (i % 2 == 0) {
      active += size;
    }
  }
  auto const records = data.finish();
  auto const full = Events{records, storage::BitMap{200, true},
                           Events::Meta::make_empty(200)};
  CHECK_EQUAL(estimate_bytes(full), all);
  auto const masked
    = Events{records, mask.finish(), Events::Meta::make_empty(200)};
  CHECK_EQUAL(estimate_bytes(masked), active);
}

} // namespace

TEST("fixed-width values count their width") {
  CHECK_EQUAL(estimate_all(make({Null{}, Null{}})), uint64_t{0});
  CHECK_EQUAL(estimate_all(make({Bool{true}, Bool{false}, Bool{true}})),
              uint64_t{3});
  CHECK_EQUAL(estimate_all(make({Int{-1}, Int{2}})), uint64_t{16});
  CHECK_EQUAL(estimate_all(make({UInt{1}, UInt{2}, UInt{3}})), uint64_t{24});
  CHECK_EQUAL(estimate_all(make({Float{1.5}, Float{-2.5}})), uint64_t{16});
  CHECK_EQUAL(
    estimate_all(make({Duration{std::chrono::seconds{5}}, Duration{}})),
    uint64_t{16});
  CHECK_EQUAL(
    estimate_all(make({Time{std::chrono::seconds{7}}, Time{}, Time{}})),
    uint64_t{24});
  auto const address = Ip::v4(uint32_t{0x0a000001});
  CHECK_EQUAL(estimate_all(make({address, address})), uint64_t{32});
  CHECK_EQUAL(estimate_all(make({Subnet{address, 104}, Subnet{address, 128}})),
              uint64_t{34});
}

TEST("strings, blobs, and secrets count their bytes") {
  CHECK_EQUAL(estimate_all(make({String{"hello"}, String{}, String{"abc"}})),
              uint64_t{8});
  CHECK_EQUAL(estimate_all(
                make({Blob{std::byte{1}, std::byte{2}, std::byte{3}}, Blob{}})),
              uint64_t{3});
  CHECK_EQUAL(
    estimate_all(make({Data{make_secret("hidden")}, Data{make_secret("")}})),
    uint64_t{6});
}

TEST("the physical width of numbers does not change their size") {
  auto const rows = storage::BitMap{4, true};
  auto narrow = Array<Int>{storage::SparseStorage<int8_t>{
    storage::DataOwner<int8_t[]>::make_value(4, int8_t{7})}};
  auto wide = Array<Int>{storage::SparseStorage<int64_t>{
    storage::DataOwner<int64_t[]>::make_value(4, int64_t{7})}};
  CHECK_EQUAL(estimate_bytes(Array<Data>{narrow}, rows), uint64_t{32});
  CHECK_EQUAL(estimate_bytes(Array<Data>{wide}, rows), uint64_t{32});
  auto narrow_uint = Array<UInt>{storage::SparseStorage<uint16_t>{
    storage::DataOwner<uint16_t[]>::make_value(4, uint16_t{7})}};
  CHECK_EQUAL(estimate_bytes(Array<Data>{narrow_uint}, rows), uint64_t{32});
  auto narrow_float = Array<Float>{storage::SparseStorage<float>{
    storage::DataOwner<float[]>::make_value(4, 1.5f)}};
  CHECK_EQUAL(estimate_bytes(Array<Data>{narrow_float}, rows), uint64_t{32});
  auto constant = Array<Int>{storage::ConstantStorage<Int>{4, 7}};
  CHECK_EQUAL(estimate_bytes(Array<Data>{constant}, rows), uint64_t{32});
  CHECK_EQUAL(estimate_bytes(Array<Data>{constant},
                             bitmap({false, true, false, false})),
              uint64_t{8});
}

TEST("constant storage counts like dense storage") {
  check_repeated(Data{Null{}}, 0);
  check_repeated(Data{Bool{true}}, 1);
  check_repeated(Data{Int{42}}, 8);
  check_repeated(Data{Float{0.5}}, 8);
  check_repeated(Data{Ip::v4(uint32_t{0x0a000001})}, 16);
  check_repeated(Data{String{"value"}}, 5);
  check_repeated(Data{Blob{std::byte{1}, std::byte{2}}}, 2);
  check_repeated(Data{make_secret("hidden")}, 6);
  check_repeated(Data{List{Int{1}, String{"ab"}, Null{}}}, 10);
  check_repeated(
    Data{Record{{"list", List{Int{1}, String{"value"}}}, {"flag", Bool{true}}}},
    14);
  // A constant record keeps its size when its fields become columns.
  auto const records
    = repeat(Data{Record{{"x", String{"abc"}}, {"y", List{Int{1}, Int{2}}}}}, 4)
        .try_as<Record>();
  REQUIRE(records.is_some());
  CHECK_EQUAL(estimate_all(Array<Data>{*records}), uint64_t{76});
  CHECK_EQUAL(estimate_all(Array<Data>{records->to_primary()}), uint64_t{76});
}

TEST("rows outside the mask count nothing") {
  auto const ints = make({Int{1}, Int{2}, Int{3}, Int{4}});
  CHECK_EQUAL(estimate_bytes(ints, bitmap({true, false, true, false})),
              uint64_t{16});
  auto const strings
    = make({String{"a"}, String{"bbb"}, String{"cc"}, String{"dddd"}});
  CHECK_EQUAL(estimate_all(strings), uint64_t{10});
  CHECK_EQUAL(estimate_bytes(strings, bitmap({false, true, false, true})),
              uint64_t{7});
  CHECK_EQUAL(estimate_bytes(strings, storage::BitMap{4, false}), uint64_t{0});
}

TEST("masks select rows across bitmap words") {
  auto data = ArrayBuilder<Record>{};
  auto mask = storage::BitMap::Builder{};
  auto expected = uint64_t{0};
  for (auto i = 0; i < 300; ++i) {
    auto const name = std::string(static_cast<std::size_t>(i % 7), 'x');
    auto row = data.record();
    row.field("id").data(Int{i});
    row.field("name").data(name);
    mask.emplace_back(i % 3 == 0);
    if (i % 3 == 0) {
      expected += 8 + name.size();
    }
  }
  auto const events
    = Events{data.finish(), mask.finish(), Events::Meta::make_empty(300)};
  CHECK_EQUAL(estimate_bytes(events), expected);
}

TEST("strings count the bytes of their rows instead of their buffer") {
  // The first write to row 0 leaves unused bytes behind, and rows 1 and 2
  // share theirs.
  auto strings = storage::DenseStringOffsetStorage::Mutable{3};
  REQUIRE(strings.set(0, "unused bytes"));
  REQUIRE(strings.set(0, "a"));
  REQUIRE(strings.set(1, "bcd"));
  strings.set_same_as(2, 1);
  auto const column = Array<Data>{Array<String>{std::move(strings).finish()}};
  CHECK_EQUAL(estimate_all(column), uint64_t{7});
  CHECK_EQUAL(estimate_bytes(column, bitmap({true, false, true})), uint64_t{4});
  // Repeating rows shares the buffer between the copies.
  auto const repeated
    = concatenate_ranges(make({String{"a"}, String{"bb"}}),
                         std::vector<storage::Span>{{0, 2}, {0, 2}, {1, 2}});
  CHECK_EQUAL(estimate_all(repeated), uint64_t{8});
}

TEST("records count the fields of each row's shape") {
  auto data = ArrayBuilder<Record>{};
  auto first = data.record();
  first.field("a").data(Int{1});
  first.field("b").data("xyz");
  auto second = data.record();
  second.field("a").data(Int{2});
  auto third = data.record();
  third.field("b").data("hello");
  third.field("c").null();
  third.field("a").data(Int{3});
  std::ignore = data.record();
  auto const records = data.finish();
  // The rows count 11, 8, 13, and 0 bytes.
  CHECK_EQUAL(estimate_all(Array<Data>{records}), uint64_t{32});
  CHECK_EQUAL(estimate_bytes(Array<Data>{records},
                             bitmap({true, false, true, true})),
              uint64_t{24});
  CHECK_EQUAL(estimate_bytes(Array<Data>{records},
                             bitmap({false, true, false, false})),
              uint64_t{8});
  CHECK_EQUAL(estimate_bytes(Array<Data>{records},
                             bitmap({false, false, false, true})),
              uint64_t{0});
  // Rows 1 and 2 keep `a` in their shape, but no longer have a value for it.
  auto const replaced = records.with_field_overwrite(
    "a", {Array<Data>{Array<Int>{storage::ConstantStorage<Int>{4, 9}}},
          bitmap({true, false, false, false})});
  CHECK_EQUAL(estimate_all(Array<Data>{replaced}), uint64_t{16});
}

TEST("fields outside a row's shape and absent rows count nothing") {
  auto shapes = ShapeTable{};
  auto const with_x = shapes.with_field(ShapeTable::empty_shape, 0);
  auto indices = Array<Record>::IndicesStorage::Mutable{4};
  indices.set(0, with_x);
  indices.set(1, ShapeTable::empty_shape);
  indices.set(2, -1);
  indices.set(3, with_x);
  auto names = Array<Record>::Names{};
  names.emplace(storage::String<>{"x"}, 0);
  // The column holds a value for every row, including those without `x`.
  auto fields = Array<Record>::MaskedArrays{};
  fields.push_back(
    {Array<Data>{Array<Int>{storage::ConstantStorage<Int>{4, 5}}},
     storage::BitMap{4, true}});
  auto const records
    = Array<Data>{Array<Record>{std::move(indices).finish(), std::move(shapes),
                                std::move(names), std::move(fields)}};
  CHECK_EQUAL(estimate_all(records), uint64_t{16});
  CHECK_EQUAL(estimate_bytes(records, bitmap({true, false, false, true})),
              uint64_t{16});
  CHECK_EQUAL(estimate_bytes(records, bitmap({true, true, true, false})),
              uint64_t{8});
  CHECK_EQUAL(estimate_bytes(records, bitmap({false, true, true, false})),
              uint64_t{0});
}

TEST("rows count by their own shape for any number of shapes") {
  check_shapes(1);
  check_shapes(3);
  check_shapes(200);
}

TEST("field names count nothing") {
  auto short_names = ArrayBuilder<Record>{};
  short_names.record().field("a").data(Int{1});
  auto long_names = ArrayBuilder<Record>{};
  long_names.record().field(std::string(1000, 'a')).data(Int{1});
  CHECK_EQUAL(estimate_all(Array<Data>{short_names.finish()}), uint64_t{8});
  CHECK_EQUAL(estimate_all(Array<Data>{long_names.finish()}), uint64_t{8});
}

TEST("nested records and lists of records sum their values") {
  auto data = ArrayBuilder<Record>{};
  for (auto i = 0; i < 3; ++i) {
    auto row = data.record();
    auto inner = row.field("inner").record();
    inner.field("id").data(Int{i});
    inner.field("deep").record().field("flag").data(true);
    auto items = row.field("items").list();
    for (auto j = 0; j <= i; ++j) {
      auto item = items.record();
      item.field("name").data("ab");
      if (j % 2 == 0) {
        item.field("n").data(Int{j});
      }
    }
  }
  auto const records = Array<Data>{data.finish()};
  // Every row counts 9 bytes for `inner`. The items count 2 or 10 bytes each,
  // which makes 10, 12, and 22 bytes per row.
  CHECK_EQUAL(estimate_all(records), uint64_t{71});
  CHECK_EQUAL(estimate_bytes(records, bitmap({true, false, true})),
              uint64_t{50});
  CHECK_EQUAL(estimate_bytes(records, bitmap({false, true, false})),
              uint64_t{21});
}

TEST("lists sum their elements") {
  auto const lists = make({
    List{Int{1}, Int{2}},
    List{},
    List{String{"abc"}, Null{}, Bool{true}},
    List{List{Int{1}, Int{2}}, List{}},
  });
  CHECK_EQUAL(estimate_all(lists), uint64_t{36});
  CHECK_EQUAL(estimate_bytes(lists, bitmap({false, true, true, false})),
              uint64_t{4});
  CHECK_EQUAL(estimate_bytes(lists, bitmap({true, false, false, true})),
              uint64_t{32});
}

TEST("list elements that no selected row refers to count nothing") {
  auto const elements
    = make({String{"a"}, String{"bb"}, String{"ccc"}, String{"dddd"}});
  auto spans = storage::DataOwner<storage::Span[]>::Builder{};
  spans.emplace_back(storage::Span{0, 1});
  spans.emplace_back(storage::Span{2, 3});
  auto const lists = Array<Data>{Array<List>{spans.finish(), elements}};
  CHECK_EQUAL(estimate_all(lists), uint64_t{4});
  // Both rows refer to the last element only.
  auto const shared = Array<Data>{Array<List>{
    storage::DataOwner<storage::Span[]>::make_value(2, storage::Span{3, 4}),
    elements}};
  CHECK_EQUAL(estimate_all(shared), uint64_t{8});
}

TEST("rows that share list elements count them once per row") {
  auto const elements = make({String{"ab"}, Int{1}, String{"cde"}});
  auto const shared = Array<Data>{Array<List>{
    storage::DataOwner<storage::Span[]>::make_value(4, storage::Span{0, 3}),
    elements}};
  auto const row = List{String{"ab"}, Int{1}, String{"cde"}};
  auto const dense = make({row, row, row, row});
  CHECK_EQUAL(estimate_all(shared), uint64_t{52});
  CHECK_EQUAL(estimate_all(dense), uint64_t{52});
  auto const some = bitmap({true, false, true, false});
  CHECK_EQUAL(estimate_bytes(shared, some), uint64_t{26});
  CHECK_EQUAL(estimate_bytes(dense, some), uint64_t{26});
  CHECK_EQUAL(estimate_bytes(shared, bitmap({false, false, true, false})),
              uint64_t{13});
}

TEST("partially overlapping list rows count shared elements for each row") {
  auto values = ArrayBuilder<Int>{};
  for (auto i = 0; i < 5; ++i) {
    values.data(i);
  }
  auto spans = storage::DataOwner<storage::Span[]>::Builder{};
  spans.emplace_back(storage::Span{1, 4});
  spans.emplace_back(storage::Span{0, 1});
  spans.emplace_back(storage::Span{2, 5});
  auto const lists
    = Array<Data>{Array<List>{spans.finish(), Array<Data>{values.finish()}}};
  CHECK_EQUAL(estimate_all(lists), uint64_t{56});
  CHECK_EQUAL(estimate_bytes(lists, bitmap({true, false, true})), uint64_t{48});
  CHECK_EQUAL(estimate_bytes(lists, bitmap({true, true, false})), uint64_t{32});
}

TEST("shared list elements count their nested values") {
  // The elements count 10, 16, 3, and 0 bytes.
  auto const elements = make({
    Record{{"a", String{"xy"}}, {"b", Int{1}}},
    List{Int{1}, Int{2}},
    String{"abc"},
    Null{},
  });
  auto spans = storage::DataOwner<storage::Span[]>::Builder{};
  spans.emplace_back(storage::Span{0, 4});
  spans.emplace_back(storage::Span{0, 4});
  spans.emplace_back(storage::Span{1, 3});
  auto const lists = Array<Data>{Array<List>{spans.finish(), elements}};
  CHECK_EQUAL(estimate_all(lists), uint64_t{77});
  CHECK_EQUAL(estimate_bytes(lists, bitmap({true, false, false})),
              uint64_t{29});
  CHECK_EQUAL(estimate_bytes(lists, bitmap({false, true, true})), uint64_t{48});
}

TEST("broadcast lists count once per row") {
  auto const column = MaskedArray<Array<Data>>{
    make({List{String{"ab"}, Int{1}}, List{Int{2}, Int{3}}}),
    storage::BitMap{2, true}};
  auto const runs = std::vector<storage::Span>{{0, 3}, {3, 5}};
  auto const result
    = broadcast(column, runs, storage::BitMap{2, true}, storage::Index{5});
  // Three rows share the first list and two rows the second one.
  CHECK_EQUAL(estimate_bytes(result.data, result.present), uint64_t{62});
  CHECK_EQUAL(estimate_bytes(result.data,
                             bitmap({true, false, false, false, true})),
              uint64_t{26});
}

TEST("union columns sum their alternatives") {
  auto const values = make({
    Int{1},
    String{"abcd"},
    Null{},
    Record{{"x", Bool{true}}, {"y", String{"zz"}}},
    List{Int{1}, Float{2.0}},
    Int{7},
  });
  REQUIRE(tenzir::try_as<UnionArray>(values) != nullptr);
  CHECK_EQUAL(estimate_all(values), uint64_t{39});
  CHECK_EQUAL(estimate_bytes(values,
                             bitmap({true, false, true, true, false, false})),
              uint64_t{11});
  CHECK_EQUAL(estimate_bytes(values,
                             bitmap({false, true, false, false, true, true})),
              uint64_t{28});
}

TEST("a union of values and nulls counts like the values") {
  auto const ints = make({Int{1}, Int{2}, Int{3}});
  auto const nulled = ints.null_where(bitmap({false, true, false}));
  REQUIRE(tenzir::try_as<UnionArray>(nulled) != nullptr);
  CHECK_EQUAL(estimate_all(nulled), uint64_t{16});
  CHECK_EQUAL(estimate_bytes(ints, bitmap({true, false, true})), uint64_t{16});
}

TEST("empty and inactive batches count nothing") {
  CHECK_EQUAL(estimate_bytes(Events{}), uint64_t{0});
  CHECK_EQUAL(estimate_all(make({})), uint64_t{0});
  auto data = ArrayBuilder<Record>{};
  for (auto i = 0; i < 3; ++i) {
    auto row = data.record();
    row.field("text").data("payload");
    row.field("values").list().data(Int{i});
  }
  auto const records = data.finish();
  auto const active
    = Events{records, storage::BitMap{3, true}, Events::Meta::make_empty(3)};
  CHECK_EQUAL(estimate_bytes(active), uint64_t{45});
  auto const inactive
    = Events{records, storage::BitMap{3, false}, Events::Meta::make_empty(3)};
  CHECK_EQUAL(estimate_bytes(inactive), uint64_t{0});
}

TEST("events count their active rows and ignore their metadata") {
  auto data = ArrayBuilder<Record>{};
  auto names = ArrayBuilder<String>{};
  auto times = ArrayBuilder<Time>{};
  auto internal = ArrayBuilder<Bool>{};
  for (auto i = 0; i < 4; ++i) {
    auto row = data.record();
    row.field("id").data(Int{i});
    row.field("name").data("event");
    names.data(std::string(1000, 'n'));
    times.data(Time{} + std::chrono::seconds{i});
    internal.data(i % 2 == 0);
  }
  auto const records = data.finish();
  auto const plain
    = Events{records, storage::BitMap{4, true}, Events::Meta::make_empty(4)};
  CHECK_EQUAL(estimate_bytes(plain), uint64_t{52});
  auto const described
    = Events{records, storage::BitMap{4, true},
             Events::Meta{names.finish(), times.finish(), internal.finish()}};
  CHECK_EQUAL(estimate_bytes(described), uint64_t{52});
  auto const masked = Events{records, bitmap({false, true, true, false}),
                             Events::Meta::make_empty(4, "some.schema")};
  CHECK_EQUAL(estimate_bytes(masked), uint64_t{26});
  CHECK_EQUAL(estimate_bytes(Array<Data>{masked.data}, masked.mask),
              uint64_t{26});
}

TEST("compacting a batch keeps its estimate") {
  auto data = ArrayBuilder<Record>{};
  auto mask = storage::BitMap::Builder{};
  for (auto i = 0; i < 9; ++i) {
    auto row = data.record();
    if (i % 2 == 0) {
      row.field("first").data(Int{i});
    }
    auto list = row.field("values").list();
    list.data(Int{i});
    list.record().field("nested").data("text");
    list.null();
    row.field("last").data(i % 2 == 0);
    mask.emplace_back(i % 3 != 0);
  }
  auto const input
    = Events{data.finish(), mask.finish(), Events::Meta::make_empty(9)};
  auto const compact = physically_reduce_to_mask(input);
  REQUIRE_EQUAL(compact.length(), input.active_count());
  // Rows with `first` count 21 bytes and the others 13. Three of each kind
  // are active.
  CHECK_EQUAL(estimate_bytes(input), uint64_t{102});
  CHECK_EQUAL(estimate_bytes(compact), uint64_t{102});
}
