//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/concept/parseable/tenzir/schema.hpp"
#include "tenzir/concept/parseable/to.hpp"
#include "tenzir/module.hpp"
#include "tenzir/nova/array_builder.hpp"
#include "tenzir/nova/list_array.hpp"
#include "tenzir/nova/materialize.hpp"
#include "tenzir/ocsf_observables.hpp"
#include "tenzir/test/test.hpp"
#include "tenzir/type.hpp"

#include <array>

using namespace tenzir;

TEST("observable scalar array and object annotations survive schema "
     "resolution") {
  auto schema = to<module>(R"(
    type endpoint = record{
      ip: ip #recommended #observable=2,
      addresses: list<ip> #optional #observable=2,
    } #observable=20
    type event = record{
      endpoint: endpoint #optional #observable=24,
      endpoints: list<endpoint> #optional #observable=24,
    }
  )");
  REQUIRE(schema);
  auto endpoint = schema->find("endpoint");
  REQUIRE(endpoint);
  CHECK_EQUAL(*endpoint->attribute("observable"), "20");
  auto ip = as<record_type>(*endpoint).field("ip");
  REQUIRE(ip);
  CHECK_EQUAL(*ip->attribute("observable"), "2");
  CHECK(ip->attribute("recommended"));
  auto addresses = as<record_type>(*endpoint).field("addresses");
  REQUIRE(addresses);
  CHECK(is<list_type>(*addresses));
  CHECK_EQUAL(*addresses->attribute("observable"), "2");
  auto event = schema->find("event");
  REQUIRE(event);
  auto field = as<record_type>(*event).field("endpoint");
  REQUIRE(field);
  CHECK_EQUAL(field->name(), "endpoint");
  CHECK_EQUAL(*field->attribute("observable"), "24");
  auto list = as<record_type>(*event).field("endpoints");
  REQUIRE(list);
  auto element = as<list_type>(*list).value_type();
  CHECK_EQUAL(element.name(), "endpoint");
  CHECK_EQUAL(*element.attribute("observable"), "20");
}

TEST("nonrecursive object types retain observable annotations") {
  auto schema = to<module>(R"(
    type process_nonrecursive = record{
      pid: int64 #observable=15,
    } #observable=25
    type process = record{
      pid: int64 #observable=15,
      parent_process: process_nonrecursive,
    } #observable=25
  )");
  REQUIRE(schema);
  auto process = schema->find("process");
  REQUIRE(process);
  auto parent = as<record_type>(*process).field("parent_process");
  REQUIRE(parent);
  CHECK_EQUAL(*parent->attribute("observable"), "25");
  CHECK(not as<record_type>(*parent).resolve_field("parent_process"));
}

TEST("observable deduplication respects shared and overlapping list spans") {
  using namespace tenzir::nova;
  auto values = ArrayBuilder<Record>{};
  for (auto value : {"first", "second", "third"}) {
    auto entry = values.record();
    entry.field("name").data("same");
    entry.field("value").data(value);
  }
  // Row 1 is skipped. Rows 2 and 3 retain an entry that is a duplicate in row 0.
  auto spans = storage::DataOwner<storage::Span[]>::Builder{};
  for (auto span :
       std::array<storage::Span, 4>{{{0, 2}, {0, 2}, {1, 2}, {1, 3}}}) {
    spans.emplace_back(span);
  }
  auto lists = Array<List>{spans.finish(), Array<Data>{values.finish()}};
  auto fields = std::array{
    std::pair<std::string_view, Array<Record>::MaskedArray>{
      "observables", {Array<Data>{lists}, storage::BitMap{4, true}}},
  };
  auto input = Array<Record>::from_fields(fields);
  auto enum_type = type{int64_type{}, {{"enum", "08885bbf"}}};
  auto observable = type{record_type{{"type_id", enum_type}}};
  auto schema = type{record_type{{"observables", type{list_type{observable}}}}};
  auto rows_builder = storage::BitMap::Mutable{4};
  for (auto row : {0, 2, 3}) {
    rows_builder.set(row, true);
  }
  auto rows = std::move(rows_builder).finish();
  auto groups = std::array{ocsf::ObservableGroup{rows, schema, "1.9.0"}};
  auto dh = collecting_diagnostic_handler{};
  auto first = record{{"name", "same"}, {"value", "first"}};
  auto second = record{{"name", "same"}, {"value", "second"}};
  auto expected
    = std::array{list{first}, list{first, second}, list{second}, list{second}};
  auto output = input;
  // A second call must preserve both the result and the skipped row.
  for (auto pass = 0; pass < 2; ++pass) {
    output = ocsf::append_ocsf_observables(output, groups, {}, {}, dh);
    auto field = output.field("observables");
    REQUIRE(field);
    auto result = field->data.get_alternative<List>();
    REQUIRE(result);
    for (auto row = storage::Index{0}; row < 4; ++row) {
      CHECK_EQUAL(materialize_legacy(result->data.get(row)), expected[row]);
    }
  }
  CHECK(dh.empty());
}
