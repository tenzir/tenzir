//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/diagnostics.hpp"
#include "tenzir/expression.hpp"
#include "tenzir/nova/array_builder.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/legacy_filter.hpp"
#include "tenzir/nova/type_id.hpp"
#include "tenzir/pattern.hpp"
#include "tenzir/taxonomies.hpp"
#include "tenzir/test/test.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

using namespace tenzir;
using namespace tenzir::nova;

namespace {

/// Two `zeek.dns` events, a `suricata.dns` event, and an unrelated event.
auto make_events() -> Events {
  auto data = ArrayBuilder<Record>{};
  {
    auto row = data.record();
    row.field("query").data(std::string_view{"a.example"});
    row.field("id").data(int64_t{1});
  }
  {
    auto row = data.record();
    row.field("query").data(std::string_view{"b.example"});
    row.field("id").data(int64_t{2});
  }
  data.record().field("rrname").data(std::string_view{"a.example"});
  data.record().field("x").data(int64_t{1});
  auto names = ArrayBuilder<String>{};
  auto times = ArrayBuilder<Time>{};
  auto internal = ArrayBuilder<Bool>{};
  for (auto name : {"zeek.dns", "zeek.dns", "suricata.dns", "other"}) {
    names.data(name);
    times.data(Time{});
    internal.data(false);
  }
  return Events{data.finish(), storage::BitMap{4, true},
                Events::Meta{names.finish(), times.finish(),
                             internal.finish()}};
}

auto make_taxonomies() -> taxonomies {
  auto result = taxonomies{};
  auto domain = concept_{};
  domain.fields = {"zeek.dns.query", "suricata.dns.rrname"};
  result.concepts.emplace("net.domain", std::move(domain));
  return result;
}

auto equals(std::string field, data value) -> expression {
  return expression{predicate{field_extractor{std::move(field)},
                              relational_operator::equal, std::move(value)}};
}

/// The rows that `filter` keeps of the events above.
auto matches(expression filter, collecting_diagnostic_handler& dh)
  -> std::vector<storage::Index> {
  auto result = LegacyFilter{std::move(filter), make_taxonomies()}.apply(
    make_events(), dh);
  auto rows = std::vector<storage::Index>{};
  for (auto row : storage::true_bits(result.mask)) {
    rows.push_back(row);
  }
  return rows;
}

} // namespace

TEST("legacy filter resolves concepts per schema") {
  auto dh = collecting_diagnostic_handler{};
  CHECK_EQUAL(matches(equals("net.domain", data{"a.example"}), dh),
              (std::vector<storage::Index>{0, 2}));
  CHECK(dh.empty());
}

TEST("legacy filter matches nothing for fields that a schema lacks") {
  auto dh = collecting_diagnostic_handler{};
  CHECK_EQUAL(matches(equals("id", data{int64_t{2}}), dh),
              (std::vector<storage::Index>{1}));
  // Like a partition, a schema that cannot bind the negated predicate does not
  // match it either.
  CHECK_EQUAL(matches(expression{negation{equals("id", data{int64_t{2}})}}, dh),
              (std::vector<storage::Index>{0}));
  CHECK(dh.empty());
}

TEST("legacy filter compares the structural type ID") {
  // `where type_id(this) == "…"` arrives as a schema ID predicate. Like
  // `type_id`, it ignores the schema name.
  auto events = make_events();
  auto ids = nova::type_id(Array<Data>{events.data}, events.mask);
  auto zeek = std::string{*ids.get(0)};
  REQUIRE_EQUAL(zeek, std::string{*ids.get(1)});
  auto dh = collecting_diagnostic_handler{};
  auto filter = expression{predicate{meta_extractor{meta_extractor::schema_id},
                                     relational_operator::equal, data{zeek}}};
  CHECK_EQUAL(matches(std::move(filter), dh),
              (std::vector<storage::Index>{0, 1}));
  CHECK(dh.empty());
}

TEST("legacy filter evaluates the schema name") {
  auto dh = collecting_diagnostic_handler{};
  auto filter
    = expression{predicate{meta_extractor{meta_extractor::schema},
                           relational_operator::equal, data{"other"}}};
  CHECK_EQUAL(matches(std::move(filter), dh), (std::vector<storage::Index>{3}));
  auto both = expression{conjunction{
    expression{predicate{meta_extractor{meta_extractor::schema},
                         relational_operator::equal, data{"zeek.dns"}}},
    equals("net.domain", data{"b.example"}),
  }};
  CHECK_EQUAL(matches(std::move(both), dh), (std::vector<storage::Index>{1}));
  // `metrics` and `diagnostics` select their schemas with a pattern.
  auto zeek = pattern::make("zeek\\..*");
  REQUIRE(zeek);
  auto by_pattern
    = expression{predicate{meta_extractor{meta_extractor::schema},
                           relational_operator::equal, data{std::move(*zeek)}}};
  CHECK_EQUAL(matches(std::move(by_pattern), dh),
              (std::vector<storage::Index>{0, 1}));
  CHECK(dh.empty());
}
