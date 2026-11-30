//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/pipeline_meters.hpp"

#include "tenzir/test/test.hpp"

#include <limits>
#include <thread>
#include <vector>

namespace tenzir {

namespace {

/// The configuration of an operator with the given name in a plan with the
/// given boundary.
auto config(Arc<PipelineMeters> registry, std::string name,
            MeterBoundary boundary = {}) -> OperatorMeters::Config {
  return {
    .registry = std::move(registry),
    .connector = std::move(name),
    .labels = std::move(boundary.labels),
  };
}

/// Returns the value of the counter with the given identity, if there is one.
auto find(std::vector<MeterSnapshotEntry> const& snapshot,
          std::string_view connector, MeterKind kind,
          std::vector<MetricsLabel> const& labels = {}) -> Option<uint64_t> {
  for (auto const& entry : snapshot) {
    if (entry.connector == connector and entry.kind == kind
        and entry.labels == labels) {
      return entry.value;
    }
  }
  return None{};
}

/// Returns the value of the counter with the given identity, or a value that
/// no test expects if there is none.
auto value(std::vector<MeterSnapshotEntry> const& snapshot,
           std::string_view connector, MeterKind kind,
           std::vector<MetricsLabel> const& labels = {}) -> uint64_t {
  return find(snapshot, connector, kind, labels)
    .unwrap_or(std::numeric_limits<uint64_t>::max());
}

} // namespace

TEST("merged labels are canonical and prefer the inner label") {
  auto outer = std::vector{MetricsLabel{"topic", "a"}, MetricsLabel{"b", "1"}};
  auto inner = std::vector{MetricsLabel{"topic", "z"}, MetricsLabel{"a", "2"}};
  auto merged = merge_meter_labels(outer, inner);
  REQUIRE_EQUAL(merged.size(), 3u);
  CHECK((merged[0] == MetricsLabel{"a", "2"}));
  CHECK((merged[1] == MetricsLabel{"b", "1"}));
  CHECK((merged[2] == MetricsLabel{"topic", "z"}));
}

TEST("the registry keeps one counter per identity") {
  auto registry = PipelineMeters{};
  auto first = registry.counter("from_file", MeterKind::transport_bytes_in, {});
  auto second
    = registry.counter("from_file", MeterKind::transport_bytes_in, {});
  auto other = registry.counter("from_file", MeterKind::ingress_bytes, {});
  first->fetch_add(3, std::memory_order_relaxed);
  second->fetch_add(4, std::memory_order_relaxed);
  other->fetch_add(5, std::memory_order_relaxed);
  auto snapshot = registry.take_snapshot();
  REQUIRE_EQUAL(snapshot.size(), 2u);
  CHECK_EQUAL(value(snapshot, "from_file", MeterKind::transport_bytes_in),
              uint64_t{7});
  CHECK_EQUAL(value(snapshot, "from_file", MeterKind::ingress_bytes),
              uint64_t{5});
}

TEST("an idle labelled counter that nobody holds is removed") {
  auto registry = PipelineMeters{};
  auto labels = std::vector{MetricsLabel{"topic", "a"}};
  auto count = [&](uint64_t value) {
    registry.counter("subscribe", MeterKind::internal_events_in, labels)
      ->fetch_add(value, std::memory_order_relaxed);
  };
  auto current = [&] {
    return find(registry.take_snapshot(), "subscribe",
                MeterKind::internal_events_in, labels);
  };
  count(2);
  CHECK(current() == uint64_t{2});
  count(3);
  CHECK(current() == uint64_t{5});
  // Nothing happened since the previous snapshot, so the counter goes away.
  CHECK(current().is_none());
  // The same identity starts over.
  count(1);
  CHECK(current() == uint64_t{1});
}

TEST("idle counters stay if they are held or unlabelled") {
  auto registry = PipelineMeters{};
  auto labels = std::vector{MetricsLabel{"peer_ip", "192.0.2.1"}};
  auto held
    = registry.counter("accept_tcp", MeterKind::transport_bytes_in, labels);
  registry.counter("accept_tcp", MeterKind::transport_bytes_in, {});
  CHECK_EQUAL(registry.take_snapshot().size(), 2u);
  CHECK_EQUAL(registry.take_snapshot().size(), 2u);
  held->fetch_add(1, std::memory_order_relaxed);
  CHECK_EQUAL(value(registry.take_snapshot(), "accept_tcp",
                    MeterKind::transport_bytes_in, labels),
              uint64_t{1});
}

TEST("label sets beyond the cap count unlabelled") {
  auto registry = PipelineMeters{};
  auto label = [](size_t index) {
    return std::vector{
      MetricsLabel::make("peer_ip", fmt::format("192.0.2.{}", index)),
    };
  };
  auto count = [&](std::vector<MetricsLabel> const& labels) {
    registry.counter("accept_tcp", MeterKind::transport_bytes_in, labels)
      ->fetch_add(1, std::memory_order_relaxed);
  };
  for (auto i = size_t{0}; i < PipelineMeters::max_label_sets + 3; ++i) {
    count(label(i));
  }
  // A label set that already has counters keeps getting its own.
  registry.counter("accept_tcp", MeterKind::ingress_bytes, label(0))
    ->fetch_add(9, std::memory_order_relaxed);
  // Another connector has label sets of its own.
  registry
    .counter("accept_unix_socket", MeterKind::transport_bytes_in, label(0))
    ->fetch_add(1, std::memory_order_relaxed);
  auto snapshot = registry.take_snapshot();
  CHECK_EQUAL(value(snapshot, "accept_tcp", MeterKind::transport_bytes_in),
              uint64_t{3});
  CHECK_EQUAL(value(snapshot, "accept_tcp", MeterKind::transport_bytes_in,
                    label(0)),
              uint64_t{1});
  CHECK(find(snapshot, "accept_tcp", MeterKind::transport_bytes_in,
             label(PipelineMeters::max_label_sets))
          .is_none());
  CHECK_EQUAL(value(snapshot, "accept_tcp", MeterKind::ingress_bytes, label(0)),
              uint64_t{9});
  CHECK_EQUAL(value(snapshot, "accept_unix_socket",
                    MeterKind::transport_bytes_in, label(0)),
              uint64_t{1});
  // Once idle label sets are gone, new ones fit again.
  std::ignore = registry.take_snapshot();
  count(label(1000));
  CHECK_EQUAL(value(registry.take_snapshot(), "accept_tcp",
                    MeterKind::transport_bytes_in, label(1000)),
              uint64_t{1});
}

TEST("every meter counts under the operator that made it") {
  auto registry = Arc<PipelineMeters>{std::in_place};
  auto transport = OperatorMeters{config(registry, "from_file")};
  auto first = OperatorMeters{config(registry, "read_all")};
  auto second = OperatorMeters{config(registry, "read_json")};
  transport.make_meter(MeterKind::transport_bytes_in).add(16);
  // Both readers on the path count, the second one the decompressed bytes.
  first.make_meter(MeterKind::ingress_bytes).add(16);
  first.make_meter(MeterKind::ingress_events).add(1);
  second.make_meter(MeterKind::ingress_bytes).add(64);
  second.make_meter(MeterKind::ingress_events).add(4);
  // Nothing to count.
  second.make_meter(MeterKind::ingress_events).add(0);
  auto snapshot = registry->take_snapshot();
  CHECK_EQUAL(snapshot.size(), 5u);
  CHECK_EQUAL(value(snapshot, "from_file", MeterKind::transport_bytes_in),
              uint64_t{16});
  CHECK_EQUAL(value(snapshot, "read_all", MeterKind::ingress_bytes),
              uint64_t{16});
  CHECK_EQUAL(value(snapshot, "read_all", MeterKind::ingress_events),
              uint64_t{1});
  CHECK_EQUAL(value(snapshot, "read_json", MeterKind::ingress_bytes),
              uint64_t{64});
  CHECK_EQUAL(value(snapshot, "read_json", MeterKind::ingress_events),
              uint64_t{4});
}

TEST("a meter counts from when it is made") {
  auto registry = Arc<PipelineMeters>{std::in_place};
  auto meters = OperatorMeters{config(registry, "to_s3")};
  auto meter = meters.make_meter(MeterKind::transport_bytes_out);
  auto snapshot = registry->take_snapshot();
  CHECK_EQUAL(value(snapshot, "to_s3", MeterKind::transport_bytes_out),
              uint64_t{0});
  // Another meter of the same kind counts towards the same total.
  meters.make_meter(MeterKind::transport_bytes_out).add(2);
  meter.add(3);
  CHECK_EQUAL(value(registry->take_snapshot(), "to_s3",
                    MeterKind::transport_bytes_out),
              uint64_t{5});
}

TEST("labels of a meter replace those of the subpipeline") {
  auto registry = Arc<PipelineMeters>{std::in_place};
  auto peer = MetricsLabel{"peer_ip", "192.0.2.1"};
  auto other_peer = MetricsLabel{"peer_ip", "192.0.2.2"};
  auto topic = MetricsLabel{"topic", "alerts"};
  auto acceptor = OperatorMeters{config(registry, "accept_tcp")};
  auto boundary = acceptor.subpipeline_boundary(std::vector{peer});
  auto reader = OperatorMeters{config(registry, "read_json", boundary)};
  reader.make_meter(MeterKind::ingress_events).add(2);
  reader.make_meter(MeterKind::ingress_events, std::vector{topic}).add(5);
  reader.make_meter(MeterKind::ingress_events, std::vector{other_peer}).add(7);
  auto snapshot = registry->take_snapshot();
  CHECK_EQUAL(snapshot.size(), 3u);
  CHECK_EQUAL(value(snapshot, "read_json", MeterKind::ingress_events, {peer}),
              uint64_t{2});
  CHECK_EQUAL(value(snapshot, "read_json", MeterKind::ingress_events,
                    {peer, topic}),
              uint64_t{5});
  CHECK_EQUAL(value(snapshot, "read_json", MeterKind::ingress_events,
                    {other_peer}),
              uint64_t{7});
  // Labels reach subpipelines of the subpipeline as well.
  auto nested = reader.subpipeline_boundary(std::vector{topic});
  CHECK((nested.labels == std::vector{peer, topic}));
}

TEST("nothing is collected without a registry") {
  auto meters = OperatorMeters{OperatorMeters::Config{}};
  meters.make_meter(MeterKind::transport_bytes_in).add(1);
  Meter{}.add(1);
  auto boundary = meters.subpipeline_boundary(
    std::vector{MetricsLabel{"peer_ip", "192.0.2.1"}});
  CHECK(boundary.labels.empty());
}

TEST("additions from several threads add up") {
  auto registry = Arc<PipelineMeters>{std::in_place};
  auto meters = OperatorMeters{config(registry, "from_kafka")};
  auto const meter = meters.make_meter(MeterKind::ingress_events);
  constexpr auto threads = size_t{8};
  constexpr auto rounds = size_t{10'000};
  {
    auto workers = std::vector<std::jthread>{};
    for (auto i = size_t{0}; i < threads; ++i) {
      workers.emplace_back([&] {
        for (auto round = size_t{0}; round < rounds; ++round) {
          meter.add(1);
        }
      });
    }
  }
  CHECK_EQUAL(value(registry->take_snapshot(), "from_kafka",
                    MeterKind::ingress_events),
              uint64_t{threads * rounds});
}

} // namespace tenzir
