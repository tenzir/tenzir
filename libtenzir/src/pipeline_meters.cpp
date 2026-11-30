//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/pipeline_meters.hpp"

#include "tenzir/detail/assert.hpp"

#include <algorithm>
#include <utility>

namespace tenzir {

auto merge_meter_labels(std::span<MetricsLabel const> outer,
                        std::span<MetricsLabel const> inner)
  -> std::vector<MetricsLabel> {
  auto result = std::vector<MetricsLabel>{};
  result.reserve(outer.size() + inner.size());
  auto add = [&](std::span<MetricsLabel const> labels) {
    for (auto const& label : labels) {
      if (not std::ranges::contains(result, label.key(), &MetricsLabel::key)) {
        result.push_back(label);
      }
    }
  };
  add(inner);
  add(outer);
  std::ranges::sort(result);
  return result;
}

auto PipelineMeters::counter(std::string_view connector, MeterKind kind,
                             std::span<MetricsLabel const> labels) -> Counter {
  auto key = Key{
    std::string{connector},
    kind,
    std::vector<MetricsLabel>{labels.begin(), labels.end()},
  };
  auto lock = std::scoped_lock{mutex_};
  if (auto it = entries_.find(key); it != entries_.end()) {
    return it->second.value;
  }
  if (not key.labels.empty()) {
    auto& sets = label_sets_[key.connector];
    if (auto set = sets.find(key.labels); set != sets.end()) {
      set->second += 1;
    } else if (sets.size() < max_label_sets) {
      sets.emplace(key.labels, 1);
    } else {
      key.labels.clear();
      if (auto it = entries_.find(key); it != entries_.end()) {
        return it->second.value;
      }
    }
  }
  auto value = Counter{std::in_place, uint64_t{0}};
  entries_.emplace(std::move(key), Entry{value});
  return value;
}

auto PipelineMeters::take_snapshot() -> std::vector<MeterSnapshotEntry> {
  auto result = std::vector<MeterSnapshotEntry>{};
  auto lock = std::scoped_lock{mutex_};
  result.reserve(entries_.size());
  for (auto it = entries_.begin(); it != entries_.end();) {
    auto const& key = it->first;
    auto& entry = it->second;
    auto const value = entry.value->load(std::memory_order_relaxed);
    auto const idle = entry.reported and *entry.reported == value;
    if (not key.labels.empty() and idle and entry.value.strong_count() == 1) {
      auto sets = label_sets_.find(key.connector);
      TENZIR_ASSERT(sets != label_sets_.end());
      auto set = sets->second.find(key.labels);
      TENZIR_ASSERT(set != sets->second.end());
      set->second -= 1;
      if (set->second == 0) {
        sets->second.erase(set);
      }
      if (sets->second.empty()) {
        label_sets_.erase(sets);
      }
      it = entries_.erase(it);
      continue;
    }
    entry.reported = value;
    result.push_back(MeterSnapshotEntry{
      .connector = key.connector,
      .kind = key.kind,
      .labels = key.labels,
      .value = value,
    });
    ++it;
  }
  return result;
}

auto Meter::add(uint64_t value) const -> void {
  if (counter_ and value != 0) {
    (*counter_)->fetch_add(value, std::memory_order_relaxed);
  }
}

OperatorMeters::OperatorMeters(Config config) : config_{std::move(config)} {
}

auto OperatorMeters::make_meter(MeterKind kind,
                                std::span<MetricsLabel const> labels) const
  -> Meter {
  if (not config_.registry) {
    return Meter{};
  }
  auto registry = *config_.registry;
  auto const merged = merge_meter_labels(config_.labels, labels);
  return Meter{registry->counter(config_.connector, kind, merged)};
}

auto OperatorMeters::subpipeline_boundary(
  std::span<MetricsLabel const> labels) const -> MeterBoundary {
  if (not config_.registry) {
    return {};
  }
  return MeterBoundary{
    .labels = merge_meter_labels(config_.labels, labels),
  };
}

} // namespace tenzir
