//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

/// @file pipeline_meters.hpp
/// @brief Metering of the traffic that enters and leaves a pipeline.
///
/// An operator makes a `Meter` per kind of traffic it measures with
/// `OpCtx::make_meter()` in `start`, keeps it, and adds to it. Every meter
/// counts under the name of the operator that created it. Several readers on
/// one path, such as `read_all | write_all | decompress | read_json`, therefore
/// each count their own ingress.

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/atomic.hpp"
#include "tenzir/option.hpp"
#include "tenzir/pipeline_metrics.hpp"

#include <cstdint>
#include <map>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir {

/// What a meter measures.
enum class MeterKind : std::uint8_t {
  /// The bytes a source took in, before it decompressed or parsed them.
  transport_bytes_in,
  /// The bytes a sink handed on, after it printed and compressed them.
  transport_bytes_out,
  /// The bytes that external events were parsed from.
  ingress_bytes,
  /// The events that came from outside the deployment.
  ingress_events,
  /// The bytes that external events were printed as.
  egress_bytes,
  /// The events that left the deployment.
  egress_events,
  /// The bytes of the events that came from within the deployment.
  internal_bytes_in,
  /// The events that came from within the deployment.
  internal_events_in,
  /// The bytes of the events that stay within the deployment.
  internal_bytes_out,
  /// The events that stay within the deployment.
  internal_events_out,
};

inline constexpr auto meter_kinds = std::size_t{10};

/// Returns the labels of `outer` and `inner` in a canonical order. A label in
/// `inner` replaces the one with the same key in `outer`.
auto merge_meter_labels(std::span<MetricsLabel const> outer,
                        std::span<MetricsLabel const> inner)
  -> std::vector<MetricsLabel>;

/// What the subpipelines around a plan mean for metering.
struct MeterBoundary {
  /// The labels of the subpipelines around the plan.
  std::vector<MetricsLabel> labels = {};
};

/// A point-in-time copy of one counter.
struct MeterSnapshotEntry {
  /// The name of the operator that the count goes under.
  std::string connector;
  MeterKind kind = {};
  /// In canonical order. Empty for the unlabelled counter of a connector.
  std::vector<MetricsLabel> labels;
  /// The total since the counter was created.
  uint64_t value = 0;
};

/// The counters of one pipeline run, shared by all of its nested plans.
///
/// Thread-safe.
class PipelineMeters {
public:
  /// How many label sets of one connector may be alive at a time. A new label
  /// set beyond that counts under the unlabelled counter of the connector.
  static constexpr auto max_label_sets = std::size_t{64};

  using Counter = Arc<Atomic<uint64_t>>;

  /// Returns the counter for the given identity, creating it if necessary.
  /// `labels` must be in canonical order.
  auto counter(std::string_view connector, MeterKind kind,
               std::span<MetricsLabel const> labels) -> Counter;

  /// Reads all counters.
  ///
  /// A labelled counter that nobody else holds and that did not change since
  /// the previous snapshot is removed instead of reported. A later count for
  /// the same identity starts a new counter at zero.
  auto take_snapshot() -> std::vector<MeterSnapshotEntry>;

private:
  struct Key {
    std::string connector;
    MeterKind kind;
    std::vector<MetricsLabel> labels;

    friend auto operator<=>(Key const&, Key const&) = default;
  };

  struct Entry {
    Counter value;
    /// The value that the previous snapshot reported, if there was one.
    Option<uint64_t> reported = None{};
  };

  using LabelSets = std::map<std::vector<MetricsLabel>, std::size_t>;

  std::mutex mutex_;
  std::map<Key, Entry> entries_;
  /// The live label sets per connector, with the number of their counters.
  std::map<std::string, LabelSets, std::less<>> label_sets_;
};

/// Counts one kind of traffic of one operator.
///
/// Cheap to copy, and thread-safe, so that an operator may add from concurrent
/// tasks and from callbacks on other threads. A default-constructed meter
/// counts nothing.
class Meter {
public:
  Meter() = default;

  /// Counts `value`.
  auto add(uint64_t value) const -> void;

private:
  friend class OperatorMeters;

  explicit Meter(PipelineMeters::Counter counter)
    : counter_{std::move(counter)} {
  }

  mutable Option<PipelineMeters::Counter> counter_ = None{};
};

/// What the meters of one running operator count under.
class OperatorMeters {
public:
  /// What the executor determines for an operator when it spawns its plan.
  struct Config {
    /// Unset if nothing is collected.
    Option<Arc<PipelineMeters>> registry = None{};
    /// The name that the operator's meters count under.
    std::string connector = {};
    /// The labels of the subpipelines around the operator's plan.
    std::vector<MetricsLabel> labels = {};
  };

  explicit OperatorMeters(Config config);
  OperatorMeters(OperatorMeters const&) = delete;
  auto operator=(OperatorMeters const&) -> OperatorMeters& = delete;
  OperatorMeters(OperatorMeters&&) = delete;
  auto operator=(OperatorMeters&&) -> OperatorMeters& = delete;
  ~OperatorMeters() = default;

  /// Returns a meter of the given kind for the operator. The given labels
  /// replace those with the same key that the subpipelines around the operator
  /// carry.
  auto make_meter(MeterKind kind, std::span<MetricsLabel const> labels
                                  = {}) const -> Meter;

  /// Returns the boundary of a subpipeline that the operator spawns with the
  /// given labels.
  auto subpipeline_boundary(std::span<MetricsLabel const> labels) const
    -> MeterBoundary;

private:
  Config config_;
};

} // namespace tenzir
