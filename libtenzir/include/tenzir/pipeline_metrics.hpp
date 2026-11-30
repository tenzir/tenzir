//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/atomic.hpp"
#include "tenzir/option.hpp"
#include "tenzir/panic.hpp"

#include <algorithm>
#include <array>
#include <compare>
#include <cstdint>
#include <functional>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir {

enum class MetricsDirection : std::uint8_t { read, write };
enum class MetricsVisibility : std::uint8_t { external_, internal_ };
enum class MetricsInstrument : std::uint8_t { counter, gauge };
enum class MetricsUnit : std::uint8_t { bytes, events };

/// A (key, value) label attached to a counter.
/// Key and value are bounded to `max_length` characters.
class MetricsLabel {
public:
  static constexpr std::size_t max_length = 32;

  struct FixedString {
    std::array<char, max_length> data_{};
    FixedString() = default;
    template <std::size_t N>
      requires(N <= max_length)
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays)
    constexpr FixedString(char const (&str)[N]) {
      std::copy_n(str, N, data_.begin());
    }

    static auto truncate(std::string_view sv) -> FixedString {
      auto result = FixedString{};
      auto n = std::min(sv.size(), max_length - 1);
      std::copy_n(sv.data(), n, result.data_.begin());
      return result;
    }

    auto view() const noexcept -> std::string_view {
      if (data_.back() == '\0') {
        return std::string_view{data_.data()};
      }
      return std::string_view{data_.data(), data_.size()};
    }
  };

  template <std::size_t KeyN, std::size_t ValueN>
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays)
  constexpr MetricsLabel(char const (&key)[KeyN], char const (&value)[ValueN])
    : key_{key}, value_{value} {
  }
  MetricsLabel(FixedString key, FixedString value) : key_{key}, value_{value} {
  }
  /// Builds a label from runtime strings, truncating both.
  static auto make(std::string_view key, std::string_view value)
    -> MetricsLabel {
    return {FixedString::truncate(key), FixedString::truncate(value)};
  }
  auto key() const noexcept -> std::string_view {
    return key_.view();
  }
  auto value() const noexcept -> std::string_view {
    return value_.view();
  }

  friend auto operator==(MetricsLabel const& lhs, MetricsLabel const& rhs)
    -> bool {
    return lhs.key() == rhs.key() and lhs.value() == rhs.value();
  }

  friend auto operator<=>(MetricsLabel const& lhs, MetricsLabel const& rhs)
    -> std::strong_ordering {
    if (auto result = lhs.key() <=> rhs.key(); std::is_neq(result)) {
      return result;
    }
    return lhs.value() <=> rhs.value();
  }

private:
  FixedString key_;
  FixedString value_;
};

template <MetricsInstrument Instrument>
class Metric {
public:
  constexpr static auto instrument = Instrument;
  /// Constructs a null counter where `add()` is a no-op.
  Metric() = default;

  void add(uint64_t value);
  void remove(uint64_t value)
    requires(Instrument == MetricsInstrument::gauge);
  void set(uint64_t value)
    requires(Instrument == MetricsInstrument::gauge);

  explicit operator bool() const;

private:
  friend class PipelineMetrics;

  explicit Metric(Arc<Atomic<uint64_t>> value);

  Option<Arc<Atomic<uint64_t>>> value_ = None{};
};

using MetricsCounter = Metric<MetricsInstrument::counter>;
using MetricsGauge = Metric<MetricsInstrument::gauge>;

/// Snapshot of a single counter (plain values, no atomics).
struct MetricsSnapshotEntry {
  /// Representative label from the first registration, not connector identity.
  MetricsLabel label;
  /// Canonical operator name, independent of peer/host labels. Empty for
  /// counters registered without connector attribution.
  std::string connector;
  MetricsDirection direction = {};
  MetricsVisibility visibility = {};
  MetricsInstrument instrument = {};
  MetricsUnit type = {};
  uint64_t value = {};
};

/// Callback type for periodic emission.
using MetricsCallback
  = std::function<void(std::span<const MetricsSnapshotEntry>)>;

/// Per-pipeline collection of labeled counters.
///
/// Thread-safe: `make_counter()` can be called from operator coroutines,
/// `take_snapshot()` from the timer coroutine.
class PipelineMetrics {
public:
  /// Register a counter, sharing storage for the same connector, direction,
  /// visibility, and unit. Labels do not affect aggregation. An empty connector
  /// preserves legacy unattributed aggregation.
  auto make_counter(MetricsLabel label, MetricsDirection direction,
                    MetricsVisibility visibility, MetricsUnit type,
                    std::string_view connector = {}) -> MetricsCounter {
    return make<MetricsInstrument::counter>(label, direction, visibility, type,
                                            connector);
  }

  /// Create and register a new gauge.
  ///
  /// Currently not supported, also because it doesn't make sense together with
  /// `direction` and `visibility`, which should probably be labels. And label
  /// values should be set in a step that is separate from the metric creation.
  auto make_gauge(MetricsLabel label, MetricsDirection direction,
                  MetricsVisibility visibility, MetricsUnit type)
    -> MetricsGauge
    = delete;

  /// Read all counters into plain snapshots.
  auto take_snapshot() -> std::vector<MetricsSnapshotEntry>;

private:
  template <MetricsInstrument Instrument>
  auto make(MetricsLabel label, MetricsDirection direction,
            MetricsVisibility visibility, MetricsUnit type,
            std::string_view connector) -> Metric<Instrument>;

  struct Entry {
    MetricsLabel label;
    std::string connector;
    MetricsDirection direction;
    MetricsVisibility visibility;
    MetricsInstrument instrument;
    MetricsUnit type;
    Arc<Atomic<uint64_t>> value;

    auto snapshot() const -> MetricsSnapshotEntry;
  };

  std::mutex mutex_;
  std::vector<Entry> entries_;
};

} // namespace tenzir
