//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/chunk.hpp"

#include <tenzir/option.hpp>
#include <tenzir/result.hpp>
#include <tenzir/si_literals.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <queue>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace tenzir::plugins::loki {

/// Bounded-lifetime chunk-key deduplication tracker that retires chunk keys
/// whose `through_ms` falls strictly below the chronological watermark of all
/// remaining TSDB periods.
class ChunkKeyTracker {
public:
  /// Inserts `key` with its upper bound `through_ms`. Returns `true` if `key`
  /// was not already tracked, `false` if duplicate.
  auto insert(std::string const& key, int64_t through_ms) -> bool;

  /// Retires all tracked chunk keys whose `through_ms < min_future_ms`.
  auto retire_before(int64_t min_future_ms) -> void;

  auto size() const noexcept -> size_t {
    return keys_.size();
  }

private:
  using HeapEntry = std::pair<int64_t, std::string>;
  std::unordered_set<std::string> keys_;
  std::priority_queue<HeapEntry, std::vector<HeapEntry>, std::greater<>>
    by_through_;
};

/// Exact byte-bounded deduplicator for Loki stream entries across overlapping
/// replicated chunks.
///
/// Supports two modes:
/// - Ordered chunks (grouped by `(tenant, fingerprint)` and sorted by ascending
///   `from_ms`): call `begin_ordered_chunk(tenant, fp, safe_watermark_ns,
///   evict_previous_stream)` to safely evict entries strictly older than the
///   minimum timestamp of all remaining chunks for that stream (and, when
///   `evict_previous_stream` is true, release the previous stream on change).
/// - Multi-period retirement: call `evict_before(watermark_ns)` between
///   chronological periods to evict entries across all retained streams whose
///   timestamps are strictly below the earliest possible timestamp of all
///   remaining periods.
/// - Unordered/carved chunks (where stream identity may interleave `A/B/A`):
///   call `begin_unordered_chunk(tenant, fp)` to retain per-stream state
///   without premature eviction.
///
/// If memory exceeds `max_retained_bytes`, `accept()` returns an error rather
/// than silently evicting entries that could still be duplicated.
class StreamDeduplicator {
public:
  explicit StreamDeduplicator(size_t max_retained_bytes = 64_Mi)
    : max_retained_bytes_{max_retained_bytes} {
  }

  /// Advances to an ordered chunk for `(tenant, fingerprint)` where no
  /// remaining chunk for this stream has entries earlier than
  /// `safe_watermark_ns`.
  ///
  /// On stream switch:
  /// - If `prev_stream_watermark_ns` is `None`, the previously active stream is
  ///   known not to reappear (single or final period) and is retired
  ///   completely.
  /// - If `prev_stream_watermark_ns` holds a timestamp `W`, any entries in the
  ///   previously active stream strictly below `W` are retired immediately
  ///   while entries `>= W` are retained for subsequent periods.
  auto begin_ordered_chunk(std::string_view tenant, uint64_t fingerprint,
                           int64_t safe_watermark_ns,
                           Option<int64_t> prev_stream_watermark_ns = None{})
    -> void;

  /// Evicts all entries with `timestamp_ns < watermark_ns` across every
  /// retained stream, removing streams that become empty.
  auto evict_before(int64_t watermark_ns) -> void;

  /// Resets the active-stream cursor at a period or batch boundary without
  /// discarding retained entries from any stream. Call together with
  /// `evict_before()` when transitioning between periods so the first stream
  /// of the next period does not evict the previous period's final stream
  /// before that stream is revisited.
  auto end_period() noexcept -> void;

  /// Advances to an unordered/carved chunk for `(tenant, fingerprint)` without
  /// discarding previously seen streams.
  auto begin_unordered_chunk(std::string_view tenant, uint64_t fingerprint)
    -> void;

  /// Records `entry` in the active stream and returns `true` if unique or
  /// exceeding previously committed cross-chunk multiplicity (emit), `false` if
  /// suppressed as a cross-chunk replica duplicate (drop), or `Err` if
  /// `max_retained_bytes` is exceeded. Repeated identical entries within the
  /// same chunk preserve their multiplicity.
  auto accept(ChunkEntry const& entry) -> Result<bool, std::string>;

  auto retained_count() const noexcept -> size_t {
    return retained_entries_;
  }

  auto retained_bytes() const noexcept -> size_t {
    return retained_bytes_;
  }

private:
  struct EntryPayload {
    std::string line;
    std::vector<Label> structured_metadata;

    auto operator==(EntryPayload const&) const -> bool = default;
  };

  struct EntryPayloadHash {
    auto operator()(EntryPayload const& p) const noexcept -> size_t;
  };

  struct EntryCounts {
    /// Highest multiplicity already emitted by earlier chunks (or so far in
    /// the current chunk).
    size_t committed = 0;
    /// Occurrences observed so far in chunk generation `chunk_gen`.
    size_t in_chunk = 0;
    /// Monotonic generation ID of the chunk that last updated `in_chunk`.
    uint64_t chunk_gen = 0;
  };

  using Bucket
    = std::unordered_map<EntryPayload, EntryCounts, EntryPayloadHash>;

  struct StreamState {
    std::map<int64_t, Bucket> seen_by_ts;
    size_t entries = 0;
    size_t bytes = 0;
  };

  using StreamId = std::pair<std::string, uint64_t>;

  static auto entry_footprint(EntryPayload const& p) noexcept -> size_t;

  std::map<StreamId, StreamState> streams_;
  StreamId active_stream_;
  bool has_active_stream_ = false;
  uint64_t chunk_gen_ = 0;
  size_t retained_entries_ = 0;
  size_t retained_bytes_ = 0;
  size_t max_retained_bytes_ = 64_Mi;
};

} // namespace tenzir::plugins::loki
