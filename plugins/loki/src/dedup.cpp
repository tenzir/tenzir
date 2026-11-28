//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/dedup.hpp"

#include <tenzir/detail/assert.hpp>

#include <fmt/format.h>

#include <algorithm>
#include <functional>
#include <tuple>

namespace tenzir::plugins::loki {

auto ChunkKeyTracker::insert(std::string const& key, int64_t through_ms)
  -> bool {
  if (not keys_.insert(key).second) {
    return false;
  }
  by_through_.emplace(through_ms, key);
  return true;
}

auto ChunkKeyTracker::retire_before(int64_t min_future_ms) -> void {
  while (not by_through_.empty() and by_through_.top().first < min_future_ms) {
    keys_.erase(by_through_.top().second);
    by_through_.pop();
  }
}

auto StreamDeduplicator::EntryPayloadHash::operator()(
  EntryPayload const& p) const noexcept -> size_t {
  auto h = std::hash<std::string_view>{}(p.line);
  auto combine = [&](size_t v) {
    h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
  };
  combine(p.structured_metadata.size());
  for (auto const& lbl : p.structured_metadata) {
    combine(std::hash<std::string_view>{}(lbl.name));
    combine(std::hash<std::string_view>{}(lbl.value));
  }
  return h;
}

auto StreamDeduplicator::entry_footprint(EntryPayload const& p) noexcept
  -> size_t {
  auto bytes = sizeof(EntryPayload) + sizeof(EntryCounts) + p.line.size();
  for (auto const& lbl : p.structured_metadata) {
    bytes += sizeof(Label) + lbl.name.size() + lbl.value.size();
  }
  return bytes;
}

auto StreamDeduplicator::begin_ordered_chunk(
  std::string_view tenant, uint64_t fingerprint, int64_t safe_watermark_ns,
  Option<int64_t> prev_stream_watermark_ns) -> void {
  ++chunk_gen_;
  auto evict_stream = [&](StreamState& state, int64_t wm) {
    auto cutoff = state.seen_by_ts.lower_bound(wm);
    for (auto b = state.seen_by_ts.begin(); b != cutoff; ++b) {
      for (auto const& [payload, _] : b->second) {
        auto fp = entry_footprint(payload);
        state.bytes -= fp;
        retained_bytes_ -= fp;
      }
      state.entries -= b->second.size();
      retained_entries_ -= b->second.size();
    }
    state.seen_by_ts.erase(state.seen_by_ts.begin(), cutoff);
  };
  auto next_id = StreamId{std::string{tenant}, fingerprint};
  if (not has_active_stream_ or active_stream_ != next_id) {
    if (has_active_stream_) {
      if (auto it = streams_.find(active_stream_); it != streams_.end()) {
        if (not prev_stream_watermark_ns) {
          retained_entries_ -= it->second.entries;
          retained_bytes_ -= it->second.bytes;
          streams_.erase(it);
        } else {
          evict_stream(it->second, *prev_stream_watermark_ns);
          if (it->second.seen_by_ts.empty()) {
            streams_.erase(it);
          }
        }
      }
    }
    active_stream_ = std::move(next_id);
    has_active_stream_ = true;
  }
  auto it = streams_.find(active_stream_);
  if (it == streams_.end()) {
    return;
  }
  evict_stream(it->second, safe_watermark_ns);
  if (it->second.seen_by_ts.empty()) {
    streams_.erase(it);
  }
}

auto StreamDeduplicator::evict_before(int64_t watermark_ns) -> void {
  for (auto it = streams_.begin(); it != streams_.end();) {
    auto& state = it->second;
    auto cutoff = state.seen_by_ts.lower_bound(watermark_ns);
    for (auto b = state.seen_by_ts.begin(); b != cutoff; ++b) {
      for (auto const& [payload, _] : b->second) {
        auto fp = entry_footprint(payload);
        state.bytes -= fp;
        retained_bytes_ -= fp;
      }
      state.entries -= b->second.size();
      retained_entries_ -= b->second.size();
    }
    state.seen_by_ts.erase(state.seen_by_ts.begin(), cutoff);
    if (state.seen_by_ts.empty()) {
      it = streams_.erase(it);
    } else {
      ++it;
    }
  }
}

auto StreamDeduplicator::end_period() noexcept -> void {
  has_active_stream_ = false;
  active_stream_ = {};
}

auto StreamDeduplicator::begin_unordered_chunk(std::string_view tenant,
                                               uint64_t fingerprint) -> void {
  ++chunk_gen_;
  active_stream_ = StreamId{std::string{tenant}, fingerprint};
  has_active_stream_ = true;
}

auto StreamDeduplicator::accept(ChunkEntry const& entry)
  -> Result<bool, std::string> {
  TENZIR_ASSERT(has_active_stream_);
  auto payload = EntryPayload{
    .line = entry.line,
    .structured_metadata = entry.structured_metadata,
  };
  if (payload.structured_metadata.size() > 1) {
    std::ranges::sort(payload.structured_metadata, [](Label const& a,
                                                      Label const& b) {
      return std::tie(a.name, a.value) < std::tie(b.name, b.value);
    });
  }
  auto& state = streams_[active_stream_];
  auto& bucket = state.seen_by_ts[entry.timestamp_ns];
  if (auto it = bucket.find(payload); it != bucket.end()) {
    auto& counts = it->second;
    if (counts.chunk_gen != chunk_gen_) {
      counts.in_chunk = 0;
      counts.chunk_gen = chunk_gen_;
    }
    counts.in_chunk += 1;
    if (counts.in_chunk <= counts.committed) {
      return false;
    }
    counts.committed = counts.in_chunk;
    return true;
  }
  auto cost = entry_footprint(payload);
  if (cost > max_retained_bytes_ - retained_bytes_) {
    return Err{fmt::format("Loki deduplication buffer exceeded maximum limit "
                           "of {} bytes on stream `{}/{:x}`; narrow the time "
                           "range or pass `deduplicate=false`",
                           max_retained_bytes_, active_stream_.first,
                           active_stream_.second)};
  }
  bucket.emplace(std::move(payload), EntryCounts{
                                       .committed = 1,
                                       .in_chunk = 1,
                                       .chunk_gen = chunk_gen_,
                                     });
  state.entries += 1;
  state.bytes += cost;
  retained_entries_ += 1;
  retained_bytes_ += cost;
  return true;
}

} // namespace tenzir::plugins::loki
