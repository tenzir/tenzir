//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/chunk.hpp"
#include "tenzir/plugins/loki/logql.hpp"

#include <tenzir/option.hpp>
#include <tenzir/result.hpp>
#include <tenzir/si_literals.hpp>

#include <folly/CancellationToken.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace tenzir::plugins::loki {

/// Magic number at the start of every Loki TSDB index file.
inline constexpr auto tsdb_magic = uint32_t{0xBAAAD700u};

/// Synthetic label embedded in uncompacted multitenant TSDB index files.
inline constexpr auto tsdb_tenant_label = std::string_view{"__loki_tenant__"};

/// Table of contents stored in the trailing 76 bytes of a TSDB index file.
struct TsdbToc {
  uint64_t symbols = 0;
  uint64_t series = 0;
  uint64_t label_indices = 0;
  uint64_t label_indices_table = 0;
  uint64_t postings = 0;
  uint64_t postings_table = 0;
  uint64_t fingerprint_offsets = 0;
  int64_t from_ms = 0;
  int64_t through_ms = 0;
  uint32_t checksum = 0;
};

/// Chunk reference recorded inside a TSDB series entry.
struct TsdbChunkRef {
  uint32_t checksum = 0;
  int64_t min_time_ms = 0;
  int64_t max_time_ms = 0;
  int64_t ingested_at_ms = 0;
  uint32_t kb = 0;
  uint32_t entries = 0;

  auto operator==(TsdbChunkRef const&) const -> bool = default;
};

/// Series entry resolved from a TSDB index file.
struct TsdbSeries {
  uint64_t fingerprint = 0;
  std::string tenant;
  std::vector<Label> labels;
  std::vector<TsdbChunkRef> chunks;
};

/// Lightweight series + chunk summary for cross-file deduplicated inventory.
struct TsdbInventorySeries {
  std::string tenant;
  uint64_t fingerprint = 0;
  std::vector<TsdbChunkRef> chunks;
};

/// Aggregated statistics for one tenant within a TSDB index file.
struct TsdbTenantStats {
  std::string tenant;
  Option<int64_t> min_time_ms;
  Option<int64_t> max_time_ms;
  uint64_t series_count = 0;
  uint64_t chunk_count = 0;
  uint64_t entry_count = 0;
  /// Estimated uncompressed bytes (`sum(chunk.kb * 1024)` from TSDB metadata).
  uint64_t uncompressed_bytes = 0;
};

/// Read-only decoder for Loki TSDB index files (versions 2, 3, and 4).
class TsdbIndex {
public:
  /// Parses a TSDB index file from raw or gzip-compressed bytes.
  static auto open(std::span<std::byte const> raw_bytes, bool verify = true,
                   size_t max_uncompressed_bytes = 512_Mi)
    -> Result<TsdbIndex, std::string>;

  auto version() const noexcept -> uint8_t {
    return version_;
  }

  auto toc() const noexcept -> TsdbToc const& {
    return toc_;
  }

  /// Evaluates label matchers and inclusive millisecond time bounds against
  /// the index, returning matching series and their overlapping chunk refs.
  ///
  /// When the index does not carry `__loki_tenant__` labels, `default_tenant`
  /// is assigned to each returned series. `max_materialized_bytes` bounds
  /// cumulative expanded label/chunk memory across returned series.
  auto
  query(std::span<LabelMatcher const> matchers, Option<int64_t> min_time_ms,
        Option<int64_t> max_time_ms, std::string_view default_tenant,
        bool verify = true, size_t max_materialized_bytes = 256_Mi,
        folly::CancellationToken const& token = {}) const
    -> Result<std::vector<TsdbSeries>, std::string>;

  /// Returns all series fingerprints and chunk references in the index so
  /// callers can deduplicate overlapping compacted and uncompacted index files.
  auto inventory_series(std::string_view default_tenant, bool verify = true,
                        size_t max_materialized_bytes = 256_Mi,
                        folly::CancellationToken const& token = {}) const
    -> Result<std::vector<TsdbInventorySeries>, std::string>;

  /// Computes per-tenant inventory statistics across all series in this index
  /// without decoding chunk objects.
  auto inventory(std::string_view default_tenant, bool verify = true,
                 folly::CancellationToken const& token = {}) const
    -> Result<std::vector<TsdbTenantStats>, std::string>;

private:
  struct PostingEntry {
    std::string value;
    uint64_t offset = 0;
  };

  auto read_posting_list(uint64_t offset, bool verify) const
    -> Result<std::vector<uint32_t>, std::string>;

  auto all_postings(bool verify) const
    -> Result<std::vector<uint32_t>, std::string>;

  auto
  decode_series_at(uint32_t ref, Option<int64_t> min_time_ms,
                   Option<int64_t> max_time_ms, std::string_view default_tenant,
                   bool verify, size_t& materialized_budget, size_t max_budget,
                   bool decode_labels = true) const
    -> Result<TsdbSeries, std::string>;

  std::vector<std::byte> data_;
  uint8_t version_ = 0;
  TsdbToc toc_;
  std::vector<std::string> symbols_;
  std::unordered_map<std::string, std::vector<PostingEntry>> postings_table_;
  Option<uint64_t> all_postings_offset_;
};

} // namespace tenzir::plugins::loki
