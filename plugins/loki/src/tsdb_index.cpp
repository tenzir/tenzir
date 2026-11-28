//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/tsdb_index.hpp"

#include <tenzir/checked_math.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/narrow.hpp>

#include <fmt/format.h>

#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <tuple>
#include <unordered_set>
#include <utility>

namespace tenzir::plugins::loki {

namespace {

constexpr auto tsdb_header_len = size_t{5};
constexpr auto tsdb_toc_len = size_t{76};
constexpr auto tsdb_max_varint64_bytes = size_t{10};
constexpr auto ingested_at_day_ms = int64_t{86'400'000};

auto to_u8(std::byte b) noexcept -> uint8_t {
  return std::to_integer<uint8_t>(b);
}

auto read_be32(std::span<std::byte const> bytes) noexcept -> uint32_t {
  TENZIR_ASSERT(bytes.size() >= 4);
  return (uint32_t{to_u8(bytes[0])} << 24) | (uint32_t{to_u8(bytes[1])} << 16)
         | (uint32_t{to_u8(bytes[2])} << 8) | uint32_t{to_u8(bytes[3])};
}

auto read_be64(std::span<std::byte const> bytes) noexcept -> uint64_t {
  TENZIR_ASSERT(bytes.size() >= 8);
  return (uint64_t{read_be32(bytes)} << 32)
         | uint64_t{read_be32(bytes.subspan(4))};
}

class TsdbCursor {
public:
  explicit TsdbCursor(std::span<std::byte const> bytes) : bytes_{bytes} {
  }

  auto remaining() const noexcept -> size_t {
    return bytes_.size() - pos_;
  }

  auto empty() const noexcept -> bool {
    return pos_ == bytes_.size();
  }

  auto rest() const noexcept -> std::span<std::byte const> {
    return bytes_.subspan(pos_);
  }

  auto read_bytes(size_t count)
    -> Result<std::span<std::byte const>, std::string> {
    if (count > remaining()) {
      return Err{fmt::format("TSDB buffer underflow reading {} bytes ({} "
                             "remaining)",
                             count, remaining())};
    }
    auto slice = bytes_.subspan(pos_, count);
    pos_ += count;
    return slice;
  }

  auto read_be32() -> Result<uint32_t, std::string> {
    TRY(auto slice, read_bytes(4));
    return loki::read_be32(slice);
  }

  auto read_be64() -> Result<uint64_t, std::string> {
    TRY(auto slice, read_bytes(8));
    return loki::read_be64(slice);
  }

  auto read_uvarint64() -> Result<uint64_t, std::string> {
    auto value = uint64_t{0};
    auto shift = unsigned{0};
    for (auto i = size_t{0}; i < tsdb_max_varint64_bytes; ++i) {
      if (pos_ >= bytes_.size()) {
        return Err{std::string{"truncated TSDB unsigned varint"}};
      }
      auto byte = to_u8(bytes_[pos_++]);
      if (i == tsdb_max_varint64_bytes - 1 and byte > 1) {
        return Err{std::string{"TSDB unsigned varint overflows 64 bits"}};
      }
      if (byte < 0x80u) {
        value |= uint64_t{byte} << shift;
        return value;
      }
      value |= uint64_t{byte & 0x7fu} << shift;
      shift += 7;
    }
    return Err{std::string{"TSDB unsigned varint exceeds 10 bytes"}};
  }

  auto read_varint64() -> Result<int64_t, std::string> {
    TRY(auto ux, read_uvarint64());
    auto value = static_cast<int64_t>(ux >> 1);
    if ((ux & 1u) != 0) {
      value = ~value;
    }
    return value;
  }

  auto read_uvarint_string() -> Result<std::string, std::string> {
    TRY(auto len, read_uvarint64());
    if (len > remaining()) {
      return Err{fmt::format("TSDB string length {} exceeds remaining {} bytes",
                             len, remaining())};
    }
    TRY(auto slice, read_bytes(detail::narrow<size_t>(len)));
    return std::string{reinterpret_cast<char const*>(slice.data()),
                       slice.size()};
  }

private:
  std::span<std::byte const> bytes_;
  size_t pos_ = 0;
};

auto read_be32_framed_section(std::span<std::byte const> data, uint64_t offset,
                              bool verify, std::string_view section_name)
  -> Result<std::span<std::byte const>, std::string> {
  if (offset > data.size() or data.size() - offset < 8) {
    return Err{fmt::format("TSDB {} section offset {} out of bounds (file "
                           "size {})",
                           section_name, offset, data.size())};
  }
  auto off = detail::narrow<size_t>(offset);
  auto len = uint64_t{read_be32(data.subspan(off, 4))};
  if (len > data.size() - off - 8) {
    return Err{fmt::format("TSDB {} section length {} at offset {} exceeds "
                           "file size {}",
                           section_name, len, off, data.size())};
  }
  auto payload = data.subspan(off + 4, detail::narrow<size_t>(len));
  if (verify) {
    auto expected_crc = read_be32(data.subspan(off + 4 + payload.size(), 4));
    auto actual_crc = crc32c(payload);
    if (actual_crc != expected_crc) {
      return Err{fmt::format("TSDB {} section checksum mismatch: expected "
                             "0x{:08x}, got 0x{:08x}",
                             section_name, expected_crc, actual_crc)};
    }
  }
  return payload;
}

auto read_uvarint_framed_section(std::span<std::byte const> data,
                                 uint64_t offset, bool verify,
                                 std::string_view section_name)
  -> Result<std::span<std::byte const>, std::string> {
  if (offset >= data.size()) {
    return Err{fmt::format("TSDB {} offset {} out of bounds (file size {})",
                           section_name, offset, data.size())};
  }
  auto cursor = TsdbCursor{data.subspan(detail::narrow<size_t>(offset))};
  TRY(auto len, cursor.read_uvarint64());
  if (cursor.remaining() < 4 or len > cursor.remaining() - 4) {
    return Err{fmt::format("TSDB {} length {} at offset {} exceeds file size "
                           "{}",
                           section_name, len, offset, data.size())};
  }
  TRY(auto payload, cursor.read_bytes(detail::narrow<size_t>(len)));
  TRY(auto expected_crc, cursor.read_be32());
  if (verify) {
    auto actual_crc = crc32c(payload);
    if (actual_crc != expected_crc) {
      return Err{fmt::format("TSDB {} checksum mismatch at offset {}: expected "
                             "0x{:08x}, got 0x{:08x}",
                             section_name, offset, expected_crc, actual_crc)};
    }
  }
  return payload;
}

auto unix_epoch_day(int64_t ms) noexcept -> int64_t {
  auto q = ms / ingested_at_day_ms;
  auto r = ms % ingested_at_day_ms;
  if (r < 0) {
    --q;
  }
  return q;
}

auto decode_ingested_at_day_delta(uint64_t encoded, int64_t max_time_ms)
  -> Result<int64_t, std::string> {
  if (encoded == 0) {
    return int64_t{0};
  }
  auto raw = encoded - 1;
  auto delta_days = static_cast<int64_t>(raw >> 1);
  if ((raw & 1u) != 0) {
    delta_days = ~delta_days;
  }
  auto target_day = checked_add(unix_epoch_day(max_time_ms), delta_days);
  if (not target_day) {
    return Err{std::string{"TSDB v4 ingestedAt day delta overflows int64"}};
  }
  auto ingested_ms = checked_mul(*target_day, ingested_at_day_ms);
  if (not ingested_ms) {
    return Err{std::string{"TSDB v4 ingestedAt timestamp overflows int64"}};
  }
  return *ingested_ms;
}

auto overlaps_range(int64_t chunk_min, int64_t chunk_max,
                    Option<int64_t> min_time_ms,
                    Option<int64_t> max_time_ms) noexcept -> bool {
  if (min_time_ms and chunk_max < *min_time_ms) {
    return false;
  }
  if (max_time_ms and chunk_min > *max_time_ms) {
    return false;
  }
  return true;
}

struct ChunkPageMarker {
  uint64_t chunks_in_page = 0;
  uint32_t kb = 0;
  uint32_t entries = 0;
  uint64_t offset = 0;
  int64_t min_time_ms = 0;
  int64_t max_time_ms = 0;
};

auto decode_page_marker(TsdbCursor& cursor)
  -> Result<ChunkPageMarker, std::string> {
  auto marker = ChunkPageMarker{};
  TRY(marker.chunks_in_page, cursor.read_uvarint64());
  TRY(marker.kb, cursor.read_be32());
  TRY(marker.entries, cursor.read_be32());
  TRY(marker.offset, cursor.read_uvarint64());
  TRY(marker.min_time_ms, cursor.read_varint64());
  TRY(auto delta_max, cursor.read_varint64());
  if (delta_max < 0) {
    return Err{std::string{"TSDB chunk page marker has negative duration"}};
  }
  auto max_t = checked_add(marker.min_time_ms, delta_max);
  if (not max_t) {
    return Err{std::string{"TSDB chunk page marker max_time overflows int64"}};
  }
  marker.max_time_ms = *max_t;
  return marker;
}

auto decode_chunk_meta(TsdbCursor& cursor, uint8_t version,
                       int64_t prev_max_time_ms,
                       Option<int64_t> forced_min_time_ms)
  -> Result<TsdbChunkRef, std::string> {
  TRY(auto min_delta, cursor.read_varint64());
  auto min_time_ms = int64_t{0};
  if (forced_min_time_ms) {
    min_time_ms = *forced_min_time_ms;
  } else {
    auto sum = checked_add(prev_max_time_ms, min_delta);
    if (not sum) {
      return Err{std::string{"TSDB chunk min_time overflows int64"}};
    }
    min_time_ms = *sum;
  }
  TRY(auto duration_ms, cursor.read_uvarint64());
  if (duration_ms
      > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return Err{std::string{"TSDB chunk duration overflows int64"}};
  }
  auto max_time_ms
    = checked_add(min_time_ms, static_cast<int64_t>(duration_ms));
  if (not max_time_ms) {
    return Err{std::string{"TSDB chunk max_time overflows int64"}};
  }
  TRY(auto kb_u64, cursor.read_uvarint64());
  if (kb_u64 > std::numeric_limits<uint32_t>::max()) {
    return Err{std::string{"TSDB chunk KB overflows uint32"}};
  }
  TRY(auto entries_u64, cursor.read_uvarint64());
  if (entries_u64 > std::numeric_limits<uint32_t>::max()) {
    return Err{std::string{"TSDB chunk entry count overflows uint32"}};
  }
  TRY(auto checksum, cursor.read_be32());
  auto ingested_at_ms = int64_t{0};
  if (version >= 4) {
    TRY(auto encoded_ingested, cursor.read_uvarint64());
    TRY(ingested_at_ms,
        decode_ingested_at_day_delta(encoded_ingested, *max_time_ms));
  }
  return TsdbChunkRef{
    .checksum = checksum,
    .min_time_ms = min_time_ms,
    .max_time_ms = *max_time_ms,
    .ingested_at_ms = ingested_at_ms,
    .kb = static_cast<uint32_t>(kb_u64),
    .entries = static_cast<uint32_t>(entries_u64),
  };
}

auto intersect_sorted(std::vector<uint32_t> const& lhs,
                      std::vector<uint32_t> const& rhs)
  -> std::vector<uint32_t> {
  auto out = std::vector<uint32_t>{};
  out.reserve(std::min(lhs.size(), rhs.size()));
  std::ranges::set_intersection(lhs, rhs, std::back_inserter(out));
  return out;
}

auto difference_sorted(std::vector<uint32_t> const& lhs,
                       std::vector<uint32_t> const& rhs)
  -> std::vector<uint32_t> {
  auto out = std::vector<uint32_t>{};
  out.reserve(lhs.size());
  std::ranges::set_difference(lhs, rhs, std::back_inserter(out));
  return out;
}

auto normalize_postings(std::vector<uint32_t>& ids) -> void {
  std::ranges::sort(ids);
  auto [first, last] = std::ranges::unique(ids);
  ids.erase(first, last);
}

auto matches_series(std::span<LabelMatcher const> matchers,
                    std::string_view tenant, std::span<Label const> labels)
  -> bool {
  auto lookup = [&](std::string_view name) -> std::string_view {
    if (name == tsdb_tenant_label) {
      return tenant;
    }
    for (auto const& label : labels) {
      if (label.name == name) {
        return label.value;
      }
    }
    return {};
  };
  for (auto const& matcher : matchers) {
    if (not matcher.matches(lookup(matcher.name))) {
      return false;
    }
  }
  return true;
}

} // namespace

auto TsdbIndex::open(std::span<std::byte const> raw_bytes, bool verify,
                     size_t max_uncompressed_bytes)
  -> Result<TsdbIndex, std::string> {
  auto index = TsdbIndex{};
  if (is_gzip(raw_bytes)) {
    TRY(index.data_, decompress_gzip(raw_bytes, max_uncompressed_bytes));
  } else {
    if (raw_bytes.size() > max_uncompressed_bytes) {
      return Err{fmt::format("TSDB index size {} exceeds maximum {} bytes",
                             raw_bytes.size(), max_uncompressed_bytes)};
    }
    index.data_.assign(raw_bytes.begin(), raw_bytes.end());
  }
  auto bytes = std::span<std::byte const>{index.data_};
  if (bytes.size() < tsdb_header_len + tsdb_toc_len) {
    return Err{fmt::format("TSDB index too short ({} bytes)", bytes.size())};
  }
  auto magic = read_be32(bytes.subspan(0, 4));
  if (magic != tsdb_magic) {
    return Err{fmt::format("invalid TSDB magic 0x{:08x} (expected 0x{:08x})",
                           magic, tsdb_magic)};
  }
  index.version_ = to_u8(bytes[4]);
  if (index.version_ < 2 or index.version_ > 4) {
    return Err{
      fmt::format("unsupported TSDB index version {}", index.version_)};
  }
  auto toc_slice = bytes.subspan(bytes.size() - tsdb_toc_len, tsdb_toc_len);
  auto toc_body = toc_slice.subspan(0, tsdb_toc_len - 4);
  auto toc_crc = read_be32(toc_slice.subspan(tsdb_toc_len - 4, 4));
  if (verify) {
    auto actual_crc = crc32c(toc_body);
    if (actual_crc != toc_crc) {
      return Err{fmt::format("TSDB TOC checksum mismatch: expected 0x{:08x}, "
                             "got 0x{:08x}",
                             toc_crc, actual_crc)};
    }
  }
  auto toc_cursor = TsdbCursor{toc_body};
  TRY(index.toc_.symbols, toc_cursor.read_be64());
  TRY(index.toc_.series, toc_cursor.read_be64());
  TRY(index.toc_.label_indices, toc_cursor.read_be64());
  TRY(index.toc_.label_indices_table, toc_cursor.read_be64());
  TRY(index.toc_.postings, toc_cursor.read_be64());
  TRY(index.toc_.postings_table, toc_cursor.read_be64());
  TRY(index.toc_.fingerprint_offsets, toc_cursor.read_be64());
  TRY(auto from_u64, toc_cursor.read_be64());
  TRY(auto through_u64, toc_cursor.read_be64());
  index.toc_.from_ms = static_cast<int64_t>(from_u64);
  index.toc_.through_ms = static_cast<int64_t>(through_u64);
  index.toc_.checksum = toc_crc;
  TRY(auto sym_payload,
      read_be32_framed_section(bytes, index.toc_.symbols, verify, "symbols"));
  auto sym_cursor = TsdbCursor{sym_payload};
  TRY(auto sym_count, sym_cursor.read_be32());
  if (sym_count > sym_cursor.remaining()) {
    return Err{fmt::format("TSDB symbols section declares {} symbols in {} "
                           "remaining bytes",
                           sym_count, sym_cursor.remaining())};
  }
  auto sym_vec_bytes = checked_mul(size_t{sym_count}, sizeof(std::string));
  if (not sym_vec_bytes or *sym_vec_bytes > max_uncompressed_bytes) {
    return Err{fmt::format("TSDB symbols table ({} symbols) exceeds maximum "
                           "memory budget of {} bytes",
                           sym_count, max_uncompressed_bytes)};
  }
  index.symbols_.reserve(sym_count);
  for (auto i = uint32_t{0}; i < sym_count; ++i) {
    TRY(auto sym, sym_cursor.read_uvarint_string());
    index.symbols_.push_back(std::move(sym));
  }
  TRY(auto po_payload,
      read_be32_framed_section(bytes, index.toc_.postings_table, verify,
                               "postings offset table"));
  auto po_cursor = TsdbCursor{po_payload};
  TRY(auto po_count, po_cursor.read_be32());
  if (po_count > po_cursor.remaining() / 4) {
    return Err{fmt::format("TSDB postings offset table declares {} entries in "
                           "{} remaining bytes",
                           po_count, po_cursor.remaining())};
  }
  auto po_vec_bytes = checked_mul(size_t{po_count}, sizeof(PostingEntry));
  if (not po_vec_bytes or *po_vec_bytes > max_uncompressed_bytes) {
    return Err{fmt::format("TSDB postings offset table ({} entries) exceeds "
                           "maximum memory budget of {} bytes",
                           po_count, max_uncompressed_bytes)};
  }
  for (auto i = uint32_t{0}; i < po_count; ++i) {
    TRY(auto key_count, po_cursor.read_uvarint64());
    if (key_count != 2) {
      return Err{fmt::format("unexpected key count {} in TSDB postings offset "
                             "table (expected 2)",
                             key_count)};
    }
    TRY(auto name, po_cursor.read_uvarint_string());
    TRY(auto value, po_cursor.read_uvarint_string());
    TRY(auto offset, po_cursor.read_uvarint64());
    if (name.empty() and value.empty()) {
      index.all_postings_offset_ = offset;
      continue;
    }
    index.postings_table_[std::move(name)].push_back(PostingEntry{
      .value = std::move(value),
      .offset = offset,
    });
  }
  return index;
}

auto TsdbIndex::read_posting_list(uint64_t offset, bool verify) const
  -> Result<std::vector<uint32_t>, std::string> {
  TRY(auto payload,
      read_be32_framed_section(data_, offset, verify, "postings list"));
  auto cursor = TsdbCursor{payload};
  TRY(auto count, cursor.read_be32());
  if (uint64_t{count} * 4 != cursor.remaining()) {
    return Err{fmt::format("TSDB postings list count {} does not match payload "
                           "size {}",
                           count, cursor.remaining())};
  }
  auto refs = std::vector<uint32_t>{};
  refs.reserve(count);
  for (auto i = uint32_t{0}; i < count; ++i) {
    TRY(auto ref, cursor.read_be32());
    refs.push_back(ref);
  }
  // Normalize and deduplicate so crafted duplicate refs cannot amplify decoding.
  normalize_postings(refs);
  return refs;
}

auto TsdbIndex::all_postings(bool verify) const
  -> Result<std::vector<uint32_t>, std::string> {
  if (not all_postings_offset_) {
    return std::vector<uint32_t>{};
  }
  return read_posting_list(*all_postings_offset_, verify);
}

auto TsdbIndex::decode_series_at(uint32_t ref, Option<int64_t> min_time_ms,
                                 Option<int64_t> max_time_ms,
                                 std::string_view default_tenant, bool verify,
                                 size_t& materialized_budget, size_t max_budget,
                                 bool decode_labels) const
  -> Result<TsdbSeries, std::string> {
  auto charge = [&](size_t bytes) -> Result<void, std::string> {
    if (bytes > materialized_budget) {
      return Err{fmt::format("TSDB query exceeded maximum materialized memory "
                             "budget of {} bytes",
                             max_budget)};
    }
    materialized_budget -= bytes;
    return {};
  };
  if (uint64_t{ref} > data_.size() / 16u) {
    return Err{fmt::format("TSDB series ref {} out of bounds (file size {})",
                           ref, data_.size())};
  }
  auto offset = uint64_t{ref} * 16u;
  TRY(auto payload,
      read_uvarint_framed_section(data_, offset, verify, "series"));
  auto cursor = TsdbCursor{payload};
  TRY(auto fingerprint, cursor.read_be64());
  TRY(auto label_count_u64, cursor.read_uvarint64());
  if (label_count_u64 > cursor.remaining() / 2) {
    return Err{fmt::format("TSDB series declares {} labels in {} remaining "
                           "bytes",
                           label_count_u64, cursor.remaining())};
  }
  auto label_count = detail::narrow<size_t>(label_count_u64);
  TRY(charge(sizeof(TsdbSeries) + default_tenant.size()));
  auto series = TsdbSeries{
    .fingerprint = fingerprint,
    .tenant = std::string{default_tenant},
    .labels = {},
    .chunks = {},
  };
  if (decode_labels) {
    auto label_struct_bytes = checked_mul(label_count, sizeof(Label));
    if (not label_struct_bytes) {
      return Err{fmt::format("TSDB query exceeded maximum materialized memory "
                             "budget of {} bytes",
                             max_budget)};
    }
    TRY(charge(*label_struct_bytes));
    series.labels.reserve(label_count);
  }
  for (auto i = size_t{0}; i < label_count; ++i) {
    TRY(auto name_idx, cursor.read_uvarint64());
    TRY(auto val_idx, cursor.read_uvarint64());
    if (name_idx >= symbols_.size() or val_idx >= symbols_.size()) {
      return Err{fmt::format("TSDB series symbol index out of range ({}, {}, "
                             "table size {})",
                             name_idx, val_idx, symbols_.size())};
    }
    auto const& name = symbols_[detail::narrow<size_t>(name_idx)];
    auto const& val = symbols_[detail::narrow<size_t>(val_idx)];
    if (name == tsdb_tenant_label) {
      if (not is_safe_path_component(val, /*allow_empty=*/true)) {
        return Err{fmt::format("unsafe tenant `{}` in TSDB series", val)};
      }
      TRY(charge(val.size()));
      series.tenant = val;
      continue;
    }
    if (not decode_labels) {
      continue;
    }
    auto pair_bytes = checked_add(name.size(), val.size());
    if (not pair_bytes) {
      return Err{fmt::format("TSDB query exceeded maximum materialized memory "
                             "budget of {} bytes",
                             max_budget)};
    }
    TRY(charge(*pair_bytes));
    series.labels.push_back(Label{.name = name, .value = val});
  }
  if (not is_safe_path_component(series.tenant, /*allow_empty=*/true)) {
    return Err{fmt::format("unsafe tenant `{}` in TSDB series", series.tenant)};
  }
  std::ranges::stable_sort(series.labels, {}, &Label::name);
  TRY(auto num_chunks_u64, cursor.read_uvarint64());
  if (num_chunks_u64 == 0) {
    return series;
  }
  if (num_chunks_u64 > data_.size() / 8) {
    return Err{fmt::format("TSDB series declares absurd chunk count {}",
                           num_chunks_u64)};
  }
  auto num_chunks = detail::narrow<size_t>(num_chunks_u64);
  if (version_ == 2) {
    if (num_chunks > cursor.remaining() / 8) {
      return Err{fmt::format("TSDB v2 series declares {} chunks in {} "
                             "remaining bytes",
                             num_chunks, cursor.remaining())};
    }
    auto prev_max_t = int64_t{0};
    for (auto i = size_t{0}; i < num_chunks; ++i) {
      TRY(auto chunk, decode_chunk_meta(cursor, version_, prev_max_t, None{}));
      prev_max_t = chunk.max_time_ms;
      if (overlaps_range(chunk.min_time_ms, chunk.max_time_ms, min_time_ms,
                         max_time_ms)) {
        TRY(charge(sizeof(TsdbChunkRef)));
        series.chunks.push_back(chunk);
      } else if (max_time_ms and chunk.min_time_ms > *max_time_ms) {
        break;
      }
    }
    return series;
  }
  TRY(auto markers_len, cursor.read_be32());
  TRY(auto markers_slice, cursor.read_bytes(markers_len));
  auto chunks_slice = cursor.rest();
  auto has_time_filter = min_time_ms.has_value() or max_time_ms.has_value();
  if (not has_time_filter or markers_slice.empty()) {
    auto chunks_cursor = TsdbCursor{chunks_slice};
    if (num_chunks > chunks_cursor.remaining() / 8) {
      return Err{fmt::format("TSDB v{} series declares {} chunks in {} "
                             "remaining bytes",
                             version_, num_chunks, chunks_cursor.remaining())};
    }
    auto prev_max_t = int64_t{0};
    for (auto i = size_t{0}; i < num_chunks; ++i) {
      TRY(auto chunk,
          decode_chunk_meta(chunks_cursor, version_, prev_max_t, None{}));
      prev_max_t = chunk.max_time_ms;
      if (overlaps_range(chunk.min_time_ms, chunk.max_time_ms, min_time_ms,
                         max_time_ms)) {
        TRY(charge(sizeof(TsdbChunkRef)));
        series.chunks.push_back(chunk);
      } else if (max_time_ms and chunk.min_time_ms > *max_time_ms) {
        break;
      }
    }
    return series;
  }
  auto markers_cursor = TsdbCursor{markers_slice};
  TRY(auto num_markers_u64, markers_cursor.read_uvarint64());
  // Each page marker needs at least 12 bytes.
  if (num_markers_u64 > markers_cursor.remaining() / 12) {
    return Err{fmt::format("TSDB declares {} page markers in {} bytes",
                           num_markers_u64, markers_cursor.remaining())};
  }
  auto relevant_pages = std::vector<ChunkPageMarker>{};
  auto total_page_chunks = uint64_t{0};
  for (auto i = uint64_t{0}; i < num_markers_u64; ++i) {
    TRY(auto marker, decode_page_marker(markers_cursor));
    auto next_total = checked_add(total_page_chunks, marker.chunks_in_page);
    if (not next_total or *next_total > num_chunks_u64) {
      return Err{std::string{"TSDB page markers exceed series chunk count"}};
    }
    total_page_chunks = *next_total;
    if (overlaps_range(marker.min_time_ms, marker.max_time_ms, min_time_ms,
                       max_time_ms)) {
      relevant_pages.push_back(marker);
    } else if (max_time_ms and marker.min_time_ms > *max_time_ms) {
      break;
    }
  }
  for (auto const& page : relevant_pages) {
    if (page.offset > chunks_slice.size()) {
      return Err{fmt::format("TSDB chunk page offset {} exceeds chunks buffer "
                             "size {}",
                             page.offset, chunks_slice.size())};
    }
    auto page_cursor
      = TsdbCursor{chunks_slice.subspan(detail::narrow<size_t>(page.offset))};
    auto prev_max_t = int64_t{0};
    for (auto i = uint64_t{0}; i < page.chunks_in_page; ++i) {
      auto forced_min = i == 0 ? Option<int64_t>{page.min_time_ms} : None{};
      TRY(auto chunk,
          decode_chunk_meta(page_cursor, version_, prev_max_t, forced_min));
      prev_max_t = chunk.max_time_ms;
      if (overlaps_range(chunk.min_time_ms, chunk.max_time_ms, min_time_ms,
                         max_time_ms)) {
        TRY(charge(sizeof(TsdbChunkRef)));
        series.chunks.push_back(chunk);
      } else if (max_time_ms and chunk.min_time_ms > *max_time_ms) {
        break;
      }
    }
  }
  return series;
}

auto TsdbIndex::query(std::span<LabelMatcher const> matchers,
                      Option<int64_t> min_time_ms, Option<int64_t> max_time_ms,
                      std::string_view default_tenant, bool verify,
                      size_t max_materialized_bytes,
                      folly::CancellationToken const& token) const
  -> Result<std::vector<TsdbSeries>, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  if (toc_.from_ms != 0 or toc_.through_ms != 0) {
    if (not overlaps_range(toc_.from_ms, toc_.through_ms, min_time_ms,
                           max_time_ms)) {
      return std::vector<TsdbSeries>{};
    }
  }
  // Every valid series ref is 16-byte aligned within `data_`, bounding the
  // maximum number of distinct series refs in this index file.
  auto const max_unique_refs = data_.size() / 16u + 1u;
  auto const max_posting_scans
    = std::max<size_t>(max_materialized_bytes / sizeof(uint32_t), size_t{4096});
  auto posting_scans_remaining = max_posting_scans;
  auto has_tenant_postings
    = postings_table_.contains(std::string{tsdb_tenant_label});
  auto has_name_postings = postings_table_.contains(std::string{"__name__"});
  // Loki TSDB indexes often omit the synthetic `__name__="logs"` label from
  // postings while individual chunks still carry it in outer JSON metadata.
  // Defer `__name__` matchers to chunk-level evaluation whenever the index has
  // no `__name__` postings rather than falsely pruning every series.
  auto index_matchers = std::vector<LabelMatcher>{};
  index_matchers.reserve(matchers.size());
  for (auto const& matcher : matchers) {
    if (matcher.name == "__name__" and not has_name_postings) {
      continue;
    }
    index_matchers.push_back(matcher);
  }
  auto candidates = Option<std::vector<uint32_t>>{};
  auto excluded_set = std::unordered_set<uint32_t>{};
  auto excluded_offsets = std::unordered_set<uint64_t>{};
  for (auto const& matcher : index_matchers) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    if (matcher.name == tsdb_tenant_label and not has_tenant_postings) {
      if (not matcher.matches(default_tenant)) {
        return std::vector<TsdbSeries>{};
      }
      continue;
    }
    auto it = postings_table_.find(matcher.name);
    if (not matcher.matches_empty()) {
      if (it == postings_table_.end()) {
        return std::vector<TsdbSeries>{};
      }
      auto seen_offsets = std::unordered_set<uint64_t>{};
      auto matched_set = std::unordered_set<uint32_t>{};
      for (auto const& entry : it->second) {
        if (token.isCancellationRequested()) {
          return Err{std::string{"cancelled"}};
        }
        if (not matcher.matches(entry.value)) {
          continue;
        }
        if (not seen_offsets.insert(entry.offset).second) {
          continue;
        }
        TRY(auto list, read_posting_list(entry.offset, verify));
        if (list.size() > posting_scans_remaining) {
          return Err{fmt::format("TSDB query postings scan exceeded limit of "
                                 "{} entries",
                                 max_posting_scans)};
        }
        posting_scans_remaining -= list.size();
        for (auto ref : list) {
          matched_set.insert(ref);
          if (matched_set.size() > max_unique_refs) {
            return Err{fmt::format("TSDB postings union exceeds maximum "
                                   "distinct series count {}",
                                   max_unique_refs)};
          }
        }
      }
      if (matched_set.empty()) {
        return std::vector<TsdbSeries>{};
      }
      auto matched_refs
        = std::vector<uint32_t>{matched_set.begin(), matched_set.end()};
      std::ranges::sort(matched_refs);
      if (not candidates) {
        candidates = std::move(matched_refs);
      } else {
        candidates = intersect_sorted(*candidates, matched_refs);
        if (candidates->empty()) {
          return std::vector<TsdbSeries>{};
        }
      }
    } else if (it != postings_table_.end()) {
      for (auto const& entry : it->second) {
        if (token.isCancellationRequested()) {
          return Err{std::string{"cancelled"}};
        }
        if (matcher.matches(entry.value)) {
          continue;
        }
        if (not excluded_offsets.insert(entry.offset).second) {
          continue;
        }
        TRY(auto list, read_posting_list(entry.offset, verify));
        if (list.size() > posting_scans_remaining) {
          return Err{fmt::format("TSDB query postings scan exceeded limit of "
                                 "{} entries",
                                 max_posting_scans)};
        }
        posting_scans_remaining -= list.size();
        for (auto ref : list) {
          excluded_set.insert(ref);
          if (excluded_set.size() > max_unique_refs) {
            return Err{fmt::format("TSDB excluded postings exceed maximum "
                                   "distinct series count {}",
                                   max_unique_refs)};
          }
        }
      }
    }
  }
  if (not candidates) {
    TRY(candidates, all_postings(verify));
  }
  if (not excluded_set.empty()) {
    auto excluded
      = std::vector<uint32_t>{excluded_set.begin(), excluded_set.end()};
    std::ranges::sort(excluded);
    candidates = difference_sorted(*candidates, excluded);
  }
  auto materialized_budget = max_materialized_bytes;
  auto result = std::vector<TsdbSeries>{};
  for (auto ref : *candidates) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    TRY(auto series,
        decode_series_at(ref, min_time_ms, max_time_ms, default_tenant, verify,
                         materialized_budget, max_materialized_bytes,
                         /*decode_labels=*/true));
    if (not matches_series(index_matchers, series.tenant, series.labels)) {
      continue;
    }
    std::erase_if(series.labels, [](Label const& lbl) {
      return lbl.name == "__name__" and lbl.value == "logs";
    });
    if (not series.chunks.empty()) {
      result.push_back(std::move(series));
    }
  }
  return result;
}

auto TsdbIndex::inventory_series(std::string_view default_tenant, bool verify,
                                 size_t max_materialized_bytes,
                                 folly::CancellationToken const& token) const
  -> Result<std::vector<TsdbInventorySeries>, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  TRY(auto refs, all_postings(verify));
  auto materialized_budget = max_materialized_bytes;
  auto inv_vec_bytes = checked_mul(refs.size(), sizeof(TsdbInventorySeries));
  if (not inv_vec_bytes or *inv_vec_bytes > materialized_budget) {
    return Err{fmt::format("TSDB inventory ({} series) exceeds maximum "
                           "materialized memory budget of {} bytes",
                           refs.size(), max_materialized_bytes)};
  }
  materialized_budget -= *inv_vec_bytes;
  auto result = std::vector<TsdbInventorySeries>{};
  result.reserve(refs.size());
  for (auto ref : refs) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    TRY(auto series,
        decode_series_at(ref, None{}, None{}, default_tenant, verify,
                         materialized_budget, max_materialized_bytes,
                         /*decode_labels=*/false));
    result.push_back(TsdbInventorySeries{
      .tenant = std::move(series.tenant),
      .fingerprint = series.fingerprint,
      .chunks = std::move(series.chunks),
    });
  }
  return result;
}

auto TsdbIndex::inventory(std::string_view default_tenant, bool verify,
                          folly::CancellationToken const& token) const
  -> Result<std::vector<TsdbTenantStats>, std::string> {
  TRY(auto list, inventory_series(default_tenant, verify, 256_Mi, token));
  struct TenantAcc {
    TsdbTenantStats stats;
    std::set<uint64_t> seen_series;
    std::set<std::tuple<uint64_t, int64_t, int64_t, uint32_t>> seen_chunks;
  };
  auto by_tenant = std::map<std::string, TenantAcc>{};
  for (auto const& s : list) {
    auto& acc = by_tenant[s.tenant];
    if (acc.stats.tenant.empty()) {
      acc.stats.tenant = s.tenant;
    }
    if (acc.seen_series.insert(s.fingerprint).second) {
      acc.stats.series_count += 1;
    }
    for (auto const& chunk : s.chunks) {
      auto key = std::tuple{s.fingerprint, chunk.min_time_ms, chunk.max_time_ms,
                            chunk.checksum};
      if (not acc.seen_chunks.insert(key).second) {
        continue;
      }
      acc.stats.chunk_count += 1;
      acc.stats.entry_count += chunk.entries;
      acc.stats.uncompressed_bytes += uint64_t{chunk.kb} * 1024u;
      if (not acc.stats.min_time_ms
          or chunk.min_time_ms < *acc.stats.min_time_ms) {
        acc.stats.min_time_ms = chunk.min_time_ms;
      }
      if (not acc.stats.max_time_ms
          or chunk.max_time_ms > *acc.stats.max_time_ms) {
        acc.stats.max_time_ms = chunk.max_time_ms;
      }
    }
  }
  auto result = std::vector<TsdbTenantStats>{};
  result.reserve(by_tenant.size());
  for (auto& [_, acc] : by_tenant) {
    result.push_back(std::move(acc.stats));
  }
  return result;
}

} // namespace tenzir::plugins::loki
