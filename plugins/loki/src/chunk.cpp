//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/chunk.hpp"

#include <tenzir/checked_math.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/base64.hpp>
#include <tenzir/detail/narrow.hpp>

#include <arrow/util/compression.h>
#include <fmt/format.h>
#include <folly/hash/Checksum.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstring>
#include <limits>
#include <simdjson.h>
#include <utility>

namespace tenzir::plugins::loki {

namespace {

constexpr auto snappy_stream_id_type = uint8_t{0xff};
constexpr auto snappy_compressed_type = uint8_t{0x00};
constexpr auto snappy_uncompressed_type = uint8_t{0x01};
constexpr auto snappy_padding_type = uint8_t{0xfe};
constexpr auto snappy_skippable_min = uint8_t{0x80};
constexpr auto snappy_skippable_max = uint8_t{0xfd};
constexpr auto snappy_stream_id_payload = std::string_view{"sNaPpY"};
constexpr auto max_snappy_chunk_uncompressed_bytes = size_t{65536};
constexpr auto decompress_scratch_bytes = size_t{64_Ki};
constexpr auto max_decompress_scratch_bytes = size_t{1_Mi};
constexpr auto max_varint64_bytes = size_t{10};
constexpr auto max_varint32_bytes = size_t{5};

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

auto read_le24(std::span<std::byte const> bytes) noexcept -> uint32_t {
  TENZIR_ASSERT(bytes.size() >= 3);
  return uint32_t{to_u8(bytes[0])} | (uint32_t{to_u8(bytes[1])} << 8)
         | (uint32_t{to_u8(bytes[2])} << 16);
}

auto read_le32(std::span<std::byte const> bytes) noexcept -> uint32_t {
  TENZIR_ASSERT(bytes.size() >= 4);
  return uint32_t{to_u8(bytes[0])} | (uint32_t{to_u8(bytes[1])} << 8)
         | (uint32_t{to_u8(bytes[2])} << 16)
         | (uint32_t{to_u8(bytes[3])} << 24);
}

class ByteCursor {
public:
  explicit ByteCursor(std::span<std::byte const> bytes) : bytes_{bytes} {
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
      return Err{fmt::format("unexpected end of buffer: need {} bytes, have {}",
                             count, remaining())};
    }
    auto slice = bytes_.subspan(pos_, count);
    pos_ += count;
    return slice;
  }

  auto read_uvarint64() -> Result<uint64_t, std::string> {
    auto value = uint64_t{0};
    auto shift = unsigned{0};
    for (auto i = size_t{0}; i < max_varint64_bytes; ++i) {
      if (pos_ >= bytes_.size()) {
        return Err{std::string{"truncated unsigned varint"}};
      }
      auto byte = to_u8(bytes_[pos_++]);
      if (i == max_varint64_bytes - 1 and byte > 1) {
        return Err{std::string{"unsigned varint overflows 64 bits"}};
      }
      if (byte < 0x80) {
        value |= uint64_t{byte} << shift;
        return value;
      }
      value |= uint64_t{byte & 0x7fu} << shift;
      shift += 7;
    }
    return Err{std::string{"unsigned varint exceeds 10 bytes"}};
  }

  auto read_varint64() -> Result<int64_t, std::string> {
    TRY(auto ux, read_uvarint64());
    auto value = static_cast<int64_t>(ux >> 1);
    if ((ux & 1u) != 0) {
      value = ~value;
    }
    return value;
  }

  auto read_string(size_t count) -> Result<std::string, std::string> {
    TRY(auto slice, read_bytes(count));
    return std::string{reinterpret_cast<char const*>(slice.data()),
                       slice.size()};
  }

private:
  std::span<std::byte const> bytes_;
  size_t pos_ = 0;
};

auto read_snappy_uncompressed_length(std::span<std::byte const> compressed)
  -> Result<uint32_t, std::string> {
  auto value = uint32_t{0};
  auto shift = unsigned{0};
  for (auto i = size_t{0}; i < max_varint32_bytes; ++i) {
    if (i >= compressed.size()) {
      return Err{std::string{"truncated Snappy uncompressed length varint"}};
    }
    auto byte = to_u8(compressed[i]);
    if (i == max_varint32_bytes - 1 and byte > 0x0fu) {
      return Err{std::string{"Snappy uncompressed length overflows 32 bits"}};
    }
    if (byte < 0x80u) {
      value |= uint32_t{byte} << shift;
      return value;
    }
    value |= uint32_t{byte & 0x7fu} << shift;
    shift += 7;
  }
  return Err{std::string{"Snappy uncompressed length exceeds 5 bytes"}};
}

auto make_arrow_codec(Codec codec)
  -> Result<std::unique_ptr<arrow::util::Codec>, std::string> {
  auto make_gzip = [](arrow::util::GZipFormat format)
    -> Result<std::unique_ptr<arrow::util::Codec>, std::string> {
    auto opts = arrow::util::GZipCodecOptions{};
    opts.gzip_format = format;
    auto created = arrow::util::Codec::Create(arrow::Compression::GZIP, opts);
    if (not created.ok()) {
      return Err{fmt::format("failed to create gzip/flate codec: {}",
                             created.status().ToString())};
    }
    return std::move(*created);
  };
  switch (codec) {
    case Codec::gzip:
      return make_gzip(arrow::util::GZipFormat::GZIP);
    case Codec::flate:
      return make_gzip(arrow::util::GZipFormat::DEFLATE);
    case Codec::lz4_64k:
    case Codec::lz4_256k:
    case Codec::lz4_1m:
    case Codec::lz4_4m: {
      auto created = arrow::util::Codec::Create(arrow::Compression::LZ4_FRAME);
      if (not created.ok()) {
        return Err{fmt::format("failed to create lz4 frame codec: {}",
                               created.status().ToString())};
      }
      return std::move(*created);
    }
    case Codec::zstd: {
      auto created = arrow::util::Codec::Create(arrow::Compression::ZSTD);
      if (not created.ok()) {
        return Err{fmt::format("failed to create zstd codec: {}",
                               created.status().ToString())};
      }
      return std::move(*created);
    }
    case Codec::none:
    case Codec::snappy:
      TENZIR_UNREACHABLE();
  }
  TENZIR_UNREACHABLE();
}

auto decompress_arrow_stream(std::span<std::byte const> input, Codec codec,
                             size_t max_output_bytes)
  -> Result<std::vector<std::byte>, std::string> {
  if (input.empty()) {
    return Err{fmt::format("empty {} compressed stream", to_string(codec))};
  }
  TRY(auto arrow_codec, make_arrow_codec(codec));
  auto decompressor_res = arrow_codec->MakeDecompressor();
  if (not decompressor_res.ok()) {
    return Err{fmt::format("failed to create {} decompressor: {}",
                           to_string(codec),
                           decompressor_res.status().ToString())};
  }
  auto decompressor = std::move(*decompressor_res);
  auto output = std::vector<std::byte>{};
  auto scratch = std::vector<uint8_t>(decompress_scratch_bytes);
  auto in_pos = size_t{0};
  auto need_more_output = false;
  while (in_pos < input.size() or need_more_output) {
    auto in_remaining = input.size() - in_pos;
    auto const* in_ptr
      = in_remaining > 0
          ? reinterpret_cast<uint8_t const*>(input.data() + in_pos)
          : nullptr;
    auto result
      = decompressor->Decompress(detail::narrow<int64_t>(in_remaining), in_ptr,
                                 detail::narrow<int64_t>(scratch.size()),
                                 scratch.data());
    if (not result.ok()) {
      return Err{fmt::format("{} decompression failed: {}", to_string(codec),
                             result.status().ToString())};
    }
    if (result->bytes_written > 0) {
      auto written = detail::narrow<size_t>(result->bytes_written);
      if (written > max_output_bytes - output.size()) {
        return Err{fmt::format("{} decompressed payload exceeds maximum size "
                               "of {} bytes",
                               to_string(codec), max_output_bytes)};
      }
      auto old_size = output.size();
      output.resize(old_size + written);
      std::memcpy(output.data() + old_size, scratch.data(), written);
    }
    in_pos += detail::narrow<size_t>(result->bytes_read);
    need_more_output = result->need_more_output;
    if (need_more_output) {
      if (result->bytes_written == 0) {
        if (scratch.size() >= max_decompress_scratch_bytes) {
          return Err{
            fmt::format("{} decompressor required an oversized output buffer",
                        to_string(codec))};
        }
        scratch.resize(
          std::min(scratch.size() * 2, max_decompress_scratch_bytes));
      }
      continue;
    }
    if (decompressor->IsFinished()) {
      if (in_pos == input.size()) {
        break;
      }
      auto status = decompressor->Reset();
      if (not status.ok()) {
        return Err{fmt::format("failed to reset {} decompressor: {}",
                               to_string(codec), status.ToString())};
      }
      continue;
    }
    if (result->bytes_read == 0 and result->bytes_written == 0) {
      return Err{
        fmt::format("{} decompression made no progress", to_string(codec))};
    }
  }
  if (not decompressor->IsFinished()) {
    return Err{fmt::format("truncated {} compressed stream", to_string(codec))};
  }
  return output;
}

auto decompress_payload(std::span<std::byte const> input, Codec codec,
                        bool verify, size_t max_output_bytes)
  -> Result<std::vector<std::byte>, std::string> {
  if (codec == Codec::none) {
    if (input.size() > max_output_bytes) {
      return Err{fmt::format("uncompressed payload size {} exceeds maximum {}",
                             input.size(), max_output_bytes)};
    }
    return std::vector<std::byte>{input.begin(), input.end()};
  }
  if (codec == Codec::snappy) {
    return decode_snappy_framed(input, verify, max_output_bytes);
  }
  return decompress_arrow_stream(input, codec, max_output_bytes);
}

auto parse_hex_u64(std::string_view text, std::string_view field_name)
  -> Result<uint64_t, std::string> {
  if (text.empty()) {
    return Err{fmt::format("empty {} in Loki chunk key", field_name)};
  }
  if (text.front() == '+' or text.front() == '-') {
    return Err{
      fmt::format("invalid {} `{}` in Loki chunk key", field_name, text)};
  }
  auto value = uint64_t{0};
  auto const* begin = text.data();
  auto const* end = begin + text.size();
  auto [ptr, ec] = std::from_chars(begin, end, value, 16);
  if (ec != std::errc{} or ptr != end) {
    return Err{
      fmt::format("invalid {} `{}` in Loki chunk key", field_name, text)};
  }
  return value;
}

auto parse_hex_u32(std::string_view text, std::string_view field_name)
  -> Result<uint32_t, std::string> {
  TRY(auto wide, parse_hex_u64(text, field_name));
  if (wide > std::numeric_limits<uint32_t>::max()) {
    return Err{fmt::format("{} `{}` overflows uint32 in Loki chunk key",
                           field_name, text)};
  }
  return static_cast<uint32_t>(wide);
}

auto parse_hex_i64(std::string_view text, std::string_view field_name)
  -> Result<int64_t, std::string> {
  if (text.empty()) {
    return Err{fmt::format("empty {} in Loki chunk key", field_name)};
  }
  if (text.front() == '+') {
    return Err{
      fmt::format("invalid {} `{}` in Loki chunk key", field_name, text)};
  }
  auto value = int64_t{0};
  auto const* begin = text.data();
  auto const* end = begin + text.size();
  auto [ptr, ec] = std::from_chars(begin, end, value, 16);
  if (ec != std::errc{} or ptr != end) {
    return Err{
      fmt::format("invalid {} `{}` in Loki chunk key", field_name, text)};
  }
  return value;
}

auto parse_range_and_crc(std::string_view text, char sep)
  -> Result<std::tuple<int64_t, int64_t, uint32_t>, std::string> {
  auto p1 = text.find(sep);
  if (p1 == std::string_view::npos) {
    return Err{std::string{"missing time range separator"}};
  }
  auto p2 = text.find(sep, p1 + 1);
  if (p2 == std::string_view::npos) {
    return Err{std::string{"missing checksum separator"}};
  }
  if (text.find(sep, p2 + 1) != std::string_view::npos) {
    return Err{std::string{"too many separators in chunk range"}};
  }
  TRY(auto from_ms, parse_hex_i64(text.substr(0, p1), "from"));
  TRY(auto through_ms,
      parse_hex_i64(text.substr(p1 + 1, p2 - p1 - 1), "through"));
  TRY(auto checksum, parse_hex_u32(text.substr(p2 + 1), "checksum"));
  return std::tuple{from_ms, through_ms, checksum};
}

auto parse_chunk_key_plain(std::string_view key)
  -> Result<ChunkKey, std::string> {
  auto first_slash = key.find('/');
  if (first_slash == std::string_view::npos) {
    return Err{fmt::format("invalid Loki chunk key `{}`: missing `/`", key)};
  }
  auto tenant = key.substr(0, first_slash);
  if (not is_safe_path_component(tenant, /*allow_empty=*/true)) {
    return Err{fmt::format("unsafe tenant `{}` in Loki chunk key", tenant)};
  }
  auto rest = key.substr(first_slash + 1);
  auto second_slash = rest.find('/');
  if (second_slash != std::string_view::npos) {
    // v12+/v13 layout: `<tenant>/<fp>/<tail>`.
    if (rest.find('/', second_slash + 1) != std::string_view::npos) {
      return Err{fmt::format("invalid Loki chunk key `{}`: too many `/` "
                             "separators",
                             key)};
    }
    auto fp_str = rest.substr(0, second_slash);
    auto tail = rest.substr(second_slash + 1);
    TRY(auto fingerprint, parse_hex_u64(fp_str, "fingerprint"));
    if (tail.find(':') != std::string_view::npos) {
      TRY(auto parts, parse_range_and_crc(tail, ':'));
      return ChunkKey{
        .tenant = std::string{tenant},
        .fingerprint = fingerprint,
        .from_ms = std::get<0>(parts),
        .through_ms = std::get<1>(parts),
        .checksum = std::get<2>(parts),
      };
    }
    // Azure default delimiter (`-`) for `<from>-<through>-<crc>`.
    if (tail.find('-') != std::string_view::npos) {
      if (auto parts = parse_range_and_crc(tail, '-'); parts.is_ok()) {
        return ChunkKey{
          .tenant = std::string{tenant},
          .fingerprint = fingerprint,
          .from_ms = std::get<0>(parts.unwrap()),
          .through_ms = std::get<1>(parts.unwrap()),
          .checksum = std::get<2>(parts.unwrap()),
        };
      }
    }
    // Loki filesystem `FSEncoder`: base64-encoded `<from>:<through>:<crc>`.
    if (not tail.empty() and tail.size() % 4 == 0) {
      if (auto decoded = detail::base64::try_decode(tail)) {
        if (auto parts = parse_range_and_crc(*decoded, ':'); parts.is_ok()) {
          return ChunkKey{
            .tenant = std::string{tenant},
            .fingerprint = fingerprint,
            .from_ms = std::get<0>(parts.unwrap()),
            .through_ms = std::get<1>(parts.unwrap()),
            .checksum = std::get<2>(parts.unwrap()),
          };
        }
      }
    }
    return Err{fmt::format("invalid Loki chunk key tail `{}`", tail)};
  }
  // Pre-v12 layout: `<tenant>/<fp>:<from>:<through>:<checksum>` (or `-`).
  for (auto sep : {':', '-'}) {
    auto first_sep = rest.find(sep);
    if (first_sep == std::string_view::npos) {
      continue;
    }
    auto fp = parse_hex_u64(rest.substr(0, first_sep), "fingerprint");
    if (not fp) {
      continue;
    }
    auto parts = parse_range_and_crc(rest.substr(first_sep + 1), sep);
    if (parts) {
      return ChunkKey{
        .tenant = std::string{tenant},
        .fingerprint = fp.unwrap(),
        .from_ms = std::get<0>(parts.unwrap()),
        .through_ms = std::get<1>(parts.unwrap()),
        .checksum = std::get<2>(parts.unwrap()),
      };
    }
  }
  return Err{fmt::format("invalid Loki chunk key `{}`", key)};
}

auto parse_json_model_time_ms(simdjson::dom::element elem,
                              std::string_view field_name)
  -> Result<int64_t, std::string> {
  auto ms = int64_t{0};
  if (elem.is_int64()) {
    auto secs = int64_t{0};
    if (elem.get_int64().get(secs) != simdjson::SUCCESS) {
      return Err{
        fmt::format("invalid integer `{}` in Loki chunk metadata", field_name)};
    }
    auto scaled = checked_mul(secs, int64_t{1000});
    if (not scaled) {
      return Err{
        fmt::format("`{}` timestamp overflows milliseconds", field_name)};
    }
    ms = *scaled;
  } else if (elem.is_uint64()) {
    auto secs = uint64_t{0};
    if (elem.get_uint64().get(secs) != simdjson::SUCCESS) {
      return Err{fmt::format("invalid unsigned integer `{}` in Loki chunk "
                             "metadata",
                             field_name)};
    }
    if (secs
        > static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 1000)) {
      return Err{
        fmt::format("`{}` timestamp overflows milliseconds", field_name)};
    }
    ms = static_cast<int64_t>(secs) * 1000;
  } else if (elem.is_double()) {
    auto secs = double{0.0};
    if (elem.get_double().get(secs) != simdjson::SUCCESS
        or not std::isfinite(secs)) {
      return Err{fmt::format("invalid floating-point `{}` in Loki chunk "
                             "metadata",
                             field_name)};
    }
    constexpr auto max_seconds = 9.2e9;
    if (secs < -max_seconds or secs > max_seconds) {
      return Err{fmt::format("`{}` timestamp out of representable time range",
                             field_name)};
    }
    ms = static_cast<int64_t>(std::llround(secs * 1000.0));
  } else {
    return Err{
      fmt::format("expected numeric `{}` in Loki chunk metadata", field_name)};
  }
  if (not ms_to_time(ms)) {
    return Err{fmt::format("`{}` timestamp out of representable time range",
                           field_name)};
  }
  return ms;
}

auto parse_metadata_json(std::span<std::byte const> json_bytes)
  -> Result<ChunkHeader, std::string> {
  auto padded = simdjson::padded_string{
    reinterpret_cast<char const*>(json_bytes.data()), json_bytes.size()};
  auto parser = simdjson::dom::parser{};
  auto doc = simdjson::dom::element{};
  if (auto err = parser.parse(padded).get(doc); err != simdjson::SUCCESS) {
    return Err{fmt::format("failed to parse Loki chunk metadata JSON: {}",
                           simdjson::error_message(err))};
  }
  auto obj = simdjson::dom::object{};
  if (doc.get_object().get(obj) != simdjson::SUCCESS) {
    return Err{std::string{"Loki chunk metadata JSON must be an object"}};
  }
  auto header = ChunkHeader{};
  auto has_fingerprint = false;
  auto has_from = false;
  auto has_through = false;
  auto has_encoding = false;
  for (auto [key, val] : obj) {
    if (key == "userID") {
      if (val.is_null()) {
        continue;
      }
      auto s = std::string_view{};
      if (val.get_string().get(s) != simdjson::SUCCESS) {
        return Err{std::string{"`userID` in Loki chunk metadata must be a "
                               "string"}};
      }
      header.tenant = std::string{s};
    } else if (key == "fingerprint") {
      auto fp = uint64_t{0};
      if (val.get_uint64().get(fp) != simdjson::SUCCESS) {
        return Err{std::string{"`fingerprint` in Loki chunk metadata must be "
                               "an unsigned 64-bit integer"}};
      }
      header.fingerprint = fp;
      has_fingerprint = true;
    } else if (key == "from") {
      TRY(header.from_ms, parse_json_model_time_ms(val, "from"));
      has_from = true;
    } else if (key == "through") {
      TRY(header.through_ms, parse_json_model_time_ms(val, "through"));
      has_through = true;
    } else if (key == "ingestedAt") {
      if (not val.is_null()) {
        TRY(auto ingested_ms, parse_json_model_time_ms(val, "ingestedAt"));
        header.ingested_at_ms = ingested_ms;
      }
    } else if (key == "encoding") {
      auto enc = uint64_t{0};
      if (val.get_uint64().get(enc) != simdjson::SUCCESS
          or enc > std::numeric_limits<uint8_t>::max()) {
        return Err{std::string{"`encoding` in Loki chunk metadata must be an "
                               "unsigned byte"}};
      }
      header.outer_encoding = static_cast<uint8_t>(enc);
      has_encoding = true;
    } else if (key == "metric") {
      if (val.is_null()) {
        continue;
      }
      auto metric_obj = simdjson::dom::object{};
      if (val.get_object().get(metric_obj) != simdjson::SUCCESS) {
        return Err{std::string{"`metric` in Loki chunk metadata must be an "
                               "object"}};
      }
      for (auto [label_name, label_val] : metric_obj) {
        auto label_str = std::string_view{};
        if (label_val.get_string().get(label_str) != simdjson::SUCCESS) {
          return Err{fmt::format("label `{}` in Loki chunk metadata must have "
                                 "a string value",
                                 label_name)};
        }
        auto label = Label{
          .name = std::string{label_name},
          .value = std::string{label_str},
        };
        header.all_labels.push_back(label);
        // Exclude internal Cortex/Loki bookkeeping labels (`__loki_tenant__`
        // and synthetic `__name__="logs"`) from the emitted `labels` schema,
        // while retaining them in `all_labels` for LogQL selector and
        // delete-request matching.
        if (label_name == "__loki_tenant__"
            or (label_name == "__name__" and label_str == "logs")) {
          continue;
        }
        header.labels.push_back(std::move(label));
      }
    }
  }
  if (not has_fingerprint) {
    return Err{std::string{"missing `fingerprint` in Loki chunk metadata"}};
  }
  if (not has_from) {
    return Err{std::string{"missing `from` in Loki chunk metadata"}};
  }
  if (not has_through) {
    return Err{std::string{"missing `through` in Loki chunk metadata"}};
  }
  if (not has_encoding) {
    return Err{std::string{"missing `encoding` in Loki chunk metadata"}};
  }
  if (header.outer_encoding != outer_encoding_gzip_log_chunk
      and header.outer_encoding != outer_encoding_log_chunk) {
    return Err{fmt::format("unsupported Loki outer chunk encoding {} "
                           "(expected {} or {})",
                           header.outer_encoding, outer_encoding_gzip_log_chunk,
                           outer_encoding_log_chunk)};
  }
  std::ranges::stable_sort(header.labels, {}, &Label::name);
  std::ranges::stable_sort(header.all_labels, {}, &Label::name);
  return header;
}

auto decode_v4_symbol_table(std::span<std::byte const> sm_section, Codec codec,
                            DecodeOptions const& options)
  -> Result<std::vector<std::string>, std::string> {
  auto cursor = ByteCursor{sm_section};
  TRY(auto num_labels_u64, cursor.read_uvarint64());
  auto rest = cursor.rest();
  // Go's Snappy and Zstd encoders emit 0 bytes when closed with an empty input
  // buffer (zero structured-metadata symbols). Accept an empty compressed tail
  // only when `num_labels == 0`.
  if (num_labels_u64 == 0 and rest.empty()) {
    return std::vector<std::string>{};
  }
  TRY(auto decompressed,
      decompress_payload(rest, codec, options.verify,
                         options.max_structured_metadata_bytes));
  if (num_labels_u64 > decompressed.size()) {
    return Err{fmt::format("v4 structured metadata declares {} labels in {} "
                           "decompressed bytes",
                           num_labels_u64, decompressed.size())};
  }
  auto num_labels = detail::narrow<size_t>(num_labels_u64);
  auto sym_vec_bytes = checked_mul(num_labels, sizeof(std::string));
  if (not sym_vec_bytes
      or *sym_vec_bytes > options.max_structured_metadata_bytes) {
    return Err{fmt::format("v4 structured metadata symbol table ({} symbols) "
                           "exceeds maximum budget of {} bytes",
                           num_labels, options.max_structured_metadata_bytes)};
  }
  auto labels = std::vector<std::string>{};
  labels.reserve(num_labels);
  auto sym_cursor = ByteCursor{decompressed};
  for (auto i = size_t{0}; i < num_labels; ++i) {
    TRY(auto len_u64, sym_cursor.read_uvarint64());
    if (len_u64 > sym_cursor.remaining()) {
      return Err{fmt::format("v4 structured metadata label {} length {} "
                             "exceeds remaining {} bytes",
                             i, len_u64, sym_cursor.remaining())};
    }
    TRY(auto label, sym_cursor.read_string(detail::narrow<size_t>(len_u64)));
    labels.push_back(std::move(label));
  }
  if (not sym_cursor.empty()) {
    return Err{fmt::format("trailing {} unconsumed bytes in v4 structured "
                           "metadata symbol table",
                           sym_cursor.remaining())};
  }
  return labels;
}

auto decode_block_entries(std::span<std::byte const> block_bytes,
                          uint8_t version, Codec codec,
                          std::vector<std::string> const& symbols,
                          DecodeOptions const& options,
                          size_t& decoded_bytes_budget,
                          std::vector<ChunkEntry>& out_entries)
  -> Result<void, std::string> {
  auto block_limit = std::min(options.max_block_bytes, decoded_bytes_budget);
  TRY(auto decompressed,
      decompress_payload(block_bytes, codec, options.verify, block_limit));
  decoded_bytes_budget -= decompressed.size();
  auto cursor = ByteCursor{decompressed};
  auto entry_iter = size_t{0};
  while (not cursor.empty()) {
    if ((entry_iter++ & 0xffu) == 0
        and options.cancel_token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    if (out_entries.size() >= options.max_total_entries) {
      return Err{fmt::format("Loki chunk exceeds maximum entry limit of {}",
                             options.max_total_entries)};
    }
    TRY(auto ts_ns, cursor.read_varint64());
    TRY(auto line_len_u64, cursor.read_uvarint64());
    if (line_len_u64 > cursor.remaining()) {
      return Err{fmt::format("entry line length {} exceeds remaining {} bytes",
                             line_len_u64, cursor.remaining())};
    }
    auto line_len = detail::narrow<size_t>(line_len_u64);
    auto entry_overhead = checked_add(sizeof(ChunkEntry), line_len);
    if (not entry_overhead or *entry_overhead > decoded_bytes_budget) {
      return Err{fmt::format("Loki chunk decoded size exceeds maximum budget "
                             "of {} bytes",
                             options.max_total_decoded_bytes)};
    }
    decoded_bytes_budget -= *entry_overhead;
    TRY(auto line, cursor.read_string(line_len));
    auto entry = ChunkEntry{
      .timestamp_ns = ts_ns,
      .line = std::move(line),
      .structured_metadata = {},
    };
    if (version >= 4) {
      TRY(auto section_len_u64, cursor.read_uvarint64());
      if (section_len_u64 > cursor.remaining()) {
        return Err{fmt::format("v4 structured metadata section length {} "
                               "exceeds remaining {} bytes",
                               section_len_u64, cursor.remaining())};
      }
      TRY(auto section_slice,
          cursor.read_bytes(detail::narrow<size_t>(section_len_u64)));
      auto sym_cursor = ByteCursor{section_slice};
      TRY(auto num_pairs_u64, sym_cursor.read_uvarint64());
      if (num_pairs_u64 > sym_cursor.remaining() / 2) {
        return Err{fmt::format("v4 entry declares {} structured metadata pairs "
                               "in {} remaining bytes",
                               num_pairs_u64, sym_cursor.remaining())};
      }
      auto num_pairs = detail::narrow<size_t>(num_pairs_u64);
      // Charge per-Label struct overhead before reserving vector storage so
      // high-cardinality empty-string pairs cannot amplify heap allocation.
      auto struct_bytes = checked_mul(num_pairs, sizeof(Label));
      if (not struct_bytes or *struct_bytes > decoded_bytes_budget) {
        return Err{fmt::format("Loki chunk decoded size exceeds maximum "
                               "budget of {} bytes",
                               options.max_total_decoded_bytes)};
      }
      decoded_bytes_budget -= *struct_bytes;
      entry.structured_metadata.reserve(num_pairs);
      for (auto i = size_t{0}; i < num_pairs; ++i) {
        TRY(auto name_idx, sym_cursor.read_uvarint64());
        TRY(auto val_idx, sym_cursor.read_uvarint64());
        if (name_idx >= symbols.size()) {
          return Err{fmt::format("v4 structured metadata name index {} out of "
                                 "range (table size {})",
                                 name_idx, symbols.size())};
        }
        if (val_idx >= symbols.size()) {
          return Err{fmt::format("v4 structured metadata value index {} out of "
                                 "range (table size {})",
                                 val_idx, symbols.size())};
        }
        auto const& k = symbols[detail::narrow<size_t>(name_idx)];
        auto const& v = symbols[detail::narrow<size_t>(val_idx)];
        auto pair_bytes = checked_add(k.size(), v.size());
        if (not pair_bytes or *pair_bytes > decoded_bytes_budget) {
          return Err{fmt::format("Loki chunk decoded size exceeds maximum "
                                 "budget of {} bytes",
                                 options.max_total_decoded_bytes)};
        }
        decoded_bytes_budget -= *pair_bytes;
        entry.structured_metadata.push_back(Label{.name = k, .value = v});
      }
      if (not sym_cursor.empty()) {
        return Err{fmt::format("trailing {} unconsumed bytes in v4 entry "
                               "structured metadata section",
                               sym_cursor.remaining())};
      }
    }
    out_entries.push_back(std::move(entry));
  }
  return {};
}

auto decode_outer_with_boundary(std::span<std::byte const> input,
                                size_t metadata_end, uint32_t data_len,
                                uint32_t full_crc, DecodeOptions const& options)
  -> Result<DecodedChunk, std::string> {
  auto metadata_stream = input.subspan(4, metadata_end - 4);
  TRY(auto metadata_json, decode_snappy_framed(metadata_stream, options.verify,
                                               options.max_metadata_bytes));
  TRY(auto header, parse_metadata_json(metadata_json));
  auto memchunk_bytes = input.subspan(metadata_end + 4, data_len);
  TRY(auto memchunk, decode_memchunk(memchunk_bytes, options));
  header.checksum = full_crc;
  header.version = memchunk.version;
  header.codec = memchunk.codec;
  return DecodedChunk{
    .header = std::move(header),
    .blocks = std::move(memchunk.blocks),
    .entries = std::move(memchunk.entries),
  };
}

} // namespace

auto to_string(Codec codec) -> std::string_view {
  switch (codec) {
    case Codec::none:
      return "none";
    case Codec::gzip:
      return "gzip";
    case Codec::lz4_64k:
      return "lz4-64k";
    case Codec::snappy:
      return "snappy";
    case Codec::lz4_256k:
      return "lz4-256k";
    case Codec::lz4_1m:
      return "lz4-1M";
    case Codec::lz4_4m:
      return "lz4";
    case Codec::flate:
      return "flate";
    case Codec::zstd:
      return "zstd";
  }
  TENZIR_UNREACHABLE();
}

auto codec_from_byte(uint8_t value) -> Option<Codec> {
  switch (value) {
    case 0:
      return Codec::none;
    case 1:
      return Codec::gzip;
    case 3:
      return Codec::lz4_64k;
    case 4:
      return Codec::snappy;
    case 5:
      return Codec::lz4_256k;
    case 6:
      return Codec::lz4_1m;
    case 7:
      return Codec::lz4_4m;
    case 8:
      return Codec::flate;
    case 9:
      return Codec::zstd;
    default:
      return None{};
  }
}

auto is_safe_path_component(std::string_view component,
                            bool allow_empty) noexcept -> bool {
  if (component.empty()) {
    return allow_empty;
  }
  if (component == "." or component == "..") {
    return false;
  }
  for (auto c : component) {
    if (c == '/' or c == '\\' or c == '\0') {
      return false;
    }
  }
  return true;
}

auto ms_to_time(int64_t ms) -> Option<time> {
  auto ns = checked_mul(ms, int64_t{1'000'000});
  if (not ns) {
    return None{};
  }
  return time{duration{*ns}};
}

auto parse_chunk_key(std::string_view key) -> Result<ChunkKey, std::string> {
  if (auto plain = parse_chunk_key_plain(key); plain.is_ok()) {
    return plain;
  }
  // Pre-v12 filesystem chunks base64-encode the full key without `/`.
  if (not key.empty() and key.find('/') == std::string_view::npos
      and key.size() % 4 == 0) {
    if (auto decoded = detail::base64::try_decode(key)) {
      if (auto parsed = parse_chunk_key_plain(*decoded); parsed.is_ok()) {
        return parsed;
      }
    }
  }
  return parse_chunk_key_plain(key);
}

auto format_chunk_key(ChunkKey const& key) -> std::string {
  return fmt::format("{}/{:x}/{:x}:{:x}:{:x}", key.tenant, key.fingerprint,
                     key.from_ms, key.through_ms, key.checksum);
}

auto format_chunk_key_base64_tail(ChunkKey const& key) -> std::string {
  auto tail
    = fmt::format("{:x}:{:x}:{:x}", key.from_ms, key.through_ms, key.checksum);
  return fmt::format("{}/{:x}/{}", key.tenant, key.fingerprint,
                     detail::base64::encode(tail));
}

auto format_chunk_key_azure(ChunkKey const& key) -> std::string {
  return fmt::format("{}/{:x}/{:x}-{:x}-{:x}", key.tenant, key.fingerprint,
                     key.from_ms, key.through_ms, key.checksum);
}

auto ChunkHeader::from_time() const -> Option<time> {
  return ms_to_time(from_ms);
}

auto ChunkHeader::through_time() const -> Option<time> {
  return ms_to_time(through_ms);
}

auto ChunkHeader::stream_hex() const -> std::string {
  return fmt::format("{:x}", fingerprint);
}

auto ChunkHeader::checksum_hex() const -> std::string {
  return fmt::format("{:x}", checksum);
}

auto ChunkHeader::chunk_key() const -> ChunkKey {
  return ChunkKey{
    .tenant = tenant,
    .fingerprint = fingerprint,
    .from_ms = from_ms,
    .through_ms = through_ms,
    .checksum = checksum,
  };
}

auto ChunkHeader::key_string() const -> std::string {
  return format_chunk_key(chunk_key());
}

auto verify_chunk_matches_key(ChunkHeader const& header, ChunkKey const& key)
  -> Result<void, std::string> {
  if (header.tenant != key.tenant) {
    return Err{fmt::format("Loki chunk metadata tenant `{}` does not match key "
                           "tenant `{}`",
                           header.tenant, key.tenant)};
  }
  if (header.fingerprint != key.fingerprint) {
    return Err{fmt::format("Loki chunk metadata fingerprint {:x} does not "
                           "match key {:x}",
                           header.fingerprint, key.fingerprint)};
  }
  if (header.from_ms != key.from_ms or header.through_ms != key.through_ms) {
    return Err{fmt::format("Loki chunk metadata bounds [{}, {}] do not match "
                           "key bounds [{}, {}]",
                           header.from_ms, header.through_ms, key.from_ms,
                           key.through_ms)};
  }
  if (header.checksum != key.checksum) {
    return Err{fmt::format("Loki chunk checksum {:08x} does not match key "
                           "{:08x}",
                           header.checksum, key.checksum)};
  }
  return {};
}

auto crc32c(std::span<std::byte const> data) -> uint32_t {
  if (data.empty()) {
    return 0;
  }
  return ~folly::crc32c(reinterpret_cast<uint8_t const*>(data.data()),
                        data.size(), ~uint32_t{0});
}

auto is_gzip(std::span<std::byte const> data) noexcept -> bool {
  return data.size() >= 2 and data[0] == std::byte{0x1f}
         and data[1] == std::byte{0x8b};
}

auto decompress_gzip(std::span<std::byte const> input, size_t max_output_bytes)
  -> Result<std::vector<std::byte>, std::string> {
  return decompress_arrow_stream(input, Codec::gzip, max_output_bytes);
}

auto decode_snappy_framed(std::span<std::byte const> input, bool verify,
                          size_t max_output_bytes)
  -> Result<std::vector<std::byte>, std::string> {
  if (input.size() < 4 + snappy_stream_id_payload.size()) {
    return Err{std::string{"Snappy framed stream is too short for stream "
                           "identifier"}};
  }
  auto pos = size_t{0};
  auto saw_stream_id = false;
  auto output = std::vector<std::byte>{};
  auto snappy_codec = std::unique_ptr<arrow::util::Codec>{};
  while (pos < input.size()) {
    if (input.size() - pos < 4) {
      return Err{std::string{"truncated Snappy frame chunk header"}};
    }
    auto chunk_type = to_u8(input[pos]);
    auto chunk_len = size_t{read_le24(input.subspan(pos + 1, 3))};
    pos += 4;
    if (chunk_len > input.size() - pos) {
      return Err{fmt::format("truncated Snappy frame chunk: declared {} bytes, "
                             "have {}",
                             chunk_len, input.size() - pos)};
    }
    auto payload = input.subspan(pos, chunk_len);
    pos += chunk_len;
    if (not saw_stream_id) {
      if (chunk_type != snappy_stream_id_type) {
        return Err{fmt::format("Snappy framed stream must begin with stream "
                               "identifier 0xff, got 0x{:02x}",
                               chunk_type)};
      }
      saw_stream_id = true;
    }
    if (chunk_type == snappy_stream_id_type) {
      auto id = std::string_view{reinterpret_cast<char const*>(payload.data()),
                                 payload.size()};
      if (id != snappy_stream_id_payload) {
        return Err{std::string{"invalid Snappy stream identifier payload"}};
      }
    } else if (chunk_type == snappy_compressed_type) {
      if (payload.size() < 4) {
        return Err{std::string{"Snappy compressed chunk shorter than 4-byte "
                               "checksum"}};
      }
      auto expected_masked = read_le32(payload.subspan(0, 4));
      auto compressed = payload.subspan(4);
      TRY(auto uncompressed_len_u32,
          read_snappy_uncompressed_length(compressed));
      auto uncompressed_len = size_t{uncompressed_len_u32};
      if (uncompressed_len > max_snappy_chunk_uncompressed_bytes) {
        return Err{fmt::format("Snappy compressed chunk uncompressed length {} "
                               "exceeds 65536-byte limit",
                               uncompressed_len)};
      }
      if (uncompressed_len > max_output_bytes - output.size()) {
        return Err{fmt::format("Snappy decompressed output exceeds maximum "
                               "size of {} bytes",
                               max_output_bytes)};
      }
      auto old_size = output.size();
      if (uncompressed_len == 0) {
        if (compressed.size() != 1 or compressed[0] != std::byte{0}) {
          return Err{std::string{"invalid empty raw Snappy block"}};
        }
      } else {
        if (not snappy_codec) {
          auto created = arrow::util::Codec::Create(arrow::Compression::SNAPPY);
          if (not created.ok()) {
            return Err{fmt::format("failed to create Snappy codec: {}",
                                   created.status().ToString())};
          }
          snappy_codec = std::move(*created);
        }
        output.resize(old_size + uncompressed_len);
        auto decompressed = snappy_codec->Decompress(
          detail::narrow<int64_t>(compressed.size()),
          reinterpret_cast<uint8_t const*>(compressed.data()),
          detail::narrow<int64_t>(uncompressed_len),
          reinterpret_cast<uint8_t*>(output.data() + old_size));
        if (not decompressed.ok()) {
          return Err{fmt::format("Snappy block decompression failed: {}",
                                 decompressed.status().ToString())};
        }
        if (*decompressed != detail::narrow<int64_t>(uncompressed_len)) {
          return Err{fmt::format("Snappy block decompressed length {} did not "
                                 "match header {}",
                                 *decompressed, uncompressed_len)};
        }
      }
      if (verify) {
        auto chunk_out = std::span<std::byte const>{output}.subspan(
          old_size, uncompressed_len);
        auto actual_masked = mask_snappy_crc32c(crc32c(chunk_out));
        if (actual_masked != expected_masked) {
          return Err{fmt::format("Snappy frame checksum mismatch: expected "
                                 "0x{:08x}, got 0x{:08x}",
                                 expected_masked, actual_masked)};
        }
      }
    } else if (chunk_type == snappy_uncompressed_type) {
      if (payload.size() < 4) {
        return Err{std::string{"Snappy uncompressed chunk shorter than 4-byte "
                               "checksum"}};
      }
      auto expected_masked = read_le32(payload.subspan(0, 4));
      auto uncompressed = payload.subspan(4);
      if (uncompressed.size() > max_snappy_chunk_uncompressed_bytes) {
        return Err{fmt::format("Snappy uncompressed chunk length {} exceeds "
                               "65536-byte limit",
                               uncompressed.size())};
      }
      if (uncompressed.size() > max_output_bytes - output.size()) {
        return Err{fmt::format("Snappy decompressed output exceeds maximum "
                               "size of {} bytes",
                               max_output_bytes)};
      }
      if (verify) {
        auto actual_masked = mask_snappy_crc32c(crc32c(uncompressed));
        if (actual_masked != expected_masked) {
          return Err{fmt::format("Snappy frame checksum mismatch: expected "
                                 "0x{:08x}, got 0x{:08x}",
                                 expected_masked, actual_masked)};
        }
      }
      output.insert(output.end(), uncompressed.begin(), uncompressed.end());
    } else if (chunk_type == snappy_padding_type
               or (chunk_type >= snappy_skippable_min
                   and chunk_type <= snappy_skippable_max)) {
      // Padding and reserved skippable chunks are ignored per the spec.
    } else {
      return Err{fmt::format("unsupported unskippable Snappy frame chunk type "
                             "0x{:02x}",
                             chunk_type)};
    }
  }
  return output;
}

auto decode_memchunk(std::span<std::byte const> input,
                     DecodeOptions const& options)
  -> Result<DecodedMemChunk, std::string> {
  if (input.size() < 5) {
    return Err{std::string{"Loki MemChunk is too short for header"}};
  }
  auto magic = read_be32(input.subspan(0, 4));
  if (magic != memchunk_magic) {
    return Err{fmt::format("invalid Loki MemChunk magic 0x{:08x} (expected "
                           "0x{:08x})",
                           magic, memchunk_magic)};
  }
  auto version = to_u8(input[4]);
  auto codec = Codec::gzip;
  auto header_size = size_t{5};
  if (version == 1) {
    codec = Codec::gzip;
    header_size = 5;
  } else if (version >= 2 and version <= 4) {
    if (input.size() < 6) {
      return Err{std::string{"Loki MemChunk is too short for codec byte"}};
    }
    auto maybe_codec = codec_from_byte(to_u8(input[5]));
    if (not maybe_codec) {
      return Err{fmt::format("unsupported Loki MemChunk codec byte {}",
                             to_u8(input[5]))};
    }
    codec = *maybe_codec;
    header_size = 6;
  } else {
    return Err{fmt::format("unsupported Loki MemChunk version {}", version)};
  }
  auto metas_offset = uint64_t{0};
  auto metas_len = uint64_t{0};
  auto sm_offset = uint64_t{0};
  auto sm_len = uint64_t{0};
  auto payload_end = uint64_t{0};
  if (version <= 3) {
    if (input.size() < header_size + 12) {
      return Err{std::string{"Loki MemChunk is too short for v1-v3 footer"}};
    }
    payload_end = input.size() - 8;
    metas_offset = read_be64(input.subspan(input.size() - 8, 8));
    if (metas_offset < header_size or metas_offset > input.size() - 12) {
      return Err{fmt::format("invalid Loki MemChunk metas offset {} for chunk "
                             "size {}",
                             metas_offset, input.size())};
    }
    metas_len = (input.size() - 12) - metas_offset;
  } else {
    if (input.size() < header_size + 32) {
      return Err{std::string{"Loki MemChunk is too short for v4 footer"}};
    }
    payload_end = input.size() - 32;
    sm_len = read_be64(input.subspan(input.size() - 32, 8));
    sm_offset = read_be64(input.subspan(input.size() - 24, 8));
    metas_len = read_be64(input.subspan(input.size() - 16, 8));
    metas_offset = read_be64(input.subspan(input.size() - 8, 8));
    if (metas_offset < header_size or metas_offset > payload_end
        or metas_len > payload_end - metas_offset
        or payload_end - (metas_offset + metas_len) < 4) {
      return Err{fmt::format("invalid Loki MemChunk v4 metas bounds (offset "
                             "{}, length {}, payload end {})",
                             metas_offset, metas_len, payload_end)};
    }
    if (sm_offset < header_size or sm_offset > payload_end
        or sm_len > payload_end - sm_offset
        or payload_end - (sm_offset + sm_len) < 4) {
      return Err{fmt::format("invalid Loki MemChunk v4 structured metadata "
                             "bounds (offset {}, length {}, payload end {})",
                             sm_offset, sm_len, payload_end)};
    }
  }
  // Track all section spans `[start, end)` to reject overlapping sections or
  // overlapping/aliased block spans (amplification defense).
  auto spans = std::vector<std::pair<uint64_t, uint64_t>>{};
  spans.emplace_back(metas_offset, metas_offset + metas_len + 4);
  if (version >= 4) {
    spans.emplace_back(sm_offset, sm_offset + sm_len + 4);
  }
  auto metas_span = input.subspan(detail::narrow<size_t>(metas_offset),
                                  detail::narrow<size_t>(metas_len));
  if (options.verify) {
    auto expected_crc = read_be32(
      input.subspan(detail::narrow<size_t>(metas_offset + metas_len), 4));
    auto actual_crc = crc32c(metas_span);
    if (actual_crc != expected_crc) {
      return Err{fmt::format("Loki MemChunk metas checksum mismatch: expected "
                             "0x{:08x}, got 0x{:08x}",
                             expected_crc, actual_crc)};
    }
  }
  auto metas_cursor = ByteCursor{metas_span};
  TRY(auto num_blocks_u64, metas_cursor.read_uvarint64());
  auto min_meta_bytes = size_t{version >= 3 ? 6u : 5u};
  if (num_blocks_u64 > metas_cursor.remaining() / min_meta_bytes) {
    return Err{fmt::format("Loki MemChunk declares {} blocks in {} remaining "
                           "meta bytes",
                           num_blocks_u64, metas_cursor.remaining())};
  }
  auto num_blocks = detail::narrow<size_t>(num_blocks_u64);
  auto decoded_budget = options.max_total_decoded_bytes;
  auto block_desc_bytes = checked_mul(
    num_blocks, sizeof(BlockMeta) + sizeof(std::pair<uint64_t, uint64_t>));
  if (not block_desc_bytes or *block_desc_bytes > decoded_budget) {
    return Err{fmt::format("Loki MemChunk block metadata ({} blocks) exceeds "
                           "maximum decoded budget of {} bytes",
                           num_blocks, options.max_total_decoded_bytes)};
  }
  decoded_budget -= *block_desc_bytes;
  auto blocks = std::vector<BlockMeta>{};
  blocks.reserve(num_blocks);
  spans.reserve(spans.size() + num_blocks);
  for (auto i = size_t{0}; i < num_blocks; ++i) {
    auto blk = BlockMeta{};
    TRY(blk.num_entries, metas_cursor.read_uvarint64());
    TRY(blk.min_time_ns, metas_cursor.read_varint64());
    TRY(blk.max_time_ns, metas_cursor.read_varint64());
    TRY(blk.offset, metas_cursor.read_uvarint64());
    if (version >= 3) {
      TRY(blk.uncompressed_size, metas_cursor.read_uvarint64());
    }
    TRY(blk.length, metas_cursor.read_uvarint64());
    if (blk.offset < header_size or blk.offset > payload_end
        or blk.length > payload_end - blk.offset
        or payload_end - (blk.offset + blk.length) < 4) {
      return Err{fmt::format("Loki MemChunk block {} out of bounds (offset {}, "
                             "length {}, payload end {})",
                             i, blk.offset, blk.length, payload_end)};
    }
    spans.emplace_back(blk.offset, blk.offset + blk.length + 4);
    blocks.push_back(blk);
  }
  if (not metas_cursor.empty()) {
    return Err{fmt::format("trailing {} unconsumed bytes in Loki MemChunk "
                           "metas section",
                           metas_cursor.remaining())};
  }
  // Verify that no two sections or blocks overlap BEFORE hashing block CRCs so
  // crafted repeated block offsets cannot trigger O(N * size) CRC amplification.
  std::ranges::sort(spans);
  for (auto i = size_t{1}; i < spans.size(); ++i) {
    if (spans[i].first < spans[i - 1].second) {
      return Err{fmt::format("overlapping Loki MemChunk sections [{}, {}) and "
                             "[{}, {})",
                             spans[i - 1].first, spans[i - 1].second,
                             spans[i].first, spans[i].second)};
    }
  }
  if (options.verify) {
    for (auto i = size_t{0}; i < blocks.size(); ++i) {
      if (options.cancel_token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      auto const& blk = blocks[i];
      auto blk_span = input.subspan(detail::narrow<size_t>(blk.offset),
                                    detail::narrow<size_t>(blk.length));
      auto expected_crc = read_be32(
        input.subspan(detail::narrow<size_t>(blk.offset + blk.length), 4));
      auto actual_crc = crc32c(blk_span);
      if (actual_crc != expected_crc) {
        return Err{fmt::format("Loki MemChunk block {} checksum mismatch: "
                               "expected 0x{:08x}, got 0x{:08x}",
                               i, expected_crc, actual_crc)};
      }
    }
  }
  auto symbols = std::vector<std::string>{};
  if (version >= 4) {
    if (options.cancel_token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto sm_span = input.subspan(detail::narrow<size_t>(sm_offset),
                                 detail::narrow<size_t>(sm_len));
    if (options.verify) {
      auto expected_crc = read_be32(
        input.subspan(detail::narrow<size_t>(sm_offset + sm_len), 4));
      auto actual_crc = crc32c(sm_span);
      if (actual_crc != expected_crc) {
        return Err{fmt::format("Loki MemChunk structured metadata checksum "
                               "mismatch: expected 0x{:08x}, got 0x{:08x}",
                               expected_crc, actual_crc)};
      }
    }
    TRY(symbols, decode_v4_symbol_table(sm_span, codec, options));
  }
  auto entries = std::vector<ChunkEntry>{};
  for (auto const& blk : blocks) {
    if (options.cancel_token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    if (blk.num_entries > 0) {
      if (options.min_time_ns and blk.max_time_ns < *options.min_time_ns) {
        continue;
      }
      if (options.max_time_ns and blk.min_time_ns > *options.max_time_ns) {
        continue;
      }
    }
    auto blk_span = input.subspan(detail::narrow<size_t>(blk.offset),
                                  detail::narrow<size_t>(blk.length));
    TRY(decode_block_entries(blk_span, version, codec, symbols, options,
                             decoded_budget, entries));
  }
  return DecodedMemChunk{
    .version = version,
    .codec = codec,
    .blocks = std::move(blocks),
    .entries = std::move(entries),
  };
}

auto decode_chunk(std::span<std::byte const> input,
                  DecodeOptions const& options)
  -> Result<DecodedChunk, std::string> {
  if (options.cancel_token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  if (input.size() > options.max_chunk_bytes) {
    return Err{fmt::format("Loki chunk size {} exceeds maximum allowed size of "
                           "{} bytes",
                           input.size(), options.max_chunk_bytes)};
  }
  if (input.size() < 8) {
    return Err{std::string{"Loki chunk is too short"}};
  }
  auto full_crc = crc32c(input);
  if (options.verify and options.expected_checksum
      and *options.expected_checksum != full_crc) {
    return Err{fmt::format("Loki chunk object checksum mismatch: expected "
                           "0x{:08x}, got 0x{:08x}",
                           *options.expected_checksum, full_crc)};
  }
  auto metadata_len = uint64_t{read_be32(input.subspan(0, 4))};
  auto check_boundary = [&](uint64_t end) -> Option<uint32_t> {
    if (end < 4 or end > input.size() or input.size() - end < 4) {
      return None{};
    }
    auto data_len = read_be32(input.subspan(detail::narrow<size_t>(end), 4));
    if (uint64_t{data_len} != input.size() - end - 4) {
      return None{};
    }
    return data_len;
  };
  auto modern_data_len
    = metadata_len >= 4 ? check_boundary(metadata_len) : Option<uint32_t>{};
  auto legacy_data_len = check_boundary(metadata_len + 4);
  if (not modern_data_len and not legacy_data_len) {
    return Err{fmt::format("Loki chunk metadata length {} and data length do "
                           "not match total chunk size {}",
                           metadata_len, input.size())};
  }
  if (modern_data_len and not legacy_data_len) {
    return decode_outer_with_boundary(input,
                                      detail::narrow<size_t>(metadata_len),
                                      *modern_data_len, full_crc, options);
  }
  if (legacy_data_len and not modern_data_len) {
    return decode_outer_with_boundary(input,
                                      detail::narrow<size_t>(metadata_len + 4),
                                      *legacy_data_len, full_crc, options);
  }
  auto modern_result
    = decode_outer_with_boundary(input, detail::narrow<size_t>(metadata_len),
                                 *modern_data_len, full_crc, options);
  if (modern_result) {
    return modern_result;
  }
  return decode_outer_with_boundary(input,
                                    detail::narrow<size_t>(metadata_len + 4),
                                    *legacy_data_len, full_crc, options);
}

} // namespace tenzir::plugins::loki
