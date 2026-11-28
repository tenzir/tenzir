//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/chunk.hpp"

#include <tenzir/detail/narrow.hpp>
#include <tenzir/test/test.hpp>

#include <arrow/util/compression.h>
#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

using namespace tenzir;
using namespace tenzir::plugins::loki;

namespace {

auto as_byte_span(std::string_view text) -> std::span<std::byte const> {
  return std::span{reinterpret_cast<std::byte const*>(text.data()),
                   text.size()};
}

auto append_u8(std::vector<std::byte>& out, uint8_t value) -> void {
  out.push_back(std::byte{value});
}

auto append_be32(std::vector<std::byte>& out, uint32_t value) -> void {
  append_u8(out, static_cast<uint8_t>((value >> 24) & 0xffu));
  append_u8(out, static_cast<uint8_t>((value >> 16) & 0xffu));
  append_u8(out, static_cast<uint8_t>((value >> 8) & 0xffu));
  append_u8(out, static_cast<uint8_t>(value & 0xffu));
}

auto append_be64(std::vector<std::byte>& out, uint64_t value) -> void {
  append_be32(out, static_cast<uint32_t>(value >> 32));
  append_be32(out, static_cast<uint32_t>(value & 0xffffffffu));
}

auto append_le24(std::vector<std::byte>& out, uint32_t value) -> void {
  append_u8(out, static_cast<uint8_t>(value & 0xffu));
  append_u8(out, static_cast<uint8_t>((value >> 8) & 0xffu));
  append_u8(out, static_cast<uint8_t>((value >> 16) & 0xffu));
}

auto append_le32(std::vector<std::byte>& out, uint32_t value) -> void {
  append_u8(out, static_cast<uint8_t>(value & 0xffu));
  append_u8(out, static_cast<uint8_t>((value >> 8) & 0xffu));
  append_u8(out, static_cast<uint8_t>((value >> 16) & 0xffu));
  append_u8(out, static_cast<uint8_t>((value >> 24) & 0xffu));
}

auto append_uvarint64(std::vector<std::byte>& out, uint64_t value) -> void {
  while (value >= 0x80u) {
    append_u8(out, static_cast<uint8_t>((value & 0x7fu) | 0x80u));
    value >>= 7;
  }
  append_u8(out, static_cast<uint8_t>(value));
}

auto append_varint64(std::vector<std::byte>& out, int64_t value) -> void {
  auto ux = static_cast<uint64_t>(value) << 1;
  if (value < 0) {
    ux = ~ux;
  }
  append_uvarint64(out, ux);
}

auto append_bytes(std::vector<std::byte>& out, std::span<std::byte const> data)
  -> void {
  out.insert(out.end(), data.begin(), data.end());
}

auto append_string(std::vector<std::byte>& out, std::string_view text) -> void {
  append_bytes(out, as_byte_span(text));
}

auto encode_snappy_framed(std::span<std::byte const> input,
                          bool use_uncompressed_chunks = false)
  -> std::vector<std::byte> {
  auto out = std::vector<std::byte>{};
  append_u8(out, 0xff);
  append_le24(out, 6);
  append_string(out, "sNaPpY");
  auto codec_res = arrow::util::Codec::Create(arrow::Compression::SNAPPY);
  REQUIRE(codec_res.ok());
  auto codec = std::move(*codec_res);
  constexpr auto max_block = size_t{65536};
  auto pos = size_t{0};
  while (pos < input.size()) {
    auto slice = input.subspan(pos, std::min(max_block, input.size() - pos));
    pos += slice.size();
    auto masked = mask_snappy_crc32c(crc32c(slice));
    if (use_uncompressed_chunks) {
      append_u8(out, 0x01);
      append_le24(out, detail::narrow<uint32_t>(4 + slice.size()));
      append_le32(out, masked);
      append_bytes(out, slice);
      continue;
    }
    auto max_len
      = codec->MaxCompressedLen(detail::narrow<int64_t>(slice.size()),
                                reinterpret_cast<uint8_t const*>(slice.data()));
    auto compressed = std::vector<std::byte>(detail::narrow<size_t>(max_len));
    auto written
      = codec->Compress(detail::narrow<int64_t>(slice.size()),
                        reinterpret_cast<uint8_t const*>(slice.data()), max_len,
                        reinterpret_cast<uint8_t*>(compressed.data()));
    REQUIRE(written.ok());
    compressed.resize(detail::narrow<size_t>(*written));
    append_u8(out, 0x00);
    append_le24(out, detail::narrow<uint32_t>(4 + compressed.size()));
    append_le32(out, masked);
    append_bytes(out, compressed);
  }
  return out;
}

auto compress_arrow_stream(std::span<std::byte const> input, Codec codec)
  -> std::vector<std::byte> {
  auto make_codec = [&]() -> std::unique_ptr<arrow::util::Codec> {
    if (codec == Codec::gzip or codec == Codec::flate) {
      auto opts = arrow::util::GZipCodecOptions{};
      opts.gzip_format = codec == Codec::gzip
                           ? arrow::util::GZipFormat::GZIP
                           : arrow::util::GZipFormat::DEFLATE;
      auto res = arrow::util::Codec::Create(arrow::Compression::GZIP, opts);
      REQUIRE(res.ok());
      return std::move(*res);
    }
    if (codec == Codec::zstd) {
      auto res = arrow::util::Codec::Create(arrow::Compression::ZSTD);
      REQUIRE(res.ok());
      return std::move(*res);
    }
    auto res = arrow::util::Codec::Create(arrow::Compression::LZ4_FRAME);
    REQUIRE(res.ok());
    return std::move(*res);
  };
  auto arrow_codec = make_codec();
  auto comp_res = arrow_codec->MakeCompressor();
  REQUIRE(comp_res.ok());
  auto compressor = std::move(*comp_res);
  auto out = std::vector<std::byte>{};
  auto scratch = std::vector<uint8_t>(64_Ki);
  auto in_pos = size_t{0};
  while (in_pos < input.size()) {
    auto res = compressor->Compress(
      detail::narrow<int64_t>(input.size() - in_pos),
      reinterpret_cast<uint8_t const*>(input.data() + in_pos),
      detail::narrow<int64_t>(scratch.size()), scratch.data());
    REQUIRE(res.ok());
    if (res->bytes_written > 0) {
      auto n = detail::narrow<size_t>(res->bytes_written);
      auto old = out.size();
      out.resize(old + n);
      std::memcpy(out.data() + old, scratch.data(), n);
    }
    in_pos += detail::narrow<size_t>(res->bytes_read);
    if (res->bytes_read == 0) {
      scratch.resize(scratch.size() * 2);
    }
  }
  auto retry = true;
  while (retry) {
    auto res = compressor->End(detail::narrow<int64_t>(scratch.size()),
                               scratch.data());
    REQUIRE(res.ok());
    if (res->bytes_written > 0) {
      auto n = detail::narrow<size_t>(res->bytes_written);
      auto old = out.size();
      out.resize(old + n);
      std::memcpy(out.data() + old, scratch.data(), n);
    }
    retry = res->should_retry;
    if (retry) {
      scratch.resize(scratch.size() * 2);
    }
  }
  return out;
}

auto compress_for_loki(std::span<std::byte const> input, Codec codec)
  -> std::vector<std::byte> {
  if (codec == Codec::none) {
    return std::vector<std::byte>{input.begin(), input.end()};
  }
  if (codec == Codec::snappy) {
    return encode_snappy_framed(input);
  }
  return compress_arrow_stream(input, codec);
}

struct EncodedMemChunkLayout {
  std::vector<std::byte> bytes;
  size_t sm_crc_offset = 0;
  std::vector<size_t> block_crc_offsets;
  size_t metas_crc_offset = 0;
};

auto encode_memchunk(uint8_t version, Codec codec,
                     std::vector<std::vector<ChunkEntry>> const& blocks)
  -> EncodedMemChunkLayout {
  auto layout = EncodedMemChunkLayout{};
  auto& out = layout.bytes;
  append_be32(out, memchunk_magic);
  append_u8(out, version);
  if (version >= 2) {
    append_u8(out, static_cast<uint8_t>(codec));
  }
  auto symbols = std::vector<std::string>{};
  auto sym_map = std::unordered_map<std::string, uint32_t>{};
  auto intern = [&](std::string const& s) -> uint32_t {
    if (auto it = sym_map.find(s); it != sym_map.end()) {
      return it->second;
    }
    auto idx = detail::narrow<uint32_t>(symbols.size());
    symbols.push_back(s);
    sym_map.emplace(s, idx);
    return idx;
  };
  if (version >= 4) {
    for (auto const& blk : blocks) {
      for (auto const& entry : blk) {
        for (auto const& label : entry.structured_metadata) {
          std::ignore = intern(label.name);
          std::ignore = intern(label.value);
        }
      }
    }
  }
  auto sm_offset = uint64_t{out.size()};
  auto sm_len = uint64_t{0};
  if (version >= 4) {
    auto sm_section = std::vector<std::byte>{};
    append_uvarint64(sm_section, symbols.size());
    auto sm_raw = std::vector<std::byte>{};
    for (auto const& sym : symbols) {
      append_uvarint64(sm_raw, sym.size());
      append_string(sm_raw, sym);
    }
    auto sm_compressed = compress_for_loki(sm_raw, codec);
    append_bytes(sm_section, sm_compressed);
    sm_len = sm_section.size();
    append_bytes(out, sm_section);
    layout.sm_crc_offset = out.size();
    append_be32(out, crc32c(sm_section));
  }
  auto metas = std::vector<BlockMeta>{};
  for (auto const& blk : blocks) {
    auto raw = std::vector<std::byte>{};
    auto min_t = std::numeric_limits<int64_t>::max();
    auto max_t = std::numeric_limits<int64_t>::lowest();
    auto uncompressed_line_bytes = uint64_t{0};
    for (auto const& entry : blk) {
      min_t = std::min(min_t, entry.timestamp_ns);
      max_t = std::max(max_t, entry.timestamp_ns);
      uncompressed_line_bytes += entry.line.size();
      append_varint64(raw, entry.timestamp_ns);
      append_uvarint64(raw, entry.line.size());
      append_string(raw, entry.line);
      if (version >= 4) {
        auto sym_sec = std::vector<std::byte>{};
        append_uvarint64(sym_sec, entry.structured_metadata.size());
        for (auto const& label : entry.structured_metadata) {
          append_uvarint64(sym_sec, intern(label.name));
          append_uvarint64(sym_sec, intern(label.value));
        }
        append_uvarint64(raw, sym_sec.size());
        append_bytes(raw, sym_sec);
      }
    }
    if (blk.empty()) {
      min_t = 0;
      max_t = 0;
    }
    auto compressed = compress_for_loki(raw, codec);
    auto blk_offset = uint64_t{out.size()};
    append_bytes(out, compressed);
    layout.block_crc_offsets.push_back(out.size());
    append_be32(out, crc32c(compressed));
    metas.push_back(BlockMeta{
      .num_entries = blk.size(),
      .min_time_ns = min_t,
      .max_time_ns = max_t,
      .offset = blk_offset,
      .uncompressed_size = uncompressed_line_bytes,
      .length = compressed.size(),
    });
  }
  auto metas_offset = uint64_t{out.size()};
  auto metas_buf = std::vector<std::byte>{};
  append_uvarint64(metas_buf, metas.size());
  for (auto const& meta : metas) {
    append_uvarint64(metas_buf, meta.num_entries);
    append_varint64(metas_buf, meta.min_time_ns);
    append_varint64(metas_buf, meta.max_time_ns);
    append_uvarint64(metas_buf, meta.offset);
    if (version >= 3) {
      append_uvarint64(metas_buf, meta.uncompressed_size);
    }
    append_uvarint64(metas_buf, meta.length);
  }
  auto metas_len = uint64_t{metas_buf.size()};
  append_bytes(out, metas_buf);
  layout.metas_crc_offset = out.size();
  append_be32(out, crc32c(metas_buf));
  if (version >= 4) {
    append_be64(out, sm_len);
    append_be64(out, sm_offset);
    append_be64(out, metas_len);
    append_be64(out, metas_offset);
  } else {
    append_be64(out, metas_offset);
  }
  return layout;
}

auto encode_outer_chunk(std::string_view metadata_json,
                        std::span<std::byte const> memchunk_bytes,
                        bool legacy_cortex_metadata_len = false,
                        bool use_uncompressed_snappy = false)
  -> std::vector<std::byte> {
  auto snappy_meta = encode_snappy_framed(as_byte_span(metadata_json),
                                          use_uncompressed_snappy);
  auto out = std::vector<std::byte>{};
  auto meta_len = legacy_cortex_metadata_len
                    ? detail::narrow<uint32_t>(snappy_meta.size())
                    : detail::narrow<uint32_t>(4 + snappy_meta.size());
  append_be32(out, meta_len);
  append_bytes(out, snappy_meta);
  append_be32(out, detail::narrow<uint32_t>(memchunk_bytes.size()));
  append_bytes(out, memchunk_bytes);
  return out;
}

auto sample_entries_v4() -> std::vector<std::vector<ChunkEntry>> {
  return {
    {
      ChunkEntry{
        .timestamp_ns = 1'700'000'000'123'456'789LL,
        .line = "GET /api/v1/health 200 OK",
        .structured_metadata = {
          {.name = "trace_id", .value = "abc123"},
          {.name = "http.status_code", .value = "200"},
        },
      },
      ChunkEntry{
        .timestamp_ns = 1'700'000'001'000'000'000LL,
        .line = "",
        .structured_metadata = {},
      },
    },
    {
      ChunkEntry{
        .timestamp_ns = 1'700'000'002'987'654'321LL,
        .line = "multiline\nlog with unicode: café 🚀",
        .structured_metadata = {
          {.name = "trace_id", .value = "def456"},
          {.name = "service_name", .value = "gateway"},
        },
      },
    },
  };
}

auto sample_entries_plain() -> std::vector<std::vector<ChunkEntry>> {
  return {
    {
      ChunkEntry{
        .timestamp_ns = 1'700'000'000'000'000'001LL,
        .line = "first line",
        .structured_metadata = {},
      },
      ChunkEntry{
        .timestamp_ns = 1'700'000'000'500'000'000LL,
        .line = "second line",
        .structured_metadata = {},
      },
    },
    {
      ChunkEntry{
        .timestamp_ns = 1'700'000'005'123'456'789LL,
        .line = "third line in block two",
        .structured_metadata = {},
      },
    },
  };
}

auto sample_metadata_json(uint8_t encoding = outer_encoding_log_chunk)
  -> std::string {
  return fmt::format(
    R"({{"fingerprint":18364758544493064720,"userID":"team-a","from":1700000000.123,"through":1700000060.456,"ingestedAt":1700000070,"metric":{{"job":"varlogs","app":"nginx","env":"prod"}},"encoding":{}}})"
    "\n",
    encoding);
}

} // namespace

TEST("CRC32C matches RFC 3720 test vectors") {
  CHECK_EQUAL(crc32c({}), uint32_t{0x00000000u});
  CHECK_EQUAL(crc32c(as_byte_span("123456789")), uint32_t{0xe3069283u});
  CHECK_EQUAL(mask_snappy_crc32c(0xe3069283u),
              (((0xe3069283u >> 15) | (0xe3069283u << 17)) + 0xa282ead8u));
}

TEST("Snappy framed stream decoding and verification") {
  auto big = std::string{};
  big.reserve(150_Ki);
  for (auto i = size_t{0}; i < 5000; ++i) {
    big += fmt::format("line-{:05d}-payload-content\n", i);
  }
  auto framed = encode_snappy_framed(as_byte_span(big), false);
  auto decoded = decode_snappy_framed(framed, true);
  REQUIRE(decoded.is_ok());
  auto decoded_str
    = std::string_view{reinterpret_cast<char const*>(decoded.unwrap().data()),
                       decoded.unwrap().size()};
  CHECK_EQUAL(decoded_str, big);
  // Uncompressed chunk + repeated stream ID + padding + skippable chunk.
  auto custom = encode_snappy_framed(as_byte_span("hello "), true);
  append_u8(custom, 0xff);
  append_le24(custom, 6);
  append_string(custom, "sNaPpY");
  append_u8(custom, 0xfe);
  append_le24(custom, 3);
  append_u8(custom, 0);
  append_u8(custom, 0);
  append_u8(custom, 0);
  append_u8(custom, 0x80);
  append_le24(custom, 2);
  append_u8(custom, 0xaa);
  append_u8(custom, 0xbb);
  auto world = as_byte_span("world");
  append_u8(custom, 0x01);
  append_le24(custom, detail::narrow<uint32_t>(4 + world.size()));
  append_le32(custom, mask_snappy_crc32c(crc32c(world)));
  append_bytes(custom, world);
  auto custom_decoded = decode_snappy_framed(custom, true);
  REQUIRE(custom_decoded.is_ok());
  CHECK_EQUAL(std::string_view(
                reinterpret_cast<char const*>(custom_decoded.unwrap().data()),
                custom_decoded.unwrap().size()),
              "hello world");
  // Corrupt CRC fails with verify=true and succeeds with verify=false.
  auto bad_crc = framed;
  bad_crc[14] ^= std::byte{0x01};
  CHECK(decode_snappy_framed(bad_crc, true).is_err());
  auto recovered = decode_snappy_framed(bad_crc, false);
  REQUIRE(recovered.is_ok());
  CHECK_EQUAL(recovered.unwrap().size(), big.size());
  // Reserved unskippable chunk (0x02) must fail.
  auto unskippable = encode_snappy_framed(as_byte_span("ok"), true);
  append_u8(unskippable, 0x02);
  append_le24(unskippable, 1);
  append_u8(unskippable, 0x00);
  CHECK(decode_snappy_framed(unskippable, true).is_err());
  CHECK(decode_snappy_framed(framed, true, 1024).is_err());
}

TEST("parse and format Loki external chunk keys") {
  auto v12 = parse_chunk_key(
    "team-a/fedcba9876543210/18bc1f4e100:18bc1f5cb80:deadbeef");
  REQUIRE(v12.is_ok());
  CHECK_EQUAL(v12.unwrap().tenant, "team-a");
  CHECK_EQUAL(v12.unwrap().fingerprint, uint64_t{0xfedcba9876543210ULL});
  CHECK_EQUAL(v12.unwrap().from_ms, int64_t{0x18bc1f4e100LL});
  CHECK_EQUAL(v12.unwrap().through_ms, int64_t{0x18bc1f5cb80LL});
  CHECK_EQUAL(v12.unwrap().checksum, uint32_t{0xdeadbeefu});
  CHECK_EQUAL(format_chunk_key(v12.unwrap()),
              "team-a/fedcba9876543210/18bc1f4e100:18bc1f5cb80:deadbeef");
  auto prev12 = parse_chunk_key("userID/2:270d8f00:270d8f00:f84c5745");
  REQUIRE(prev12.is_ok());
  auto v12_same = parse_chunk_key("userID/2/270d8f00:270d8f00:f84c5745");
  REQUIRE(v12_same.is_ok());
  CHECK_EQUAL(prev12.unwrap(), v12_same.unwrap());
  // Loki filesystem base64 tail and Azure dash-delimited keys.
  auto fs_key = format_chunk_key_base64_tail(v12.unwrap());
  auto parsed_fs = parse_chunk_key(fs_key);
  REQUIRE(parsed_fs.is_ok());
  CHECK_EQUAL(parsed_fs.unwrap(), v12.unwrap());
  auto az_key = format_chunk_key_azure(v12.unwrap());
  auto parsed_az = parse_chunk_key(az_key);
  REQUIRE(parsed_az.is_ok());
  CHECK_EQUAL(parsed_az.unwrap(), v12.unwrap());
  // Path-traversal tenant must be rejected.
  CHECK(parse_chunk_key("../evil/1/1:2:3").is_err());
  CHECK(parse_chunk_key("no-slash").is_err());
  CHECK(parse_chunk_key("a/b/c/1:2:3").is_err());
  CHECK(parse_chunk_key("a/1/2:3").is_err());
  CHECK(parse_chunk_key("a/1/1:2:100000000").is_err());
}

TEST("decode MemChunk v1, v2, v3, and v4 across all codecs") {
  // v1 (implicit gzip).
  {
    auto expected_blocks = sample_entries_plain();
    auto encoded = encode_memchunk(1, Codec::gzip, expected_blocks);
    auto decoded = decode_memchunk(encoded.bytes);
    REQUIRE(decoded.is_ok());
    CHECK_EQUAL(decoded.unwrap().version, uint8_t{1});
    CHECK_EQUAL(decoded.unwrap().codec, Codec::gzip);
    REQUIRE_EQUAL(decoded.unwrap().entries.size(), size_t{3});
    CHECK_EQUAL(decoded.unwrap().entries[0], expected_blocks[0][0]);
  }
  auto const all_codecs = std::array{
    Codec::none,   Codec::gzip,     Codec::lz4_64k,
    Codec::snappy, Codec::lz4_256k, Codec::lz4_1m,
    Codec::lz4_4m, Codec::flate,    Codec::zstd,
  };
  for (auto codec : all_codecs) {
    for (auto version : {uint8_t{2}, uint8_t{3}}) {
      auto expected_blocks = sample_entries_plain();
      auto encoded = encode_memchunk(version, codec, expected_blocks);
      auto decoded = decode_memchunk(encoded.bytes);
      REQUIRE(decoded.is_ok());
      CHECK_EQUAL(decoded.unwrap().version, version);
      CHECK_EQUAL(decoded.unwrap().codec, codec);
      REQUIRE_EQUAL(decoded.unwrap().entries.size(), size_t{3});
      CHECK_EQUAL(decoded.unwrap().entries[0], expected_blocks[0][0]);
      CHECK_EQUAL(decoded.unwrap().entries[1], expected_blocks[0][1]);
      CHECK_EQUAL(decoded.unwrap().entries[2], expected_blocks[1][0]);
    }
    // v4 with structured metadata.
    {
      auto expected_blocks = sample_entries_v4();
      auto encoded = encode_memchunk(4, codec, expected_blocks);
      auto decoded = decode_memchunk(encoded.bytes);
      REQUIRE(decoded.is_ok());
      CHECK_EQUAL(decoded.unwrap().version, uint8_t{4});
      CHECK_EQUAL(decoded.unwrap().codec, codec);
      REQUIRE_EQUAL(decoded.unwrap().entries.size(), size_t{3});
      CHECK_EQUAL(decoded.unwrap().entries[0], expected_blocks[0][0]);
      CHECK_EQUAL(decoded.unwrap().entries[1], expected_blocks[0][1]);
      CHECK_EQUAL(decoded.unwrap().entries[2], expected_blocks[1][0]);
    }
    // v4 with zero structured metadata symbols.
    {
      auto expected_blocks = sample_entries_plain();
      auto encoded = encode_memchunk(4, codec, expected_blocks);
      auto decoded = decode_memchunk(encoded.bytes);
      REQUIRE(decoded.is_ok());
      REQUIRE_EQUAL(decoded.unwrap().entries.size(), size_t{3});
      CHECK(decoded.unwrap().entries[0].structured_metadata.empty());
    }
  }
}

TEST("decode outer Loki chunk with both metadataLen conventions and block "
     "pruning") {
  auto mem = encode_memchunk(4, Codec::zstd, sample_entries_v4());
  auto json = sample_metadata_json(outer_encoding_log_chunk);
  for (auto legacy_len : {false, true}) {
    auto outer = encode_outer_chunk(json, mem.bytes, legacy_len);
    auto expected_crc = crc32c(outer);
    auto decoded = decode_chunk(outer, {.verify = true,
                                        .expected_checksum = expected_crc});
    REQUIRE(decoded.is_ok());
    auto const& header = decoded.unwrap().header;
    CHECK_EQUAL(header.tenant, "team-a");
    CHECK_EQUAL(header.stream_hex(), "fedcba9876543210");
    CHECK_EQUAL(header.from_ms, int64_t{1'700'000'000'123LL});
    CHECK_EQUAL(header.through_ms, int64_t{1'700'000'060'456LL});
    REQUIRE_EQUAL(header.labels.size(), size_t{3});
    CHECK_EQUAL(header.labels[0], (Label{"app", "nginx"}));
    CHECK_EQUAL(header.labels[1], (Label{"env", "prod"}));
    CHECK_EQUAL(header.labels[2], (Label{"job", "varlogs"}));
    auto parsed_key = parse_chunk_key(header.key_string());
    REQUIRE(parsed_key.is_ok());
    CHECK_EQUAL(parsed_key.unwrap(), header.chunk_key());
    // Block-level time pruning skips block 0 and decodes only block 1.
    auto pruned
      = decode_chunk(outer, {.min_time_ns = 1'700'000'002'000'000'000LL});
    REQUIRE(pruned.is_ok());
    REQUIRE_EQUAL(pruned.unwrap().entries.size(), size_t{1});
    CHECK_EQUAL(pruned.unwrap().entries[0].timestamp_ns,
                1'700'000'002'987'654'321LL);
  }
}

TEST("CRC32C verification and malformed chunk error handling") {
  auto mem = encode_memchunk(4, Codec::snappy, sample_entries_v4());
  // Block CRC mismatch.
  {
    auto bad = mem.bytes;
    bad[mem.block_crc_offsets[0]] ^= std::byte{0x01};
    CHECK(decode_memchunk(bad, {.verify = true}).is_err());
    CHECK(decode_memchunk(bad, {.verify = false}).is_ok());
  }
  // Metas CRC mismatch.
  {
    auto bad = mem.bytes;
    bad[mem.metas_crc_offset] ^= std::byte{0x80};
    CHECK(decode_memchunk(bad, {.verify = true}).is_err());
    CHECK(decode_memchunk(bad, {.verify = false}).is_ok());
  }
  // Structured metadata CRC mismatch.
  {
    auto bad = mem.bytes;
    bad[mem.sm_crc_offset] ^= std::byte{0x04};
    CHECK(decode_memchunk(bad, {.verify = true}).is_err());
    CHECK(decode_memchunk(bad, {.verify = false}).is_ok());
  }
  // Truncation, bad magic, unsupported version/codec, and size limits.
  auto outer = encode_outer_chunk(sample_metadata_json(), mem.bytes);
  for (auto len = size_t{0}; len < outer.size();
       len += std::max<size_t>(1, outer.size() / 20)) {
    CHECK(decode_chunk(std::span{outer}.subspan(0, len)).is_err());
  }
  {
    auto bad = mem.bytes;
    bad[0] = std::byte{0xff};
    CHECK(decode_memchunk(bad).is_err());
  }
  {
    auto bad = mem.bytes;
    bad[4] = std::byte{5};
    CHECK(decode_memchunk(bad).is_err());
  }
  {
    auto bad = mem.bytes;
    bad[5] = std::byte{2};
    CHECK(decode_memchunk(bad).is_err());
  }
  CHECK(decode_chunk(outer, {.max_chunk_bytes = outer.size() - 1}).is_err());
  CHECK(decode_chunk(outer, {.max_metadata_bytes = 8}).is_err());
  CHECK(decode_chunk(outer, {.max_block_bytes = 4}).is_err());
  CHECK(decode_chunk(outer, {.max_total_entries = 2}).is_err());
  CHECK(decode_chunk(outer, {.max_total_decoded_bytes = 8}).is_err());
}

TEST("v4 zero-symbol 0-byte structured metadata tail, reserved labels, and "
     "overlap defense") {
  // Real Loki v4 chunks encoded with Go Snappy/Zstd emit 0 bytes after the
  // leading `0x00` symbol count uvarint when there are zero structured metadata
  // symbols. Test this exact wire layout for every codec.
  auto const all_codecs = std::array{
    Codec::none,   Codec::gzip,  Codec::lz4_4m,
    Codec::snappy, Codec::flate, Codec::zstd,
  };
  for (auto codec : all_codecs) {
    auto out = std::vector<std::byte>{};
    append_be32(out, memchunk_magic);
    append_u8(out, 4);
    append_u8(out, static_cast<uint8_t>(codec));
    // Structured metadata: 1-byte uvarint(0) followed by 0 compressed bytes +
    // CRC.
    auto sm_off = uint64_t{out.size()};
    auto sm_sec = std::vector<std::byte>{std::byte{0}};
    append_bytes(out, sm_sec);
    append_be32(out, crc32c(sm_sec));
    auto raw_blk = std::vector<std::byte>{};
    append_varint64(raw_blk, 1'700'000'000'000'000'000LL);
    append_uvarint64(raw_blk, 5);
    append_string(raw_blk, "hello");
    append_uvarint64(raw_blk, 1);
    append_uvarint64(raw_blk, 0);
    auto comp_blk = compress_for_loki(raw_blk, codec);
    auto blk_off = uint64_t{out.size()};
    append_bytes(out, comp_blk);
    append_be32(out, crc32c(comp_blk));
    auto metas_off = uint64_t{out.size()};
    auto metas = std::vector<std::byte>{};
    append_uvarint64(metas, 1);
    append_uvarint64(metas, 1);
    append_varint64(metas, 1'700'000'000'000'000'000LL);
    append_varint64(metas, 1'700'000'000'000'000'000LL);
    append_uvarint64(metas, blk_off);
    append_uvarint64(metas, 5);
    append_uvarint64(metas, comp_blk.size());
    append_bytes(out, metas);
    append_be32(out, crc32c(metas));
    append_be64(out, sm_sec.size());
    append_be64(out, sm_off);
    append_be64(out, metas.size());
    append_be64(out, metas_off);
    auto decoded = decode_memchunk(out);
    REQUIRE(decoded.is_ok());
    REQUIRE_EQUAL(decoded.unwrap().entries.size(), size_t{1});
    CHECK_EQUAL(decoded.unwrap().entries[0].line, "hello");
    CHECK(decoded.unwrap().entries[0].structured_metadata.empty());
  }
  // Overlapping block spans must be rejected (amplification defense).
  {
    auto out = std::vector<std::byte>{};
    append_be32(out, memchunk_magic);
    append_u8(out, 2);
    append_u8(out, static_cast<uint8_t>(Codec::none));
    auto blk = std::vector<std::byte>{};
    append_varint64(blk, 1000);
    append_uvarint64(blk, 1);
    append_string(blk, "a");
    auto blk_off = uint64_t{out.size()};
    append_bytes(out, blk);
    append_be32(out, crc32c(blk));
    auto metas_off = uint64_t{out.size()};
    auto metas = std::vector<std::byte>{};
    append_uvarint64(metas, 2);
    for (auto i = 0; i < 2; ++i) {
      append_uvarint64(metas, 1);
      append_varint64(metas, 1000);
      append_varint64(metas, 1000);
      append_uvarint64(metas, blk_off);
      append_uvarint64(metas, blk.size());
    }
    append_bytes(out, metas);
    append_be32(out, crc32c(metas));
    append_be64(out, metas_off);
    CHECK(decode_memchunk(out).is_err());
  }
  // Reserved `__name__="logs"` and `__loki_tenant__` are stripped from labels,
  // and `verify_chunk_matches_key` catches mismatched key metadata.
  {
    auto mem = encode_memchunk(2, Codec::none, sample_entries_plain());
    auto json
      = R"({"fingerprint":99,"userID":"team-a","from":1700000000,"through":1700000005,"metric":{"__name__":"logs","__loki_tenant__":"team-a","app":"web"},"encoding":129})";
    auto outer = encode_outer_chunk(json, mem.bytes);
    auto decoded = decode_chunk(outer);
    REQUIRE(decoded.is_ok());
    REQUIRE_EQUAL(decoded.unwrap().header.labels.size(), size_t{1});
    CHECK_EQUAL(decoded.unwrap().header.labels[0], (Label{"app", "web"}));
    // Synthetic labels (`__name__="logs"`, `__loki_tenant__`) are preserved in
    // `all_labels` for LogQL selector and delete-request matching.
    REQUIRE_EQUAL(decoded.unwrap().header.all_labels.size(), size_t{3});
    CHECK_EQUAL(decoded.unwrap().header.all_labels[0],
                (Label{"__loki_tenant__", "team-a"}));
    CHECK_EQUAL(decoded.unwrap().header.all_labels[1],
                (Label{"__name__", "logs"}));
    CHECK_EQUAL(decoded.unwrap().header.all_labels[2], (Label{"app", "web"}));
    auto good_key = decoded.unwrap().header.chunk_key();
    CHECK(verify_chunk_matches_key(decoded.unwrap().header, good_key).is_ok());
    auto bad_key = good_key;
    bad_key.tenant = "other";
    CHECK(verify_chunk_matches_key(decoded.unwrap().header, bad_key).is_err());
  }
  // Overlapping block spans must be rejected BEFORE block CRC32C hashing so
  // repeated offsets cannot trigger CPU amplification: corrupt the block CRC
  // and verify the error is about overlap, NOT checksum mismatch!
  {
    auto out = std::vector<std::byte>{};
    append_be32(out, memchunk_magic);
    append_u8(out, 2);
    append_u8(out, static_cast<uint8_t>(Codec::none));
    auto blk = std::vector<std::byte>{};
    append_varint64(blk, 1000);
    append_uvarint64(blk, 1);
    append_string(blk, "a");
    auto blk_off = uint64_t{out.size()};
    append_bytes(out, blk);
    append_be32(out, crc32c(blk) ^ 0xdeadbeefu); // Intentionally invalid CRC
    auto metas_off = uint64_t{out.size()};
    auto metas = std::vector<std::byte>{};
    append_uvarint64(metas, 2);
    for (auto i = 0; i < 2; ++i) {
      append_uvarint64(metas, 1);
      append_varint64(metas, 1000);
      append_varint64(metas, 1000);
      append_uvarint64(metas, blk_off);
      append_uvarint64(metas, blk.size());
    }
    append_bytes(out, metas);
    append_be32(out, crc32c(metas));
    append_be64(out, metas_off);
    auto err = decode_memchunk(out, {.verify = true});
    REQUIRE(err.is_err());
    CHECK(err.unwrap_err().find("overlapping") != std::string::npos);
  }
  // High-cardinality v4 empty-string structured metadata pairs must charge
  // per-Label struct overhead before reserving vector storage.
  {
    auto many_empty_labels = std::vector<Label>{};
    for (auto i = 0; i < 32; ++i) {
      many_empty_labels.push_back(Label{.name = "", .value = ""});
    }
    auto blocks = std::vector<std::vector<ChunkEntry>>{{
      ChunkEntry{
        .timestamp_ns = 1'700'000'000'000'000'000LL,
        .line = "x",
        .structured_metadata = std::move(many_empty_labels),
      },
    }};
    auto mem = encode_memchunk(4, Codec::none, blocks);
    // 32 * sizeof(Label) exceeds 256 bytes even though strings are empty.
    auto small_budget
      = decode_memchunk(mem.bytes, {.max_total_decoded_bytes = 256});
    CHECK(small_budget.is_err());
    CHECK(decode_memchunk(mem.bytes).is_ok());
  }
  // Cancelled token aborts decode_chunk immediately.
  {
    auto mem = encode_memchunk(4, Codec::none, sample_entries_v4());
    auto outer = encode_outer_chunk(sample_metadata_json(), mem.bytes);
    auto cs = folly::CancellationSource{};
    cs.requestCancellation();
    auto res = decode_chunk(outer, {.cancel_token = cs.getToken()});
    REQUIRE(res.is_err());
    CHECK_EQUAL(res.unwrap_err(), "cancelled");
  }
  // Block descriptor array allocation must charge budget before reserve().
  {
    auto mem = encode_memchunk(4, Codec::none, sample_entries_v4());
    // 2 blocks * (sizeof(BlockMeta) + sizeof(pair)) > 32 bytes.
    auto res = decode_memchunk(mem.bytes, {.max_total_decoded_bytes = 32});
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().find("block metadata") != std::string::npos);
  }
}
