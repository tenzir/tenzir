//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <tenzir/option.hpp>
#include <tenzir/result.hpp>
#include <tenzir/si_literals.hpp>
#include <tenzir/time.hpp>

#include <folly/CancellationToken.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::plugins::loki {

using namespace si_literals;

/// Magic number at the start of every Loki MemChunk payload.
inline constexpr auto memchunk_magic = uint32_t{0x012EE56Au};

/// Outer JSON `encoding` values that identify Loki log chunks.
inline constexpr auto outer_encoding_gzip_log_chunk = uint8_t{128};
inline constexpr auto outer_encoding_log_chunk = uint8_t{129};

/// Compression codecs stored in a Loki MemChunk header (v2+).
/// Numeric values match the Loki wire format.
enum class Codec : uint8_t {
  none = 0,
  gzip = 1,
  lz4_64k = 3,
  snappy = 4,
  lz4_256k = 5,
  lz4_1m = 6,
  lz4_4m = 7,
  flate = 8,
  zstd = 9,
};

/// Returns the canonical Loki codec name (e.g. `"gzip"`, `"lz4"`, `"snappy"`).
auto to_string(Codec codec) -> std::string_view;

/// Maps a wire encoding byte to a supported `Codec`, or `None` if unknown or
/// unsupported.
auto codec_from_byte(uint8_t value) -> Option<Codec>;

/// Returns true if `component` is a single safe path segment (no `/`, `\`,
/// NUL, `.`, or `..`).
auto is_safe_path_component(std::string_view component,
                            bool allow_empty = false) noexcept -> bool;

/// A key-value label pair used for stream labels and v4 structured metadata.
struct Label {
  std::string name;
  std::string value;

  auto operator==(Label const&) const -> bool = default;
};

/// Parsed fields of a Loki external chunk key.
struct ChunkKey {
  std::string tenant;
  uint64_t fingerprint = 0;
  int64_t from_ms = 0;
  int64_t through_ms = 0;
  uint32_t checksum = 0;

  auto operator==(ChunkKey const&) const -> bool = default;
};

/// Parses a Loki external chunk key in S3/GCS v12+/v13 format
/// (`<tenant>/<fp>/<from>:<through>:<checksum>`), Azure `-`-delimited format
/// (`<tenant>/<fp>/<from>-<through>-<checksum>`), Loki filesystem base64-tail
/// format (`<tenant>/<fp>/<base64(from:through:checksum)>`), or pre-v12
/// formats.
auto parse_chunk_key(std::string_view key) -> Result<ChunkKey, std::string>;

/// Formats a Loki v12+/v13 S3/GCS external chunk key
/// (`<tenant>/<fp>/<from>:<through>:<checksum>`).
auto format_chunk_key(ChunkKey const& key) -> std::string;

/// Formats a Loki v12+/v13 filesystem chunk key
/// (`<tenant>/<fp>/<base64(from:through:checksum)>`).
auto format_chunk_key_base64_tail(ChunkKey const& key) -> std::string;

/// Formats a Loki v12+/v13 Azure Blob chunk key
/// (`<tenant>/<fp>/<from>-<through>-<checksum>`).
auto format_chunk_key_azure(ChunkKey const& key) -> std::string;

/// Converts milliseconds since Unix epoch to `tenzir::time` if representable.
auto ms_to_time(int64_t ms) -> Option<time>;

/// Metadata for a single compressed block inside a MemChunk.
struct BlockMeta {
  uint64_t num_entries = 0;
  int64_t min_time_ns = 0;
  int64_t max_time_ns = 0;
  uint64_t offset = 0;
  uint64_t uncompressed_size = 0;
  uint64_t length = 0;

  auto operator==(BlockMeta const&) const -> bool = default;
};

/// Decoded outer object metadata combined with inner MemChunk header summary.
struct ChunkHeader {
  std::string tenant;
  uint64_t fingerprint = 0;
  int64_t from_ms = 0;
  int64_t through_ms = 0;
  Option<int64_t> ingested_at_ms;
  /// User-facing stream labels emitted in output events (excluding internal
  /// synthetic labels `__loki_tenant__` and `__name__="logs"`).
  std::vector<Label> labels;
  /// Full stream label set from chunk metadata including synthetic labels
  /// (`__name__="logs"`, `__loki_tenant__`) used for LogQL selector and
  /// delete-request matching.
  std::vector<Label> all_labels;
  uint8_t outer_encoding = 0;
  uint32_t checksum = 0;
  uint8_t version = 0;
  Codec codec = Codec::none;

  auto from_time() const -> Option<time>;
  auto through_time() const -> Option<time>;
  auto stream_hex() const -> std::string;
  auto checksum_hex() const -> std::string;
  auto chunk_key() const -> ChunkKey;
  auto key_string() const -> std::string;
};

/// Verifies that a decoded chunk header matches a known `ChunkKey`
/// (tenant, fingerprint, time bounds, and checksum).
auto verify_chunk_matches_key(ChunkHeader const& header, ChunkKey const& key)
  -> Result<void, std::string>;

/// A single decoded log entry from a Loki chunk.
struct ChunkEntry {
  int64_t timestamp_ns = 0;
  std::string line;
  std::vector<Label> structured_metadata;

  auto timestamp() const -> time {
    return time{duration{timestamp_ns}};
  }

  auto operator==(ChunkEntry const&) const -> bool = default;
};

/// Result of decoding a raw inner MemChunk (without the outer storage wrapper).
struct DecodedMemChunk {
  uint8_t version = 0;
  Codec codec = Codec::none;
  std::vector<BlockMeta> blocks;
  std::vector<ChunkEntry> entries;
};

/// Result of decoding a complete Loki storage chunk object.
struct DecodedChunk {
  ChunkHeader header;
  std::vector<BlockMeta> blocks;
  std::vector<ChunkEntry> entries;
};

/// Controls verification, optional time pruning, and memory bounds during Loki
/// chunk decoding.
struct DecodeOptions {
  /// Verify CRC32C checksums on Snappy frames, MemChunk metas, v4 structured
  /// metadata, blocks, and `expected_checksum`. When false, checksum checks are
  /// skipped while structural and bounds checks remain enforced.
  bool verify = true;

  /// Optional expected full-object CRC32C (for example from a parsed object
  /// key). Checked when `verify` is true.
  Option<uint32_t> expected_checksum = None{};

  /// Optional inclusive nanosecond lower/upper bounds for pruning individual
  /// blocks inside a MemChunk before decompression.
  Option<int64_t> min_time_ns = None{};
  Option<int64_t> max_time_ns = None{};

  /// Maximum accepted size of the outer encoded chunk object.
  size_t max_chunk_bytes = 256_Mi;

  /// Maximum decompressed size of the outer JSON metadata header.
  size_t max_metadata_bytes = 16_Mi;

  /// Maximum decompressed size of a single MemChunk block.
  size_t max_block_bytes = 256_Mi;

  /// Maximum decompressed size of the v4 structured metadata symbol table.
  size_t max_structured_metadata_bytes = 64_Mi;

  /// Maximum cumulative decoded bytes across all blocks and entries of a chunk.
  size_t max_total_decoded_bytes = 256_Mi;

  /// Maximum total number of log entries decoded from one chunk.
  size_t max_total_entries = 10'000'000;

  /// Optional cancellation token polled during block verification and decoding.
  folly::CancellationToken cancel_token = {};
};

/// Computes the standard RFC 3720 CRC32-Castagnoli (CRC32C) checksum.
auto crc32c(std::span<std::byte const> data) -> uint32_t;

/// Applies the Snappy framing checksum mask to a CRC32C value.
constexpr auto mask_snappy_crc32c(uint32_t crc) noexcept -> uint32_t {
  return ((crc >> 15) | (crc << 17)) + 0xa282ead8u;
}

/// Returns true when `data` begins with the RFC 1952 GZIP magic bytes.
auto is_gzip(std::span<std::byte const> data) noexcept -> bool;

/// Decompresses a GZIP stream while enforcing `max_output_bytes`.
auto decompress_gzip(std::span<std::byte const> input, size_t max_output_bytes
                                                       = 512_Mi)
  -> Result<std::vector<std::byte>, std::string>;

/// Decodes a Snappy-framed stream per the Snappy framing format specification.
auto decode_snappy_framed(std::span<std::byte const> input, bool verify = true,
                          size_t max_output_bytes = 256_Mi)
  -> Result<std::vector<std::byte>, std::string>;

/// Decodes a raw inner Loki MemChunk (versions 1 through 4).
auto decode_memchunk(std::span<std::byte const> input,
                     DecodeOptions const& options = {})
  -> Result<DecodedMemChunk, std::string>;

/// Decodes a complete Loki storage chunk object (outer Snappy-framed JSON
/// wrapper plus inner MemChunk).
auto decode_chunk(std::span<std::byte const> input, DecodeOptions const& options
                                                    = {})
  -> Result<DecodedChunk, std::string>;

} // namespace tenzir::plugins::loki
