//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/result.hpp>
#include <tenzir/try.hpp>

#include <fmt/format.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace tenzir::plugins::loki {

inline constexpr auto max_varint64_bytes = size_t{10};
inline constexpr auto max_varint32_bytes = size_t{5};

inline auto to_u8(std::byte b) noexcept -> uint8_t {
  return std::to_integer<uint8_t>(b);
}

inline auto read_be16(std::span<std::byte const> bytes) noexcept -> uint16_t {
  TENZIR_ASSERT(bytes.size() >= 2);
  return static_cast<uint16_t>((uint16_t{to_u8(bytes[0])} << 8)
                               | uint16_t{to_u8(bytes[1])});
}

inline auto read_be32(std::span<std::byte const> bytes) noexcept -> uint32_t {
  TENZIR_ASSERT(bytes.size() >= 4);
  return (uint32_t{to_u8(bytes[0])} << 24) | (uint32_t{to_u8(bytes[1])} << 16)
         | (uint32_t{to_u8(bytes[2])} << 8) | uint32_t{to_u8(bytes[3])};
}

inline auto read_be64(std::span<std::byte const> bytes) noexcept -> uint64_t {
  TENZIR_ASSERT(bytes.size() >= 8);
  return (uint64_t{read_be32(bytes)} << 32)
         | uint64_t{read_be32(bytes.subspan(4))};
}

inline auto read_le16(std::span<std::byte const> bytes) noexcept -> uint16_t {
  TENZIR_ASSERT(bytes.size() >= 2);
  return static_cast<uint16_t>(uint16_t{to_u8(bytes[0])}
                               | (uint16_t{to_u8(bytes[1])} << 8));
}

inline auto read_le24(std::span<std::byte const> bytes) noexcept -> uint32_t {
  TENZIR_ASSERT(bytes.size() >= 3);
  return uint32_t{to_u8(bytes[0])} | (uint32_t{to_u8(bytes[1])} << 8)
         | (uint32_t{to_u8(bytes[2])} << 16);
}

inline auto read_le32(std::span<std::byte const> bytes) noexcept -> uint32_t {
  TENZIR_ASSERT(bytes.size() >= 4);
  return uint32_t{to_u8(bytes[0])} | (uint32_t{to_u8(bytes[1])} << 8)
         | (uint32_t{to_u8(bytes[2])} << 16)
         | (uint32_t{to_u8(bytes[3])} << 24);
}

inline auto read_le64(std::span<std::byte const> bytes) noexcept -> uint64_t {
  TENZIR_ASSERT(bytes.size() >= 8);
  return uint64_t{read_le32(bytes)}
         | (uint64_t{read_le32(bytes.subspan(4))} << 32);
}

/// Bounds-checked sequential cursor over a byte buffer for decoding Loki
/// chunks and TSDB index sections.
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
    for (auto i = size_t{0}; i < max_varint64_bytes; ++i) {
      if (pos_ >= bytes_.size()) {
        return Err{std::string{"truncated unsigned varint"}};
      }
      auto byte = to_u8(bytes_[pos_++]);
      if (i == max_varint64_bytes - 1 and byte > 1) {
        return Err{std::string{"unsigned varint overflows 64 bits"}};
      }
      if (byte < 0x80u) {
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

  auto read_uvarint_string() -> Result<std::string, std::string> {
    TRY(auto len, read_uvarint64());
    if (len > remaining()) {
      return Err{fmt::format("string length {} exceeds remaining {} bytes", len,
                             remaining())};
    }
    return read_string(tenzir::detail::narrow<size_t>(len));
  }

private:
  std::span<std::byte const> bytes_;
  size_t pos_ = 0;
};

} // namespace tenzir::plugins::loki
