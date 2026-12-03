//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: BSD-3-Clause

#pragma once

#include "tenzir/error.hpp"
#include "tenzir/nova/bitmap.hpp"
#include "tenzir/nova/fundamental_array.hpp"
#include "tenzir/nova/record_array.hpp"
#include "tenzir/result.hpp"

#include <cstddef>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::nova {

struct Events {
  struct Meta {
    Array<String> name;
    Array<Time> import_time;
    Array<Bool> internal;

    /// Metadata for `length` rows that carry no origin information: the given
    /// schema name, the epoch as import time, and not internal. Every field is
    /// a constant, so this costs one allocation regardless of `length`.
    static auto make_empty(storage::Index length, std::string_view name
                                                  = "tenzir.unknown") -> Meta;
  };

  /// An empty batch. Exists only because CAF's type registry
  /// default-constructs every registered type; prefer the constructor below.
  Events() = default;
  Events(Array<Record> data, storage::BitMap mask, Meta meta);

  Array<Record> data = Array<Record>::make_empty(0);
  storage::BitMap mask = storage::BitMap{0, false};
  Meta meta = Meta::make_empty(0);

  /// The physical number of rows in `data` and `mask`.
  auto length() const noexcept -> storage::Index {
    return data.length();
  }

  /// The number of rows selected by `mask`.
  auto active_count() const noexcept -> storage::Index {
    return mask.true_count();
  }

  /// Approximate bytes of the rows selected by `mask`, for throughput metrics.
  auto approx_active_bytes() const noexcept -> std::size_t;

  /// Approximate memory this batch keeps alive, for memory accounting.
  auto approx_held_storage() const noexcept -> std::size_t;
};

/// Bitz is only materialized when an inspector serializes an event message.
/// Messages carry an unframed payload, or a sequence of TNZ2 frames when the
/// batch needs splitting. Decoding reassembles frames into one event batch.
auto encode_events(Events const& events)
  -> Result<std::vector<std::byte>, std::string>;
auto decode_events(std::span<std::byte const> payload)
  -> Result<Events, std::string>;

/// The errors that `inspect` reports when events fail to encode or decode.
/// They carry a diagnostic, so that the requester of a message that failed to
/// cross a process boundary can emit the reason.
auto events_encode_error(std::string reason) -> caf::error;
auto events_decode_error(std::string reason) -> caf::error;

template <class Inspector>
auto inspect(Inspector& f, Events& events) -> bool {
  auto payload = std::vector<std::byte>{};
  if constexpr (not Inspector::is_loading) {
    auto encoded = encode_events(events);
    if (not encoded) {
      f.set_error(events_encode_error(std::move(encoded).unwrap_err()));
      return false;
    }
    payload = std::move(encoded).unwrap();
  }
  if (not f.object(events).fields(f.field("payload", payload))) {
    return false;
  }
  if constexpr (Inspector::is_loading) {
    auto decoded = decode_events(payload);
    if (not decoded) {
      f.set_error(events_decode_error(std::move(decoded).unwrap_err()));
      return false;
    }
    events = std::move(decoded).unwrap();
  }
  return true;
}

} // namespace tenzir::nova
