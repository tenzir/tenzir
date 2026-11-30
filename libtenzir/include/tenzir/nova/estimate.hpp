//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/nova/array.hpp"
#include "tenzir/nova/bitmap.hpp"
#include "tenzir/nova/events.hpp"

#include <cstdint>

namespace tenzir::nova {

// The estimates below sum the logical sizes of values. They depend only on
// the data, not on how it is stored, so that the same events always yield the
// same number:
//
// - `null`: 0
// - `bool`: 1
// - `int`, `uint`, `float`, `duration`, `time`: 8
// - `ip`: 16
// - `subnet`: 17
// - `string`, `blob`, `secret`: their length in bytes
// - `list`: the sum of its elements
// - `record`: the sum of its field values
//
// Field names count nothing, and neither do absent rows and fields.

/// Estimates the size of the active rows of `events` in bytes. The metadata
/// of the events counts nothing.
auto estimate_bytes(Events const& events) -> uint64_t;

/// Estimates the size of the rows of `values` that `rows` selects.
auto estimate_bytes(Array<Data> const& values, storage::BitMap const& rows)
  -> uint64_t;

} // namespace tenzir::nova
