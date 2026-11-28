//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/nova/fundamental_array.hpp"
#include "tenzir/nova/union_array.hpp"

namespace tenzir::nova {

/// Computes a stable structural type fingerprint for every selected row.
/// Rows outside `mask` have unspecified values. This is the `schema_id` that
/// `measure` and the serve endpoints report, and what `type_id` returns.
auto type_id(Array<Data> const& array, storage::BitMap const& mask)
  -> Array<String>;

} // namespace tenzir::nova
