//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/nova/union_array.hpp"

namespace tenzir::nova {

/// Replaces rows in `old` with present rows from `new_`.
///
/// Structured arrays are merged column-wise. Only fundamental arrays
/// materialize values.
auto with_merged(MaskedArray<Array<Data>> const& old,
                 MaskedArray<Array<Data>> const& new_) -> Array<Data>;

} // namespace tenzir::nova
