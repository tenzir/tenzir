//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2021 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/hash/concepts.hpp"
#include "tenzir/hash/xxhash.hpp"

namespace tenzir {

/// The default hash algorithm.
using default_hash = xxh3_64;

// To avoid performance regression, the default hash algorithm in Tenzir must
// support both incremental and oneshot hashing.
static_assert(oneshot_hash<default_hash> and incremental_hash<default_hash>);

} // namespace tenzir
