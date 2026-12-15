//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/storage/fwd.hpp"

#include <string>
#include <utility>

namespace tenzir::storage::detail {

/// Return the scheme and host chosen by the SDK for a bucket, for proxy
/// selection before opening a client dedicated to that bucket.
auto s3_connect_target(S3Config const& config, std::string const& bucket)
  -> std::pair<std::string, std::string>;

} // namespace tenzir::storage::detail
