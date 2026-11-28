//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/hash/openssl.hpp"

namespace tenzir {

/// The [MD5](https://en.wikipedia.org/wiki/MD5) hash algorithm powered by
/// OpenSSL's EVP hashing facilities.
using md5 = openssl::hash<openssl::algorithm::md5>;
using hmac_md5 = openssl::hmac<openssl::algorithm::md5>;

} // namespace tenzir
