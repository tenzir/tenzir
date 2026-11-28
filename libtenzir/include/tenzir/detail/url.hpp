//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <boost/url/url.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>

template <>
struct fmt::formatter<boost::urls::url> : fmt::ostream_formatter {};

template <>
struct fmt::formatter<boost::urls::url_view> : fmt::ostream_formatter {};
