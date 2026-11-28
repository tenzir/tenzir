//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <istream>
#include <string>

namespace tenzir::detail {

/// Appends the next line from `is` to `out`, treating `\n`, `\r\n`, and `\r`
/// as line terminators and consuming the terminator without storing it.
inline auto absorb_line(std::istream& is, std::string& out) -> std::istream& {
  using traits = std::istream::traits_type;
  auto const sentry = std::istream::sentry{is, true};
  if (not sentry) {
    return is;
  }
  auto* const buf = is.rdbuf();
  if (buf == nullptr) {
    is.setstate(std::ios::eofbit | std::ios::failbit);
    return is;
  }
  auto extracted = false;
  while (out.size() < out.max_size()) {
    auto const next = buf->sbumpc();
    if (traits::eq_int_type(next, traits::eof())) {
      is.setstate(extracted ? std::ios::eofbit
                            : (std::ios::eofbit | std::ios::failbit));
      return is;
    }
    auto const ch = traits::to_char_type(next);
    if (ch == '\n') {
      return is;
    }
    if (ch == '\r') {
      auto const peek = buf->sgetc();
      if (not traits::eq_int_type(peek, traits::eof())
          and traits::to_char_type(peek) == '\n') {
        buf->sbumpc();
      }
      return is;
    }
    out.push_back(ch);
    extracted = true;
  }
  is.setstate(std::ios::failbit);
  return is;
}

} // namespace tenzir::detail
