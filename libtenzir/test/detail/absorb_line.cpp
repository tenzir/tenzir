//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/detail/absorb_line.hpp>
#include <tenzir/test/test.hpp>

#include <sstream>
#include <string>

using namespace tenzir::detail;

TEST("reads LF, CRLF, and CR line endings") {
  auto input = std::istringstream{"alpha\nbeta\r\ngamma\rdelta"};
  auto line = std::string{};
  CHECK(static_cast<bool>(absorb_line(input, line)));
  CHECK_EQUAL(line, "alpha");
  line.clear();
  CHECK(static_cast<bool>(absorb_line(input, line)));
  CHECK_EQUAL(line, "beta");
  line.clear();
  CHECK(static_cast<bool>(absorb_line(input, line)));
  CHECK_EQUAL(line, "gamma");
  line.clear();
  CHECK(static_cast<bool>(absorb_line(input, line)));
  CHECK_EQUAL(line, "delta");
  CHECK(input.eof());
  CHECK(not input.fail());
  line.clear();
  CHECK(not static_cast<bool>(absorb_line(input, line)));
  CHECK(input.eof());
  CHECK(input.fail());
}

TEST("appends to preexisting output buffer") {
  auto input = std::istringstream{"world\r\n"};
  auto line = std::string{"hello "};
  CHECK(static_cast<bool>(absorb_line(input, line)));
  CHECK_EQUAL(line, "hello world");
}

TEST("handles empty lines and consecutive CR terminators") {
  auto input = std::istringstream{"\n\r\n\r\r\nend\r"};
  auto line = std::string{};
  for (auto i = 0; i < 4; ++i) {
    CHECK(static_cast<bool>(absorb_line(input, line)));
    CHECK_EQUAL(line, "");
  }
  CHECK(static_cast<bool>(absorb_line(input, line)));
  CHECK_EQUAL(line, "end");
  line.clear();
  CHECK(not static_cast<bool>(absorb_line(input, line)));
  CHECK(input.eof());
  CHECK(input.fail());
}

TEST("sets eofbit and failbit on empty stream") {
  auto input = std::istringstream{""};
  auto line = std::string{};
  CHECK(not static_cast<bool>(absorb_line(input, line)));
  CHECK(input.eof());
  CHECK(input.fail());
  CHECK_EQUAL(line, "");
}
