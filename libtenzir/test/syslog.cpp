//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/detail/syslog.hpp"

#include "tenzir/test/test.hpp"

namespace tenzir {

TEST("RFC 5424 message parser accepts an empty message") {
  auto line = std::string{
    "<34>1 2003-10-11T22:14:15.003Z host app - - [sd@1 a=\"1\"] "};
  auto msg = plugins::syslog::message{};
  auto f = line.begin();
  auto l = line.end();
  REQUIRE(plugins::syslog::message_parser{}.parse(f, l, msg));
  CHECK(f == l);
  REQUIRE(msg.msg.has_value());
  CHECK(msg.msg->empty());
}

TEST("RFC 3164 message parser accepts a tag without a colon") {
  auto parse = [](std::string_view line) {
    auto msg = plugins::syslog::legacy_message{};
    auto const* f = line.begin();
    auto const* const l = line.end();
    REQUIRE(plugins::syslog::legacy_message_parser{}.parse(f, l, msg));
    CHECK(f == l);
    return msg;
  };
  auto const header = std::string{"<34>Oct 11 22:14:15 host "};
  auto msg = parse(header + "app[42] text");
  REQUIRE(msg.tag.is_some());
  CHECK_EQUAL(*msg.tag, std::string{"app"});
  REQUIRE(msg.process_id.is_some());
  CHECK_EQUAL(*msg.process_id, std::string{"42"});
  CHECK_EQUAL(msg.content, std::string{"text"});
  msg = parse(header + "app échec");
  REQUIRE(msg.tag.is_some());
  CHECK_EQUAL(*msg.tag, std::string{"app"});
  CHECK_EQUAL(msg.content, std::string{"échec"});
  // A hostname never contains `[`.
  msg = parse("<34>Oct 11 22:14:15 app[42] text");
  CHECK(msg.host.is_none());
  REQUIRE(msg.tag.is_some());
  CHECK_EQUAL(*msg.tag, std::string{"app"});
  REQUIRE(msg.process_id.is_some());
  CHECK_EQUAL(*msg.process_id, std::string{"42"});
  CHECK_EQUAL(msg.content, std::string{"text"});
  // A failed attempt must not leave a partial tag or process ID behind, and
  // the tag must end on the first line.
  for (auto content : {"app[42]text", "[42] text", "42 text", "text",
                       "échec text", "app\n text", "app \n text"}) {
    msg = parse(header + content);
    CHECK(msg.tag.is_none());
    CHECK(msg.process_id.is_none());
    CHECK_EQUAL(msg.content, std::string{content});
  }
  // The tag must also start on the first line.
  msg = parse("<34>Oct 11 22:14:15 host\nstack trace");
  CHECK(msg.tag.is_none());
  CHECK_EQUAL(msg.content, std::string{"stack trace"});
}

TEST("syslog builder keeps pending multiline state when flushing committed "
     "rows") {
  auto dh = null_diagnostic_handler{};
  auto opts = multi_series_builder::options{};
  auto builder = plugins::syslog::syslog_builder{
    plugins::syslog::infuse_new_schema(opts), dh};

  auto line = std::string{"<165>1 2023-01-01T00:00:00Z host app 123 - - First"};
  auto msg = plugins::syslog::message{};
  auto f = line.begin();
  auto l = line.end();
  REQUIRE(plugins::syslog::message_parser{}.parse(f, l, msg));

  builder.add_new({std::move(msg), 1});
  REQUIRE(builder.last_message.is_some());
  CHECK_EQUAL(builder.last_message->line_count, size_t{1});

  // This mirrors read_syslog::prepare_snapshot: flush committed builder rows
  // without finalizing pending multiline state.
  auto slices = builder.builder.finalize_as_table_slice();
  CHECK(slices.empty());
  REQUIRE(builder.last_message.is_some());

  CHECK(builder.add_line_to_latest("stack trace continuation"));
  CHECK_EQUAL(builder.last_message->line_count, size_t{2});
  REQUIRE(builder.last_message->parsed.msg.has_value());
  CHECK_EQUAL(*builder.last_message->parsed.msg,
              std::string{"First\nstack trace continuation"});
}

} // namespace tenzir
