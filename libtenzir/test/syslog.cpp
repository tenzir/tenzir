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
}

TEST("RFC 3164 message parser keeps the header on the first line") {
  struct expected {
    std::string_view input;
    Option<std::string> host;
    Option<std::string> tag;
    Option<std::string> process_id;
    std::string_view content;
  };
  auto const cases = std::vector<expected>{
    // Fields after a line break belong to the content.
    {"<34>Oct 11 22:14:15 host\nsu: msg", None{}, None{}, None{},
     "host\nsu: msg"},
    {"<34>Oct 11 22:14:15\nhost su: msg", None{}, None{}, None{},
     "\nhost su: msg"},
    {"<34>Oct 11 22:14:15 host \r\nsu[42]: msg", "host", None{}, None{},
     "\r\nsu[42]: msg"},
    // A tag on the first line keeps the line break in the content.
    {"<34>Oct 11 22:14:15 host su[42]:\r\nnext", "host", "su", "42",
     "\r\nnext"},
    // Trailing line endings stay in the content.
    {"<34>Oct 11 22:14:15 host su: msg\r", "host", "su", None{}, "msg\r"},
    {"<34>Oct 11 22:14:15 host su:\r\n", "host", "su", None{}, "\r\n"},
    {"<34>Oct 11 22:14:15 host\r\n", None{}, None{}, None{}, "host\r\n"},
    {"<34>Oct 11 22:14:15 host su:\tmsg", "host", "su", None{}, "msg"},
  };
  for (auto const& c : cases) {
    auto msg = plugins::syslog::legacy_message{};
    auto const* f = c.input.begin();
    auto const* const l = c.input.end();
    REQUIRE(plugins::syslog::legacy_message_parser{}.parse(f, l, msg));
    CHECK(f == l);
    CHECK_EQUAL(msg.timestamp, std::string{"Oct 11 22:14:15"});
    CHECK_EQUAL(msg.host, c.host);
    CHECK_EQUAL(msg.tag, c.tag);
    CHECK_EQUAL(msg.process_id, c.process_id);
    CHECK_EQUAL(msg.content, std::string{c.content});
  }
  // The PRI and the timestamp must sit on the first line as well.
  for (auto input : {"<34>\nOct 11 22:14:15 host su: msg",
                     "<34>Oct\n11 22:14:15 host su: msg",
                     "<34>Oct 11\n22:14:15 host su: msg"}) {
    auto line = std::string_view{input};
    auto msg = plugins::syslog::legacy_message{};
    auto const* f = line.begin();
    CHECK(
      not plugins::syslog::legacy_message_parser{}.parse(f, line.end(), msg));
  }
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
