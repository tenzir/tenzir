//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/logql.hpp"

#include <tenzir/test/test.hpp>

#include <vector>

using namespace tenzir;
using namespace tenzir::plugins::loki;

TEST("parse and evaluate LogQL stream selectors") {
  auto sel = parse_stream_selector(
    R"( { app="nginx", env!="dev", host=~"web-[0-9]+", region!~`us-east-.*`, } )");
  REQUIRE(sel.is_ok());
  CHECK(not sel.unwrap().has_line_filter);
  REQUIRE_EQUAL(sel.unwrap().matchers.size(), size_t{4});
  auto matching = std::vector<Label>{
    {.name = "app", .value = "nginx"},
    {.name = "env", .value = "prod"},
    {.name = "host", .value = "web-42"},
    {.name = "region", .value = "eu-central-1"},
  };
  CHECK(sel.unwrap().matches(matching));
  // Missing `env` matches `env!="dev"`, missing `host` fails
  // `host=~"web-[0-9]+"`.
  auto missing_env = std::vector<Label>{
    {.name = "app", .value = "nginx"},
    {.name = "host", .value = "web-1"},
  };
  CHECK(sel.unwrap().matches(missing_env));
  auto wrong_host = std::vector<Label>{
    {.name = "app", .value = "nginx"},
    {.name = "host", .value = "web-1-extra"},
  };
  // Anchored regex: "web-1-extra" must NOT match `web-[0-9]+`.
  CHECK(not sel.unwrap().matches(wrong_host));
  // Escapes and quoted UTF-8 label names.
  auto esc = parse_stream_selector(
    R"({"http.path"="a\nb\"\\\x41\u00e9", raw=`a\nb`})");
  REQUIRE(esc.is_ok());
  REQUIRE_EQUAL(esc.unwrap().matchers.size(), size_t{2});
  CHECK_EQUAL(esc.unwrap().matchers[0].name, "http.path");
  CHECK_EQUAL(esc.unwrap().matchers[0].value, "a\nb\"\\A\xc3\xa9");
  CHECK_EQUAL(esc.unwrap().matchers[1].value, R"(a\nb)");
  // Empty selector matches any label set.
  auto empty_sel = parse_stream_selector("{}");
  REQUIRE(empty_sel.is_ok());
  CHECK(empty_sel.unwrap().matches(matching));
  CHECK(empty_sel.unwrap().matches({}));
}

TEST("LogQL trailing line filter detection and error cases") {
  auto strict = parse_stream_selector(R"({app="nginx"} |= "error")", false);
  CHECK(strict.is_err());
  auto lenient = parse_stream_selector(
    R"({app="nginx"} |= "error" != "ignore" |~ "code=[45][0-9]{2}" !~ "health")",
    true);
  REQUIRE(lenient.is_ok());
  CHECK(lenient.unwrap().has_line_filter);
  CHECK(not lenient.unwrap().has_unsupported_pipeline);
  REQUIRE_EQUAL(lenient.unwrap().line_filters.size(), size_t{4});
  CHECK(lenient.unwrap().matches_line("error code=500 timeout"));
  CHECK(not lenient.unwrap().matches_line("error code=500 ignore"));
  CHECK(not lenient.unwrap().matches_line("error code=200 ok"));
  CHECK(not lenient.unwrap().matches_line("error code=500 health"));
  auto unsup_stage
    = parse_stream_selector(R"({app="nginx"} |= "err" | json)", true);
  REQUIRE(unsup_stage.is_ok());
  CHECK(unsup_stage.unwrap().has_line_filter);
  CHECK(unsup_stage.unwrap().has_unsupported_pipeline);
  auto unsup_or = parse_stream_selector(R"({app="nginx"} |= "a" or "b")", true);
  REQUIRE(unsup_or.is_ok());
  CHECK(unsup_or.unwrap().has_unsupported_pipeline);
  // Syntax and invalid regex errors.
  CHECK(parse_stream_selector("app=\"nginx\"").is_err());
  CHECK(parse_stream_selector("{app=}").is_err());
  CHECK(parse_stream_selector("{app=\"unterminated}").is_err());
  CHECK(parse_stream_selector("{app=~\"[invalid\"}").is_err());
  CHECK(parse_stream_selector("{app!\"x\"}").is_err());
}

TEST("LogQL line filter regexes use DotNL=false while label matchers use "
     "DotNL=true") {
  // Upstream Loki compiles line filters with Go syntax.Perl (DotNL=false).
  auto lf_eq = parse_stream_selector(R"({app="nginx"} |~ "a.b")", true);
  REQUIRE(lf_eq.is_ok());
  CHECK(not lf_eq.unwrap().matches_line("a\nb"));
  CHECK(lf_eq.unwrap().matches_line("aXb"));
  auto lf_neq = parse_stream_selector(R"({app="nginx"} !~ "a.b")", true);
  REQUIRE(lf_neq.is_ok());
  CHECK(lf_neq.unwrap().matches_line("a\nb"));
  CHECK(not lf_neq.unwrap().matches_line("aXb"));
  // Inline `(?s)` enables dot-matches-newline explicitly.
  auto lf_dotall = parse_stream_selector(R"({app="nginx"} |~ "(?s)a.b")", true);
  REQUIRE(lf_dotall.is_ok());
  CHECK(lf_dotall.unwrap().matches_line("a\nb"));
  // Label matchers (`=~` / `!~`) keep Prometheus DotNL=true semantics.
  auto lbl_eq = parse_stream_selector(R"({msg=~"a.b"})");
  REQUIRE(lbl_eq.is_ok());
  auto ml_labels = std::vector<Label>{{.name = "msg", .value = "a\nb"}};
  CHECK(lbl_eq.unwrap().matches(ml_labels));
}
