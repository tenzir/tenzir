//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/logql.hpp"

#include <tenzir/detail/assert.hpp>

#include <fmt/format.h>

#include <cstdint>

namespace tenzir::plugins::loki {

namespace {

auto is_space(char c) noexcept -> bool {
  return c == ' ' or c == '\t' or c == '\r' or c == '\n';
}

auto is_ident_start(char c) noexcept -> bool {
  return (c >= 'a' and c <= 'z') or (c >= 'A' and c <= 'Z') or c == '_';
}

auto is_ident_cont(char c) noexcept -> bool {
  return is_ident_start(c) or (c >= '0' and c <= '9');
}

auto hex_digit(char c) noexcept -> int {
  if (c >= '0' and c <= '9') {
    return c - '0';
  }
  if (c >= 'a' and c <= 'f') {
    return 10 + (c - 'a');
  }
  if (c >= 'A' and c <= 'F') {
    return 10 + (c - 'A');
  }
  return -1;
}

auto append_utf8(std::string& out, uint32_t cp) -> Result<void, std::string> {
  if (cp > 0x10ffffu or (cp >= 0xd800u and cp <= 0xdfffu)) {
    return Err{fmt::format("invalid Unicode code point U+{:04X}", cp)};
  }
  if (cp < 0x80u) {
    out.push_back(static_cast<char>(cp));
  } else if (cp < 0x800u) {
    out.push_back(static_cast<char>(0xc0u | (cp >> 6)));
    out.push_back(static_cast<char>(0x80u | (cp & 0x3fu)));
  } else if (cp < 0x10000u) {
    out.push_back(static_cast<char>(0xe0u | (cp >> 12)));
    out.push_back(static_cast<char>(0x80u | ((cp >> 6) & 0x3fu)));
    out.push_back(static_cast<char>(0x80u | (cp & 0x3fu)));
  } else {
    out.push_back(static_cast<char>(0xf0u | (cp >> 18)));
    out.push_back(static_cast<char>(0x80u | ((cp >> 12) & 0x3fu)));
    out.push_back(static_cast<char>(0x80u | ((cp >> 6) & 0x3fu)));
    out.push_back(static_cast<char>(0x80u | (cp & 0x3fu)));
  }
  return {};
}

class SelectorParser {
public:
  explicit SelectorParser(std::string_view input) : input_{input} {
  }

  auto skip_ws() -> void {
    while (pos_ < input_.size() and is_space(input_[pos_])) {
      ++pos_;
    }
  }

  auto eof() const noexcept -> bool {
    return pos_ >= input_.size();
  }

  auto peek() const noexcept -> char {
    return pos_ < input_.size() ? input_[pos_] : '\0';
  }

  auto rest_trimmed() const -> std::string_view {
    auto s = input_.substr(pos_);
    while (not s.empty() and is_space(s.front())) {
      s.remove_prefix(1);
    }
    while (not s.empty() and is_space(s.back())) {
      s.remove_suffix(1);
    }
    return s;
  }

  auto parse_quoted_string() -> Result<std::string, std::string> {
    if (eof()) {
      return Err{std::string{"expected string literal in LogQL selector"}};
    }
    if (peek() == '`') {
      ++pos_;
      auto start = pos_;
      while (pos_ < input_.size() and input_[pos_] != '`') {
        ++pos_;
      }
      if (eof()) {
        return Err{std::string{"unterminated backtick string in LogQL "
                               "selector"}};
      }
      auto result = std::string{input_.substr(start, pos_ - start)};
      ++pos_;
      return result;
    }
    if (peek() != '"') {
      return Err{
        fmt::format("expected quoted string literal, got `{}`", peek())};
    }
    ++pos_;
    auto out = std::string{};
    while (pos_ < input_.size()) {
      auto c = input_[pos_++];
      if (c == '"') {
        return out;
      }
      if (c == '\n') {
        return Err{std::string{"unterminated double-quoted string in LogQL "
                               "selector"}};
      }
      if (c != '\\') {
        out.push_back(c);
        continue;
      }
      if (eof()) {
        return Err{std::string{"unterminated escape sequence in LogQL "
                               "selector"}};
      }
      auto esc = input_[pos_++];
      switch (esc) {
        case 'a':
          out.push_back('\a');
          break;
        case 'b':
          out.push_back('\b');
          break;
        case 'f':
          out.push_back('\f');
          break;
        case 'n':
          out.push_back('\n');
          break;
        case 'r':
          out.push_back('\r');
          break;
        case 't':
          out.push_back('\t');
          break;
        case 'v':
          out.push_back('\v');
          break;
        case '\\':
          out.push_back('\\');
          break;
        case '"':
          out.push_back('"');
          break;
        case 'x': {
          TRY(auto val, parse_hex_escape(2));
          out.push_back(static_cast<char>(val));
          break;
        }
        case 'u': {
          TRY(auto cp, parse_hex_escape(4));
          TRY(append_utf8(out, cp));
          break;
        }
        case 'U': {
          TRY(auto cp, parse_hex_escape(8));
          TRY(append_utf8(out, cp));
          break;
        }
        default: {
          if (esc >= '0' and esc <= '7') {
            auto val = static_cast<uint32_t>(esc - '0');
            for (auto i = 0; i < 2; ++i) {
              if (eof() or input_[pos_] < '0' or input_[pos_] > '7') {
                return Err{std::string{"invalid octal escape in LogQL "
                                       "selector"}};
              }
              val = (val << 3) | static_cast<uint32_t>(input_[pos_++] - '0');
            }
            if (val > 0xffu) {
              return Err{std::string{"octal escape exceeds byte range in LogQL "
                                     "selector"}};
            }
            out.push_back(static_cast<char>(val));
            break;
          }
          return Err{fmt::format("unknown escape sequence `\\{}` in LogQL "
                                 "selector",
                                 esc)};
        }
      }
    }
    return Err{std::string{"unterminated double-quoted string in LogQL "
                           "selector"}};
  }

  auto parse_label_name() -> Result<std::string, std::string> {
    if (eof()) {
      return Err{std::string{"expected label name in LogQL selector"}};
    }
    if (peek() == '"') {
      return parse_quoted_string();
    }
    if (not is_ident_start(peek())) {
      return Err{fmt::format("invalid label name starting with `{}` in LogQL "
                             "selector",
                             peek())};
    }
    auto start = pos_;
    while (pos_ < input_.size() and is_ident_cont(input_[pos_])) {
      ++pos_;
    }
    return std::string{input_.substr(start, pos_ - start)};
  }

  auto parse_match_op() -> Result<MatchOp, std::string> {
    if (eof()) {
      return Err{std::string{"expected matcher operator (`=`, `!=`, `=~`, "
                             "`!~`) in LogQL selector"}};
    }
    auto c = input_[pos_++];
    if (c == '=') {
      if (not eof() and peek() == '~') {
        ++pos_;
        return MatchOp::regex_eq;
      }
      return MatchOp::eq;
    }
    if (c == '!') {
      if (eof()) {
        return Err{std::string{"incomplete `!` operator in LogQL selector"}};
      }
      auto next = input_[pos_++];
      if (next == '=') {
        return MatchOp::neq;
      }
      if (next == '~') {
        return MatchOp::regex_neq;
      }
      return Err{
        fmt::format("invalid matcher operator `!{}` in LogQL selector", next)};
    }
    return Err{fmt::format("expected matcher operator, got `{}` in LogQL "
                           "selector",
                           c)};
  }

  auto parse_line_filters(StreamSelector& selector)
    -> Result<void, std::string> {
    auto full_trailing = rest_trimmed();
    if (full_trailing.empty()) {
      return {};
    }
    selector.has_line_filter = true;
    selector.trailing_pipeline = std::string{full_trailing};
    while (true) {
      skip_ws();
      if (eof()) {
        return {};
      }
      if (input_.size() - pos_ < 2) {
        selector.has_unsupported_pipeline = true;
        return {};
      }
      auto op = Option<LineFilterOp>{};
      auto c0 = input_[pos_];
      auto c1 = input_[pos_ + 1];
      if (c0 == '|' and c1 == '=') {
        op = LineFilterOp::contains;
      } else if (c0 == '!' and c1 == '=') {
        op = LineFilterOp::not_contains;
      } else if (c0 == '|' and c1 == '~') {
        op = LineFilterOp::regex_eq;
      } else if (c0 == '!' and c1 == '~') {
        op = LineFilterOp::regex_neq;
      } else {
        selector.has_unsupported_pipeline = true;
        return {};
      }
      auto saved_pos = pos_;
      pos_ += 2;
      skip_ws();
      // Only plain string literals (`"..."` / `` `...` ``) are evaluated;
      // functions such as `ip(...)` or `or` chains are marked unsupported.
      if (eof() or (peek() != '"' and peek() != '`')) {
        pos_ = saved_pos;
        selector.has_unsupported_pipeline = true;
        return {};
      }
      TRY(auto pattern, parse_quoted_string());
      // Reject `or` / `,` after a line filter string as unsupported multi-branch
      // line filter syntax so we never partially evaluate a disjunction.
      auto after_str = pos_;
      skip_ws();
      if (not eof()
          and (peek() == ',' or input_.substr(pos_).starts_with("or"))) {
        auto rest = input_.substr(pos_);
        if (peek() == ',' or rest.size() == 2
            or (rest.size() > 2 and not is_ident_cont(rest[2]))) {
          pos_ = saved_pos;
          selector.has_unsupported_pipeline = true;
          return {};
        }
      }
      pos_ = after_str;
      TRY(auto lf, make_line_filter(*op, std::move(pattern)));
      selector.line_filters.push_back(std::move(lf));
    }
  }

  auto parse_selector(bool allow_trailing_pipeline)
    -> Result<StreamSelector, std::string> {
    skip_ws();
    if (eof() or peek() != '{') {
      return Err{std::string{"LogQL stream selector must start with `{`"}};
    }
    ++pos_;
    auto selector = StreamSelector{};
    skip_ws();
    if (not eof() and peek() == '}') {
      ++pos_;
    } else {
      while (true) {
        skip_ws();
        if (not eof() and peek() == '}') {
          ++pos_;
          break;
        }
        TRY(auto name, parse_label_name());
        skip_ws();
        TRY(auto op, parse_match_op());
        skip_ws();
        TRY(auto value, parse_quoted_string());
        TRY(auto matcher, make_matcher(std::move(name), op, std::move(value)));
        selector.matchers.push_back(std::move(matcher));
        skip_ws();
        if (not eof() and peek() == ',') {
          ++pos_;
          continue;
        }
        if (not eof() and peek() == '}') {
          ++pos_;
          break;
        }
        return Err{std::string{"expected `,` or `}` in LogQL stream selector"}};
      }
    }
    auto trailing = rest_trimmed();
    if (not trailing.empty()) {
      if (not allow_trailing_pipeline) {
        return Err{fmt::format("LogQL pipeline or line filter `{}` after "
                               "stream selector is not supported",
                               trailing)};
      }
      TRY(parse_line_filters(selector));
    }
    return selector;
  }

private:
  auto parse_hex_escape(size_t digits) -> Result<uint32_t, std::string> {
    auto value = uint32_t{0};
    for (auto i = size_t{0}; i < digits; ++i) {
      if (eof()) {
        return Err{std::string{"truncated hex escape in LogQL selector"}};
      }
      auto d = hex_digit(input_[pos_++]);
      if (d < 0) {
        return Err{std::string{"invalid hex escape in LogQL selector"}};
      }
      value = (value << 4) | static_cast<uint32_t>(d);
    }
    return value;
  }

  std::string_view input_;
  size_t pos_ = 0;
};

} // namespace

auto LabelMatcher::matches(std::string_view label_value) const -> bool {
  switch (op) {
    case MatchOp::eq:
      return label_value == value;
    case MatchOp::neq:
      return label_value != value;
    case MatchOp::regex_eq:
      TENZIR_ASSERT(regex != nullptr);
      return re2::RE2::FullMatch(label_value, *regex);
    case MatchOp::regex_neq:
      TENZIR_ASSERT(regex != nullptr);
      return not re2::RE2::FullMatch(label_value, *regex);
  }
  TENZIR_UNREACHABLE();
}

auto LineFilter::matches(std::string_view line) const -> bool {
  switch (op) {
    case LineFilterOp::contains:
      return line.find(pattern) != std::string_view::npos;
    case LineFilterOp::not_contains:
      return line.find(pattern) == std::string_view::npos;
    case LineFilterOp::regex_eq:
      TENZIR_ASSERT(regex != nullptr);
      return re2::RE2::PartialMatch(line, *regex);
    case LineFilterOp::regex_neq:
      TENZIR_ASSERT(regex != nullptr);
      return not re2::RE2::PartialMatch(line, *regex);
  }
  TENZIR_UNREACHABLE();
}

auto make_matcher(std::string name, MatchOp op, std::string value)
  -> Result<LabelMatcher, std::string> {
  auto matcher = LabelMatcher{
    .name = std::move(name),
    .op = op,
    .value = std::move(value),
    .regex = nullptr,
  };
  if (op == MatchOp::regex_eq or op == MatchOp::regex_neq) {
    auto opts = re2::RE2::Options{};
    opts.set_log_errors(false);
    opts.set_dot_nl(true);
    auto compiled = std::make_shared<re2::RE2>(matcher.value, opts);
    if (not compiled->ok()) {
      return Err{fmt::format("invalid regex `{}` for label `{}`: {}",
                             matcher.value, matcher.name, compiled->error())};
    }
    matcher.regex = std::move(compiled);
  }
  return matcher;
}

auto make_line_filter(LineFilterOp op, std::string pattern)
  -> Result<LineFilter, std::string> {
  auto filter = LineFilter{
    .op = op,
    .pattern = std::move(pattern),
    .regex = nullptr,
  };
  if (op == LineFilterOp::regex_eq or op == LineFilterOp::regex_neq) {
    auto opts = re2::RE2::Options{};
    opts.set_log_errors(false);
    // Upstream Loki compiles line filter regexes with Go `syntax.Perl` where
    // `.` does not match `\n` (unlike label matchers which set `DotNL = true`).
    opts.set_dot_nl(false);
    auto compiled = std::make_shared<re2::RE2>(filter.pattern, opts);
    if (not compiled->ok()) {
      return Err{fmt::format("invalid line filter regex `{}`: {}",
                             filter.pattern, compiled->error())};
    }
    filter.regex = std::move(compiled);
  }
  return filter;
}

auto StreamSelector::matches(std::span<Label const> labels) const -> bool {
  auto lookup = [&](std::string_view name) -> std::string_view {
    for (auto const& label : labels) {
      if (label.name == name) {
        return label.value;
      }
    }
    return {};
  };
  for (auto const& matcher : matchers) {
    if (not matcher.matches(lookup(matcher.name))) {
      return false;
    }
  }
  return true;
}

auto StreamSelector::matches_line(std::string_view line) const -> bool {
  for (auto const& lf : line_filters) {
    if (not lf.matches(line)) {
      return false;
    }
  }
  return true;
}

auto parse_stream_selector(std::string_view input, bool allow_trailing_pipeline)
  -> Result<StreamSelector, std::string> {
  auto parser = SelectorParser{input};
  return parser.parse_selector(allow_trailing_pipeline);
}

} // namespace tenzir::plugins::loki
