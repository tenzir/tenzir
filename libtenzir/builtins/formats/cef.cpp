//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/async.hpp>
#include <tenzir/async/pusher.hpp>
#include <tenzir/box.hpp>
#include <tenzir/concept/convertible/to.hpp>
#include <tenzir/concept/parseable/numeric.hpp>
#include <tenzir/concept/parseable/tenzir/data.hpp>
#include <tenzir/concept/parseable/to.hpp>
#include <tenzir/data.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/string.hpp>
#include <tenzir/error.hpp>
#include <tenzir/metered_push.hpp>
#include <tenzir/module.hpp>
#include <tenzir/multi_series_builder.hpp>
#include <tenzir/multi_series_builder_argument_parser.hpp>
#include <tenzir/nova/bitmap_iteration.hpp>
#include <tenzir/nova/event_builder.hpp>
#include <tenzir/nova/fundamental_array_builder.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/read_detection.hpp>
#include <tenzir/series_builder.hpp>
#include <tenzir/tql2/plugin.hpp>
#include <tenzir/type.hpp>
#include <tenzir/view.hpp>
#include <tenzir/view3.hpp>

#include <caf/error.hpp>
#include <caf/expected.hpp>
#include <fmt/format.h>

#include <array>
#include <concepts>
#include <istream>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

namespace tenzir::plugins::cef {

namespace {

/// Unescapes CEF string data containing \r, \n, \\, and \=.
auto unescape(std::string_view::iterator begin, std::string_view::iterator end,
              std::back_insert_iterator<std::string> out)
  -> std::string_view::iterator {
  TENZIR_UNUSED(end);
  TENZIR_ASSERT_EXPENSIVE(*std::prev(begin) == '\\');
  TENZIR_ASSERT_EXPENSIVE(begin < end);
  switch (*begin) {
    case 'n': {
      out = '\n';
      return ++begin;
    }
    case 'r': {
      out = '\n';
      return ++begin;
    }
    case '=': {
      out = '=';
      return ++begin;
    }
    case '\\': {
      out = '\\';
      return ++begin;
    }
  }
  return begin;
}

auto unescape_string(std::string_view in) -> std::string {
  auto result = std::string{};
  result.reserve(in.size());
  for (auto it = in.begin(); it != in.end(); ++it) {
    if (*it == '\\' and it < in.end() - 1) {
      auto start = it + 1;
      auto end = unescape(start, in.end(), std::back_inserter(result));
      if (end != start) {
        continue;
      }
    }
    result += *it;
  }
  return result;
}

/// Checks whether a character is valid in a CEF extension key name.
/// The spec says alphanumeric, but real-world producers commonly use
/// underscores, dots, and hyphens.
auto is_cef_key_char(char c) -> bool {
  return std::isalnum(static_cast<unsigned char>(c)) or c == '_' or c == '.'
         or c == '-';
}

/// Unescapes a CEF extension value, removing surrounding double quotes if
/// present. Fast path avoids allocation when there are no special characters.
auto cef_unescape_value(std::string_view text) -> std::string {
  text = detail::trim(text);
  auto is_quoted
    = text.size() >= 2 and text.front() == '"' and text.back() == '"';
  if (is_quoted) {
    text.remove_prefix(1);
    text.remove_suffix(1);
  }
  // Fast path: no backslashes means no escaping needed.
  if (text.find('\\') == text.npos) {
    return std::string{text};
  }
  auto result = std::string{};
  result.reserve(text.size());
  for (size_t i = 0; i < text.size(); ++i) {
    if (text[i] == '\\' and i + 1 < text.size()) {
      switch (text[i + 1]) {
        case 'n':
          result += '\n';
          ++i;
          continue;
        case 'r':
          result += '\r';
          ++i;
          continue;
        case '=':
          result += '=';
          ++i;
          continue;
        case '\\':
          result += '\\';
          ++i;
          continue;
        case '"':
          result += '"';
          ++i;
          continue;
        default:
          break;
      }
    }
    result += text[i];
  }
  return result;
}

/// Parses the CEF extension field as a sequence of key-value pairs in a single
/// pass over the input. Tracks quoting (double quotes only) and backslash
/// escaping inline rather than delegating to the generic
/// quoting_escaping_policy machinery.
///
/// The algorithm finds '=' separators and uses the heuristic that a real
/// separator must be preceded by whitespace + a valid key name, to distinguish
/// from unescaped '=' embedded in values (e.g., DN strings "CN=foo,O=bar").
auto parse_extension_values(std::string_view ext, auto&& emit_pair)
  -> Option<diagnostic> {
  if (ext.empty()) {
    return {};
  }
  // Single pass: scan for unescaped, unquoted '=' characters.
  auto in_quotes = false;
  size_t i = 0;
  // Find the first '=' — this is always a real separator.
  for (; i < ext.size(); ++i) {
    auto c = ext[i];
    if (c == '\\') {
      ++i;
      continue;
    }
    if (c == '"') {
      in_quotes = not in_quotes;
      continue;
    }
    if (c == '=' and not in_quotes) {
      break;
    }
  }
  if (i >= ext.size()) {
    return diagnostic::warning(
             "extension field did not contain a key-value separator")
      .done();
  }
  auto current_key = unescape_string(detail::trim(ext.substr(0, i)));
  auto value_start = i + 1;
  ++i;
  // Scan the rest for subsequent separator '=' characters.
  for (; i < ext.size(); ++i) {
    auto c = ext[i];
    if (c == '\\') {
      ++i;
      continue;
    }
    if (c == '"') {
      in_quotes = not in_quotes;
      continue;
    }
    if (c != '=' or in_quotes) {
      continue;
    }
    // Found an unescaped, unquoted '=' at position i.
    // Check if this is a real key-value separator by looking backward for
    // whitespace followed by a valid key name.
    // Find the last whitespace before this '=' (searching within the value).
    for (auto j = i - 1; j >= value_start; --j) {
      if (ext[j] != ' ' and ext[j] != '\t') {
        continue;
      }
      // Validate key candidate: ext[j+1 .. i)
      auto key_candidate = ext.substr(j + 1, i - j - 1);
      auto valid_key = not key_candidate.empty();
      for (auto ch : key_candidate) {
        if (not is_cef_key_char(ch)) {
          valid_key = false;
          break;
        }
      }
      if (not valid_key) {
        continue;
      }
      // This is a real separator. Emit the previous key-value pair.
      auto raw_value = ext.substr(value_start, j - value_start);
      emit_pair(std::move(current_key), cef_unescape_value(raw_value));
      current_key = unescape_string(detail::trim(key_candidate));
      value_start = i + 1;
      break;
    }
    // If no whitespace was found before this '=', it's not a real separator
    // (e.g., "CN=foo" inside a DN value). Skip it.
  }
  // Emit the final key-value pair.
  auto raw_value = ext.substr(value_start);
  emit_pair(std::move(current_key), cef_unescape_value(raw_value));
  return {};
}

auto parse_extension(std::string_view ext, auto builder) -> Option<diagnostic> {
  return parse_extension_values(ext, [&](std::string key, std::string value) {
    if constexpr (detail::multi_series_builder::has_unflattened_field<
                    decltype(builder)>) {
      builder.unflattened_field(key).data_unparsed(std::move(value));
    } else {
      auto field = builder.field(key);
      auto parsed = detail::data_builder::best_effort_parser(value);
      if (parsed) {
        field.data(*parsed);
      } else {
        field.data(std::move(value));
      }
    }
  });
}

[[nodiscard]] auto parse_line(std::string_view line, location loc, auto& msb)
  -> Option<diagnostic> {
  using namespace std::string_view_literals;
  auto fields = detail::split_escaped(line, "|", "\\", 8);
  if (fields.size() < 7 or fields.size() > 8) {
    return diagnostic::warning("incorrect field count in CEF event")
      .primary(loc)
      .done();
  }
  if (not fields[0].starts_with("CEF:")) {
    return diagnostic::warning("invalid CEF header")
      .primary(loc)
      .note("header does not start with `CEF:`")
      .done();
  }
  int64_t version;
  auto [ptr, ec] = std::from_chars(
    fields[0].c_str() + 4, fields[0].c_str() + fields[0].size(), version);
  if (ec != std::errc{}) {
    return diagnostic::warning("invalid CEF header")
      .primary(loc)
      .note("failed to parse CEF version")
      .done();
  }
  auto r = msb.record();
  r.field("cef_version").data(version);
  r.field("device_vendor").data(std::move(fields[1]));
  r.field("device_product").data(std::move(fields[2]));
  r.field("device_version").data(std::move(fields[3]));
  r.field("signature_id").data(std::move(fields[4]));
  r.field("name").data(std::move(fields[5]));
  r.field("severity").data(std::move(fields[6]));
  if (fields.size() == 8) {
    auto d = parse_extension(fields[7], r.field("extension").record());
    if (d) {
      msb.remove_last();
      return d;
    }
  }
  return {};
}

struct ReadCefArgs {
  multi_series_builder::options msb_options;
  location operator_location = location::unknown;
  OptimizationArgs<opt::Order> optimization = {};
};

class ReadCef final : public Operator<chunk_ptr, table_slice> {
public:
  explicit ReadCef(ReadCefArgs args) : args_{std::move(args)} {
    if (args_.msb_options.settings.default_schema_name.empty()) {
      args_.msb_options.settings.default_schema_name = "cef.event";
    }
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    dh_.emplace(std::in_place, ctx.dh(), [this](diagnostic d) {
      if (args_.operator_location) {
        auto replaced_unknown_location = false;
        for (auto& annotation : d.annotations) {
          if (annotation.source) {
            continue;
          }
          annotation.source = args_.operator_location;
          replaced_unknown_location = true;
        }
        if (not replaced_unknown_location and d.annotations.empty()) {
          d.annotations.emplace(d.annotations.begin(), true, "",
                                args_.operator_location);
        }
      }
      d.notes.emplace(d.notes.begin(), diagnostic_note_kind::note,
                      fmt::format("line {}", line_counter_));
      return d;
    });
    args_.msb_options.settings.ordered
      = args_.optimization.order == EventOrder::ordered;
    msb_ = multi_series_builder{args_.msb_options, *dh_};
    co_return;
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_await pusher_.wait();
    co_return {};
  }

  auto process_task(Any, Push<table_slice>& push, OpCtx&)
    -> Task<void> override {
    TENZIR_ASSERT(msb_);
    co_await pusher_.push(msb_->yield_ready_as_table_slice(), push);
  }

  auto process(chunk_ptr input, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    TENZIR_UNUSED(ctx);
    TENZIR_ASSERT(msb_);
    auto& dh = **dh_;
    auto const* begin = reinterpret_cast<char const*>(input->data());
    auto const* const end = begin + input->size();
    auto ready = series_builder::YieldReadyResult{};
    if (ended_on_carriage_return_ and *begin == '\n') {
      ++begin;
    }
    ended_on_carriage_return_ = false;
    for (auto const* current = begin; current != end; ++current) {
      if (*current != '\n' and *current != '\r') {
        continue;
      }
      if (buffer_.empty()) {
        process_line({begin, current}, dh);
      } else {
        buffer_.append(begin, current);
        process_line(buffer_, dh);
        buffer_.clear();
      }
      ready.merge(msb_->yield_ready_as_table_slice());
      if (*current == '\r') {
        if (current + 1 == end) {
          ended_on_carriage_return_ = true;
        } else if (*(current + 1) == '\n') {
          ++current;
        }
      }
      begin = current + 1;
    }
    buffer_.append(begin, end);
    ready.merge(msb_->yield_ready_as_table_slice());
    co_await pusher_.push(std::move(ready), push);
  }

  auto finalize(Push<table_slice>& push, OpCtx&)
    -> Task<FinalizeBehavior> override {
    TENZIR_ASSERT(msb_);
    if (not buffer_.empty()) {
      process_line(buffer_, **dh_);
      buffer_.clear();
    }
    for (auto& slice : msb_->finalize_as_table_slice()) {
      co_await push(std::move(slice));
    }
    co_return FinalizeBehavior::done;
  }

  auto prepare_snapshot(Push<table_slice>& push, OpCtx&)
    -> Task<void> override {
    TENZIR_ASSERT(msb_);
    for (auto& slice : msb_->finalize_as_table_slice()) {
      co_await push(std::move(slice));
    }
  }

  auto snapshot(Serde& serde) -> void override {
    serde("buffer", buffer_);
    serde("ended_on_carriage_return", ended_on_carriage_return_);
    serde("line_counter", line_counter_);
  }

private:
  auto process_line(std::string_view line, diagnostic_handler& dh) -> void {
    ++line_counter_;
    if (line.empty()) {
      TENZIR_DEBUG("CEF parser ignored empty line");
      return;
    }
    auto d = parse_line(line, location::unknown, *msb_);
    if (d) {
      dh.emit(std::move(*d));
    }
  }

  ReadCefArgs args_;
  std::string buffer_;
  bool ended_on_carriage_return_ = false;
  size_t line_counter_ = 0;
  Option<Box<transforming_diagnostic_handler>> dh_;
  Option<multi_series_builder> msb_;
  SeriesPusher pusher_;
};

/// Validate the full line before starting an event so malformed extensions
/// never leave a partial record in the batch.
auto parse_event(std::string_view line, location loc,
                 nova::EventBuilder& builder) -> Option<diagnostic> {
  auto fields = detail::split_escaped(line, "|", "\\", 8);
  if (fields.size() < 7 or fields.size() > 8) {
    return diagnostic::warning("incorrect field count in CEF event")
      .primary(loc)
      .done();
  }
  if (not fields[0].starts_with("CEF:")) {
    return diagnostic::warning("invalid CEF header")
      .primary(loc)
      .note("header does not start with `CEF:`")
      .done();
  }
  auto version = int64_t{};
  auto [ptr, ec] = std::from_chars(
    fields[0].data() + 4, fields[0].data() + fields[0].size(), version);
  if (ec != std::errc{}) {
    return diagnostic::warning("invalid CEF header")
      .primary(loc)
      .note("failed to parse CEF version")
      .done();
  }
  auto extension = std::vector<std::pair<std::string, std::string>>{};
  if (fields.size() == 8) {
    auto diag = parse_extension_values(fields[7], [&](std::string key,
                                                      std::string value) {
      extension.emplace_back(std::move(key), std::move(value));
    });
    if (diag) {
      return diag;
    }
  }
  auto row = builder.event();
  row.field("cef_version").data(version);
  row.field("device_vendor").data(std::string_view{fields[1]});
  row.field("device_product").data(std::string_view{fields[2]});
  row.field("device_version").data(std::string_view{fields[3]});
  row.field("signature_id").data(std::string_view{fields[4]});
  row.field("name").data(std::string_view{fields[5]});
  row.field("severity").data(std::string_view{fields[6]});
  if (fields.size() == 8) {
    auto record = row.field("extension").record();
    for (auto const& [key, value] : extension) {
      record.field(key).data_unparsed(value);
    }
  }
  return {};
}

class ReadCefEvents final : public Operator<chunk_ptr, nova::Events> {
public:
  explicit ReadCefEvents(ReadCefArgs args)
    : args_{std::move(args)}, timeout_{args_.msb_options.settings.timeout} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    dh_.emplace(std::in_place, ctx.dh(), [this](diagnostic d) {
      if (args_.operator_location and not d.has_location()) {
        d.annotations.emplace_back(true, std::string{},
                                   args_.operator_location);
      }
      if (diagnostic_line_) {
        d.notes.emplace(d.notes.begin(), diagnostic_note_kind::note,
                        fmt::format("line {}", *diagnostic_line_));
      }
      return d;
    });
    auto settings = nova::event_builder_settings(args_.msb_options);
    settings.infer_unparsed_under = "extension";
    if (settings.default_schema_name.empty()) {
      settings.default_schema_name = "cef.event";
    }
    auto builder = nova::EventBuilder::make(std::move(settings), **dh_);
    if (builder) {
      builder_ = std::move(builder).unwrap();
    }
    co_return;
  }

  auto state() -> OperatorState override {
    return builder_ ? OperatorState::normal : OperatorState::done;
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_await timeout_.wait();
    co_return {};
  }

  auto process_task(Any, Push<nova::Events>& downstream, OpCtx&)
    -> Task<void> override {
    auto push = IngressPush{downstream, ingress_events_};
    co_await maybe_emit_ready(push);
  }

  auto process(chunk_ptr input, Push<nova::Events>& downstream, OpCtx&)
    -> Task<void> override {
    auto push = IngressPush{downstream, ingress_events_};
    if (not builder_) {
      co_return;
    }
    if (not input or input->size() == 0) {
      co_await maybe_emit_ready(push);
      co_return;
    }
    ingress_bytes_.add(input->size());
    auto const* begin = reinterpret_cast<char const*>(input->data());
    auto const* const end = begin + input->size();
    if (ended_on_carriage_return_ and *begin == '\n') {
      ++begin;
    }
    ended_on_carriage_return_ = false;
    for (auto const* current = begin; current != end; ++current) {
      if (*current != '\n' and *current != '\r') {
        continue;
      }
      if (buffer_.empty()) {
        process_line({begin, current});
      } else {
        buffer_.append(begin, current);
        process_line(buffer_);
        buffer_.clear();
      }
      if (builder_->length() >= args_.msb_options.settings.desired_batch_size) {
        co_await emit_finished(push);
      }
      if (*current == '\r') {
        if (current + 1 == end) {
          ended_on_carriage_return_ = true;
        } else if (*(current + 1) == '\n') {
          ++current;
        }
      }
      begin = current + 1;
    }
    buffer_.append(begin, end);
    co_await maybe_emit_ready(push);
  }

  auto finalize(Push<nova::Events>& downstream, OpCtx&)
    -> Task<FinalizeBehavior> override {
    auto push = IngressPush{downstream, ingress_events_};
    if (builder_ and not buffer_.empty()) {
      process_line(buffer_);
      buffer_.clear();
    }
    co_await emit_finished(push);
    co_return FinalizeBehavior::done;
  }

  auto prepare_snapshot(Push<nova::Events>& downstream, OpCtx&)
    -> Task<void> override {
    auto push = IngressPush{downstream, ingress_events_};
    co_await emit_finished(push);
  }

  auto snapshot(Serde& serde) -> void override {
    serde("buffer", buffer_);
    serde("ended_on_carriage_return", ended_on_carriage_return_);
    serde("line_counter", line_counter_);
    if (serde.is_loading()) {
      timeout_.reset();
    }
  }

private:
  auto process_line(std::string_view line) -> void {
    ++line_counter_;
    if (line.empty()) {
      return;
    }
    diagnostic_line_ = line_counter_;
    if (auto diag = parse_event(line, location::unknown, *builder_)) {
      (**dh_).emit(std::move(*diag));
    }
    diagnostic_line_ = None{};
  }

  auto emit_finished(Push<nova::Events>& push) -> Task<void> {
    if (builder_ and builder_->length() > 0) {
      auto events = builder_->finish();
      timeout_.reset();
      co_await push(std::move(events));
    }
  }

  auto maybe_emit_ready(Push<nova::Events>& push) -> Task<void> {
    if (builder_ and timeout_.poll(builder_->length())) {
      co_await emit_finished(push);
    }
  }

  ReadCefArgs args_;
  std::string buffer_;
  bool ended_on_carriage_return_ = false;
  size_t line_counter_ = 0;
  // Present only while parsing a line, not during setup or batch finalization.
  Option<size_t> diagnostic_line_;
  Option<Box<transforming_diagnostic_handler>> dh_;
  Option<nova::EventBuilder> builder_;
  BatchTimeout timeout_;
  Meter ingress_bytes_;
  Meter ingress_events_;
};

class read_cef final : public virtual operator_factory_plugin,
                       public virtual ReadOperatorPlugin {
public:
  auto name() const -> std::string override {
    return "read_cef";
  }

  auto describe() const -> Description override {
    auto d = Describer<ReadCefArgs, ReadCef, ReadCefEvents>{ReadCefArgs{
      .msb_options = {.settings = {.default_schema_name = "cef.event"}},
    }};
    auto msb = add_msb_to_describer(d, &ReadCefArgs::msb_options);
    d.validate(msb);
    d.validate([msb](DescribeCtx& ctx) -> Empty {
      return nova::validate_event_builder_options(msb, ctx);
    });
    d.operator_location(&ReadCefArgs::operator_location);
    d.optimization(&ReadCefArgs::optimization);
    return d.without_optimize();
  }

  auto read_properties() const -> read_properties_t override {
    return {
      .extensions = {"cef"},
      .mime_types = {"application/x-cef"},
    };
  }

  auto read_detection_candidates() const
    -> std::vector<read_detection_candidate> override {
    return {
      read_detection::candidate(
        "read_cef", read_detection::specificity::dialect,
        [](read_detection_input input) {
          input.bytes = detail::trim_front(input.bytes);
          return read_detection::magic_prefix(input, "CEF:");
        }),
    };
  }
};

struct ParseCefArgs {
  nova::ValueArgument x;
  nova::EventBuilder::Settings settings;
  location call;
};

class ParseCefFunction {
public:
  static auto eval(ParseCefArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    auto strings = args.x.data.get_alternative<nova::String>();
    auto nulls = args.x.data.get_alternative<nova::Null>();
    auto accepted = nova::storage::BitMap{frame.length(), false};
    if (strings) {
      accepted = accepted | strings->present;
    }
    if (nulls) {
      accepted = accepted | nulls->present;
    }
    if (auto invalid = frame.mask().and_not(accepted); invalid.any()) {
      auto row = *nova::storage::true_bits(invalid).begin();
      match(args.x.data.get(row), [&]<class T>(nova::RowView<T>) {
        diagnostic::warning("`parse_cef` expected `string`, got `{}`",
                            nova::Type<T>::static_name)
          .primary(args.call)
          .emit(frame);
      });
    }
    auto dh = transforming_diagnostic_handler{
      frame.dh(), [call = args.call](diagnostic d) {
        if (not d.has_location()) {
          d.annotations.emplace_back(true, std::string{}, call);
        }
        return d;
      }};
    auto builder = nova::EventBuilder::make_prevalidated(args.settings, dh);
    for (auto row = nova::storage::Index{0}; row < frame.length(); ++row) {
      if (not frame.mask().get(row)) {
        builder.skip();
        continue;
      }
      if (not strings or not strings->present.get(row)) {
        builder.value().null();
        continue;
      }
      if (auto diag
          = parse_event(*strings->data.get(row), args.call, builder)) {
        dh.emit(std::move(*diag));
        builder.value().null();
      }
    }
    return builder.finish_data();
  }
};

class parse_cef final : public virtual nova::FunctionPlugin {
public:
  auto name() const -> std::string override {
    return "parse_cef";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<ParseCefArgs, ParseCefFunction>{};
    d.positional("x", &ParseCefArgs::x, "string");
    d.call_location(&ParseCefArgs::call);
    auto validate
      = nova::add_event_builder_to_describer(d, &ParseCefArgs::settings);
    d.validate([validate](ParseCefArgs& args,
                          nova::FunctionValidateCtx& ctx) -> failure_or<void> {
      args.settings.infer_unparsed_under = "extension";
      return validate(args, ctx);
    });
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto expr = ast::expression{};
    auto parser = argument_parser2::function(name());
    parser.positional("x", expr, "string");
    auto msb_parser = multi_series_builder_argument_parser{};
    msb_parser.add_policy_to_parser(parser);
    msb_parser.add_settings_to_parser(
      parser, true, multi_series_builder_argument_parser::merge_option::hidden);
    TRY(parser.parse(inv, ctx));
    TRY(auto msb_opts, msb_parser.get_options(ctx));
    return function_use::make([call = inv.call.get_location(),
                               msb_opts = std::move(msb_opts),
                               expr = std::move(expr)](auto eval, session ctx) {
      return map_series(eval(expr), [&](series arg) {
        auto f = detail::overload{
          [&](const arrow::NullArray&) {
            return multi_series{arg};
          },
          [&](const arrow::StringArray& arg) {
            auto b = multi_series_builder{msb_opts, ctx};
            for (auto string : arg) {
              if (not string) {
                b.null();
                continue;
              }
              auto diag = parse_line(*string, call, b);
              if (diag) {
                ctx.dh().emit(std::move(*diag));
                b.null();
              }
            }
            return multi_series{b.finalize()};
          },
          [&](const auto&) -> multi_series {
            diagnostic::warning("`parse_cef` expected `string`, got `{}`",
                                arg.type.kind())
              .primary(call)
              .emit(ctx);
            return series::null(null_type{}, arg.length());
          },
        };
        return match(*arg.array, f);
      });
    });
  }
};

struct printer_args final {
  ast::expression extension;
  ast::expression cef_version;
  ast::expression device_vendor;
  ast::expression device_product;
  ast::expression device_version;
  ast::expression signature_id;
  ast::expression name;
  ast::expression severity;
  located<std::string> null_value = located{std::string{}, location::unknown};
  located<std::string> flatten_separator
    = located{std::string{"."}, location::unknown};
  location op;

  auto add_to(argument_parser2& p) -> void {
    p.positional("extension", extension, "record");
    p.named("cef_version", cef_version, "string");
    p.named("device_vendor", device_vendor, "string");
    p.named("device_product", device_product, "string");
    p.named("device_version", device_version, "string");
    p.named("signature_id", signature_id, "string");
    p.named("name", name, "string");
    p.named("severity", severity, "string");
    p.named_optional("null_value", null_value);
    p.named_optional("flatten_separator", flatten_separator);
  }

  auto loc(into_location loc) const -> location {
    return loc ? loc : op;
  }

  friend auto inspect(auto& f, printer_args& x) -> bool {
    return f.object(x).fields(
      f.field("extension", x.extension), f.field("cef_version", x.cef_version),
      f.field("device_vendor", x.device_vendor),
      f.field("device_product", x.device_product),
      f.field("device_version", x.device_version),
      f.field("signature_id", x.signature_id), f.field("name", x.name),
      f.field("severity", x.severity), f.field("null_value", x.null_value),
      f.field("flatten_separator", x.flatten_separator), f.field("op", x.op));
  }
};

void append_extension(std::string& out, record_view3 attributes,
                      std::string_view null, location loc,
                      diagnostic_handler& dh) {
  const auto f = detail::overload{
    [&](const caf::none_t&) {
      out += null;
    },
    [&](auto v) {
      fmt::format_to(std::back_inserter(out), "{}", v);
    },

    [&](view3<list>) {
      diagnostic::warning("`list` is not supported in a LEEF attribute value")
        .primary(loc)
        .emit(dh);
    },
    [&](view3<tenzir::pattern>) {
      TENZIR_UNREACHABLE();
    },
    [&](view3<tenzir::record>) {
      TENZIR_UNREACHABLE();
    },
  };
  for (const auto& [k, v] : attributes) {
    out += k;
    out += '=';
    match(v, f);
    out += ' ';
  }
  // Remove the final delimiter again
  out.erase(out.size() - 1);
}

struct PrintCefArgs {
  nova::ValueArgument extension;
  nova::ValueArgument cef_version;
  nova::ValueArgument device_vendor;
  nova::ValueArgument device_product;
  nova::ValueArgument device_version;
  nova::ValueArgument signature_id;
  nova::ValueArgument name;
  nova::ValueArgument severity;
  located<std::string> null_value = located{std::string{}, location::unknown};
  located<std::string> flatten_separator
    = located{std::string{"."}, location::unknown};
};

auto append_extension(std::string& out, nova::RowView<nova::Record> attributes,
                      std::string_view prefix, PrintCefArgs const& args,
                      nova::EvalFrame frame) -> void {
  for (auto [key, value] : attributes) {
    auto path = fmt::format("{}{}", prefix, key);
    match(value, [&]<class T>(nova::RowView<T> v) {
      if constexpr (std::same_as<T, nova::Record>) {
        append_extension(
          out, v, fmt::format("{}{}", path, args.flatten_separator.inner), args,
          frame);
      } else {
        out += path;
        out += '=';
        if constexpr (std::same_as<T, nova::Null>) {
          out += args.null_value.inner;
        } else if constexpr (std::same_as<T, nova::List>) {
          diagnostic::warning(
            "`list` is not supported in a CEF extension value")
            .primary(args.extension.source)
            .emit(frame);
        } else if constexpr (std::same_as<T, nova::Secret>) {
          out += "***";
        } else if constexpr (std::same_as<T, nova::String>) {
          out += *v;
        } else {
          fmt::format_to(std::back_inserter(out), "{}", data_view{*v});
        }
        out += ' ';
      }
    });
  }
}

class PrintCefFunction {
public:
  static auto eval(PrintCefArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    auto valid = frame.mask();
    auto extensions = args.extension.data.get_alternative<nova::Record>();
    auto const extension_mask
      = extensions ? extensions->present
                   : nova::storage::BitMap{frame.length(), false};
    warn_invalid(args.extension, "extension", "record",
                 frame.mask().and_not(extension_mask), frame);
    valid = valid & extension_mask;
    auto const headers = std::array{
      std::pair{"cef_version", &args.cef_version},
      std::pair{"device_vendor", &args.device_vendor},
      std::pair{"device_product", &args.device_product},
      std::pair{"device_version", &args.device_version},
      std::pair{"signature_id", &args.signature_id},
      std::pair{"name", &args.name},
      std::pair{"severity", &args.severity},
    };
    auto strings
      = std::array<Option<nova::MaskedArray<nova::Array<nova::String>>>, 7>{};
    for (auto i = size_t{0}; i < headers.size(); ++i) {
      auto const& [name, arg] = headers[i];
      strings[i] = arg->data.get_alternative<nova::String>();
      auto present = strings[i] ? strings[i]->present
                                : nova::storage::BitMap{frame.length(), false};
      warn_invalid(*arg, name, "string", frame.mask().and_not(present), frame);
      valid = valid & present;
    }
    auto builder = nova::ArrayBuilder<nova::String>{};
    auto nulls = nova::storage::BitMap::Builder{};
    auto out = std::string{};
    for (auto row = nova::storage::Index{0}; row < frame.length(); ++row) {
      if (not valid.get(row)) {
        builder.data("");
        nulls.emplace_back(true);
        continue;
      }
      out = "CEF:";
      auto ok = true;
      for (auto i = size_t{0}; i < headers.size(); ++i) {
        auto value = *strings[i]->data.get(row);
        if (value.contains('|')) {
          diagnostic::warning("`{}` contains illegal character `|`",
                              headers[i].first)
            .primary(headers[i].second->source)
            .emit(frame);
          ok = false;
          break;
        }
        out += value;
        out += '|';
      }
      if (not ok) {
        builder.data("");
        nulls.emplace_back(true);
        continue;
      }
      append_extension(out, extensions->data.get(row), "", args, frame);
      // Remove the final space, or the extension delimiter for an empty record.
      out.pop_back();
      builder.data(out);
      nulls.emplace_back(false);
    }
    return nova::Array<nova::Data>{builder.finish()}.null_where(nulls.finish());
  }

private:
  static auto
  warn_invalid(nova::ValueArgument const& arg, std::string_view name,
               std::string_view expected, nova::storage::BitMap const& invalid,
               nova::EvalFrame frame) -> void {
    if (not invalid.any()) {
      return;
    }
    auto row = *nova::storage::true_bits(invalid).begin();
    match(arg.data.get(row), [&]<class T>(nova::RowView<T>) {
      diagnostic::warning("`{}` must be `{}`", name, expected)
        .primary(arg.source, "got `{}`", nova::Type<T>::static_name)
        .emit(frame);
    });
  }
};

class print_cef final : public virtual nova::FunctionPlugin {
public:
  auto name() const -> std::string override {
    return "print_cef";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<PrintCefArgs, PrintCefFunction>{};
    d.positional("extension", &PrintCefArgs::extension, "record");
    d.named("cef_version", &PrintCefArgs::cef_version, "string");
    d.named("device_vendor", &PrintCefArgs::device_vendor, "string");
    d.named("device_product", &PrintCefArgs::device_product, "string");
    d.named("device_version", &PrintCefArgs::device_version, "string");
    d.named("signature_id", &PrintCefArgs::signature_id, "string");
    d.named("name", &PrintCefArgs::name, "string");
    d.named("severity", &PrintCefArgs::severity, "string");
    d.named_optional("null_value", &PrintCefArgs::null_value);
    d.named_optional("flatten_separator", &PrintCefArgs::flatten_separator);
    d.validate(
      [](PrintCefArgs const& args, diagnostic_handler& dh) -> failure_or<void> {
        auto ok = true;
        if (args.null_value.inner.contains('|')) {
          diagnostic::error("`null_value` must not contain `|`")
            .primary(args.null_value)
            .emit(dh);
          ok = false;
        }
        if (args.flatten_separator.inner.contains('|')) {
          diagnostic::error("`flatten_separator` must not contain `|`")
            .primary(args.flatten_separator)
            .emit(dh);
          ok = false;
        }
        if (not ok) {
          return failure::promise();
        }
        return {};
      });
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto expr = ast::expression{};
    auto parser = argument_parser2::function(name());
    auto args = printer_args{};
    args.op = inv.call.get_location();
    args.add_to(parser);
    TRY(parser.parse(inv, ctx));
    if (args.null_value.inner.contains("|")) {
      diagnostic::error("`null_value` must not contain `|`")
        .primary(args.null_value)
        .emit(ctx);
      return failure::promise();
    }
    if (args.flatten_separator.inner.contains("|")) {
      diagnostic::error("`flatten_separator` must not contain `|`")
        .primary(args.flatten_separator)
        .emit(ctx);
      return failure::promise();
    }
    return function_use::make([args = std::move(args)](
                                auto eval, session ctx) -> multi_series {
      const auto arr = std::array{
        eval(args.extension),      eval(args.cef_version),
        eval(args.device_vendor),  eval(args.device_product),
        eval(args.device_version), eval(args.signature_id),
        eval(args.name),           eval(args.severity),
      };
      return map_series(
        arr, [&args, &ctx](const std::span<series> x) -> multi_series {
          TENZIR_ASSERT(x.size() == 8);
          const auto extension_series_f
            = flatten(x[0], args.flatten_separator.inner);
          const auto& extension_series = extension_series_f.series;
          const auto& cef_version_series = x[1];
          const auto& device_vendor_series = x[2];
          const auto& device_product_series = x[3];
          const auto& device_version_series = x[4];
          const auto& signature_id_series = x[5];
          const auto& name_series = x[6];
          const auto& severity_series = x[7];
          TENZIR_ASSERT(extension_series.length()
                        == cef_version_series.length());
          TENZIR_ASSERT(extension_series.length()
                        == device_vendor_series.length());
          TENZIR_ASSERT(extension_series.length()
                        == device_product_series.length());
          TENZIR_ASSERT(extension_series.length()
                        == device_version_series.length());
          TENZIR_ASSERT(extension_series.length()
                        == signature_id_series.length());
          TENZIR_ASSERT(extension_series.length() == name_series.length());
          TENZIR_ASSERT(extension_series.length() == severity_series.length());
          bool ok = true;
#define TYPE_CHECK_AND_MAKE_GEN(NAME, TYPE)                                    \
  if (not(NAME##_series.type.kind().template is<TYPE>())) {                    \
    ok = false;                                                                \
    diagnostic::warning("`" #NAME "` must be `{}`", type_kind{tag_v<TYPE>})    \
      .primary(args.loc(args.NAME), "got `{}`", NAME##_series.type.kind())     \
      .emit(ctx);                                                              \
  }                                                                            \
  auto NAME##_gen = values3(*NAME##_series.array)
          TYPE_CHECK_AND_MAKE_GEN(extension, record_type);
          TYPE_CHECK_AND_MAKE_GEN(cef_version, string_type);
          TYPE_CHECK_AND_MAKE_GEN(device_vendor, string_type);
          TYPE_CHECK_AND_MAKE_GEN(device_product, string_type);
          TYPE_CHECK_AND_MAKE_GEN(device_version, string_type);
          TYPE_CHECK_AND_MAKE_GEN(signature_id, string_type);
          TYPE_CHECK_AND_MAKE_GEN(name, string_type);
          TYPE_CHECK_AND_MAKE_GEN(severity, string_type);
#undef TYPE_CHECK_AND_MAKE_GEN
          if (not ok) {
            return series::null(string_type{}, extension_series.length());
          }
          auto builder = type_to_arrow_builder_t<string_type>{};
          check(builder.Reserve(extension_series.length()));
          auto str = std::string{};
          while (true) {
            auto extension = extension_gen.next();
            auto cef_version = cef_version_gen.next();
            auto device_vendor = device_vendor_gen.next();
            auto device_product = device_product_gen.next();
            auto device_version = device_version_gen.next();
            auto signature_id = signature_id_gen.next();
            auto name = name_gen.next();
            auto severity = severity_gen.next();
            if (not extension) {
              TENZIR_ASSERT(not cef_version);
              TENZIR_ASSERT(not device_vendor);
              TENZIR_ASSERT(not device_product);
              TENZIR_ASSERT(not device_version);
              TENZIR_ASSERT(not signature_id);
              TENZIR_ASSERT(not name);
              TENZIR_ASSERT(not severity);
              break;
            }
            str = "CEF:";
#define CHECK_APPEND_VALUE(field)                                              \
  if (auto* s = try_as<view3<std::string>>(*field)) {                          \
    if (s->contains('|')) {                                                    \
      diagnostic::warning("`" #field "` contains illegal character `|`")       \
        .primary(args.field)                                                   \
        .emit(ctx);                                                            \
      check(builder.AppendNull());                                             \
      continue;                                                                \
    } else {                                                                   \
      str.append(as<view3<std::string>>(*field));                              \
    }                                                                          \
  } else if (is<view3<caf::none_t>>(*field)) {                                 \
    diagnostic::warning("`" #field "` is `null`")                              \
      .primary(args.field)                                                     \
      .emit(ctx);                                                              \
    check(builder.AppendNull());                                               \
    continue;                                                                  \
  } else {                                                                     \
    TENZIR_UNREACHABLE();                                                      \
  }                                                                            \
  str += '|'
            CHECK_APPEND_VALUE(cef_version);
            CHECK_APPEND_VALUE(device_vendor);
            CHECK_APPEND_VALUE(device_product);
            CHECK_APPEND_VALUE(device_version);
            CHECK_APPEND_VALUE(signature_id);
            CHECK_APPEND_VALUE(name);
            CHECK_APPEND_VALUE(severity);
#undef CHECK_APPEND_VALUE
            if (auto* r = try_as<view3<record>>(*extension)) {
              append_extension(str, *r, args.null_value.inner,
                               args.extension.get_location(), ctx);
            } else {
              TENZIR_ASSERT(is<view3<caf::none_t>>(*extension));
              diagnostic::warning("`extension` is `null`")
                .primary(args.extension)
                .emit(ctx);
            }
            check(builder.Append(str));
          }
          return series{string_type{}, check(builder.Finish())};
        });
    });
  }
};

} // namespace
} // namespace tenzir::plugins::cef

TENZIR_REGISTER_PLUGIN(tenzir::plugins::cef::parse_cef)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::cef::read_cef)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::cef::print_cef)
