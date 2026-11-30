//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/multi_series_builder_argument_parser.hpp"
#include "tenzir/unicode.hpp"

#include <tenzir/arrow_table_slice.hpp>
#include <tenzir/arrow_utils.hpp>
#include <tenzir/async/pusher.hpp>
#include <tenzir/concept/parseable/tenzir/data.hpp>
#include <tenzir/concept/parseable/to.hpp>
#include <tenzir/data.hpp>
#include <tenzir/detail/base64.hpp>
#include <tenzir/detail/string.hpp>
#include <tenzir/error.hpp>
#include <tenzir/metered_push.hpp>
#include <tenzir/nova/array.hpp>
#include <tenzir/nova/array_builder.hpp>
#include <tenzir/nova/bitmap_iteration.hpp>
#include <tenzir/nova/event_builder.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/nova/function_plugin.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/read_detection.hpp>
#include <tenzir/series_builder.hpp>
#include <tenzir/table_slice.hpp>
#include <tenzir/tql2/plugin.hpp>
#include <tenzir/type.hpp>
#include <tenzir/view.hpp>
#include <tenzir/view3.hpp>

#include <arrow/record_batch.h>
#include <caf/error.hpp>
#include <caf/expected.hpp>
#include <fmt/format.h>

#include <string_view>
#include <tuple>

#include <yaml-cpp/yaml.h>

namespace tenzir::plugins::yaml {
namespace {

constexpr auto document_end_marker = "...";
constexpr auto document_start_marker = "---";

template <typename T>
auto try_as(const YAML::Node& node, auto&& guard) -> bool {
  auto value = T{};
  if (YAML::convert<T>::decode(node, value)) {
    guard.data(value);
    return true;
  }
  return false;
}

auto parse_node(auto&& guard, const YAML::Node& node, diagnostic_handler& diag)
  -> void {
  switch (node.Type()) {
    case YAML::NodeType::Undefined: {
      diagnostic::warning("yaml parser encountered undefined field").emit(diag);
      [[fallthrough]];
    }
    case YAML::NodeType::Null: {
      guard.null();
      return;
    }
    case YAML::NodeType::Scalar: {
      if (try_as<bool>(node, guard)) {
        return;
      }
      if (try_as<int64_t>(node, guard)) {
        return;
      }
      if (try_as<uint64_t>(node, guard)) {
        return;
      }
      if (try_as<double>(node, guard)) {
        return;
      }
      const auto& value_str = node.Scalar();
      guard.data_unparsed(value_str);
      return;
    }
    case YAML::NodeType::Sequence: {
      auto list = guard.list();
      for (const auto& element : node) {
        parse_node(list, element, diag);
      }
      return;
    }
    case YAML::NodeType::Map: {
      auto record = guard.record();
      for (const auto& element : node) {
        const auto& name = element.first.as<std::string>();
        parse_node(record.unflattened_field(name), element.second, diag);
      }
      return;
    }
  }
};

auto load_document(multi_series_builder& msb, const std::string& document,
                   bool must_be_map, diagnostic_handler& diag) -> void {
  bool added_event = false;
  try {
    auto node = YAML::Load(document);
    if (not node.IsDefined()) {
      diagnostic::warning("document is not valid").emit(diag);
      return;
    }
    if (must_be_map and not node.IsMap()) {
      diagnostic::warning("document is not a map").emit(diag);
      return;
    }
    return parse_node(msb, node, diag);
  } catch (const YAML::Exception& err) {
    diagnostic::warning("failed to load YAML document: {}", err.what())
      .emit(diag);
    if (added_event) {
      msb.remove_last();
    }
  }
};

template <class View>
auto print_node(auto& out, const View& value) -> void {
  if constexpr (std::is_same_v<View, data_view>) {
    return match(value, [&](const auto& value) {
      return print_node(out, value);
    });
  } else if constexpr (std::same_as<View, data_view3>) {
    return match(value, [&](const auto& value) {
      return print_node(out, value);
    });
  } else if constexpr (std::is_same_v<View, caf::none_t>) {
    out << YAML::Null;
  } else if constexpr (std::is_same_v<View, view<bool>>) {
    out << (value ? "true" : "false");
  } else if constexpr (detail::is_any_v<View, view<int64_t>, view<uint64_t>>) {
    out << value;
  } else if constexpr (std::is_same_v<View, view<std::string>>) {
    out << std::string{value};
  } else if constexpr (std::is_same_v<View, view<blob>>) {
    out << detail::base64::encode(value);
  } else if constexpr (std::is_same_v<View, view<secret>>) {
    out << to_string(value);
  } else if constexpr (detail::is_any_v<View, view<double>, view<duration>,
                                        view<time>, view<pattern>, view<ip>,
                                        view<subnet>, view<enumeration>>) {
    out << fmt::to_string(data_view{value});
  } else if constexpr (std::same_as<View, view<list>>
                       or std::same_as<View, view3<list>>) {
    out << YAML::BeginSeq;
    for (const auto& element : value) {
      print_node(out, element);
    }
    out << YAML::EndSeq;
  } else if constexpr (std::same_as<View, view<record>>
                       or std::same_as<View, view3<record>>) {
    out << YAML::BeginMap;
    for (const auto& [key, element] : value) {
      out << YAML::Key;
      print_node(out, key);
      out << YAML::Value;
      print_node(out, element);
    }
    out << YAML::EndMap;
  } else if constexpr (detail::is_any_v<View, view<pattern>, view<map>>) {
    TENZIR_UNREACHABLE();
  } else {
    static_assert(detail::always_false_v<View>, "missing overload");
  }
};

auto print_event_node(YAML::Emitter& out,
                      nova::RowView<nova::Data> const& value) -> void {
  match(value, [&]<class Tag>(nova::RowView<Tag> const& value) {
    if constexpr (std::same_as<Tag, nova::Null>) {
      out << YAML::Null;
    } else if constexpr (std::same_as<Tag, nova::Bool>) {
      out << (*value ? "true" : "false");
    } else if constexpr (detail::is_any_v<Tag, nova::Int, nova::UInt>) {
      out << *value;
    } else if constexpr (std::same_as<Tag, nova::String>) {
      out << std::string{*value};
    } else if constexpr (std::same_as<Tag, nova::Blob>) {
      out << detail::base64::encode(*value);
    } else if constexpr (std::same_as<Tag, nova::Secret>) {
      out << "***";
    } else if constexpr (detail::is_any_v<Tag, nova::Float, nova::Duration,
                                          nova::Time, nova::Ip, nova::Subnet>) {
      out << fmt::to_string(data{*value});
    } else if constexpr (std::same_as<Tag, nova::List>) {
      out << YAML::BeginSeq;
      for (auto element : value) {
        print_event_node(out, element);
      }
      out << YAML::EndSeq;
    } else if constexpr (std::same_as<Tag, nova::Record>) {
      out << YAML::BeginMap;
      for (auto [key, element] : value) {
        out << YAML::Key << std::string{key} << YAML::Value;
        print_event_node(out, element);
      }
      out << YAML::EndMap;
    } else {
      static_assert(detail::always_false_v<Tag>, "missing overload");
    }
  });
}

template <class View>
auto print_document(YAML::Emitter& out, const View& row) -> void {
  out << YAML::BeginDoc;
  print_node(out, row);
  out << YAML::EndDoc;
};

auto render_yaml(table_slice slice, diagnostic_handler& diag) -> chunk_ptr {
  if (slice.rows() == 0) {
    return {};
  }
  auto resolved_slice = resolve_enumerations(std::move(slice));
  auto array = check(to_record_batch(resolved_slice)->ToStructArray());
  auto out = std::make_unique<YAML::Emitter>();
  out->SetOutputCharset(YAML::EscapeNonAscii); // restrict to ASCII output
  out->SetNullFormat(YAML::LowerNull);
  out->SetIndent(2);
  for (const auto& row :
       values(type{as<record_type>(resolved_slice.schema())}, *array)) {
    TENZIR_ASSERT(not is<caf::none_t>(row));
    const auto* record_view = try_as<view<record>>(&row);
    TENZIR_ASSERT(record_view);
    print_document(*out, *record_view);
  }
  // If the output failed, then we either failed to allocate memory or had a
  // mismatch between BeginSeq and EndSeq or BeginMap and EndMap; all of these
  // we cannot recover from.
  if (not out->good()) {
    diagnostic::error("failed to format YAML document").emit(diag);
    return {};
  }
  const auto* data = reinterpret_cast<const std::byte*>(out->c_str());
  auto size = out->size();
  auto meta = chunk_metadata{.content_type = "application/x-yaml"};
  return chunk::make(
    data, size,
    [emitter = std::move(out)]() noexcept {
      static_cast<void>(emitter);
    },
    std::move(meta));
}

auto render_yaml(nova::Events const& events, diagnostic_handler& diag)
  -> chunk_ptr {
  if (not events.mask.any()) {
    return {};
  }
  auto out = std::make_unique<YAML::Emitter>();
  out->SetOutputCharset(YAML::EscapeNonAscii);
  out->SetNullFormat(YAML::LowerNull);
  out->SetIndent(2);
  for (auto row : nova::storage::true_bits(events.mask)) {
    *out << YAML::BeginDoc;
    print_event_node(*out, events.data.get(row));
    *out << YAML::EndDoc;
  }
  if (not out->good()) {
    diagnostic::error("failed to format YAML document").emit(diag);
    return {};
  }
  const auto* data = reinterpret_cast<const std::byte*>(out->c_str());
  auto size = out->size();
  auto meta = chunk_metadata{.content_type = "application/x-yaml"};
  return chunk::make(
    data, size,
    [emitter = std::move(out)]() noexcept {
      static_cast<void>(emitter);
    },
    std::move(meta));
}

struct ReadYamlArgs {
  multi_series_builder::options msb_options;
};

class ReadYaml final : public Operator<chunk_ptr, table_slice> {
public:
  explicit ReadYaml(ReadYamlArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    co_await Operator<chunk_ptr, table_slice>::start(ctx);
    dh_.emplace(std::in_place, ctx.dh(), [](diagnostic d) {
      d.message = fmt::format("yaml parser: {}", d.message);
      return d;
    });
    msb_.emplace(args_.msb_options, *dh_, modules::get_schema,
                 detail::data_builder::non_number_parser);
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    TENZIR_UNUSED(dh);
    co_await pusher_.wait();
    co_return {};
  }

  auto process_task(Any, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    TENZIR_UNUSED(ctx);
    TENZIR_ASSERT(msb_);
    co_await pusher_.push(msb_->yield_ready_as_table_slice(), push);
  }

  auto process(chunk_ptr input, Push<table_slice>& push, OpCtx&)
    -> Task<void> override {
    TENZIR_ASSERT(msb_);
    TENZIR_ASSERT(dh_);
    auto& dh = **dh_;
    auto ready = series_builder::YieldReadyResult{};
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
    TENZIR_ASSERT(dh_);
    auto& dh = **dh_;
    if (not buffer_.empty()) {
      process_line(buffer_, dh);
      buffer_.clear();
    }
    if (not document_.empty()) {
      load_document(*msb_, document_, true, dh);
      document_.clear();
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
    serde("document", document_);
    serde("ended_on_carriage_return", ended_on_carriage_return_);
  }

private:
  auto process_line(std::string_view line, diagnostic_handler& diag) -> void {
    if (line == document_end_marker) {
      if (document_.empty()) {
        return;
      }
      load_document(*msb_, document_, true, diag);
      document_.clear();
      return;
    }
    if (line == document_start_marker) {
      if (not document_.empty()) {
        load_document(*msb_, document_, true, diag);
        document_.clear();
      }
      return;
    }
    fmt::format_to(std::back_inserter(document_), "{}\n", line);
  }

  ReadYamlArgs args_;
  std::string buffer_;
  std::string document_;
  bool ended_on_carriage_return_ = false;
  Option<Box<transforming_diagnostic_handler>> dh_;
  Option<multi_series_builder> msb_;
  SeriesPusher pusher_;
};

// Validate keys before opening an event so invalid documents cannot leave
// partially built records. Bound recursion to reject cyclic aliases as well.
auto validate_yaml_node(YAML::Node const& node, diagnostic_handler& diag,
                        size_t depth = 0) -> bool {
  constexpr auto max_depth = size_t{64};
  if (depth > max_depth) {
    diagnostic::warning("document nesting exceeds limit of {} levels",
                        max_depth)
      .emit(diag);
    return false;
  }
  if (node.IsMap()) {
    for (auto const& entry : node) {
      std::ignore = entry.first.as<std::string>();
      if (not validate_yaml_node(entry.second, diag, depth + 1)) {
        return false;
      }
    }
  } else if (node.IsSequence()) {
    for (auto const& entry : node) {
      if (not validate_yaml_node(entry, diag, depth + 1)) {
        return false;
      }
    }
  }
  return true;
}

auto append_yaml_node(auto&& field, YAML::Node const& node,
                      diagnostic_handler& diag) -> void {
  switch (node.Type()) {
    case YAML::NodeType::Undefined:
      diagnostic::warning("yaml parser encountered undefined field").emit(diag);
      [[fallthrough]];
    case YAML::NodeType::Null:
      field.null();
      return;
    case YAML::NodeType::Scalar:
      if (try_as<bool>(node, field) or try_as<int64_t>(node, field)
          or try_as<uint64_t>(node, field) or try_as<double>(node, field)) {
        return;
      }
      field.data_unparsed(node.Scalar());
      return;
    case YAML::NodeType::Sequence: {
      auto list = field.list();
      for (auto const& entry : node) {
        append_yaml_node(list, entry, diag);
      }
      return;
    }
    case YAML::NodeType::Map: {
      auto record = field.record();
      for (auto const& entry : node) {
        append_yaml_node(record.field(entry.first.as<std::string>()),
                         entry.second, diag);
      }
      return;
    }
  }
}

auto load_document(nova::EventBuilder& builder, std::string const& document,
                   diagnostic_handler& diag) -> void {
  try {
    auto node = YAML::Load(document);
    if (not node.IsDefined()) {
      diagnostic::warning("document is not valid").emit(diag);
      return;
    }
    if (not node.IsMap()) {
      diagnostic::warning("document is not a map").emit(diag);
      return;
    }
    if (not validate_yaml_node(node, diag)) {
      return;
    }
    auto row = builder.event();
    for (auto const& entry : node) {
      append_yaml_node(row.field(entry.first.as<std::string>()), entry.second,
                       diag);
    }
  } catch (YAML::Exception const& err) {
    diagnostic::warning("failed to load YAML document: {}", err.what())
      .emit(diag);
  }
}

class ReadYamlEvents final : public Operator<chunk_ptr, nova::Events> {
public:
  explicit ReadYamlEvents(ReadYamlArgs args)
    : args_{std::move(args)}, timeout_{args_.msb_options.settings.timeout} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    dh_.emplace(std::in_place, ctx.dh(), [](diagnostic d) {
      d.message = fmt::format("yaml parser: {}", d.message);
      return d;
    });
    auto builder = nova::EventBuilder::make(
      nova::event_builder_settings(args_.msb_options), **dh_);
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
    if (builder_) {
      if (not buffer_.empty()) {
        process_line(buffer_);
        buffer_.clear();
      }
      if (not document_.empty()) {
        load_document(*builder_, document_, **dh_);
        document_.clear();
      }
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
    serde("document", document_);
    serde("ended_on_carriage_return", ended_on_carriage_return_);
    if (serde.is_loading()) {
      timeout_.reset();
    }
  }

private:
  auto process_line(std::string_view line) -> void {
    if (line == document_end_marker or line == document_start_marker) {
      if (not document_.empty()) {
        load_document(*builder_, document_, **dh_);
        document_.clear();
      }
      return;
    }
    fmt::format_to(std::back_inserter(document_), "{}\n", line);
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

  ReadYamlArgs args_;
  std::string buffer_;
  std::string document_;
  bool ended_on_carriage_return_ = false;
  Option<Box<transforming_diagnostic_handler>> dh_;
  Option<nova::EventBuilder> builder_;
  BatchTimeout timeout_;
  Meter ingress_bytes_;
  Meter ingress_events_;
};

class read_yaml final : public virtual operator_factory_plugin,
                        public virtual ReadOperatorPlugin {
public:
  auto name() const -> std::string override {
    return "read_yaml";
  }

  auto describe() const -> Description override {
    auto d = Describer<ReadYamlArgs, ReadYaml, ReadYamlEvents>{};
    auto msb = add_msb_to_describer(d, &ReadYamlArgs::msb_options);
    d.validate([msb](DescribeCtx& ctx) -> Empty {
      msb(ctx);
      return nova::validate_event_builder_options(msb, ctx);
    });
    return d.without_optimize();
  }

  auto read_properties() const -> read_properties_t override {
    return {
      .extensions = {"yaml", "yml"},
      .mime_types = {"application/yaml", "text/yaml", "text/x-yaml"},
    };
  }

  auto read_detection_candidates() const
    -> std::vector<read_detection_candidate> override {
    return {
      read_detection::candidate(
        "read_yaml", read_detection::specificity::document, detect_yaml),
    };
  }

private:
  static auto detect_yaml(read_detection_input input) -> read_detection_result {
    namespace rd = read_detection;
    if (not unicode::is_valid_utf8(input.bytes)) {
      if (not input.eof and unicode::is_valid_utf8_prefix(input.bytes)) {
        return rd::need_more();
      }
      return rd::reject();
    }
    auto bytes = detail::trim_front(input.bytes);
    if (bytes.empty()) {
      return input.eof ? rd::reject() : rd::need_more();
    }
    // Flow-style YAML at the top level is indistinguishable from broken
    // JSON, so input that looks like JSON belongs to the JSON detectors.
    if (bytes.front() == '{' or bytes.front() == '[') {
      return rd::reject();
    }
    // Bound the dry run to a handful of complete lines so that a chunk
    // boundary cannot split a token and the probe cost stays constant.
    auto end = size_t{0};
    auto num_lines = size_t{0};
    constexpr auto max_lines = size_t{8};
    while (num_lines < max_lines) {
      auto newline = bytes.find('\n', end);
      if (newline == std::string_view::npos) {
        break;
      }
      end = newline + 1;
      ++num_lines;
    }
    auto document = bytes;
    if (num_lines == max_lines) {
      document = bytes.substr(0, end);
    } else if (not input.eof) {
      if (end == 0) {
        return rd::need_more();
      }
      document = bytes.substr(0, end);
    }
    // Run the actual YAML parser on the sampled document. `read_yaml` skips
    // top-level non-map documents, so only maps count as evidence.
    try {
      auto node = YAML::Load(std::string{document});
      if (not node.IsMap()) {
        return rd::reject();
      }
      for (auto const& entry : node) {
        if (not entry.first.IsScalar()) {
          return rd::reject();
        }
      }
      return rd::match();
    } catch (YAML::Exception const&) {
      // A truncated sample can fail mid-structure; more input may fix it.
      return input.eof ? rd::reject() : rd::need_more();
    }
  }
};

struct ParseYamlArgs {
  nova::ValueArgument x;
  nova::EventBuilder::Settings settings;
  location call;
};

class ParseYamlFunction {
public:
  static auto eval(ParseYamlArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    auto const length = frame.length();
    auto strings = args.x.data.get_alternative<nova::String>();
    auto accepted
      = strings ? strings->present : nova::storage::BitMap{length, false};
    if (auto nulls = args.x.data.get_alternative<nova::Null>()) {
      accepted = accepted | nulls->present;
    }
    if (auto invalid = frame.mask().and_not(accepted); invalid.any()) {
      auto row = *nova::storage::true_bits(invalid).begin();
      match(args.x.data.get(row), [&]<class Tag>(nova::RowView<Tag>) {
        diagnostic::warning("`parse_yaml` expected `string`, got `{}`",
                            nova::Type<Tag>::static_name)
          .primary(args.x.source)
          .emit(frame);
      });
    }
    auto dh = transforming_diagnostic_handler{
      frame, [&](diagnostic d) {
        if (not d.has_location()) {
          d.annotations.emplace_back(true, std::string{}, args.call);
        }
        return d;
      }};
    auto builder = nova::EventBuilder::make_prevalidated(args.settings, dh);
    for (auto row = nova::storage::Index{0}; row < length; ++row) {
      if (not frame.mask().get(row)) {
        builder.skip();
        continue;
      }
      if (not strings or not strings->present.get(row)) {
        builder.value().null();
        continue;
      }
      try {
        auto node = YAML::Load(std::string{*strings->data.get(row)});
        if (not node.IsDefined()) {
          diagnostic::warning("document is not valid").emit(dh);
          builder.value().null();
          continue;
        }
        if (not validate_yaml_node(node, dh)) {
          builder.value().null();
          continue;
        }
        append_yaml_node(builder.value(), node, dh);
      } catch (YAML::Exception const& err) {
        diagnostic::warning("failed to load YAML document: {}", err.what())
          .emit(dh);
        builder.value().null();
      }
    }
    return builder.finish_data();
  }
};

class parse_yaml final : public virtual nova::FunctionPlugin {
public:
  auto name() const -> std::string override {
    return "parse_yaml";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<ParseYamlArgs, ParseYamlFunction>{};
    d.positional("x", &ParseYamlArgs::x, "string");
    d.call_location(&ParseYamlArgs::call);
    d.validate(
      nova::add_event_builder_to_describer(d, &ParseYamlArgs::settings));
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto expr = ast::expression{};
    // TODO: Consider adding a `many` option to expect multiple yaml values.
    auto parser = argument_parser2::function(name());
    parser.positional("x", expr, "string");
    auto msb_parser = multi_series_builder_argument_parser{};
    msb_parser.add_policy_to_parser(parser);
    msb_parser.add_settings_to_parser(
      parser, true, multi_series_builder_argument_parser::merge_option::hidden);
    TRY(parser.parse(inv, ctx));
    TRY(auto msb_opts, msb_parser.get_options(ctx));
    return function_use::make(
      [call = inv.call.get_location(), msb_opts = std::move(msb_opts),
       expr = std::move(expr)](evaluator eval, session ctx) {
        return map_series(eval(expr), [&](series arg) {
          auto f = detail::overload{
            [&](const arrow::NullArray&) -> multi_series {
              return arg;
            },
            [&](const arrow::StringArray& arg) -> multi_series {
              auto builder = multi_series_builder{
                msb_opts,
                ctx,
                modules::get_schema,
                detail::data_builder::non_number_parser,
              };
              for (int64_t i = 0; i < arg.length(); ++i) {
                if (arg.IsNull(i)) {
                  builder.null();
                  continue;
                }
                load_document(builder, arg.GetString(i), false, ctx);
              }
              return multi_series{builder.finalize()};
            },
            [&](const auto&) -> multi_series {
              diagnostic::warning("`parse_yaml` expected `string`, got `{}`",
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

struct WriteYamlArgs {};

class WriteYaml final : public Operator<table_slice, chunk_ptr> {
public:
  explicit WriteYaml(WriteYamlArgs args) {
    TENZIR_UNUSED(args);
  }

  auto process(table_slice input, Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<void> override {
    if (auto chunk = render_yaml(std::move(input), ctx.dh())) {
      co_await push(std::move(chunk));
    }
  }
};

class WriteYamlEvents final : public Operator<nova::Events, chunk_ptr> {
public:
  explicit WriteYamlEvents(WriteYamlArgs args) {
    TENZIR_UNUSED(args);
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    egress_events_ = ctx.make_meter(MeterKind::egress_events);
    egress_bytes_ = ctx.make_meter(MeterKind::egress_bytes);
    co_return;
  }

  auto process(nova::Events input, Push<chunk_ptr>& downstream, OpCtx& ctx)
    -> Task<void> override {
    auto push = EgressPush{downstream, egress_bytes_};
    if (auto chunk = render_yaml(input, ctx.dh())) {
      co_await push(std::move(chunk));
      egress_events_.add(static_cast<uint64_t>(input.active_count()));
    }
  }

private:
  Meter egress_events_;
  Meter egress_bytes_;
};

class write_yaml final : public virtual operator_factory_plugin,
                         public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "write_yaml";
  }

  auto describe() const -> Description override {
    auto d = Describer<WriteYamlArgs, WriteYaml, WriteYamlEvents>{};
    return d.without_optimize();
  }

  auto write_properties() const -> write_properties_t override {
    return {.extensions = {"yaml"}};
  }
};

struct PrintYamlArgs {
  nova::ValueArgument input;
  bool include_document_markers = false;
};

class PrintYamlFunction {
public:
  static auto eval(PrintYamlArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    auto builder = nova::ArrayBuilder<nova::Data>{};
    for (auto row : nova::storage::true_bits(frame.mask())) {
      builder.skip_n(row - builder.length());
      auto value = args.input.data.get(row);
      if (is<nova::RowView<nova::Null>>(value)) {
        builder.data(std::string_view{"null"});
        continue;
      }
      auto out = YAML::Emitter{};
      out.SetNullFormat(YAML::LowerNull);
      if (args.include_document_markers) {
        out << YAML::BeginDoc;
      }
      print_event_node(out, value);
      if (args.include_document_markers) {
        out << YAML::EndDoc;
      }
      if (not out.good()) {
        diagnostic::warning("failed to format YAML document")
          .primary(args.input.source)
          .emit(frame);
        builder.null();
        continue;
      }
      builder.data(std::string_view{out.c_str(), out.size()});
    }
    builder.skip_n(frame.length() - builder.length());
    return builder.finish();
  }
};

class print_yaml final : public virtual nova::FunctionPlugin {
  auto name() const -> std::string override {
    return "print_yaml";
  }

  auto is_deterministic() const -> bool override {
    return true;
  }

  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<PrintYamlArgs, PrintYamlFunction>{};
    d.positional("input", &PrintYamlArgs::input, "any");
    d.named("include_document_markers",
            &PrintYamlArgs::include_document_markers);
    return std::move(d).finish();
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto expr = ast::expression{};
    auto include_document_markers = Option<location>{};
    auto parser = argument_parser2::function(name());
    parser.positional("input", expr, "any");
    parser.named("include_document_markers", include_document_markers);
    TRY(parser.parse(inv, ctx));
    return function_use::make(
      [call = inv.call.get_location(), expr = std::move(expr),
       include_document_markers](evaluator eval, session) -> multi_series {
        return map_series(eval(expr), [&](series values) -> multi_series {
          if (values.type.kind().is<null_type>()) {
            auto builder = type_to_arrow_builder_t<string_type>{};
            for (int64_t i = 0; i < values.length(); ++i) {
              check(builder.Append("null"));
            }
            return series{string_type{}, check(builder.Finish())};
          }
          const auto work = [&](const auto& arr) -> multi_series {
            YAML::Emitter out;
            out.SetNullFormat(YAML::LowerNull);
            auto builder = type_to_arrow_builder_t<string_type>{};
            for (auto row : values3(arr)) {
              if (not row) {
                check(builder.Append("null"));
                continue;
              }
              if (include_document_markers) {
                print_document(out, *row);
              } else {
                print_node(out, *row);
              }
              auto str = std::string_view{out.c_str(), out.size()};
              check(builder.Append(str));
            }
            return series{string_type{}, check(builder.Finish())};
          };
          const auto resolved = resolve_enumerations(std::move(values));
          return match(*resolved.array, work);
        });
      });
  }
};

} // namespace
} // namespace tenzir::plugins::yaml

TENZIR_REGISTER_PLUGIN(tenzir::plugins::yaml::read_yaml)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::yaml::parse_yaml)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::yaml::write_yaml)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::yaml::print_yaml)
