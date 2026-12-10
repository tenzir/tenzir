//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

// Generated from the Effect API definitions in `platform/services/shared/api`.
// Do not edit. Run `bun tools/codegen/main.ts` in the platform checkout.

#include <tenzir/controller/api_support.hpp>
#include <tenzir/controller/generated/api.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/try.hpp>

#include <fmt/format.h>

#include <iterator>
#include <regex>
#include <simdjson.h>
#include <string_view>
#include <utility>

namespace tenzir {

namespace {

/// Lifts anything the call itself can fail with into `CallError`, so that a
/// `CO_TRY` has one conversion to make rather than two.
struct AsCallError {
  template <class Failed>
    requires std::constructible_from<CallError, Failed>
  auto operator()(Failed failed) const -> CallError {
    return CallError{std::move(failed)};
  }
};

inline constexpr auto as_call_error = AsCallError{};

/// A body that did not match the schema chosen for it. Distinct from a status
/// nobody declared: there, no schema was chosen at all.
[[maybe_unused]] auto as_parse_error(ParseError error) -> CallError {
  return CallError{std::move(error)};
}

/// A body that could not be read under a status that does declare one.
[[maybe_unused]] auto
as_response_error(std::uint16_t status, std::string const& body) {
  return [status, body](ParseError) -> CallError {
    return CallError{
      ResponseError{ResponseError::Reason::decode, status, body}};
  };
}

} // namespace

// ── Codecs ──────────────────────────────────────────────────────────────────

auto parse_unauthorized(simdjson::dom::element value)
  -> Result<Unauthorized, ParseError>;
auto parse_rate_limited(simdjson::dom::element value)
  -> Result<RateLimited, ParseError>;
auto parse_internal_server_error(simdjson::dom::element value)
  -> Result<InternalServerError, ParseError>;
auto parse_unauthenticated(simdjson::dom::element value)
  -> Result<Unauthenticated, ParseError>;
auto parse_credential_conflict(simdjson::dom::element value)
  -> Result<CredentialConflict, ParseError>;
auto parse_validation(simdjson::dom::element value)
  -> Result<Validation, ParseError>;
auto parse_not_found(simdjson::dom::element value)
  -> Result<NotFound, ParseError>;
auto parse_too_large(simdjson::dom::element value)
  -> Result<TooLarge, ParseError>;
auto parse_service_unavailable(simdjson::dom::element value)
  -> Result<ServiceUnavailable, ParseError>;
auto parse_ingest_unavailable_error(simdjson::dom::element value)
  -> Result<IngestUnavailableError, ParseError>;
auto parse_invalid_configuration(simdjson::dom::element value)
  -> Result<InvalidConfiguration, ParseError>;
auto parse_configuration_conflict(simdjson::dom::element value)
  -> Result<ConfigurationConflict, ParseError>;
auto parse_invalid_pipeline(simdjson::dom::element value)
  -> Result<InvalidPipeline, ParseError>;
auto parse_pipeline_exists(simdjson::dom::element value)
  -> Result<PipelineExists, ParseError>;
auto parse_execution_unavailable(simdjson::dom::element value)
  -> Result<ExecutionUnavailable, ParseError>;
auto parse_channel_tap_rejected(simdjson::dom::element value)
  -> Result<ChannelTapRejected, ParseError>;
auto parse_pipeline_not_found(simdjson::dom::element value)
  -> Result<PipelineNotFound, ParseError>;
auto parse_busy(simdjson::dom::element value) -> Result<Busy, ParseError>;
auto parse_suspended(simdjson::dom::element value)
  -> Result<Suspended, ParseError>;
auto write_json(Unauthorized const& value, std::string& out) -> void;
auto write_json(RateLimited const& value, std::string& out) -> void;
auto write_json(InternalServerError const& value, std::string& out) -> void;
auto write_json(Unauthenticated const& value, std::string& out) -> void;
auto write_json(CredentialConflict const& value, std::string& out) -> void;
auto write_json(Validation const& value, std::string& out) -> void;
auto write_json(NotFound const& value, std::string& out) -> void;
auto write_json(TooLarge const& value, std::string& out) -> void;
auto write_json(ServiceUnavailable const& value, std::string& out) -> void;
auto write_json(IngestUnavailableError const& value, std::string& out) -> void;
auto write_json(InvalidConfiguration const& value, std::string& out) -> void;
auto write_json(ConfigurationConflict const& value, std::string& out) -> void;
auto write_json(InvalidPipeline const& value, std::string& out) -> void;
auto write_json(PipelineExists const& value, std::string& out) -> void;
auto write_json(ExecutionUnavailable const& value, std::string& out) -> void;
auto write_json(ChannelTapRejected const& value, std::string& out) -> void;
auto write_json(PipelineNotFound const& value, std::string& out) -> void;
auto write_json(Busy const& value, std::string& out) -> void;
auto write_json(Suspended const& value, std::string& out) -> void;

// ── Failures ────────────────────────────────────────────────────────────────

auto parse_unauthorized(simdjson::dom::element value)
  -> Result<Unauthorized, ParseError> {
  TRY(auto object, api::object_of(value, "Unauthorized"));

  TRY(auto tag_raw, api::field(object, "_tag", "Unauthorized"));
  TRY(auto tag, api::string_of(tag_raw, "Unauthorized"));
  if (tag != "Unauthorized") {
    return Err{ParseError{"Unauthorized", "expected `_tag` 'Unauthorized'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "Unauthorized"));
  TRY(auto message, api::string_of(message_raw, "Unauthorized.message"));

  return Unauthorized{std::move(message)};
}

auto write_json(Unauthorized const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"Unauthorized\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_rate_limited(simdjson::dom::element value)
  -> Result<RateLimited, ParseError> {
  TRY(auto object, api::object_of(value, "RateLimited"));

  TRY(auto tag_raw, api::field(object, "_tag", "RateLimited"));
  TRY(auto tag, api::string_of(tag_raw, "RateLimited"));
  if (tag != "RateLimited") {
    return Err{ParseError{"RateLimited", "expected `_tag` 'RateLimited'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "RateLimited"));
  TRY(auto message, api::string_of(message_raw, "RateLimited.message"));

  TRY(auto retry_after_seconds_raw,
      api::field(object, "retryAfterSeconds", "RateLimited"));
  TRY(auto retry_after_seconds,
      api::int64_of(retry_after_seconds_raw, "RateLimited.retryAfterSeconds"));

  return RateLimited{std::move(message), std::move(retry_after_seconds)};
}

auto write_json(RateLimited const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"RateLimited\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += ",\"retryAfterSeconds\":";
  fmt::format_to(std::back_inserter(out), "{}", value.retry_after_seconds);
  out += '}';
}

auto parse_internal_server_error(simdjson::dom::element value)
  -> Result<InternalServerError, ParseError> {
  TRY(auto object, api::object_of(value, "InternalServerError"));

  TRY(auto tag_raw, api::field(object, "_tag", "InternalServerError"));
  TRY(auto tag, api::string_of(tag_raw, "InternalServerError"));
  if (tag != "InternalServerError") {
    return Err{ParseError{"InternalServerError",
                          "expected `_tag` 'InternalServerError'"}};
  }

  return InternalServerError{};
}

auto write_json(InternalServerError const&, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"InternalServerError\"";
  out += '}';
}

auto parse_unauthenticated(simdjson::dom::element value)
  -> Result<Unauthenticated, ParseError> {
  TRY(auto object, api::object_of(value, "Unauthenticated"));

  TRY(auto tag_raw, api::field(object, "_tag", "Unauthenticated"));
  TRY(auto tag, api::string_of(tag_raw, "Unauthenticated"));
  if (tag != "Unauthenticated") {
    return Err{
      ParseError{"Unauthenticated", "expected `_tag` 'Unauthenticated'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "Unauthenticated"));
  TRY(auto message, api::string_of(message_raw, "Unauthenticated.message"));

  return Unauthenticated{std::move(message)};
}

auto write_json(Unauthenticated const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"Unauthenticated\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_credential_conflict(simdjson::dom::element value)
  -> Result<CredentialConflict, ParseError> {
  TRY(auto object, api::object_of(value, "CredentialConflict"));

  TRY(auto tag_raw, api::field(object, "_tag", "CredentialConflict"));
  TRY(auto tag, api::string_of(tag_raw, "CredentialConflict"));
  if (tag != "CredentialConflict") {
    return Err{
      ParseError{"CredentialConflict", "expected `_tag` 'CredentialConflict'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "CredentialConflict"));
  TRY(auto message, api::string_of(message_raw, "CredentialConflict.message"));

  return CredentialConflict{std::move(message)};
}

auto write_json(CredentialConflict const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"CredentialConflict\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_validation(simdjson::dom::element value)
  -> Result<Validation, ParseError> {
  TRY(auto object, api::object_of(value, "Validation"));

  TRY(auto tag_raw, api::field(object, "_tag", "Validation"));
  TRY(auto tag, api::string_of(tag_raw, "Validation"));
  if (tag != "Validation") {
    return Err{ParseError{"Validation", "expected `_tag` 'Validation'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "Validation"));
  TRY(auto message, api::string_of(message_raw, "Validation.message"));

  return Validation{std::move(message)};
}

auto write_json(Validation const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"Validation\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_not_found(simdjson::dom::element value)
  -> Result<NotFound, ParseError> {
  TRY(auto object, api::object_of(value, "NotFound"));

  TRY(auto tag_raw, api::field(object, "_tag", "NotFound"));
  TRY(auto tag, api::string_of(tag_raw, "NotFound"));
  if (tag != "NotFound") {
    return Err{ParseError{"NotFound", "expected `_tag` 'NotFound'"}};
  }

  return NotFound{};
}

auto write_json(NotFound const&, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"NotFound\"";
  out += '}';
}

auto parse_too_large(simdjson::dom::element value)
  -> Result<TooLarge, ParseError> {
  TRY(auto object, api::object_of(value, "TooLarge"));

  TRY(auto tag_raw, api::field(object, "_tag", "TooLarge"));
  TRY(auto tag, api::string_of(tag_raw, "TooLarge"));
  if (tag != "TooLarge") {
    return Err{ParseError{"TooLarge", "expected `_tag` 'TooLarge'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "TooLarge"));
  TRY(auto message, api::string_of(message_raw, "TooLarge.message"));

  return TooLarge{std::move(message)};
}

auto write_json(TooLarge const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"TooLarge\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_service_unavailable(simdjson::dom::element value)
  -> Result<ServiceUnavailable, ParseError> {
  TRY(auto object, api::object_of(value, "ServiceUnavailable"));

  TRY(auto tag_raw, api::field(object, "_tag", "ServiceUnavailable"));
  TRY(auto tag, api::string_of(tag_raw, "ServiceUnavailable"));
  if (tag != "ServiceUnavailable") {
    return Err{
      ParseError{"ServiceUnavailable", "expected `_tag` 'ServiceUnavailable'"}};
  }

  return ServiceUnavailable{};
}

auto write_json(ServiceUnavailable const&, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"ServiceUnavailable\"";
  out += '}';
}

auto parse_ingest_unavailable_error(simdjson::dom::element value)
  -> Result<IngestUnavailableError, ParseError> {
  TRY(auto object, api::object_of(value, "IngestUnavailableError"));

  TRY(auto tag_raw, api::field(object, "_tag", "IngestUnavailableError"));
  TRY(auto tag, api::string_of(tag_raw, "IngestUnavailableError"));
  if (tag != "IngestUnavailable") {
    return Err{ParseError{"IngestUnavailableError",
                          "expected `_tag` 'IngestUnavailable'"}};
  }

  TRY(auto message_raw,
      api::field(object, "message", "IngestUnavailableError"));
  TRY(auto message,
      api::string_of(message_raw, "IngestUnavailableError.message"));

  TRY(auto region_raw, api::field(object, "region", "IngestUnavailableError"));
  TRY(auto region, api::string_of(region_raw, "IngestUnavailableError.region"));

  auto cloud = Option<std::string>{None{}};
  if (auto cloud_raw = api::optional_field(object, "cloud")) {
    TRY(auto cloud_present,
        api::string_of(*cloud_raw, "IngestUnavailableError.cloud"));
    cloud = std::move(cloud_present);
  }

  return IngestUnavailableError{std::move(message), std::move(region),
                                std::move(cloud)};
}

auto write_json(IngestUnavailableError const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"IngestUnavailable\"";
  auto field_separator = ",";
  out += field_separator;
  field_separator = ",";
  out += "\"message\":";
  api::write_string(value.message, out);
  out += field_separator;
  field_separator = ",";
  out += "\"region\":";
  api::write_string(value.region, out);
  if (value.cloud) {
    out += field_separator;
    field_separator = ",";
    out += "\"cloud\":";
    if (value.cloud) {
      api::write_string(*value.cloud, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto parse_invalid_configuration(simdjson::dom::element value)
  -> Result<InvalidConfiguration, ParseError> {
  TRY(auto object, api::object_of(value, "InvalidConfiguration"));

  TRY(auto tag_raw, api::field(object, "_tag", "InvalidConfiguration"));
  TRY(auto tag, api::string_of(tag_raw, "InvalidConfiguration"));
  if (tag != "InvalidConfiguration") {
    return Err{ParseError{"InvalidConfiguration",
                          "expected `_tag` 'InvalidConfiguration'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "InvalidConfiguration"));
  TRY(auto message,
      api::string_of(message_raw, "InvalidConfiguration.message"));

  return InvalidConfiguration{std::move(message)};
}

auto write_json(InvalidConfiguration const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"InvalidConfiguration\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_configuration_conflict(simdjson::dom::element value)
  -> Result<ConfigurationConflict, ParseError> {
  TRY(auto object, api::object_of(value, "ConfigurationConflict"));

  TRY(auto tag_raw, api::field(object, "_tag", "ConfigurationConflict"));
  TRY(auto tag, api::string_of(tag_raw, "ConfigurationConflict"));
  if (tag != "ConfigurationConflict") {
    return Err{ParseError{"ConfigurationConflict",
                          "expected `_tag` 'ConfigurationConflict'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "ConfigurationConflict"));
  TRY(auto message,
      api::string_of(message_raw, "ConfigurationConflict.message"));

  return ConfigurationConflict{std::move(message)};
}

auto write_json(ConfigurationConflict const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"ConfigurationConflict\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_invalid_pipeline(simdjson::dom::element value)
  -> Result<InvalidPipeline, ParseError> {
  TRY(auto object, api::object_of(value, "InvalidPipeline"));

  TRY(auto tag_raw, api::field(object, "_tag", "InvalidPipeline"));
  TRY(auto tag, api::string_of(tag_raw, "InvalidPipeline"));
  if (tag != "InvalidPipeline") {
    return Err{
      ParseError{"InvalidPipeline", "expected `_tag` 'InvalidPipeline'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "InvalidPipeline"));
  TRY(auto message, api::string_of(message_raw, "InvalidPipeline.message"));

  auto diagnostics = Option<std::vector<Diagnostic>>{None{}};
  if (auto diagnostics_raw = api::optional_field(object, "diagnostics")) {
    auto diagnostics_present = std::vector<Diagnostic>{};
    auto diagnostics_present_array = simdjson::dom::array{};
    if ((*diagnostics_raw).get_array().get(diagnostics_present_array)
        != simdjson::SUCCESS) {
      return Err{
        ParseError{"InvalidPipeline.diagnostics", "expected an array"}};
    }
    for (auto diagnostics_present_item : diagnostics_present_array) {
      TRY(auto diagnostics_present_decoded,
          parse_diagnostic(diagnostics_present_item));
      diagnostics_present.push_back(std::move(diagnostics_present_decoded));
    }
    diagnostics = std::move(diagnostics_present);
  }

  auto sources = Option<ApiSources>{None{}};
  if (auto sources_raw = api::optional_field(object, "sources")) {
    TRY(auto sources_present, parse_api_sources(*sources_raw));
    sources = std::move(sources_present);
  }

  return InvalidPipeline{std::move(message), std::move(diagnostics),
                         std::move(sources)};
}

auto write_json(InvalidPipeline const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"InvalidPipeline\"";
  auto field_separator = ",";
  out += field_separator;
  field_separator = ",";
  out += "\"message\":";
  api::write_string(value.message, out);
  if (value.diagnostics) {
    out += field_separator;
    field_separator = ",";
    out += "\"diagnostics\":";
    if (value.diagnostics) {
      {
        out += '[';
        auto separator0 = "";
        for (auto const& element0 : *value.diagnostics) {
          out += separator0;
          separator0 = ",";
          write_json(element0, out);
        }
        out += ']';
      }
    } else {
      out += "null";
    }
  }
  if (value.sources) {
    out += field_separator;
    field_separator = ",";
    out += "\"sources\":";
    if (value.sources) {
      write_json(*value.sources, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto parse_pipeline_exists(simdjson::dom::element value)
  -> Result<PipelineExists, ParseError> {
  TRY(auto object, api::object_of(value, "PipelineExists"));

  TRY(auto tag_raw, api::field(object, "_tag", "PipelineExists"));
  TRY(auto tag, api::string_of(tag_raw, "PipelineExists"));
  if (tag != "PipelineExists") {
    return Err{
      ParseError{"PipelineExists", "expected `_tag` 'PipelineExists'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "PipelineExists"));
  TRY(auto message, api::string_of(message_raw, "PipelineExists.message"));

  return PipelineExists{std::move(message)};
}

auto write_json(PipelineExists const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"PipelineExists\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_execution_unavailable(simdjson::dom::element value)
  -> Result<ExecutionUnavailable, ParseError> {
  TRY(auto object, api::object_of(value, "ExecutionUnavailable"));

  TRY(auto tag_raw, api::field(object, "_tag", "ExecutionUnavailable"));
  TRY(auto tag, api::string_of(tag_raw, "ExecutionUnavailable"));
  if (tag != "ExecutionUnavailable") {
    return Err{ParseError{"ExecutionUnavailable",
                          "expected `_tag` 'ExecutionUnavailable'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "ExecutionUnavailable"));
  TRY(auto message,
      api::string_of(message_raw, "ExecutionUnavailable.message"));

  return ExecutionUnavailable{std::move(message)};
}

auto write_json(ExecutionUnavailable const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"ExecutionUnavailable\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_channel_tap_rejected(simdjson::dom::element value)
  -> Result<ChannelTapRejected, ParseError> {
  TRY(auto object, api::object_of(value, "ChannelTapRejected"));

  TRY(auto tag_raw, api::field(object, "_tag", "ChannelTapRejected"));
  TRY(auto tag, api::string_of(tag_raw, "ChannelTapRejected"));
  if (tag != "ChannelTapRejected") {
    return Err{
      ParseError{"ChannelTapRejected", "expected `_tag` 'ChannelTapRejected'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "ChannelTapRejected"));
  TRY(auto message, api::string_of(message_raw, "ChannelTapRejected.message"));

  return ChannelTapRejected{std::move(message)};
}

auto write_json(ChannelTapRejected const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"ChannelTapRejected\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_pipeline_not_found(simdjson::dom::element value)
  -> Result<PipelineNotFound, ParseError> {
  TRY(auto object, api::object_of(value, "PipelineNotFound"));

  TRY(auto tag_raw, api::field(object, "_tag", "PipelineNotFound"));
  TRY(auto tag, api::string_of(tag_raw, "PipelineNotFound"));
  if (tag != "PipelineNotFound") {
    return Err{
      ParseError{"PipelineNotFound", "expected `_tag` 'PipelineNotFound'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "PipelineNotFound"));
  TRY(auto message, api::string_of(message_raw, "PipelineNotFound.message"));

  return PipelineNotFound{std::move(message)};
}

auto write_json(PipelineNotFound const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"PipelineNotFound\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_busy(simdjson::dom::element value) -> Result<Busy, ParseError> {
  TRY(auto object, api::object_of(value, "Busy"));

  TRY(auto tag_raw, api::field(object, "_tag", "Busy"));
  TRY(auto tag, api::string_of(tag_raw, "Busy"));
  if (tag != "Busy") {
    return Err{ParseError{"Busy", "expected `_tag` 'Busy'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "Busy"));
  TRY(auto message, api::string_of(message_raw, "Busy.message"));

  return Busy{std::move(message)};
}

auto write_json(Busy const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"Busy\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto parse_suspended(simdjson::dom::element value)
  -> Result<Suspended, ParseError> {
  TRY(auto object, api::object_of(value, "Suspended"));

  TRY(auto tag_raw, api::field(object, "_tag", "Suspended"));
  TRY(auto tag, api::string_of(tag_raw, "Suspended"));
  if (tag != "Suspended") {
    return Err{ParseError{"Suspended", "expected `_tag` 'Suspended'"}};
  }

  TRY(auto message_raw, api::field(object, "message", "Suspended"));
  TRY(auto message, api::string_of(message_raw, "Suspended.message"));

  return Suspended{std::move(message)};
}

auto write_json(Suspended const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"Suspended\"";
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

// ── Decoding ────────────────────────────────────────────────────────────────

auto parse_no_principal(simdjson::dom::element value)
  -> Result<NoPrincipal, ParseError> {
  TRY(auto object, api::object_of(value, "NoPrincipal"));

  TRY(auto tag_raw, api::field(object, "_tag", "NoPrincipal"));
  TRY(auto tag, api::string_of(tag_raw, "NoPrincipal"));
  if (tag != "NoPrincipal") {
    return Err{ParseError{"NoPrincipal", "expected `_tag` 'NoPrincipal'"}};
  }

  return NoPrincipal{};
}

auto parse_user_principal(simdjson::dom::element value)
  -> Result<UserPrincipal, ParseError> {
  TRY(auto object, api::object_of(value, "UserPrincipal"));

  TRY(auto tag_raw, api::field(object, "_tag", "UserPrincipal"));
  TRY(auto tag, api::string_of(tag_raw, "UserPrincipal"));
  if (tag != "UserPrincipal") {
    return Err{ParseError{"UserPrincipal", "expected `_tag` 'UserPrincipal'"}};
  }

  return UserPrincipal{};
}

auto DeploymentId::make(std::string value) -> Result<DeploymentId, ParseError> {
  static constexpr auto source = std::string_view{
    R"(^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"DeploymentId",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return DeploymentId{std::move(value)};
}

auto parse_deployment_id(simdjson::dom::element value)
  -> Result<DeploymentId, ParseError> {
  TRY(auto raw, api::string_of(value, "DeploymentId"));
  return DeploymentId::make(std::move(raw));
}

auto WorkspaceId::make(std::string value) -> Result<WorkspaceId, ParseError> {
  static constexpr auto source = std::string_view{
    R"(^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"WorkspaceId",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return WorkspaceId{std::move(value)};
}

auto parse_workspace_id(simdjson::dom::element value)
  -> Result<WorkspaceId, ParseError> {
  TRY(auto raw, api::string_of(value, "WorkspaceId"));
  return WorkspaceId::make(std::move(raw));
}

auto parse_deployment_info(simdjson::dom::element value)
  -> Result<DeploymentInfo, ParseError> {
  TRY(auto object, api::object_of(value, "DeploymentInfo"));

  TRY(auto id_raw, api::field(object, "id", "DeploymentInfo"));
  TRY(auto id, parse_deployment_id(id_raw));

  TRY(auto workspace_id_raw,
      api::field(object, "workspaceId", "DeploymentInfo"));
  TRY(auto workspace_id, parse_workspace_id(workspace_id_raw));

  TRY(auto name_raw, api::field(object, "name", "DeploymentInfo"));
  TRY(auto name, api::string_of(name_raw, "DeploymentInfo.name"));

  auto version = Option<std::string>{None{}};
  if (auto version_raw = api::optional_field(object, "version")) {
    TRY(auto version_present,
        api::string_of(*version_raw, "DeploymentInfo.version"));
    version = std::move(version_present);
  }

  auto last_seen = Option<time>{None{}};
  if (auto last_seen_raw = api::optional_field(object, "lastSeen")) {
    TRY(auto last_seen_present,
        api::time_of(*last_seen_raw, "DeploymentInfo.lastSeen"));
    last_seen = std::move(last_seen_present);
  }

  return DeploymentInfo{std::move(id), std::move(workspace_id), std::move(name),
                        std::move(version), std::move(last_seen)};
}

auto OrganizationId::make(std::string value)
  -> Result<OrganizationId, ParseError> {
  static constexpr auto source = std::string_view{
    R"(^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"OrganizationId",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return OrganizationId{std::move(value)};
}

auto parse_organization_id(simdjson::dom::element value)
  -> Result<OrganizationId, ParseError> {
  TRY(auto raw, api::string_of(value, "OrganizationId"));
  return OrganizationId::make(std::move(raw));
}

auto parse_deployment_principal(simdjson::dom::element value)
  -> Result<DeploymentPrincipal, ParseError> {
  TRY(auto object, api::object_of(value, "DeploymentPrincipal"));

  TRY(auto tag_raw, api::field(object, "_tag", "DeploymentPrincipal"));
  TRY(auto tag, api::string_of(tag_raw, "DeploymentPrincipal"));
  if (tag != "DeploymentPrincipal") {
    return Err{ParseError{"DeploymentPrincipal",
                          "expected `_tag` 'DeploymentPrincipal'"}};
  }

  TRY(auto deployment_raw,
      api::field(object, "deployment", "DeploymentPrincipal"));
  TRY(auto deployment, parse_deployment_info(deployment_raw));

  TRY(auto org_id_raw, api::field(object, "orgId", "DeploymentPrincipal"));
  TRY(auto org_id, parse_organization_id(org_id_raw));

  return DeploymentPrincipal{std::move(deployment), std::move(org_id)};
}

auto parse_principal(simdjson::dom::element value)
  -> Result<Principal, ParseError> {
  TRY(auto object, api::object_of(value, "Principal"));
  TRY(auto tag_raw, api::field(object, "_tag", "Principal"));
  TRY(auto tag, api::string_of(tag_raw, "Principal"));
  if (tag == "NoPrincipal") {
    TRY(auto member, parse_no_principal(value));
    return Principal{std::move(member)};
  }
  if (tag == "UserPrincipal") {
    TRY(auto member, parse_user_principal(value));
    return Principal{std::move(member)};
  }
  if (tag == "DeploymentPrincipal") {
    TRY(auto member, parse_deployment_principal(value));
    return Principal{std::move(member)};
  }
  return Err{ParseError{"Principal",
                        fmt::format("`_tag` '{}' is not one of NoPrincipal, "
                                    "UserPrincipal, DeploymentPrincipal",
                                    tag)}};
}

auto parse_deployment_path(simdjson::dom::element value)
  -> Result<DeploymentPath, ParseError> {
  TRY(auto object, api::object_of(value, "DeploymentPath"));

  TRY(auto org_raw, api::field(object, "org", "DeploymentPath"));
  TRY(auto org, api::string_of(org_raw, "DeploymentPath.org"));

  TRY(auto workspace_raw, api::field(object, "workspace", "DeploymentPath"));
  TRY(auto workspace,
      api::string_of(workspace_raw, "DeploymentPath.workspace"));

  TRY(auto deployment_id_raw,
      api::field(object, "deploymentId", "DeploymentPath"));
  TRY(auto deployment_id,
      api::string_of(deployment_id_raw, "DeploymentPath.deploymentId"));

  return DeploymentPath{std::move(org), std::move(workspace),
                        std::move(deployment_id)};
}

auto Uuid::make(std::string value) -> Result<Uuid, ParseError> {
  static constexpr auto source = std::string_view{
    R"(^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{
      ParseError{"Uuid", fmt::format("`{}` does not match the pattern `{}`",
                                     value, source)}};
  }
  return Uuid{std::move(value)};
}

auto parse_uuid(simdjson::dom::element value) -> Result<Uuid, ParseError> {
  TRY(auto raw, api::string_of(value, "Uuid"));
  return Uuid::make(std::move(raw));
}

auto TelemetryCount::make(std::int64_t value)
  -> Result<TelemetryCount, ParseError> {
  if (value < -9'007'199'254'740'991 or value > 9'007'199'254'740'991) {
    return Err{ParseError{"TelemetryCount",
                          "integer exceeds the wire safe-integer range"}};
  }
  if (value < 0) {
    return Err{ParseError{"TelemetryCount", "integer is below the minimum"}};
  }
  return TelemetryCount{std::move(value)};
}

auto parse_telemetry_count(simdjson::dom::element value)
  -> Result<TelemetryCount, ParseError> {
  TRY(auto raw, api::int64_of(value, "TelemetryCount"));
  return TelemetryCount::make(std::move(raw));
}

auto PipelineId::make(std::string value) -> Result<PipelineId, ParseError> {
  static constexpr auto source = std::string_view{
    R"(^[A-Za-z0-9_-][A-Za-z0-9._-]*(\/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"PipelineId",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return PipelineId{std::move(value)};
}

auto parse_pipeline_id(simdjson::dom::element value)
  -> Result<PipelineId, ParseError> {
  TRY(auto raw, api::string_of(value, "PipelineId"));
  return PipelineId::make(std::move(raw));
}

auto parse_label(simdjson::dom::element value) -> Result<Label, ParseError> {
  TRY(auto object, api::object_of(value, "Label"));

  TRY(auto key_raw, api::field(object, "key", "Label"));
  TRY(auto key, api::string_of(key_raw, "Label.key"));

  TRY(auto value_field_raw, api::field(object, "value", "Label"));
  TRY(auto value_field, api::string_of(value_field_raw, "Label.value"));

  return Label{std::move(key), std::move(value_field)};
}

auto parse_connector_meters(simdjson::dom::element value)
  -> Result<ConnectorMeters, ParseError> {
  TRY(auto object, api::object_of(value, "ConnectorMeters"));

  TRY(auto connector_raw, api::field(object, "connector", "ConnectorMeters"));
  TRY(auto connector,
      api::string_of(connector_raw, "ConnectorMeters.connector"));

  TRY(auto labels_raw, api::field(object, "labels", "ConnectorMeters"));
  auto labels = std::vector<Label>{};
  auto labels_array = simdjson::dom::array{};
  if (labels_raw.get_array().get(labels_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ConnectorMeters.labels", "expected an array"}};
  }
  for (auto labels_item : labels_array) {
    TRY(auto labels_decoded, parse_label(labels_item));
    labels.push_back(std::move(labels_decoded));
  }

  TRY(auto transport_bytes_in_raw,
      api::field(object, "transportBytesIn", "ConnectorMeters"));
  TRY(auto transport_bytes_in, parse_telemetry_count(transport_bytes_in_raw));

  TRY(auto transport_bytes_out_raw,
      api::field(object, "transportBytesOut", "ConnectorMeters"));
  TRY(auto transport_bytes_out, parse_telemetry_count(transport_bytes_out_raw));

  TRY(auto ingress_bytes_raw,
      api::field(object, "ingressBytes", "ConnectorMeters"));
  TRY(auto ingress_bytes, parse_telemetry_count(ingress_bytes_raw));

  TRY(auto ingress_events_raw,
      api::field(object, "ingressEvents", "ConnectorMeters"));
  TRY(auto ingress_events, parse_telemetry_count(ingress_events_raw));

  TRY(auto egress_bytes_raw,
      api::field(object, "egressBytes", "ConnectorMeters"));
  TRY(auto egress_bytes, parse_telemetry_count(egress_bytes_raw));

  TRY(auto egress_events_raw,
      api::field(object, "egressEvents", "ConnectorMeters"));
  TRY(auto egress_events, parse_telemetry_count(egress_events_raw));

  TRY(auto internal_bytes_in_raw,
      api::field(object, "internalBytesIn", "ConnectorMeters"));
  TRY(auto internal_bytes_in, parse_telemetry_count(internal_bytes_in_raw));

  TRY(auto internal_events_in_raw,
      api::field(object, "internalEventsIn", "ConnectorMeters"));
  TRY(auto internal_events_in, parse_telemetry_count(internal_events_in_raw));

  TRY(auto internal_bytes_out_raw,
      api::field(object, "internalBytesOut", "ConnectorMeters"));
  TRY(auto internal_bytes_out, parse_telemetry_count(internal_bytes_out_raw));

  TRY(auto internal_events_out_raw,
      api::field(object, "internalEventsOut", "ConnectorMeters"));
  TRY(auto internal_events_out, parse_telemetry_count(internal_events_out_raw));

  return ConnectorMeters{
    std::move(connector),          std::move(labels),
    std::move(transport_bytes_in), std::move(transport_bytes_out),
    std::move(ingress_bytes),      std::move(ingress_events),
    std::move(egress_bytes),       std::move(egress_events),
    std::move(internal_bytes_in),  std::move(internal_events_in),
    std::move(internal_bytes_out), std::move(internal_events_out)};
}

auto TelemetrySeconds::make(double value)
  -> Result<TelemetrySeconds, ParseError> {
  return TelemetrySeconds{std::move(value)};
}

auto parse_telemetry_seconds(simdjson::dom::element value)
  -> Result<TelemetrySeconds, ParseError> {
  TRY(auto raw, api::double_of(value, "TelemetrySeconds"));
  return TelemetrySeconds::make(std::move(raw));
}

auto parse_pipeline_sample(simdjson::dom::element value)
  -> Result<PipelineSample, ParseError> {
  TRY(auto object, api::object_of(value, "PipelineSample"));

  TRY(auto pipeline_id_raw, api::field(object, "pipelineId", "PipelineSample"));
  TRY(auto pipeline_id, parse_pipeline_id(pipeline_id_raw));

  TRY(auto run_raw, api::field(object, "run", "PipelineSample"));
  TRY(auto run, parse_telemetry_count(run_raw));

  TRY(auto window_raw, api::field(object, "window", "PipelineSample"));
  TRY(auto window, api::time_of(window_raw, "PipelineSample.window"));

  auto meters = Option<std::vector<ConnectorMeters>>{None{}};
  if (auto meters_raw = api::optional_field(object, "meters")) {
    auto meters_present = std::vector<ConnectorMeters>{};
    auto meters_present_array = simdjson::dom::array{};
    if ((*meters_raw).get_array().get(meters_present_array)
        != simdjson::SUCCESS) {
      return Err{ParseError{"PipelineSample.meters", "expected an array"}};
    }
    for (auto meters_present_item : meters_present_array) {
      TRY(auto meters_present_decoded,
          parse_connector_meters(meters_present_item));
      meters_present.push_back(std::move(meters_present_decoded));
    }
    meters = std::move(meters_present);
  }

  auto cpu_seconds = Option<TelemetrySeconds>{None{}};
  if (auto cpu_seconds_raw = api::optional_field(object, "cpuSeconds")) {
    TRY(auto cpu_seconds_present, parse_telemetry_seconds(*cpu_seconds_raw));
    cpu_seconds = std::move(cpu_seconds_present);
  }

  auto interval_seconds = Option<TelemetrySeconds>{None{}};
  if (auto interval_seconds_raw
      = api::optional_field(object, "intervalSeconds")) {
    TRY(auto interval_seconds_present,
        parse_telemetry_seconds(*interval_seconds_raw));
    interval_seconds = std::move(interval_seconds_present);
  }

  auto queued_bytes = Option<TelemetryCount>{None{}};
  if (auto queued_bytes_raw = api::optional_field(object, "queuedBytes")) {
    TRY(auto queued_bytes_present, parse_telemetry_count(*queued_bytes_raw));
    queued_bytes = std::move(queued_bytes_present);
  }

  auto activity = Option<TelemetryCount>{None{}};
  if (auto activity_raw = api::optional_field(object, "activity")) {
    TRY(auto activity_present, parse_telemetry_count(*activity_raw));
    activity = std::move(activity_present);
  }

  return PipelineSample{std::move(pipeline_id),
                        std::move(run),
                        window,
                        std::move(meters),
                        std::move(cpu_seconds),
                        std::move(interval_seconds),
                        std::move(queued_bytes),
                        std::move(activity)};
}

auto TelemetrySmallCount::make(std::int64_t value)
  -> Result<TelemetrySmallCount, ParseError> {
  if (value < -9'007'199'254'740'991 or value > 9'007'199'254'740'991) {
    return Err{ParseError{"TelemetrySmallCount",
                          "integer exceeds the wire safe-integer range"}};
  }
  if (value < 0) {
    return Err{
      ParseError{"TelemetrySmallCount", "integer is below the minimum"}};
  }
  if (value > 4294967295) {
    return Err{
      ParseError{"TelemetrySmallCount", "integer exceeds the maximum"}};
  }
  return TelemetrySmallCount{std::move(value)};
}

auto parse_telemetry_small_count(simdjson::dom::element value)
  -> Result<TelemetrySmallCount, ParseError> {
  TRY(auto raw, api::int64_of(value, "TelemetrySmallCount"));
  return TelemetrySmallCount::make(std::move(raw));
}

auto to_string(TelemetrySeverity value) -> std::string_view {
  switch (value) {
    case TelemetrySeverity::note:
      return "note";
    case TelemetrySeverity::warning:
      return "warning";
    case TelemetrySeverity::error:
      return "error";
  }
  TENZIR_UNREACHABLE();
}

auto parse_telemetry_severity(simdjson::dom::element value)
  -> Result<TelemetrySeverity, ParseError> {
  TRY(auto raw, api::string_of(value, "TelemetrySeverity"));
  if (raw == "note") {
    return TelemetrySeverity::note;
  }
  if (raw == "warning") {
    return TelemetrySeverity::warning;
  }
  if (raw == "error") {
    return TelemetrySeverity::error;
  }
  return Err{
    ParseError{"TelemetrySeverity",
               fmt::format("`{}` is not one of note, warning, error", raw)}};
}

auto parse_push_telemetry_payload_diagnostics_notes(simdjson::dom::element value)
  -> Result<PushTelemetryPayloadDiagnosticsNotes, ParseError> {
  TRY(auto object,
      api::object_of(value, "PushTelemetryPayloadDiagnosticsNotes"));

  TRY(auto kind_raw,
      api::field(object, "kind", "PushTelemetryPayloadDiagnosticsNotes"));
  TRY(auto kind,
      api::string_of(kind_raw, "PushTelemetryPayloadDiagnosticsNotes.kind"));

  TRY(auto message_raw,
      api::field(object, "message", "PushTelemetryPayloadDiagnosticsNotes"));
  TRY(auto message, api::string_of(message_raw, "PushTelemetryPayloadDiagnostic"
                                                "sNotes.message"));

  return PushTelemetryPayloadDiagnosticsNotes{std::move(kind),
                                              std::move(message)};
}

auto parse_push_telemetry_payload_diagnostics_annotations(
  simdjson::dom::element value)
  -> Result<PushTelemetryPayloadDiagnosticsAnnotations, ParseError> {
  TRY(auto object,
      api::object_of(value, "PushTelemetryPayloadDiagnosticsAnnotations"));

  TRY(auto primary_raw,
      api::field(object, "primary",
                 "PushTelemetryPayloadDiagnosticsAnnotations"));
  TRY(auto primary, api::bool_of(primary_raw, "PushTelemetryPayloadDiagnosticsA"
                                              "nnotations.primary"));

  TRY(auto text_raw,
      api::field(object, "text", "PushTelemetryPayloadDiagnosticsAnnotations"));
  TRY(auto text, api::string_of(text_raw, "PushTelemetryPayloadDiagnosticsAnnot"
                                          "ations.text"));

  TRY(auto begin_raw, api::field(object, "begin",
                                 "PushTelemetryPayloadDiagnosticsAnnotations"));
  TRY(auto begin, parse_telemetry_count(begin_raw));

  TRY(auto end_raw,
      api::field(object, "end", "PushTelemetryPayloadDiagnosticsAnnotations"));
  TRY(auto end, parse_telemetry_count(end_raw));

  return PushTelemetryPayloadDiagnosticsAnnotations{
    primary, std::move(text), std::move(begin), std::move(end)};
}

auto parse_excerpt(simdjson::dom::element value)
  -> Result<Excerpt, ParseError> {
  TRY(auto object, api::object_of(value, "Excerpt"));

  TRY(auto origin_raw, api::field(object, "origin", "Excerpt"));
  TRY(auto origin, api::string_of(origin_raw, "Excerpt.origin"));

  TRY(auto first_line_raw, api::field(object, "firstLine", "Excerpt"));
  TRY(auto first_line, api::int64_of(first_line_raw, "Excerpt.firstLine"));

  TRY(auto text_raw, api::field(object, "text", "Excerpt"));
  TRY(auto text, api::string_of(text_raw, "Excerpt.text"));

  auto first_column = Option<std::int64_t>{None{}};
  if (auto first_column_raw = api::optional_field(object, "firstColumn")) {
    TRY(auto first_column_present,
        api::int64_of(*first_column_raw, "Excerpt.firstColumn"));
    first_column = std::move(first_column_present);
  }

  return Excerpt{std::move(origin), std::move(first_line), std::move(text),
                 std::move(first_column)};
}

auto parse_source_span(simdjson::dom::element value)
  -> Result<SourceSpan, ParseError> {
  TRY(auto object, api::object_of(value, "SourceSpan"));

  TRY(auto excerpt_raw, api::field(object, "excerpt", "SourceSpan"));
  TRY(auto excerpt, api::int64_of(excerpt_raw, "SourceSpan.excerpt"));

  TRY(auto begin_raw, api::field(object, "begin", "SourceSpan"));
  TRY(auto begin, api::int64_of(begin_raw, "SourceSpan.begin"));

  TRY(auto end_raw, api::field(object, "end", "SourceSpan"));
  TRY(auto end, api::int64_of(end_raw, "SourceSpan.end"));

  return SourceSpan{std::move(excerpt), std::move(begin), std::move(end)};
}

auto parse_source_annotation(simdjson::dom::element value)
  -> Result<SourceAnnotation, ParseError> {
  TRY(auto object, api::object_of(value, "SourceAnnotation"));

  TRY(auto excerpt_raw, api::field(object, "excerpt", "SourceAnnotation"));
  TRY(auto excerpt, api::int64_of(excerpt_raw, "SourceAnnotation.excerpt"));

  TRY(auto begin_raw, api::field(object, "begin", "SourceAnnotation"));
  TRY(auto begin, api::int64_of(begin_raw, "SourceAnnotation.begin"));

  TRY(auto end_raw, api::field(object, "end", "SourceAnnotation"));
  TRY(auto end, api::int64_of(end_raw, "SourceAnnotation.end"));

  TRY(auto primary_raw, api::field(object, "primary", "SourceAnnotation"));
  TRY(auto primary, api::bool_of(primary_raw, "SourceAnnotation.primary"));

  TRY(auto text_raw, api::field(object, "text", "SourceAnnotation"));
  TRY(auto text, api::string_of(text_raw, "SourceAnnotation.text"));

  return SourceAnnotation{std::move(excerpt), std::move(begin), std::move(end),
                          primary, std::move(text)};
}

auto parse_source_frame(simdjson::dom::element value)
  -> Result<SourceFrame, ParseError> {
  TRY(auto object, api::object_of(value, "SourceFrame"));

  TRY(auto call_raw, api::field(object, "call", "SourceFrame"));
  auto call = std::vector<SourceSpan>{};
  auto call_array = simdjson::dom::array{};
  if (call_raw.get_array().get(call_array) != simdjson::SUCCESS) {
    return Err{ParseError{"SourceFrame.call", "expected an array"}};
  }
  for (auto call_item : call_array) {
    TRY(auto call_decoded, parse_source_span(call_item));
    call.push_back(std::move(call_decoded));
  }

  TRY(auto annotations_raw, api::field(object, "annotations", "SourceFrame"));
  auto annotations = std::vector<SourceAnnotation>{};
  auto annotations_array = simdjson::dom::array{};
  if (annotations_raw.get_array().get(annotations_array) != simdjson::SUCCESS) {
    return Err{ParseError{"SourceFrame.annotations", "expected an array"}};
  }
  for (auto annotations_item : annotations_array) {
    TRY(auto annotations_decoded, parse_source_annotation(annotations_item));
    annotations.push_back(std::move(annotations_decoded));
  }

  return SourceFrame{std::move(call), std::move(annotations)};
}

auto parse_source_context(simdjson::dom::element value)
  -> Result<SourceContext, ParseError> {
  TRY(auto object, api::object_of(value, "SourceContext"));

  TRY(auto excerpts_raw, api::field(object, "excerpts", "SourceContext"));
  auto excerpts = std::vector<Excerpt>{};
  auto excerpts_array = simdjson::dom::array{};
  if (excerpts_raw.get_array().get(excerpts_array) != simdjson::SUCCESS) {
    return Err{ParseError{"SourceContext.excerpts", "expected an array"}};
  }
  for (auto excerpts_item : excerpts_array) {
    TRY(auto excerpts_decoded, parse_excerpt(excerpts_item));
    excerpts.push_back(std::move(excerpts_decoded));
  }

  TRY(auto paths_raw, api::field(object, "paths", "SourceContext"));
  auto paths = std::vector<std::vector<SourceFrame>>{};
  auto paths_array = simdjson::dom::array{};
  if (paths_raw.get_array().get(paths_array) != simdjson::SUCCESS) {
    return Err{ParseError{"SourceContext.paths", "expected an array"}};
  }
  for (auto paths_item : paths_array) {
    auto paths_decoded = std::vector<SourceFrame>{};
    auto paths_decoded_array = simdjson::dom::array{};
    if (paths_item.get_array().get(paths_decoded_array) != simdjson::SUCCESS) {
      return Err{ParseError{"SourceContext.paths", "expected an array"}};
    }
    for (auto paths_decoded_item : paths_decoded_array) {
      TRY(auto paths_decoded_decoded, parse_source_frame(paths_decoded_item));
      paths_decoded.push_back(std::move(paths_decoded_decoded));
    }
    paths.push_back(std::move(paths_decoded));
  }

  return SourceContext{std::move(excerpts), std::move(paths)};
}

auto parse_recorded_source_span(simdjson::dom::element value)
  -> Result<RecordedSourceSpan, ParseError> {
  TRY(auto object, api::object_of(value, "RecordedSourceSpan"));

  TRY(auto source_raw, api::field(object, "source", "RecordedSourceSpan"));
  TRY(auto source, api::int64_of(source_raw, "RecordedSourceSpan.source"));

  TRY(auto begin_raw, api::field(object, "begin", "RecordedSourceSpan"));
  TRY(auto begin, api::int64_of(begin_raw, "RecordedSourceSpan.begin"));

  TRY(auto end_raw, api::field(object, "end", "RecordedSourceSpan"));
  TRY(auto end, api::int64_of(end_raw, "RecordedSourceSpan.end"));

  return RecordedSourceSpan{std::move(source), std::move(begin),
                            std::move(end)};
}

auto parse_recorded_source_annotation(simdjson::dom::element value)
  -> Result<RecordedSourceAnnotation, ParseError> {
  TRY(auto object, api::object_of(value, "RecordedSourceAnnotation"));

  TRY(auto source_raw,
      api::field(object, "source", "RecordedSourceAnnotation"));
  TRY(auto source,
      api::int64_of(source_raw, "RecordedSourceAnnotation.source"));

  TRY(auto begin_raw, api::field(object, "begin", "RecordedSourceAnnotation"));
  TRY(auto begin, api::int64_of(begin_raw, "RecordedSourceAnnotation.begin"));

  TRY(auto end_raw, api::field(object, "end", "RecordedSourceAnnotation"));
  TRY(auto end, api::int64_of(end_raw, "RecordedSourceAnnotation.end"));

  TRY(auto primary_raw,
      api::field(object, "primary", "RecordedSourceAnnotation"));
  TRY(auto primary,
      api::bool_of(primary_raw, "RecordedSourceAnnotation.primary"));

  TRY(auto text_raw, api::field(object, "text", "RecordedSourceAnnotation"));
  TRY(auto text, api::string_of(text_raw, "RecordedSourceAnnotation.text"));

  return RecordedSourceAnnotation{std::move(source), std::move(begin),
                                  std::move(end), primary, std::move(text)};
}

auto parse_recorded_source_frame(simdjson::dom::element value)
  -> Result<RecordedSourceFrame, ParseError> {
  TRY(auto object, api::object_of(value, "RecordedSourceFrame"));

  TRY(auto call_raw, api::field(object, "call", "RecordedSourceFrame"));
  auto call = std::vector<RecordedSourceSpan>{};
  auto call_array = simdjson::dom::array{};
  if (call_raw.get_array().get(call_array) != simdjson::SUCCESS) {
    return Err{ParseError{"RecordedSourceFrame.call", "expected an array"}};
  }
  for (auto call_item : call_array) {
    TRY(auto call_decoded, parse_recorded_source_span(call_item));
    call.push_back(std::move(call_decoded));
  }

  TRY(auto annotations_raw,
      api::field(object, "annotations", "RecordedSourceFrame"));
  auto annotations = std::vector<RecordedSourceAnnotation>{};
  auto annotations_array = simdjson::dom::array{};
  if (annotations_raw.get_array().get(annotations_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"RecordedSourceFrame.annotations", "expected an array"}};
  }
  for (auto annotations_item : annotations_array) {
    TRY(auto annotations_decoded,
        parse_recorded_source_annotation(annotations_item));
    annotations.push_back(std::move(annotations_decoded));
  }

  return RecordedSourceFrame{std::move(call), std::move(annotations)};
}

auto parse_recorded_source_context(simdjson::dom::element value)
  -> Result<RecordedSourceContext, ParseError> {
  TRY(auto object, api::object_of(value, "RecordedSourceContext"));

  TRY(auto commit_raw, api::field(object, "commit", "RecordedSourceContext"));
  TRY(auto commit, api::string_of(commit_raw, "RecordedSourceContext.commit"));

  TRY(auto sources_raw, api::field(object, "sources", "RecordedSourceContext"));
  auto sources = std::vector<std::string>{};
  auto sources_array = simdjson::dom::array{};
  if (sources_raw.get_array().get(sources_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"RecordedSourceContext.sources", "expected an array"}};
  }
  for (auto sources_item : sources_array) {
    TRY(auto sources_decoded,
        api::string_of(sources_item, "RecordedSourceContext.sources"));
    sources.push_back(std::move(sources_decoded));
  }

  TRY(auto paths_raw, api::field(object, "paths", "RecordedSourceContext"));
  auto paths = std::vector<std::vector<RecordedSourceFrame>>{};
  auto paths_array = simdjson::dom::array{};
  if (paths_raw.get_array().get(paths_array) != simdjson::SUCCESS) {
    return Err{ParseError{"RecordedSourceContext.paths", "expected an array"}};
  }
  for (auto paths_item : paths_array) {
    auto paths_decoded = std::vector<RecordedSourceFrame>{};
    auto paths_decoded_array = simdjson::dom::array{};
    if (paths_item.get_array().get(paths_decoded_array) != simdjson::SUCCESS) {
      return Err{
        ParseError{"RecordedSourceContext.paths", "expected an array"}};
    }
    for (auto paths_decoded_item : paths_decoded_array) {
      TRY(auto paths_decoded_decoded,
          parse_recorded_source_frame(paths_decoded_item));
      paths_decoded.push_back(std::move(paths_decoded_decoded));
    }
    paths.push_back(std::move(paths_decoded));
  }

  return RecordedSourceContext{std::move(commit), std::move(sources),
                               std::move(paths)};
}

auto parse_diagnostic_sample(simdjson::dom::element value)
  -> Result<DiagnosticSample, ParseError> {
  TRY(auto object, api::object_of(value, "DiagnosticSample"));

  TRY(auto pipeline_id_raw,
      api::field(object, "pipelineId", "DiagnosticSample"));
  TRY(auto pipeline_id, parse_pipeline_id(pipeline_id_raw));

  TRY(auto run_raw, api::field(object, "run", "DiagnosticSample"));
  TRY(auto run, parse_telemetry_count(run_raw));

  TRY(auto first_seen_raw, api::field(object, "firstSeen", "DiagnosticSample"));
  TRY(auto first_seen,
      api::time_of(first_seen_raw, "DiagnosticSample.firstSeen"));

  TRY(auto last_seen_raw, api::field(object, "lastSeen", "DiagnosticSample"));
  TRY(auto last_seen, api::time_of(last_seen_raw, "DiagnosticSample.lastSeen"));

  TRY(auto occurrences_raw,
      api::field(object, "occurrences", "DiagnosticSample"));
  TRY(auto occurrences, parse_telemetry_small_count(occurrences_raw));

  TRY(auto fingerprint_raw,
      api::field(object, "fingerprint", "DiagnosticSample"));
  TRY(auto fingerprint,
      api::string_of(fingerprint_raw, "DiagnosticSample.fingerprint"));

  TRY(auto severity_raw, api::field(object, "severity", "DiagnosticSample"));
  TRY(auto severity, parse_telemetry_severity(severity_raw));

  TRY(auto message_raw, api::field(object, "message", "DiagnosticSample"));
  TRY(auto message, api::string_of(message_raw, "DiagnosticSample.message"));

  TRY(auto rendered_raw, api::field(object, "rendered", "DiagnosticSample"));
  TRY(auto rendered, api::string_of(rendered_raw, "DiagnosticSample.rendered"));

  TRY(auto notes_raw, api::field(object, "notes", "DiagnosticSample"));
  auto notes = std::vector<PushTelemetryPayloadDiagnosticsNotes>{};
  auto notes_array = simdjson::dom::array{};
  if (notes_raw.get_array().get(notes_array) != simdjson::SUCCESS) {
    return Err{ParseError{"DiagnosticSample.notes", "expected an array"}};
  }
  for (auto notes_item : notes_array) {
    TRY(auto notes_decoded,
        parse_push_telemetry_payload_diagnostics_notes(notes_item));
    notes.push_back(std::move(notes_decoded));
  }

  TRY(auto annotations_raw,
      api::field(object, "annotations", "DiagnosticSample"));
  auto annotations = std::vector<PushTelemetryPayloadDiagnosticsAnnotations>{};
  auto annotations_array = simdjson::dom::array{};
  if (annotations_raw.get_array().get(annotations_array) != simdjson::SUCCESS) {
    return Err{ParseError{"DiagnosticSample.annotations", "expected an array"}};
  }
  for (auto annotations_item : annotations_array) {
    TRY(auto annotations_decoded,
        parse_push_telemetry_payload_diagnostics_annotations(annotations_item));
    annotations.push_back(std::move(annotations_decoded));
  }

  auto source_context = Option<SourceContext>{None{}};
  if (auto source_context_raw = api::optional_field(object, "sourceContext")) {
    TRY(auto source_context_present, parse_source_context(*source_context_raw));
    source_context = std::move(source_context_present);
  }

  auto recorded_source = Option<RecordedSourceContext>{None{}};
  if (auto recorded_source_raw
      = api::optional_field(object, "recordedSource")) {
    TRY(auto recorded_source_present,
        parse_recorded_source_context(*recorded_source_raw));
    recorded_source = std::move(recorded_source_present);
  }

  return DiagnosticSample{std::move(pipeline_id),
                          std::move(run),
                          first_seen,
                          last_seen,
                          std::move(occurrences),
                          std::move(fingerprint),
                          std::move(severity),
                          std::move(message),
                          std::move(rendered),
                          std::move(notes),
                          std::move(annotations),
                          std::move(source_context),
                          std::move(recorded_source)};
}

auto to_string(RunState value) -> std::string_view {
  switch (value) {
    case RunState::running:
      return "running";
    case RunState::finished:
      return "finished";
    case RunState::failed:
      return "failed";
    case RunState::stopped:
      return "stopped";
  }
  TENZIR_UNREACHABLE();
}

auto parse_run_state(simdjson::dom::element value)
  -> Result<RunState, ParseError> {
  TRY(auto raw, api::string_of(value, "RunState"));
  if (raw == "running") {
    return RunState::running;
  }
  if (raw == "finished") {
    return RunState::finished;
  }
  if (raw == "failed") {
    return RunState::failed;
  }
  if (raw == "stopped") {
    return RunState::stopped;
  }
  return Err{ParseError{"RunState", fmt::format("`{}` is not one of running, "
                                                "finished, failed, stopped",
                                                raw)}};
}

auto parse_run_transition(simdjson::dom::element value)
  -> Result<RunTransition, ParseError> {
  TRY(auto object, api::object_of(value, "RunTransition"));

  TRY(auto pipeline_id_raw, api::field(object, "pipelineId", "RunTransition"));
  TRY(auto pipeline_id, parse_pipeline_id(pipeline_id_raw));

  TRY(auto run_raw, api::field(object, "run", "RunTransition"));
  TRY(auto run, parse_telemetry_count(run_raw));

  TRY(auto at_raw, api::field(object, "at", "RunTransition"));
  TRY(auto at, api::time_of(at_raw, "RunTransition.at"));

  TRY(auto state_raw, api::field(object, "state", "RunTransition"));
  TRY(auto state, parse_run_state(state_raw));

  TRY(auto error_raw, api::field(object, "error", "RunTransition"));
  auto error = Option<std::string>{None{}};
  if (not api::is_null(error_raw)) {
    TRY(auto error_value, api::string_of(error_raw, "RunTransition.error"));
    error = std::move(error_value);
  }

  return RunTransition{std::move(pipeline_id), std::move(run), at,
                       std::move(state), std::move(error)};
}

auto parse_deployment_sample(simdjson::dom::element value)
  -> Result<DeploymentSample, ParseError> {
  TRY(auto object, api::object_of(value, "DeploymentSample"));

  TRY(auto window_raw, api::field(object, "window", "DeploymentSample"));
  TRY(auto window, api::time_of(window_raw, "DeploymentSample.window"));

  TRY(auto cpu_seconds_raw,
      api::field(object, "cpuSeconds", "DeploymentSample"));
  TRY(auto cpu_seconds, parse_telemetry_seconds(cpu_seconds_raw));

  TRY(auto memory_bytes_raw,
      api::field(object, "memoryBytes", "DeploymentSample"));
  TRY(auto memory_bytes, parse_telemetry_count(memory_bytes_raw));

  TRY(auto uptime_ms_raw, api::field(object, "uptimeMs", "DeploymentSample"));
  TRY(auto uptime_ms, parse_telemetry_count(uptime_ms_raw));

  return DeploymentSample{window, std::move(cpu_seconds),
                          std::move(memory_bytes), std::move(uptime_ms)};
}

auto HttpMethod::make(std::string value) -> Result<HttpMethod, ParseError> {
  if (value.size() > 16) {
    return Err{ParseError{"HttpMethod", "must be at most 16 characters long"}};
  }
  return HttpMethod{std::move(value)};
}

auto parse_http_method(simdjson::dom::element value)
  -> Result<HttpMethod, ParseError> {
  TRY(auto raw, api::string_of(value, "HttpMethod"));
  return HttpMethod::make(std::move(raw));
}

auto EndpointName::make(std::string value) -> Result<EndpointName, ParseError> {
  if (value.size() > 128) {
    return Err{
      ParseError{"EndpointName", "must be at most 128 characters long"}};
  }
  return EndpointName{std::move(value)};
}

auto parse_endpoint_name(simdjson::dom::element value)
  -> Result<EndpointName, ParseError> {
  TRY(auto raw, api::string_of(value, "EndpointName"));
  return EndpointName::make(std::move(raw));
}

auto Traceparent::make(std::string value) -> Result<Traceparent, ParseError> {
  if (value.size() > 55) {
    return Err{ParseError{"Traceparent", "must be at most 55 characters long"}};
  }
  static constexpr auto source = std::string_view{
    R"(^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"Traceparent",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return Traceparent{std::move(value)};
}

auto parse_traceparent(simdjson::dom::element value)
  -> Result<Traceparent, ParseError> {
  TRY(auto raw, api::string_of(value, "Traceparent"));
  return Traceparent::make(std::move(raw));
}

auto parse_served_request(simdjson::dom::element value)
  -> Result<ServedRequest, ParseError> {
  TRY(auto object, api::object_of(value, "ServedRequest"));

  TRY(auto at_raw, api::field(object, "at", "ServedRequest"));
  TRY(auto at, api::time_of(at_raw, "ServedRequest.at"));

  TRY(auto seconds_raw, api::field(object, "seconds", "ServedRequest"));
  TRY(auto seconds, parse_telemetry_seconds(seconds_raw));

  TRY(auto method_raw, api::field(object, "method", "ServedRequest"));
  TRY(auto method, parse_http_method(method_raw));

  TRY(auto endpoint_raw, api::field(object, "endpoint", "ServedRequest"));
  TRY(auto endpoint, parse_endpoint_name(endpoint_raw));

  TRY(auto status_raw, api::field(object, "status", "ServedRequest"));
  TRY(auto status, parse_telemetry_small_count(status_raw));

  TRY(auto request_bytes_raw,
      api::field(object, "requestBytes", "ServedRequest"));
  TRY(auto request_bytes, parse_telemetry_count(request_bytes_raw));

  auto traceparent = Option<Traceparent>{None{}};
  if (auto traceparent_raw = api::optional_field(object, "traceparent")) {
    TRY(auto traceparent_present, parse_traceparent(*traceparent_raw));
    traceparent = std::move(traceparent_present);
  }

  return ServedRequest{at,
                       std::move(seconds),
                       std::move(method),
                       std::move(endpoint),
                       std::move(status),
                       std::move(request_bytes),
                       std::move(traceparent)};
}

auto parse_batch(simdjson::dom::element value) -> Result<Batch, ParseError> {
  TRY(auto object, api::object_of(value, "Batch"));

  TRY(auto boot_raw, api::field(object, "boot", "Batch"));
  TRY(auto boot, parse_uuid(boot_raw));

  TRY(auto seq_raw, api::field(object, "seq", "Batch"));
  TRY(auto seq, parse_telemetry_count(seq_raw));

  TRY(auto dropped_raw, api::field(object, "dropped", "Batch"));
  TRY(auto dropped, parse_telemetry_count(dropped_raw));

  TRY(auto pipelines_raw, api::field(object, "pipelines", "Batch"));
  auto pipelines = std::vector<PipelineSample>{};
  auto pipelines_array = simdjson::dom::array{};
  if (pipelines_raw.get_array().get(pipelines_array) != simdjson::SUCCESS) {
    return Err{ParseError{"Batch.pipelines", "expected an array"}};
  }
  for (auto pipelines_item : pipelines_array) {
    TRY(auto pipelines_decoded, parse_pipeline_sample(pipelines_item));
    pipelines.push_back(std::move(pipelines_decoded));
  }

  TRY(auto diagnostics_raw, api::field(object, "diagnostics", "Batch"));
  auto diagnostics = std::vector<DiagnosticSample>{};
  auto diagnostics_array = simdjson::dom::array{};
  if (diagnostics_raw.get_array().get(diagnostics_array) != simdjson::SUCCESS) {
    return Err{ParseError{"Batch.diagnostics", "expected an array"}};
  }
  for (auto diagnostics_item : diagnostics_array) {
    TRY(auto diagnostics_decoded, parse_diagnostic_sample(diagnostics_item));
    diagnostics.push_back(std::move(diagnostics_decoded));
  }

  TRY(auto runs_raw, api::field(object, "runs", "Batch"));
  auto runs = std::vector<RunTransition>{};
  auto runs_array = simdjson::dom::array{};
  if (runs_raw.get_array().get(runs_array) != simdjson::SUCCESS) {
    return Err{ParseError{"Batch.runs", "expected an array"}};
  }
  for (auto runs_item : runs_array) {
    TRY(auto runs_decoded, parse_run_transition(runs_item));
    runs.push_back(std::move(runs_decoded));
  }

  TRY(auto deployment_raw, api::field(object, "deployment", "Batch"));
  auto deployment = std::vector<DeploymentSample>{};
  auto deployment_array = simdjson::dom::array{};
  if (deployment_raw.get_array().get(deployment_array) != simdjson::SUCCESS) {
    return Err{ParseError{"Batch.deployment", "expected an array"}};
  }
  for (auto deployment_item : deployment_array) {
    TRY(auto deployment_decoded, parse_deployment_sample(deployment_item));
    deployment.push_back(std::move(deployment_decoded));
  }

  TRY(auto requests_raw, api::field(object, "requests", "Batch"));
  auto requests = std::vector<ServedRequest>{};
  auto requests_array = simdjson::dom::array{};
  if (requests_raw.get_array().get(requests_array) != simdjson::SUCCESS) {
    return Err{ParseError{"Batch.requests", "expected an array"}};
  }
  for (auto requests_item : requests_array) {
    TRY(auto requests_decoded, parse_served_request(requests_item));
    requests.push_back(std::move(requests_decoded));
  }

  return Batch{std::move(boot),        std::move(seq),
               std::move(dropped),     std::move(pipelines),
               std::move(diagnostics), std::move(runs),
               std::move(deployment),  std::move(requests)};
}

auto TelemetryInterval::make(std::int64_t value)
  -> Result<TelemetryInterval, ParseError> {
  if (value < -9'007'199'254'740'991 or value > 9'007'199'254'740'991) {
    return Err{ParseError{"TelemetryInterval",
                          "integer exceeds the wire safe-integer range"}};
  }
  if (value < 1) {
    return Err{ParseError{"TelemetryInterval", "integer is below the minimum"}};
  }
  if (value > 60) {
    return Err{ParseError{"TelemetryInterval", "integer exceeds the maximum"}};
  }
  return TelemetryInterval{std::move(value)};
}

auto parse_telemetry_interval(simdjson::dom::element value)
  -> Result<TelemetryInterval, ParseError> {
  TRY(auto raw, api::int64_of(value, "TelemetryInterval"));
  return TelemetryInterval::make(std::move(raw));
}

auto parse_telemetry_settings(simdjson::dom::element value)
  -> Result<TelemetrySettings, ParseError> {
  TRY(auto object, api::object_of(value, "TelemetrySettings"));

  TRY(auto sample_interval_raw,
      api::field(object, "sampleInterval", "TelemetrySettings"));
  TRY(auto sample_interval, parse_telemetry_interval(sample_interval_raw));

  TRY(auto batch_interval_raw,
      api::field(object, "batchInterval", "TelemetrySettings"));
  TRY(auto batch_interval, parse_telemetry_interval(batch_interval_raw));

  return TelemetrySettings{std::move(sample_interval),
                           std::move(batch_interval)};
}

auto IngestEndpointName::make(std::string value)
  -> Result<IngestEndpointName, ParseError> {
  if (value.size() > 40) {
    return Err{
      ParseError{"IngestEndpointName", "must be at most 40 characters long"}};
  }
  if (value.size() < 3) {
    return Err{
      ParseError{"IngestEndpointName", "must be at least 3 characters long"}};
  }
  if (value.size() > 21) {
    return Err{
      ParseError{"IngestEndpointName", "must be at most 21 characters long"}};
  }
  static constexpr auto source
    = std::string_view{R"(^[a-z0-9]+(?:-[a-z0-9]+)*$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"IngestEndpointName",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return IngestEndpointName{std::move(value)};
}

auto parse_ingest_endpoint_name(simdjson::dom::element value)
  -> Result<IngestEndpointName, ParseError> {
  TRY(auto raw, api::string_of(value, "IngestEndpointName"));
  return IngestEndpointName::make(std::move(raw));
}

auto parse_attach_ingest_endpoint_path(simdjson::dom::element value)
  -> Result<AttachIngestEndpointPath, ParseError> {
  TRY(auto object, api::object_of(value, "AttachIngestEndpointPath"));

  TRY(auto org_raw, api::field(object, "org", "AttachIngestEndpointPath"));
  TRY(auto org, api::string_of(org_raw, "AttachIngestEndpointPath.org"));

  TRY(auto workspace_raw,
      api::field(object, "workspace", "AttachIngestEndpointPath"));
  TRY(auto workspace,
      api::string_of(workspace_raw, "AttachIngestEndpointPath.workspace"));

  TRY(auto deployment_id_raw,
      api::field(object, "deploymentId", "AttachIngestEndpointPath"));
  TRY(auto deployment_id,
      api::string_of(deployment_id_raw,
                     "AttachIngestEndpointPath.deploymentId"));

  TRY(auto name_raw, api::field(object, "name", "AttachIngestEndpointPath"));
  TRY(auto name, parse_ingest_endpoint_name(name_raw));

  return AttachIngestEndpointPath{std::move(org), std::move(workspace),
                                  std::move(deployment_id), std::move(name)};
}

auto IngestEndpointGroupName::make(std::string value)
  -> Result<IngestEndpointGroupName, ParseError> {
  if (value.size() > 255) {
    return Err{ParseError{"IngestEndpointGroupName",
                          "must be at most 255 characters long"}};
  }
  static constexpr auto source = std::string_view{
    R"(^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\/[A-Za-z0-9_-][A-Za-z0-9._-]*(\/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"IngestEndpointGroupName",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return IngestEndpointGroupName{std::move(value)};
}

auto parse_ingest_endpoint_group_name(simdjson::dom::element value)
  -> Result<IngestEndpointGroupName, ParseError> {
  TRY(auto raw, api::string_of(value, "IngestEndpointGroupName"));
  return IngestEndpointGroupName::make(std::move(raw));
}

auto parse_attach_ingest_endpoint_query(simdjson::dom::element value)
  -> Result<AttachIngestEndpointQuery, ParseError> {
  TRY(auto object, api::object_of(value, "AttachIngestEndpointQuery"));

  TRY(auto group_raw, api::field(object, "group", "AttachIngestEndpointQuery"));
  TRY(auto group, parse_ingest_endpoint_group_name(group_raw));

  return AttachIngestEndpointQuery{std::move(group)};
}

auto parse_ingest_endpoint_attachment(simdjson::dom::element value)
  -> Result<IngestEndpointAttachment, ParseError> {
  TRY(auto object, api::object_of(value, "IngestEndpointAttachment"));

  TRY(auto brokers_raw,
      api::field(object, "brokers", "IngestEndpointAttachment"));
  auto brokers = std::vector<std::string>{};
  auto brokers_array = simdjson::dom::array{};
  if (brokers_raw.get_array().get(brokers_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"IngestEndpointAttachment.brokers", "expected an array"}};
  }
  for (auto brokers_item : brokers_array) {
    TRY(auto brokers_decoded,
        api::string_of(brokers_item, "IngestEndpointAttachment.brokers"));
    brokers.push_back(std::move(brokers_decoded));
  }

  TRY(auto security_protocol_raw,
      api::field(object, "securityProtocol", "IngestEndpointAttachment"));
  TRY(auto security_protocol,
      api::string_of(security_protocol_raw,
                     "IngestEndpointAttachment.securityProtocol"));

  TRY(auto sasl_mechanism_raw,
      api::field(object, "saslMechanism", "IngestEndpointAttachment"));
  TRY(auto sasl_mechanism,
      api::string_of(sasl_mechanism_raw,
                     "IngestEndpointAttachment.saslMechanism"));

  TRY(auto topic_raw, api::field(object, "topic", "IngestEndpointAttachment"));
  TRY(auto topic, api::string_of(topic_raw, "IngestEndpointAttachment.topic"));

  TRY(auto group_raw, api::field(object, "group", "IngestEndpointAttachment"));
  TRY(auto group, api::string_of(group_raw, "IngestEndpointAttachment.group"));

  TRY(auto group_prefix_raw,
      api::field(object, "groupPrefix", "IngestEndpointAttachment"));
  TRY(auto group_prefix,
      api::string_of(group_prefix_raw, "IngestEndpointAttachment.groupPrefix"));

  TRY(auto username_raw,
      api::field(object, "username", "IngestEndpointAttachment"));
  TRY(auto username,
      api::string_of(username_raw, "IngestEndpointAttachment.username"));

  TRY(auto password_raw,
      api::field(object, "password", "IngestEndpointAttachment"));
  TRY(auto password,
      api::string_of(password_raw, "IngestEndpointAttachment.password"));

  return IngestEndpointAttachment{
    std::move(brokers),        std::move(security_protocol),
    std::move(sasl_mechanism), std::move(topic),
    std::move(group),          std::move(group_prefix),
    std::move(username),       std::move(password)};
}

auto SecretName::make(std::string value) -> Result<SecretName, ParseError> {
  if (value.size() > 255) {
    return Err{ParseError{"SecretName", "must be at most 255 characters long"}};
  }
  static constexpr auto source
    = std::string_view{R"(^[A-Za-z0-9][A-Za-z0-9_-]*$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"SecretName",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return SecretName{std::move(value)};
}

auto parse_secret_name(simdjson::dom::element value)
  -> Result<SecretName, ParseError> {
  TRY(auto raw, api::string_of(value, "SecretName"));
  return SecretName::make(std::move(raw));
}

auto parse_deployment_secret_path(simdjson::dom::element value)
  -> Result<DeploymentSecretPath, ParseError> {
  TRY(auto object, api::object_of(value, "DeploymentSecretPath"));

  TRY(auto org_raw, api::field(object, "org", "DeploymentSecretPath"));
  TRY(auto org, api::string_of(org_raw, "DeploymentSecretPath.org"));

  TRY(auto workspace_raw,
      api::field(object, "workspace", "DeploymentSecretPath"));
  TRY(auto workspace,
      api::string_of(workspace_raw, "DeploymentSecretPath.workspace"));

  TRY(auto deployment_id_raw,
      api::field(object, "deploymentId", "DeploymentSecretPath"));
  TRY(auto deployment_id,
      api::string_of(deployment_id_raw, "DeploymentSecretPath.deploymentId"));

  TRY(auto name_raw, api::field(object, "name", "DeploymentSecretPath"));
  TRY(auto name, parse_secret_name(name_raw));

  return DeploymentSecretPath{std::move(org), std::move(workspace),
                              std::move(deployment_id), std::move(name)};
}

auto parse_secret_resolution(simdjson::dom::element value)
  -> Result<SecretResolution, ParseError> {
  TRY(auto object, api::object_of(value, "SecretResolution"));

  TRY(auto transport_key_raw,
      api::field(object, "transportKey", "SecretResolution"));
  TRY(auto transport_key,
      api::string_of(transport_key_raw, "SecretResolution.transportKey"));

  return SecretResolution{std::move(transport_key)};
}

auto parse_resolved_secret(simdjson::dom::element value)
  -> Result<ResolvedSecret, ParseError> {
  TRY(auto object, api::object_of(value, "ResolvedSecret"));

  TRY(auto value_field_raw, api::field(object, "value", "ResolvedSecret"));
  TRY(auto value_field,
      api::string_of(value_field_raw, "ResolvedSecret.value"));

  return ResolvedSecret{std::move(value_field)};
}

auto parse_liveness(simdjson::dom::element value)
  -> Result<Liveness, ParseError> {
  TRY(auto object, api::object_of(value, "Liveness"));

  TRY(auto status_raw, api::field(object, "status", "Liveness"));
  TRY(auto status, api::string_of(status_raw, "Liveness.status"));

  TRY(auto uptime_ms_raw, api::field(object, "uptime_ms", "Liveness"));
  TRY(auto uptime_ms, api::double_of(uptime_ms_raw, "Liveness.uptime_ms"));

  TRY(auto generation_raw, api::field(object, "generation", "Liveness"));
  auto generation = Option<std::int64_t>{None{}};
  if (not api::is_null(generation_raw)) {
    TRY(auto generation_value,
        api::int64_of(generation_raw, "Liveness.generation"));
    generation = std::move(generation_value);
  }

  TRY(auto digest_raw, api::field(object, "digest", "Liveness"));
  auto digest = Option<std::string>{None{}};
  if (not api::is_null(digest_raw)) {
    TRY(auto digest_value, api::string_of(digest_raw, "Liveness.digest"));
    digest = std::move(digest_value);
  }

  TRY(auto suspended_raw, api::field(object, "suspended", "Liveness"));
  TRY(auto suspended, api::bool_of(suspended_raw, "Liveness.suspended"));

  return Liveness{std::move(status), uptime_ms, std::move(generation),
                  std::move(digest), suspended};
}

auto to_string(AdhocPipelineSeverity value) -> std::string_view {
  switch (value) {
    case AdhocPipelineSeverity::note:
      return "note";
    case AdhocPipelineSeverity::warning:
      return "warning";
    case AdhocPipelineSeverity::error:
      return "error";
  }
  TENZIR_UNREACHABLE();
}

auto parse_adhoc_pipeline_severity(simdjson::dom::element value)
  -> Result<AdhocPipelineSeverity, ParseError> {
  TRY(auto raw, api::string_of(value, "AdhocPipelineSeverity"));
  if (raw == "note") {
    return AdhocPipelineSeverity::note;
  }
  if (raw == "warning") {
    return AdhocPipelineSeverity::warning;
  }
  if (raw == "error") {
    return AdhocPipelineSeverity::error;
  }
  return Err{
    ParseError{"AdhocPipelineSeverity",
               fmt::format("`{}` is not one of note, warning, error", raw)}};
}

auto parse_diagnostic_note(simdjson::dom::element value)
  -> Result<DiagnosticNote, ParseError> {
  TRY(auto object, api::object_of(value, "DiagnosticNote"));

  TRY(auto kind_raw, api::field(object, "kind", "DiagnosticNote"));
  TRY(auto kind, api::string_of(kind_raw, "DiagnosticNote.kind"));

  TRY(auto message_raw, api::field(object, "message", "DiagnosticNote"));
  TRY(auto message, api::string_of(message_raw, "DiagnosticNote.message"));

  return DiagnosticNote{std::move(kind), std::move(message)};
}

auto parse_diagnostic_annotation(simdjson::dom::element value)
  -> Result<DiagnosticAnnotation, ParseError> {
  TRY(auto object, api::object_of(value, "DiagnosticAnnotation"));

  TRY(auto primary_raw, api::field(object, "primary", "DiagnosticAnnotation"));
  TRY(auto primary, api::bool_of(primary_raw, "DiagnosticAnnotation.primary"));

  TRY(auto text_raw, api::field(object, "text", "DiagnosticAnnotation"));
  TRY(auto text, api::string_of(text_raw, "DiagnosticAnnotation.text"));

  TRY(auto begin_raw, api::field(object, "begin", "DiagnosticAnnotation"));
  TRY(auto begin, api::int64_of(begin_raw, "DiagnosticAnnotation.begin"));

  TRY(auto end_raw, api::field(object, "end", "DiagnosticAnnotation"));
  TRY(auto end, api::int64_of(end_raw, "DiagnosticAnnotation.end"));

  auto callsite_index = Option<std::int64_t>{None{}};
  if (auto callsite_index_raw = api::optional_field(object, "callsiteIndex")) {
    TRY(auto callsite_index_present,
        api::int64_of(*callsite_index_raw,
                      "DiagnosticAnnotation.callsiteIndex"));
    callsite_index = std::move(callsite_index_present);
  }

  return DiagnosticAnnotation{primary, std::move(text), std::move(begin),
                              std::move(end), std::move(callsite_index)};
}

auto parse_diagnostic(simdjson::dom::element value)
  -> Result<Diagnostic, ParseError> {
  TRY(auto object, api::object_of(value, "Diagnostic"));

  TRY(auto severity_raw, api::field(object, "severity", "Diagnostic"));
  TRY(auto severity, parse_adhoc_pipeline_severity(severity_raw));

  TRY(auto message_raw, api::field(object, "message", "Diagnostic"));
  TRY(auto message, api::string_of(message_raw, "Diagnostic.message"));

  TRY(auto rendered_raw, api::field(object, "rendered", "Diagnostic"));
  TRY(auto rendered, api::string_of(rendered_raw, "Diagnostic.rendered"));

  TRY(auto notes_raw, api::field(object, "notes", "Diagnostic"));
  auto notes = std::vector<DiagnosticNote>{};
  auto notes_array = simdjson::dom::array{};
  if (notes_raw.get_array().get(notes_array) != simdjson::SUCCESS) {
    return Err{ParseError{"Diagnostic.notes", "expected an array"}};
  }
  for (auto notes_item : notes_array) {
    TRY(auto notes_decoded, parse_diagnostic_note(notes_item));
    notes.push_back(std::move(notes_decoded));
  }

  TRY(auto annotations_raw, api::field(object, "annotations", "Diagnostic"));
  auto annotations = std::vector<DiagnosticAnnotation>{};
  auto annotations_array = simdjson::dom::array{};
  if (annotations_raw.get_array().get(annotations_array) != simdjson::SUCCESS) {
    return Err{ParseError{"Diagnostic.annotations", "expected an array"}};
  }
  for (auto annotations_item : annotations_array) {
    TRY(auto annotations_decoded,
        parse_diagnostic_annotation(annotations_item));
    annotations.push_back(std::move(annotations_decoded));
  }

  return Diagnostic{std::move(severity), std::move(message),
                    std::move(rendered), std::move(notes),
                    std::move(annotations)};
}

auto parse_source_file(simdjson::dom::element value)
  -> Result<SourceFile, ParseError> {
  TRY(auto object, api::object_of(value, "SourceFile"));

  TRY(auto id_raw, api::field(object, "id", "SourceFile"));
  TRY(auto id, api::int64_of(id_raw, "SourceFile.id"));

  TRY(auto origin_raw, api::field(object, "origin", "SourceFile"));
  TRY(auto origin, api::string_of(origin_raw, "SourceFile.origin"));

  TRY(auto text_raw, api::field(object, "text", "SourceFile"));
  TRY(auto text, api::string_of(text_raw, "SourceFile.text"));

  return SourceFile{std::move(id), std::move(origin), std::move(text)};
}

auto parse_api_call_site(simdjson::dom::element value)
  -> Result<ApiCallSite, ParseError> {
  TRY(auto object, api::object_of(value, "ApiCallSite"));

  TRY(auto begin_raw, api::field(object, "begin", "ApiCallSite"));
  TRY(auto begin, api::int64_of(begin_raw, "ApiCallSite.begin"));

  TRY(auto end_raw, api::field(object, "end", "ApiCallSite"));
  TRY(auto end, api::int64_of(end_raw, "ApiCallSite.end"));

  TRY(auto source_index_raw, api::field(object, "sourceIndex", "ApiCallSite"));
  TRY(auto source_index,
      api::int64_of(source_index_raw, "ApiCallSite.sourceIndex"));

  TRY(auto callsite_index_raw,
      api::field(object, "callsiteIndex", "ApiCallSite"));
  TRY(auto callsite_index,
      api::int64_of(callsite_index_raw, "ApiCallSite.callsiteIndex"));

  auto callee_index = Option<std::int64_t>{None{}};
  if (auto callee_index_raw = api::optional_field(object, "calleeIndex")) {
    TRY(auto callee_index_present,
        api::int64_of(*callee_index_raw, "ApiCallSite.calleeIndex"));
    callee_index = std::move(callee_index_present);
  }

  return ApiCallSite{std::move(begin), std::move(end), std::move(source_index),
                     std::move(callsite_index), std::move(callee_index)};
}

auto parse_api_sources(simdjson::dom::element value)
  -> Result<ApiSources, ParseError> {
  TRY(auto object, api::object_of(value, "ApiSources"));

  TRY(auto sources_raw, api::field(object, "sources", "ApiSources"));
  auto sources = std::vector<SourceFile>{};
  auto sources_array = simdjson::dom::array{};
  if (sources_raw.get_array().get(sources_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ApiSources.sources", "expected an array"}};
  }
  for (auto sources_item : sources_array) {
    TRY(auto sources_decoded, parse_source_file(sources_item));
    sources.push_back(std::move(sources_decoded));
  }

  TRY(auto call_sites_raw, api::field(object, "callSites", "ApiSources"));
  auto call_sites = std::vector<ApiCallSite>{};
  auto call_sites_array = simdjson::dom::array{};
  if (call_sites_raw.get_array().get(call_sites_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ApiSources.callSites", "expected an array"}};
  }
  for (auto call_sites_item : call_sites_array) {
    TRY(auto call_sites_decoded, parse_api_call_site(call_sites_item));
    call_sites.push_back(std::move(call_sites_decoded));
  }

  return ApiSources{std::move(sources), std::move(call_sites)};
}

auto parse_identified_pipeline(simdjson::dom::element value)
  -> Result<IdentifiedPipeline, ParseError> {
  TRY(auto object, api::object_of(value, "IdentifiedPipeline"));

  TRY(auto id_raw, api::field(object, "id", "IdentifiedPipeline"));
  TRY(auto id, parse_pipeline_id(id_raw));

  TRY(auto name_raw, api::field(object, "name", "IdentifiedPipeline"));
  TRY(auto name, api::string_of(name_raw, "IdentifiedPipeline.name"));

  TRY(auto definition_raw,
      api::field(object, "definition", "IdentifiedPipeline"));
  TRY(auto definition,
      api::string_of(definition_raw, "IdentifiedPipeline.definition"));

  return IdentifiedPipeline{std::move(id), std::move(name),
                            std::move(definition)};
}

auto to_string(PipelineState value) -> std::string_view {
  switch (value) {
    case PipelineState::running:
      return "running";
    case PipelineState::stopping:
      return "stopping";
    case PipelineState::finished:
      return "finished";
    case PipelineState::failed:
      return "failed";
    case PipelineState::stopped:
      return "stopped";
  }
  TENZIR_UNREACHABLE();
}

auto parse_pipeline_state(simdjson::dom::element value)
  -> Result<PipelineState, ParseError> {
  TRY(auto raw, api::string_of(value, "PipelineState"));
  if (raw == "running") {
    return PipelineState::running;
  }
  if (raw == "stopping") {
    return PipelineState::stopping;
  }
  if (raw == "finished") {
    return PipelineState::finished;
  }
  if (raw == "failed") {
    return PipelineState::failed;
  }
  if (raw == "stopped") {
    return PipelineState::stopped;
  }
  return Err{ParseError{"PipelineState",
                        fmt::format("`{}` is not one of running, stopping, "
                                    "finished, failed, stopped",
                                    raw)}};
}

auto parse_pipeline_status(simdjson::dom::element value)
  -> Result<PipelineStatus, ParseError> {
  TRY(auto object, api::object_of(value, "PipelineStatus"));

  TRY(auto id_raw, api::field(object, "id", "PipelineStatus"));
  TRY(auto id, parse_pipeline_id(id_raw));

  TRY(auto name_raw, api::field(object, "name", "PipelineStatus"));
  TRY(auto name, api::string_of(name_raw, "PipelineStatus.name"));

  TRY(auto definition_raw, api::field(object, "definition", "PipelineStatus"));
  TRY(auto definition,
      api::string_of(definition_raw, "PipelineStatus.definition"));

  TRY(auto state_raw, api::field(object, "state", "PipelineStatus"));
  TRY(auto state, parse_pipeline_state(state_raw));

  TRY(auto run_raw, api::field(object, "run", "PipelineStatus"));
  TRY(auto run, api::int64_of(run_raw, "PipelineStatus.run"));

  TRY(auto error_raw, api::field(object, "error", "PipelineStatus"));
  auto error = Option<std::string>{None{}};
  if (not api::is_null(error_raw)) {
    TRY(auto error_value, api::string_of(error_raw, "PipelineStatus.error"));
    error = std::move(error_value);
  }

  auto source_path = Option<std::string>{None{}};
  if (auto source_path_raw = api::optional_field(object, "sourcePath")) {
    TRY(auto source_path_present,
        api::string_of(*source_path_raw, "PipelineStatus.sourcePath"));
    source_path = std::move(source_path_present);
  }

  return PipelineStatus{std::move(id),         std::move(name),
                        std::move(definition), std::move(state),
                        std::move(run),        std::move(error),
                        std::move(source_path)};
}

auto parse_pipeline_path(simdjson::dom::element value)
  -> Result<PipelinePath, ParseError> {
  TRY(auto object, api::object_of(value, "PipelinePath"));

  TRY(auto pipeline_id_raw, api::field(object, "pipelineId", "PipelinePath"));
  TRY(auto pipeline_id, parse_pipeline_id(pipeline_id_raw));

  return PipelinePath{std::move(pipeline_id)};
}

auto parse_source_location(simdjson::dom::element value)
  -> Result<SourceLocation, ParseError> {
  TRY(auto object, api::object_of(value, "SourceLocation"));

  TRY(auto begin_raw, api::field(object, "begin", "SourceLocation"));
  TRY(auto begin, api::int64_of(begin_raw, "SourceLocation.begin"));

  TRY(auto end_raw, api::field(object, "end", "SourceLocation"));
  TRY(auto end, api::int64_of(end_raw, "SourceLocation.end"));

  TRY(auto source_index_raw,
      api::field(object, "sourceIndex", "SourceLocation"));
  TRY(auto source_index,
      api::int64_of(source_index_raw, "SourceLocation.sourceIndex"));

  TRY(auto callsite_index_raw,
      api::field(object, "callsiteIndex", "SourceLocation"));
  TRY(auto callsite_index,
      api::int64_of(callsite_index_raw, "SourceLocation.callsiteIndex"));

  return SourceLocation{std::move(begin), std::move(end),
                        std::move(source_index), std::move(callsite_index)};
}

auto parse_inspection_operator(simdjson::dom::element value)
  -> Result<InspectionOperator, ParseError> {
  TRY(auto object, api::object_of(value, "InspectionOperator"));

  TRY(auto id_raw, api::field(object, "id", "InspectionOperator"));
  TRY(auto id, api::string_of(id_raw, "InspectionOperator.id"));

  TRY(auto name_raw, api::field(object, "name", "InspectionOperator"));
  TRY(auto name, api::string_of(name_raw, "InspectionOperator.name"));

  TRY(auto source_raw, api::field(object, "source", "InspectionOperator"));
  auto source = Option<SourceLocation>{None{}};
  if (not api::is_null(source_raw)) {
    TRY(auto source_value, parse_source_location(source_raw));
    source = std::move(source_value);
  }

  return InspectionOperator{std::move(id), std::move(name), std::move(source)};
}

auto to_string(ChannelDataType value) -> std::string_view {
  switch (value) {
    case ChannelDataType::events:
      return "events";
    case ChannelDataType::bytes:
      return "bytes";
    case ChannelDataType::file:
      return "file";
    case ChannelDataType::none:
      return "none";
  }
  TENZIR_UNREACHABLE();
}

auto parse_channel_data_type(simdjson::dom::element value)
  -> Result<ChannelDataType, ParseError> {
  TRY(auto raw, api::string_of(value, "ChannelDataType"));
  if (raw == "events") {
    return ChannelDataType::events;
  }
  if (raw == "bytes") {
    return ChannelDataType::bytes;
  }
  if (raw == "file") {
    return ChannelDataType::file;
  }
  if (raw == "none") {
    return ChannelDataType::none;
  }
  return Err{ParseError{
    "ChannelDataType",
    fmt::format("`{}` is not one of events, bytes, file, none", raw)}};
}

auto to_string(InspectionChannelKind value) -> std::string_view {
  switch (value) {
    case InspectionChannelKind::regular:
      return "regular";
    case InspectionChannelKind::fused:
      return "fused";
    case InspectionChannelKind::tiny:
      return "tiny";
  }
  TENZIR_UNREACHABLE();
}

auto parse_inspection_channel_kind(simdjson::dom::element value)
  -> Result<InspectionChannelKind, ParseError> {
  TRY(auto raw, api::string_of(value, "InspectionChannelKind"));
  if (raw == "regular") {
    return InspectionChannelKind::regular;
  }
  if (raw == "fused") {
    return InspectionChannelKind::fused;
  }
  if (raw == "tiny") {
    return InspectionChannelKind::tiny;
  }
  return Err{
    ParseError{"InspectionChannelKind",
               fmt::format("`{}` is not one of regular, fused, tiny", raw)}};
}

auto parse_inspection_channel(simdjson::dom::element value)
  -> Result<InspectionChannel, ParseError> {
  TRY(auto object, api::object_of(value, "InspectionChannel"));

  TRY(auto from_raw, api::field(object, "from", "InspectionChannel"));
  auto from = Option<std::int64_t>{None{}};
  if (not api::is_null(from_raw)) {
    TRY(auto from_value, api::int64_of(from_raw, "InspectionChannel.from"));
    from = std::move(from_value);
  }

  TRY(auto from_port_raw, api::field(object, "fromPort", "InspectionChannel"));
  TRY(auto from_port,
      api::int64_of(from_port_raw, "InspectionChannel.fromPort"));

  TRY(auto to_raw, api::field(object, "to", "InspectionChannel"));
  auto to = Option<std::int64_t>{None{}};
  if (not api::is_null(to_raw)) {
    TRY(auto to_value, api::int64_of(to_raw, "InspectionChannel.to"));
    to = std::move(to_value);
  }

  TRY(auto type_raw, api::field(object, "type", "InspectionChannel"));
  TRY(auto type, parse_channel_data_type(type_raw));

  TRY(auto kind_raw, api::field(object, "kind", "InspectionChannel"));
  TRY(auto kind, parse_inspection_channel_kind(kind_raw));

  return InspectionChannel{std::move(from), std::move(from_port), std::move(to),
                           std::move(type), std::move(kind)};
}

auto parse_api_pipeline_graph(simdjson::dom::element value)
  -> Result<ApiPipelineGraph, ParseError> {
  TRY(auto object, api::object_of(value, "ApiPipelineGraph"));

  TRY(auto path_raw, api::field(object, "path", "ApiPipelineGraph"));
  auto path = std::vector<std::int64_t>{};
  auto path_array = simdjson::dom::array{};
  if (path_raw.get_array().get(path_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ApiPipelineGraph.path", "expected an array"}};
  }
  for (auto path_item : path_array) {
    TRY(auto path_decoded, api::int64_of(path_item, "ApiPipelineGraph.path"));
    path.push_back(std::move(path_decoded));
  }

  TRY(auto parent_raw, api::field(object, "parent", "ApiPipelineGraph"));
  auto parent = Option<std::vector<std::int64_t>>{None{}};
  if (not api::is_null(parent_raw)) {
    auto parent_value = std::vector<std::int64_t>{};
    auto parent_value_array = simdjson::dom::array{};
    if (parent_raw.get_array().get(parent_value_array) != simdjson::SUCCESS) {
      return Err{ParseError{"ApiPipelineGraph.parent", "expected an array"}};
    }
    for (auto parent_value_item : parent_value_array) {
      TRY(auto parent_value_decoded,
          api::int64_of(parent_value_item, "ApiPipelineGraph.parent"));
      parent_value.push_back(std::move(parent_value_decoded));
    }
    parent = std::move(parent_value);
  }

  TRY(auto parent_operator_raw,
      api::field(object, "parentOperator", "ApiPipelineGraph"));
  auto parent_operator = Option<std::int64_t>{None{}};
  if (not api::is_null(parent_operator_raw)) {
    TRY(auto parent_operator_value,
        api::int64_of(parent_operator_raw, "ApiPipelineGraph.parentOperator"));
    parent_operator = std::move(parent_operator_value);
  }

  TRY(auto operators_raw, api::field(object, "operators", "ApiPipelineGraph"));
  auto operators = std::vector<InspectionOperator>{};
  auto operators_array = simdjson::dom::array{};
  if (operators_raw.get_array().get(operators_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ApiPipelineGraph.operators", "expected an array"}};
  }
  for (auto operators_item : operators_array) {
    TRY(auto operators_decoded, parse_inspection_operator(operators_item));
    operators.push_back(std::move(operators_decoded));
  }

  TRY(auto channels_raw, api::field(object, "channels", "ApiPipelineGraph"));
  auto channels = std::vector<InspectionChannel>{};
  auto channels_array = simdjson::dom::array{};
  if (channels_raw.get_array().get(channels_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ApiPipelineGraph.channels", "expected an array"}};
  }
  for (auto channels_item : channels_array) {
    TRY(auto channels_decoded, parse_inspection_channel(channels_item));
    channels.push_back(std::move(channels_decoded));
  }

  return ApiPipelineGraph{std::move(path), std::move(parent),
                          std::move(parent_operator), std::move(operators),
                          std::move(channels)};
}

auto to_string(ApiExecutionOutcome value) -> std::string_view {
  switch (value) {
    case ApiExecutionOutcome::completed:
      return "completed";
    case ApiExecutionOutcome::failed:
      return "failed";
    case ApiExecutionOutcome::cancelled:
      return "cancelled";
  }
  TENZIR_UNREACHABLE();
}

auto parse_api_execution_outcome(simdjson::dom::element value)
  -> Result<ApiExecutionOutcome, ParseError> {
  TRY(auto raw, api::string_of(value, "ApiExecutionOutcome"));
  if (raw == "completed") {
    return ApiExecutionOutcome::completed;
  }
  if (raw == "failed") {
    return ApiExecutionOutcome::failed;
  }
  if (raw == "cancelled") {
    return ApiExecutionOutcome::cancelled;
  }
  return Err{ParseError{
    "ApiExecutionOutcome",
    fmt::format("`{}` is not one of completed, failed, cancelled", raw)}};
}

auto parse_execution_graph_snapshot(simdjson::dom::element value)
  -> Result<ExecutionGraphSnapshot, ParseError> {
  TRY(auto object, api::object_of(value, "ExecutionGraphSnapshot"));

  TRY(auto run_raw, api::field(object, "run", "ExecutionGraphSnapshot"));
  TRY(auto run, api::int64_of(run_raw, "ExecutionGraphSnapshot.run"));

  TRY(auto process_instance_id_raw,
      api::field(object, "processInstanceId", "ExecutionGraphSnapshot"));
  TRY(auto process_instance_id, parse_uuid(process_instance_id_raw));

  TRY(auto execution_id_raw,
      api::field(object, "executionId", "ExecutionGraphSnapshot"));
  auto execution_id = Option<std::string>{None{}};
  if (not api::is_null(execution_id_raw)) {
    TRY(auto execution_id_value,
        api::string_of(execution_id_raw, "ExecutionGraphSnapshot.executionId"));
    execution_id = std::move(execution_id_value);
  }

  TRY(auto graphs_raw, api::field(object, "graphs", "ExecutionGraphSnapshot"));
  auto graphs = std::vector<ApiPipelineGraph>{};
  auto graphs_array = simdjson::dom::array{};
  if (graphs_raw.get_array().get(graphs_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"ExecutionGraphSnapshot.graphs", "expected an array"}};
  }
  for (auto graphs_item : graphs_array) {
    TRY(auto graphs_decoded, parse_api_pipeline_graph(graphs_item));
    graphs.push_back(std::move(graphs_decoded));
  }

  TRY(auto end_raw, api::field(object, "end", "ExecutionGraphSnapshot"));
  auto end = Option<ApiExecutionOutcome>{None{}};
  if (not api::is_null(end_raw)) {
    TRY(auto end_value, parse_api_execution_outcome(end_raw));
    end = std::move(end_value);
  }

  TRY(auto sources_raw,
      api::field(object, "sources", "ExecutionGraphSnapshot"));
  auto sources = std::vector<SourceFile>{};
  auto sources_array = simdjson::dom::array{};
  if (sources_raw.get_array().get(sources_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"ExecutionGraphSnapshot.sources", "expected an array"}};
  }
  for (auto sources_item : sources_array) {
    TRY(auto sources_decoded, parse_source_file(sources_item));
    sources.push_back(std::move(sources_decoded));
  }

  TRY(auto call_sites_raw,
      api::field(object, "callSites", "ExecutionGraphSnapshot"));
  auto call_sites = std::vector<ApiCallSite>{};
  auto call_sites_array = simdjson::dom::array{};
  if (call_sites_raw.get_array().get(call_sites_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"ExecutionGraphSnapshot.callSites", "expected an array"}};
  }
  for (auto call_sites_item : call_sites_array) {
    TRY(auto call_sites_decoded, parse_api_call_site(call_sites_item));
    call_sites.push_back(std::move(call_sites_decoded));
  }

  return ExecutionGraphSnapshot{
    std::move(run),          std::move(process_instance_id),
    std::move(execution_id), std::move(graphs),
    std::move(end),          std::move(sources),
    std::move(call_sites)};
}

auto parse_execution_operator_metrics(simdjson::dom::element value)
  -> Result<ExecutionOperatorMetrics, ParseError> {
  TRY(auto object, api::object_of(value, "ExecutionOperatorMetrics"));

  TRY(auto path_raw, api::field(object, "path", "ExecutionOperatorMetrics"));
  auto path = std::vector<std::int64_t>{};
  auto path_array = simdjson::dom::array{};
  if (path_raw.get_array().get(path_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"ExecutionOperatorMetrics.path", "expected an array"}};
  }
  for (auto path_item : path_array) {
    TRY(auto path_decoded,
        api::int64_of(path_item, "ExecutionOperatorMetrics.path"));
    path.push_back(std::move(path_decoded));
  }

  TRY(auto operator_index_raw,
      api::field(object, "operatorIndex", "ExecutionOperatorMetrics"));
  TRY(auto operator_index,
      api::int64_of(operator_index_raw,
                    "ExecutionOperatorMetrics.operatorIndex"));

  TRY(auto cpu_seconds_raw,
      api::field(object, "cpuSeconds", "ExecutionOperatorMetrics"));
  TRY(auto cpu_seconds,
      api::double_of(cpu_seconds_raw, "ExecutionOperatorMetrics.cpuSeconds"));

  return ExecutionOperatorMetrics{std::move(path), std::move(operator_index),
                                  cpu_seconds};
}

auto parse_execution_channel_metrics(simdjson::dom::element value)
  -> Result<ExecutionChannelMetrics, ParseError> {
  TRY(auto object, api::object_of(value, "ExecutionChannelMetrics"));

  TRY(auto path_raw, api::field(object, "path", "ExecutionChannelMetrics"));
  auto path = std::vector<std::int64_t>{};
  auto path_array = simdjson::dom::array{};
  if (path_raw.get_array().get(path_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ExecutionChannelMetrics.path", "expected an array"}};
  }
  for (auto path_item : path_array) {
    TRY(auto path_decoded,
        api::int64_of(path_item, "ExecutionChannelMetrics.path"));
    path.push_back(std::move(path_decoded));
  }

  TRY(auto channel_index_raw,
      api::field(object, "channelIndex", "ExecutionChannelMetrics"));
  TRY(auto channel_index,
      api::int64_of(channel_index_raw, "ExecutionChannelMetrics.channelIndex"));

  TRY(auto events_raw, api::field(object, "events", "ExecutionChannelMetrics"));
  TRY(auto events, api::int64_of(events_raw, "ExecutionChannelMetrics.events"));

  TRY(auto bytes_raw, api::field(object, "bytes", "ExecutionChannelMetrics"));
  TRY(auto bytes, api::int64_of(bytes_raw, "ExecutionChannelMetrics.bytes"));

  TRY(auto batches_raw,
      api::field(object, "batches", "ExecutionChannelMetrics"));
  TRY(auto batches,
      api::int64_of(batches_raw, "ExecutionChannelMetrics.batches"));

  TRY(auto queued_bytes_raw,
      api::field(object, "queuedBytes", "ExecutionChannelMetrics"));
  TRY(auto queued_bytes,
      api::int64_of(queued_bytes_raw, "ExecutionChannelMetrics.queuedBytes"));

  TRY(auto capacity_bytes_raw,
      api::field(object, "capacityBytes", "ExecutionChannelMetrics"));
  TRY(auto capacity_bytes,
      api::int64_of(capacity_bytes_raw,
                    "ExecutionChannelMetrics.capacityBytes"));

  return ExecutionChannelMetrics{
    std::move(path),          std::move(channel_index), std::move(events),
    std::move(bytes),         std::move(batches),       std::move(queued_bytes),
    std::move(capacity_bytes)};
}

auto parse_execution_metrics_snapshot(simdjson::dom::element value)
  -> Result<ExecutionMetricsSnapshot, ParseError> {
  TRY(auto object, api::object_of(value, "ExecutionMetricsSnapshot"));

  TRY(auto run_raw, api::field(object, "run", "ExecutionMetricsSnapshot"));
  TRY(auto run, api::int64_of(run_raw, "ExecutionMetricsSnapshot.run"));

  TRY(auto process_instance_id_raw,
      api::field(object, "processInstanceId", "ExecutionMetricsSnapshot"));
  TRY(auto process_instance_id, parse_uuid(process_instance_id_raw));

  TRY(auto execution_id_raw,
      api::field(object, "executionId", "ExecutionMetricsSnapshot"));
  auto execution_id = Option<std::string>{None{}};
  if (not api::is_null(execution_id_raw)) {
    TRY(auto execution_id_value,
        api::string_of(execution_id_raw,
                       "ExecutionMetricsSnapshot.executionId"));
    execution_id = std::move(execution_id_value);
  }

  TRY(auto end_raw, api::field(object, "end", "ExecutionMetricsSnapshot"));
  auto end = Option<ApiExecutionOutcome>{None{}};
  if (not api::is_null(end_raw)) {
    TRY(auto end_value, parse_api_execution_outcome(end_raw));
    end = std::move(end_value);
  }

  TRY(auto at_raw, api::field(object, "at", "ExecutionMetricsSnapshot"));
  TRY(auto at, api::time_of(at_raw, "ExecutionMetricsSnapshot.at"));

  TRY(auto duration_seconds_raw,
      api::field(object, "durationSeconds", "ExecutionMetricsSnapshot"));
  TRY(auto duration_seconds,
      api::double_of(duration_seconds_raw,
                     "ExecutionMetricsSnapshot.durationSeconds"));

  TRY(auto truncated_raw,
      api::field(object, "truncated", "ExecutionMetricsSnapshot"));
  TRY(auto truncated,
      api::bool_of(truncated_raw, "ExecutionMetricsSnapshot.truncated"));

  TRY(auto operators_raw,
      api::field(object, "operators", "ExecutionMetricsSnapshot"));
  auto operators = std::vector<ExecutionOperatorMetrics>{};
  auto operators_array = simdjson::dom::array{};
  if (operators_raw.get_array().get(operators_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"ExecutionMetricsSnapshot.operators", "expected an array"}};
  }
  for (auto operators_item : operators_array) {
    TRY(auto operators_decoded,
        parse_execution_operator_metrics(operators_item));
    operators.push_back(std::move(operators_decoded));
  }

  TRY(auto channels_raw,
      api::field(object, "channels", "ExecutionMetricsSnapshot"));
  auto channels = std::vector<ExecutionChannelMetrics>{};
  auto channels_array = simdjson::dom::array{};
  if (channels_raw.get_array().get(channels_array) != simdjson::SUCCESS) {
    return Err{
      ParseError{"ExecutionMetricsSnapshot.channels", "expected an array"}};
  }
  for (auto channels_item : channels_array) {
    TRY(auto channels_decoded, parse_execution_channel_metrics(channels_item));
    channels.push_back(std::move(channels_decoded));
  }

  return ExecutionMetricsSnapshot{std::move(run),
                                  std::move(process_instance_id),
                                  std::move(execution_id),
                                  std::move(end),
                                  at,
                                  duration_seconds,
                                  truncated,
                                  std::move(operators),
                                  std::move(channels)};
}

auto parse_api_channel_target(simdjson::dom::element value)
  -> Result<ApiChannelTarget, ParseError> {
  TRY(auto object, api::object_of(value, "ApiChannelTarget"));

  TRY(auto path_raw, api::field(object, "path", "ApiChannelTarget"));
  auto path = std::vector<std::int64_t>{};
  auto path_array = simdjson::dom::array{};
  if (path_raw.get_array().get(path_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ApiChannelTarget.path", "expected an array"}};
  }
  for (auto path_item : path_array) {
    TRY(auto path_decoded, api::int64_of(path_item, "ApiChannelTarget.path"));
    path.push_back(std::move(path_decoded));
  }

  TRY(auto channel_index_raw,
      api::field(object, "channelIndex", "ApiChannelTarget"));
  TRY(auto channel_index,
      api::int64_of(channel_index_raw, "ApiChannelTarget.channelIndex"));

  return ApiChannelTarget{std::move(path), std::move(channel_index)};
}

auto parse_channel_tap_request(simdjson::dom::element value)
  -> Result<ChannelTapRequest, ParseError> {
  TRY(auto object, api::object_of(value, "ChannelTapRequest"));

  TRY(auto process_instance_id_raw,
      api::field(object, "processInstanceId", "ChannelTapRequest"));
  TRY(auto process_instance_id, parse_uuid(process_instance_id_raw));

  TRY(auto execution_id_raw,
      api::field(object, "executionId", "ChannelTapRequest"));
  TRY(auto execution_id,
      api::string_of(execution_id_raw, "ChannelTapRequest.executionId"));

  TRY(auto channels_raw, api::field(object, "channels", "ChannelTapRequest"));
  auto channels = std::vector<ApiChannelTarget>{};
  auto channels_array = simdjson::dom::array{};
  if (channels_raw.get_array().get(channels_array) != simdjson::SUCCESS) {
    return Err{ParseError{"ChannelTapRequest.channels", "expected an array"}};
  }
  for (auto channels_item : channels_array) {
    TRY(auto channels_decoded, parse_api_channel_target(channels_item));
    channels.push_back(std::move(channels_decoded));
  }

  auto limit = Option<std::int64_t>{None{}};
  if (auto limit_raw = api::optional_field(object, "limit")) {
    TRY(auto limit_present,
        api::int64_of(*limit_raw, "ChannelTapRequest.limit"));
    limit = std::move(limit_present);
  }

  return ChannelTapRequest{std::move(process_instance_id),
                           std::move(execution_id), std::move(channels),
                           std::move(limit)};
}

auto parse_context_status(simdjson::dom::element value)
  -> Result<ContextStatus, ParseError> {
  TRY(auto object, api::object_of(value, "ContextStatus"));

  TRY(auto name_raw, api::field(object, "name", "ContextStatus"));
  TRY(auto name, api::string_of(name_raw, "ContextStatus.name"));

  TRY(auto type_raw, api::field(object, "type", "ContextStatus"));
  TRY(auto type, api::string_of(type_raw, "ContextStatus.type"));

  TRY(auto details_raw, api::field(object, "details", "ContextStatus"));
  TRY(auto details, api::record_of(details_raw, "ContextStatus.details"));

  return ContextStatus{std::move(name), std::move(type), std::move(details)};
}

auto parse_stop_pipeline_options(simdjson::dom::element value)
  -> Result<StopPipelineOptions, ParseError> {
  TRY(auto object, api::object_of(value, "StopPipelineOptions"));

  auto force = Option<bool>{None{}};
  if (auto force_raw = api::optional_field(object, "force")) {
    TRY(auto force_present,
        api::bool_of(*force_raw, "StopPipelineOptions.force"));
    force = std::move(force_present);
  }

  return StopPipelineOptions{std::move(force)};
}

auto AdhocPipelineId::make(std::string value)
  -> Result<AdhocPipelineId, ParseError> {
  static constexpr auto source = std::string_view{
    R"(^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$)"};
  static auto const pattern = std::regex{source.begin(), source.end()};
  if (not std::regex_match(value, pattern)) {
    return Err{ParseError{"AdhocPipelineId",
                          fmt::format("`{}` does not match the pattern `{}`",
                                      value, source)}};
  }
  return AdhocPipelineId{std::move(value)};
}

auto parse_adhoc_pipeline_id(simdjson::dom::element value)
  -> Result<AdhocPipelineId, ParseError> {
  TRY(auto raw, api::string_of(value, "AdhocPipelineId"));
  return AdhocPipelineId::make(std::move(raw));
}

auto parse_adhoc_pipeline_definition(simdjson::dom::element value)
  -> Result<AdhocPipelineDefinition, ParseError> {
  TRY(auto object, api::object_of(value, "AdhocPipelineDefinition"));

  auto include_sources = Option<bool>{None{}};
  if (auto include_sources_raw
      = api::optional_field(object, "includeSources")) {
    TRY(auto include_sources_present,
        api::bool_of(*include_sources_raw,
                     "AdhocPipelineDefinition.includeSources"));
    include_sources = std::move(include_sources_present);
  }

  TRY(auto adhoc_pipeline_id_raw,
      api::field(object, "adhocPipelineId", "AdhocPipelineDefinition"));
  TRY(auto adhoc_pipeline_id, parse_adhoc_pipeline_id(adhoc_pipeline_id_raw));

  TRY(auto definition_raw,
      api::field(object, "definition", "AdhocPipelineDefinition"));
  TRY(auto definition,
      api::string_of(definition_raw, "AdhocPipelineDefinition.definition"));

  return AdhocPipelineDefinition{std::move(include_sources),
                                 std::move(adhoc_pipeline_id),
                                 std::move(definition)};
}

auto parse_deployment_started_adhoc_pipeline(simdjson::dom::element value)
  -> Result<DeploymentStartedAdhocPipeline, ParseError> {
  TRY(auto object, api::object_of(value, "DeploymentStartedAdhocPipeline"));

  auto sources = Option<ApiSources>{None{}};
  if (auto sources_raw = api::optional_field(object, "sources")) {
    TRY(auto sources_present, parse_api_sources(*sources_raw));
    sources = std::move(sources_present);
  }

  return DeploymentStartedAdhocPipeline{std::move(sources)};
}

auto to_string(CheckMode value) -> std::string_view {
  switch (value) {
    case CheckMode::pipeline:
      return "pipeline";
    case CheckMode::adhoc:
      return "adhoc";
  }
  TENZIR_UNREACHABLE();
}

auto parse_check_mode(simdjson::dom::element value)
  -> Result<CheckMode, ParseError> {
  TRY(auto raw, api::string_of(value, "CheckMode"));
  if (raw == "pipeline") {
    return CheckMode::pipeline;
  }
  if (raw == "adhoc") {
    return CheckMode::adhoc;
  }
  return Err{ParseError{
    "CheckMode", fmt::format("`{}` is not one of pipeline, adhoc", raw)}};
}

auto parse_new_pipeline_check(simdjson::dom::element value)
  -> Result<NewPipelineCheck, ParseError> {
  TRY(auto object, api::object_of(value, "NewPipelineCheck"));

  TRY(auto definition_raw,
      api::field(object, "definition", "NewPipelineCheck"));
  TRY(auto definition,
      api::string_of(definition_raw, "NewPipelineCheck.definition"));

  auto mode = Option<CheckMode>{None{}};
  if (auto mode_raw = api::optional_field(object, "mode")) {
    TRY(auto mode_present, parse_check_mode(*mode_raw));
    mode = std::move(mode_present);
  }

  return NewPipelineCheck{std::move(definition), std::move(mode)};
}

auto parse_pipeline_check(simdjson::dom::element value)
  -> Result<PipelineCheck, ParseError> {
  TRY(auto object, api::object_of(value, "PipelineCheck"));

  TRY(auto valid_raw, api::field(object, "valid", "PipelineCheck"));
  TRY(auto valid, api::bool_of(valid_raw, "PipelineCheck.valid"));

  TRY(auto diagnostics_raw, api::field(object, "diagnostics", "PipelineCheck"));
  auto diagnostics = std::vector<Diagnostic>{};
  auto diagnostics_array = simdjson::dom::array{};
  if (diagnostics_raw.get_array().get(diagnostics_array) != simdjson::SUCCESS) {
    return Err{ParseError{"PipelineCheck.diagnostics", "expected an array"}};
  }
  for (auto diagnostics_item : diagnostics_array) {
    TRY(auto diagnostics_decoded, parse_diagnostic(diagnostics_item));
    diagnostics.push_back(std::move(diagnostics_decoded));
  }

  return PipelineCheck{valid, std::move(diagnostics)};
}

// ── Encoding ────────────────────────────────────────────────────────────────

auto write_json(NoPrincipal const&, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"NoPrincipal\"";
  out += '}';
}

auto write_json(UserPrincipal const&, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"UserPrincipal\"";
  out += '}';
}

auto write_json(DeploymentId const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(WorkspaceId const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(DeploymentInfo const& value, std::string& out) -> void {
  out += '{';
  out += "\"id\":";
  write_json(value.id, out);
  out += ",\"workspaceId\":";
  write_json(value.workspace_id, out);
  out += ",\"name\":";
  api::write_string(value.name, out);
  out += ",\"version\":";
  if (value.version) {
    api::write_string(*value.version, out);
  } else {
    out += "null";
  }
  out += ",\"lastSeen\":";
  if (value.last_seen) {
    api::write_time(*value.last_seen, out);
  } else {
    out += "null";
  }
  out += '}';
}

auto write_json(OrganizationId const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(DeploymentPrincipal const& value, std::string& out) -> void {
  out += '{';
  out += "\"_tag\":\"DeploymentPrincipal\"";
  out += ",\"deployment\":";
  write_json(value.deployment, out);
  out += ",\"orgId\":";
  write_json(value.org_id, out);
  out += '}';
}

auto write_json(Principal const& value, std::string& out) -> void {
  value.match([&](auto const& member) {
    write_json(member, out);
  });
}

auto write_json(DeploymentPath const& value, std::string& out) -> void {
  out += '{';
  out += "\"org\":";
  api::write_string(value.org, out);
  out += ",\"workspace\":";
  api::write_string(value.workspace, out);
  out += ",\"deploymentId\":";
  api::write_string(value.deployment_id, out);
  out += '}';
}

auto write_json(Uuid const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(TelemetryCount const& value, std::string& out) -> void {
  fmt::format_to(std::back_inserter(out), "{}", value.value());
}

auto write_json(PipelineId const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(Label const& value, std::string& out) -> void {
  out += '{';
  out += "\"key\":";
  api::write_string(value.key, out);
  out += ",\"value\":";
  api::write_string(value.value, out);
  out += '}';
}

auto write_json(ConnectorMeters const& value, std::string& out) -> void {
  out += '{';
  out += "\"connector\":";
  api::write_string(value.connector, out);
  out += ",\"labels\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.labels) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"transportBytesIn\":";
  write_json(value.transport_bytes_in, out);
  out += ",\"transportBytesOut\":";
  write_json(value.transport_bytes_out, out);
  out += ",\"ingressBytes\":";
  write_json(value.ingress_bytes, out);
  out += ",\"ingressEvents\":";
  write_json(value.ingress_events, out);
  out += ",\"egressBytes\":";
  write_json(value.egress_bytes, out);
  out += ",\"egressEvents\":";
  write_json(value.egress_events, out);
  out += ",\"internalBytesIn\":";
  write_json(value.internal_bytes_in, out);
  out += ",\"internalEventsIn\":";
  write_json(value.internal_events_in, out);
  out += ",\"internalBytesOut\":";
  write_json(value.internal_bytes_out, out);
  out += ",\"internalEventsOut\":";
  write_json(value.internal_events_out, out);
  out += '}';
}

auto write_json(TelemetrySeconds const& value, std::string& out) -> void {
  fmt::format_to(std::back_inserter(out), "{}", value.value());
}

auto write_json(PipelineSample const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"pipelineId\":";
  write_json(value.pipeline_id, out);
  out += field_separator;
  field_separator = ",";
  out += "\"run\":";
  write_json(value.run, out);
  out += field_separator;
  field_separator = ",";
  out += "\"window\":";
  api::write_time(value.window, out);
  if (value.meters) {
    out += field_separator;
    field_separator = ",";
    out += "\"meters\":";
    if (value.meters) {
      {
        out += '[';
        auto separator0 = "";
        for (auto const& element0 : *value.meters) {
          out += separator0;
          separator0 = ",";
          write_json(element0, out);
        }
        out += ']';
      }
    } else {
      out += "null";
    }
  }
  if (value.cpu_seconds) {
    out += field_separator;
    field_separator = ",";
    out += "\"cpuSeconds\":";
    if (value.cpu_seconds) {
      write_json(*value.cpu_seconds, out);
    } else {
      out += "null";
    }
  }
  if (value.interval_seconds) {
    out += field_separator;
    field_separator = ",";
    out += "\"intervalSeconds\":";
    if (value.interval_seconds) {
      write_json(*value.interval_seconds, out);
    } else {
      out += "null";
    }
  }
  if (value.queued_bytes) {
    out += field_separator;
    field_separator = ",";
    out += "\"queuedBytes\":";
    if (value.queued_bytes) {
      write_json(*value.queued_bytes, out);
    } else {
      out += "null";
    }
  }
  if (value.activity) {
    out += field_separator;
    field_separator = ",";
    out += "\"activity\":";
    if (value.activity) {
      write_json(*value.activity, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(TelemetrySmallCount const& value, std::string& out) -> void {
  fmt::format_to(std::back_inserter(out), "{}", value.value());
}

auto write_json(TelemetrySeverity const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(PushTelemetryPayloadDiagnosticsNotes const& value,
                std::string& out) -> void {
  out += '{';
  out += "\"kind\":";
  api::write_string(value.kind, out);
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto write_json(PushTelemetryPayloadDiagnosticsAnnotations const& value,
                std::string& out) -> void {
  out += '{';
  out += "\"primary\":";
  out += value.primary ? "true" : "false";
  out += ",\"text\":";
  api::write_string(value.text, out);
  out += ",\"begin\":";
  write_json(value.begin, out);
  out += ",\"end\":";
  write_json(value.end, out);
  out += '}';
}

auto write_json(Excerpt const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"origin\":";
  api::write_string(value.origin, out);
  out += field_separator;
  field_separator = ",";
  out += "\"firstLine\":";
  fmt::format_to(std::back_inserter(out), "{}", value.first_line);
  out += field_separator;
  field_separator = ",";
  out += "\"text\":";
  api::write_string(value.text, out);
  if (value.first_column) {
    out += field_separator;
    field_separator = ",";
    out += "\"firstColumn\":";
    if (value.first_column) {
      fmt::format_to(std::back_inserter(out), "{}", *value.first_column);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(SourceSpan const& value, std::string& out) -> void {
  out += '{';
  out += "\"excerpt\":";
  fmt::format_to(std::back_inserter(out), "{}", value.excerpt);
  out += ",\"begin\":";
  fmt::format_to(std::back_inserter(out), "{}", value.begin);
  out += ",\"end\":";
  fmt::format_to(std::back_inserter(out), "{}", value.end);
  out += '}';
}

auto write_json(SourceAnnotation const& value, std::string& out) -> void {
  out += '{';
  out += "\"excerpt\":";
  fmt::format_to(std::back_inserter(out), "{}", value.excerpt);
  out += ",\"begin\":";
  fmt::format_to(std::back_inserter(out), "{}", value.begin);
  out += ",\"end\":";
  fmt::format_to(std::back_inserter(out), "{}", value.end);
  out += ",\"primary\":";
  out += value.primary ? "true" : "false";
  out += ",\"text\":";
  api::write_string(value.text, out);
  out += '}';
}

auto write_json(SourceFrame const& value, std::string& out) -> void {
  out += '{';
  out += "\"call\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.call) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"annotations\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.annotations) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(SourceContext const& value, std::string& out) -> void {
  out += '{';
  out += "\"excerpts\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.excerpts) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"paths\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.paths) {
      out += separator0;
      separator0 = ",";
      {
        out += '[';
        auto separator1 = "";
        for (auto const& element1 : element0) {
          out += separator1;
          separator1 = ",";
          write_json(element1, out);
        }
        out += ']';
      }
    }
    out += ']';
  }
  out += '}';
}

auto write_json(RecordedSourceSpan const& value, std::string& out) -> void {
  out += '{';
  out += "\"source\":";
  fmt::format_to(std::back_inserter(out), "{}", value.source);
  out += ",\"begin\":";
  fmt::format_to(std::back_inserter(out), "{}", value.begin);
  out += ",\"end\":";
  fmt::format_to(std::back_inserter(out), "{}", value.end);
  out += '}';
}

auto write_json(RecordedSourceAnnotation const& value, std::string& out)
  -> void {
  out += '{';
  out += "\"source\":";
  fmt::format_to(std::back_inserter(out), "{}", value.source);
  out += ",\"begin\":";
  fmt::format_to(std::back_inserter(out), "{}", value.begin);
  out += ",\"end\":";
  fmt::format_to(std::back_inserter(out), "{}", value.end);
  out += ",\"primary\":";
  out += value.primary ? "true" : "false";
  out += ",\"text\":";
  api::write_string(value.text, out);
  out += '}';
}

auto write_json(RecordedSourceFrame const& value, std::string& out) -> void {
  out += '{';
  out += "\"call\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.call) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"annotations\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.annotations) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(RecordedSourceContext const& value, std::string& out) -> void {
  out += '{';
  out += "\"commit\":";
  api::write_string(value.commit, out);
  out += ",\"sources\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.sources) {
      out += separator0;
      separator0 = ",";
      api::write_string(element0, out);
    }
    out += ']';
  }
  out += ",\"paths\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.paths) {
      out += separator0;
      separator0 = ",";
      {
        out += '[';
        auto separator1 = "";
        for (auto const& element1 : element0) {
          out += separator1;
          separator1 = ",";
          write_json(element1, out);
        }
        out += ']';
      }
    }
    out += ']';
  }
  out += '}';
}

auto write_json(DiagnosticSample const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"pipelineId\":";
  write_json(value.pipeline_id, out);
  out += field_separator;
  field_separator = ",";
  out += "\"run\":";
  write_json(value.run, out);
  out += field_separator;
  field_separator = ",";
  out += "\"firstSeen\":";
  api::write_time(value.first_seen, out);
  out += field_separator;
  field_separator = ",";
  out += "\"lastSeen\":";
  api::write_time(value.last_seen, out);
  out += field_separator;
  field_separator = ",";
  out += "\"occurrences\":";
  write_json(value.occurrences, out);
  out += field_separator;
  field_separator = ",";
  out += "\"fingerprint\":";
  api::write_string(value.fingerprint, out);
  out += field_separator;
  field_separator = ",";
  out += "\"severity\":";
  write_json(value.severity, out);
  out += field_separator;
  field_separator = ",";
  out += "\"message\":";
  api::write_string(value.message, out);
  out += field_separator;
  field_separator = ",";
  out += "\"rendered\":";
  api::write_string(value.rendered, out);
  out += field_separator;
  field_separator = ",";
  out += "\"notes\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.notes) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += field_separator;
  field_separator = ",";
  out += "\"annotations\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.annotations) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  if (value.source_context) {
    out += field_separator;
    field_separator = ",";
    out += "\"sourceContext\":";
    if (value.source_context) {
      write_json(*value.source_context, out);
    } else {
      out += "null";
    }
  }
  if (value.recorded_source) {
    out += field_separator;
    field_separator = ",";
    out += "\"recordedSource\":";
    if (value.recorded_source) {
      write_json(*value.recorded_source, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(RunState const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(RunTransition const& value, std::string& out) -> void {
  out += '{';
  out += "\"pipelineId\":";
  write_json(value.pipeline_id, out);
  out += ",\"run\":";
  write_json(value.run, out);
  out += ",\"at\":";
  api::write_time(value.at, out);
  out += ",\"state\":";
  write_json(value.state, out);
  out += ",\"error\":";
  if (value.error) {
    api::write_string(*value.error, out);
  } else {
    out += "null";
  }
  out += '}';
}

auto write_json(DeploymentSample const& value, std::string& out) -> void {
  out += '{';
  out += "\"window\":";
  api::write_time(value.window, out);
  out += ",\"cpuSeconds\":";
  write_json(value.cpu_seconds, out);
  out += ",\"memoryBytes\":";
  write_json(value.memory_bytes, out);
  out += ",\"uptimeMs\":";
  write_json(value.uptime_ms, out);
  out += '}';
}

auto write_json(HttpMethod const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(EndpointName const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(Traceparent const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(ServedRequest const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"at\":";
  api::write_time(value.at, out);
  out += field_separator;
  field_separator = ",";
  out += "\"seconds\":";
  write_json(value.seconds, out);
  out += field_separator;
  field_separator = ",";
  out += "\"method\":";
  write_json(value.method, out);
  out += field_separator;
  field_separator = ",";
  out += "\"endpoint\":";
  write_json(value.endpoint, out);
  out += field_separator;
  field_separator = ",";
  out += "\"status\":";
  write_json(value.status, out);
  out += field_separator;
  field_separator = ",";
  out += "\"requestBytes\":";
  write_json(value.request_bytes, out);
  if (value.traceparent) {
    out += field_separator;
    field_separator = ",";
    out += "\"traceparent\":";
    if (value.traceparent) {
      write_json(*value.traceparent, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(Batch const& value, std::string& out) -> void {
  out += '{';
  out += "\"boot\":";
  write_json(value.boot, out);
  out += ",\"seq\":";
  write_json(value.seq, out);
  out += ",\"dropped\":";
  write_json(value.dropped, out);
  out += ",\"pipelines\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.pipelines) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"diagnostics\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.diagnostics) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"runs\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.runs) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"deployment\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.deployment) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"requests\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.requests) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(TelemetryInterval const& value, std::string& out) -> void {
  fmt::format_to(std::back_inserter(out), "{}", value.value());
}

auto write_json(TelemetrySettings const& value, std::string& out) -> void {
  out += '{';
  out += "\"sampleInterval\":";
  write_json(value.sample_interval, out);
  out += ",\"batchInterval\":";
  write_json(value.batch_interval, out);
  out += '}';
}

auto write_json(IngestEndpointName const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(AttachIngestEndpointPath const& value, std::string& out)
  -> void {
  out += '{';
  out += "\"org\":";
  api::write_string(value.org, out);
  out += ",\"workspace\":";
  api::write_string(value.workspace, out);
  out += ",\"deploymentId\":";
  api::write_string(value.deployment_id, out);
  out += ",\"name\":";
  write_json(value.name, out);
  out += '}';
}

auto write_json(IngestEndpointGroupName const& value, std::string& out)
  -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(AttachIngestEndpointQuery const& value, std::string& out)
  -> void {
  out += '{';
  out += "\"group\":";
  write_json(value.group, out);
  out += '}';
}

auto write_json(IngestEndpointAttachment const& value, std::string& out)
  -> void {
  out += '{';
  out += "\"brokers\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.brokers) {
      out += separator0;
      separator0 = ",";
      api::write_string(element0, out);
    }
    out += ']';
  }
  out += ",\"securityProtocol\":";
  api::write_string(value.security_protocol, out);
  out += ",\"saslMechanism\":";
  api::write_string(value.sasl_mechanism, out);
  out += ",\"topic\":";
  api::write_string(value.topic, out);
  out += ",\"group\":";
  api::write_string(value.group, out);
  out += ",\"groupPrefix\":";
  api::write_string(value.group_prefix, out);
  out += ",\"username\":";
  api::write_string(value.username, out);
  out += ",\"password\":";
  api::write_string(value.password, out);
  out += '}';
}

auto write_json(SecretName const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(DeploymentSecretPath const& value, std::string& out) -> void {
  out += '{';
  out += "\"org\":";
  api::write_string(value.org, out);
  out += ",\"workspace\":";
  api::write_string(value.workspace, out);
  out += ",\"deploymentId\":";
  api::write_string(value.deployment_id, out);
  out += ",\"name\":";
  write_json(value.name, out);
  out += '}';
}

auto write_json(SecretResolution const& value, std::string& out) -> void {
  out += '{';
  out += "\"transportKey\":";
  api::write_string(value.transport_key, out);
  out += '}';
}

auto write_json(ResolvedSecret const& value, std::string& out) -> void {
  out += '{';
  out += "\"value\":";
  api::write_string(value.value, out);
  out += '}';
}

auto write_json(Liveness const& value, std::string& out) -> void {
  out += '{';
  out += "\"status\":";
  api::write_string(value.status, out);
  out += ",\"uptime_ms\":";
  fmt::format_to(std::back_inserter(out), "{}", value.uptime_ms);
  out += ",\"generation\":";
  if (value.generation) {
    fmt::format_to(std::back_inserter(out), "{}", *value.generation);
  } else {
    out += "null";
  }
  out += ",\"digest\":";
  if (value.digest) {
    api::write_string(*value.digest, out);
  } else {
    out += "null";
  }
  out += ",\"suspended\":";
  out += value.suspended ? "true" : "false";
  out += '}';
}

auto write_json(AdhocPipelineSeverity const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(DiagnosticNote const& value, std::string& out) -> void {
  out += '{';
  out += "\"kind\":";
  api::write_string(value.kind, out);
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += '}';
}

auto write_json(DiagnosticAnnotation const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"primary\":";
  out += value.primary ? "true" : "false";
  out += field_separator;
  field_separator = ",";
  out += "\"text\":";
  api::write_string(value.text, out);
  out += field_separator;
  field_separator = ",";
  out += "\"begin\":";
  fmt::format_to(std::back_inserter(out), "{}", value.begin);
  out += field_separator;
  field_separator = ",";
  out += "\"end\":";
  fmt::format_to(std::back_inserter(out), "{}", value.end);
  if (value.callsite_index) {
    out += field_separator;
    field_separator = ",";
    out += "\"callsiteIndex\":";
    if (value.callsite_index) {
      fmt::format_to(std::back_inserter(out), "{}", *value.callsite_index);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(Diagnostic const& value, std::string& out) -> void {
  out += '{';
  out += "\"severity\":";
  write_json(value.severity, out);
  out += ",\"message\":";
  api::write_string(value.message, out);
  out += ",\"rendered\":";
  api::write_string(value.rendered, out);
  out += ",\"notes\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.notes) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"annotations\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.annotations) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(SourceFile const& value, std::string& out) -> void {
  out += '{';
  out += "\"id\":";
  fmt::format_to(std::back_inserter(out), "{}", value.id);
  out += ",\"origin\":";
  api::write_string(value.origin, out);
  out += ",\"text\":";
  api::write_string(value.text, out);
  out += '}';
}

auto write_json(ApiCallSite const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"begin\":";
  fmt::format_to(std::back_inserter(out), "{}", value.begin);
  out += field_separator;
  field_separator = ",";
  out += "\"end\":";
  fmt::format_to(std::back_inserter(out), "{}", value.end);
  out += field_separator;
  field_separator = ",";
  out += "\"sourceIndex\":";
  fmt::format_to(std::back_inserter(out), "{}", value.source_index);
  out += field_separator;
  field_separator = ",";
  out += "\"callsiteIndex\":";
  fmt::format_to(std::back_inserter(out), "{}", value.callsite_index);
  if (value.callee_index) {
    out += field_separator;
    field_separator = ",";
    out += "\"calleeIndex\":";
    if (value.callee_index) {
      fmt::format_to(std::back_inserter(out), "{}", *value.callee_index);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(ApiSources const& value, std::string& out) -> void {
  out += '{';
  out += "\"sources\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.sources) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"callSites\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.call_sites) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(IdentifiedPipeline const& value, std::string& out) -> void {
  out += '{';
  out += "\"id\":";
  write_json(value.id, out);
  out += ",\"name\":";
  api::write_string(value.name, out);
  out += ",\"definition\":";
  api::write_string(value.definition, out);
  out += '}';
}

auto write_json(PipelineState const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(PipelineStatus const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"id\":";
  write_json(value.id, out);
  out += field_separator;
  field_separator = ",";
  out += "\"name\":";
  api::write_string(value.name, out);
  out += field_separator;
  field_separator = ",";
  out += "\"definition\":";
  api::write_string(value.definition, out);
  out += field_separator;
  field_separator = ",";
  out += "\"state\":";
  write_json(value.state, out);
  out += field_separator;
  field_separator = ",";
  out += "\"run\":";
  fmt::format_to(std::back_inserter(out), "{}", value.run);
  out += field_separator;
  field_separator = ",";
  out += "\"error\":";
  if (value.error) {
    api::write_string(*value.error, out);
  } else {
    out += "null";
  }
  if (value.source_path) {
    out += field_separator;
    field_separator = ",";
    out += "\"sourcePath\":";
    if (value.source_path) {
      api::write_string(*value.source_path, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(PipelinePath const& value, std::string& out) -> void {
  out += '{';
  out += "\"pipelineId\":";
  write_json(value.pipeline_id, out);
  out += '}';
}

auto write_json(SourceLocation const& value, std::string& out) -> void {
  out += '{';
  out += "\"begin\":";
  fmt::format_to(std::back_inserter(out), "{}", value.begin);
  out += ",\"end\":";
  fmt::format_to(std::back_inserter(out), "{}", value.end);
  out += ",\"sourceIndex\":";
  fmt::format_to(std::back_inserter(out), "{}", value.source_index);
  out += ",\"callsiteIndex\":";
  fmt::format_to(std::back_inserter(out), "{}", value.callsite_index);
  out += '}';
}

auto write_json(InspectionOperator const& value, std::string& out) -> void {
  out += '{';
  out += "\"id\":";
  api::write_string(value.id, out);
  out += ",\"name\":";
  api::write_string(value.name, out);
  out += ",\"source\":";
  if (value.source) {
    write_json(*value.source, out);
  } else {
    out += "null";
  }
  out += '}';
}

auto write_json(ChannelDataType const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(InspectionChannelKind const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(InspectionChannel const& value, std::string& out) -> void {
  out += '{';
  out += "\"from\":";
  if (value.from) {
    fmt::format_to(std::back_inserter(out), "{}", *value.from);
  } else {
    out += "null";
  }
  out += ",\"fromPort\":";
  fmt::format_to(std::back_inserter(out), "{}", value.from_port);
  out += ",\"to\":";
  if (value.to) {
    fmt::format_to(std::back_inserter(out), "{}", *value.to);
  } else {
    out += "null";
  }
  out += ",\"type\":";
  write_json(value.type, out);
  out += ",\"kind\":";
  write_json(value.kind, out);
  out += '}';
}

auto write_json(ApiPipelineGraph const& value, std::string& out) -> void {
  out += '{';
  out += "\"path\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.path) {
      out += separator0;
      separator0 = ",";
      fmt::format_to(std::back_inserter(out), "{}", element0);
    }
    out += ']';
  }
  out += ",\"parent\":";
  if (value.parent) {
    {
      out += '[';
      auto separator0 = "";
      for (auto const& element0 : *value.parent) {
        out += separator0;
        separator0 = ",";
        fmt::format_to(std::back_inserter(out), "{}", element0);
      }
      out += ']';
    }
  } else {
    out += "null";
  }
  out += ",\"parentOperator\":";
  if (value.parent_operator) {
    fmt::format_to(std::back_inserter(out), "{}", *value.parent_operator);
  } else {
    out += "null";
  }
  out += ",\"operators\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.operators) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"channels\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.channels) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(ApiExecutionOutcome const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(ExecutionGraphSnapshot const& value, std::string& out) -> void {
  out += '{';
  out += "\"run\":";
  fmt::format_to(std::back_inserter(out), "{}", value.run);
  out += ",\"processInstanceId\":";
  write_json(value.process_instance_id, out);
  out += ",\"executionId\":";
  if (value.execution_id) {
    api::write_string(*value.execution_id, out);
  } else {
    out += "null";
  }
  out += ",\"graphs\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.graphs) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"end\":";
  if (value.end) {
    write_json(*value.end, out);
  } else {
    out += "null";
  }
  out += ",\"sources\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.sources) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"callSites\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.call_sites) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(ExecutionOperatorMetrics const& value, std::string& out)
  -> void {
  out += '{';
  out += "\"path\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.path) {
      out += separator0;
      separator0 = ",";
      fmt::format_to(std::back_inserter(out), "{}", element0);
    }
    out += ']';
  }
  out += ",\"operatorIndex\":";
  fmt::format_to(std::back_inserter(out), "{}", value.operator_index);
  out += ",\"cpuSeconds\":";
  fmt::format_to(std::back_inserter(out), "{}", value.cpu_seconds);
  out += '}';
}

auto write_json(ExecutionChannelMetrics const& value, std::string& out)
  -> void {
  out += '{';
  out += "\"path\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.path) {
      out += separator0;
      separator0 = ",";
      fmt::format_to(std::back_inserter(out), "{}", element0);
    }
    out += ']';
  }
  out += ",\"channelIndex\":";
  fmt::format_to(std::back_inserter(out), "{}", value.channel_index);
  out += ",\"events\":";
  fmt::format_to(std::back_inserter(out), "{}", value.events);
  out += ",\"bytes\":";
  fmt::format_to(std::back_inserter(out), "{}", value.bytes);
  out += ",\"batches\":";
  fmt::format_to(std::back_inserter(out), "{}", value.batches);
  out += ",\"queuedBytes\":";
  fmt::format_to(std::back_inserter(out), "{}", value.queued_bytes);
  out += ",\"capacityBytes\":";
  fmt::format_to(std::back_inserter(out), "{}", value.capacity_bytes);
  out += '}';
}

auto write_json(ExecutionMetricsSnapshot const& value, std::string& out)
  -> void {
  out += '{';
  out += "\"run\":";
  fmt::format_to(std::back_inserter(out), "{}", value.run);
  out += ",\"processInstanceId\":";
  write_json(value.process_instance_id, out);
  out += ",\"executionId\":";
  if (value.execution_id) {
    api::write_string(*value.execution_id, out);
  } else {
    out += "null";
  }
  out += ",\"end\":";
  if (value.end) {
    write_json(*value.end, out);
  } else {
    out += "null";
  }
  out += ",\"at\":";
  api::write_time(value.at, out);
  out += ",\"durationSeconds\":";
  fmt::format_to(std::back_inserter(out), "{}", value.duration_seconds);
  out += ",\"truncated\":";
  out += value.truncated ? "true" : "false";
  out += ",\"operators\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.operators) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += ",\"channels\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.channels) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

auto write_json(ApiChannelTarget const& value, std::string& out) -> void {
  out += '{';
  out += "\"path\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.path) {
      out += separator0;
      separator0 = ",";
      fmt::format_to(std::back_inserter(out), "{}", element0);
    }
    out += ']';
  }
  out += ",\"channelIndex\":";
  fmt::format_to(std::back_inserter(out), "{}", value.channel_index);
  out += '}';
}

auto write_json(ChannelTapRequest const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"processInstanceId\":";
  write_json(value.process_instance_id, out);
  out += field_separator;
  field_separator = ",";
  out += "\"executionId\":";
  api::write_string(value.execution_id, out);
  out += field_separator;
  field_separator = ",";
  out += "\"channels\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.channels) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  if (value.limit) {
    out += field_separator;
    field_separator = ",";
    out += "\"limit\":";
    if (value.limit) {
      fmt::format_to(std::back_inserter(out), "{}", *value.limit);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(ContextStatus const& value, std::string& out) -> void {
  out += '{';
  out += "\"name\":";
  api::write_string(value.name, out);
  out += ",\"type\":";
  api::write_string(value.type, out);
  out += ",\"details\":";
  api::write_record(value.details, out);
  out += '}';
}

auto write_json(StopPipelineOptions const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  if (value.force) {
    out += field_separator;
    field_separator = ",";
    out += "\"force\":";
    if (value.force) {
      out += *value.force ? "true" : "false";
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(AdhocPipelineId const& value, std::string& out) -> void {
  api::write_string(value.to_string(), out);
}

auto write_json(AdhocPipelineDefinition const& value, std::string& out)
  -> void {
  out += '{';
  auto field_separator = "";
  if (value.include_sources) {
    out += field_separator;
    field_separator = ",";
    out += "\"includeSources\":";
    if (value.include_sources) {
      out += *value.include_sources ? "true" : "false";
    } else {
      out += "null";
    }
  }
  out += field_separator;
  field_separator = ",";
  out += "\"adhocPipelineId\":";
  write_json(value.adhoc_pipeline_id, out);
  out += field_separator;
  field_separator = ",";
  out += "\"definition\":";
  api::write_string(value.definition, out);
  out += '}';
}

auto write_json(DeploymentStartedAdhocPipeline const& value, std::string& out)
  -> void {
  out += '{';
  auto field_separator = "";
  if (value.sources) {
    out += field_separator;
    field_separator = ",";
    out += "\"sources\":";
    if (value.sources) {
      write_json(*value.sources, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(CheckMode const& value, std::string& out) -> void {
  api::write_string(to_string(value), out);
}

auto write_json(NewPipelineCheck const& value, std::string& out) -> void {
  out += '{';
  auto field_separator = "";
  out += field_separator;
  field_separator = ",";
  out += "\"definition\":";
  api::write_string(value.definition, out);
  if (value.mode) {
    out += field_separator;
    field_separator = ",";
    out += "\"mode\":";
    if (value.mode) {
      write_json(*value.mode, out);
    } else {
      out += "null";
    }
  }
  out += '}';
}

auto write_json(PipelineCheck const& value, std::string& out) -> void {
  out += '{';
  out += "\"valid\":";
  out += value.valid ? "true" : "false";
  out += ",\"diagnostics\":";
  {
    out += '[';
    auto separator0 = "";
    for (auto const& element0 : value.diagnostics) {
      out += separator0;
      separator0 = ",";
      write_json(element0, out);
    }
    out += ']';
  }
  out += '}';
}

// ── Account ─────────────────────────────────────────────────────────────────

auto call(Transport& transport, ReadAccount)
  -> Task<Result<Principal, variant<ReadAccountError, CallError>>> {
  auto path = std::string{"/api/account"};
  auto body = std::string{};
  CO_TRY(auto response, (co_await transport.request(HttpRequest{
                           "GET", std::move(path), std::move(body)}))
                          .map_err(as_call_error));
  auto* buffered_body = try_as<std::string>(response.body);
  if (not buffered_body) {
    co_return Err{
      CallError{RequestError{"transport returned a streaming response where a "
                             "buffered body was required"}}};
  }
  auto& response_body = *buffered_body;
  if (response.status != 200) {
    if (response.status == 403) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthorized")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthorized(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 429) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "RateLimited")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_rate_limited(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 500) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "InternalServerError")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_internal_server_error(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 401) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthenticated")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthenticated(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 400) {
      auto tag = api::tag_of(response_body);
      if (tag == "CredentialConflict") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "CredentialConflict")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_credential_conflict(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      if (tag == "Validation") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "Validation")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_validation(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      co_return Err{
        CallError{ResponseError{ResponseError::Reason::decode, response.status,
                                std::move(response_body)}}};
    }
    co_return Err{
      CallError{ResponseError{ResponseError::Reason::decode, response.status,
                              std::move(response_body)}}};
  }
  CO_TRY(
    auto document,
    api::Document::parse(response_body, "readAccount").map_err(as_parse_error));
  CO_TRY(auto value, parse_principal(document.root()).map_err(as_parse_error));
  co_return value;
}

// ── Deployments ─────────────────────────────────────────────────────────────

auto call(Transport& transport, ReadDeployment request)
  -> Task<Result<DeploymentInfo, variant<ReadDeploymentError, CallError>>> {
  auto path = fmt::format("/api/organizations/{}/workspaces/{}/deployments/{}",
                          api::encode_segment(request.path.org),
                          api::encode_segment(request.path.workspace),
                          api::encode_segment(request.path.deployment_id));
  auto body = std::string{};
  CO_TRY(auto response, (co_await transport.request(HttpRequest{
                           "GET", std::move(path), std::move(body)}))
                          .map_err(as_call_error));
  auto* buffered_body = try_as<std::string>(response.body);
  if (not buffered_body) {
    co_return Err{
      CallError{RequestError{"transport returned a streaming response where a "
                             "buffered body was required"}}};
  }
  auto& response_body = *buffered_body;
  if (response.status != 200) {
    if (response.status == 500) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "InternalServerError")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_internal_server_error(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 404) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "NotFound")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_not_found(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 403) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthorized")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthorized(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 429) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "RateLimited")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_rate_limited(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 401) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthenticated")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthenticated(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 400) {
      auto tag = api::tag_of(response_body);
      if (tag == "CredentialConflict") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "CredentialConflict")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_credential_conflict(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      if (tag == "Validation") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "Validation")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_validation(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      co_return Err{
        CallError{ResponseError{ResponseError::Reason::decode, response.status,
                                std::move(response_body)}}};
    }
    co_return Err{
      CallError{ResponseError{ResponseError::Reason::decode, response.status,
                              std::move(response_body)}}};
  }
  CO_TRY(auto document, api::Document::parse(response_body, "readDeployment")
                          .map_err(as_parse_error));
  CO_TRY(auto value,
         parse_deployment_info(document.root()).map_err(as_parse_error));
  co_return value;
}

// ── Telemetry ───────────────────────────────────────────────────────────────

auto call(Transport& transport, PushTelemetry request)
  -> Task<Result<void, variant<PushTelemetryError, CallError>>> {
  auto path = fmt::format("/api/organizations/{}/workspaces/{}/deployments/{}/"
                          "telemetry",
                          api::encode_segment(request.path.org),
                          api::encode_segment(request.path.workspace),
                          api::encode_segment(request.path.deployment_id));
  auto body = std::string{};
  write_json(request.payload, body);
  CO_TRY(auto response, (co_await transport.request(
                           HttpRequest{"POST",
                                       std::move(path),
                                       std::move(body),
                                       {{"content-type", "application/json"}}}))
                          .map_err(as_call_error));
  auto* buffered_body = try_as<std::string>(response.body);
  if (not buffered_body) {
    co_return Err{
      CallError{RequestError{"transport returned a streaming response where a "
                             "buffered body was required"}}};
  }
  auto& response_body = *buffered_body;
  if (response.status != 204) {
    if (response.status == 413) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "TooLarge")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_too_large(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 500) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "InternalServerError")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_internal_server_error(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 404) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "NotFound")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_not_found(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 503) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "ServiceUnavailable")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_service_unavailable(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 403) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthorized")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthorized(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 429) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "RateLimited")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_rate_limited(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 401) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthenticated")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthenticated(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 400) {
      auto tag = api::tag_of(response_body);
      if (tag == "CredentialConflict") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "CredentialConflict")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_credential_conflict(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      if (tag == "Validation") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "Validation")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_validation(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      co_return Err{
        CallError{ResponseError{ResponseError::Reason::decode, response.status,
                                std::move(response_body)}}};
    }
    co_return Err{
      CallError{ResponseError{ResponseError::Reason::decode, response.status,
                              std::move(response_body)}}};
  }
  co_return {};
}

auto call(Transport& transport, ReadTelemetrySettings request) -> Task<
  Result<TelemetrySettings, variant<ReadTelemetrySettingsError, CallError>>> {
  auto path = fmt::format("/api/organizations/{}/workspaces/{}/deployments/{}/"
                          "telemetry/settings",
                          api::encode_segment(request.path.org),
                          api::encode_segment(request.path.workspace),
                          api::encode_segment(request.path.deployment_id));
  auto body = std::string{};
  CO_TRY(auto response, (co_await transport.request(HttpRequest{
                           "GET", std::move(path), std::move(body)}))
                          .map_err(as_call_error));
  auto* buffered_body = try_as<std::string>(response.body);
  if (not buffered_body) {
    co_return Err{
      CallError{RequestError{"transport returned a streaming response where a "
                             "buffered body was required"}}};
  }
  auto& response_body = *buffered_body;
  if (response.status != 200) {
    if (response.status == 500) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "InternalServerError")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_internal_server_error(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 404) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "NotFound")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_not_found(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 403) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthorized")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthorized(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 429) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "RateLimited")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_rate_limited(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 401) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthenticated")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthenticated(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 400) {
      auto tag = api::tag_of(response_body);
      if (tag == "CredentialConflict") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "CredentialConflict")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_credential_conflict(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      if (tag == "Validation") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "Validation")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_validation(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      co_return Err{
        CallError{ResponseError{ResponseError::Reason::decode, response.status,
                                std::move(response_body)}}};
    }
    co_return Err{
      CallError{ResponseError{ResponseError::Reason::decode, response.status,
                              std::move(response_body)}}};
  }
  CO_TRY(auto document,
         api::Document::parse(response_body, "readTelemetrySettings")
           .map_err(as_parse_error));
  CO_TRY(auto value,
         parse_telemetry_settings(document.root()).map_err(as_parse_error));
  co_return value;
}

// ── IngestEndpoints ─────────────────────────────────────────────────────────

auto call(Transport& transport, AttachIngestEndpoint request)
  -> Task<Result<IngestEndpointAttachment,
                 variant<AttachIngestEndpointError, CallError>>> {
  auto path = fmt::format("/api/organizations/{}/workspaces/{}/deployments/{}/"
                          "ingest-endpoints/{}/attach",
                          api::encode_segment(request.path.org),
                          api::encode_segment(request.path.workspace),
                          api::encode_segment(request.path.deployment_id),
                          api::encode_segment(request.path.name.to_string()));
  path += path.contains('?') ? '&' : '?';
  path += "group=";
  path += api::encode_segment(request.query.group.to_string());
  auto body = std::string{};
  CO_TRY(auto response, (co_await transport.request(HttpRequest{
                           "POST", std::move(path), std::move(body)}))
                          .map_err(as_call_error));
  auto* buffered_body = try_as<std::string>(response.body);
  if (not buffered_body) {
    co_return Err{
      CallError{RequestError{"transport returned a streaming response where a "
                             "buffered body was required"}}};
  }
  auto& response_body = *buffered_body;
  if (response.status != 200) {
    if (response.status == 500) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "InternalServerError")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_internal_server_error(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 404) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "NotFound")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_not_found(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 503) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "ServiceUnavailable")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_service_unavailable(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 403) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthorized")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthorized(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 400) {
      auto tag = api::tag_of(response_body);
      if (tag == "IngestUnavailable") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "IngestUnavailableError")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_ingest_unavailable_error(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      if (tag == "Validation") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "Validation")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_validation(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      if (tag == "CredentialConflict") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "CredentialConflict")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_credential_conflict(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      co_return Err{
        CallError{ResponseError{ResponseError::Reason::decode, response.status,
                                std::move(response_body)}}};
    }
    if (response.status == 429) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "RateLimited")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_rate_limited(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 401) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthenticated")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthenticated(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    co_return Err{
      CallError{ResponseError{ResponseError::Reason::decode, response.status,
                              std::move(response_body)}}};
  }
  CO_TRY(auto document,
         api::Document::parse(response_body, "attachIngestEndpoint")
           .map_err(as_parse_error));
  CO_TRY(
    auto value,
    parse_ingest_endpoint_attachment(document.root()).map_err(as_parse_error));
  co_return value;
}

// ── Secrets ─────────────────────────────────────────────────────────────────

auto call(Transport& transport, ResolveSecret request)
  -> Task<Result<ResolvedSecret, variant<ResolveSecretError, CallError>>> {
  auto path = fmt::format("/api/organizations/{}/workspaces/{}/deployments/{}/"
                          "secrets/{}/resolve",
                          api::encode_segment(request.path.org),
                          api::encode_segment(request.path.workspace),
                          api::encode_segment(request.path.deployment_id),
                          api::encode_segment(request.path.name.to_string()));
  auto body = std::string{};
  write_json(request.payload, body);
  CO_TRY(auto response, (co_await transport.request(
                           HttpRequest{"POST",
                                       std::move(path),
                                       std::move(body),
                                       {{"content-type", "application/json"}}}))
                          .map_err(as_call_error));
  auto* buffered_body = try_as<std::string>(response.body);
  if (not buffered_body) {
    co_return Err{
      CallError{RequestError{"transport returned a streaming response where a "
                             "buffered body was required"}}};
  }
  auto& response_body = *buffered_body;
  if (response.status != 200) {
    if (response.status == 500) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "InternalServerError")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_internal_server_error(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 404) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "NotFound")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_not_found(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 403) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthorized")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthorized(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 429) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "RateLimited")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_rate_limited(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 401) {
      CO_TRY(auto failed,
             api::Document::parse(response_body, "Unauthenticated")
               .map_err(as_response_error(response.status, response_body)));
      CO_TRY(auto error,
             parse_unauthenticated(failed.root())
               .map_err(as_response_error(response.status, response_body)));
      co_return Err{std::move(error)};
    }
    if (response.status == 400) {
      auto tag = api::tag_of(response_body);
      if (tag == "CredentialConflict") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "CredentialConflict")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_credential_conflict(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      if (tag == "Validation") {
        CO_TRY(auto document,
               api::Document::parse(response_body, "Validation")
                 .map_err(as_response_error(response.status, response_body)));
        CO_TRY(auto error,
               parse_validation(document.root())
                 .map_err(as_response_error(response.status, response_body)));
        co_return Err{std::move(error)};
      }
      co_return Err{
        CallError{ResponseError{ResponseError::Reason::decode, response.status,
                                std::move(response_body)}}};
    }
    co_return Err{
      CallError{ResponseError{ResponseError::Reason::decode, response.status,
                              std::move(response_body)}}};
  }
  CO_TRY(auto document, api::Document::parse(response_body, "resolveSecret")
                          .map_err(as_parse_error));
  CO_TRY(auto value,
         parse_resolved_secret(document.root()).map_err(as_parse_error));
  co_return value;
}

// ── Deployment ──────────────────────────────────────────────────────────────

auto dispatch(DeploymentApi& handler, HttpRequest request)
  -> Task<HttpResponse> {
  auto parameters = std::vector<std::string>{};
  if (api::match_path("/health", request.path, parameters)) {
    if (request.method == "GET") {
      auto decoded = ReadHealth{};
      co_return api::encode<200>(co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{405,
                           R"({"error":"method not allowed","allow":["GET"]})"};
  }
  if (api::match_path("/configuration/replace", request.path, parameters)) {
    if (request.method == "POST") {
      auto payload = std::move(request.body);
      auto decoded = UpdateConfiguration{std::move(payload)};
      co_return api::encode<204>(co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  if (api::match_path("/pipelines", request.path, parameters)) {
    if (request.method == "POST") {
      auto parsed = api::Document::parse(request.body, "createPipeline");
      if (parsed.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(parsed).unwrap_err());
      }
      auto document = std::move(parsed).unwrap();
      auto payload = parse_identified_pipeline(document.root());
      if (payload.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(payload).unwrap_err());
      }
      auto decoded = CreatePipeline{std::move(payload).unwrap()};
      co_return api::encode<204>(co_await handler.handle(std::move(decoded)));
    }
    if (request.method == "GET") {
      auto decoded = ListPipelines{};
      co_return api::encode<200>(co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST","GET"]})"};
  }
  if (api::match_path("/pipelines/inventory/live", request.path, parameters)) {
    if (request.method == "GET") {
      auto decoded = StreamPipelines{};
      co_return api::encode_stream<200>(
        "text/event-stream", co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{405,
                           R"({"error":"method not allowed","allow":["GET"]})"};
  }
  if (api::match_path("/pipelines/:pipelineId/graph", request.path,
                      parameters)) {
    if (request.method == "GET") {
      auto pipeline_id = PipelineId::make(std::move(parameters[0]));
      if (pipeline_id.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(pipeline_id).unwrap_err());
      }
      auto path = PipelinePath{std::move(pipeline_id).unwrap()};
      auto decoded = StreamPipelineGraph{std::move(path)};
      co_return api::encode_stream<200>(
        "text/event-stream", co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{405,
                           R"({"error":"method not allowed","allow":["GET"]})"};
  }
  if (api::match_path("/pipelines/:pipelineId/metrics/execution/live",
                      request.path, parameters)) {
    if (request.method == "GET") {
      auto pipeline_id = PipelineId::make(std::move(parameters[0]));
      if (pipeline_id.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(pipeline_id).unwrap_err());
      }
      auto path = PipelinePath{std::move(pipeline_id).unwrap()};
      auto decoded = StreamPipelineMetrics{std::move(path)};
      co_return api::encode_stream<200>(
        "text/event-stream", co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{405,
                           R"({"error":"method not allowed","allow":["GET"]})"};
  }
  if (api::match_path("/pipelines/:pipelineId/events", request.path,
                      parameters)) {
    if (request.method == "POST") {
      auto pipeline_id = PipelineId::make(std::move(parameters[0]));
      if (pipeline_id.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(pipeline_id).unwrap_err());
      }
      auto path = PipelinePath{std::move(pipeline_id).unwrap()};
      auto parsed = api::Document::parse(request.body, "streamPipelineEvents");
      if (parsed.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(parsed).unwrap_err());
      }
      auto document = std::move(parsed).unwrap();
      auto payload = parse_channel_tap_request(document.root());
      if (payload.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(payload).unwrap_err());
      }
      auto decoded
        = StreamPipelineEvents{std::move(path), std::move(payload).unwrap()};
      co_return api::encode_stream<200>(
        "text/event-stream", co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  if (api::match_path("/contexts", request.path, parameters)) {
    if (request.method == "GET") {
      auto decoded = InspectContexts{};
      co_return api::encode<200>(co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{405,
                           R"({"error":"method not allowed","allow":["GET"]})"};
  }
  if (api::match_path("/pipelines/:pipelineId/start", request.path,
                      parameters)) {
    if (request.method == "POST") {
      auto pipeline_id = PipelineId::make(std::move(parameters[0]));
      if (pipeline_id.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(pipeline_id).unwrap_err());
      }
      auto path = PipelinePath{std::move(pipeline_id).unwrap()};
      auto decoded = StartPipeline{std::move(path)};
      co_return api::encode<204>(co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  if (api::match_path("/pipelines/:pipelineId/stop", request.path,
                      parameters)) {
    if (request.method == "POST") {
      auto pipeline_id = PipelineId::make(std::move(parameters[0]));
      if (pipeline_id.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(pipeline_id).unwrap_err());
      }
      auto path = PipelinePath{std::move(pipeline_id).unwrap()};
      auto parsed = api::Document::parse(request.body, "stopPipeline");
      if (parsed.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(parsed).unwrap_err());
      }
      auto document = std::move(parsed).unwrap();
      auto payload = parse_stop_pipeline_options(document.root());
      if (payload.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(payload).unwrap_err());
      }
      auto decoded = StopPipeline{std::move(path), std::move(payload).unwrap()};
      co_return api::encode<204>(co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  if (api::match_path("/pipelines/:pipelineId", request.path, parameters)) {
    if (request.method == "DELETE") {
      auto pipeline_id = PipelineId::make(std::move(parameters[0]));
      if (pipeline_id.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(pipeline_id).unwrap_err());
      }
      auto path = PipelinePath{std::move(pipeline_id).unwrap()};
      auto decoded = DeletePipeline{std::move(path)};
      co_await handler.handle(std::move(decoded));
      co_return api::encode<204>();
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["DELETE"]})"};
  }
  if (api::match_path("/adhoc-pipelines", request.path, parameters)) {
    if (request.method == "POST") {
      auto parsed = api::Document::parse(request.body, "startAdhocPipeline");
      if (parsed.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(parsed).unwrap_err());
      }
      auto document = std::move(parsed).unwrap();
      auto payload = parse_adhoc_pipeline_definition(document.root());
      if (payload.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(payload).unwrap_err());
      }
      auto decoded = StartAdhocPipeline{std::move(payload).unwrap()};
      co_return api::encode<200, 204>(
        co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  if (api::match_path("/pipelines.check", request.path, parameters)) {
    if (request.method == "POST") {
      auto parsed = api::Document::parse(request.body, "checkPipeline");
      if (parsed.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(parsed).unwrap_err());
      }
      auto document = std::move(parsed).unwrap();
      auto payload = parse_new_pipeline_check(document.root());
      if (payload.is_err()) {
        co_return api::as_request_failure(api::bad_request)(
          std::move(payload).unwrap_err());
      }
      auto decoded = CheckPipeline{std::move(payload).unwrap()};
      co_return api::encode<200>(co_await handler.handle(std::move(decoded)));
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  if (api::match_path("/suspend", request.path, parameters)) {
    if (request.method == "POST") {
      auto decoded = Suspend{};
      co_await handler.handle(std::move(decoded));
      co_return api::encode<204>();
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  if (api::match_path("/resume", request.path, parameters)) {
    if (request.method == "POST") {
      auto decoded = Resume{};
      co_await handler.handle(std::move(decoded));
      co_return api::encode<204>();
    }
    co_return HttpResponse{
      405, R"({"error":"method not allowed","allow":["POST"]})"};
  }
  co_return HttpResponse{404, R"({"error":"no such route"})"};
}

auto DeploymentApi::endpoint_name(std::string_view method,
                                  std::string_view path) -> std::string_view {
  auto parameters = std::vector<std::string>{};
  if (api::match_path("/health", path, parameters)) {
    if (method == "GET") {
      return "readHealth";
    }
    return {};
  }
  if (api::match_path("/configuration/replace", path, parameters)) {
    if (method == "POST") {
      return "updateConfiguration";
    }
    return {};
  }
  if (api::match_path("/pipelines", path, parameters)) {
    if (method == "POST") {
      return "createPipeline";
    }
    if (method == "GET") {
      return "listPipelines";
    }
    return {};
  }
  if (api::match_path("/pipelines/inventory/live", path, parameters)) {
    if (method == "GET") {
      return "streamPipelines";
    }
    return {};
  }
  if (api::match_path("/pipelines/:pipelineId/graph", path, parameters)) {
    if (method == "GET") {
      return "streamPipelineGraph";
    }
    return {};
  }
  if (api::match_path("/pipelines/:pipelineId/metrics/execution/live", path,
                      parameters)) {
    if (method == "GET") {
      return "streamPipelineMetrics";
    }
    return {};
  }
  if (api::match_path("/pipelines/:pipelineId/events", path, parameters)) {
    if (method == "POST") {
      return "streamPipelineEvents";
    }
    return {};
  }
  if (api::match_path("/contexts", path, parameters)) {
    if (method == "GET") {
      return "inspectContexts";
    }
    return {};
  }
  if (api::match_path("/pipelines/:pipelineId/start", path, parameters)) {
    if (method == "POST") {
      return "startPipeline";
    }
    return {};
  }
  if (api::match_path("/pipelines/:pipelineId/stop", path, parameters)) {
    if (method == "POST") {
      return "stopPipeline";
    }
    return {};
  }
  if (api::match_path("/pipelines/:pipelineId", path, parameters)) {
    if (method == "DELETE") {
      return "deletePipeline";
    }
    return {};
  }
  if (api::match_path("/adhoc-pipelines", path, parameters)) {
    if (method == "POST") {
      return "startAdhocPipeline";
    }
    return {};
  }
  if (api::match_path("/pipelines.check", path, parameters)) {
    if (method == "POST") {
      return "checkPipeline";
    }
    return {};
  }
  if (api::match_path("/suspend", path, parameters)) {
    if (method == "POST") {
      return "suspend";
    }
    return {};
  }
  if (api::match_path("/resume", path, parameters)) {
    if (method == "POST") {
      return "resume";
    }
    return {};
  }
  return {};
}

} // namespace tenzir
