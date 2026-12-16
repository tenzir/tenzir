//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

// Generated from the Effect API definitions in `platform/services/shared/api`.
// Do not edit. Run `bun tools/codegen/main.ts` in the platform checkout.

#pragma once

// Hand-written. The generator knows nothing about how bytes travel, and
// this is all a caller of the API needs.
#include <tenzir/async/task.hpp>
#include <tenzir/controller/transport.hpp>
#include <tenzir/detail/default_formatter.hpp>
#include <tenzir/hash/hash.hpp>
#include <tenzir/nova/type_system.hpp>
#include <tenzir/option.hpp>
#include <tenzir/result.hpp>
#include <tenzir/time.hpp>
#include <tenzir/unit.hpp>
#include <tenzir/variant.hpp>

#include <cstdint>
#include <functional>
#include <simdjson.h>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace tenzir {

// ── Types ───────────────────────────────────────────────────────────────────

class NoPrincipal {
public:
  NoPrincipal() = default;

  friend auto operator==(NoPrincipal const&, NoPrincipal const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, NoPrincipal const&) -> void {
    hash_append(h, std::string_view{"NoPrincipal"});
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::NoPrincipal> {
  auto operator()(tenzir::NoPrincipal const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class UserPrincipal {
public:
  UserPrincipal() = default;

  friend auto operator==(UserPrincipal const&, UserPrincipal const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, UserPrincipal const&) -> void {
    hash_append(h, std::string_view{"UserPrincipal"});
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::UserPrincipal> {
  auto operator()(tenzir::UserPrincipal const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A UUID
/// Values must match
/// `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`.
class DeploymentId {
public:
  static auto make(std::string value) -> Result<DeploymentId, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(DeploymentId const&, DeploymentId const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DeploymentId const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit DeploymentId(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<DeploymentId> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::DeploymentId> {
  auto operator()(tenzir::DeploymentId const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A UUID
/// Values must match
/// `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`.
class WorkspaceId {
public:
  static auto make(std::string value) -> Result<WorkspaceId, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(WorkspaceId const&, WorkspaceId const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, WorkspaceId const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit WorkspaceId(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<WorkspaceId> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::WorkspaceId> {
  auto operator()(tenzir::WorkspaceId const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class DeploymentInfo {
public:
  DeploymentInfo(DeploymentId id, WorkspaceId workspace_id, std::string name,
                 Option<std::string> version, Option<time> last_seen)
    : id{std::move(id)},
      workspace_id{std::move(workspace_id)},
      name{std::move(name)},
      version{std::move(version)},
      last_seen{std::move(last_seen)} {
  }

  DeploymentId id;
  WorkspaceId workspace_id;
  std::string name;
  /// `version`, may be absent, may be null.
  Option<std::string> version;
  /// `lastSeen`, may be absent, may be null.
  Option<time> last_seen;

  friend auto operator==(DeploymentInfo const&, DeploymentInfo const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DeploymentInfo const& value)
    -> void {
    hash_append(h, value.id, value.workspace_id, value.name, value.version,
                value.last_seen);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DeploymentInfo> {
  auto operator()(tenzir::DeploymentInfo const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A UUID
/// Values must match
/// `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`.
class OrganizationId {
public:
  static auto make(std::string value) -> Result<OrganizationId, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(OrganizationId const&, OrganizationId const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, OrganizationId const& value)
    -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit OrganizationId(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<OrganizationId> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::OrganizationId> {
  auto operator()(tenzir::OrganizationId const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class DeploymentPrincipal {
public:
  DeploymentPrincipal(DeploymentInfo deployment, OrganizationId org_id)
    : deployment{std::move(deployment)}, org_id{std::move(org_id)} {
  }

  DeploymentInfo deployment;
  OrganizationId org_id;

  friend auto operator==(DeploymentPrincipal const&, DeploymentPrincipal const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DeploymentPrincipal const& value)
    -> void {
    hash_append(h, value.deployment, value.org_id);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DeploymentPrincipal> {
  auto operator()(tenzir::DeploymentPrincipal const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

using Principal = variant<NoPrincipal, UserPrincipal, DeploymentPrincipal>;

} // namespace tenzir

template <>
struct std::hash<tenzir::Principal> {
  auto operator()(tenzir::Principal const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class DeploymentPath {
public:
  DeploymentPath(std::string org, std::string workspace,
                 std::string deployment_id)
    : org{std::move(org)},
      workspace{std::move(workspace)},
      deployment_id{std::move(deployment_id)} {
  }

  std::string org;
  std::string workspace;
  std::string deployment_id;

  friend auto operator==(DeploymentPath const&, DeploymentPath const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DeploymentPath const& value)
    -> void {
    hash_append(h, value.org, value.workspace, value.deployment_id);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DeploymentPath> {
  auto operator()(tenzir::DeploymentPath const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A UUID
/// Values must match
/// `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`.
class Uuid {
public:
  static auto make(std::string value) -> Result<Uuid, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(Uuid const&, Uuid const&) -> bool = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, Uuid const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit Uuid(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<Uuid> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::Uuid> {
  auto operator()(tenzir::Uuid const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Counts the batches of the process that sends them, per boot. A retry repeats
/// the identical batch and (boot, seq)
class TelemetryCount {
public:
  static auto make(std::int64_t value) -> Result<TelemetryCount, ParseError>;

  auto value() const -> std::int64_t {
    return value_;
  }

  friend auto operator==(TelemetryCount const&, TelemetryCount const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, TelemetryCount const& value)
    -> void {
    hash_append(h, value.value());
  }

private:
  explicit TelemetryCount(std::int64_t value) : value_{std::move(value)} {
  }

  std::int64_t value_;
};

template <>
inline constexpr auto enable_default_formatter<TelemetryCount> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::TelemetryCount> {
  auto operator()(tenzir::TelemetryCount const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// An identifier that may be a path
/// Values must match
/// `^[A-Za-z0-9_-][A-Za-z0-9._-]*(\/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$`.
class PipelineId {
public:
  static auto make(std::string value) -> Result<PipelineId, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(PipelineId const&, PipelineId const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, PipelineId const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit PipelineId(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<PipelineId> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::PipelineId> {
  auto operator()(tenzir::PipelineId const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A key and its value that tell apart what one connector moved, such as the
/// `topic` of a `publish` or the `peer_ip` of an `accept_tcp` connection
class Label {
public:
  Label(std::string key, std::string value)
    : key{std::move(key)}, value{std::move(value)} {
  }

  std::string key;
  std::string value;

  friend auto operator==(Label const&, Label const&) -> bool = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, Label const& value) -> void {
    hash_append(h, value.key, value.value);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::Label> {
  auto operator()(tenzir::Label const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// What the operators of one connector type moved under one label set. Two of
/// the same type and the same label set are summed
class ConnectorMeters {
public:
  ConnectorMeters(std::string connector, std::vector<Label> labels,
                  TelemetryCount transport_bytes_in,
                  TelemetryCount transport_bytes_out,
                  TelemetryCount ingress_bytes, TelemetryCount ingress_events,
                  TelemetryCount egress_bytes, TelemetryCount egress_events,
                  TelemetryCount internal_bytes_in,
                  TelemetryCount internal_events_in,
                  TelemetryCount internal_bytes_out,
                  TelemetryCount internal_events_out)
    : connector{std::move(connector)},
      labels{std::move(labels)},
      transport_bytes_in{std::move(transport_bytes_in)},
      transport_bytes_out{std::move(transport_bytes_out)},
      ingress_bytes{std::move(ingress_bytes)},
      ingress_events{std::move(ingress_events)},
      egress_bytes{std::move(egress_bytes)},
      egress_events{std::move(egress_events)},
      internal_bytes_in{std::move(internal_bytes_in)},
      internal_events_in{std::move(internal_events_in)},
      internal_bytes_out{std::move(internal_bytes_out)},
      internal_events_out{std::move(internal_events_out)} {
  }

  std::string connector;
  std::vector<Label> labels;
  TelemetryCount transport_bytes_in;
  TelemetryCount transport_bytes_out;
  TelemetryCount ingress_bytes;
  TelemetryCount ingress_events;
  TelemetryCount egress_bytes;
  TelemetryCount egress_events;
  TelemetryCount internal_bytes_in;
  TelemetryCount internal_events_in;
  TelemetryCount internal_bytes_out;
  TelemetryCount internal_events_out;

  friend auto operator==(ConnectorMeters const&, ConnectorMeters const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ConnectorMeters const& value)
    -> void {
    hash_append(h, value.connector, value.labels, value.transport_bytes_in,
                value.transport_bytes_out, value.ingress_bytes,
                value.ingress_events, value.egress_bytes, value.egress_events,
                value.internal_bytes_in, value.internal_events_in,
                value.internal_bytes_out, value.internal_events_out);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ConnectorMeters> {
  auto operator()(tenzir::ConnectorMeters const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// CPU time all operators of the run used since its previous sample. Absent
/// when the deployment does not measure it
class TelemetrySeconds {
public:
  static auto make(double value) -> Result<TelemetrySeconds, ParseError>;

  auto value() const -> double {
    return value_;
  }

  friend auto operator==(TelemetrySeconds const&, TelemetrySeconds const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, TelemetrySeconds const& value)
    -> void {
    hash_append(h, value.value());
  }

private:
  explicit TelemetrySeconds(double value) : value_{std::move(value)} {
  }

  double value_;
};

template <>
inline constexpr auto enable_default_formatter<TelemetrySeconds> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::TelemetrySeconds> {
  auto operator()(tenzir::TelemetrySeconds const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// What one run of a pipeline did since its previous sample. A running pipeline
/// takes one every `sampleInterval` of the telemetry settings
class PipelineSample {
public:
  PipelineSample(PipelineId pipeline_id, TelemetryCount run, time window,
                 Option<std::vector<ConnectorMeters>> meters,
                 Option<TelemetrySeconds> cpu_seconds,
                 Option<TelemetrySeconds> interval_seconds,
                 Option<TelemetryCount> queued_bytes,
                 Option<TelemetryCount> activity)
    : pipeline_id{std::move(pipeline_id)},
      run{std::move(run)},
      window{window},
      meters{std::move(meters)},
      cpu_seconds{std::move(cpu_seconds)},
      interval_seconds{std::move(interval_seconds)},
      queued_bytes{std::move(queued_bytes)},
      activity{std::move(activity)} {
  }

  PipelineId pipeline_id;
  TelemetryCount run;
  time window;
  /// `meters`, may be absent.
  Option<std::vector<ConnectorMeters>> meters;
  /// `cpuSeconds`, may be absent.
  Option<TelemetrySeconds> cpu_seconds;
  /// `intervalSeconds`, may be absent.
  Option<TelemetrySeconds> interval_seconds;
  /// `queuedBytes`, may be absent.
  Option<TelemetryCount> queued_bytes;
  /// `activity`, may be absent.
  Option<TelemetryCount> activity;

  friend auto operator==(PipelineSample const&, PipelineSample const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, PipelineSample const& value)
    -> void {
    hash_append(h, value.pipeline_id, value.run, value.window, value.meters,
                value.cpu_seconds, value.interval_seconds, value.queued_bytes,
                value.activity);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::PipelineSample> {
  auto operator()(tenzir::PipelineSample const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// How many the deployment folded into this sample
class TelemetrySmallCount {
public:
  static auto make(std::int64_t value)
    -> Result<TelemetrySmallCount, ParseError>;

  auto value() const -> std::int64_t {
    return value_;
  }

  friend auto operator==(TelemetrySmallCount const&, TelemetrySmallCount const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, TelemetrySmallCount const& value)
    -> void {
    hash_append(h, value.value());
  }

private:
  explicit TelemetrySmallCount(std::int64_t value) : value_{std::move(value)} {
  }

  std::int64_t value_;
};

template <>
inline constexpr auto enable_default_formatter<TelemetrySmallCount> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::TelemetrySmallCount> {
  auto operator()(tenzir::TelemetrySmallCount const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

enum class TelemetrySeverity {
  note,
  warning,
  error,
};

auto to_string(TelemetrySeverity value) -> std::string_view;

class PushTelemetryPayloadDiagnosticsNotes {
public:
  PushTelemetryPayloadDiagnosticsNotes(std::string kind, std::string message)
    : kind{std::move(kind)}, message{std::move(message)} {
  }

  std::string kind;
  std::string message;

  friend auto operator==(PushTelemetryPayloadDiagnosticsNotes const&,
                         PushTelemetryPayloadDiagnosticsNotes const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h,
                          PushTelemetryPayloadDiagnosticsNotes const& value)
    -> void {
    hash_append(h, value.kind, value.message);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::PushTelemetryPayloadDiagnosticsNotes> {
  auto
  operator()(tenzir::PushTelemetryPayloadDiagnosticsNotes const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class PushTelemetryPayloadDiagnosticsAnnotations {
public:
  PushTelemetryPayloadDiagnosticsAnnotations(bool primary, std::string text,
                                             TelemetryCount begin,
                                             TelemetryCount end)
    : primary{primary},
      text{std::move(text)},
      begin{std::move(begin)},
      end{std::move(end)} {
  }

  bool primary;
  std::string text;
  TelemetryCount begin;
  TelemetryCount end;

  friend auto operator==(PushTelemetryPayloadDiagnosticsAnnotations const&,
                         PushTelemetryPayloadDiagnosticsAnnotations const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h,
              PushTelemetryPayloadDiagnosticsAnnotations const& value) -> void {
    hash_append(h, value.primary, value.text, value.begin, value.end);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::PushTelemetryPayloadDiagnosticsAnnotations> {
  auto operator()(
    tenzir::PushTelemetryPayloadDiagnosticsAnnotations const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class Excerpt {
public:
  Excerpt(std::string origin, std::int64_t first_line, std::string text,
          Option<std::int64_t> first_column)
    : origin{std::move(origin)},
      first_line{std::move(first_line)},
      text{std::move(text)},
      first_column{std::move(first_column)} {
  }

  std::string origin;
  std::int64_t first_line;
  std::string text;
  /// `firstColumn`, may be absent.
  Option<std::int64_t> first_column;

  friend auto operator==(Excerpt const&, Excerpt const&) -> bool = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, Excerpt const& value) -> void {
    hash_append(h, value.origin, value.first_line, value.text,
                value.first_column);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::Excerpt> {
  auto operator()(tenzir::Excerpt const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// UTF-8 byte offsets into the excerpt, with an exclusive end.
class SourceSpan {
public:
  SourceSpan(std::int64_t excerpt, std::int64_t begin, std::int64_t end)
    : excerpt{std::move(excerpt)},
      begin{std::move(begin)},
      end{std::move(end)} {
  }

  std::int64_t excerpt;
  std::int64_t begin;
  std::int64_t end;

  friend auto operator==(SourceSpan const&, SourceSpan const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SourceSpan const& value) -> void {
    hash_append(h, value.excerpt, value.begin, value.end);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::SourceSpan> {
  auto operator()(tenzir::SourceSpan const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class SourceAnnotation {
public:
  SourceAnnotation(std::int64_t excerpt, std::int64_t begin, std::int64_t end,
                   bool primary, std::string text)
    : excerpt{std::move(excerpt)},
      begin{std::move(begin)},
      end{std::move(end)},
      primary{primary},
      text{std::move(text)} {
  }

  std::int64_t excerpt;
  std::int64_t begin;
  std::int64_t end;
  bool primary;
  std::string text;

  friend auto operator==(SourceAnnotation const&, SourceAnnotation const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SourceAnnotation const& value)
    -> void {
    hash_append(h, value.excerpt, value.begin, value.end, value.primary,
                value.text);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::SourceAnnotation> {
  auto operator()(tenzir::SourceAnnotation const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A call site, annotations in its source, or both.
class SourceFrame {
public:
  SourceFrame(std::vector<SourceSpan> call,
              std::vector<SourceAnnotation> annotations)
    : call{std::move(call)}, annotations{std::move(annotations)} {
  }

  std::vector<SourceSpan> call;
  std::vector<SourceAnnotation> annotations;

  friend auto operator==(SourceFrame const&, SourceFrame const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SourceFrame const& value) -> void {
    hash_append(h, value.call, value.annotations);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::SourceFrame> {
  auto operator()(tenzir::SourceFrame const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class SourceContext {
public:
  SourceContext(std::vector<Excerpt> excerpts,
                std::vector<std::vector<SourceFrame>> paths)
    : excerpts{std::move(excerpts)}, paths{std::move(paths)} {
  }

  std::vector<Excerpt> excerpts;
  std::vector<std::vector<SourceFrame>> paths;

  friend auto operator==(SourceContext const&, SourceContext const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SourceContext const& value)
    -> void {
    hash_append(h, value.excerpts, value.paths);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::SourceContext> {
  auto operator()(tenzir::SourceContext const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Half-open UTF-8 byte range in the original source.
class RecordedSourceSpan {
public:
  RecordedSourceSpan(std::int64_t source, std::int64_t begin, std::int64_t end)
    : source{std::move(source)}, begin{std::move(begin)}, end{std::move(end)} {
  }

  std::int64_t source;
  std::int64_t begin;
  std::int64_t end;

  friend auto operator==(RecordedSourceSpan const&, RecordedSourceSpan const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, RecordedSourceSpan const& value)
    -> void {
    hash_append(h, value.source, value.begin, value.end);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::RecordedSourceSpan> {
  auto operator()(tenzir::RecordedSourceSpan const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The marked bytes and the label the engine assigned to them.
class RecordedSourceAnnotation {
public:
  RecordedSourceAnnotation(std::int64_t source, std::int64_t begin,
                           std::int64_t end, bool primary, std::string text)
    : source{std::move(source)},
      begin{std::move(begin)},
      end{std::move(end)},
      primary{primary},
      text{std::move(text)} {
  }

  std::int64_t source;
  std::int64_t begin;
  std::int64_t end;
  bool primary;
  std::string text;

  friend auto
  operator==(RecordedSourceAnnotation const&, RecordedSourceAnnotation const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, RecordedSourceAnnotation const& value) -> void {
    hash_append(h, value.source, value.begin, value.end, value.primary,
                value.text);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::RecordedSourceAnnotation> {
  auto operator()(tenzir::RecordedSourceAnnotation const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The original source ranges of a call site and its annotations.
class RecordedSourceFrame {
public:
  RecordedSourceFrame(std::vector<RecordedSourceSpan> call,
                      std::vector<RecordedSourceAnnotation> annotations)
    : call{std::move(call)}, annotations{std::move(annotations)} {
  }

  std::vector<RecordedSourceSpan> call;
  std::vector<RecordedSourceAnnotation> annotations;

  friend auto operator==(RecordedSourceFrame const&, RecordedSourceFrame const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, RecordedSourceFrame const& value)
    -> void {
    hash_append(h, value.call, value.annotations);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::RecordedSourceFrame> {
  auto operator()(tenzir::RecordedSourceFrame const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Call paths ordered outermost first, with ranges in immutable source files.
class RecordedSourceContext {
public:
  RecordedSourceContext(std::string commit, std::vector<std::string> sources,
                        std::vector<std::vector<RecordedSourceFrame>> paths)
    : commit{std::move(commit)},
      sources{std::move(sources)},
      paths{std::move(paths)} {
  }

  std::string commit;
  std::vector<std::string> sources;
  std::vector<std::vector<RecordedSourceFrame>> paths;

  friend auto
  operator==(RecordedSourceContext const&, RecordedSourceContext const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, RecordedSourceContext const& value)
    -> void {
    hash_append(h, value.commit, value.sources, value.paths);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::RecordedSourceContext> {
  auto operator()(tenzir::RecordedSourceContext const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class DiagnosticSample {
public:
  DiagnosticSample(
    PipelineId pipeline_id, TelemetryCount run, time first_seen, time last_seen,
    TelemetrySmallCount occurrences, std::string fingerprint,
    TelemetrySeverity severity, std::string message, std::string rendered,
    std::vector<PushTelemetryPayloadDiagnosticsNotes> notes,
    std::vector<PushTelemetryPayloadDiagnosticsAnnotations> annotations,
    Option<SourceContext> source_context,
    Option<RecordedSourceContext> recorded_source)
    : pipeline_id{std::move(pipeline_id)},
      run{std::move(run)},
      first_seen{first_seen},
      last_seen{last_seen},
      occurrences{std::move(occurrences)},
      fingerprint{std::move(fingerprint)},
      severity{std::move(severity)},
      message{std::move(message)},
      rendered{std::move(rendered)},
      notes{std::move(notes)},
      annotations{std::move(annotations)},
      source_context{std::move(source_context)},
      recorded_source{std::move(recorded_source)} {
  }

  PipelineId pipeline_id;
  TelemetryCount run;
  time first_seen;
  time last_seen;
  TelemetrySmallCount occurrences;
  std::string fingerprint;
  TelemetrySeverity severity;
  std::string message;
  std::string rendered;
  std::vector<PushTelemetryPayloadDiagnosticsNotes> notes;
  std::vector<PushTelemetryPayloadDiagnosticsAnnotations> annotations;
  /// `sourceContext`, may be absent.
  Option<SourceContext> source_context;
  /// `recordedSource`, may be absent.
  Option<RecordedSourceContext> recorded_source;

  friend auto operator==(DiagnosticSample const&, DiagnosticSample const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DiagnosticSample const& value)
    -> void {
    hash_append(h, value.pipeline_id, value.run, value.first_seen,
                value.last_seen, value.occurrences, value.fingerprint,
                value.severity, value.message, value.rendered, value.notes,
                value.annotations, value.source_context, value.recorded_source);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DiagnosticSample> {
  auto operator()(tenzir::DiagnosticSample const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

enum class RunState {
  running,
  finished,
  failed,
  stopped,
};

auto to_string(RunState value) -> std::string_view;

class RunTransition {
public:
  RunTransition(PipelineId pipeline_id, TelemetryCount run, time at,
                RunState state, Option<std::string> error)
    : pipeline_id{std::move(pipeline_id)},
      run{std::move(run)},
      at{at},
      state{std::move(state)},
      error{std::move(error)} {
  }

  PipelineId pipeline_id;
  TelemetryCount run;
  time at;
  RunState state;
  /// `error`, may be null.
  Option<std::string> error;

  friend auto operator==(RunTransition const&, RunTransition const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, RunTransition const& value)
    -> void {
    hash_append(h, value.pipeline_id, value.run, value.at, value.state,
                value.error);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::RunTransition> {
  auto operator()(tenzir::RunTransition const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class DeploymentSample {
public:
  DeploymentSample(time window, TelemetrySeconds cpu_seconds,
                   TelemetryCount memory_bytes, TelemetryCount uptime_ms)
    : window{window},
      cpu_seconds{std::move(cpu_seconds)},
      memory_bytes{std::move(memory_bytes)},
      uptime_ms{std::move(uptime_ms)} {
  }

  time window;
  TelemetrySeconds cpu_seconds;
  TelemetryCount memory_bytes;
  TelemetryCount uptime_ms;

  friend auto operator==(DeploymentSample const&, DeploymentSample const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DeploymentSample const& value)
    -> void {
    hash_append(h, value.window, value.cpu_seconds, value.memory_bytes,
                value.uptime_ms);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DeploymentSample> {
  auto operator()(tenzir::DeploymentSample const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// An HTTP request method, such as `POST`. Deployments report methods outside
/// the standard set as `_OTHER`
class HttpMethod {
public:
  static auto make(std::string value) -> Result<HttpMethod, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(HttpMethod const&, HttpMethod const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, HttpMethod const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit HttpMethod(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<HttpMethod> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::HttpMethod> {
  auto operator()(tenzir::HttpMethod const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The endpoint the request was routed to, or empty when none matched
class EndpointName {
public:
  static auto make(std::string value) -> Result<EndpointName, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(EndpointName const&, EndpointName const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, EndpointName const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit EndpointName(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<EndpointName> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::EndpointName> {
  auto operator()(tenzir::EndpointName const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The `traceparent` header of the request, if it had one of this shape
/// Values must match `^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`.
class Traceparent {
public:
  static auto make(std::string value) -> Result<Traceparent, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(Traceparent const&, Traceparent const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, Traceparent const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit Traceparent(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<Traceparent> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::Traceparent> {
  auto operator()(tenzir::Traceparent const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A request the deployment answered, with its endpoint, outcome, and timing.
/// Never includes bodies, path parameters, or error messages
class ServedRequest {
public:
  ServedRequest(time at, TelemetrySeconds seconds, HttpMethod method,
                EndpointName endpoint, TelemetrySmallCount status,
                TelemetryCount request_bytes, Option<Traceparent> traceparent)
    : at{at},
      seconds{std::move(seconds)},
      method{std::move(method)},
      endpoint{std::move(endpoint)},
      status{std::move(status)},
      request_bytes{std::move(request_bytes)},
      traceparent{std::move(traceparent)} {
  }

  time at;
  TelemetrySeconds seconds;
  HttpMethod method;
  EndpointName endpoint;
  TelemetrySmallCount status;
  TelemetryCount request_bytes;
  /// `traceparent`, may be absent.
  Option<Traceparent> traceparent;

  friend auto operator==(ServedRequest const&, ServedRequest const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ServedRequest const& value)
    -> void {
    hash_append(h, value.at, value.seconds, value.method, value.endpoint,
                value.status, value.request_bytes, value.traceparent);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ServedRequest> {
  auto operator()(tenzir::ServedRequest const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Everything a deployment reports in one `batchInterval`, for all its pipeline
/// runs together. Each running pipeline has about one sample per
/// `sampleInterval` in it. A deployment sends one batch per `batchInterval`,
/// and more only where one would exceed 256 KiB or 10,000 rows of a kind
class Batch {
public:
  Batch(Uuid boot, TelemetryCount seq, TelemetryCount dropped,
        std::vector<PipelineSample> pipelines,
        std::vector<DiagnosticSample> diagnostics,
        std::vector<RunTransition> runs,
        std::vector<DeploymentSample> deployment,
        std::vector<ServedRequest> requests)
    : boot{std::move(boot)},
      seq{std::move(seq)},
      dropped{std::move(dropped)},
      pipelines{std::move(pipelines)},
      diagnostics{std::move(diagnostics)},
      runs{std::move(runs)},
      deployment{std::move(deployment)},
      requests{std::move(requests)} {
  }

  Uuid boot;
  TelemetryCount seq;
  TelemetryCount dropped;
  std::vector<PipelineSample> pipelines;
  std::vector<DiagnosticSample> diagnostics;
  std::vector<RunTransition> runs;
  std::vector<DeploymentSample> deployment;
  std::vector<ServedRequest> requests;

  friend auto operator==(Batch const&, Batch const&) -> bool = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, Batch const& value) -> void {
    hash_append(h, value.boot, value.seq, value.dropped, value.pipelines,
                value.diagnostics, value.runs, value.deployment,
                value.requests);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::Batch> {
  auto operator()(tenzir::Batch const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// How often a deployment samples each pipeline run, at the boundaries of this
/// many seconds since the epoch
class TelemetryInterval {
public:
  static auto make(std::int64_t value) -> Result<TelemetryInterval, ParseError>;

  auto value() const -> std::int64_t {
    return value_;
  }

  friend auto operator==(TelemetryInterval const&, TelemetryInterval const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, TelemetryInterval const& value)
    -> void {
    hash_append(h, value.value());
  }

private:
  explicit TelemetryInterval(std::int64_t value) : value_{std::move(value)} {
  }

  std::int64_t value_;
};

template <>
inline constexpr auto enable_default_formatter<TelemetryInterval> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::TelemetryInterval> {
  auto operator()(tenzir::TelemetryInterval const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// How a deployment reports to the platform. A deployment asks for them
/// whenever it connects to send telemetry, before it sends any
class TelemetrySettings {
public:
  TelemetrySettings(TelemetryInterval sample_interval,
                    TelemetryInterval batch_interval)
    : sample_interval{std::move(sample_interval)},
      batch_interval{std::move(batch_interval)} {
  }

  TelemetryInterval sample_interval;
  TelemetryInterval batch_interval;

  friend auto operator==(TelemetrySettings const&, TelemetrySettings const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, TelemetrySettings const& value)
    -> void {
    hash_append(h, value.sample_interval, value.batch_interval);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::TelemetrySettings> {
  auto operator()(tenzir::TelemetrySettings const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The name pipelines refer to an ingest endpoint by, unique in its
/// organization: lowercase letters, digits, and single dashes Values must match
/// `^[a-z0-9]+(?:-[a-z0-9]+)*$`.
class IngestEndpointName {
public:
  static auto make(std::string value) -> Result<IngestEndpointName, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(IngestEndpointName const&, IngestEndpointName const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, IngestEndpointName const& value)
    -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit IngestEndpointName(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<IngestEndpointName> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::IngestEndpointName> {
  auto operator()(tenzir::IngestEndpointName const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class AttachIngestEndpointPath {
public:
  AttachIngestEndpointPath(std::string org, std::string workspace,
                           std::string deployment_id, IngestEndpointName name)
    : org{std::move(org)},
      workspace{std::move(workspace)},
      deployment_id{std::move(deployment_id)},
      name{std::move(name)} {
  }

  std::string org;
  std::string workspace;
  std::string deployment_id;
  IngestEndpointName name;

  friend auto
  operator==(AttachIngestEndpointPath const&, AttachIngestEndpointPath const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, AttachIngestEndpointPath const& value) -> void {
    hash_append(h, value.org, value.workspace, value.deployment_id, value.name);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::AttachIngestEndpointPath> {
  auto operator()(tenzir::AttachIngestEndpointPath const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The consumer group a pipeline reads an endpoint in: the id of the deployment
/// that runs it, a slash, and the id of the pipeline, so that every pipeline
/// sees every event Values must match
/// `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\/[A-Za-z0-9_-][A-Za-z0-9._-]*(\/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$`.
class IngestEndpointGroupName {
public:
  static auto make(std::string value)
    -> Result<IngestEndpointGroupName, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto
  operator==(IngestEndpointGroupName const&, IngestEndpointGroupName const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, IngestEndpointGroupName const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit IngestEndpointGroupName(std::string value)
    : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<IngestEndpointGroupName> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::IngestEndpointGroupName> {
  auto operator()(tenzir::IngestEndpointGroupName const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class AttachIngestEndpointQuery {
public:
  explicit AttachIngestEndpointQuery(IngestEndpointGroupName group)
    : group{std::move(group)} {
  }

  IngestEndpointGroupName group;

  friend auto
  operator==(AttachIngestEndpointQuery const&, AttachIngestEndpointQuery const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, AttachIngestEndpointQuery const& value)
    -> void {
    hash_append(h, value.group);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::AttachIngestEndpointQuery> {
  auto operator()(tenzir::AttachIngestEndpointQuery const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Where a pipeline reads the events of an endpoint, and the Kafka credentials
/// that may read that topic in the endpoint's consumer groups and nothing else
class IngestEndpointAttachment {
public:
  IngestEndpointAttachment(std::vector<std::string> brokers,
                           std::string security_protocol,
                           std::string sasl_mechanism, std::string topic,
                           std::string group, std::string group_prefix,
                           std::string username, std::string password)
    : brokers{std::move(brokers)},
      security_protocol{std::move(security_protocol)},
      sasl_mechanism{std::move(sasl_mechanism)},
      topic{std::move(topic)},
      group{std::move(group)},
      group_prefix{std::move(group_prefix)},
      username{std::move(username)},
      password{std::move(password)} {
  }

  std::vector<std::string> brokers;
  std::string security_protocol;
  std::string sasl_mechanism;
  std::string topic;
  std::string group;
  std::string group_prefix;
  std::string username;
  std::string password;

  friend auto
  operator==(IngestEndpointAttachment const&, IngestEndpointAttachment const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, IngestEndpointAttachment const& value) -> void {
    hash_append(h, value.brokers, value.security_protocol, value.sasl_mechanism,
                value.topic, value.group, value.group_prefix, value.username,
                value.password);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::IngestEndpointAttachment> {
  auto operator()(tenzir::IngestEndpointAttachment const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// What a pipeline passes to `secret()` to read the value
/// Values must match `^[A-Za-z0-9][A-Za-z0-9_-]*$`.
class SecretName {
public:
  static auto make(std::string value) -> Result<SecretName, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(SecretName const&, SecretName const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SecretName const& value) -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit SecretName(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<SecretName> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::SecretName> {
  auto operator()(tenzir::SecretName const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class DeploymentSecretPath {
public:
  DeploymentSecretPath(std::string org, std::string workspace,
                       std::string deployment_id, SecretName name)
    : org{std::move(org)},
      workspace{std::move(workspace)},
      deployment_id{std::move(deployment_id)},
      name{std::move(name)} {
  }

  std::string org;
  std::string workspace;
  std::string deployment_id;
  SecretName name;

  friend auto
  operator==(DeploymentSecretPath const&, DeploymentSecretPath const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DeploymentSecretPath const& value)
    -> void {
    hash_append(h, value.org, value.workspace, value.deployment_id, value.name);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DeploymentSecretPath> {
  auto operator()(tenzir::DeploymentSecretPath const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class SecretResolution {
public:
  explicit SecretResolution(std::string transport_key)
    : transport_key{std::move(transport_key)} {
  }

  std::string transport_key;

  friend auto operator==(SecretResolution const&, SecretResolution const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SecretResolution const& value)
    -> void {
    hash_append(h, value.transport_key);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::SecretResolution> {
  auto operator()(tenzir::SecretResolution const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class ResolvedSecret {
public:
  explicit ResolvedSecret(std::string value) : value{std::move(value)} {
  }

  std::string value;

  friend auto operator==(ResolvedSecret const&, ResolvedSecret const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ResolvedSecret const& value)
    -> void {
    hash_append(h, value.value);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ResolvedSecret> {
  auto operator()(tenzir::ResolvedSecret const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class Liveness {
public:
  Liveness(std::string status, double uptime_ms,
           Option<std::int64_t> generation, Option<std::string> digest,
           bool suspended)
    : status{std::move(status)},
      uptime_ms{uptime_ms},
      generation{std::move(generation)},
      digest{std::move(digest)},
      suspended{suspended} {
  }

  std::string status;
  double uptime_ms;
  /// `generation`, may be null.
  Option<std::int64_t> generation;
  /// `digest`, may be null.
  Option<std::string> digest;
  bool suspended;

  friend auto operator==(Liveness const&, Liveness const&) -> bool = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, Liveness const& value) -> void {
    hash_append(h, value.status, value.uptime_ms, value.generation,
                value.digest, value.suspended);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::Liveness> {
  auto operator()(tenzir::Liveness const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

enum class AdhocPipelineSeverity {
  note,
  warning,
  error,
};

auto to_string(AdhocPipelineSeverity value) -> std::string_view;

/// What a diagnostic adds below it, such as a hint or a link
class DiagnosticNote {
public:
  DiagnosticNote(std::string kind, std::string message)
    : kind{std::move(kind)}, message{std::move(message)} {
  }

  std::string kind;
  std::string message;

  friend auto operator==(DiagnosticNote const&, DiagnosticNote const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DiagnosticNote const& value)
    -> void {
    hash_append(h, value.kind, value.message);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DiagnosticNote> {
  auto operator()(tenzir::DiagnosticNote const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A span a diagnostic marks, in bytes from the start of its source, and what
/// it says there
class DiagnosticAnnotation {
public:
  DiagnosticAnnotation(bool primary, std::string text, std::int64_t begin,
                       std::int64_t end, Option<std::int64_t> callsite_index)
    : primary{primary},
      text{std::move(text)},
      begin{std::move(begin)},
      end{std::move(end)},
      callsite_index{std::move(callsite_index)} {
  }

  bool primary;
  std::string text;
  std::int64_t begin;
  std::int64_t end;
  /// `callsiteIndex`, may be absent.
  Option<std::int64_t> callsite_index;

  friend auto
  operator==(DiagnosticAnnotation const&, DiagnosticAnnotation const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, DiagnosticAnnotation const& value)
    -> void {
    hash_append(h, value.primary, value.text, value.begin, value.end,
                value.callsite_index);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DiagnosticAnnotation> {
  auto operator()(tenzir::DiagnosticAnnotation const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A warning or error of a pipeline, as it compiled or ran. An ad-hoc pipeline
/// streams each one once, and at most 100 of them; a refused definition lists
/// at most 100 as well
class Diagnostic {
public:
  Diagnostic(AdhocPipelineSeverity severity, std::string message,
             std::string rendered, std::vector<DiagnosticNote> notes,
             std::vector<DiagnosticAnnotation> annotations)
    : severity{std::move(severity)},
      message{std::move(message)},
      rendered{std::move(rendered)},
      notes{std::move(notes)},
      annotations{std::move(annotations)} {
  }

  AdhocPipelineSeverity severity;
  std::string message;
  std::string rendered;
  std::vector<DiagnosticNote> notes;
  std::vector<DiagnosticAnnotation> annotations;

  friend auto operator==(Diagnostic const&, Diagnostic const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, Diagnostic const& value) -> void {
    hash_append(h, value.severity, value.message, value.rendered, value.notes,
                value.annotations);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::Diagnostic> {
  auto operator()(tenzir::Diagnostic const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class SourceFile {
public:
  SourceFile(std::int64_t id, std::string origin, std::string text)
    : id{std::move(id)}, origin{std::move(origin)}, text{std::move(text)} {
  }

  std::int64_t id;
  std::string origin;
  std::string text;

  friend auto operator==(SourceFile const&, SourceFile const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SourceFile const& value) -> void {
    hash_append(h, value.id, value.origin, value.text);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::SourceFile> {
  auto operator()(tenzir::SourceFile const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Where a user-defined operator is called: a span of the caller, which is
/// itself inside the call `callsiteIndex`, or at the top level
class ApiCallSite {
public:
  ApiCallSite(std::int64_t begin, std::int64_t end, std::int64_t source_index,
              std::int64_t callsite_index, Option<std::int64_t> callee_index)
    : begin{std::move(begin)},
      end{std::move(end)},
      source_index{std::move(source_index)},
      callsite_index{std::move(callsite_index)},
      callee_index{std::move(callee_index)} {
  }

  std::int64_t begin;
  std::int64_t end;
  std::int64_t source_index;
  std::int64_t callsite_index;
  /// `calleeIndex`, may be absent.
  Option<std::int64_t> callee_index;

  friend auto operator==(ApiCallSite const&, ApiCallSite const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ApiCallSite const& value) -> void {
    hash_append(h, value.begin, value.end, value.source_index,
                value.callsite_index, value.callee_index);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ApiCallSite> {
  auto operator()(tenzir::ApiCallSite const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The text a compiled pipeline comes from: its own, and the definition of each
/// user-defined operator it calls, with every call between them
class ApiSources {
public:
  ApiSources(std::vector<SourceFile> sources,
             std::vector<ApiCallSite> call_sites)
    : sources{std::move(sources)}, call_sites{std::move(call_sites)} {
  }

  std::vector<SourceFile> sources;
  std::vector<ApiCallSite> call_sites;

  friend auto operator==(ApiSources const&, ApiSources const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ApiSources const& value) -> void {
    hash_append(h, value.sources, value.call_sites);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ApiSources> {
  auto operator()(tenzir::ApiSources const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class IdentifiedPipeline {
public:
  IdentifiedPipeline(PipelineId id, std::string name, std::string definition)
    : id{std::move(id)},
      name{std::move(name)},
      definition{std::move(definition)} {
  }

  PipelineId id;
  std::string name;
  std::string definition;

  friend auto operator==(IdentifiedPipeline const&, IdentifiedPipeline const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, IdentifiedPipeline const& value)
    -> void {
    hash_append(h, value.id, value.name, value.definition);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::IdentifiedPipeline> {
  auto operator()(tenzir::IdentifiedPipeline const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

enum class PipelineState {
  running,
  stopping,
  finished,
  failed,
  stopped,
};

auto to_string(PipelineState value) -> std::string_view;

class PipelineStatus {
public:
  PipelineStatus(PipelineId id, std::string name, std::string definition,
                 PipelineState state, std::int64_t run,
                 Option<std::string> error, Option<std::string> source_path)
    : id{std::move(id)},
      name{std::move(name)},
      definition{std::move(definition)},
      state{std::move(state)},
      run{std::move(run)},
      error{std::move(error)},
      source_path{std::move(source_path)} {
  }

  PipelineId id;
  std::string name;
  std::string definition;
  PipelineState state;
  std::int64_t run;
  /// `error`, may be null.
  Option<std::string> error;
  /// `sourcePath`, may be absent.
  Option<std::string> source_path;

  friend auto operator==(PipelineStatus const&, PipelineStatus const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, PipelineStatus const& value)
    -> void {
    hash_append(h, value.id, value.name, value.definition, value.state,
                value.run, value.error, value.source_path);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::PipelineStatus> {
  auto operator()(tenzir::PipelineStatus const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class PipelinePath {
public:
  explicit PipelinePath(PipelineId pipeline_id)
    : pipeline_id{std::move(pipeline_id)} {
  }

  PipelineId pipeline_id;

  friend auto operator==(PipelinePath const&, PipelinePath const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, PipelinePath const& value) -> void {
    hash_append(h, value.pipeline_id);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::PipelinePath> {
  auto operator()(tenzir::PipelinePath const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class SourceLocation {
public:
  SourceLocation(std::int64_t begin, std::int64_t end,
                 std::int64_t source_index, std::int64_t callsite_index)
    : begin{std::move(begin)},
      end{std::move(end)},
      source_index{std::move(source_index)},
      callsite_index{std::move(callsite_index)} {
  }

  std::int64_t begin;
  std::int64_t end;
  std::int64_t source_index;
  std::int64_t callsite_index;

  friend auto operator==(SourceLocation const&, SourceLocation const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, SourceLocation const& value)
    -> void {
    hash_append(h, value.begin, value.end, value.source_index,
                value.callsite_index);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::SourceLocation> {
  auto operator()(tenzir::SourceLocation const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class InspectionOperator {
public:
  InspectionOperator(std::string id, std::string name,
                     Option<SourceLocation> source)
    : id{std::move(id)}, name{std::move(name)}, source{std::move(source)} {
  }

  std::string id;
  std::string name;
  /// `source`, may be null.
  Option<SourceLocation> source;

  friend auto operator==(InspectionOperator const&, InspectionOperator const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, InspectionOperator const& value)
    -> void {
    hash_append(h, value.id, value.name, value.source);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::InspectionOperator> {
  auto operator()(tenzir::InspectionOperator const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

enum class ChannelDataType {
  events,
  bytes,
  file,
  none,
};

auto to_string(ChannelDataType value) -> std::string_view;

enum class InspectionChannelKind {
  regular,
  fused,
  tiny,
};

auto to_string(InspectionChannelKind value) -> std::string_view;

class InspectionChannel {
public:
  InspectionChannel(Option<std::int64_t> from, std::int64_t from_port,
                    Option<std::int64_t> to, ChannelDataType type,
                    InspectionChannelKind kind)
    : from{std::move(from)},
      from_port{std::move(from_port)},
      to{std::move(to)},
      type{std::move(type)},
      kind{std::move(kind)} {
  }

  /// `from`, may be null.
  Option<std::int64_t> from;
  std::int64_t from_port;
  /// `to`, may be null.
  Option<std::int64_t> to;
  ChannelDataType type;
  InspectionChannelKind kind;

  friend auto operator==(InspectionChannel const&, InspectionChannel const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, InspectionChannel const& value)
    -> void {
    hash_append(h, value.from, value.from_port, value.to, value.type,
                value.kind);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::InspectionChannel> {
  auto operator()(tenzir::InspectionChannel const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// One runtime graph shared by matching nested instances. Channel indices are
/// edge identifiers within its exact path; paths are scoped to an execution
class ApiPipelineGraph {
public:
  ApiPipelineGraph(std::vector<std::int64_t> path,
                   Option<std::vector<std::int64_t>> parent,
                   Option<std::int64_t> parent_operator,
                   std::vector<InspectionOperator> operators,
                   std::vector<InspectionChannel> channels)
    : path{std::move(path)},
      parent{std::move(parent)},
      parent_operator{std::move(parent_operator)},
      operators{std::move(operators)},
      channels{std::move(channels)} {
  }

  std::vector<std::int64_t> path;
  /// `parent`, may be null.
  Option<std::vector<std::int64_t>> parent;
  /// `parentOperator`, may be null.
  Option<std::int64_t> parent_operator;
  std::vector<InspectionOperator> operators;
  std::vector<InspectionChannel> channels;

  friend auto operator==(ApiPipelineGraph const&, ApiPipelineGraph const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ApiPipelineGraph const& value)
    -> void {
    hash_append(h, value.path, value.parent, value.parent_operator,
                value.operators, value.channels);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ApiPipelineGraph> {
  auto operator()(tenzir::ApiPipelineGraph const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

enum class ApiExecutionOutcome {
  completed,
  failed,
  cancelled,
};

auto to_string(ApiExecutionOutcome value) -> std::string_view;

/// A snapshot of the optimized runtime graph. Discovery starts with live plans
/// when inspection attaches and includes later nested plans with bounded
/// retention. Snapshots do not report which nested instances are currently
/// active. Execution is null only when the run ended before the root plan started
class ExecutionGraphSnapshot {
public:
  ExecutionGraphSnapshot(std::int64_t run, Uuid process_instance_id,
                         Option<std::string> execution_id,
                         std::vector<ApiPipelineGraph> graphs,
                         Option<ApiExecutionOutcome> end,
                         std::vector<SourceFile> sources,
                         std::vector<ApiCallSite> call_sites)
    : run{std::move(run)},
      process_instance_id{std::move(process_instance_id)},
      execution_id{std::move(execution_id)},
      graphs{std::move(graphs)},
      end{std::move(end)},
      sources{std::move(sources)},
      call_sites{std::move(call_sites)} {
  }

  std::int64_t run;
  Uuid process_instance_id;
  /// `executionId`, may be null.
  Option<std::string> execution_id;
  std::vector<ApiPipelineGraph> graphs;
  /// `end`, may be null.
  Option<ApiExecutionOutcome> end;
  std::vector<SourceFile> sources;
  std::vector<ApiCallSite> call_sites;

  friend auto
  operator==(ExecutionGraphSnapshot const&, ExecutionGraphSnapshot const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ExecutionGraphSnapshot const& value)
    -> void {
    hash_append(h, value.run, value.process_instance_id, value.execution_id,
                value.graphs, value.end, value.sources, value.call_sites);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ExecutionGraphSnapshot> {
  auto operator()(tenzir::ExecutionGraphSnapshot const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class ExecutionOperatorMetrics {
public:
  ExecutionOperatorMetrics(std::vector<std::int64_t> path,
                           std::int64_t operator_index, double cpu_seconds)
    : path{std::move(path)},
      operator_index{std::move(operator_index)},
      cpu_seconds{cpu_seconds} {
  }

  std::vector<std::int64_t> path;
  std::int64_t operator_index;
  double cpu_seconds;

  friend auto
  operator==(ExecutionOperatorMetrics const&, ExecutionOperatorMetrics const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, ExecutionOperatorMetrics const& value) -> void {
    hash_append(h, value.path, value.operator_index, value.cpu_seconds);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ExecutionOperatorMetrics> {
  auto operator()(tenzir::ExecutionOperatorMetrics const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class ExecutionChannelMetrics {
public:
  ExecutionChannelMetrics(std::vector<std::int64_t> path,
                          std::int64_t channel_index, std::int64_t events,
                          std::int64_t bytes, std::int64_t batches,
                          std::int64_t queued_bytes,
                          std::int64_t capacity_bytes)
    : path{std::move(path)},
      channel_index{std::move(channel_index)},
      events{std::move(events)},
      bytes{std::move(bytes)},
      batches{std::move(batches)},
      queued_bytes{std::move(queued_bytes)},
      capacity_bytes{std::move(capacity_bytes)} {
  }

  std::vector<std::int64_t> path;
  std::int64_t channel_index;
  std::int64_t events;
  std::int64_t bytes;
  std::int64_t batches;
  std::int64_t queued_bytes;
  std::int64_t capacity_bytes;

  friend auto
  operator==(ExecutionChannelMetrics const&, ExecutionChannelMetrics const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, ExecutionChannelMetrics const& value) -> void {
    hash_append(h, value.path, value.channel_index, value.events, value.bytes,
                value.batches, value.queued_bytes, value.capacity_bytes);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ExecutionChannelMetrics> {
  auto operator()(tenzir::ExecutionChannelMetrics const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Live execution metrics without topology. Operators and channels are
/// addressed by graph path and index into the layouts of the execution graph;
/// join them only when run, processInstanceId, and executionId match. Paths of
/// recently finished nested instances may be absent from the graph. Boundary
/// channels, whose from or to is null, report no metrics. Counters cover the
/// measured duration ending at at, not lifetime totals; queuedBytes is the
/// level at at. Matching runtime instances are summed by graph path and index.
/// A zero duration establishes a baseline. No data is persisted or replayed;
/// end marks the final snapshot
class ExecutionMetricsSnapshot {
public:
  ExecutionMetricsSnapshot(std::int64_t run, Uuid process_instance_id,
                           Option<std::string> execution_id,
                           Option<ApiExecutionOutcome> end, time at,
                           double duration_seconds, bool truncated,
                           std::vector<ExecutionOperatorMetrics> operators,
                           std::vector<ExecutionChannelMetrics> channels)
    : run{std::move(run)},
      process_instance_id{std::move(process_instance_id)},
      execution_id{std::move(execution_id)},
      end{std::move(end)},
      at{at},
      duration_seconds{duration_seconds},
      truncated{truncated},
      operators{std::move(operators)},
      channels{std::move(channels)} {
  }

  std::int64_t run;
  Uuid process_instance_id;
  /// `executionId`, may be null.
  Option<std::string> execution_id;
  /// `end`, may be null.
  Option<ApiExecutionOutcome> end;
  time at;
  double duration_seconds;
  bool truncated;
  std::vector<ExecutionOperatorMetrics> operators;
  std::vector<ExecutionChannelMetrics> channels;

  friend auto
  operator==(ExecutionMetricsSnapshot const&, ExecutionMetricsSnapshot const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, ExecutionMetricsSnapshot const& value) -> void {
    hash_append(h, value.run, value.process_instance_id, value.execution_id,
                value.end, value.at, value.duration_seconds, value.truncated,
                value.operators, value.channels);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ExecutionMetricsSnapshot> {
  auto operator()(tenzir::ExecutionMetricsSnapshot const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// One channel of an execution: the exact path of its graph, and its index there
class ApiChannelTarget {
public:
  ApiChannelTarget(std::vector<std::int64_t> path, std::int64_t channel_index)
    : path{std::move(path)}, channel_index{std::move(channel_index)} {
  }

  std::vector<std::int64_t> path;
  std::int64_t channel_index;

  friend auto operator==(ApiChannelTarget const&, ApiChannelTarget const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ApiChannelTarget const& value)
    -> void {
    hash_append(h, value.path, value.channel_index);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ApiChannelTarget> {
  auto operator()(tenzir::ApiChannelTarget const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// An event tap on one or more channels of an execution, in one stream. Ends
/// after at most five minutes without stopping the pipeline
class ChannelTapRequest {
public:
  ChannelTapRequest(Uuid process_instance_id, std::string execution_id,
                    std::vector<ApiChannelTarget> channels,
                    Option<std::int64_t> limit)
    : process_instance_id{std::move(process_instance_id)},
      execution_id{std::move(execution_id)},
      channels{std::move(channels)},
      limit{std::move(limit)} {
  }

  Uuid process_instance_id;
  std::string execution_id;
  std::vector<ApiChannelTarget> channels;
  /// `limit`, may be absent.
  Option<std::int64_t> limit;

  friend auto operator==(ChannelTapRequest const&, ChannelTapRequest const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ChannelTapRequest const& value)
    -> void {
    hash_append(h, value.process_instance_id, value.execution_id,
                value.channels, value.limit);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ChannelTapRequest> {
  auto operator()(tenzir::ChannelTapRequest const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// A context on a deployment. `details` depends on the type, such as the number
/// of entries in a lookup table; no key is guaranteed.
class ContextStatus {
public:
  ContextStatus(std::string name, std::string type, nova::Record details)
    : name{std::move(name)},
      type{std::move(type)},
      details{std::move(details)} {
  }

  std::string name;
  std::string type;
  nova::Record details;

  friend auto operator==(ContextStatus const&, ContextStatus const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, ContextStatus const& value)
    -> void {
    hash_append(h, value.name, value.type, value.details);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::ContextStatus> {
  auto operator()(tenzir::ContextStatus const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class StopPipelineOptions {
public:
  explicit StopPipelineOptions(Option<bool> force) : force{std::move(force)} {
  }

  /// `force`, may be absent.
  Option<bool> force;

  friend auto operator==(StopPipelineOptions const&, StopPipelineOptions const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, StopPipelineOptions const& value)
    -> void {
    hash_append(h, value.force);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::StopPipelineOptions> {
  auto operator()(tenzir::StopPipelineOptions const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// The id the platform gave an ad-hoc pipeline when it started it
/// Values must match
/// `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`.
class AdhocPipelineId {
public:
  static auto make(std::string value) -> Result<AdhocPipelineId, ParseError>;

  auto to_string() const -> std::string_view {
    return value_;
  }

  friend auto operator==(AdhocPipelineId const&, AdhocPipelineId const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, AdhocPipelineId const& value)
    -> void {
    hash_append(h, value.to_string());
  }

private:
  explicit AdhocPipelineId(std::string value) : value_{std::move(value)} {
  }

  std::string value_;
};

template <>
inline constexpr auto enable_default_formatter<AdhocPipelineId> = true;

} // namespace tenzir

template <>
struct std::hash<tenzir::AdhocPipelineId> {
  auto operator()(tenzir::AdhocPipelineId const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class AdhocPipelineDefinition {
public:
  AdhocPipelineDefinition(Option<bool> include_sources,
                          AdhocPipelineId adhoc_pipeline_id,
                          std::string definition)
    : include_sources{std::move(include_sources)},
      adhoc_pipeline_id{std::move(adhoc_pipeline_id)},
      definition{std::move(definition)} {
  }

  /// `includeSources`, may be absent.
  Option<bool> include_sources;
  AdhocPipelineId adhoc_pipeline_id;
  std::string definition;

  friend auto
  operator==(AdhocPipelineDefinition const&, AdhocPipelineDefinition const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, AdhocPipelineDefinition const& value) -> void {
    hash_append(h, value.include_sources, value.adhoc_pipeline_id,
                value.definition);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::AdhocPipelineDefinition> {
  auto operator()(tenzir::AdhocPipelineDefinition const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

class DeploymentStartedAdhocPipeline {
public:
  explicit DeploymentStartedAdhocPipeline(Option<ApiSources> sources)
    : sources{std::move(sources)} {
  }

  /// `sources`, may be absent.
  Option<ApiSources> sources;

  friend auto operator==(DeploymentStartedAdhocPipeline const&,
                         DeploymentStartedAdhocPipeline const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto
  hash_append(HashAlgorithm& h, DeploymentStartedAdhocPipeline const& value)
    -> void {
    hash_append(h, value.sources);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::DeploymentStartedAdhocPipeline> {
  auto operator()(tenzir::DeploymentStartedAdhocPipeline const& value) const
    -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// What the definition is checked as; `pipeline` if left out
enum class CheckMode {
  pipeline,
  adhoc,
};

auto to_string(CheckMode value) -> std::string_view;

/// A pipeline to parse, compile and plan on a deployment
class NewPipelineCheck {
public:
  NewPipelineCheck(std::string definition, Option<CheckMode> mode)
    : definition{std::move(definition)}, mode{std::move(mode)} {
  }

  std::string definition;
  /// `mode`, may be absent.
  Option<CheckMode> mode;

  friend auto operator==(NewPipelineCheck const&, NewPipelineCheck const&)
    -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, NewPipelineCheck const& value)
    -> void {
    hash_append(h, value.definition, value.mode);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::NewPipelineCheck> {
  auto operator()(tenzir::NewPipelineCheck const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

/// Whether a deployment could run a definition, and why not. A valid pipeline
/// can still fail when it runs, for example on a missing secret or an
/// unreachable endpoint
class PipelineCheck {
public:
  PipelineCheck(bool valid, std::vector<Diagnostic> diagnostics)
    : valid{valid}, diagnostics{std::move(diagnostics)} {
  }

  bool valid;
  std::vector<Diagnostic> diagnostics;

  friend auto operator==(PipelineCheck const&, PipelineCheck const&) -> bool
    = default;

  template <class HashAlgorithm>
  friend auto hash_append(HashAlgorithm& h, PipelineCheck const& value)
    -> void {
    hash_append(h, value.valid, value.diagnostics);
  }
};

} // namespace tenzir

template <>
struct std::hash<tenzir::PipelineCheck> {
  auto operator()(tenzir::PipelineCheck const& value) const -> std::size_t {
    return tenzir::hash(value);
  }
};

namespace tenzir {

// ── Failures ────────────────────────────────────────────────────────────────

class Unauthorized {
public:
  explicit Unauthorized(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{403};

  std::string message;
};

class RateLimited {
public:
  RateLimited(std::string message, std::int64_t retry_after_seconds)
    : message{std::move(message)},
      retry_after_seconds{std::move(retry_after_seconds)} {
  }

  static constexpr auto status = std::uint16_t{429};

  std::string message;
  std::int64_t retry_after_seconds;
};

/// InternalServerError
class InternalServerError {
public:
  InternalServerError() = default;

  static constexpr auto status = std::uint16_t{500};
};

class Unauthenticated {
public:
  explicit Unauthenticated(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{401};

  std::string message;
};

class CredentialConflict {
public:
  explicit CredentialConflict(std::string message)
    : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{400};

  std::string message;
};

class Validation {
public:
  explicit Validation(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{400};

  std::string message;
};

/// NotFound
class NotFound {
public:
  NotFound() = default;

  static constexpr auto status = std::uint16_t{404};
};

class TooLarge {
public:
  explicit TooLarge(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{413};

  std::string message;
};

/// ServiceUnavailable
class ServiceUnavailable {
public:
  ServiceUnavailable() = default;

  static constexpr auto status = std::uint16_t{503};
};

/// The deployment cannot read the ingest endpoint because Tenzir does not host
/// it in the endpoint's region.
class IngestUnavailableError {
public:
  IngestUnavailableError(std::string message, std::string region,
                         Option<std::string> cloud)
    : message{std::move(message)},
      region{std::move(region)},
      cloud{std::move(cloud)} {
  }

  static constexpr auto status = std::uint16_t{400};

  std::string message;
  std::string region;
  /// `cloud`, may be absent.
  Option<std::string> cloud;
};

class InvalidConfiguration {
public:
  explicit InvalidConfiguration(std::string message)
    : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{400};

  std::string message;
};

class ConfigurationConflict {
public:
  explicit ConfigurationConflict(std::string message)
    : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{409};

  std::string message;
};

class InvalidPipeline {
public:
  InvalidPipeline(std::string message,
                  Option<std::vector<Diagnostic>> diagnostics,
                  Option<ApiSources> sources)
    : message{std::move(message)},
      diagnostics{std::move(diagnostics)},
      sources{std::move(sources)} {
  }

  static constexpr auto status = std::uint16_t{400};

  std::string message;
  /// `diagnostics`, may be absent.
  Option<std::vector<Diagnostic>> diagnostics;
  /// `sources`, may be absent.
  Option<ApiSources> sources;
};

class PipelineExists {
public:
  explicit PipelineExists(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{409};

  std::string message;
};

class ExecutionUnavailable {
public:
  explicit ExecutionUnavailable(std::string message)
    : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{404};

  std::string message;
};

class ChannelTapRejected {
public:
  explicit ChannelTapRejected(std::string message)
    : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{400};

  std::string message;
};

class PipelineNotFound {
public:
  explicit PipelineNotFound(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{404};

  std::string message;
};

class Busy {
public:
  explicit Busy(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{429};

  std::string message;
};

class Suspended {
public:
  explicit Suspended(std::string message) : message{std::move(message)} {
  }

  static constexpr auto status = std::uint16_t{409};

  std::string message;
};

/// Everything calling adds, whatever the endpoint declares.
///
/// The API describes itself as if it were a direct call. Calling it adds
/// three things no declaration mentions: the transport can fail, the far
/// side can answer something no schema covers, and a body can fail to fit
/// the schema its status chose.
///
/// The three that are not declared anywhere come from `transport.hpp`, which
/// is where the failures no endpoint declares live.
using CallError = variant<ParseError, RequestError, ResponseError>;

// ── Account (deployment → platform) ─────────────────────────────────────────

/// `GET /api/account`
/// Tells you who you are based on the authorization provided
class ReadAccount {
public:
  ReadAccount() = default;
};

using ReadAccountError
  = variant<Unauthorized, RateLimited, InternalServerError, Unauthenticated,
            CredentialConflict, Validation>;

auto call(Transport& transport, ReadAccount)
  -> Task<Result<Principal, variant<ReadAccountError, CallError>>>;

// ── Deployments (deployment → platform) ─────────────────────────────────────

/// `GET /api/organizations/:org/workspaces/:workspace/deployments/:deploymentId`
/// Reads a single deployment by id
class ReadDeployment {
public:
  explicit ReadDeployment(DeploymentPath path) : path{std::move(path)} {
  }

  DeploymentPath path;
};

using ReadDeploymentError
  = variant<InternalServerError, NotFound, Unauthorized, RateLimited,
            Unauthenticated, CredentialConflict, Validation>;

auto call(Transport& transport, ReadDeployment request)
  -> Task<Result<DeploymentInfo, variant<ReadDeploymentError, CallError>>>;

// ── Telemetry (deployment → platform) ───────────────────────────────────────

/// `POST
/// /api/organizations/:org/workspaces/:workspace/deployments/:deploymentId/telemetry`
/// Stores one batch of pipeline metrics, diagnostics and run transitions for
/// the specified deployment, and passes it on to anyone watching live. An error
/// may follow partial table writes. Retry the identical batch promptly with the
/// same boot and seq: each table and rollup retains up to 100,000 block IDs for
/// deduplication. Live publication is best effort and may repeat after a
/// backend restart.
class PushTelemetry {
public:
  PushTelemetry(DeploymentPath path, Batch payload)
    : path{std::move(path)}, payload{std::move(payload)} {
  }

  DeploymentPath path;
  Batch payload;
};

using PushTelemetryError
  = variant<TooLarge, InternalServerError, NotFound, ServiceUnavailable,
            Unauthorized, RateLimited, Unauthenticated, CredentialConflict,
            Validation>;

/// `GET
/// /api/organizations/:org/workspaces/:workspace/deployments/:deploymentId/telemetry/settings`
/// How often the specified deployment samples its pipeline runs and sends
/// telemetry batches. A deployment asks whenever it connects to send telemetry,
/// before it sends any. Requires Deployment.readTelemetrySettings.
class ReadTelemetrySettings {
public:
  explicit ReadTelemetrySettings(DeploymentPath path) : path{std::move(path)} {
  }

  DeploymentPath path;
};

using ReadTelemetrySettingsError
  = variant<InternalServerError, NotFound, Unauthorized, RateLimited,
            Unauthenticated, CredentialConflict, Validation>;

auto call(Transport& transport, PushTelemetry request)
  -> Task<Result<void, variant<PushTelemetryError, CallError>>>;

auto call(Transport& transport, ReadTelemetrySettings request) -> Task<
  Result<TelemetrySettings, variant<ReadTelemetrySettingsError, CallError>>>;

// ── IngestEndpoints (deployment → platform) ─────────────────────────────────

/// `POST
/// /api/organizations/:org/workspaces/:workspace/deployments/:deploymentId/ingest-endpoints/:name/attach`
/// Returns Kafka read credentials for the deployment named in the path to read
/// an eligible ingest endpoint in its organization. Requires
/// IngestEndpointAttachment.attach on the named deployment/endpoint pair. The
/// credentials may read only that topic in the endpoint's consumer groups.
/// Attaching again replaces only the named deployment's password. Each pipeline
/// reads in a `group` of its own, the id of the deployment, a slash, and the id
/// of the pipeline, so that every pipeline sees every event; a group of another
/// deployment returns 400. Returns 400 `IngestUnavailable` if Tenzir does not
/// host the target deployment in the endpoint's region. Missing or unreadable
/// endpoints return 404.
class AttachIngestEndpoint {
public:
  AttachIngestEndpoint(AttachIngestEndpointPath path,
                       AttachIngestEndpointQuery query)
    : path{std::move(path)}, query{std::move(query)} {
  }

  AttachIngestEndpointPath path;
  AttachIngestEndpointQuery query;
};

using AttachIngestEndpointError
  = variant<InternalServerError, NotFound, ServiceUnavailable, Unauthorized,
            IngestUnavailableError, Validation, RateLimited, Unauthenticated,
            CredentialConflict>;

auto call(Transport& transport, AttachIngestEndpoint request)
  -> Task<Result<IngestEndpointAttachment,
                 variant<AttachIngestEndpointError, CallError>>>;

// ── Secrets (deployment → platform) ─────────────────────────────────────────

/// `POST
/// /api/organizations/:org/workspaces/:workspace/deployments/:deploymentId/secrets/:name/resolve`
/// Resolves a secret the deployment can read. The value comes back as base58
/// ECIES to `transportKey`, a secp256k1 public key the deployment made for this
/// request alone
class ResolveSecret {
public:
  ResolveSecret(DeploymentSecretPath path, SecretResolution payload)
    : path{std::move(path)}, payload{std::move(payload)} {
  }

  DeploymentSecretPath path;
  SecretResolution payload;
};

using ResolveSecretError
  = variant<InternalServerError, NotFound, Unauthorized, RateLimited,
            Unauthenticated, CredentialConflict, Validation>;

auto call(Transport& transport, ResolveSecret request)
  -> Task<Result<ResolvedSecret, variant<ResolveSecretError, CallError>>>;

// ── Deployment (platform → deployment) ──────────────────────────────────────

/// `GET /health`
/// Answered as long as the deployment is running, with how long it has been up,
/// whether it is suspended, and the generation and digest of the configuration
/// it has accepted and can read. The platform asks it through the gateway to
/// diagnose a deployment and to compare what it holds with what it should run.
/// Whether a deployment is `reachable` comes from its connection to the gateway,
/// not from this endpoint. Health probes do not restore configuration archives.
class ReadHealth {
public:
  ReadHealth() = default;
};

/// `POST /configuration/replace`
/// Hands the deployment the whole state it should be in, as a tar holding the
/// workspace files, every locked package, and a `manifest.json` with the
/// revision, the environment, the variables, the secrets and the labels. Sent
/// for a new deployment revision; retries must still be safe to apply twice.
/// The deployment makes its pipelines match what `pipelines/` holds: one that
/// is missing is created and started, one whose definition or settings differ
/// is replaced and started again, one that is no longer there is stopped and
/// removed. A revision whose generation is not higher than the one the
/// deployment holds is refused, so a late retry cannot roll it back. Answers
/// with nothing: what the deployment made of it shows up in `listPipelines`,
/// not in a reply the platform would have to interpret.
class UpdateConfiguration {
public:
  explicit UpdateConfiguration(std::string payload)
    : payload{std::move(payload)} {
  }

  std::string payload;
};

using UpdateConfigurationFailure
  = variant<InvalidConfiguration, ConfigurationConflict>;

/// `POST /pipelines`
/// Hands the deployment a pipeline, whole, along with the id it is known under,
/// and starts it: the request needs nothing sent earlier to make sense. The
/// definition has to compile and to be a whole pipeline, with a source and a
/// sink, or it is refused. The id is the platform’s, and a taken id is a 409
/// whatever it holds: the deployment neither overwrites one pipeline with
/// another nor quietly accepts the same one twice, so a retry under the same id
/// has to be read as possibly-already-created. Answers with nothing otherwise,
/// like `updateConfiguration`: what became of it shows up in `listPipelines`.
class CreatePipeline {
public:
  explicit CreatePipeline(IdentifiedPipeline payload)
    : payload{std::move(payload)} {
  }

  IdentifiedPipeline payload;
};

using CreatePipelineFailure = variant<InvalidPipeline, PipelineExists>;

/// `GET /pipelines`
/// Every pipeline the deployment knows, each under the id it runs under, with
/// where its execution actually stands, sorted by id: a pipeline whose run is
/// still draining after a stop is `stopping`, not `stopped`. What
/// `createPipeline` and `updateConfiguration` have persisted and started, read
/// back: the platform can compare this against what it meant to send and see
/// what became of it.
class ListPipelines {
public:
  ListPipelines() = default;
};

/// `GET /pipelines/inventory/live`
/// Streams the complete pipeline inventory immediately and after each durable
/// change. Each snapshot replaces the previous inventory. Reconnect to receive
/// the current inventory.
class StreamPipelines {
public:
  StreamPipelines() = default;
};

/// `GET /pipelines/:pipelineId/graph`
/// Streams typed SSE graph snapshots from one managed execution: initial state,
/// coalesced changes, then a final snapshot with end set and EOF. Disconnecting
/// releases inspection without stopping the pipeline. The stream never follows
/// a replacement execution. A pipeline with no live execution is refused. The
/// request never starts a pipeline.
class StreamPipelineGraph {
public:
  explicit StreamPipelineGraph(PipelinePath path) : path{std::move(path)} {
  }

  PipelinePath path;
};

/// `GET /pipelines/:pipelineId/metrics/execution/live`
/// Streams on-demand operator and channel metrics for one execution, with
/// measured sample durations. Metrics reference the layouts of
/// streamPipelineGraph by graph path and index. Disconnecting releases
/// collection. No persistence or replay; the stream ends with the execution and
/// never starts one.
class StreamPipelineMetrics {
public:
  explicit StreamPipelineMetrics(PipelinePath path) : path{std::move(path)} {
  }

  PipelinePath path;
};

/// `POST /pipelines/:pipelineId/events`
/// Subscribes to up to 256 event channels of an exact execution, in one stream.
/// The response is typed SSE event batches followed by an end message, up to
/// limit events in total (100 by default, 10000 at most) and 64 MiB in all,
/// each batch after the schema it uses. Slow readers may miss batches.
/// Disconnecting detaches the tap without stopping the pipeline. The
/// subscription never follows a replacement execution.
class StreamPipelineEvents {
public:
  StreamPipelineEvents(PipelinePath path, ChannelTapRequest payload)
    : path{std::move(path)}, payload{std::move(payload)} {
  }

  PipelinePath path;
  ChannelTapRequest payload;
};

using StreamPipelineEventsFailure
  = variant<ExecutionUnavailable, ChannelTapRejected>;

/// `GET /contexts`
/// The contexts on the answering deployment instance, sorted by name. A standby
/// instance has none.
class InspectContexts {
public:
  InspectContexts() = default;
};

/// `POST /pipelines/:pipelineId/start`
/// Starts another run of a persisted pipeline. Starting a pipeline that is
/// already running is a no-op, so a retry is safe. The deployment compiles the
/// persisted definition again before it starts the run. While the deployment is
/// suspended, the run starts once it resumes.
class StartPipeline {
public:
  explicit StartPipeline(PipelinePath path) : path{std::move(path)} {
  }

  PipelinePath path;
};

using StartPipelineFailure = variant<InvalidPipeline, PipelineNotFound>;

/// `POST /pipelines/:pipelineId/stop`
/// Gracefully stops a running pipeline and remembers the stopped state, without
/// waiting for its run to drain: until it has, `listPipelines` shows the
/// pipeline as `stopping`. A pipeline that is not running keeps its outcome, so
/// a stop after a failure does not erase the reason. With `force`, the run ends
/// at once instead, including one that is already `stopping`. Safe to retry
/// either way.
class StopPipeline {
public:
  StopPipeline(PipelinePath path, StopPipelineOptions payload)
    : path{std::move(path)}, payload{std::move(payload)} {
  }

  PipelinePath path;
  StopPipelineOptions payload;
};

/// `DELETE /pipelines/:pipelineId`
/// Stops the pipeline if it is running, then removes its persisted definition
/// and outcome. The request is idempotent: deleting an id that is no longer
/// present succeeds.
class DeletePipeline {
public:
  explicit DeletePipeline(PipelinePath path) : path{std::move(path)} {
  }

  PipelinePath path;
};

/// `POST /adhoc-pipelines`
/// Runs a pipeline once, for somebody to look at its events. Unlike
/// `createPipeline`, nothing is persisted and nothing shows up in
/// `listPipelines`: the ad-hoc pipeline lives in the process that answers this,
/// and ends with it. The definition has to compile, begin with a source, and
/// produce events, which is the opposite of what a persisted pipeline has to
/// do; one that ends in a sink or in bytes is refused. Answers as soon as the
/// ad-hoc pipeline has started. When includeSources is true, the response
/// includes the sources it compiled from. The deployment then opens a request
/// of its own to the platform, `POST
/// /organizations/:org/workspaces/:workspace/deployments/:deploymentId/adhoc-pipelines/:adhocPipelineId/events`,
/// and streams the events in its body for as long as the ad-hoc pipeline lasts.
/// A start of an ad-hoc pipeline that is already live is a no-op, so a retry is
/// safe. Refused while the deployment is suspended.
class StartAdhocPipeline {
public:
  explicit StartAdhocPipeline(AdhocPipelineDefinition payload)
    : payload{std::move(payload)} {
  }

  AdhocPipelineDefinition payload;
};

using StartAdhocPipelineFailure = variant<InvalidPipeline, Busy, Suspended>;

/// `POST /pipelines.check`
/// Parses, compiles and plans a definition the way the deployment would before
/// running it, against its own packages and plugins, and runs nothing. A
/// definition that does not compile is not an error: it answers with `valid`
/// false and the diagnostics that say why. Changes nothing, so a retry is safe.
/// Answered while suspended, too.
class CheckPipeline {
public:
  explicit CheckPipeline(NewPipelineCheck payload)
    : payload{std::move(payload)} {
  }

  NewPipelineCheck payload;
};

/// `POST /suspend`
/// Suspends the deployment: it runs nothing until it is resumed, not after a
/// restart or another instance taking over either. Its pipelines keep the
/// states they have, and a configuration, a start or a stop changes them as
/// ever; what is running then runs again once it resumes. Ad-hoc pipelines end.
/// Answers once the suspension is durable; runs may still be draining.
/// Suspending a suspended deployment is a no-op, so a retry is safe.
class Suspend {
public:
  Suspend() = default;
};

/// `POST /resume`
/// Resumes the deployment: it runs its pipelines that are running again, as
/// after a restart. Resuming a deployment that is not suspended is a no-op, so
/// a retry is safe.
class Resume {
public:
  Resume() = default;
};

/// What the platform asks of a running deployment
class DeploymentApi {
public:
  virtual ~DeploymentApi() = default;

  virtual auto handle(ReadHealth) -> Task<Liveness> = 0;

  virtual auto handle(UpdateConfiguration request)
    -> Task<Result<void, UpdateConfigurationFailure>>
    = 0;

  virtual auto handle(CreatePipeline request)
    -> Task<Result<void, CreatePipelineFailure>>
    = 0;

  virtual auto handle(ListPipelines) -> Task<std::vector<PipelineStatus>> = 0;

  virtual auto handle(StreamPipelines) -> Task<HttpBodyStream> = 0;

  virtual auto handle(StreamPipelineGraph request)
    -> Task<Result<HttpBodyStream, ExecutionUnavailable>>
    = 0;

  virtual auto handle(StreamPipelineMetrics request)
    -> Task<Result<HttpBodyStream, ExecutionUnavailable>>
    = 0;

  virtual auto handle(StreamPipelineEvents request)
    -> Task<Result<HttpBodyStream, StreamPipelineEventsFailure>>
    = 0;

  virtual auto handle(InspectContexts) -> Task<std::vector<ContextStatus>> = 0;

  virtual auto handle(StartPipeline request)
    -> Task<Result<void, StartPipelineFailure>>
    = 0;

  virtual auto handle(StopPipeline request)
    -> Task<Result<void, PipelineNotFound>>
    = 0;

  virtual auto handle(DeletePipeline request) -> Task<void> = 0;

  virtual auto handle(StartAdhocPipeline request) -> Task<
    Result<Option<DeploymentStartedAdhocPipeline>, StartAdhocPipelineFailure>>
    = 0;

  virtual auto handle(CheckPipeline request) -> Task<PipelineCheck> = 0;

  virtual auto handle(Suspend) -> Task<void> = 0;

  virtual auto handle(Resume) -> Task<void> = 0;

  /// Returns the name of the endpoint that `dispatch` routes `method` and
  /// `path` to, or an empty string if no endpoint matches.
  static auto endpoint_name(std::string_view method, std::string_view path)
    -> std::string_view;
};

auto dispatch(DeploymentApi& handler, HttpRequest request)
  -> Task<HttpResponse>;

// ── Codecs ──────────────────────────────────────────────────────────────────

/// Decodes a JSON value into the type, or returns why it is not one. Only
/// code that embeds API types in JSON of its own needs these; callers and
/// servers of the API do not.
///
/// The element points into the caller's parsed document, which must
/// outlive the call. The result owns its data.
auto parse_no_principal(simdjson::dom::element value)
  -> Result<NoPrincipal, ParseError>;
auto parse_user_principal(simdjson::dom::element value)
  -> Result<UserPrincipal, ParseError>;
auto parse_deployment_id(simdjson::dom::element value)
  -> Result<DeploymentId, ParseError>;
auto parse_workspace_id(simdjson::dom::element value)
  -> Result<WorkspaceId, ParseError>;
auto parse_deployment_info(simdjson::dom::element value)
  -> Result<DeploymentInfo, ParseError>;
auto parse_organization_id(simdjson::dom::element value)
  -> Result<OrganizationId, ParseError>;
auto parse_deployment_principal(simdjson::dom::element value)
  -> Result<DeploymentPrincipal, ParseError>;
auto parse_principal(simdjson::dom::element value)
  -> Result<Principal, ParseError>;
auto parse_deployment_path(simdjson::dom::element value)
  -> Result<DeploymentPath, ParseError>;
auto parse_uuid(simdjson::dom::element value) -> Result<Uuid, ParseError>;
auto parse_telemetry_count(simdjson::dom::element value)
  -> Result<TelemetryCount, ParseError>;
auto parse_pipeline_id(simdjson::dom::element value)
  -> Result<PipelineId, ParseError>;
auto parse_label(simdjson::dom::element value) -> Result<Label, ParseError>;
auto parse_connector_meters(simdjson::dom::element value)
  -> Result<ConnectorMeters, ParseError>;
auto parse_telemetry_seconds(simdjson::dom::element value)
  -> Result<TelemetrySeconds, ParseError>;
auto parse_pipeline_sample(simdjson::dom::element value)
  -> Result<PipelineSample, ParseError>;
auto parse_telemetry_small_count(simdjson::dom::element value)
  -> Result<TelemetrySmallCount, ParseError>;
auto parse_telemetry_severity(simdjson::dom::element value)
  -> Result<TelemetrySeverity, ParseError>;
auto parse_push_telemetry_payload_diagnostics_notes(simdjson::dom::element value)
  -> Result<PushTelemetryPayloadDiagnosticsNotes, ParseError>;
auto parse_push_telemetry_payload_diagnostics_annotations(
  simdjson::dom::element value)
  -> Result<PushTelemetryPayloadDiagnosticsAnnotations, ParseError>;
auto parse_excerpt(simdjson::dom::element value) -> Result<Excerpt, ParseError>;
auto parse_source_span(simdjson::dom::element value)
  -> Result<SourceSpan, ParseError>;
auto parse_source_annotation(simdjson::dom::element value)
  -> Result<SourceAnnotation, ParseError>;
auto parse_source_frame(simdjson::dom::element value)
  -> Result<SourceFrame, ParseError>;
auto parse_source_context(simdjson::dom::element value)
  -> Result<SourceContext, ParseError>;
auto parse_recorded_source_span(simdjson::dom::element value)
  -> Result<RecordedSourceSpan, ParseError>;
auto parse_recorded_source_annotation(simdjson::dom::element value)
  -> Result<RecordedSourceAnnotation, ParseError>;
auto parse_recorded_source_frame(simdjson::dom::element value)
  -> Result<RecordedSourceFrame, ParseError>;
auto parse_recorded_source_context(simdjson::dom::element value)
  -> Result<RecordedSourceContext, ParseError>;
auto parse_diagnostic_sample(simdjson::dom::element value)
  -> Result<DiagnosticSample, ParseError>;
auto parse_run_state(simdjson::dom::element value)
  -> Result<RunState, ParseError>;
auto parse_run_transition(simdjson::dom::element value)
  -> Result<RunTransition, ParseError>;
auto parse_deployment_sample(simdjson::dom::element value)
  -> Result<DeploymentSample, ParseError>;
auto parse_http_method(simdjson::dom::element value)
  -> Result<HttpMethod, ParseError>;
auto parse_endpoint_name(simdjson::dom::element value)
  -> Result<EndpointName, ParseError>;
auto parse_traceparent(simdjson::dom::element value)
  -> Result<Traceparent, ParseError>;
auto parse_served_request(simdjson::dom::element value)
  -> Result<ServedRequest, ParseError>;
auto parse_batch(simdjson::dom::element value) -> Result<Batch, ParseError>;
auto parse_telemetry_interval(simdjson::dom::element value)
  -> Result<TelemetryInterval, ParseError>;
auto parse_telemetry_settings(simdjson::dom::element value)
  -> Result<TelemetrySettings, ParseError>;
auto parse_ingest_endpoint_name(simdjson::dom::element value)
  -> Result<IngestEndpointName, ParseError>;
auto parse_attach_ingest_endpoint_path(simdjson::dom::element value)
  -> Result<AttachIngestEndpointPath, ParseError>;
auto parse_ingest_endpoint_group_name(simdjson::dom::element value)
  -> Result<IngestEndpointGroupName, ParseError>;
auto parse_attach_ingest_endpoint_query(simdjson::dom::element value)
  -> Result<AttachIngestEndpointQuery, ParseError>;
auto parse_ingest_endpoint_attachment(simdjson::dom::element value)
  -> Result<IngestEndpointAttachment, ParseError>;
auto parse_secret_name(simdjson::dom::element value)
  -> Result<SecretName, ParseError>;
auto parse_deployment_secret_path(simdjson::dom::element value)
  -> Result<DeploymentSecretPath, ParseError>;
auto parse_secret_resolution(simdjson::dom::element value)
  -> Result<SecretResolution, ParseError>;
auto parse_resolved_secret(simdjson::dom::element value)
  -> Result<ResolvedSecret, ParseError>;
auto parse_liveness(simdjson::dom::element value)
  -> Result<Liveness, ParseError>;
auto parse_adhoc_pipeline_severity(simdjson::dom::element value)
  -> Result<AdhocPipelineSeverity, ParseError>;
auto parse_diagnostic_note(simdjson::dom::element value)
  -> Result<DiagnosticNote, ParseError>;
auto parse_diagnostic_annotation(simdjson::dom::element value)
  -> Result<DiagnosticAnnotation, ParseError>;
auto parse_diagnostic(simdjson::dom::element value)
  -> Result<Diagnostic, ParseError>;
auto parse_source_file(simdjson::dom::element value)
  -> Result<SourceFile, ParseError>;
auto parse_api_call_site(simdjson::dom::element value)
  -> Result<ApiCallSite, ParseError>;
auto parse_api_sources(simdjson::dom::element value)
  -> Result<ApiSources, ParseError>;
auto parse_identified_pipeline(simdjson::dom::element value)
  -> Result<IdentifiedPipeline, ParseError>;
auto parse_pipeline_state(simdjson::dom::element value)
  -> Result<PipelineState, ParseError>;
auto parse_pipeline_status(simdjson::dom::element value)
  -> Result<PipelineStatus, ParseError>;
auto parse_pipeline_path(simdjson::dom::element value)
  -> Result<PipelinePath, ParseError>;
auto parse_source_location(simdjson::dom::element value)
  -> Result<SourceLocation, ParseError>;
auto parse_inspection_operator(simdjson::dom::element value)
  -> Result<InspectionOperator, ParseError>;
auto parse_channel_data_type(simdjson::dom::element value)
  -> Result<ChannelDataType, ParseError>;
auto parse_inspection_channel_kind(simdjson::dom::element value)
  -> Result<InspectionChannelKind, ParseError>;
auto parse_inspection_channel(simdjson::dom::element value)
  -> Result<InspectionChannel, ParseError>;
auto parse_api_pipeline_graph(simdjson::dom::element value)
  -> Result<ApiPipelineGraph, ParseError>;
auto parse_api_execution_outcome(simdjson::dom::element value)
  -> Result<ApiExecutionOutcome, ParseError>;
auto parse_execution_graph_snapshot(simdjson::dom::element value)
  -> Result<ExecutionGraphSnapshot, ParseError>;
auto parse_execution_operator_metrics(simdjson::dom::element value)
  -> Result<ExecutionOperatorMetrics, ParseError>;
auto parse_execution_channel_metrics(simdjson::dom::element value)
  -> Result<ExecutionChannelMetrics, ParseError>;
auto parse_execution_metrics_snapshot(simdjson::dom::element value)
  -> Result<ExecutionMetricsSnapshot, ParseError>;
auto parse_api_channel_target(simdjson::dom::element value)
  -> Result<ApiChannelTarget, ParseError>;
auto parse_channel_tap_request(simdjson::dom::element value)
  -> Result<ChannelTapRequest, ParseError>;
auto parse_context_status(simdjson::dom::element value)
  -> Result<ContextStatus, ParseError>;
auto parse_stop_pipeline_options(simdjson::dom::element value)
  -> Result<StopPipelineOptions, ParseError>;
auto parse_adhoc_pipeline_id(simdjson::dom::element value)
  -> Result<AdhocPipelineId, ParseError>;
auto parse_adhoc_pipeline_definition(simdjson::dom::element value)
  -> Result<AdhocPipelineDefinition, ParseError>;
auto parse_deployment_started_adhoc_pipeline(simdjson::dom::element value)
  -> Result<DeploymentStartedAdhocPipeline, ParseError>;
auto parse_check_mode(simdjson::dom::element value)
  -> Result<CheckMode, ParseError>;
auto parse_new_pipeline_check(simdjson::dom::element value)
  -> Result<NewPipelineCheck, ParseError>;
auto parse_pipeline_check(simdjson::dom::element value)
  -> Result<PipelineCheck, ParseError>;

/// Appends the type as JSON, in the bytes the API puts on the wire, so a
/// copy stored elsewhere decodes with the same function.
auto write_json(NoPrincipal const& value, std::string& out) -> void;
auto write_json(UserPrincipal const& value, std::string& out) -> void;
auto write_json(DeploymentId const& value, std::string& out) -> void;
auto write_json(WorkspaceId const& value, std::string& out) -> void;
auto write_json(DeploymentInfo const& value, std::string& out) -> void;
auto write_json(OrganizationId const& value, std::string& out) -> void;
auto write_json(DeploymentPrincipal const& value, std::string& out) -> void;
auto write_json(Principal const& value, std::string& out) -> void;
auto write_json(DeploymentPath const& value, std::string& out) -> void;
auto write_json(Uuid const& value, std::string& out) -> void;
auto write_json(TelemetryCount const& value, std::string& out) -> void;
auto write_json(PipelineId const& value, std::string& out) -> void;
auto write_json(Label const& value, std::string& out) -> void;
auto write_json(ConnectorMeters const& value, std::string& out) -> void;
auto write_json(TelemetrySeconds const& value, std::string& out) -> void;
auto write_json(PipelineSample const& value, std::string& out) -> void;
auto write_json(TelemetrySmallCount const& value, std::string& out) -> void;
auto write_json(TelemetrySeverity const& value, std::string& out) -> void;
auto write_json(PushTelemetryPayloadDiagnosticsNotes const& value,
                std::string& out) -> void;
auto write_json(PushTelemetryPayloadDiagnosticsAnnotations const& value,
                std::string& out) -> void;
auto write_json(Excerpt const& value, std::string& out) -> void;
auto write_json(SourceSpan const& value, std::string& out) -> void;
auto write_json(SourceAnnotation const& value, std::string& out) -> void;
auto write_json(SourceFrame const& value, std::string& out) -> void;
auto write_json(SourceContext const& value, std::string& out) -> void;
auto write_json(RecordedSourceSpan const& value, std::string& out) -> void;
auto write_json(RecordedSourceAnnotation const& value, std::string& out)
  -> void;
auto write_json(RecordedSourceFrame const& value, std::string& out) -> void;
auto write_json(RecordedSourceContext const& value, std::string& out) -> void;
auto write_json(DiagnosticSample const& value, std::string& out) -> void;
auto write_json(RunState const& value, std::string& out) -> void;
auto write_json(RunTransition const& value, std::string& out) -> void;
auto write_json(DeploymentSample const& value, std::string& out) -> void;
auto write_json(HttpMethod const& value, std::string& out) -> void;
auto write_json(EndpointName const& value, std::string& out) -> void;
auto write_json(Traceparent const& value, std::string& out) -> void;
auto write_json(ServedRequest const& value, std::string& out) -> void;
auto write_json(Batch const& value, std::string& out) -> void;
auto write_json(TelemetryInterval const& value, std::string& out) -> void;
auto write_json(TelemetrySettings const& value, std::string& out) -> void;
auto write_json(IngestEndpointName const& value, std::string& out) -> void;
auto write_json(AttachIngestEndpointPath const& value, std::string& out)
  -> void;
auto write_json(IngestEndpointGroupName const& value, std::string& out) -> void;
auto write_json(AttachIngestEndpointQuery const& value, std::string& out)
  -> void;
auto write_json(IngestEndpointAttachment const& value, std::string& out)
  -> void;
auto write_json(SecretName const& value, std::string& out) -> void;
auto write_json(DeploymentSecretPath const& value, std::string& out) -> void;
auto write_json(SecretResolution const& value, std::string& out) -> void;
auto write_json(ResolvedSecret const& value, std::string& out) -> void;
auto write_json(Liveness const& value, std::string& out) -> void;
auto write_json(AdhocPipelineSeverity const& value, std::string& out) -> void;
auto write_json(DiagnosticNote const& value, std::string& out) -> void;
auto write_json(DiagnosticAnnotation const& value, std::string& out) -> void;
auto write_json(Diagnostic const& value, std::string& out) -> void;
auto write_json(SourceFile const& value, std::string& out) -> void;
auto write_json(ApiCallSite const& value, std::string& out) -> void;
auto write_json(ApiSources const& value, std::string& out) -> void;
auto write_json(IdentifiedPipeline const& value, std::string& out) -> void;
auto write_json(PipelineState const& value, std::string& out) -> void;
auto write_json(PipelineStatus const& value, std::string& out) -> void;
auto write_json(PipelinePath const& value, std::string& out) -> void;
auto write_json(SourceLocation const& value, std::string& out) -> void;
auto write_json(InspectionOperator const& value, std::string& out) -> void;
auto write_json(ChannelDataType const& value, std::string& out) -> void;
auto write_json(InspectionChannelKind const& value, std::string& out) -> void;
auto write_json(InspectionChannel const& value, std::string& out) -> void;
auto write_json(ApiPipelineGraph const& value, std::string& out) -> void;
auto write_json(ApiExecutionOutcome const& value, std::string& out) -> void;
auto write_json(ExecutionGraphSnapshot const& value, std::string& out) -> void;
auto write_json(ExecutionOperatorMetrics const& value, std::string& out)
  -> void;
auto write_json(ExecutionChannelMetrics const& value, std::string& out) -> void;
auto write_json(ExecutionMetricsSnapshot const& value, std::string& out)
  -> void;
auto write_json(ApiChannelTarget const& value, std::string& out) -> void;
auto write_json(ChannelTapRequest const& value, std::string& out) -> void;
auto write_json(ContextStatus const& value, std::string& out) -> void;
auto write_json(StopPipelineOptions const& value, std::string& out) -> void;
auto write_json(AdhocPipelineId const& value, std::string& out) -> void;
auto write_json(AdhocPipelineDefinition const& value, std::string& out) -> void;
auto write_json(DeploymentStartedAdhocPipeline const& value, std::string& out)
  -> void;
auto write_json(CheckMode const& value, std::string& out) -> void;
auto write_json(NewPipelineCheck const& value, std::string& out) -> void;
auto write_json(PipelineCheck const& value, std::string& out) -> void;

} // namespace tenzir
