//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/error.hpp"

#include "tenzir/detail/assert.hpp"
#include "tenzir/storage/detail/error.hpp"

#include <fmt/format.h>
#include <re2/re2.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <string>

namespace tenzir::storage {

auto to_string(Op op) -> std::string_view {
  switch (op) {
    case Op::open:
      return "open";
    case Op::head:
      return "head";
    case Op::get:
      return "get";
    case Op::open_read:
      return "open_read";
    case Op::read:
      return "read";
    case Op::put:
      return "put";
    case Op::open_write:
      return "open_write";
    case Op::write:
      return "write";
    case Op::commit:
      return "commit";
    case Op::abort:
      return "abort";
    case Op::list:
      return "list";
    case Op::remove:
      return "remove";
    case Op::remove_many:
      return "remove_many";
    case Op::copy:
      return "copy";
  }
  TENZIR_UNREACHABLE();
}

auto is_mutating(Op op) -> bool {
  switch (op) {
    case Op::open:
    case Op::head:
    case Op::get:
    case Op::open_read:
    case Op::read:
    case Op::list:
      return false;
    case Op::put:
    case Op::open_write:
    case Op::write:
    case Op::commit:
    case Op::abort:
    case Op::remove:
    case Op::remove_many:
    case Op::copy:
      return true;
  }
  TENZIR_UNREACHABLE();
}

auto to_string(ErrorKind kind) -> std::string_view {
  switch (kind) {
    case ErrorKind::not_found:
      return "not_found";
    case ErrorKind::not_modified:
      return "not_modified";
    case ErrorKind::bucket_not_found:
      return "bucket_not_found";
    case ErrorKind::already_exists:
      return "already_exists";
    case ErrorKind::precondition_failed:
      return "precondition_failed";
    case ErrorKind::unauthenticated:
      return "unauthenticated";
    case ErrorKind::forbidden:
      return "forbidden";
    case ErrorKind::rate_limited:
      return "rate_limited";
    case ErrorKind::timeout:
      return "timeout";
    case ErrorKind::cancelled:
      return "cancelled";
    case ErrorKind::limit_exceeded:
      return "limit_exceeded";
    case ErrorKind::invalid_argument:
      return "invalid_argument";
    case ErrorKind::unsupported:
      return "unsupported";
    case ErrorKind::transport:
      return "transport";
    case ErrorKind::unavailable:
      return "unavailable";
    case ErrorKind::corrupt:
      return "corrupt";
    case ErrorKind::backend:
      return "backend";
  }
  TENZIR_UNREACHABLE();
}

auto is_default_retryable(ErrorKind kind) -> bool {
  switch (kind) {
    case ErrorKind::rate_limited:
    case ErrorKind::timeout:
    case ErrorKind::transport:
    case ErrorKind::unavailable:
      return true;
    case ErrorKind::not_found:
    case ErrorKind::not_modified:
    case ErrorKind::bucket_not_found:
    case ErrorKind::already_exists:
    case ErrorKind::precondition_failed:
    case ErrorKind::unauthenticated:
    case ErrorKind::forbidden:
    case ErrorKind::cancelled:
    case ErrorKind::limit_exceeded:
    case ErrorKind::invalid_argument:
    case ErrorKind::unsupported:
    case ErrorKind::corrupt:
    case ErrorKind::backend:
      return false;
  }
  TENZIR_UNREACHABLE();
}

auto Error::format() const -> std::string {
  auto out = fmt::format("{} {} failed ({}", to_string(provider), to_string(op),
                         to_string(kind));
  if (http_status) {
    fmt::format_to(std::back_inserter(out), ", HTTP {}", *http_status);
  }
  auto clean_code = detail::normalize_provider_code(provider, code);
  if (not clean_code.empty()) {
    fmt::format_to(std::back_inserter(out), ", code={}", clean_code);
  }
  out.push_back(')');
  if (not location.empty()) {
    fmt::format_to(std::back_inserter(out), " at {}",
                   detail::sanitize_detail(location, 256));
  }
  if (not detail.empty()) {
    fmt::format_to(std::back_inserter(out), ": {}",
                   detail::sanitize_detail(detail, 512));
  }
  auto clean_req_id = detail::sanitize_request_id(request_id);
  if (not clean_req_id.empty()) {
    fmt::format_to(std::back_inserter(out), " [request_id={}]", clean_req_id);
  }
  return out;
}

namespace detail {

namespace {

constexpr auto s3_allowed_codes = std::array<std::string_view, 26>{
  "AccessDenied",          "BadDigest",          "ConditionalRequestConflict",
  "EntityTooLarge",        "EntityTooSmall",     "ExpiredToken",
  "InternalError",         "InvalidAccessKeyId", "InvalidArgument",
  "InvalidBucketName",     "InvalidPart",        "InvalidPartOrder",
  "InvalidRange",          "InvalidToken",       "KeyTooLongError",
  "NoSuchBucket",          "NoSuchKey",          "NoSuchUpload",
  "NotImplemented",        "NotModified",        "PreconditionFailed",
  "RequestLimitExceeded",  "RequestTimeout",     "ServiceUnavailable",
  "SignatureDoesNotMatch", "SlowDown",
};

constexpr auto s3_extra_codes = std::array<std::string_view, 4>{
  "Throttling",
  "ThrottlingException",
  "TransportError",
  "unknown",
};

constexpr auto gcs_allowed_codes = std::array<std::string_view, 19>{
  "OK",
  "CANCELLED",
  "UNKNOWN",
  "INVALID_ARGUMENT",
  "DEADLINE_EXCEEDED",
  "NOT_FOUND",
  "NOT_MODIFIED",
  "ALREADY_EXISTS",
  "PERMISSION_DENIED",
  "RESOURCE_EXHAUSTED",
  "FAILED_PRECONDITION",
  "ABORTED",
  "OUT_OF_RANGE",
  "UNIMPLEMENTED",
  "INTERNAL",
  "UNAVAILABLE",
  "DATA_LOSS",
  "UNAUTHENTICATED",
  "unknown",
};

constexpr auto azure_allowed_codes = std::array<std::string_view, 25>{
  "AuthenticationFailed",
  "AuthorizationFailure",
  "AuthorizationPermissionMismatch",
  "BlobAlreadyExists",
  "BlobConditionNotMet",
  "BlobNotFound",
  "BlockCountExceedsLimit",
  "ConditionNotMet",
  "ContainerBeingDeleted",
  "ContainerNotFound",
  "InsufficientAccountPermissions",
  "InternalError",
  "InvalidBlobName",
  "InvalidBlockId",
  "InvalidBlockList",
  "InvalidHeaderValue",
  "InvalidQueryParameterValue",
  "InvalidRange",
  "LeaseIdMissing",
  "OperationTimedOut",
  "ServerBusy",
  "SourceConditionNotMet",
  "TargetConditionNotMet",
  "TransportError",
  "unknown",
};

auto contains_code(auto const& table, std::string_view raw) -> bool {
  return std::ranges::find(table, raw) != std::ranges::end(table);
}

} // namespace

auto sanitize_url(std::string_view url) -> std::string {
  auto end = url.find_first_of("?#");
  auto base = end == std::string_view::npos ? url : url.substr(0, end);
  auto scheme_pos = base.find("://");
  if (scheme_pos == std::string_view::npos) {
    return std::string{base};
  }
  auto auth_start = scheme_pos + 3;
  auto path_start = base.find('/', auth_start);
  auto authority = path_start == std::string_view::npos
                     ? base.substr(auth_start)
                     : base.substr(auth_start, path_start - auth_start);
  auto at_pos = authority.rfind('@');
  if (at_pos == std::string_view::npos) {
    return std::string{base};
  }
  auto result = std::string{base.substr(0, auth_start)};
  result.append(authority.substr(at_pos + 1));
  if (path_start != std::string_view::npos) {
    result.append(base.substr(path_start));
  }
  return result;
}

auto sanitize_key(std::string_view key, size_t max_length) -> std::string {
  if (key.empty() or max_length == 0) {
    return {};
  }
  auto q = key.find_first_of("?#");
  auto stripped = q == std::string_view::npos ? key : key.substr(0, q);
  return sanitize_detail(stripped, max_length);
}

auto normalize_provider_code(Provider provider, std::string_view raw)
  -> std::string {
  if (raw.empty()) {
    return {};
  }
  switch (provider) {
    case Provider::s3:
      if (contains_code(s3_allowed_codes, raw)
          or contains_code(s3_extra_codes, raw)) {
        return std::string{raw};
      }
      return "unknown";
    case Provider::gcs:
      if (contains_code(gcs_allowed_codes, raw)) {
        return std::string{raw};
      }
      return "unknown";
    case Provider::azure:
      if (contains_code(azure_allowed_codes, raw)) {
        return std::string{raw};
      }
      return "unknown";
    case Provider::memory:
      return "unknown";
  }
  TENZIR_UNREACHABLE();
}

auto sanitize_request_id(std::string_view raw, size_t max_length)
  -> std::string {
  if (raw.empty() or raw.size() > max_length) {
    return {};
  }
  for (unsigned char ch : raw) {
    auto allowed = (std::isalnum(ch) != 0) or ch == '_' or ch == '-'
                   or ch == '.' or ch == '+' or ch == '/';
    if (not allowed) {
      return {};
    }
  }
  // Access-key IDs and JWTs also fit the opaque request ID alphabet.
  if (sanitize_detail(raw, max_length) != raw) {
    return {};
  }
  return std::string{raw};
}

auto static_error_detail(Provider provider, ErrorKind kind) -> std::string {
  auto const p = to_string(provider);
  switch (kind) {
    case ErrorKind::not_found:
      return fmt::format("{} object not found", p);
    case ErrorKind::not_modified:
      return fmt::format("{} object not modified", p);
    case ErrorKind::bucket_not_found:
      return fmt::format("{} bucket or container not found", p);
    case ErrorKind::already_exists:
      return fmt::format("{} object already exists", p);
    case ErrorKind::precondition_failed:
      return fmt::format("{} precondition failed", p);
    case ErrorKind::unauthenticated:
      return fmt::format("{} authentication failed", p);
    case ErrorKind::forbidden:
      return fmt::format("{} access denied", p);
    case ErrorKind::rate_limited:
      return fmt::format("{} request rate limited", p);
    case ErrorKind::timeout:
      return fmt::format("{} request timed out", p);
    case ErrorKind::cancelled:
      return fmt::format("{} operation cancelled", p);
    case ErrorKind::limit_exceeded:
      return fmt::format("{} limit exceeded", p);
    case ErrorKind::invalid_argument:
      return fmt::format("{} invalid request argument", p);
    case ErrorKind::unsupported:
      return fmt::format("{} unsupported operation", p);
    case ErrorKind::transport:
      return fmt::format("{} transport error", p);
    case ErrorKind::unavailable:
      return fmt::format("{} service temporarily unavailable", p);
    case ErrorKind::corrupt:
      return fmt::format("{} corrupt or inconsistent response", p);
    case ErrorKind::backend:
      return fmt::format("{} storage service error", p);
  }
  TENZIR_UNREACHABLE();
}

auto make_location(Provider provider, std::string_view container_or_root,
                   std::string_view key) -> std::string {
  auto clean_root = sanitize_detail(sanitize_url(container_or_root));
  while (clean_root.size() > 1 and clean_root.ends_with('/')) {
    clean_root.pop_back();
  }
  auto clean_key = sanitize_key(key);
  auto key_view = std::string_view{clean_key};
  while (key_view.starts_with('/')) {
    key_view.remove_prefix(1);
  }
  switch (provider) {
    case Provider::memory:
      if (key_view.empty()) {
        return fmt::format("memory://{}", clean_root);
      }
      return fmt::format("memory://{}/{}", clean_root, key_view);
    case Provider::s3:
      if (key_view.empty()) {
        return fmt::format("s3://{}", clean_root);
      }
      return fmt::format("s3://{}/{}", clean_root, key_view);
    case Provider::gcs:
      if (key_view.empty()) {
        return fmt::format("gs://{}", clean_root);
      }
      return fmt::format("gs://{}/{}", clean_root, key_view);
    case Provider::azure:
      if (key_view.empty()) {
        return clean_root;
      }
      return fmt::format("{}/{}", clean_root, key_view);
  }
  TENZIR_UNREACHABLE();
}

auto sanitize_detail(std::string_view raw, size_t max_length) -> std::string {
  if (raw.empty() or max_length == 0) {
    return {};
  }
  auto text = std::string{raw};
  static auto const pem_full = re2::RE2{
    R"(-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----)"};
  static auto const pem_partial
    = re2::RE2{R"(-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*)"};
  re2::RE2::GlobalReplace(&text, pem_full, "<redacted>");
  re2::RE2::GlobalReplace(&text, pem_partial, "<redacted>");
  static auto const url_userinfo
    = re2::RE2{R"(([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s?#]+@)"};
  static auto const url_query
    = re2::RE2{R"(([a-zA-Z][a-zA-Z0-9+.-]*://[^\s?#"'<>]+)[?#][^\s"'<>]+)"};
  re2::RE2::GlobalReplace(&text, url_userinfo, R"(\1<redacted>@)");
  re2::RE2::GlobalReplace(&text, url_query, R"(\1?<redacted>)");
  static auto const auth_header = re2::RE2{
    R"((?i)\b(authorization|proxy-authorization)\s*[:=]\s*[^\r\n;]+)"};
  static auto const bearer_token
    = re2::RE2{R"((?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]+)"};
  re2::RE2::GlobalReplace(&text, auth_header, R"(\1: <redacted>)");
  re2::RE2::GlobalReplace(&text, bearer_token, R"(\1 <redacted>)");
  static auto const json_secret = re2::RE2{
    R"re((?i)"(x-amz-security-token|x-amz-signature|x-amz-credential|awsaccesskeyid|aws_access_key_id|aws_secret_access_key|aws_session_token|signature|sig|accountkey|account_key|sharedaccesssignature|access_token|refresh_token|id_token|client_secret|secret_access_key|private_key|password|passwd|api_key|apikey|token|secret)"\s*:\s*"(?:\\.|[^"\\])*")re"};
  re2::RE2::GlobalReplace(&text, json_secret, R"("\1":"<redacted>")");
  static auto const kv_secret = re2::RE2{
    R"((?i)\b(x-amz-security-token|x-amz-signature|x-amz-credential|awsaccesskeyid|aws_access_key_id|aws_secret_access_key|aws_session_token|signature|sig|sv|se|sp|sr|st|skt|ske|skoid|sktid|sdd|accountkey|account_key|sharedaccesssignature|access_token|refresh_token|id_token|client_secret|secret_access_key|private_key|password|passwd|api_key|apikey|token|secret)\s*([:=])\s*"?[^"\s&;,}\]]+"?)"};
  re2::RE2::GlobalReplace(&text, kv_secret, R"(\1\2<redacted>)");
  static auto const aws_key_id = re2::RE2{
    R"(\b(?:AKIA|ASIA|AGPA|AIDA|AROA|AIPA|ANPA|ANVA)[0-9A-Z]{16}\b)"};
  static auto const jwt_token = re2::RE2{
    R"(\beyJ[A-Za-z0-9_-]{4,}\.eyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]+\b)"};
  re2::RE2::GlobalReplace(&text, aws_key_id, "<redacted>");
  re2::RE2::GlobalReplace(&text, jwt_token, "<redacted>");
  auto clean = std::string{};
  clean.reserve(std::min(text.size(), max_length));
  auto last_space = true;
  for (unsigned char ch : text) {
    if (ch < 0x20 or ch == 0x7f or std::isspace(ch) != 0) {
      if (not last_space) {
        clean.push_back(' ');
        last_space = true;
      }
      continue;
    }
    clean.push_back(static_cast<char>(ch));
    last_space = false;
  }
  while (not clean.empty() and clean.back() == ' ') {
    clean.pop_back();
  }
  if (clean.size() > max_length) {
    if (max_length > 3) {
      clean.resize(max_length - 3);
      clean.append("...");
    } else {
      clean.resize(max_length);
    }
  }
  return clean;
}

auto transport_detail(std::string_view category, Option<int> error_code)
  -> std::string {
  if (error_code) {
    return fmt::format("{} (code {})", category, *error_code);
  }
  return std::string{category};
}

auto make_error(ErrorKind kind, Provider provider, Op op, std::string location,
                std::string detail, bool maybe_applied) -> Error {
  return Error{
    .kind = kind,
    .provider = provider,
    .op = op,
    .location = std::move(location),
    .http_status = None{},
    .code = {},
    .request_id = {},
    .detail = std::move(detail),
    .retryable = is_default_retryable(kind),
    .maybe_applied = maybe_applied,
  };
}

auto make_cancelled_error(Provider provider, Op op, std::string location,
                          bool maybe_applied) -> Error {
  return make_error(ErrorKind::cancelled, provider, op, std::move(location),
                    "operation cancelled", maybe_applied);
}

auto make_timeout_error(Provider provider, Op op, std::string location,
                        bool maybe_applied) -> Error {
  return make_error(ErrorKind::timeout, provider, op, std::move(location),
                    "operation timed out", maybe_applied);
}

auto is_directory_marker(std::string_view key, uint64_t size) -> bool {
  return size == 0 and key.ends_with('/');
}

} // namespace detail
} // namespace tenzir::storage
