//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/iceberg/detail/file_io.hpp"

#include <tenzir/azure_auth.hpp>
#include <tenzir/config.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/env.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/detail/string.hpp>
#include <tenzir/logger.hpp>
#include <tenzir/object_random_access_file.hpp>
#include <tenzir/storage/detail/retry.hpp>
#include <tenzir/storage_uri.hpp>
#include <tenzir/uuid.hpp>

#include <arrow/buffer.h>
#include <arrow/io/file.h>
#include <arrow/io/interfaces.h>
#include <arrow/util/config.h>
#include <boost/url/parse.hpp>
#include <fmt/format.h>
#include <iceberg/file_io_registry.h>
#include <iceberg/util/location_util.h>
#include <sys/stat.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <initializer_list>
#include <limits>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace tenzir::plugins::iceberg::file_io {

namespace ice = ::iceberg;

namespace {

constexpr auto max_timeout_ms = int64_t{86'400'000};

constexpr auto s3_schemes = std::array<std::string_view, 4>{
  "s3",
  "s3a",
  "s3n",
  "oss",
};

constexpr auto azure_schemes = std::array<std::string_view, 3>{
  "abfs",
  "abfss",
  "az",
};

auto is_s3_scheme(std::string_view scheme) -> bool {
  return std::ranges::any_of(s3_schemes, [scheme](std::string_view s) {
    return s == scheme;
  });
}

auto is_azure_scheme(std::string_view scheme) -> bool {
  return std::ranges::any_of(azure_schemes, [scheme](std::string_view s) {
    return s == scheme;
  });
}

auto find_property(Properties const& properties, std::string_view key)
  -> std::string const* {
  auto const it = properties.find(std::string{key});
  return it == properties.end() ? nullptr : &it->second;
}

auto find_nonempty_property(Properties const& properties,
                            std::initializer_list<std::string_view> keys)
  -> std::string const* {
  for (auto const key : keys) {
    if (auto const* value = find_property(properties, key);
        value != nullptr and not value->empty()) {
      return value;
    }
  }
  return nullptr;
}

auto parse_bool_property(std::string_view value) -> bool {
  return detail::ascii_icase_equal(value, "true") or value == "1";
}

auto parse_positive_int64(std::string_view text) -> Option<int64_t> {
  if (text.empty()) {
    return None{};
  }
  auto value = int64_t{0};
  auto const* const first = text.data();
  auto const* const last = first + text.size();
  auto const [ptr, ec] = std::from_chars(first, last, value);
  if (ec != std::errc{} or ptr != last or value <= 0) {
    return None{};
  }
  return value;
}

auto parse_timeout_ms(std::string_view text) -> Option<int64_t> {
  auto const value = parse_positive_int64(text);
  if (not value or *value > max_timeout_ms) {
    return None{};
  }
  return value;
}

/// Parses epoch milliseconds bounded safely for both `system_clock::time_point`
/// and `tenzir::time` (signed 64-bit nanoseconds since Unix epoch).
auto parse_epoch_millis(std::string_view text)
  -> Option<std::chrono::system_clock::time_point> {
  auto const ms = parse_positive_int64(text);
  if (not ms) {
    return None{};
  }
  constexpr auto max_tenzir_ms
    = std::numeric_limits<int64_t>::max() / int64_t{1'000'000};
  auto const max_sys_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::duration::max())
                            .count();
  auto const upper = std::min(max_tenzir_ms, max_sys_ms);
  if (*ms > upper) {
    return None{};
  }
  return std::chrono::system_clock::time_point{std::chrono::milliseconds{*ms}};
}

auto hex_digit_value(char ch) -> int {
  if (ch >= '0' and ch <= '9') {
    return ch - '0';
  }
  if (ch >= 'a' and ch <= 'f') {
    return 10 + (ch - 'a');
  }
  if (ch >= 'A' and ch <= 'F') {
    return 10 + (ch - 'A');
  }
  return -1;
}

auto categorize_iceberg_error(ice::ErrorKind kind) -> std::string_view {
  switch (kind) {
    case ice::ErrorKind::kAuthenticationFailed:
    case ice::ErrorKind::kNotAuthorized:
    case ice::ErrorKind::kTokenExpired:
      return "authentication failed";
    case ice::ErrorKind::kForbidden:
      return "access forbidden";
    case ice::ErrorKind::kServiceUnavailable:
      return "service unavailable";
    case ice::ErrorKind::kInternalServerError:
      return "internal server error";
    case ice::ErrorKind::kRestError:
      return "REST catalog request failed";
    case ice::ErrorKind::kIOError:
      return "I/O error";
    case ice::ErrorKind::kBadRequest:
    case ice::ErrorKind::kInvalidArgument:
    case ice::ErrorKind::kValidationFailed:
      return "invalid credential response";
    default:
      return "credential provider error";
  }
}

auto map_storage_error(storage::Error const& err) -> ice::Error {
  auto const msg = err.format();
  switch (err.kind) {
    case storage::ErrorKind::not_found:
    case storage::ErrorKind::bucket_not_found:
      return {.kind = ice::ErrorKind::kNotFound, .message = msg};
    case storage::ErrorKind::already_exists:
      return {.kind = ice::ErrorKind::kAlreadyExists, .message = msg};
    case storage::ErrorKind::unauthenticated:
      return {.kind = ice::ErrorKind::kAuthenticationFailed, .message = msg};
    case storage::ErrorKind::forbidden:
      return {.kind = ice::ErrorKind::kForbidden, .message = msg};
    case storage::ErrorKind::invalid_argument:
      return {.kind = ice::ErrorKind::kInvalidArgument, .message = msg};
    case storage::ErrorKind::unsupported:
      return {.kind = ice::ErrorKind::kNotSupported, .message = msg};
    case storage::ErrorKind::limit_exceeded:
      return {.kind = ice::ErrorKind::kInvalid, .message = msg};
    case storage::ErrorKind::rate_limited:
    case storage::ErrorKind::unavailable:
      return {.kind = ice::ErrorKind::kServiceUnavailable, .message = msg};
    case storage::ErrorKind::not_modified:
    case storage::ErrorKind::precondition_failed:
    case storage::ErrorKind::timeout:
    case storage::ErrorKind::cancelled:
    case storage::ErrorKind::transport:
    case storage::ErrorKind::corrupt:
    case storage::ErrorKind::backend:
      return {.kind = ice::ErrorKind::kIOError, .message = msg};
  }
  TENZIR_UNREACHABLE();
}

auto map_iceberg_error_to_storage_error(ice::Error const& err,
                                        storage::Provider provider,
                                        storage::Op op,
                                        std::string_view location)
  -> storage::Error {
  auto kind = storage::ErrorKind::backend;
  switch (err.kind) {
    case ice::ErrorKind::kAuthenticationFailed:
    case ice::ErrorKind::kNotAuthorized:
    case ice::ErrorKind::kTokenExpired:
      kind = storage::ErrorKind::unauthenticated;
      break;
    case ice::ErrorKind::kForbidden:
      kind = storage::ErrorKind::forbidden;
      break;
    case ice::ErrorKind::kNotFound:
      kind = storage::ErrorKind::not_found;
      break;
    case ice::ErrorKind::kAlreadyExists:
      kind = storage::ErrorKind::already_exists;
      break;
    case ice::ErrorKind::kInvalidArgument:
    case ice::ErrorKind::kBadRequest:
    case ice::ErrorKind::kValidationFailed:
      kind = storage::ErrorKind::invalid_argument;
      break;
    case ice::ErrorKind::kNotSupported:
    case ice::ErrorKind::kNotImplemented:
      kind = storage::ErrorKind::unsupported;
      break;
    case ice::ErrorKind::kServiceUnavailable:
      kind = storage::ErrorKind::unavailable;
      break;
    default:
      kind = storage::ErrorKind::backend;
      break;
  }
  return storage::Error{
    .kind = kind,
    .provider = provider,
    .op = op,
    .location = sanitize_storage_url(location),
    .detail = err.message,
    .retryable = false,
  };
}

auto map_arrow_status(arrow::Status const& status) -> ice::Error {
  switch (status.code()) {
    case arrow::StatusCode::Invalid:
      return {.kind = ice::ErrorKind::kInvalidArgument,
              .message = status.ToStringWithoutContextLines()};
    case arrow::StatusCode::NotImplemented:
      return {.kind = ice::ErrorKind::kNotImplemented,
              .message = status.ToStringWithoutContextLines()};
    case arrow::StatusCode::AlreadyExists:
      return {.kind = ice::ErrorKind::kAlreadyExists,
              .message = status.ToStringWithoutContextLines()};
    default:
      return {.kind = ice::ErrorKind::kIOError,
              .message = status.ToStringWithoutContextLines()};
  }
}

auto map_errno(int err_no, std::string_view op, std::string_view location)
  -> ice::Error {
  auto const msg
    = fmt::format("failed to {} `{}`: {}", op, sanitize_storage_url(location),
                  std::strerror(err_no));
  switch (err_no) {
    case ENOENT:
      return {.kind = ice::ErrorKind::kNotFound, .message = msg};
    case EEXIST:
      return {.kind = ice::ErrorKind::kAlreadyExists, .message = msg};
    case EACCES:
    case EPERM:
      return {.kind = ice::ErrorKind::kForbidden, .message = msg};
    case EINVAL:
    case EISDIR:
    case ENOTDIR:
    case ENAMETOOLONG:
      return {.kind = ice::ErrorKind::kInvalidArgument, .message = msg};
    default:
      return {.kind = ice::ErrorKind::kIOError, .message = msg};
  }
}

auto to_int64_length(size_t length) -> ice::Result<int64_t> {
  if (length > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
    return ice::InvalidArgument("file length {} exceeds int64_t max", length);
  }
  return static_cast<int64_t>(length);
}

auto aws_credentials_registry() -> std::pair<
  std::mutex&,
  std::unordered_map<std::string,
                     std::shared_ptr<Aws::Auth::AWSCredentialsProvider>>&> {
  // Synchronous iceberg-cpp auth/FileIO callbacks run on arbitrary threads.
  static auto mutex = std::mutex{};
  static auto providers
    = std::unordered_map<std::string,
                         std::shared_ptr<Aws::Auth::AWSCredentialsProvider>>{};
  return {mutex, providers};
}

auto gcs_token_provider_registry()
  -> std::pair<std::mutex&,
               std::unordered_map<std::string, storage::GcsTokenProvider>&> {
  static auto mutex = std::mutex{};
  static auto providers
    = std::unordered_map<std::string, storage::GcsTokenProvider>{};
  return {mutex, providers};
}

/// Splits an Azure account host (`<acct>.blob.<domain>` or
/// `<acct>.dfs.<domain>`) into `(account, domain)` for Azure public and
/// sovereign cloud suffixes.
auto split_azure_account_host(std::string_view host_lower)
  -> Option<std::pair<std::string, std::string>> {
  constexpr auto suffixes = std::array<std::string_view, 6>{
    ".blob.core.windows.net",       ".dfs.core.windows.net",
    ".blob.core.usgovcloudapi.net", ".dfs.core.usgovcloudapi.net",
    ".blob.core.chinacloudapi.cn",  ".dfs.core.chinacloudapi.cn",
  };
  for (auto const suffix : suffixes) {
    if (host_lower.size() > suffix.size() and host_lower.ends_with(suffix)) {
      auto const account
        = host_lower.substr(0, host_lower.size() - suffix.size());
      if (account.empty() or account.find('.') != std::string_view::npos) {
        return None{};
      }
      // Skip ".blob." (6) or ".dfs." (5) to extract the cloud domain suffix.
      auto const dot = suffix.find('.', 1);
      TENZIR_ASSERT(dot != std::string_view::npos);
      auto const domain = suffix.substr(dot + 1);
      return std::pair{std::string{account}, std::string{domain}};
    }
  }
  return None{};
}

auto is_azure_https_location(std::string_view location) -> bool {
  if (is_azure_https_url(location)) {
    return true;
  }
  auto const sep = location.find("://");
  if (sep == std::string_view::npos
      or not detail::ascii_icase_equal(location.substr(0, sep), "https")) {
    return false;
  }
  auto rest = location.substr(sep + 3);
  if (auto const q = rest.find_first_of("?#"); q != std::string_view::npos) {
    rest = rest.substr(0, q);
  }
  auto const slash = rest.find('/');
  auto const host
    = slash == std::string_view::npos ? rest : rest.substr(0, slash);
  return split_azure_account_host(detail::ascii_tolower(host)).has_value();
}

/// Returns true iff `url` is an `https://` URL targeting Google Cloud's
/// `googleapis.com` domain (or a subdomain thereof) with no userinfo.
auto is_trusted_gcs_endpoint(std::string_view url) -> bool {
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed or parsed->has_userinfo()) {
    return false;
  }
  if (not detail::ascii_icase_equal(std::string_view{parsed->scheme()},
                                    "https")) {
    return false;
  }
  if (parsed->has_port() and parsed->port() != "443") {
    return false;
  }
  auto host = detail::ascii_tolower(parsed->host());
  if (host.ends_with('.')) {
    host.pop_back();
  }
  if (host == "googleapis.com") {
    return true;
  }
  constexpr auto suffix = std::string_view{".googleapis.com"};
  return host.size() > suffix.size() and host.ends_with(suffix)
         and host[host.size() - suffix.size() - 1] != '.';
}

/// Returns true iff `url` is an `https://` URL targeting a known Azure public
/// or sovereign storage host (`*.blob|dfs.core.{windows.net,usgovcloudapi.net,
/// chinacloudapi.cn}`) with no userinfo.
auto is_trusted_azure_endpoint(std::string_view url) -> bool {
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed or parsed->has_userinfo()) {
    return false;
  }
  if (not detail::ascii_icase_equal(std::string_view{parsed->scheme()},
                                    "https")) {
    return false;
  }
  if (parsed->has_port() and parsed->port() != "443") {
    return false;
  }
  return split_azure_account_host(detail::ascii_tolower(parsed->host()))
    .has_value();
}

/// Validates an Azure Storage account name: strictly 3–24 lowercase ASCII
/// letters or digits (`[a-z0-9]{3,24}`), preventing host/path/userinfo
/// injection into derived `https://<account>.blob.core.windows.net` URLs.
auto is_valid_azure_account_name(std::string_view name) -> bool {
  if (name.size() < 3 or name.size() > 24) {
    return false;
  }
  return std::ranges::all_of(name, [](char ch) {
    return (ch >= 'a' and ch <= 'z') or (ch >= '0' and ch <= '9');
  });
}

/// Returns true iff `url` is an `https://` Microsoft Entra authority with no
/// userinfo, query, fragment, or non-root path.
auto is_trusted_entra_authority(std::string_view url) -> bool {
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed or parsed->has_userinfo() or parsed->has_query()
      or parsed->has_fragment()) {
    return false;
  }
  if (not detail::ascii_icase_equal(std::string_view{parsed->scheme()},
                                    "https")) {
    return false;
  }
  if (parsed->has_port() and parsed->port() != "443") {
    return false;
  }
  auto const path = std::string_view{parsed->encoded_path()};
  if (not path.empty() and path != "/") {
    return false;
  }
  auto host = detail::ascii_tolower(parsed->host());
  if (host.ends_with('.')) {
    host.pop_back();
  }
  constexpr auto trusted_hosts = std::array<std::string_view, 4>{
    "login.microsoftonline.com",
    "login.microsoftonline.us",
    "login.chinacloudapi.cn",
    "login.microsoftonline.de",
  };
  return std::ranges::any_of(trusted_hosts, [&](std::string_view h) {
    return h == host;
  });
}

/// Returns true iff `url` targets a loopback host (`localhost`, `127.0.0.1`,
/// or `::1`), used to permit local Azurite emulator workflows without allowing
/// credential transmission to arbitrary remote third-party hosts.
auto is_loopback_endpoint(std::string_view url) -> bool {
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed or parsed->has_userinfo()) {
    return false;
  }
  auto const host = detail::ascii_tolower(parsed->host());
  return host == "localhost" or host == "127.0.0.1" or host == "::1";
}

/// Extracts lowercased `host[:port]` authority from a URL or bare host[:port].
auto extract_authority_host_port(std::string_view url) -> std::string {
  auto rest = url;
  if (auto const sep = rest.find("://"); sep != std::string_view::npos) {
    rest.remove_prefix(sep + 3);
  }
  if (auto const q = rest.find_first_of("?#"); q != std::string_view::npos) {
    rest = rest.substr(0, q);
  }
  if (auto const slash = rest.find('/'); slash != std::string_view::npos) {
    rest = rest.substr(0, slash);
  }
  if (auto const at = rest.rfind('@'); at != std::string_view::npos) {
    rest.remove_prefix(at + 1);
  }
  return detail::ascii_tolower(rest);
}

/// Parses an Azure location or credential prefix, allowing empty `key` (and
/// empty `container` when `allow_prefix_only` is true).
auto parse_azure_location_impl(std::string_view location,
                               std::string_view scheme, bool allow_prefix_only)
  -> ice::Result<CloudTarget> {
  TENZIR_UNUSED(scheme);
  auto const sep = location.find("://");
  TENZIR_ASSERT(sep != std::string_view::npos);
  auto body = location.substr(sep + 3);
  if (auto const q = body.find_first_of("?#"); q != std::string_view::npos) {
    body = body.substr(0, q);
  }
  auto const slash = body.find('/');
  auto const authority
    = slash == std::string_view::npos ? body : body.substr(0, slash);
  auto const literal_path = slash == std::string_view::npos
                              ? std::string_view{}
                              : body.substr(slash + 1);
  if (authority.empty()) {
    return ice::InvalidArgument("Azure location must specify a host or "
                                "container: {}",
                                sanitize_storage_url(location));
  }
  auto userinfo = std::string_view{};
  auto host_port = authority;
  if (auto const at = authority.rfind('@'); at != std::string_view::npos) {
    userinfo = authority.substr(0, at);
    host_port = authority.substr(at + 1);
  }
  if (host_port.empty()) {
    return ice::InvalidArgument("Azure location has empty authority host: {}",
                                sanitize_storage_url(location));
  }
  auto const host_lower = detail::ascii_tolower(host_port);
  auto target = CloudTarget{};
  target.provider = storage::Provider::azure;
  if (auto const acct_domain = split_azure_account_host(host_lower)) {
    target.account = acct_domain->first;
    target.host = host_lower;
    target.service_url = fmt::format("https://{}.blob.{}", acct_domain->first,
                                     acct_domain->second);
    if (not userinfo.empty()) {
      target.bucket = std::string{userinfo};
      target.key = std::string{literal_path};
    } else {
      std::tie(target.bucket, target.key) = split_bucket_and_key(literal_path);
    }
  } else if (host_port.find(':') != std::string_view::npos
             or host_port.find('.') != std::string_view::npos
             or host_lower == "localhost" or host_port.front() == '[') {
    // Custom host or emulator (e.g., Azurite). Default to HTTPS to align with
    // `storage_uri.cpp`; explicit HTTP endpoints come from `adls.endpoint` or
    // `adls.enable-tls=false`.
    target.host = host_lower;
    target.custom_authority = host_lower;
    if (not userinfo.empty()) {
      target.account = std::string{userinfo};
      std::tie(target.bucket, target.key) = split_bucket_and_key(literal_path);
    } else {
      auto rest = std::string{};
      std::tie(target.account, rest) = split_bucket_and_key(literal_path);
      std::tie(target.bucket, target.key) = split_bucket_and_key(rest);
    }
    if (not target.account.empty()) {
      target.service_url
        = fmt::format("https://{}/{}", host_port, target.account);
    } else {
      target.service_url = fmt::format("https://{}", host_port);
    }
  } else {
    // Short form: az://<container>/<key> or
    // abfs[s]://[<account>@]<container>/<key>.
    target.account = std::string{userinfo};
    target.bucket = std::string{host_port};
    target.key = std::string{literal_path};
  }
  if (not allow_prefix_only and target.bucket.empty()) {
    return ice::InvalidArgument("Azure location must specify a container: {}",
                                sanitize_storage_url(location));
  }
  if (not allow_prefix_only and target.key.empty()) {
    return ice::InvalidArgument("Azure location must specify an object key: {}",
                                sanitize_storage_url(location));
  }
  return target;
}

/// Canonicalizes a cloud location or vended credential prefix for
/// longest-prefix routing across scheme aliases while strictly binding Azure
/// prefixes to their validated service authority (`<acct>.blob.<domain>` for
/// standard Azure clouds, vs `azure-custom://<host[:port]>/<acct>` for custom
/// hosts so public Azure credentials can NEVER match an untrusted custom host
/// or a different cloud domain).
auto canonicalize_uri_for_prefix(std::string_view uri,
                                 ForceBackend force_backend) -> std::string {
  auto const sep = uri.find("://");
  if (sep == std::string_view::npos) {
    // Scheme-only prefix such as "s3", "s3a", "gs", "abfs", "abfss", "az".
    auto const lower = detail::ascii_tolower(uri);
    if (is_s3_scheme(lower)
        or (force_backend == ForceBackend::s3 and lower == "gs")) {
      return "s3://";
    }
    if (lower == "gs") {
      return "gs://";
    }
    if (is_azure_scheme(lower)) {
      return "azure://";
    }
    return lower;
  }
  auto const scheme = detail::ascii_tolower(uri.substr(0, sep));
  auto body = uri.substr(sep + 3);
  if (auto const q = body.find_first_of("?#"); q != std::string_view::npos) {
    body = body.substr(0, q);
  }
  if (is_s3_scheme(scheme)
      or (force_backend == ForceBackend::s3 and scheme == "gs")) {
    return fmt::format("s3://{}", body);
  }
  if (scheme == "gs") {
    return fmt::format("gs://{}", body);
  }
  if (is_azure_scheme(scheme)
      or (scheme == "https" and is_azure_https_location(uri))) {
    auto parsed = parse_azure_location_impl(uri, scheme,
                                            /*allow_prefix_only=*/true);
    if (parsed.has_value()) {
      auto const& t = parsed.value();
      auto const acct = detail::ascii_tolower(t.account);
      // Custom host: bind strictly to the custom authority under a disjoint
      // `azure-custom://` namespace so standard `azure://` credentials never
      // match a custom host.
      if (not t.custom_authority.empty()) {
        if (t.bucket.empty()) {
          return fmt::format("azure-custom://{}/{}", t.custom_authority, acct);
        }
        if (t.key.empty()) {
          auto const trailing = body.ends_with('/') ? "/" : "";
          return fmt::format("azure-custom://{}/{}/{}{}", t.custom_authority,
                             acct, t.bucket, trailing);
        }
        return fmt::format("azure-custom://{}/{}/{}/{}", t.custom_authority,
                           acct, t.bucket, t.key);
      }
      // Standard Azure cloud host: bind to `<acct>.blob.<domain>` so Blob and
      // DFS URIs within the SAME Azure cloud domain match, while different
      // sovereign cloud domains remain disjoint.
      auto authority = std::string{};
      if (auto const acct_domain = split_azure_account_host(t.host)) {
        authority
          = fmt::format("{}.blob.{}", acct_domain->first, acct_domain->second);
      } else if (not acct.empty()) {
        authority = fmt::format("{}.blob.core.windows.net", acct);
      }
      if (t.bucket.empty()) {
        return fmt::format("azure://{}", authority);
      }
      if (t.key.empty()) {
        auto const trailing = body.ends_with('/') ? "/" : "";
        return fmt::format("azure://{}/{}{}", authority, t.bucket, trailing);
      }
      return fmt::format("azure://{}/{}/{}", authority, t.bucket, t.key);
    }
  }
  return fmt::format("{}://{}", scheme, body);
}

auto extract_credential_expiry(Properties const& config)
  -> Option<std::chrono::system_clock::time_point> {
  auto earliest = Option<std::chrono::system_clock::time_point>{None{}};
  auto consider = [&](std::string_view raw) {
    if (auto ts = parse_epoch_millis(raw)) {
      if (not earliest or *ts < *earliest) {
        earliest = *ts;
      }
    }
  };
  for (auto const& [key, value] : config) {
    if (key == "s3.session-token-expires-at-ms"
        or key == "gcs.oauth2.token-expires-at"
        or key == "adls.sas-token-expires-at-ms"
        or key.starts_with("adls.sas-token-expires-at-ms.")) {
      consider(value);
    }
  }
  return earliest;
}

auto merge_properties(Properties const& base, Properties const& overrides)
  -> Properties {
  auto merged = base;
  // Clear stale inherited session/token metadata when overridden by fresh
  // vended credentials so an expired default session token is never mixed
  // with newly vended keys.
  if (overrides.contains("s3.access-key-id")
      or overrides.contains("s3.secret-access-key")) {
    merged.erase("s3.session-token");
    merged.erase("s3.session-token-expires-at-ms");
  }
  if (overrides.contains("gcs.oauth2.token")) {
    merged.erase("gcs.oauth2.token-expires-at");
  }
  // Never allow a vended override targeting an untrusted custom GCS or Azure
  // endpoint to inherit catalog-level credentials.
  if (auto const* const ep
      = find_nonempty_property(overrides, {"gcs.service.host", "gcs.endpoint"});
      ep != nullptr and not is_trusted_gcs_endpoint(*ep)) {
    merged.erase(std::string{gcp_credentials_property});
    merged.erase(std::string{gcs_token_provider_handle_property});
    merged.erase("gcs.oauth2.token");
    merged.erase("gcs.oauth2.token-expires-at");
  }
  if (auto const* const ep = find_property(overrides, "adls.endpoint");
      ep != nullptr and not ep->empty()
      and not is_trusted_azure_endpoint(*ep)) {
    for (auto it = merged.begin(); it != merged.end();) {
      if (it->first == "adls.tenant-id" or it->first == "adls.client-id"
          or it->first == "adls.client-secret"
          or it->first == "adls.auth.shared-key.account.name"
          or it->first == "adls.auth.shared-key.account.key"
          or it->first == "adls.shared-key-account-name"
          or it->first == "adls.shared-key-account-key"
          or it->first == "adls.account-key"
          or it->first.starts_with("adls.sas-token")
          or it->first.starts_with("adls.connection-string")) {
        it = merged.erase(it);
      } else {
        ++it;
      }
    }
  }
  for (auto const& [key, value] : overrides) {
    merged[key] = value;
  }
  return merged;
}

auto validate_s3_property_syntax(Properties const& properties) -> ice::Status {
  auto const* const access_key = find_property(properties, "s3.access-key-id");
  auto const* const secret_key
    = find_property(properties, "s3.secret-access-key");
  auto const has_access = access_key != nullptr and not access_key->empty();
  auto const has_secret = secret_key != nullptr and not secret_key->empty();
  if (has_access != has_secret) {
    return ice::InvalidArgument("S3 client access key ID and secret access key "
                                "must be set at the same time");
  }
  if (auto const* const connect_ms
      = find_property(properties, "s3.connect-timeout-ms")) {
    if (not parse_timeout_ms(*connect_ms)) {
      return ice::InvalidArgument("invalid `s3.connect-timeout-ms` property: "
                                  "expected a positive integer within 24h");
    }
  }
  if (auto const* const socket_ms
      = find_property(properties, "s3.socket-timeout-ms")) {
    if (not parse_timeout_ms(*socket_ms)) {
      return ice::InvalidArgument("invalid `s3.socket-timeout-ms` property: "
                                  "expected a positive integer within 24h");
    }
  }
  return {};
}

// -- POSIX local file I/O (zero arrow::fs) ------------------------------------

auto resolve_local_input_path(LocalTarget const& target) -> std::string {
  if (not target.has_scheme or target.path.find('%') == std::string::npos) {
    return target.path;
  }
  auto const decoded = percent_decode_path(target.path);
  if (decoded == target.path or decoded.find('\0') != std::string::npos) {
    return target.path;
  }
  // Use the decoded name only on positive evidence: the literal path does not
  // exist and the decoded path is a regular file. Any other outcome keeps the
  // literal path so opening reports the real error on the literal name.
  auto ec1 = std::error_code{};
  auto const lit_status = std::filesystem::status(target.path, ec1);
  if (lit_status.type() != std::filesystem::file_type::not_found) {
    return target.path;
  }
  auto ec2 = std::error_code{};
  auto const dec_status = std::filesystem::status(decoded, ec2);
  if (ec2 or dec_status.type() != std::filesystem::file_type::regular) {
    return target.path;
  }
  return decoded;
}

/// Opens a local file with `O_RDONLY | O_NONBLOCK | O_CLOEXEC` and verifies
/// via `fstat()` that the opened descriptor is a regular file, preventing hangs
/// on no-writer FIFOs or device nodes even when a `length` hint was supplied.
auto open_local_regular_file(std::string const& path, std::string_view location)
  -> ice::Result<int> {
  if (path.find('\0') != std::string::npos) {
    return ice::InvalidArgument("local path must not contain NUL bytes");
  }
  auto const fd = ::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
  if (fd < 0) {
    return std::unexpected{map_errno(errno, "open", location)};
  }
  struct stat st{};
  if (::fstat(fd, &st) != 0) {
    auto const err = errno;
    ::close(fd);
    return std::unexpected{map_errno(err, "stat", location)};
  }
  if (not S_ISREG(st.st_mode)) {
    ::close(fd);
    return ice::InvalidArgument("path is not a regular file: {}",
                                sanitize_storage_url(location));
  }
  return fd;
}

class LocalSeekableInputStream final : public ice::SeekableInputStream {
public:
  LocalSeekableInputStream(int fd, std::string location)
    : fd_{fd}, location_{std::move(location)} {
  }

  ~LocalSeekableInputStream() override {
    if (fd_ >= 0) {
      ::close(fd_);
    }
  }

  LocalSeekableInputStream(LocalSeekableInputStream const&) = delete;
  auto operator=(LocalSeekableInputStream const&)
    -> LocalSeekableInputStream& = delete;

  auto Position() const -> ice::Result<int64_t> override {
    if (fd_ < 0) {
      return ice::IOError("operation on closed local input stream: {}",
                          sanitize_storage_url(location_));
    }
    return pos_;
  }

  auto Seek(int64_t position) -> ice::Status override {
    if (fd_ < 0) {
      return ice::IOError("operation on closed local input stream: {}",
                          sanitize_storage_url(location_));
    }
    if (position < 0) {
      return ice::InvalidArgument("negative seek position {} for {}", position,
                                  sanitize_storage_url(location_));
    }
    pos_ = position;
    return {};
  }

  auto Read(std::span<std::byte> out) -> ice::Result<int64_t> override {
    if (fd_ < 0) {
      return ice::IOError("operation on closed local input stream: {}",
                          sanitize_storage_url(location_));
    }
    if (out.empty()) {
      return int64_t{0};
    }
    auto const max_len = to_int64_length(out.size());
    if (not max_len.has_value()) {
      return std::unexpected{max_len.error()};
    }
    auto total = int64_t{0};
    while (total < *max_len) {
      auto const n = ::pread(fd_, out.data() + total,
                             static_cast<size_t>(*max_len - total),
                             static_cast<off_t>(pos_ + total));
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        return std::unexpected{map_errno(errno, "read", location_)};
      }
      if (n == 0) {
        break;
      }
      total += static_cast<int64_t>(n);
    }
    pos_ += total;
    return total;
  }

  auto ReadFully(int64_t position, std::span<std::byte> out)
    -> ice::Status override {
    if (fd_ < 0) {
      return ice::IOError("operation on closed local input stream: {}",
                          sanitize_storage_url(location_));
    }
    if (position < 0) {
      return ice::InvalidArgument("cannot read from negative position {}",
                                  position);
    }
    if (out.empty()) {
      return {};
    }
    auto const size = to_int64_length(out.size());
    if (not size.has_value()) {
      return std::unexpected{size.error()};
    }
    if (position > std::numeric_limits<int64_t>::max() - *size) {
      return ice::InvalidArgument("read range starting at {} with length {} "
                                  "exceeds int64_t max",
                                  position, *size);
    }
    auto done = int64_t{0};
    while (done < *size) {
      auto const n
        = ::pread(fd_, out.data() + done, static_cast<size_t>(*size - done),
                  static_cast<off_t>(position + done));
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        return std::unexpected{map_errno(errno, "read", location_)};
      }
      if (n == 0) {
        return ice::IOError("unexpected EOF reading `{}` at offset {}",
                            sanitize_storage_url(location_), position + done);
      }
      done += static_cast<int64_t>(n);
    }
    return {};
  }

  auto Close() -> ice::Status override {
    if (fd_ < 0) {
      return {};
    }
    auto const rc = ::close(fd_);
    fd_ = -1;
    if (rc != 0) {
      return std::unexpected{map_errno(errno, "close", location_)};
    }
    return {};
  }

private:
  int fd_ = -1;
  std::string location_;
  int64_t pos_ = 0;
};

class LocalInputFile final : public ice::InputFile {
public:
  LocalInputFile(std::string location, std::string resolved_path,
                 Option<int64_t> length_hint)
    : location_{std::move(location)},
      resolved_path_{std::move(resolved_path)},
      length_hint_{length_hint} {
  }

  auto location() const -> std::string_view override {
    return location_;
  }

  auto Size() const -> ice::Result<int64_t> override {
    if (length_hint_) {
      return *length_hint_;
    }
    struct stat st{};
    if (::stat(resolved_path_.c_str(), &st) != 0) {
      return std::unexpected{map_errno(errno, "stat", location_)};
    }
    if (not S_ISREG(st.st_mode)) {
      return ice::InvalidArgument("path is not a regular file: {}",
                                  sanitize_storage_url(location_));
    }
    return static_cast<int64_t>(st.st_size);
  }

  auto Open()
    -> ice::Result<std::unique_ptr<ice::SeekableInputStream>> override {
    auto fd = open_local_regular_file(resolved_path_, location_);
    if (not fd.has_value()) {
      return std::unexpected{std::move(fd).error()};
    }
    return std::make_unique<LocalSeekableInputStream>(*fd, location_);
  }

private:
  std::string location_;
  std::string resolved_path_;
  Option<int64_t> length_hint_;
};

/// Stages every local write into a private sibling temp file and publishes it
/// atomically on `Close()` (`link` + `unlink` for exclusive `Create()`,
/// `rename` for `CreateOrOverwrite()`). Aborting or dropping NEVER touches
/// `final_path_`.
class LocalPositionOutputStream final : public ice::PositionOutputStream {
public:
  LocalPositionOutputStream(int fd, std::string location, std::string temp_path,
                            std::string final_path, bool exclusive)
    : fd_{fd},
      location_{std::move(location)},
      temp_path_{std::move(temp_path)},
      final_path_{std::move(final_path)},
      exclusive_{exclusive} {
  }

  ~LocalPositionOutputStream() override {
    abort_best_effort();
  }

  LocalPositionOutputStream(LocalPositionOutputStream const&) = delete;
  auto operator=(LocalPositionOutputStream const&)
    -> LocalPositionOutputStream& = delete;

  auto Position() const -> ice::Result<int64_t> override {
    if (closed_) {
      return ice::IOError("operation on closed local output stream: {}",
                          sanitize_storage_url(location_));
    }
    return pos_;
  }

  auto StoredLength() const -> ice::Result<int64_t> override {
    return pos_;
  }

  auto Write(std::span<std::byte const> data) -> ice::Status override {
    if (closed_) {
      return ice::IOError("operation on closed local output stream: {}",
                          sanitize_storage_url(location_));
    }
    if (failed_) {
      return ice::IOError("local output stream previously failed: {}",
                          sanitize_storage_url(location_));
    }
    if (data.empty()) {
      return {};
    }
    auto const len = to_int64_length(data.size());
    if (not len.has_value()) {
      return std::unexpected{len.error()};
    }
    auto done = int64_t{0};
    while (done < *len) {
      auto const n
        = ::write(fd_, data.data() + done, static_cast<size_t>(*len - done));
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        auto const err = map_errno(errno, "write", location_);
        failed_ = true;
        abort_best_effort();
        return std::unexpected{err};
      }
      done += static_cast<int64_t>(n);
    }
    pos_ += done;
    return {};
  }

  auto Flush() -> ice::Status override {
    if (closed_) {
      return ice::IOError("operation on closed local output stream: {}",
                          sanitize_storage_url(location_));
    }
    if (failed_) {
      return ice::IOError("local output stream previously failed: {}",
                          sanitize_storage_url(location_));
    }
    return {};
  }

  auto Close() -> ice::Status override {
    if (closed_) {
      return {};
    }
    closed_ = true;
    if (failed_) {
      abort_best_effort();
      return ice::IOError("cannot close failed local output stream: {}",
                          sanitize_storage_url(location_));
    }
    auto const fd = fd_;
    fd_ = -1;
    if (fd >= 0 and ::close(fd) != 0) {
      auto const err = map_errno(errno, "close", location_);
      unlink_temp();
      return std::unexpected{err};
    }
    if (exclusive_) {
      auto const rc = ::link(temp_path_.c_str(), final_path_.c_str());
      auto const link_errno = errno;
      unlink_temp();
      if (rc != 0) {
        if (link_errno == EEXIST) {
          return ice::AlreadyExists("file already exists: {}",
                                    sanitize_storage_url(location_));
        }
        return std::unexpected{map_errno(link_errno, "commit", location_)};
      }
    } else {
      auto ec = std::error_code{};
      std::filesystem::rename(temp_path_, final_path_, ec);
      if (ec) {
        unlink_temp();
        return std::unexpected{map_errno(ec.value(), "commit", location_)};
      }
    }
    committed_ = true;
    return {};
  }

private:
  auto unlink_temp() noexcept -> void {
    if (not temp_path_.empty()) {
      auto ec = std::error_code{};
      std::filesystem::remove(temp_path_, ec);
    }
  }

  auto abort_best_effort() noexcept -> void {
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
    if (not committed_) {
      unlink_temp();
    }
  }

  int fd_ = -1;
  std::string location_;
  std::string temp_path_;
  std::string final_path_;
  bool exclusive_ = false;
  int64_t pos_ = 0;
  bool closed_ = false;
  bool failed_ = false;
  bool committed_ = false;
};

class LocalOutputFile final : public ice::OutputFile {
public:
  LocalOutputFile(std::string location, std::string path)
    : location_{std::move(location)}, path_{std::move(path)} {
  }

  auto location() const -> std::string_view override {
    return location_;
  }

  auto Create()
    -> ice::Result<std::unique_ptr<ice::PositionOutputStream>> override {
    return open_stream(/*overwrite=*/false);
  }

  auto CreateOrOverwrite()
    -> ice::Result<std::unique_ptr<ice::PositionOutputStream>> override {
    return open_stream(/*overwrite=*/true);
  }

private:
  auto open_stream(bool overwrite)
    -> ice::Result<std::unique_ptr<ice::PositionOutputStream>> {
    auto const fs_path = std::filesystem::path{path_};
    auto const parent = fs_path.parent_path();
    if (not parent.empty()) {
      auto ec = std::error_code{};
      std::filesystem::create_directories(parent, ec);
      if (ec) {
        return std::unexpected{
          map_errno(ec.value(), "create parent directory for", location_)};
      }
    }
    if (not overwrite) {
      // Fail fast at Create() time if the target already exists; atomic
      // `link()` on Close() also prevents concurrent overwrites without ever
      // unlinking another writer's file on abort.
      struct stat st{};
      if (::lstat(path_.c_str(), &st) == 0) {
        return ice::AlreadyExists("file already exists: {}",
                                  sanitize_storage_url(location_));
      }
      if (errno != ENOENT) {
        return std::unexpected{map_errno(errno, "stat", location_)};
      }
    }
    auto const temp_dir = parent.empty() ? std::filesystem::path{"."} : parent;
    auto const temp_path
      = (temp_dir / fmt::format(".tenzir-iceberg-tmp-{}", uuid::random()))
          .string();
    auto const fd = ::open(
      temp_path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, mode_t{0644});
    if (fd < 0) {
      return std::unexpected{map_errno(errno, "create", location_)};
    }
    return std::make_unique<LocalPositionOutputStream>(
      fd, location_, temp_path, path_, /*exclusive=*/not overwrite);
  }

  std::string location_;
  std::string path_;
};

auto delete_local_file(std::string const& path, std::string const& location)
  -> ice::Status {
  auto ec = std::error_code{};
  auto const removed = std::filesystem::remove(path, ec);
  if (ec) {
    return std::unexpected{map_errno(ec.value(), "delete", location)};
  }
  if (not removed) {
    return ice::NotFound("file not found: {}", sanitize_storage_url(location));
  }
  return {};
}

// -- ObjectStore-backed Iceberg stream & file implementations -----------------

class ObjectRandomAccessSeekableInputStream final
  : public ice::SeekableInputStream {
public:
  explicit ObjectRandomAccessSeekableInputStream(
    std::shared_ptr<tenzir::ObjectRandomAccessFile> file)
    : file_{std::move(file)} {
    TENZIR_ASSERT(file_ != nullptr);
  }

  auto Position() const -> ice::Result<int64_t> override {
    auto pos = file_->Tell();
    if (not pos.ok()) {
      return std::unexpected{map_arrow_status(pos.status())};
    }
    return *pos;
  }

  auto Seek(int64_t position) -> ice::Status override {
    auto status = file_->Seek(position);
    if (not status.ok()) {
      return std::unexpected{map_arrow_status(status)};
    }
    return {};
  }

  auto Read(std::span<std::byte> out) -> ice::Result<int64_t> override {
    auto const size = to_int64_length(out.size());
    if (not size.has_value()) {
      return std::unexpected{size.error()};
    }
    auto res = file_->Read(*size, out.data());
    if (not res.ok()) {
      return std::unexpected{map_arrow_status(res.status())};
    }
    if (*res < 0 or *res > *size) {
      return ice::IOError("object input stream returned invalid byte count");
    }
    return *res;
  }

  auto ReadFully(int64_t position, std::span<std::byte> out)
    -> ice::Status override {
    if (position < 0) {
      return ice::InvalidArgument("cannot read from negative position {}",
                                  position);
    }
    auto const size = to_int64_length(out.size());
    if (not size.has_value()) {
      return std::unexpected{size.error()};
    }
    if (*size == 0) {
      return {};
    }
    if (position > std::numeric_limits<int64_t>::max() - *size) {
      return ice::InvalidArgument("read range starting at {} with length {} "
                                  "exceeds int64_t max",
                                  position, *size);
    }
#if ARROW_VERSION_MAJOR >= 25
    auto res
      = file_->ReadAt(position, *size, /*allow_short_read=*/false, out.data());
    if (not res.ok()) {
      return std::unexpected{map_arrow_status(res.status())};
    }
    if (*res != *size) {
      return ice::IOError("unexpected EOF reading at offset {}",
                          position + *res);
    }
    return {};
#else
    auto done = int64_t{0};
    while (done < *size) {
      auto const remaining = *size - done;
      auto res = file_->ReadAt(position + done, remaining, out.data() + done);
      if (not res.ok()) {
        return std::unexpected{map_arrow_status(res.status())};
      }
      if (*res <= 0) {
        return ice::IOError("unexpected EOF reading at offset {}",
                            position + done);
      }
      done += *res;
    }
    return {};
#endif
  }

  auto Close() -> ice::Status override {
    if (file_->closed()) {
      return {};
    }
    auto status = file_->Close();
    if (not status.ok()) {
      return std::unexpected{map_arrow_status(status)};
    }
    return {};
  }

private:
  std::shared_ptr<tenzir::ObjectRandomAccessFile> file_;
};

auto head_with_retry(storage::ObjectStore const& store, std::string_view key,
                     storage::RetryPolicy const& retry)
  -> tenzir::Result<storage::ObjectInfo, storage::Error> {
  return storage::detail::retry_sync(retry, storage::CallOptions{},
                                     /*allow_retry=*/true,
                                     [&](storage::CallOptions const& opts) {
                                       return store.head(key, opts);
                                     });
}

auto get_with_retry(storage::ObjectStore const& store, std::string_view key,
                    storage::GetOptions const& get_opts,
                    storage::RetryPolicy const& retry)
  -> tenzir::Result<storage::ObjectData, storage::Error> {
  return storage::detail::retry_sync(retry, storage::CallOptions{},
                                     /*allow_retry=*/true,
                                     [&](storage::CallOptions const& opts) {
                                       return store.get(key, get_opts, opts);
                                     });
}

/// Resolves a cloud input key with literal-first, percent-decoded fallback on
/// positive evidence (`not_found` for literal AND `ok` for decoded). Only
/// issues a `HEAD` probe here when the key contains `%`.
auto resolve_cloud_input_key(storage::ObjectStore const& store,
                             std::string const& literal_key,
                             storage::RetryPolicy const& retry)
  -> std::pair<std::string, Option<storage::ObjectInfo>> {
  if (literal_key.find('%') == std::string::npos) {
    return {literal_key, None{}};
  }
  auto const decoded = percent_decode_path(literal_key);
  if (decoded == literal_key) {
    return {literal_key, None{}};
  }
  auto lit_info = head_with_retry(store, literal_key, retry);
  if (lit_info.is_ok()) {
    return {literal_key, std::move(lit_info).unwrap()};
  }
  if (lit_info.unwrap_err().kind != storage::ErrorKind::not_found) {
    return {literal_key, None{}};
  }
  auto dec_info = head_with_retry(store, decoded, retry);
  if (dec_info.is_ok()) {
    return {decoded, std::move(dec_info).unwrap()};
  }
  return {literal_key, None{}};
}

class ObjectStoreInputFile final : public ice::InputFile {
public:
  ObjectStoreInputFile(Arc<storage::ObjectStore const> store,
                       std::string location, std::string key,
                       Option<storage::ObjectInfo> cached_info,
                       Option<int64_t> length_hint, storage::RetryPolicy retry)
    : store_{std::move(store)},
      location_{std::move(location)},
      key_{std::move(key)},
      cached_info_{std::move(cached_info)},
      length_hint_{length_hint},
      retry_{retry} {
  }

  auto location() const -> std::string_view override {
    return location_;
  }

  auto Size() const -> ice::Result<int64_t> override {
    {
      auto const lock = std::scoped_lock{mutex_};
      if (cached_info_) {
        return detail::narrow<int64_t>(cached_info_->size);
      }
    }
    if (length_hint_) {
      return *length_hint_;
    }
    auto res = head_with_retry(*store_, key_, retry_);
    if (res.is_err()) {
      return std::unexpected{map_storage_error(res.unwrap_err())};
    }
    auto info = std::move(res).unwrap();
    auto const sz = detail::narrow<int64_t>(info.size);
    {
      auto const lock = std::scoped_lock{mutex_};
      cached_info_ = std::move(info);
    }
    return sz;
  }

  auto open_random_access_file()
    -> ice::Result<std::shared_ptr<tenzir::ObjectRandomAccessFile>> {
    auto info = Option<storage::ObjectInfo>{None{}};
    {
      auto const lock = std::scoped_lock{mutex_};
      info = cached_info_;
    }
    if (not info) {
      // Always fetch real object metadata (`Tag` + authoritative size) even
      // when Iceberg supplied a manifest `length` hint so every ranged read in
      // `ObjectRandomAccessFile` is pinned with `If-Match` against torn reads.
      auto res = head_with_retry(*store_, key_, retry_);
      if (res.is_err()) {
        return std::unexpected{map_storage_error(res.unwrap_err())};
      }
      info = std::move(res).unwrap();
      auto const lock = std::scoped_lock{mutex_};
      cached_info_ = info;
    }
    return std::make_shared<tenzir::ObjectRandomAccessFile>(
      store_, std::move(*info), MetricsCounter{}, Meter{}, retry_);
  }

  auto Open()
    -> ice::Result<std::unique_ptr<ice::SeekableInputStream>> override {
    auto raf = open_random_access_file();
    if (not raf.has_value()) {
      return std::unexpected{std::move(raf).error()};
    }
    return std::make_unique<ObjectRandomAccessSeekableInputStream>(
      std::move(*raf));
  }

private:
  Arc<storage::ObjectStore const> store_;
  std::string location_;
  std::string key_;
  mutable std::mutex mutex_;
  mutable Option<storage::ObjectInfo> cached_info_;
  Option<int64_t> length_hint_;
  storage::RetryPolicy retry_;
};

class ObjectStorePositionOutputStream final : public ice::PositionOutputStream {
public:
  ObjectStorePositionOutputStream(Box<storage::ObjectWriter> writer,
                                  std::string location)
    : writer_{std::move(writer)}, location_{std::move(location)} {
  }

  ~ObjectStorePositionOutputStream() override {
    if (not closed_) {
      try {
        std::ignore = writer_->abort();
      } catch (...) {
        // Destructors must never throw.
      }
    }
  }

  ObjectStorePositionOutputStream(ObjectStorePositionOutputStream const&)
    = delete;
  auto operator=(ObjectStorePositionOutputStream const&)
    -> ObjectStorePositionOutputStream& = delete;

  auto Position() const -> ice::Result<int64_t> override {
    if (closed_) {
      return ice::IOError("operation on closed output stream: {}",
                          sanitize_storage_url(location_));
    }
    return pos_;
  }

  auto StoredLength() const -> ice::Result<int64_t> override {
    return pos_;
  }

  auto Write(std::span<std::byte const> data) -> ice::Status override {
    if (closed_) {
      return ice::IOError("operation on closed output stream: {}",
                          sanitize_storage_url(location_));
    }
    if (failed_) {
      return ice::IOError("output stream previously failed: {}",
                          sanitize_storage_url(location_));
    }
    if (data.empty()) {
      return {};
    }
    auto const len = to_int64_length(data.size());
    if (not len.has_value()) {
      return std::unexpected{len.error()};
    }
    auto res = writer_->write(data);
    if (res.is_err()) {
      failed_ = true;
      std::ignore = writer_->abort();
      return std::unexpected{map_storage_error(res.unwrap_err())};
    }
    pos_ += *len;
    return {};
  }

  auto Flush() -> ice::Status override {
    if (closed_) {
      return ice::IOError("operation on closed output stream: {}",
                          sanitize_storage_url(location_));
    }
    if (failed_) {
      return ice::IOError("output stream previously failed: {}",
                          sanitize_storage_url(location_));
    }
    return {};
  }

  auto Close() -> ice::Status override {
    if (closed_) {
      return {};
    }
    closed_ = true;
    if (failed_) {
      std::ignore = writer_->abort();
      return ice::IOError("cannot close failed output stream: {}",
                          sanitize_storage_url(location_));
    }
    auto res = writer_->commit();
    if (res.is_err()) {
      std::ignore = writer_->abort();
      return std::unexpected{map_storage_error(res.unwrap_err())};
    }
    return {};
  }

private:
  Box<storage::ObjectWriter> writer_;
  std::string location_;
  int64_t pos_ = 0;
  bool closed_ = false;
  bool failed_ = false;
};

class ObjectStoreOutputFile final : public ice::OutputFile {
public:
  ObjectStoreOutputFile(Arc<storage::ObjectStore const> store,
                        std::string location, std::string key,
                        storage::RetryPolicy retry)
    : store_{std::move(store)},
      location_{std::move(location)},
      key_{std::move(key)},
      retry_{retry} {
  }

  auto location() const -> std::string_view override {
    return location_;
  }

  auto Create()
    -> ice::Result<std::unique_ptr<ice::PositionOutputStream>> override {
    // Fail fast at Create() time if the object already exists, while also
    // passing `IfAbsent{}` to `open_write()` so concurrent writers cannot race
    // past this check. Under write-only IAM policies where `HEAD` returns 403,
    // fall through and let the atomic conditional write enforce `IfAbsent`.
    auto exists = head_with_retry(*store_, key_, retry_);
    if (exists.is_ok()) {
      return ice::AlreadyExists("file already exists: {}",
                                sanitize_storage_url(location_));
    }
    auto const err_kind = exists.unwrap_err().kind;
    if (err_kind != storage::ErrorKind::not_found
        and err_kind != storage::ErrorKind::forbidden) {
      return std::unexpected{map_storage_error(exists.unwrap_err())};
    }
    return open_stream(storage::IfAbsent{});
  }

  auto CreateOrOverwrite()
    -> ice::Result<std::unique_ptr<ice::PositionOutputStream>> override {
    return open_stream(storage::Unconditional{});
  }

private:
  auto open_stream(storage::PutCondition condition)
    -> ice::Result<std::unique_ptr<ice::PositionOutputStream>> {
    auto write_opts = storage::WriteOptions{
      .condition = std::move(condition),
      .retry = retry_,
    };
    auto writer = store_->open_write(key_, write_opts);
    if (writer.is_err()) {
      return std::unexpected{map_storage_error(writer.unwrap_err())};
    }
    return std::make_unique<ObjectStorePositionOutputStream>(
      std::move(writer).unwrap(), location_);
  }

  Arc<storage::ObjectStore const> store_;
  std::string location_;
  std::string key_;
  storage::RetryPolicy retry_;
};

auto build_production_client(CloudTarget const& target,
                             Properties const& properties)
  -> ice::Result<Arc<storage::ObjectStoreClient const>> {
  switch (target.provider) {
    case storage::Provider::s3: {
#if TENZIR_ENABLE_STORAGE_S3
      auto cfg = build_s3_config(properties);
      if (not cfg.has_value()) {
        return std::unexpected{std::move(cfg).error()};
      }
      auto client = storage::S3Client::make(std::move(*cfg));
      if (client.is_err()) {
        return std::unexpected{map_storage_error(client.unwrap_err())};
      }
      return Arc<storage::ObjectStoreClient const>{std::move(client).unwrap()};
#else
      TENZIR_UNUSED(properties);
      return ice::NotSupported("S3 storage support is not enabled in this "
                               "build");
#endif
    }
    case storage::Provider::gcs: {
#if TENZIR_ENABLE_STORAGE_GCS
      auto cfg = build_gcs_config(properties);
      if (not cfg.has_value()) {
        return std::unexpected{std::move(cfg).error()};
      }
      auto client = storage::GcsClient::make(std::move(*cfg));
      if (client.is_err()) {
        return std::unexpected{map_storage_error(client.unwrap_err())};
      }
      return Arc<storage::ObjectStoreClient const>{std::move(client).unwrap()};
#else
      TENZIR_UNUSED(properties);
      return ice::NotSupported("Google Cloud Storage support is not enabled in "
                               "this build");
#endif
    }
    case storage::Provider::azure: {
#if TENZIR_ENABLE_STORAGE_AZURE
      auto cfg = build_azure_config(target, properties);
      if (not cfg.has_value()) {
        return std::unexpected{std::move(cfg).error()};
      }
      auto client = storage::AzureBlobClient::make(std::move(*cfg));
      if (client.is_err()) {
        return std::unexpected{map_storage_error(client.unwrap_err())};
      }
      return Arc<storage::ObjectStoreClient const>{std::move(client).unwrap()};
#else
      TENZIR_UNUSED(properties);
      return ice::NotSupported("Azure storage support is not enabled in this "
                               "build");
#endif
    }
    case storage::Provider::memory:
      return ice::NotSupported("memory storage provider cannot be constructed "
                               "from URI properties");
  }
  TENZIR_UNREACHABLE();
}

} // namespace

// -- Credential side-table registries -----------------------------------------

auto register_aws_credentials(
  std::shared_ptr<Aws::Auth::AWSCredentialsProvider> provider) -> std::string {
  auto [mutex, providers] = aws_credentials_registry();
  auto handle = fmt::to_string(uuid::random());
  auto const lock = std::lock_guard{mutex};
  providers.emplace(handle, std::move(provider));
  return handle;
}

auto lookup_aws_credentials(std::string const& handle)
  -> std::shared_ptr<Aws::Auth::AWSCredentialsProvider> {
  auto [mutex, providers] = aws_credentials_registry();
  auto const lock = std::lock_guard{mutex};
  auto const it = providers.find(handle);
  return it == providers.end() ? nullptr : it->second;
}

auto unregister_aws_credentials(std::string const& handle) -> void {
  auto [mutex, providers] = aws_credentials_registry();
  auto const lock = std::lock_guard{mutex};
  providers.erase(handle);
}

auto register_gcs_token_provider(storage::GcsTokenProvider provider)
  -> std::string {
  auto [mutex, providers] = gcs_token_provider_registry();
  auto handle = fmt::to_string(uuid::random());
  auto const lock = std::lock_guard{mutex};
  providers.emplace(handle, std::move(provider));
  return handle;
}

auto lookup_gcs_token_provider(std::string const& handle)
  -> Option<storage::GcsTokenProvider> {
  auto [mutex, providers] = gcs_token_provider_registry();
  auto const lock = std::lock_guard{mutex};
  auto const it = providers.find(handle);
  return it == providers.end() ? Option<storage::GcsTokenProvider>{None{}}
                               : Option<storage::GcsTokenProvider>{it->second};
}

auto unregister_gcs_token_provider(std::string const& handle) -> void {
  auto [mutex, providers] = gcs_token_provider_registry();
  auto const lock = std::lock_guard{mutex};
  providers.erase(handle);
}

// -- URI & property helpers ---------------------------------------------------

auto percent_decode_path(std::string_view input) -> std::string {
  auto out = std::string{};
  out.reserve(input.size());
  for (auto i = size_t{0}; i < input.size(); ++i) {
    if (input[i] == '%' and i + 2 < input.size()) {
      auto const hi = hex_digit_value(input[i + 1]);
      auto const lo = hex_digit_value(input[i + 2]);
      if (hi >= 0 and lo >= 0) {
        out.push_back(static_cast<char>((hi << 4) | lo));
        i += 2;
        continue;
      }
    }
    out.push_back(input[i]);
  }
  return out;
}

auto parse_location(std::string_view location, ForceBackend force_backend)
  -> ice::Result<ParsedLocation> {
  if (location.empty()) {
    return ice::InvalidArgument("Iceberg file location must not be empty");
  }
  if (location.find('\0') != std::string_view::npos) {
    return ice::InvalidArgument("Iceberg file location must not contain NUL "
                                "bytes");
  }
  auto const raw_scheme = ice::LocationUtil::ParseScheme(location);
  if (raw_scheme.empty()) {
    if (force_backend == ForceBackend::s3) {
      return ice::NotSupported("forced S3 FileIO does not support bare local "
                               "paths");
    }
    return ParsedLocation{LocalTarget{
      .path = std::string{location},
      .has_scheme = false,
    }};
  }
  auto const scheme = detail::ascii_tolower(raw_scheme);
  auto const sep = location.find("://");
  if (sep != raw_scheme.size()) {
    return ice::InvalidArgument("malformed URI location: {}",
                                sanitize_storage_url(location));
  }
  if (force_backend == ForceBackend::s3) {
    // Forced S3 mode serves S3 schemes plus `gs://` (GCS S3-interop) only.
    if (not is_s3_scheme(scheme) and scheme != "gs") {
      return ice::NotSupported("forced S3 FileIO does not support URI scheme "
                               "'{}' in location '{}'",
                               scheme, sanitize_storage_url(location));
    }
    auto body = location.substr(sep + 3);
    if (auto const q = body.find_first_of("?#"); q != std::string_view::npos) {
      body = body.substr(0, q);
    }
    auto [bucket, key] = split_bucket_and_key(body);
    if (bucket.empty()) {
      return ice::InvalidArgument("S3 location must specify a bucket: {}",
                                  sanitize_storage_url(location));
    }
    if (key.empty()) {
      return ice::InvalidArgument("S3 location must specify an object key: {}",
                                  sanitize_storage_url(location));
    }
    return ParsedLocation{CloudTarget{
      .provider = storage::Provider::s3,
      .account = {},
      .service_url = {},
      .host = {},
      .custom_authority = {},
      .bucket = std::move(bucket),
      .key = std::move(key),
    }};
  }
  if (scheme == "file") {
    auto body = location.substr(sep + 3);
    if (auto const q = body.find_first_of("?#"); q != std::string_view::npos) {
      body = body.substr(0, q);
    }
    constexpr auto localhost = std::string_view{"localhost/"};
    if (body.size() >= localhost.size()
        and detail::ascii_icase_equal(body.substr(0, localhost.size()),
                                      localhost)) {
      body.remove_prefix(localhost.size() - 1);
    }
    if (body.empty()) {
      return ice::InvalidArgument("empty path in file:// location");
    }
    return ParsedLocation{LocalTarget{
      .path = std::string{body},
      .has_scheme = true,
    }};
  }
  if (is_s3_scheme(scheme)) {
    auto body = location.substr(sep + 3);
    if (auto const q = body.find_first_of("?#"); q != std::string_view::npos) {
      body = body.substr(0, q);
    }
    auto [bucket, key] = split_bucket_and_key(body);
    if (bucket.empty()) {
      return ice::InvalidArgument("S3 location must specify a bucket: {}",
                                  sanitize_storage_url(location));
    }
    if (key.empty()) {
      return ice::InvalidArgument("S3 location must specify an object key: {}",
                                  sanitize_storage_url(location));
    }
    return ParsedLocation{CloudTarget{
      .provider = storage::Provider::s3,
      .account = {},
      .service_url = {},
      .host = {},
      .custom_authority = {},
      .bucket = std::move(bucket),
      .key = std::move(key),
    }};
  }
  if (scheme == "gs") {
    auto body = location.substr(sep + 3);
    if (auto const q = body.find_first_of("?#"); q != std::string_view::npos) {
      body = body.substr(0, q);
    }
    auto [bucket, key] = split_bucket_and_key(body);
    if (bucket.empty()) {
      return ice::InvalidArgument("GCS location must specify a bucket: {}",
                                  sanitize_storage_url(location));
    }
    if (key.empty()) {
      return ice::InvalidArgument("GCS location must specify an object key: {}",
                                  sanitize_storage_url(location));
    }
    return ParsedLocation{CloudTarget{
      .provider = storage::Provider::gcs,
      .account = {},
      .service_url = {},
      .host = {},
      .custom_authority = {},
      .bucket = std::move(bucket),
      .key = std::move(key),
    }};
  }
  if (is_azure_scheme(scheme)
      or (scheme == "https" and is_azure_https_location(location))) {
    auto target = parse_azure_location_impl(location, scheme,
                                            /*allow_prefix_only=*/false);
    if (not target.has_value()) {
      return std::unexpected{std::move(target).error()};
    }
    return ParsedLocation{std::move(*target)};
  }
  return ice::NotSupported("unsupported URI scheme '{}' in location '{}'",
                           scheme, sanitize_storage_url(location));
}

auto build_s3_config(Properties const& properties)
  -> ice::Result<storage::S3Config> {
  if (auto valid = validate_s3_property_syntax(properties);
      not valid.has_value()) {
    return std::unexpected{std::move(valid).error()};
  }
  auto config = storage::S3Config{};
  // Static S3 properties (including vended STS credentials) take precedence
  // over a catalog-level live provider handle.
  auto const* const access_key = find_property(properties, "s3.access-key-id");
  auto const* const secret_key
    = find_property(properties, "s3.secret-access-key");
  auto const* const session_token
    = find_property(properties, "s3.session-token");
  if (access_key != nullptr and not access_key->empty()) {
    auto creds = storage::S3StaticCredentials{
      .access_key_id = *access_key,
      .secret_access_key = *secret_key,
    };
    if (session_token != nullptr and not session_token->empty()) {
      creds.session_token = *session_token;
    }
    config.credentials = std::move(creds);
  } else if (auto const* const handle
             = find_property(properties, aws_credentials_handle_property);
             handle != nullptr and not handle->empty()) {
    auto provider = lookup_aws_credentials(*handle);
    if (not provider) {
      return ice::IOError("stale AWS credentials provider handle");
    }
    config.credentials
      = storage::S3ProviderCredentials{.provider = std::move(provider)};
  } else if (auto const* const anon = find_property(properties, "s3.anonymous");
             anon != nullptr and parse_bool_property(*anon)) {
    config.credentials = storage::S3AnonymousCredentials{};
  }
  if (auto const* const region = find_property(properties, "client.region");
      region != nullptr and not region->empty()) {
    config.region = *region;
  } else if (auto const* const s3_region
             = find_property(properties, "s3.region");
             s3_region != nullptr and not s3_region->empty()) {
    config.region = *s3_region;
  }
  auto ssl_enabled = Option<bool>{None{}};
  if (auto const* const ssl = find_property(properties, "s3.ssl.enabled");
      ssl != nullptr and not ssl->empty()) {
    ssl_enabled = parse_bool_property(*ssl);
  }
  // Resolve configured or environment endpoint first, then apply explicit
  // `s3.ssl.enabled` authoritatively (upgrading `http://` when `true` and
  // downgrading `https://` when `false`).
  if (auto const* const endpoint = find_property(properties, "s3.endpoint");
      endpoint != nullptr and not endpoint->empty()) {
    config.endpoint = *endpoint;
  } else {
    apply_s3_env_endpoint(config);
  }
  if (config.endpoint and not config.endpoint->empty()) {
    auto value = std::string_view{*config.endpoint};
    auto parsed_scheme = Option<std::string>{None{}};
    if (auto const sep = value.find("://"); sep != std::string_view::npos) {
      auto s = detail::ascii_tolower(value.substr(0, sep));
      if (s != "http" and s != "https") {
        return ice::InvalidArgument("`s3.endpoint` must use http or https");
      }
      parsed_scheme = std::move(s);
      value.remove_prefix(sep + 3);
    }
    auto const final_scheme
      = ssl_enabled
          ? (*ssl_enabled ? std::string{"https"} : std::string{"http"})
          : parsed_scheme.value_or(std::string{"https"});
    config.endpoint = fmt::format("{}://{}", final_scheme, value);
  }
  if (auto const* const style
      = find_property(properties, "s3.path-style-access");
      style != nullptr and not style->empty()) {
    config.use_virtual_addressing = not parse_bool_property(*style);
  }
  if (auto const* const connect_ms
      = find_property(properties, "s3.connect-timeout-ms")) {
    auto const ms = parse_timeout_ms(*connect_ms);
    TENZIR_ASSERT(ms);
    config.connect_timeout = std::chrono::milliseconds{*ms};
  }
  if (auto const* const socket_ms
      = find_property(properties, "s3.socket-timeout-ms")) {
    auto const ms = parse_timeout_ms(*socket_ms);
    TENZIR_ASSERT(ms);
    config.request_timeout = std::chrono::milliseconds{*ms};
  }
  return config;
}

auto build_gcs_config(Properties const& properties)
  -> ice::Result<storage::GcsConfig> {
  auto config = storage::GcsConfig{};
  if (auto const* const host = find_nonempty_property(
        properties, {"gcs.service.host", "gcs.endpoint"})) {
    config.endpoint = *host;
  }
  if (auto const* const project = find_property(properties, "gcs.project-id");
      project != nullptr and not project->empty()) {
    config.project_id = *project;
  }
  // Vended static OAuth2 token takes precedence over catalog-level credentials.
  if (auto const* const token = find_property(properties, "gcs.oauth2.token");
      token != nullptr and not token->empty()) {
    auto access = storage::GcsAccessToken{.token = *token};
    if (auto const* const exp
        = find_property(properties, "gcs.oauth2.token-expires-at");
        exp != nullptr and not exp->empty()) {
      auto parsed = parse_epoch_millis(*exp);
      if (not parsed) {
        return ice::InvalidArgument("invalid `gcs.oauth2.token-expires-at` "
                                    "property: expected epoch milliseconds");
      }
      access.expiration = std::chrono::time_point_cast<duration>(*parsed);
    }
    config.credentials = std::move(access);
  } else if (auto const* const handle
             = find_property(properties, gcs_token_provider_handle_property);
             handle != nullptr and not handle->empty()) {
    auto provider = lookup_gcs_token_provider(*handle);
    if (not provider) {
      return ice::IOError("stale GCS token provider handle");
    }
    config.credentials = std::move(*provider);
  } else if (auto const* const key_json
             = find_property(properties, gcp_credentials_property);
             key_json != nullptr and not key_json->empty()) {
    config.credentials = storage::GcsServiceAccountJson{.json = *key_json};
  } else if (auto const* const no_auth
             = find_property(properties, "gcs.no-auth");
             no_auth != nullptr and parse_bool_property(*no_auth)) {
    config.credentials = storage::GcsAnonymousCredentials{};
  }
  // Enforce endpoint trust boundary: never transmit Google OAuth2/ADC/SA
  // credentials to an untrusted custom host (such as a malicious table
  // property override); custom endpoints are only permitted anonymously.
  if (config.endpoint and not is_trusted_gcs_endpoint(*config.endpoint)
      and not is<storage::GcsAnonymousCredentials>(config.credentials)) {
    return ice::InvalidArgument("refusing to send Google Cloud credentials to "
                                "untrusted custom GCS endpoint");
  }
  return config;
}

auto build_azure_config(CloudTarget const& target, Properties const& properties)
  -> ice::Result<storage::AzureConfig> {
  auto config = storage::AzureConfig{};
  auto account = target.account;
  if (account.empty()) {
    if (auto const* const prop = find_nonempty_property(
          properties, {"adls.account-name", "adls.auth.shared-key.account.name",
                       "adls.shared-key-account-name"})) {
      account = *prop;
    } else if (auto const env_acct = detail::getenv("AZURE_STORAGE_ACCOUNT");
               env_acct and not env_acct->empty()) {
      account = *env_acct;
    }
  }
  if (not account.empty()) {
    if (not is_valid_azure_account_name(account)) {
      return ice::InvalidArgument("invalid Azure storage account name");
    }
    config.account_name = account;
  }
  auto const* const explicit_endpoint
    = find_property(properties, "adls.endpoint");
  auto const has_explicit_endpoint
    = explicit_endpoint != nullptr and not explicit_endpoint->empty();
  auto enable_tls = Option<bool>{None{}};
  if (auto const* const tls = find_property(properties, "adls.enable-tls");
      tls != nullptr and not tls->empty()) {
    enable_tls = parse_bool_property(*tls);
  }
  if (has_explicit_endpoint) {
    config.service_url = *explicit_endpoint;
  } else if (not target.service_url.empty()) {
    config.service_url = target.service_url;
  } else if (not account.empty()) {
    config.service_url
      = fmt::format("https://{}.blob.core.windows.net", account);
  }
  if (config.service_url and not config.service_url->empty() and enable_tls) {
    auto value = std::string_view{*config.service_url};
    if (auto const sep = value.find("://"); sep != std::string_view::npos) {
      value.remove_prefix(sep + 3);
    }
    config.service_url
      = fmt::format("{}://{}", *enable_tls ? "https" : "http", value);
  }
  auto lookup_per_account = [&](std::string_view prefix) -> std::string const* {
    if (not target.host.empty()) {
      if (auto const* v = find_property(properties, fmt::format("{}.{}", prefix,
                                                                target.host));
          v != nullptr and not v->empty()) {
        return v;
      }
    }
    if (not account.empty()) {
      for (auto const suffix :
           {std::string_view{".dfs.core.windows.net"},
            std::string_view{".blob.core.windows.net"}, std::string_view{""}}) {
        if (auto const* v = find_property(
              properties, fmt::format("{}.{}{}", prefix, account, suffix));
            v != nullptr and not v->empty()) {
          return v;
        }
      }
    }
    if (auto const* v = find_property(properties, prefix);
        v != nullptr and not v->empty()) {
      return v;
    }
    return nullptr;
  };
  if (auto const* const sas = lookup_per_account("adls.sas-token")) {
    auto token = std::string_view{*sas};
    if (token.starts_with('?')) {
      token.remove_prefix(1);
    }
    config.credentials
      = storage::AzureSasTokenCredentials{.sas_token = std::string{token}};
  } else if (auto const* const conn
             = lookup_per_account("adls.connection-string")) {
    config.credentials
      = storage::AzureConnectionStringCredentials{.connection_string = *conn};
  } else if (auto const* const shared_key = find_nonempty_property(
               properties,
               {"adls.auth.shared-key.account.key",
                "adls.shared-key-account-key", "adls.account-key"})) {
    auto key_account = account;
    if (auto const* const explicit_name = find_nonempty_property(
          properties, {"adls.auth.shared-key.account.name", "adls.shared-key-"
                                                            "account-name"})) {
      key_account = *explicit_name;
    }
    if (key_account.empty()) {
      return ice::InvalidArgument("Azure shared-key authentication requires an "
                                  "account name");
    }
    if (not is_valid_azure_account_name(key_account)) {
      return ice::InvalidArgument("invalid Azure storage account name");
    }
    config.account_name = key_account;
    if (not config.service_url or config.service_url->empty()) {
      config.service_url
        = fmt::format("{}://{}.blob.core.windows.net",
                      enable_tls == false ? "http" : "https", key_account);
    }
    config.credentials = storage::AzureSharedKeyCredentials{
      .account_name = std::move(key_account),
      .account_key = *shared_key,
    };
  } else if (auto const* const tenant
             = find_property(properties, "adls.tenant-id");
             tenant != nullptr and not tenant->empty()) {
    auto const* const client_id = find_property(properties, "adls.client-id");
    auto const* const client_secret
      = find_property(properties, "adls.client-secret");
    if (client_id == nullptr or client_id->empty() or client_secret == nullptr
        or client_secret->empty()) {
      return ice::InvalidArgument("Azure service-principal properties require "
                                  "`adls.tenant-id`, `adls.client-id`, and "
                                  "`adls.client-secret`");
    }
    auto resolved = ResolvedAzureAuth{
      .tenant_id = *tenant,
      .client_id = *client_id,
      .client_secret = *client_secret,
      .scope = "https://storage.azure.com/.default",
      .authority = "https://login.microsoftonline.com",
      .web_identity = None{},
    };
    if (auto const* const auth = find_property(properties, "adls.authority");
        auth != nullptr and not auth->empty()) {
      if (not is_trusted_entra_authority(*auth)) {
        return ice::InvalidArgument("untrusted `adls.authority` URL; "
                                    "expected a Microsoft Entra HTTPS "
                                    "authority");
      }
      auto normalized = *auth;
      while (normalized.ends_with('/')) {
        normalized.pop_back();
      }
      resolved.authority = std::move(normalized);
    }
    auto cred = make_azure_token_credential(resolved);
    if (not cred) {
      return ice::AuthenticationFailed("failed to construct Azure token "
                                       "credential: {}",
                                       fmt::to_string(cred.error()));
    }
    config.credentials
      = storage::AzureTokenProviderCredentials{.credential = std::move(*cred)};
  } else if (auto const* const anon
             = find_property(properties, "adls.anonymous");
             anon != nullptr and parse_bool_property(*anon)) {
    config.credentials = storage::AzureAnonymousCredentials{};
  }
  // Enforce custom-host trust boundary: a location naming a non-standard Azure
  // host requires explicit matching `adls.endpoint`, an explicit connection
  // string, or anonymous access. Never transmit ambient or Entra bearer tokens
  // to an untrusted custom host.
  if (not target.custom_authority.empty()) {
    auto const endpoint_matches
      = has_explicit_endpoint
        and extract_authority_host_port(*explicit_endpoint)
              == target.custom_authority;
    if (not endpoint_matches
        and not is<storage::AzureConnectionStringCredentials>(
          config.credentials)
        and not is<storage::AzureAnonymousCredentials>(config.credentials)) {
      return ice::InvalidArgument("custom Azure host requires explicit "
                                  "matching `adls.endpoint` configuration");
    }
  }
  if (config.service_url and not config.service_url->empty()
      and not is_trusted_azure_endpoint(*config.service_url)) {
    if (is<storage::AzureDefaultCredentials>(config.credentials)
        or is<storage::AzureTokenProviderCredentials>(config.credentials)) {
      return ice::InvalidArgument("refusing to send Azure identity credentials "
                                  "to untrusted custom endpoint");
    }
    auto const is_standard_uri
      = not target.host.empty() and target.custom_authority.empty();
    auto const is_loopback = is_loopback_endpoint(*config.service_url);
    if (is<storage::AzureSasTokenCredentials>(config.credentials)
        and not(not is_standard_uri and is_loopback)) {
      return ice::InvalidArgument("refusing to send Azure SAS token to "
                                  "untrusted custom endpoint");
    }
    if (is<storage::AzureSharedKeyCredentials>(config.credentials)
        and (is_standard_uri
             or not(not target.custom_authority.empty()
                    and has_explicit_endpoint
                    and extract_authority_host_port(*explicit_endpoint)
                          == target.custom_authority))) {
      return ice::InvalidArgument("refusing to send Azure shared key to "
                                  "untrusted custom endpoint");
    }
  }
  apply_azure_proxy(config);
  return config;
}

// -- ObjectStoreFileIO implementation -----------------------------------------

struct ObjectStoreFileIO::State {
  struct CredentialSlot {
    std::string canonical_prefix;
    Properties merged_properties;
    Option<std::chrono::system_clock::time_point> expires_at;
  };

  struct ClientKey {
    size_t slot_index = 0; // 0 = default, 1..N = vended slot index + 1
    storage::Provider provider = storage::Provider::s3;
    std::string scope; // empty for S3/GCS, account|service_url|host for Azure

    friend auto operator==(ClientKey const&, ClientKey const&) -> bool
      = default;
    friend auto operator<=>(ClientKey const&, ClientKey const&) = default;
  };

  struct StoreKey {
    uint64_t generation = 0;
    size_t slot_index = 0;
    storage::Provider provider = storage::Provider::s3;
    std::string scope;
    std::string bucket;

    friend auto operator==(StoreKey const&, StoreKey const&) -> bool = default;
    friend auto operator<=>(StoreKey const&, StoreKey const&) = default;
  };

  Properties default_properties;
  ObjectStoreFileIOOptions options;
  mutable std::shared_mutex mutex;
  mutable std::mutex refresh_mutex;
  uint64_t generation = 0;
  std::vector<ice::StorageCredential> credentials;
  std::vector<CredentialSlot> slots;
  std::shared_ptr<ice::StorageCredentialProvider> provider;
  Option<std::chrono::steady_clock::time_point> last_refresh_attempt = None{};
  std::map<ClientKey, Arc<storage::ObjectStoreClient const>> clients;

  auto match_slot_in(std::vector<CredentialSlot> const& candidate_slots,
                     std::string_view location) const
    -> std::tuple<size_t, Properties,
                  Option<std::chrono::system_clock::time_point>> {
    if (candidate_slots.empty()) {
      return {0, default_properties, None{}};
    }
    auto const canonical
      = canonicalize_uri_for_prefix(location, options.force_backend);
    auto best_slot = size_t{0};
    auto best_len = size_t{0};
    for (auto i = size_t{0}; i < candidate_slots.size(); ++i) {
      auto const& prefix = candidate_slots[i].canonical_prefix;
      if (prefix.size() > best_len and canonical.starts_with(prefix)) {
        best_len = prefix.size();
        best_slot = i + 1;
      }
    }
    if (best_slot == 0) {
      return {0, default_properties, None{}};
    }
    auto const& slot = candidate_slots[best_slot - 1];
    return {best_slot, slot.merged_properties, slot.expires_at};
  }

  auto build_slots(std::vector<ice::StorageCredential> const& creds) const
    -> ice::Result<std::vector<CredentialSlot>> {
    auto new_slots = std::vector<CredentialSlot>{};
    new_slots.reserve(creds.size());
    for (auto const& cred : creds) {
      if (auto valid = cred.Validate(); not valid.has_value()) {
        return std::unexpected{std::move(valid).error()};
      }
      auto merged = merge_properties(default_properties, cred.config);
      if (auto valid = validate_s3_property_syntax(merged);
          not valid.has_value()) {
        return std::unexpected{std::move(valid).error()};
      }
      new_slots.push_back(CredentialSlot{
        .canonical_prefix
        = canonicalize_uri_for_prefix(cred.prefix, options.force_backend),
        .merged_properties = std::move(merged),
        .expires_at = extract_credential_expiry(cred.config),
      });
    }
    return new_slots;
  }

  /// Installs `creds`. When `expected_generation` is set, swaps only if the
  /// current generation still matches (preventing a slow refresh from
  /// overwriting a newer concurrent `SetStorageCredentials` install).
  auto install_credentials(std::vector<ice::StorageCredential> const& creds,
                           Option<uint64_t> expected_generation = None{})
    -> ice::Status {
    auto built = build_slots(creds);
    if (not built.has_value()) {
      return std::unexpected{std::move(built).error()};
    }
    auto new_slots = std::move(*built);
    auto new_creds = creds;
    auto retired_clients
      = std::map<ClientKey, Arc<storage::ObjectStoreClient const>>{};
    auto retired_slots = std::vector<CredentialSlot>{};
    auto retired_creds = std::vector<ice::StorageCredential>{};
    {
      auto const lock = std::unique_lock{mutex};
      if (expected_generation and generation != *expected_generation) {
        return {};
      }
      retired_clients.swap(clients);
      retired_slots.swap(slots);
      retired_creds.swap(credentials);
      slots = std::move(new_slots);
      credentials = std::move(new_creds);
      ++generation;
    }
    // Retired clients and generations destruct here, outside `mutex`.
    return {};
  }

  auto try_refresh_once(uint64_t seen_generation, std::string_view location,
                        std::chrono::system_clock::time_point expires_at)
    -> ice::Status {
    auto refresh_provider = std::shared_ptr<ice::StorageCredentialProvider>{};
    {
      auto const lock = std::shared_lock{mutex};
      refresh_provider = provider;
    }
    auto const now_sys = std::chrono::system_clock::now();
    auto const expired = now_sys >= expires_at;
    if (not refresh_provider) {
      if (expired) {
        return ice::AuthenticationFailed("vended storage credentials have "
                                         "expired");
      }
      return {};
    }
    auto const refresh_lock = std::scoped_lock{refresh_mutex};
    {
      auto const lock = std::unique_lock{mutex};
      if (generation != seen_generation) {
        // Another caller already updated credentials.
        return {};
      }
      auto const now_steady = std::chrono::steady_clock::now();
      if (not expired and last_refresh_attempt
          and now_steady - *last_refresh_attempt < options.refresh_cooldown) {
        return {};
      }
      last_refresh_attempt = now_steady;
    }
    auto refreshed = refresh_provider->Load();
    if (not refreshed.has_value()) {
      auto const category = categorize_iceberg_error(refreshed.error().kind);
      if (std::chrono::system_clock::now() < expires_at) {
        TENZIR_WARN("iceberg: failed to refresh vended storage credentials "
                    "({}); continuing with current token until expiry",
                    category);
        return {};
      }
      return ice::AuthenticationFailed("failed to refresh expired vended "
                                       "storage credentials ({})",
                                       category);
    }
    auto built = build_slots(*refreshed);
    if (not built.has_value()) {
      return ice::AuthenticationFailed("refreshed vended storage credentials "
                                       "are invalid");
    }
    auto const [refreshed_slot, refreshed_props, refreshed_exp]
      = match_slot_in(*built, location);
    TENZIR_UNUSED(refreshed_slot, refreshed_props);
    if (refreshed_exp and std::chrono::system_clock::now() >= *refreshed_exp) {
      return ice::AuthenticationFailed("refreshed vended storage credentials "
                                       "are already expired");
    }
    return install_credentials(*refreshed, seen_generation);
  }

  auto resolve_store_keyed(std::string_view location, CloudTarget const& target)
    -> ice::Result<std::pair<StoreKey, Arc<storage::ObjectStore const>>> {
    auto attempted_refresh = false;
    auto const scope = target.provider == storage::Provider::azure
                         ? fmt::format("{}|{}|{}", target.account,
                                       target.service_url, target.host)
                         : std::string{};
    while (true) {
      auto gen = uint64_t{0};
      auto slot_index = size_t{0};
      auto props = Properties{};
      auto expires_at = Option<std::chrono::system_clock::time_point>{None{}};
      auto has_provider = false;
      auto cached_client
        = Option<Arc<storage::ObjectStoreClient const>>{None{}};
      {
        auto const lock = std::shared_lock{mutex};
        gen = generation;
        has_provider = provider != nullptr;
        std::tie(slot_index, props, expires_at)
          = match_slot_in(slots, location);
        if (not options.store_factory) {
          auto const lookup_key = ClientKey{
            .slot_index = slot_index,
            .provider = target.provider,
            .scope = scope,
          };
          if (auto const it = clients.find(lookup_key); it != clients.end()) {
            cached_client = it->second;
          }
        }
      }
      if (expires_at) {
        auto const now = std::chrono::system_clock::now();
        auto const expired = now >= *expires_at;
        auto const in_margin = now + options.refresh_margin >= *expires_at;
        if (in_margin and not attempted_refresh) {
          attempted_refresh = true;
          if (auto status = try_refresh_once(gen, location, *expires_at);
              not status.has_value()) {
            return std::unexpected{std::move(status).error()};
          }
          auto const lock = std::shared_lock{mutex};
          if (generation != gen) {
            continue;
          }
        } else if (expired) {
          TENZIR_UNUSED(has_provider);
          return ice::AuthenticationFailed("vended storage credentials have "
                                           "expired");
        }
      }
      if (cached_client) {
        return std::pair{
          StoreKey{gen, slot_index, target.provider, scope, target.bucket},
          (*cached_client)->bucket(target.bucket),
        };
      }
      if (options.store_factory) {
        auto store = options.store_factory(target, props);
        if (not store.has_value()) {
          return std::unexpected{std::move(store).error()};
        }
        return std::pair{
          StoreKey{gen, slot_index, target.provider, scope, target.bucket},
          std::move(*store),
        };
      }
      // Build client outside `mutex` so network/IMDS calls never stall other
      // threads.
      auto built = build_production_client(target, props);
      if (not built.has_value()) {
        return std::unexpected{std::move(built).error()};
      }
      auto const insert_key = ClientKey{
        .slot_index = slot_index,
        .provider = target.provider,
        .scope = scope,
      };
      auto cached = Arc<storage::ObjectStoreClient const>{std::move(*built)};
      auto discarded = Option<Arc<storage::ObjectStoreClient const>>{None{}};
      {
        auto const lock = std::unique_lock{mutex};
        if (generation != gen) {
          discarded = std::move(cached);
        } else {
          auto [it, inserted] = clients.try_emplace(insert_key, cached);
          if (not inserted) {
            discarded = std::move(cached);
          }
          return std::pair{
            StoreKey{gen, slot_index, target.provider, scope, target.bucket},
            it->second->bucket(target.bucket),
          };
        }
      }
      // `discarded` destructs outside `mutex` before retrying.
    }
  }

  auto resolve_store(std::string_view location, CloudTarget const& target)
    -> ice::Result<Arc<storage::ObjectStore const>> {
    auto resolved = resolve_store_keyed(location, target);
    if (not resolved.has_value()) {
      return std::unexpected{std::move(resolved).error()};
    }
    return std::move(resolved->second);
  }

  /// Attempts a bounded, coalesced credential refresh after a backend rejects
  /// a request with `storage::ErrorKind::unauthenticated` or
  /// `storage::ErrorKind::forbidden` (e.g., clock skew, server-side rotation,
  /// or S3/Azure 403 responses for expired temporary credentials). Returns true
  /// iff the installed credential generation advanced.
  auto try_refresh_on_auth_error(uint64_t seen_generation,
                                 std::string_view location) -> bool {
    auto refresh_provider = std::shared_ptr<ice::StorageCredentialProvider>{};
    {
      auto const lock = std::shared_lock{mutex};
      if (generation != seen_generation) {
        return true;
      }
      refresh_provider = provider;
    }
    if (not refresh_provider) {
      return false;
    }
    auto const refresh_lock = std::scoped_lock{refresh_mutex};
    {
      auto const lock = std::unique_lock{mutex};
      if (generation != seen_generation) {
        return true;
      }
      auto const now_steady = std::chrono::steady_clock::now();
      if (last_refresh_attempt
          and now_steady - *last_refresh_attempt < options.refresh_cooldown) {
        return false;
      }
      last_refresh_attempt = now_steady;
    }
    auto refreshed = refresh_provider->Load();
    if (not refreshed.has_value()) {
      TENZIR_WARN("iceberg: failed to refresh vended storage credentials "
                  "after authentication error ({})",
                  categorize_iceberg_error(refreshed.error().kind));
      return false;
    }
    auto built = build_slots(*refreshed);
    if (not built.has_value()) {
      TENZIR_WARN("iceberg: refreshed vended storage credentials after "
                  "authentication error are invalid");
      return false;
    }
    auto const [refreshed_slot, refreshed_props, refreshed_exp]
      = match_slot_in(*built, location);
    TENZIR_UNUSED(refreshed_slot, refreshed_props);
    if (refreshed_exp and std::chrono::system_clock::now() >= *refreshed_exp) {
      TENZIR_WARN("iceberg: refreshed vended storage credentials after "
                  "authentication error are already expired");
      return false;
    }
    auto installed = install_credentials(*refreshed, seen_generation);
    if (not installed.has_value()) {
      return false;
    }
    auto const lock = std::shared_lock{mutex};
    return generation != seen_generation;
  }

  /// Dynamic `storage::ObjectStore` view that resolves credentials live on
  /// every storage request, so already-open input streams (e.g., long-lived
  /// Parquet `ObjectRandomAccessFile` readers under downstream backpressure)
  /// seamlessly observe credential rotations and proactive or reactive
  /// refreshes across vended-credential expiry.
  class LiveObjectStore final : public storage::ObjectStore {
  public:
    LiveObjectStore(Arc<State> state, std::string location, CloudTarget target)
      : state_{std::move(state)},
        location_{std::move(location)},
        target_{std::move(target)} {
    }

    auto provider() const -> storage::Provider override {
      return target_.provider;
    }

    auto describe(std::string_view key = {}) const -> std::string override {
      if (key.empty() or key == target_.key) {
        return sanitize_storage_url(location_);
      }
      return fmt::format("{}://{}/{}", to_string(target_.provider),
                         target_.bucket, key);
    }

    auto
    head(std::string_view key, storage::CallOptions const& options = {}) const
      -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
      return with_live_store(storage::Op::head, options,
                             [&](storage::ObjectStore const& store) {
                               return store.head(key, options);
                             });
    }

    auto get(std::string_view key, storage::GetOptions const& get_options = {},
             storage::CallOptions const& options = {}) const
      -> tenzir::Result<storage::ObjectData, storage::Error> override {
      return with_live_store(storage::Op::get, options,
                             [&](storage::ObjectStore const& store) {
                               return store.get(key, get_options, options);
                             });
    }

    auto open_read(std::string_view key,
                   storage::ReadOptions const& read_options = {},
                   storage::CallOptions const& options = {}) const
      -> tenzir::Result<Box<storage::ObjectReader>, storage::Error> override {
      return with_live_store(storage::Op::open_read, options,
                             [&](storage::ObjectStore const& store) {
                               return store.open_read(key, read_options,
                                                      options);
                             });
    }

    auto put(std::string_view key, std::span<std::byte const> bytes,
             storage::PutOptions const& put_options = {},
             storage::CallOptions const& options = {}) const
      -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
      return with_live_store(
        storage::Op::put, options, [&](storage::ObjectStore const& store) {
          return store.put(key, bytes, put_options, options);
        });
    }

    auto open_write(std::string_view key,
                    storage::WriteOptions const& write_options = {},
                    storage::CallOptions const& options = {}) const
      -> tenzir::Result<Box<storage::ObjectWriter>, storage::Error> override {
      return with_live_store(storage::Op::open_write, options,
                             [&](storage::ObjectStore const& store) {
                               return store.open_write(key, write_options,
                                                       options);
                             });
    }

    auto list(storage::ListOptions const& list_options = {},
              storage::CallOptions const& options = {}) const
      -> tenzir::Result<storage::ListPage, storage::Error> override {
      return with_live_store(storage::Op::list, options,
                             [&](storage::ObjectStore const& store) {
                               return store.list(list_options, options);
                             });
    }

    auto
    remove(std::string_view key, storage::CallOptions const& options = {}) const
      -> tenzir::Result<void, storage::Error> override {
      return with_live_store(storage::Op::remove, options,
                             [&](storage::ObjectStore const& store) {
                               return store.remove(key, options);
                             });
    }

    auto remove_many(std::span<std::string const> keys,
                     storage::CallOptions const& options = {}) const
      -> tenzir::Result<void, storage::Error> override {
      return with_live_store(storage::Op::remove_many, options,
                             [&](storage::ObjectStore const& store) {
                               return store.remove_many(keys, options);
                             });
    }

    auto copy(std::string_view src_key, std::string_view dst_key,
              storage::CallOptions const& options = {}) const
      -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
      return with_live_store(storage::Op::copy, options,
                             [&](storage::ObjectStore const& store) {
                               return store.copy(src_key, dst_key, options);
                             });
    }

  private:
    template <class Fn>
    auto with_live_store(storage::Op op, storage::CallOptions const& options,
                         Fn&& fn) const
      -> std::invoke_result_t<Fn&, storage::ObjectStore const&> {
      if (options.cancel_token.isCancellationRequested()) {
        return Err{storage::Error{
          .kind = storage::ErrorKind::cancelled,
          .provider = target_.provider,
          .op = op,
          .location = sanitize_storage_url(location_),
          .detail = "operation cancelled",
        }};
      }
      auto resolved = state_->resolve_store_keyed(location_, target_);
      if (not resolved.has_value()) {
        return Err{map_iceberg_error_to_storage_error(
          resolved.error(), target_.provider, op, location_)};
      }
      auto res = fn(*resolved->second);
      if (res.is_err()
          and (res.unwrap_err().kind == storage::ErrorKind::unauthenticated
               or res.unwrap_err().kind == storage::ErrorKind::forbidden)) {
        if (options.cancel_token.isCancellationRequested()) {
          return Err{storage::Error{
            .kind = storage::ErrorKind::cancelled,
            .provider = target_.provider,
            .op = op,
            .location = sanitize_storage_url(location_),
            .detail = "operation cancelled",
          }};
        }
        if (state_->try_refresh_on_auth_error(resolved->first.generation,
                                              location_)) {
          auto next = state_->resolve_store_keyed(location_, target_);
          if (not next.has_value()) {
            return Err{map_iceberg_error_to_storage_error(
              next.error(), target_.provider, op, location_)};
          }
          return fn(*next->second);
        }
      }
      return res;
    }

    mutable Arc<State> state_;
    std::string location_;
    CloudTarget target_;
  };

  static auto
  make_live_store(Arc<State> self, std::string location, CloudTarget target)
    -> Arc<storage::ObjectStore const> {
    return Arc<LiveObjectStore const>{
      std::in_place,
      std::move(self),
      std::move(location),
      std::move(target),
    };
  }
};

auto ObjectStoreFileIO::make(Properties properties,
                             ObjectStoreFileIOOptions options)
  -> ice::Result<std::unique_ptr<ObjectStoreFileIO>> {
  if (auto valid = validate_s3_property_syntax(properties);
      not valid.has_value()) {
    return std::unexpected{std::move(valid).error()};
  }
  auto state = Arc<State>{std::in_place};
  state->default_properties = std::move(properties);
  state->options = std::move(options);
  return std::unique_ptr<ObjectStoreFileIO>{
    new ObjectStoreFileIO{std::move(state)}};
}

ObjectStoreFileIO::ObjectStoreFileIO(Arc<State> state)
  : state_{std::move(state)} {
}

ObjectStoreFileIO::~ObjectStoreFileIO() = default;

auto ObjectStoreFileIO::NewInputFile(std::string file_location)
  -> ice::Result<std::unique_ptr<ice::InputFile>> {
  auto parsed = parse_location(file_location, state_->options.force_backend);
  if (not parsed.has_value()) {
    return std::unexpected{std::move(parsed).error()};
  }
  return match(
    std::move(*parsed),
    [&](LocalTarget&& local) -> ice::Result<std::unique_ptr<ice::InputFile>> {
      auto resolved = resolve_local_input_path(local);
      return std::make_unique<LocalInputFile>(std::move(file_location),
                                              std::move(resolved), None{});
    },
    [&](CloudTarget&& cloud) -> ice::Result<std::unique_ptr<ice::InputFile>> {
      auto initial = state_->resolve_store(file_location, cloud);
      if (not initial.has_value()) {
        return std::unexpected{std::move(initial).error()};
      }
      auto key = cloud.key;
      auto [resolved_key, cached_info]
        = resolve_cloud_input_key(**initial, key, state_->options.retry);
      auto live_store
        = State::make_live_store(state_, file_location, std::move(cloud));
      return std::make_unique<ObjectStoreInputFile>(
        std::move(live_store), std::move(file_location),
        std::move(resolved_key), std::move(cached_info), None{},
        state_->options.retry);
    });
}

auto ObjectStoreFileIO::NewInputFile(std::string file_location, size_t length)
  -> ice::Result<std::unique_ptr<ice::InputFile>> {
  auto const size = to_int64_length(length);
  if (not size.has_value()) {
    return std::unexpected{size.error()};
  }
  auto parsed = parse_location(file_location, state_->options.force_backend);
  if (not parsed.has_value()) {
    return std::unexpected{std::move(parsed).error()};
  }
  return match(
    std::move(*parsed),
    [&](LocalTarget&& local) -> ice::Result<std::unique_ptr<ice::InputFile>> {
      auto resolved = resolve_local_input_path(local);
      return std::make_unique<LocalInputFile>(std::move(file_location),
                                              std::move(resolved), *size);
    },
    [&](CloudTarget&& cloud) -> ice::Result<std::unique_ptr<ice::InputFile>> {
      auto initial = state_->resolve_store(file_location, cloud);
      if (not initial.has_value()) {
        return std::unexpected{std::move(initial).error()};
      }
      auto key = cloud.key;
      auto [resolved_key, cached_info]
        = resolve_cloud_input_key(**initial, key, state_->options.retry);
      auto live_store
        = State::make_live_store(state_, file_location, std::move(cloud));
      return std::make_unique<ObjectStoreInputFile>(
        std::move(live_store), std::move(file_location),
        std::move(resolved_key), std::move(cached_info), *size,
        state_->options.retry);
    });
}

auto ObjectStoreFileIO::NewOutputFile(std::string file_location)
  -> ice::Result<std::unique_ptr<ice::OutputFile>> {
  auto parsed = parse_location(file_location, state_->options.force_backend);
  if (not parsed.has_value()) {
    return std::unexpected{std::move(parsed).error()};
  }
  return match(
    std::move(*parsed),
    [&](LocalTarget&& local) -> ice::Result<std::unique_ptr<ice::OutputFile>> {
      return std::make_unique<LocalOutputFile>(std::move(file_location),
                                               std::move(local.path));
    },
    [&](CloudTarget&& cloud) -> ice::Result<std::unique_ptr<ice::OutputFile>> {
      auto initial = state_->resolve_store(file_location, cloud);
      if (not initial.has_value()) {
        return std::unexpected{std::move(initial).error()};
      }
      auto key = cloud.key;
      auto live_store
        = State::make_live_store(state_, file_location, std::move(cloud));
      return std::make_unique<ObjectStoreOutputFile>(std::move(live_store),
                                                     std::move(file_location),
                                                     std::move(key),
                                                     state_->options.retry);
    });
}

// NOLINTBEGIN(custom-prefer-option): iceberg::FileIO override signature.
auto ObjectStoreFileIO::ReadFile(std::string const& file_location,
                                 std::optional<size_t> length)
  -> ice::Result<std::string> {
  // NOLINTEND(custom-prefer-option)
  auto parsed = parse_location(file_location, state_->options.force_backend);
  if (not parsed.has_value()) {
    return std::unexpected{std::move(parsed).error()};
  }
  if (is<LocalTarget>(*parsed)) {
    return ice::FileIO::ReadFile(file_location, length);
  }
  auto cloud = std::move(as<CloudTarget>(*parsed));
  auto const key = cloud.key;
  auto store = State::make_live_store(state_, file_location, std::move(cloud));
  auto const& retry = state_->options.retry;
  auto const decoded
    = key.find('%') != std::string::npos ? percent_decode_path(key) : key;
  auto const can_fallback = decoded != key;
  if (not length.has_value()) {
    auto res = get_with_retry(*store, key, storage::GetOptions{}, retry);
    if (res.is_ok()) {
      return std::move(res).unwrap().bytes;
    }
    if (can_fallback
        and res.unwrap_err().kind == storage::ErrorKind::not_found) {
      auto fallback
        = get_with_retry(*store, decoded, storage::GetOptions{}, retry);
      if (fallback.is_ok()) {
        return std::move(fallback).unwrap().bytes;
      }
    }
    return std::unexpected{map_storage_error(res.unwrap_err())};
  }
  auto const size = to_int64_length(*length);
  if (not size.has_value()) {
    return std::unexpected{size.error()};
  }
  if (*length == 0) {
    auto lit_head = head_with_retry(*store, key, retry);
    if (lit_head.is_ok()) {
      return std::string{};
    }
    if (can_fallback
        and lit_head.unwrap_err().kind == storage::ErrorKind::not_found) {
      auto dec_head = head_with_retry(*store, decoded, retry);
      if (dec_head.is_ok()) {
        return std::string{};
      }
    }
    return std::unexpected{map_storage_error(lit_head.unwrap_err())};
  }
  auto const get_opts = storage::GetOptions{
    .range = storage::ByteRange{
      .offset = 0,
      .length = static_cast<uint64_t>(*length),
    },
  };
  auto res = get_with_retry(*store, key, get_opts, retry);
  if (res.is_err() and can_fallback
      and res.unwrap_err().kind == storage::ErrorKind::not_found) {
    auto fallback = get_with_retry(*store, decoded, get_opts, retry);
    if (fallback.is_ok()) {
      res = std::move(fallback);
    }
  }
  if (res.is_err()) {
    return std::unexpected{map_storage_error(res.unwrap_err())};
  }
  auto bytes = std::move(res).unwrap().bytes;
  if (bytes.size() != *length) {
    return ice::IOError("unexpected EOF reading {} bytes from `{}` (got {})",
                        *length, sanitize_storage_url(file_location),
                        bytes.size());
  }
  return bytes;
}

auto ObjectStoreFileIO::WriteFile(std::string const& file_location,
                                  std::string_view content) -> ice::Status {
  auto parsed = parse_location(file_location, state_->options.force_backend);
  if (not parsed.has_value()) {
    return std::unexpected{std::move(parsed).error()};
  }
  if (is<LocalTarget>(*parsed)) {
    return ice::FileIO::WriteFile(file_location, content);
  }
  auto cloud = std::move(as<CloudTarget>(*parsed));
  auto const key = cloud.key;
  auto store = State::make_live_store(state_, file_location, std::move(cloud));
  auto const put_opts = storage::PutOptions{
    .condition = storage::Unconditional{},
  };
  auto res = storage::detail::retry_sync(
    state_->options.retry, storage::CallOptions{}, /*allow_retry=*/true,
    [&](storage::CallOptions const& opts) {
      return store->put(key, content, put_opts, opts);
    });
  if (res.is_err()) {
    return std::unexpected{map_storage_error(res.unwrap_err())};
  }
  return {};
}

auto ObjectStoreFileIO::DeleteFile(std::string const& file_location)
  -> ice::Status {
  auto parsed = parse_location(file_location, state_->options.force_backend);
  if (not parsed.has_value()) {
    return std::unexpected{std::move(parsed).error()};
  }
  return match(
    std::move(*parsed),
    [&](LocalTarget&& local) -> ice::Status {
      return delete_local_file(local.path, file_location);
    },
    [&](CloudTarget&& cloud) -> ice::Status {
      auto const key = cloud.key;
      auto store
        = State::make_live_store(state_, file_location, std::move(cloud));
      auto res = storage::detail::retry_sync(
        state_->options.retry, storage::CallOptions{}, /*allow_retry=*/true,
        [&](storage::CallOptions const& opts) {
          return store->remove(key, opts);
        });
      if (res.is_err()) {
        return std::unexpected{map_storage_error(res.unwrap_err())};
      }
      return {};
    });
}

auto ObjectStoreFileIO::DeleteFiles(
  std::vector<std::string> const& file_locations) -> ice::Status {
  if (file_locations.empty()) {
    return {};
  }
  struct StoreBatch {
    Arc<storage::ObjectStore const> store;
    std::vector<std::string> keys;
  };
  auto cloud_batches = std::vector<StoreBatch>{};
  auto batch_index = std::map<State::StoreKey, size_t>{};
  auto local_targets = std::vector<std::pair<std::string, std::string>>{};
  auto first_error = Option<ice::Error>{None{}};
  auto failed_groups = size_t{0};
  auto record_error = [&](ice::Error err) {
    ++failed_groups;
    if (not first_error) {
      first_error = std::move(err);
    }
  };
  for (auto const& loc : file_locations) {
    auto parsed = parse_location(loc, state_->options.force_backend);
    if (not parsed.has_value()) {
      record_error(std::move(parsed).error());
      continue;
    }
    if (auto* local = try_as<LocalTarget>(*parsed)) {
      local_targets.emplace_back(std::move(local->path), loc);
      continue;
    }
    auto& cloud = as<CloudTarget>(*parsed);
    auto resolved = state_->resolve_store_keyed(loc, cloud);
    if (not resolved.has_value()) {
      record_error(std::move(resolved).error());
      continue;
    }
    auto [store_key, store] = std::move(*resolved);
    auto const [it, inserted]
      = batch_index.emplace(std::move(store_key), cloud_batches.size());
    if (inserted) {
      cloud_batches.push_back(StoreBatch{
        .store = std::move(store),
        .keys = {std::move(cloud.key)},
      });
    } else {
      cloud_batches[it->second].keys.push_back(std::move(cloud.key));
    }
  }
  for (auto const& batch : cloud_batches) {
    auto res = storage::detail::retry_sync(
      state_->options.retry, storage::CallOptions{}, /*allow_retry=*/true,
      [&](storage::CallOptions const& opts) {
        return batch.store->remove_many(batch.keys, opts);
      });
    if (res.is_err()) {
      record_error(map_storage_error(res.unwrap_err()));
    }
  }
  for (auto const& [path, loc] : local_targets) {
    if (auto status = delete_local_file(path, loc); not status.has_value()) {
      record_error(std::move(status).error());
    }
  }
  if (first_error) {
    if (failed_groups == 1) {
      return std::unexpected{std::move(*first_error)};
    }
    return ice::IOError("failed {} delete operation(s); first error: {}",
                        failed_groups, first_error->message);
  }
  return {};
}

auto ObjectStoreFileIO::SetStorageCredentials(
  std::vector<ice::StorageCredential> const& storage_credentials)
  -> ice::Status {
  return state_->install_credentials(storage_credentials);
}

auto ObjectStoreFileIO::credentials() const
  -> std::vector<ice::StorageCredential> {
  auto const lock = std::shared_lock{state_->mutex};
  return state_->credentials;
}

auto ObjectStoreFileIO::InitializeStorageCredentials(
  std::vector<ice::StorageCredential> const& storage_credentials,
  std::shared_ptr<ice::StorageCredentialProvider> provider) -> ice::Status {
  {
    auto const lock = std::unique_lock{state_->mutex};
    state_->provider = std::move(provider);
    state_->last_refresh_attempt = None{};
  }
  return state_->install_credentials(storage_credentials);
}

// NOLINTBEGIN(custom-prefer-option): iceberg-cpp override signature.
auto ObjectStoreFileIO::OpenArrowRandomAccessFile(std::string const& path,
                                                  std::optional<size_t> length)
  -> ice::Result<std::shared_ptr<arrow::io::RandomAccessFile>> {
  // NOLINTEND(custom-prefer-option)
  auto opt = length ? Option<size_t>{*length} : Option<size_t>{None{}};
  return open_random_access_file(path, opt);
}

auto ObjectStoreFileIO::open_random_access_file(
  std::string const& file_location, Option<size_t> length)
  -> ice::Result<std::shared_ptr<arrow::io::RandomAccessFile>> {
  auto length_hint = Option<int64_t>{None{}};
  if (length) {
    auto const size = to_int64_length(*length);
    if (not size.has_value()) {
      return std::unexpected{size.error()};
    }
    length_hint = *size;
  }
  auto parsed = parse_location(file_location, state_->options.force_backend);
  if (not parsed.has_value()) {
    return std::unexpected{std::move(parsed).error()};
  }
  return match(
    std::move(*parsed),
    [&](LocalTarget&& local)
      -> ice::Result<std::shared_ptr<arrow::io::RandomAccessFile>> {
      auto const resolved = resolve_local_input_path(local);
      auto fd = open_local_regular_file(resolved, file_location);
      if (not fd.has_value()) {
        return std::unexpected{std::move(fd).error()};
      }
      auto opened = arrow::io::ReadableFile::Open(*fd);
      if (not opened.ok()) {
        ::close(*fd);
        return std::unexpected{map_arrow_status(opened.status())};
      }
      return std::shared_ptr<arrow::io::RandomAccessFile>{std::move(*opened)};
    },
    [&](CloudTarget&& cloud)
      -> ice::Result<std::shared_ptr<arrow::io::RandomAccessFile>> {
      auto key = cloud.key;
      auto live_store
        = State::make_live_store(state_, file_location, std::move(cloud));
      auto [resolved_key, cached_info]
        = resolve_cloud_input_key(*live_store, key, state_->options.retry);
      auto input = ObjectStoreInputFile{
        std::move(live_store),  file_location, std::move(resolved_key),
        std::move(cached_info), length_hint,   state_->options.retry,
      };
      auto raf = input.open_random_access_file();
      if (not raf.has_value()) {
        return std::unexpected{std::move(raf).error()};
      }
      return std::shared_ptr<arrow::io::RandomAccessFile>{std::move(*raf)};
    });
}

auto make_object_store_file_io(Properties properties,
                               ObjectStoreFileIOOptions options)
  -> ice::Result<std::unique_ptr<ice::FileIO>> {
  auto io = ObjectStoreFileIO::make(std::move(properties), std::move(options));
  if (not io.has_value()) {
    return std::unexpected{std::move(io).error()};
  }
  return std::unique_ptr<ice::FileIO>{std::move(*io)};
}

auto register_object_store_file_io() -> void {
  auto const accepts_any_supported_scheme = [](std::string_view scheme) {
    return scheme.empty() or scheme == "file" or is_s3_scheme(scheme)
           or scheme == "gs" or is_azure_scheme(scheme) or scheme == "https";
  };
  ice::FileIORegistry::Register(
    std::string{object_store_file_io},
    {
      .create =
        [](ice::FileIORegistry::Properties const& properties) {
          return make_object_store_file_io(properties, ObjectStoreFileIOOptions{
                                                         .force_backend
                                                         = ForceBackend::none,
                                                       });
        },
      .accepts = accepts_any_supported_scheme,
    });
  // Explicit-only registration (`accepts = nullptr`) for forced S3 (e.g.
  // `aws_iam`, `s3_endpoint`, GCS S3-interop).
  ice::FileIORegistry::Register(
    std::string{s3_file_io},
    {
      .create =
        [](ice::FileIORegistry::Properties const& properties) {
          return make_object_store_file_io(properties,
                                           ObjectStoreFileIOOptions{
                                             .force_backend = ForceBackend::s3,
                                           });
        },
      .accepts = nullptr,
    });
}

} // namespace tenzir::plugins::iceberg::file_io
