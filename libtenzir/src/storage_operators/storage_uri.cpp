//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage_uri.hpp"

#include "tenzir/detail/env.hpp"
#include "tenzir/detail/scope_guard.hpp"
#include "tenzir/detail/string.hpp"

#include <boost/url/parse.hpp>
#include <boost/url/url_view.hpp>
#include <curl/curl.h>
#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <ranges>

namespace tenzir {

namespace {

constexpr auto max_timeout_seconds = double{86400.0 * 365.0};

auto ascii_lower(std::string_view s) -> std::string {
  auto out = std::string{};
  out.reserve(s.size());
  for (auto ch : s) {
    out.push_back((ch >= 'A' and ch <= 'Z') ? static_cast<char>(ch - 'A' + 'a')
                                            : ch);
  }
  return out;
}

auto parse_bool_param(std::string_view value) -> Option<bool> {
  auto lower = ascii_lower(value);
  if (lower == "true" or lower == "1") {
    return true;
  }
  if (lower == "false" or lower == "0") {
    return false;
  }
  return None{};
}

auto parse_positive_double(std::string_view value) -> Option<double> {
  if (value.empty()) {
    return None{};
  }
  auto str = std::string{value};
  char* end = nullptr;
  auto parsed = std::strtod(str.c_str(), &end);
  if (end != str.c_str() + str.size() or not std::isfinite(parsed)
      or parsed <= 0.0) {
    return None{};
  }
  return std::min(parsed, max_timeout_seconds);
}

auto seconds_to_millis(double secs) -> std::chrono::milliseconds {
  auto clamped = std::clamp(secs, 0.001, max_timeout_seconds);
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::duration<double>{clamped});
  return std::max(std::chrono::milliseconds{1}, ms);
}

/// Strips ONLY the single structural `'/'` separator after a URI authority so
/// object keys that genuinely start with `'/'` (e.g. `s3://b//events.json` ->
/// key `"/events.json"`) are preserved verbatim.
auto strip_single_leading_slash(std::string_view path) -> std::string {
  if (not path.empty() and path.front() == '/') {
    path.remove_prefix(1);
  }
  return std::string{path};
}

/// Formats an unrecognized query parameter name safely for error messages
/// (ASCII-safe, length-bounded, never echoing any parameter value).
auto format_unknown_param_error(std::string_view provider_label,
                                std::string_view key) -> std::string {
  auto safe_key = std::string{};
  auto const limit = std::min(key.size(), size_t{64});
  safe_key.reserve(limit);
  for (auto i = size_t{0}; i < limit; ++i) {
    auto const ch = static_cast<unsigned char>(key[i]);
    if (ch >= 0x20 and ch < 0x7f and ch != '`') {
      safe_key.push_back(static_cast<char>(ch));
    } else {
      safe_key.push_back('?');
    }
  }
  if (safe_key.empty()) {
    return fmt::format("unsupported {} URI query parameter", provider_label);
  }
  return fmt::format("unsupported {} URI query parameter `{}`", provider_label,
                     safe_key);
}

auto extract_scheme_and_host(std::string_view url)
  -> std::pair<std::string, std::string> {
  auto parsed = boost::urls::parse_uri(url);
  if (parsed) {
    auto scheme = ascii_lower(parsed->scheme());
    auto host = std::string{parsed->host()};
    if (not scheme.empty() and not host.empty()) {
      return {std::move(scheme), std::move(host)};
    }
  }
  auto sep = url.find("://");
  auto scheme = std::string{"https"};
  auto rest = url;
  if (sep != std::string_view::npos) {
    scheme = ascii_lower(url.substr(0, sep));
    rest = url.substr(sep + 3);
  }
  auto slash = rest.find('/');
  auto authority
    = slash == std::string_view::npos ? rest : rest.substr(0, slash);
  if (auto at = authority.rfind('@'); at != std::string_view::npos) {
    authority = authority.substr(at + 1);
  }
  auto host = std::string{authority};
  if (not host.empty() and host.front() == '[') {
    if (auto rb = host.find(']'); rb != std::string::npos) {
      host = host.substr(1, rb - 1);
    }
  } else if (auto colon = host.rfind(':'); colon != std::string::npos) {
    host = host.substr(0, colon);
  }
  return {std::move(scheme), std::move(host)};
}

auto make_azure_account_url(std::string_view scheme, std::string_view authority,
                            std::string_view account_name) -> std::string {
  if (account_name.empty() or scheme.empty() or authority.empty()) {
    return {};
  }
  if (authority.starts_with('.')) {
    return fmt::format("{}://{}{}", scheme, account_name, authority);
  }
  return fmt::format("{}://{}/{}", scheme, authority, account_name);
}

constexpr auto azure_sas_params = std::array<std::string_view, 27>{
  "sv",    "ss",    "srt",   "sp",    "se",   "st",   "spr",  "sig",  "sr",
  "si",    "sip",   "skoid", "sktid", "skt",  "ske",  "sks",  "skv",  "sdd",
  "saoid", "suoid", "scid",  "rscc",  "rscd", "rsce", "rscl", "rsct", "ses",
};

auto is_azure_sas_param(std::string_view key) -> bool {
  return std::ranges::find(azure_sas_params, key) != azure_sas_params.end();
}

auto is_valid_aws_region(std::string_view region) -> bool {
  if (region.empty() or region.size() > 64) {
    return false;
  }
  return std::ranges::all_of(region, [](char ch) {
    return (ch >= 'a' and ch <= 'z') or (ch >= '0' and ch <= '9') or ch == '-';
  });
}

auto region_header_cb(char* buffer, size_t size, size_t nitems, void* userdata)
  -> size_t {
  auto const total = size * nitems;
  auto* out = static_cast<Option<std::string>*>(userdata);
  auto line = std::string_view{buffer, total};
  auto colon = line.find(':');
  if (colon != std::string_view::npos) {
    auto name = ascii_lower(detail::trim(line.substr(0, colon)));
    if (name == "x-amz-bucket-region") {
      auto val = ascii_lower(detail::trim(line.substr(colon + 1)));
      if (is_valid_aws_region(val)) {
        *out = std::move(val);
      }
    }
  }
  return total;
}

} // namespace

auto sanitize_storage_url(std::string_view url) -> std::string {
  auto scheme_pos = url.find("://");
  if (scheme_pos == std::string_view::npos) {
    return std::string{url};
  }
  auto scheme = url.substr(0, scheme_pos);
  auto rest = url.substr(scheme_pos + 3);
  if (auto q = rest.find_first_of("?#"); q != std::string_view::npos) {
    rest = rest.substr(0, q);
  }
  auto slash = rest.find('/');
  auto authority
    = slash == std::string_view::npos ? rest : rest.substr(0, slash);
  auto path
    = slash == std::string_view::npos ? std::string_view{} : rest.substr(slash);
  if (auto at = authority.rfind('@'); at != std::string_view::npos) {
    authority = authority.substr(at + 1);
  }
  return fmt::format("{}://{}{}", scheme, authority, path);
}

auto split_bucket_and_key(std::string_view path)
  -> std::pair<std::string, std::string> {
  auto slash = path.find('/');
  if (slash == std::string_view::npos) {
    return {std::string{path}, ""};
  }
  return {
    std::string{path.substr(0, slash)},
    std::string{path.substr(slash + 1)},
  };
}

auto join_bucket_and_key(std::string_view bucket, std::string_view key)
  -> std::string {
  if (key.empty()) {
    return std::string{bucket};
  }
  return fmt::format("{}/{}", bucket, key);
}

auto is_azure_https_url(std::string_view url) -> bool {
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed) {
    return false;
  }
  if (ascii_lower(parsed->scheme()) != "https") {
    return false;
  }
  auto host = ascii_lower(parsed->host());
  auto is_account_host = [&](std::string_view suffix) {
    if (host.size() <= suffix.size() or not host.ends_with(suffix)) {
      return false;
    }
    auto account
      = std::string_view{host}.substr(0, host.size() - suffix.size());
    return not account.empty() and account.find('.') == std::string_view::npos;
  };
  return is_account_host(".blob.core.windows.net")
         or is_account_host(".dfs.core.windows.net");
}

auto ParsedS3Uri::path() const -> std::string {
  return join_bucket_and_key(bucket, key);
}

auto ParsedGcsUri::path() const -> std::string {
  return join_bucket_and_key(bucket, key);
}

auto ParsedAzureUri::path() const -> std::string {
  return join_bucket_and_key(container, key);
}

auto has_uri_delimiter_or_control(std::string_view s) -> bool {
  for (auto c : s) {
    auto const u = static_cast<unsigned char>(c);
    if (u <= 0x20u or u >= 0x7fu or c == '/' or c == '\\' or c == '@'
        or c == '?' or c == '#' or c == ':') {
      return true;
    }
  }
  return false;
}

auto parse_s3_uri(std::string_view raw_url, bool prepend_scheme)
  -> Result<ParsedS3Uri, std::string> {
  auto url = std::string{raw_url};
  if (prepend_scheme and not url.starts_with("s3://")) {
    url.insert(0, "s3://");
  }
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed) {
    return Err{std::string{"malformed URI syntax"}};
  }
  if (ascii_lower(parsed->scheme()) != "s3") {
    return Err{std::string{"expected `s3://` scheme in URI"}};
  }
  auto bucket = std::string{parsed->host()};
  if (bucket.empty()) {
    return Err{std::string{"S3 URI must specify a bucket name"}};
  }
  if (has_uri_delimiter_or_control(bucket)) {
    return Err{std::string{"S3 URI contains an invalid bucket name"}};
  }
  auto result = ParsedS3Uri{};
  result.bucket = std::move(bucket);
  result.key = strip_single_leading_slash(parsed->path());
  if (parsed->has_userinfo()) {
    auto access_key = std::string{parsed->user()};
    auto secret_key = parsed->has_password() ? std::string{parsed->password()}
                                             : std::string{};
    if (access_key.empty() or secret_key.empty()) {
      return Err{
        std::string{"S3 URI credentials must include both access key and "
                    "secret key"}};
    }
    result.has_embedded_credentials = true;
    result.config.credentials = storage::S3StaticCredentials{
      .access_key_id = std::move(access_key),
      .secret_access_key = std::move(secret_key),
    };
  }
  auto explicit_scheme = false;
  for (auto const& param : parsed->params()) {
    auto const& k = param.key;
    auto const& v = param.value;
    if (k == "region") {
      if (v.empty()) {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`region`"}};
      }
      result.config.region = v;
    } else if (k == "scheme") {
      auto lower = ascii_lower(v);
      if (lower != "http" and lower != "https") {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`scheme`"}};
      }
      result.scheme = std::move(lower);
      explicit_scheme = true;
    } else if (k == "endpoint_override") {
      if (v.empty()) {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`endpoint_override`"}};
      }
      result.endpoint_override = v;
    } else if (k == "force_virtual_addressing") {
      auto b = parse_bool_param(v);
      if (not b) {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`force_virtual_addressing`"}};
      }
      if (*b) {
        result.config.use_virtual_addressing = true;
      } else {
        result.config.use_virtual_addressing = None{};
      }
    } else if (k == "connect_timeout") {
      auto secs = parse_positive_double(v);
      if (not secs) {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`connect_timeout`"}};
      }
      result.config.connect_timeout = seconds_to_millis(*secs);
      result.has_connect_timeout = true;
    } else if (k == "request_timeout") {
      auto secs = parse_positive_double(v);
      if (not secs) {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`request_timeout`"}};
      }
      result.config.request_timeout = seconds_to_millis(*secs);
      result.has_request_timeout = true;
    } else if (k == "tls_ca_file_path") {
      if (not v.empty()) {
        result.config.tls.ca_file = v;
      }
    } else if (k == "tls_ca_dir_path") {
      if (not v.empty()) {
        result.config.tls.ca_path = v;
      }
    } else if (k == "tls_verify_certificates") {
      auto b = parse_bool_param(v);
      if (not b) {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`tls_verify_certificates`"}};
      }
      result.config.tls.verify_peer = *b;
    } else if (k == "allow_bucket_creation") {
      auto b = parse_bool_param(v);
      if (not b) {
        return Err{std::string{"invalid value for S3 URI query parameter "
                               "`allow_bucket_creation`"}};
      }
      if (*b) {
        result.warnings.push_back(
          std::string{"ignoring unsupported S3 URI query parameter "
                      "`allow_bucket_creation`; buckets are not created "
                      "automatically"});
      }
    } else if (k == "allow_bucket_deletion" or k == "allow_delayed_open"
               or k == "background_writes"
               or k == "check_directory_existence_before_creation") {
      if (not parse_bool_param(v)) {
        return Err{
          fmt::format("invalid value for S3 URI query parameter `{}`", k)};
      }
      result.warnings.push_back(
        fmt::format("ignoring unsupported S3 URI query parameter `{}`", k));
    } else if (k == "smart_defaults") {
      result.warnings.push_back(
        std::string{"ignoring unsupported S3 URI query parameter "
                    "`smart_defaults`"});
    } else {
      return Err{format_unknown_param_error("S3", k)};
    }
  }
  if (not result.endpoint_override.empty()) {
    auto ep_lower = ascii_lower(result.endpoint_override);
    if (ep_lower.starts_with("http://") or ep_lower.starts_with("https://")) {
      auto ep_scheme = ep_lower.starts_with("http://") ? std::string{"http"}
                                                       : std::string{"https"};
      if (explicit_scheme and ep_scheme != result.scheme) {
        return Err{
          std::string{"S3 URI `scheme` conflicts with `endpoint_override`"}};
      }
      result.scheme = std::move(ep_scheme);
      result.config.endpoint = result.endpoint_override;
    } else if (result.endpoint_override.find("://") != std::string::npos) {
      return Err{std::string{"invalid value for S3 URI query parameter "
                             "`endpoint_override`"}};
    } else {
      result.config.endpoint
        = fmt::format("{}://{}", result.scheme, result.endpoint_override);
    }
  } else if (explicit_scheme and result.scheme == "http") {
    result.warnings.push_back(
      std::string{"S3 URI `scheme=http` without `endpoint_override` is "
                  "ignored; using HTTPS"});
    result.scheme = "https";
  }
  return result;
}

auto apply_s3_env_endpoint(storage::S3Config& config) -> void {
  if (config.endpoint and not config.endpoint->empty()) {
    return;
  }
  if (auto ep = detail::getenv("AWS_ENDPOINT_URL_S3"); ep and not ep->empty()) {
    config.endpoint = *ep;
    return;
  }
  if (auto ep = detail::getenv("AWS_ENDPOINT_URL"); ep and not ep->empty()) {
    config.endpoint = *ep;
  }
}

auto apply_s3_proxy(storage::S3Config& config, std::string_view bucket,
                    proxy_settings const& proxies) -> void {
  auto target_scheme = std::string{"https"};
  auto target_host = std::string{};
  if (config.endpoint and not config.endpoint->empty()) {
    std::tie(target_scheme, target_host)
      = extract_scheme_and_host(*config.endpoint);
  } else {
    auto base_host = config.region and not config.region->empty()
                       ? fmt::format("s3.{}.amazonaws.com", *config.region)
                       : std::string{"s3.amazonaws.com"};
    if (config.use_virtual_addressing.value_or(true) and not bucket.empty()) {
      target_host = fmt::format("{}.{}", bucket, base_host);
    } else {
      target_host = std::move(base_host);
    }
  }
  config.use_process_proxy = false;
  if (auto proxy = proxy_for_target(proxies, target_scheme, target_host)) {
    config.proxy = storage::ProxyConfig{
      .scheme = std::move(proxy->scheme),
      .host = std::move(proxy->host),
      .port = proxy->port,
      .username = std::move(proxy->username),
      .password = std::move(proxy->password),
      .no_proxy = effective_no_proxy_for_target(target_host),
    };
  } else {
    config.proxy = None{};
  }
}

auto is_valid_s3_bucket_name(std::string_view bucket) -> bool {
  if (bucket.size() < 3 or bucket.size() > 63) {
    return false;
  }
  auto const is_alnum_lower = [](char c) {
    return (c >= 'a' and c <= 'z') or (c >= '0' and c <= '9');
  };
  if (not is_alnum_lower(bucket.front()) or not is_alnum_lower(bucket.back())) {
    return false;
  }
  auto prev_dot = false;
  for (auto c : bucket) {
    if (c == '.') {
      if (prev_dot) {
        return false;
      }
      prev_dot = true;
      continue;
    }
    prev_dot = false;
    if (not is_alnum_lower(c) and c != '-') {
      return false;
    }
  }
  return true;
}

auto discover_s3_bucket_region(std::string_view bucket,
                               storage::TlsConfig const& tls,
                               Option<storage::ProxyConfig> const& proxy,
                               std::string_view probe_url_override)
  -> Option<std::string> {
  if (not is_valid_s3_bucket_name(bucket)) {
    return None{};
  }
  auto* easy = ::curl_easy_init();
  if (easy == nullptr) {
    return None{};
  }
  auto cleanup = detail::scope_guard{[easy]() noexcept {
    ::curl_easy_cleanup(easy);
  }};
  auto url = std::string{};
  if (not probe_url_override.empty()) {
    url = std::string{probe_url_override};
  } else if (bucket.find('.') != std::string_view::npos) {
    url = fmt::format("https://s3.amazonaws.com/{}", bucket);
  } else {
    url = fmt::format("https://{}.s3.amazonaws.com/", bucket);
  }
  auto region = Option<std::string>{None{}};
  ::curl_easy_setopt(easy, CURLOPT_URL, url.c_str());
  ::curl_easy_setopt(easy, CURLOPT_NOBODY, 1L);
  ::curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L);
  ::curl_easy_setopt(easy, CURLOPT_FOLLOWLOCATION, 0L);
  ::curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT_MS, 3000L);
  ::curl_easy_setopt(easy, CURLOPT_TIMEOUT_MS, 5000L);
  ::curl_easy_setopt(easy, CURLOPT_HEADERFUNCTION, &region_header_cb);
  ::curl_easy_setopt(easy, CURLOPT_HEADERDATA, &region);
  ::curl_easy_setopt(easy, CURLOPT_SSL_VERIFYPEER, tls.verify_peer ? 1L : 0L);
  ::curl_easy_setopt(easy, CURLOPT_SSL_VERIFYHOST, tls.verify_peer ? 2L : 0L);
  if (tls.ca_file and not tls.ca_file->empty()) {
    ::curl_easy_setopt(easy, CURLOPT_CAINFO, tls.ca_file->c_str());
  }
  if (tls.ca_path and not tls.ca_path->empty()) {
    ::curl_easy_setopt(easy, CURLOPT_CAPATH, tls.ca_path->c_str());
  }
  auto proxy_url_str = std::string{};
  if (proxy) {
    proxy_url_str
      = fmt::format("{}://{}:{}", proxy->scheme, proxy->host, proxy->port);
    ::curl_easy_setopt(easy, CURLOPT_PROXY, proxy_url_str.c_str());
    if (proxy->username) {
      ::curl_easy_setopt(easy, CURLOPT_PROXYUSERNAME, proxy->username->c_str());
    }
    if (proxy->password) {
      ::curl_easy_setopt(easy, CURLOPT_PROXYPASSWORD, proxy->password->c_str());
    }
    if (proxy->no_proxy) {
      ::curl_easy_setopt(easy, CURLOPT_NOPROXY, proxy->no_proxy->c_str());
    }
  } else {
    ::curl_easy_setopt(easy, CURLOPT_PROXY, "");
  }
  // Ignore curl return code when header already arrived (HTTP 301/403 are
  // normal responses carrying `x-amz-bucket-region`).
  std::ignore = ::curl_easy_perform(easy);
  return region;
}

auto parse_gcs_uri(std::string_view raw_url, bool prepend_scheme)
  -> Result<ParsedGcsUri, std::string> {
  auto url = std::string{raw_url};
  if (prepend_scheme and not url.starts_with("gs://")) {
    url.insert(0, "gs://");
  }
  auto parsed = boost::urls::parse_uri(url);
  if (not parsed) {
    return Err{std::string{"malformed URI syntax"}};
  }
  if (ascii_lower(parsed->scheme()) != "gs") {
    return Err{std::string{"expected `gs://` scheme in URI"}};
  }
  auto bucket = std::string{parsed->host()};
  if (bucket.empty()) {
    return Err{std::string{"GCS URI must specify a bucket name"}};
  }
  auto result = ParsedGcsUri{};
  result.bucket = std::move(bucket);
  result.key = strip_single_leading_slash(parsed->path());
  auto explicit_scheme = false;
  for (auto const& param : parsed->params()) {
    auto const& k = param.key;
    auto const& v = param.value;
    if (k == "scheme") {
      auto lower = ascii_lower(v);
      if (lower != "http" and lower != "https") {
        return Err{std::string{"invalid value for GCS URI query parameter "
                               "`scheme`"}};
      }
      result.scheme = std::move(lower);
      explicit_scheme = true;
    } else if (k == "endpoint_override") {
      if (v.empty()) {
        return Err{std::string{"invalid value for GCS URI query parameter "
                               "`endpoint_override`"}};
      }
      result.endpoint_override = v;
    } else if (k == "project_id") {
      if (v.empty()) {
        return Err{std::string{"invalid value for GCS URI query parameter "
                               "`project_id`"}};
      }
      result.config.project_id = v;
    } else if (k == "retry_limit_seconds") {
      auto secs = parse_positive_double(v);
      if (not secs) {
        return Err{std::string{"invalid value for GCS URI query parameter "
                               "`retry_limit_seconds`"}};
      }
      result.retry_limit_seconds = *secs;
    } else if (k == "tls_ca_file_path") {
      if (not v.empty()) {
        result.config.tls.ca_file = v;
      }
    } else if (k == "tls_ca_dir_path") {
      if (not v.empty()) {
        result.config.tls.ca_path = v;
      }
    } else if (k == "default_bucket_location") {
      result.warnings.push_back(
        std::string{"ignoring unsupported GCS URI query parameter "
                    "`default_bucket_location`"});
    } else {
      return Err{format_unknown_param_error("GCS", k)};
    }
  }
  if (not result.endpoint_override.empty()) {
    auto ep_lower = ascii_lower(result.endpoint_override);
    if (ep_lower.starts_with("http://") or ep_lower.starts_with("https://")) {
      auto ep_scheme = ep_lower.starts_with("http://") ? std::string{"http"}
                                                       : std::string{"https"};
      if (explicit_scheme and ep_scheme != result.scheme) {
        return Err{
          std::string{"GCS URI `scheme` conflicts with `endpoint_override`"}};
      }
      result.scheme = std::move(ep_scheme);
      result.config.endpoint = result.endpoint_override;
    } else if (result.endpoint_override.find("://") != std::string::npos) {
      return Err{std::string{"invalid value for GCS URI query parameter "
                             "`endpoint_override`"}};
    } else {
      result.config.endpoint
        = fmt::format("{}://{}", result.scheme, result.endpoint_override);
    }
  } else if (explicit_scheme and result.scheme == "http") {
    result.warnings.push_back(
      std::string{"GCS URI `scheme=http` without `endpoint_override` is "
                  "ignored; using HTTPS"});
    result.scheme = "https";
  }
  return result;
}

auto make_gcs_retry_policy(ParsedGcsUri const& parsed) -> storage::RetryPolicy {
  if (not parsed.retry_limit_seconds) {
    return storage::RetryPolicy::standard();
  }
  auto const budget_ms = seconds_to_millis(*parsed.retry_limit_seconds);
  if (budget_ms < std::chrono::milliseconds{100}) {
    return storage::RetryPolicy::disabled();
  }
  auto policy = storage::RetryPolicy::standard();
  policy.max_delay = std::min(policy.max_delay, budget_ms);
  policy.initial_delay = std::min(policy.initial_delay, policy.max_delay);
  // Count how many exponential backoff retries fit inside `budget_ms`.
  auto used = std::chrono::milliseconds{0};
  auto delay = policy.initial_delay;
  auto retries = uint32_t{0};
  while (retries < 16 and used + delay <= budget_ms) {
    used += delay;
    ++retries;
    delay = std::min(policy.max_delay, delay * 2);
  }
  policy.max_retries = retries;
  return policy;
}

auto parse_azure_uri(std::string_view raw_url)
  -> Result<ParsedAzureUri, std::string> {
  auto parsed = boost::urls::parse_uri(raw_url);
  if (not parsed) {
    return Err{std::string{"malformed URI syntax"}};
  }
  auto scheme = ascii_lower(parsed->scheme());
  auto const is_https = scheme == "https";
  if (scheme != "az" and scheme != "abfs" and scheme != "abfss"
      and not(is_https and is_azure_https_url(raw_url))) {
    return Err{std::string{"unsupported Azure URI scheme"}};
  }
  auto host = std::string{parsed->host()};
  if (host.empty()) {
    return Err{std::string{"Azure URI must specify a host or container"}};
  }
  auto host_lower = ascii_lower(host);
  auto userinfo
    = parsed->has_userinfo() ? std::string{parsed->user()} : std::string{};
  auto clean_path = strip_single_leading_slash(parsed->path());
  auto result = ParsedAzureUri{};
  constexpr auto blob_suffix = std::string_view{".blob.core.windows.net"};
  constexpr auto dfs_suffix = std::string_view{".dfs.core.windows.net"};
  if (host_lower.ends_with(blob_suffix)) {
    auto account = host.substr(0, host.size() - blob_suffix.size());
    if (account.empty() or account.find('.') != std::string::npos) {
      return Err{std::string{"invalid Azure storage account in URI host"}};
    }
    result.account_name = std::move(account);
    std::tie(result.container, result.key) = split_bucket_and_key(clean_path);
  } else if (host_lower.ends_with(dfs_suffix)) {
    auto account = host.substr(0, host.size() - dfs_suffix.size());
    if (account.empty() or account.find('.') != std::string::npos) {
      return Err{std::string{"invalid Azure storage account in URI host"}};
    }
    result.account_name = std::move(account);
    if (not userinfo.empty()) {
      result.container = std::move(userinfo);
      result.key = std::move(clean_path);
    } else {
      std::tie(result.container, result.key) = split_bucket_and_key(clean_path);
    }
  } else if (parsed->has_port() or host.find('.') != std::string::npos
             or host_lower == "localhost"
             or parsed->host_type() == boost::urls::host_type::ipv6) {
    // Custom host/domain or emulator (e.g. Azurite):
    // abfs[s]://[<account>@]<host>[.<domain>][:<port>][/<container>[/<path>]]
    auto authority
      = parsed->host_type() == boost::urls::host_type::ipv6
          ? (parsed->has_port() ? fmt::format("[{}]:{}", host, parsed->port())
                                : fmt::format("[{}]", host))
          : (parsed->has_port() ? fmt::format("{}:{}", host, parsed->port())
                                : host);
    result.blob_authority = authority;
    result.dfs_authority = std::move(authority);
    if (not userinfo.empty()) {
      result.account_name = std::move(userinfo);
      std::tie(result.container, result.key) = split_bucket_and_key(clean_path);
    } else {
      auto after_acct = std::string{};
      std::tie(result.account_name, after_acct)
        = split_bucket_and_key(clean_path);
      std::tie(result.container, result.key) = split_bucket_and_key(after_acct);
    }
  } else {
    // Short form: abfs[s]://[<account>@]<container>[/<path>]
    if (not userinfo.empty()) {
      result.account_name = std::move(userinfo);
    } else if (auto env_acct = detail::getenv("AZURE_STORAGE_ACCOUNT");
               env_acct and not env_acct->empty()) {
      result.account_name = *env_acct;
    }
    result.container = std::move(host);
    result.key = std::move(clean_path);
  }
  auto sas_pairs = std::vector<std::string>{};
  for (auto const& param : parsed->encoded_params()) {
    auto k = std::string{param.key.decode()};
    auto v = std::string{param.value.decode()};
    if (k == "enable_tls") {
      auto b = parse_bool_param(v);
      if (not b) {
        return Err{std::string{"invalid value for Azure URI query parameter "
                               "`enable_tls`"}};
      }
      result.blob_scheme = *b ? "https" : "http";
      result.dfs_scheme = result.blob_scheme;
    } else if (k == "blob_storage_authority") {
      if (v.empty()) {
        return Err{std::string{"invalid value for Azure URI query parameter "
                               "`blob_storage_authority`"}};
      }
      result.blob_authority = std::move(v);
    } else if (k == "dfs_storage_authority") {
      if (v.empty()) {
        return Err{std::string{"invalid value for Azure URI query parameter "
                               "`dfs_storage_authority`"}};
      }
      result.dfs_authority = std::move(v);
    } else if (k == "credential_kind") {
      auto lower = ascii_lower(v);
      if (lower == "default") {
        result.query_credential_kind = AzureCredentialKind::default_;
      } else if (lower == "anonymous") {
        result.query_credential_kind = AzureCredentialKind::anonymous;
      } else if (lower == "cli") {
        result.query_credential_kind = AzureCredentialKind::cli;
      } else if (lower == "environment") {
        result.query_credential_kind = AzureCredentialKind::environment;
      } else if (lower == "workload_identity") {
        result.query_credential_kind = AzureCredentialKind::workload_identity;
      } else if (lower == "managed_identity") {
        result.query_credential_kind = AzureCredentialKind::managed_identity;
      } else {
        return Err{std::string{"invalid value for Azure URI query parameter "
                               "`credential_kind`"}};
      }
    } else if (k == "tenant_id") {
      result.query_tenant_id = std::move(v);
    } else if (k == "client_id") {
      result.query_client_id = std::move(v);
    } else if (k == "client_secret") {
      result.query_client_secret = std::move(v);
    } else if (k == "tls_ca_file_path") {
      if (not v.empty()) {
        result.config.tls.ca_file = std::move(v);
      }
    } else if (k == "tls_ca_dir_path") {
      if (not v.empty()) {
        result.config.tls.ca_path = std::move(v);
      }
    } else if (k == "tls_verify_certificates") {
      auto b = parse_bool_param(v);
      if (not b) {
        return Err{std::string{"invalid value for Azure URI query parameter "
                               "`tls_verify_certificates`"}};
      }
      result.config.tls.verify_peer = *b;
    } else if (k == "background_writes") {
      if (not parse_bool_param(v)) {
        return Err{std::string{"invalid value for Azure URI query parameter "
                               "`background_writes`"}};
      }
      result.warnings.push_back(
        std::string{"ignoring unsupported Azure URI query parameter "
                    "`background_writes`"});
    } else if (is_azure_sas_param(k)) {
      auto raw_k = std::string_view{param.key.data(), param.key.size()};
      auto raw_v = std::string_view{param.value.data(), param.value.size()};
      sas_pairs.push_back(param.has_value ? fmt::format("{}={}", raw_k, raw_v)
                                          : std::string{raw_k});
    } else {
      return Err{format_unknown_param_error("Azure", k)};
    }
  }
  auto const has_client_secret_tuple
    = result.query_tenant_id.has_value()
      or result.query_client_secret.has_value();
  if (has_client_secret_tuple) {
    if (not result.query_tenant_id or result.query_tenant_id->empty()
        or not result.query_client_id or result.query_client_id->empty()
        or not result.query_client_secret
        or result.query_client_secret->empty()) {
      return Err{std::string{"Azure URI client-secret authentication requires "
                             "`tenant_id`, `client_id`, and `client_secret`"}};
    }
    if (result.query_credential_kind) {
      return Err{std::string{"cannot combine Azure URI `credential_kind` with "
                             "`tenant_id`/`client_secret`"}};
    }
  } else if (result.query_client_id) {
    if (result.query_client_id->empty()) {
      return Err{std::string{"invalid value for Azure URI query parameter "
                             "`client_id`"}};
    }
    if (result.query_credential_kind
        and *result.query_credential_kind
              != AzureCredentialKind::managed_identity) {
      return Err{std::string{"cannot combine Azure URI `client_id` with "
                             "`credential_kind` other than "
                             "`managed_identity`"}};
    }
    // Standalone `client_id` selects a user-assigned Managed Identity.
    result.query_credential_kind = AzureCredentialKind::managed_identity;
  }
  if (not sas_pairs.empty()) {
    if (result.query_credential_kind or has_client_secret_tuple) {
      return Err{std::string{"cannot combine Azure SAS query parameters with "
                             "explicit Azure credential query parameters"}};
    }
    auto sas = std::string{};
    for (auto i = size_t{0}; i < sas_pairs.size(); ++i) {
      if (i > 0) {
        sas.push_back('&');
      }
      sas.append(sas_pairs[i]);
    }
    result.has_sas_token = true;
    result.config.credentials
      = storage::AzureSasTokenCredentials{.sas_token = std::move(sas)};
  } else if (result.query_credential_kind == AzureCredentialKind::anonymous) {
    result.config.credentials = storage::AzureAnonymousCredentials{};
  }
  if (result.container.empty()) {
    return Err{std::string{"Azure URI must specify a container name"}};
  }
  result.account_blob_url = make_azure_account_url(
    result.blob_scheme, result.blob_authority, result.account_name);
  result.account_dfs_url = make_azure_account_url(
    result.dfs_scheme, result.dfs_authority, result.account_name);
  if (not result.account_name.empty()) {
    result.config.account_name = result.account_name;
  }
  if (not result.account_blob_url.empty()) {
    result.config.service_url = result.account_blob_url;
  }
  result.config.use_process_proxy = true;
  return result;
}

auto apply_azure_proxy(storage::AzureConfig& config,
                       proxy_settings const& proxies) -> void {
  auto endpoint = config.service_url.value_or(std::string{});
  if (endpoint.empty() and config.account_name
      and not config.account_name->empty()) {
    endpoint
      = fmt::format("https://{}.blob.core.windows.net", *config.account_name);
  }
  if (endpoint.empty()) {
    return;
  }
  auto [target_scheme, target_host] = extract_scheme_and_host(endpoint);
  config.use_process_proxy = false;
  if (auto proxy = proxy_for_target(proxies, target_scheme, target_host)) {
    config.proxy = storage::ProxyConfig{
      .scheme = std::move(proxy->scheme),
      .host = std::move(proxy->host),
      .port = proxy->port,
      .username = std::move(proxy->username),
      .password = std::move(proxy->password),
      .no_proxy = effective_no_proxy_for_target(target_host),
    };
  } else {
    config.proxy = None{};
  }
}

} // namespace tenzir
