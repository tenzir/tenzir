//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2016 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/http.hpp"

#include "tenzir/concept/parseable/tenzir/ip.hpp"
#include "tenzir/concept/parseable/to.hpp"
#include "tenzir/curl.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/env.hpp"
#include "tenzir/detail/narrow.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/http_pool.hpp"
#include "tenzir/ip.hpp"
#include "tenzir/nova/materialize.hpp"
#include "tenzir/series_builder.hpp"
#include "tenzir/view3.hpp"

#include <boost/url/parse.hpp>
#include <boost/url/url.hpp>
#include <folly/portability/Time.h>
#include <proxygen/lib/http/coro/HTTPError.h>
#include <proxygen/lib/http/coro/client/HTTPClient.h>
#include <proxygen/lib/utils/URL.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <mutex>
#include <string_view>
#include <utility>

namespace tenzir::http {

auto is_retryable_http_error(proxygen::coro::HTTPErrorCode code) -> bool {
  using code_t = proxygen::coro::HTTPErrorCode;
  return code == code_t::TRANSPORT_EOF or code == code_t::TRANSPORT_READ_ERROR
         or code == code_t::TRANSPORT_WRITE_ERROR
         or code == code_t::READ_TIMEOUT or code == code_t::WRITE_TIMEOUT;
}

auto is_retryable_http_status(uint16_t status_code) -> bool {
  return status_code == 429 or (status_code >= 500 and status_code <= 599);
}

namespace {

using std::chrono::system_clock;

/// Parses an HTTP date and returns a `system_clock` time point.
auto parse_http_date(std::string_view value)
  -> Option<system_clock::time_point> {
  if (value.empty()) {
    return None{};
  }
  auto tm = std::tm{};
  auto parsed = std::string{value};
  if (::strptime(parsed.c_str(), "%a, %d %b %Y %H:%M:%S GMT", &tm) != nullptr
      or ::strptime(parsed.c_str(), "%a, %d-%b-%y %H:%M:%S GMT", &tm) != nullptr
      or ::strptime(parsed.c_str(), "%a %b %d %H:%M:%S %Y", &tm) != nullptr) {
    return system_clock::time_point{
      std::chrono::seconds{int64_t{timegm(&tm)}},
    };
  }
  return None{};
}

auto normalize_content_encoding(std::string_view encoding) -> std::string {
  return detail::ascii_tolower(detail::trim(encoding));
}

} // namespace

auto parse_retry_after(std::string_view value) -> Option<std::chrono::seconds> {
  if (value.empty()) {
    return None{};
  }
  auto seconds = uint64_t{};
  auto* begin = value.data();
  auto* end = value.data() + value.size();
  if (auto [ptr, ec] = std::from_chars(begin, end, seconds);
      ec == std::errc{} and ptr == end) {
    // Do not wrap an unsigned header value into a negative retry delay.
    if (not std::in_range<std::chrono::seconds::rep>(seconds)) {
      return None{};
    }
    return std::chrono::seconds{seconds};
  }
  auto retry_at = parse_http_date(value);
  if (not retry_at) {
    return None{};
  }
  auto now = system_clock::now();
  return std::chrono::duration_cast<std::chrono::seconds>(
    retry_at <= now ? system_clock::duration::zero() : *retry_at - now);
}

auto retry_delay_for_attempt(std::chrono::milliseconds retry_delay,
                             uint32_t attempt,
                             Option<std::chrono::seconds> retry_after)
  -> std::chrono::milliseconds {
  if (retry_after) {
    return *retry_after;
  }
  auto delay = retry_delay;
  auto max_delay = retry_delay * 16;
  for (auto i = uint32_t{0}; i < attempt; ++i) {
    auto next_delay = delay * 2;
    if (next_delay <= delay) {
      return max_delay;
    }
    delay = next_delay;
    if (delay > max_delay) {
      return max_delay;
    }
  }
  return delay;
}

namespace {

// Splits a raw HTTP Link header value into individual link-value items at
// top-level commas (not inside <...> or quoted strings).
auto split_link_header(std::string_view value)
  -> std::vector<std::string_view> {
  auto result = std::vector<std::string_view>{};
  auto start = size_t{0};
  auto in_angle = false;
  auto in_quotes = false;
  auto escaped = false;
  for (auto i = size_t{}; i < value.size(); ++i) {
    const auto c = value[i];
    if (escaped) {
      escaped = false;
      continue;
    }
    if (c == '\\' and in_quotes) {
      escaped = true;
      continue;
    }
    if (c == '"' and not in_angle) {
      in_quotes = not in_quotes;
      continue;
    }
    if (c == '<' and not in_quotes) {
      in_angle = true;
      continue;
    }
    if (c == '>' and not in_quotes) {
      in_angle = false;
      continue;
    }
    if (c == ',' and not in_quotes and not in_angle) {
      auto item = detail::trim(value.substr(start, i - start));
      if (not item.empty()) {
        result.push_back(item);
      }
      start = i + 1;
    }
  }
  auto item = detail::trim(value.substr(start));
  if (not item.empty()) {
    result.push_back(item);
  }
  return result;
}

// Splits link-value parameters at semicolons, honouring quoted-string escaping.
auto split_link_params(std::string_view value)
  -> std::pair<std::vector<std::string_view>, bool> {
  auto result = std::vector<std::string_view>{};
  auto start = size_t{0};
  auto in_quotes = false;
  auto escaped = false;
  for (auto i = size_t{}; i < value.size(); ++i) {
    const auto c = value[i];
    if (escaped) {
      escaped = false;
      continue;
    }
    if (c == '\\' and in_quotes) {
      escaped = true;
      continue;
    }
    if (c == '"') {
      in_quotes = not in_quotes;
      continue;
    }
    if (c == ';' and not in_quotes) {
      auto item = detail::trim(value.substr(start, i - start));
      if (not item.empty()) {
        result.push_back(item);
      }
      start = i + 1;
    }
  }
  auto item = detail::trim(value.substr(start));
  if (not item.empty()) {
    result.push_back(item);
  }
  return {std::move(result), not in_quotes};
}

// Returns true when "next" appears as a token in a rel parameter value.
auto rel_contains_next(std::string_view value) -> bool {
  value = detail::trim(value);
  if (value.size() >= 2 and value.front() == '"' and value.back() == '"') {
    value.remove_prefix(1);
    value.remove_suffix(1);
  }
  auto index = size_t{};
  while (index < value.size()) {
    while (index < value.size()
           and std::isspace(static_cast<unsigned char>(value[index])) != 0) {
      ++index;
    }
    const auto token_begin = index;
    while (index < value.size()
           and std::isspace(static_cast<unsigned char>(value[index])) == 0) {
      ++index;
    }
    const auto token = value.substr(token_begin, index - token_begin);
    if (not token.empty() and detail::ascii_icase_equal(token, "next")) {
      return true;
    }
  }
  return false;
}

// Parses a single RFC 8288 link-value and extracts its `rel=next` target URI.
// Returns Err(Unit) for malformed link-values.
auto next_link_target(std::string_view header)
  -> Result<Option<std::string_view>, Unit> {
  auto item = detail::trim(header);
  if (item.empty()) {
    return None{};
  }
  if (item.front() != '<') {
    return Err{Unit{}};
  }
  const auto uri_end = item.find('>');
  if (uri_end == std::string_view::npos) {
    return Err{Unit{}};
  }
  auto target = item.substr(1, uri_end - 1);
  auto params = item.substr(uri_end + 1);
  auto [param_parts, ok] = split_link_params(params);
  if (not ok) {
    return Err{Unit{}};
  }
  auto has_next = false;
  for (const auto part : param_parts) {
    const auto eq = part.find('=');
    auto name = detail::trim(part.substr(0, eq));
    if (name.empty() or not detail::ascii_icase_equal(name, "rel")) {
      continue;
    }
    if (eq == std::string_view::npos) {
      continue;
    }
    if (rel_contains_next(detail::trim(part.substr(eq + 1)))) {
      has_next = true;
      break;
    }
  }
  if (has_next) {
    return Option<std::string_view>{target};
  }
  return None{};
}

auto emit_odata_envelope_error(location paginate_loc, diagnostic_handler& dh)
  -> failure_or<OdataPage> {
  diagnostic::error(
    "expected OData response body to contain a top-level `value` array")
    .primary(paginate_loc)
    .emit(dh);
  return failure::promise();
}

/// Parses a URL host as an IP literal, also in brackets.
auto parse_host_ip(std::string_view host) -> Option<ip> {
  if (host.size() >= 2 and host.front() == '[' and host.back() == ']') {
    host.remove_prefix(1);
    host.remove_suffix(1);
  }
  if (auto address = to<ip>(std::string{host})) {
    return *address;
  }
  return None{};
}

} // namespace

auto tls_server_name(std::string_view host) -> std::string {
  if (parse_host_ip(host)) {
    return {};
  }
  return std::string{host};
}

auto is_same_host(std::string_view lhs, std::string_view rhs) -> bool {
  // IP literals have many spellings, such as `2001:db8::1` and
  // `2001:0db8:0:0:0:0:0:1`, so compare the addresses.
  auto const lhs_ip = parse_host_ip(lhs);
  auto const rhs_ip = parse_host_ip(rhs);
  if (lhs_ip or rhs_ip) {
    return lhs_ip and rhs_ip and *lhs_ip == *rhs_ip;
  }
  auto strip_root = [](std::string_view host) {
    if (host.size() > 1 and host.ends_with('.')) {
      host.remove_suffix(1);
    }
    return host;
  };
  return detail::ascii_icase_equal(strip_root(lhs), strip_root(rhs));
}

auto add_default_url_scheme(std::string& url, bool tls_enabled) -> void {
  if (not url.starts_with("http://") and not url.starts_with("https://")) {
    url.insert(0, tls_enabled ? "https://" : "http://");
  }
}

auto is_tls_enabled(Option<located<data>> const& tls,
                    tls_options::options options,
                    std::string_view url_when_missing) -> bool {
  if (tls) {
    auto tls_opts = tls_options{*tls, options};
    return tls_opts.get_tls().inner;
  }
  return not url_when_missing.starts_with("http://");
}

auto normalize_url_and_tls(Option<located<data>> const& tls, std::string& url,
                           location url_loc, diagnostic_handler& dh,
                           const caf::actor_system_config& cfg,
                           tls_options::options options) -> failure_or<bool> {
  auto tls_opts = tls_options::from_optional(tls, options);
  TRY(tls_opts.validate(url, url_loc, dh));
  TRY(auto resolved, tls_opts.resolve(cfg, dh));
  add_default_url_scheme(url, resolved.tls.inner);
  return url.starts_with("https://");
}

auto make_http_pool_config(Option<located<data>> const& tls, std::string& url,
                           location url_loc, diagnostic_handler& dh,
                           std::chrono::milliseconds request_timeout,
                           const caf::actor_system_config& cfg,
                           tls_options::options options)
  -> failure_or<HttpPoolConfig> {
  auto tls_opts = tls_options::from_optional(tls, options);
  TRY(tls_opts.validate(url, url_loc, dh));
  TRY(auto resolved, tls_opts.resolve(cfg, dh));
  add_default_url_scheme(url, resolved.tls.inner);
  auto config = HttpPoolConfig{
    .tls = HttpClientTls{resolved},
    .request_timeout = request_timeout,
    .on_retry = {},
  };
  if (url.starts_with("https://")) {
    TRY(config.tls, HttpClientTls::make(std::move(resolved),
                                        proxygen::URL{url}.getHost(), dh));
  }
  return config;
}

auto make_headers(located<nova::Record> const& headers, diagnostic_handler& dh)
  -> failure_or<std::vector<Header>> {
  auto result = std::vector<Header>{};
  result.reserve(headers.inner.size());
  for (auto const& [name, value] : headers.inner) {
    if (auto const* str = try_as<nova::String>(&value)) {
      result.push_back({name, *str});
    } else if (auto const* secret = try_as<nova::Secret>(&value)) {
      TRY(auto revealed,
          nova::reveal_string(*secret, name, headers.source, dh));
      result.push_back({name, std::move(revealed)});
    } else {
      diagnostic::error("header values must be `string` or `secret`")
        .primary(headers)
        .emit(dh);
      return failure::promise();
    }
  }
  return result;
}

auto find(std::span<http::Header const> headers, std::string_view name)
  -> Option<std::string> {
  for (auto const& [header_name, value] : headers) {
    if (detail::ascii_icase_equal(header_name, name)) {
      return value;
    }
  }
  return None{};
}

auto erase(std::vector<http::Header>& headers, std::string_view name) -> void {
  std::erase_if(headers, [&](auto const& kv) {
    return detail::ascii_icase_equal(kv.name, name);
  });
}

auto set(std::vector<http::Header>& headers, std::string name,
         std::string value) -> void {
  http::erase(headers, name);
  headers.push_back({std::move(name), std::move(value)});
}

auto Message::header(const std::string& name) -> Header* {
  for (auto& candidate : headers) {
    if (detail::ascii_icase_equal(candidate.name, name)) {
      return &candidate;
    }
  }
  return nullptr;
}

auto Message::header(const std::string& name) const -> Header const* {
  // We use a const_cast to avoid duplicating logic.
  auto* self = const_cast<Message*>(this);
  return self->header(name);
}

auto RequestItem::parse(std::string_view str) -> Option<RequestItem> {
  auto is_valid_header_name = [](std::string_view name) {
    for (char c : name) {
      if (std::isalnum(static_cast<unsigned char>(c)) == 0 and c != '-'
          and c != '_') {
        return false;
      }
    }
    return true;
  };
  auto xs = detail::split_escaped(str, ":=@", "\\", 1);
  if (xs.size() == 2) {
    return RequestItem{.type = file_data_json, .key = xs[0], .value = xs[1]};
  }
  xs = detail::split_escaped(str, ":=", "\\", 1);
  if (xs.size() == 2) {
    return RequestItem{.type = data_json, .key = xs[0], .value = xs[1]};
  }
  xs = detail::split_escaped(str, ":", "\\", 1);
  if (xs.size() == 2 and is_valid_header_name(xs[0])) {
    return RequestItem{.type = header, .key = xs[0], .value = xs[1]};
  }
  xs = detail::split_escaped(str, "==", "\\", 1);
  if (xs.size() == 2) {
    return RequestItem{.type = url_param, .key = xs[0], .value = xs[1]};
  }
  xs = detail::split_escaped(str, "=@", "\\", 1);
  if (xs.size() == 2) {
    return RequestItem{.type = file_data, .key = xs[0], .value = xs[1]};
  }
  xs = detail::split_escaped(str, "@", "\\", 1);
  if (xs.size() == 2) {
    return RequestItem{.type = file_form, .key = xs[0], .value = xs[1]};
  }
  xs = detail::split_escaped(str, "=", "\\", 1);
  if (xs.size() == 2) {
    return RequestItem{.type = data, .key = xs[0], .value = xs[1]};
  }
  return {};
}

auto apply(std::vector<RequestItem> items, Request& req) -> caf::error {
  auto body = record{};
  for (auto& item : items) {
    switch (item.type) {
      case RequestItem::header: {
        req.headers.emplace_back(std::move(item.key), std::move(item.value));
        break;
      }
      case RequestItem::data: {
        if (req.method.empty()) {
          req.method = "POST";
        }
        body.emplace(std::move(item.key), std::move(item.value));
        break;
      }
      case RequestItem::data_json: {
        if (req.method.empty()) {
          req.method = "POST";
        }
        auto data = from_json(item.value);
        if (not data) {
          return data.error();
        }
        body.emplace(std::move(item.key), std::move(*data));
        break;
      }
      case RequestItem::url_param: {
        auto pos = req.uri.find('?');
        if (pos == std::string::npos) {
          req.uri += '?';
        } else if (pos + 1 != req.uri.size()) {
          req.uri += '&';
        }
        req.uri += fmt::format("{}={}", curl::escape(item.key),
                               curl::escape(item.value));
        break;
      }
      default:
        return caf::make_error(ec::unimplemented, "unsupported item type");
    }
  }
  auto json_encode = [](const auto& x) {
    auto result = to_json(x, {.oneline = true});
    TENZIR_ASSERT(result);
    return std::move(*result);
  };
  auto url_encode = [](const auto& x) {
    return curl::escape(flatten(x));
  };

  // We assemble an Accept header as we go, unless we have one already.
  auto accept = Option<std::vector<std::string>>{};
  if (req.header("Accept") == nullptr) {
    accept = std::vector<std::string>{"*/*"};
  }
  // If the user provided any request body data, we default to JSON encoding.
  // The user can override this behavior by setting a Content-Type header.
  const auto* content_type_header = req.header("Content-Type");
  if (content_type_header != nullptr
      and not content_type_header->value.empty()) {
    // Encode request body based on provided Content-Type header value.
    const auto& content_type = content_type_header->value;
    if (content_type.starts_with("application/x-www-form-urlencoded")) {
      if (not body.empty()) {
        req.body = url_encode(body);
        TENZIR_DEBUG("urlencoded request body: {}", req.body);
      }
    } else if (content_type.starts_with("application/json")) {
      if (not body.empty()) {
        req.body = json_encode(body);
        if (accept) {
          accept->insert(accept->begin(), "application/json");
        }
        TENZIR_DEBUG("JSON-encoded request body: {}", req.body);
      }
    } else {
      return caf::make_error(ec::parse_error,
                             fmt::format("cannot encode HTTP request body "
                                         "with Content-Type: {}",
                                         content_type));
    }
  } else if (not body.empty()) {
    // Without a Content-Type, we assume JSON.
    req.body = json_encode(body);
    req.headers.emplace_back("Content-Type", "application/json");
    if (accept) {
      accept->insert(accept->begin(), "application/json");
    }
  }
  // Add an Accept header unless we have one already.
  if (accept) {
    auto value = fmt::format("{}", fmt::join(*accept, ", "));
    req.headers.emplace_back("Accept", std::move(value));
  }
  return {};
}

auto compress_request_body(std::string body, std::string_view encoding,
                           diagnostic_handler& dh, location loc)
  -> EncodedRequestBody {
  auto normalized_encoding = normalize_content_encoding(encoding);
  if (normalized_encoding.empty()) {
    return {.body = std::move(body)};
  }
  auto compression_type
    = arrow::util::Codec::GetCompressionType(normalized_encoding);
  if (not compression_type.ok()) {
    diagnostic::warning("invalid Content-Encoding: `{}`", encoding)
      .primary(loc)
      .hint("must be one of `brotli`, `bz2`, `gzip`, `lz4`, `zstd`")
      .note("sending uncompressed body")
      .emit(dh);
    return {.body = std::move(body)};
  }
  auto codec = arrow::util::Codec::Create(
    compression_type.ValueUnsafe(), arrow::util::kUseDefaultCompressionLevel);
  if (not codec.ok() or not codec.ValueUnsafe()) {
    diagnostic::warning("failed to create codec for Content-Encoding: `{}`",
                        normalized_encoding)
      .primary(loc)
      .note("sending uncompressed body")
      .emit(dh);
    return {.body = std::move(body)};
  }
  auto const* input = reinterpret_cast<uint8_t const*>(body.data());
  auto const input_size = detail::narrow<int64_t>(body.size());
  auto compressed = std::string{};
  compressed.resize(codec.ValueUnsafe()->MaxCompressedLen(input_size, input));
  auto* output = reinterpret_cast<uint8_t*>(compressed.data());
  auto result = codec.ValueUnsafe()->Compress(
    input_size, input, detail::narrow<int64_t>(compressed.size()), output);
  if (not result.ok()) {
    diagnostic::warning("failed to compress request body: {}",
                        result.status().ToStringWithoutContextLines())
      .primary(loc)
      .note("sending uncompressed body")
      .emit(dh);
    return {.body = std::move(body)};
  }
  compressed.resize(detail::narrow<size_t>(result.ValueUnsafe()));
  return {
    .body = std::move(compressed),
    .content_encoding = std::move(normalized_encoding),
  };
}

auto add_request_body_headers(std::vector<Header>& headers,
                              EncodedRequestBody const& body) -> void {
  http::set(headers, "Content-Length", fmt::to_string(body.body.size()));
  if (body.content_encoding) {
    http::set(headers, "Content-Encoding", *body.content_encoding);
  }
}

auto add_request_body_headers(std::map<std::string, std::string>& headers,
                              EncodedRequestBody const& body) -> void {
  headers["Content-Length"] = fmt::to_string(body.body.size());
  if (body.content_encoding) {
    headers["Content-Encoding"] = *body.content_encoding;
  }
}

auto make_decompressor(std::string_view encoding, diagnostic_handler& dh)
  -> Option<std::shared_ptr<arrow::util::Decompressor>> {
  auto normalized_encoding = normalize_content_encoding(encoding);
  if (normalized_encoding.empty()) {
    return None{};
  }
  auto compression_type
    = arrow::util::Codec::GetCompressionType(normalized_encoding);
  if (not compression_type.ok()) {
    diagnostic::warning("invalid Content-Encoding: `{}`", encoding)
      .hint("must be one of `brotli`, `bz2`, `gzip`, `lz4`, `zstd`")
      .note("skipping decompression")
      .emit(dh);
    return None{};
  }
  auto codec = arrow::util::Codec::Create(
    compression_type.ValueUnsafe(), arrow::util::kUseDefaultCompressionLevel);
  if (not codec.ok() or not codec.ValueUnsafe()) {
    diagnostic::warning("failed to create codec for Content-Encoding: `{}`",
                        normalized_encoding)
      .note("skipping decompression")
      .emit(dh);
    return None{};
  }
  auto dec = codec.ValueUnsafe()->MakeDecompressor();
  if (not dec.ok()) {
    diagnostic::warning("failed to create decompressor for Content-Encoding: "
                        "`{}`",
                        normalized_encoding)
      .note("skipping decompression")
      .emit(dh);
    return None{};
  }
  return std::move(dec.ValueUnsafe());
}

namespace {
template <class Buffer>
struct DecompressBufferResult {
  Buffer bytes;
  bool finished;
};

template <class Buffer>
auto decompress_chunk_impl(arrow::util::Decompressor& decompressor,
                           std::span<std::byte const> input,
                           diagnostic_handler& dh, size_t max_output_size)
  -> Result<DecompressBufferResult<Buffer>, uint16_t> {
  auto out = Buffer{};
  auto const initial_size
    = std::min(max_output_size, std::max<size_t>(input.size_bytes() * 2, 64));
  out.resize(initial_size);
  auto scratch = std::byte{};
  auto written = size_t{};
  auto read = size_t{};
  auto finished = false;
  while (read < input.size_bytes()) {
    auto const output_size = out.size() - written;
    auto* output = output_size == 0
                     ? reinterpret_cast<uint8_t*>(&scratch)
                     : reinterpret_cast<uint8_t*>(out.data() + written);
    auto result = decompressor.Decompress(
      detail::narrow<int64_t>(input.size_bytes() - read),
      reinterpret_cast<uint8_t const*>(input.data() + read),
      detail::narrow<int64_t>(output_size), output);
    if (not result.ok()) {
      diagnostic::warning("failed to decompress: {}",
                          result.status().ToString())
        .note("rejecting compressed body")
        .emit(dh);
      return Err{(uint16_t)400}; // bad request
    }
    auto const bytes_written = detail::narrow<size_t>(result->bytes_written);
    if (bytes_written > max_output_size - written) [[unlikely]] {
      diagnostic::warning("decompressed output exceeds limit").emit(dh);
      return Err{(uint16_t)413}; // payload too large
    }
    written += bytes_written;
    read += detail::narrow<size_t>(result->bytes_read);
    if (result->need_more_output) {
      if (out.size() >= max_output_size) [[unlikely]] {
        diagnostic::warning("decompressed output exceeds limit").emit(dh);
        return Err{(uint16_t)413}; // payload too large
      }
      auto next_size = std::min(out.size() * 2, max_output_size);
      out.resize(next_size);
    }
    // Reset gracefully when a compressed stream ends to handle concatenated
    // compressed streams (e.g. multiple gzip members in one body).
    finished = decompressor.IsFinished();
    if (finished) {
      if (auto reset = decompressor.Reset(); not reset.ok()) {
        diagnostic::warning("failed to reset decompressor: {}",
                            reset.ToString())
          .note("rejecting compressed body")
          .emit(dh);
        return Err{(uint16_t)400}; // bad request
      }
    }
  }
  out.resize(written);
  return DecompressBufferResult<Buffer>{std::move(out), finished};
}
} // namespace

auto decompress_chunk(arrow::util::Decompressor& decompressor,
                      std::span<std::byte const> input, diagnostic_handler& dh,
                      size_t max_output_size) -> Result<blob, uint16_t> {
  auto result
    = decompress_chunk_impl<blob>(decompressor, input, dh, max_output_size);
  if (result.is_err()) {
    return Err{std::move(result).unwrap_err()};
  }
  return std::move(result).unwrap().bytes;
}

auto decompress_chunk_with_status(arrow::util::Decompressor& decompressor,
                                  std::span<std::byte const> input,
                                  diagnostic_handler& dh,
                                  size_t max_output_size)
  -> Result<DecompressChunkResult, uint16_t> {
  auto result
    = decompress_chunk_impl<blob>(decompressor, input, dh, max_output_size);
  if (result.is_err()) {
    return Err{std::move(result).unwrap_err()};
  }
  auto output = std::move(result).unwrap();
  return DecompressChunkResult{std::move(output.bytes), output.finished};
}

auto decompress_chunk_simdjson(arrow::util::Decompressor& decompressor,
                               std::span<std::byte const> input,
                               diagnostic_handler& dh, size_t max_output_size)
  -> Result<SimdjsonPaddedBuffer, uint16_t> {
  auto result = decompress_chunk_impl<SimdjsonPaddedBuffer>(
    decompressor, input, dh, max_output_size);
  if (result.is_err()) {
    return Err{std::move(result).unwrap_err()};
  }
  return std::move(result).unwrap().bytes;
}

auto parse_pagination_mode(std::string_view mode) -> Option<PaginationMode> {
  if (mode == "link") {
    return PaginationMode::link;
  }
  if (mode == "odata") {
    return PaginationMode::odata;
  }
  return None{};
}

auto next_url_from_link_headers(std::vector<Header> const& response_headers,
                                std::string const& base_url,
                                location paginate_loc, diagnostic_handler& dh)
  -> Option<std::string> {
  auto base = boost::urls::parse_uri_reference(base_url);
  if (not base) {
    diagnostic::warning("failed to parse request URI for link pagination: {}",
                        base.error().message())
      .primary(paginate_loc)
      .note("stopping pagination")
      .emit(dh);
    return None{};
  }
  auto malformed = false;
  for (auto const& [name, value] : response_headers) {
    if (not detail::ascii_icase_equal(name, "link")) {
      continue;
    }
    for (auto header : split_link_header(value)) {
      auto parsed = next_link_target(header);
      if (parsed.is_err()) {
        malformed = true;
        continue;
      }
      auto target = parsed.unwrap();
      if (not target) {
        continue;
      }
      auto ref = boost::urls::parse_uri_reference(*target);
      if (not ref) {
        diagnostic::warning("invalid `rel=next` URL in Link header: {}",
                            ref.error().message())
          .primary(paginate_loc)
          .note("stopping pagination")
          .emit(dh);
        return None{};
      }
      auto resolved = boost::urls::url{};
      if (auto r = boost::urls::resolve(*base, *ref, resolved); not r) {
        diagnostic::warning("failed to resolve `rel=next` URL: {}",
                            r.error().message())
          .primary(paginate_loc)
          .note("stopping pagination")
          .emit(dh);
        return None{};
      }
      return Option<std::string>{std::string{resolved.buffer()}};
    }
  }
  if (malformed) {
    diagnostic::warning("failed to parse Link header for pagination")
      .primary(paginate_loc)
      .note("stopping pagination")
      .emit(dh);
  }
  return None{};
}

auto extract_odata_page(table_slice const& slice, location paginate_loc,
                        diagnostic_handler& dh) -> failure_or<OdataPage> {
  if (slice.rows() != 1) {
    return emit_odata_envelope_error(paginate_loc, dh);
  }
  auto result = OdataPage{};
  auto builder = series_builder{};
  auto saw_body = false;
  for (auto body : values3(slice)) {
    saw_body = true;
    auto value = Option<data_view3>{None{}};
    for (auto const& [key, field] : body) {
      if (key == "@odata.nextLink") {
        if (auto const* next = try_as<std::string_view>(&field)) {
          result.next_url = std::string{*next};
        }
        continue;
      }
      if (key == "value") {
        value = field;
      }
    }
    if (not value) {
      return emit_odata_envelope_error(paginate_loc, dh);
    }
    auto const* items = try_as<view3<list>>(&*value);
    if (not items) {
      return emit_odata_envelope_error(paginate_loc, dh);
    }
    for (auto item : *items) {
      auto const* item_record = try_as<view3<record>>(item);
      if (not item_record) {
        diagnostic::error("expected OData `value` array to contain objects")
          .primary(paginate_loc)
          .emit(dh);
        return failure::promise();
      }
      auto output = builder.record();
      for (auto const& [key, field] : *item_record) {
        if (key.starts_with("@odata.")) {
          continue;
        }
        output.field(key, field);
      }
    }
  }
  if (not saw_body) {
    return emit_odata_envelope_error(paginate_loc, dh);
  }
  result.events = builder.finish_as_table_slice();
  return result;
}

auto to_http_response(proxygen::coro::HTTPClient::Response& resp) -> Response {
  auto result = Response{};
  TENZIR_ASSERT_ALWAYS(resp.headers);
  result.status_code = resp.headers->getStatusCode();
  resp.headers->getHeaders().forEach(
    [&](std::string const& name, std::string const& value) {
      result.headers.push_back({name, value});
    });
  if (not resp.body.empty()) {
    result.body = resp.body.move()->to<std::string>();
  }
  return result;
}

auto to_http_response(proxygen::HTTPMessage const& headers) -> Response {
  auto result = Response{};
  result.status_code = headers.getStatusCode();
  headers.getHeaders().forEach(
    [&](std::string const& name, std::string const& value) {
      result.headers.push_back({name, value});
    });
  return result;
}

auto ensure_default_ca_paths() -> void {
  static std::once_flag flag;
  std::call_once(flag, [] {
    auto ca_paths = std::vector<std::string>{};
    // Contexts with OpenSSL's default verify paths honor `SSL_CERT_FILE`, so
    // Proxygen's default contexts should trust the same bundle.
    if (auto file = detail::getenv("SSL_CERT_FILE");
        file and std::filesystem::exists(*file)) {
      ca_paths.push_back(std::move(*file));
    } else {
      for (auto const* path : {
             "/etc/ssl/certs/ca-certificates.crt",
             "/etc/pki/tls/cert.pem",
             "/etc/ssl/cert.pem",
           }) {
        if (std::filesystem::exists(path)) {
          ca_paths.emplace_back(path);
        }
      }
    }
    if (not ca_paths.empty()) {
      proxygen::coro::HTTPClient::setDefaultCAPaths(std::move(ca_paths));
    }
  });
}

} // namespace tenzir::http
