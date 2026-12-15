//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/azure.hpp"

#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/env.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/proxy_settings.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/storage/detail/classify.hpp"
#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/detail/retry.hpp"
#include "tenzir/try.hpp"
#include "tenzir/uuid.hpp"

#include <azure/core/base64.hpp>
#include <azure/core/context.hpp>
#include <azure/core/credentials/credentials.hpp>
#include <azure/core/datetime.hpp>
#include <azure/core/etag.hpp>
#include <azure/core/http/curl_transport.hpp>
#include <azure/core/http/http.hpp>
#include <azure/core/io/body_stream.hpp>
#include <azure/identity/default_azure_credential.hpp>
#include <azure/storage/blobs.hpp>
#include <azure/storage/common/storage_credential.hpp>
#include <fmt/format.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <ranges>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace tenzir::storage {

using namespace si_literals;

namespace blobs = Azure::Storage::Blobs;

namespace {

constexpr auto max_azure_block_size = uint64_t{4000} * uint64_t{1_Mi};
constexpr auto max_azure_blocks = size_t{50'000};
constexpr auto max_int64_u64
  = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());

auto to_time(Azure::DateTime const& value) -> time {
  return std::chrono::time_point_cast<duration>(
    static_cast<std::chrono::system_clock::time_point>(value));
}

auto check_call(CallOptions const& options, Op op, std::string const& location,
                bool maybe_applied = false) -> Result<void, Error> {
  if (is_cancelled(options)) {
    return Err{detail::make_cancelled_error(Provider::azure, op, location,
                                            maybe_applied)};
  }
  if (is_expired(options)) {
    return Err{
      detail::make_timeout_error(Provider::azure, op, location, maybe_applied)};
  }
  return {};
}

/// Binds an `Azure::Core::Context` to `CallOptions::deadline` and
/// `CallOptions::cancel_token`.
///
/// `callback_` is declared AFTER `context_` so it is deregistered before
/// `context_` is destroyed.
class ScopedAzureContext {
public:
  explicit ScopedAzureContext(CallOptions const& options) {
    if (options.deadline) {
      auto remaining = *options.deadline - std::chrono::steady_clock::now();
      auto until
        = std::chrono::time_point_cast<std::chrono::system_clock::duration>(
          std::chrono::system_clock::now() + remaining);
      context_ = Azure::Core::Context{}.WithDeadline(Azure::DateTime{until});
    }
    if (options.cancel_token.canBeCancelled()) {
      callback_.emplace(options.cancel_token, [this] {
        context_.Cancel();
      });
      if (options.cancel_token.isCancellationRequested()) {
        context_.Cancel();
      }
    }
  }

  ScopedAzureContext(ScopedAzureContext const&) = delete;
  auto operator=(ScopedAzureContext const&) -> ScopedAzureContext& = delete;

  auto get() -> Azure::Core::Context& {
    return context_;
  }

  auto get() const -> Azure::Core::Context const& {
    return context_;
  }

private:
  Azure::Core::Context context_;
  Option<folly::CancellationCallback> callback_;
};

auto map_cancelled(Op op, std::string location, CallOptions const& options)
  -> Error {
  auto const mutating = is_mutating(op);
  if (is_cancelled(options)) {
    return detail::make_cancelled_error(Provider::azure, op,
                                        std::move(location), mutating);
  }
  return detail::make_timeout_error(Provider::azure, op, std::move(location),
                                    mutating);
}

auto map_http_exception(Azure::Core::RequestFailedException const& error, Op op,
                        std::string location, CallOptions const& options,
                        Option<PutCondition> condition = None{}) -> Error {
  auto const mutating = is_mutating(op);
  if (is_cancelled(options)) {
    return detail::make_cancelled_error(Provider::azure, op,
                                        std::move(location), mutating);
  }
  auto status = static_cast<int>(error.StatusCode);
  auto code = detail::normalize_provider_code(Provider::azure, error.ErrorCode);
  if (not error.RawResponse and status == 0) {
    if (is_expired(options)) {
      return detail::make_timeout_error(Provider::azure, op,
                                        std::move(location), mutating);
    }
    return Error{
      .kind = ErrorKind::transport,
      .provider = Provider::azure,
      .op = op,
      .location = std::move(location),
      .http_status = None{},
      .code = code.empty() ? "TransportError" : std::move(code),
      .request_id = {},
      .detail = detail::transport_detail("Azure transport error"),
      .retryable = true,
      .maybe_applied = mutating,
    };
  }
  auto kind = detail::classify_azure_error(status, code, op, condition);
  auto maybe = mutating
               and (kind == ErrorKind::timeout or kind == ErrorKind::transport
                    or kind == ErrorKind::unavailable);
  return Error{
    .kind = kind,
    .provider = Provider::azure,
    .op = op,
    .location = std::move(location),
    .http_status = status > 0 ? Option<int>{status} : Option<int>{None{}},
    .code = std::move(code),
    .request_id = detail::sanitize_request_id(error.RequestId),
    .detail = detail::static_error_detail(Provider::azure, kind),
    .retryable = is_default_retryable(kind),
    .maybe_applied = maybe,
  };
}

auto map_auth_exception(Op op, std::string location) -> Error {
  return Error{
    .kind = ErrorKind::unauthenticated,
    .provider = Provider::azure,
    .op = op,
    .location = std::move(location),
    .http_status = None{},
    .code = "AuthenticationFailed",
    .request_id = {},
    .detail = detail::transport_detail("Azure credential acquisition failed"),
    .retryable = false,
    .maybe_applied = false,
  };
}

auto map_generic_exception(Op op, std::string location,
                           CallOptions const& options) -> Error {
  auto const mutating = is_mutating(op);
  if (is_cancelled(options)) {
    return detail::make_cancelled_error(Provider::azure, op,
                                        std::move(location), mutating);
  }
  if (is_expired(options)) {
    return detail::make_timeout_error(Provider::azure, op, std::move(location),
                                      mutating);
  }
  return Error{
    .kind = ErrorKind::transport,
    .provider = Provider::azure,
    .op = op,
    .location = std::move(location),
    .http_status = None{},
    .code = {},
    .request_id = {},
    .detail = detail::transport_detail("Azure client operation failed"),
    .retryable = true,
    .maybe_applied = mutating,
  };
}

/// Checks whether a container exists after a `DeleteIfExists` reports false
/// (which Azure returns for both missing blobs and missing containers).
auto check_container(blobs::BlobContainerClient const& container, Op op,
                     std::string const& container_location,
                     CallOptions const& options) -> Result<void, Error> {
  TRY(check_call(options, op, container_location));
  try {
    auto ctx = ScopedAzureContext{options};
    std::ignore = container.GetProperties({}, ctx.get());
    TRY(check_call(options, op, container_location));
    return {};
  } catch (Azure::Core::OperationCancelledException const&) {
    return Err{map_cancelled(op, container_location, options)};
  } catch (Azure::Storage::StorageException const& error) {
    return Err{map_http_exception(error, op, container_location, options)};
  } catch (Azure::Core::Credentials::AuthenticationException const&) {
    return Err{map_auth_exception(op, container_location)};
  } catch (Azure::Core::RequestFailedException const& error) {
    return Err{map_http_exception(error, op, container_location, options)};
  } catch (std::exception const&) {
    return Err{map_generic_exception(op, container_location, options)};
  }
}

auto iequals(std::string_view lhs, std::string_view rhs) -> bool {
  if (lhs.size() != rhs.size()) {
    return false;
  }
  for (size_t i = 0; i < lhs.size(); ++i) {
    if (std::tolower(static_cast<unsigned char>(lhs[i]))
        != std::tolower(static_cast<unsigned char>(rhs[i]))) {
      return false;
    }
  }
  return true;
}

auto to_lower_copy(std::string_view input) -> std::string {
  auto out = std::string{input};
  std::ranges::transform(out, out.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return out;
}

/// Returns `true` if `item` is an ADLS Gen2 / HNS directory stub or empty
/// directory placeholder marker.
auto is_hns_directory_stub(blobs::Models::BlobItem const& item) -> bool {
  if (auto it = item.Details.Metadata.find("hdi_isfolder");
      it != item.Details.Metadata.end() and iequals(it->second, "true")) {
    return true;
  }
  auto size
    = item.BlobSize >= 0 ? static_cast<uint64_t>(item.BlobSize) : uint64_t{0};
  return detail::is_directory_marker(item.Name, size);
}

auto extract_scheme_and_host(std::string_view url)
  -> std::pair<std::string, std::string> {
  auto scheme = std::string{"https"};
  auto rest = url;
  if (auto pos = url.find("://"); pos != std::string_view::npos) {
    scheme = std::string{url.substr(0, pos)};
    rest = url.substr(pos + 3);
  }
  if (auto slash = rest.find('/'); slash != std::string_view::npos) {
    rest = rest.substr(0, slash);
  }
  if (auto at = rest.rfind('@'); at != std::string_view::npos) {
    rest = rest.substr(at + 1);
  }
  auto host = std::string{rest};
  if (not host.empty() and host.front() == '[') {
    if (auto close = host.find(']'); close != std::string::npos) {
      host = host.substr(0, close + 1);
    }
  } else if (auto colon = host.rfind(':'); colon != std::string::npos) {
    host = host.substr(0, colon);
  }
  return {std::move(scheme), std::move(host)};
}

/// Returns true if any process-level proxy environment variable is set.
auto has_env_proxy() -> bool {
  for (auto const* name : {"HTTP_PROXY", "http_proxy", "HTTPS_PROXY",
                           "https_proxy", "ALL_PROXY", "all_proxy"}) {
    if (auto val = tenzir::detail::getenv(name); val and not val->empty()) {
      return true;
    }
  }
  auto const& ps = get_proxy_settings();
  return ps.http_proxy.has_value() or ps.https_proxy.has_value();
}

/// Evaluates an explicit comma-separated `NO_PROXY` list against `host`.
auto matches_no_proxy(std::string_view host, std::string_view no_proxy)
  -> bool {
  auto norm_host = to_lower_copy(host);
  if (norm_host.size() >= 2 and norm_host.front() == '['
      and norm_host.back() == ']') {
    norm_host = norm_host.substr(1, norm_host.size() - 2);
  }
  for (auto part : std::views::split(no_proxy, ',')) {
    auto entry
      = tenzir::detail::trim(std::string_view{part.begin(), part.end()});
    if (entry.empty()) {
      continue;
    }
    if (entry == "*") {
      return true;
    }
    auto norm_entry = to_lower_copy(entry);
    if (norm_entry.starts_with('[')) {
      if (auto close = norm_entry.find(']'); close != std::string::npos) {
        norm_entry = norm_entry.substr(1, close - 1);
      }
    } else if (std::ranges::count(norm_entry, ':') == 1) {
      norm_entry.resize(norm_entry.find(':'));
    }
    if (norm_entry.starts_with('.')) {
      norm_entry.erase(0, 1);
    }
    if (norm_host == norm_entry
        or norm_host.ends_with(fmt::format(".{}", norm_entry))) {
      return true;
    }
  }
  return false;
}

/// Best-effort extraction of service URL from an Azure connection string so
/// proxy/no_proxy rules evaluate against the actual target host.
auto service_url_from_connection_string(std::string_view cs) -> std::string {
  auto endpoint = std::string{};
  auto account = std::string{};
  auto protocol = std::string{"https"};
  auto suffix = std::string{"core.windows.net"};
  for (auto part : std::views::split(cs, ';')) {
    auto kv = std::string_view{part.begin(), part.end()};
    auto eq = kv.find('=');
    if (eq == std::string_view::npos) {
      continue;
    }
    auto k = to_lower_copy(tenzir::detail::trim(kv.substr(0, eq)));
    auto v = tenzir::detail::trim(kv.substr(eq + 1));
    if (k == "blobendpoint") {
      endpoint = std::string{v};
    } else if (k == "accountname") {
      account = std::string{v};
    } else if (k == "defaultendpointsprotocol" and not v.empty()) {
      protocol = to_lower_copy(v);
    } else if (k == "endpointsuffix" and not v.empty()) {
      suffix = std::string{v};
    }
  }
  if (not endpoint.empty()) {
    return endpoint;
  }
  if (not account.empty()) {
    return fmt::format("{}://{}.blob.{}", protocol, account, suffix);
  }
  return {};
}

auto make_block_id(std::string_view nonce, uint64_t index) -> std::string {
  // Azure requires every block ID for a blob to share the exact same length.
  auto raw = fmt::format("{}-{:08}", nonce, index);
  auto bytes = std::vector<uint8_t>{raw.begin(), raw.end()};
  return Azure::Core::Convert::Base64Encode(bytes);
}

/// Validate the actual range before exposing a stream. A proxy that ignores
/// Range must not turn a suffix read into a read from offset zero.
auto check_download_range(blobs::Models::DownloadBlobResult const& value,
                          ByteRange const& range, Op op,
                          std::string const& location)
  -> Result<uint64_t, Error> {
  auto const& actual = value.ContentRange;
  if (value.BlobSize >= 0 and actual.Offset >= 0
      and static_cast<uint64_t>(actual.Offset) == range.offset
      and actual.Offset <= value.BlobSize) {
    auto const remaining
      = static_cast<uint64_t>(value.BlobSize - actual.Offset);
    auto const expected = std::min(remaining, range.length.value_or(remaining));
    if (actual.Length.HasValue()
        and static_cast<uint64_t>(actual.Length.Value()) == expected) {
      return expected;
    }
  }
  return Err{
    detail::make_error(ErrorKind::corrupt, Provider::azure, op, location,
                       "Azure download returned a mismatched byte range")};
}

/// Streaming Azure reader that tracks exact byte offset and pins the blob's
/// ETag so transient mid-stream errors retry via ranged `Download` without
/// duplicating, skipping, or mixing blob versions.
class AzureObjectReader final : public ObjectReader {
public:
  AzureObjectReader(std::shared_ptr<blobs::BlockBlobClient> blob,
                    std::unique_ptr<Azure::Core::IO::BodyStream> stream,
                    ObjectInfo info, uint64_t next_offset,
                    Option<uint64_t> expected_end,
                    Option<Azure::ETag> pinned_etag, RetryPolicy retry,
                    std::string location)
    : blob_{std::move(blob)},
      stream_{std::move(stream)},
      info_{std::move(info)},
      next_offset_{next_offset},
      expected_end_{expected_end},
      pinned_etag_{std::move(pinned_etag)},
      retry_{retry},
      location_{std::move(location)},
      eof_{not stream_ and expected_end_.has_value()
           and next_offset_ >= *expected_end_} {
  }

  auto provider() const -> Provider override {
    return Provider::azure;
  }

  auto read(std::span<std::byte> buffer, CallOptions const& options)
    -> Result<size_t, Error> override {
    TRY(check_call(options, Op::read, location_));
    if (eof_ or buffer.empty()) {
      return size_t{0};
    }
    return detail::retry_sync(
      retry_, options, true,
      [&](CallOptions const& opts) -> Result<size_t, Error> {
        TRY(check_call(opts, Op::read, location_));
        try {
          auto ctx = ScopedAzureContext{opts};
          if (need_reopen_ or not stream_) {
            if (next_offset_ > 0 and not pinned_etag_) {
              return Err{detail::make_error(
                ErrorKind::corrupt, Provider::azure, Op::read, location_,
                "cannot resume Azure stream read without an ETag")};
            }
            if (next_offset_ > max_int64_u64) {
              return Err{detail::make_error(
                ErrorKind::invalid_argument, Provider::azure, Op::read,
                location_, "read offset exceeds signed 64-bit bounds")};
            }
            auto dl_opts = blobs::DownloadBlobOptions{};
            if (pinned_etag_) {
              dl_opts.AccessConditions.IfMatch = *pinned_etag_;
            }
            if (next_offset_ > 0) {
              auto range = Azure::Core::Http::HttpRange{};
              range.Offset = static_cast<int64_t>(next_offset_);
              dl_opts.Range = range;
            }
            auto response = blob_->Download(dl_opts, ctx.get());
            if (is_cancelled(opts) or is_expired(opts)) {
              stream_.reset();
              need_reopen_ = true;
              TRY(check_call(opts, Op::read, location_));
            }
            TRY(check_download_range(response.Value,
                                     ByteRange{.offset = next_offset_},
                                     Op::read, location_));
            if (static_cast<uint64_t>(response.Value.BlobSize) != info_.size) {
              return Err{detail::make_error(
                ErrorKind::corrupt, Provider::azure, Op::read, location_,
                "Azure blob size changed during read")};
            }
            stream_ = std::move(response.Value.BodyStream);
            need_reopen_ = false;
          }
          auto n = stream_->Read(reinterpret_cast<uint8_t*>(buffer.data()),
                                 buffer.size(), ctx.get());
          if (is_cancelled(opts) or is_expired(opts)) {
            stream_.reset();
            need_reopen_ = true;
            TRY(check_call(opts, Op::read, location_));
          }
          if (n == 0) {
            if (expected_end_ and next_offset_ < *expected_end_) {
              stream_.reset();
              need_reopen_ = true;
              return Err{detail::make_error(
                ErrorKind::transport, Provider::azure, Op::read, location_,
                detail::transport_detail("Azure response stream ended "
                                         "prematurely"))};
            }
            eof_ = true;
            return size_t{0};
          }
          if (expected_end_ and n > *expected_end_ - next_offset_) {
            return Err{detail::make_error(
              ErrorKind::corrupt, Provider::azure, Op::read, location_,
              "Azure response exceeded the requested range")};
          }
          next_offset_ += static_cast<uint64_t>(n);
          return n;
        } catch (Azure::Core::OperationCancelledException const&) {
          stream_.reset();
          need_reopen_ = true;
          return Err{map_cancelled(Op::read, location_, opts)};
        } catch (Azure::Storage::StorageException const& error) {
          stream_.reset();
          need_reopen_ = true;
          return Err{map_http_exception(error, Op::read, location_, opts)};
        } catch (Azure::Core::Credentials::AuthenticationException const&) {
          stream_.reset();
          need_reopen_ = true;
          return Err{map_auth_exception(Op::read, location_)};
        } catch (Azure::Core::RequestFailedException const& error) {
          stream_.reset();
          need_reopen_ = true;
          return Err{map_http_exception(error, Op::read, location_, opts)};
        } catch (std::exception const&) {
          stream_.reset();
          need_reopen_ = true;
          return Err{map_generic_exception(Op::read, location_, opts)};
        }
      });
  }

  auto info() const -> ObjectInfo const& override {
    return info_;
  }

private:
  // `blob_` MUST be declared BEFORE `stream_` so `stream_` (Azure's
  // `ReliableStream`, whose internal retry callback captures `BlobClient*`) is
  // always destroyed before `blob_`.
  std::shared_ptr<blobs::BlockBlobClient> blob_;
  std::unique_ptr<Azure::Core::IO::BodyStream> stream_;
  ObjectInfo info_;
  uint64_t next_offset_ = 0;
  Option<uint64_t> expected_end_ = None{};
  Option<Azure::ETag> pinned_etag_ = None{};
  RetryPolicy retry_ = RetryPolicy::disabled();
  std::string location_;
  bool need_reopen_ = false;
  bool eof_ = false;
};

} // namespace

struct AzureBlobClient::State {
  AzureConfig config;
  std::string sanitized_service_url;
  std::shared_ptr<blobs::BlobServiceClient const> service_client;

  auto copy_blob(std::string_view src_container, std::string_view src_key,
                 std::string_view dst_container, std::string_view dst_key,
                 CallOptions const& options) const
    -> Result<ObjectInfo, Error> {
    auto loc = detail::make_location(
      Provider::azure,
      detail::make_location(Provider::azure, sanitized_service_url,
                            dst_container),
      dst_key);
    TRY(check_call(options, Op::copy, loc));
    if (src_container.empty() or src_key.empty() or dst_container.empty()
        or dst_key.empty()) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::azure, Op::copy, std::move(loc),
        "source and destination container and key must not be empty")};
    }
    auto copy_started = false;
    try {
      auto ctx = ScopedAzureContext{options};
      auto src_blob
        = service_client->GetBlobContainerClient(std::string{src_container})
            .GetBlockBlobClient(std::string{src_key});
      auto dst_blob
        = service_client->GetBlobContainerClient(std::string{dst_container})
            .GetBlockBlobClient(std::string{dst_key});
      auto copy_op
        = dst_blob.StartCopyFromUri(src_blob.GetUrl(), {}, ctx.get());
      copy_started = true;
      // Extract x-ms-copy-id from StartCopyFromUri and require both a matching
      // CopyId and explicit CopyStatus::Success before returning.
      auto expected_copy_id = std::string{};
      for (auto const& [k, v] : copy_op.GetRawResponse().GetHeaders()) {
        if (iequals(k, "x-ms-copy-id")) {
          expected_copy_id = v;
          break;
        }
      }
      if (expected_copy_id.empty()) {
        return Err{detail::make_error(
          ErrorKind::corrupt, Provider::azure, Op::copy, std::move(loc),
          "Azure StartCopyFromUri response omitted x-ms-copy-id", true)};
      }
      while (true) {
        TRY(check_call(options, Op::copy, loc, true));
        auto props_resp = dst_blob.GetProperties({}, ctx.get());
        auto const& props = props_resp.Value;
        if (not props.CopyId.HasValue()
            or props.CopyId.Value() != expected_copy_id) {
          return Err{detail::make_error(
            ErrorKind::precondition_failed, Provider::azure, Op::copy,
            std::move(loc),
            "Azure destination blob copy ID changed or disappeared during copy",
            true)};
        }
        if (not props.CopyStatus.HasValue()) {
          return Err{detail::make_error(
            ErrorKind::corrupt, Provider::azure, Op::copy, std::move(loc),
            "Azure destination blob properties omitted copy status", true)};
        }
        auto const status = props.CopyStatus.Value();
        if (status == blobs::Models::CopyStatus::Success) {
          TRY(check_call(options, Op::copy, loc, true));
          auto info = ObjectInfo{
            .key = std::string{dst_key},
            .size = props.BlobSize >= 0 ? static_cast<uint64_t>(props.BlobSize)
                                        : uint64_t{0},
            .tag = props.ETag.HasValue()
                     ? Option<Tag>{Tag{props.ETag.ToString()}}
                     : Option<Tag>{None{}},
            .last_modified = to_time(props.LastModified),
          };
          if (not props.HttpHeaders.ContentType.empty()) {
            info.content_type = props.HttpHeaders.ContentType;
          }
          return info;
        }
        if (status == blobs::Models::CopyStatus::Failed
            or status == blobs::Models::CopyStatus::Aborted) {
          return Err{detail::make_error(
            ErrorKind::backend, Provider::azure, Op::copy, std::move(loc),
            "Azure server-side blob copy failed", true)};
        }
        if (not detail::cancellable_sleep(std::chrono::milliseconds{100},
                                          options)) {
          auto err = map_cancelled(Op::copy, std::move(loc), options);
          err.maybe_applied = true;
          return Err{std::move(err)};
        }
      }
    } catch (Azure::Core::OperationCancelledException const&) {
      auto err = map_cancelled(Op::copy, std::move(loc), options);
      err.maybe_applied = copy_started or err.maybe_applied;
      return Err{std::move(err)};
    } catch (Azure::Storage::StorageException const& error) {
      auto err = map_http_exception(error, Op::copy, std::move(loc), options);
      err.maybe_applied = copy_started or err.maybe_applied;
      return Err{std::move(err)};
    } catch (Azure::Core::Credentials::AuthenticationException const&) {
      auto err = map_auth_exception(Op::copy, std::move(loc));
      err.maybe_applied = copy_started;
      return Err{std::move(err)};
    } catch (Azure::Core::RequestFailedException const& error) {
      auto err = map_http_exception(error, Op::copy, std::move(loc), options);
      err.maybe_applied = copy_started or err.maybe_applied;
      return Err{std::move(err)};
    } catch (std::exception const&) {
      auto err = map_generic_exception(Op::copy, std::move(loc), options);
      err.maybe_applied = copy_started or err.maybe_applied;
      return Err{std::move(err)};
    }
  }

  class ContainerStore;

  static auto make_bucket(Arc<State const> state, std::string container)
    -> Arc<ObjectStore const>;
};

namespace {

class AzureObjectWriter final : public ObjectWriter {
public:
  AzureObjectWriter(blobs::BlockBlobClient blob, std::string key,
                    WriteOptions write_options, std::string location)
    : blob_{std::move(blob)},
      key_{std::move(key)},
      write_options_{std::move(write_options)},
      retry_{write_options_.retry.value_or(RetryPolicy::disabled())},
      location_{std::move(location)},
      part_size_{std::clamp(write_options_.part_size, uint64_t{1},
                            max_azure_block_size)},
      nonce_{fmt::format("{}", uuid::random())} {
  }

  ~AzureObjectWriter() override {
    // Uncommitted staged blocks are never committed by the destructor;
    // Azure garbage-collects uncommitted blocks automatically.
    buffer_.clear();
  }

  auto provider() const -> Provider override {
    return Provider::azure;
  }

  auto write(std::span<std::byte const> bytes, CallOptions const& options)
    -> Result<void, Error> override {
    if (closed_ or failed_) {
      return Err{detail::make_error(ErrorKind::invalid_argument,
                                    Provider::azure, Op::write, location_,
                                    "writer is closed or failed")};
    }
    auto checked = check_call(options, Op::write, location_);
    if (checked.is_err()) {
      failed_ = true;
      return checked;
    }
    if (bytes.empty()) {
      return {};
    }
    buffer_.append(reinterpret_cast<char const*>(bytes.data()), bytes.size());
    while (buffer_.size() > part_size_) {
      auto staged = stage_block(
        std::string_view{buffer_.data(), static_cast<size_t>(part_size_)},
        options);
      if (staged.is_err()) {
        failed_ = true;
        return staged;
      }
      buffer_.erase(0, static_cast<size_t>(part_size_));
    }
    return {};
  }

  auto commit(CallOptions const& options)
    -> Result<ObjectInfo, Error> override {
    if (closed_ or failed_) {
      return Err{detail::make_error(ErrorKind::invalid_argument,
                                    Provider::azure, Op::commit, location_,
                                    "writer is closed or failed")};
    }
    TRY(check_call(options, Op::commit, location_));
    closed_ = true;
    auto const allow = allows_retry(write_options_.condition);
    if (block_ids_.empty()) {
      auto res = detail::retry_sync(
        retry_, options, allow,
        [&](CallOptions const& opts) -> Result<ObjectInfo, Error> {
          TRY(check_call(opts, Op::commit, location_));
          try {
            auto ctx = ScopedAzureContext{opts};
            auto upload_opts = blobs::UploadBlockBlobOptions{};
            if (write_options_.content_type) {
              upload_opts.HttpHeaders.ContentType
                = *write_options_.content_type;
            }
            if (is<IfAbsent>(write_options_.condition)) {
              upload_opts.AccessConditions.IfNoneMatch = Azure::ETag::Any();
            } else if (auto const* expected
                       = try_as<IfMatch>(write_options_.condition)) {
              upload_opts.AccessConditions.IfMatch
                = Azure::ETag{std::string{expected->tag.value()}};
            }
            auto stream = Azure::Core::IO::MemoryBodyStream{
              reinterpret_cast<uint8_t const*>(buffer_.data()), buffer_.size()};
            auto response = blob_.Upload(stream, upload_opts, ctx.get());
            TRY(check_call(opts, Op::commit, location_, true));
            return ObjectInfo{
              .key = key_,
              .size = static_cast<uint64_t>(buffer_.size()),
              .tag = Tag{response.Value.ETag.ToString()},
              .last_modified = to_time(response.Value.LastModified),
              .content_type = write_options_.content_type,
            };
          } catch (Azure::Core::OperationCancelledException const&) {
            return Err{map_cancelled(Op::commit, location_, opts)};
          } catch (Azure::Storage::StorageException const& error) {
            return Err{map_http_exception(error, Op::commit, location_, opts,
                                          write_options_.condition)};
          } catch (Azure::Core::Credentials::AuthenticationException const&) {
            return Err{map_auth_exception(Op::commit, location_)};
          } catch (Azure::Core::RequestFailedException const& error) {
            return Err{map_http_exception(error, Op::commit, location_, opts,
                                          write_options_.condition)};
          } catch (std::exception const&) {
            return Err{map_generic_exception(Op::commit, location_, opts)};
          }
        });
      buffer_.clear();
      return res;
    }
    if (not buffer_.empty()) {
      auto staged = stage_block(buffer_, options);
      if (staged.is_err()) {
        failed_ = true;
        return Err{std::move(staged).unwrap_err()};
      }
      buffer_.clear();
    }
    return detail::retry_sync(
      retry_, options, allow,
      [&](CallOptions const& opts) -> Result<ObjectInfo, Error> {
        TRY(check_call(opts, Op::commit, location_));
        try {
          auto ctx = ScopedAzureContext{opts};
          auto commit_opts = blobs::CommitBlockListOptions{};
          if (write_options_.content_type) {
            commit_opts.HttpHeaders.ContentType = *write_options_.content_type;
          }
          if (is<IfAbsent>(write_options_.condition)) {
            commit_opts.AccessConditions.IfNoneMatch = Azure::ETag::Any();
          } else if (auto const* expected
                     = try_as<IfMatch>(write_options_.condition)) {
            commit_opts.AccessConditions.IfMatch
              = Azure::ETag{std::string{expected->tag.value()}};
          }
          auto response
            = blob_.CommitBlockList(block_ids_, commit_opts, ctx.get());
          TRY(check_call(opts, Op::commit, location_, true));
          return ObjectInfo{
            .key = key_,
            .size = total_staged_,
            .tag = Tag{response.Value.ETag.ToString()},
            .last_modified = to_time(response.Value.LastModified),
            .content_type = write_options_.content_type,
          };
        } catch (Azure::Core::OperationCancelledException const&) {
          return Err{map_cancelled(Op::commit, location_, opts)};
        } catch (Azure::Storage::StorageException const& error) {
          return Err{map_http_exception(error, Op::commit, location_, opts,
                                        write_options_.condition)};
        } catch (Azure::Core::Credentials::AuthenticationException const&) {
          return Err{map_auth_exception(Op::commit, location_)};
        } catch (Azure::Core::RequestFailedException const& error) {
          return Err{map_http_exception(error, Op::commit, location_, opts,
                                        write_options_.condition)};
        } catch (std::exception const&) {
          return Err{map_generic_exception(Op::commit, location_, opts)};
        }
      });
  }

  auto abort(CallOptions const& options) -> Result<void, Error> override {
    TENZIR_UNUSED(options);
    closed_ = true;
    buffer_.clear();
    block_ids_.clear();
    return {};
  }

private:
  auto stage_block(std::string_view data, CallOptions const& options)
    -> Result<void, Error> {
    if (block_ids_.size() >= max_azure_blocks) {
      return Err{detail::make_error(
        ErrorKind::limit_exceeded, Provider::azure, Op::write, location_,
        "Azure block blob upload exceeded 50000 blocks")};
    }
    auto block_id = make_block_id(nonce_, block_ids_.size());
    TRY(detail::retry_sync(
      retry_, options, true,
      [&](CallOptions const& opts) -> Result<void, Error> {
        TRY(check_call(opts, Op::write, location_));
        try {
          auto ctx = ScopedAzureContext{opts};
          auto stream = Azure::Core::IO::MemoryBodyStream{
            reinterpret_cast<uint8_t const*>(data.data()), data.size()};
          std::ignore = blob_.StageBlock(block_id, stream, {}, ctx.get());
          TRY(check_call(opts, Op::write, location_, true));
          return {};
        } catch (Azure::Core::OperationCancelledException const&) {
          return Err{map_cancelled(Op::write, location_, opts)};
        } catch (Azure::Storage::StorageException const& error) {
          return Err{map_http_exception(error, Op::write, location_, opts)};
        } catch (Azure::Core::Credentials::AuthenticationException const&) {
          return Err{map_auth_exception(Op::write, location_)};
        } catch (Azure::Core::RequestFailedException const& error) {
          return Err{map_http_exception(error, Op::write, location_, opts)};
        } catch (std::exception const&) {
          return Err{map_generic_exception(Op::write, location_, opts)};
        }
      }));
    block_ids_.push_back(std::move(block_id));
    total_staged_ += data.size();
    return {};
  }

  blobs::BlockBlobClient blob_;
  std::string key_;
  WriteOptions write_options_;
  RetryPolicy retry_ = RetryPolicy::disabled();
  std::string location_;
  uint64_t part_size_ = 8_Mi;
  std::string nonce_;
  std::string buffer_;
  std::vector<std::string> block_ids_;
  uint64_t total_staged_ = 0;
  bool closed_ = false;
  bool failed_ = false;
};

} // namespace

class AzureBlobClient::State::ContainerStore final : public ObjectStore {
public:
  using ObjectStore::put;

  ContainerStore(Arc<AzureBlobClient::State const> state,
                 std::string container_name)
    : state_{std::move(state)},
      container_name_{std::move(container_name)},
      container_location_{detail::make_location(
        Provider::azure, state_->sanitized_service_url, container_name_)},
      container_{std::make_shared<blobs::BlobContainerClient const>(
        state_->service_client->GetBlobContainerClient(container_name_))} {
  }

  auto provider() const -> Provider override {
    return Provider::azure;
  }

  auto describe(std::string_view key) const -> std::string override {
    return detail::make_location(Provider::azure, container_location_, key);
  }

  auto head(std::string_view key, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::head, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument,
                                    Provider::azure, Op::head, std::move(loc),
                                    "object key must not be empty")};
    }
    try {
      auto ctx = ScopedAzureContext{options};
      auto blob = container_->GetBlockBlobClient(std::string{key});
      auto response = blob.GetProperties({}, ctx.get());
      TRY(check_call(options, Op::head, loc));
      auto const& props = response.Value;
      auto info = ObjectInfo{
        .key = std::string{key},
        .size = props.BlobSize >= 0 ? static_cast<uint64_t>(props.BlobSize)
                                    : uint64_t{0},
        .tag = props.ETag.HasValue() ? Option<Tag>{Tag{props.ETag.ToString()}}
                                     : Option<Tag>{None{}},
        .last_modified = to_time(props.LastModified),
      };
      if (not props.HttpHeaders.ContentType.empty()) {
        info.content_type = props.HttpHeaders.ContentType;
      }
      return info;
    } catch (Azure::Core::OperationCancelledException const&) {
      return Err{map_cancelled(Op::head, std::move(loc), options)};
    } catch (Azure::Storage::StorageException const& error) {
      return Err{map_http_exception(error, Op::head, std::move(loc), options)};
    } catch (Azure::Core::Credentials::AuthenticationException const&) {
      return Err{map_auth_exception(Op::head, std::move(loc))};
    } catch (Azure::Core::RequestFailedException const& error) {
      return Err{map_http_exception(error, Op::head, std::move(loc), options)};
    } catch (std::exception const&) {
      return Err{map_generic_exception(Op::head, std::move(loc), options)};
    }
  }

  auto get(std::string_view key, GetOptions const& get_options,
           CallOptions const& options) const
    -> Result<ObjectData, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::get, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument,
                                    Provider::azure, Op::get, std::move(loc),
                                    "object key must not be empty")};
    }
    auto make_not_modified = [&]() -> Error {
      return Error{
        .kind = ErrorKind::not_modified,
        .provider = Provider::azure,
        .op = Op::get,
        .location = loc,
        .http_status = 304,
        .code = "ConditionNotMet",
        .request_id = {},
        .detail
        = detail::static_error_detail(Provider::azure, ErrorKind::not_modified),
        .retryable = false,
        .maybe_applied = false,
      };
    };
    if (get_options.range) {
      if (get_options.range->offset > max_int64_u64
          or (get_options.range->length
              and (*get_options.range->length > max_int64_u64
                   or *get_options.range->length
                        > max_int64_u64 - get_options.range->offset))) {
        return Err{detail::make_error(
          ErrorKind::invalid_argument, Provider::azure, Op::get, std::move(loc),
          "requested byte range exceeds signed 64-bit bounds")};
      }
    }
    // Zero-length range read: validate existence and preconditions via Head.
    if (get_options.range and get_options.range->length
        and *get_options.range->length == 0) {
      TRY(auto info, head(key, options));
      if (get_options.if_match
          and (not info.tag or *info.tag != *get_options.if_match)) {
        return Err{Error{
          .kind = ErrorKind::precondition_failed,
          .provider = Provider::azure,
          .op = Op::get,
          .location = std::move(loc),
          .http_status = 412,
          .code = "ConditionNotMet",
          .request_id = {},
          .detail = "object tag did not match if_match precondition",
          .retryable = false,
          .maybe_applied = false,
        }};
      }
      if (get_options.if_none_match and info.tag
          and *info.tag == *get_options.if_none_match) {
        return Err{make_not_modified()};
      }
      if (get_options.range->offset > info.size) {
        return Err{Error{
          .kind = ErrorKind::invalid_argument,
          .provider = Provider::azure,
          .op = Op::get,
          .location = std::move(loc),
          .http_status = 416,
          .code = "InvalidRange",
          .request_id = {},
          .detail = "requested byte range is outside object bounds",
          .retryable = false,
          .maybe_applied = false,
        }};
      }
      return ObjectData{.bytes = {}, .info = std::move(info)};
    }
    try {
      auto ctx = ScopedAzureContext{options};
      auto blob = std::make_shared<blobs::BlockBlobClient>(
        container_->GetBlockBlobClient(std::string{key}));
      auto dl_opts = blobs::DownloadBlobOptions{};
      if (get_options.if_match) {
        dl_opts.AccessConditions.IfMatch
          = Azure::ETag{std::string{get_options.if_match->value()}};
      }
      if (get_options.if_none_match) {
        dl_opts.AccessConditions.IfNoneMatch
          = Azure::ETag{std::string{get_options.if_none_match->value()}};
      }
      if (get_options.range) {
        auto range = Azure::Core::Http::HttpRange{};
        range.Offset = static_cast<int64_t>(get_options.range->offset);
        if (get_options.range->length) {
          range.Length = static_cast<int64_t>(*get_options.range->length);
        }
        dl_opts.Range = range;
      }
      auto response = blob->Download(dl_opts, ctx.get());
      TRY(check_call(options, Op::get, loc));
      auto const& value = response.Value;
      TRY(auto expected_len,
          check_download_range(value, get_options.range.value_or(ByteRange{}),
                               Op::get, loc));
      if (get_options.max_bytes and expected_len > *get_options.max_bytes) {
        return Err{detail::make_error(ErrorKind::limit_exceeded,
                                      Provider::azure, Op::get, std::move(loc),
                                      "object exceeds max_bytes limit")};
      }
      auto info = ObjectInfo{
        .key = std::string{key},
        .size = value.BlobSize >= 0 ? static_cast<uint64_t>(value.BlobSize)
                                    : uint64_t{0},
        .tag = value.Details.ETag.HasValue()
                 ? Option<Tag>{Tag{value.Details.ETag.ToString()}}
                 : Option<Tag>{None{}},
        .last_modified = to_time(value.Details.LastModified),
      };
      if (not value.Details.HttpHeaders.ContentType.empty()) {
        info.content_type = value.Details.HttpHeaders.ContentType;
      }
      auto start_off
        = get_options.range ? get_options.range->offset : uint64_t{0};
      auto reader = AzureObjectReader{std::move(blob),
                                      std::move(response.Value.BodyStream),
                                      info,
                                      start_off,
                                      start_off + expected_len,
                                      None{},
                                      RetryPolicy::disabled(),
                                      loc};
      TRY(auto bytes, reader.read_all(get_options.max_bytes, options));
      TRY(check_call(options, Op::get, loc));
      return ObjectData{.bytes = std::move(bytes), .info = std::move(info)};
    } catch (Azure::Core::OperationCancelledException const&) {
      return Err{map_cancelled(Op::get, std::move(loc), options)};
    } catch (Azure::Storage::StorageException const& error) {
      if (error.StatusCode == Azure::Core::Http::HttpStatusCode::NotModified) {
        TRY(check_call(options, Op::get, loc));
        return Err{make_not_modified()};
      }
      return Err{map_http_exception(error, Op::get, std::move(loc), options)};
    } catch (Azure::Core::Credentials::AuthenticationException const&) {
      return Err{map_auth_exception(Op::get, std::move(loc))};
    } catch (Azure::Core::RequestFailedException const& error) {
      if (error.StatusCode == Azure::Core::Http::HttpStatusCode::NotModified) {
        TRY(check_call(options, Op::get, loc));
        return Err{make_not_modified()};
      }
      return Err{map_http_exception(error, Op::get, std::move(loc), options)};
    } catch (std::exception const&) {
      return Err{map_generic_exception(Op::get, std::move(loc), options)};
    }
  }

  auto open_read(std::string_view key, ReadOptions const& read_options,
                 CallOptions const& options) const
    -> Result<Box<ObjectReader>, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::open_read, loc));
    if (key.empty()) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::azure, Op::open_read,
        std::move(loc), "object key must not be empty")};
    }
    if (read_options.offset > max_int64_u64) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::azure, Op::open_read,
        std::move(loc), "read offset exceeds signed 64-bit bounds")};
    }
    try {
      auto ctx = ScopedAzureContext{options};
      // Heap-allocate BlockBlobClient BEFORE Download() so the returned
      // ReliableStream's internal `BlobClient*` stays valid for the lifetime of
      // AzureObjectReader.
      auto blob = std::make_shared<blobs::BlockBlobClient>(
        container_->GetBlockBlobClient(std::string{key}));
      auto dl_opts = blobs::DownloadBlobOptions{};
      if (read_options.if_match) {
        dl_opts.AccessConditions.IfMatch
          = Azure::ETag{std::string{read_options.if_match->value()}};
      }
      if (read_options.offset > 0) {
        auto range = Azure::Core::Http::HttpRange{};
        range.Offset = static_cast<int64_t>(read_options.offset);
        dl_opts.Range = range;
      }
      auto response = blob->Download(dl_opts, ctx.get());
      TRY(check_call(options, Op::open_read, loc));
      auto const& value = response.Value;
      TRY(check_download_range(value, ByteRange{.offset = read_options.offset},
                               Op::open_read, loc));
      auto info = ObjectInfo{
        .key = std::string{key},
        .size = value.BlobSize >= 0 ? static_cast<uint64_t>(value.BlobSize)
                                    : uint64_t{0},
        .tag = value.Details.ETag.HasValue()
                 ? Option<Tag>{Tag{value.Details.ETag.ToString()}}
                 : Option<Tag>{None{}},
        .last_modified = to_time(value.Details.LastModified),
      };
      if (not value.Details.HttpHeaders.ContentType.empty()) {
        info.content_type = value.Details.HttpHeaders.ContentType;
      }
      auto pinned_etag = Option<Azure::ETag>{None{}};
      if (read_options.if_match) {
        pinned_etag = Azure::ETag{std::string{read_options.if_match->value()}};
      } else if (info.tag) {
        pinned_etag = Azure::ETag{std::string{info.tag->value()}};
      }
      auto expected_end = Option<uint64_t>{info.size};
      auto const reader_retry
        = read_options.retry.value_or(RetryPolicy::disabled());
      return Box<ObjectReader>::from_non_null(
        std::make_unique<AzureObjectReader>(
          std::move(blob), std::move(response.Value.BodyStream),
          std::move(info), read_options.offset, expected_end,
          std::move(pinned_etag), reader_retry, std::move(loc)));
    } catch (Azure::Core::OperationCancelledException const&) {
      return Err{map_cancelled(Op::open_read, std::move(loc), options)};
    } catch (Azure::Storage::StorageException const& error) {
      // Azure returns HTTP 416 when Range starts at exact EOF (offset == size)
      // of a non-empty blob. Check metadata (preserving If-Match) and return
      // an empty EOF reader when offset == size, matching S3/GCS/Memory.
      if (read_options.offset > 0
          and error.StatusCode
                == Azure::Core::Http::HttpStatusCode::RangeNotSatisfiable) {
        try {
          auto ctx = ScopedAzureContext{options};
          auto blob = std::make_shared<blobs::BlockBlobClient>(
            container_->GetBlockBlobClient(std::string{key}));
          auto prop_opts = blobs::GetBlobPropertiesOptions{};
          if (read_options.if_match) {
            prop_opts.AccessConditions.IfMatch
              = Azure::ETag{std::string{read_options.if_match->value()}};
          }
          auto props_resp = blob->GetProperties(prop_opts, ctx.get());
          TRY(check_call(options, Op::open_read, loc));
          auto const& props = props_resp.Value;
          auto info = ObjectInfo{
            .key = std::string{key},
            .size = props.BlobSize >= 0 ? static_cast<uint64_t>(props.BlobSize)
                                        : uint64_t{0},
            .tag = props.ETag.HasValue()
                     ? Option<Tag>{Tag{props.ETag.ToString()}}
                     : Option<Tag>{None{}},
            .last_modified = to_time(props.LastModified),
          };
          if (not props.HttpHeaders.ContentType.empty()) {
            info.content_type = props.HttpHeaders.ContentType;
          }
          if (read_options.offset == info.size) {
            auto expected_end = Option<uint64_t>{info.size};
            return Box<ObjectReader>::from_non_null(
              std::make_unique<AzureObjectReader>(
                std::move(blob), nullptr, std::move(info), read_options.offset,
                expected_end, None{},
                read_options.retry.value_or(RetryPolicy::disabled()),
                std::move(loc)));
          }
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::azure, Op::open_read,
            std::move(loc), "read offset exceeds object size")};
        } catch (Azure::Core::OperationCancelledException const&) {
          return Err{map_cancelled(Op::open_read, std::move(loc), options)};
        } catch (Azure::Storage::StorageException const& prop_err) {
          return Err{map_http_exception(prop_err, Op::open_read, std::move(loc),
                                        options)};
        } catch (Azure::Core::Credentials::AuthenticationException const&) {
          return Err{map_auth_exception(Op::open_read, std::move(loc))};
        } catch (Azure::Core::RequestFailedException const& prop_err) {
          return Err{map_http_exception(prop_err, Op::open_read, std::move(loc),
                                        options)};
        } catch (std::exception const&) {
          return Err{
            map_generic_exception(Op::open_read, std::move(loc), options)};
        }
      }
      return Err{
        map_http_exception(error, Op::open_read, std::move(loc), options)};
    } catch (Azure::Core::Credentials::AuthenticationException const&) {
      return Err{map_auth_exception(Op::open_read, std::move(loc))};
    } catch (Azure::Core::RequestFailedException const& error) {
      return Err{
        map_http_exception(error, Op::open_read, std::move(loc), options)};
    } catch (std::exception const&) {
      return Err{map_generic_exception(Op::open_read, std::move(loc), options)};
    }
  }

  auto put(std::string_view key, std::span<std::byte const> bytes,
           PutOptions const& put_options, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::put, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument,
                                    Provider::azure, Op::put, std::move(loc),
                                    "object key must not be empty")};
    }
    try {
      auto ctx = ScopedAzureContext{options};
      auto blob = container_->GetBlockBlobClient(std::string{key});
      auto upload_opts = blobs::UploadBlockBlobOptions{};
      if (put_options.content_type) {
        upload_opts.HttpHeaders.ContentType = *put_options.content_type;
      }
      if (is<IfAbsent>(put_options.condition)) {
        upload_opts.AccessConditions.IfNoneMatch = Azure::ETag::Any();
      } else if (auto const* expected
                 = try_as<IfMatch>(put_options.condition)) {
        upload_opts.AccessConditions.IfMatch
          = Azure::ETag{std::string{expected->tag.value()}};
      }
      auto stream = Azure::Core::IO::MemoryBodyStream{
        reinterpret_cast<uint8_t const*>(bytes.data()), bytes.size()};
      auto response = blob.Upload(stream, upload_opts, ctx.get());
      TRY(check_call(options, Op::put, loc, true));
      return ObjectInfo{
        .key = std::string{key},
        .size = static_cast<uint64_t>(bytes.size()),
        .tag = Tag{response.Value.ETag.ToString()},
        .last_modified = to_time(response.Value.LastModified),
        .content_type = put_options.content_type,
      };
    } catch (Azure::Core::OperationCancelledException const&) {
      return Err{map_cancelled(Op::put, std::move(loc), options)};
    } catch (Azure::Storage::StorageException const& error) {
      return Err{map_http_exception(error, Op::put, std::move(loc), options,
                                    put_options.condition)};
    } catch (Azure::Core::Credentials::AuthenticationException const&) {
      return Err{map_auth_exception(Op::put, std::move(loc))};
    } catch (Azure::Core::RequestFailedException const& error) {
      return Err{map_http_exception(error, Op::put, std::move(loc), options,
                                    put_options.condition)};
    } catch (std::exception const&) {
      return Err{map_generic_exception(Op::put, std::move(loc), options)};
    }
  }

  auto open_write(std::string_view key, WriteOptions const& write_options,
                  CallOptions const& options) const
    -> Result<Box<ObjectWriter>, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::open_write, loc));
    if (key.empty()) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::azure, Op::open_write,
        std::move(loc), "object key must not be empty")};
    }
    auto blob = container_->GetBlockBlobClient(std::string{key});
    return Box<ObjectWriter>::from_non_null(std::make_unique<AzureObjectWriter>(
      std::move(blob), std::string{key}, write_options, std::move(loc)));
  }

  auto list(ListOptions const& list_options, CallOptions const& options) const
    -> Result<ListPage, Error> override {
    auto loc = describe(list_options.prefix);
    TRY(check_call(options, Op::list, loc));
    auto result = ListPage{};
    if (list_options.max_keys and *list_options.max_keys == 0) {
      return result;
    }
    try {
      auto ctx = ScopedAzureContext{options};
      auto azure_opts = blobs::ListBlobsOptions{};
      // Request metadata so HNS / ADLS Gen2 directory stubs (`hdi_isfolder`)
      // can be identified and filtered out.
      azure_opts.Include = blobs::Models::ListBlobsIncludeFlags::Metadata;
      if (not list_options.prefix.empty()) {
        azure_opts.Prefix = list_options.prefix;
      }
      if (list_options.max_keys) {
        azure_opts.PageSizeHint = static_cast<int32_t>(
          std::min<uint32_t>(*list_options.max_keys, 5000u));
      }
      if (list_options.page_token and not list_options.page_token->empty()) {
        azure_opts.ContinuationToken = *list_options.page_token;
      }
      auto append_blobs =
        [&](std::vector<blobs::Models::BlobItem> const& items) {
          for (auto const& item : items) {
            if (is_hns_directory_stub(item)) {
              continue;
            }
            auto info = ObjectInfo{
              .key = item.Name,
              .size = item.BlobSize >= 0 ? static_cast<uint64_t>(item.BlobSize)
                                         : uint64_t{0},
              .tag = item.Details.ETag.HasValue()
                       ? Option<Tag>{Tag{item.Details.ETag.ToString()}}
                       : Option<Tag>{None{}},
              .last_modified = to_time(item.Details.LastModified),
            };
            if (not item.Details.HttpHeaders.ContentType.empty()) {
              info.content_type = item.Details.HttpHeaders.ContentType;
            }
            result.objects.push_back(std::move(info));
          }
        };
      if (list_options.delimiter and not list_options.delimiter->empty()) {
        auto page = container_->ListBlobsByHierarchy(*list_options.delimiter,
                                                     azure_opts, ctx.get());
        TRY(check_call(options, Op::list, loc));
        append_blobs(page.Blobs);
        result.common_prefixes = std::move(page.BlobPrefixes);
        if (page.NextPageToken.HasValue()
            and not page.NextPageToken.Value().empty()) {
          result.next_page_token = page.NextPageToken.Value();
        }
      } else {
        auto page = container_->ListBlobs(azure_opts, ctx.get());
        TRY(check_call(options, Op::list, loc));
        append_blobs(page.Blobs);
        if (page.NextPageToken.HasValue()
            and not page.NextPageToken.Value().empty()) {
          result.next_page_token = page.NextPageToken.Value();
        }
      }
      return result;
    } catch (Azure::Core::OperationCancelledException const&) {
      return Err{map_cancelled(Op::list, std::move(loc), options)};
    } catch (Azure::Storage::StorageException const& error) {
      return Err{map_http_exception(error, Op::list, std::move(loc), options)};
    } catch (Azure::Core::Credentials::AuthenticationException const&) {
      return Err{map_auth_exception(Op::list, std::move(loc))};
    } catch (Azure::Core::RequestFailedException const& error) {
      return Err{map_http_exception(error, Op::list, std::move(loc), options)};
    } catch (std::exception const&) {
      return Err{map_generic_exception(Op::list, std::move(loc), options)};
    }
  }

  auto remove(std::string_view key, CallOptions const& options) const
    -> Result<void, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::remove, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument,
                                    Provider::azure, Op::remove, std::move(loc),
                                    "object key must not be empty")};
    }
    try {
      auto ctx = ScopedAzureContext{options};
      auto blob = container_->GetBlockBlobClient(std::string{key});
      auto result = blob.DeleteIfExists({}, ctx.get());
      if (not result.Value.Deleted) {
        return check_container(*container_, Op::remove, container_location_,
                               options);
      }
      TRY(check_call(options, Op::remove, loc, true));
      return {};
    } catch (Azure::Core::OperationCancelledException const&) {
      return Err{map_cancelled(Op::remove, std::move(loc), options)};
    } catch (Azure::Storage::StorageException const& error) {
      if (error.ErrorCode == "BlobNotFound") {
        return check_container(*container_, Op::remove, container_location_,
                               options);
      }
      return Err{
        map_http_exception(error, Op::remove, std::move(loc), options)};
    } catch (Azure::Core::Credentials::AuthenticationException const&) {
      return Err{map_auth_exception(Op::remove, std::move(loc))};
    } catch (Azure::Core::RequestFailedException const& error) {
      return Err{
        map_http_exception(error, Op::remove, std::move(loc), options)};
    } catch (std::exception const&) {
      return Err{map_generic_exception(Op::remove, std::move(loc), options)};
    }
  }

  auto copy(std::string_view src_key, std::string_view dst_key,
            CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    return state_->copy_blob(container_name_, src_key, container_name_, dst_key,
                             options);
  }

private:
  Arc<AzureBlobClient::State const> state_;
  std::string container_name_;
  std::string container_location_;
  std::shared_ptr<blobs::BlobContainerClient const> container_;
};

auto AzureBlobClient::State::make_bucket(Arc<State const> state,
                                         std::string container)
  -> Arc<ObjectStore const> {
  return Arc<ObjectStore const>{
    ContainerStore{std::move(state), std::move(container)}};
}

namespace detail {

auto classify_azure_error(int http_status, std::string_view error_code, Op op,
                          Option<PutCondition> condition) -> ErrorKind {
  TENZIR_UNUSED(op);
  if (error_code == "ContainerNotFound") {
    return ErrorKind::bucket_not_found;
  }
  if (error_code == "ServerBusy" or http_status == 429) {
    return ErrorKind::rate_limited;
  }
  if (error_code == "OperationTimedOut" or http_status == 408
      or http_status == 504) {
    return ErrorKind::timeout;
  }
  if (error_code == "AuthenticationFailed" or http_status == 401) {
    return ErrorKind::unauthenticated;
  }
  if (error_code == "AuthorizationFailure"
      or error_code == "AuthorizationPermissionMismatch"
      or error_code == "InsufficientAccountPermissions" or http_status == 403) {
    return ErrorKind::forbidden;
  }
  if (error_code == "BlobAlreadyExists") {
    if (condition and is<IfAbsent>(*condition)) {
      return ErrorKind::already_exists;
    }
    return ErrorKind::precondition_failed;
  }
  // Require affirmative condition error codes on HTTP 412 so lease errors
  // (e.g., LeaseIdMissing, which Azure returns with status 412) surface as
  // Failure rather than Conflict / BlobStore::Present.
  if (error_code == "ConditionNotMet" or error_code == "BlobConditionNotMet"
      or error_code == "TargetConditionNotMet"
      or error_code == "SourceConditionNotMet") {
    if (condition and is<IfAbsent>(*condition)) {
      return ErrorKind::already_exists;
    }
    return ErrorKind::precondition_failed;
  }
  if (http_status == 412) {
    return ErrorKind::backend;
  }
  if (error_code == "BlobNotFound") {
    if (condition and is<IfMatch>(*condition)) {
      return ErrorKind::precondition_failed;
    }
    return ErrorKind::not_found;
  }
  // Ambiguous 404 without BlobNotFound or ContainerNotFound (e.g., proxy or
  // endpoint mismatch) must NOT be misclassified as an ordinary missing blob.
  if (http_status == 404) {
    return ErrorKind::backend;
  }
  if (http_status == 416 or error_code == "InvalidRange"
      or error_code == "InvalidBlobName"
      or error_code == "InvalidQueryParameterValue"
      or error_code == "InvalidHeaderValue" or http_status == 400) {
    return ErrorKind::invalid_argument;
  }
  if (http_status == 500 or http_status == 502 or http_status == 503
      or error_code == "InternalError") {
    return ErrorKind::unavailable;
  }
  return ErrorKind::backend;
}

} // namespace detail

auto AzureBlobClient::make(AzureConfig config)
  -> Result<Arc<AzureBlobClient const>, Error> {
  try {
    auto client_opts = blobs::BlobClientOptions{};
    // Disable SDK retries; callers control retries via RetryPolicy.
    client_opts.Retry.MaxRetries = 0;
    auto service_url = std::string{};
    if (config.service_url and not config.service_url->empty()) {
      service_url = *config.service_url;
      while (service_url.ends_with('/')) {
        service_url.pop_back();
      }
    } else if (config.account_name and not config.account_name->empty()) {
      service_url
        = fmt::format("https://{}.blob.core.windows.net", *config.account_name);
    } else if (auto const* cs
               = try_as<AzureConnectionStringCredentials>(config.credentials)) {
      service_url = service_url_from_connection_string(cs->connection_string);
    }
    auto build_transport = [&](std::string_view endpoint_url)
      -> std::shared_ptr<Azure::Core::Http::HttpTransport> {
      auto [target_scheme, target_host] = extract_scheme_and_host(endpoint_url);
      auto need_custom = not config.tls.verify_peer
                         or config.tls.ca_file.has_value()
                         or config.tls.ca_path.has_value();
      auto curl_opts = Azure::Core::Http::CurlTransportOptions{};
      curl_opts.SslVerifyPeer = config.tls.verify_peer;
      if (config.tls.ca_file and not config.tls.ca_file->empty()) {
        curl_opts.CAInfo = *config.tls.ca_file;
      }
      if (config.tls.ca_path and not config.tls.ca_path->empty()) {
        curl_opts.CAPath = *config.tls.ca_path;
      }
      auto const env_proxy_active = has_env_proxy();
      if (config.proxy) {
        if (config.proxy->no_proxy and not target_host.empty()
            and matches_no_proxy(target_host, *config.proxy->no_proxy)) {
          if (env_proxy_active) {
            need_custom = true;
            curl_opts.Proxy = std::string{};
          }
        } else {
          need_custom = true;
          curl_opts.Proxy = fmt::format("{}://{}:{}", config.proxy->scheme,
                                        config.proxy->host, config.proxy->port);
          if (config.proxy->username) {
            curl_opts.ProxyUsername = *config.proxy->username;
          }
          if (config.proxy->password) {
            curl_opts.ProxyPassword = *config.proxy->password;
          }
        }
      } else if (config.use_process_proxy and not target_host.empty()) {
        if (auto resolved = proxy_for_target(target_scheme, target_host)) {
          need_custom = true;
          curl_opts.Proxy = fmt::format("{}://{}:{}", resolved->scheme,
                                        resolved->host, resolved->port);
          if (resolved->username) {
            curl_opts.ProxyUsername = *resolved->username;
          }
          if (resolved->password) {
            curl_opts.ProxyPassword = *resolved->password;
          }
        } else if (bypass_proxy(target_host) and env_proxy_active) {
          need_custom = true;
          curl_opts.Proxy = std::string{};
        }
      } else if (not config.use_process_proxy and env_proxy_active) {
        need_custom = true;
        curl_opts.Proxy = std::string{};
      }
      if (not need_custom) {
        return nullptr;
      }
      return std::make_shared<Azure::Core::Http::CurlTransport>(curl_opts);
    };
    if (auto transport = build_transport(service_url)) {
      client_opts.Transport.Transport = std::move(transport);
    }
    auto built = match(
      config.credentials,
      [&](AzureDefaultCredentials const&)
        -> Result<blobs::BlobServiceClient, Error> {
        if (service_url.empty()) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::azure, Op::open, {},
            "Azure service_url or account_name is required")};
        }
        // Forward client TLS and proxy settings into DefaultAzureCredential so
        // token acquisition uses the same CA roots and proxy rules.
        auto authority = tenzir::detail::getenv("AZURE_AUTHORITY_HOST")
                           .value_or("https://login.microsoftonline.com");
        auto token_opts = Azure::Core::Credentials::TokenCredentialOptions{};
        if (auto id_transport = build_transport(authority)) {
          token_opts.Transport.Transport = std::move(id_transport);
        }
        auto cred = std::make_shared<Azure::Identity::DefaultAzureCredential>(
          token_opts);
        return blobs::BlobServiceClient{service_url, std::move(cred),
                                        client_opts};
      },
      [&](AzureAnonymousCredentials const&)
        -> Result<blobs::BlobServiceClient, Error> {
        if (service_url.empty()) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::azure, Op::open, {},
            "Azure service_url or account_name is required")};
        }
        return blobs::BlobServiceClient{service_url, client_opts};
      },
      [&](AzureSharedKeyCredentials const& sk)
        -> Result<blobs::BlobServiceClient, Error> {
        if (service_url.empty() or sk.account_name.empty()
            or sk.account_key.empty()) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::azure, Op::open, {},
            "Azure shared-key credentials require service_url, account_name, "
            "and account_key")};
        }
        auto cred
          = std::make_shared<Azure::Storage::StorageSharedKeyCredential>(
            sk.account_name, sk.account_key);
        return blobs::BlobServiceClient{service_url, std::move(cred),
                                        client_opts};
      },
      [&](AzureSasTokenCredentials const& sas)
        -> Result<blobs::BlobServiceClient, Error> {
        if (service_url.empty() or sas.sas_token.empty()) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::azure, Op::open, {},
            "Azure SAS credentials require service_url and sas_token")};
        }
        auto token = std::string_view{sas.sas_token};
        if (token.starts_with('?')) {
          token.remove_prefix(1);
        }
        auto url_with_sas = fmt::format("{}?{}", service_url, token);
        return blobs::BlobServiceClient{url_with_sas, client_opts};
      },
      [&](AzureConnectionStringCredentials const& cs)
        -> Result<blobs::BlobServiceClient, Error> {
        if (cs.connection_string.empty()) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::azure, Op::open, {},
            "Azure connection string must not be empty")};
        }
        return blobs::BlobServiceClient::CreateFromConnectionString(
          cs.connection_string, client_opts);
      },
      [&](AzureTokenProviderCredentials const& tp)
        -> Result<blobs::BlobServiceClient, Error> {
        if (service_url.empty() or not tp.credential) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::azure, Op::open, {},
            "Azure token provider requires service_url and non-null "
            "credential")};
        }
        return blobs::BlobServiceClient{service_url, tp.credential,
                                        client_opts};
      });
    TRY(auto client, std::move(built));
    auto sanitized_url = detail::sanitize_url(client.GetUrl());
    while (sanitized_url.ends_with('/')) {
      sanitized_url.pop_back();
    }
    auto state = Arc<State const>{
      std::in_place,
      State{
        .config = std::move(config),
        .sanitized_service_url = std::move(sanitized_url),
        .service_client
        = std::make_shared<blobs::BlobServiceClient const>(std::move(client)),
      },
    };
    return Arc<AzureBlobClient const>::from_non_null(
      std::shared_ptr<AzureBlobClient const>{
        new AzureBlobClient{std::move(state)}});
  } catch (Azure::Core::Credentials::AuthenticationException const&) {
    return Err{map_auth_exception(Op::open, {})};
  } catch (std::exception const&) {
    return Err{detail::make_error(
      ErrorKind::backend, Provider::azure, Op::open, {},
      detail::transport_detail("failed to initialize Azure Blob client"))};
  }
}

AzureBlobClient::AzureBlobClient(Arc<State const> state)
  : state_{std::move(state)} {
}

AzureBlobClient::~AzureBlobClient() = default;

auto AzureBlobClient::provider() const -> Provider {
  return Provider::azure;
}

auto AzureBlobClient::bucket(std::string container) const
  -> Arc<ObjectStore const> {
  return State::make_bucket(state_, std::move(container));
}

auto AzureBlobClient::copy(std::string_view src_container,
                           std::string_view src_key,
                           std::string_view dst_container,
                           std::string_view dst_key,
                           CallOptions const& options) const
  -> Result<ObjectInfo, Error> {
  return state_->copy_blob(src_container, src_key, dst_container, dst_key,
                           options);
}

} // namespace tenzir::storage
