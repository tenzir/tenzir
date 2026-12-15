//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/s3.hpp"

#include "tenzir/aws_sdk.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/env.hpp"
#include "tenzir/detail/narrow.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/proxy_settings.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/storage/detail/classify.hpp"
#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/detail/retry.hpp"
#include "tenzir/storage/detail/s3.hpp"
#include "tenzir/try.hpp"

#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/auth/AWSCredentialsProviderChain.h>
#include <aws/core/client/DefaultRetryStrategy.h>
#include <aws/core/endpoint/EndpointParameter.h>
#include <aws/core/http/HttpResponse.h>
#include <aws/core/http/Scheme.h>
#include <aws/core/utils/memory/stl/AWSStringStream.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/S3ClientConfiguration.h>
#include <aws/s3/S3EndpointProvider.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/CompletedMultipartUpload.h>
#include <aws/s3/model/CompletedPart.h>
#include <aws/s3/model/CopyObjectRequest.h>
#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/Delete.h>
#include <aws/s3/model/DeleteObjectRequest.h>
#include <aws/s3/model/DeleteObjectsRequest.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/ListObjectsV2Request.h>
#include <aws/s3/model/ObjectIdentifier.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <aws/s3/model/UploadPartCopyRequest.h>
#include <aws/s3/model/UploadPartRequest.h>
#include <fmt/format.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <ranges>
#include <streambuf>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tenzir::storage {

using namespace si_literals;

namespace {

constexpr auto min_s3_part_size = uint64_t{5_Mi};
constexpr auto max_s3_part_size = uint64_t{5_Gi};
// S3 single-request PutObject and CopyObject are both limited to 5 GB
// (5,000,000,000 bytes), whereas UploadPart supports up to 5 GiB.
constexpr auto max_single_put_size = uint64_t{5'000'000'000};
constexpr auto max_single_copy_size = uint64_t{5'000'000'000};
constexpr auto default_copy_part_size = uint64_t{512_Mi};
constexpr auto max_s3_parts = size_t{10'000};
constexpr auto default_read_chunk_size = uint64_t{4_Mi};
constexpr auto default_http_request_timeout = std::chrono::seconds{60};
constexpr auto cleanup_timeout = std::chrono::seconds{5};

/// Shared sink state for bounded S3 response streams.
///
/// Caps in-memory buffering at `hard_limit = max(payload_limit, 64 KiB)` so
/// rogue servers ignoring `Range` can never OOM the process while AWS SDK can
/// still read and parse complete 4xx/5xx XML error responses.
struct BoundedSinkState {
  static constexpr uint64_t min_error_body_cap = 64_Ki;

  explicit BoundedSinkState(uint64_t max_payload)
    : payload_limit{max_payload},
      hard_limit{std::max<uint64_t>(max_payload, min_error_body_cap)} {
  }

  uint64_t payload_limit = 0;
  uint64_t hard_limit = min_error_body_cap;
  uint64_t bytes_written = 0;
  std::string data;
  std::atomic<bool> payload_overflowed{false};
  bool hard_overflowed = false;
};

/// Custom `std::streambuf` supporting both bounded writes (stopping once
/// `hard_limit` is hit) and read-back/seek so AWS SDK can parse XML error
/// bodies on non-2xx responses even when `payload_limit` is small.
class BoundedSinkBuf final : public std::streambuf {
public:
  explicit BoundedSinkBuf(std::shared_ptr<BoundedSinkState> state)
    : state_{std::move(state)} {
  }

protected:
  auto overflow(int_type ch) -> int_type override {
    if (traits_type::eq_int_type(ch, traits_type::eof())) {
      return traits_type::not_eof(ch);
    }
    ++state_->bytes_written;
    if (state_->hard_overflowed
        or static_cast<uint64_t>(state_->data.size()) >= state_->hard_limit) {
      state_->hard_overflowed = true;
      return traits_type::eof();
    }
    state_->data.push_back(traits_type::to_char_type(ch));
    setg(nullptr, nullptr, nullptr);
    return ch;
  }

  auto xsputn(char const* s, std::streamsize count)
    -> std::streamsize override {
    if (count <= 0) {
      return 0;
    }
    auto const ucount = static_cast<uint64_t>(count);
    state_->bytes_written += ucount;
    if (state_->hard_overflowed) {
      return 0;
    }
    auto const current = static_cast<uint64_t>(state_->data.size());
    if (current > state_->hard_limit or ucount > state_->hard_limit - current) {
      state_->hard_overflowed = true;
      return 0;
    }
    state_->data.append(s, static_cast<size_t>(ucount));
    setg(nullptr, nullptr, nullptr);
    return count;
  }

  auto underflow() -> int_type override {
    if (gptr() != nullptr) {
      read_pos_ = static_cast<size_t>(gptr() - eback());
    }
    if (read_pos_ >= state_->data.size()) {
      return traits_type::eof();
    }
    auto* base = state_->data.data();
    setg(base, base + read_pos_, base + state_->data.size());
    return traits_type::to_int_type(*gptr());
  }

  auto showmanyc() -> std::streamsize override {
    if (gptr() != nullptr) {
      read_pos_ = static_cast<size_t>(gptr() - eback());
    }
    if (read_pos_ >= state_->data.size()) {
      return -1;
    }
    return static_cast<std::streamsize>(state_->data.size() - read_pos_);
  }

  auto xsgetn(char* s, std::streamsize count) -> std::streamsize override {
    if (count <= 0) {
      return 0;
    }
    if (gptr() != nullptr) {
      read_pos_ = static_cast<size_t>(gptr() - eback());
    }
    if (read_pos_ >= state_->data.size()) {
      return 0;
    }
    auto const avail = state_->data.size() - read_pos_;
    auto const n = std::min(avail, static_cast<size_t>(count));
    std::memcpy(s, state_->data.data() + read_pos_, n);
    read_pos_ += n;
    auto* base = state_->data.data();
    setg(base, base + read_pos_, base + state_->data.size());
    return static_cast<std::streamsize>(n);
  }

  auto seekoff(off_type off, std::ios_base::seekdir dir,
               std::ios_base::openmode which) -> pos_type override {
    auto const sz = static_cast<off_type>(state_->data.size());
    if ((which & std::ios_base::in) == 0) {
      if ((which & std::ios_base::out) != 0 and off == 0
          and (dir == std::ios_base::cur or dir == std::ios_base::end)) {
        return pos_type{sz};
      }
      return pos_type{off_type{-1}};
    }
    if (gptr() != nullptr) {
      read_pos_ = static_cast<size_t>(gptr() - eback());
    }
    auto target = off_type{0};
    if (dir == std::ios_base::beg) {
      target = off;
    } else if (dir == std::ios_base::cur) {
      target = static_cast<off_type>(read_pos_) + off;
    } else if (dir == std::ios_base::end) {
      target = sz + off;
    } else {
      return pos_type{off_type{-1}};
    }
    if (target < 0 or target > sz) {
      return pos_type{off_type{-1}};
    }
    read_pos_ = static_cast<size_t>(target);
    auto* base = state_->data.data();
    setg(base, base + read_pos_, base + state_->data.size());
    return pos_type{target};
  }

  auto seekpos(pos_type pos, std::ios_base::openmode which)
    -> pos_type override {
    return seekoff(off_type{pos}, std::ios_base::beg, which);
  }

private:
  std::shared_ptr<BoundedSinkState> state_;
  size_t read_pos_ = 0;
};

class BoundedResponseStream final : public Aws::IOStream {
public:
  explicit BoundedResponseStream(std::shared_ptr<BoundedSinkState> state)
    : Aws::IOStream{&buf_}, buf_{std::move(state)} {
  }

private:
  BoundedSinkBuf buf_;
};

/// Initializes AWS SDK once for the process without shutting it down at exit.
///
/// AWS SDK refcounts `InitAPI` / `ShutdownAPI`. Leaving this +1 reference alive
/// prevents the engine's SdkGuard or Arrow's FinalizeS3 from tearing
/// down SDK globals while detached blocking calls may still be finishing.
auto ensure_aws_sdk() -> void {
  struct Lifetime {
    Lifetime() {
      amazon::ensure_sdk();
      auto options = Aws::SDKOptions{};
      options.httpOptions.preservePathSeparators = true;
      Aws::InitAPI(options);
    }
  };
  [[maybe_unused]] static auto const lifetime = Lifetime{};
}

auto to_time(Aws::Utils::DateTime const& value) -> time {
  return std::chrono::time_point_cast<duration>(value.UnderlyingTimestamp());
}

auto check_call(CallOptions const& options, Op op, std::string const& location,
                bool maybe_applied = false) -> Result<void, Error> {
  if (is_cancelled(options)) {
    return Err{
      detail::make_cancelled_error(Provider::s3, op, location, maybe_applied)};
  }
  if (is_expired(options)) {
    return Err{
      detail::make_timeout_error(Provider::s3, op, location, maybe_applied)};
  }
  return {};
}

auto bind_request_control(Aws::AmazonWebServiceRequest& request,
                          CallOptions const& options,
                          std::shared_ptr<BoundedSinkState> bounded_sink
                          = nullptr) -> void {
  if (bounded_sink) {
    request.SetDataReceivedEventHandler(
      [sink = bounded_sink](Aws::Http::HttpRequest const*,
                            Aws::Http::HttpResponse* response,
                            long long) -> void {
        if (response == nullptr) {
          return;
        }
        auto const code = static_cast<int>(response->GetResponseCode());
        if (code >= 200 and code < 300
            and sink->bytes_written > sink->payload_limit) {
          sink->payload_overflowed.store(true, std::memory_order_relaxed);
        }
      });
  }
  if (not bounded_sink and not options.cancel_token.canBeCancelled()
      and not options.deadline) {
    return;
  }
  auto token = options.cancel_token;
  auto deadline = options.deadline;
  request.SetContinueRequestHandler(
    [token = std::move(token), deadline,
     sink = std::move(bounded_sink)](Aws::Http::HttpRequest const*) -> bool {
      if (sink and sink->payload_overflowed.load(std::memory_order_relaxed)) {
        return false;
      }
      if (token.isCancellationRequested()) {
        return false;
      }
      if (deadline and std::chrono::steady_clock::now() >= *deadline) {
        return false;
      }
      return true;
    });
}

auto split_no_proxy(std::string_view list) -> Aws::Utils::Array<Aws::String> {
  auto entries = std::vector<Aws::String>{};
  for (auto part : std::views::split(list, ',')) {
    auto item
      = tenzir::detail::trim(std::string_view{part.begin(), part.end()});
    if (not item.empty()) {
      entries.emplace_back(item.data(), item.size());
    }
  }
  auto arr = Aws::Utils::Array<Aws::String>{entries.size()};
  for (size_t i = 0; i < entries.size(); ++i) {
    arr[i] = std::move(entries[i]);
  }
  return arr;
}

auto extract_scheme_and_host(std::string_view endpoint)
  -> std::pair<std::string, std::string> {
  auto scheme = std::string{"https"};
  auto rest = endpoint;
  if (auto pos = endpoint.find("://"); pos != std::string_view::npos) {
    scheme = std::string{endpoint.substr(0, pos)};
    rest = endpoint.substr(pos + 3);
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

auto configure_endpoint(Aws::S3::S3ClientConfiguration& sdk_config,
                        S3Config const& config)
  -> std::pair<std::string, std::string> {
  if (config.region and not config.region->empty()) {
    sdk_config.region = *config.region;
  }
  auto target_scheme = std::string{"https"};
  auto target_host = config.region and not config.region->empty()
                       ? fmt::format("s3.{}.amazonaws.com", *config.region)
                       : std::string{"s3.amazonaws.com"};
  if (config.endpoint and not config.endpoint->empty()) {
    auto [ep_scheme, ep_host] = extract_scheme_and_host(*config.endpoint);
    target_scheme = std::move(ep_scheme);
    target_host = std::move(ep_host);
    sdk_config.endpointOverride = *config.endpoint;
  }
  sdk_config.scheme = target_scheme == "http" ? Aws::Http::Scheme::HTTP
                                              : Aws::Http::Scheme::HTTPS;
  sdk_config.useVirtualAddressing
    = config.use_virtual_addressing.value_or(not config.endpoint.has_value());
  return {std::move(target_scheme), std::move(target_host)};
}

auto make_default_credentials()
  -> std::shared_ptr<Aws::Auth::AWSCredentialsProvider> {
  auto config
    = Aws::Client::ClientConfiguration::CredentialProviderConfiguration{};
  // Bound IMDS latency while keeping EC2 instance-profile credentials working,
  // and honor AWS_EC2_METADATA_DISABLED when set by the environment.
  config.imdsConfig.metadataServiceTimeout = 1;
  config.imdsConfig.metadataServiceNumAttempts = 1;
  config.imdsConfig.imdsRetryStrategy
    = std::make_shared<Aws::Client::DefaultRetryStrategy>(0);
  config.imdsConfig.disableImdsV1 = true;
  auto imds_disabled = false;
  if (auto val = tenzir::detail::getenv("AWS_EC2_METADATA_DISABLED")) {
    auto lower = std::string{*val};
    std::ranges::transform(lower, lower.begin(), [](unsigned char c) {
      return static_cast<char>(std::tolower(c));
    });
    imds_disabled = (lower == "true" or lower == "1");
  }
  config.imdsConfig.disableImds = imds_disabled;
  if (auto profile = tenzir::detail::getenv("AWS_PROFILE");
      profile and not profile->empty()) {
    config.profile = Aws::String{*profile};
  } else if (auto profile = tenzir::detail::getenv("AWS_DEFAULT_PROFILE");
             profile and not profile->empty()) {
    config.profile = Aws::String{*profile};
  }
  return std::make_shared<Aws::Auth::DefaultAWSCredentialsProviderChain>(
    config);
}

auto map_s3_error(Aws::Client::AWSError<Aws::S3::S3Errors> const& error, Op op,
                  std::string location, CallOptions const& options,
                  Option<PutCondition> condition = None{}) -> Error {
  auto const mutating = is_mutating(op);
  // Cancellation and caller deadlines take precedence over curl abort codes.
  if (is_cancelled(options)) {
    return detail::make_cancelled_error(Provider::s3, op, std::move(location),
                                        mutating);
  }
  auto status = static_cast<int>(error.GetResponseCode());
  auto raw_code = std::string_view{error.GetExceptionName()};
  if (raw_code.empty()) {
    if (error.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY) {
      raw_code = "NoSuchKey";
    } else if (error.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_BUCKET) {
      raw_code = "NoSuchBucket";
    }
  }
  auto code = detail::normalize_provider_code(Provider::s3, raw_code);
  if (status <= 0) {
    if (is_expired(options)
        or error.GetErrorType() == Aws::S3::S3Errors::REQUEST_TIME_TOO_SKEWED) {
      return detail::make_timeout_error(Provider::s3, op, std::move(location),
                                        mutating);
    }
    auto kind = ErrorKind::transport;
    auto category = std::string_view{"S3 transport error"};
    if (error.GetErrorType() == Aws::S3::S3Errors::REQUEST_TIMEOUT) {
      kind = ErrorKind::timeout;
      category = "S3 request timed out";
    }
    return Error{
      .kind = kind,
      .provider = Provider::s3,
      .op = op,
      .location = std::move(location),
      .http_status = None{},
      .code = code.empty() ? "TransportError" : std::move(code),
      .request_id = {},
      .detail = detail::transport_detail(category),
      .retryable = is_default_retryable(kind),
      .maybe_applied = mutating,
    };
  }
  auto kind = detail::classify_s3_error(status, code, op, condition);
  auto maybe = mutating
               and (kind == ErrorKind::timeout or kind == ErrorKind::transport
                    or kind == ErrorKind::unavailable);
  // Never forward raw free-form SDK/server error text into Error::detail; emit
  // static secret-free summaries alongside allowlisted code and opaque req ID.
  return Error{
    .kind = kind,
    .provider = Provider::s3,
    .op = op,
    .location = std::move(location),
    .http_status = status,
    .code = std::move(code),
    .request_id = detail::sanitize_request_id(error.GetRequestId()),
    .detail = detail::static_error_detail(Provider::s3, kind),
    .retryable = is_default_retryable(kind),
    .maybe_applied = maybe,
  };
}

/// Probes `ListObjectsV2(prefix=key, max_keys=1)` to distinguish a missing key
/// from true access denial under prefix-scoped IAM policies.
auto absent_by_listing(Aws::S3::S3Client const& client,
                       std::string const& bucket, std::string const& key,
                       CallOptions const& options) -> bool {
  if (is_cancelled(options) or is_expired(options)) {
    return false;
  }
  auto request = Aws::S3::Model::ListObjectsV2Request{};
  request.SetBucket(bucket);
  request.SetPrefix(key);
  request.SetMaxKeys(1);
  bind_request_control(request, options);
  auto outcome = client.ListObjectsV2(request);
  if (not outcome.IsSuccess() or is_cancelled(options) or is_expired(options)) {
    return false;
  }
  auto const& contents = outcome.GetResult().GetContents();
  return contents.empty() or contents.front().GetKey() != key;
}

auto read_stream_unbounded(Aws::IOStream& body, CallOptions const& options,
                           std::string const& location)
  -> Result<std::string, Error> {
  auto out = std::string{};
  auto chunk = std::array<char, 64_Ki>{};
  while (true) {
    TRY(check_call(options, Op::get, location));
    body.read(chunk.data(), static_cast<std::streamsize>(chunk.size()));
    auto n = static_cast<size_t>(body.gcount());
    if (n == 0) {
      if (body.eof()) {
        break;
      }
      return Err{detail::make_error(
        ErrorKind::transport, Provider::s3, Op::get, location,
        detail::transport_detail("S3 response stream read failed"))};
    }
    out.append(chunk.data(), n);
  }
  TRY(check_call(options, Op::get, location));
  return out;
}

} // namespace

struct S3Client::State {
  S3Config config;
  std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials;
  std::shared_ptr<Aws::S3::S3Client> client;

  struct HeadDetail {
    ObjectInfo info;
    std::string version_id;
  };

  auto head_object_detail(std::string const& bucket, std::string_view key,
                          CallOptions const& options) const
    -> Result<HeadDetail, Error> {
    auto loc = detail::make_location(Provider::s3, bucket, key);
    TRY(check_call(options, Op::head, loc));
    if (bucket.empty() or key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::head, std::move(loc),
                                    "bucket and key must not be empty")};
    }
    auto request = Aws::S3::Model::HeadObjectRequest{};
    request.SetBucket(bucket);
    request.SetKey(std::string{key});
    bind_request_control(request, options);
    auto outcome = client->HeadObject(request);
    if (not outcome.IsSuccess()) {
      auto const& err = outcome.GetError();
      if (config.disambiguate_403_via_list
          and err.GetResponseCode() == Aws::Http::HttpResponseCode::FORBIDDEN) {
        auto const absent
          = absent_by_listing(*client, bucket, std::string{key}, options);
        TRY(check_call(options, Op::head, loc));
        if (absent) {
          return Err{Error{
            .kind = ErrorKind::not_found,
            .provider = Provider::s3,
            .op = Op::head,
            .location = std::move(loc),
            .http_status = 404,
            .code = "NoSuchKey",
            .request_id = {},
            .detail
            = detail::static_error_detail(Provider::s3, ErrorKind::not_found),
            .retryable = false,
            .maybe_applied = false,
          }};
        }
      }
      return Err{map_s3_error(err, Op::head, std::move(loc), options)};
    }
    TRY(check_call(options, Op::head, loc));
    auto const& result = outcome.GetResult();
    auto info = ObjectInfo{
      .key = std::string{key},
      .size = result.GetContentLength() >= 0
                ? static_cast<uint64_t>(result.GetContentLength())
                : uint64_t{0},
      .tag = result.GetETag().empty()
               ? Option<Tag>{None{}}
               : Option<Tag>{Tag{std::string{result.GetETag()}}},
      .last_modified = to_time(result.GetLastModified()),
    };
    if (not result.GetContentType().empty()) {
      info.content_type = std::string{result.GetContentType()};
    }
    return HeadDetail{
      .info = std::move(info),
      .version_id = std::string{result.GetVersionId()},
    };
  }

  auto head_object(std::string const& bucket, std::string_view key,
                   CallOptions const& options) const
    -> Result<ObjectInfo, Error> {
    TRY(auto detail, head_object_detail(bucket, key, options));
    return std::move(detail.info);
  }

  auto
  copy_object_multipart(std::string_view src_bucket, std::string_view src_key,
                        std::string_view dst_bucket, std::string_view dst_key,
                        HeadDetail const& src_head, Op op,
                        CallOptions const& options) const
    -> Result<ObjectInfo, Error> {
    auto const& src_info = src_head.info;
    auto loc = detail::make_location(Provider::s3, dst_bucket, dst_key);
    auto const total_size = src_info.size;
    auto const max_parts = static_cast<uint64_t>(max_s3_parts);
    auto const min_part_for_limit = (total_size + max_parts - 1) / max_parts;
    auto const part_size = std::max(
      {min_s3_part_size, default_copy_part_size, min_part_for_limit});
    if (part_size > max_single_copy_size) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::s3, op, std::move(loc),
        "source object exceeds S3 maximum multipart copy size")};
    }
    if (not src_info.tag or src_info.tag->value().empty()) {
      return Err{detail::make_error(
        ErrorKind::unsupported, Provider::s3, op, std::move(loc),
        "multipart S3 copy requires a non-empty source ETag")};
    }
    TRY(check_call(options, op, loc));
    auto create_req = Aws::S3::Model::CreateMultipartUploadRequest{};
    create_req.SetBucket(std::string{dst_bucket});
    create_req.SetKey(std::string{dst_key});
    if (src_info.content_type) {
      create_req.SetContentType(*src_info.content_type);
    }
    bind_request_control(create_req, options);
    auto create_out = client->CreateMultipartUpload(create_req);
    if (not create_out.IsSuccess()) {
      return Err{
        map_s3_error(create_out.GetError(), op, std::move(loc), options)};
    }
    auto upload_id = create_out.GetResult().GetUploadId();
    auto abort_upload = [&]() noexcept {
      if (upload_id.empty()) {
        return;
      }
      try {
        auto abort_req = Aws::S3::Model::AbortMultipartUploadRequest{};
        abort_req.SetBucket(std::string{dst_bucket});
        abort_req.SetKey(std::string{dst_key});
        abort_req.SetUploadId(upload_id);
        auto cleanup_opts
          = CallOptions{.deadline = deadline_after(cleanup_timeout)};
        bind_request_control(abort_req, cleanup_opts);
        std::ignore = client->AbortMultipartUpload(abort_req);
      } catch (...) {
        // Best-effort abort on failure.
      }
    };
    auto copy_source = fmt::format("{}/{}", src_bucket, src_key);
    auto parts = Aws::Vector<Aws::S3::Model::CompletedPart>{};
    auto part_number = 1;
    for (uint64_t offset = 0; offset < total_size; offset += part_size) {
      auto checked = check_call(options, op, loc);
      if (checked.is_err()) {
        abort_upload();
        return Err{std::move(checked).unwrap_err()};
      }
      auto const end
        = std::min<uint64_t>(total_size - 1, offset + part_size - 1);
      auto part_req = Aws::S3::Model::UploadPartCopyRequest{};
      part_req.SetBucket(std::string{dst_bucket});
      part_req.SetKey(std::string{dst_key});
      part_req.SetUploadId(upload_id);
      part_req.SetPartNumber(part_number);
      part_req.SetCopySource(copy_source);
      part_req.SetCopySourceRange(fmt::format("bytes={}-{}", offset, end));
      part_req.SetCopySourceIfMatch(std::string{src_info.tag->value()});
      bind_request_control(part_req, options);
      auto part_out = client->UploadPartCopy(part_req);
      if (not part_out.IsSuccess()) {
        abort_upload();
        return Err{
          map_s3_error(part_out.GetError(), op, std::move(loc), options)};
      }
      auto completed = Aws::S3::Model::CompletedPart{};
      completed.SetPartNumber(part_number);
      completed.SetETag(part_out.GetResult().GetCopyPartResult().GetETag());
      parts.push_back(std::move(completed));
      ++part_number;
    }
    auto checked = check_call(options, op, loc);
    if (checked.is_err()) {
      abort_upload();
      return Err{std::move(checked).unwrap_err()};
    }
    // Re-verify source metadata after all UploadPartCopy calls succeed and
    // before CompleteMultipartUpload so a concurrent metadata-only replacement
    // (which preserves ETag) cannot leave the destination with stale
    // content_type from the preliminary HEAD.
    auto verify_head
      = head_object_detail(std::string{src_bucket}, src_key, options);
    if (verify_head.is_err()) {
      abort_upload();
      auto err = std::move(verify_head).unwrap_err();
      err.op = op;
      return Err{std::move(err)};
    }
    auto const& verified = verify_head.unwrap();
    if (verified.info.size != src_info.size or verified.info.tag != src_info.tag
        or verified.info.content_type != src_info.content_type
        or verified.info.last_modified != src_info.last_modified
        or verified.version_id != src_head.version_id) {
      abort_upload();
      return Err{Error{
        .kind = ErrorKind::precondition_failed,
        .provider = Provider::s3,
        .op = op,
        .location = std::move(loc),
        .http_status = 412,
        .code = "PreconditionFailed",
        .request_id = {},
        .detail = detail::static_error_detail(Provider::s3,
                                              ErrorKind::precondition_failed),
        .retryable = false,
        .maybe_applied = false,
      }};
    }
    auto mp = Aws::S3::Model::CompletedMultipartUpload{};
    mp.SetParts(std::move(parts));
    auto complete_req = Aws::S3::Model::CompleteMultipartUploadRequest{};
    complete_req.SetBucket(std::string{dst_bucket});
    complete_req.SetKey(std::string{dst_key});
    complete_req.SetUploadId(upload_id);
    complete_req.SetMultipartUpload(std::move(mp));
    bind_request_control(complete_req, options);
    auto complete_out = client->CompleteMultipartUpload(complete_req);
    if (not complete_out.IsSuccess()) {
      auto err
        = map_s3_error(complete_out.GetError(), op, std::move(loc), options);
      if (not err.maybe_applied) {
        abort_upload();
      }
      return Err{std::move(err)};
    }
    TRY(check_call(options, op, loc, true));
    auto const& res = complete_out.GetResult();
    auto info = ObjectInfo{
      .key = std::string{dst_key},
      .size = total_size,
      .tag = res.GetETag().empty()
               ? Option<Tag>{None{}}
               : Option<Tag>{Tag{std::string{res.GetETag()}}},
      .last_modified = std::chrono::time_point_cast<duration>(
        std::chrono::system_clock::now()),
      .content_type = src_info.content_type,
    };
    return info;
  }

  auto copy_object(std::string_view src_bucket, std::string_view src_key,
                   std::string_view dst_bucket, std::string_view dst_key, Op op,
                   CallOptions const& options) const
    -> Result<ObjectInfo, Error> {
    auto loc = detail::make_location(Provider::s3, dst_bucket, dst_key);
    TRY(check_call(options, op, loc));
    if (src_bucket.empty() or src_key.empty() or dst_bucket.empty()
        or dst_key.empty()) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::s3, op, std::move(loc),
        "source and destination bucket and key must not be empty")};
    }
    // Check source metadata first: S3 single-request CopyObject fails above
    // 5 GB, so larger objects transparently use multipart UploadPartCopy.
    auto src_head
      = head_object_detail(std::string{src_bucket}, src_key, options);
    if (src_head.is_ok()) {
      if (src_head.unwrap().info.size > max_single_copy_size) {
        return copy_object_multipart(src_bucket, src_key, dst_bucket, dst_key,
                                     src_head.unwrap(), op, options);
      }
    } else if (src_head.unwrap_err().kind == ErrorKind::cancelled
               or src_head.unwrap_err().kind == ErrorKind::timeout
               or src_head.unwrap_err().retryable) {
      auto err = std::move(src_head).unwrap_err();
      err.op = op;
      return Err{std::move(err)};
    }
    auto request = Aws::S3::Model::CopyObjectRequest{};
    request.SetBucket(std::string{dst_bucket});
    request.SetKey(std::string{dst_key});
    // AWS SDK 1.11+ CopyObjectRequest::GetRequestSpecificHeaders already
    // invokes URI::URLEncodePath on CopySource; pass raw bucket/key.
    request.SetCopySource(fmt::format("{}/{}", src_bucket, src_key));
    bind_request_control(request, options);
    auto outcome = client->CopyObject(request);
    if (not outcome.IsSuccess()) {
      return Err{map_s3_error(outcome.GetError(), op, std::move(loc), options)};
    }
    TRY(check_call(options, op, loc, true));
    auto const& res = outcome.GetResult().GetCopyObjectResultDetails();
    auto info = ObjectInfo{
      .key = std::string{dst_key},
      .size = 0,
      .tag = res.GetETag().empty()
               ? Option<Tag>{None{}}
               : Option<Tag>{Tag{std::string{res.GetETag()}}},
      .last_modified = to_time(res.GetLastModified()),
    };
    // Always refresh destination metadata after CopyObject so size, tag, and
    // content_type reflect the exact object written; never infer content_type
    // from pre-copy source metadata because S3 ETags do not cover metadata-only
    // replacements.
    auto headed = head_object(std::string{dst_bucket}, dst_key, options);
    if (headed.is_err()) {
      auto err = std::move(headed).unwrap_err();
      err.op = op;
      err.maybe_applied = true;
      return Err{std::move(err)};
    }
    auto dst_info = std::move(headed).unwrap();
    info.size = dst_info.size;
    if (dst_info.tag) {
      info.tag = std::move(dst_info.tag);
    }
    info.content_type = std::move(dst_info.content_type);
    if (dst_info.last_modified != time{}) {
      info.last_modified = dst_info.last_modified;
    }
    return info;
  }

  class Reader;
  class Writer;
  class BucketStore;

  static auto make_bucket(Arc<State const> state, std::string name)
    -> Arc<ObjectStore const>;
};

/// True streaming S3 reader backed by bounded, ETag-pinned ranged `GetObject`
/// calls with a bounded response sink so reading large objects never buffers
/// unbounded data even if a server ignores `Range`.
class S3Client::State::Reader final : public ObjectReader {
public:
  Reader(Arc<S3Client::State const> state, std::string bucket, std::string key,
         ObjectInfo info, uint64_t offset, Option<Tag> pinned_tag,
         RetryPolicy retry, std::string location)
    : state_{std::move(state)},
      bucket_{std::move(bucket)},
      key_{std::move(key)},
      info_{std::move(info)},
      next_offset_{offset},
      pinned_tag_{std::move(pinned_tag)},
      retry_{retry},
      location_{std::move(location)} {
  }

  auto provider() const -> Provider override {
    return Provider::s3;
  }

  auto read(std::span<std::byte> buffer, CallOptions const& options)
    -> Result<size_t, Error> override {
    TRY(check_call(options, Op::read, location_));
    if (buffer.empty()) {
      return size_t{0};
    }
    if (buf_pos_ < buf_.size()) {
      auto avail = buf_.size() - buf_pos_;
      auto count = std::min(buffer.size(), avail);
      std::memcpy(buffer.data(), buf_.data() + buf_pos_, count);
      buf_pos_ += count;
      if (buf_pos_ == buf_.size()) {
        buf_.clear();
        buf_pos_ = 0;
      }
      return count;
    }
    if (next_offset_ >= info_.size) {
      return size_t{0};
    }
    auto remaining = info_.size - next_offset_;
    auto fetch_size = std::min(
      remaining, std::max<uint64_t>(default_read_chunk_size, buffer.size()));
    auto range_end = next_offset_ + fetch_size - 1;
    auto fetched = detail::retry_sync(
      retry_, options, true,
      [&](CallOptions const& opts) -> Result<std::string, Error> {
        TRY(check_call(opts, Op::read, location_));
        auto sink = std::make_shared<BoundedSinkState>(fetch_size);
        auto request = Aws::S3::Model::GetObjectRequest{};
        request.SetBucket(bucket_);
        request.SetKey(key_);
        request.SetRange(fmt::format("bytes={}-{}", next_offset_, range_end));
        if (pinned_tag_) {
          request.SetIfMatch(std::string{pinned_tag_->value()});
        }
        request.SetResponseStreamFactory([sink]() -> Aws::IOStream* {
          return Aws::New<BoundedResponseStream>("tenzir-storage-s3", sink);
        });
        bind_request_control(request, opts, sink);
        auto outcome = state_->client->GetObject(request);
        if (sink->payload_overflowed.load(std::memory_order_relaxed)
            or (outcome.IsSuccess()
                and static_cast<uint64_t>(sink->data.size()) > fetch_size)) {
          return Err{detail::make_error(
            ErrorKind::corrupt, Provider::s3, Op::read, location_,
            "S3 ranged read exceeded requested byte range")};
        }
        if (not outcome.IsSuccess()) {
          return Err{
            map_s3_error(outcome.GetError(), Op::read, location_, opts)};
        }
        TRY(check_call(opts, Op::read, location_));
        auto const& cr_hdr = outcome.GetResult().GetContentRange();
        if (not cr_hdr.empty()) {
          auto cr = detail::parse_content_range(cr_hdr);
          if (not cr or cr->start != next_offset_ or cr->end != range_end
              or cr->total != info_.size) {
            return Err{detail::make_error(
              ErrorKind::corrupt, Provider::s3, Op::read, location_,
              "S3 ranged read returned mismatched Content-Range")};
          }
        } else if (next_offset_ > 0 or fetch_size < info_.size) {
          return Err{detail::make_error(
            ErrorKind::corrupt, Provider::s3, Op::read, location_,
            "S3 ranged read omitted Content-Range header")};
        }
        if (static_cast<uint64_t>(sink->data.size()) != fetch_size) {
          return Err{detail::make_error(
            ErrorKind::corrupt, Provider::s3, Op::read, location_,
            "S3 ranged read returned unexpected byte count")};
        }
        return std::move(sink->data);
      });
    TRY(auto chunk, std::move(fetched));
    next_offset_ += static_cast<uint64_t>(chunk.size());
    auto count = std::min(buffer.size(), chunk.size());
    std::memcpy(buffer.data(), chunk.data(), count);
    if (count < chunk.size()) {
      buf_ = std::move(chunk);
      buf_pos_ = count;
    }
    return count;
  }

  auto info() const -> ObjectInfo const& override {
    return info_;
  }

private:
  Arc<S3Client::State const> state_;
  std::string bucket_;
  std::string key_;
  ObjectInfo info_;
  uint64_t next_offset_ = 0;
  Option<Tag> pinned_tag_ = None{};
  RetryPolicy retry_ = RetryPolicy::disabled();
  std::string location_;
  std::string buf_;
  size_t buf_pos_ = 0;
};

class S3Client::State::Writer final : public ObjectWriter {
public:
  Writer(Arc<S3Client::State const> state, std::string bucket, std::string key,
         WriteOptions write_options, std::string location)
    : state_{std::move(state)},
      bucket_{std::move(bucket)},
      key_{std::move(key)},
      write_options_{std::move(write_options)},
      retry_{write_options_.retry.value_or(RetryPolicy::disabled())},
      location_{std::move(location)},
      part_size_{std::clamp(write_options_.part_size, min_s3_part_size,
                            max_s3_part_size)} {
  }

  ~Writer() override {
    // Destructor MUST abort uncommitted multipart uploads with an independent
    // bounded timeout and NEVER commit.
    if (not committed_ and not aborted_ and not upload_id_.empty()) {
      try {
        auto opts = CallOptions{.deadline = deadline_after(cleanup_timeout)};
        std::ignore = abort_multipart(opts);
      } catch (...) {
        // Best-effort cleanup in destructor.
      }
    }
  }

  auto provider() const -> Provider override {
    return Provider::s3;
  }

  auto write(std::span<std::byte const> bytes, CallOptions const& options)
    -> Result<void, Error> override {
    if (closed_ or failed_) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::write, location_,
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
      auto started = ensure_multipart(options);
      if (started.is_err()) {
        failed_ = true;
        return started;
      }
      auto uploaded = upload_part(
        std::string_view{buffer_.data(), static_cast<size_t>(part_size_)},
        options);
      if (uploaded.is_err()) {
        failed_ = true;
        return uploaded;
      }
      buffer_.erase(0, static_cast<size_t>(part_size_));
    }
    return {};
  }

  auto commit(CallOptions const& options)
    -> Result<ObjectInfo, Error> override {
    if (closed_ or failed_) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::commit, location_,
                                    "writer is closed or failed")};
    }
    TRY(check_call(options, Op::commit, location_));
    closed_ = true;
    auto const allow = allows_retry(write_options_.condition);
    if (detail::s3_commit_uses_single_put(not upload_id_.empty(),
                                          buffer_.size())) {
      auto put_res = detail::retry_sync(
        retry_, options, allow,
        [&](CallOptions const& opts) -> Result<ObjectInfo, Error> {
          TRY(check_call(opts, Op::commit, location_));
          auto request = Aws::S3::Model::PutObjectRequest{};
          request.SetBucket(bucket_);
          request.SetKey(key_);
          if (write_options_.content_type) {
            request.SetContentType(*write_options_.content_type);
          }
          if (is<IfAbsent>(write_options_.condition)) {
            request.SetIfNoneMatch("*");
          } else if (auto const* expected
                     = try_as<IfMatch>(write_options_.condition)) {
            request.SetIfMatch(std::string{expected->tag.value()});
          }
          auto body = Aws::MakeShared<Aws::StringStream>("tenzir-storage-s3");
          body->write(buffer_.data(),
                      static_cast<std::streamsize>(buffer_.size()));
          request.SetBody(body);
          request.SetContentLength(static_cast<long long>(buffer_.size()));
          bind_request_control(request, opts);
          auto outcome = state_->client->PutObject(request);
          if (not outcome.IsSuccess()) {
            return Err{map_s3_error(outcome.GetError(), Op::put, location_,
                                    opts, write_options_.condition)};
          }
          TRY(check_call(opts, Op::commit, location_, true));
          return ObjectInfo{
            .key = key_,
            .size = static_cast<uint64_t>(buffer_.size()),
            .tag = Tag{std::string{outcome.GetResult().GetETag()}},
            .content_type = write_options_.content_type,
          };
        });
      buffer_.clear();
      if (put_res.is_ok()) {
        committed_ = true;
      }
      return put_res;
    }
    if (upload_id_.empty()) {
      auto started = ensure_multipart(options, Op::commit);
      if (started.is_err()) {
        failed_ = true;
        buffer_.clear();
        return Err{std::move(started).unwrap_err()};
      }
    }
    if (not buffer_.empty()) {
      auto uploaded = upload_part(buffer_, options);
      if (uploaded.is_err()) {
        failed_ = true;
        buffer_.clear();
        auto cleanup_opts
          = CallOptions{.deadline = deadline_after(cleanup_timeout)};
        std::ignore = abort_multipart(cleanup_opts);
        return Err{std::move(uploaded).unwrap_err()};
      }
      buffer_.clear();
    }
    auto completed_res = detail::retry_sync(
      retry_, options, allow,
      [&](CallOptions const& opts) -> Result<ObjectInfo, Error> {
        TRY(check_call(opts, Op::commit, location_));
        auto completed = Aws::S3::Model::CompletedMultipartUpload{};
        completed.SetParts(parts_);
        auto request = Aws::S3::Model::CompleteMultipartUploadRequest{};
        request.SetBucket(bucket_);
        request.SetKey(key_);
        request.SetUploadId(upload_id_);
        request.SetMultipartUpload(std::move(completed));
        if (is<IfAbsent>(write_options_.condition)) {
          request.SetIfNoneMatch("*");
        } else if (auto const* expected
                   = try_as<IfMatch>(write_options_.condition)) {
          request.SetIfMatch(std::string{expected->tag.value()});
        }
        bind_request_control(request, opts);
        auto outcome = state_->client->CompleteMultipartUpload(request);
        if (not outcome.IsSuccess()) {
          return Err{map_s3_error(outcome.GetError(), Op::commit, location_,
                                  opts, write_options_.condition)};
        }
        committed_ = true;
        TRY(check_call(opts, Op::commit, location_, true));
        return ObjectInfo{
          .key = key_,
          .size = total_uploaded_,
          .tag = Tag{std::string{outcome.GetResult().GetETag()}},
          .content_type = write_options_.content_type,
        };
      });
    if (completed_res.is_err()) {
      if (not completed_res.unwrap_err().maybe_applied) {
        auto cleanup_opts
          = CallOptions{.deadline = deadline_after(cleanup_timeout)};
        std::ignore = abort_multipart(cleanup_opts);
      }
      return completed_res;
    }
    committed_ = true;
    return completed_res;
  }

  auto abort(CallOptions const& options) -> Result<void, Error> override {
    closed_ = true;
    buffer_.clear();
    if (committed_ or aborted_ or upload_id_.empty()) {
      aborted_ = true;
      return {};
    }
    return abort_multipart(options);
  }

private:
  auto ensure_multipart(CallOptions const& options, Op op = Op::open_write)
    -> Result<void, Error> {
    if (not upload_id_.empty()) {
      return {};
    }
    // Never retry CreateMultipartUpload on indeterminate errors: each call
    // allocates a distinct UploadId and retries would orphan untracked uploads.
    TRY(check_call(options, op, location_));
    auto request = Aws::S3::Model::CreateMultipartUploadRequest{};
    request.SetBucket(bucket_);
    request.SetKey(key_);
    if (write_options_.content_type) {
      request.SetContentType(*write_options_.content_type);
    }
    bind_request_control(request, options);
    auto outcome = state_->client->CreateMultipartUpload(request);
    if (not outcome.IsSuccess()) {
      return Err{map_s3_error(outcome.GetError(), op, location_, options)};
    }
    upload_id_ = outcome.GetResult().GetUploadId();
    TRY(check_call(options, op, location_, true));
    return {};
  }

  auto upload_part(std::string_view data, CallOptions const& options)
    -> Result<void, Error> {
    if (parts_.size() >= max_s3_parts) {
      return Err{detail::make_error(
        ErrorKind::limit_exceeded, Provider::s3, Op::write, location_,
        "S3 multipart upload exceeded 10000 parts")};
    }
    auto part_number = static_cast<int>(parts_.size() + 1);
    auto etag_res = detail::retry_sync(
      retry_, options, true,
      [&](CallOptions const& opts) -> Result<Aws::String, Error> {
        TRY(check_call(opts, Op::write, location_));
        auto request = Aws::S3::Model::UploadPartRequest{};
        request.SetBucket(bucket_);
        request.SetKey(key_);
        request.SetUploadId(upload_id_);
        request.SetPartNumber(part_number);
        auto body = Aws::MakeShared<Aws::StringStream>("tenzir-storage-s3");
        body->write(data.data(), static_cast<std::streamsize>(data.size()));
        request.SetBody(body);
        request.SetContentLength(static_cast<long long>(data.size()));
        bind_request_control(request, opts);
        auto outcome = state_->client->UploadPart(request);
        if (not outcome.IsSuccess()) {
          return Err{
            map_s3_error(outcome.GetError(), Op::write, location_, opts)};
        }
        TRY(check_call(opts, Op::write, location_, true));
        return outcome.GetResult().GetETag();
      });
    TRY(auto etag, std::move(etag_res));
    auto part = Aws::S3::Model::CompletedPart{};
    part.SetPartNumber(part_number);
    part.SetETag(std::move(etag));
    parts_.push_back(std::move(part));
    total_uploaded_ += data.size();
    return {};
  }

  auto abort_multipart(CallOptions const& options) -> Result<void, Error> {
    TRY(check_call(options, Op::abort, location_));
    auto request = Aws::S3::Model::AbortMultipartUploadRequest{};
    request.SetBucket(bucket_);
    request.SetKey(key_);
    request.SetUploadId(upload_id_);
    bind_request_control(request, options);
    auto outcome = state_->client->AbortMultipartUpload(request);
    if (not outcome.IsSuccess()) {
      auto const& err = outcome.GetError();
      if (err.GetExceptionName() == "NoSuchUpload") {
        aborted_ = true;
        upload_id_.clear();
        TRY(check_call(options, Op::abort, location_, true));
        return {};
      }
      return Err{map_s3_error(err, Op::abort, location_, options)};
    }
    aborted_ = true;
    upload_id_.clear();
    TRY(check_call(options, Op::abort, location_, true));
    return {};
  }

  Arc<S3Client::State const> state_;
  std::string bucket_;
  std::string key_;
  WriteOptions write_options_;
  RetryPolicy retry_ = RetryPolicy::disabled();
  std::string location_;
  uint64_t part_size_ = 8_Mi;
  std::string buffer_;
  Aws::String upload_id_;
  Aws::Vector<Aws::S3::Model::CompletedPart> parts_;
  uint64_t total_uploaded_ = 0;
  bool closed_ = false;
  bool failed_ = false;
  bool committed_ = false;
  bool aborted_ = false;
};

class S3Client::State::BucketStore final : public ObjectStore {
public:
  using ObjectStore::put;

  BucketStore(Arc<S3Client::State const> state, std::string bucket)
    : state_{std::move(state)}, bucket_{std::move(bucket)} {
  }

  auto provider() const -> Provider override {
    return Provider::s3;
  }

  auto describe(std::string_view key) const -> std::string override {
    return detail::make_location(Provider::s3, bucket_, key);
  }

  auto head(std::string_view key, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    return state_->head_object(bucket_, key, options);
  }

  auto get(std::string_view key, GetOptions const& get_options,
           CallOptions const& options) const
    -> Result<ObjectData, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::get, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::get, std::move(loc),
                                    "object key must not be empty")};
    }
    auto make_not_modified = [&]() -> Error {
      return Error{
        .kind = ErrorKind::not_modified,
        .provider = Provider::s3,
        .op = Op::get,
        .location = loc,
        .http_status = 304,
        .code = "NotModified",
        .request_id = {},
        .detail
        = detail::static_error_detail(Provider::s3, ErrorKind::not_modified),
        .retryable = false,
        .maybe_applied = false,
      };
    };
    auto check_conditions = [&](ObjectInfo const& info) -> Result<void, Error> {
      if (get_options.if_match
          and (not info.tag or *info.tag != *get_options.if_match)) {
        return Err{Error{
          .kind = ErrorKind::precondition_failed,
          .provider = Provider::s3,
          .op = Op::get,
          .location = loc,
          .http_status = 412,
          .code = "PreconditionFailed",
          .request_id = {},
          .detail = detail::static_error_detail(Provider::s3,
                                                ErrorKind::precondition_failed),
          .retryable = false,
          .maybe_applied = false,
        }};
      }
      if (get_options.if_none_match and info.tag
          and *info.tag == *get_options.if_none_match) {
        return Err{make_not_modified()};
      }
      return {};
    };
    // Zero-length range read: validate existence and preconditions via
    // HeadObject.
    if (get_options.range and get_options.range->length
        and *get_options.range->length == 0) {
      TRY(auto info, head(key, options));
      TRY(check_conditions(info));
      if (get_options.range->offset > info.size) {
        return Err{Error{
          .kind = ErrorKind::invalid_argument,
          .provider = Provider::s3,
          .op = Op::get,
          .location = std::move(loc),
          .http_status = 416,
          .code = "InvalidRange",
          .request_id = {},
          .detail = detail::static_error_detail(Provider::s3,
                                                ErrorKind::invalid_argument),
          .retryable = false,
          .maybe_applied = false,
        }};
      }
      return ObjectData{.bytes = {}, .info = std::move(info)};
    }
    auto request = Aws::S3::Model::GetObjectRequest{};
    request.SetBucket(bucket_);
    request.SetKey(std::string{key});
    if (get_options.if_match) {
      request.SetIfMatch(std::string{get_options.if_match->value()});
    }
    if (get_options.if_none_match) {
      request.SetIfNoneMatch(std::string{get_options.if_none_match->value()});
    }
    auto start = get_options.range ? get_options.range->offset : uint64_t{0};
    auto synthetic_max_range = false;
    auto user_end = Option<uint64_t>{None{}};
    if (get_options.range and get_options.range->length) {
      auto len = *get_options.range->length;
      if (len - 1 > std::numeric_limits<uint64_t>::max() - start) {
        return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                      Op::get, std::move(loc),
                                      "requested byte range overflows")};
      }
      user_end = start + (len - 1);
    }
    auto effective_end = user_end;
    if (get_options.max_bytes) {
      auto max_b = *get_options.max_bytes;
      if (max_b <= std::numeric_limits<uint64_t>::max() - start) {
        auto probe_end = start + max_b;
        if (not effective_end or probe_end < *effective_end) {
          effective_end = probe_end;
          synthetic_max_range = not get_options.range.has_value();
        }
      }
    }
    if (effective_end) {
      request.SetRange(fmt::format("bytes={}-{}", start, *effective_end));
    } else if (get_options.range and start > 0) {
      request.SetRange(fmt::format("bytes={}-", start));
    }
    // Always enforce max_bytes and finite range lengths in a bounded response
    // sink so a server that ignores Range cannot OOM Aws::StringBuf.
    auto sink_limit = Option<uint64_t>{None{}};
    auto limit_is_max_bytes = false;
    if (get_options.max_bytes) {
      sink_limit = *get_options.max_bytes;
      limit_is_max_bytes = true;
    }
    if (get_options.range and get_options.range->length) {
      auto range_len = *get_options.range->length;
      if (not sink_limit or range_len <= *sink_limit) {
        sink_limit = range_len;
        limit_is_max_bytes = false;
      }
    }
    auto bounded_sink = std::shared_ptr<BoundedSinkState>{};
    if (sink_limit) {
      bounded_sink = std::make_shared<BoundedSinkState>(*sink_limit);
      request.SetResponseStreamFactory(
        [sink = bounded_sink]() -> Aws::IOStream* {
          return Aws::New<BoundedResponseStream>("tenzir-storage-s3", sink);
        });
    }
    bind_request_control(request, options, bounded_sink);
    auto outcome = state_->client->GetObject(request);
    if (bounded_sink
        and (bounded_sink->payload_overflowed.load(std::memory_order_relaxed)
             or (outcome.IsSuccess()
                 and static_cast<uint64_t>(bounded_sink->data.size())
                       > *sink_limit))) {
      if (limit_is_max_bytes) {
        return Err{detail::make_error(ErrorKind::limit_exceeded, Provider::s3,
                                      Op::get, std::move(loc),
                                      "object exceeds max_bytes limit")};
      }
      return Err{detail::make_error(
        ErrorKind::corrupt, Provider::s3, Op::get, std::move(loc),
        "S3 response exceeded requested byte range")};
    }
    if (not outcome.IsSuccess()) {
      auto const& err = outcome.GetError();
      if (err.GetResponseCode() == Aws::Http::HttpResponseCode::NOT_MODIFIED) {
        TRY(check_call(options, Op::get, loc));
        return Err{make_not_modified()};
      }
      // Synthetic `Range: bytes=0-N` on a 0-byte object yields HTTP 416;
      // verify via HeadObject AND recheck caller preconditions before returning!
      if (synthetic_max_range
          and err.GetResponseCode()
                == Aws::Http::HttpResponseCode::REQUESTED_RANGE_NOT_SATISFIABLE) {
        auto headed = head(key, options);
        if (headed.is_ok() and headed.unwrap().size == 0) {
          auto info = std::move(headed).unwrap();
          TRY(check_conditions(info));
          return ObjectData{.bytes = {}, .info = std::move(info)};
        }
        if (headed.is_err()
            and (headed.unwrap_err().kind == ErrorKind::cancelled
                 or headed.unwrap_err().kind == ErrorKind::timeout)) {
          auto head_err = std::move(headed).unwrap_err();
          head_err.op = Op::get;
          return Err{std::move(head_err)};
        }
      }
      if (state_->config.disambiguate_403_via_list
          and err.GetResponseCode() == Aws::Http::HttpResponseCode::FORBIDDEN) {
        auto const absent = absent_by_listing(*state_->client, bucket_,
                                              std::string{key}, options);
        TRY(check_call(options, Op::get, loc));
        if (absent) {
          return Err{Error{
            .kind = ErrorKind::not_found,
            .provider = Provider::s3,
            .op = Op::get,
            .location = std::move(loc),
            .http_status = 404,
            .code = "NoSuchKey",
            .request_id = {},
            .detail
            = detail::static_error_detail(Provider::s3, ErrorKind::not_found),
            .retryable = false,
            .maybe_applied = false,
          }};
        }
      }
      return Err{map_s3_error(err, Op::get, std::move(loc), options)};
    }
    TRY(check_call(options, Op::get, loc));
    auto result = outcome.GetResultWithOwnership();
    auto content_len = result.GetContentLength();
    if (get_options.max_bytes and content_len > 0
        and static_cast<uint64_t>(content_len) > *get_options.max_bytes) {
      return Err{detail::make_error(ErrorKind::limit_exceeded, Provider::s3,
                                    Op::get, std::move(loc),
                                    "object exceeds max_bytes limit")};
    }
    auto bytes = std::string{};
    if (bounded_sink) {
      bytes = std::move(bounded_sink->data);
    } else {
      TRY(bytes, read_stream_unbounded(result.GetBody(), options, loc));
    }
    auto const& cr_hdr = result.GetContentRange();
    auto total_size = Option<uint64_t>{None{}};
    if (not cr_hdr.empty()) {
      auto cr = detail::parse_content_range(cr_hdr);
      if (not cr) {
        return Err{detail::make_error(
          ErrorKind::corrupt, Provider::s3, Op::get, std::move(loc),
          "S3 response carried malformed Content-Range header")};
      }
      if (cr->start != start) {
        return Err{detail::make_error(
          ErrorKind::corrupt, Provider::s3, Op::get, std::move(loc),
          "S3 response Content-Range start did not match request")};
      }
      auto const last = cr->total - 1;
      if (cr->end != std::min(effective_end.value_or(last), last)) {
        return Err{detail::make_error(
          ErrorKind::corrupt, Provider::s3, Op::get, std::move(loc),
          "S3 response Content-Range end did not match request")};
      }
      auto expected_slice = cr->end - cr->start + 1;
      if (static_cast<uint64_t>(bytes.size()) != expected_slice) {
        return Err{detail::make_error(
          ErrorKind::corrupt, Provider::s3, Op::get, std::move(loc),
          "S3 response length did not match Content-Range")};
      }
      total_size = cr->total;
    } else if (get_options.range
               and (start > 0 or get_options.range->length.has_value())) {
      // Server ignored Range header (including offset 0 with finite length) and
      // returned an unranged 200 OK response without Content-Range.
      return Err{detail::make_error(
        ErrorKind::corrupt, Provider::s3, Op::get, std::move(loc),
        "S3 response omitted Content-Range for range request")};
    }
    auto info = ObjectInfo{
      .key = std::string{key},
      .size = total_size
                ? *total_size
                : (content_len >= 0 ? static_cast<uint64_t>(content_len)
                                    : static_cast<uint64_t>(bytes.size())),
      .tag = result.GetETag().empty()
               ? Option<Tag>{None{}}
               : Option<Tag>{Tag{std::string{result.GetETag()}}},
      .last_modified = to_time(result.GetLastModified()),
    };
    if (not result.GetContentType().empty()) {
      info.content_type = std::string{result.GetContentType()};
    }
    return ObjectData{.bytes = std::move(bytes), .info = std::move(info)};
  }

  auto open_read(std::string_view key, ReadOptions const& read_options,
                 CallOptions const& options) const
    -> Result<Box<ObjectReader>, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::open_read, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::open_read, std::move(loc),
                                    "object key must not be empty")};
    }
    auto headed = head(key, options);
    if (headed.is_err()) {
      auto err = std::move(headed).unwrap_err();
      err.op = Op::open_read;
      return Err{std::move(err)};
    }
    auto info = std::move(headed).unwrap();
    if (read_options.if_match
        and (not info.tag or *info.tag != *read_options.if_match)) {
      return Err{Error{
        .kind = ErrorKind::precondition_failed,
        .provider = Provider::s3,
        .op = Op::open_read,
        .location = std::move(loc),
        .http_status = 412,
        .code = "PreconditionFailed",
        .request_id = {},
        .detail = detail::static_error_detail(Provider::s3,
                                              ErrorKind::precondition_failed),
        .retryable = false,
        .maybe_applied = false,
      }};
    }
    if (read_options.offset > info.size) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::open_read, std::move(loc),
                                    "read offset exceeds object size")};
    }
    auto pinned = read_options.if_match ? read_options.if_match : info.tag;
    auto remaining = info.size - read_options.offset;
    if (remaining > default_read_chunk_size
        and (not pinned or pinned->value().empty())) {
      return Err{detail::make_error(
        ErrorKind::unsupported, Provider::s3, Op::open_read, std::move(loc),
        "multi-chunk S3 streaming read requires a non-empty ETag")};
    }
    return Box<ObjectReader>::from_non_null(std::make_unique<Reader>(
      state_, bucket_, std::string{key}, std::move(info), read_options.offset,
      std::move(pinned), read_options.retry.value_or(RetryPolicy::disabled()),
      std::move(loc)));
  }

  auto put(std::string_view key, std::span<std::byte const> bytes,
           PutOptions const& put_options, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::put, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::put, std::move(loc),
                                    "object key must not be empty")};
    }
    auto request = Aws::S3::Model::PutObjectRequest{};
    request.SetBucket(bucket_);
    request.SetKey(std::string{key});
    if (put_options.content_type) {
      request.SetContentType(*put_options.content_type);
    }
    if (is<IfAbsent>(put_options.condition)) {
      request.SetIfNoneMatch("*");
    } else if (auto const* expected = try_as<IfMatch>(put_options.condition)) {
      request.SetIfMatch(std::string{expected->tag.value()});
    }
    auto body = Aws::MakeShared<Aws::StringStream>("tenzir-storage-s3");
    body->write(reinterpret_cast<char const*>(bytes.data()),
                static_cast<std::streamsize>(bytes.size()));
    request.SetBody(body);
    request.SetContentLength(static_cast<long long>(bytes.size()));
    bind_request_control(request, options);
    auto outcome = state_->client->PutObject(request);
    if (not outcome.IsSuccess()) {
      return Err{map_s3_error(outcome.GetError(), Op::put, std::move(loc),
                              options, put_options.condition)};
    }
    TRY(check_call(options, Op::put, loc, true));
    return ObjectInfo{
      .key = std::string{key},
      .size = static_cast<uint64_t>(bytes.size()),
      .tag = Tag{std::string{outcome.GetResult().GetETag()}},
      .content_type = put_options.content_type,
    };
  }

  auto open_write(std::string_view key, WriteOptions const& write_options,
                  CallOptions const& options) const
    -> Result<Box<ObjectWriter>, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::open_write, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::open_write, std::move(loc),
                                    "object key must not be empty")};
    }
    return Box<ObjectWriter>::from_non_null(std::make_unique<Writer>(
      state_, bucket_, std::string{key}, write_options, std::move(loc)));
  }

  auto list(ListOptions const& list_options, CallOptions const& options) const
    -> Result<ListPage, Error> override {
    auto loc = describe(list_options.prefix);
    TRY(check_call(options, Op::list, loc));
    auto page = ListPage{};
    if (list_options.max_keys and *list_options.max_keys == 0) {
      return page;
    }
    auto request = Aws::S3::Model::ListObjectsV2Request{};
    request.SetBucket(bucket_);
    if (not list_options.prefix.empty()) {
      request.SetPrefix(list_options.prefix);
    }
    if (list_options.delimiter and not list_options.delimiter->empty()) {
      request.SetDelimiter(*list_options.delimiter);
    }
    if (list_options.max_keys) {
      request.SetMaxKeys(
        static_cast<int>(std::min<uint32_t>(*list_options.max_keys, 1000u)));
    }
    if (list_options.page_token and not list_options.page_token->empty()) {
      request.SetContinuationToken(*list_options.page_token);
    }
    bind_request_control(request, options);
    auto outcome = state_->client->ListObjectsV2(request);
    if (not outcome.IsSuccess()) {
      return Err{
        map_s3_error(outcome.GetError(), Op::list, std::move(loc), options)};
    }
    TRY(check_call(options, Op::list, loc));
    auto const& result = outcome.GetResult();
    page.objects.reserve(result.GetContents().size());
    for (auto const& obj : result.GetContents()) {
      auto size = obj.GetSize() >= 0 ? static_cast<uint64_t>(obj.GetSize())
                                     : uint64_t{0};
      if (detail::is_directory_marker(obj.GetKey(), size)) {
        continue;
      }
      page.objects.push_back(ObjectInfo{
        .key = std::string{obj.GetKey()},
        .size = size,
        .tag = obj.GetETag().empty()
                 ? Option<Tag>{None{}}
                 : Option<Tag>{Tag{std::string{obj.GetETag()}}},
        .last_modified = to_time(obj.GetLastModified()),
      });
    }
    page.common_prefixes.reserve(result.GetCommonPrefixes().size());
    for (auto const& prefix : result.GetCommonPrefixes()) {
      page.common_prefixes.emplace_back(prefix.GetPrefix());
    }
    if (result.GetIsTruncated()) {
      if (result.GetNextContinuationToken().empty()) {
        return Err{detail::make_error(
          ErrorKind::backend, Provider::s3, Op::list, std::move(loc),
          "S3 listing was truncated without a continuation token")};
      }
      page.next_page_token = std::string{result.GetNextContinuationToken()};
    }
    return page;
  }

  auto remove(std::string_view key, CallOptions const& options) const
    -> Result<void, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::remove, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                    Op::remove, std::move(loc),
                                    "object key must not be empty")};
    }
    auto request = Aws::S3::Model::DeleteObjectRequest{};
    request.SetBucket(bucket_);
    request.SetKey(std::string{key});
    bind_request_control(request, options);
    auto outcome = state_->client->DeleteObject(request);
    if (not outcome.IsSuccess()) {
      auto const& err = outcome.GetError();
      if (err.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY
          or err.GetExceptionName() == "NoSuchKey") {
        TRY(check_call(options, Op::remove, loc, true));
        return {};
      }
      return Err{map_s3_error(err, Op::remove, std::move(loc), options)};
    }
    TRY(check_call(options, Op::remove, loc, true));
    return {};
  }

  auto remove_many(std::span<std::string const> keys,
                   CallOptions const& options) const
    -> Result<void, Error> override {
    TRY(check_call(options, Op::remove_many, describe(""), false));
    for (auto const& key : keys) {
      if (key.empty()) {
        return Err{detail::make_error(ErrorKind::invalid_argument, Provider::s3,
                                      Op::remove_many, describe(""),
                                      "object key must not be empty")};
      }
    }
    constexpr auto max_batch = size_t{1000};
    for (size_t offset = 0; offset < keys.size(); offset += max_batch) {
      auto const had_prior = offset > 0;
      TRY(check_call(options, Op::remove_many, describe(""), had_prior));
      auto end = std::min(keys.size(), offset + max_batch);
      auto ids = Aws::Vector<Aws::S3::Model::ObjectIdentifier>{};
      ids.reserve(end - offset);
      for (size_t i = offset; i < end; ++i) {
        auto id = Aws::S3::Model::ObjectIdentifier{};
        id.SetKey(keys[i]);
        ids.push_back(std::move(id));
      }
      auto del = Aws::S3::Model::Delete{};
      del.SetObjects(std::move(ids));
      del.SetQuiet(true);
      auto request = Aws::S3::Model::DeleteObjectsRequest{};
      request.SetBucket(bucket_);
      request.SetDelete(std::move(del));
      bind_request_control(request, options);
      auto outcome = state_->client->DeleteObjects(request);
      if (not outcome.IsSuccess()) {
        auto err = map_s3_error(outcome.GetError(), Op::remove_many,
                                describe(""), options);
        if (had_prior) {
          err.maybe_applied = true;
        }
        return Err{std::move(err)};
      }
      for (auto const& item_err : outcome.GetResult().GetErrors()) {
        if (item_err.GetCode() == "NoSuchKey") {
          continue;
        }
        auto code
          = detail::normalize_provider_code(Provider::s3, item_err.GetCode());
        // Per-key DeleteObjects errors arrive inside an HTTP 200 XML body; pass
        // status 0 so classification uses the provider error code rather than a
        // fabricated HTTP 400 (which would mask
        // InternalError/ServiceUnavailable).
        auto kind = detail::classify_s3_error(0, code, Op::remove_many);
        return Err{Error{
          .kind = kind,
          .provider = Provider::s3,
          .op = Op::remove_many,
          .location = describe(item_err.GetKey()),
          .http_status = None{},
          .code = std::move(code),
          .request_id = {},
          .detail = detail::static_error_detail(Provider::s3, kind),
          .retryable = is_default_retryable(kind),
          .maybe_applied = true,
        }};
      }
      TRY(check_call(options, Op::remove_many, describe(""), true));
    }
    return {};
  }

  auto copy(std::string_view src_key, std::string_view dst_key,
            CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    return state_->copy_object(bucket_, src_key, bucket_, dst_key, Op::copy,
                               options);
  }

private:
  Arc<S3Client::State const> state_;
  std::string bucket_;
};

auto S3Client::State::make_bucket(Arc<State const> state, std::string name)
  -> Arc<ObjectStore const> {
  return Arc<ObjectStore const>{BucketStore{std::move(state), std::move(name)}};
}

namespace detail {

auto classify_s3_error(int http_status, std::string_view error_code, Op op,
                       Option<PutCondition> condition) -> ErrorKind {
  if (error_code == "NoSuchBucket") {
    return ErrorKind::bucket_not_found;
  }
  if (error_code == "SlowDown" or error_code == "Throttling"
      or error_code == "ThrottlingException"
      or error_code == "RequestLimitExceeded" or http_status == 429) {
    return ErrorKind::rate_limited;
  }
  if (error_code == "RequestTimeout" or http_status == 408) {
    return ErrorKind::timeout;
  }
  if (error_code == "InvalidAccessKeyId"
      or error_code == "SignatureDoesNotMatch" or error_code == "ExpiredToken"
      or error_code == "InvalidToken" or http_status == 401) {
    return ErrorKind::unauthenticated;
  }
  if (error_code == "AccessDenied" or http_status == 403) {
    return ErrorKind::forbidden;
  }
  // HTTP 409 ConditionalRequestConflict indicates an in-flight concurrent
  // mutation (which may be a competing delete leaving no object), NOT proof
  // that the key already exists.
  if (error_code == "ConditionalRequestConflict" or http_status == 409) {
    return ErrorKind::unavailable;
  }
  if (http_status == 412 or error_code == "PreconditionFailed") {
    if (condition and is<IfAbsent>(*condition)) {
      return ErrorKind::already_exists;
    }
    return ErrorKind::precondition_failed;
  }
  if (error_code == "NoSuchKey") {
    if (condition and is<IfMatch>(*condition)) {
      return ErrorKind::precondition_failed;
    }
    return ErrorKind::not_found;
  }
  if (http_status == 404) {
    // HEAD responses carry no XML error body, so HTTP 404 on HeadObject is
    // the only signal for a missing key. For all other ops (including If-Match
    // PUTs), require affirmative NoSuchKey rather than treating gateway 404s as
    // precondition mismatch or missing object.
    if (op == Op::head) {
      return ErrorKind::not_found;
    }
    return ErrorKind::backend;
  }
  if (http_status == 501 or error_code == "NotImplemented") {
    return ErrorKind::unsupported;
  }
  if (http_status == 500 or http_status == 502 or http_status == 503
      or http_status == 504 or error_code == "ServiceUnavailable"
      or error_code == "InternalError") {
    return ErrorKind::unavailable;
  }
  if (http_status == 416 or error_code == "InvalidRange" or http_status == 400
      or error_code == "InvalidArgument" or error_code == "InvalidBucketName"
      or error_code == "KeyTooLongError") {
    return ErrorKind::invalid_argument;
  }
  return ErrorKind::backend;
}

auto s3_connect_target(S3Config const& config, std::string const& bucket)
  -> std::pair<std::string, std::string> {
  ensure_aws_sdk();
  auto sdk_config = Aws::S3::S3ClientConfiguration{};
  auto fallback = configure_endpoint(sdk_config, config);
  auto provider = Aws::S3::Endpoint::S3EndpointProvider{};
  provider.InitBuiltInParameters(sdk_config);
  auto parameters = Aws::Endpoint::EndpointParameters{};
  parameters.emplace_back(
    "Bucket", bucket,
    Aws::Endpoint::EndpointParameter::ParameterOrigin::OPERATION_CONTEXT);
  auto outcome = provider.ResolveEndpoint(parameters);
  if (not outcome.IsSuccess()) {
    return fallback;
  }
  auto const& uri = outcome.GetResult().GetURI();
  return {
    std::string{Aws::Http::SchemeMapper::ToString(uri.GetScheme())},
    std::string{uri.GetAuthority()},
  };
}

auto s3_commit_uses_single_put(bool has_upload_id, uint64_t buffered_bytes)
  -> bool {
  return not has_upload_id and buffered_bytes <= max_single_put_size;
}

} // namespace detail

auto S3Client::make(S3Config config) -> Result<Arc<S3Client const>, Error> {
  try {
    ensure_aws_sdk();
    auto sdk_config = Aws::S3::S3ClientConfiguration{};
    auto [target_scheme, target_host] = configure_endpoint(sdk_config, config);
    if (config.connect_timeout > std::chrono::milliseconds::zero()) {
      sdk_config.connectTimeoutMs
        = tenzir::detail::narrow<long>(config.connect_timeout.count());
    }
    // Always enforce a finite httpRequestTimeoutMs (CURLOPT_TIMEOUT_MS) so a
    // silent peer can never hang a blocking worker indefinitely, while keeping
    // requestTimeoutMs (CURLOPT_LOW_SPEED_TIME stall heuristic) disabled.
    sdk_config.requestTimeoutMs = 0;
    auto effective_timeout
      = config.request_timeout > std::chrono::milliseconds::zero()
          ? config.request_timeout
          : std::chrono::duration_cast<std::chrono::milliseconds>(
              default_http_request_timeout);
    sdk_config.httpRequestTimeoutMs
      = tenzir::detail::narrow<long>(effective_timeout.count());
    sdk_config.retryStrategy
      = std::make_shared<Aws::Client::DefaultRetryStrategy>(0);
    if (config.checksum_when_required.value_or(config.endpoint.has_value())) {
      sdk_config.checksumConfig.requestChecksumCalculation
        = Aws::Client::RequestChecksumCalculation::WHEN_REQUIRED;
      sdk_config.checksumConfig.responseChecksumValidation
        = Aws::Client::ResponseChecksumValidation::WHEN_REQUIRED;
    }
    if (config.proxy) {
      sdk_config.allowSystemProxy = false;
      sdk_config.proxyScheme = config.proxy->scheme == "https"
                                 ? Aws::Http::Scheme::HTTPS
                                 : Aws::Http::Scheme::HTTP;
      sdk_config.proxyHost = config.proxy->host;
      sdk_config.proxyPort = config.proxy->port;
      if (config.proxy->username) {
        sdk_config.proxyUserName = *config.proxy->username;
      }
      if (config.proxy->password) {
        sdk_config.proxyPassword = *config.proxy->password;
      }
      if (config.proxy->no_proxy) {
        sdk_config.nonProxyHosts = split_no_proxy(*config.proxy->no_proxy);
      }
    } else if (config.use_process_proxy) {
      if (auto resolved = proxy_for_target(target_scheme, target_host)) {
        sdk_config.allowSystemProxy = false;
        sdk_config.proxyScheme = resolved->scheme == "https"
                                   ? Aws::Http::Scheme::HTTPS
                                   : Aws::Http::Scheme::HTTP;
        sdk_config.proxyHost = resolved->host;
        sdk_config.proxyPort = resolved->port;
        if (resolved->username) {
          sdk_config.proxyUserName = *resolved->username;
        }
        if (resolved->password) {
          sdk_config.proxyPassword = *resolved->password;
        }
        sdk_config.nonProxyHosts
          = split_no_proxy(effective_no_proxy_for_target(target_host));
      } else if (bypass_proxy(target_host)) {
        sdk_config.allowSystemProxy = false;
      }
    } else {
      sdk_config.allowSystemProxy = false;
    }
    sdk_config.verifySSL = config.tls.verify_peer;
    if (config.tls.ca_file and not config.tls.ca_file->empty()) {
      sdk_config.caFile = *config.tls.ca_file;
    }
    if (config.tls.ca_path and not config.tls.ca_path->empty()) {
      sdk_config.caPath = *config.tls.ca_path;
    }
    auto creds = match(
      config.credentials,
      [](S3DefaultCredentials const&)
        -> Result<std::shared_ptr<Aws::Auth::AWSCredentialsProvider>, Error> {
        return make_default_credentials();
      },
      [](S3AnonymousCredentials const&)
        -> Result<std::shared_ptr<Aws::Auth::AWSCredentialsProvider>, Error> {
        return std::make_shared<Aws::Auth::AnonymousAWSCredentialsProvider>();
      },
      [](S3StaticCredentials const& sc)
        -> Result<std::shared_ptr<Aws::Auth::AWSCredentialsProvider>, Error> {
        if (sc.access_key_id.empty() or sc.secret_access_key.empty()) {
          return Err{detail::make_error(ErrorKind::invalid_argument,
                                        Provider::s3, Op::open, {},
                                        "static S3 credentials require "
                                        "non-empty access key and secret key")};
        }
        return std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(
          Aws::String{sc.access_key_id}, Aws::String{sc.secret_access_key},
          Aws::String{sc.session_token.value_or("")});
      },
      [](S3ProviderCredentials const& pc)
        -> Result<std::shared_ptr<Aws::Auth::AWSCredentialsProvider>, Error> {
        if (not pc.provider) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::s3, Op::open, {},
            "S3 credentials provider must not be null")};
        }
        return pc.provider;
      });
    TRY(auto provider, std::move(creds));
    auto client = std::make_shared<Aws::S3::S3Client>(
      provider,
      Aws::MakeShared<Aws::S3::Endpoint::S3EndpointProvider>("tenzir-storage-"
                                                             "s3"),
      sdk_config);
    auto state = Arc<State const>{
      std::in_place,
      State{
        .config = std::move(config),
        .credentials = std::move(provider),
        .client = std::move(client),
      },
    };
    return Arc<S3Client const>::from_non_null(
      std::shared_ptr<S3Client const>{new S3Client{std::move(state)}});
  } catch (std::exception const&) {
    return Err{detail::make_error(
      ErrorKind::backend, Provider::s3, Op::open, {},
      detail::transport_detail("failed to initialize S3 client"))};
  }
}

S3Client::S3Client(Arc<State const> state) : state_{std::move(state)} {
}

S3Client::~S3Client() = default;

auto S3Client::provider() const -> Provider {
  return Provider::s3;
}

auto S3Client::bucket(std::string name) const -> Arc<ObjectStore const> {
  return State::make_bucket(state_, std::move(name));
}

auto S3Client::copy(std::string_view src_bucket, std::string_view src_key,
                    std::string_view dst_bucket, std::string_view dst_key,
                    CallOptions const& options) const
  -> Result<ObjectInfo, Error> {
  return state_->copy_object(src_bucket, src_key, dst_bucket, dst_key, Op::copy,
                             options);
}

} // namespace tenzir::storage
