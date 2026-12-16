//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/gcs.hpp"

#include "tenzir/config.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/storage/detail/classify.hpp"
#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/detail/retry.hpp"
#include "tenzir/try.hpp"

#include <fmt/format.h>

// Google Cloud C++ uses variant helpers deprecated by recent Abseil releases.
TENZIR_DIAGNOSTIC_PUSH
TENZIR_DIAGNOSTIC_IGNORE_DEPRECATED
#include <google/cloud/credentials.h>
#include <google/cloud/options.h>
#include <google/cloud/status.h>
#include <google/cloud/storage/auto_finalize.h>
#include <google/cloud/storage/client.h>
#include <google/cloud/storage/download_options.h>
#include <google/cloud/storage/internal/object_requests.h>
#include <google/cloud/storage/oauth2/credentials.h>
#include <google/cloud/storage/options.h>
#include <google/cloud/storage/well_known_headers.h>
#include <google/cloud/storage/well_known_parameters.h>
TENZIR_DIAGNOSTIC_POP

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tenzir::storage {

using namespace si_literals;

namespace gcs = google::cloud::storage;

namespace {

constexpr auto cleanup_timeout = std::chrono::seconds{5};
constexpr auto max_int64_u64
  = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());

auto to_time(std::chrono::system_clock::time_point value) -> time {
  return std::chrono::time_point_cast<duration>(value);
}

class CallbackOauth2Credentials final : public gcs::oauth2::Credentials {
public:
  explicit CallbackOauth2Credentials(
    std::function<Result<GcsAccessToken, std::string>()> fetch_token)
    : fetch_token_{std::move(fetch_token)} {
  }

  auto AuthorizationHeader() -> google::cloud::StatusOr<std::string> override {
    auto token = fetch_token_();
    if (token.is_err()) {
      return google::cloud::Status{
        google::cloud::StatusCode::kUnauthenticated,
        std::move(token).unwrap_err(),
      };
    }
    auto value = std::move(token).unwrap();
    if (value.token.empty()) {
      return google::cloud::Status{
        google::cloud::StatusCode::kUnauthenticated,
        "GCS token provider returned an empty access token",
      };
    }
    return fmt::format("Authorization: Bearer {}", value.token);
  }

private:
  std::function<Result<GcsAccessToken, std::string>()> fetch_token_;
};

auto generation_tag(int64_t generation) -> Tag {
  return Tag{fmt::format("{}", generation)};
}

auto parse_generation(Tag const& tag, Op op, std::string const& location)
  -> Result<int64_t, Error> {
  auto value = int64_t{0};
  auto text = tag.value();
  auto [end, ec]
    = std::from_chars(text.data(), text.data() + text.size(), value);
  // Generation zero is the IfAbsent sentinel, never an object version.
  if (value <= 0 or ec != std::errc{} or end != text.data() + text.size()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                  op, location,
                                  "tag is not a valid GCS generation number")};
  }
  return value;
}

auto info_from_metadata(gcs::ObjectMetadata const& meta) -> ObjectInfo {
  auto info = ObjectInfo{
    .key = meta.name(),
    .size = meta.size(),
    .tag = meta.generation() > 0
             ? Option<Tag>{generation_tag(meta.generation())}
             : None{},
    .last_modified = to_time(meta.updated()),
  };
  if (not meta.content_type().empty()) {
    info.content_type = meta.content_type();
  }
  return info;
}

auto check_call(CallOptions const& options, Op op, std::string const& location,
                bool maybe_applied = false) -> Result<void, Error> {
  if (is_cancelled(options)) {
    return Err{
      detail::make_cancelled_error(Provider::gcs, op, location, maybe_applied)};
  }
  if (is_expired(options)) {
    return Err{
      detail::make_timeout_error(Provider::gcs, op, location, maybe_applied)};
  }
  return {};
}

// Note: google-cloud-cpp's synchronous REST storage::Client exposes only
// stall timeouts (no libcurl progress/cancel hook). We bind bounded stall
// timeouts here, check cancellation/deadlines between multi-step operations,
// and recheck check_call() after every SDK call so direct synchronous calls
// never report success after cancellation or deadline expiry.
auto per_call_options(GcsConfig const& config, CallOptions const& options)
  -> google::cloud::Options {
  auto opts = google::cloud::Options{};
  opts.set<gcs::RetryPolicyOption>(
    gcs::LimitedErrorCountRetryPolicy(0).clone());
  if (auto remaining = remaining_time(options)) {
    auto secs = std::max(std::chrono::seconds{1},
                         std::chrono::ceil<std::chrono::seconds>(*remaining));
    opts.set<gcs::TransferStallTimeoutOption>(secs);
    opts.set<gcs::DownloadStallTimeoutOption>(secs);
  } else if (config.default_stall_timeout > std::chrono::seconds::zero()) {
    opts.set<gcs::TransferStallTimeoutOption>(config.default_stall_timeout);
    opts.set<gcs::DownloadStallTimeoutOption>(config.default_stall_timeout);
  }
  return opts;
}

auto map_gcs_status(google::cloud::Status const& status, Op op,
                    std::string location, CallOptions const& options,
                    Option<PutCondition> condition = None{}) -> Error {
  auto const mutating = is_mutating(op);
  if (is_cancelled(options)) {
    return detail::make_cancelled_error(Provider::gcs, op, std::move(location),
                                        mutating);
  }
  auto code_int = static_cast<int>(status.code());
  auto kind = detail::classify_gcs_status(code_int, op, condition);
  if (is_expired(options)
      and (kind == ErrorKind::timeout or kind == ErrorKind::transport
           or kind == ErrorKind::unavailable)) {
    return detail::make_timeout_error(Provider::gcs, op, std::move(location),
                                      mutating);
  }
  auto maybe = mutating
               and (kind == ErrorKind::timeout or kind == ErrorKind::transport
                    or kind == ErrorKind::unavailable);
  return Error{
    .kind = kind,
    .provider = Provider::gcs,
    .op = op,
    .location = std::move(location),
    .http_status = None{},
    .code = detail::normalize_provider_code(
      Provider::gcs, google::cloud::StatusCodeToString(status.code())),
    .request_id = {},
    .detail = detail::static_error_detail(Provider::gcs, kind),
    .retryable = is_default_retryable(kind),
    .maybe_applied = maybe,
  };
}

/// Checks whether `bucket` exists after a `kNotFound` object response so a
/// missing bucket surfaces as `bucket_not_found` instead of `not_found`.
auto check_bucket(gcs::Client& client, std::string const& bucket, Op op,
                  std::string const& location,
                  google::cloud::Options const& call_opts,
                  CallOptions const& options) -> Result<void, Error> {
  TRY(check_call(options, op, location));
  auto meta = client.GetBucketMetadata(bucket, call_opts);
  if (not meta) {
    if (meta.status().code() == google::cloud::StatusCode::kNotFound) {
      TRY(check_call(options, op, location));
      return Err{Error{
        .kind = ErrorKind::bucket_not_found,
        .provider = Provider::gcs,
        .op = op,
        .location = detail::make_location(Provider::gcs, bucket),
        .http_status = None{},
        .code = "NOT_FOUND",
        .request_id = {},
        .detail = detail::static_error_detail(Provider::gcs,
                                              ErrorKind::bucket_not_found),
        .retryable = false,
        .maybe_applied = false,
      }};
    }
    return Err{map_gcs_status(meta.status(), op, location, options)};
  }
  TRY(check_call(options, op, location));
  return {};
}

} // namespace

struct GcsClient::State {
  GcsConfig config;
  /// `gcs::Client` is cheaply copyable and shares one underlying connection
  /// pool across all concurrent operations and bucket views.
  gcs::Client client;

  auto copy_object(std::string_view src_bucket, std::string_view src_key,
                   std::string_view dst_bucket, std::string_view dst_key,
                   CallOptions const& options) const
    -> Result<ObjectInfo, Error> {
    auto loc = detail::make_location(Provider::gcs, dst_bucket, dst_key);
    TRY(check_call(options, Op::copy, loc));
    if (src_bucket.empty() or src_key.empty() or dst_bucket.empty()
        or dst_key.empty()) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::gcs, Op::copy, std::move(loc),
        "source and destination bucket and key must not be empty")};
    }
    auto c = client;
    auto call_opts = per_call_options(config, options);
    // Use stepped RewriteObject rather than RewriteObjectBlocking so we can
    // check cancellation/deadlines between rewrite iterations as well as after.
    auto rewriter
      = c.RewriteObject(std::string{src_bucket}, std::string{src_key},
                        std::string{dst_bucket}, std::string{dst_key},
                        call_opts);
    auto progress = rewriter.Iterate();
    while (progress and not progress->done) {
      TRY(check_call(options, Op::copy, loc, true));
      progress = rewriter.Iterate();
    }
    if (not progress) {
      auto err
        = map_gcs_status(progress.status(), Op::copy, std::move(loc), options);
      err.maybe_applied = true;
      return Err{std::move(err)};
    }
    TRY(check_call(options, Op::copy, loc, true));
    auto meta = rewriter.Result();
    if (not meta) {
      auto err
        = map_gcs_status(meta.status(), Op::copy, std::move(loc), options);
      err.maybe_applied = true;
      return Err{std::move(err)};
    }
    TRY(check_call(options, Op::copy, loc, true));
    return info_from_metadata(*meta);
  }

  class Reader;
  class Writer;
  class BucketStore;

  static auto make_bucket(Arc<State const> state, std::string name)
    -> Arc<ObjectStore const>;
};

/// Streaming GCS reader that tracks exact byte offset and pins the object's
/// generation so transient mid-stream errors retry via `ReadFromOffset` without
/// duplicating, skipping, or mixing object generations.
class GcsClient::State::Reader final : public ObjectReader {
public:
  Reader(Arc<GcsClient::State const> state, std::string bucket, std::string key,
         int64_t generation, uint64_t next_offset, uint64_t expected_end,
         RetryPolicy retry, gcs::ObjectReadStream stream, ObjectInfo info,
         std::string location)
    : state_{std::move(state)},
      bucket_{std::move(bucket)},
      key_{std::move(key)},
      generation_{generation},
      next_offset_{next_offset},
      expected_end_{expected_end},
      retry_{retry},
      stream_{std::move(stream)},
      info_{std::move(info)},
      location_{std::move(location)},
      eof_{not stream_.IsOpen() and next_offset_ >= expected_end_} {
  }

  ~Reader() override {
    try {
      if (stream_.IsOpen()) {
        stream_.Close();
      }
    } catch (...) {
      // Best-effort cleanup in destructor.
    }
  }

  auto provider() const -> Provider override {
    return Provider::gcs;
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
        if (need_reopen_) {
          if (next_offset_
              > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return Err{detail::make_error(
              ErrorKind::invalid_argument, Provider::gcs, Op::read, location_,
              "read offset exceeds signed 64-bit bounds")};
          }
          auto client = state_->client;
          auto call_opts = per_call_options(state_->config, opts);
          if (next_offset_ > 0) {
            stream_ = client.ReadObject(
              bucket_, key_, gcs::Generation(generation_),
              gcs::AcceptEncodingGzip(),
              gcs::ReadFromOffset(static_cast<int64_t>(next_offset_)),
              call_opts);
          } else {
            stream_
              = client.ReadObject(bucket_, key_, gcs::Generation(generation_),
                                  gcs::AcceptEncodingGzip(), call_opts);
          }
          if (not stream_.status().ok()) {
            auto err
              = map_gcs_status(stream_.status(), Op::read, location_, opts);
            if (stream_.IsOpen()) {
              stream_.Close();
            }
            return Err{std::move(err)};
          }
          if (is_cancelled(opts) or is_expired(opts)) {
            if (stream_.IsOpen()) {
              stream_.Close();
            }
            TRY(check_call(opts, Op::read, location_));
          }
          need_reopen_ = false;
          check_headers_ = true;
        }
        stream_.read(reinterpret_cast<char*>(buffer.data()),
                     static_cast<std::streamsize>(buffer.size()));
        auto count = static_cast<size_t>(stream_.gcount());
        if (is_cancelled(opts) or is_expired(opts)) {
          // Do not advance next_offset_ or return success after cancellation or
          // deadline expiry; reopen cleanly if the reader is used again.
          if (stream_.IsOpen()) {
            stream_.Close();
          }
          need_reopen_ = true;
          TRY(check_call(opts, Op::read, location_));
        }
        if (count > 0) {
          if (check_headers_) {
            // Headers are only available once the SDK starts the transfer.
            auto const& headers = stream_.headers();
            auto it = headers.find("content-range");
            auto range = it == headers.end()
                           ? Option<detail::ParsedContentRange>{None{}}
                           : detail::parse_content_range(it->second);
            if ((it != headers.end() or next_offset_ != 0
                 or expected_end_ != info_.size)
                and (not range or range->start != next_offset_
                     or range->end + 1 != expected_end_
                     or range->total != info_.size)) {
              return Err{detail::make_error(
                ErrorKind::corrupt, Provider::gcs, Op::read, location_,
                "GCS response returned a mismatched byte range")};
            }
            check_headers_ = false;
          }
          if (count > expected_end_ - next_offset_) {
            return Err{detail::make_error(
              ErrorKind::corrupt, Provider::gcs, Op::read, location_,
              "GCS response exceeded the requested range")};
          }
          next_offset_ += count;
          return count;
        }
        auto const stream_failed
          = stream_.bad() or (stream_.fail() and not stream_.eof());
        if (stream_.IsOpen()) {
          stream_.Close();
        }
        if (not stream_.status().ok()) {
          auto err
            = map_gcs_status(stream_.status(), Op::read, location_, opts);
          need_reopen_ = true;
          return Err{std::move(err)};
        }
        if (next_offset_ < expected_end_) {
          need_reopen_ = true;
          return Err{detail::make_error(
            ErrorKind::transport, Provider::gcs, Op::read, location_,
            detail::transport_detail("GCS response stream ended prematurely"))};
        }
        if (stream_failed) {
          need_reopen_ = true;
          return Err{detail::make_error(
            ErrorKind::transport, Provider::gcs, Op::read, location_,
            detail::transport_detail("GCS response stream read failed"))};
        }
        eof_ = true;
        return size_t{0};
      });
  }

  auto info() const -> ObjectInfo const& override {
    return info_;
  }

private:
  Arc<GcsClient::State const> state_;
  std::string bucket_;
  std::string key_;
  int64_t generation_ = 0;
  uint64_t next_offset_ = 0;
  uint64_t expected_end_ = 0;
  RetryPolicy retry_ = RetryPolicy::disabled();
  gcs::ObjectReadStream stream_;
  ObjectInfo info_;
  std::string location_;
  bool need_reopen_ = false;
  bool check_headers_ = true;
  bool eof_ = false;
};

class GcsClient::State::Writer final : public ObjectWriter {
public:
  static constexpr auto upload_quantum = uint64_t{256_Ki};

  Writer(Arc<GcsClient::State const> state, std::string bucket, std::string key,
         WriteOptions write_options, std::string location)
    : state_{std::move(state)},
      bucket_{std::move(bucket)},
      key_{std::move(key)},
      write_options_{std::move(write_options)},
      retry_{write_options_.retry.value_or(RetryPolicy::disabled())},
      location_{std::move(location)},
      part_size_{std::max<uint64_t>(write_options_.part_size, 1)},
      flush_threshold_{std::max<uint64_t>(
        upload_quantum, ((part_size_ + upload_quantum - 1) / upload_quantum)
                          * upload_quantum)} {
  }

  ~Writer() override {
    // Destructor MUST suspend and delete uncommitted resumable sessions with an
    // independent bounded timeout; dropping a GCS stream without Suspend()
    // would finalize/commit it.
    if (not committed_ and not aborted_) {
      try {
        suspend_stream();
        if (not session_id_.empty()) {
          auto opts = CallOptions{.deadline = deadline_after(cleanup_timeout)};
          std::ignore = delete_session(opts);
        }
      } catch (...) {
        // Best-effort cleanup in destructor.
      }
    }
  }

  auto provider() const -> Provider override {
    return Provider::gcs;
  }

  auto write(std::span<std::byte const> bytes, CallOptions const& options)
    -> Result<void, Error> override {
    if (closed_ or failed_) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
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
    if (session_id_.empty()) {
      if (buffer_.size() <= part_size_) {
        return {};
      }
      auto opened = open_resumable_stream(options);
      if (opened.is_err()) {
        failed_ = true;
        return opened;
      }
    }
    if (buffer_.size() >= flush_threshold_) {
      auto flushed = flush_quanta(options);
      if (flushed.is_err()) {
        failed_ = true;
        return flushed;
      }
    }
    return {};
  }

  auto commit(CallOptions const& options)
    -> Result<ObjectInfo, Error> override {
    if (closed_ or failed_) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                    Op::commit, location_,
                                    "writer is closed or failed")};
    }
    TRY(check_call(options, Op::commit, location_));
    closed_ = true;
    auto client = state_->client;
    auto const allow = allows_retry(write_options_.condition);
    if (session_id_.empty()) {
      auto metadata = gcs::ObjectMetadata{};
      if (write_options_.content_type) {
        metadata.set_content_type(*write_options_.content_type);
      }
      auto res = detail::retry_sync(
        retry_, options, allow,
        [&](CallOptions const& opts) -> Result<ObjectInfo, Error> {
          TRY(check_call(opts, Op::commit, location_));
          auto call_opts = per_call_options(state_->config, opts);
          auto payload = absl::string_view{buffer_.data(), buffer_.size()};
          auto insert = [&]() -> google::cloud::StatusOr<gcs::ObjectMetadata> {
            if (is<IfAbsent>(write_options_.condition)) {
              if (write_options_.content_type) {
                return client.InsertObject(bucket_, key_, payload,
                                           gcs::IfGenerationMatch(0),
                                           gcs::WithObjectMetadata(metadata),
                                           call_opts);
              }
              return client.InsertObject(bucket_, key_, payload,
                                         gcs::IfGenerationMatch(0), call_opts);
            }
            if (auto const* expected
                = try_as<IfMatch>(write_options_.condition)) {
              auto gen = parse_generation(expected->tag, Op::commit, location_);
              if (gen.is_err()) {
                return google::cloud::Status{
                  google::cloud::StatusCode::kInvalidArgument,
                  "tag is not a valid GCS generation number"};
              }
              if (write_options_.content_type) {
                return client.InsertObject(bucket_, key_, payload,
                                           gcs::IfGenerationMatch(gen.unwrap()),
                                           gcs::WithObjectMetadata(metadata),
                                           call_opts);
              }
              return client.InsertObject(bucket_, key_, payload,
                                         gcs::IfGenerationMatch(gen.unwrap()),
                                         call_opts);
            }
            if (write_options_.content_type) {
              return client.InsertObject(bucket_, key_, payload,
                                         gcs::WithObjectMetadata(metadata),
                                         call_opts);
            }
            return client.InsertObject(bucket_, key_, payload, call_opts);
          }();
          if (not insert) {
            return Err{map_gcs_status(insert.status(), Op::put, location_, opts,
                                      write_options_.condition)};
          }
          TRY(check_call(opts, Op::commit, location_, true));
          return info_from_metadata(*insert);
        });
      buffer_.clear();
      if (res.is_ok()) {
        committed_ = true;
      }
      return res;
    }
    // Resumable commit: honor WriteOptions::retry for unconditional commits by
    // restoring the resumable upload session and re-sending any unconfirmed
    // tail bytes before finalizing via Close().
    auto res = detail::retry_sync(
      retry_, options, allow,
      [&](CallOptions const& opts) -> Result<ObjectInfo, Error> {
        TRY(check_call(opts, Op::commit, location_));
        if (not stream_) {
          TRY(auto maybe_done, restore_resumable_stream(Op::commit, opts));
          if (maybe_done) {
            session_id_.clear();
            buffer_.clear();
            committed_ = true;
            return std::move(*maybe_done);
          }
        }
        if (streamed_len_ < buffer_.size()) {
          auto const tail_len = buffer_.size() - streamed_len_;
          stream_->write(buffer_.data() + streamed_len_,
                         static_cast<std::streamsize>(tail_len));
          if (stream_->bad() or not stream_->last_status().ok()) {
            auto status = stream_->last_status();
            if (status.ok()) {
              status = google::cloud::Status{
                google::cloud::StatusCode::kUnknown, "write stream failed"};
            }
            suspend_stream();
            return Err{map_gcs_status(status, Op::commit, location_, opts,
                                      write_options_.condition)};
          }
          if (auto checked = check_call(opts, Op::commit, location_, true);
              checked.is_err()) {
            suspend_stream();
            return Err{std::move(checked).unwrap_err()};
          }
          streamed_len_ = buffer_.size();
        }
        stream_->Close();
        auto meta = stream_->metadata();
        stream_.reset();
        streamed_len_ = 0;
        if (not meta) {
          // Retain session_id_ and buffer_ on failed Close() so either retry
          // can restore and finalize, or abort()/destructor can delete it.
          return Err{map_gcs_status(meta.status(), Op::commit, location_, opts,
                                    write_options_.condition)};
        }
        session_id_.clear();
        buffer_.clear();
        committed_ = true;
        TRY(check_call(opts, Op::commit, location_, true));
        return info_from_metadata(*meta);
      });
    return res;
  }

  auto abort(CallOptions const& options) -> Result<void, Error> override {
    closed_ = true;
    buffer_.clear();
    if (committed_ or aborted_) {
      return {};
    }
    suspend_stream();
    if (session_id_.empty()) {
      aborted_ = true;
      return {};
    }
    return delete_session(options);
  }

private:
  auto suspend_stream() -> void {
    if (stream_) {
      if (session_id_.empty()) {
        session_id_ = stream_->resumable_session_id();
      }
      std::move(*stream_).Suspend();
      stream_.reset();
    }
    streamed_len_ = 0;
  }

  auto delete_session(CallOptions const& options) -> Result<void, Error> {
    TRY(check_call(options, Op::abort, location_));
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, options);
    auto status = client.DeleteResumableUpload(session_id_, call_opts);
    if (not status.ok()
        and status.code() != google::cloud::StatusCode::kNotFound) {
      // Keep session_id_ so a subsequent abort() or destructor can retry.
      return Err{map_gcs_status(status, Op::abort, location_, options)};
    }
    session_id_.clear();
    aborted_ = true;
    TRY(check_call(options, Op::abort, location_, true));
    return {};
  }

  auto open_resumable_stream(CallOptions const& options)
    -> Result<void, Error> {
    return detail::retry_sync(
      retry_, options, true,
      [&](CallOptions const& opts) -> Result<void, Error> {
        TRY(check_call(opts, Op::open_write, location_));
        auto client = state_->client;
        auto call_opts = per_call_options(state_->config, opts);
        call_opts.set<gcs::UploadBufferSizeOption>(upload_quantum);
        auto meta = gcs::ObjectMetadata{};
        if (write_options_.content_type) {
          meta.set_content_type(*write_options_.content_type);
        }
        if (is<IfAbsent>(write_options_.condition)) {
          if (write_options_.content_type) {
            stream_.emplace(client.WriteObject(
              bucket_, key_, gcs::NewResumableUploadSession(),
              gcs::AutoFinalizeDisabled(), gcs::IfGenerationMatch(0),
              gcs::WithObjectMetadata(meta), call_opts));
          } else {
            stream_.emplace(client.WriteObject(
              bucket_, key_, gcs::NewResumableUploadSession(),
              gcs::AutoFinalizeDisabled(), gcs::IfGenerationMatch(0),
              call_opts));
          }
        } else if (auto const* expected
                   = try_as<IfMatch>(write_options_.condition)) {
          TRY(auto gen,
              parse_generation(expected->tag, Op::open_write, location_));
          if (write_options_.content_type) {
            stream_.emplace(client.WriteObject(
              bucket_, key_, gcs::NewResumableUploadSession(),
              gcs::AutoFinalizeDisabled(), gcs::IfGenerationMatch(gen),
              gcs::WithObjectMetadata(meta), call_opts));
          } else {
            stream_.emplace(client.WriteObject(
              bucket_, key_, gcs::NewResumableUploadSession(),
              gcs::AutoFinalizeDisabled(), gcs::IfGenerationMatch(gen),
              call_opts));
          }
        } else if (write_options_.content_type) {
          stream_.emplace(
            client.WriteObject(bucket_, key_, gcs::NewResumableUploadSession(),
                               gcs::AutoFinalizeDisabled(),
                               gcs::WithObjectMetadata(meta), call_opts));
        } else {
          stream_.emplace(
            client.WriteObject(bucket_, key_, gcs::NewResumableUploadSession(),
                               gcs::AutoFinalizeDisabled(), call_opts));
        }
        session_id_ = stream_->resumable_session_id();
        if (not stream_->last_status().ok()) {
          auto status = stream_->last_status();
          suspend_stream();
          return Err{map_gcs_status(status, Op::open_write, location_, opts,
                                    write_options_.condition)};
        }
        if (auto checked = check_call(opts, Op::open_write, location_, true);
            checked.is_err()) {
          suspend_stream();
          return checked;
        }
        committed_offset_ = stream_->next_expected_byte();
        return {};
      });
  }

  /// Restores `session_id_`, advances `committed_offset_` to GCS's confirmed
  /// `next_expected_byte()`, and drops already-confirmed bytes from `buffer_`.
  /// Returns `Some(ObjectInfo)` if GCS already finalized the session on a
  /// previous attempt.
  auto restore_resumable_stream(Op op, CallOptions const& opts)
    -> Result<Option<ObjectInfo>, Error> {
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, opts);
    call_opts.set<gcs::UploadBufferSizeOption>(upload_quantum);
    stream_.emplace(client.WriteObject(
      bucket_, key_, gcs::RestoreResumableUploadSession(session_id_),
      gcs::AutoFinalizeDisabled(), call_opts));
    if (not stream_->IsOpen()) {
      auto meta = stream_->metadata();
      stream_.reset();
      if (meta) {
        if (op == Op::commit) {
          session_id_.clear();
          buffer_.clear();
          committed_ = true;
        }
        TRY(check_call(opts, op, location_, true));
        return Option<ObjectInfo>{info_from_metadata(*meta)};
      }
      return Err{map_gcs_status(meta.status(), op, location_, opts,
                                write_options_.condition)};
    }
    if (not stream_->last_status().ok()) {
      auto status = stream_->last_status();
      suspend_stream();
      return Err{
        map_gcs_status(status, op, location_, opts, write_options_.condition)};
    }
    if (auto checked = check_call(opts, op, location_, true);
        checked.is_err()) {
      suspend_stream();
      return Err{std::move(checked).unwrap_err()};
    }
    auto const confirmed = stream_->next_expected_byte();
    if (confirmed < committed_offset_
        or confirmed - committed_offset_ > buffer_.size()) {
      suspend_stream();
      return Err{detail::make_error(
        ErrorKind::corrupt, Provider::gcs, op, location_,
        "GCS resumable session reported inconsistent next_expected_byte")};
    }
    buffer_.erase(0, static_cast<size_t>(confirmed - committed_offset_));
    committed_offset_ = confirmed;
    streamed_len_ = 0;
    return Option<ObjectInfo>{None{}};
  }

  auto flush_quanta(CallOptions const& options) -> Result<void, Error> {
    return detail::retry_sync(
      retry_, options, true,
      [&](CallOptions const& opts) -> Result<void, Error> {
        TRY(check_call(opts, Op::write, location_));
        if (not stream_) {
          TRY(auto maybe_done, restore_resumable_stream(Op::write, opts));
          if (maybe_done) {
            return Err{detail::make_error(
              ErrorKind::corrupt, Provider::gcs, Op::write, location_,
              "GCS resumable upload finalized unexpectedly during write")};
          }
        }
        auto const unstreamed = buffer_.size() - streamed_len_;
        auto const flush_len = (unstreamed / upload_quantum) * upload_quantum;
        if (flush_len == 0) {
          return {};
        }
        stream_->write(buffer_.data() + streamed_len_,
                       static_cast<std::streamsize>(flush_len));
        if (stream_->bad() or not stream_->last_status().ok()) {
          auto status = stream_->last_status();
          if (status.ok()) {
            status = google::cloud::Status{google::cloud::StatusCode::kUnknown,
                                           "write stream failed"};
          }
          suspend_stream();
          return Err{map_gcs_status(status, Op::write, location_, opts,
                                    write_options_.condition)};
        }
        if (auto checked = check_call(opts, Op::write, location_, true);
            checked.is_err()) {
          suspend_stream();
          return checked;
        }
        streamed_len_ += flush_len;
        auto const confirmed = stream_->next_expected_byte();
        if (confirmed > committed_offset_) {
          auto const delta
            = std::min<uint64_t>(static_cast<uint64_t>(buffer_.size()),
                                 confirmed - committed_offset_);
          buffer_.erase(0, static_cast<size_t>(delta));
          streamed_len_ = delta <= streamed_len_
                            ? streamed_len_ - static_cast<size_t>(delta)
                            : size_t{0};
          committed_offset_ += delta;
        }
        return {};
      });
  }

  Arc<GcsClient::State const> state_;
  std::string bucket_;
  std::string key_;
  WriteOptions write_options_;
  RetryPolicy retry_ = RetryPolicy::disabled();
  std::string location_;
  uint64_t part_size_ = 8_Mi;
  uint64_t flush_threshold_ = upload_quantum;
  uint64_t committed_offset_ = 0;
  size_t streamed_len_ = 0;
  std::string buffer_;
  Option<gcs::ObjectWriteStream> stream_;
  std::string session_id_;
  bool closed_ = false;
  bool failed_ = false;
  bool committed_ = false;
  bool aborted_ = false;
};

class GcsClient::State::BucketStore final : public ObjectStore {
public:
  using ObjectStore::put;

  BucketStore(Arc<GcsClient::State const> state, std::string bucket)
    : state_{std::move(state)}, bucket_{std::move(bucket)} {
  }

  auto provider() const -> Provider override {
    return Provider::gcs;
  }

  auto describe(std::string_view key) const -> std::string override {
    return detail::make_location(Provider::gcs, bucket_, key);
  }

  auto head(std::string_view key, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::head, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                    Op::head, std::move(loc),
                                    "object key must not be empty")};
    }
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, options);
    auto meta = client.GetObjectMetadata(bucket_, std::string{key}, call_opts);
    if (not meta) {
      if (meta.status().code() == google::cloud::StatusCode::kNotFound) {
        TRY(check_bucket(client, bucket_, Op::head, loc, call_opts, options));
        return Err{Error{
          .kind = ErrorKind::not_found,
          .provider = Provider::gcs,
          .op = Op::head,
          .location = std::move(loc),
          .http_status = None{},
          .code = "NOT_FOUND",
          .request_id = {},
          .detail = "object not found",
          .retryable = false,
          .maybe_applied = false,
        }};
      }
      return Err{
        map_gcs_status(meta.status(), Op::head, std::move(loc), options)};
    }
    TRY(check_call(options, Op::head, loc));
    return info_from_metadata(*meta);
  }

  auto get(std::string_view key, GetOptions const& get_options,
           CallOptions const& options) const
    -> Result<ObjectData, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::get, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                    Op::get, std::move(loc),
                                    "object key must not be empty")};
    }
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, options);
    // Step 1: fetch metadata to pin the generation and honor conditional reads.
    auto key_str = std::string{key};
    auto meta_answer = [&]() -> Result<Option<gcs::ObjectMetadata>, Error> {
      if (get_options.if_none_match and not get_options.if_match) {
        TRY(auto gen,
            parse_generation(*get_options.if_none_match, Op::get, loc));
        auto answer = client.GetObjectMetadata(
          bucket_, key_str, gcs::IfGenerationNotMatch(gen), call_opts);
        if (not answer
            and answer.status().code()
                  == google::cloud::StatusCode::kFailedPrecondition) {
          return Option<gcs::ObjectMetadata>{None{}};
        }
        if (not answer) {
          if (answer.status().code() == google::cloud::StatusCode::kNotFound) {
            TRY(
              check_bucket(client, bucket_, Op::get, loc, call_opts, options));
            return Err{Error{
              .kind = ErrorKind::not_found,
              .provider = Provider::gcs,
              .op = Op::get,
              .location = loc,
              .http_status = None{},
              .code = "NOT_FOUND",
              .request_id = {},
              .detail = "object not found",
              .retryable = false,
              .maybe_applied = false,
            }};
          }
          return Err{map_gcs_status(answer.status(), Op::get, loc, options)};
        }
        return Option<gcs::ObjectMetadata>{*std::move(answer)};
      }
      auto answer = [&]() -> google::cloud::StatusOr<gcs::ObjectMetadata> {
        if (get_options.if_match) {
          auto gen = parse_generation(*get_options.if_match, Op::get, loc);
          if (gen.is_err()) {
            return google::cloud::Status{
              google::cloud::StatusCode::kInvalidArgument,
              "tag is not a valid GCS generation number"};
          }
          return client.GetObjectMetadata(
            bucket_, key_str, gcs::IfGenerationMatch(gen.unwrap()), call_opts);
        }
        return client.GetObjectMetadata(bucket_, key_str, call_opts);
      }();
      if (not answer) {
        if (answer.status().code() == google::cloud::StatusCode::kNotFound) {
          TRY(check_bucket(client, bucket_, Op::get, loc, call_opts, options));
          return Err{Error{
            .kind = ErrorKind::not_found,
            .provider = Provider::gcs,
            .op = Op::get,
            .location = loc,
            .http_status = None{},
            .code = "NOT_FOUND",
            .request_id = {},
            .detail = "object not found",
            .retryable = false,
            .maybe_applied = false,
          }};
        }
        return Err{map_gcs_status(answer.status(), Op::get, loc, options)};
      }
      if (get_options.if_none_match) {
        TRY(auto gen,
            parse_generation(*get_options.if_none_match, Op::get, loc));
        if (answer->generation() == gen) {
          return Option<gcs::ObjectMetadata>{None{}};
        }
      }
      return Option<gcs::ObjectMetadata>{*std::move(answer)};
    }();
    TRY(auto maybe_meta, std::move(meta_answer));
    TRY(check_call(options, Op::get, loc));
    if (not maybe_meta) {
      return Err{Error{
        .kind = ErrorKind::not_modified,
        .provider = Provider::gcs,
        .op = Op::get,
        .location = std::move(loc),
        .http_status = 304,
        .code = "NOT_MODIFIED",
        .request_id = {},
        .detail
        = detail::static_error_detail(Provider::gcs, ErrorKind::not_modified),
        .retryable = false,
        .maybe_applied = false,
      }};
    }
    auto info = info_from_metadata(*maybe_meta);
    if (not info.tag) {
      return Err{
        detail::make_error(ErrorKind::corrupt, Provider::gcs, Op::get, loc,
                           "GCS metadata omitted the object generation")};
    }
    auto start = uint64_t{0};
    auto len = info.size;
    if (get_options.range) {
      start = get_options.range->offset;
      if (start > info.size
          or (start == info.size and info.size > 0
              and (not get_options.range->length
                   or *get_options.range->length > 0))) {
        return Err{detail::make_error(
          ErrorKind::invalid_argument, Provider::gcs, Op::get, std::move(loc),
          "requested byte range is outside object bounds")};
      }
      auto remaining = info.size - start;
      len = get_options.range->length
              ? std::min(remaining, *get_options.range->length)
              : remaining;
      if (start > max_int64_u64 or len > max_int64_u64 - start) {
        return Err{detail::make_error(
          ErrorKind::invalid_argument, Provider::gcs, Op::get, std::move(loc),
          "requested byte range exceeds signed 64-bit bounds")};
      }
    }
    if (get_options.max_bytes and len > *get_options.max_bytes) {
      return Err{detail::make_error(ErrorKind::limit_exceeded, Provider::gcs,
                                    Op::get, std::move(loc),
                                    "object exceeds max_bytes limit")};
    }
    if (len == 0) {
      return ObjectData{.bytes = {}, .info = std::move(info)};
    }
    // Step 2: download pinned to the exact generation returned by step 1, with
    // AcceptEncodingGzip() so GCS never performs decompressive transcoding and
    // stored sizes/offsets stay consistent across ranged and unranged reads.
    call_opts = per_call_options(state_->config, options);
    auto stream = [&]() {
      if (get_options.range) {
        return client.ReadObject(
          bucket_, key_str, gcs::Generation(maybe_meta->generation()),
          gcs::AcceptEncodingGzip(),
          gcs::ReadRange(static_cast<int64_t>(start),
                         static_cast<int64_t>(start + len)),
          call_opts);
      }
      return client.ReadObject(bucket_, key_str,
                               gcs::Generation(maybe_meta->generation()),
                               gcs::AcceptEncodingGzip(), call_opts);
    }();
    if (not stream.status().ok()) {
      if (stream.status().code() == google::cloud::StatusCode::kNotFound) {
        TRY(check_call(options, Op::get, loc));
        auto kind = get_options.if_match ? ErrorKind::precondition_failed
                                         : ErrorKind::unavailable;
        return Err{Error{
          .kind = kind,
          .provider = Provider::gcs,
          .op = Op::get,
          .location = std::move(loc),
          .http_status = None{},
          .code = "NOT_FOUND",
          .request_id = {},
          .detail = "object generation changed during read",
          .retryable = not get_options.if_match.has_value(),
          .maybe_applied = false,
        }};
      }
      return Err{
        map_gcs_status(stream.status(), Op::get, std::move(loc), options)};
    }
    TRY(check_call(options, Op::get, loc));
    auto start_off
      = get_options.range ? get_options.range->offset : uint64_t{0};
    auto reader = Reader{state_,
                         bucket_,
                         std::string{key},
                         maybe_meta->generation(),
                         start_off,
                         start_off + len,
                         RetryPolicy::disabled(),
                         std::move(stream),
                         info,
                         loc};
    TRY(auto bytes, reader.read_all(get_options.max_bytes, options));
    TRY(check_call(options, Op::get, loc));
    return ObjectData{.bytes = std::move(bytes), .info = std::move(info)};
  }

  auto open_read(std::string_view key, ReadOptions const& read_options,
                 CallOptions const& options) const
    -> Result<Box<ObjectReader>, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::open_read, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                    Op::open_read, std::move(loc),
                                    "object key must not be empty")};
    }
    if (read_options.offset > max_int64_u64) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::gcs, Op::open_read,
        std::move(loc), "read offset exceeds signed 64-bit bounds")};
    }
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, options);
    auto key_str = std::string{key};
    auto meta = [&]() -> google::cloud::StatusOr<gcs::ObjectMetadata> {
      if (read_options.if_match) {
        auto gen = parse_generation(*read_options.if_match, Op::open_read, loc);
        if (gen.is_err()) {
          return google::cloud::Status{
            google::cloud::StatusCode::kInvalidArgument,
            "tag is not a valid GCS generation number"};
        }
        return client.GetObjectMetadata(
          bucket_, key_str, gcs::IfGenerationMatch(gen.unwrap()), call_opts);
      }
      return client.GetObjectMetadata(bucket_, key_str, call_opts);
    }();
    if (not meta) {
      if (meta.status().code() == google::cloud::StatusCode::kNotFound) {
        TRY(check_bucket(client, bucket_, Op::open_read, loc, call_opts,
                         options));
        return Err{Error{
          .kind = ErrorKind::not_found,
          .provider = Provider::gcs,
          .op = Op::open_read,
          .location = std::move(loc),
          .http_status = None{},
          .code = "NOT_FOUND",
          .request_id = {},
          .detail = "object not found",
          .retryable = false,
          .maybe_applied = false,
        }};
      }
      return Err{
        map_gcs_status(meta.status(), Op::open_read, std::move(loc), options)};
    }
    TRY(check_call(options, Op::open_read, loc));
    auto info = info_from_metadata(*meta);
    if (not info.tag) {
      return Err{
        detail::make_error(ErrorKind::corrupt, Provider::gcs, Op::open_read,
                           loc, "GCS metadata omitted the object generation")};
    }
    if (read_options.offset > info.size) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                    Op::open_read, std::move(loc),
                                    "read offset exceeds object size")};
    }
    auto const expected_end = info.size;
    auto const reader_retry
      = read_options.retry.value_or(RetryPolicy::disabled());
    if (read_options.offset == info.size) {
      return Box<ObjectReader>::from_non_null(std::make_unique<Reader>(
        state_, bucket_, std::move(key_str), meta->generation(),
        read_options.offset, expected_end, reader_retry,
        gcs::ObjectReadStream{}, std::move(info), std::move(loc)));
    }
    call_opts = per_call_options(state_->config, options);
    auto stream = [&]() {
      if (read_options.offset > 0) {
        return client.ReadObject(
          bucket_, key_str, gcs::Generation(meta->generation()),
          gcs::AcceptEncodingGzip(),
          gcs::ReadFromOffset(static_cast<int64_t>(read_options.offset)),
          call_opts);
      }
      return client.ReadObject(bucket_, key_str,
                               gcs::Generation(meta->generation()),
                               gcs::AcceptEncodingGzip(), call_opts);
    }();
    if (not stream.status().ok()) {
      return Err{map_gcs_status(stream.status(), Op::open_read, std::move(loc),
                                options)};
    }
    TRY(check_call(options, Op::open_read, loc));
    return Box<ObjectReader>::from_non_null(std::make_unique<Reader>(
      state_, bucket_, std::move(key_str), meta->generation(),
      read_options.offset, expected_end, reader_retry, std::move(stream),
      std::move(info), std::move(loc)));
  }

  auto put(std::string_view key, std::span<std::byte const> bytes,
           PutOptions const& put_options, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::put, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                    Op::put, std::move(loc),
                                    "object key must not be empty")};
    }
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, options);
    auto payload = absl::string_view{
      reinterpret_cast<char const*>(bytes.data()), bytes.size()};
    auto obj_meta = gcs::ObjectMetadata{};
    if (put_options.content_type) {
      obj_meta.set_content_type(*put_options.content_type);
    }
    auto answer = [&]() -> google::cloud::StatusOr<gcs::ObjectMetadata> {
      if (is<IfAbsent>(put_options.condition)) {
        if (put_options.content_type) {
          return client.InsertObject(bucket_, std::string{key}, payload,
                                     gcs::IfGenerationMatch(0),
                                     gcs::WithObjectMetadata(obj_meta),
                                     call_opts);
        }
        return client.InsertObject(bucket_, std::string{key}, payload,
                                   gcs::IfGenerationMatch(0), call_opts);
      }
      if (auto const* expected = try_as<IfMatch>(put_options.condition)) {
        auto gen = parse_generation(expected->tag, Op::put, loc);
        if (gen.is_err()) {
          return google::cloud::Status{
            google::cloud::StatusCode::kInvalidArgument,
            "tag is not a valid GCS generation number"};
        }
        if (put_options.content_type) {
          return client.InsertObject(bucket_, std::string{key}, payload,
                                     gcs::IfGenerationMatch(gen.unwrap()),
                                     gcs::WithObjectMetadata(obj_meta),
                                     call_opts);
        }
        return client.InsertObject(bucket_, std::string{key}, payload,
                                   gcs::IfGenerationMatch(gen.unwrap()),
                                   call_opts);
      }
      if (put_options.content_type) {
        return client.InsertObject(bucket_, std::string{key}, payload,
                                   gcs::WithObjectMetadata(obj_meta),
                                   call_opts);
      }
      return client.InsertObject(bucket_, std::string{key}, payload, call_opts);
    }();
    if (not answer) {
      return Err{map_gcs_status(answer.status(), Op::put, std::move(loc),
                                options, put_options.condition)};
    }
    TRY(check_call(options, Op::put, loc, true));
    return info_from_metadata(*answer);
  }

  auto open_write(std::string_view key, WriteOptions const& write_options,
                  CallOptions const& options) const
    -> Result<Box<ObjectWriter>, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::open_write, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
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
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, options);
    auto request = gcs::internal::ListObjectsRequest{bucket_};
    if (not list_options.prefix.empty()) {
      request.set_option(gcs::Prefix(list_options.prefix));
    }
    if (list_options.delimiter and not list_options.delimiter->empty()) {
      request.set_option(gcs::Delimiter(*list_options.delimiter));
    }
    if (list_options.max_keys) {
      request.set_option(gcs::MaxResults(static_cast<int64_t>(
        std::min<uint32_t>(*list_options.max_keys, 1000u))));
    }
    if (list_options.page_token and not list_options.page_token->empty()) {
      request.set_page_token(*list_options.page_token);
    }
    // GCS has no public single-page ListObjects API without PaginationRange;
    // invoke the connection's ListObjects directly to preserve explicit paging,
    // merging per-call options over the client's base connection options.
    TENZIR_DIAGNOSTIC_PUSH
    TENZIR_DIAGNOSTIC_IGNORE_DEPRECATED
    auto raw = client.raw_client();
    TENZIR_DIAGNOSTIC_POP
    auto merged = google::cloud::internal::MergeOptions(std::move(call_opts),
                                                        raw->options());
    auto span = google::cloud::internal::OptionsSpan{std::move(merged)};
    auto response = raw->ListObjects(request);
    if (not response) {
      return Err{
        map_gcs_status(response.status(), Op::list, std::move(loc), options)};
    }
    TRY(check_call(options, Op::list, loc));
    page.objects.reserve(response->items.size());
    for (auto const& item : response->items) {
      if (detail::is_directory_marker(item.name(), item.size())) {
        continue;
      }
      page.objects.push_back(info_from_metadata(item));
    }
    page.common_prefixes = std::move(response->prefixes);
    if (not response->next_page_token.empty()) {
      page.next_page_token = std::move(response->next_page_token);
    }
    return page;
  }

  auto remove(std::string_view key, CallOptions const& options) const
    -> Result<void, Error> override {
    auto loc = describe(key);
    TRY(check_call(options, Op::remove, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, Provider::gcs,
                                    Op::remove, std::move(loc),
                                    "object key must not be empty")};
    }
    auto client = state_->client;
    auto call_opts = per_call_options(state_->config, options);
    auto status = client.DeleteObject(bucket_, std::string{key}, call_opts);
    if (status.code() == google::cloud::StatusCode::kNotFound) {
      return check_bucket(client, bucket_, Op::remove, loc, call_opts, options);
    }
    if (not status.ok()) {
      return Err{map_gcs_status(status, Op::remove, std::move(loc), options)};
    }
    TRY(check_call(options, Op::remove, loc, true));
    return {};
  }

  auto copy(std::string_view src_key, std::string_view dst_key,
            CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    return state_->copy_object(bucket_, src_key, bucket_, dst_key, options);
  }

private:
  Arc<GcsClient::State const> state_;
  std::string bucket_;
};

auto GcsClient::State::make_bucket(Arc<State const> state, std::string name)
  -> Arc<ObjectStore const> {
  return Arc<ObjectStore const>{BucketStore{std::move(state), std::move(name)}};
}

namespace detail {

auto classify_gcs_status(int status_code, Op op, Option<PutCondition> condition)
  -> ErrorKind {
  auto code = static_cast<google::cloud::StatusCode>(status_code);
  switch (code) {
    case google::cloud::StatusCode::kCancelled:
      return ErrorKind::cancelled;
    case google::cloud::StatusCode::kInvalidArgument:
    case google::cloud::StatusCode::kOutOfRange:
      return ErrorKind::invalid_argument;
    case google::cloud::StatusCode::kDeadlineExceeded:
      return ErrorKind::timeout;
    case google::cloud::StatusCode::kNotFound:
      if (op == Op::put or op == Op::open_write or op == Op::list) {
        return ErrorKind::bucket_not_found;
      }
      return ErrorKind::not_found;
    case google::cloud::StatusCode::kAlreadyExists:
      return ErrorKind::already_exists;
    case google::cloud::StatusCode::kPermissionDenied:
      return ErrorKind::forbidden;
    case google::cloud::StatusCode::kUnauthenticated:
      return ErrorKind::unauthenticated;
    case google::cloud::StatusCode::kResourceExhausted:
      return ErrorKind::rate_limited;
    case google::cloud::StatusCode::kFailedPrecondition:
      if (condition and is<IfAbsent>(*condition)) {
        return ErrorKind::already_exists;
      }
      return ErrorKind::precondition_failed;
    case google::cloud::StatusCode::kAborted:
    case google::cloud::StatusCode::kUnavailable:
    case google::cloud::StatusCode::kInternal:
      return ErrorKind::unavailable;
    case google::cloud::StatusCode::kUnimplemented:
      return ErrorKind::unsupported;
    case google::cloud::StatusCode::kDataLoss:
      return ErrorKind::corrupt;
    case google::cloud::StatusCode::kUnknown:
      return ErrorKind::transport;
    case google::cloud::StatusCode::kOk:
      return ErrorKind::backend;
  }
  return ErrorKind::backend;
}

} // namespace detail

auto GcsClient::make(GcsConfig config) -> Result<Arc<GcsClient const>, Error> {
  if (not config.tls.verify_peer) {
    return Err{detail::make_error(
      ErrorKind::unsupported, Provider::gcs, Op::open, {},
      "disabling TLS peer verification is not supported by the GCS SDK")};
  }
  try {
    auto opts = google::cloud::Options{};
    // Disable SDK retries; callers control retries via RetryPolicy.
    opts.set<gcs::RetryPolicyOption>(
      gcs::LimitedErrorCountRetryPolicy(0).clone());
    if (config.default_stall_timeout > std::chrono::seconds::zero()) {
      opts.set<gcs::TransferStallTimeoutOption>(config.default_stall_timeout);
      opts.set<gcs::DownloadStallTimeoutOption>(config.default_stall_timeout);
    }
    if (config.endpoint and not config.endpoint->empty()) {
      opts.set<gcs::RestEndpointOption>(*config.endpoint);
    }
    if (config.project_id and not config.project_id->empty()) {
      opts.set<gcs::ProjectIdOption>(*config.project_id);
    }
    if (config.tls.ca_file and not config.tls.ca_file->empty()) {
      opts.set<google::cloud::CARootsFilePathOption>(*config.tls.ca_file);
    }
    if (config.tls.ca_path and not config.tls.ca_path->empty()) {
      opts.set<gcs::internal::CAPathOption>(*config.tls.ca_path);
    }
    auto cred_err = match(
      config.credentials,
      [&](GcsDefaultCredentials const&) -> Result<void, Error> {
        return {};
      },
      [&](GcsAnonymousCredentials const&) -> Result<void, Error> {
        opts.set<google::cloud::UnifiedCredentialsOption>(
          google::cloud::MakeInsecureCredentials());
        return {};
      },
      [&](GcsServiceAccountJson const& sa) -> Result<void, Error> {
        if (sa.json.empty()) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::gcs, Op::open, {},
            "GCS service account JSON must not be empty")};
        }
        opts.set<google::cloud::UnifiedCredentialsOption>(
          google::cloud::MakeServiceAccountCredentials(sa.json));
        return {};
      },
      [&](GcsAccessToken const& at) -> Result<void, Error> {
        if (at.token.empty()) {
          return Err{detail::make_error(ErrorKind::invalid_argument,
                                        Provider::gcs, Op::open, {},
                                        "GCS access token must not be empty")};
        }
        auto exp = at.expiration
                     ? std::chrono::time_point_cast<
                         std::chrono::system_clock::duration>(*at.expiration)
                     : std::chrono::system_clock::now() + std::chrono::hours{1};
        opts.set<google::cloud::UnifiedCredentialsOption>(
          google::cloud::MakeAccessTokenCredentials(at.token, exp));
        return {};
      },
      [&](GcsTokenProvider const& tp) -> Result<void, Error> {
        if (not tp.fetch_token) {
          return Err{detail::make_error(
            ErrorKind::invalid_argument, Provider::gcs, Op::open, {},
            "GCS token provider callback must not be empty")};
        }
        opts.set<gcs::Oauth2CredentialsOption>(
          std::make_shared<CallbackOauth2Credentials>(tp.fetch_token));
        return {};
      });
    TRY(std::move(cred_err));
    auto client = gcs::Client{std::move(opts)};
    auto state = Arc<State const>{
      std::in_place,
      State{
        .config = std::move(config),
        .client = std::move(client),
      },
    };
    return Arc<GcsClient const>::from_non_null(
      std::shared_ptr<GcsClient const>{new GcsClient{std::move(state)}});
  } catch (std::exception const&) {
    return Err{detail::make_error(
      ErrorKind::backend, Provider::gcs, Op::open, {},
      detail::transport_detail("failed to initialize GCS client"))};
  }
}

GcsClient::GcsClient(Arc<State const> state) : state_{std::move(state)} {
}

GcsClient::~GcsClient() = default;

auto GcsClient::provider() const -> Provider {
  return Provider::gcs;
}

auto GcsClient::bucket(std::string name) const -> Arc<ObjectStore const> {
  return State::make_bucket(state_, std::move(name));
}

auto GcsClient::copy(std::string_view src_bucket, std::string_view src_key,
                     std::string_view dst_bucket, std::string_view dst_key,
                     CallOptions const& options) const
  -> Result<ObjectInfo, Error> {
  return state_->copy_object(src_bucket, src_key, dst_bucket, dst_key, options);
}

} // namespace tenzir::storage
