//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "parquet/object_random_access_file.hpp"

#include <tenzir/async/blocking_executor.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/storage/detail/retry.hpp>

#include <algorithm>
#include <cstring>
#include <exception>
#include <tuple>
#include <utility>

namespace tenzir::plugins::parquet {

struct ObjectRandomAccessFile::State {
  State(Arc<storage::ObjectStore const> s, storage::ObjectInfo i,
        MetricsCounter counter, Meter meter, storage::RetryPolicy r,
        folly::CancellationToken token)
    : store{std::move(s)},
      info{std::move(i)},
      bytes_read_counter{std::move(counter)},
      transport_bytes_in{std::move(meter)},
      retry{r},
      cancel_token{std::move(token)} {
  }

  Arc<storage::ObjectStore const> store;
  storage::ObjectInfo info;
  mutable MetricsCounter bytes_read_counter;
  mutable Meter transport_bytes_in;
  storage::RetryPolicy retry;
  folly::CancellationToken cancel_token;
  mutable std::atomic<bool> closed{false};

  auto fetch_range(int64_t position, int64_t nbytes, bool allow_short_read,
                   arrow::StopToken stop_token = {}) const
    -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    if (closed.load(std::memory_order_acquire)) {
      return arrow::Status::Invalid("operation on closed file");
    }
    if (position < 0 or nbytes < 0) {
      return arrow::Status::Invalid("negative read offset or byte count");
    }
    if (stop_token.IsStopRequested()
        or cancel_token.isCancellationRequested()) {
      return arrow::Status::Cancelled("read cancelled");
    }
    auto const file_size = detail::narrow<int64_t>(info.size);
    if (nbytes == 0 or position >= file_size) {
      if (not allow_short_read and nbytes > 0) {
        return arrow::Status::IOError("File too short: expected to be able to "
                                      "read ",
                                      nbytes, " bytes, got 0");
      }
      return arrow::Buffer::FromString(std::string{});
    }
    auto const length = std::min(nbytes, file_size - position);
    if (not allow_short_read and length < nbytes) {
      return arrow::Status::IOError("File too short: expected to be able to "
                                    "read ",
                                    nbytes, " bytes, got ", length);
    }
    auto get_opts = storage::GetOptions{
      .range = storage::ByteRange{
        .offset = static_cast<uint64_t>(position),
        .length = static_cast<uint64_t>(length),
      },
      .if_match = info.tag,
    };
    auto call_opts = storage::CallOptions{
      .cancel_token = cancel_token,
    };
    auto res = storage::detail::retry_sync(
      retry, call_opts, /*allow_retry=*/true,
      [&](storage::CallOptions const& opts)
        -> Result<storage::ObjectData, storage::Error> {
        if (stop_token.IsStopRequested()) {
          return Err{storage::Error{
            .kind = storage::ErrorKind::cancelled,
            .provider = store->provider(),
            .op = storage::Op::get,
            .location = store->describe(info.key),
            .detail = "read cancelled",
          }};
        }
        return store->get(info.key, get_opts, opts);
      });
    if (res.is_err()) {
      auto const& err = res.unwrap_err();
      if (err.kind == storage::ErrorKind::cancelled) {
        return arrow::Status::Cancelled(err.format());
      }
      if (err.kind == storage::ErrorKind::precondition_failed) {
        return arrow::Status::IOError("object modified during read: ",
                                      err.format());
      }
      return arrow::Status::IOError(err.format());
    }
    auto data = std::move(res).unwrap();
    auto const got = detail::narrow<uint64_t>(data.bytes.size());
    bytes_read_counter.add(got);
    transport_bytes_in.add(got);
    // Defense in depth against torn reads if a backend omits conditional check.
    if (info.tag and data.info.tag and *data.info.tag != *info.tag) {
      return arrow::Status::IOError("object modified during read: version tag "
                                    "changed");
    }
    auto const actual = detail::narrow<int64_t>(data.bytes.size());
    if (not allow_short_read and actual != nbytes) {
      return arrow::Status::IOError("File too short: expected to be able to "
                                    "read ",
                                    nbytes, " bytes, got ", actual);
    }
    return arrow::Buffer::FromString(std::move(data.bytes));
  }
};

ObjectRandomAccessFile::ObjectRandomAccessFile(
  Arc<storage::ObjectStore const> store, storage::ObjectInfo info,
  MetricsCounter bytes_read_counter, Meter transport_bytes_in,
  storage::RetryPolicy retry, folly::CancellationToken cancel_token)
  : state_{std::in_place,
           std::move(store),
           std::move(info),
           std::move(bytes_read_counter),
           std::move(transport_bytes_in),
           retry,
           std::move(cancel_token)} {
}

auto ObjectRandomAccessFile::Close() -> arrow::Status {
  state_->closed.store(true, std::memory_order_release);
  return arrow::Status::OK();
}

auto ObjectRandomAccessFile::CloseAsync() -> arrow::Future<> {
  return arrow::Future<>::MakeFinished(Close());
}

auto ObjectRandomAccessFile::Abort() -> arrow::Status {
  return Close();
}

auto ObjectRandomAccessFile::Tell() const -> arrow::Result<int64_t> {
  if (closed()) {
    return arrow::Status::Invalid("operation on closed file");
  }
  auto lock = std::scoped_lock{pos_mutex_};
  return pos_;
}

auto ObjectRandomAccessFile::closed() const -> bool {
  return state_->closed.load(std::memory_order_acquire);
}

auto ObjectRandomAccessFile::Seek(int64_t position) -> arrow::Status {
  if (closed()) {
    return arrow::Status::Invalid("operation on closed file");
  }
  if (position < 0) {
    return arrow::Status::Invalid("negative seek position");
  }
  auto lock = std::scoped_lock{pos_mutex_};
  pos_ = position;
  return arrow::Status::OK();
}

auto ObjectRandomAccessFile::Read(int64_t nbytes, void* out)
  -> arrow::Result<int64_t> {
  ARROW_ASSIGN_OR_RAISE(auto buffer, Read(nbytes));
  if (buffer->size() > 0) {
    std::memcpy(out, buffer->data(), static_cast<size_t>(buffer->size()));
  }
  return buffer->size();
}

auto ObjectRandomAccessFile::Read(int64_t nbytes)
  -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
  auto start = int64_t{0};
  {
    auto lock = std::scoped_lock{pos_mutex_};
    start = pos_;
  }
  ARROW_ASSIGN_OR_RAISE(auto buffer,
                        state_->fetch_range(start, nbytes,
                                            /*allow_short_read=*/true));
  {
    auto lock = std::scoped_lock{pos_mutex_};
    pos_ = start + buffer->size();
  }
  return buffer;
}

auto ObjectRandomAccessFile::io_context() const -> arrow::io::IOContext const& {
  return io_context_;
}

auto ObjectRandomAccessFile::supports_zero_copy() const -> bool {
  return false;
}

auto ObjectRandomAccessFile::GetSize() -> arrow::Result<int64_t> {
  if (closed()) {
    return arrow::Status::Invalid("operation on closed file");
  }
  return detail::narrow<int64_t>(state_->info.size);
}

auto ObjectRandomAccessFile::ReadAt(int64_t position, int64_t nbytes, void* out)
  -> arrow::Result<int64_t> {
  ARROW_ASSIGN_OR_RAISE(auto buffer, ReadAt(position, nbytes));
  if (buffer->size() > 0) {
    std::memcpy(out, buffer->data(), static_cast<size_t>(buffer->size()));
  }
  return buffer->size();
}

auto ObjectRandomAccessFile::ReadAt(int64_t position, int64_t nbytes)
  -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
  return state_->fetch_range(position, nbytes, /*allow_short_read=*/true);
}

auto ObjectRandomAccessFile::ReadAsync(arrow::io::IOContext const& ctx,
                                       int64_t position, int64_t nbytes)
  -> arrow::Future<std::shared_ptr<arrow::Buffer>> {
#if ARROW_VERSION_MAJOR >= 25
  return ReadAsync(ctx, position, nbytes, /*allow_short_read=*/true);
#else
  auto future = arrow::Future<std::shared_ptr<arrow::Buffer>>::Make();
  // `spawn_blocking` eagerly enqueues onto BlockingExecutor::pool_ before
  // returning its lazy Task wrapper.
  std::ignore = spawn_blocking([state = state_, position, nbytes,
                                stop = ctx.stop_token(), future]() mutable {
    try {
      future.MarkFinished(
        state->fetch_range(position, nbytes, /*allow_short_read=*/true, stop));
    } catch (std::exception const& err) {
      future.MarkFinished(arrow::Status::IOError(err.what()));
    } catch (...) {
      future.MarkFinished(
        arrow::Status::IOError("unexpected error in async object read"));
    }
  });
  return future;
#endif
}

#if ARROW_VERSION_MAJOR >= 25
auto ObjectRandomAccessFile::ReadAt(int64_t position, int64_t nbytes,
                                    bool allow_short_read, void* out)
  -> arrow::Result<int64_t> {
  ARROW_ASSIGN_OR_RAISE(auto buffer,
                        ReadAt(position, nbytes, allow_short_read));
  if (buffer->size() > 0) {
    std::memcpy(out, buffer->data(), static_cast<size_t>(buffer->size()));
  }
  return buffer->size();
}

auto ObjectRandomAccessFile::ReadAt(int64_t position, int64_t nbytes,
                                    bool allow_short_read)
  -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
  return state_->fetch_range(position, nbytes, allow_short_read);
}

auto ObjectRandomAccessFile::ReadAsync(arrow::io::IOContext const& ctx,
                                       int64_t position, int64_t nbytes,
                                       bool allow_short_read)
  -> arrow::Future<std::shared_ptr<arrow::Buffer>> {
  auto future = arrow::Future<std::shared_ptr<arrow::Buffer>>::Make();
  // `spawn_blocking` eagerly enqueues onto BlockingExecutor::pool_ before
  // returning its lazy Task wrapper.
  std::ignore
    = spawn_blocking([state = state_, position, nbytes, allow_short_read,
                      stop = ctx.stop_token(), future]() mutable {
        try {
          future.MarkFinished(
            state->fetch_range(position, nbytes, allow_short_read, stop));
        } catch (std::exception const& err) {
          future.MarkFinished(arrow::Status::IOError(err.what()));
        } catch (...) {
          future.MarkFinished(
            arrow::Status::IOError("unexpected error in async object read"));
        }
      });
  return future;
}
#endif

auto ObjectRandomAccessFile::WillNeed(std::vector<arrow::io::ReadRange> const&)
  -> arrow::Status {
  if (closed()) {
    return arrow::Status::Invalid("operation on closed file");
  }
  return arrow::Status::OK();
}

} // namespace tenzir::plugins::parquet
