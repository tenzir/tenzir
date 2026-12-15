//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <tenzir/arc.hpp>
#include <tenzir/pipeline_meters.hpp>
#include <tenzir/pipeline_metrics.hpp>
#include <tenzir/storage/object_store.hpp>
#include <tenzir/storage/retry.hpp>
#include <tenzir/storage/types.hpp>

#include <arrow/buffer.h>
#include <arrow/io/interfaces.h>
#include <arrow/util/config.h>
#include <arrow/util/future.h>
#include <folly/CancellationToken.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

namespace tenzir::plugins::parquet {

/// Random-access Arrow reader backed by ranged `tenzir::storage::ObjectStore`
/// `get()` calls pinned to `info.tag` (when present) to detect torn reads as
/// `precondition_failed`.
///
/// Uses only core `arrow/io/interfaces.h` (no Arrow filesystem dependency)
/// and executes `ReadAsync` via `spawn_blocking` on Tenzir's blocking executor.
class ObjectRandomAccessFile final : public arrow::io::RandomAccessFile {
public:
  ObjectRandomAccessFile(Arc<storage::ObjectStore const> store,
                         storage::ObjectInfo info,
                         MetricsCounter bytes_read_counter = {},
                         Meter transport_bytes_in = {},
                         storage::RetryPolicy retry
                         = storage::RetryPolicy::standard(),
                         folly::CancellationToken cancel_token = {});

  // -- FileInterface ----------------------------------------------------------

  auto Close() -> arrow::Status override;
  auto CloseAsync() -> arrow::Future<> override;
  auto Abort() -> arrow::Status override;
  auto Tell() const -> arrow::Result<int64_t> override;
  auto closed() const -> bool override;

  // -- Seekable ---------------------------------------------------------------

  auto Seek(int64_t position) -> arrow::Status override;

  // -- Readable and InputStream -----------------------------------------------

  auto Read(int64_t nbytes, void* out) -> arrow::Result<int64_t> override;
  auto Read(int64_t nbytes)
    -> arrow::Result<std::shared_ptr<arrow::Buffer>> override;
  auto io_context() const -> arrow::io::IOContext const& override;
  auto supports_zero_copy() const -> bool override;

  // -- RandomAccessFile -------------------------------------------------------

  auto GetSize() -> arrow::Result<int64_t> override;
  auto ReadAt(int64_t position, int64_t nbytes, void* out)
    -> arrow::Result<int64_t> override;
  auto ReadAt(int64_t position, int64_t nbytes)
    -> arrow::Result<std::shared_ptr<arrow::Buffer>> override;
  auto
  ReadAsync(arrow::io::IOContext const& ctx, int64_t position, int64_t nbytes)
    -> arrow::Future<std::shared_ptr<arrow::Buffer>> override;

#if ARROW_VERSION_MAJOR >= 25
  auto ReadAt(int64_t position, int64_t nbytes, bool allow_short_read,
              void* out) -> arrow::Result<int64_t> override;
  auto ReadAt(int64_t position, int64_t nbytes, bool allow_short_read)
    -> arrow::Result<std::shared_ptr<arrow::Buffer>> override;
  auto ReadAsync(arrow::io::IOContext const& ctx, int64_t position,
                 int64_t nbytes, bool allow_short_read)
    -> arrow::Future<std::shared_ptr<arrow::Buffer>> override;
#endif

  auto WillNeed(std::vector<arrow::io::ReadRange> const& ranges)
    -> arrow::Status override;

private:
  struct State;

  Arc<State const> state_;
  mutable std::mutex pos_mutex_;
  int64_t pos_ = 0;
  arrow::io::IOContext io_context_{};
};

} // namespace tenzir::plugins::parquet
