//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/async/task.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/result.hpp"
#include "tenzir/storage/error.hpp"
#include "tenzir/storage/object_store.hpp"
#include "tenzir/storage/retry.hpp"
#include "tenzir/storage/types.hpp"

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::storage {

/// Non-virtual coroutine bridge over a synchronous ObjectReader.
///
/// Owns the underlying reader via shared state so detached blocking calls
/// remain memory-safe even across cancellation or timeout, and returns owned
/// chunk_ptr buffers.
class AsyncObjectReader {
public:
  AsyncObjectReader(AsyncObjectReader const&) = delete;
  auto operator=(AsyncObjectReader const&) -> AsyncObjectReader& = delete;
  AsyncObjectReader(AsyncObjectReader&&) = default;
  auto operator=(AsyncObjectReader&&) -> AsyncObjectReader& = default;
  ~AsyncObjectReader() = default;

  auto provider() const -> Provider;
  auto info() const -> ObjectInfo const&;

  /// Reads up to max_bytes into an owned chunk. Returns an empty chunk on EOF.
  auto read(size_t max_bytes, CallOptions options = {})
    -> Task<Result<chunk_ptr, Error>>;

  /// Reads all remaining bytes into a string, honoring an optional max_bytes
  /// upper bound.
  auto read_all(Option<uint64_t> max_bytes = None{}, CallOptions options = {})
    -> Task<Result<std::string, Error>>;

private:
  friend class AsyncObjectStore;
  struct State;

  AsyncObjectReader(Box<ObjectReader> reader, std::string location,
                    RetryPolicy retry = RetryPolicy::disabled());

  Arc<State const> state_;
};

/// Non-virtual coroutine bridge over a synchronous ObjectWriter.
///
/// Owns the underlying writer via shared state so detached blocking calls
/// remain memory-safe and dropping an uncommitted writer always aborts.
class AsyncObjectWriter {
public:
  AsyncObjectWriter(AsyncObjectWriter const&) = delete;
  auto operator=(AsyncObjectWriter const&) -> AsyncObjectWriter& = delete;
  AsyncObjectWriter(AsyncObjectWriter&&) = default;
  auto operator=(AsyncObjectWriter&&) -> AsyncObjectWriter& = default;
  ~AsyncObjectWriter() = default;

  auto provider() const -> Provider;

  /// Appends an owned chunk to the uncommitted object.
  auto write(chunk_ptr bytes, CallOptions options = {})
    -> Task<Result<void, Error>>;

  /// Convenience overload moving a string into an owned chunk without copying.
  auto write(std::string bytes, CallOptions options = {})
    -> Task<Result<void, Error>>;

  /// Atomically commits all written bytes.
  auto commit(CallOptions options = {}) -> Task<Result<ObjectInfo, Error>>;

  /// Aborts the uncommitted write and releases staged resources.
  auto abort(CallOptions options = {}) -> Task<Result<void, Error>>;

private:
  friend class AsyncObjectStore;
  struct State;

  AsyncObjectWriter(Box<ObjectWriter> writer, std::string location,
                    RetryPolicy retry = RetryPolicy::disabled());

  Arc<State const> state_;
};

/// Non-virtual coroutine bridge over a synchronous ObjectStore.
///
/// Every method captures the underlying Arc<ObjectStore const> and RetryPolicy
/// eagerly before returning a lazy Task, so destroying a temporary
/// AsyncObjectStore before awaiting its Task is always safe.
class AsyncObjectStore {
public:
  explicit AsyncObjectStore(Arc<ObjectStore const> store,
                            RetryPolicy retry = RetryPolicy::disabled());

  auto store() const -> Arc<ObjectStore const> const&;
  auto retry_policy() const -> RetryPolicy const&;
  auto provider() const -> Provider;
  auto describe(std::string_view key = {}) const -> std::string;

  auto head(std::string key, CallOptions options = {}) const
    -> Task<Result<ObjectInfo, Error>>;

  auto get(std::string key, GetOptions get_options = {},
           CallOptions options = {}) const -> Task<Result<ObjectData, Error>>;

  auto open_read(std::string key, ReadOptions read_options = {},
                 CallOptions options = {}) const
    -> Task<Result<AsyncObjectReader, Error>>;

  auto put(std::string key, chunk_ptr bytes, PutOptions put_options = {},
           CallOptions options = {}) const -> Task<Result<ObjectInfo, Error>>;

  auto put(std::string key, std::string bytes, PutOptions put_options = {},
           CallOptions options = {}) const -> Task<Result<ObjectInfo, Error>>;

  auto open_write(std::string key, WriteOptions write_options = {},
                  CallOptions options = {}) const
    -> Task<Result<AsyncObjectWriter, Error>>;

  auto list(ListOptions list_options = {}, CallOptions options = {}) const
    -> Task<Result<ListPage, Error>>;

  auto list_all(std::string prefix, CallOptions options = {}) const
    -> Task<Result<std::vector<ObjectInfo>, Error>>;

  auto remove(std::string key, CallOptions options = {}) const
    -> Task<Result<void, Error>>;

  auto remove_many(std::vector<std::string> keys,
                   CallOptions options = {}) const -> Task<Result<void, Error>>;

  auto copy(std::string src_key, std::string dst_key,
            CallOptions options = {}) const -> Task<Result<ObjectInfo, Error>>;

private:
  Arc<ObjectStore const> store_;
  RetryPolicy retry_;
};

} // namespace tenzir::storage
