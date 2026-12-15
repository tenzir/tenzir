//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/box.hpp"
#include "tenzir/result.hpp"
#include "tenzir/storage/error.hpp"
#include "tenzir/storage/retry.hpp"
#include "tenzir/storage/types.hpp"

#include <cstddef>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::storage {

/// Options for opening a streaming reader.
struct ReadOptions {
  uint64_t offset = 0;
  Option<Tag> if_match = None{};
  /// Optional retry policy applied to transient per-chunk fetches. None
  /// inherits the enclosing AsyncObjectStore retry policy (or disables retries
  /// on synchronous stores); RetryPolicy::disabled() forces retries off.
  Option<RetryPolicy> retry = None{};
};

/// Options for opening a streaming writer.
struct WriteOptions {
  PutCondition condition = Unconditional{};
  /// Target part or block size for staged uploads. Providers clamp this to
  /// their service bounds (e.g., S3 [5 MiB, 5 GiB], Azure [1 B, 4000 MiB]).
  uint64_t part_size = uint64_t{8} << 20;
  Option<std::string> content_type = None{};
  /// Optional retry policy applied to idempotent part/block uploads and
  /// unconditional commits (never applied to conditional commits). None
  /// inherits the enclosing AsyncObjectStore retry policy (or disables retries
  /// on synchronous stores); RetryPolicy::disabled() forces retries off.
  Option<RetryPolicy> retry = None{};
};

/// Streaming reader over a single object.
class ObjectReader {
public:
  virtual ~ObjectReader() = default;

  /// Returns the storage provider backing this reader.
  virtual auto provider() const -> Provider = 0;

  /// Reads up to buffer.size() bytes into buffer. Returns 0 at end of stream.
  virtual auto
  read(std::span<std::byte> buffer, CallOptions const& options = {})
    -> Result<size_t, Error>
    = 0;

  /// Reads all remaining bytes from this reader, enforcing an optional
  /// max_bytes bound and checking options on every read.
  auto read_all(Option<uint64_t> max_bytes = None{},
                CallOptions const& options = {}) -> Result<std::string, Error>;

  /// Metadata for the object being read.
  virtual auto info() const -> ObjectInfo const& = 0;
};

/// Streaming writer for a single object.
///
/// Destroying an uncommitted writer MUST abort any staged or multipart upload
/// and MUST NEVER finalize or commit the object. After any write() failure,
/// the writer enters a permanently failed state and only abort() is allowed.
class ObjectWriter {
public:
  virtual ~ObjectWriter() = default;

  /// Returns the storage provider backing this writer.
  virtual auto provider() const -> Provider = 0;

  /// Appends bytes to the uncommitted object.
  virtual auto
  write(std::span<std::byte const> bytes, CallOptions const& options = {})
    -> Result<void, Error>
    = 0;

  /// Convenience overload accepting a string view.
  auto write(std::string_view bytes, CallOptions const& options = {})
    -> Result<void, Error>;

  /// Atomically commits all written bytes and returns the resulting object's
  /// metadata. May be called at most once.
  virtual auto commit(CallOptions const& options = {})
    -> Result<ObjectInfo, Error>
    = 0;

  /// Explicitly aborts an uncommitted write and releases staged resources.
  /// Idempotent; safe to retry if a previous abort failed.
  virtual auto abort(CallOptions const& options = {}) -> Result<void, Error>
    = 0;
};

/// Synchronous, thread-safe interface to a single bucket or container.
///
/// Cloud SDK implementations disable internal SDK retries so callers control
/// retries uniformly through RetryPolicy.
class ObjectStore {
public:
  virtual ~ObjectStore() = default;

  /// Returns the backing storage provider.
  virtual auto provider() const -> Provider = 0;

  /// Returns a secret-safe description of key (or the store root if empty).
  virtual auto describe(std::string_view key = {}) const -> std::string = 0;

  /// Fetches metadata for key without transferring object bytes.
  virtual auto head(std::string_view key, CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error>
    = 0;

  /// Reads key according to get_options. Returns ErrorKind::not_modified when
  /// if_none_match matches the current object.
  virtual auto get(std::string_view key, GetOptions const& get_options = {},
                   CallOptions const& options = {}) const
    -> Result<ObjectData, Error>
    = 0;

  /// Opens a streaming reader for key.
  virtual auto
  open_read(std::string_view key, ReadOptions const& read_options = {},
            CallOptions const& options = {}) const
    -> Result<Box<ObjectReader>, Error>
    = 0;

  /// Writes bytes to key subject to put_options.
  virtual auto
  put(std::string_view key, std::span<std::byte const> bytes,
      PutOptions const& put_options = {}, CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error>
    = 0;

  /// Convenience overload accepting a string view.
  auto put(std::string_view key, std::string_view bytes,
           PutOptions const& put_options = {},
           CallOptions const& options = {}) const -> Result<ObjectInfo, Error>;

  /// Opens a streaming writer for key.
  virtual auto
  open_write(std::string_view key, WriteOptions const& write_options = {},
             CallOptions const& options = {}) const
    -> Result<Box<ObjectWriter>, Error>
    = 0;

  /// Lists a single page of objects and common prefixes.
  ///
  /// Empty directory placeholder stubs (Azure HNS hdi_isfolder stubs and
  /// zero-byte keys ending with '/') are omitted consistently across cloud
  /// providers; delimiter listing still reports common prefixes normally.
  virtual auto list(ListOptions const& list_options = {},
                    CallOptions const& options = {}) const
    -> Result<ListPage, Error>
    = 0;

  /// Lists every object matching prefix by iterating across all pages.
  auto list_all(std::string_view prefix, CallOptions const& options = {}) const
    -> Result<std::vector<ObjectInfo>, Error>;

  /// Deletes key. Deleting a missing key succeeds; a missing bucket or
  /// container fails with ErrorKind::bucket_not_found.
  virtual auto
  remove(std::string_view key, CallOptions const& options = {}) const
    -> Result<void, Error>
    = 0;

  /// Deletes multiple keys, using provider batch deletion where supported.
  virtual auto remove_many(std::span<std::string const> keys,
                           CallOptions const& options = {}) const
    -> Result<void, Error>;

  /// Copies src_key to dst_key within this store.
  virtual auto copy(std::string_view src_key, std::string_view dst_key,
                    CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error>
    = 0;
};

/// Service- or account-level storage client owning credentials and a shared
/// connection pool across bucket/container views.
class ObjectStoreClient {
public:
  virtual ~ObjectStoreClient() = default;

  virtual auto provider() const -> Provider = 0;

  /// Returns a lightweight, thread-safe bucket or container view.
  virtual auto bucket(std::string name) const -> Arc<ObjectStore const> = 0;

  /// Copies an object across or within buckets/containers.
  virtual auto copy(std::string_view src_bucket, std::string_view src_key,
                    std::string_view dst_bucket, std::string_view dst_key,
                    CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error>
    = 0;
};

} // namespace tenzir::storage
