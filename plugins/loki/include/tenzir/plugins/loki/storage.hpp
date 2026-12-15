//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/chunk.hpp"
#include "tenzir/plugins/loki/filter.hpp"
#include "tenzir/plugins/loki/tsdb_index.hpp"

#include <tenzir/arc.hpp>
#include <tenzir/aws_iam.hpp>
#include <tenzir/azure_auth.hpp>
#include <tenzir/option.hpp>
#include <tenzir/result.hpp>
#include <tenzir/si_literals.hpp>
#include <tenzir/storage/object_store.hpp>
#include <tenzir/time.hpp>

#include <folly/CancellationToken.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::plugins::loki {

/// Underlying object storage backend selected by the archive URL.
enum class StorageBackend {
  local,
  s3,
  gcs,
  azure,
};

/// Storage authentication options resolved at operator startup.
struct StorageAuth {
  bool anonymous = false;
  Option<ResolvedAwsIamAuth> aws_iam;
  std::string azure_account_key;
  Option<ResolvedAzureAuth> azure_auth;
};

/// An index file discovered under `<root>/index/<period>/...`.
struct DiscoveredIndexFile {
  std::string period;
  std::string default_tenant; // Empty for multitenant top-level files
  std::string path;
  int64_t size = 0;
  int64_t mtime_ns = 0;
  /// Optional backend version/inode/etag metadata used for cache validation.
  std::string version_tag;
};

/// A chunk object scheduled for fetch and decoding.
struct ChunkTask {
  std::string path;
  /// Physical relative object key (or filename for carved single files).
  std::string key;
  Option<ChunkKey> parsed_key;
  int64_t size = 0;
};

/// Discovered layout of a Loki object-storage archive.
struct ArchiveDiscovery {
  bool single_file = false;
  bool has_index = false;
  std::vector<DiscoveredIndexFile> index_files;
  Option<std::string> delete_requests_path;
  /// Set when `index/delete_requests/` contains ambiguous databases or is a
  /// symlink/inaccessible and cannot be safely inspected.
  Option<std::string> delete_requests_error;
  /// Populated when `has_index` is false (indexless fallback or single file).
  std::vector<ChunkTask> direct_chunks;
  std::vector<std::string> warnings;
};

/// Result of reading an index file (with cache-hit accounting).
struct IndexReadResult {
  std::vector<std::byte> bytes;
  bool from_cache = false;
};

/// Result of reading and opening a validated TSDB index (with cache fallback).
struct OpenedTsdbIndex {
  TsdbIndex index;
  /// Bytes fetched from the underlying archive (0 on validated cache hit).
  uint64_t external_bytes = 0;
  bool from_cache = false;
};

/// Default upper bound on chunks discovered during indexless archive fallback.
inline constexpr auto default_max_direct_chunks = size_t{1'000'000};

/// Default upper bound on entries materialized by a single directory listing.
inline constexpr auto default_max_dir_entries = default_max_direct_chunks;

/// Default upper bound on aggregate bytes materialized across directory
/// listings and discovered index/chunk metadata.
inline constexpr auto default_max_listing_bytes = size_t{256_Mi};

/// Result of reading a chunk object by logical `ChunkKey`.
struct ChunkReadResult {
  std::string physical_key;
  std::vector<std::byte> bytes;
};

/// Opaque POSIX directory-descriptor handle pinning local archive and cache
/// directories for `openat(..., O_NOFOLLOW)` / `renameat(...)` confinement.
struct LocalDirHandle;

/// Read-only storage wrapper for Loki archives (`s3://`, `gs://`, `az://`,
/// `abfs://`, Azure Blob/ADLS `https://`, `file://`, or local filesystem
/// paths).
class ArchiveStorage {
public:
  /// Opens a read-only storage handle for `url`. Non-fatal configuration
  /// warnings (such as an unusable proxy setting) are appended to `warnings`.
  static auto open(std::string_view url, StorageAuth const& auth,
                   Option<std::filesystem::path> cache_dir = None{},
                   std::vector<std::string>* warnings = nullptr)
    -> Result<ArchiveStorage, std::string>;

  auto backend() const noexcept -> StorageBackend {
    return backend_;
  }

  auto root_path() const noexcept -> std::string const& {
    return root_path_;
  }

  auto storage_identity() const noexcept -> std::string const& {
    return storage_identity_;
  }

  /// Joins `relative` onto `root_path()`.
  auto join(std::string_view relative) const -> std::string;

  /// Discovers TSDB index files, delete-requests DB, or direct chunk objects.
  ///
  /// Strictly read-only: never writes, deletes, or mutates storage.
  /// `max_direct_chunks` caps chunks materialized during indexless fallback;
  /// `max_dir_entries` and `max_listing_bytes` bound directory listings and
  /// discovery metadata accumulation.
  auto discover(PushdownConstraints const& constraints,
                bool include_all_periods = false, bool discover_deletes = true,
                folly::CancellationToken const& token = {},
                size_t max_direct_chunks = default_max_direct_chunks,
                size_t max_dir_entries = default_max_dir_entries,
                size_t max_listing_bytes = default_max_listing_bytes) const
    -> Result<ArchiveDiscovery, std::string>;

  /// Reads an entire object into memory, enforcing `max_bytes`, descriptor-
  /// relative local confinement (for `local` backend), and cancellation.
  auto read_object(std::string const& path, size_t max_bytes,
                   folly::CancellationToken const& token = {}) const
    -> Result<std::vector<std::byte>, std::string>;

  /// Resolves and reads a chunk object using backend-appropriate physical key
  /// naming (standard `:`, Loki filesystem base64 tail, or Azure `-`).
  auto read_chunk_for_key(ChunkKey const& key, size_t max_bytes,
                          folly::CancellationToken const& token = {}) const
    -> Result<ChunkReadResult, std::string>;

  /// Reads an index object, serving from and populating the pinned cache
  /// directory if configured and reliable object identity/version is available.
  auto read_index_object(DiscoveredIndexFile const& file, size_t max_bytes,
                         std::vector<std::string>& warnings,
                         folly::CancellationToken const& token = {}) const
    -> Result<IndexReadResult, std::string>;

  /// Opens a TSDB index file with validated cache support: if a cached copy
  /// fails `TsdbIndex::open`, invalidates the corrupt cache entry, warns, and
  /// refetches from origin before healing the cache.
  auto open_tsdb_index(DiscoveredIndexFile const& file, bool verify,
                       size_t max_bytes, std::vector<std::string>& warnings,
                       folly::CancellationToken const& token = {}) const
    -> Result<OpenedTsdbIndex, std::string>;

private:
  auto read_object_pinned(std::string const& path, size_t max_bytes,
                          Option<storage::Tag> if_match,
                          folly::CancellationToken const& token) const
    -> Result<std::vector<std::byte>, std::string>;
  ArchiveStorage(StorageBackend backend,
                 Option<Arc<storage::ObjectStore const>> store,
                 std::shared_ptr<LocalDirHandle> local_handle,
                 std::string bucket, std::string key_prefix,
                 std::string root_path, std::string storage_identity)
    : backend_{backend},
      store_{std::move(store)},
      local_{std::move(local_handle)},
      bucket_{std::move(bucket)},
      key_prefix_{std::move(key_prefix)},
      root_path_{std::move(root_path)},
      storage_identity_{std::move(storage_identity)} {
  }

  auto join_key(std::string_view relative) const -> std::string;
  auto key_from_path(std::string_view path) const -> Option<std::string>;
  auto path_from_key(std::string_view key) const -> std::string;

  auto discover_local(PushdownConstraints const& constraints,
                      bool include_all_periods, bool discover_deletes,
                      folly::CancellationToken const& token,
                      size_t max_direct_chunks, size_t max_dir_entries,
                      size_t max_listing_bytes) const
    -> Result<ArchiveDiscovery, std::string>;

  auto read_local_rel(std::string_view rel, size_t max_bytes,
                      folly::CancellationToken const& token) const
    -> Result<std::vector<std::byte>, std::string>;

  StorageBackend backend_ = StorageBackend::local;
  Option<Arc<storage::ObjectStore const>> store_;
  std::shared_ptr<LocalDirHandle> local_;
  std::string bucket_;
  std::string key_prefix_;
  std::string root_path_;
  std::string storage_identity_;
  /// Cached physical chunk-key candidate index (0..2) once observed.
  mutable std::shared_ptr<std::atomic<int>> preferred_key_style_
    = std::make_shared<std::atomic<int>>(-1);
};

/// Marks the current thread as already executing inside a blocking worker pool
/// so `ArchiveStorage` calls synchronous `ObjectStore` operations directly
/// instead of nesting a second blocking-pool submission.
class ScopedBlockingWorker {
public:
  ScopedBlockingWorker() noexcept;
  ~ScopedBlockingWorker() noexcept;

  ScopedBlockingWorker(ScopedBlockingWorker const&) = delete;
  auto operator=(ScopedBlockingWorker const&) -> ScopedBlockingWorker& = delete;

private:
  bool previous_ = false;
};

/// Extracts the trailing numeric period from a Loki index table name
/// (e.g. `index_19700` -> `("index_", 19700)`), or `None` if not numeric.
auto parse_period_table_name(std::string_view name)
  -> Option<std::pair<std::string_view, int64_t>>;

/// Returns the start timestamp in milliseconds for `table_name` under Loki 4's
/// 24h TSDB periods, or `None` if unparseable or if timestamp calculation
/// overflows `int64_t`.
auto period_table_start_ms(std::string_view table_name) -> Option<int64_t>;

/// Returns true if `table_name` overlaps `[min_ms, max_ms]` under Loki 4's
/// 24h TSDB periods.
auto period_table_overlaps(std::string_view table_name, Option<int64_t> min_ms,
                           Option<int64_t> max_ms) -> bool;

/// Builds a canonical cache identity string for an Azure storage archive from
/// its effective endpoint schemes, authorities, account, and path. Returns an
/// empty string if endpoint identity cannot be reliably established.
auto make_azure_storage_identity(
  std::string_view blob_scheme, std::string_view blob_authority,
  std::string_view account_blob_url, std::string_view dfs_scheme,
  std::string_view dfs_authority, std::string_view account_dfs_url,
  std::string_view account_name, std::string_view path) -> std::string;

/// Returns true if `url` is an Azure Blob or ADLS Gen2 HTTPS URL
/// (`https://<account>.blob.core.windows.net/...` or
/// `https://<account>.dfs.core.windows.net/...`).
auto is_azure_https_url(std::string_view url) -> bool;

/// Computes the 64-character hex index cache key for `file` under
/// `storage_identity`, or returns `None` (bypassing cache) when reliable
/// storage identity or object version metadata is unavailable.
auto compute_index_cache_key(std::string_view storage_identity,
                             DiscoveredIndexFile const& file)
  -> Option<std::string>;

} // namespace tenzir::plugins::loki
