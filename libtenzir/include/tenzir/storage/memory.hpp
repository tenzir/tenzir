//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/storage/object_store.hpp"

#include <cstdint>
#include <map>
#include <mutex>
#include <string>

namespace tenzir::storage {

/// Thread-safe, in-memory ObjectStore supporting full conditional, streaming,
/// and paged-listing semantics.
class MemoryObjectStore final : public ObjectStore {
public:
  using ObjectStore::put;

  static auto make(std::string name = "memory") -> Arc<ObjectStore const>;

  explicit MemoryObjectStore(std::string name = "memory");

  auto provider() const -> Provider override;
  auto describe(std::string_view key = {}) const -> std::string override;

  auto head(std::string_view key, CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error> override;

  auto get(std::string_view key, GetOptions const& get_options = {},
           CallOptions const& options = {}) const
    -> Result<ObjectData, Error> override;

  auto open_read(std::string_view key, ReadOptions const& read_options = {},
                 CallOptions const& options = {}) const
    -> Result<Box<ObjectReader>, Error> override;

  auto
  put(std::string_view key, std::span<std::byte const> bytes,
      PutOptions const& put_options = {}, CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error> override;

  auto open_write(std::string_view key, WriteOptions const& write_options = {},
                  CallOptions const& options = {}) const
    -> Result<Box<ObjectWriter>, Error> override;

  auto list(ListOptions const& list_options = {}, CallOptions const& options
                                                  = {}) const
    -> Result<ListPage, Error> override;

  auto remove(std::string_view key, CallOptions const& options = {}) const
    -> Result<void, Error> override;

  auto remove_many(std::span<std::string const> keys, CallOptions const& options
                                                      = {}) const
    -> Result<void, Error> override;

  auto copy(std::string_view src_key, std::string_view dst_key,
            CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error> override;

private:
  struct Entry {
    std::string bytes;
    ObjectInfo info;
  };

  struct State {
    explicit State(std::string n) : name{std::move(n)} {
    }

    std::string name;
    mutable std::mutex mutex;
    mutable std::map<std::string, Entry, std::less<>> objects;
    mutable uint64_t next_version = 0;
  };

  auto put_locked(std::string_view key, std::string bytes,
                  PutOptions const& put_options, CallOptions const& options,
                  Op op) const -> Result<ObjectInfo, Error>;

  Arc<State const> state_;
};

} // namespace tenzir::storage
