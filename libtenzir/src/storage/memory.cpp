//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/memory.hpp"

#include "tenzir/storage/detail/error.hpp"
#include "tenzir/try.hpp"

#include <fmt/format.h>

#include <algorithm>
#include <chrono>
#include <cstring>

namespace tenzir::storage {

namespace {

auto check_call(CallOptions const& options, Op op, std::string const& location,
                bool maybe_applied = false) -> Result<void, Error> {
  if (is_cancelled(options)) {
    return Err{detail::make_cancelled_error(Provider::memory, op, location,
                                            maybe_applied)};
  }
  if (is_expired(options)) {
    return Err{detail::make_timeout_error(Provider::memory, op, location,
                                          maybe_applied)};
  }
  return {};
}

class MemoryObjectReader final : public ObjectReader {
public:
  MemoryObjectReader(std::string bytes, ObjectInfo info, size_t offset,
                     std::string location)
    : bytes_{std::move(bytes)},
      info_{std::move(info)},
      offset_{offset},
      location_{std::move(location)} {
  }

  auto provider() const -> Provider override {
    return Provider::memory;
  }

  auto read(std::span<std::byte> buffer, CallOptions const& options)
    -> Result<size_t, Error> override {
    TRY(check_call(options, Op::read, location_));
    if (offset_ >= bytes_.size() or buffer.empty()) {
      return size_t{0};
    }
    auto available = bytes_.size() - offset_;
    auto count = std::min(buffer.size(), available);
    std::memcpy(buffer.data(), bytes_.data() + offset_, count);
    TRY(check_call(options, Op::read, location_));
    offset_ += count;
    return count;
  }

  auto info() const -> ObjectInfo const& override {
    return info_;
  }

private:
  std::string bytes_;
  ObjectInfo info_;
  size_t offset_ = 0;
  std::string location_;
};

} // namespace

auto MemoryObjectStore::make(std::string name) -> Arc<ObjectStore const> {
  return Arc<ObjectStore const>{MemoryObjectStore{std::move(name)}};
}

MemoryObjectStore::MemoryObjectStore(std::string name)
  : state_{std::in_place, std::move(name)} {
}

auto MemoryObjectStore::provider() const -> Provider {
  return Provider::memory;
}

auto MemoryObjectStore::describe(std::string_view key) const -> std::string {
  return detail::make_location(Provider::memory, state_->name, key);
}

auto MemoryObjectStore::head(std::string_view key,
                             CallOptions const& options) const
  -> Result<ObjectInfo, Error> {
  auto loc = describe(key);
  TRY(check_call(options, Op::head, loc));
  if (key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::head, std::move(loc),
                                  "object key must not be empty")};
  }
  auto lock = std::scoped_lock{state_->mutex};
  TRY(check_call(options, Op::head, loc));
  auto it = state_->objects.find(key);
  if (it == state_->objects.end()) {
    return Err{detail::make_error(ErrorKind::not_found, Provider::memory,
                                  Op::head, std::move(loc),
                                  "object not found")};
  }
  return it->second.info;
}

auto MemoryObjectStore::get(std::string_view key, GetOptions const& get_options,
                            CallOptions const& options) const
  -> Result<ObjectData, Error> {
  auto loc = describe(key);
  TRY(check_call(options, Op::get, loc));
  if (key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::get, std::move(loc),
                                  "object key must not be empty")};
  }
  auto lock = std::scoped_lock{state_->mutex};
  TRY(check_call(options, Op::get, loc));
  auto it = state_->objects.find(key);
  if (it == state_->objects.end()) {
    return Err{detail::make_error(ErrorKind::not_found, Provider::memory,
                                  Op::get, std::move(loc), "object not found")};
  }
  auto const& entry = it->second;
  if (get_options.if_match
      and (not entry.info.tag or *entry.info.tag != *get_options.if_match)) {
    return Err{detail::make_error(
      ErrorKind::precondition_failed, Provider::memory, Op::get, std::move(loc),
      "object tag did not match if_match precondition")};
  }
  if (get_options.if_none_match and entry.info.tag
      and *entry.info.tag == *get_options.if_none_match) {
    return Err{detail::make_error(ErrorKind::not_modified, Provider::memory,
                                  Op::get, std::move(loc),
                                  "object not modified")};
  }
  auto start = uint64_t{0};
  auto len = static_cast<uint64_t>(entry.bytes.size());
  if (get_options.range) {
    start = get_options.range->offset;
    auto size = static_cast<uint64_t>(entry.bytes.size());
    if (start > size
        or (start == size and size > 0
            and (not get_options.range->length
                 or *get_options.range->length > 0))) {
      return Err{detail::make_error(
        ErrorKind::invalid_argument, Provider::memory, Op::get, std::move(loc),
        "requested byte range is outside object bounds")};
    }
    auto remaining = size - start;
    len = get_options.range->length
            ? std::min(remaining, *get_options.range->length)
            : remaining;
  }
  if (get_options.max_bytes and len > *get_options.max_bytes) {
    return Err{detail::make_error(ErrorKind::limit_exceeded, Provider::memory,
                                  Op::get, std::move(loc),
                                  "object exceeds max_bytes limit")};
  }
  auto slice
    = entry.bytes.substr(static_cast<size_t>(start), static_cast<size_t>(len));
  TRY(check_call(options, Op::get, loc));
  return ObjectData{.bytes = std::move(slice), .info = entry.info};
}

auto MemoryObjectStore::open_read(std::string_view key,
                                  ReadOptions const& read_options,
                                  CallOptions const& options) const
  -> Result<Box<ObjectReader>, Error> {
  auto loc = describe(key);
  TRY(check_call(options, Op::open_read, loc));
  if (key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::open_read, std::move(loc),
                                  "object key must not be empty")};
  }
  auto lock = std::scoped_lock{state_->mutex};
  TRY(check_call(options, Op::open_read, loc));
  auto it = state_->objects.find(key);
  if (it == state_->objects.end()) {
    return Err{detail::make_error(ErrorKind::not_found, Provider::memory,
                                  Op::open_read, std::move(loc),
                                  "object not found")};
  }
  auto const& entry = it->second;
  if (read_options.if_match
      and (not entry.info.tag or *entry.info.tag != *read_options.if_match)) {
    return Err{detail::make_error(
      ErrorKind::precondition_failed, Provider::memory, Op::open_read,
      std::move(loc), "object tag did not match if_match precondition")};
  }
  if (read_options.offset > entry.bytes.size()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::open_read, std::move(loc),
                                  "read offset exceeds object size")};
  }
  auto bytes = entry.bytes;
  auto info = entry.info;
  TRY(check_call(options, Op::open_read, loc));
  return Box<ObjectReader>::from_non_null(std::make_unique<MemoryObjectReader>(
    std::move(bytes), std::move(info), static_cast<size_t>(read_options.offset),
    std::move(loc)));
}

auto MemoryObjectStore::put_locked(std::string_view key, std::string bytes,
                                   PutOptions const& put_options,
                                   CallOptions const& options, Op op) const
  -> Result<ObjectInfo, Error> {
  auto loc = describe(key);
  TRY(check_call(options, op, loc));
  if (key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  op, std::move(loc),
                                  "object key must not be empty")};
  }
  auto lock = std::scoped_lock{state_->mutex};
  TRY(check_call(options, op, loc));
  auto it = state_->objects.find(key);
  if (is<IfAbsent>(put_options.condition)) {
    if (it != state_->objects.end()) {
      return Err{detail::make_error(ErrorKind::already_exists, Provider::memory,
                                    op, std::move(loc),
                                    "object already exists")};
    }
  } else if (auto const* expected = try_as<IfMatch>(put_options.condition)) {
    if (it == state_->objects.end() or not it->second.info.tag
        or *it->second.info.tag != expected->tag) {
      return Err{detail::make_error(
        ErrorKind::precondition_failed, Provider::memory, op, std::move(loc),
        "object tag did not match if_match precondition")};
    }
  }
  auto tag = Tag{fmt::format("v{}", ++state_->next_version)};
  auto now
    = std::chrono::time_point_cast<duration>(std::chrono::system_clock::now());
  auto info = ObjectInfo{
    .key = std::string{key},
    .size = static_cast<uint64_t>(bytes.size()),
    .tag = std::move(tag),
    .last_modified = now,
    .content_type = put_options.content_type,
  };
  state_->objects.insert_or_assign(
    std::string{key}, Entry{.bytes = std::move(bytes), .info = info});
  return info;
}

auto MemoryObjectStore::put(std::string_view key,
                            std::span<std::byte const> bytes,
                            PutOptions const& put_options,
                            CallOptions const& options) const
  -> Result<ObjectInfo, Error> {
  auto loc = describe(key);
  TRY(check_call(options, Op::put, loc));
  if (key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::put, std::move(loc),
                                  "object key must not be empty")};
  }
  auto data
    = std::string{reinterpret_cast<char const*>(bytes.data()), bytes.size()};
  return put_locked(key, std::move(data), put_options, options, Op::put);
}

auto MemoryObjectStore::open_write(std::string_view key,
                                   WriteOptions const& write_options,
                                   CallOptions const& options) const
  -> Result<Box<ObjectWriter>, Error> {
  auto loc = describe(key);
  TRY(check_call(options, Op::open_write, loc));
  if (key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::open_write, std::move(loc),
                                  "object key must not be empty")};
  }
  class MemoryObjectWriter final : public ObjectWriter {
  public:
    MemoryObjectWriter(Arc<State const> state, std::string key,
                       WriteOptions write_options, std::string location)
      : state_{std::move(state)},
        key_{std::move(key)},
        write_options_{std::move(write_options)},
        location_{std::move(location)} {
    }

    ~MemoryObjectWriter() override {
      // Uncommitted writes are discarded and never finalized.
      buffer_.clear();
    }

    auto provider() const -> Provider override {
      return Provider::memory;
    }

    auto write(std::span<std::byte const> bytes, CallOptions const& opts)
      -> Result<void, Error> override {
      if (closed_ or failed_) {
        return Err{detail::make_error(ErrorKind::invalid_argument,
                                      Provider::memory, Op::write, location_,
                                      "writer is closed or failed")};
      }
      auto checked = check_call(opts, Op::write, location_);
      if (checked.is_err()) {
        failed_ = true;
        return checked;
      }
      auto const prev_size = buffer_.size();
      buffer_.append(reinterpret_cast<char const*>(bytes.data()), bytes.size());
      if (auto post = check_call(opts, Op::write, location_); post.is_err()) {
        buffer_.resize(prev_size);
        failed_ = true;
        return post;
      }
      return {};
    }

    auto commit(CallOptions const& opts) -> Result<ObjectInfo, Error> override {
      if (closed_ or failed_) {
        return Err{detail::make_error(ErrorKind::invalid_argument,
                                      Provider::memory, Op::commit, location_,
                                      "writer is closed or failed")};
      }
      TRY(check_call(opts, Op::commit, location_));
      closed_ = true;
      auto lock = std::scoped_lock{state_->mutex};
      TRY(check_call(opts, Op::commit, location_));
      auto it = state_->objects.find(key_);
      if (is<IfAbsent>(write_options_.condition)) {
        if (it != state_->objects.end()) {
          return Err{detail::make_error(ErrorKind::already_exists,
                                        Provider::memory, Op::commit, location_,
                                        "object already exists")};
        }
      } else if (auto const* expected
                 = try_as<IfMatch>(write_options_.condition)) {
        if (it == state_->objects.end() or not it->second.info.tag
            or *it->second.info.tag != expected->tag) {
          return Err{detail::make_error(
            ErrorKind::precondition_failed, Provider::memory, Op::commit,
            location_, "object tag did not match if_match precondition")};
        }
      }
      auto tag = Tag{fmt::format("v{}", ++state_->next_version)};
      auto now = std::chrono::time_point_cast<duration>(
        std::chrono::system_clock::now());
      auto info = ObjectInfo{
        .key = key_,
        .size = static_cast<uint64_t>(buffer_.size()),
        .tag = std::move(tag),
        .last_modified = now,
        .content_type = write_options_.content_type,
      };
      state_->objects.insert_or_assign(key_, Entry{.bytes = std::move(buffer_),
                                                   .info = info});
      return info;
    }

    auto abort(CallOptions const& opts) -> Result<void, Error> override {
      TENZIR_UNUSED(opts);
      closed_ = true;
      buffer_.clear();
      return {};
    }

  private:
    Arc<State const> state_;
    std::string key_;
    WriteOptions write_options_;
    std::string location_;
    std::string buffer_;
    bool closed_ = false;
    bool failed_ = false;
  };
  return Box<ObjectWriter>::from_non_null(std::make_unique<MemoryObjectWriter>(
    state_, std::string{key}, write_options, std::move(loc)));
}

auto MemoryObjectStore::list(ListOptions const& list_options,
                             CallOptions const& options) const
  -> Result<ListPage, Error> {
  auto loc = describe(list_options.prefix);
  TRY(check_call(options, Op::list, loc));
  auto page = ListPage{};
  if (list_options.max_keys and *list_options.max_keys == 0) {
    return page;
  }
  auto lock = std::scoped_lock{state_->mutex};
  TRY(check_call(options, Op::list, loc));
  auto it = list_options.page_token
              ? state_->objects.upper_bound(*list_options.page_token)
              : state_->objects.lower_bound(list_options.prefix);
  auto const limit = list_options.max_keys;
  auto emitted = uint32_t{0};
  auto last_token = std::string{};
  auto last_common_prefix = std::string{};
  while (it != state_->objects.end()) {
    TRY(check_call(options, Op::list, loc));
    auto const& key = it->first;
    if (not key.starts_with(list_options.prefix)) {
      break;
    }
    auto is_prefix = false;
    auto entry_name = std::string{};
    if (list_options.delimiter and not list_options.delimiter->empty()) {
      auto suffix = std::string_view{key}.substr(list_options.prefix.size());
      auto pos = suffix.find(*list_options.delimiter);
      if (pos != std::string_view::npos) {
        is_prefix = true;
        entry_name = key.substr(0, list_options.prefix.size() + pos
                                     + list_options.delimiter->size());
        if (entry_name == last_common_prefix) {
          ++it;
          continue;
        }
        if (list_options.page_token
            and entry_name <= *list_options.page_token) {
          ++it;
          continue;
        }
      }
    }
    if (limit and emitted >= *limit) {
      page.next_page_token = last_token;
      break;
    }
    if (is_prefix) {
      last_common_prefix = entry_name;
      while (it != state_->objects.end()
             and it->first.starts_with(entry_name)) {
        TRY(check_call(options, Op::list, loc));
        last_token = it->first;
        ++it;
      }
      page.common_prefixes.push_back(std::move(entry_name));
    } else {
      if (detail::is_directory_marker(key, it->second.info.size)) {
        ++it;
        continue;
      }
      last_token = key;
      page.objects.push_back(it->second.info);
      ++it;
    }
    ++emitted;
  }
  return page;
}

auto MemoryObjectStore::remove(std::string_view key,
                               CallOptions const& options) const
  -> Result<void, Error> {
  auto loc = describe(key);
  TRY(check_call(options, Op::remove, loc));
  if (key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::remove, std::move(loc),
                                  "object key must not be empty")};
  }
  auto lock = std::scoped_lock{state_->mutex};
  TRY(check_call(options, Op::remove, loc));
  if (auto it = state_->objects.find(key); it != state_->objects.end()) {
    state_->objects.erase(it);
  }
  return {};
}

auto MemoryObjectStore::remove_many(std::span<std::string const> keys,
                                    CallOptions const& options) const
  -> Result<void, Error> {
  auto const loc = describe();
  TRY(check_call(options, Op::remove_many, loc));
  for (auto const& key : keys) {
    TRY(check_call(options, Op::remove_many, loc));
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument,
                                    Provider::memory, Op::remove_many, loc,
                                    "object key must not be empty")};
    }
  }
  auto lock = std::scoped_lock{state_->mutex};
  auto any_deleted = false;
  for (auto const& key : keys) {
    TRY(check_call(options, Op::remove_many, loc, any_deleted));
    if (state_->objects.erase(key) != 0) {
      any_deleted = true;
    }
  }
  return check_call(options, Op::remove_many, loc, any_deleted);
}

auto MemoryObjectStore::copy(std::string_view src_key, std::string_view dst_key,
                             CallOptions const& options) const
  -> Result<ObjectInfo, Error> {
  auto loc = describe(dst_key);
  TRY(check_call(options, Op::copy, loc));
  if (src_key.empty() or dst_key.empty()) {
    return Err{detail::make_error(ErrorKind::invalid_argument, Provider::memory,
                                  Op::copy, std::move(loc),
                                  "object key must not be empty")};
  }
  auto lock = std::scoped_lock{state_->mutex};
  TRY(check_call(options, Op::copy, loc));
  auto it = state_->objects.find(src_key);
  if (it == state_->objects.end()) {
    return Err{detail::make_error(ErrorKind::not_found, Provider::memory,
                                  Op::copy, describe(src_key),
                                  "source object not found")};
  }
  auto bytes = it->second.bytes;
  auto content_type = it->second.info.content_type;
  // Recheck call controls after materializing the copy and before mutating
  // version state or publishing the destination object.
  TRY(check_call(options, Op::copy, loc));
  auto tag = Tag{fmt::format("v{}", ++state_->next_version)};
  auto now
    = std::chrono::time_point_cast<duration>(std::chrono::system_clock::now());
  auto info = ObjectInfo{
    .key = std::string{dst_key},
    .size = static_cast<uint64_t>(bytes.size()),
    .tag = std::move(tag),
    .last_modified = now,
    .content_type = std::move(content_type),
  };
  state_->objects.insert_or_assign(
    std::string{dst_key}, Entry{.bytes = std::move(bytes), .info = info});
  return info;
}

} // namespace tenzir::storage
