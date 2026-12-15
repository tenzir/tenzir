//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/object_store.hpp"

#include "tenzir/si_literals.hpp"
#include "tenzir/storage/detail/error.hpp"
#include "tenzir/try.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <unordered_set>

namespace tenzir::storage {

using namespace si_literals;

auto ObjectReader::read_all(Option<uint64_t> max_bytes,
                            CallOptions const& options)
  -> Result<std::string, Error> {
  auto out = std::string{};
  if (info().size > 0) {
    auto reserve_size = info().size;
    if (max_bytes and reserve_size > *max_bytes) {
      reserve_size = *max_bytes;
    }
    out.reserve(static_cast<size_t>(std::min<uint64_t>(reserve_size, 1_Mi)));
  }
  auto buf = std::array<std::byte, 64_Ki>{};
  while (true) {
    auto to_read = buf.size();
    if (max_bytes) {
      if (out.size() > *max_bytes) {
        return Err{detail::make_error(
          ErrorKind::limit_exceeded, provider(), Op::read,
          detail::sanitize_key(info().key), "object exceeds max_bytes limit")};
      }
      // Read up to 1 byte past max_bytes (with overflow check) so we detect
      // oversize streams without buffering unbounded data.
      auto remaining = *max_bytes - static_cast<uint64_t>(out.size());
      auto probe = remaining < std::numeric_limits<uint64_t>::max()
                     ? remaining + 1
                     : remaining;
      to_read = static_cast<size_t>(std::min<uint64_t>(to_read, probe));
    }
    TRY(auto n, read(std::span{buf.data(), to_read}, options));
    if (n == 0) {
      break;
    }
    if (max_bytes and static_cast<uint64_t>(out.size()) + n > *max_bytes) {
      return Err{detail::make_error(ErrorKind::limit_exceeded, provider(),
                                    Op::read, detail::sanitize_key(info().key),
                                    "object exceeds max_bytes limit")};
    }
    out.append(reinterpret_cast<char const*>(buf.data()), n);
  }
  return out;
}

auto ObjectWriter::write(std::string_view bytes, CallOptions const& options)
  -> Result<void, Error> {
  return write(std::as_bytes(std::span{bytes.data(), bytes.size()}), options);
}

auto ObjectStore::put(std::string_view key, std::string_view bytes,
                      PutOptions const& put_options,
                      CallOptions const& options) const
  -> Result<ObjectInfo, Error> {
  return put(key, std::as_bytes(std::span{bytes.data(), bytes.size()}),
             put_options, options);
}

auto ObjectStore::list_all(std::string_view prefix,
                           CallOptions const& options) const
  -> Result<std::vector<ObjectInfo>, Error> {
  auto result = std::vector<ObjectInfo>{};
  auto list_options = ListOptions{.prefix = std::string{prefix}};
  auto seen_tokens = std::unordered_set<std::string>{};
  while (true) {
    if (is_cancelled(options)) {
      return Err{
        detail::make_cancelled_error(provider(), Op::list, describe(prefix))};
    }
    if (is_expired(options)) {
      return Err{
        detail::make_timeout_error(provider(), Op::list, describe(prefix))};
    }
    TRY(auto page, list(list_options, options));
    result.insert(result.end(), std::make_move_iterator(page.objects.begin()),
                  std::make_move_iterator(page.objects.end()));
    if (not page.next_page_token) {
      break;
    }
    if (page.next_page_token->empty()
        or not seen_tokens.insert(*page.next_page_token).second) {
      return Err{detail::make_error(
        ErrorKind::backend, provider(), Op::list, describe(prefix),
        "listing pagination stalled without advancing token")};
    }
    list_options.page_token = std::move(page.next_page_token);
  }
  return result;
}

auto ObjectStore::remove_many(std::span<std::string const> keys,
                              CallOptions const& options) const
  -> Result<void, Error> {
  if (is_cancelled(options)) {
    return Err{detail::make_cancelled_error(provider(), Op::remove_many,
                                            describe(), false)};
  }
  if (is_expired(options)) {
    return Err{detail::make_timeout_error(provider(), Op::remove_many,
                                          describe(), false)};
  }
  // Validate every key before mutating so invalid input never causes partial
  // deletes.
  for (auto const& key : keys) {
    if (key.empty()) {
      return Err{detail::make_error(ErrorKind::invalid_argument, provider(),
                                    Op::remove_many, describe(),
                                    "object key must not be empty")};
    }
  }
  auto any_deleted = false;
  for (auto const& key : keys) {
    if (is_cancelled(options)) {
      return Err{detail::make_cancelled_error(provider(), Op::remove_many,
                                              describe(key), any_deleted)};
    }
    if (is_expired(options)) {
      return Err{detail::make_timeout_error(provider(), Op::remove_many,
                                            describe(key), any_deleted)};
    }
    auto res = remove(key, options);
    if (res.is_err()) {
      auto err = std::move(res).unwrap_err();
      err.op = Op::remove_many;
      if (any_deleted) {
        err.maybe_applied = true;
      }
      return Err{std::move(err)};
    }
    any_deleted = true;
  }
  return {};
}

} // namespace tenzir::storage
