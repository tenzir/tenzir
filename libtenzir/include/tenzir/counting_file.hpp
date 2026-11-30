//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/detail/narrow.hpp"
#include "tenzir/forwarding_file.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <utility>

namespace tenzir {

/// A file that reports the bytes of every physical read, as opposed to the
/// size of the logical file.
///
/// Reads may happen on any thread, so the callback must be thread-safe, as a
/// captured `Meter` is.
class CountingFile final : public ForwardingFile {
public:
  using Callback = std::function<void(uint64_t bytes)>;

  CountingFile(std::shared_ptr<arrow::io::RandomAccessFile> file,
               Callback on_read)
    : ForwardingFile{std::move(file)}, on_read_{std::move(on_read)} {
  }

  auto Read(int64_t size, void* out) -> arrow::Result<int64_t> override {
    ARROW_ASSIGN_OR_RAISE(auto bytes, ForwardingFile::Read(size, out));
    on_read_(detail::narrow<uint64_t>(bytes));
    return bytes;
  }

  auto Read(int64_t size)
    -> arrow::Result<std::shared_ptr<arrow::Buffer>> override {
    ARROW_ASSIGN_OR_RAISE(auto buffer, ForwardingFile::Read(size));
    count(buffer);
    return buffer;
  }

  auto ReadAt(int64_t offset, int64_t size, void* out)
    -> arrow::Result<int64_t> override {
    ARROW_ASSIGN_OR_RAISE(auto bytes,
                          ForwardingFile::ReadAt(offset, size, out));
    on_read_(detail::narrow<uint64_t>(bytes));
    return bytes;
  }

  auto ReadAt(int64_t offset, int64_t size)
    -> arrow::Result<std::shared_ptr<arrow::Buffer>> override {
    ARROW_ASSIGN_OR_RAISE(auto buffer, ForwardingFile::ReadAt(offset, size));
    count(buffer);
    return buffer;
  }

  auto ReadAsync(arrow::io::IOContext const& ctx, int64_t offset, int64_t size)
    -> arrow::Future<std::shared_ptr<arrow::Buffer>> override {
    return ForwardingFile::ReadAsync(ctx, offset, size)
      .Then([on_read = on_read_](std::shared_ptr<arrow::Buffer> const& buffer) {
        if (buffer) {
          on_read(detail::narrow<uint64_t>(buffer->size()));
        }
        return buffer;
      });
  }

private:
  auto count(std::shared_ptr<arrow::Buffer> const& buffer) -> void {
    if (buffer) {
      on_read_(detail::narrow<uint64_t>(buffer->size()));
    }
  }

  Callback on_read_;
};

} // namespace tenzir
