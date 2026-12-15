//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/option.hpp"
#include "tenzir/pipeline_meters.hpp"
#include "tenzir/pipeline_metrics.hpp"
#include "tenzir/storage/object_store.hpp"
#include "tenzir/storage/retry.hpp"
#include "tenzir/storage/types.hpp"
#include "tenzir/time.hpp"
#include "tenzir/variant.hpp"

#include <cstdint>
#include <memory>
#include <string>

namespace arrow::io {
class RandomAccessFile;
} // namespace arrow::io

namespace tenzir {

/// A seekable local (or test-provided) file backed by core `arrow::io`.
struct LocalFileHandle {
  std::shared_ptr<arrow::io::RandomAccessFile> file;
};

/// A seekable object in a `tenzir::storage::ObjectStore`.
///
/// Readers construct a ranged reader (such as `ObjectRandomAccessFile`) from
/// `store` and `info`, pinning range reads to `info.tag` when available and
/// crediting physical read bytes to `bytes_read_counter` and
/// `transport_bytes_in`.
struct ObjectFileHandle {
  Arc<storage::ObjectStore const> store;
  storage::ObjectInfo info;
  MetricsCounter bytes_read_counter;
  Meter transport_bytes_in;
  storage::RetryPolicy retry = storage::RetryPolicy::standard();
};

/// A seekable file, as an element type next to bytes and events.
///
/// File sources hand one handle per file to a subpipeline that accepts it,
/// instead of streaming the file's bytes. Readers of formats that need random
/// access, such as Parquet with its footer, then fetch only what they need.
///
/// The identity fields describe the file that `source` refers to. Readers that
/// checkpoint their position within the file compare them after a restore.
struct FileHandle {
  variant<LocalFileHandle, ObjectFileHandle> source;
  std::string path;
  Option<time> mtime;
  int64_t size = 0;
  Option<storage::Tag> tag = None{};
};

} // namespace tenzir
