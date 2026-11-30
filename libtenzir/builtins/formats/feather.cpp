//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/option.hpp"

#include <tenzir/arrow_memory_pool.hpp>
#include <tenzir/arrow_table_slice.hpp>
#include <tenzir/arrow_utils.hpp>
#include <tenzir/box.hpp>
#include <tenzir/chunk.hpp>
#include <tenzir/collect.hpp>
#include <tenzir/data.hpp>
#include <tenzir/defaults.hpp>
#include <tenzir/detail/feather.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/error.hpp>
#include <tenzir/fwd.hpp>
#include <tenzir/generator.hpp>
#include <tenzir/make_byte_reader.hpp>
#include <tenzir/metered_push.hpp>
#include <tenzir/nova/arrow_export.hpp>
#include <tenzir/nova/arrow_import.hpp>
#include <tenzir/nova/arrow_metadata.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/pushdown/read.hpp>
#include <tenzir/read_detection.hpp>
#include <tenzir/store.hpp>
#include <tenzir/table_slice.hpp>
#include <tenzir/tql2/plugin.hpp>

#include <arrow/io/memory.h>
#include <arrow/ipc/dictionary.h>
#include <arrow/ipc/feather.h>
#include <arrow/ipc/message.h>
#include <arrow/ipc/reader.h>
#include <arrow/ipc/writer.h>
#include <arrow/record_batch.h>
#include <arrow/table.h>
#include <arrow/util/iterator.h>
#include <arrow/util/key_value_metadata.h>
#include <caf/expected.hpp>

#include <chrono>
#include <deque>
#include <queue>
#include <string_view>

namespace tenzir::plugins::feather {

namespace {

constexpr auto arrow_magic_bytes = std::string_view{"ARROW1"};

template <class DiagnosticBuilder, class DiagnosticHandler>
auto emit_with_location(DiagnosticBuilder&& diag, DiagnosticHandler& dh,
                        location operator_location) -> void {
  if (operator_location and not diag.inner().has_location()) {
    diag.inner().annotations.emplace_back(true, std::string{},
                                          operator_location);
  }
  std::forward<DiagnosticBuilder>(diag).emit(dh);
}

// Partitions written by VAST (supported indefinitely since partition
// version 2, see `config.cpp.in`) carry `VAST:`-prefixed schema metadata
// instead of `TENZIR:`; the type deserialization accepts both prefixes (see
// the prefix parser in `type.cpp`), so envelope detection must as well.

template <class Metadata>
auto has_tenzir_name_metadata(std::shared_ptr<Metadata> const& metadata)
  -> bool {
  return metadata
         and std::ranges::any_of(metadata->keys(), [](std::string const& key) {
               return key == "TENZIR:name:0" or key == "VAST:name:0";
             });
}

template <class Metadata>
auto has_tenzir_metadata(std::shared_ptr<Metadata> const& metadata) -> bool {
  return metadata
         and std::ranges::any_of(metadata->keys(), [](std::string const& key) {
               return key.starts_with("TENZIR:") or key.starts_with("VAST:");
             });
}

auto ensure_tenzir_name_metadata(std::shared_ptr<arrow::RecordBatch> batch)
  -> std::shared_ptr<arrow::RecordBatch> {
  TENZIR_ASSERT(batch);
  auto metadata = batch->schema()->metadata();
  if (has_tenzir_name_metadata(metadata)) {
    return batch;
  }
  auto copy
    = metadata ? metadata->Copy() : std::make_shared<arrow::KeyValueMetadata>();
  copy->Append("TENZIR:name:0", "undefined");
  return batch->ReplaceSchemaMetadata(std::move(copy));
}

auto starts_with_arrow_magic(chunk_ptr const& chunk) -> bool {
  return chunk and chunk->size() >= arrow_magic_bytes.size()
         and std::memcmp(chunk->data(), arrow_magic_bytes.data(),
                         arrow_magic_bytes.size())
               == 0;
}

auto is_store_envelope(std::shared_ptr<arrow::RecordBatch> const& batch)
  -> bool {
  TENZIR_ASSERT(batch);
  auto const& schema = batch->schema();
  if (schema->num_fields() != 2) {
    return false;
  }
  auto const& import_time_field = schema->field(0);
  auto const& event_field = schema->field(1);
  return import_time_field->name() == "import_time"
         and import_time_field->type()->Equals(time_type::to_arrow_type())
         and event_field->name() == "event"
         and event_field->type()->id() == arrow::Type::STRUCT
         and has_tenzir_metadata(event_field->metadata());
}

auto projected_read_options(std::shared_ptr<arrow::Schema> const& schema,
                            Option<std::vector<std::string>> const& projection)
  -> arrow::ipc::IpcReadOptions {
  auto options = arrow_ipc_read_options();
  if (not projection) {
    return options;
  }
  // The store envelope puts all event fields in one struct. Arrow only
  // supports top-level IPC selection, so retain that envelope intact.
  if (schema->num_fields() == 2 and schema->field(0)->name() == "import_time"
      and schema->field(1)->name() == "event"
      and schema->field(1)->type()->id() == arrow::Type::STRUCT
      and has_tenzir_metadata(schema->field(1)->metadata())) {
    return options;
  }
  for (auto i = 0; i < schema->num_fields(); ++i) {
    if (std::ranges::find(*projection, schema->field(i)->name())
        != projection->end()) {
      options.included_fields.push_back(i);
    }
  }
  // An empty selection means "all columns" to Arrow, which conveniently keeps
  // cardinality and missing-field diagnostics when no requested field exists.
  return options;
}

namespace store {

auto derive_import_time(const std::shared_ptr<arrow::Array>& time_col) {
  if (not time_col or time_col->length() == 0) {
    return time{};
  }
  auto const row = time_col->length() - 1;
  if (time_col->IsNull(row)) {
    return time{};
  }
  return *view_at<time_type>(*time_col, row);
}

/// Extract event column from record batch and transform into new record batch.
/// The record batch contains a message envelope with the actual event data
/// alongside Tenzir-related meta data (currently limited to the import time).
/// Message envelope is unwrapped and the metadata, attached to the to-level
/// schema the input record batch is copied to the newly created record batch.
auto unwrap_record_batch(const std::shared_ptr<arrow::RecordBatch>& rb)
  -> std::shared_ptr<arrow::RecordBatch> {
  const auto& event_col = as<arrow::StructArray>(*rb->GetColumnByName("event"));
  auto schema_metadata = rb->schema()->GetFieldByName("event")->metadata();
  auto event_schema
    = arrow::schema(event_col.type()->fields(), std::move(schema_metadata));
  return record_batch_from_struct_array(std::move(event_schema), event_col);
}

/// Create a constant column for the given import time with `rows` rows
auto make_import_time_col(const time& import_time, int64_t rows) {
  auto v = import_time.time_since_epoch().count();
  auto builder = time_type::make_arrow_builder(arrow_memory_pool());
  check(builder->Reserve(rows));
  for (int i = 0; i < rows; ++i) {
    auto status = builder->Append(v);
    TENZIR_ASSERT(status.ok());
  }
  return finish(*builder);
}

/// Wrap a record batch into an event envelope containing the event data
/// as a nested struct alongside metadata as separate columns, containing
/// the `import_time`.
auto wrap_record_batch(const table_slice& slice)
  -> std::shared_ptr<arrow::RecordBatch> {
  auto rb = to_record_batch(slice);
  auto event_array = check(rb->ToStructArray());
  auto time_col = make_import_time_col(slice.import_time(), rb->num_rows());
  auto schema = arrow::schema(
    {arrow::field("import_time", time_type::to_arrow_type()),
     arrow::field("event", event_array->type(), rb->schema()->metadata())});
  auto new_rb
    = arrow::RecordBatch::Make(schema, rb->num_rows(), {time_col, event_array});
  return new_rb;
}

auto import_time_hour(time import_time) {
  return std::chrono::floor<std::chrono::hours>(import_time);
}

/// Decode an Arrow IPC file.
auto decode_ipc_file(chunk_ptr chunk,
                     Option<std::vector<std::string>> projection = {})
  -> caf::expected<
    generator<caf::expected<std::shared_ptr<arrow::RecordBatch>>>> {
  if (not starts_with_arrow_magic(chunk)) {
    return caf::make_error(ec::format_error, "not an Apache Feather v1 or "
                                             "Arrow IPC file");
  }
  auto file = as_arrow_file(std::move(chunk));
  auto options = arrow_ipc_read_options();
  if (projection) {
    auto schema_reader = arrow::ipc::RecordBatchFileReader::Open(file, options);
    if (not schema_reader.ok()) {
      return caf::make_error(ec::format_error,
                             schema_reader.status().ToString());
    }
    options = projected_read_options((*schema_reader)->schema(), projection);
  }
  auto open_reader_result
    = arrow::ipc::RecordBatchFileReader::Open(file, options);
  if (not open_reader_result.ok()) {
    return caf::make_error(ec::format_error,
                           fmt::format("failed to open reader: {}",
                                       open_reader_result.status().ToString()));
  }
  auto reader = open_reader_result.MoveValueUnsafe();
  auto get_generator_result = reader->GetRecordBatchGenerator();
  if (not get_generator_result.ok()) {
    return caf::make_error(
      ec::format_error, fmt::format("failed to get batch generator: {}",
                                    get_generator_result.status().ToString()));
  }
  auto gen = get_generator_result.MoveValueUnsafe();
  return []([[maybe_unused]] auto reader, decltype(gen) gen)
           -> generator<caf::expected<std::shared_ptr<arrow::RecordBatch>>> {
    while (true) {
      auto next = gen();
      if (not next.is_finished()) {
        // TODO: We block the CAF worker thread here. Presumably we are okay
        // with this since work is happening in an Arrow worker thread.
        next.Wait();
      }
      TENZIR_ASSERT(next.is_finished());
      auto result = next.MoveResult();
      if (not result.ok()) {
        co_yield caf::make_error(
          ec::format_error,
          fmt::format("failed to read record batch: {}",
                      result.status().ToStringWithoutContextLines()));
        co_return;
      }
      if (arrow::IsIterationEnd(result)) {
        co_return;
      }
      co_yield result.MoveValueUnsafe();
    }
  }(std::move(reader), std::move(gen));
}

class passive_feather_store final : public passive_store {
public:
  explicit passive_feather_store(bool validate_batches)
    : validate_batches_{validate_batches} {
  }

private:
  [[nodiscard]] auto load(chunk_ptr chunk) -> caf::error override {
    TENZIR_ASSERT(chunk);
    if (auto decode_result = decode_ipc_file(chunk->slice(0, chunk->size()));
        not decode_result) {
      return caf::make_error(ec::format_error,
                             fmt::format("failed to load feather store: {}",
                                         decode_result.error()));
    }
    chunk_ = std::move(chunk);
    schema_.reset();
    num_events_.reset();
    return {};
  }

  [[nodiscard]] auto slices() const
    -> generator<caf::expected<table_slice>> override {
    if (not chunk_) {
      co_return;
    }
    auto decode_result = decode_ipc_file(make_chunk_view());
    if (not decode_result) {
      co_yield caf::make_error(ec::format_error,
                               fmt::format("failed to decode feather store "
                                           "after load: {}",
                                           decode_result.error()));
      co_return;
    }
    auto batches = std::move(*decode_result);
    auto offset = id{};
    auto schema = schema_;
    for (auto it = batches.begin(); it != batches.end(); ++it) {
      auto batch_result = std::move(*it);
      if (not batch_result) {
        co_yield std::move(batch_result.error());
        co_return;
      }
      auto batch = std::move(*batch_result);
      // A damaged store can decode as a valid Arrow IPC file whose batches
      // are not store envelopes (e.g. a missing or non-struct `event`
      // column); `unwrap_record_batch` would dereference the missing column,
      // so validate the envelope shape first.
      if (not is_store_envelope(batch)) {
        co_yield caf::make_error(ec::format_error,
                                 "record batch in feather store is not a "
                                 "valid store envelope");
        co_return;
      }
      // `is_store_envelope` only inspects the schema and `try_from` below
      // only validates the unwrapped `event` batch, so corrupt array data in
      // the envelope itself (e.g. an undersized `import_time` buffer) would
      // still assert in `derive_import_time`. Structurally validate the
      // whole envelope batch before taking it apart.
      auto status
        = validate_batches_ ? batch->ValidateFull() : batch->Validate();
      if (not status.ok()) {
        co_yield caf::make_error(
          ec::format_error,
          fmt::format("record batch in feather store failed validation: {}",
                      status.ToStringWithoutContextLines()));
        co_return;
      }
      auto import_time_column = batch->GetColumnByName("import_time");
      auto slice_result
        = schema ? table_slice::try_from(unwrap_record_batch(batch), *schema)
                 : table_slice::try_from(unwrap_record_batch(batch));
      if (not slice_result) {
        co_yield caf::make_error(ec::format_error,
                                 fmt::format("failed to read record batch: {}",
                                             slice_result.error().message));
        co_return;
      }
      auto slice = std::move(*slice_result);
      if (not schema) {
        schema = slice.schema();
        schema_ = schema;
      }
      slice.offset(offset);
      slice.import_time(derive_import_time(import_time_column));
      offset += slice.rows();
      co_yield std::move(slice);
    }
  }

  [[nodiscard]] auto num_events() const -> caf::expected<uint64_t> override {
    if (not num_events_) {
      auto rows = count_rows();
      if (not rows) {
        return std::move(rows.error());
      }
      num_events_ = *rows;
    }
    return *num_events_;
  }

  [[nodiscard]] auto schema() const -> caf::expected<type> override {
    if (schema_) {
      return *schema_;
    }
    for (const auto& slice : slices()) {
      if (not slice) {
        return slice.error();
      }
      return slice->schema();
    }
    return caf::make_error(ec::format_error,
                           "failed to derive schema from empty feather store");
  }

private:
  [[nodiscard]] auto make_chunk_view() const -> chunk_ptr {
    TENZIR_ASSERT(chunk_);
    return chunk_->slice(0, chunk_->size());
  }

  [[nodiscard]] auto count_rows() const -> caf::expected<uint64_t> {
    auto reader_result = arrow::ipc::RecordBatchFileReader::Open(
      as_arrow_file(make_chunk_view()), arrow_ipc_read_options());
    if (not reader_result.ok()) {
      return caf::make_error(
        ec::format_error,
        fmt::format("failed to open feather store for counting: {}",
                    reader_result.status().ToStringWithoutContextLines()));
    }
    auto reader = reader_result.MoveValueUnsafe();
    auto rows = reader->CountRows();
    if (not rows.ok()) {
      return caf::make_error(
        ec::format_error,
        fmt::format("failed to count rows of feather store: {}",
                    rows.status().ToStringWithoutContextLines()));
    }
    return detail::narrow_cast<uint64_t>(rows.MoveValueUnsafe());
  }

  chunk_ptr chunk_;
  mutable Option<uint64_t> num_events_;
  mutable Option<type> schema_;
  bool validate_batches_ = false;
};

class active_feather_store final : public active_store {
public:
  active_feather_store(int64_t compression_level)
    : compression_level_{compression_level} {
  }

  [[nodiscard]] auto add(std::vector<table_slice> new_slices)
    -> caf::error override {
    for (auto& slice : new_slices) {
      // The index already sets the correct offset for this slice, but in some
      // unit tests we test this component separately, causing incoming table
      // slices not to have an offset at all. We should fix the unit tests
      // properly, but that takes time we did not want to spend when migrating
      // to partition-local ids. -- DL
      if (slice.offset() == invalid_id) {
        slice.offset(num_events_);
      }
      TENZIR_ASSERT(slice.offset() == num_events_);
      num_events_ += slice.rows();
      // Track non-optimally sized batches and rows for rebatching
      if (rebatch_batches_ > 0
          or slice.rows() != defaults::import::table_slice_size) {
        rebatch_batches_ += 1;
        rebatch_rows_ += slice.rows();
      }
      slices_.push_back(std::move(slice));
    }
    // Rebatch when we have too many small slices or enough rows to form a
    // complete slice to avoid memory overhead and doing it later at once.
    auto max_rebatch_batches = size_t{512};
    if (rebatch_batches_ > max_rebatch_batches
        or rebatch_rows_ >= defaults::import::table_slice_size) {
      rebatch();
    }
    return {};
  }

  [[nodiscard]] auto finish() -> caf::expected<chunk_ptr> override {
    rebatch();
    auto record_batches = arrow::RecordBatchVector{};
    record_batches.reserve(slices_.size());
    for (const auto& slice : slices_) {
      record_batches.push_back(wrap_record_batch(slice));
    }
    auto table = ::arrow::Table::FromRecordBatches(record_batches);
    if (not table.ok()) {
      return caf::make_error(ec::system_error, table.status().ToString());
    }
    // Attach origin metadata to the table schema.
    {
      auto metadata = table.ValueUnsafe()->schema()->metadata()
                        ? table.ValueUnsafe()->schema()->metadata()->Copy()
                        : std::make_shared<arrow::KeyValueMetadata>();
      metadata->Append("TENZIR:store:origin", origin());
      table = table.ValueUnsafe()->ReplaceSchemaMetadata(std::move(metadata));
    }
    auto output_stream
      = check(arrow::io::BufferOutputStream::Create(4096, arrow_memory_pool()));
    auto write_properties = arrow::ipc::feather::WriteProperties::Defaults();
    write_properties.compression = arrow::Compression::ZSTD;
    write_properties.compression_level = compression_level_;
    write_properties.chunksize = defaults::import::table_slice_size;
    const auto write_status = ::arrow::ipc::feather::WriteTable(
      *table.ValueUnsafe(), output_stream.get(), write_properties);
    if (not write_status.ok()) {
      return caf::make_error(ec::system_error, write_status.ToString());
    }
    auto buffer = output_stream->Finish();
    if (not buffer.ok()) {
      return caf::make_error(ec::system_error, buffer.status().ToString());
    }
    return chunk::make(buffer.MoveValueUnsafe());
  }

  [[nodiscard]] auto slices() const
    -> generator<caf::expected<table_slice>> override {
    rebatch();
    for (auto& slice : slices_) {
      co_yield slice;
    }
  }

  [[nodiscard]] auto num_events() const -> caf::expected<uint64_t> override {
    return num_events_;
  }

private:
  void rebatch() const {
    auto result = std::vector<table_slice>{};
    auto pending = std::vector<table_slice>{};
    auto flush_pending = [&] {
      if (not pending.empty()) {
        result.push_back(concatenate(std::move(pending)));
        pending = {};
      }
    };
    // Note: We move the slices of down below in order to directly release their
    // memory once they are rebatched.
    for (auto& slice : slices_) {
      if (not pending.empty()
          and import_time_hour(pending.back().import_time())
                != import_time_hour(slice.import_time())) {
        flush_pending();
      }
      // If current slice is exactly target size and we have no pending slices,
      // keep it as-is.
      if (pending.empty()
          and slice.rows() == defaults::import::table_slice_size) {
        result.push_back(std::move(slice));
        continue;
      }
      // Add to pending accumulator
      pending.push_back(std::move(slice));
      // If we've accumulated enough rows, process the batch
      while (rows(pending) >= defaults::import::table_slice_size) {
        auto [lhs, rhs]
          = split(std::move(pending), defaults::import::table_slice_size);
        result.push_back(concatenate(std::move(lhs)));
        pending = std::move(rhs);
      }
    }
    flush_pending();
    if (result.empty()
        or result.back().rows() == defaults::import::table_slice_size) {
      rebatch_batches_ = 0;
      rebatch_rows_ = 0;
    } else {
      rebatch_batches_ = 1;
      rebatch_rows_ = result.back().rows();
    }
    slices_ = std::move(result);
  }

  int64_t compression_level_;
  size_t num_events_ = {};
  mutable std::vector<table_slice> slices_;
  mutable size_t rebatch_batches_ = {};
  mutable size_t rebatch_rows_ = {};
};

/// An Arrow output stream that forwards all writes to a `chunk_sink`.
class chunk_sink_output_stream final : public arrow::io::OutputStream {
public:
  explicit chunk_sink_output_stream(chunk_sink sink) : sink_{std::move(sink)} {
  }

  auto Close() -> arrow::Status override {
    closed_ = true;
    return arrow::Status::OK();
  }

  auto closed() const -> bool override {
    return closed_;
  }

  auto Tell() const -> arrow::Result<int64_t> override {
    return position_;
  }

  auto Write(const void* data, int64_t nbytes) -> arrow::Status override {
    if (auto error
        = sink_(chunk::copy(data, detail::narrow_cast<size_t>(nbytes)));
        error.valid()) {
      return arrow::Status::IOError(fmt::format("{}", error));
    }
    position_ += nbytes;
    return arrow::Status::OK();
  }

private:
  chunk_sink sink_;
  int64_t position_ = 0;
  bool closed_ = false;
};

/// A store writer that streams record batches to a sink as they complete,
/// keeping at most one table slice worth of rows buffered. Produces the same
/// on-disk format as `active_feather_store`, including its rebatching by
/// import-time hour.
class streaming_feather_store final : public store_writer {
public:
  streaming_feather_store(int64_t zstd_compression_level, chunk_sink sink)
    : compression_level_{zstd_compression_level},
      stream_{std::make_shared<chunk_sink_output_stream>(std::move(sink))} {
  }

  [[nodiscard]] auto add(std::vector<table_slice> new_slices)
    -> caf::error override {
    for (auto& slice : new_slices) {
      if (slice.offset() == invalid_id) {
        slice.offset(num_events_);
      }
      TENZIR_ASSERT(slice.offset() == num_events_);
      num_events_ += slice.rows();
      if (not pending_.empty()
          and import_time_hour(pending_.back().import_time())
                != import_time_hour(slice.import_time())) {
        if (auto error = flush_pending(); error.valid()) {
          return error;
        }
      }
      if (pending_.empty()
          and slice.rows() == defaults::import::table_slice_size) {
        if (auto error = write_slice(slice); error.valid()) {
          return error;
        }
        continue;
      }
      pending_.push_back(std::move(slice));
      while (rows(pending_) >= defaults::import::table_slice_size) {
        auto [lhs, rhs]
          = split(std::move(pending_), defaults::import::table_slice_size);
        if (auto error = write_slice(concatenate(std::move(lhs)));
            error.valid()) {
          return error;
        }
        pending_ = std::move(rhs);
      }
    }
    return {};
  }

  [[nodiscard]] auto finish() -> caf::expected<uint64_t> override {
    if (auto error = flush_pending(); error.valid()) {
      return error;
    }
    if (not writer_) {
      return caf::make_error(ec::logic_error,
                             "cannot finish an empty feather store");
    }
    if (auto status = writer_->Close(); not status.ok()) {
      return caf::make_error(ec::system_error, status.ToString());
    }
    if (auto status = stream_->Close(); not status.ok()) {
      return caf::make_error(ec::system_error, status.ToString());
    }
    auto position = stream_->Tell();
    TENZIR_ASSERT(position.ok());
    return detail::narrow_cast<uint64_t>(*position);
  }

private:
  auto flush_pending() -> caf::error {
    if (pending_.empty()) {
      return {};
    }
    auto slice = concatenate(std::move(pending_));
    pending_ = {};
    return write_slice(slice);
  }

  auto write_slice(const table_slice& slice) -> caf::error {
    auto batch = wrap_record_batch(slice);
    if (not writer_) {
      // Attach origin metadata to the schema, mirroring the buffered store.
      auto metadata = batch->schema()->metadata()
                        ? batch->schema()->metadata()->Copy()
                        : std::make_shared<arrow::KeyValueMetadata>();
      metadata->Append("TENZIR:store:origin", origin());
      schema_ = batch->schema()->WithMetadata(std::move(metadata));
      auto options = arrow::ipc::IpcWriteOptions::Defaults();
      auto codec = arrow::util::Codec::Create(arrow::Compression::ZSTD,
                                              compression_level_);
      if (not codec.ok()) {
        return caf::make_error(ec::system_error, codec.status().ToString());
      }
      options.codec = codec.MoveValueUnsafe();
      auto writer = arrow::ipc::MakeFileWriter(stream_, schema_, options);
      if (not writer.ok()) {
        return caf::make_error(ec::system_error, writer.status().ToString());
      }
      writer_ = writer.MoveValueUnsafe();
    }
    if (auto status = writer_->WriteRecordBatch(*batch); not status.ok()) {
      return caf::make_error(ec::format_error,
                             fmt::format("failed to write record batch: {}",
                                         status.ToStringWithoutContextLines()));
    }
    return {};
  }

  int64_t compression_level_;
  size_t num_events_ = 0;
  std::vector<table_slice> pending_ = {};
  std::shared_ptr<chunk_sink_output_stream> stream_;
  std::shared_ptr<arrow::Schema> schema_ = {};
  std::shared_ptr<arrow::ipc::RecordBatchWriter> writer_ = {};
};

} // namespace store

auto make_table_slice(std::shared_ptr<arrow::RecordBatch> batch,
                      diagnostic_handler& dh, location operator_location)
  -> Option<table_slice> {
  // Feather input is externally sourced, so a batch that decodes but fails
  // structural validation is malformed input, not a programming error.
  if (auto status = batch->Validate(); not status.ok()) {
    emit_with_location(diagnostic::error("Feather input contains an invalid "
                                         "record batch")
                         .note("{}", status.ToStringWithoutContextLines()),
                       dh, operator_location);
    return None{};
  }
  if (is_store_envelope(batch)) {
    auto import_time_column = batch->GetColumnByName("import_time");
    auto unwrapped = ensure_tenzir_name_metadata(
      store::unwrap_record_batch(std::move(batch)));
    auto slice = table_slice::try_from(std::move(unwrapped));
    if (not slice) {
      emit_with_location(diagnostic::error("Feather input contains unsupported "
                                           "types")
                           .note("{}", slice.error().message),
                         dh, operator_location);
      return None{};
    }
    slice->import_time(store::derive_import_time(import_time_column));
    return std::move(*slice);
  }
  batch = ensure_tenzir_name_metadata(std::move(batch));
  auto slice = table_slice::try_from(std::move(batch));
  if (not slice) {
    emit_with_location(diagnostic::error("Feather input contains unsupported "
                                         "types")
                         .note("{}", slice.error().message),
                       dh, operator_location);
    return None{};
  }
  return std::move(*slice);
}

class callback_listener : public arrow::ipc::Listener {
public:
  callback_listener() = default;

  auto OnSchemaDecoded(std::shared_ptr<arrow::Schema> schema)
    -> arrow::Status override {
    TENZIR_UNUSED(schema);
    schema_decoded = true;
    return arrow::Status::OK();
  }

  auto OnRecordBatchDecoded(std::shared_ptr<arrow::RecordBatch> record_batch)
    -> arrow::Status override {
    record_batch_buffer.push(std::move(record_batch));
    return arrow::Status::OK();
  }

  std::queue<std::shared_ptr<arrow::RecordBatch>> record_batch_buffer;
  // Whether the current stream's schema has been decoded since the last reset.
  // Distinguishes trailing garbage from a genuinely corrupt new stream.
  bool schema_decoded = false;
};

class feather_options {
public:
  Option<located<int64_t>> compression_level;
  Option<located<std::string>> compression_type;
  Option<located<double>> min_space_savings;

  friend auto inspect(auto& f, feather_options& x) -> bool {
    return f.object(x).fields(f.field("compression_level", x.compression_level),
                              f.field("compression_type", x.compression_type),
                              f.field("min_space_savings",
                                      x.min_space_savings));
  }
};

struct ReadFeatherArgs {
  location operator_location = location::unknown;
  OptimizationArgs<opt::Filter, opt::Limit, opt::Projection> optimization;
};

class ReadFeather final : public Operator<chunk_ptr, nova::Events> {
public:
  explicit ReadFeather(ReadFeatherArgs args)
    : args_{std::move(args)},
      projection_{pushdown::read_projection(args_.optimization.projection,
                                            args_.optimization.filter)},
      remaining_{args_.optimization.limit},
      done_{remaining_ == uint64_t{0}},
      listener_{std::make_shared<Listener>()},
      stream_decoder_{std::in_place, listener_, arrow_ipc_read_options()} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    if (done_) {
      co_return;
    }
    for (auto const& filter : args_.optimization.filter) {
      auto evaluator = co_await nova::Evaluator::make(filter, ctx);
      if (not evaluator) {
        done_ = true;
        co_return;
      }
      filters_.push_back(std::move(*evaluator));
    }
    co_return;
  }

  auto process(chunk_ptr input, Push<nova::Events>& downstream, OpCtx& ctx)
    -> Task<void> override {
    if (done_ or not input or input->size() == 0) {
      co_return;
    }
    ingress_bytes_.add(input->size());
    auto push = IngressPush{downstream, ingress_events_};
    available_ += input->size();
    chunks_.push_back(std::move(input));
    if (mode_ == Mode::undecided) {
      if (available_ < magic.size()) {
        co_return;
      }
      mode_ = starts_with_magic() ? Mode::file : Mode::stream;
    }
    if (mode_ == Mode::stream) {
      co_await parse_available(push, ctx.dh());
    }
  }

  auto finalize(Push<nova::Events>& downstream, OpCtx& ctx)
    -> Task<FinalizeBehavior> override {
    auto push = IngressPush{downstream, ingress_events_};
    if (not done_) {
      if (mode_ == Mode::file) {
        co_await parse_file(push, ctx.dh());
      } else {
        report_trailing(ctx.dh());
      }
    }
    co_return FinalizeBehavior::done;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

  auto snapshot(Serde&) -> void override {
    // IPC files buffer until the footer; streams retain decoder and dictionary
    // state between batches. Neither can resume without this state and the
    // remaining pushed limit, so reject checkpoints until that is supported.
    diagnostic::error("read_feather does not support checkpoints yet")
      .primary(args_.operator_location)
      .throw_();
  }

private:
  enum class Mode {
    undecided,
    stream,
    file,
  };

  struct Listener final : arrow::ipc::Listener,
                          arrow::ipc::MessageDecoderListener {
    auto OnSchemaDecoded(std::shared_ptr<arrow::Schema> input)
      -> arrow::Status override {
      schema = std::move(input);
      return arrow::Status::OK();
    }

    auto OnRecordBatchDecoded(std::shared_ptr<arrow::RecordBatch> batch)
      -> arrow::Status override {
      batches.push_back(std::move(batch));
      return arrow::Status::OK();
    }

    auto OnMessageDecoded(std::unique_ptr<arrow::ipc::Message> message)
      -> arrow::Status override {
      // An empty included_fields means "all" to StreamDecoder. For a genuine
      // zero-column projection, read only record-batch lengths instead. With
      // an empty schema, ReadRecordBatch never loads any column buffers.
      if (message->type() == arrow::ipc::MessageType::DICTIONARY_BATCH) {
        return arrow::Status::OK();
      }
      auto memo = arrow::ipc::DictionaryMemo{};
      ARROW_ASSIGN_OR_RAISE(auto batch,
                            arrow::ipc::ReadRecordBatch(
                              *message, arrow::schema({}, schema->metadata()),
                              &memo, arrow_ipc_read_options()));
      return OnRecordBatchDecoded(std::move(batch));
    }

    std::shared_ptr<arrow::Schema> schema;
    std::deque<std::shared_ptr<arrow::RecordBatch>> batches;
  };

  struct ReadOptions {
    arrow::ipc::IpcReadOptions ipc = arrow_ipc_read_options();
    bool empty_projection = false;
  };

  static auto is_store_envelope(arrow::Schema const& schema) -> bool {
    if (schema.num_fields() != 2) {
      return false;
    }
    auto const& import_time = schema.field(0);
    auto const& event = schema.field(1);
    auto const& metadata = event->metadata();
    return import_time->name() == "import_time"
           and import_time->type()->Equals(time_type::to_arrow_type())
           and event->name() == "event"
           and event->type()->id() == arrow::Type::STRUCT and metadata
           and std::ranges::any_of(metadata->keys(), [](auto const& key) {
                 return key.starts_with("TENZIR:") or key.starts_with("VAST:");
               });
  }

  auto projected_columns(arrow::Schema const& schema) const
    -> std::vector<int> {
    TENZIR_ASSERT(projection_);
    auto columns = std::vector<int>{};
    for (auto i = 0; i < schema.num_fields(); ++i) {
      if (std::ranges::find(*projection_, schema.field(i)->name())
          != projection_->end()) {
        columns.push_back(i);
      }
    }
    return columns;
  }

  auto read_options(arrow::Schema const& schema) const -> ReadOptions {
    auto result = ReadOptions{};
    // IPC selection is top-level only. Unwrap store envelopes before applying
    // the event projection, keeping import-time metadata separate throughout.
    if (projection_ and not is_store_envelope(schema)) {
      result.ipc.included_fields = projected_columns(schema);
      result.empty_projection = result.ipc.included_fields.empty();
    }
    return result;
  }

  auto starts_with_magic() const -> bool {
    auto offset = size_t{0};
    for (auto const& chunk : chunks_) {
      auto size = std::min(chunk->size(), magic.size() - offset);
      if (std::memcmp(chunk->data(), magic.data() + offset, size) != 0) {
        return false;
      }
      offset += size;
      if (offset == magic.size()) {
        return true;
      }
    }
    TENZIR_UNREACHABLE();
  }

  auto take(size_t size) -> chunk_ptr {
    TENZIR_ASSERT(size > 0);
    if (available_ < size) {
      return {};
    }
    available_ -= size;
    if (chunks_.front()->size() == size) {
      auto result = std::move(chunks_.front());
      chunks_.pop_front();
      return result;
    }
    if (chunks_.front()->size() > size) {
      auto result = chunks_.front()->slice(0, size);
      chunks_.front() = chunks_.front()->slice(size);
      return result;
    }
    // Only concatenate fragmented messages once they are complete. Contiguous
    // messages and whole IPC files retain their original input allocation.
    auto parts = std::vector<chunk_ptr>{};
    while (size > 0) {
      auto count = std::min(size, chunks_.front()->size());
      if (count == chunks_.front()->size()) {
        parts.push_back(std::move(chunks_.front()));
        chunks_.pop_front();
      } else {
        parts.push_back(chunks_.front()->slice(0, count));
        chunks_.front() = chunks_.front()->slice(count);
      }
      size -= count;
    }
    return join_chunks(std::move(parts));
  }

  auto next_required_size() const -> size_t {
    auto size = empty_decoder_ ? (*empty_decoder_)->next_required_size()
                               : stream_decoder_->next_required_size();
    return detail::narrow<size_t>(size);
  }

  auto report_error(std::string_view message, diagnostic_handler& dh) -> void {
    diagnostic::error("failed to decode Feather input")
      .primary(args_.operator_location)
      .note("{}", message)
      .emit(dh);
    done_ = true;
  }

  auto report_trailing(diagnostic_handler& dh) const -> void {
    auto size = truncated_bytes_ + available_;
    if (size != 0) {
      diagnostic::warning("truncated Feather input")
        .primary(args_.operator_location)
        .note("discarded {} trailing bytes", size)
        .severity(decoded_once_ ? severity::warning : severity::error)
        .emit(dh);
    }
  }

  auto parse_available(Push<nova::Events>& push, diagnostic_handler& dh)
    -> Task<void> {
    while (not done_) {
      auto required = next_required_size();
      if (required == 0) {
        // Every stream has its own schema and physical projection. Do not let
        // decoder state or column indices leak into a concatenated stream.
        empty_decoder_ = None{};
        listener_->schema.reset();
        stream_decoder_ = Box<arrow::ipc::StreamDecoder>{
          std::in_place, listener_, arrow_ipc_read_options()};
        schema_chunks_.clear();
        truncated_bytes_ = 0;
        continue;
      }
      auto payload = take(required);
      if (not payload) {
        co_return;
      }
      truncated_bytes_ += payload->size();
      if (projection_ and not listener_->schema) {
        schema_chunks_.push_back(payload);
      }
      auto status = empty_decoder_
                      ? (*empty_decoder_)->Consume(as_arrow_buffer(payload))
                      : stream_decoder_->Consume(as_arrow_buffer(payload));
      if (not status.ok()) {
        if (decoded_once_ and not listener_->schema) {
          report_trailing(dh);
          done_ = true;
        } else {
          report_error(status.ToStringWithoutContextLines(), dh);
        }
        co_return;
      }
      if (listener_->schema and not schema_chunks_.empty()) {
        auto options = read_options(*listener_->schema);
        if (options.empty_projection) {
          empty_decoder_.emplace(std::in_place, listener_);
        } else {
          // Replay only the small schema prefix, never batch data, to configure
          // the physical projection before decoding any compressed buffers.
          stream_decoder_ = Box<arrow::ipc::StreamDecoder>{
            std::in_place, listener_, std::move(options.ipc)};
          for (auto const& chunk : schema_chunks_) {
            auto replay = stream_decoder_->Consume(as_arrow_buffer(chunk));
            if (not replay.ok()) {
              report_error(replay.ToStringWithoutContextLines(), dh);
              co_return;
            }
          }
        }
        schema_chunks_.clear();
      }
      if (next_required_size() == 0) {
        truncated_bytes_ = 0;
      }
      while (not listener_->batches.empty()) {
        auto batch = std::move(listener_->batches.front());
        listener_->batches.pop_front();
        decoded_once_ = true;
        truncated_bytes_ = 0;
        co_await emit_batch(std::move(batch), push, dh);
        if (done_) {
          co_return;
        }
      }
    }
  }

  auto make_events(std::shared_ptr<arrow::RecordBatch> batch)
    -> Result<nova::Events, std::string> {
    auto status = batch->Validate();
    if (not status.ok()) {
      return Err{status.ToStringWithoutContextLines()};
    }
    auto import_time = time{};
    auto metadata = batch->schema()->metadata();
    if (is_store_envelope(*batch->schema())) {
      auto const& times = as<arrow::TimestampArray>(*batch->column(0));
      // Preserve the legacy store contract: the last row supplies the import
      // time for the entire batch; a null last row supplies the epoch.
      auto last = times.length() - 1;
      if (last >= 0 and not times.IsNull(last)) {
        import_time = time{duration{times.Value(last)}};
      }
      metadata = batch->schema()->field(1)->metadata();
      auto const& event = as<arrow::StructArray>(*batch->column(1));
      auto flattened = event.Flatten(arrow_memory_pool());
      if (not flattened.ok()) {
        return Err{flattened.status().ToStringWithoutContextLines()};
      }
      batch = arrow::RecordBatch::Make(
        arrow::schema(event.type()->fields(), metadata), event.length(),
        flattened.MoveValueUnsafe());
      if (projection_) {
        auto selected
          = batch->SelectColumns(projected_columns(*batch->schema()));
        if (not selected.ok()) {
          return Err{selected.status().ToStringWithoutContextLines()};
        }
        batch = selected.MoveValueUnsafe();
      }
    }
    auto schema_metadata = nova::ArrowMetadata::from_arrow(
      *arrow::schema({}, metadata), "undefined");
    auto array = batch->ToStructArray();
    if (not array.ok()) {
      return Err{array.status().ToStringWithoutContextLines()};
    }
    // Release the batch before handing the array over so eligible decompressed
    // buffers can move into Nova. Borrowed input bytes still take the safe copy
    // path, as do dictionaries retained by the stream decoder.
    batch.reset();
    TRY(auto imported, nova::import_arrow_array(array.MoveValueUnsafe()));
    auto records = std::move(imported).try_as<nova::Record>();
    TENZIR_ASSERT(records);
    auto length = records->length();
    auto meta = schema_metadata.to_meta(length);
    meta.import_time = nova::Array<nova::Time>{
      nova::storage::ConstantStorage<nova::Time>{length, import_time}};
    return nova::Events{std::move(*records),
                        nova::storage::BitMap{length, true}, std::move(meta)};
  }

  auto emit_batch(std::shared_ptr<arrow::RecordBatch> batch,
                  Push<nova::Events>& push, diagnostic_handler& dh)
    -> Task<void> {
    auto result = make_events(std::move(batch));
    if (not result) {
      report_error(result.unwrap_err(), dh);
      co_return;
    }
    auto events = pushdown::apply_read(std::move(result).unwrap(), filters_,
                                       remaining_, dh);
    if (events.active_count() != 0) {
      co_await push(std::move(events));
    }
    done_ = remaining_ == uint64_t{0};
  }

  auto parse_file(Push<nova::Events>& push, diagnostic_handler& dh)
    -> Task<void> {
    auto file = as_arrow_file(take(available_));
    auto opened
      = arrow::ipc::RecordBatchFileReader::Open(file, arrow_ipc_read_options());
    if (not opened.ok()) {
      report_error(opened.status().ToStringWithoutContextLines(), dh);
      co_return;
    }
    auto reader = opened.MoveValueUnsafe();
    auto options = read_options(*reader->schema());
    if (options.empty_projection) {
      // CountRows reads only IPC metadata, including for compressed or
      // unsupported unrequested columns. Emit bounded, zero-column batches.
      auto count = reader->CountRows();
      if (not count.ok()) {
        report_error(count.status().ToStringWithoutContextLines(), dh);
        co_return;
      }
      if (*count < 0) {
        report_error("negative Feather row count", dh);
        co_return;
      }
      auto schema = arrow::schema({}, reader->schema()->metadata());
      for (auto left = *count; left > 0 and not done_;) {
        auto rows = std::min<int64_t>(left, defaults::import::table_slice_size);
        left -= rows;
        co_await emit_batch(arrow::RecordBatch::Make(schema, rows,
                                                     arrow::ArrayVector{}),
                            push, dh);
      }
    } else {
      if (not options.ipc.included_fields.empty()) {
        opened = arrow::ipc::RecordBatchFileReader::Open(file, options.ipc);
        if (not opened.ok()) {
          report_error(opened.status().ToStringWithoutContextLines(), dh);
          co_return;
        }
        reader = opened.MoveValueUnsafe();
      }
      for (auto i = 0; i < reader->num_record_batches() and not done_; ++i) {
        auto batch = reader->ReadRecordBatch(i);
        if (not batch.ok()) {
          report_error(batch.status().ToStringWithoutContextLines(), dh);
          co_return;
        }
        co_await emit_batch(batch.MoveValueUnsafe(), push, dh);
      }
    }
    done_ = true;
  }

  static constexpr auto magic = std::string_view{"ARROW1"};
  ReadFeatherArgs args_;
  Option<std::vector<std::string>> projection_;
  Option<uint64_t> remaining_;
  bool done_ = false;
  Mode mode_ = Mode::undecided;
  bool decoded_once_ = false;
  size_t truncated_bytes_ = 0;
  std::deque<chunk_ptr> chunks_;
  size_t available_ = 0;
  std::vector<chunk_ptr> schema_chunks_;
  std::shared_ptr<Listener> listener_;
  Box<arrow::ipc::StreamDecoder> stream_decoder_;
  Option<Box<arrow::ipc::MessageDecoder>> empty_decoder_;
  std::vector<nova::Evaluator> filters_;
  Meter ingress_bytes_;
  Meter ingress_events_;
};

namespace legacy {

enum class ReadFeatherMode {
  undecided,
  stream,
  file,
};

class ReadFeather final : public Operator<chunk_ptr, table_slice> {
public:
  explicit ReadFeather(ReadFeatherArgs args)
    : args_{std::move(args)},
      projection_{pushdown::read_projection(args_.optimization.projection,
                                            args_.optimization.filter)},
      remaining_{args_.optimization.limit},
      done_{remaining_ == uint64_t{0}},
      listener_{std::make_shared<callback_listener>()},
      stream_decoder_{std::in_place, listener_, arrow_ipc_read_options()} {
  }

  auto process(chunk_ptr input, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    if (done_) {
      co_return;
    }
    if (mode_ == ReadFeatherMode::file) {
      file_chunks_.push_back(std::move(input));
      co_return;
    }
    append(std::move(input));
    if (mode_ == ReadFeatherMode::undecided) {
      if (available() < arrow_magic_bytes.size()) {
        co_return;
      }
      mode_ = starts_with_arrow_magic(buffer_) ? ReadFeatherMode::file
                                               : ReadFeatherMode::stream;
    }
    if (mode_ == ReadFeatherMode::file) {
      file_chunks_.push_back(buffer_->slice(offset_, available()));
      buffer_ = chunk::make_empty();
      offset_ = 0;
      co_return;
    }
    co_await parse_available(push, ctx);
  }

  auto finalize(Push<table_slice>& push, OpCtx& ctx)
    -> Task<FinalizeBehavior> override {
    if (done_) {
      co_return FinalizeBehavior::done;
    }
    if (mode_ == ReadFeatherMode::file) {
      co_await parse_file(push, ctx);
      co_return FinalizeBehavior::done;
    }
    auto trailing_bytes = truncated_bytes_ + available();
    if (trailing_bytes != 0) {
      emit_with_location(diagnostic::warning("truncated Feather input")
                           .note("discarded {} trailing bytes", trailing_bytes)
                           .severity(decoded_once_ ? severity::warning
                                                   : severity::error),
                         ctx.dh(), args_.operator_location);
    }
    co_return FinalizeBehavior::done;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  auto available() const -> size_t {
    TENZIR_ASSERT(buffer_);
    return buffer_->size() - offset_;
  }

  auto append(chunk_ptr input) -> void {
    TENZIR_ASSERT(buffer_);
    TENZIR_ASSERT(input);
    if (available() == 0) {
      buffer_ = std::move(input);
      offset_ = 0;
      return;
    }
    auto merged_buffer
      = std::make_unique<chunk::value_type[]>(available() + input->size());
    std::memcpy(merged_buffer.get(), buffer_->data() + offset_, available());
    std::memcpy(merged_buffer.get() + available(), input->data(),
                input->size());
    auto merged_buffer_view = std::span<const std::byte>{
      merged_buffer.get(), available() + input->size()};
    buffer_
      = chunk::make(merged_buffer_view,
                    [merged_buffer = std::move(merged_buffer)]() noexcept {
                      static_cast<void>(merged_buffer);
                    });
    offset_ = 0;
  }

  auto take(size_t required_size) -> chunk_ptr {
    if (available() < required_size) {
      return {};
    }
    auto result = buffer_->slice(offset_, required_size);
    offset_ += required_size;
    if (offset_ == buffer_->size()) {
      buffer_ = chunk::make_empty();
      offset_ = 0;
    }
    return result;
  }

  auto parse_available(Push<table_slice>& push, base_ctx ctx) -> Task<void> {
    while (not done_) {
      auto required_size
        = detail::narrow_cast<size_t>(stream_decoder_->next_required_size());
      if (required_size == 0) {
        // The current IPC stream is complete. Reset the decoder so that any
        // concatenated streams still buffered in `buffer_` are decoded too;
        // we only ever feed exactly `required_size` bytes, so their bytes are
        // retained. The next read requests a new stream's magic bytes, and if
        // the input is exhausted the short/empty-payload path below returns.
        stream_decoder_ = Box<arrow::ipc::StreamDecoder>{
          std::in_place, listener_, arrow_ipc_read_options()};
        truncated_bytes_ = 0;
        listener_->schema_decoded = false;
        schema_chunks_.clear();
        continue;
      }
      auto payload = take(required_size);
      if (not payload) {
        co_return;
      }
      truncated_bytes_ += payload->size();
      if (projection_ and not listener_->schema_decoded) {
        schema_chunks_.push_back(payload);
      }
      auto decode_result = stream_decoder_->Consume(as_arrow_buffer(payload));
      if (not decode_result.ok()) {
        if (decoded_once_ and not listener_->schema_decoded) {
          // We already decoded at least one complete stream and the bytes that
          // follow do not even form a valid new stream schema. Treat them as
          // trailing garbage instead of failing hard. Once a new stream's
          // schema has decoded, a later failure is genuine corruption.
          auto trailing_bytes = truncated_bytes_ + available();
          if (trailing_bytes != 0) {
            emit_with_location(diagnostic::warning("truncated Feather input")
                                 .note("discarded {} trailing bytes",
                                       trailing_bytes),
                               ctx, args_.operator_location);
          }
          done_ = true;
          co_return;
        }
        emit_with_location(
          diagnostic::error("failed to decode Feather input")
            .note("{}", decode_result.ToStringWithoutContextLines())
            .note("failed to decode the byte stream into a record batch"),
          ctx, args_.operator_location);
        done_ = true;
        co_return;
      }
      if (listener_->schema_decoded and not schema_chunks_.empty()) {
        // We fed exactly the schema framing, never batch data. Replay this
        // small prefix into a decoder configured for this stream's schema.
        auto options
          = projected_read_options(stream_decoder_->schema(), projection_);
        stream_decoder_ = Box<arrow::ipc::StreamDecoder>{
          std::in_place, listener_, std::move(options)};
        for (auto const& chunk : schema_chunks_) {
          auto status = stream_decoder_->Consume(as_arrow_buffer(chunk));
          if (not status.ok()) {
            emit_with_location(
              diagnostic::error("failed to decode Feather input")
                .note("{}", status.ToStringWithoutContextLines()),
              ctx, args_.operator_location);
            done_ = true;
            co_return;
          }
        }
        schema_chunks_.clear();
      }
      if (stream_decoder_->next_required_size() == 0) {
        truncated_bytes_ = 0;
      }
      while (not listener_->record_batch_buffer.empty()) {
        decoded_once_ = true;
        truncated_bytes_ = 0;
        auto batch = listener_->record_batch_buffer.front();
        listener_->record_batch_buffer.pop();
        auto slice
          = make_table_slice(std::move(batch), ctx, args_.operator_location);
        if (not slice) {
          done_ = true;
          co_return;
        }
        co_await emit_slice(std::move(*slice), push, ctx);
        if (done_) {
          co_return;
        }
      }
    }
  }

  auto emit_slice(table_slice slice, Push<table_slice>& push, base_ctx ctx)
    -> Task<void> {
    slice = pushdown::apply_read(std::move(slice), args_.optimization.filter,
                                 remaining_, ctx);
    if (slice.rows() != 0) {
      co_await push(std::move(slice));
    }
    done_ = remaining_ == uint64_t{0};
  }

  auto parse_file(Push<table_slice>& push, base_ctx ctx) -> Task<void> {
    auto input = join_chunks(std::move(file_chunks_));
    auto batches = store::decode_ipc_file(std::move(input), projection_);
    if (not batches) {
      emit_with_location(diagnostic::error("failed to decode Feather input")
                           .note("{}", batches.error()),
                         ctx, args_.operator_location);
      done_ = true;
      co_return;
    }
    for (auto&& batch_result : *batches) {
      if (not batch_result) {
        emit_with_location(diagnostic::error("failed to decode Feather input")
                             .note("{}", batch_result.error()),
                           ctx, args_.operator_location);
        done_ = true;
        co_return;
      }
      auto batch = std::move(*batch_result);
      auto slice
        = make_table_slice(std::move(batch), ctx, args_.operator_location);
      if (not slice) {
        done_ = true;
        co_return;
      }
      co_await emit_slice(std::move(*slice), push, ctx);
      if (done_) {
        break;
      }
    }
    buffer_ = chunk::make_empty();
    offset_ = 0;
    decoded_once_ = true;
    done_ = true;
  }

  ReadFeatherArgs args_;
  Option<std::vector<std::string>> projection_;
  Option<uint64_t> remaining_;
  std::vector<chunk_ptr> schema_chunks_;
  chunk_ptr buffer_ = chunk::make_empty();
  size_t offset_ = 0;
  size_t truncated_bytes_ = 0;
  bool decoded_once_ = false;
  bool done_ = false;
  ReadFeatherMode mode_ = ReadFeatherMode::undecided;
  std::vector<chunk_ptr> file_chunks_;
  std::shared_ptr<callback_listener> listener_;
  Box<arrow::ipc::StreamDecoder> stream_decoder_;
};

} // namespace legacy

struct WriteFeatherArgs {
  location operator_location = location::unknown;
  Option<located<int64_t>> compression_level;
  Option<located<std::string>> compression_type;
  Option<located<double>> min_space_savings;
};

template <class DiagnosticHandler>
auto make_feather_write_options(WriteFeatherArgs const& args,
                                DiagnosticHandler& dh)
  -> failure_or<arrow::ipc::IpcWriteOptions> {
  auto result = arrow::ipc::IpcWriteOptions::Defaults();
  if (not args.compression_type) {
    if (args.min_space_savings) {
      diagnostic::warning("ignoring min space savings option")
        .note("has no effect without `compression_type`")
        .primary(args.min_space_savings->source)
        .emit(dh);
    }
    if (args.compression_level) {
      diagnostic::warning("ignoring compression level option")
        .note("has no effect without `compression_type`")
        .primary(args.compression_level->source)
        .emit(dh);
    }
    return result;
  }
  if (args.min_space_savings
      and (args.min_space_savings->inner < 0.0
           or args.min_space_savings->inner > 1.0)) {
    diagnostic::error("min space savings must be between 0 and 1")
      .primary(args.min_space_savings->source)
      .emit(dh);
    return failure::promise();
  }
  auto const& compression_type = args.compression_type->inner;
  if (compression_type != "uncompressed" and compression_type != "lz4"
      and compression_type != "zstd") {
    auto parse_result
      = arrow::util::Codec::GetCompressionType(compression_type);
    if (not parse_result.ok()) {
      diagnostic::error("invalid Feather compression type")
        .note("{}", parse_result.status().ToStringWithoutContextLines())
        .note("must be `uncompressed`, `lz4`, or `zstd`")
        .primary(args.compression_type->source)
        .emit(dh);
    } else {
      diagnostic::error("unsupported Feather compression type `{}`",
                        compression_type)
        .note("must be `uncompressed`, `lz4`, or `zstd`")
        .primary(args.compression_type->source)
        .emit(dh);
    }
    return failure::promise();
  }
  auto compression_type_result
    = arrow::util::Codec::GetCompressionType(compression_type);
  TENZIR_ASSERT(compression_type_result.ok());
  auto compression_level = args.compression_level
                             ? args.compression_level->inner
                             : arrow::util::kUseDefaultCompressionLevel;
  auto codec_result = arrow::util::Codec::Create(
    compression_type_result.MoveValueUnsafe(), compression_level);
  if (not codec_result.ok()) {
    auto diagnostic
      = diagnostic::error("failed to create Feather codec")
          .note("{}", codec_result.status().ToStringWithoutContextLines())
          .primary(args.compression_type->source);
    if (args.compression_level) {
      diagnostic
        = std::move(diagnostic).primary(args.compression_level->source);
    }
    std::move(diagnostic).emit(dh);
    return failure::promise();
  }
  result.codec = codec_result.MoveValueUnsafe();
  if (args.min_space_savings) {
    result.min_space_savings = args.min_space_savings->inner;
  }
  return result;
}

class WriteFeather final : public Operator<table_slice, chunk_ptr> {
public:
  explicit WriteFeather(WriteFeatherArgs args) : args_{std::move(args)} {
  }

  auto snapshot(Serde&) -> void override {
    // Emitted IPC bytes depend on the writer's schema and dictionary state,
    // which cannot yet be restored after a checkpoint.
    diagnostic::error("write_feather does not support checkpoints yet")
      .primary(args_.operator_location)
      .throw_();
  }

  auto process(table_slice input, Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<void> override {
    if (done_) {
      co_return;
    }
    if (not writer_) {
      if (not initialize(input.schema(), ctx.dh())) {
        done_ = true;
        co_return;
      }
    } else if (*schema_ != input.schema()) {
      emit_with_location(
        diagnostic::error("`feather` writer does not support heterogeneous "
                          "outputs")
          .note("cannot initialize for schema `{}` after schema `{}`",
                input.schema(), *schema_),
        ctx.dh(), args_.operator_location);
      done_ = true;
      co_return;
    }
    auto has_secrets = false;
    std::tie(has_secrets, input) = replace_secrets(std::move(input));
    if (has_secrets) {
      emit_with_location(diagnostic::warning("`secret` is serialized as text")
                           .note("fields will be `\"***\"`"),
                         ctx.dh(), args_.operator_location);
    }
    auto batch = to_record_batch(input);
    auto validate_status = batch->Validate();
    TENZIR_ASSERT(validate_status.ok(), validate_status.ToString().c_str());
    auto write_status = writer_->WriteRecordBatch(*batch);
    if (not write_status.ok()) {
      emit_with_location(
        diagnostic::error("failed to write Feather record batch")
          .note("{}", write_status.ToStringWithoutContextLines()),
        ctx.dh(), args_.operator_location);
      done_ = true;
      co_return;
    }
    co_await emit_buffer(push, ctx.dh(), true);
  }

  auto finalize(Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<FinalizeBehavior> override {
    if (done_ or not writer_) {
      co_return FinalizeBehavior::done;
    }
    auto close_status = writer_->Close();
    if (not close_status.ok()) {
      emit_with_location(
        diagnostic::error("failed to close Feather output stream")
          .note("{}", close_status.ToStringWithoutContextLines()),
        ctx.dh(), args_.operator_location);
      done_ = true;
      co_return FinalizeBehavior::done;
    }
    co_await emit_buffer(push, ctx.dh(), false);
    co_return FinalizeBehavior::done;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

private:
  auto initialize(type schema, diagnostic_handler& dh) -> bool {
    auto sink_result
      = arrow::io::BufferOutputStream::Create(4096, arrow_memory_pool());
    if (not sink_result.ok()) {
      emit_with_location(
        diagnostic::error("failed to create Feather buffer output stream")
          .note("{}", sink_result.status().ToStringWithoutContextLines()),
        dh, args_.operator_location);
      return false;
    }
    auto write_options = make_feather_write_options(args_, dh);
    if (not write_options) {
      return false;
    }
    auto stream_writer_result = arrow::ipc::MakeStreamWriter(
      sink_result.ValueUnsafe(), schema.to_arrow_schema(), *write_options);
    if (not stream_writer_result.ok()) {
      emit_with_location(
        diagnostic::error("failed to create Feather stream writer")
          .note("{}",
                stream_writer_result.status().ToStringWithoutContextLines()),
        dh, args_.operator_location);
      return false;
    }
    schema_ = std::move(schema);
    sink_ = sink_result.MoveValueUnsafe();
    writer_ = stream_writer_result.MoveValueUnsafe();
    return true;
  }

  auto emit_buffer(Push<chunk_ptr>& push, diagnostic_handler& dh, bool reset)
    -> Task<void> {
    auto buffer_result = sink_->Finish();
    if (not buffer_result.ok()) {
      emit_with_location(
        diagnostic::error("failed to finish Feather output stream")
          .note("{}", buffer_result.status().ToStringWithoutContextLines()),
        dh, args_.operator_location);
      done_ = true;
      co_return;
    }
    auto buffer = buffer_result.MoveValueUnsafe();
    if (buffer->size() > 0) {
      co_await push(chunk::make(std::move(buffer)));
    }
    if (not reset) {
      sink_.reset();
      co_return;
    }
    auto reset_result = sink_->Reset(1024, arrow_memory_pool());
    if (not reset_result.ok()) {
      emit_with_location(
        diagnostic::error("failed to reset Feather output stream")
          .note("{}", reset_result.ToStringWithoutContextLines()),
        dh, args_.operator_location);
      done_ = true;
    }
  }

  WriteFeatherArgs args_;
  Option<type> schema_;
  std::shared_ptr<arrow::io::BufferOutputStream> sink_;
  std::shared_ptr<arrow::ipc::RecordBatchWriter> writer_;
  bool done_ = false;
};

class WriteFeatherEvents final : public Operator<nova::Events, chunk_ptr> {
public:
  explicit WriteFeatherEvents(WriteFeatherArgs args)
    : location_{args.operator_location}, writer_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    egress_events_ = ctx.make_meter(MeterKind::egress_events);
    egress_bytes_ = ctx.make_meter(MeterKind::egress_bytes);
    co_return;
  }

  auto snapshot(Serde& serde) -> void override {
    writer_.snapshot(serde);
  }

  auto state() -> OperatorState override {
    return failed_ ? OperatorState::done : writer_.state();
  }

  auto process(nova::Events input, Push<chunk_ptr>& downstream, OpCtx& ctx)
    -> Task<void> override {
    auto push = EgressPush{downstream, egress_bytes_};
    if (failed_) {
      co_return;
    }
    auto slices = exporter_.add(input, ctx.dh(), location_);
    if (not slices) {
      failed_ = true;
      co_return;
    }
    for (auto& slice : *slices) {
      co_await write(std::move(slice), push, ctx);
      if (writer_.state() == OperatorState::done) {
        co_return;
      }
    }
  }

  auto finalize(Push<chunk_ptr>& downstream, OpCtx& ctx)
    -> Task<FinalizeBehavior> override {
    auto push = EgressPush{downstream, egress_bytes_};
    if (failed_ or writer_.state() == OperatorState::done) {
      co_return FinalizeBehavior::done;
    }
    auto slices = exporter_.finish(ctx.dh(), location_);
    if (not slices) {
      failed_ = true;
      co_return FinalizeBehavior::done;
    }
    for (auto& slice : *slices) {
      co_await write(std::move(slice), push, ctx);
      if (writer_.state() == OperatorState::done) {
        co_return FinalizeBehavior::done;
      }
    }
    co_return co_await writer_.finalize(push, ctx);
  }

private:
  /// Writes `slice`, and counts its rows as egress once they are written.
  auto write(table_slice slice, Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<void> {
    auto const rows = slice.rows();
    co_await writer_.process(std::move(slice), push, ctx);
    if (writer_.state() != OperatorState::done) {
      egress_events_.add(rows);
    }
  }

  location location_;
  nova::ArrowExportBuilder exporter_;
  bool failed_ = false;
  WriteFeather writer_;
  Meter egress_events_;
  Meter egress_bytes_;
};

class plugin final : public virtual store_plugin {
  auto initialize(const record& plugin_config, const record& global_config)
    -> caf::error override {
    TENZIR_UNUSED(plugin_config);
    const auto default_compression_level = int64_t{check(
      arrow::util::Codec::DefaultCompressionLevel(arrow::Compression::ZSTD))};
    compression_level_ = get_or(global_config, "tenzir.zstd-compression-level",
                                default_compression_level);
    TRY(validate_store_batches_,
        try_get_or(global_config, "tenzir.validate-store-batches", false));
    return {};
  }

  auto name() const -> std::string override {
    return "feather";
  }

  [[nodiscard]] auto make_passive_store() const
    -> caf::expected<std::unique_ptr<passive_store>> override {
    return std::make_unique<store::passive_feather_store>(
      validate_store_batches_);
  }

  [[nodiscard]] auto make_active_store() const
    -> caf::expected<std::unique_ptr<active_store>> override {
    return std::make_unique<store::active_feather_store>(compression_level_);
  }

  [[nodiscard]] auto make_store_writer(chunk_sink sink) const
    -> caf::expected<std::unique_ptr<store_writer>> override {
    return std::make_unique<store::streaming_feather_store>(compression_level_,
                                                            std::move(sink));
  }

private:
  int64_t compression_level_ = 0;
  bool validate_store_batches_ = false;
};

class read_plugin final : public virtual operator_factory_plugin,
                          public virtual ReadOperatorPlugin {
public:
  auto name() const -> std::string override {
    return "read_feather";
  }

  auto describe() const -> Description override {
    auto d = Describer<ReadFeatherArgs, legacy::ReadFeather, ReadFeather>{};
    d.operator_location(&ReadFeatherArgs::operator_location);
    d.optimization(&ReadFeatherArgs::optimization);
    return d.without_optimize();
  }

  auto read_properties() const -> read_properties_t override {
    return {
      .extensions = {"feather", "arrow"},
      .mime_types = {"application/vnd.apache.arrow.file"},
    };
  }

  auto read_detection_candidates() const
    -> std::vector<read_detection_candidate> override {
    return {
      read_detection::candidate(
        "read_feather", read_detection::specificity::magic,
        [](read_detection_input input) {
          return read_detection::magic_prefix(input, "ARROW1");
        }),
    };
  }
};

class write_plugin final : public virtual operator_factory_plugin,
                           public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "write_feather";
  }

  auto describe() const -> Description override {
    auto d = Describer<WriteFeatherArgs, WriteFeather, WriteFeatherEvents>{};
    d.operator_location(&WriteFeatherArgs::operator_location);
    auto compression_level
      = d.named("compression_level", &WriteFeatherArgs::compression_level);
    auto compression_type
      = d.named("compression_type", &WriteFeatherArgs::compression_type);
    auto min_space_savings
      = d.named("min_space_savings", &WriteFeatherArgs::min_space_savings);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      auto args = WriteFeatherArgs{};
      args.compression_level = ctx.get(compression_level);
      args.compression_type = ctx.get(compression_type);
      args.min_space_savings = ctx.get(min_space_savings);
      std::ignore = make_feather_write_options(args, ctx);
      return {};
    });
    return d.without_optimize();
  }

  auto write_properties() const -> write_properties_t override {
    return {.extensions = {"feather", "arrow"}};
  }
};

} // namespace

} // namespace tenzir::plugins::feather

TENZIR_REGISTER_PLUGIN(tenzir::plugins::feather::plugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::feather::read_plugin)
TENZIR_REGISTER_PLUGIN(tenzir::plugins::feather::write_plugin)
