//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "parquet/object_random_access_file.hpp"

#include <tenzir/compile_ctx.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/file_handle.hpp>
#include <tenzir/nova/materialize.hpp>
#include <tenzir/nova_flag.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/pipeline.hpp>
#include <tenzir/session.hpp>
#include <tenzir/storage/memory.hpp>
#include <tenzir/test/registry.hpp>
#include <tenzir/test/test.hpp>
#include <tenzir/tql2/parser.hpp>
#include <tenzir/tql2/resolve.hpp>

#include <arrow/api.h>
#include <arrow/io/memory.h>
#include <caf/binary_deserializer.hpp>
#include <caf/binary_serializer.hpp>
#include <folly/coro/BlockingWait.h>
#include <parquet/arrow/writer.h>

#include <cstring>
#include <mutex>
#include <string>
#include <vector>

namespace tenzir::plugins::parquet {
namespace {

/// Wraps a `MemoryObjectStore` and records every ranged `get()` call.
class RecordingObjectStore final : public storage::ObjectStore {
public:
  using storage::ObjectStore::put;

  struct GetCall {
    std::string key;
    Option<storage::ByteRange> range;
    Option<storage::Tag> if_match;
  };

  explicit RecordingObjectStore(Arc<storage::ObjectStore const> inner)
    : inner_{std::move(inner)} {
  }

  auto provider() const -> storage::Provider override {
    return inner_->provider();
  }

  auto describe(std::string_view key) const -> std::string override {
    return inner_->describe(key);
  }

  auto head(std::string_view key, storage::CallOptions const& options) const
    -> Result<storage::ObjectInfo, storage::Error> override {
    return inner_->head(key, options);
  }

  auto get(std::string_view key, storage::GetOptions const& get_options,
           storage::CallOptions const& options) const
    -> Result<storage::ObjectData, storage::Error> override {
    {
      auto lock = std::scoped_lock{mutex_};
      gets_.push_back(GetCall{
        .key = std::string{key},
        .range = get_options.range,
        .if_match = get_options.if_match,
      });
    }
    return inner_->get(key, get_options, options);
  }

  auto open_read(std::string_view key, storage::ReadOptions const& read_options,
                 storage::CallOptions const& options) const
    -> Result<Box<storage::ObjectReader>, storage::Error> override {
    return inner_->open_read(key, read_options, options);
  }

  auto put(std::string_view key, std::span<std::byte const> bytes,
           storage::PutOptions const& put_options,
           storage::CallOptions const& options) const
    -> Result<storage::ObjectInfo, storage::Error> override {
    return inner_->put(key, bytes, put_options, options);
  }

  auto
  open_write(std::string_view key, storage::WriteOptions const& write_options,
             storage::CallOptions const& options) const
    -> Result<Box<storage::ObjectWriter>, storage::Error> override {
    return inner_->open_write(key, write_options, options);
  }

  auto list(storage::ListOptions const& list_options,
            storage::CallOptions const& options) const
    -> Result<storage::ListPage, storage::Error> override {
    return inner_->list(list_options, options);
  }

  auto remove(std::string_view key, storage::CallOptions const& options) const
    -> Result<void, storage::Error> override {
    return inner_->remove(key, options);
  }

  auto copy(std::string_view src_key, std::string_view dst_key,
            storage::CallOptions const& options) const
    -> Result<storage::ObjectInfo, storage::Error> override {
    return inner_->copy(src_key, dst_key, options);
  }

  auto gets() const -> std::vector<GetCall> {
    auto lock = std::scoped_lock{mutex_};
    return gets_;
  }

private:
  Arc<storage::ObjectStore const> inner_;
  mutable std::mutex mutex_;
  mutable std::vector<GetCall> gets_;
};

auto make_test_parquet() -> std::string {
  auto ids = arrow::Int64Builder{};
  auto payloads = arrow::StringBuilder{};
  for (auto i = int64_t{0}; i < 400; ++i) {
    REQUIRE(ids.Append(i).ok());
    auto p = std::string(1024, static_cast<char>('a' + (i % 26)));
    REQUIRE(payloads.Append(p).ok());
  }
  auto table = arrow::Table::Make(arrow::schema({
                                    arrow::field("id", arrow::int64()),
                                    arrow::field("payload", arrow::utf8()),
                                  }),
                                  {ids.Finish().ValueOrDie(),
                                   payloads.Finish().ValueOrDie()});
  auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto builder = ::parquet::WriterProperties::Builder{};
  builder.compression(::parquet::Compression::UNCOMPRESSED)
    ->disable_dictionary();
  REQUIRE(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(),
                                       sink, 100, builder.build())
            .ok());
  auto buf = sink->Finish().ValueOrDie();
  return std::string{reinterpret_cast<char const*>(buf->data()),
                     static_cast<size_t>(buf->size())};
}

class MinimalReaderCtx final : public OpCtx {
public:
  MinimalReaderCtx(diagnostic_handler& dh, registry const& reg)
    : dh_{dh}, reg_{reg} {
  }

  auto actor_system() -> caf::actor_system& override {
    panic("unexpected call");
  }
  auto dh() -> diagnostic_handler& override {
    return dh_;
  }
  auto reg() -> registry const& override {
    return reg_;
  }
  auto resolve_secrets(std::vector<secret_request>)
    -> Task<failure_or<void>> override {
    panic("unexpected call");
  }
  auto spawn_sub(SubKey, ir::Plan, std::vector<MetricsLabel>)
    -> Task<AnySubHandle&> override {
    panic("unexpected call");
  }
  auto get_sub(SubKeyView) -> Option<AnySubHandle&> override {
    return None{};
  }
  auto io_executor() -> folly::Executor::KeepAlive<folly::IOExecutor> override {
    panic("unexpected call");
  }
  auto spawn_task(Task<void>) -> AsyncHandle<void> override {
    panic("unexpected call");
  }
  auto save_checkpoint(chunk_ptr) -> Task<void> override {
    panic("unexpected call");
  }
  auto load_checkpoint() -> Task<chunk_ptr> override {
    panic("unexpected call");
  }
  auto flush() -> Task<void> override {
    panic("unexpected call");
  }
  auto make_counter(MetricsLabel, MetricsDirection, MetricsVisibility,
                    MetricsUnit) -> MetricsCounter override {
    return {};
  }
  auto metrics_receiver() const -> metrics_receiver_actor override {
    return {};
  }
  auto is_hidden() const -> bool override {
    return true;
  }
  auto has_terminal() const -> bool override {
    return false;
  }
  auto checkpoint_settings() const
    -> Option<CheckpointSettings const&> override {
    return None{};
  }

private:
  diagnostic_handler& dh_;
  registry const& reg_;
};

class CollectPush final : public Push<nova::Events> {
public:
  explicit CollectPush(std::vector<nova::Events>& out) : out_{out} {
  }

  auto operator()(nova::Events events) -> Task<void> override {
    out_.push_back(std::move(events));
    co_return;
  }

private:
  std::vector<nova::Events>& out_;
};

TEST("ObjectRandomAccessFile supports ranged sync/async reads, short-read "
     "checks, metrics, and torn-read detection") {
  auto raw = storage::MemoryObjectStore::make("parquet-ra");
  auto store = Arc<RecordingObjectStore const>{std::in_place, raw};
  auto payload = std::string{"0123456789abcdefghijklmnopqrstuvwxyz"};
  auto put_res = store->put("file.bin", std::string_view{payload});
  REQUIRE(put_res.is_ok());
  auto info = put_res.unwrap();
  REQUIRE(info.tag.has_value());
  auto metrics_reg = PipelineMetrics{};
  auto counter = metrics_reg.make_counter(MetricsLabel{"operator", "test"},
                                          MetricsDirection::read,
                                          MetricsVisibility::external_,
                                          MetricsUnit::bytes, "from_s3");
  auto meters_reg = Arc<PipelineMeters>{std::in_place};
  auto op_meters = OperatorMeters{OperatorMeters::Config{
    .registry = meters_reg,
    .connector = "from_s3",
    .labels = {},
  }};
  auto meter = op_meters.make_meter(MeterKind::transport_bytes_in);
  auto file = std::make_shared<ObjectRandomAccessFile>(
    store, info, counter, meter, storage::RetryPolicy::disabled());
  // Size, Seek, Tell, sequential Read.
  auto sz = file->GetSize();
  REQUIRE(sz.ok());
  CHECK_EQUAL(*sz, static_cast<int64_t>(payload.size()));
  CHECK_EQUAL(file->Tell().ValueOrDie(), int64_t{0});
  auto seq = file->Read(10);
  REQUIRE(seq.ok());
  CHECK_EQUAL((*seq)->ToString(), "0123456789");
  CHECK_EQUAL(file->Tell().ValueOrDie(), int64_t{10});
  REQUIRE(file->Seek(20).ok());
  char out_buf[6] = {};
  auto seq2 = file->Read(6, out_buf);
  REQUIRE(seq2.ok());
  CHECK_EQUAL(*seq2, int64_t{6});
  CHECK_EQUAL(std::string_view(out_buf, 6), "klmnop");
  // Positional ReadAt.
  auto at = file->ReadAt(10, 5);
  REQUIRE(at.ok());
  CHECK_EQUAL((*at)->ToString(), "abcde");
  auto expected_gets = size_t{5};
  auto expected_bytes = uint64_t{10 + 6 + 5 + 4 + 4};
  // Arrow 25 allow_short_read semantics on ReadAt and ReadAsync.
#if ARROW_VERSION_MAJOR >= 25
  auto short_ok = file->ReadAt(30, 100, /*allow_short_read=*/true);
  REQUIRE(short_ok.ok());
  CHECK_EQUAL((*short_ok)->ToString(), "uvwxyz");
  ++expected_gets;
  expected_bytes += 6;
  auto short_err = file->ReadAt(30, 100, /*allow_short_read=*/false);
  CHECK(not short_err.ok());
  auto async_short_err = file
                           ->ReadAsync(arrow::io::default_io_context(), 30, 100,
                                       /*allow_short_read=*/false)
                           .result();
  CHECK(not async_short_err.ok());
#endif
  // Concurrent ReadAsync on BlockingExecutor.
  auto f1 = file->ReadAsync(arrow::io::default_io_context(), 0, 4);
  auto f2 = file->ReadAsync(arrow::io::default_io_context(), 10, 4);
  auto r1 = f1.result();
  auto r2 = f2.result();
  REQUIRE(r1.ok());
  REQUIRE(r2.ok());
  CHECK_EQUAL((*r1)->ToString(), "0123");
  CHECK_EQUAL((*r2)->ToString(), "abcd");
  // Verify every get() was pinned to info.tag and credited physical bytes.
  auto gets = store->gets();
  CHECK_EQUAL(gets.size(), expected_gets);
  for (auto const& call : gets) {
    REQUIRE(call.range.has_value());
    REQUIRE(call.if_match.has_value());
    CHECK(*call.if_match == *info.tag);
  }
  auto snaps = metrics_reg.take_snapshot();
  REQUIRE_EQUAL(snaps.size(), size_t{1});
  CHECK_EQUAL(snaps[0].value, expected_bytes);
  auto meter_snaps = meters_reg->take_snapshot();
  REQUIRE_EQUAL(meter_snaps.size(), size_t{1});
  CHECK_EQUAL(meter_snaps[0].value, expected_bytes);
  // Overwrite object -> torn read MUST fail with IOError (precondition_failed).
  auto overwrite = store->put(
    "file.bin", std::string_view{"XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"});
  REQUIRE(overwrite.is_ok());
  auto torn_sync = file->ReadAt(0, 4);
  CHECK(not torn_sync.ok());
  CHECK(torn_sync.status().IsIOError());
  auto torn_async
    = file->ReadAsync(arrow::io::default_io_context(), 0, 4).result();
  CHECK(not torn_async.ok());
  CHECK(torn_async.status().IsIOError());
  // Close rejects subsequent operations.
  REQUIRE(file->Close().ok());
  CHECK(file->closed());
  CHECK(not file->GetSize().ok());
  CHECK(not file->ReadAt(0, 1).ok());
}

TEST("ReadParquetFile scans ObjectFileHandle with range pruning and detects "
     "tag mismatch on checkpoint restore") {
  set_nova_enabled(true);
  auto parquet_bytes = make_test_parquet();
  auto raw = storage::MemoryObjectStore::make("parquet-op");
  auto store = Arc<RecordingObjectStore const>{std::in_place, raw};
  auto put1 = store->put("events.parquet", std::string_view{parquet_bytes});
  REQUIRE(put1.is_ok());
  auto info1 = put1.unwrap();
  auto run_scan = [&](storage::ObjectInfo const& obj_info,
                      Option<caf::byte_buffer> restore_buf) {
    auto dh = collecting_diagnostic_handler{};
    auto const& reg = test::builtin_registry();
    auto sp = session_provider::make(dh, reg);
    auto ast = parse_pipeline_with_location_override(
      "read_parquet", location::unknown, sp.as_session());
    REQUIRE(ast);
    REQUIRE(resolve_entities(*ast, ExternPrelude::empty(), sp.as_session()));
    auto compiled
      = std::move(*ast).compile(compile_ctx::make_root(base_ctx{dh, reg}));
    REQUIRE(compiled);
    auto inst = ir::instantiate(std::move(*compiled), base_ctx{dh, reg});
    REQUIRE(inst);
    auto proj = Option<ir::OptimizeProjection>{ir::OptimizeProjection{}};
    auto expr = parse_expression_with_location_override("id", location::unknown,
                                                        sp.as_session());
    REQUIRE(expr);
    ir::add_to_projection(proj, *ast::field_path::try_from(*expr));
    auto req = ir::OptimizeRequest{};
    req.order = EventOrder::ordered;
    req.projection = std::move(proj);
    auto opt = std::move(*inst)
                 .optimize(std::move(req), ir::OptimizeCtx{.reg = reg})
                 .replacement;
    auto spawned = opt.operators.front()->spawn(tag_v<FileHandle>, reg);
    auto op = std::move(as<Box<Operator<FileHandle, nova::Events>>>(spawned));
    if (restore_buf) {
      auto f = caf::binary_deserializer{
        caf::const_byte_span{restore_buf->data(), restore_buf->size()}};
      REQUIRE(f.begin_object(caf::invalid_type_id, ""));
      auto serde = Serde{f};
      op->snapshot(serde);
      REQUIRE(f.end_object());
    }
    auto ctx = MinimalReaderCtx{dh, reg};
    auto out = std::vector<nova::Events>{};
    auto push = CollectPush{out};
    auto checkpoints = std::vector<caf::byte_buffer>{};
    folly::coro::blockingWait([&]() -> Task<void> {
      co_await op->start(JobId{}, ctx);
      co_await op->process(
        FileHandle{
          .source = ObjectFileHandle{
            .store = store,
            .info = obj_info,
            .bytes_read_counter = {},
            .transport_bytes_in = {},
            .retry = storage::RetryPolicy::disabled(),
          },
          .path = "parquet-op/events.parquet",
          .mtime = obj_info.last_modified,
          .size = static_cast<int64_t>(obj_info.size),
          .tag = obj_info.tag,
        },
        push, ctx);
      auto fin = co_await op->finalize(push, ctx);
      while (fin == FinalizeBehavior::continue_
             and op->state() != OperatorState::done) {
        auto step = co_await op->await_task(dh);
        co_await op->process_task(std::move(step), push, ctx);
        auto buf = caf::byte_buffer{};
        auto f = caf::binary_serializer{buf};
        REQUIRE(f.begin_object(caf::invalid_type_id, ""));
        auto serde = Serde{f};
        op->snapshot(serde);
        REQUIRE(f.end_object());
        checkpoints.push_back(std::move(buf));
      }
    }());
    return std::tuple{std::move(out), std::move(dh).collect(),
                      std::move(checkpoints)};
  };
  auto [events, diags, checkpoints] = run_scan(info1, None{});
  CHECK(diags.empty());
  auto rows = uint64_t{0};
  for (auto const& ev : events) {
    rows += ev.active_count();
  }
  CHECK_EQUAL(rows, uint64_t{400});
  REQUIRE(not checkpoints.empty());
  // Only footer + projected `id` column chunks were read (far less than full
  // ~400 KiB file!).
  auto fetched_bytes = uint64_t{0};
  for (auto const& call : store->gets()) {
    REQUIRE(call.range.has_value());
    REQUIRE(call.range->length.has_value());
    fetched_bytes += *call.range->length;
  }
  CHECK(fetched_bytes < parquet_bytes.size());
  // Overwrite with identical size & bytes -> gets a new `storage::Tag`.
  auto put2 = store->put("events.parquet", std::string_view{parquet_bytes});
  REQUIRE(put2.is_ok());
  auto info2 = put2.unwrap();
  // Match mtime intentionally so ONLY `tag` differs.
  info2.last_modified = info1.last_modified;
  REQUIRE(info2.tag != info1.tag);
  auto [resumed_events, resumed_diags, _] = run_scan(info2, checkpoints[0]);
  CHECK(resumed_events.empty());
  REQUIRE_EQUAL(resumed_diags.size(), size_t{1});
  CHECK_EQUAL(resumed_diags[0].severity, severity::error);
}

} // namespace
} // namespace tenzir::plugins::parquet
