//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async/scope.hpp"
#include "tenzir/compile_ctx.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/fs_url_template.hpp"
#include "tenzir/nova/materialize.hpp"
#include "tenzir/nova_flag.hpp"
#include "tenzir/object_store_operator.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/source.hpp"
#include "tenzir/storage/memory.hpp"
#include "tenzir/storage/object_store.hpp"
#include "tenzir/storage_uri.hpp"
#include "tenzir/test/nova.hpp"
#include "tenzir/test/registry.hpp"
#include "tenzir/test/test.hpp"
#include "tenzir/tql2/parser.hpp"
#include "tenzir/tql2/resolve.hpp"

#include <caf/binary_deserializer.hpp>
#include <caf/binary_serializer.hpp>
#include <folly/coro/BlockingWait.h>
#include <sys/stat.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

namespace tenzir {
namespace {

/// Multi-bucket in-memory ObjectStoreClient supporting fault injection
/// (repeated pagination token, failing commit, failing mid-stream read) and
/// recording `open_read`, `copy`, and `remove` calls.
class RecordingMemoryClient final : public storage::ObjectStoreClient {
public:
  struct ReadCall {
    std::string bucket;
    std::string key;
    uint64_t offset = 0;
    Option<storage::Tag> if_match = None{};
  };

  struct CopyCall {
    std::string src_bucket;
    std::string src_key;
    std::string dst_bucket;
    std::string dst_key;
  };

  struct FailingCommitWriter final : public storage::ObjectWriter {
    explicit FailingCommitWriter(std::string loc) : loc_{std::move(loc)} {
    }

    auto provider() const -> storage::Provider override {
      return storage::Provider::memory;
    }

    auto write(std::span<std::byte const>, storage::CallOptions const&)
      -> Result<void, storage::Error> override {
      return {};
    }

    auto commit(storage::CallOptions const&)
      -> Result<storage::ObjectInfo, storage::Error> override {
      return Err{storage::Error{
        .kind = storage::ErrorKind::backend,
        .provider = storage::Provider::memory,
        .op = storage::Op::commit,
        .location = loc_,
        .detail = "simulated commit failure",
      }};
    }

    auto abort(storage::CallOptions const&)
      -> Result<void, storage::Error> override {
      return {};
    }

    std::string loc_;
  };

  class BucketView final : public storage::ObjectStore {
  public:
    BucketView(std::string name, Arc<storage::ObjectStore const> inner,
               RecordingMemoryClient const& owner)
      : name_{std::move(name)}, inner_{std::move(inner)}, owner_{owner} {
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
      return inner_->get(key, get_options, options);
    }

    auto
    open_read(std::string_view key, storage::ReadOptions const& read_options,
              storage::CallOptions const& options) const
      -> Result<Box<storage::ObjectReader>, storage::Error> override {
      {
        auto lock = std::scoped_lock{owner_.mutex_};
        owner_.reads_.push_back(ReadCall{
          .bucket = name_,
          .key = std::string{key},
          .offset = read_options.offset,
          .if_match = read_options.if_match,
        });
      }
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
      if (owner_.fail_commit.load(std::memory_order_acquire)) {
        return Box<storage::ObjectWriter>::from_non_null(
          std::make_unique<FailingCommitWriter>(describe(key)));
      }
      return inner_->open_write(key, write_options, options);
    }

    auto list(storage::ListOptions const& list_options,
              storage::CallOptions const& options) const
      -> Result<storage::ListPage, storage::Error> override {
      if (owner_.repeat_list_token.load(std::memory_order_acquire)) {
        return storage::ListPage{
          .objects = {},
          .common_prefixes = {},
          .next_page_token = std::string{"stuck-token"},
        };
      }
      return inner_->list(list_options, options);
    }

    auto remove(std::string_view key, storage::CallOptions const& options) const
      -> Result<void, storage::Error> override {
      {
        auto lock = std::scoped_lock{owner_.mutex_};
        owner_.removes_.emplace_back(name_, std::string{key});
      }
      return inner_->remove(key, options);
    }

    auto copy(std::string_view src_key, std::string_view dst_key,
              storage::CallOptions const& options) const
      -> Result<storage::ObjectInfo, storage::Error> override {
      {
        auto lock = std::scoped_lock{owner_.mutex_};
        owner_.copies_.push_back(CopyCall{
          .src_bucket = name_,
          .src_key = std::string{src_key},
          .dst_bucket = name_,
          .dst_key = std::string{dst_key},
        });
      }
      return inner_->copy(src_key, dst_key, options);
    }

  private:
    std::string name_;
    Arc<storage::ObjectStore const> inner_;
    RecordingMemoryClient const& owner_;
  };

  mutable std::atomic<bool> fail_commit{false};
  mutable std::atomic<bool> repeat_list_token{false};

  auto provider() const -> storage::Provider override {
    return storage::Provider::memory;
  }

  auto bucket(std::string name) const
    -> Arc<storage::ObjectStore const> override {
    auto raw = raw_bucket(name);
    return Arc<storage::ObjectStore const>::from_non_null(
      std::make_shared<BucketView const>(std::move(name), std::move(raw),
                                         *this));
  }

  auto copy(std::string_view src_bucket, std::string_view src_key,
            std::string_view dst_bucket, std::string_view dst_key,
            storage::CallOptions const& options) const
    -> Result<storage::ObjectInfo, storage::Error> override {
    {
      auto lock = std::scoped_lock{mutex_};
      copies_.push_back(CopyCall{
        .src_bucket = std::string{src_bucket},
        .src_key = std::string{src_key},
        .dst_bucket = std::string{dst_bucket},
        .dst_key = std::string{dst_key},
      });
    }
    auto src = raw_bucket(std::string{src_bucket});
    auto dst = raw_bucket(std::string{dst_bucket});
    auto data = src->get(src_key, {}, options);
    if (data.is_err()) {
      return Err{std::move(data).unwrap_err()};
    }
    return dst->put(dst_key, std::string_view{data.unwrap().bytes}, {},
                    options);
  }

  auto reads() const -> std::vector<ReadCall> {
    auto lock = std::scoped_lock{mutex_};
    return reads_;
  }

  auto copies() const -> std::vector<CopyCall> {
    auto lock = std::scoped_lock{mutex_};
    return copies_;
  }

  auto removes() const -> std::vector<std::pair<std::string, std::string>> {
    auto lock = std::scoped_lock{mutex_};
    return removes_;
  }

private:
  auto raw_bucket(std::string const& name) const
    -> Arc<storage::ObjectStore const> {
    auto lock = std::scoped_lock{mutex_};
    if (auto it = buckets_.find(name); it != buckets_.end()) {
      return it->second;
    }
    auto store = storage::MemoryObjectStore::make(name);
    buckets_.emplace(name, store);
    return store;
  }

  mutable std::mutex mutex_;
  mutable std::map<std::string, Arc<storage::ObjectStore const>> buckets_;
  mutable std::vector<ReadCall> reads_;
  mutable std::vector<CopyCall> copies_;
  mutable std::vector<std::pair<std::string, std::string>> removes_;
};

class MemorySourceOperator final
  : public FromObjectStoreOperator<nova::Events> {
public:
  MemorySourceOperator(FromObjectStoreArgs args,
                       Arc<storage::ObjectStoreClient const> client,
                       std::string bucket, std::string path)
    : FromObjectStoreOperator<nova::Events>{std::move(args)},
      client_{std::move(client)},
      bucket_{std::move(bucket)},
      path_{std::move(path)} {
  }

protected:
  auto open_target(OpCtx&) -> Task<failure_or<SourceTarget>> override {
    co_return SourceTarget{CloudSourceTarget{
      .client = client_,
      .bucket = bucket_,
      .path = path_,
      .retry = storage::RetryPolicy::disabled(),
    }};
  }

private:
  Arc<storage::ObjectStoreClient const> client_;
  std::string bucket_;
  std::string path_;
};

class LocalTestSourceOperator final
  : public FromObjectStoreOperator<nova::Events> {
public:
  LocalTestSourceOperator(FromObjectStoreArgs args, std::string path,
                          bool mmap = false)
    : FromObjectStoreOperator<nova::Events>{std::move(args)},
      path_{std::move(path)},
      mmap_{mmap} {
  }

protected:
  auto open_target(OpCtx&) -> Task<failure_or<SourceTarget>> override {
    co_return SourceTarget{LocalSourceTarget{.path = path_, .mmap = mmap_}};
  }

private:
  std::string path_;
  bool mmap_ = false;
};

class MemorySinkOperator final : public ToObjectStoreOperator<nova::Events> {
public:
  MemorySinkOperator(ToObjectStoreArgs args,
                     Arc<storage::ObjectStoreClient const> client,
                     std::string bucket, std::string path)
    : ToObjectStoreOperator<nova::Events>{std::move(args)},
      client_{std::move(client)},
      bucket_{std::move(bucket)},
      path_{std::move(path)} {
  }

protected:
  auto resolve_url(OpCtx&) -> Task<failure_or<std::string>> override {
    co_return path_;
  }

  auto open_target(std::string const& url, diagnostic_handler&)
    -> Task<failure_or<SinkTarget>> override {
    co_return SinkTarget{CloudSinkTarget{
      .client = client_,
      .bucket = bucket_,
      .path = url,
      .retry = storage::RetryPolicy::disabled(),
    }};
  }

private:
  Arc<storage::ObjectStoreClient const> client_;
  std::string bucket_;
  std::string path_;
};

template <class T>
auto save_checkpoint(T& state) -> caf::byte_buffer {
  auto buffer = caf::byte_buffer{};
  auto f = caf::binary_serializer{buffer};
  REQUIRE(f.begin_object(caf::invalid_type_id, ""));
  auto serde = Serde{f};
  state.snapshot(serde);
  REQUIRE(f.end_object());
  return buffer;
}

template <class T>
auto load_checkpoint(T& state, caf::byte_buffer const& buffer) -> void {
  auto f = caf::binary_deserializer{
    caf::const_byte_span{buffer.data(), buffer.size()}};
  REQUIRE(f.begin_object(caf::invalid_type_id, ""));
  auto serde = Serde{f};
  state.snapshot(serde);
  REQUIRE(f.end_object());
}

auto compile_subpipeline(std::string_view src, diagnostic_handler& dh,
                         registry const& reg) -> located<ir::pipeline> {
  auto sp = session_provider::make(dh, reg);
  auto ast = parse_pipeline_with_location_override(src, location::unknown,
                                                   sp.as_session());
  REQUIRE(ast);
  REQUIRE(resolve_entities(*ast, ExternPrelude::empty(), sp.as_session()));
  auto compiled
    = std::move(*ast).compile(compile_ctx::make_root(base_ctx{dh, reg}));
  REQUIRE(compiled);
  return located{std::move(*compiled), location::unknown};
}

class BasicOpCtx final : public test::NovaOpCtx {
public:
  BasicOpCtx(diagnostic_handler& dh, registry const& reg, AsyncScope& scope)
    : test::NovaOpCtx{dh, reg}, scope_{scope} {
  }

  auto make_counter(MetricsLabel, MetricsDirection, MetricsVisibility,
                    MetricsUnit) -> MetricsCounter override {
    return MetricsCounter{};
  }

  auto spawn_task(Task<void> task) -> AsyncHandle<void> override {
    return scope_.spawn(std::move(task));
  }

  auto spawn_sub(SubKey, ir::Plan, std::vector<MetricsLabel>)
    -> Task<AnySubHandle&> override {
    sub_handle_.emplace(std::in_place_type<SubHandle<chunk_ptr>>,
                        *reinterpret_cast<SubPipeline*>(this));
    co_return *sub_handle_;
  }

  auto get_sub(SubKeyView) -> Option<AnySubHandle&> override {
    return None{};
  }

  AsyncScope& scope_;
  Option<AnySubHandle> sub_handle_;
};

struct NullEventsPush final : Push<nova::Events> {
  auto operator()(nova::Events) -> Task<void> override {
    co_return;
  }
};

struct LegacyFromArrowFsV0Checkpoint {
  bool scan_complete = true;
  std::deque<TrackedFile> pending;
  Option<ActiveFile> processing;
  uint64_t next_file_id = 1;
  std::vector<std::string> cleanup_pending;
  SeenFileSet previous;

  auto snapshot(Serde& serde) -> void {
    serde("scan_complete_", scan_complete);
    serde("pending_", pending);
    serde("processing_", processing);
    serde("next_file_id_", next_file_id);
    serde("cleanup_pending_", cleanup_pending);
    serde("previous_", previous);
  }
};

struct SeenTagEntry {
  std::string path;
  Option<time> mtime;
  int64_t size = 0;
  std::string tag;

  friend auto inspect(auto& f, SeenTagEntry& x) -> bool {
    return f.object(x).fields(f.field("path", x.path),
                              f.field("mtime", x.mtime),
                              f.field("size", x.size), f.field("tag", x.tag));
  }
};

struct DirectCheckpointState {
  bool scan_complete = true;
  std::deque<TrackedFile> pending;
  Option<ActiveFile> processing;
  uint64_t next_file_id = 1;
  std::vector<CleanupEntry> cleanup_pending;
  SeenFileSet previous;

  auto snapshot(Serde& serde) -> void {
    serde("scan_complete_", scan_complete);
    serde("pending_", pending);
    serde("processing_", processing);
    serde("next_file_id_", next_file_id);
    auto legacy_cleanup_paths = std::vector<std::string>{};
    for (auto const& entry : cleanup_pending) {
      legacy_cleanup_paths.push_back(entry.path);
    }
    serde("cleanup_pending_", legacy_cleanup_paths);
    serde("previous_", previous);
    auto ext_version = uint32_t{1};
    serde("ext_version", ext_version);
    auto pending_tags = std::vector<Option<std::string>>{};
    for (auto const& file : pending) {
      pending_tags.push_back(
        file.tag ? Option<std::string>{std::string{file.tag->value()}}
                 : None{});
    }
    auto processing_tag
      = processing and processing->file.tag
          ? Option<std::string>{std::string{processing->file.tag->value()}}
          : Option<std::string>{None{}};
    auto previous_tags = std::vector<SeenTagEntry>{};
    for (auto const& file : previous) {
      if (file.tag) {
        previous_tags.push_back(SeenTagEntry{
          .path = file.path,
          .mtime = file.mtime,
          .size = file.size,
          .tag = std::string{file.tag->value()},
        });
      }
    }
    serde("pending_tags_", pending_tags);
    serde("processing_tag_", processing_tag);
    serde("previous_tags_", previous_tags);
    serde("cleanup_entries_", cleanup_pending);
  }
};

TEST("legacy FromArrowFsOperator v0 binary checkpoints deserialize cleanly "
     "without field shifts") {
  set_nova_enabled(true);
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  auto put1 = client->bucket("src")->put(
    "events.ndjson", std::string_view{"{\"a\":1}\n{\"a\":2}\n"});
  REQUIRE(put1.is_ok());
  auto info1 = put1.unwrap();
  REQUIRE(client->bucket("src")
            ->put("stale.ndjson", std::string_view{"{\"old\":true}\n"})
            .is_ok());
  auto const offset = int64_t{8};
  auto legacy = LegacyFromArrowFsV0Checkpoint{
    .scan_complete = true,
    .pending = {TrackedFile{
      .path = "src/queued.ndjson",
      .mtime = info1.last_modified,
      .size = 10,
      .offset = 0,
      .file_id = 2,
    }},
    .processing = ActiveFile{
      .file = TrackedFile{
        .path = "src/events.ndjson",
        .mtime = info1.last_modified,
        .size = static_cast<int64_t>(info1.size),
        .offset = offset,
        .file_id = 1,
      },
    },
    .next_file_id = 3,
    .cleanup_pending = {"src/stale.ndjson"},
    .previous = {SeenFile{"src/old.ndjson", info1.last_modified, 42}},
  };
  auto legacy_bytes = save_checkpoint(legacy);
  auto dh = collecting_diagnostic_handler{};
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{std::string{"s3://src/events.ndjson"}, location::unknown}}},
    .watch = None{},
    .remove = location::unknown,
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_ndjson", dh, reg),
    .file_info = let_id{1},
  };
  auto op
    = MemorySourceOperator{std::move(args), client, "src", "src/events.ndjson"};
  // Must load exact legacy v0 binary layout cleanly (no tag marker, string
  // cleanup_pending_, legacy SeenFile) and resume at exact offset.
  load_checkpoint(op, legacy_bytes);
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh, reg, scope};
    co_await op.start(JobId{}, ctx);
  }));
  CHECK(std::move(dh).collect().empty());
  auto reads = client->reads();
  REQUIRE_EQUAL(reads.size(), size_t{1});
  CHECK_EQUAL(reads[0].offset, static_cast<uint64_t>(offset));
  CHECK(not reads[0].if_match.has_value());
  // Legacy `cleanup_pending_` path was also recovered and executed on start().
  CHECK(client->bucket("src")->head("stale.ndjson").is_err());
}

TEST("watch mode preserves deduplication for legacy v0 checkpoints and "
     "upgrades previous_ to tag tracking") {
  set_nova_enabled(true);
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  auto put1 = client->bucket("src")->put("done.ndjson",
                                         std::string_view{"{\"v\":1}\n"});
  REQUIRE(put1.is_ok());
  auto info1 = put1.unwrap();
  REQUIRE(info1.tag.has_value());
  auto legacy = LegacyFromArrowFsV0Checkpoint{
    .scan_complete = true,
    .pending = {},
    .processing = None{},
    .next_file_id = 2,
    .cleanup_pending = {},
    .previous = {SeenFile{"src/done.ndjson", info1.last_modified,
                          static_cast<int64_t>(info1.size)}},
  };
  auto legacy_bytes = save_checkpoint(legacy);
  auto dh = collecting_diagnostic_handler{};
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{std::string{"s3://src/*.ndjson"}, location::unknown}}},
    .watch
    = located{duration{std::chrono::milliseconds{20}}, location::unknown},
    .remove = None{},
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_ndjson", dh, reg),
    .file_info = let_id{1},
  };
  auto op
    = MemorySourceOperator{std::move(args), client, "src", "src/*.ndjson"};
  load_checkpoint(op, legacy_bytes);
  auto push = NullEventsPush{};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh, reg, scope};
    co_await op.start(JobId{}, ctx);
    // 1. First watch scan after legacy v0 restore must match untagged
    //    `previous_` entry and NOT re-read unchanged `src/done.ndjson`.
    auto scan1 = co_await op.await_task(dh);
    co_await op.process_task(std::move(scan1), push, ctx);
    CHECK(client->reads().empty());
    // 2. Overwrite with same size -> `previous_` now holds `info1.tag`, so the
    //    next watch scan detects the tag change and opens the new version.
    auto put2 = client->bucket("src")->put("done.ndjson",
                                           std::string_view{"{\"v\":2}\n"});
    REQUIRE(put2.is_ok());
    CHECK(put2.unwrap().tag != info1.tag);
    // Wait until a subsequent watch scan observes the overwrite and opens it.
    auto opened = false;
    for (auto attempt = 0; attempt < 20 and not opened; ++attempt) {
      auto task = co_await op.await_task(dh);
      co_await op.process_task(std::move(task), push, ctx);
      opened = not client->reads().empty();
    }
    CHECK(opened);
    scope.cancel();
  }));
  CHECK(std::move(dh).collect().empty());
  REQUIRE_EQUAL(client->reads().size(), size_t{1});
  CHECK_EQUAL(client->reads()[0].key, "done.ndjson");
}

TEST("v1 checkpoint restores large tagged previous_ set in linear time") {
  set_nova_enabled(true);
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  auto prev = SeenFileSet{};
  constexpr auto count = size_t{5000};
  prev.reserve(count);
  auto const mtime = time{std::chrono::seconds{1700000000}};
  for (auto i = size_t{0}; i < count; ++i) {
    prev.emplace(fmt::format("src/file-{:05}.json", i), mtime,
                 static_cast<int64_t>(i),
                 storage::Tag{fmt::format("etag-{}", i)});
  }
  auto ckpt = DirectCheckpointState{
    .scan_complete = true,
    .pending = {},
    .processing = None{},
    .next_file_id = count + 1,
    .cleanup_pending = {},
    .previous = std::move(prev),
  };
  auto bytes = save_checkpoint(ckpt);
  auto dh = collecting_diagnostic_handler{};
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{std::string{"s3://src/*.json"}, location::unknown}}},
    .watch = None{},
    .remove = None{},
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_json", dh, reg),
    .file_info = let_id{1},
  };
  auto op = MemorySourceOperator{std::move(args), client, "src", "src/*.json"};
  auto t0 = std::chrono::steady_clock::now();
  load_checkpoint(op, bytes);
  auto elapsed = std::chrono::steady_clock::now() - t0;
  CHECK(elapsed < std::chrono::seconds{2});
  auto resaved = save_checkpoint(op);
  CHECK_EQUAL(resaved.size(), bytes.size());
}

TEST("TrackedFile and SeenFile checkpoints round-trip storage::Tag directly "
     "and detect same-size overwrites on restore") {
  set_nova_enabled(true);
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  auto put1 = client->bucket("src")->put(
    "events.ndjson", std::string_view{"{\"a\":1}\n{\"a\":2}\n"});
  REQUIRE(put1.is_ok());
  auto info1 = put1.unwrap();
  REQUIRE(info1.tag.has_value());
  auto const offset = int64_t{8};
  auto make_args = [&](diagnostic_handler& d) {
    return FromObjectStoreArgs{
      .url = StartupArgument<nova::Secret>{ast::expression{ast::constant{
        std::string{"s3://src/events.ndjson"}, location::unknown}}},
      .watch = None{},
      .remove = None{},
      .rename = None{},
      .max_age = None{},
      .pipe = compile_subpipeline("read_ndjson", d, reg),
      .file_info = let_id{1},
    };
  };
  auto ckpt = DirectCheckpointState{
    .scan_complete = true,
    .pending = {},
    .processing = ActiveFile{
      .file = TrackedFile{
        .path = "src/events.ndjson",
        .mtime = info1.last_modified,
        .size = static_cast<int64_t>(info1.size),
        .offset = offset,
        .file_id = 1,
        .tag = info1.tag,
      },
    },
    .next_file_id = 1,
    .cleanup_pending = {},
    .previous = {SeenFile{"src/old.ndjson", info1.last_modified, 42,
                          storage::Tag{"etag-old"}}},
  };
  auto ckpt_bytes = save_checkpoint(ckpt);
  // 1. Unchanged object resumes via Range read pinned to `info1.tag`.
  auto dh1 = collecting_diagnostic_handler{};
  auto op1
    = MemorySourceOperator{make_args(dh1), client, "src", "src/events.ndjson"};
  load_checkpoint(op1, ckpt_bytes);
  // Also exercise `FromObjectStoreOperator::snapshot()` save -> load round-trip
  // so both serializer and deserializer of the trailing v1 extension are tested.
  auto roundtripped_bytes = save_checkpoint(op1);
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh1, reg, scope};
    co_await op1.start(JobId{}, ctx);
  }));
  CHECK(std::move(dh1).collect().empty());
  auto reads = client->reads();
  REQUIRE_EQUAL(reads.size(), size_t{1});
  CHECK_EQUAL(reads[0].offset, static_cast<uint64_t>(offset));
  REQUIRE(reads[0].if_match.has_value());
  CHECK(*reads[0].if_match == *info1.tag);
  // 2. Same-size overwrite changes tag -> restore detects modification and
  //    refuses to splice bytes from the replacement object.
  auto put2 = client->bucket("src")->put(
    "events.ndjson", std::string_view{"{\"a\":9}\n{\"a\":8}\n"});
  REQUIRE(put2.is_ok());
  CHECK(put2.unwrap().tag != info1.tag);
  auto dh2 = collecting_diagnostic_handler{};
  auto op2
    = MemorySourceOperator{make_args(dh2), client, "src", "src/events.ndjson"};
  load_checkpoint(op2, roundtripped_bytes);
  auto reads_before = client->reads().size();
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh2, reg, scope};
    co_await op2.start(JobId{}, ctx);
  }));
  auto diags2 = std::move(dh2).collect();
  REQUIRE_EQUAL(diags2.size(), size_t{1});
  CHECK_EQUAL(diags2[0].severity, severity::warning);
  CHECK(diags2[0].message.find("was modified since last checkpoint")
        != std::string::npos);
  CHECK_EQUAL(client->reads().size(), reads_before);
}

TEST("Object keys with leading slash are kept distinct from unprefixed keys") {
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  REQUIRE(
    client->bucket("b")->put("events.json", std::string_view{"plain"}).is_ok());
  REQUIRE(client->bucket("b")
            ->put("/events.json", std::string_view{"slashed"})
            .is_ok());
  auto parsed_plain = parse_s3_uri("s3://b/events.json");
  auto parsed_slash = parse_s3_uri("s3://b//events.json");
  REQUIRE(parsed_plain.is_ok());
  REQUIRE(parsed_slash.is_ok());
  CHECK_EQUAL(parsed_plain.unwrap().key, "events.json");
  CHECK_EQUAL(parsed_slash.unwrap().key, "/events.json");
  auto g1 = client->bucket("b")->get(parsed_plain.unwrap().key);
  auto g2 = client->bucket("b")->get(parsed_slash.unwrap().key);
  REQUIRE(g1.is_ok());
  REQUIRE(g2.is_ok());
  CHECK_EQUAL(g1.unwrap().bytes, "plain");
  CHECK_EQUAL(g2.unwrap().bytes, "slashed");
  // Deleting `/events.json` must leave `events.json` untouched.
  REQUIRE(client->bucket("b")->remove(parsed_slash.unwrap().key).is_ok());
  CHECK(client->bucket("b")->head("/events.json").is_err());
  CHECK(client->bucket("b")->head("events.json").is_ok());
}

TEST("same-key rename short-circuits without copying or deleting the object") {
  set_nova_enabled(true);
  auto dh = collecting_diagnostic_handler{};
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  REQUIRE(client->bucket("b")
            ->put("same.json", std::string_view{"{\"x\":1}\n"})
            .is_ok());
  auto sp = session_provider::make(dh, reg);
  auto rename_expr = parse_expression_with_location_override(
    "p => p", location::unknown, sp.as_session());
  REQUIRE(rename_expr);
  auto* lambda = try_as<ast::lambda_expr>(*rename_expr);
  REQUIRE(lambda != nullptr);
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{std::string{"s3://b/same.json"}, location::unknown}}},
    .watch = None{},
    .remove = None{},
    .rename = *lambda,
    .max_age = None{},
    .pipe = compile_subpipeline("read_json", dh, reg),
    .file_info = let_id{1},
  };
  auto op = MemorySourceOperator{std::move(args), client, "b", "b/same.json"};
  // Pre-seed cleanup_pending_ so finalize() invokes cleanup_file -> move_path.
  auto ckpt = DirectCheckpointState{
    .scan_complete = true,
    .pending = {},
    .processing = None{},
    .next_file_id = 1,
    .cleanup_pending = {CleanupEntry{.path = "b/same.json"}},
    .previous = {},
  };
  load_checkpoint(op, save_checkpoint(ckpt));
  auto push = NullEventsPush{};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh, reg, scope};
    co_await op.start(JobId{}, ctx);
    co_await op.finalize(push, ctx);
  }));
  CHECK(std::move(dh).collect().empty());
  CHECK(client->copies().empty());
  CHECK(client->removes().empty());
  CHECK(client->bucket("b")->head("same.json").is_ok());
}

TEST("failed read or failed subpipeline prevents destructive remove cleanup") {
  set_nova_enabled(true);
  auto dh = collecting_diagnostic_handler{};
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  auto put_res
    = client->bucket("b")->put("target.json", std::string_view{"{\"x\":1}\n"});
  REQUIRE(put_res.is_ok());
  auto info = put_res.unwrap();
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{std::string{"s3://b/target.json"}, location::unknown}}},
    .watch = None{},
    .remove = location::unknown,
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_json", dh, reg),
    .file_info = let_id{1},
  };
  auto op = MemorySourceOperator{std::move(args), client, "b", "b/target.json"};
  auto ckpt = DirectCheckpointState{
    .scan_complete = true,
    .pending = {},
    .processing = ActiveFile{
      .file = TrackedFile{
        .path = "b/target.json",
        .mtime = info.last_modified,
        .size = static_cast<int64_t>(info.size),
        .offset = 0,
        .file_id = 1,
        .tag = info.tag,
      },
    },
    .next_file_id = 1,
    .cleanup_pending = {},
    .previous = {},
  };
  load_checkpoint(op, save_checkpoint(ckpt));
  auto push = NullEventsPush{};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh, reg, scope};
    co_await op.start(JobId{}, ctx);
    // Simulate a failed subpipeline (`finish_sub(..., failure)`), without EOF
    // (`read_ok == false`).
    co_await op.finish_sub(SubKeyView{uint64_t{1}}, failure::promise(), push,
                           ctx);
    // Drain the queued ReadProgress and SubFinished tasks, then finalize.
    auto t1 = co_await op.await_task(dh);
    co_await op.process_task(std::move(t1), push, ctx);
    auto t2 = co_await op.await_task(dh);
    co_await op.process_task(std::move(t2), push, ctx);
    co_await op.finalize(push, ctx);
  }));
  // Object MUST NOT have been deleted because the read/subpipeline failed!
  CHECK(client->removes().empty());
  CHECK(client->bucket("b")->head("target.json").is_ok());
}

TEST("repeated pagination token fails cloud scan cleanly instead of looping") {
  set_nova_enabled(true);
  auto dh = collecting_diagnostic_handler{};
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  client->repeat_list_token.store(true, std::memory_order_release);
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{std::string{"s3://b/*.json"}, location::unknown}}},
    .watch = None{},
    .remove = None{},
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_json", dh, reg),
    .file_info = let_id{1},
  };
  auto op = MemorySourceOperator{std::move(args), client, "b", "b/*.json"};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh, reg, scope};
    co_await op.start(JobId{}, ctx);
  }));
  auto diags = std::move(dh).collect();
  REQUIRE_EQUAL(diags.size(), size_t{1});
  CHECK_EQUAL(diags[0].severity, severity::error);
  CHECK(diags[0].message.find("failed to scan") != std::string::npos);
}

TEST("failed remote commit in ToObjectStoreOperator emits an error "
     "diagnostic") {
  set_nova_enabled(true);
  auto dh = collecting_diagnostic_handler{};
  auto const& reg = test::builtin_registry();
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  client->fail_commit.store(true, std::memory_order_release);
  auto args = ToObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{std::string{"b/out.json"}, location::unknown}}},
    .max_size = None{},
    .timeout = None{},
    .pipe = compile_subpipeline("write_ndjson", dh, reg),
    .partition_by = None{},
  };
  auto op = MemorySinkOperator{std::move(args), client, "b", "b/out.json"};
  struct SinkOpCtx final : public test::NovaOpCtx {
    SinkOpCtx(diagnostic_handler& d, registry const& r, AsyncScope& s)
      : test::NovaOpCtx{d, r}, scope{s} {
    }
    auto make_counter(MetricsLabel, MetricsDirection, MetricsVisibility,
                      MetricsUnit) -> MetricsCounter override {
      return MetricsCounter{};
    }
    auto spawn_task(Task<void> task) -> AsyncHandle<void> override {
      return scope.spawn(std::move(task));
    }
    auto spawn_sub(SubKey, ir::Plan, std::vector<MetricsLabel>)
      -> Task<AnySubHandle&> override {
      sub_handle.emplace(std::in_place_type<SubHandle<nova::Events>>,
                         *reinterpret_cast<SubPipeline*>(this));
      co_return *sub_handle;
    }
    auto get_sub(SubKeyView) -> Option<AnySubHandle&> override {
      return None{};
    }
    AsyncScope& scope;
    Option<AnySubHandle> sub_handle;
  };
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = SinkOpCtx{dh, reg, scope};
    co_await op.start(ctx);
    // Drive process() to insert partition 0, then process_sub() to open the
    // FailingCommitWriter, then finish_sub() to invoke commit().
    auto ev_builder = nova::ArrayBuilder<nova::Record>{};
    ev_builder.record().field("x").data(int64_t{1});
    auto ev = nova::Events{ev_builder.finish(), nova::storage::BitMap{1, true},
                           nova::Events::Meta::make_empty(1)};
    // `process()` spawns sub 0, then fails lookup on `get_sub` (that's fine,
    // partition 0 is inserted!). Clear that setup diagnostic before testing
    // `finish_sub`.
    co_await op.process(std::move(ev), ctx);
    auto payload = chunk::copy(as_bytes(std::string_view{"{\"x\":1}\n"}));
    co_await op.process_sub(SubKeyView{int64_t{0}}, std::move(payload), ctx);
    co_await op.finish_sub(SubKeyView{int64_t{0}}, ctx);
  }));
  auto diags = std::move(dh).collect();
  auto saw_commit_error = false;
  for (auto const& d : diags) {
    if (d.severity == severity::error
        and d.message.find("failed to close output stream")
              != std::string::npos) {
      saw_commit_error = true;
    }
  }
  CHECK(saw_commit_error);
}

TEST("local directory scan reports permission errors instead of swallowing "
     "them") {
  // Skip when running as root (where chmod 000 remains readable).
  if (::geteuid() == 0) {
    return;
  }
  set_nova_enabled(true);
  auto tmp = std::filesystem::temp_directory_path()
             / "tenzir_storage_ops_local_perm_test";
  std::error_code ec;
  std::filesystem::remove_all(tmp, ec);
  auto locked = tmp / "locked_dir";
  std::filesystem::create_directories(locked);
  std::ofstream{locked / "secret.json"} << "{\"a\":1}\n";
  REQUIRE_EQUAL(::chmod(locked.c_str(), 0000), 0);
  auto dh = collecting_diagnostic_handler{};
  auto const& reg = test::builtin_registry();
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{tmp.string() + "/**/*.json", location::unknown}}},
    .watch = None{},
    .remove = None{},
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_json", dh, reg),
    .file_info = let_id{1},
  };
  auto op
    = LocalTestSourceOperator{std::move(args), tmp.string() + "/**/*.json"};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh, reg, scope};
    co_await op.start(JobId{}, ctx);
  }));
  ::chmod(locked.c_str(), 0700);
  std::filesystem::remove_all(tmp, ec);
  auto diags = std::move(dh).collect();
  REQUIRE_EQUAL(diags.size(), size_t{1});
  CHECK_EQUAL(diags[0].severity, severity::error);
  CHECK(diags[0].message.find("failed to scan") != std::string::npos);
}

TEST("file_contents rejects a FIFO with no writer immediately without "
     "blocking") {
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_file_contents_fifo_test";
  std::error_code ec;
  std::filesystem::remove_all(tmp, ec);
  std::filesystem::create_directories(tmp);
  auto fifo = tmp / "no_writer.fifo";
  REQUIRE_EQUAL(::mkfifo(fifo.c_str(), 0600), 0);
  auto dh = collecting_diagnostic_handler{};
  auto const& reg = test::builtin_registry();
  auto sp = session_provider::make(dh, reg);
  auto expr = parse_expression_with_location_override(
    fmt::format("file_contents(\"{}\")", fifo.string()), location::unknown,
    sp.as_session());
  REQUIRE(expr);
  REQUIRE(resolve_entities(*expr, ExternPrelude::empty(), sp.as_session()));
  auto* call = try_as<ast::function_call>(*expr);
  REQUIRE(call != nullptr);
  auto const& plugin = reg.get(*call);
  auto t0 = std::chrono::steady_clock::now();
  auto fn = plugin.make_function(function_invocation{*call}, sp.as_session());
  auto elapsed = std::chrono::steady_clock::now() - t0;
  std::filesystem::remove_all(tmp, ec);
  CHECK(not fn);
  CHECK(elapsed < std::chrono::seconds{2});
  auto diags = std::move(dh).collect();
  REQUIRE(not diags.empty());
  CHECK_EQUAL(diags[0].severity, severity::error);
}

TEST("RecordingMemoryClient cross-bucket copy moves objects cleanly") {
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  auto put_res = client->bucket("in")->put("sub/file.json",
                                           std::string_view{"{\"ok\":1}"});
  REQUIRE(put_res.is_ok());
  auto copied
    = client->copy("in", "sub/file.json", "archive", "in/sub/file.json", {});
  REQUIRE(copied.is_ok());
  REQUIRE(client->bucket("in")->remove("sub/file.json").is_ok());
  CHECK(client->bucket("in")->head("sub/file.json").is_err());
  auto fetched = client->bucket("archive")->get("in/sub/file.json");
  REQUIRE(fetched.is_ok());
  CHECK_EQUAL(fetched.unwrap().bytes, "{\"ok\":1}");
  auto copies = client->copies();
  REQUIRE_EQUAL(copies.size(), size_t{1});
  CHECK_EQUAL(copies[0].src_bucket, "in");
  CHECK_EQUAL(copies[0].dst_bucket, "archive");
}

TEST("LocalFileReader reads appended bytes and 0-size initial files until "
     "read() == 0") {
  using namespace si_literals;
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_local_reader_append";
  std::error_code ec;
  std::filesystem::remove_all(tmp, ec);
  std::filesystem::create_directories(tmp);
  // 1. Regular file appended after open(): reader must NOT stop at initial
  //    fstat() size (6 bytes) and must read appended bytes until EOF.
  auto growing = tmp / "growing.log";
  {
    std::ofstream out{growing, std::ios::binary};
    out << "hello\n";
  }
  auto reader = detail::open_local_file_reader(growing.string(), 0,
                                               /*use_mmap=*/false);
  REQUIRE(reader.is_ok());
  auto c1 = detail::read_local_file_chunk(*reader.unwrap(), 10_Mi);
  REQUIRE(c1.is_ok());
  CHECK_EQUAL(
    std::string_view(reinterpret_cast<char const*>(c1.unwrap()->data()),
                     c1.unwrap()->size()),
    "hello\n");
  {
    std::ofstream out{growing, std::ios::binary | std::ios::app};
    out << "world!\n";
  }
  auto c2 = detail::read_local_file_chunk(*reader.unwrap(), 10_Mi);
  REQUIRE(c2.is_ok());
  CHECK_EQUAL(
    std::string_view(reinterpret_cast<char const*>(c2.unwrap()->data()),
                     c2.unwrap()->size()),
    "world!\n");
  auto eof = detail::read_local_file_chunk(*reader.unwrap(), 10_Mi);
  REQUIRE(eof.is_ok());
  CHECK_EQUAL(eof.unwrap()->size(), size_t{0});
  // 2. Initially 0-byte regular file (both mmap=false and mmap=true) that
  //    receives bytes before first read() must still read them until EOF.
  for (auto use_mmap : {false, true}) {
    auto zero = tmp / (use_mmap ? "zero_mmap.log" : "zero_read.log");
    {
      std::ofstream out{zero, std::ios::binary};
    }
    auto r = detail::open_local_file_reader(zero.string(), 0, use_mmap);
    REQUIRE(r.is_ok());
    {
      std::ofstream out{zero, std::ios::binary | std::ios::app};
      out << "late-data\n";
    }
    auto chunk = detail::read_local_file_chunk(*r.unwrap(), 10_Mi);
    REQUIRE(chunk.is_ok());
    CHECK_EQUAL(
      std::string_view(reinterpret_cast<char const*>(chunk.unwrap()->data()),
                       chunk.unwrap()->size()),
      "late-data\n");
    auto done = detail::read_local_file_chunk(*r.unwrap(), 10_Mi);
    REQUIRE(done.is_ok());
    CHECK_EQUAL(done.unwrap()->size(), size_t{0});
  }
  std::filesystem::remove_all(tmp, ec);
}

TEST("destructive remove and rename skip concurrently replaced cloud objects "
     "and local files") {
  set_nova_enabled(true);
  auto const& reg = test::builtin_registry();
  // 1. Cloud object replaced after reading -> `remove=true` warns and leaves
  //    the replacement object intact.
  {
    auto dh = collecting_diagnostic_handler{};
    auto client = Arc<RecordingMemoryClient const>{std::in_place};
    auto v1
      = client->bucket("b")->put("item.json", std::string_view{"{\"v\":1}\n"});
    REQUIRE(v1.is_ok());
    auto v2 = client->bucket("b")->put("item.json",
                                       std::string_view{"{\"v\":222}\n"});
    REQUIRE(v2.is_ok());
    CHECK(v1.unwrap().tag != v2.unwrap().tag);
    auto args = FromObjectStoreArgs{
      .url = StartupArgument<nova::Secret>{ast::expression{
        ast::constant{std::string{"s3://b/item.json"}, location::unknown}}},
      .watch = None{},
      .remove = location::unknown,
      .rename = None{},
      .max_age = None{},
      .pipe = compile_subpipeline("read_json", dh, reg),
      .file_info = let_id{1},
    };
    auto op = MemorySourceOperator{std::move(args), client, "b", "b/item.json"};
    auto ckpt = DirectCheckpointState{
      .scan_complete = true,
      .pending = {},
      .processing = None{},
      .next_file_id = 1,
      .cleanup_pending
      = {CleanupEntry{.path = "b/item.json", .tag = v1.unwrap().tag}},
      .previous = {},
    };
    auto push = NullEventsPush{};
    folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
      auto ctx = BasicOpCtx{dh, reg, scope};
      co_await op.start(JobId{}, ctx);
      load_checkpoint(op, save_checkpoint(ckpt));
      co_await op.finalize(push, ctx);
    }));
    CHECK(client->removes().empty());
    auto live = client->bucket("b")->get("item.json");
    REQUIRE(live.is_ok());
    CHECK_EQUAL(live.unwrap().bytes, "{\"v\":222}\n");
    auto diags = std::move(dh).collect();
    REQUIRE_EQUAL(diags.size(), size_t{1});
    CHECK_EQUAL(diags[0].severity, severity::warning);
    CHECK(diags[0].message.find("modified after reading") != std::string::npos);
  }
  // 2. Cloud object replaced after reading -> `rename=` warns and neither
  //    copies nor removes the replacement object.
  {
    auto dh = collecting_diagnostic_handler{};
    auto client = Arc<RecordingMemoryClient const>{std::in_place};
    auto v1
      = client->bucket("b")->put("item.json", std::string_view{"{\"v\":1}\n"});
    REQUIRE(v1.is_ok());
    auto v2 = client->bucket("b")->put("item.json",
                                       std::string_view{"{\"v\":222}\n"});
    REQUIRE(v2.is_ok());
    auto sp = session_provider::make(dh, reg);
    auto rename_expr = parse_expression_with_location_override(
      "p => f\"archive/{p}\"", location::unknown, sp.as_session());
    REQUIRE(rename_expr);
    auto* lambda = try_as<ast::lambda_expr>(*rename_expr);
    REQUIRE(lambda != nullptr);
    auto args = FromObjectStoreArgs{
      .url = StartupArgument<nova::Secret>{ast::expression{
        ast::constant{std::string{"s3://b/item.json"}, location::unknown}}},
      .watch = None{},
      .remove = None{},
      .rename = *lambda,
      .max_age = None{},
      .pipe = compile_subpipeline("read_json", dh, reg),
      .file_info = let_id{1},
    };
    auto op = MemorySourceOperator{std::move(args), client, "b", "b/item.json"};
    auto ckpt = DirectCheckpointState{
      .scan_complete = true,
      .pending = {},
      .processing = None{},
      .next_file_id = 1,
      .cleanup_pending
      = {CleanupEntry{.path = "b/item.json", .tag = v1.unwrap().tag}},
      .previous = {},
    };
    auto push = NullEventsPush{};
    folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
      auto ctx = BasicOpCtx{dh, reg, scope};
      co_await op.start(JobId{}, ctx);
      load_checkpoint(op, save_checkpoint(ckpt));
      co_await op.finalize(push, ctx);
    }));
    CHECK(client->copies().empty());
    CHECK(client->removes().empty());
    auto live = client->bucket("b")->get("item.json");
    REQUIRE(live.is_ok());
    CHECK_EQUAL(live.unwrap().bytes, "{\"v\":222}\n");
    auto diags = std::move(dh).collect();
    REQUIRE_EQUAL(diags.size(), size_t{1});
    CHECK_EQUAL(diags[0].severity, severity::warning);
    CHECK(diags[0].message.find("modified after reading") != std::string::npos);
  }
  // 3. Local file replaced after reading -> `remove=true` warns and leaves the
  //    replacement file on disk.
  {
    auto tmp
      = std::filesystem::temp_directory_path() / "tenzir_local_replace_guard";
    std::error_code ec;
    std::filesystem::remove_all(tmp, ec);
    std::filesystem::create_directories(tmp);
    auto file = tmp / "replaced.json";
    {
      std::ofstream{file} << "{\"v\":1}\n";
    }
    struct stat st1{};
    REQUIRE_EQUAL(::stat(file.c_str(), &st1), 0);
    auto old_id = LocalFileIdentity{
      .dev = static_cast<uint64_t>(st1.st_dev),
      .ino = static_cast<uint64_t>(st1.st_ino),
      .size = int64_t{st1.st_size},
      .mtime = time{std::chrono::duration_cast<duration>(std::chrono::seconds{
#if defined(__APPLE__)
        st1.st_mtimespec.tv_sec
#else
        st1.st_mtim.tv_sec
#endif
      })},
    };
    // Replace file with different size/contents.
    {
      std::ofstream{file} << "{\"v\":\"replacement-content\"}\n";
    }
    auto dh = collecting_diagnostic_handler{};
    auto args = FromObjectStoreArgs{
      .url = StartupArgument<nova::Secret>{ast::expression{
        ast::constant{file.string(), location::unknown}}},
      .watch = None{},
      .remove = location::unknown,
      .rename = None{},
      .max_age = None{},
      .pipe = compile_subpipeline("read_json", dh, reg),
      .file_info = let_id{1},
    };
    auto op = LocalTestSourceOperator{std::move(args), file.string()};
    auto ckpt = DirectCheckpointState{
      .scan_complete = true,
      .pending = {},
      .processing = None{},
      .next_file_id = 1,
      .cleanup_pending = {CleanupEntry{.path = file.string(), .local = old_id}},
      .previous = {},
    };
    auto push = NullEventsPush{};
    folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
      auto ctx = BasicOpCtx{dh, reg, scope};
      co_await op.start(JobId{}, ctx);
      load_checkpoint(op, save_checkpoint(ckpt));
      co_await op.finalize(push, ctx);
    }));
    CHECK(std::filesystem::exists(file));
    auto diags = std::move(dh).collect();
    REQUIRE_EQUAL(diags.size(), size_t{1});
    CHECK_EQUAL(diags[0].severity, severity::warning);
    CHECK(diags[0].message.find("modified after reading") != std::string::npos);
    std::filesystem::remove_all(tmp, ec);
  }
}

TEST("cloud operator missing-object and sink-template diagnostics never render "
     "inline credential canaries") {
  set_nova_enabled(true);
  auto const& reg = test::builtin_registry();
  // 1-line pipelines containing a literal secret canary in the URL.
  auto const src_code = std::string{
    "from_s3 \"s3://AKIA:INLINE_CANARY_SECRET_42@b/missing.json\" { read_json "
    "}\n"};
  auto const sink_code = std::string{
    "to_s3 \"s3://AKIA:INLINE_CANARY_SECRET_42@b/out.json?k={uuid}\", "
    "partition_by=a { write_json }\n"};
  auto source_map = SourceMap{};
  auto src_file = Source::new_source(src_code, "src.tql", true);
  auto sink_file = Source::new_source(sink_code, "sink.tql", true);
  source_map.add_source(src_file);
  source_map.add_source(sink_file);
  auto rendered = std::ostringstream{};
  auto printer
    = make_diagnostic_printer(source_map, color_diagnostics::no, rendered);
  auto src_url_loc = location{8, 60, src_file->index};
  auto sink_url_loc = location{6, 63, sink_file->index};
  // 1. FromObjectStoreOperator cloud missing-object scan error.
  auto client = Arc<RecordingMemoryClient const>{std::in_place};
  auto dh_setup = collecting_diagnostic_handler{};
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{ast::constant{
      std::string{"s3://AKIA:INLINE_CANARY_SECRET_42@b/missing.json"},
      src_url_loc}}},
    .watch = None{},
    .remove = None{},
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_json", dh_setup, reg),
    .file_info = let_id{1},
  };
  auto op
    = MemorySourceOperator{std::move(args), client, "b", "b/missing.json"};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{*printer, reg, scope};
    co_await op.start(JobId{}, ctx);
  }));
  // 2. FsUrlTemplate cloud sink errors & `{uuid}` outside path warning.
  auto sp = session_provider::make(dh_setup, reg);
  auto part_expr = parse_expression_with_location_override(
    "a", location::unknown, sp.as_session());
  REQUIRE(part_expr);
  CHECK(not FsUrlTemplate::parse("s3://AKIA:INLINE_CANARY_SECRET_42@b/out.json",
                                 *part_expr, sink_url_loc, *printer));
  CHECK(
    not FsUrlTemplate::parse("s3://AKIA:INLINE_CANARY_SECRET_42@b/**/out.json",
                             None{}, sink_url_loc, *printer));
  CHECK(not FsUrlTemplate::parse("s3://AKIA:INLINE_CANARY_SECRET_42@b/**/**/"
                                 "out.json",
                                 *part_expr, sink_url_loc, *printer));
  auto tmpl = FsUrlTemplate::parse("s3://AKIA:INLINE_CANARY_SECRET_42@b/"
                                   "out.json?k={uuid}",
                                   None{}, sink_url_loc, *printer);
  REQUIRE(tmpl);
  tmpl->set_path("b/out.json", sink_url_loc, *printer);
  auto text = rendered.str();
  CHECK(text.find("does not exist") != std::string::npos);
  CHECK(text.find("must contain `**`") != std::string::npos);
  CHECK(text.find("`partition_by` is not set") != std::string::npos);
  CHECK(text.find("at most one `**`") != std::string::npos);
  CHECK(text.find("does not appear in the object path") != std::string::npos);
  CHECK(text.find("INLINE_CANARY_SECRET_42") == std::string::npos);
}

TEST("recursive local discovery skips FIFOs and LocalFileReader rejects FIFOs "
     "without blocking") {
  set_nova_enabled(true);
  auto const& reg = test::builtin_registry();
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_local_discovery_fifo";
  auto ec = std::error_code{};
  std::filesystem::remove_all(tmp, ec);
  std::filesystem::create_directories(tmp);
  auto regular = tmp / "good.json";
  {
    std::ofstream{regular} << "{\"ok\":1}\n";
  }
  auto fifo = tmp / "no_writer.fifo";
  REQUIRE_EQUAL(::mkfifo(fifo.c_str(), 0600), 0);
  // 1. Direct LocalFileReader::open on a FIFO with no writer fails immediately.
  {
    auto t0 = std::chrono::steady_clock::now();
    auto opened = detail::open_local_file_reader(fifo.string(), 0, false);
    auto elapsed = std::chrono::steady_clock::now() - t0;
    CHECK(opened.is_err());
    CHECK(elapsed < std::chrono::seconds{2});
  }
  // 2. Recursive directory scan discovers only regular files and ignores the
  //    FIFO without blocking or emitting errors.
  auto dh = collecting_diagnostic_handler{};
  auto glob_path = (tmp / "*").string();
  auto args = FromObjectStoreArgs{
    .url = StartupArgument<nova::Secret>{ast::expression{
      ast::constant{glob_path, location::unknown}}},
    .watch = None{},
    .remove = None{},
    .rename = None{},
    .max_age = None{},
    .pipe = compile_subpipeline("read_json", dh, reg),
    .file_info = let_id{1},
  };
  auto op = LocalTestSourceOperator{std::move(args), glob_path};
  auto push = NullEventsPush{};
  auto t0 = std::chrono::steady_clock::now();
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = BasicOpCtx{dh, reg, scope};
    co_await op.start(JobId{}, ctx);
    auto scan = co_await op.await_task(dh);
    co_await op.process_task(std::move(scan), push, ctx);
    auto ckpt = DirectCheckpointState{};
    load_checkpoint(ckpt, save_checkpoint(op));
    CHECK(ckpt.scan_complete);
    REQUIRE(ckpt.processing.has_value());
    CHECK_EQUAL(ckpt.processing->file.path,
                regular.lexically_normal().string());
    CHECK(ckpt.pending.empty());
    scope.cancel();
  }));
  auto elapsed = std::chrono::steady_clock::now() - t0;
  std::filesystem::remove_all(tmp, ec);
  CHECK(elapsed < std::chrono::seconds{2});
  CHECK(std::move(dh).collect().empty());
}

} // namespace
} // namespace tenzir
