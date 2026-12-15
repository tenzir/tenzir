//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/async.hpp"
#include "tenzir/async/bounded_queue.hpp"
#include "tenzir/async/mutex.hpp"
#include "tenzir/box.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/file_handle.hpp"
#include "tenzir/fs_url_template.hpp"
#include "tenzir/glob.hpp"
#include "tenzir/hash/hash.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/let_id.hpp"
#include "tenzir/nova/eval.hpp"
#include "tenzir/nova/eval_util.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/option.hpp"
#include "tenzir/pipeline_meters.hpp"
#include "tenzir/pipeline_metrics.hpp"
#include "tenzir/result.hpp"
#include "tenzir/storage/async_object_store.hpp"
#include "tenzir/storage/error.hpp"
#include "tenzir/storage/object_store.hpp"
#include "tenzir/storage/retry.hpp"
#include "tenzir/storage/types.hpp"
#include "tenzir/tql2/ast.hpp"
#include "tenzir/variant.hpp"

#include <folly/CancellationToken.h>
#include <folly/coro/UnboundedQueue.h>

#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace tenzir {

/// Local POSIX source target for `FromObjectStoreOperator`.
struct LocalSourceTarget {
  std::string path;
  bool mmap = false;
};

/// Cloud object-store source target for `FromObjectStoreOperator`.
struct CloudSourceTarget {
  Arc<storage::ObjectStoreClient const> client;
  std::string bucket;
  /// Full Arrow-compatible object path: `"<bucket>"` or `"<bucket>/<key>"`.
  std::string path;
  storage::RetryPolicy retry = storage::RetryPolicy::standard();
};

/// Resolved target for `FromObjectStoreOperator`.
using SourceTarget = variant<LocalSourceTarget, CloudSourceTarget>;

/// Local POSIX sink target for `ToObjectStoreOperator`.
struct LocalSinkTarget {
  std::string path;
  bool append = false;
};

/// Cloud object-store sink target for `ToObjectStoreOperator`.
struct CloudSinkTarget {
  Arc<storage::ObjectStoreClient const> client;
  std::string bucket;
  /// Path with template tokens intact: `"<bucket>"` or `"<bucket>/<key>"`.
  std::string path;
  storage::RetryPolicy retry = storage::RetryPolicy::standard();
};

/// Resolved target for `ToObjectStoreOperator`.
using SinkTarget = variant<LocalSinkTarget, CloudSinkTarget>;

/// Common arguments for object-store and local-file source operators.
struct FromObjectStoreArgs {
  StartupArgument<nova::Secret> url;
  Option<located<duration>> watch;
  Option<location> remove;
  Option<ast::lambda_expr> rename;
  Option<duration> max_age;
  located<ir::pipeline> pipe;
  let_id file_info;

  /// Registers the common source fields on a Describer, optionally running an
  /// extra validator as part of the combined `validate` closure.
  template <class Args, class... Impls, class F = decltype([](DescribeCtx&) {})>
    requires std::derived_from<Args, FromObjectStoreArgs>
             and std::invocable<F, DescribeCtx&>
  static auto describe_to(Describer<Args, Impls...>& d, F extra = {})
    -> Argument<Args, located<ir::pipeline>> {
    d.template positional<StartupArgument<nova::Secret>>(
      "url", &FromObjectStoreArgs::url);
    auto watch_arg = d.template named<located<duration>>(
      "watch", &FromObjectStoreArgs::watch);
    auto remove_arg = d.named("remove", &FromObjectStoreArgs::remove);
    auto rename_arg = d.template named<ast::lambda_expr>(
      "rename", &FromObjectStoreArgs::rename);
    auto max_age_arg
      = d.template named<duration>("max_age", &FromObjectStoreArgs::max_age);
    auto pipe_arg
      = d.pipeline(&FromObjectStoreArgs::pipe, SubOptimize::from_downstream,
                   {{"file", &FromObjectStoreArgs::file_info}});
    d.validate([=](DescribeCtx& ctx) -> Empty {
      auto remove_loc = ctx.get_location(remove_arg);
      auto rename_loc = ctx.get_location(rename_arg);
      if (remove_loc and rename_loc) {
        diagnostic::error("cannot use both `remove` and `rename`")
          .primary(*remove_loc)
          .primary(*rename_loc)
          .emit(ctx);
      }
      if (auto watch = ctx.get(watch_arg)) {
        if (watch->inner <= duration::zero()) {
          diagnostic::error("`watch` must be a positive duration")
            .primary(watch->source)
            .emit(ctx);
        }
      }
      if (auto max_age = ctx.get(max_age_arg)) {
        if (*max_age <= duration::zero()) {
          diagnostic::error("`max_age` must be a positive duration")
            .primary(*ctx.get_location(max_age_arg))
            .emit(ctx);
        }
      }
      TRY(auto pipe, ctx.get(pipe_arg));
      auto output = pipe.inner.infer_type(tag_v<chunk_ptr>, ctx);
      if (output.is_error()) {
        return {};
      }
      if (output->template is<chunk_ptr>()) {
        diagnostic::error("pipeline must not return bytes")
          .primary(pipe)
          .emit(ctx);
      }
      extra(ctx);
      return {};
    });
    return pipe_arg;
  }

  /// Registers the standard Arrow/Nova spawner dispatching on the subpipeline
  /// output type.
  template <template <class> class Op, class Args, class... Impls>
    requires std::derived_from<Args, FromObjectStoreArgs>
  static auto register_spawner(Describer<Args, Impls...>& d,
                               Argument<Args, located<ir::pipeline>> pipe_arg)
    -> void {
    d.spawner([pipe_arg]<class Input>(DescribeCtx& ctx)
                -> failure_or<Option<SpawnWith<Args, Input>>> {
      if constexpr (not std::same_as<Input, void>) {
        return {};
      } else {
        TRY(auto pipe, ctx.get(pipe_arg));
        TRY(auto output, pipe.inner.infer_type(tag_v<chunk_ptr>, ctx));
        return match(
          output,
          [](tag<nova::Events>) -> Option<SpawnWith<Args, Input>> {
            return SpawnWith<Args, void>{
              [](Args args) -> Box<Operator<void, nova::Events>> {
                return Op<nova::Events>{std::move(args)};
              }};
          },
          [](auto) -> Option<SpawnWith<Args, Input>> {
            return SpawnWith<Args, void>{
              [](Args args) -> Box<Operator<void, table_slice>> {
                return Op<table_slice>{std::move(args)};
              }};
          });
      }
    });
  }
};

/// Discovered file or object returned by a scan or metadata probe.
struct DiscoveredObject {
  std::string path;
  Option<time> mtime = None{};
  int64_t size = 0;
  Option<storage::Tag> tag = None{};
};

/// Persisted state for a file that is pending or being actively processed.
struct TrackedFile {
  std::string path;
  Option<time> mtime;
  int64_t size = 0;
  int64_t offset = 0;
  uint64_t file_id = 0;
  Option<storage::Tag> tag = None{};

  friend auto inspect(auto& f, TrackedFile& x) -> bool {
    return f.object(x).fields(f.field("path", x.path),
                              f.field("offset", x.offset),
                              f.field("mtime", x.mtime),
                              f.field("size", x.size),
                              f.field("file_id", x.file_id));
  }
};

/// Serializable representation of a previously seen file.
struct SeenFile {
  std::string path;
  Option<time> mtime;
  int64_t size = 0;
  Option<storage::Tag> tag = None{};

  SeenFile() = default;

  explicit SeenFile(DiscoveredObject const& file)
    : path{file.path}, mtime{file.mtime}, size{file.size}, tag{file.tag} {
  }

  SeenFile(std::string p, Option<time> m, int64_t s,
           Option<storage::Tag> t = None{})
    : path{std::move(p)}, mtime{m}, size{s}, tag{std::move(t)} {
  }

  friend auto operator==(SeenFile const&, SeenFile const&) -> bool = default;

  friend auto inspect(auto& f, SeenFile& x) -> bool {
    return f.object(x).fields(f.field("path", x.path),
                              f.field("mtime", x.mtime),
                              f.field("size", x.size));
  }
};

struct SeenFileHasher {
  auto operator()(SeenFile const& file) const -> size_t {
    return hash(file.path, data{file.mtime}, file.size,
                file.tag ? file.tag->value() : std::string_view{});
  }
};

using SeenFileSet = std::unordered_set<SeenFile, SeenFileHasher>;

namespace detail {
class LocalFileReader;
class LocalFileWriter;
} // namespace detail

/// Streaming byte reader over either a local POSIX file or a cloud object.
using SourceStream = variant<std::shared_ptr<detail::LocalFileReader>,
                             std::shared_ptr<storage::AsyncObjectReader>>;

/// Streaming byte writer over either a local POSIX file or a cloud object.
using SinkStream = variant<std::shared_ptr<detail::LocalFileWriter>,
                           std::shared_ptr<storage::AsyncObjectWriter>>;

/// Error returned by internal source/sink backend operations.
struct BackendError {
  std::string message;
  Option<storage::Error> storage_error = None{};
};

namespace detail {

/// Opens a POSIX local file reader, using `fstat()` size only as an allocation
/// hint and confirming EOF via `read() == 0`.
auto open_local_file_reader(std::string const& path, int64_t offset,
                            bool use_mmap)
  -> Result<std::shared_ptr<LocalFileReader>, BackendError>;

/// Reads up to `max_bytes` from `reader`, returning an empty chunk on EOF.
auto read_local_file_chunk(LocalFileReader& reader, size_t max_bytes)
  -> Result<chunk_ptr, BackendError>;

} // namespace detail

/// Snapshot of local POSIX file identity used to guard destructive cleanup
/// (`remove=true` / `rename=`) against concurrent file replacement.
struct LocalFileIdentity {
  uint64_t dev = 0;
  uint64_t ino = 0;
  int64_t size = 0;
  Option<time> mtime = None{};

  friend auto operator==(LocalFileIdentity const&, LocalFileIdentity const&)
    -> bool
    = default;

  friend auto inspect(auto& f, LocalFileIdentity& x) -> bool {
    return f.object(x).fields(f.field("dev", x.dev), f.field("ino", x.ino),
                              f.field("size", x.size),
                              f.field("mtime", x.mtime));
  }
};

/// Pending post-commit cleanup target carrying the identity observed during
/// reading so destructive cleanup refuses to remove a concurrently replaced
/// file or object.
struct CleanupEntry {
  std::string path;
  Option<storage::Tag> tag = None{};
  Option<LocalFileIdentity> local = None{};

  friend auto inspect(auto& f, CleanupEntry& x) -> bool {
    auto tag_str
      = x.tag ? Option<std::string>{std::string{x.tag->value()}} : None{};
    auto ok
      = f.object(x).fields(f.field("path", x.path), f.field("tag", tag_str),
                           f.field("local", x.local));
    if (ok) {
      x.tag = tag_str ? Option<storage::Tag>{storage::Tag{std::move(*tag_str)}}
                      : Option<storage::Tag>{None{}};
    }
    return ok;
  }
};

/// The file being processed: its persisted state plus runtime reading state.
/// Only `file` is serialized into the legacy positional checkpoint slot.
struct ActiveFile {
  TrackedFile file;
  Option<SourceStream> stream = None{};
  Option<ir::Plan> plan = None{};
  Option<LocalFileIdentity> local_identity = None{};
  /// Set to true only when the source finished reading cleanly (EOF reached or
  /// handle handed off). Guards destructive `remove`/`rename` cleanup.
  bool read_ok = false;

  friend auto inspect(auto& f, ActiveFile& x) -> bool {
    return inspect(f, x.file);
  }
};

/// Base class for object-store and local-file source operators.
///
/// Derived classes only need to implement `open_target(OpCtx&)`.
template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
class FromObjectStoreOperator : public Operator<void, Output> {
public:
  explicit FromObjectStoreOperator(FromObjectStoreArgs args)
    : base_args_{std::move(args)} {
  }

  auto start(JobId job, OpCtx& ctx) -> Task<void> final;
  auto await_task(diagnostic_handler& dh) const -> Task<Any> final;
  auto process_task(Any result, Push<Output>& push, OpCtx& ctx)
    -> Task<void> final;
  auto process_sub(SubKeyView key, Output slice, Push<Output>& push, OpCtx& ctx)
    -> Task<void> final;
  auto finish_sub(SubKeyView key, Push<Output>& push, OpCtx& ctx)
    -> Task<void> final;
  auto finish_sub(SubKeyView key, failure error, Push<Output>& push, OpCtx& ctx)
    -> Task<void> final;
  auto finalize(Push<Output>& push, OpCtx& ctx) -> Task<FinalizeBehavior> final;
  auto state() -> OperatorState final;
  auto snapshot(Serde& serde) -> void final;
  auto post_commit(OpCtx& ctx) -> Task<void> final;

protected:
  /// Resolves startup arguments and returns either a local POSIX target or a
  /// configured `storage::ObjectStoreClient` target.
  virtual auto open_target(OpCtx& ctx) -> Task<failure_or<SourceTarget>> = 0;

private:
  struct ScanComplete {
    std::vector<DiscoveredObject> files;
  };

  struct FileOpen {
    uint64_t file_id;
    Result<SourceStream, BackendError> stream;
  };

  struct ReadProgress {
    uint64_t file_id;
    Result<chunk_ptr, BackendError> result;
  };

  struct SubFinished {
    uint64_t file_id;
    bool sub_ok = true;
  };

  struct HandleOpen {
    uint64_t file_id;
    Result<FileHandle, BackendError> handle;
    Option<LocalFileIdentity> local_identity = None{};
  };

  using AwaitResult
    = variant<ScanComplete, FileOpen, ReadProgress, SubFinished, HandleOpen>;

  static constexpr size_t read_size = 10uz * 1024 * 1024;

  auto stat_path(std::string const& path) const
    -> Task<Result<Option<DiscoveredObject>, BackendError>>;
  auto open_stream_at(std::string const& path, int64_t offset,
                      Option<storage::Tag> if_match) const
    -> Task<Result<SourceStream, BackendError>>;
  auto remove_path(CleanupEntry const& entry, diagnostic_handler& dh) const
    -> Task<void>;
  auto move_path(CleanupEntry const& entry, std::string const& target,
                 diagnostic_handler& dh) const
    -> Task<Result<void, BackendError>>;
  auto cleanup_file(CleanupEntry entry, base_ctx ctx) const -> Task<void>;
  auto cleanup_files(base_ctx ctx) -> Task<void>;
  auto restore(OpCtx& ctx) -> Task<void>;
  auto restore_processing(OpCtx& ctx) -> Task<void>;
  auto spawn_scan_task(OpCtx& ctx) -> void;
  auto is_globbing() const -> bool;
  auto owns(std::string_view path) const -> bool;
  auto is_scan_reporter() const -> bool;
  auto is_current_file(uint64_t file_id) const -> bool;
  auto start_next_job(OpCtx& ctx) -> void;
  auto prepare_job(ActiveFile& job, OpCtx& ctx) -> failure_or<void>;
  auto resume_job(OpCtx& ctx) -> void;
  auto spawn_job_sub(OpCtx& ctx) -> Task<AnySubHandle&>;
  auto enqueue_read(OpCtx& ctx) -> void;
  auto enqueue_open_handle(OpCtx& ctx) -> void;
  auto skip_job(OpCtx& ctx) -> void;
  auto emit_backend_error(std::string message, BackendError const& err,
                          location loc, diagnostic_handler& dh,
                          severity sev = severity::error) const -> void;

  template <class F>
    requires std::is_invocable_r_v<Task<AwaitResult>, F>
  auto enqueue_task(OpCtx& ctx, F f) -> void {
    ctx.spawn_task([this, f = std::move(f)]() mutable -> Task<void> {
      co_await results_->enqueue(co_await std::invoke(std::move(f)));
    });
  }

  FromObjectStoreArgs base_args_;
  Option<SourceTarget> target_;
  glob glob_;
  std::string root_path_;
  JobId job_;
  bool scan_complete_ = false;
  SeenFileSet previous_;
  SeenFileSet current_;
  std::deque<TrackedFile> pending_;
  Option<ActiveFile> processing_;
  uint64_t next_file_id_ = 0;
  std::vector<CleanupEntry> cleanup_pending_;
  mutable Box<BoundedQueue<AwaitResult>> results_{std::in_place, 2};
  MetricsCounter bytes_read_counter_;
  MetricsCounter events_read_counter_;
  Meter transport_bytes_in_;
  bool file_handles_ = false;
};

/// Common arguments for object-store and local-file sink operators.
struct ToObjectStoreArgs {
  static constexpr uint64_t default_max_size = uint64_t{100} * 1024 * 1024;
  static constexpr duration default_timeout = std::chrono::minutes{5};

  StartupArgument<nova::Secret> url;
  Option<located<uint64_t>> max_size;
  Option<located<duration>> timeout;
  located<ir::pipeline> pipe;
  Option<ast::expression> partition_by;

  /// Registers the common sink fields on a Describer, optionally running an
  /// extra validator as part of the combined `validate` closure.
  template <class Args, class... Impls, class F = decltype([](DescribeCtx&) {})>
    requires std::derived_from<Args, ToObjectStoreArgs>
             and std::invocable<F, DescribeCtx&>
  static auto describe_to(Describer<Args, Impls...>& d, F extra = {}) -> void {
    d.template positional<StartupArgument<nova::Secret>>(
      "url", &ToObjectStoreArgs::url);
    auto max_size_arg = d.template named<located<uint64_t>>(
      "max_size", &ToObjectStoreArgs::max_size);
    auto timeout_arg = d.template named<located<duration>>(
      "timeout", &ToObjectStoreArgs::timeout);
    auto partition_arg = d.template named<ast::expression>(
      "partition_by", &ToObjectStoreArgs::partition_by, "list<field>");
    auto pipe_arg
      = d.pipeline(&ToObjectStoreArgs::pipe, SubOptimize::from_downstream);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      if (auto max_size = ctx.get(max_size_arg)) {
        if (max_size->inner == 0) {
          diagnostic::error("`max_size` must be a positive number")
            .primary(max_size->source)
            .emit(ctx);
        }
      }
      if (auto timeout = ctx.get(timeout_arg)) {
        if (timeout->inner <= duration::zero()) {
          diagnostic::error("`timeout` must be a positive duration")
            .primary(timeout->source)
            .emit(ctx);
        }
      }
      if (auto partition_by = ctx.get(partition_arg)) {
        if (auto l = try_as<ast::list>(*partition_by)) {
          for (auto const& item : l->items) {
            match(
              item,
              [&](ast::spread const&) {
                diagnostic::error(
                  "spread expressions are not allowed in `partition_by`")
                  .emit(ctx);
              },
              [&](ast::expression const& expr) {
                if (not ast::field_path::try_from(expr)) {
                  diagnostic::error(
                    "`partition_by` list items must be field selectors")
                    .primary(expr)
                    .emit(ctx);
                }
              });
          }
        } else if (not ast::field_path::try_from(*partition_by)) {
          diagnostic::error("`partition_by` must be a field selector or a "
                            "list of field selectors")
            .primary(*ctx.get_location(partition_arg))
            .emit(ctx);
        }
      }
      extra(ctx);
      return {};
    });
    d.spawner([pipe_arg]<class Input>(DescribeCtx& ctx)
                -> failure_or<Option<SpawnWith<Args, Input>>> {
      if constexpr (std::same_as<Input, table_slice>
                    or std::same_as<Input, nova::Events>) {
        TRY(auto pipe, ctx.get(pipe_arg));
        TRY(auto output, pipe.inner.infer_type(tag_v<Input>, ctx));
        if (output.template is_not<chunk_ptr>()) {
          diagnostic::error("pipeline must return bytes")
            .primary(pipe)
            .emit(ctx);
          return failure::promise();
        }
      }
      return None{};
    });
  }
};

/// Base class for object-store and local-file sink operators.
template <class Input = table_slice>
class ToObjectStoreOperator : public Operator<Input, void> {
public:
  explicit ToObjectStoreOperator(ToObjectStoreArgs args)
    : base_args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> final;
  auto process(Input input, OpCtx& ctx) -> Task<void> final;
  auto process_sub(SubKeyView key, chunk_ptr chunk, OpCtx& ctx)
    -> Task<void> final;
  auto finish_sub(SubKeyView key, OpCtx& ctx) -> Task<void> final;
  auto await_task(diagnostic_handler& dh) const -> Task<Any> final;
  auto process_task(Any result, OpCtx& ctx) -> Task<void> final;
  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> final;
  auto prepare_snapshot(OpCtx& ctx) -> Task<void> final;
  auto state() -> OperatorState final;

protected:
  /// Evaluates the URL argument and returns the raw URL string (may contain
  /// `**` and `{uuid}` placeholders).
  virtual auto resolve_url(OpCtx& ctx) -> Task<failure_or<std::string>> = 0;

  /// Creates the sink target from the placeholder-sanitized URL and returns
  /// the target together with the path containing the safe tokens.
  virtual auto
  open_target(std::string const& sanitized_url, diagnostic_handler& dh)
    -> Task<failure_or<SinkTarget>>
    = 0;

  /// Optional per-slice transform before partition routing.
  virtual auto preprocess(Input input, OpCtx& ctx) -> Task<Input>;

  /// Optional hook called at the top of `start()` before `resolve_url`.
  virtual auto setup_args(ToObjectStoreArgs& args, OpCtx& ctx)
    -> Task<failure_or<void>>;

private:
  struct Partition {
    data key;
    Option<SinkStream> stream;
    size_t stream_bytes = 0;
    time created = time::clock::now();
    bool is_rotating = false;
    folly::CancellationSource cancel_timeout;
  };

  struct RotateRequested {
    int64_t sub_key;
  };

  using Message = variant<RotateRequested>;

  struct State {
    std::unordered_map<int64_t, Partition> partitions;
    std::unordered_map<data, int64_t> key_to_sub;
  };

  auto find_partition(int64_t sk) -> Task<Option<Partition&>>;
  auto open_stream(Partition& part, diagnostic_handler& dh) const
    -> Task<failure_or<void>>;
  auto close_stream(Partition& part, diagnostic_handler& dh) const
    -> Task<void>;
  auto rotate(int64_t sk) -> Task<void>;

  ToObjectStoreArgs base_args_;
  Option<SinkTarget> target_;
  FsUrlTemplate template_;
  std::vector<nova::Evaluator> partition_evaluators_;
  Option<nova::DropTree> partition_drop_;
  int64_t next_sub_key_ = 0;
  Mutex<State> state_{State{}};
  size_t partition_count_ = 0;
  mutable Box<folly::coro::UnboundedQueue<Message>> control_queue_{
    std::in_place,
  };
  bool finalized_ = false;
  MetricsCounter bytes_written_counter_;
  MetricsCounter events_written_counter_;
  Meter transport_bytes_out_;
};

} // namespace tenzir
