//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/async.hpp"
#include "tenzir/async/bounded_queue.hpp"
#include "tenzir/async/future_util.hpp"
#include "tenzir/async/mutex.hpp"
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
#include "tenzir/pipeline_metrics.hpp"
#include "tenzir/tql2/ast.hpp"

#include <arrow/filesystem/filesystem.h>
#include <arrow/io/interfaces.h>
#include <arrow/result.h>
#include <arrow/util/future.h>
#include <arrow/util/uri.h>
#include <folly/coro/FutureUtil.h>
#include <folly/coro/Task.h>
#include <folly/coro/UnboundedQueue.h>
#include <folly/futures/Future.h>

#include <deque>
#include <unordered_map>
#include <unordered_set>

namespace tenzir {

/// Prepends `prefix` to `url` unless it already starts with it, and parses the
/// result as a URI.
auto parse_uri(std::string url, std::string_view prefix, location source,
               diagnostic_handler& dh) -> failure_or<arrow::util::Uri>;

/// Common arguments for Arrow filesystem-based operators.
struct FromArrowFsArgs {
  StartupArgument<nova::Secret> url;
  Option<located<duration>> watch;
  Option<location> remove;
  Option<ast::lambda_expr> rename;
  Option<duration> max_age;
  located<ir::pipeline> pipe;
  let_id file_info;

  /// Registers the common ArrowFsArgs fields on a Describer, optionally
  /// running an extra validator as part of the combined `validate` closure.
  template <class Args, class... Impls, class F = decltype([](DescribeCtx&) {})>
    requires std::derived_from<Args, FromArrowFsArgs>
             and std::invocable<F, DescribeCtx&>
  static auto describe_to(Describer<Args, Impls...>& d, F extra = {})
    -> Argument<Args, located<ir::pipeline>> {
    d.template positional<StartupArgument<nova::Secret>>("url",
                                                         &FromArrowFsArgs::url);
    auto watch_arg
      = d.template named<located<duration>>("watch", &FromArrowFsArgs::watch);
    auto remove_arg = d.named("remove", &FromArrowFsArgs::remove);
    auto rename_arg
      = d.template named<ast::lambda_expr>("rename", &FromArrowFsArgs::rename);
    auto max_age_arg
      = d.template named<duration>("max_age", &FromArrowFsArgs::max_age);
    auto pipe_arg
      = d.pipeline(&FromArrowFsArgs::pipe, SubOptimize::from_downstream,
                   {{"file", &FromArrowFsArgs::file_info}});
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
};

/// Convert an Arrow Future to a folly Task.
template <class T>
auto arrow_future_to_task(arrow::Future<T> future) -> Task<arrow::Result<T>> {
  auto [promise, sf] = folly::makePromiseContract<arrow::Result<T>>();
  future.AddCallback(
    [promise = std::move(promise)](arrow::Result<T> const& result) mutable {
      promise.setValue(result);
    });
  co_return co_await to_task_interrupt_on_cancel(std::move(sf));
}

inline auto arrow_future_to_task(arrow::Future<arrow::internal::Empty> future)
  -> Task<arrow::Status> {
  auto [promise, sf] = folly::makePromiseContract<arrow::Status>();
  future.AddCallback(
    [promise = std::move(promise)](arrow::Status const& status) mutable {
      promise.setValue(status);
    });
  co_return co_await to_task_interrupt_on_cancel(std::move(sf));
}

/// Persisted state for a file that is pending or being actively processed.
struct TrackedFile {
  std::string path;
  Option<time> mtime;
  /// The size at discovery. A reader's position within a file only applies to
  /// the same file, and an object store's mtime may not change when an object
  /// is overwritten within the same second.
  int64_t size = 0;
  int64_t offset = 0;
  uint64_t file_id = 0;

  friend auto inspect(auto& f, TrackedFile& x) -> bool {
    return f.object(x).fields(f.field("path", x.path),
                              f.field("offset", x.offset),
                              f.field("mtime", x.mtime),
                              f.field("size", x.size),
                              f.field("file_id", x.file_id));
  }
};

/// The file being processed: its persisted state plus what reading it takes
/// at runtime. Only `file` is part of a checkpoint.
struct ActiveFile {
  TrackedFile file;
  /// The stream that bytes are read from, unless the file is handed over.
  std::shared_ptr<arrow::io::InputStream> istream = nullptr;
  /// The planned subpipeline, until it is spawned.
  Option<ir::Plan> plan = None{};

  friend auto inspect(auto& f, ActiveFile& x) -> bool {
    return inspect(f, x.file);
  }
};

/// Signals that a directory scan has completed with the discovered files.
struct ScanComplete {
  std::vector<arrow::fs::FileInfo> files;
};

/// Result of opening a file for reading.
struct FileOpen {
  uint64_t file_id;
  arrow::Result<std::shared_ptr<arrow::io::InputStream>> istream;
};

/// Result of reading a chunk from an active file.
struct ReadProgress {
  uint64_t file_id;
  arrow::Result<std::shared_ptr<arrow::Buffer>> result;
};

/// Signals that a subpipeline has finished.
struct SubFinished {
  uint64_t file_id;
};

/// Result of opening a file for random access, to hand it over as a whole.
struct HandleOpen {
  uint64_t file_id;
  arrow::Result<FileHandle> handle;
};

using AwaitResult
  = variant<ScanComplete, FileOpen, ReadProgress, SubFinished, HandleOpen>;

using FileSystemPtr = std::shared_ptr<arrow::fs::FileSystem>;

/// Splits a path at the first `/` into two parts.
auto split_at_first_slash(std::string_view path)
  -> std::pair<std::string, std::string>;

/// Converts an Arrow filesystem TimePoint to an Option<time>.
/// Returns None for Arrow's kNoTime sentinel.
inline auto to_option_time(arrow::fs::TimePoint tp) -> Option<time> {
  if (tp == arrow::fs::kNoTime) {
    return {};
  }
  return tp;
}

/// Serializable representation of a previously seen file.
struct SeenFile {
  std::string path;
  Option<time> mtime;
  int64_t size = 0;

  SeenFile() = default;

  SeenFile(arrow::fs::FileInfo const& file)
    : path{file.path()},
      mtime{to_option_time(file.mtime())},
      size{file.size()} {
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
    return hash(file.path, data{file.mtime}, file.size);
  }
};

using SeenFileSet = std::unordered_set<SeenFile, SeenFileHasher>;

struct MakeFilesystemResult {
  FileSystemPtr fs;
  std::string path;
};

/// Base class for Arrow filesystem-based source operators.
///
/// Derived classes must implement:
/// - `make_filesystem()`
/// - `remove_file()`
/// - `resolve_url()`
///
/// The base class handles:
///   - File discovery (with glob matching)
///   - Watch mode (periodic re-scanning)
///   - Job queue management (one file at a time)
///   - Subpipeline spawning per file
///   - File cleanup (remove/rename after processing)
///
/// Parallelism:
///   Every instance scans the whole directory, but only claims the files that
///   hash to its own `JobId`. Ownership depends on the path alone, so
///   it is stable across rescans in watch mode and across restarts, and every
///   file is read, removed, and renamed by exactly one instance. An instance
///   processes its files one after another, so the number of files read at the
///   same time is the degree of parallelism.
template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
class FromArrowFsOperator : public Operator<void, Output> {
public:
  explicit FromArrowFsOperator(FromArrowFsArgs args)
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
  auto finalize(Push<Output>& push, OpCtx& ctx) -> Task<FinalizeBehavior> final;
  auto state() -> OperatorState final;
  auto snapshot(Serde& serde) -> void final;
  auto post_commit(OpCtx& ctx) -> Task<void> final;

protected:
  // Create the filesystem from the resolved URI.
  virtual auto
  make_filesystem(arrow::util::Uri const& uri, diagnostic_handler& dh)
    -> Task<failure_or<MakeFilesystemResult>>
    = 0;

  /// SDK specific calls to remove files that bypass Arrow's directory markers.
  virtual auto
  remove_file(std::string const& path, diagnostic_handler& dh) const
    -> Task<void>
    = 0;

  /// Moves a processed file, using copy-and-remove for object stores.
  virtual auto move_file(std::string const& source, std::string const& target,
                         diagnostic_handler& dh) const -> Task<arrow::Status>;

  /// Evaluates the URL argument and returns the parsed URI.
  virtual auto resolve_url(OpCtx& ctx) -> Task<failure_or<arrow::util::Uri>>
    = 0;

  auto filesystem() const -> std::shared_ptr<arrow::fs::FileSystem> const& {
    return fs_;
  }

private:
  static constexpr size_t read_size = 10uz * 1024 * 1024;

  auto cleanup_file(std::string path, base_ctx ctx) const -> Task<void>;
  auto cleanup_files(base_ctx ctx) -> Task<void>;
  auto restore(OpCtx& ctx) -> Task<void>;
  auto restore_processing(OpCtx& ctx) -> Task<void>;
  auto spawn_scan_task(OpCtx& ctx) -> void;
  auto is_globbing() const -> bool;
  /// Whether this instance is responsible for `path`.
  auto owns(std::string_view path) const -> bool;

  /// Whether this instance reports scan-level problems and cleans up directory
  /// markers. All instances scan the same directory, so exactly one of them
  /// must speak up to avoid emitting every scan diagnostic `degree` times.
  auto is_scan_reporter() const -> bool;

  /// Whether `file_id` identifies the file currently being processed. Results
  /// of an abandoned file can still arrive after the next one started.
  auto is_current_file(uint64_t file_id) const -> bool;

  /// Start processing the next pending file, if any.
  auto start_next_job(OpCtx& ctx) -> void;

  /// Plans the subpipeline of `job` for the input it gets.
  auto prepare_job(ActiveFile& job, OpCtx& ctx) -> failure_or<void>;
  /// Continues the file that was being processed at the last checkpoint.
  auto resume_job(OpCtx& ctx) -> void;
  auto spawn_job_sub(OpCtx& ctx) -> Task<AnySubHandle&>;
  auto enqueue_read(OpCtx& ctx) -> void;
  auto enqueue_open_handle(OpCtx& ctx) -> void;

  /// Abandon the file currently being processed and take the next one.
  auto skip_job(OpCtx& ctx) -> void;

  template <class F>
    requires std::is_invocable_r_v<Task<AwaitResult>, F>
  auto enqueue_task(OpCtx& ctx, F f) -> void {
    ctx.spawn_task([this, f = std::move(f)]() mutable -> Task<void> {
      co_await results_->enqueue(co_await std::invoke(std::move(f)));
    });
  }

  FromArrowFsArgs base_args_;
  FileSystemPtr fs_;
  glob glob_;
  std::string root_path_;

  /// Identifies this instance among the parallel instances of this operator.
  JobId job_;

  bool scan_complete_ = false;
  SeenFileSet previous_;
  SeenFileSet current_;
  std::deque<TrackedFile> pending_;
  Option<ActiveFile> processing_;
  uint64_t next_file_id_ = 0;
  std::vector<std::string> cleanup_pending_;
  mutable Box<BoundedQueue<AwaitResult>> results_{
    std::in_place,
    // One each for the scan task and the file being processed.
    2,
  };
  MetricsCounter bytes_read_counter_;
  MetricsCounter events_read_counter_;
  Meter transport_bytes_in_;
  /// Whether the subpipeline accepts files as a whole instead of their bytes.
  /// Fixed by the subpipeline definition.
  bool file_handles_ = false;
};

/// Common arguments for Arrow filesystem-based sink operators.
struct ToArrowFsArgs {
  static constexpr uint64_t default_max_size = uint64_t{100} * 1024 * 1024;
  static constexpr duration default_timeout = std::chrono::minutes{5};

  StartupArgument<nova::Secret> url;
  Option<located<uint64_t>> max_size;
  Option<located<duration>> timeout;
  located<ir::pipeline> pipe;
  Option<ast::expression> partition_by;

  /// Registers the common ToArrowFsArgs fields on a Describer, optionally
  /// running an extra validator as part of the combined `validate` closure.
  template <class Args, class... Impls, class F = decltype([](DescribeCtx&) {})>
    requires std::derived_from<Args, ToArrowFsArgs>
             and std::invocable<F, DescribeCtx&>
  static auto describe_to(Describer<Args, Impls...>& d, F extra = {}) -> void {
    d.template positional<StartupArgument<nova::Secret>>("url",
                                                         &ToArrowFsArgs::url);
    auto max_size_arg = d.template named<located<uint64_t>>(
      "max_size", &ToArrowFsArgs::max_size);
    auto timeout_arg
      = d.template named<located<duration>>("timeout", &ToArrowFsArgs::timeout);
    auto partition_arg = d.template named<ast::expression>(
      "partition_by", &ToArrowFsArgs::partition_by, "list<field>");
    auto pipe_arg
      = d.pipeline(&ToArrowFsArgs::pipe, SubOptimize::from_downstream);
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
              [&](const ast::spread&) {
                diagnostic::error(
                  "spread expressions are not allowed in `partition_by`")
                  .emit(ctx);
              },
              [&](const ast::expression& expr) {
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
    // `validate` runs without an input type. Check the subpipeline here so it
    // receives the actual Arrow or Nova input type during type inference.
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

/// Base class for Arrow filesystem-based sink operators.
///
/// Required overrides:
/// - `resolve_url()`     — evaluate the URL argument to a raw string (may
///                         contain `**` and `{uuid}` placeholders).
/// - `make_filesystem()` — build the Arrow filesystem from the sanitized
///                         URL and return it together with the object
///                         path extracted by `*Options::FromUri`.
///
/// Optional overrides:
/// - `setup_args()` — populate `args` fields that need an `OpCtx` (e.g.
///                    a built-in `pipe`, or a `url` synthesised from
///                    user-facing arguments). Called first in `start()`.
/// - `preprocess()` — transform each incoming slice before partition
///                    routing: inject synthetic columns, coerce types,
///                    or drop rows by returning an empty slice.
///
/// The base class handles:
///   - URL template parsing and placeholder sanitization via `FsUrlTemplate`.
///   - Partition-aware routing of table slices to per-partition sub-pipelines.
///   - Size- and age-based partition rotation, signalled through an
///     internal control queue.
///   - Stream lifecycle (open on first chunk, close on sub teardown,
///     flush on snapshot).
///
/// Checkpoint / restart semantics:
///   - `prepare_snapshot` flushes every open stream so bytes that have
///     been written are durable, but per-partition state is *not*
///     serialised.
///   - On restart the operator begins with zero partitions. A stream that
///     was open at checkpoint time is re-created on the next push;
///     without a `{uuid}` placeholder or a time-varying `partition_by`
///     value, this overwrites the previous file. `FsUrlTemplate::set_path`
///     already warns users when no `{uuid}` is present in the path.
///   - For multipart-upload backends (S3 / ABS / GCS) an in-flight upload
///     from before the checkpoint is orphaned on the server; rely on the
///     provider's multipart-abort lifecycle rule to clean it up.
template <class Input = table_slice>
class ToArrowFsOperator : public Operator<Input, void> {
public:
  explicit ToArrowFsOperator(ToArrowFsArgs args) : base_args_{std::move(args)} {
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
  /// Evaluates the URL argument and returns the raw URL string.
  /// The string may contain template placeholders (e.g. **, {uuid}).
  virtual auto resolve_url(OpCtx& ctx) -> Task<failure_or<std::string>> = 0;

  /// Creates the Arrow filesystem from the sanitized URL (template
  /// placeholders replaced by URI-safe tokens) and returns the filesystem
  /// plus the path extracted by *Options::FromUri (which will contain safe
  /// tokens — the base class restores real placeholders via
  /// FsUrlTemplate::set_path).
  virtual auto make_filesystem(std::string const& url, diagnostic_handler& dh)
    -> Task<failure_or<MakeFilesystemResult>>
    = 0;

  /// Called before partition routing for every incoming slice. Derived
  /// classes can inject synthetic columns (e.g. for partitioning on a
  /// derived value), coerce types, or drop rows by returning an empty
  /// slice. Default implementation is an identity transform.
  virtual auto preprocess(Input input, OpCtx& ctx) -> Task<Input>;

  /// Called at the top of `start()` before anything else. Lets derived
  /// classes populate `args` fields that need an `OpCtx` (e.g. a built-in
  /// `pipe` that requires a `compile_ctx`, or a `url` synthesised from
  /// other user-facing args). Default is a no-op.
  virtual auto setup_args(ToArrowFsArgs& args, OpCtx& ctx)
    -> Task<failure_or<void>>;

  /// Whether the operator should open output streams in append mode rather
  /// than truncating. The returned `Option<location>` carries the source
  /// location of the user-facing `append` argument so diagnostics can point
  /// at it. Only derived operators that target filesystems with efficient
  /// append support (currently local FS and Azure Blob) should override
  /// this; Arrow's S3 and GCS backends reject `OpenAppendStream` with
  /// `NotImplemented`. With a `{uuid}` placeholder in the path the flag is
  /// effectively a no-op, since every rotation produces a fresh filename.
  virtual auto append() const -> Option<location> {
    return {};
  }

  auto filesystem() const -> FileSystemPtr const& {
    return fs_;
  }

private:
  struct Partition {
    data key;
    std::shared_ptr<arrow::io::OutputStream> stream;
    size_t stream_bytes = 0;
    time created = time::clock::now();
    bool is_rotating = false;
    /// Fired by `finish_sub` so the deadline-based rotation timer wakes
    /// when the partition closes (size-based rotation, finalize) instead
    /// of lingering until `timeout` elapses.
    folly::CancellationSource cancel_timeout;
  };

  struct RotateRequested {
    int64_t sub_key;
  };
  using Message = variant<RotateRequested>;

  /// State shared between the operator's main loop (`process`, `finalize`,
  /// `prepare_snapshot`) and subpipeline drivers (`process_sub`,
  /// `finish_sub`). Guarded by `state_`. Arrow filesystem calls run via
  /// `spawn_blocking` *outside* the guard, so I/O across partitions is
  /// not serialised — only map mutations are.
  struct State {
    /// Sub-key → partition state. Inserted in `process()`, erased in
    /// `finish_sub`.
    std::unordered_map<int64_t, Partition> partitions;
    /// Partition key → currently-active sub-key. Erased by `process_sub`
    /// when rotation fires and by `finish_sub` on sub teardown, so the
    /// next push for the same key spawns a fresh sub. Keyed by `data`
    /// so that `std::hash<data>` can hash through a cheap view without
    /// copying the underlying list.
    std::unordered_map<data, int64_t> key_to_sub;
  };

  /// Briefly locks `state_` and returns a reference to partition `sk`, or
  /// `None` if it was already erased. The returned reference remains valid
  /// for the rest of the caller: `std::unordered_map` references survive
  /// inserts/rehashes, and the partition is only erased by `finish_sub(sk)`,
  /// which is serialised against its owning sub's driver.
  auto find_partition(int64_t sk) -> Task<Option<Partition&>>;

  auto open_stream(Partition& part, diagnostic_handler& dh) const
    -> Task<failure_or<void>>;
  auto close_stream(Partition& part, diagnostic_handler& dh) const
    -> Task<void>;

  /// Marks partition `sk` as rotating, drops its `key_to_sub` mapping,
  /// and enqueues `RotateRequested{sk}` for `process_task` to close the
  /// sub. Acquires the state lock; safe to call from any task. No-op if
  /// the partition is gone or already rotating.
  auto rotate(int64_t sk) -> Task<void>;

  ToArrowFsArgs base_args_;
  FileSystemPtr fs_;
  FsUrlTemplate template_;
  std::vector<nova::Evaluator> partition_evaluators_;
  Option<nova::DropTree> partition_drop_;
  int64_t next_sub_key_ = 0;

  Mutex<State> state_{State{}};

  /// Mirrors `state_->partitions.size()` for reads from `state()`, which is
  /// synchronous and cannot co_await. All updaters (`process`, `finish_sub`)
  /// and the reader (`state`, `finalize`) run serially on the operator's
  /// executor, so a plain counter suffices.
  size_t partition_count_ = 0;

  // Control-plane queue. `process_sub` enqueues `RotateRequested` when a
  // partition crosses the rotation threshold; `await_task` dequeues and
  // `process_task` dispatches. No separate notification primitive is
  // needed — the queue itself wakes the executor.
  mutable Box<folly::coro::UnboundedQueue<Message>> control_queue_{
    std::in_place,
  };

  bool finalized_ = false;
  MetricsCounter bytes_written_counter_;
  MetricsCounter events_written_counter_;
  Meter transport_bytes_out_;
};

} // namespace tenzir
