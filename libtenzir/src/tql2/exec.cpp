//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/tql2/exec.hpp"

#include "tenzir/arc.hpp"
#include "tenzir/async/executor.hpp"
#include "tenzir/async/fused.hpp"
#include "tenzir/async/mutex.hpp"
#include "tenzir/atomic.hpp"
#include "tenzir/co_match.hpp"
#include "tenzir/compile_ctx.hpp"
#include "tenzir/config.hpp"
#include "tenzir/configuration.hpp"
#include "tenzir/defaults.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/scope_guard.hpp"
#include "tenzir/detail/signal_guard.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/element_type.hpp"
#include "tenzir/execution_node_name_guard.hpp"
#include "tenzir/file_handle.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/nova_flag.hpp"
#include "tenzir/package.hpp"
#include "tenzir/pipeline.hpp"
#include "tenzir/pipeline_meters.hpp"
#include "tenzir/pipeline_observer.hpp"
#include "tenzir/profiler_snapshot.hpp"
#include "tenzir/series_builder.hpp"
#include "tenzir/session.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/source.hpp"
#include "tenzir/substitute_ctx.hpp"
#include "tenzir/tql2/ast.hpp"
#include "tenzir/tql2/eval.hpp"
#include "tenzir/tql2/parser.hpp"
#include "tenzir/tql2/plugin.hpp"
#include "tenzir/tql2/registry.hpp"
#include "tenzir/tql2/resolve.hpp"
#include "tenzir/tql2/tokens.hpp"
#include "tenzir/try.hpp"
#include "tenzir/unified.hpp"
#include "tenzir/workspace.hpp"

#include <arrow/util/utf8.h>
#include <caf/actor_from_state.hpp>
#include <caf/anon_mail.hpp>
#include <caf/config_value.hpp>
#include <caf/event_based_actor.hpp>
#include <caf/scheduler.hpp>
#include <caf/scoped_actor.hpp>
#include <caf/settings.hpp>
#include <folly/Demangle.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Sleep.h>
#include <folly/io/async/EventBase.h>
#include <tsl/robin_set.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <span>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>

namespace tenzir {

using namespace tenzir::si_literals;

namespace {
/// The packages installed in the configured package directories, by their
/// ids, where a later directory's package replaces an earlier one's.
auto installed_packages(diagnostic_handler& dh, caf::actor_system& sys)
  -> failure_or<std::vector<package>> {
  auto package_dirs = std::vector<std::filesystem::path>{};
  for (const auto& dir : config_dirs(sys.config())) {
    package_dirs.emplace_back(dir / "packages");
  }
  const auto& cfg = caf::content(sys.config());
  if (const auto* value = caf::get_if(&cfg, "tenzir.package-dirs")) {
    if (const auto* list = caf::get_if<caf::config_value::list>(value)) {
      for (const auto& entry : *list) {
        if (const auto* str = caf::get_if<std::string>(&entry)) {
          package_dirs.emplace_back(*str);
          continue;
        }
        diagnostic::error("entries in 'tenzir.package-dirs' must be strings")
          .note("got value of type {}", entry.type_name())
          .emit(dh);
        return failure::promise();
      }
    } else {
      diagnostic::error("'tenzir.package-dirs' must be a list of strings")
        .emit(dh);
      return failure::promise();
    }
  }
  auto packages_by_id = std::map<std::string, package>{};
  auto had_errors = false;
  auto processed_dirs = std::unordered_set<std::filesystem::path>{};
  processed_dirs.reserve(package_dirs.size());
  for (const auto& base_dir : package_dirs) {
    if (not processed_dirs.insert(base_dir).second) {
      continue;
    }
    auto ec = std::error_code{};
    if (not std::filesystem::exists(base_dir, ec)) {
      if (ec) {
        diagnostic::error("{}", ec)
          .note("while trying to access {}", base_dir)
          .emit(dh);
        had_errors = true;
      }
      continue;
    }
    if (not std::filesystem::is_directory(base_dir, ec)) {
      if (ec) {
        diagnostic::error("{}", ec)
          .note("while checking status of {}", base_dir)
          .emit(dh);
        had_errors = true;
      }
      continue;
    }
    if (std::filesystem::exists(base_dir / "package.yaml", ec)) {
      if (ec) {
        diagnostic::error("{}", ec)
          .note("while checking status of {}", base_dir / "package.yaml")
          .emit(dh);
        had_errors = true;
      }
      auto pkg = package::load(base_dir, dh, PackageContents::entities);
      if (not pkg) {
        had_errors = true;
        continue;
      }
      auto id = pkg->id;
      packages_by_id.insert_or_assign(id, std::move(*pkg));
      continue;
    }
    auto try_process_package = [&](const std::filesystem::path& pkg_dir) {
      auto pkg = package::load(pkg_dir, dh, PackageContents::entities);
      if (not pkg) {
        had_errors = true;
        return true;
      }
      auto id = pkg->id;
      packages_by_id.insert_or_assign(id, std::move(*pkg));
      return true;
    };
    if (std::filesystem::exists(base_dir / "package.yaml")) {
      try_process_package(base_dir);
      continue;
    }
    auto dir_it = std::filesystem::directory_iterator{base_dir, ec};
    if (ec) {
      diagnostic::error("{}", ec)
        .note("while enumerating packages in {}", base_dir)
        .emit(dh);
      had_errors = true;
      continue;
    }
    for (const auto& entry : dir_it) {
      auto entry_ec = std::error_code{};
      if (not entry.is_directory(entry_ec)) {
        if (entry_ec) {
          diagnostic::error("{}", entry_ec)
            .note("while checking status of {}", entry.path())
            .emit(dh);
          had_errors = true;
        }
        continue;
      }
      if (std::filesystem::exists(entry.path() / "package.yaml")) {
        try_process_package(entry.path());
      }
    }
  }
  if (had_errors) {
    return failure::promise();
  }
  auto packages = std::vector<package>{};
  packages.reserve(packages_by_id.size());
  for (auto& [id, pkg] : packages_by_id) {
    packages.push_back(std::move(pkg));
  }
  return packages;
}

/// Publishes the packages a pipeline run here may use, and returns what it
/// may name of them.
auto load_packages_for_exec(diagnostic_handler& dh, caf::actor_system& sys,
                            SourceMap* source_map)
  -> failure_or<ExternPrelude> {
  // In a workspace, a pipeline uses the packages the workspace uses, the way
  // its deployments would, and none installed elsewhere. `tenzir.workspace`
  // names one, or `none` for none. Otherwise, the unified command interface
  // looks for one from the current directory. The previous interface, the
  // default in v6 and earlier, loads packages from the configuration
  // directories and `tenzir.package-dirs` instead.
  auto const& cfg = caf::content(sys.config());
  auto root = Option<std::filesystem::path>{};
  if (auto const* chosen = caf::get_if<std::string>(&cfg, "tenzir.workspace")) {
    if (*chosen != "none") {
      root = std::filesystem::path{*chosen};
    }
  } else if (unified_mode(version::major)) {
    auto ec = std::error_code{};
    root = find_workspace(std::filesystem::current_path(ec));
  }
  auto workspace = Option<Workspace>{};
  if (root) {
    TRY(workspace, load_workspace(*root, dh));
  }
  auto installed = std::vector<package>{};
  if (not workspace) {
    TRY(installed, installed_packages(dh, sys));
  }
  auto guard = begin_registry_update();
  auto next = guard.current()->clone();
  auto prelude = ExternPrelude::all_packages_deprecated();
  if (workspace) {
    TRY(prelude, add_workspace_packages(*next, workspace->dependencies,
                                        workspace->packages, dh, source_map));
  } else {
    TRY(add_packages(*next, installed, dh, source_map,
                     PackageVisibility::all_deprecated));
  }
  guard.publish(std::shared_ptr<const registry>{std::move(next)});
  return prelude;
}

} // namespace

auto dump_tokens(std::span<token const> tokens, std::string_view source)
  -> bool {
  auto last = size_t{0};
  auto has_error = false;
  for (auto& token : tokens) {
    fmt::print("{:>15} {:?}\n", token.kind,
               source.substr(last, token.end - last));
    last = token.end;
    has_error |= token.kind == token_kind::error;
  }
  return not has_error;
}

namespace {

template <class T>
auto count_bytes(const OperatorMsg<T>& item) -> size_t {
  auto internal = sizeof(OperatorMsg<T>);
  auto external = match(
    item,
    [](const table_slice& slice) -> size_t {
      return slice.total_buffer_size();
    },
    [](const chunk_ptr& chunk) -> size_t {
      return chunk ? chunk->size() : 0;
    },
    [](const nova::Events& events) -> size_t {
      // Routing hands several lanes the same columns under different masks, so
      // this charges shared buffers once per message. That overestimates the
      // resident bytes of an exchange, but a queued message does keep the whole
      // batch alive, and an unaccounted one would make the limit meaningless.
      return events.approx_held_storage();
    },
    [](const FileHandle&) -> size_t {
      // The bytes behind a handle are accounted where they are read.
      return 0;
    },
    [](const Signal&) -> size_t {
      return 0;
    });
  return internal + external;
}

template <class T>
auto count_events(const OperatorMsg<T>& item) -> size_t {
  return match(
    item,
    [](const table_slice& slice) -> size_t {
      return slice.rows();
    },
    [](const chunk_ptr&) -> size_t {
      return 0;
    },
    [](const nova::Events& events) -> size_t {
      return static_cast<size_t>(events.active_count());
    },
    [](const FileHandle&) -> size_t {
      return 0;
    },
    [](const Signal&) -> size_t {
      return 0;
    });
}

/// Push wrapper for fused channels that tracks channel metrics.
template <class T>
class MeteredFusedPush final : public Push<OperatorMsg<T>> {
public:
  MeteredFusedPush(FusedSender<OperatorMsg<T>> sender, Arc<ChannelStats> stats)
    : sender_{std::move(sender)}, stats_{std::move(stats)} {
  }

  auto operator()(OperatorMsg<T> x) -> Task<void> override {
    stats_->in.record(count_bytes(x), count_events(x), is<Signal>(x));
    co_await sender_.send(std::move(x));
  }

private:
  FusedSender<OperatorMsg<T>> sender_;
  Arc<ChannelStats> stats_;
};

/// Pull wrapper for fused channels that tracks channel metrics.
template <class T>
class MeteredFusedPull final : public Pull<OperatorMsg<T>> {
public:
  MeteredFusedPull(FusedReceiver<OperatorMsg<T>> receiver,
                   Arc<ChannelStats> stats)
    : receiver_{std::move(receiver)}, stats_{std::move(stats)} {
  }

  auto operator()() -> Task<Option<OperatorMsg<T>>> override {
    auto result = co_await receiver_.recv();
    if (result.is_some()) {
      stats_->out.record(count_bytes(*result), count_events(*result),
                         is<Signal>(*result));
    }
    co_return result;
  }

private:
  FusedReceiver<OperatorMsg<T>> receiver_;
  Arc<ChannelStats> stats_;
};

/// Base class for `ProfilingExecutor` that holds the inner executor handle.
/// The specialization for `folly::IOExecutor` additionally forwards
/// `getEventBase()` and `getEventBaseKeepAlive()`.
template <class Handle>
class ProfilingExecutorBase : public Handle {
protected:
  explicit ProfilingExecutorBase(folly::Executor::KeepAlive<Handle> inner)
    : inner_{std::move(inner)} {
  }
  folly::Executor::KeepAlive<Handle> inner_;
};

template <>
class ProfilingExecutorBase<folly::IOExecutor> : public folly::IOExecutor {
public:
  auto getEventBase() -> folly::EventBase* override {
    return inner_->getEventBase();
  }

  auto getEventBaseKeepAlive()
    -> folly::Executor::KeepAlive<folly::EventBase> override {
    return inner_->getEventBaseKeepAlive();
  }

protected:
  explicit ProfilingExecutorBase(
    folly::Executor::KeepAlive<folly::IOExecutor> inner)
    : inner_{std::move(inner)} {
  }
  folly::Executor::KeepAlive<folly::IOExecutor> inner_;
};

/// Executor wrapper that forwards tasks to an inner executor while measuring
/// wall-clock time, thread CPU time, and task count. Also sets the
/// exec_node_name_guard thread-local for each continuation so that
/// per-operator tracking (e.g. allocator tagging) works in the async path.
///
/// An `enabled` flag gates measurement: inspection wraps executors at startup
/// but collects CPU time only while someone subscribes to metrics, so tasks
/// skip the clock reads otherwise. Without a flag, it always measures.
template <class Handle = folly::Executor>
class ProfilingExecutor final : public ProfilingExecutorBase<Handle> {
public:
  static auto
  make(folly::Executor::KeepAlive<Handle> inner,
       Option<Arc<ExecutorStats>> stats, Option<Arc<Atomic<bool>>> enabled,
       exec_node_name_guard::name_type name)
    -> folly::Executor::KeepAlive<Handle> {
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
    auto* ptr = new ProfilingExecutor{std::move(inner), std::move(stats),
                                      std::move(enabled), std::move(name)};
    return folly::Executor::makeKeepAlive(static_cast<Handle*>(ptr));
  }

  void add(folly::Func f) override {
    this->inner_->add([stats = stats_, enabled = enabled_, name = name_,
                       f = std::move(f)]() mutable {
      auto guard
        = exec_node_name_guard{name, exec_node_name_guard::type::folly};
      if (stats.is_none()
          or (enabled and not(*enabled)->load(std::memory_order_relaxed))) {
        f();
        return;
      }
      auto wall_start = std::chrono::steady_clock::now();
      struct timespec cpu_start = {};
      clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_start);
      f();
      auto wall_end = std::chrono::steady_clock::now();
      struct timespec cpu_end = {};
      clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_end);
      auto wall_delta = std::chrono::duration_cast<std::chrono::microseconds>(
                          wall_end - wall_start)
                          .count();
      auto cpu_delta = (cpu_end.tv_sec - cpu_start.tv_sec) * 1'000'000'000LL
                       + (cpu_end.tv_nsec - cpu_start.tv_nsec);
      if (wall_delta > 1'000'000) {
        TENZIR_VERBOSE(
          "add(): wall={}us cpu={}ns total_cpu={}ns "
          "tasks={}",
          wall_delta, cpu_delta,
          (*stats)->cpu_ns.load(std::memory_order::relaxed) + cpu_delta,
          (*stats)->task_count.load(std::memory_order::relaxed) + 1);
      }
      (*stats)->wall_ns.fetch_add(
        std::chrono::duration_cast<std::chrono::nanoseconds>(wall_end
                                                             - wall_start)
          .count(),
        std::memory_order::relaxed);
      (*stats)->cpu_ns.fetch_add(cpu_delta, std::memory_order::relaxed);
      (*stats)->task_count.fetch_add(1, std::memory_order::relaxed);
    });
  }

  auto keepAliveAcquire() noexcept -> bool override {
    auto previous = refs_.fetch_add(1, std::memory_order::relaxed);
    if (previous == 0) {
      TENZIR_ERROR("unexpected acquire of executor keep-alive");
    }
    return true;
  }

  auto keepAliveRelease() noexcept -> void override {
    auto previous = refs_.fetch_sub(1, std::memory_order::release);
    if (previous == 0) {
      TENZIR_ERROR("unexpected release of executor keep-alive");
    } else if (previous == 1) {
      std::atomic_thread_fence(std::memory_order::acquire);
      delete this;
    }
  }

private:
  ProfilingExecutor(folly::Executor::KeepAlive<Handle> inner,
                    Option<Arc<ExecutorStats>> stats,
                    Option<Arc<Atomic<bool>>> enabled,
                    exec_node_name_guard::name_type name)
    : ProfilingExecutorBase<Handle>{std::move(inner)},
      stats_{std::move(stats)},
      enabled_{std::move(enabled)},
      name_{name} {
  }
  Option<Arc<ExecutorStats>> stats_;
  Option<Arc<Atomic<bool>>> enabled_;
  Atomic<size_t> refs_{1};
  exec_node_name_guard::name_type name_;
};

/// Data channel between two operators.
template <class T>
struct OpChannel {
public:
  explicit OpChannel(ChannelId id, size_t max_bytes,
                     Option<Arc<ChannelStats>> stats,
                     Option<Ref<ChannelTap const>> tap)
    : id_{std::move(id)},
      max_bytes_{max_bytes},
      stats_{std::move(stats)},
      mutex_{Locked{}},
      tap_{std::move(tap)} {
  }

  auto send(OperatorMsg<T> x) -> Task<void> {
    auto bytes = count_bytes(x);
    // Update profiling counters.
    if (stats_.is_some()) {
      (*stats_)->in.record(bytes, count_events(x), is<Signal>(x));
    }
    auto lock = co_await mutex_.lock();
    lock->current_bytes += bytes;
    lock->queue.push_back(std::move(x));
    notify_receive_.notify_one();
    // Block sender if buffer exceeds capacity. Large messages may temporarily
    // exceed the limit, but the sender waits for drain before continuing.
    if (lock->current_bytes > max_bytes_) {
      auto bp_start = std::chrono::steady_clock::now();
      while (lock->current_bytes > max_bytes_) {
        lock.unlock();
        co_await notify_send_.wait();
        lock = co_await mutex_.lock();
      }
      if (stats_.is_some()) {
        auto bp_end = std::chrono::steady_clock::now();
        (*stats_)->add_backpressure(bp_start, bp_end);
      }
      // Cascade: wake the next blocked sender so it can re-check its
      // condition. This is needed when multiple senders (e.g., parallel
      // operator pull tasks) block on the same channel. Without this,
      // notify_one() from the receiver wakes one sender at a time, and
      // that sender may find the condition still unmet (other senders'
      // items remain), consuming the token without making progress.
      // The cascade propagates until all eligible senders have exited.
      notify_send_.notify_one();
    }
  }

  auto receive() -> Task<Option<OperatorMsg<T>>> {
    auto lock = co_await mutex_.lock();
    while (lock->queue.empty()) {
      if (sender_closed_.load(std::memory_order::acquire)) {
        // Cascade to the next blocked receiver: `close_sender()` only posts a
        // single notification, but every receiver must observe the closure.
        notify_receive_.notify_one();
        co_return None{};
      }
      lock.unlock();
      co_await notify_receive_.wait();
      lock = co_await mutex_.lock();
    }
    auto result = std::move(lock->queue.front());
    lock->queue.pop_front();
    auto bytes = count_bytes(result);
    lock->current_bytes -= bytes;
    lock.unlock();
    if (tap_) {
      capture_channel(**tap_, result);
    }
    // Update profiling counters.
    if (stats_.is_some()) {
      (*stats_)->out.record(bytes, count_events(result), is<Signal>(result));
    }
    notify_send_.notify_one();
    // Cascade to the next blocked receiver (MPMC safety).
    notify_receive_.notify_one();
    co_return result;
  }

  /// Close the sending side of the channel synchronously.
  ///
  /// Safe to call from destructors. Wakes up any waiting receiver so that it
  /// can observe the closure.
  void close_sender() {
    sender_closed_.store(true, std::memory_order::release);
    notify_receive_.notify_one();
  }

private:
  struct Locked {
    size_t current_bytes = 0;
    std::deque<OperatorMsg<T>> queue;
  };

  ChannelId id_;
  size_t max_bytes_;
  Option<Arc<ChannelStats>> stats_;
  // TODO: This can surely be written better?
  Mutex<Locked> mutex_;
  Notify notify_send_;
  Notify notify_receive_;
  Atomic<bool> sender_closed_ = false;
  Option<Ref<ChannelTap const>> tap_;
};

template <class T>
class OpPush final : public Push<OperatorMsg<T>> {
public:
  explicit OpPush(std::shared_ptr<OpChannel<T>> shared)
    : shared_{std::move(shared)} {
  }

  ~OpPush() override {
    if (shared_) {
      shared_->close_sender();
    }
  }
  OpPush(OpPush&&) = default;
  OpPush& operator=(OpPush&&) = default;
  OpPush(const OpPush&) = delete;
  OpPush& operator=(const OpPush&) = delete;

  auto operator()(OperatorMsg<T> x) -> Task<void> override {
    TENZIR_ASSERT(shared_);
    return shared_->send(std::move(x));
  }

private:
  std::shared_ptr<OpChannel<T>> shared_;
};

template <class T>
class OpPull final : public Pull<OperatorMsg<T>> {
public:
  explicit OpPull(std::shared_ptr<OpChannel<T>> shared)
    : shared_{std::move(shared)} {
  }

  ~OpPull() override = default;
  OpPull(OpPull&&) = default;
  OpPull& operator=(OpPull&&) = default;
  OpPull(const OpPull&) = delete;
  OpPull& operator=(const OpPull&) = delete;

  auto operator()() -> Task<Option<OperatorMsg<T>>> override {
    TENZIR_ASSERT(shared_);
    return shared_->receive();
  }

private:
  std::shared_ptr<OpChannel<T>> shared_;
};

class TestExecCtx final : public ExecCtx {
public:
  explicit TestExecCtx(Arc<registry const> reg, Profiler const& profiler,
                       bool has_terminal = false, bool is_hidden = false,
                       Option<Ref<PipelineObserver>> observer = None{},
                       Option<SecretStore&> secrets = None{},
                       Option<Ref<ContextHandles const>> contexts = None{},
                       Option<PipelineIdentity> pipeline = None{})
    : reg_{std::move(reg)},
      profiling_{is<NodeProfiler>(profiler) or is<PerfettoProfiler>(profiler)
                 or is<PlatformProfiler>(profiler)},
      record_backpressure_{is<PerfettoProfiler>(profiler)},
      metrics_receiver_{try_as<NodeProfiler>(profiler)
                          ? try_as<NodeProfiler>(profiler)->metrics
                          : metrics_receiver_actor{}},
      has_terminal_{has_terminal},
      is_hidden_{is_hidden},
      observer_{std::move(observer)},
      secrets_{secrets},
      contexts_{contexts},
      pipeline_{std::move(pipeline)} {
  }

  auto inspection() const -> Option<Ref<PipelineObserver>> override {
    return observer_;
  }

  /// Return the current set of channel profiles.
  ///
  /// Once a channel is deleted, its information will be returned from this
  /// function one final time before it gets erased. Thus, it is important to
  /// actually call this function if `profiling` is enabled.
  auto get_channel_profiles() -> std::vector<ChannelProfile> {
    auto lock = std::scoped_lock{mutex_};
    auto alive = channels_ | std::views::filter([](auto const& c) {
                   return c.stats.strong_count() > 1;
                 })
                 | std::ranges::to<std::vector>();
    return std::exchange(channels_, std::move(alive));
  }

  /// Return the current set of executor profiles.
  ///
  /// Once an executor is deleted, its information will be returned from this
  /// function one final time before it gets erased. Thus, it is important to
  /// actually call this function if `profiling` is enabled.
  auto get_executor_profiles() -> std::vector<ExecutorProfile> {
    auto lock = std::scoped_lock{mutex_};
    auto alive = executors_ | std::views::filter([](auto const& e) {
                   return e.stats.strong_count() > 1;
                 })
                 | std::ranges::to<std::vector>();
    return std::exchange(executors_, std::move(alive));
  }

  auto make_executor(OpId id, std::string name) -> OperatorExecutor override {
    auto [executor, stats] = wrap_executor(
      std::move(id), folly::getGlobalCPUExecutor(), std::move(name));
    return {std::move(executor), std::move(stats)};
  }

  auto make_io_executor(OpId id, std::string name)
    -> folly::Executor::KeepAlive<folly::IOExecutor> override {
    return wrap_executor<folly::IOExecutor>(
             std::move(id), folly::getGlobalIOExecutor(), std::move(name))
      .first;
  }

  auto make_counter(MetricsLabel label, MetricsDirection direction,
                    MetricsVisibility visibility, MetricsUnit type,
                    std::string_view connector) -> MetricsCounter override {
    return metrics_->make_counter(label, direction, visibility, type,
                                  connector);
  }

  auto metrics_receiver() const -> metrics_receiver_actor override {
    return metrics_receiver_;
  }

  auto is_hidden() const -> bool override {
    return is_hidden_;
  }

  auto has_terminal() const -> bool override {
    return has_terminal_;
  }

  auto take_metrics_snapshot() -> std::vector<MetricsSnapshotEntry> {
    return metrics_->take_snapshot();
  }

  auto meters() const -> Option<Arc<PipelineMeters>> override {
    return meters_;
  }

  /// What the operators metered, if they do.
  auto take_meter_snapshot() -> Option<std::vector<MeterSnapshotEntry>> {
    return meters_.map([](auto& meters) {
      return meters->take_snapshot();
    });
  }

  /// What all operators cost: their CPU time since the previous call, and the
  /// bytes waiting between them now.
  ///
  /// This drains the channel and executor profiles, so it must not be mixed
  /// with other consumers of them, and must be called regularly while
  /// profiling for the profiles of terminated operators to be reaped.
  auto take_resources() -> PipelineResources {
    auto now = std::chrono::steady_clock::now();
    auto interval
      = std::chrono::duration_cast<duration>(now - resources_taken_);
    resources_taken_ = now;
    auto executors = get_executor_profiles();
    auto channels = get_channel_profiles();
    auto cpu_ns = int64_t{0};
    auto baseline = std::unordered_map<OpId, int64_t>{};
    for (auto const& profile : executors) {
      auto current = profile.stats->cpu_ns.load(std::memory_order::relaxed);
      auto previous = resource_baseline_.find(profile.id);
      // A counter that decreased started over, so all of it is new.
      cpu_ns
        += previous == resource_baseline_.end() or current < previous->second
             ? current
             : current - previous->second;
      baseline.emplace(profile.id, current);
    }
    // A terminated operator was reported for the last time above.
    resource_baseline_ = std::move(baseline);
    auto queued = uint64_t{0};
    for (auto const& profile : channels) {
      // A channel reported for the last time is gone, and what it held with
      // it, so only the profiles that are still shared count.
      if (profile.stats.strong_count() > 1) {
        queued += profile.stats->queued_bytes();
      }
    }
    return {std::chrono::nanoseconds{cpu_ns}, interval, queued};
  }

  auto checkpoint_settings() const
    -> Option<CheckpointSettings const&> override {
    // No checkpointing for now.
    return None{};
  }

  auto secret_store() const -> Option<SecretStore&> override {
    return secrets_;
  }

  auto reg() const -> registry const& override {
    return *reg_;
  }

  auto contexts() const -> Option<Ref<ContextHandles const>> override {
    return contexts_;
  }

  auto pipeline() const -> Option<PipelineIdentity const&> override {
    if (pipeline_) {
      return *pipeline_;
    }
    return None{};
  }

protected:
  auto make_void(ChannelId id) -> PushPull<OperatorMsg<void>> override {
    return make_profiled_channel<void>(std::move(id), void_limit);
  }

  auto make_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<table_slice>> override {
    return make_profiled_channel<table_slice>(std::move(id), events_limit,
                                              std::move(tap));
  }

  auto make_tiny_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<table_slice>> override {
    return make_profiled_channel<table_slice>(std::move(id), events_tiny_limit,
                                              std::move(tap));
  }

  auto make_bytes(ChannelId id) -> PushPull<OperatorMsg<chunk_ptr>> override {
    return make_profiled_channel<chunk_ptr>(std::move(id), bytes_limit);
  }

  auto make_fused_void(ChannelId id) -> PushPull<OperatorMsg<void>> override {
    return make_profiled_fused_channel<void>(std::move(id));
  }

  auto make_fused_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<table_slice>> override {
    return make_profiled_fused_channel<table_slice>(std::move(id),
                                                    std::move(tap));
  }

  auto make_fused_bytes(ChannelId id)
    -> PushPull<OperatorMsg<chunk_ptr>> override {
    return make_profiled_fused_channel<chunk_ptr>(std::move(id));
  }

  auto make_nova_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<nova::Events>> override {
    return make_profiled_channel<nova::Events>(std::move(id), events_limit,
                                               std::move(tap));
  }

  auto make_fused_nova_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<nova::Events>> override {
    return make_profiled_fused_channel<nova::Events>(std::move(id),
                                                     std::move(tap));
  }

  auto make_tiny_nova_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<nova::Events>> override {
    return make_profiled_channel<nova::Events>(std::move(id), events_tiny_limit,
                                               std::move(tap));
  }

  auto make_files(ChannelId id) -> PushPull<OperatorMsg<FileHandle>> override {
    return make_profiled_channel<FileHandle>(std::move(id), void_limit);
  }

  auto make_fused_files(ChannelId id)
    -> PushPull<OperatorMsg<FileHandle>> override {
    return make_profiled_fused_channel<FileHandle>(std::move(id));
  }

private:
  /// Wraps an executor to contribute to the stats of the given operator and
  /// returns those stats alongside it.
  template <class Handle = folly::Executor>
  auto wrap_executor(OpId id, folly::Executor::KeepAlive<Handle> inner,
                     std::string name = {})
    -> std::pair<folly::Executor::KeepAlive<Handle>, Option<Arc<ExecutorStats>>> {
    auto alloc_name = exec_node_name_guard::name_type{};
    std::copy_n(name.begin(), std::min(name.size(), alloc_name.size()),
                alloc_name.begin());
    if (not profiling_ and not observer_) {
      return {ProfilingExecutor<Handle>::make(std::move(inner), None{}, None{},
                                              alloc_name),
              None{}};
    }
    // The profiler needs complete counters. Inspection alone measures only
    // while metrics are subscribed.
    auto enabled = Option<Arc<Atomic<bool>>>{};
    if (not profiling_) {
      enabled = (*observer_)->metrics_collection_enabled();
    }
    auto stats = make_executor_stats(std::move(id), std::move(name));
    return {ProfilingExecutor<Handle>::make(std::move(inner), stats,
                                            std::move(enabled), alloc_name),
            std::move(stats)};
  }

  /// CPU and IO executors and all parallel lanes share one operator's stats.
  auto make_executor_stats(OpId id, std::string name) -> Arc<ExecutorStats> {
    auto lock = std::scoped_lock{mutex_};
    if (not profiling_) {
      std::erase_if(executors_, [](auto const& profile) {
        return profile.stats.strong_count() == 1;
      });
    }
    for (auto const& profile : executors_) {
      if (profile.id == id) {
        return profile.stats;
      }
    }
    auto stats = Arc<ExecutorStats>{std::in_place};
    executors_.push_back(
      ExecutorProfile{std::move(id), stats, std::move(name)});
    return stats;
  }

  /// All physical lanes of one logical edge share its stats.
  auto make_channel_stats(ChannelId const& id, element_type_tag type)
    -> Option<Arc<ChannelStats>> {
    if (not profiling_ and not observer_) {
      return None{};
    }
    auto lock = std::scoped_lock{mutex_};
    if (not profiling_) {
      std::erase_if(channels_, [](auto const& profile) {
        return profile.stats.strong_count() == 1;
      });
    }
    for (auto const& profile : channels_) {
      if (profile.id == id) {
        return profile.stats;
      }
    }
    auto stats = Arc<ChannelStats>{std::in_place};
    stats->record_backpressure = record_backpressure_;
    channels_.push_back(ChannelProfile{id, stats, type});
    return stats;
  }

  /// Create an operator channel with the specified memory limit and collect
  /// its profile.
  ///
  /// Note that the limit can be exceeded due to (a) pending writes to the
  /// queue which are still in memory but not yet pushed to the queue, and (b)
  /// very big individual items that exceed the total capacity by themselves,
  /// as we eventually let them through since we need to transmit them.
  template <class T>
  auto make_profiled_channel(ChannelId id, size_t max_bytes,
                             Option<Ref<ChannelTap const>> tap = None{})
    -> PushPull<OperatorMsg<T>> {
    auto stats = make_channel_stats(id, tag_v<T>);
    if (stats) {
      // Every physical lane contributes to the logical edge's capacity.
      (*stats)->capacity.fetch_add(max_bytes, std::memory_order::relaxed);
    }
    auto shared = std::make_shared<OpChannel<T>>(std::move(id), max_bytes,
                                                 stats, std::move(tap));
    return {OpPush<T>{shared}, OpPull<T>{shared}, std::move(stats)};
  }

  /// Create a fused channel and collect its profile.
  template <class T>
  auto make_profiled_fused_channel(ChannelId id,
                                   Option<Ref<ChannelTap const>> tap = None{})
    -> PushPull<OperatorMsg<T>> {
    auto stats = make_channel_stats(id, tag_v<T>);
    auto [sender, receiver] = fused_channel<OperatorMsg<T>>(std::move(tap));
    if (stats.is_some()) {
      return {MeteredFusedPush<T>{std::move(sender), *stats},
              MeteredFusedPull<T>{std::move(receiver), *stats},
              std::move(stats)};
    }
    return FusedSenderReceiver<OperatorMsg<T>>{std::move(sender),
                                               std::move(receiver)}
      .into_push_pull();
  }

  Arc<PipelineMetrics> metrics_{std::in_place};
  /// Only operators of the columnar event model meter.
  Option<Arc<PipelineMeters>> meters_
    = nova_enabled() ? Option<Arc<PipelineMeters>>{std::in_place, std::in_place}
                     : None{};
  Arc<registry const> reg_;
  bool profiling_;
  bool record_backpressure_;
  metrics_receiver_actor metrics_receiver_;
  bool has_terminal_;
  bool is_hidden_;
  Option<Ref<PipelineObserver>> observer_;
  Option<SecretStore&> secrets_;
  Option<Ref<ContextHandles const>> contexts_;
  Option<PipelineIdentity> pipeline_;
  std::mutex mutex_;
  std::vector<ChannelProfile> channels_;
  /// The CPU time of each operator at the previous `take_resources`.
  std::unordered_map<OpId, int64_t> resource_baseline_;
  /// When `take_resources` last ran, or the context was made, which precedes
  /// any operator.
  std::chrono::steady_clock::time_point resources_taken_
    = std::chrono::steady_clock::now();
  std::vector<ExecutorProfile> executors_;
#if TENZIR_DEBUG_ASYNC
  // These numbers block the channel immediately for testing purposes.
  static constexpr auto void_limit = 0;
  static constexpr auto events_limit = 0;
  static constexpr auto bytes_limit = 0;
  static constexpr auto events_tiny_limit = 0;
#else
  // Memory limit per channel type.
  static constexpr auto void_limit = 1_Ki;
  static constexpr auto events_limit = 32_Mi;
  static constexpr auto bytes_limit = 32_Mi;
  // Per-lane memory limit for channels whose number scales with the degree of
  // parallelism (scatter, gather, shuffle, broadcast, lane-to-lane).
  static constexpr auto events_tiny_limit = 1_Mi;
#endif
};

struct ProfileSample {
  std::chrono::steady_clock::time_point time;
  struct Channel {
    std::string name;
    element_type_tag type;
    size_t bytes_in;
    size_t bytes_out;
    size_t batches_in;
    size_t batches_out;
    size_t events_in;
    size_t events_out;
    size_t signals_in;
    size_t signals_out;
  };
  std::vector<Channel> channels;
  struct Executor {
    std::string name;
    std::string op_name;
    int64_t wall_ns;
    int64_t cpu_ns;
    size_t task_count;
  };
  std::vector<Executor> executors;
};

void write_profile(
  std::string const& path, std::vector<ProfileSample> const& samples,
  std::chrono::steady_clock::time_point t0,
  std::unordered_map<std::string,
                     std::vector<ChannelStats::BackpressureEvent>> const&
    backpressure_events) {
  auto f = std::ofstream{path};
  if (not f) {
    TENZIR_WARN("failed to open profile output file: {}", path);
    return;
  }
  // Parse channel names ("A -> B") and collect unique operator names from
  // both channels and executors. Boundary markers ("_") are skipped.
  auto op_names = std::vector<std::string>{};
  auto op_index = std::unordered_map<std::string, size_t>{};
  auto add_op = [&](std::string const& name) {
    if (name == "_") {
      return;
    }
    if (op_index.emplace(name, op_names.size()).second) {
      op_names.push_back(name);
    }
  };
  struct ChannelEndpoints {
    std::string sender;
    std::string receiver;
  };
  // An operator B is a child of operator A if B's name starts with "A-",
  // meaning A spawned a sub-pipeline containing B.
  auto is_child_of
    = [](std::string const& child, std::string const& parent) -> bool {
    return child.size() > parent.size() and child.starts_with(parent)
           and child[parent.size()] == '-';
  };
  auto channel_endpoints = std::unordered_map<std::string, ChannelEndpoints>{};
  for (auto const& sample : samples) {
    for (auto const& ch : sample.channels) {
      if (channel_endpoints.contains(ch.name)) {
        continue;
      }
      auto sep = ch.name.find(" -> ");
      TENZIR_ASSERT(sep != std::string::npos);
      auto sender = ch.name.substr(0, sep);
      auto receiver = ch.name.substr(sep + 4);
      add_op(sender);
      add_op(receiver);
      channel_endpoints[ch.name] = {std::move(sender), std::move(receiver)};
    }
    for (auto const& ex : sample.executors) {
      add_op(ex.name);
    }
  }
  // Build operator type name lookup from executor samples.
  auto op_type_names = std::unordered_map<std::string, std::string>{};
  for (auto const& sample : samples) {
    for (auto const& ex : sample.executors) {
      if (not ex.op_name.empty()) {
        op_type_names.emplace(ex.name, ex.op_name);
      }
    }
  }
  // Create separate "(subs)" entries for operators that have cross-boundary
  // channels to/from their sub-pipelines.
  auto sub_op_name = [](std::string const& parent) -> std::string {
    return fmt::format("{} (subs)", parent);
  };
  for (auto const& [name, ep] : channel_endpoints) {
    if (ep.sender != "_" and ep.receiver != "_") {
      if (is_child_of(ep.receiver, ep.sender)) {
        add_op(sub_op_name(ep.sender));
      } else if (is_child_of(ep.sender, ep.receiver)) {
        add_op(sub_op_name(ep.receiver));
      }
    }
  }
  // Sort operator names with natural ordering: numeric segments are compared
  // as numbers so "0/2" comes before "0/10". Main operators come first, then
  // (subs) entries, then sub-pipeline operators.
  auto natural_less = [](std::string_view a, std::string_view b) -> bool {
    auto ai = size_t{0};
    auto bi = size_t{0};
    while (ai < a.size() and bi < b.size()) {
      auto a_digit = std::isdigit(static_cast<unsigned char>(a[ai]));
      auto b_digit = std::isdigit(static_cast<unsigned char>(b[bi]));
      if (a_digit and b_digit) {
        // Compare numeric segments by value.
        auto a_start = ai;
        auto b_start = bi;
        while (ai < a.size()
               and std::isdigit(static_cast<unsigned char>(a[ai]))) {
          ++ai;
        }
        while (bi < b.size()
               and std::isdigit(static_cast<unsigned char>(b[bi]))) {
          ++bi;
        }
        auto a_len = ai - a_start;
        auto b_len = bi - b_start;
        if (a_len != b_len) {
          return a_len < b_len;
        }
        auto cmp = a.substr(a_start, a_len).compare(b.substr(b_start, b_len));
        if (cmp != 0) {
          return cmp < 0;
        }
      } else {
        if (a[ai] != b[bi]) {
          return a[ai] < b[bi];
        }
        ++ai;
        ++bi;
      }
    }
    return a.size() < b.size();
  };
  auto op_sort_key = [](std::string const& name) -> std::pair<size_t, size_t> {
    auto is_subs = name.ends_with(" (subs)");
    auto base = is_subs ? std::string_view{name}.substr(0, name.size() - 7)
                        : std::string_view{name};
    auto depth = std::count(base.begin(), base.end(), '-');
    return {static_cast<size_t>(depth) * 2 + (is_subs ? 1 : 0), 0};
  };
  std::sort(op_names.begin(), op_names.end(),
            [&](std::string const& a, std::string const& b) {
              auto ka = op_sort_key(a);
              auto kb = op_sort_key(b);
              if (ka.first != kb.first) {
                return ka.first < kb.first;
              }
              return natural_less(a, b);
            });
  op_index.clear();
  for (size_t i = 0; i < op_names.size(); ++i) {
    op_index[op_names[i]] = i;
  }
  // Use high pids to avoid Perfetto heuristics for low pid values.
  static constexpr auto pid_totals = 1000;
  auto op_pid = [](size_t idx) -> int {
    return static_cast<int>(idx) + 1001;
  };
  // Write the JSON.
  f << "{\n  \"traceEvents\": [\n";
  auto first_event = true;
  auto emit = [&](std::string const& json) {
    if (not first_event) {
      f << ",\n";
    }
    first_event = false;
    f << "    " << json;
  };
  // Metadata events for process group names and sort order.
  // Append " |" so Perfetto's auto-appended pid is visually separated.
  auto emit_process = [&](int pid, std::string const& name, int sort_index) {
    emit(fmt::format(
      R"pp({{"ph": "M", "pid": {}, "name": "process_name", "args": {{"name": "{} |"}}}})pp",
      pid, name));
    emit(fmt::format(
      R"pp({{"ph": "M", "pid": {}, "name": "process_sort_index", "args": {{"sort_index": {}}}}})pp",
      pid, sort_index));
  };
  // Look up the operator type name for a given op name. The op name may have
  // a suffix like " (subs)", so we strip it to find the base ID.
  auto display_name = [&](std::string const& name) -> std::string {
    auto base = name;
    auto space = base.find(' ');
    if (space != std::string::npos) {
      base = base.substr(0, space);
    }
    auto it = op_type_names.find(base);
    if (it != op_type_names.end()) {
      return fmt::format("{}: {}", name, it->second);
    }
    return name;
  };
  emit_process(pid_totals, "Global", 0);
  for (size_t i = 0; i < op_names.size(); ++i) {
    emit_process(op_pid(i), display_name(op_names[i]), static_cast<int>(i) + 1);
  }
  auto emit_counter = [&](char const* name, int pid, int64_t us, double val) {
    emit(fmt::format(
      R"pp({{"ph": "C", "name": "{}", "pid": {}, "ts": {}, "args": {{" ": {}}}}})pp",
      name, pid, us, val));
  };
  // Per-operator aggregated channel metrics for a single sample.
  struct OpChannelAgg {
    size_t bytes_in = 0;
    size_t bytes_out = 0;
    size_t batches_in = 0;
    size_t batches_out = 0;
    size_t events_in = 0;
    size_t events_out = 0;
    size_t signals_in = 0;
    size_t signals_out = 0;
    size_t buffer_bytes = 0;
    size_t buffer_batches = 0;
    size_t buffer_events = 0;
    bool has_events_in = false;
    bool has_events_out = false;
    bool has_bytes_in = false;
    bool has_bytes_out = false;
  };
  // Build per-operator channel aggregates: "In" metrics go to the sender,
  // "Out" metrics go to the receiver. For cross-boundary channels (between a
  // parent operator and its sub-pipeline), the parent's side is routed to the
  // separate "(subs)" pid instead.
  auto aggregate_channels
    = [&](ProfileSample const& sample) -> std::vector<OpChannelAgg> {
    auto aggs = std::vector<OpChannelAgg>(op_names.size());
    for (auto const& ch : sample.channels) {
      auto it = channel_endpoints.find(ch.name);
      TENZIR_ASSERT(it != channel_endpoints.end());
      auto const& [sender, receiver] = it->second;
      // Determine where to route the sender's "In" metrics.
      auto sender_target = std::string{};
      if (sender != "_" and receiver != "_" and is_child_of(receiver, sender)) {
        sender_target = sub_op_name(sender);
      } else {
        sender_target = sender;
      }
      // Determine where to route the receiver's "Out" metrics.
      auto receiver_target = std::string{};
      if (sender != "_" and receiver != "_" and is_child_of(sender, receiver)) {
        receiver_target = sub_op_name(receiver);
      } else {
        receiver_target = receiver;
      }
      auto is_events = ch.type.is<table_slice>() or ch.type.is<nova::Events>();
      auto is_bytes = ch.type.is<chunk_ptr>();
      if (auto si = op_index.find(sender_target); si != op_index.end()) {
        auto& agg = aggs[si->second];
        agg.bytes_in += ch.bytes_in;
        agg.batches_in += ch.batches_in;
        agg.events_in += ch.events_in;
        agg.signals_in += ch.signals_in;
        auto clamp_sub = [](size_t a, size_t b) {
          return a >= b ? a - b : 0;
        };
        agg.buffer_bytes += clamp_sub(ch.bytes_in, ch.bytes_out);
        agg.buffer_batches += clamp_sub(ch.batches_in, ch.batches_out);
        if (is_events) {
          agg.buffer_events += clamp_sub(ch.events_in, ch.events_out);
        }
        agg.has_events_out |= is_events;
        agg.has_bytes_out |= is_bytes;
      }
      if (auto ri = op_index.find(receiver_target); ri != op_index.end()) {
        auto& agg = aggs[ri->second];
        agg.bytes_out += ch.bytes_out;
        agg.batches_out += ch.batches_out;
        agg.events_out += ch.events_out;
        agg.signals_out += ch.signals_out;
        agg.has_events_in |= is_events;
        agg.has_bytes_in |= is_bytes;
      }
    }
    return aggs;
  };
  // Emit all tracks in a single pass over samples, keeping previous-sample
  // state for rate computation.
  static constexpr auto ns_to_s = 1.0 / 1'000'000'000.0;
  auto prev_aggs = std::vector<OpChannelAgg>{};
  struct PrevExec {
    int64_t wall_ns = 0;
    int64_t cpu_ns = 0;
    size_t task_count = 0;
  };
  auto prev_execs = std::vector<PrevExec>{};
  for (size_t i = 0; i < samples.size(); ++i) {
    auto const& sample = samples[i];
    auto us
      = std::chrono::duration_cast<std::chrono::microseconds>(sample.time - t0)
          .count();
    auto interval_s = double{};
    if (i == 0) {
      interval_s = static_cast<double>(us) / 1'000'000.0;
    } else {
      auto prev_us = std::chrono::duration_cast<std::chrono::microseconds>(
                       samples[i - 1].time - t0)
                       .count();
      interval_s = static_cast<double>(us - prev_us) / 1'000'000.0;
    }
    if (interval_s <= 0.0) {
      interval_s = 0.001;
    }
    auto aggs = aggregate_channels(sample);
    // Build per-operator executor lookup for this sample.
    auto cur_execs = std::vector<PrevExec>(op_names.size());
    for (auto const& ex : sample.executors) {
      if (auto it = op_index.find(ex.name); it != op_index.end()) {
        auto& entry = cur_execs[it->second];
        entry.wall_ns += ex.wall_ns;
        entry.cpu_ns += ex.cpu_ns;
        entry.task_count += ex.task_count;
      }
    }
    // Totals accumulators.
    auto total_buffer_bytes = size_t{0};
    auto total_buffer_batches = size_t{0};
    auto total_buffer_events = size_t{0};
    auto total_wall_s = 0.0;
    auto total_cpu_s = 0.0;
    auto total_tasks = size_t{0};
    auto total_wall_pct = 0.0;
    auto total_cpu_pct = 0.0;
    auto total_tasks_per_s = 0.0;
    for (size_t oi = 0; oi < op_names.size(); ++oi) {
      auto pid = op_pid(oi);
      auto const& agg = aggs[oi];
      // CPU / executor metrics first.
      auto const& cur = cur_execs[oi];
      if (cur.wall_ns != 0 or cur.cpu_ns != 0 or cur.task_count != 0) {
        auto wall_s = static_cast<double>(cur.wall_ns) * ns_to_s;
        auto cpu_s = static_cast<double>(cur.cpu_ns) * ns_to_s;
        total_wall_s += wall_s;
        total_cpu_s += cpu_s;
        total_tasks += cur.task_count;
        auto const& prev = oi < prev_execs.size() ? prev_execs[oi] : PrevExec{};
        auto wall_pct = static_cast<double>(cur.wall_ns - prev.wall_ns)
                        * ns_to_s / interval_s;
        auto cpu_pct = static_cast<double>(cur.cpu_ns - prev.cpu_ns) * ns_to_s
                       / interval_s;
        auto tasks_per_s
          = static_cast<double>(cur.task_count - prev.task_count) / interval_s;
        total_wall_pct += wall_pct;
        total_cpu_pct += cpu_pct;
        total_tasks_per_s += tasks_per_s;
        emit_counter("A: CPU Active (%)", pid, us, cpu_pct * 100.0);
        emit_counter("B: CPU Active (s) (cumulative)", pid, us, cpu_s);
        emit_counter("C: CPU Wall (%)", pid, us, wall_pct * 100.0);
        emit_counter("D: CPU Wall (s) (cumulative)", pid, us, wall_s);
        emit_counter("E: Tasks/s", pid, us, tasks_per_s);
        emit_counter("F: Tasks (cumulative)", pid, us,
                     static_cast<double>(cur.task_count));
      }
      // Channel metrics — skip entirely for void-only operators.
      auto has_any_channel = agg.has_events_in or agg.has_events_out
                             or agg.has_bytes_in or agg.has_bytes_out;
      if (has_any_channel) {
        total_buffer_bytes += agg.buffer_bytes;
        total_buffer_batches += agg.buffer_batches;
        total_buffer_events += agg.buffer_events;
        auto d = [](size_t v) {
          return static_cast<double>(v);
        };
        auto rate = [&](size_t cur, size_t prev) {
          return d(cur - prev) / interval_s;
        };
        auto const& prev
          = oi < prev_aggs.size() ? prev_aggs[oi] : OpChannelAgg{};
        auto mb = [](size_t v) {
          return static_cast<double>(v) / 1'000'000.0;
        };
        auto mb_rate = [&](size_t cur, size_t prev) {
          return mb(cur - prev) / interval_s;
        };
        emit_counter("G: Buffer (MB)", pid, us, mb(agg.buffer_bytes));
        emit_counter("H: Buffer (batches)", pid, us, d(agg.buffer_batches));
        if (agg.has_events_out) {
          emit_counter("I: Buffer (events)", pid, us, d(agg.buffer_events));
        }
        emit_counter("J: MB In/s", pid, us,
                     mb_rate(agg.bytes_out, prev.bytes_out));
        emit_counter("K: MB In (cumulative)", pid, us, mb(agg.bytes_out));
        emit_counter("L: MB Out/s", pid, us,
                     mb_rate(agg.bytes_in, prev.bytes_in));
        emit_counter("M: MB Out (cumulative)", pid, us, mb(agg.bytes_in));
        emit_counter("N: Batches In/s", pid, us,
                     rate(agg.batches_out, prev.batches_out));
        emit_counter("O: Batches In (cumulative)", pid, us, d(agg.batches_out));
        emit_counter("P: Batches Out/s", pid, us,
                     rate(agg.batches_in, prev.batches_in));
        emit_counter("Q: Batches Out (cumulative)", pid, us, d(agg.batches_in));
        if (agg.has_events_in) {
          emit_counter("R: Events In/s", pid, us,
                       rate(agg.events_out, prev.events_out));
          emit_counter("S: Events In (cumulative)", pid, us, d(agg.events_out));
        }
        if (agg.has_events_out) {
          emit_counter("T: Events Out/s", pid, us,
                       rate(agg.events_in, prev.events_in));
          emit_counter("U: Events Out (cumulative)", pid, us, d(agg.events_in));
        }
        emit_counter("V: Signals In/s", pid, us,
                     rate(agg.signals_out, prev.signals_out));
        emit_counter("W: Signals Out/s", pid, us,
                     rate(agg.signals_in, prev.signals_in));
      }
    }
    // Totals across all operators.
    if (total_tasks > 0) {
      emit_counter("A: CPU Active (%)", pid_totals, us, total_cpu_pct * 100.0);
      emit_counter("B: CPU Active (s) (cumulative)", pid_totals, us,
                   total_cpu_s);
      emit_counter("C: CPU Wall (%)", pid_totals, us, total_wall_pct * 100.0);
      emit_counter("D: CPU Wall (s) (cumulative)", pid_totals, us,
                   total_wall_s);
      emit_counter("E: Tasks/s", pid_totals, us, total_tasks_per_s);
      emit_counter("F: Tasks (cumulative)", pid_totals, us,
                   static_cast<double>(total_tasks));
    }
    emit_counter("G: Buffer (MB)", pid_totals, us,
                 static_cast<double>(total_buffer_bytes) / 1'000'000.0);
    emit_counter("H: Buffer (batches)", pid_totals, us,
                 static_cast<double>(total_buffer_batches));
    emit_counter("I: Buffer (events)", pid_totals, us,
                 static_cast<double>(total_buffer_events));
    prev_aggs = std::move(aggs);
    prev_execs = std::move(cur_execs);
  }
  // Emit backpressure duration bars from channel profiles.
  // Backpressure is routed to the *receiver* operator (the bottleneck whose
  // input buffer filled up), using the same routing as "Out" metrics.
  auto bp_pids_emitted = std::unordered_set<int>{};
  auto has_any_bp = false;
  for (auto const& [channel_name, bp_events] : backpressure_events) {
    if (bp_events.empty()) {
      continue;
    }
    // Parse channel name to get sender/receiver.
    auto sep = channel_name.find(" -> ");
    if (sep == std::string::npos) {
      continue;
    }
    auto sender = channel_name.substr(0, sep);
    auto receiver = channel_name.substr(sep + 4);
    if (receiver == "_") {
      continue;
    }
    // Apply the same routing as "Out" metrics.
    auto receiver_target = std::string{};
    if (sender != "_" and is_child_of(sender, receiver)) {
      receiver_target = sub_op_name(receiver);
    } else {
      receiver_target = receiver;
    }
    auto it = op_index.find(receiver_target);
    if (it == op_index.end()) {
      continue;
    }
    auto pid = op_pid(it->second);
    auto op_name = display_name(receiver_target);
    // Emit thread name metadata once per pid.
    if (bp_pids_emitted.insert(pid).second) {
      emit(fmt::format(
        R"pp({{"ph": "M", "pid": {}, "tid": 1, "name": "thread_name", "args": {{"name": "Blocks Upstream"}}}})pp",
        pid));
    }
    if (not has_any_bp) {
      has_any_bp = true;
      emit(fmt::format(
        R"pp({{"ph": "M", "pid": {}, "tid": 1, "name": "thread_name", "args": {{"name": "Blocks Upstream"}}}})pp",
        pid_totals));
    }
    for (auto const& ev : bp_events) {
      auto start_us
        = std::chrono::duration_cast<std::chrono::microseconds>(ev.start - t0)
            .count();
      auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                      ev.end - ev.start)
                      .count();
      // Per-operator bar.
      emit(fmt::format(
        R"pp({{"ph": "X", "name": " ", "pid": {}, "tid": 1, "ts": {}, "dur": {}}})pp",
        pid, start_us, dur_us));
      // Global bar, named after the operator.
      emit(fmt::format(
        R"pp({{"ph": "X", "name": "{}", "pid": {}, "tid": 1, "ts": {}, "dur": {}}})pp",
        op_name, pid_totals, start_us, dur_us));
    }
  }
  f << "\n  ]\n}\n";
}

/// Emit operator_metric messages and profiler snapshots for a NodeProfiler.
void emit_node_metrics(NodeProfiler const& node, TestExecCtx& exec_ctx,
                       size_t num_ops, time start_time, time now,
                       duration sample_interval,
                       std::unordered_map<OpId, OpSnapshot>& prev_snapshots) {
  TENZIR_UNUSED(num_ops);
  auto entries = exec_ctx.take_metrics_snapshot();
  struct TrafficMetrics {
    uint64_t bytes = 0;
    uint64_t events = 0;
  };
  auto external_read = TrafficMetrics{};
  auto external_write = TrafficMetrics{};
  auto internal_read = TrafficMetrics{};
  auto internal_write = TrafficMetrics{};
  auto add = [](TrafficMetrics& metrics, MetricsSnapshotEntry const& entry) {
    switch (entry.type) {
      case MetricsUnit::bytes:
        metrics.bytes += entry.value;
        break;
      case MetricsUnit::events:
        metrics.events += entry.value;
        break;
    }
  };
  for (auto const& e : entries) {
    TENZIR_ASSERT(e.instrument != MetricsInstrument::gauge);
    if (e.visibility == MetricsVisibility::external_) {
      if (e.direction == MetricsDirection::read) {
        add(external_read, e);
      } else {
        add(external_write, e);
      }
    } else {
      if (e.direction == MetricsDirection::read) {
        add(internal_read, e);
      } else {
        add(internal_write, e);
      }
    }
  }
  auto elapsed = now - start_time;
  struct SelectedMetrics {
    uint64_t count = 0;
    bool internal = false;
  };
  auto select = [](uint64_t external, uint64_t internal) {
    return external > 0 ? SelectedMetrics{external, false}
                        : SelectedMetrics{internal, true};
  };
  auto make_metric
    = [&](uint64_t index, std::string_view name, SelectedMetrics selected) {
        auto metric = operator_metric{};
        metric.operator_index = index;
        metric.operator_name = name;
        metric.internal = selected.internal;
        metric.time_total = elapsed;
        metric.time_running = elapsed;
        return metric;
      };
  auto send_metric = [&](operator_metric metric, bool inbound,
                         SelectedMetrics selected, std::string_view unit) {
    if (inbound) {
      metric.inbound_measurement.unit = unit;
      metric.inbound_measurement.num_elements = selected.count;
    } else {
      metric.outbound_measurement.unit = unit;
      metric.outbound_measurement.num_elements = selected.count;
    }
    caf::anon_mail(std::move(metric)).send(node.metrics);
  };
  auto send_edge_metrics
    = [&](std::string_view name, uint64_t bytes_index, uint64_t events_index,
          bool inbound, TrafficMetrics external, TrafficMetrics internal) {
        auto bytes = select(external.bytes, internal.bytes);
        auto events = select(external.events, internal.events);
        if (bytes.count == 0 and events.count == 0) {
          return;
        }
        if (bytes.count > 0) {
          send_metric(make_metric(bytes_index, name, bytes), inbound, bytes,
                      "bytes");
        }
        if (events.count > 0) {
          send_metric(make_metric(events_index, name, events), inbound, events,
                      "events");
        }
      };
  send_edge_metrics("source", 0, 2, false, external_read, internal_read);
  // We use operator index 1 such that a pipeline with a single operator will
  // still use two different operator indices for ingress and egress. The code
  // in the pipeline manager cannot handle the case where it's the same.
  send_edge_metrics("sink", 1, 3, true, external_write, internal_write);
  // Always drain profiles to prune dead channels/executors, even when there
  // is no importer to send snapshots to. Without this, the profile vectors
  // would grow unboundedly for long-running pipelines with dynamic
  // subpipelines.
  auto channels = exec_ctx.get_channel_profiles();
  auto executors = exec_ctx.get_executor_profiles();
  // Note that we must aggregate on every tick, including the first one. The
  // getters above reap the profiles of operators that have already terminated,
  // so skipping aggregation would drop their final counters for good.
  if (node.importer.is_some()) {
    auto snapshot_time = floor(now, defaults::metrics_interval);
    auto snapshot = build_profiler_snapshot(channels, executors, snapshot_time,
                                            sample_interval, prev_snapshots);
    if (not snapshot.operators.empty()) {
      for (auto& slice :
           build_profiler_slices(snapshot, node.importer->pipeline_id)) {
        caf::anon_mail(std::move(slice)).send(node.importer->actor);
      }
    }
  }
}

/// Run the profiling side-task for the given profiler configuration.
/// Handles cooperative shutdown: performs a final emit/write on cancellation.
auto run_profiler(Profiler const& profiler, TestExecCtx& exec_ctx,
                  size_t num_ops, std::chrono::steady_clock::time_point start)
  -> Task<void> {
  co_return co_await co_match(
    profiler,
    [](NoProfiler const&) -> Task<void> {
      co_return;
    },
    [&](PlatformProfiler const& platform) -> Task<void> {
      // The process's reporter sends what this records, in one batch every
      // batch interval for all runs, and says how often to sample.
      auto const reporter = platform.reporter();
      while (true) {
        platform.sample(exec_ctx.take_resources(),
                        exec_ctx.take_meter_snapshot());
        // Waking at every boundary of the sample interval puts one sample into
        // each interval the platform aggregates by, rather than none into
        // some and two into others as the wake-ups drift. The reporter
        // batches half a second after a boundary, so that each batch carries
        // the samples of every run up to it. Read anew each time, because the
        // platform may change it when the reporter connects again.
        auto const interval = duration{reporter.sample_interval()};
        auto now = time::clock::now();
        auto boundary = floor(now, interval) + interval;
        auto delay = std::clamp(boundary - now, duration::zero(), interval);
        co_await folly::coro::sleep(
          std::chrono::duration_cast<folly::HighResDuration>(delay));
      }
    },
    [&](NodeProfiler const& node) -> Task<void> {
      auto start_time = time::clock::now();
      auto prev_snapshots = std::unordered_map<OpId, OpSnapshot>{};
      // The CPU metric is a rate, so it needs the time that actually passed
      // between two samples. We measure that on a steady clock: the system
      // clock can jump, and this task shares its threads with the pipeline it
      // observes, so a tick can also arrive late when the pipeline saturates
      // the executor. Both would skew a rate derived from the nominal interval,
      // the latter precisely when the pipeline is busiest.
      //
      // The baseline is the moment the caller began executing the plan, not the
      // moment this task happens to be scheduled. Nothing synchronizes the two,
      // so an operator can process data before the first tick runs. The
      // counters of that first snapshot are cumulative since the operator
      // started, and the window has to cover the same span for the resulting
      // rate to be correct.
      auto last_sample = start;
      auto elapsed_since_last_sample = [&] {
        auto sample = std::chrono::steady_clock::now();
        auto elapsed
          = std::chrono::duration_cast<duration>(sample - last_sample);
        last_sample = sample;
        return elapsed;
      };
      try {
        while (true) {
          auto now = time::clock::now();
          emit_node_metrics(node, exec_ctx, num_ops, start_time, now,
                            elapsed_since_last_sample(), prev_snapshots);
          // Emitted timestamps are aligned to wall-clock interval boundaries so
          // that the samples of concurrent pipelines line up, which is why the
          // system clock decides when to wake up. Clamping the delay keeps a
          // clock jump from stalling the loop or spinning it.
          auto boundary = floor(now, defaults::metrics_interval)
                          + defaults::metrics_interval;
          auto delay = std::clamp(boundary - now, duration::zero(),
                                  duration{defaults::metrics_interval});
          co_await folly::coro::sleep(
            std::chrono::duration_cast<folly::HighResDuration>(delay));
        }
      } catch (folly::OperationCancelled const&) {
        emit_node_metrics(node, exec_ctx, num_ops, start_time,
                          time::clock::now(), elapsed_since_last_sample(),
                          prev_snapshots);
        throw;
      }
    },
    [&](PerfettoProfiler const& perfetto) -> Task<void> {
      auto samples = std::vector<ProfileSample>{};
      auto bp_events
        = std::unordered_map<std::string,
                             std::vector<ChannelStats::BackpressureEvent>>{};
      auto const t0 = std::chrono::steady_clock::now();
      // Snapshot current profiles into `samples` and drain backpressure
      // events. Called every tick and once more on cancellation.
      auto take_sample = [&] {
        auto channel_profiles = exec_ctx.get_channel_profiles();
        auto executor_profiles = exec_ctx.get_executor_profiles();
        for (auto& p : channel_profiles) {
          auto drained = p.stats->drain_backpressure_events();
          if (not drained.empty()) {
            auto& dest = bp_events[p.id.value];
            dest.insert(dest.end(), std::make_move_iterator(drained.begin()),
                        std::make_move_iterator(drained.end()));
          }
        }
        if (channel_profiles.empty() and executor_profiles.empty()) {
          return;
        }
        auto sample = ProfileSample{std::chrono::steady_clock::now(), {}, {}};
        sample.channels.reserve(channel_profiles.size());
        for (auto& p : channel_profiles) {
          sample.channels.push_back({
            p.id.value,
            p.type,
            p.stats->in.bytes.load(std::memory_order::relaxed),
            p.stats->out.bytes.load(std::memory_order::relaxed),
            p.stats->in.batches.load(std::memory_order::relaxed),
            p.stats->out.batches.load(std::memory_order::relaxed),
            p.stats->in.events.load(std::memory_order::relaxed),
            p.stats->out.events.load(std::memory_order::relaxed),
            p.stats->in.signals.load(std::memory_order::relaxed),
            p.stats->out.signals.load(std::memory_order::relaxed),
          });
        }
        sample.executors.reserve(executor_profiles.size());
        for (auto& p : executor_profiles) {
          sample.executors.push_back({
            p.id.value,
            p.name,
            p.stats->wall_ns.load(std::memory_order::relaxed),
            p.stats->cpu_ns.load(std::memory_order::relaxed),
            p.stats->task_count.load(std::memory_order::relaxed),
          });
        }
        samples.push_back(std::move(sample));
      };
      try {
        while (true) {
          co_await folly::coro::sleep(
            std::chrono::duration_cast<folly::HighResDuration>(
              std::chrono::milliseconds{100}));
          take_sample();
        }
      } catch (folly::OperationCancelled const&) {
        take_sample();
        write_profile(perfetto.path, samples, t0, bp_events);
        throw;
      }
    });
}

auto run_plan_impl(ir::Plan plan, Arc<registry const> reg,
                   caf::actor_system& sys, DiagHandler& dh, Profiler profiler,
                   bool has_terminal, bool is_hidden, Notify* graceful_stop,
                   Option<Ref<PipelineObserver>> observer = None{},
                   Option<SecretStore&> secrets = None{},
                   Option<Ref<ContextHandles const>> contexts = None{},
                   Option<PipelineIdentity> pipeline = None{})
  -> Task<failure_or<PlanCompletion>> {
  auto num_ops = plan.size();
  LOGW("spawning plan with {} operators", num_ops);
  auto exec_ctx = TestExecCtx{
    std::move(reg),      profiler, has_terminal, is_hidden,
    std::move(observer), secrets,  contexts,     std::move(pipeline)};
  // The side task may never start for a sub-second pipeline. Sample after all
  // its tasks join, even when execution unwinds through cancellation.
  auto final_sample = detail::scope_guard{[&]() noexcept {
    if (auto* platform = try_as<PlatformProfiler>(profiler)) {
      platform->sample(exec_ctx.take_resources(),
                       exec_ctx.take_meter_snapshot());
    }
  }};
  // Take the profiling baseline before any operator can run, so that the first
  // snapshot reports a window that covers the same span as its counters.
  auto start = std::chrono::steady_clock::now();
  auto completion
    = co_await async_scope([&](AsyncScope& scope) -> Task<PlanCompletion> {
        scope.spawn(run_profiler(profiler, exec_ctx, num_ops, start));
        LOGW("blocking on pipeline");
        auto result = co_await execute_plan(std::move(plan), exec_ctx, sys, dh,
                                            graceful_stop);
        LOGW("blocking on pipeline done");
        scope.cancel();
        co_return result;
      });
  CO_TRY(dh.failure());
  co_return completion;
}

} // namespace

auto run_plan(ir::Plan plan, Arc<registry const> reg, caf::actor_system& sys,
              DiagHandler& dh, Profiler profiler, bool is_hidden,
              Notify* graceful_stop, Option<Ref<PipelineObserver>> observer,
              Option<Ref<SourceMap const>> sources,
              Option<SecretStore&> secrets,
              Option<Ref<ContextHandles const>> contexts,
              Option<PipelineIdentity> pipeline) -> Task<failure_or<void>> {
  auto finish = detail::scope_guard{[&]() noexcept {
    if (observer) {
      (*observer)->finish(ExecutionOutcome::cancelled);
    }
  }};
  co_await folly::coro::co_safe_point;
  if (observer and sources) {
    (*observer)->publish_sources(**sources);
  }
  auto execution
    = run_plan_impl(std::move(plan), std::move(reg), sys, dh,
                    std::move(profiler), false, is_hidden, graceful_stop,
                    observer, secrets, contexts, std::move(pipeline));
  if (not observer) {
    CO_TRY(co_await std::move(execution));
    co_return {};
  }
  auto result = co_await async_result(std::move(execution));
  auto outcome = ExecutionOutcome::completed;
  if (dh.failure().is_error() or result.is_exception()) {
    outcome = ExecutionOutcome::failed;
  } else if (result.is_cancelled()) {
    outcome = ExecutionOutcome::cancelled;
  } else if (result.value().is_error()) {
    outcome = ExecutionOutcome::failed;
  } else if (*result.value() == PlanCompletion::stopped) {
    outcome = ExecutionOutcome::cancelled;
  }
  (*observer)->finish(outcome);
  finish.disable();
  CO_TRY(std::move(result).value());
  co_return {};
}

template <class T>
auto run_plan_with_io(ir::Plan plan, Arc<registry const> reg,
                      caf::actor_system& sys, DiagHandler& dh,
                      Profiler profiler, bool is_hidden,
                      PipelineFeeder<T> feed_input,
                      PipelineDrainer<T> drain_output)
  -> Task<failure_or<void>> {
  auto exec_ctx = TestExecCtx{std::move(reg), profiler,
                              /*has_terminal=*/false, is_hidden};
  auto final_sample = detail::scope_guard{[&]() noexcept {
    if (auto* platform = try_as<PlatformProfiler>(profiler)) {
      platform->sample(exec_ctx.take_resources(),
                       exec_ctx.take_meter_snapshot());
    }
  }};
  auto num_ops = plan.size();
  auto start = std::chrono::steady_clock::now();
  co_await async_scope([&](AsyncScope& scope) -> Task<void> {
    scope.spawn(run_profiler(profiler, exec_ctx, num_ops, start));
    co_await execute_plan_with_io<T>(std::move(plan), exec_ctx, sys, dh,
                                     std::move(feed_input),
                                     std::move(drain_output));
    scope.cancel();
  });
  co_return dh.failure();
}

template auto
run_plan_with_io(ir::Plan plan, Arc<registry const> reg, caf::actor_system& sys,
                 DiagHandler& dh, Profiler profiler, bool is_hidden,
                 PipelineFeeder<table_slice> feed_input,
                 PipelineDrainer<table_slice> drain_output)
  -> Task<failure_or<void>>;

template auto
run_plan_with_io(ir::Plan plan, Arc<registry const> reg, caf::actor_system& sys,
                 DiagHandler& dh, Profiler profiler, bool is_hidden,
                 PipelineFeeder<nova::Events> feed_input,
                 PipelineDrainer<nova::Events> drain_output)
  -> Task<failure_or<void>>;

namespace {

/// Wraps a legacy `diagnostic_handler` into a `DiagHandler`.
class ExecDiagHandler final : public DiagHandler {
public:
  ExecDiagHandler(diagnostic_handler& dh, folly::CancellationSource& source,
                  Option<PlatformProfiler> const& profiler,
                  SourceMap const& sources)
    : dh_{dh}, cancel_source_{source}, profiler_{profiler}, sources_{sources} {
  }

  auto emit(diagnostic d) -> void override {
    if (profiler_) {
      profiler_->diagnostic(d, sources_);
    }
    // We make it thread-safe and deduplicating.
    auto lock = std::scoped_lock{mutex_};
    if (dedup_.insert(d)) {
      if (d.severity == severity::error) {
        failure_ = failure::promise();
        cancel_source_->requestCancellation();
      }
      dh_->emit(std::move(d));
    }
  }

  auto failure() -> failure_or<void> override {
    auto lock = std::scoped_lock{mutex_};
    return failure_;
  }

private:
  std::mutex mutex_;
  Ref<diagnostic_handler> dh_;
  Ref<folly::CancellationSource> cancel_source_;
  Option<PlatformProfiler> profiler_;
  SourceMap const& sources_;
  diagnostic_deduplicator dedup_;
  failure_or<void> failure_;
};

auto run_plan_blocking(ir::Plan plan, Arc<registry const> reg,
                       caf::actor_system& sys, diagnostic_handler& dh,
                       Option<std::string> const& profile_path,
                       Option<PlatformProfiler> const& platform_profile,
                       Option<PipelineIdentity> pipeline,
                       SourceMap const& sources,
                       PlatformDiagnosticHandler* compile_reporting)
  -> failure_or<void> {
  auto profiler = Profiler{};
  if (platform_profile) {
    profiler = *platform_profile;
    platform_profile->transition("running");
  }
  if (profile_path) {
    profiler = PerfettoProfiler{*profile_path};
  }
  auto cancel_source = folly::CancellationSource{};
  if (compile_reporting) {
    compile_reporting->disable();
  }
  auto diag_handler
    = ExecDiagHandler{dh, cancel_source, platform_profile, sources};
  auto has_terminal = ::isatty(STDIN_FILENO) == 1;
  auto graceful_stop = Notify{};
  // The grace period bounds how long a pipeline may drain after a graceful
  // stop request before it is force-cancelled. A non-positive value disables
  // the timeout, letting the pipeline drain indefinitely.
  auto grace
    = caf::get_or(caf::content(sys.config()), "tenzir.shutdown-grace-period",
                  caf::timespan{std::chrono::seconds{3}});
  auto signal_guard = detail::SignalGuard{
    graceful_stop, cancel_source,
    std::chrono::duration_cast<std::chrono::milliseconds>(grace)};
  auto task = folly::coro::co_invoke(
    [&] -> Task<Option<failure_or<PlanCompletion>>> {
      co_return co_await catch_cancellation(folly::coro::co_withCancellation(
        cancel_source.getToken(),
        run_plan_impl(std::move(plan), std::move(reg), sys, diag_handler,
                      std::move(profiler), has_terminal, false, &graceful_stop,
                      None{}, None{}, None{}, std::move(pipeline))));
    });
#if 0
  TENZIR_DEBUG("running pipeline on a single thread");
  auto result = folly::coro::blockingWait(std::move(task));
#else
  TENZIR_DEBUG("running pipeline on {} threads",
               folly::getGlobalCPUExecutorCounters().numThreads);
  auto result = folly::coro::blockingWait(folly::coro::co_withExecutor(
    folly::getGlobalCPUExecutor(), std::move(task)));
#endif
  LOGI("end blocking");
  TRY(diag_handler.failure());
  if (not result) {
    // The pipeline was force-cancelled, either by a second signal or because
    // the grace period after a graceful stop request expired. In-flight data
    // may have been lost, so we report failure.
    diagnostic::error("pipeline was aborted before completion")
      .note("in-flight data may have been lost")
      .emit(diag_handler);
    return failure::promise();
  }
  if (result->is_error()) {
    panic("got failure from run_plan but not in diagnostic handler");
  }
  if (platform_profile) {
    platform_profile->transition(signal_guard.stop_requested() ? "stopped"
                                                               : "finished");
  }
  return {};
}

} // namespace

auto build_profiler_slices(ProfilerSnapshot const& snapshot,
                           std::string_view pipeline_id)
  -> std::vector<table_slice> {
  static auto const profile_type = type{
    "tenzir.metrics.operator_profile",
    record_type{
      {"timestamp", time_type{}},
      {"duration", duration_type{}},
      {"pipeline_id", string_type{}},
      {"operator_id", string_type{}},
      {"name", string_type{}},
      {"input_bytes", uint64_type{}},
      {"input_capacity", uint64_type{}},
      {"cpu", double_type{}},
      {"task_count", uint64_type{}},
      {"bytes_in", uint64_type{}},
      {"bytes_out", uint64_type{}},
      {"batches_in", uint64_type{}},
      {"batches_out", uint64_type{}},
      {"events_in", uint64_type{}},
      {"events_out", uint64_type{}},
      {"signals_in", uint64_type{}},
      {"signals_out", uint64_type{}},
    },
    {{"internal"}},
  };
  auto result = std::vector<table_slice>{};
  if (not snapshot.operators.empty()) {
    auto builder = series_builder{profile_type};
    for (auto const& op : snapshot.operators) {
      auto row = builder.record();
      row.field("timestamp").data(snapshot.timestamp);
      row.field("duration").data(snapshot.duration);
      row.field("pipeline_id").data(pipeline_id);
      row.field("operator_id").data(op.operator_id);
      row.field("name").data(op.name);
      row.field("input_bytes").data(op.input_bytes);
      row.field("input_capacity").data(op.input_capacity);
      row.field("cpu").data(op.cpu);
      row.field("task_count").data(op.task_count);
      row.field("bytes_in").data(op.bytes_in);
      row.field("bytes_out").data(op.bytes_out);
      row.field("batches_in").data(op.batches_in);
      row.field("batches_out").data(op.batches_out);
      row.field("events_in").data(op.events_in);
      row.field("events_out").data(op.events_out);
      row.field("signals_in").data(op.signals_in);
      row.field("signals_out").data(op.signals_out);
    }
    result.push_back(builder.finish_assert_one_slice());
  }
  return result;
}

namespace {

// TODO: failure_or<bool> is bad
auto exec_with_ir(ast::pipeline ast, const exec_config& cfg,
                  Arc<registry const> reg, session ctx, caf::actor_system& sys,
                  SourceMap& source_map, ir::Parallelism parallelism,
                  PlatformDiagnosticHandler* reporting) -> failure_or<bool> {
  auto source_location = ast.get_location();
  auto make_zero_width_location
    = [](location source_location, uint32_t offset) {
        if (not source_location) {
          return location::unknown;
        }
        return location{
          offset,
          offset,
          source_location.source_index,
          source_location.callsite_index,
        };
      };
  auto implicit_source_location
    = make_zero_width_location(source_location, source_location.begin);
  auto implicit_sink_location
    = make_zero_width_location(source_location, source_location.end);
  // Transform the AST into IR.
  auto b_ctx = base_ctx{ctx.dh(), ctx.reg()};
  // (void)b_ctx.system();
  // Compile into the externally owned source map so that the diagnostic
  // printer can resolve locations into sources registered during compilation,
  // such as the bodies of user-defined operators.
  auto root = compile_ctx::make_root(b_ctx, source_map);
  TRY(auto ir, std::move(ast).compile(root));
  if (cfg.dump_ir) {
    fmt::print("{:#?}\n", ir);
    return not ctx.has_failure();
  }
  // The IR is instantiated (its `let` bindings resolved and non-deterministic
  // arguments substituted) later, as part of `ir::make_plan`. The
  // `--dump-inst-ir` debug output instantiates a copy to show that stage.
  if (cfg.dump_inst_ir) {
    auto inst = ir;
    TRY(inst.substitute(substitute_ctx{b_ctx, nullptr}, true));
    fmt::print("{:#?}\n", inst);
    return not ctx.has_failure();
  }
  // Type check the IR and add implicit sources before sinks. During probing,
  // suppress diagnostics for input types that do not match. Type inference does
  // not depend on substitution, so we can run it on the un-instantiated IR.
  auto parse_implicit = [&](std::string_view definition,
                            location override) -> failure_or<ir::pipeline> {
    TRY(auto ast,
        parse_pipeline_with_location_override(definition, override, ctx));
    TRY(resolve_entities(ast, ExternPrelude::empty(), ctx));
    // Reuse the main compilation root so that `let_id`s are drawn from a single
    // namespace. The implicit pipeline is merged into the user IR and
    // instantiated together with it by `ir::make_plan` below, so its `let`
    // bindings must not collide with the user pipeline's IDs.
    return std::move(ast).compile(root);
  };
  auto null_dh = null_diagnostic_handler{};
  auto probe_ctx = base_ctx{null_dh, ctx.reg()};
  auto output = Option<element_type_tag>{};
  auto implicit_source = Option<std::string_view>{};
  if (auto inferred = ir.infer_type(tag_v<void>, probe_ctx); inferred) {
    output = *inferred;
  } else if (auto inferred = ir.infer_type(tag_v<chunk_ptr>, probe_ctx);
             inferred and not cfg.implicit_bytes_source.empty()) {
    implicit_source = cfg.implicit_bytes_source;
  } else if (auto inferred = ir.infer_type(events_element_type(), probe_ctx);
             inferred and not cfg.implicit_events_source.empty()) {
    implicit_source = cfg.implicit_events_source;
  } else if (auto inferred = ir.infer_type(tag_v<nova::Events>, probe_ctx);
             inferred and not cfg.implicit_events_source.empty()) {
    // Operators that have both a `table_slice` and a `nova::Events`
    // implementation reject `table_slice` input when nova is enabled, so the
    // probe above fails for them. Probe the nova element type as well instead
    // of giving up and blaming the first operator for its `void` input.
    implicit_source = cfg.implicit_events_source;
  } else {
    TRY(output, ir.infer_type(tag_v<void>, ctx));
  }
  if (implicit_source) {
    TRY(auto implicit,
        parse_implicit(*implicit_source, implicit_source_location));
    ir.prepend(std::move(implicit));
    TRY(output, ir.infer_type(tag_v<void>, ctx));
  }
  if (output.is_none()) {
    // TODO: Improve?
    panic("expected pipeline to know it's output type after instantiation");
  }
  // Add implicit sink before optimization.
  if (output->is_not<void>()) {
    auto sink_def = output->is<table_slice>() or output->is<nova::Events>()
                      ? cfg.implicit_events_sink
                      : cfg.implicit_bytes_sink;
    TRY(auto implicit, parse_implicit(sink_def, implicit_sink_location));
    ir.append(std::move(implicit));
    TRY(output, ir.infer_type(tag_v<void>, ctx));
    TENZIR_ASSERT(output.is_some());
    // TODO: This is a problem with the implicit sink config.
    if (not output->is<void>()) {
      diagnostic::error("last operator must close pipeline, but it returns {}",
                        fmt::to_string(*output))
        // TODO: This location will be unknown.
        .primary(ir.operators.back()->main_location())
        .emit(ctx);
      return failure::promise();
    }
  }
  // The optimized IR is produced as part of `ir::make_plan`. The
  // `--dump-opt-ir` debug output instantiates and optimizes the IR to show
  // that stage before lowering it into the plan DAG.
  if (cfg.dump_opt_ir) {
    TRY(auto opt, ir::instantiate(std::move(ir), b_ctx));
    auto octx = ir::OptimizeCtx{
      .reg = b_ctx.reg(),
      .can_any_op_reorder = parallelism.degree > 1,
    };
    fmt::print("{:#?}\n", ir::optimize(std::move(opt), octx));
    return not ctx.has_failure();
  }
  // Build the executable plan from the IR. This instantiates and optimizes the
  // pipeline before lowering it into the plan DAG.
  auto plan = ir::make_plan(std::move(ir), tag_v<void>, b_ctx, parallelism);
  // Do not proceed to execution if there has been an error.
  if (ctx.has_failure()) {
    return false;
  }
  TENZIR_ASSERT(plan);
  if (cfg.dump_ir_plan) {
    fmt::print("{}", ir::fmt_ir_plan(*plan));
    return not ctx.has_failure();
  }
  // Start the actual execution.
  TRY(run_plan_blocking(std::move(*plan), std::move(reg), sys, ctx, cfg.profile,
                        cfg.platform_profile, cfg.pipeline, source_map,
                        reporting));
  return true;
}

} // namespace

auto exec2(Arc<const Source> source, diagnostic_handler& dh,
           const exec_config& cfg, caf::actor_system& sys,
           SourceMap& source_map) -> bool {
  // The reporter sends what the run records once every batch interval while it
  // runs, and what is left once it has ended.
  auto reporter_stop = StopFlag{};
  auto reporter_done = Option<folly::SemiFuture<folly::Unit>>{};
  if (cfg.platform_profile) {
    reporter_done = folly::coro::co_withExecutor(
                      folly::getGlobalCPUExecutor(),
                      cfg.platform_profile->reporter().run(reporter_stop))
                      .start();
  }
  // Also when compiling or running throws, so that the reporter's task does
  // not outlive this call.
  auto stop_reporter = detail::scope_guard{[&]() noexcept {
    if (reporter_done) {
      reporter_stop.request();
      std::move(*reporter_done).wait();
    }
  }};
  auto reporting = Option<PlatformDiagnosticHandler>{};
  if (cfg.platform_profile) {
    reporting.emplace(dh, *cfg.platform_profile, source_map);
  }
  auto& handler = reporting ? static_cast<diagnostic_handler&>(*reporting) : dh;
  auto result = std::invoke([&]() -> failure_or<bool> {
    TRY(auto prelude, load_packages_for_exec(handler, sys, &source_map));
    // The packages are published now, so this snapshot is what the pipeline
    // compiles and runs against.
    auto reg = global_registry();
    auto provider = session_provider::make(handler, *reg);
    auto ctx = provider.as_session();
    TRY(validate_utf8(source->text, ctx));
    auto tokens = tokenize_permissive(source->text);
    if (cfg.dump_tokens) {
      return dump_tokens(tokens, source->text);
    }
    TRY(verify_tokens(tokens, *source, ctx));
    TRY(auto parsed, parse(tokens, *source, ctx));
    if (cfg.dump_ast) {
      fmt::print("{:#?}\n", parsed);
      return not ctx.has_failure();
    }
    TRY(resolve_entities(parsed, prelude, ctx));
    auto flag = cfg.parallelism ? Option<std::string_view>{*cfg.parallelism}
                                : Option<std::string_view>{};
    auto configured = caf::get_or(content(sys.config()),
                                  ir::parallelism::config_key, std::string{});
    auto config = configured.empty() ? Option<std::string_view>{}
                                     : Option<std::string_view>{configured};
    auto parallelism = ir::parallelism::resolve(source->text, flag, config);
    if (not parallelism) {
      diagnostic::error("invalid parallelism value in {}",
                        ir::parallelism::describe(parallelism.error()))
        .hint("expected `disabled`, `max`, or a positive integer, "
              "optionally followed by `,limit_partitions=<n>` and/or "
              "`,fuse=<all|parallel|none>`")
        .emit(ctx);
      return failure::promise();
    }
    return exec_with_ir(std::move(parsed), cfg, std::move(reg), ctx, sys,
                        source_map, *parallelism,
                        reporting ? &*reporting : nullptr);
  });
  auto success = result ? *result : false;
  if (cfg.platform_profile and not success) {
    cfg.platform_profile->transition("failed");
  }
  // The final batches carry the last transition and what else is left.
  stop_reporter.trigger();
  return success;
}

exec_node_name_guard::exec_node_name_guard(const name_type& name, type t) {
  operator_name = name;
  operator_type = t;
}

exec_node_name_guard::~exec_node_name_guard() {
  operator_type = type::none;
}

} // namespace tenzir
