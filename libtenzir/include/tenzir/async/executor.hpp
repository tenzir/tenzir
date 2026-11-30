//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

/// @file async/executor.hpp
/// @brief Pipeline executor infrastructure.

#pragma once

#include "tenzir/async.hpp"
#include "tenzir/async/channel.hpp"
#include "tenzir/async/notify.hpp"
#include "tenzir/async/signal.hpp"
#include "tenzir/operator_id.hpp"
#include "tenzir/pipeline_observer.hpp"
#include "tenzir/result.hpp"

#include <folly/Executor.h>
#include <folly/coro/Collect.h>
#include <folly/coro/Mutex.h>
#include <folly/coro/Synchronized.h>
#include <folly/executors/GlobalExecutor.h>

#include <functional>
#include <string_view>

namespace tenzir {

namespace ir {
struct Plan;
} // namespace ir

class SecretStore;

struct PostCommit {};

/// Request a graceful shutdown of the operator.
///
/// For source operators (Input == void), calls `stop()` so the source can
/// finish in-flight work and then proceed to `finalize()` naturally.
/// Non-source operators ignore this signal — they drain via end-of-data
/// propagation from upstream.
struct GracefulStop {};

/// Cancel everything that the inner operator implementation is doing.
///
/// This does not stop the runner itself as we need to continue to forward
/// checkpoints. Note that this currently only cancels the inner work when
/// getting the chance to read from the control channel. Ideally, we would react
/// to this signal immediately, but we'll leave that for later.
struct HardStop {};

using FromControl = variant<PostCommit, GracefulStop, HardStop>;

TENZIR_ENUM(
  /// A message sent from an operator to the controller.
  ToControl,
  /// Notify the host that we are ready to shutdown. After emitting
  /// this, the operator is no longer allowed to send data, so it
  /// should tell its previous operator to stop and its subsequent
  /// operator that it will not get any more input.
  ready_for_shutdown,
  /// Say that we do not want any more input. This will also notify our
  /// preceding operator.
  no_more_input,
  // TODO: Checkpoint messages need data, move into variant.
  /// Inform the controller what checkpoint state we are in.
  checkpoint_begin, checkpoint_done);

class Never {
private:
  Never() = default;
};

template <class T>
using VoidToNever = std::conditional_t<std::same_as<T, void>, Never, T>;

/// Factory for the channels between operators and optional per-operator
/// executor creation for profiling.
///
/// Implementations need to be thread-safe.
class ExecCtx {
public:
  virtual ~ExecCtx() = default;

  virtual auto inspection() const -> Option<Ref<PipelineObserver>> = 0;

  template <class T>
  auto make_channel(ChannelId id, Option<Ref<ChannelTap const>> tap = None{})
    -> PushPull<OperatorMsg<T>> {
    if constexpr (std::same_as<T, void>) {
      return make_void(std::move(id));
    } else if constexpr (std::same_as<T, table_slice>) {
      return make_events(std::move(id), std::move(tap));
    } else if constexpr (std::same_as<T, chunk_ptr>) {
      return make_bytes(std::move(id));
    } else if constexpr (std::same_as<T, nova::Events>) {
      return make_nova_events(std::move(id), std::move(tap));
    } else if constexpr (std::same_as<T, FileHandle>) {
      return make_files(std::move(id));
    } else {
      static_assert(false, "unknown type");
    }
  }

  template <class T>
  auto
  make_fused_channel(ChannelId id, Option<Ref<ChannelTap const>> tap = None{})
    -> PushPull<OperatorMsg<T>> {
    if constexpr (std::same_as<T, void>) {
      return make_fused_void(std::move(id));
    } else if constexpr (std::same_as<T, table_slice>) {
      return make_fused_events(std::move(id), std::move(tap));
    } else if constexpr (std::same_as<T, chunk_ptr>) {
      return make_fused_bytes(std::move(id));
    } else if constexpr (std::same_as<T, nova::Events>) {
      return make_fused_nova_events(std::move(id), std::move(tap));
    } else if constexpr (std::same_as<T, FileHandle>) {
      return make_fused_files(std::move(id));
    } else {
      static_assert(false, "unknown type");
    }
  }

  /// Creates an events channel whose number scales with the degree of
  /// parallelism (scatter, gather, shuffle, broadcast, or unfused lane-to-lane
  /// wiring). Tiny channels use a dedicated, small per-channel limit and are
  /// expected to share one `ChannelId` across all lanes of an exchange so their
  /// profiling stats collate into a single metric.
  template <class T>
  auto
  make_tiny_channel(ChannelId id, Option<Ref<ChannelTap const>> tap = None{})
    -> PushPull<OperatorMsg<T>> {
    if constexpr (std::same_as<T, table_slice>) {
      return make_tiny_events(std::move(id), std::move(tap));
    } else if constexpr (std::same_as<T, nova::Events>) {
      return make_tiny_nova_events(std::move(id), std::move(tap));
    } else {
      static_assert(false, "only event channels can be tiny");
    }
  }

  struct OperatorExecutor {
    folly::Executor::KeepAlive<> executor;
    /// Counters shared by the operator's CPU and IO executors and by all of
    /// its parallel lanes. Only set when the factory profiles or inspects.
    Option<Arc<ExecutorStats>> stats;
  };

  /// Returns a per-operator CPU executor.
  virtual auto make_executor(OpId id, std::string name) -> OperatorExecutor = 0;

  /// Returns a per-operator IO executor.
  virtual auto make_io_executor(OpId id, std::string name)
    -> folly::Executor::KeepAlive<folly::IOExecutor>
    = 0;

  /// Returns the metrics receiver actor handle, if available.
  virtual auto metrics_receiver() const -> metrics_receiver_actor = 0;

  /// Register a counter with the canonical operator name, not a peer/host label.
  virtual auto make_counter(MetricsLabel label, MetricsDirection direction,
                            MetricsVisibility visibility, MetricsUnit type,
                            std::string_view connector) -> MetricsCounter
    = 0;

  /// Returns the meters of the run, if what operators emit is collected.
  virtual auto meters() const -> Option<Arc<PipelineMeters>> {
    return None{};
  }

  /// Returns whether the pipeline is hidden.
  virtual auto is_hidden() const -> bool = 0;

  /// Returns whether the operator has access to an interactive terminal.
  virtual auto has_terminal() const -> bool = 0;

  /// Returns the (immutable) checkpoint settings of the pipeline.
  virtual auto checkpoint_settings() const -> Option<CheckpointSettings const&>
    = 0;

  /// An explicitly supplied secret backend. Without one, lookups use the node.
  /// The backend must outlive this context and all of its operators.
  virtual auto secret_store() const -> Option<SecretStore&> {
    return None{};
  }

  /// Returns the registry that the pipeline was compiled against. Operators
  /// resolve and compile anything they create at runtime against it.
  virtual auto reg() const -> registry const& = 0;

  /// Returns the contexts the host provides for the pipeline, if any.
  virtual auto contexts() const -> Option<Ref<ContextHandles const>> {
    return None{};
  }

  /// Returns who the host says the pipeline is, if it says.
  virtual auto pipeline() const -> Option<PipelineIdentity const&> {
    return None{};
  }

protected:
  virtual auto make_void(ChannelId id) -> PushPull<OperatorMsg<void>> = 0;

  virtual auto make_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<table_slice>>
    = 0;

  virtual auto make_tiny_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<table_slice>>
    = 0;

  virtual auto make_bytes(ChannelId id) -> PushPull<OperatorMsg<chunk_ptr>> = 0;

  virtual auto make_fused_void(ChannelId id) -> PushPull<OperatorMsg<void>> = 0;

  virtual auto
  make_fused_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<table_slice>>
    = 0;

  virtual auto make_fused_bytes(ChannelId id)
    -> PushPull<OperatorMsg<chunk_ptr>>
    = 0;

  virtual auto make_nova_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<nova::Events>>
    = 0;

  virtual auto
  make_fused_nova_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<nova::Events>>
    = 0;

  virtual auto
  make_tiny_nova_events(ChannelId id, Option<Ref<ChannelTap const>> tap)
    -> PushPull<OperatorMsg<nova::Events>>
    = 0;

  virtual auto make_files(ChannelId id) -> PushPull<OperatorMsg<FileHandle>>
    = 0;

  virtual auto make_fused_files(ChannelId id)
    -> PushPull<OperatorMsg<FileHandle>>
    = 0;
};

/// A diagnostic handler that is guaranteed to be thread-safe.
class DiagHandler : public diagnostic_handler {
public:
  virtual auto failure() -> failure_or<void> = 0;
};

/// Drives an already-wired plan to completion. The caller owns all IO: the
/// upstream/downstream endpoints and the control channels. Higher-level
/// entry points (`execute_plan`, `execute_plan_with_io`) create that plumbing
/// and then call this primitive.
///
/// Channel kinds are determined during planning and executed unchanged.
/// An existing registration must refer to the same shared plan. `boundary`
/// tells what the plan's input and output mean for metering.
template <class Input, class Output>
auto drive_plan(Arc<ir::Plan const> plan,
                Box<Pull<OperatorMsg<Input>>> pull_upstream,
                Box<Push<OperatorMsg<Output>>> push_downstream,
                Receiver<FromControl> from_control,
                Sender<ToControl> to_control, PipeId id, ExecCtx& exec_ctx,
                caf::actor_system& sys, DiagHandler& dh,
                Option<Ref<PlanRegistration>> registration = None{},
                MeterBoundary boundary = {}) -> Task<void>;

enum class PlanCompletion { completed, stopped };

/// Runs a pipeline plan without external control.
///
/// Creates the input/output channels and the control operators, then drives
/// the plan, handling graceful stop and control messages.
/// Returns whether the plan completed naturally or was gracefully stopped.
auto execute_plan(ir::Plan plan, ExecCtx& exec_ctx, caf::actor_system& sys,
                  DiagHandler& dh, Notify* graceful_stop = nullptr)
  -> Task<PlanCompletion>;

/// Feeds input into a bounded pipeline.
template <class T>
using PipelineFeeder = std::function<Task<void>(Push<OperatorMsg<T>>&)>;

/// Drains output from a bounded pipeline.
template <class T>
using PipelineDrainer = std::function<Task<void>(Pull<OperatorMsg<T>>&)>;

/// Runs a pipeline plan that pulls `T` and pushes `T`, where `T` is either
/// `table_slice` or `nova::Events`.
///
/// Creates the input/output channels and the control operators, then drives
/// the plan, handling graceful stop and control messages.
template <class T>
auto execute_plan_with_io(ir::Plan plan, ExecCtx& exec_ctx,
                          caf::actor_system& sys, DiagHandler& dh,
                          PipelineFeeder<T> feed_input,
                          PipelineDrainer<T> drain_output) -> Task<void>;

} // namespace tenzir
