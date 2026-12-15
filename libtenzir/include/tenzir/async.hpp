//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

/// @file async.hpp
/// @brief Pipeline executor API for implementing operators.
///
/// ## Operator Base Class
///
/// Operators derive from `Operator<Input, Output>` where Input/Output are
/// `void`, `table_slice`, or `chunk_ptr`. The executor calls methods based on
/// operator type.
///
/// ## Lifecycle for Non-Source Operators (Input != void)
///
/// 1. `process(input, push, ctx)` - Called for each incoming data item
/// 2. `state()` - Polled to check if operator is done
///
/// ## Common Methods (all operator types)
///
/// - `await_task()` - Returns Task<Any> the executor awaits. Sources use
///   this to produce data; non-sources typically sleep forever (the default).
/// - `process_task(result, push, ctx)` - Called when `await_task()` completes.
/// - `prepare_snapshot(push, ctx)` - Called when checkpointing to let
///   operators push buffered output before state serialization.
/// - `stop(ctx)` - Called on graceful shutdown to stop producing new external
///   work while still draining all input that was already accepted.
///   This must not be treated as end-of-input.
/// - `finalize(push, ctx)` - Called exactly once after the input stream is
///   exhausted.
/// - `state()` - Polled after processing; return `done` for early completion.
///
/// ## Key Invariants
///
/// - `process()` is only called when input is available; operators cannot rely
///   on periodic invocation.
/// - Buffering operators may `co_return` from `process()` without pushing.
/// - Sources use `await_task()` to drive data production. To run indefinitely,
///   never return `done` from `state()`.
/// - `snapshot()` handles both serialization and deserialization via `Serde`.

#pragma once

#include "tenzir/fwd.hpp"

#include "tenzir/actors.hpp"
#include "tenzir/any.hpp"
#include "tenzir/async/fwd.hpp"
#include "tenzir/async/push_pull.hpp"
#include "tenzir/async/scope.hpp"
#include "tenzir/element_type.hpp"
#include "tenzir/hash/hash.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/nova/events.hpp"
#include "tenzir/pipeline_identity.hpp"
#include "tenzir/pipeline_meters.hpp"
#include "tenzir/pipeline_metrics.hpp"
#include "tenzir/ref.hpp"
#include "tenzir/result.hpp"
#include "tenzir/secret_resolution.hpp"
#include "tenzir/table_slice.hpp"

#include <caf/binary_deserializer.hpp>
#include <caf/binary_serializer.hpp>
#include <folly/Executor.h>
#include <folly/coro/Nothrow.h>
#include <folly/executors/IOExecutor.h>

namespace tenzir {

class base_ctx;
struct ContextHandles;

namespace ir {
struct pipeline;
} // namespace ir

// TODO: User proper types for this?
using SubKey = data;
using SubKeyView = data_view;

template <class T>
struct OperatorMsg;

// Forward declaration of the actual implementation in the executor.
struct SubPipeline;

/// A handle to a subpipeline. May only be used within the main functions of the
/// operator that do not run concurrently (so not `await_task` or `process_sub`).
template <class Input>
class SubHandle {
public:
  // The handle should not be stored or passed around.
  SubHandle(SubHandle&&) = delete;
  auto operator=(SubHandle&&) -> SubHandle& = delete;
  SubHandle(SubHandle const&) = delete;
  auto operator=(SubHandle const&) -> SubHandle& = delete;
  ~SubHandle() = default;

  explicit SubHandle(SubPipeline& self) noexcept : self_{self} {
  }

  template <std::same_as<Input> In>
  auto push(In input) -> Task<Result<void, In>>;

  auto close() -> Task<void>
    requires(not std::same_as<Input, void>);

  /// Immediately stops the subpipeline by sending `HardStop`.
  ///
  /// A cancelled subpipeline always completes through the `failure` overload
  /// of `finish_sub`, never through the success overload, so callers cannot
  /// mistake a cancellation for a clean end of input. The failure carries the
  /// subpipeline's own error if it emitted one, and is a bare
  /// `failure::promise()` otherwise. Operators that call `cancel()` must
  /// override the `failure` overload, because its default implementation
  /// forwards to the success overload. Calling `cancel()` more than once is a
  /// no-op.
  auto cancel() -> Task<void>;

private:
  SubPipeline& self_;
};

using AnySubHandle
  = variant<SubHandle<void>, SubHandle<chunk_ptr>, SubHandle<table_slice>,
            SubHandle<nova::Events>, SubHandle<FileHandle>>;

/// Settings for the checkpointing mechanism.
struct CheckpointSettings {
  CheckpointSettings(duration interval, bool exactly_once)
    : interval{interval}, exactly_once{exactly_once} {
  }

  duration interval;
  bool exactly_once;
};

class OpCtx {
public:
  virtual ~OpCtx() = default;

  explicit(false) operator diagnostic_handler&() {
    return dh();
  }

  explicit(false) operator base_ctx();

  virtual auto actor_system() -> caf::actor_system& = 0;
  /// Returns the diagnostic handler. The returned handler is guaranteed to be
  /// thread-safe.
  virtual auto dh() -> diagnostic_handler& = 0;
  virtual auto reg() -> const registry& = 0;
  /// Resolves secrets for the evaluator. Operators take secrets as
  /// `StartupArgument`s and never call this directly.
  virtual auto resolve_secrets(std::vector<secret_request> requests)
    -> Task<failure_or<void>>
    = 0;

  /// Registers a runtime value for diagnostic censorship, without persisting it.
  virtual auto register_secret(nova::Secret const& value) -> void {
    TENZIR_UNUSED(value);
  }

  /// The contexts the host provides for this pipeline, if any.
  virtual auto contexts() -> Option<ContextHandles const&> {
    return None{};
  }

  /// Who the host says this pipeline is, if it says.
  virtual auto pipeline() -> Option<PipelineIdentity const&> {
    return None{};
  }

  /// Spawn a subpipeline from an already-instantiated `Plan`.
  ///
  /// The plan carries its input element type, so no type parameter is needed.
  /// The returned handle allows you to push data in; data flowing out of the
  /// subpipeline is routed through the `process_sub` function of the operator.
  /// When a typed handle is required, narrow the result with
  /// `as<SubHandle<Input>>`; most callers instead fetch it later via `get_sub`.
  ///
  /// When the pipeline completes, `finish_sub` is called.
  ///
  /// The error policy of the plan's root domain decides whether an error in
  /// the subpipeline fails this operator's pipeline, or only the subpipeline.
  ///
  /// Channel kinds are determined by the plan and are not changed at runtime.
  ///
  /// The `meter_labels` apply to every meter of the subpipeline's operators,
  /// unless a meter replaces one of them when it adds.
  virtual auto spawn_sub(SubKey key, ir::Plan plan,
                         std::vector<MetricsLabel> meter_labels = {})
    -> Task<AnySubHandle&>
    = 0;

  /// Instantiate `pipe` for element type `Input` and spawn it as a
  /// subpipeline. This combines `ir::make_plan` and `spawn_sub`, with `errors`
  /// as the error policy of the plan's root domain. Returns `None` if
  /// instantiation fails (a diagnostic has then already been emitted);
  /// otherwise the spawned sub handle.
  template <class Input>
  auto plan_and_spawn_sub(SubKey key, ir::pipeline pipe,
                          ir::ErrorPolicy errors = ir::ErrorPolicy::propagate,
                          std::vector<MetricsLabel> meter_labels = {})
    -> Task<Option<AnySubHandle&>> {
    auto plan = ir::make_plan(std::move(pipe), tag_v<Input>, *this);
    if (not plan) {
      co_return None{};
    }
    plan->domains.front().errors = errors;
    co_return co_await spawn_sub(std::move(key), std::move(*plan),
                                 std::move(meter_labels));
  }

  virtual auto get_sub(SubKeyView key) -> Option<AnySubHandle&> = 0;
  /// Returns a profiling-wrapped IO executor for this operator.
  virtual auto io_executor() -> folly::Executor::KeepAlive<folly::IOExecutor>
    = 0;
  // TODO: Change `void` to `Any`.
  virtual auto spawn_task(Task<void> task) -> AsyncHandle<void> = 0;
  virtual auto save_checkpoint(chunk_ptr chunk) -> Task<void> = 0;
  virtual auto load_checkpoint() -> Task<chunk_ptr> = 0;
  virtual auto flush() -> Task<void> = 0;

  template <class Awaitable>
    requires std::is_void_v<folly::coro::semi_await_result_t<Awaitable>>
  auto spawn_task(Awaitable&& awaitable) -> AsyncHandle<void> {
    return spawn_task(
      [awaitable = std::forward<Awaitable>(awaitable)] mutable -> Task<void> {
        co_await std::move(awaitable);
      });
  }

  template <class F>
    requires std::is_void_v<
      folly::coro::semi_await_result_t<std::invoke_result_t<F>>>
  auto spawn_task(F f) -> AsyncHandle<void> {
    return spawn_task(folly::coro::co_invoke(std::move(f)));
  }

  /// Create a throughput counter with the given label.
  virtual auto make_counter(MetricsLabel label, MetricsDirection direction,
                            MetricsVisibility visibility, MetricsUnit type)
    -> MetricsCounter
    = 0;

  /// Create a throughput gauge with the given label.
  virtual auto make_gauge(MetricsLabel label, MetricsDirection direction,
                          MetricsVisibility visibility, MetricsUnit type)
    -> MetricsGauge
    = delete;

  /// Returns a meter of the given kind, which counts under the operator's
  /// name. The given labels replace those with the same key that the
  /// subpipelines around the operator carry. Make the meters an operator needs
  /// in `start` and keep them as members, rather than making one for every
  /// measurement.
  virtual auto make_meter(MeterKind kind, std::span<MetricsLabel const> labels
                                          = {}) -> Meter {
    TENZIR_UNUSED(kind, labels);
    return Meter{};
  }

  /// Returns the metrics receiver actor handle, if available.
  virtual auto metrics_receiver() const -> metrics_receiver_actor = 0;

  /// Returns whether the pipeline is hidden.
  virtual auto is_hidden() const -> bool = 0;

  /// Returns whether the operator has access to an interactive terminal.
  virtual auto has_terminal() const -> bool = 0;

  /// Returns the (immutable) checkpoint settings of the pipeline.
  virtual auto checkpoint_settings() const -> Option<CheckpointSettings const&>
    = 0;
};

enum class OperatorState {
  /// The operator doesn't request any specific state.
  normal,
  /// The operator wants to finalize.
  done,
  /// The operator does not want input right now.
  blocked,
};

enum class FinalizeBehavior {
  /// The operator is done.
  done,
  /// The operator is draining and will manually set the state
  /// to `done` when finished. The operator is responsible for
  /// switching to `done` within a bounded amount of time.
  continue_,
};

template <class Input, class Output>
class OperatorInputOutputBase {
public:
  /// Process a single input item. See file-level docs for invariants.
  virtual auto process(Input input, Push<Output>& push, OpCtx& ctx)
    -> Task<void>
    = 0;

protected:
  ~OperatorInputOutputBase() = default;
};

template <class Input, class Output>
class OperatorInputMultiOutputBase {
public:
  /// Process a single input item into multiple logical output ports.
  virtual auto process(Input input, PushPorts<Output>& push, OpCtx& ctx)
    -> Task<void>
    = 0;

protected:
  ~OperatorInputMultiOutputBase() = default;
};

template <class Input>
class OperatorInputOutputBase<Input, void> {
public:
  virtual auto process(Input input, OpCtx& ctx) -> Task<void> = 0;

protected:
  ~OperatorInputOutputBase() = default;
};

template <class Output>
class OperatorInputOutputBase<void, Output> {};

template <>
class OperatorInputOutputBase<void, void> {};

template <class Output>
class OperatorOutputBase {
public:
  /// Process result of `await_task()` for sources. See file-level docs.
  virtual auto process_task(Any result, Push<Output>& push, OpCtx& ctx)
    -> Task<void> {
    TENZIR_UNUSED(result, push, ctx);
    TENZIR_ERROR("ignoring task result in {}", typeid(*this).name());
    co_return;
  }

  /// Called once after the input stream is exhausted. See file-level docs.
  virtual auto finalize(Push<Output>& push, OpCtx& ctx)
    -> Task<FinalizeBehavior> {
    TENZIR_UNUSED(push, ctx);
    co_return FinalizeBehavior::done;
  }

  /// Called when checkpointing starts, before serializing operator state.
  ///
  /// Operators can emit buffered output here to keep snapshots small.
  virtual auto prepare_snapshot(Push<Output>& push, OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(push, ctx);
    co_return;
  }

  /// Process the result of a spawned subpipeline in a *thread-safe* way.
  ///
  /// Note that, unlike all other functions in the operator interface, this one
  /// may be called in parallel while another call is active. Operators that
  /// forward output from concurrent callbacks must declare `concurrent_output`
  /// in their description so the planner selects a suitable output channel.
  virtual auto process_sub(SubKeyView key, table_slice slice,
                           Push<Output>& push, OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(key, ctx);
    if constexpr (std::same_as<Output, table_slice>) {
      co_await push(std::move(slice));
    } else {
      panic("subpipeline result handling is not implemented for this operator");
    }
  }

  /// Process byte output from a spawned subpipeline in a *thread-safe* way.
  virtual auto process_sub(SubKeyView key, chunk_ptr chunk, Push<Output>& push,
                           OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(key, chunk, push, ctx);
    panic("subpipeline chunk result handling is not implemented for this "
          "operator");
  }

  /// Process nova::Events output from a spawned subpipeline in a
  /// *thread-safe* way.
  virtual auto process_sub(SubKeyView key, nova::Events events,
                           Push<Output>& push, OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(key, ctx);
    if constexpr (std::same_as<Output, nova::Events>) {
      co_await push(std::move(events));
    } else {
      panic("subpipeline result handling is not implemented for this operator");
    }
  }

  /// This is *not* required to be thread-safe.
  virtual auto finish_sub(SubKeyView key, Push<Output>& push, OpCtx& ctx)
    -> Task<void> {
    TENZIR_UNUSED(key, push, ctx);
    // We don't panic here since this is a reasonable default implementation.
    co_return;
  }

  virtual auto finish_sub(SubKeyView key, failure error, Push<Output>& push,
                          OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(error);
    co_await finish_sub(key, push, ctx);
  }

protected:
  ~OperatorOutputBase() = default;
};

template <>
class OperatorOutputBase<void> {
public:
  virtual auto process_task(Any result, OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(result, ctx);
    TENZIR_ERROR("ignoring task result in {}", typeid(*this).name());
    co_return;
  }

  virtual auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> {
    TENZIR_UNUSED(ctx);
    co_return FinalizeBehavior::done;
  }

  virtual auto prepare_snapshot(OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(ctx);
    co_return;
  }

  virtual auto process_sub(SubKeyView key, table_slice slice, OpCtx& ctx)
    -> Task<void> {
    TENZIR_UNUSED(key, slice, ctx);
    TENZIR_UNREACHABLE();
  }

  virtual auto process_sub(SubKeyView key, chunk_ptr chunk, OpCtx& ctx)
    -> Task<void> {
    TENZIR_UNUSED(key, chunk, ctx);
    TENZIR_UNREACHABLE();
  }

  virtual auto process_sub(SubKeyView key, nova::Events events, OpCtx& ctx)
    -> Task<void> {
    TENZIR_UNUSED(key, events, ctx);
    TENZIR_UNREACHABLE();
  }

  virtual auto finish_sub(SubKeyView key, OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(key, ctx);
    co_return;
  }

  virtual auto finish_sub(SubKeyView key, failure error, OpCtx& ctx)
    -> Task<void> {
    TENZIR_UNUSED(error);
    co_await finish_sub(key, ctx);
  }

protected:
  ~OperatorOutputBase() = default;
};

// TODO: CAF binary format might not be the best choice. What properties and
// guarantees do we need?
class Serde {
public:
  /// Construct an instance for deserializing.
  explicit Serde(caf::binary_deserializer& f) : f_{f} {
  }

  // Construct an instance for serializing.
  explicit Serde(caf::binary_serializer& f) : f_{f} {
  }

  auto is_loading() const -> bool {
    return is<Ref<caf::binary_deserializer>>(f_);
  }

  /// Serializes `version` when saving, or attempts to read a trailing version
  /// field when loading. On legacy snapshots that end before `name`, clears
  /// the end-of-stream error and returns `false` so callers can decode
  /// versioned extensions after legacy positional fields without breaking
  /// existing binary checkpoints.
  auto trailing_version(std::string_view name, uint32_t& version) -> bool {
    return match(
      f_,
      [&](Ref<caf::binary_serializer>& f) -> bool {
        auto ok = f->field(name, version)(*f);
        TENZIR_ASSERT(ok);
        return true;
      },
      [&](Ref<caf::binary_deserializer>& f) -> bool {
        if (f->field(name, version)(*f)) {
          return true;
        }
        TENZIR_ASSERT(f->get_error() == caf::sec::end_of_stream);
        f->set_error(caf::error{});
        return false;
      });
  }

  template <class T>
  auto operator()(std::string_view name, T& value) {
    auto success = match(f_, [&](auto& f) {
      return f->field(name, value)(*f);
    });
    TENZIR_ASSERT(success);
  }

private:
  variant<Ref<caf::binary_serializer>, Ref<caf::binary_deserializer>> f_;
  chunk_ptr chunk_;
};

/// Identifies the job of one runtime instance of an operator, that is, the
/// share of the work that this instance is responsible for.
///
/// The planner may replicate an operator whose `max_parallelism()` exceeds 1
/// into multiple runtime instances, up to the requested degree. The instances
/// are exact clones of each other. Operators that
/// generate work themselves — sources, most notably — must therefore split
/// that work deterministically, such that every item is claimed by exactly one
/// instance. `index` identifies this instance among the `total` instances of
/// the same planned operator.
struct JobId {
  /// The zero-based index of this instance, always less than `total`.
  size_t index = 0;

  /// The total number of instances of this operator, always at least one.
  size_t total = 1;

  /// Whether `item` belongs to this instance.
  ///
  /// The caller must pass a value that is stable over the lifetime of the
  /// item, so that the same instance claims it again after a rescan or a
  /// restart.
  template <class T>
  auto owns(const T& item) const -> bool {
    if (total == 1) {
      return true;
    }
    return hash(item) % total == index;
  }

  friend auto inspect(auto& f, JobId& x) -> bool {
    return f.object(x).fields(f.field("index", x.index),
                              f.field("total", x.total));
  }
};

class OperatorBase {
public:
  /// Called once before the operator starts processing.
  ///
  /// Operators that must know how many instances of themselves run in
  /// parallel override this. All others override the single-argument overload
  /// below, which this one calls by default.
  virtual auto start(JobId job, OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(job);
    co_await start(ctx);
  }

  virtual auto start(OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(ctx);
    co_return;
  }

  /// Serialize/deserialize state for checkpointing. See file-level docs.
  virtual auto snapshot(Serde& serde) -> void {
    TENZIR_UNUSED(serde);
  }

  /// Return task for sources to await. See file-level docs.
  virtual auto await_task(diagnostic_handler& dh) const -> Task<Any> {
    TENZIR_UNUSED(dh);
    co_await folly::coro::co_nothrow(wait_forever());
    TENZIR_UNREACHABLE();
  }

  virtual auto post_commit(OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(ctx);
    co_return;
  }

  /// Return operator state. See file-level docs.
  virtual auto state() -> OperatorState {
    return OperatorState::normal;
  }

  /// Called to request a graceful shutdown.
  ///
  /// `stop()` means "stop producing new work, but finish draining work that is
  /// already in flight". For `Input != void`, operators should keep processing
  /// accepted input until they later receive end-of-data and the executor calls
  /// `finalize()`. For sources (`Input == void`), `stop()` typically quiesces
  /// timers, listeners, or other work producers so that `finalize()` can run
  /// afterwards.
  virtual auto stop(OpCtx& ctx) -> Task<void> {
    TENZIR_UNUSED(ctx);
    co_return;
  }

  /// The user-facing name of this operator, used for metrics and profiling.
  auto name() const -> std::string_view {
    return name_;
  }

  /// Sets the user-facing name of this operator and returns it, so that it can
  /// be chained at construction, e.g. `IfOp{...}.with_name("if")`. Called by
  /// the spawning machinery with `Description::name`.
  template <class Self>
  auto with_name(this Self&& self, std::string name) -> Self {
    self.name_ = std::move(name);
    return std::forward<Self>(self);
  }

protected:
  ~OperatorBase() = default;

private:
  std::string name_;
};

template <class Input, class Output>
class Operator<Input, Output, false>
  : public OperatorBase,
    public OperatorOutputBase<Output>,
    public OperatorInputOutputBase<Input, Output> {
public:
  static constexpr auto multiple_output_ports = false;

  Operator() = default;
  Operator(Operator const&) = delete;
  auto operator=(Operator const&) -> Operator& = delete;
  Operator(Operator&&) noexcept = default;
  auto operator=(Operator&&) noexcept -> Operator& = default;
  virtual ~Operator() = default;
};

template <class Input, class Output>
class Operator<Input, Output, true>
  : public OperatorBase,
    public OperatorOutputBase<Output>,
    public OperatorInputMultiOutputBase<Input, Output> {
public:
  // Sinks have no output to route, and sources never get a `process` call, so
  // neither can meaningfully opt into multiple output ports.
  static_assert(not std::same_as<Input, void>);
  static_assert(not std::same_as<Output, void>);
  static constexpr auto multiple_output_ports = true;

  Operator() = default;
  Operator(Operator const&) = delete;
  auto operator=(Operator const&) -> Operator& = delete;
  Operator(Operator&&) noexcept = default;
  auto operator=(Operator&&) noexcept -> Operator& = default;
  virtual ~Operator() = default;
};

// `AnyOperator` is declared in `tenzir/async/fwd.hpp`.

} // namespace tenzir
