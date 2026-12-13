//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async/executor.hpp"

#include "tenzir/arc.hpp"
#include "tenzir/async/fetch_node.hpp"
#include "tenzir/async/join_set.hpp"
#include "tenzir/async/log.hpp"
#include "tenzir/async/mail.hpp"
#include "tenzir/async/mutex.hpp"
#include "tenzir/async/routing.hpp"
#include "tenzir/async/select_set.hpp"
#include "tenzir/async_secret_resolution.hpp"
#include "tenzir/atomic.hpp"
#include "tenzir/base_ctx.hpp"
#include "tenzir/co_match.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/narrow.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/nova/eval.hpp"
#include "tenzir/nova/eval_ctx.hpp"
#include "tenzir/option.hpp"
#include "tenzir/pipeline.hpp"
#include "tenzir/table_slice.hpp"
#include "tenzir/tql2/eval.hpp"

#include <caf/actor_system_config.hpp>
#include <caf/settings.hpp>
#include <folly/Demangle.h>
#include <folly/OperationCancelled.h>
#include <folly/coro/BoundedQueue.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/Nothrow.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <mutex>

// TODO: Why does this not report line numbers correctly?
#undef TENZIR_UNREACHABLE
#define TENZIR_UNREACHABLE()                                                   \
  TENZIR_ERROR("unreachable");                                                 \
  tenzir::panic("unreachable")

namespace tenzir {

/// Type-erased pull.
using AnyOpPull
  = variant<Box<Pull<OperatorMsg<void>>>, Box<Pull<OperatorMsg<chunk_ptr>>>,
            Box<Pull<OperatorMsg<table_slice>>>,
            Box<Pull<OperatorMsg<nova::Events>>>,
            Box<Pull<OperatorMsg<FileHandle>>>>;

/// Type-erased push.
using AnyOpPush
  = variant<Box<Push<OperatorMsg<void>>>, Box<Push<OperatorMsg<chunk_ptr>>>,
            Box<Push<OperatorMsg<table_slice>>>,
            Box<Push<OperatorMsg<nova::Events>>>,
            Box<Push<OperatorMsg<FileHandle>>>>;

/// A single logical output port of an operator instance: the physical
/// downstream lanes plus how to route data across them.
///
/// - `key` empty: scatter (row-balanced across lanes).
/// - `key` set: shuffle (hash-partition by the key expression).
/// - a single lane: forward directly.
///
/// Only event ports — `table_slice` and `nova::Events` — ever hold more than
/// one lane. Signals are broadcast to every lane by the runner.
///
/// Operators with concurrent output, such as `accept_http`, push from parallel
/// subpipeline drivers that share one port, so its routing state must tolerate
/// concurrent pushes.
struct OutputPort {
  Option<ast::expression> key;
  /// The prepared form of `key` for `nova::Events` lanes, which evaluate
  /// through an evaluator that is instantiated once per port rather than per
  /// push. Set only for keyed multi-lane event-batch ports, before the
  /// operator runs. The evaluator must be evaluated sequentially, hence the
  /// mutex.
  Option<Box<Mutex<nova::Evaluator>>> key_evaluator;
  std::vector<AnyOpPush> lanes;
  /// Persistent adaptive-scatter state (one counter per lane), sized to
  /// `lanes.size()`. Only used for the keyless multi-lane case.
  std::vector<Atomic<uint64_t>> rows_assigned;
};

/// Presents an `OutputPort` to an operator as a `Push<T>`. Drops empty output,
/// forwards to the lone lane, or scatters/shuffles across lanes. The transient
/// wrapper borrows the runner-owned `OutputPort`; scatter state persists there.
template <class T>
class OpPushWrapper final : public Push<T> {
public:
  OpPushWrapper(OutputPort& port, base_ctx ctx) : port_{port}, ctx_{ctx} {
  }

  auto operator()(T output) -> Task<void> override {
    // Never forward empty output downstream. Zero-row slices and null/empty
    // chunks carry no data, and evaluating expressions over an empty slice has
    // historically crashed.
    if constexpr (std::same_as<T, table_slice>) {
      if (output.rows() == 0) {
        co_return;
      }
    } else if constexpr (std::same_as<T, chunk_ptr>) {
      if (not output or output->size() == 0) {
        co_return;
      }
    } else if constexpr (std::same_as<T, nova::Events>) {
      if (output.active_count() == 0) {
        co_return;
      }
    }
    if (port_.lanes.size() == 1) {
      co_await (*as<Box<Push<OperatorMsg<T>>>>(port_.lanes[0]))(
        OperatorMsg<T>{std::move(output)});
      co_return;
    }
    TENZIR_ASSERT(not port_.lanes.empty());
    // Multi-lane routing (scatter/shuffle) only applies to event types; the
    // planner never produces multi-lane byte, file, or void ports.
    if constexpr (std::same_as<T, table_slice>) {
      const auto lane = [&](size_t i) -> Push<OperatorMsg<table_slice>>& {
        return *as<Box<Push<OperatorMsg<table_slice>>>>(port_.lanes[i]);
      };
      if (not port_.key) {
        // Scatter: split rows across lanes, keeping load balanced.
        auto total = static_cast<uint64_t>(output.rows());
        auto assignments = distribute(total);
        auto offset = size_t{0};
        for (auto [l, count] : assignments) {
          auto slice = subslice(output, offset, offset + count);
          offset += count;
          co_await lane(l)(OperatorMsg<table_slice>{std::move(slice)});
        }
      } else {
        // Shuffle: hash-partition rows by the key expression.
        auto values = eval(*port_.key, output, ctx_);
        TENZIR_ASSERT(values.length()
                      == detail::narrow<int64_t>(output.rows()));
        auto jobs = static_cast<uint64_t>(port_.lanes.size());
        for (auto& [bucket, part] :
             routing::hash_partition(output, values, jobs)) {
          co_await lane(bucket)(OperatorMsg<table_slice>{std::move(part)});
        }
      }
    } else if constexpr (std::same_as<T, nova::Events>) {
      const auto lane = [&](size_t i) -> Push<OperatorMsg<nova::Events>>& {
        return *as<Box<Push<OperatorMsg<nova::Events>>>>(port_.lanes[i]);
      };
      // `key_evaluator` is the port's key in prepared form, so its absence
      // means either a keyless port or one whose key failed to instantiate. The
      // latter has already emitted a diagnostic that fails the pipeline, so
      // scattering keeps the batch moving until the pipeline tears down.
      if (not port_.key_evaluator) {
        // Scatter: split the active rows across lanes, keeping load balanced.
        // Inactive rows are no work, so they do not count towards the load.
        auto total = static_cast<uint64_t>(output.active_count());
        auto assignments = distribute(total);
        for (auto& [l, part] : routing::split_active(output, assignments)) {
          co_await lane(l)(OperatorMsg<nova::Events>{std::move(part)});
        }
      } else {
        // Shuffle: hash-partition the active rows by the key expression.
        auto evaluator = co_await (*port_.key_evaluator)->lock();
        auto values = evaluator->eval(output, nova::EvalCtx{ctx_.dh()});
        evaluator.unlock();
        TENZIR_ASSERT(values.length() == output.length());
        auto jobs = static_cast<uint64_t>(port_.lanes.size());
        for (auto& [bucket, part] :
             routing::hash_partition(output, values, jobs)) {
          co_await lane(bucket)(OperatorMsg<nova::Events>{std::move(part)});
        }
      }
    } else {
      TENZIR_UNREACHABLE();
    }
  }

private:
  /// Assigns `total` rows to the scatter lanes and records them in the port's
  /// shared scatter state.
  ///
  /// The assignment works on a snapshot of the counters, so concurrent pushes
  /// cannot change them while it sorts the lanes. A concurrent push may still
  /// balance against slightly stale counts, which later pushes even out.
  auto distribute(uint64_t total) -> std::vector<std::pair<size_t, uint64_t>> {
    auto snapshot = std::vector<uint64_t>{};
    snapshot.reserve(port_.rows_assigned.size());
    for (auto const& rows : port_.rows_assigned) {
      snapshot.push_back(rows.load(std::memory_order::relaxed));
    }
    auto assignments = routing::distribute_adaptive(total, snapshot);
    for (auto [lane, rows] : assignments) {
      port_.rows_assigned[lane].fetch_add(rows, std::memory_order::relaxed);
    }
    return assignments;
  }

  OutputPort& port_;
  base_ctx ctx_;
};
/// A type-erased stream message: either data or a signal.
struct AnyOperatorMsg
  : variant<table_slice, chunk_ptr, nova::Events, FileHandle, Signal> {
  using variant::variant;

  template <class T>
  explicit(false) AnyOperatorMsg(OperatorMsg<T> msg)
    : variant{co_match(std::move(msg), [](auto value) -> AnyOperatorMsg {
        return value;
      })} {
  }
};

/// A message pulled from one of an operator's (gathered) input lanes, tagged
/// with the lane it came from so the runner can re-arm that lane's pull.
struct InputMsg {
  size_t lane;
  Option<AnyOperatorMsg> msg;
};

// Wraps an `Any` but without the implicit construction from values.
struct ExplicitAny {
  explicit ExplicitAny(Any value) : value{std::move(value)} {
  }

  Any value;
};

struct Terminated {};

namespace {
auto count_data_pulls(const std::vector<AnyOpPull>& pulls) -> size_t {
  auto count = size_t{0};
  for (const auto& pull : pulls) {
    if (not is<Box<Pull<OperatorMsg<void>>>>(pull)) {
      ++count;
    }
  }
  return count;
}
} // namespace

/// An message transported from a subpipeline to the parent pipeline.
///
/// Since this goes over a back-edge, we need to replay it when restoring.
struct SubMessage {
  using Event = variant<Option<Checkpoint>, Option<ToControl>>;

  SubKey key;
  Event event;
};

struct SubPipeline {
  SubPipeline(AnyOpPush push, Receiver<Checkpoint> from_sub,
              Sender<FromControl> from_control_sender,
              Receiver<ToControl> to_control_receiver, element_type_tag input,
              Arc<DiagHandler> sub_dh)
    : push{Option<AnyOpPush>{std::move(push)}},
      from_sub{std::move(from_sub)},
      from_control_sender{
        Option<Sender<FromControl>>{std::move(from_control_sender)}},
      to_control_receiver{std::move(to_control_receiver)},
      input{input},
      sub_dh{std::move(sub_dh)},
      handle{match(input, [this]<class Input>(tag<Input>) -> AnySubHandle {
        // TODO: There surely is a better way to model this than passing `this`.
        return AnySubHandle{std::in_place_type<SubHandle<Input>>, *this};
      })} {
  }

  auto send(Signal signal) -> Task<void> {
    TENZIR_ASSERT(push);
    co_return co_await co_match(
      *push, [&]<class In>(Box<Push<OperatorMsg<In>>>& push) {
        return push(std::move(signal));
      });
  }

  /// We keep the push handle until we begin its shutdown sequence.
  Option<AnyOpPush> push;
  /// Don't send more data after `ToControl::no_more_input` or `close()`.
  bool closed_data = false;
  /// The channel from subpipeline to parent pipeline.
  Receiver<Checkpoint> from_sub;
  /// Channel to send control messages to the subpipeline chain.
  Option<Sender<FromControl>> from_control_sender;
  /// Channel to receive control messages from the subpipeline chain.
  Receiver<ToControl> to_control_receiver;
  /// Also need the input type it was spawned with to recreate it.
  element_type_tag input;
  /// True if this subpipeline received the last checkpoint, requiring a commit.
  bool wants_commit = false;
  /// Diagnostic handler used for running the subpipeline.
  Arc<DiagHandler> sub_dh;
  /// Set when process(SubMessage) observes the from_sub channel drain.
  bool from_sub_done = false;
  /// Set when process(SubMessage) observes the to_control channel drain.
  bool to_control_done = false;
  /// Set by `SubHandle::cancel()`. A cancelled subpipeline always completes
  /// through the `failure` overload of `finish_sub`, never as a clean EOF.
  bool cancelled = false;
  /// Handle that is given out to the operator implementation.
  AnySubHandle handle;
};

template <class Input>
template <std::same_as<Input> In>
auto SubHandle<Input>::push(In input) -> Task<Result<void, In>> {
  if (self_.closed_data) {
    co_return Err{std::move(input)};
  }
  auto& push = as<Box<Push<OperatorMsg<Input>>>>(self_.push.unwrap());
  co_await push(std::move(input));
  co_return {};
}

template <class Input>
auto SubHandle<Input>::close() -> Task<void>
  requires(not std::same_as<Input, void>)
{
  if (self_.closed_data) {
    co_return;
  }
  auto& push = as<Box<Push<OperatorMsg<Input>>>>(self_.push.unwrap());
  co_await push(EndOfData{});
  self_.closed_data = true;
  co_return;
}

template <class Input>
auto SubHandle<Input>::cancel() -> Task<void> {
  self_.cancelled = true;
  self_.closed_data = true;
  self_.push = None{};
  if (self_.from_control_sender) {
    co_await self_.from_control_sender->send(HardStop{});
    self_.from_control_sender = None{};
  }
  co_return;
}

template class SubHandle<void>;
template class SubHandle<chunk_ptr>;
template class SubHandle<table_slice>;
template class SubHandle<nova::Events>;
template class SubHandle<FileHandle>;
// Explicit instantiation of member template `push` (not covered by template
// class).
template auto SubHandle<chunk_ptr>::push(chunk_ptr)
  -> Task<Result<void, chunk_ptr>>;
template auto SubHandle<table_slice>::push(table_slice)
  -> Task<Result<void, table_slice>>;
template auto SubHandle<nova::Events>::push(nova::Events)
  -> Task<Result<void, nova::Events>>;
template auto SubHandle<FileHandle>::push(FileHandle)
  -> Task<Result<void, FileHandle>>;

class MutexDiagnosticHandler final : public diagnostic_handler {
public:
  explicit MutexDiagnosticHandler(diagnostic_handler& dh) : dh_{dh} {
  }

  auto emit(diagnostic diag) -> void override {
    auto lock = std::scoped_lock{mut_};
    dh_.emit(std::move(diag));
  }

private:
  diagnostic_handler& dh_;
  std::mutex mut_;
};

class CensoringDiagHandler final : public DiagHandler {
public:
  CensoringDiagHandler(DiagHandler& dh, secret_censor& censor)
    : dh_{dh}, censor_{censor} {
  }

  auto emit(diagnostic diag) -> void override {
    dh_->emit(censor_->censor(diag));
  }

  auto failure() -> failure_or<void> override {
    return dh_->failure();
  }

private:
  Ref<DiagHandler> dh_;
  Ref<secret_censor> censor_;
};

// Suppression does not isolate failures: errors still reach the parent.
class WarningSuppressingDiagHandler final : public DiagHandler {
public:
  explicit WarningSuppressingDiagHandler(DiagHandler& dh) : dh_{dh} {
  }

  auto emit(diagnostic diag) -> void override {
    if (diag.severity != severity::warning) {
      dh_->emit(std::move(diag));
    }
  }

  auto failure() -> failure_or<void> override {
    return dh_->failure();
  }

private:
  Ref<DiagHandler> dh_;
};

// Transforms diagnostic severity between a subpipeline and its parent handler.
//
// ErrorToWarning (ErrorDemotingDiagHandler): emits errors as warnings
//   and cancels the sub via its own source so the owner can stop the isolated
//   computation.
// WarningToError (WarningPromotingDiagHandler): promotes warnings to
//   errors and forwards them to the parent handler which drives cancellation.
template <DiagnosticBehavior Behaviour>
  requires(Behaviour == DiagnosticBehavior::ErrorToWarning
           or Behaviour == DiagnosticBehavior::WarningToError)
class DiagTransformHandler final : public DiagHandler {
public:
  DiagTransformHandler(DiagHandler& dh,
                       std::shared_ptr<folly::CancellationSource> source)
    : dh_{dh}, cancel_source_{std::move(source)} {
  }

  auto emit(diagnostic d) -> void override {
    auto lock = std::scoped_lock{mutex_};
    if constexpr (Behaviour == DiagnosticBehavior::WarningToError) {
      if (d.severity == severity::warning) {
        d.severity = severity::error;
      }
    } else {
      if (d.severity == severity::error) {
        if (not failure_.is_error()) {
          failure_ = failure::promise();
          cancel_source_->requestCancellation();
        }
        d.severity = severity::warning;
      }
    }
    // The root handler observes every occurrence before deduplicating its
    // local output. Forward after severity transformation and censoring so
    // telemetry neither loses repeats nor exposes uncensored diagnostics.
    dh_->emit(std::move(d));
  }

  auto failure() -> failure_or<void> override {
    if constexpr (Behaviour == DiagnosticBehavior::WarningToError) {
      return {};
    } else {
      auto lock = std::scoped_lock{mutex_};
      return failure_;
    }
  }

  auto cancellation_token() const -> folly::CancellationToken {
    return cancel_source_->getToken();
  }

private:
  std::mutex mutex_;
  Ref<DiagHandler> dh_;
  std::shared_ptr<folly::CancellationSource> cancel_source_;
  failure_or<void> failure_;
};

using ErrorDemotingDiagHandler
  = DiagTransformHandler<DiagnosticBehavior::ErrorToWarning>;
using WarningPromotingDiagHandler
  = DiagTransformHandler<DiagnosticBehavior::WarningToError>;

/// Core execution logic for a single operator.
///
/// This is heavily inspired by "Asynchronous Barrier Snapshotting"[^1]. In the
/// following, we assume familiarity with the general paper.
//
/// The main difference is that we allow dynamic graphs as long as they are
/// tree-shaped, that is: Dynamically spawned parts of the graph must be owned
/// by a single operator. Those are our subpipelines. Since the graph is
/// dynamic, we do not use a count-based checkpoint completion detection ("all
/// 42 operators and 5 back-edges have snapshotted"), and instead rely on the
/// tree to propagate checkpoints. That is: We are done with checkpointing once
/// the final sink yields a checkpoint. Each operator is responsible to only
/// emit a checkpoint once all of its subpipelines are checkpointed.
///
/// Conceptually, the execution graph of a single operator looks like this:
///                 ┌────────────┐
///      Input      │            │     Output
/// ───────────────>│  Operator  ├───────────────>
///             ┌───┤            │<──┐
///             │   └────────────┘   │
///             │  ┌──────────────┐  │
///             ├─>│ Subpipeline 1├──┤
///             │  └──────────────┘  │
///             │  ┌──────────────┐  │
///             └─>│ Subpipeline 2├──┘
///                └──────────────┘
///
/// However, when it comes to reasoning about checkpointing, it is helpful to
/// think about it more like this:
///                 ┌────────────┐
///      Input      │            │   process()    ┌────────────┐     Output
/// ───────────────>│  Operator  ├───────────────>│  Combiner  ├───────────────>
///             ┌───┤            │<─┬─┐           └────∧─∧─────┘
///             │   └────────────┘  │ │ finish_sub()   │ │ process_sub()
///             │  ┌──────────────┐ │ │                │ │
///             ├─>│ Subpipeline 1├─┴──────────────────┘ │
///             │  └──────────────┘   │                  │
///             │  ┌──────────────┐   │                  │
///             └─>│ Subpipeline 2├───┴──────────────────┘
///                └──────────────┘
///
/// Here, `finish_sub()` is a back-edge. We will replay those calls as explained
/// in the paper. On the other hand, `process_sub()` is a forward-edge, which
/// doesn't need channel snapshotting. Thus we just forward data from
/// subpipelines. This is good because it means we don't have to capture any
/// actual in-flight data in the snapshot, which could be quite big and changes
/// all the time.
///
/// You could also make `process_sub()` a back-edge, which would be necessary to
/// make something like `while expr { … }` work. Recording incoming messages
/// after a snapshot might also be more efficient because you can then continue
/// processing other messages in the meantime. This could be considered a future
/// extension. Note that we can't do our trick above here then, since this
/// typically would lead to follow-up messages to the subpipelines, creating an
/// infinite cycle.
///
/// So checkpointing of subpipelines proceeds as follows:
/// 1) Block the input channel of the operator itself.
/// 2) Start recording future calls to `finish_sub()`.
/// 3) Perform the snapshot and submit it.
/// 4) Forward checkpoint messages to all subpipelines.
/// 5) Block the output of a subpipeline once it returns the checkpoint.
/// 6) Wait for all subpipelines to return their checkpoints.
/// 7) Wait for confirmation of our snapshot.
/// 8) Forward the checkpoint to the downstream operator.
/// 9) Unblock all channels and continue normal execution.
///
/// If there are no subpipelines, this becomes:
/// 1) Perform the snapshot and submit it.
/// 2) Wait for confirmation of our snapshot.
/// 3) Forward the checkpoint to the downstream operator.
///
/// While we are waiting for subpipeline checkpointing, we also don't process
/// results of `await_task()` with `process_task()`, as this runs in the main
/// loop and it could push into the subpipelines which would eventually block
/// because we stop reading from them after a checkpoint.
///
/// Besides subpipelines, another complication is supporting operators such as
/// `head` that terminate without consuming their entire input. In this case,
/// the `head` operator emits a `ToControl::no_more_input` message. This will
/// lead to a `FromControl::Stop` message being send to all preceding operators.
/// Upon receiving it (which can take some time because we might be blocked in a
/// processing function), all active tasks of the operator implementation are
/// cancelled and then the implementation is destroyed. Afterwards, we ignore
/// all data messages arriving and only relay checkpoint messages.
///
/// Shutdown is sequenced as follows: Operators report when they would be "ready
/// to shutdown", which is the case when they only forward checkpoints and don't
/// do any computation anymore. Once all operators have reported that, control
/// closes both input and control channel, which causes the operator runners to
/// terminate since their drivers will become empty.
///
/// [^1]: https://arxiv.org/pdf/1506.08603
class Runner final : public OpCtx {
public:
  Runner(AnyOperator op, JobId job, std::vector<AnyOpPull> pull_upstream,
         std::vector<OutputPort> push_downstream,
         Receiver<FromControl> from_control, Sender<ToControl> to_control,
         OpId id, ExecCtx& exec_ctx, caf::actor_system& sys, DiagHandler& dh,
         Option<Ref<PlanRegistration>> plan_registration,
         size_t planned_operator, OperatorMeters::Config meters)
    : job_{job},
      pull_upstream_{std::move(pull_upstream)},
      push_downstream_{std::move(push_downstream)},
      from_control_{std::move(from_control)},
      to_control_{std::move(to_control)},
      id_{std::move(id)},
      exec_ctx_{exec_ctx},
      plan_registration_{std::move(plan_registration)},
      planned_operator_{planned_operator},
      meters_{std::move(meters)},
      dh_{Arc<DiagHandler>::from_non_null(
        std::make_shared<CensoringDiagHandler>(dh, censor_))},
      sys_{sys},
      op_{std::move(op)},
      input_is_void_{
        match(op_,
              []<class In, class Out, bool MultipleOutputPorts>(
                const Box<Operator<In, Out, MultipleOutputPorts>>&) {
                return std::same_as<In, void>;
              })},
      output_is_void_{
        match(op_,
              []<class In, class Out, bool MultipleOutputPorts>(
                const Box<Operator<In, Out, MultipleOutputPorts>>&) {
                return std::same_as<Out, void>;
              })},
      open_pulls_{count_data_pulls(pull_upstream_)} {
  }

  Runner(Runner&&) = delete;
  Runner& operator=(Runner&&) = delete;
  Runner(const Runner&) = delete;
  Runner& operator=(const Runner&) = delete;
  ~Runner() override = default;

  auto run_to_completion() && -> Task<void> {
    auto cancellation_token
      = co_await folly::coro::co_current_cancellation_token;
    auto guard = detail::scope_guard{[&] noexcept {
      LOGW("returning from operator runner {} (cancelled = {})", id_,
           cancellation_token.isCancellationRequested());
    }};
    LOGV("creating runner scope");
    co_await driver_.activate([&] -> Task<void> {
      // TODO: Figure out where exactly the operator scope is and move this.
      LOGV("creating operator scope");
      co_await async_scope([&](AsyncScope& operator_scope) -> Task<void> {
        TENZIR_ASSERT(not operator_scope_);
        operator_scope_ = &operator_scope;
        co_await run();
        // Cancel operator-spawned tasks (e.g., background IO coroutines) so
        // the scope join does not block on them.
        operator_scope.cancel();
      });
      // We reset the `operator_scope_` outside as concurrent tasks can still
      // spawn new tasks until they actually terminated due to cancellation.
      // This does not protect against concurrent access from tasks that are not
      // spawned within the `operator_scope_`, but that's UB anyway.
      operator_scope_ = nullptr;
    });
  }

private:
  enum class Phase {
    /// The operator still accepts and processes normal upstream input.
    running,
    /// Graceful shutdown is in progress and may still finalize buffered work.
    stopping_gracefully,
    /// Forced shutdown is in progress and must not emit more regular output.
    stopping_forced,
    /// Shutdown is complete from the operator's perspective.
    stopped,
  };

  auto actor_system() -> caf::actor_system& override {
    return sys_;
  }

  auto reg() -> const registry& override {
    return exec_ctx_.reg();
  }

  auto save_checkpoint(chunk_ptr chunk) -> Task<void> override {
    TENZIR_UNUSED(chunk);
    co_return;
  }

  auto load_checkpoint() -> Task<chunk_ptr> override {
    co_return {};
  }

  auto flush() -> Task<void> override {
    co_return;
  }

  auto dh() -> diagnostic_handler& override {
    return *dh_;
  }

  auto make_counter(MetricsLabel label, MetricsDirection direction,
                    MetricsVisibility visibility, MetricsUnit type)
    -> MetricsCounter override {
    auto connector = base_op().name();
    TENZIR_ASSERT(not connector.empty());
    return exec_ctx_.make_counter(label, direction, visibility, type,
                                  connector);
  }

  auto make_meter(MeterKind kind, std::span<MetricsLabel const> labels)
    -> Meter override {
    return meters_.make_meter(kind, labels);
  }

  auto metrics_receiver() const -> metrics_receiver_actor override {
    return exec_ctx_.metrics_receiver();
  }

  auto is_hidden() const -> bool override {
    return exec_ctx_.is_hidden();
  }

  auto has_terminal() const -> bool override {
    return exec_ctx_.has_terminal();
  }

  auto checkpoint_settings() const
    -> Option<CheckpointSettings const&> override {
    return exec_ctx_.checkpoint_settings();
  }

  auto contexts() -> Option<ContextHandles const&> override {
    if (auto contexts = exec_ctx_.contexts()) {
      return **contexts;
    }
    return None{};
  }

  auto pipeline() -> Option<PipelineIdentity const&> override {
    return exec_ctx_.pipeline();
  }

  auto register_secret(nova::Secret const& value) -> void override {
    censor_.add(value.data);
  }

  auto resolve_secrets(std::vector<secret_request> requests)
    -> Task<failure_or<void>> override {
    // All secrets that must be resolved by the node/platform.
    auto requested_secrets = request_map_t();
    // The finishers (operations) that must be performed after the value is known.
    auto finishers = std::vector<secret_finisher>{};
    // First, iterate all requests we got to see if any need to be looked up
    // remotely and to build the finisher list.
    for (auto& req : requests) {
      const auto collect = detail::overload{
        [](const fbs::data::SecretLiteral&) -> void {
          ; /* noop */
        },
        [&requested_secrets,
         loc = req.location](const fbs::data::SecretName& n) -> void {
          requested_secrets.try_emplace(detail::secrets::deref(n.value()).str(),
                                        loc);
        },
        [](this const auto& self,
           const fbs::data::SecretConcatenation& concat) -> void {
          for (const auto* p : detail::secrets::deref(concat.secrets())) {
            match(detail::secrets::deref(p), self);
          }
        },
        [](this const auto& self,
           const fbs::data::SecretTransformed& trafo) -> void {
          match(detail::secrets::deref(trafo.secret()), self);
        },
      };
      match(req.secret, collect);
      finishers.emplace_back(std::move(req.secret), std::move(req.callback),
                             req.location);
    }
    if (requested_secrets.empty()) {
      /// Finish all secrets via the respective finisher.
      auto success = true;
      for (const auto& f : finishers) {
        success
          &= static_cast<bool>(f.finish(requested_secrets, censor_, *dh_));
      }
      if (not success) {
        co_return failure::promise();
      }
      co_return {};
    }
    auto store = exec_ctx_.secret_store();
    auto& secret_cache = store ? store->cache() : SecretCache::instance();
    auto all_cached = true;
    auto cache_generation = uint64_t{};
    {
      auto cache = co_await secret_cache.shared_lock();
      cache_generation = cache->generation();
      for (auto& [k, v] : requested_secrets) {
        if (auto s = cache->lookup(k)) {
          v.value = s;
          continue;
        }
        all_cached = false;
      }
    }
    if (not all_cached) {
      auto node = Option<node_actor>{};
      if (not store) {
        auto fetched = co_await fetch_node(sys_, *dh_);
        if (not fetched or not *fetched) {
          co_return failure::promise();
        }
        node = std::move(*fetched);
      }
      auto request = [&](std::string name, std::string public_key)
        -> Task<caf::expected<secret_resolution_result>> {
        if (store) {
          if (auto local = resolve_config_secret(caf::content(sys_.config()),
                                                 name, public_key)) {
            co_return std::move(*local);
          }
          co_return co_await store->resolve(std::move(name),
                                            std::move(public_key));
        }
        co_return co_await async_mail(atom::resolve_v, std::move(name),
                                      std::move(public_key))
          .request(*node);
      };
      // All futures for requests we send to the store or the node.
      auto tasks = std::vector<Task<caf::expected<secret_resolution_result>>>{};
      // Key pairs used for the request encryption per request
      struct name_and_key {
        std::string name;
        ecc::string_keypair keys;
      };
      auto names_and_keys = std::vector<name_and_key>{};
      for (auto& [name, out] : requested_secrets) {
        if (out.value) {
          continue;
        }
        auto key_pair = ecc::generate_keypair();
        TENZIR_ASSERT(key_pair);
        auto public_key = key_pair->public_key;
        tasks.push_back(request(name, public_key));
        names_and_keys.emplace_back(name, std::move(*key_pair));
      }
      const auto results
        = co_await folly::coro::collectAllRange(std::move(tasks));
      // We use a bool here to be able to validate all secrets instead of early
      // exiting.
      auto success = true;
      auto cache = co_await secret_cache.unique_lock();
      for (auto&& [expected, name_and_key] :
           std::views::zip(results, names_and_keys)) {
        auto& [name, key] = name_and_key;
        auto& out = requested_secrets.at(name);
        if (not expected) {
          diagnostic::error(expected.error())
            .primary(out.loc, "secret `{}` failed", name)
            .emit(dh_);
          success = false;
          continue;
        }
        match(
          *expected,
          [&](const encrypted_secret_value& v) {
            auto decrypted = ecc::decrypt(v.value, key);
            if (not decrypted) {
              diagnostic::error("failed to decrypt secret: {}",
                                decrypted.error())
                .primary(out.loc, "secret `{}` failed", name)
                .emit(dh_);
              success = false;
              return;
            }
            // A reconnect may have invalidated the cache while this request
            // was in flight. Its answer must not repopulate the cleared cache.
            if (cache->generation() == cache_generation) {
              cache->insert(name, *decrypted);
            }
            out.value = std::move(*decrypted);
          },
          [&](const secret_resolution_error& e) {
            diagnostic::error("could not get secret value: {}", e.message)
              .primary(out.loc, "secret `{}` failed", name)
              .emit(dh_);
            success = false;
          });
      }
      if (not success) {
        co_return failure::promise();
      }
    }
    /// Finish all secrets via the respective finisher.
    auto success = true;
    for (const auto& f : finishers) {
      success &= static_cast<bool>(f.finish(requested_secrets, censor_, *dh_));
    }
    if (not success) {
      co_return failure::promise();
    }
    co_return {};
  }

  auto spawn_sub(SubKey key, ir::Plan plan, DiagnosticBehavior diag_behavior,
                 std::vector<MetricsLabel> meter_labels)
    -> Task<AnySubHandle&> override {
    switch (diag_behavior) {
      case DiagnosticBehavior::Unchanged:
        return spawn_sub_impl(std::move(key), std::move(plan), dh_,
                              folly::CancellationToken{},
                              std::move(meter_labels));
      case DiagnosticBehavior::ErrorToWarning: {
        auto cancel_source = std::make_shared<folly::CancellationSource>();
        auto sub_cancel_token = cancel_source->getToken();
        return spawn_sub_impl(
          std::move(key), std::move(plan),
          Arc<DiagHandler>{std::in_place_type<ErrorDemotingDiagHandler>, *dh_,
                           std::move(cancel_source)},
          sub_cancel_token, std::move(meter_labels));
      }
      case DiagnosticBehavior::SuppressWarnings:
        return spawn_sub_impl(
          std::move(key), std::move(plan),
          Arc<DiagHandler>{std::in_place_type<WarningSuppressingDiagHandler>,
                           *dh_},
          folly::CancellationToken{}, std::move(meter_labels));
      case DiagnosticBehavior::WarningToError: {
        return spawn_sub_impl(
          std::move(key), std::move(plan),
          Arc<DiagHandler>{std::in_place_type<WarningPromotingDiagHandler>,
                           *dh_, nullptr},
          folly::CancellationToken{}, std::move(meter_labels));
      }
    }
    TENZIR_UNREACHABLE();
  }

  auto make_closed_sub(SubKey key, element_type_tag input, PipeId sub_id,
                       Arc<DiagHandler> sub_dh) -> AnySubHandle& {
    auto [from_sub_sender, from_sub] = channel<Checkpoint>(1);
    auto [from_control_sender, from_control_receiver] = channel<FromControl>(1);
    auto [to_control_sender, to_control_receiver] = channel<ToControl>(1);
    TENZIR_UNUSED(from_sub_sender, from_control_receiver, to_control_sender);
    auto push_sub = match(input, [&]<class In>(tag<In>) -> AnyOpPush {
      auto [push, pull, stats]
        = exec_ctx_.make_channel<In>(id_.to(sub_id.op(0)));
      TENZIR_UNUSED(pull, stats);
      return AnyOpPush{std::move(push)};
    });
    auto dh = std::move(sub_dh);
    auto [it, inserted] = subpipelines_.try_emplace(
      std::move(key), std::move(push_sub), std::move(from_sub),
      std::move(from_control_sender), std::move(to_control_receiver), input,
      std::move(dh));
    if (not inserted) {
      panic("already have a subpipeline for that key");
    }
    it->second.closed_data = true;
    it->second.push = None{};
    it->second.from_control_sender = None{};
    add_from_sub_recv(it);
    add_to_control_recv(it);
    return it->second.handle;
  }

  auto spawn_sub_impl(SubKey key, ir::Plan planned, Arc<DiagHandler> sub_dh,
                      folly::CancellationToken sub_cancel_token,
                      std::vector<MetricsLabel> meter_labels)
    -> Task<AnySubHandle&> {
    auto plan = Arc<ir::Plan const>{std::move(planned)};
    // Each physical parent lane has its own sequence. Interleave their IDs so
    // factory-owned counters never alias different nested runtime instances.
    auto sub_id = id_.sub(next_subpipeline_id_++ * job_.total + job_.index);
    auto input = plan->input_type();
    auto output = plan->output_type();
    auto input_id = plan->input_id();
    auto output_id = plan->output_id();
    auto boundary = meters_.subpipeline_boundary(meter_labels);
    auto registration = Option<Box<PlanRegistration>>{};
    auto input_tap = Option<Ref<ChannelTap const>>{};
    auto output_tap = Option<Ref<ChannelTap const>>{};
    if (auto observer = exec_ctx_.inspection()) {
      registration = (*observer)->register_plan(plan, plan_registration_,
                                                planned_operator_);
      for (auto i = size_t{0}; i < plan->channels.size(); ++i) {
        auto const& edge = plan->channels[i];
        if (not edge.type.is<table_slice>()
            and not edge.type.is<nova::Events>()) {
          continue;
        }
        if (edge.from == ir::Port::input) {
          input_tap = (*registration)->tap(i);
        }
        if (edge.to == ir::Port::output) {
          output_tap = (*registration)->tap(i);
        }
      }
    }
    auto [from_control_sender, from_control_receiver]
      = channel<FromControl>(16);
    auto [to_control_sender, to_control_receiver] = channel<ToControl>(16);
    auto [runner, push_sub, pull_sub]
      = match(std::tie(input, output),
              [&]<class In, class Out>(tag<In>, tag<Out>)
                -> std::tuple<Task<void>, AnyOpPush, AnyOpPull> {
                // The boundary channels between this operator and the
                // subpipeline exist only as boundary edges of the nested
                // layout. We do not attach their counters, so live metrics omit
                // them, like the root plan's boundary. Taps still cover them.
                auto [push_upstream, pull_upstream, upstream_stats]
                  = exec_ctx_.make_channel<In>(id_.to(sub_id.op(input_id)),
                                               std::move(input_tap));
                auto [push_downstream, pull_downstream, downstream_stats]
                  = exec_ctx_.make_channel<Out>(sub_id.op(output_id).to(id_),
                                                std::move(output_tap));
                auto runner = drive_plan(
                  std::move(plan), std::move(pull_upstream),
                  std::move(push_downstream), std::move(from_control_receiver),
                  std::move(to_control_sender), std::move(sub_id), exec_ctx_,
                  sys_, *sub_dh, registration.map([](auto& owned) {
                    return Ref{*owned};
                  }),
                  std::move(boundary));
                return {
                  std::move(runner),
                  AnyOpPush{std::move(push_upstream)},
                  AnyOpPull{std::move(pull_downstream)},
                };
              });
    auto [to_parent, from_sub] = channel<Checkpoint>(16);
    auto sub_key = key;
    // Insert the resulting subpipeline into our internal state before starting
    // its runner so shutdown paths can already observe and drain it.
    auto [it, inserted] = subpipelines_.try_emplace(
      std::move(key), std::move(push_sub), std::move(from_sub),
      std::move(from_control_sender), std::move(to_control_receiver), input,
      std::move(sub_dh));
    if (not inserted) {
      panic("already have a subpipeline for that key");
    }
    add_from_sub_recv(it);
    add_to_control_recv(it);
    // If we already received a graceful stop signal, forward it to the new
    // subpipeline immediately so that nested sources also learn about the
    // shutdown and don't keep producing new work indefinitely.
    if (stop_requested_ and it->second.from_control_sender) {
      co_await it->second.from_control_sender->send(GracefulStop{});
    }
    // TODO: Where do we put this?
    TENZIR_ASSERT(operator_scope_);
    // The output pull can still drain after the child driver ends. Capture its
    // registration to keep it attached through the last receive on that bridge.
    operator_scope_->spawn([this, key = std::move(sub_key),
                            registration = std::move(registration),
                            runner = std::move(runner),
                            pull_sub = std::move(pull_sub),
                            to_parent = std::move(to_parent),
                            sub_cancel_token]() mutable -> Task<void> {
      // The main loop of the subpipeline (or combiner?).
      using Event = variant<Terminated, Option<AnyOperatorMsg>>;
      // TODO: Fully implement checkpointing with `allow_output`.
      auto allow_output = true;
      auto driver = SelectSet<Event>{};
      co_await driver.activate([&] -> Task<void> {
        auto add_pull = [&] {
          driver.add(co_match(pull_sub,
                              []<class Out>(Box<Pull<OperatorMsg<Out>>>& pull)
                                -> Task<Option<AnyOperatorMsg>> {
                                co_return Option<AnyOperatorMsg>{
                                  co_await pull()};
                              }));
        };
        add_pull();
        driver.add([runner = std::move(runner),
                    sub_cancel_token] mutable -> Task<Terminated> {
          auto token = folly::cancellation_token_merge(
            co_await folly::coro::co_current_cancellation_token,
            sub_cancel_token);
          co_await catch_cancellation(
            folly::coro::co_withCancellation(token, std::move(runner)));
          co_return Terminated{};
        });
        while (auto next = co_await driver.next([&](Event const& event) {
          // Block subpipeline output after receiving its checkpoint.
          return allow_output or not is<Option<AnyOperatorMsg>>(event);
        })) {
          co_await co_match(
            *next,
            [&](Option<AnyOperatorMsg> output) -> Task<void> {
              if (not output) {
                // Subpipeline closed its output channel.
                co_return;
              }
              TENZIR_ASSERT(allow_output);
              co_await co_match(
                std::move(*output),
                [&](chunk_ptr output) -> Task<void> {
                  co_await call_process_sub(make_view(key), std::move(output));
                },
                [&](table_slice output) -> Task<void> {
                  co_await call_process_sub(make_view(key), std::move(output));
                },
                [&](nova::Events output) -> Task<void> {
                  co_await call_process_sub(make_view(key), std::move(output));
                },
                [&](FileHandle) -> Task<void> {
                  // Files only feed readers, so no subpipeline produces them.
                  TENZIR_UNREACHABLE();
                },
                [&](Signal signal) -> Task<void> {
                  co_await co_match(
                    signal,
                    [&](EndOfData) -> Task<void> {
                      // We currently only notify the parent pipeline once the
                      // pipeline terminates.
                      co_return;
                    },
                    [&](Checkpoint checkpoint) -> Task<void> {
                      // Notify our parent that we got the checkpoint.
                      co_await to_parent.send(std::move(checkpoint));
                      // Block all future output until the checkpoint of the
                      // parent operator is done.
                      allow_output = false;
                      co_return;
                    });
                });
              add_pull();
            },
            [&](Terminated) -> Task<void> {
              // We wait with informing the parent until everything is done to
              // ensure that we don't send anything anymore.
              co_return;
            });
        }
        // Now is the time to notify the parent. For now, this happens just by
        // dropping `to_parent` and `to_control_sender`, closing the channels.
      });
    });
    co_return it->second.handle;
  }

  auto add_from_sub_recv(std::unordered_map<data, SubPipeline>::iterator it)
    -> void {
    TENZIR_ASSERT(it != subpipelines_.end());
    // `std::unordered_map` guarantees reference stability on insertions, so
    // `from_sub` remains valid until the entry is erased. Erasure only happens
    // in `finish_if_closed` after this task fires and finds the channel drained.
    driver_.add([key = it->first,
                 &from_sub = it->second.from_sub] mutable -> Task<SubMessage> {
      co_return SubMessage{std::move(key), co_await from_sub.recv()};
    });
  }

  auto add_to_control_recv(std::unordered_map<data, SubPipeline>::iterator it)
    -> void {
    TENZIR_ASSERT(it != subpipelines_.end());
    driver_.add([key = it->first,
                 &to_control_receiver
                 = it->second.to_control_receiver] mutable -> Task<SubMessage> {
      co_return SubMessage{std::move(key), co_await to_control_receiver.recv()};
    });
  }

  auto get_sub(SubKeyView key) -> Option<AnySubHandle&> override {
    // TODO: The `materialize` is bad.
    auto it = subpipelines_.find(materialize(key));
    if (it == subpipelines_.end()) {
      return None{};
    }
    return it->second.handle;
  }

  auto io_executor() -> folly::Executor::KeepAlive<folly::IOExecutor> override {
    if (not io_executor_) {
      auto& op = base_op();
      TENZIR_ASSERT(not op.name().empty());
      io_executor_ = exec_ctx_.make_io_executor(id_, std::string{op.name()});
    }
    return io_executor_;
  }

  auto spawn_task(Task<void> task) -> AsyncHandle<void> override {
    TENZIR_ASSERT(operator_scope_);
    return operator_scope_->spawn(std::move(task));
  }

  auto ensure_await_task() -> void {
    if (await_task_pending_ or base_op().state() == OperatorState::done) {
      return;
    }
    await_task_pending_ = true;
    // `await_task()` belongs to the inner operator lifecycle and must stop with
    // it, even if the outer driver keeps running to finish framing work. We
    // spawn it into `operator_scope_` immediately (while it is guaranteed
    // non-null) rather than inside the driver lambda, because the operator
    // scope is set to null before the driver finishes.
    TENZIR_ASSERT(operator_scope_);
    auto handle = operator_scope_->spawn([this] -> Task<ExplicitAny> {
      // Ordinary completion cancels pending tasks. Propagate cancellation
      // through the coroutine result to the scope without unwinding the stack.
      co_return ExplicitAny{
        co_await folly::coro::co_nothrow(base_op().await_task(*this))};
    });
    driver_.add(
      [handle = std::move(handle)] mutable -> Task<Option<ExplicitAny>> {
        co_return co_await handle.try_join();
      });
  }

  /// Access the OperatorBase interface.
  auto base_op() -> OperatorBase& {
    return match(op_, [](auto& op) -> OperatorBase& {
      return *op;
    });
  }

  /// Pull one message from input upstream lane, converting to AnyOperatorMsg.
  auto pull_upstream(size_t lane) -> Task<InputMsg> {
    auto msg = co_await co_match(
      pull_upstream_[lane], [](auto& pull) -> Task<Option<AnyOperatorMsg>> {
        auto result = co_await (*pull)();
        if (not result) {
          co_return Option<AnyOperatorMsg>{};
        }
        co_return match(std::move(*result), [](auto x) -> AnyOperatorMsg {
          return x;
        });
      });
    co_return InputMsg{lane, std::move(msg)};
  }

  /// Push a signal downstream to every output port.
  ///
  /// `Checkpoint` goes to all lanes, including void ones: orphan sources are
  /// wired through a void lane and must take part in checkpointing. `EndOfData`
  /// is only pushed to data lanes. A void lane never carries end-of-data,
  /// because its receiver has void input and therefore has no input to end;
  /// such a receiver is either a sink lane of a mixed fan-in or a source that
  /// keeps running after the plan input is exhausted.
  auto push_signal(Signal signal) -> Task<void> {
    const auto end_of_data = is<EndOfData>(signal);
    for (auto& port : push_downstream_) {
      for (auto& lane : port.lanes) {
        co_await co_match(
          lane, [&]<class T>(Box<Push<OperatorMsg<T>>>& push) -> Task<void> {
            if constexpr (std::same_as<T, void>) {
              if (end_of_data) {
                co_return;
              }
            }
            co_await push(Signal{signal});
          });
      }
    }
  }

  /// Get the operator's type name for logging.
  auto op_name() const -> const char* {
    return match(op_, [](const auto& op) {
      return typeid(*op).name();
    });
  }

  auto call_process_task(Any result) -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<Out, void>) {
          co_await op->process_task(std::move(result), ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_await op->process_task(std::move(result), push, ctx_ref);
        }
      });
  }

  auto call_finalize() -> Task<FinalizeBehavior> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_return co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op)
        -> Task<FinalizeBehavior> {
        if constexpr (std::same_as<Out, void>) {
          co_return co_await op->finalize(ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_return co_await op->finalize(push, ctx_ref);
        }
      });
  }

  auto call_prepare_snapshot() -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<Out, void>) {
          co_await op->prepare_snapshot(ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_await op->prepare_snapshot(push, ctx_ref);
        }
      });
  }

  auto call_process_sub(SubKeyView key, table_slice slice) -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<Out, void>) {
          co_await op->process_sub(key, std::move(slice), ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_await op->process_sub(key, std::move(slice), push, ctx_ref);
        }
      });
  }

  auto call_process_sub(SubKeyView key, chunk_ptr chunk) -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<Out, void>) {
          co_await op->process_sub(key, std::move(chunk), ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_await op->process_sub(key, std::move(chunk), push, ctx_ref);
        }
      });
  }

  auto call_process_sub(SubKeyView key, nova::Events events) -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<Out, void>) {
          co_await op->process_sub(key, std::move(events), ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_await op->process_sub(key, std::move(events), push, ctx_ref);
        }
      });
  }

  auto call_finish_sub(SubKeyView key) -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<Out, void>) {
          co_await op->finish_sub(key, ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_await op->finish_sub(key, push, ctx_ref);
        }
      });
  }

  auto call_finish_sub(SubKeyView key, failure error) -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<Out, void>) {
          co_await op->finish_sub(key, error, ctx_ref);
        } else {
          auto push
            = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
          co_await op->finish_sub(key, error, push, ctx_ref);
        }
      });
  }

  template <class DataInput>
  auto call_process(DataInput input) -> Task<void> {
    auto& ctx_ref = static_cast<OpCtx&>(*this);
    co_await co_match(
      op_,
      [&]<class In, class Out, bool MultipleOutputPorts>(
        Box<Operator<In, Out, MultipleOutputPorts>>& op) -> Task<void> {
        if constexpr (std::same_as<In, DataInput>) {
          if constexpr (std::same_as<Out, void>) {
            co_await op->process(std::move(input), ctx_ref);
          } else if constexpr (MultipleOutputPorts) {
            auto pushes = std::vector<OpPushWrapper<Out>>{};
            auto refs = std::vector<Push<Out>*>{};
            pushes.reserve(push_downstream_.size());
            refs.reserve(push_downstream_.size());
            for (auto& port : push_downstream_) {
              refs.push_back(&pushes.emplace_back(port, base_ctx{dh(), reg()}));
            }
            auto push = PushPorts<Out>{refs};
            co_await op->process(std::move(input), push, ctx_ref);
          } else {
            auto push
              = OpPushWrapper<Out>{push_downstream_[0], base_ctx{dh(), reg()}};
            co_await op->process(std::move(input), push, ctx_ref);
          }
        } else {
          TENZIR_UNREACHABLE();
        }
      });
  }

  auto run() -> Task<void> {
    auto& cancellation_token
      = co_await folly::coro::co_current_cancellation_token;
    try {
      {
        // TODO: What if we don't restore? No data? Flag?
        auto data = co_await this->load_checkpoint();
        if (data) {
          auto f = caf::binary_deserializer{
            caf::const_byte_span{data->data(), data->size()}};
          auto ok = f.begin_object(caf::invalid_type_id, "");
          TENZIR_ASSERT(ok);
          auto serde = Serde{f};
          base_op().snapshot(serde);
          ok = f.end_object();
          TENZIR_ASSERT(ok);
        }
      }
      co_await prepare_key_evaluators();
      co_await base_op().start(job_, *this);
      // An error emitted during startup leaves the operator uninitialized. Do
      // not rely on every diagnostic handler cancelling the ambient token.
      if (dh_->failure().is_error()) {
        co_await handle_done(true);
        co_return;
      }
      co_await folly::coro::co_safe_point;
      ensure_await_task();
      for (auto lane = size_t{0}; lane < pull_upstream_.size(); ++lane) {
        driver_.add(pull_upstream(lane));
      }
      driver_.add(from_control_.recv());
      co_await main_loop();
    } catch (folly::OperationCancelled const&) {
      // Sanity check: We should only propagate this if we actually got cancelled.
      auto cancelled = cancellation_token.isCancellationRequested();
      LOGV("shutting down operator after cancellation: {}", cancelled);
      TENZIR_ASSERT(cancelled);
      throw;
    } catch (std::exception& e) {
      LOGE("shutting down operator after uncaught exception: {}", e.what());
      throw;
    } catch (...) {
      LOGE("shutting down operator after uncaught exception");
      throw;
    }
    LOGW("CANCELING queue");
  }

  /// Instantiates the routing keys of this operator's keyed multi-lane
  /// `nova::Events` output ports.
  ///
  /// Unlike the legacy evaluator, this one must be prepared once up front
  /// instead of per push. Preparation goes through the operator context, so a
  /// key resolves its secrets exactly like the same expression does in the
  /// keyed operator downstream. A failure has emitted a diagnostic and fails
  /// the pipeline; the port then stays keyless for the teardown.
  auto prepare_key_evaluators() -> Task<void> {
    for (auto& port : push_downstream_) {
      if (not port.key or port.lanes.size() < 2) {
        continue;
      }
      if (not is<Box<Push<OperatorMsg<nova::Events>>>>(port.lanes.front())) {
        continue;
      }
      auto evaluator = co_await nova::Evaluator::make(*port.key, *this);
      if (not evaluator) {
        continue;
      }
      port.key_evaluator.emplace(std::in_place, std::move(*evaluator));
    }
  }

  auto main_loop() -> Task<void> {
    // Cooperative preemption for saturated operators. If input stays ready,
    // one continuation can monopolize a pool thread, delay cancellation, and
    // hide CPU from per-task profiling. Forcing a reschedule once a
    // continuation has run for a quantum bounds all three. This is a
    // best-effort bound: it preempts the saturated case exactly, but a
    // non-saturated operator may incur at most one spurious reschedule per
    // quantum (negligible, and free while it is blocked).
    constexpr auto preemption_quantum = std::chrono::milliseconds{100};
    auto quantum_start = std::chrono::steady_clock::now();
    while (true) {
      co_await folly::coro::co_safe_point;
      ticks_ += 1;
      LOGI("tick {} in {} ({})", ticks_, id_, op_name());
      auto accept_upstream = not active_checkpoint_;
      switch (base_op().state()) {
        case OperatorState::normal:
          break;
        case OperatorState::blocked:
          if (phase_ == Phase::running
              or phase_ == Phase::stopping_gracefully) {
            accept_upstream = false;
          }
          break;
        case OperatorState::done:
          if (phase_ == Phase::running) {
            co_await handle_done(false);
          }
          break;
      }
      auto before_next = std::chrono::steady_clock::now();
      auto message = co_await driver_.next([&](Event const& event) {
        return match(
          event,
          [&](InputMsg const&) {
            return accept_upstream;
          },
          [&](Option<FromControl> const&) {
            return true;
          },
          [&](Option<ExplicitAny> const&) {
            return not active_checkpoint_;
          },
          [&](SubMessage const&) {
            return true;
          });
      });
      if (not message) {
        break;
      }
      // A blocking `next()` already ended the continuation; reset the budget so
      // idle time is not charged to the resumed work. A synchronous `next()`
      // leaves it running.
      if (auto after_next = std::chrono::steady_clock::now();
          after_next - before_next >= preemption_quantum) {
        quantum_start = after_next;
      }
      co_await co_match(std::move(*message), [&](auto message) {
        return process(std::move(message));
      });
      // Yield once a continuation has run for a full quantum.
      auto now = std::chrono::steady_clock::now();
      if (now - quantum_start >= preemption_quantum) {
        co_await folly::coro::co_reschedule_on_current_executor;
        quantum_start = std::chrono::steady_clock::now();
      }
    }
  }

  auto process(Option<ExplicitAny> message) -> Task<void> {
    // The task provided by the inner implementation completed.
    await_task_pending_ = false;
    LOGV("got future result in {}", op_name());
    if (phase_ == Phase::stopping_forced or phase_ == Phase::stopped) {
      co_return;
    }
    // If we are not done, then the operator scope is not cancelled, which means
    // that this should always have a value.
    TENZIR_ASSERT(message);
    co_await call_process_task(std::move(message->value));
    if (base_op().state() == OperatorState::done) {
      // This is here because we need to check for completion when
      // `FinalizeBehavior::continue_` was returned. This is not really clean
      // and should be revisited eventually.
      co_await handle_done(false);
    } else {
      // This only happens if we are not in the done state, because whether or
      // not another `await_task` should be scheduled depends on what
      // `finalize()` returns, which is not ideal.
      ensure_await_task();
    }
    LOGV("handled future result in {}", op_name());
  }

  auto process(InputMsg message) -> Task<void> {
    if (not message.msg) {
      LOGV("lane {} drained in {}", message.lane, op_name());
      co_return;
    }
    co_await co_match(
      std::move(*message.msg),
      [&](table_slice input) -> Task<void> {
        LOGV("got input in {}", op_name());
        if (phase_ != Phase::running) {
          co_return;
        }
        co_await call_process(std::move(input));
      },
      [&](chunk_ptr input) -> Task<void> {
        LOGV("got input in {}", op_name());
        if (phase_ != Phase::running) {
          co_return;
        }
        co_await call_process(std::move(input));
      },
      [&](nova::Events input) -> Task<void> {
        LOGV("got input in {}", op_name());
        if (phase_ != Phase::running) {
          co_return;
        }
        co_await call_process(std::move(input));
      },
      [&](FileHandle input) -> Task<void> {
        LOGV("got input in {}", op_name());
        if (phase_ != Phase::running) {
          co_return;
        }
        co_await call_process(std::move(input));
      },
      [&](Signal signal) -> Task<void> {
        co_await co_match(
          signal,
          [&](EndOfData) -> Task<void> {
            LOGV("got end of data on lane {} in {}", message.lane, op_name());
            if (phase_ != Phase::running) {
              co_return;
            }
            TENZIR_ASSERT(not input_is_void_);
            TENZIR_ASSERT(open_pulls_ > 0);
            if (--open_pulls_ == 0) {
              co_await handle_done(false);
            }
          },
          [&](Checkpoint checkpoint) -> Task<void> {
            if (pull_upstream_.size() > 1) {
              // we need to wait for the checkpoint on all other lanes
              TENZIR_TODO();
            }
            co_await begin_checkpoint(checkpoint);
          });
      });
    // We always pull from upstream, even if the operator is done, since we want
    // to continue receiving checkpoints and our shutdown logic depends on it.
    driver_.add(pull_upstream(message.lane));
    if (phase_ == Phase::running and base_op().state() == OperatorState::done) {
      co_await handle_done(false);
    }
  }

  auto begin_checkpoint(Checkpoint checkpoint) -> Task<void> {
    // TODO: This is not fully implement yet. The approach is documented in the
    // docs of the class, but this implementation is not yet complete.
    LOGI("got checkpoint {} in {}", checkpoint.id, op_name());
    co_await to_control_.send(ToControl::checkpoint_begin);
    co_await call_prepare_snapshot();
    {
      auto buffer = caf::byte_buffer{};
      auto f = caf::binary_serializer{buffer};
      auto ok = f.begin_object(caf::invalid_type_id, "");
      TENZIR_ASSERT(ok);
      auto serde = Serde{f};
      base_op().snapshot(serde);
      ok = f.end_object();
      TENZIR_ASSERT(ok);
      co_await this->save_checkpoint(chunk::make(std::move(buffer)));
    }
    // TODO: Also checkpoint `subpipelines_`. What else?
    if (subpipelines_.empty()) {
      LOGI("finishing checkpoint with no subpipelines in {} ", op_name());
      co_await to_control_.send(ToControl::checkpoint_done);
      co_await push_signal(Signal{std::move(checkpoint)});
      co_return;
    }
    LOGI("checkpointing {} subpipelines in {}", subpipelines_.size(),
         op_name());
    for (auto& [_, sub] : subpipelines_) {
      co_await sub.send(checkpoint);
      sub.wants_commit = true;
    }
    TENZIR_TODO();
  }

  auto process(Option<FromControl> message) -> Task<void> {
    if (not message) {
      LOGV("got end of FromControl in {}", op_name());
      co_return;
    }
    co_await co_match(
      std::move(*message),
      [&](PostCommit) -> Task<void> {
        LOGV("got post commit in {}", op_name());
        co_await base_op().post_commit(*this);
      },
      [&](GracefulStop) -> Task<void> {
        if (phase_ == Phase::stopping_forced or phase_ == Phase::stopped
            or stop_requested_) {
          co_return;
        }
        stop_requested_ = true;
        LOGE("got graceful stop in {}", op_name());
        // Tell the operator to stop() producing new work and finish any
        // in-flight work. It should eventually reach finalize() naturally,
        // either by returning OperatorState::done from state() or by exhausting
        // their await_task() loop.
        co_await base_op().stop(*this);

        // Propagate into all subpipelines so that nested sources (e.g.,
        // `subscribe` inside `every 10s { ... }`) also learn about the
        // graceful shutdown.
        for (auto& [_, sub] : subpipelines_) {
          if (sub.from_control_sender) {
            co_await sub.from_control_sender->send(GracefulStop{});
          }
        }
      },
      [&](HardStop) -> Task<void> {
        if (phase_ == Phase::stopping_forced or phase_ == Phase::stopped) {
          co_return;
        }
        LOGE("got hard stop in {}", op_name());
        co_await handle_done(true);
      });
    driver_.add(from_control_.recv());
  }

  auto process(SubMessage message) -> Task<void> {
    auto it = subpipelines_.find(message.key);
    TENZIR_ASSERT(it != subpipelines_.end());
    auto& sub = it->second;
    // Erases the sub and notifies the operator once both channels have drained.
    // Uses explicit flags rather than is_drained() to avoid a race where both
    // tasks fire and sit in the driver queue simultaneously: the first would
    // see both channels drained and erase the entry, leaving the second with a
    // dangling key.
    auto finish_if_closed = [&] -> Task<void> {
      auto closed = sub.from_sub_done and sub.to_control_done;
      if (not closed) {
        co_return;
      }
      auto sub_failure = sub.sub_dh->failure();
      auto const cancelled = sub.cancelled;
      subpipelines_.erase(it);
      if (phase_ != Phase::stopping_forced) {
        if (sub_failure.is_error()) {
          co_await call_finish_sub(make_view(message.key), sub_failure.error());
        } else if (cancelled) {
          // A cancelled subpipeline may drain both channels just like a clean
          // EOF. Never report it as a successful completion.
          co_await call_finish_sub(make_view(message.key), failure::promise());
        } else {
          co_await call_finish_sub(make_view(message.key));
        }
      }
      co_await check_done();
    };
    co_await co_match(
      std::move(message.event),
      [&](Option<Checkpoint> checkpoint) -> Task<void> {
        if (not checkpoint) {
          sub.from_sub_done = true;
          co_await finish_if_closed();
          co_return;
        }
        TENZIR_UNUSED(checkpoint);
        TENZIR_TODO();
        add_from_sub_recv(it);
        co_return;
      },
      [&](Option<ToControl> to_control) -> Task<void> {
        if (not to_control) {
          sub.to_control_done = true;
          co_await finish_if_closed();
          co_return;
        }
        switch (*to_control) {
          case ToControl::no_more_input:
            // TODO: What exactly do we need to do here?
            sub.closed_data = true;
            break;
          case ToControl::ready_for_shutdown:
            // We immediately shut down the subpipeline once the request
            // arrives. The subpipeline will not be part of future checkpoints.
            // There is a small delay that needs to be accounted for by the
            // checkpointing logic until the shutdown fully propagates and we
            // remove the subpipeline from our bookkeeping. Note that both
            // handles are only safe to drop here because `SubHandle` may
            // only be used inside the main-loop functions, which this drop is
            // also part of. Thus, there is no concurrent use.
            // TODO: Once we implement the rest of the checkpointing logic, we
            // probably need to defer the closing of these channels until the
            // post-commit occurs, as the pipeline needs to be kept alive then.
            sub.closed_data = true;
            sub.push = None{};
            sub.from_control_sender = None{};
            break;
          case ToControl::checkpoint_begin:
          case ToControl::checkpoint_done:
            TENZIR_TODO();
        }
        add_to_control_recv(it);
      });
  }

  auto handle_done(bool force) -> Task<void> {
    if (phase_ == Phase::stopping_forced or phase_ == Phase::stopped) {
      co_return;
    }
    LOGV("running done in {}", op_name());
    auto first_time = phase_ == Phase::running;
    if (not force and not first_time) {
      if (operator_draining_ and base_op().state() == OperatorState::done) {
        operator_draining_ = false;
      } else {
        co_await check_done();
        co_return;
      }
    }
    phase_ = force ? Phase::stopping_forced : Phase::stopping_gracefully;
    if (force) {
      // Cancel operator-scoped tasks immediately so that background IO
      // coroutines stop producing work before the subpipelines drain.
      // check_done() will also cancel, but only once subpipelines_.empty(),
      // which may be too late to prevent further output.
      TENZIR_ASSERT(operator_scope_);
      operator_scope_->cancel();
      // An operator that returned `FinalizeBehavior::continue_` can no longer
      // reach `done` because we just cancelled its remaining work, so
      // `check_done()` must not wait for it.
      operator_draining_ = false;
      for (auto& [_, sub] : subpipelines_) {
        sub.closed_data = true;
        sub.push = None{};
        if (sub.from_control_sender) {
          co_await sub.from_control_sender->send(HardStop{});
          sub.from_control_sender = None{};
        }
      }
      co_await check_done();
      co_return;
    }
    if (first_time) {
      // Notify control only if we are stopping before normal end-of-stream.
      if (not input_is_void_ and open_pulls_ > 0) {
        co_await to_control_.send(ToControl::no_more_input);
      }
    }
    // Then finalize the operator, which can still produce output.
    auto b = co_await call_finalize();
    if (b == FinalizeBehavior::continue_) {
      // The operator is still draining and will transition to `stopped` via
      // further `await_task()` calls. Re-arm so those calls keep flowing.
      operator_draining_ = true;
      ensure_await_task();
      co_return;
    }
    // Tell all subpipelines to shut down. Note that the previous step could
    // have still pushed data into them. The main loop continues running to
    // drain remaining subpipeline output. `check_done()` completes the shutdown
    // once all are gone.
    for (auto& [key, sub] : subpipelines_) {
      // It might be that push is closed if the pipeline is already shutting down.
      if (sub.push and not sub.closed_data and not sub.input.is<void>()) {
        sub.closed_data = true;
        co_await co_match(*sub.push,
                          [&]<class In>(Box<Push<OperatorMsg<In>>>& push) {
                            return push(EndOfData{});
                          });
      }
    }
    co_await check_done();
  }

  auto check_done() -> Task<void> {
    if (phase_ == Phase::running or phase_ == Phase::stopped) {
      co_return;
    }
    if (phase_ != Phase::stopping_forced and not subpipelines_.empty()) {
      // We need to wait for all subpipelines to finish.
      co_return;
    }
    if (operator_draining_ and base_op().state() != OperatorState::done) {
      // The operator returned FinalizeBehavior::continue_ and has not
      // transitioned to done yet.
      co_return;
    }
    // If we reach this point, then we are about to fully shut down. The only
    // remaining tasks in the operator scope are from `await_task()` and
    // `ctx.spawn_task(…)`. If the operator still needs to keep them running, it
    // should not have requested the execution to continue. So we assume we can
    // just cancel them.
    TENZIR_ASSERT(operator_scope_);
    operator_scope_->cancel();
    if (phase_ == Phase::stopping_gracefully and not output_is_void_) {
      LOGW("sending end of data from {}", id_);
      co_await push_signal(EndOfData{});
    }
    LOGW("sending ready to shutdown from {}", id_);
    co_await to_control_.send(ToControl::ready_for_shutdown);
    phase_ = Phase::stopped;
  }

  JobId job_;
  std::vector<AnyOpPull> pull_upstream_;
  std::vector<OutputPort> push_downstream_;
  Receiver<FromControl> from_control_;
  Sender<ToControl> to_control_;
  OpId id_;
  ExecCtx& exec_ctx_;
  Option<Ref<PlanRegistration>> plan_registration_;
  size_t planned_operator_;
  OperatorMeters meters_;
  secret_censor censor_;
  Arc<DiagHandler> dh_;
  caf::actor_system& sys_;
  /// Declared after `dh_` and `censor_` so that it is destroyed before them:
  /// operators may hold `OpCtx::dh()` in objects that still emit diagnostics
  /// while the operator is destroyed, such as client library callbacks.
  AnyOperator op_;
  bool input_is_void_;
  bool output_is_void_;
  folly::Executor::KeepAlive<folly::IOExecutor> io_executor_;

  size_t next_subpipeline_id_ = 0;

  // TODO: Better map type (but check for UB from channel being moved).
  std::unordered_map<data, SubPipeline> subpipelines_;

  /// Scope used for tasks spawned by the inner operator implementation.
  ///
  /// This scope can be smaller than the `driver_` scope because the outer
  /// framing is even kept alive after the operator itself finished in order to
  /// propagate checkpoints.
  AsyncScope* operator_scope_ = nullptr;

  /// True when finalize() returned continue_ — the operator is still draining
  /// and will transition to done via state(). check_done() must not cancel
  /// operator_scope_ while this is set and the operator has not returned done.
  bool operator_draining_ = false;

  /// Anything the main loop reacts to.
  using Event = variant<
    // Input from one of our (gathered) upstream lanes.
    InputMsg,
    // Control message.
    Option<FromControl>,
    // Result of `await_task()` or `None` if cancelled.
    Option<ExplicitAny>,
    // Anything coming from a subpipeline.
    SubMessage>;

  /// The primary stream of events that the main loop reacts to.
  SelectSet<Event> driver_;
  /// Whether we want to exclusively listen for messages from subpipelines.
  bool active_checkpoint_{false};
  /// True if there is an `await_task()` not yet processed by the mainloop.
  bool await_task_pending_{false};
  /// Number of inputs that have not yet reported EndOfData
  size_t open_pulls_;
  /// Tracks the shutdown sequencing of the operator.
  Phase phase_{Phase::running};
  /// Whether we have received a `GracefulStop` signal. We remember this so we
  /// can forward it to subpipelines spawned after the signal arrived.
  bool stop_requested_{false};
  // TODO: Expose this as an atomic for metrics?
  size_t ticks_{0};
};

namespace {

auto run_operator(AnyOperator op, JobId job, std::vector<AnyOpPull> pulls,
                  std::vector<OutputPort> ports,
                  Receiver<FromControl> from_control,
                  Sender<ToControl> to_control, OpId id, ExecCtx& exec_ctx,
                  caf::actor_system& sys, DiagHandler& dh,
                  Option<Ref<PlanRegistration>> plan_registration,
                  size_t planned_operator, OperatorMeters::Config meters)
  -> Task<void> {
  co_await folly::coro::co_safe_point;
  auto runner = Runner{
    std::move(op),
    job,
    std::move(pulls),
    std::move(ports),
    std::move(from_control),
    std::move(to_control),
    std::move(id),
    exec_ctx,
    sys,
    dh,
    std::move(plan_registration),
    planned_operator,
    std::move(meters),
  };
  auto result
    = co_await catch_cancellation(std::move(runner).run_to_completion());
  if (not result) {
    co_return;
  }
  co_return;
}

} // namespace

class PlanRunner {
public:
  PlanRunner(Arc<ir::Plan const> plan, AnyOpPull pull_upstream,
             AnyOpPush push_downstream, Receiver<FromControl> from_control,
             Sender<ToControl> to_control, PipeId id, ExecCtx& exec_ctx,
             caf::actor_system& sys, DiagHandler& dh,
             Option<Ref<PlanRegistration>> registration, MeterBoundary boundary)
    : plan_{std::move(plan)},
      registration_{std::move(registration)},
      boundary_{std::move(boundary)},
      pull_upstream_{std::move(pull_upstream)},
      push_downstream_{std::move(push_downstream)},
      from_control_{std::move(from_control)},
      to_control_{std::move(to_control)},
      id_{std::move(id)},
      exec_ctx_{exec_ctx},
      sys_{sys},
      dh_{dh} {
    // TODO: Validate types, just to make sure.
  }

  auto run_to_completion() && -> Task<void> {
    auto guard = detail::scope_guard{[&] noexcept {
      LOGI("returning from plan runner {}", id_);
    }};
    LOGV("creating plan runner scope");
    co_await driver_.activate([&] -> Task<void> {
      LOGW("beginning chain setup of {}", id_);
      spawn_operators();
      LOGW("entering main loop of {}", id_);
      co_await run_until_shutdown();
      LOGW("leaving driver scope of {}", id_);
    });
  }

private:
  /// Grow `out_ports[inst]` to include logical port `port`, recording the
  /// routing key when the port is keyed (shuffle).
  static auto ensure_port(std::vector<OutputPort>& ports, size_t port,
                          Option<ast::expression> key) -> void {
    while (ports.size() <= port) {
      ports.emplace_back();
    }
    if (key) {
      ports[port].key = std::move(key);
    }
  }

  auto op_id(size_t planned) const -> OpId {
    TENZIR_ASSERT(planned < plan_->operators.size());
    return id_.op(plan_->operators[planned].id);
  }

  /// Create one physical channel for an edge, following the kind that the
  /// planner assigned: fused edges use fused channels, tiny edges use profiled
  /// tiny event channels so that their per-exchange stats collate, and all
  /// others use plain channels.
  auto make_channel(size_t edge) -> std::pair<AnyOpPush, AnyOpPull> {
    auto const& c = plan_->channels[edge];
    // Distinct output ports can feed the same downstream operator. Keep their
    // counters separate while sharing counters across physical lanes of an edge.
    auto cid = (c.from == ir::Port::input) ? ChannelId::first(op_id(c.to))
               : (c.to == ir::Port::output)
                 ? ChannelId::last(op_id(c.from), c.from_port)
                 : op_id(c.from).to(op_id(c.to), c.from_port);
    return match(
      c.type, [&]<class T>(tag<T>) -> std::pair<AnyOpPush, AnyOpPull> {
        auto tap = Option<Ref<ChannelTap const>>{};
        if constexpr (std::same_as<T, table_slice>
                      or std::same_as<T, nova::Events>) {
          if (registration_) {
            tap = (*registration_)->tap(edge);
          }
        }
        auto pp = [&] {
          switch (c.kind) {
            case ir::ChannelKind::fused:
              return exec_ctx_.make_fused_channel<T>(cid, tap);
            case ir::ChannelKind::tiny:
              if constexpr (std::same_as<T, table_slice>
                            or std::same_as<T, nova::Events>) {
                return exec_ctx_.make_tiny_channel<T>(cid, tap);
              } else {
                panic("only event channels can be tiny");
              }
            case ir::ChannelKind::regular:
              return exec_ctx_.make_channel<T>(cid, tap);
          }
          TENZIR_UNREACHABLE();
        }();
        if (registration_ and pp.stats) {
          (*registration_)->attach_channel_stats(edge, std::move(*pp.stats));
        }
        return {AnyOpPush{std::move(pp.push)}, AnyOpPull{std::move(pp.pull)}};
      });
  }

  /// Wire an internal channel (both ends are real operators), expanding it
  /// into the per-instance physical channels. The downstream runner gathers
  /// the lanes routed to it; the upstream port scatters/shuffles/forwards.
  auto wire_internal(size_t edge,
                     const std::vector<std::vector<size_t>>& instances_of,
                     std::vector<std::vector<AnyOpPull>>& inputs,
                     std::vector<std::vector<OutputPort>>& out_ports) -> void {
    auto const& c = plan_->channels[edge];
    const auto& from = instances_of[c.from];
    const auto& to = instances_of[c.to];
    const auto n = from.size();
    const auto m = to.size();
    TENZIR_ASSERT(n > 0 and m > 0);
    const auto& down = plan_->operators[c.to];
    const auto keyed = down.keyed();
    auto connect = [&](size_t i, size_t j) {
      auto [push, pull] = make_channel(edge);
      ensure_port(out_ports[from[i]], c.from_port,
                  keyed ? down.partition_keys : None{});
      out_ports[from[i]][c.from_port].lanes.push_back(std::move(push));
      inputs[to[j]].push_back(std::move(pull));
    };
    // At matched parallelism, lanes pair up directly — but only when the
    // downstream accepts any row on any instance. A keyed downstream needs the
    // full exchange so that `OpPushWrapper` can hash-partition rows to the
    // instance owning the key; a direct 1:1 channel would bypass the key and
    // spread one logical group across all instances.
    if (n == m and not keyed) {
      for (auto i = size_t{0}; i < n; ++i) {
        connect(i, i);
      }
    } else {
      for (auto i = size_t{0}; i < n; ++i) {
        for (auto j = size_t{0}; j < m; ++j) {
          connect(i, j);
        }
      }
    }
  }

  auto spawn_operators() -> void {
    // Expand each planned operator into `parallelism` runtime instances. All
    // instances of one planned operator share that operator's `OpId`.
    auto instances_of
      = std::vector<std::vector<size_t>>(plan_->operators.size());
    for (auto p = size_t{0}; p < plan_->operators.size(); ++p) {
      auto& planned = plan_->operators[p];
      TENZIR_ASSERT(planned.parallelism >= 1);
      for (auto k = size_t{0}; k < planned.parallelism; ++k) {
        instances_of[p].push_back(operators_.size());
        instance_of_.push_back(p);
        job_ids_.push_back(JobId{k, planned.parallelism});
        operators_.push_back(planned.op->spawn(planned.input, exec_ctx_.reg()));
      }
    }
    // Per-instance gathered input pulls and per-instance output ports (indexed
    // by logical output port).
    auto inputs = std::vector<std::vector<AnyOpPull>>(operators_.size());
    auto out_ports = std::vector<std::vector<OutputPort>>(operators_.size());
    TENZIR_ASSERT(not operators_.empty());
    for (auto edge = size_t{0}; edge < plan_->channels.size(); ++edge) {
      auto const& c = plan_->channels[edge];
      if (c.from == ir::Port::input) {
        TENZIR_ASSERT(c.to != ir::Port::output);
        const auto& to = instances_of[c.to];
        TENZIR_ASSERT(to.size() == 1);
        inputs[to[0]].push_back(std::move(pull_upstream_));
      } else if (c.to == ir::Port::output) {
        const auto& from = instances_of[c.from];
        TENZIR_ASSERT(from.size() == 1);
        ensure_port(out_ports[from[0]], c.from_port, {});
        out_ports[from[0]][c.from_port].lanes.push_back(
          std::move(push_downstream_));
      } else {
        wire_internal(edge, instances_of, inputs, out_ports);
      }
    }
    // finalize port internal state and validate
    for (auto index = size_t{0}; index < operators_.size(); ++index) {
      TENZIR_ASSERT(not inputs[index].empty());
      TENZIR_ASSERT(not out_ports[index].empty());
      for (auto& port : out_ports[index]) {
        TENZIR_ASSERT(not port.lanes.empty());
        port.rows_assigned.assign(port.lanes.size(), uint64_t{0});
      }
    }
    auto meters = bind_operator_meters(instances_of);
    for (auto index = size_t{0}; index < operators_.size(); ++index) {
      start_operator_task(index, op_id(instance_of_[index]), job_ids_[index],
                          std::move(inputs[index]), std::move(out_ports[index]),
                          meters.empty() ? OperatorMeters::Config{}
                                         : meters[instance_of_[index]]);
    }
    for (auto index = size_t{0}; index < operators_.size(); ++index) {
      add_control_read(index);
    }
  }

  /// The metering configuration of each planned operator, or nothing if
  /// measurements are not collected.
  auto
  bind_operator_meters(const std::vector<std::vector<size_t>>& instances_of)
    -> std::vector<OperatorMeters::Config> {
    auto registry = exec_ctx_.meters();
    if (not registry) {
      return {};
    }
    auto result = std::vector<OperatorMeters::Config>{};
    result.reserve(plan_->operators.size());
    for (auto const& instances : instances_of) {
      // All instances of a planned operator are clones of each other, and
      // count under the same name.
      TENZIR_ASSERT(not instances.empty());
      match(operators_[instances.front()], [&](auto& op) {
        result.push_back(OperatorMeters::Config{
          .registry = *registry,
          .connector = std::string{op->name()},
          .labels = boundary_.labels,
        });
      });
    }
    return result;
  }

  /// Start the runner task for the operator instance at `index`.
  auto start_operator_task(size_t index, OpId op_id, JobId job_id,
                           std::vector<AnyOpPull> input_pulls,
                           std::vector<OutputPort> ports,
                           OperatorMeters::Config meters) -> void {
    auto name = match(operators_[index], [](auto& op) -> std::string {
      return std::string{op->name()};
    });
    TENZIR_ASSERT(not name.empty());
    auto [from_control_sender, from_control_receiver]
      = channel<FromControl>(16);
    auto [to_control_sender, to_control_receiver] = channel<ToControl>(16);
    op_controls_.push_back(OpControl{
      Option<Sender<FromControl>>{std::move(from_control_sender)},
      std::move(to_control_receiver),
    });
    auto [executor, stats] = exec_ctx_.make_executor(op_id, name);
    if (registration_ and stats) {
      (*registration_)
        ->attach_operator_stats(instance_of_[index], std::move(*stats));
    }
    auto task
      = run_operator(std::move(operators_[index]), job_id,
                     std::move(input_pulls), std::move(ports),
                     std::move(from_control_receiver),
                     std::move(to_control_sender), op_id, exec_ctx_, sys_, dh_,
                     registration_, instance_of_[index], std::move(meters));
    driver_.add([task = std::move(task), index,
                 executor = std::move(
                   executor)] mutable -> Task<std::pair<size_t, Terminated>> {
      co_await folly::coro::co_withExecutor(std::move(executor),
                                            std::move(task));
      co_return {index, Terminated{}};
    });
  }

  auto add_control_read(size_t index) -> void {
    driver_.add([this, index] -> Task<std::pair<size_t, Option<ToControl>>> {
      TENZIR_ASSERT(index < op_controls_.size());
      co_return {index, co_await op_controls_[index].receiver.recv()};
    });
  }

  auto run_until_shutdown() -> Task<void> {
    auto ready_for_shutdown = size_t{0};
    auto got_ready_for_shutdown = std::vector<bool>(operators_.size(), false);
    driver_.add(from_control_.recv());
    while (auto next = co_await driver_.next()) {
      co_await co_match(
        std::move(*next),
        [&](Option<FromControl> from_control) -> Task<void> {
          if (not from_control) {
            co_return;
          }
          co_await co_match(
            std::move(*from_control),
            [&](PostCommit) -> Task<void> {
              for (auto& ctrl : op_controls_) {
                if (ctrl.sender) {
                  co_await ctrl.sender->send(PostCommit{});
                }
              }
            },
            [&](GracefulStop) -> Task<void> {
              for (auto& ctrl : op_controls_) {
                if (ctrl.sender) {
                  co_await ctrl.sender->send(GracefulStop{});
                }
              }
            },
            [&](HardStop) -> Task<void> {
              for (auto& ctrl : op_controls_) {
                if (ctrl.sender) {
                  co_await ctrl.sender->send(HardStop{});
                }
              }
            });
          driver_.add(from_control_.recv());
        },
        [&](std::pair<size_t, variant<Terminated, Option<ToControl>>> next)
          -> Task<void> {
          auto [index, kind] = std::move(next);
          co_await co_match(
            std::move(kind),
            [&](Terminated) -> Task<void> {
              // TODO: What if we didn't send shutdown signal?
              LOGW("got shutdown from {}", op_id(instance_of_[index]));
              co_return;
            },
            [&](Option<ToControl> to_control) -> Task<void> {
              if (not to_control) {
                co_return;
              }
              LOGW("got control message from operator {}: {}",
                   op_id(instance_of_[index]), *to_control);
              switch (*to_control) {
                case ToControl::ready_for_shutdown: {
                  TENZIR_ASSERT(index < got_ready_for_shutdown.size());
                  TENZIR_ASSERT(not got_ready_for_shutdown[index]);
                  got_ready_for_shutdown[index] = true;
                  TENZIR_ASSERT(ready_for_shutdown < operators_.size());
                  // Once an operator declared shutdown readiness, it must not
                  // receive further control messages. Closing the sender lets
                  // its pending control receive drain to `None`.
                  op_controls_[index].sender = None{};
                  ready_for_shutdown += 1;
                  if (ready_for_shutdown == operators_.size()) {
                    // Once we are here, we got a request to shutdown from all
                    // operators. However, since we might be running in a
                    // subpipeline that is not ready to shutdown yet, we first
                    // have to ask control whether we are allowed to.
                    LOGW("got ready to shutdown from all in chain");
                    co_await to_control_.send(ToControl::ready_for_shutdown);
                  }
                  break;
                }
                case ToControl::no_more_input: {
                  const auto p = instance_of_[index];
                  // Operators that emit `no_more_input` (head/slice/taste) run
                  // single-instance, so we stop the upstream branch
                  // immediately — no per-instance aggregation needed.
                  TENZIR_ASSERT(p >= plan_->operators.size()
                                or plan_->operators[p].parallelism == 1);
                  const auto upstream = plan_->upstream_branch(p);
                  for (auto f = size_t{0}; f < operators_.size(); ++f) {
                    if (instance_of_[f] < upstream.operators.size()
                        and upstream.operators[instance_of_[f]]
                        and op_controls_[f].sender) {
                      co_await op_controls_[f].sender->send(HardStop{});
                    }
                  }
                  // Only forward the signal to the parent when this operator
                  // consumes the plan's entire input.
                  if (upstream.input) {
                    co_await to_control_.send(ToControl::no_more_input);
                  }
                  break;
                }
                case ToControl::checkpoint_begin:
                case ToControl::checkpoint_done:
                  LOGI("chain got {} from operator {}", to_control,
                       op_id(instance_of_[index]));
                  break;
              }
              add_control_read(index);
            });
        });
    }
    LOGW("left main loop of {}", id_);
    // An operator that absorbs the cancellation of a failing pipeline ends
    // without declaring shutdown readiness. Propagate the cancellation instead
    // of checking an invariant that only holds for an orderly shutdown.
    if (ready_for_shutdown != operators_.size()) {
      co_await folly::coro::co_safe_point;
    }
    TENZIR_ASSERT(ready_for_shutdown == operators_.size());
  }

  Arc<ir::Plan const> plan_;
  Option<Ref<PlanRegistration>> registration_;
  /// What the plan's input and output mean for metering.
  MeterBoundary boundary_;
  std::vector<AnyOperator> operators_;
  std::vector<JobId> job_ids_;

  /// Maps a flat instance index in `operators_` to its planned operator index
  /// in `plan_->operators` (and thus its shared `OpId`).
  std::vector<size_t> instance_of_;
  AnyOpPull pull_upstream_;
  AnyOpPush push_downstream_;
  Receiver<FromControl> from_control_;
  Sender<ToControl> to_control_;
  PipeId id_;
  ExecCtx& exec_ctx_;
  caf::actor_system& sys_;
  DiagHandler& dh_;

  struct OpControl {
    Option<Sender<FromControl>> sender;
    Receiver<ToControl> receiver;
  };
  std::vector<OpControl> op_controls_;

  JoinSet<variant<
    // Message from our controller.
    Option<FromControl>,
    // Message from one of the operators.
    std::pair<
      // Index of the operator where the message came from.
      size_t,
      // Message content.
      variant<
        // Signal that the operator task finished.
        Terminated,
        // Control message from one of the operators.
        Option<ToControl>>>>>
    driver_;
};

template <class Input, class Output>
auto drive_plan(Arc<ir::Plan const> plan,
                Box<Pull<OperatorMsg<Input>>> pull_upstream,
                Box<Push<OperatorMsg<Output>>> push_downstream,
                Receiver<FromControl> from_control,
                Sender<ToControl> to_control, PipeId id, ExecCtx& exec_ctx,
                caf::actor_system& sys, DiagHandler& dh,
                Option<Ref<PlanRegistration>> registration,
                MeterBoundary boundary) -> Task<void> {
  TENZIR_ASSERT(plan->input_type().is<Input>());
  TENZIR_ASSERT(plan->output_type().is<Output>());
  TENZIR_ASSERT(not registration or &(*registration)->plan() == &*plan);
  co_await folly::coro::co_safe_point;
  auto owned = Option<Box<PlanRegistration>>{};
  if (not registration) {
    if (auto observer = exec_ctx.inspection()) {
      owned = (*observer)->register_plan(plan);
      registration = Ref{**owned};
    }
  }
  co_await PlanRunner{
    std::move(plan),
    AnyOpPull{std::move(pull_upstream)},
    AnyOpPush{std::move(push_downstream)},
    std::move(from_control),
    std::move(to_control),
    std::move(id),
    exec_ctx,
    sys,
    dh,
    std::move(registration),
    std::move(boundary),
  }
    .run_to_completion();
}

template auto
drive_plan(Arc<ir::Plan const> plan,
           Box<Pull<OperatorMsg<table_slice>>> pull_upstream,
           Box<Push<OperatorMsg<table_slice>>> push_downstream,
           Receiver<FromControl> from_control, Sender<ToControl> to_control,
           PipeId id, ExecCtx& exec_ctx, caf::actor_system& sys,
           DiagHandler& dh, Option<Ref<PlanRegistration>> registration,
           MeterBoundary boundary) -> Task<void>;

namespace {

auto new_pipe_id() -> PipeId {
  static auto next = Atomic<size_t>{0};
  auto id = next.fetch_add(1, std::memory_order::relaxed);
  return PipeId{fmt::to_string(id)};
}

} // namespace

struct GracefulStopRequested {};

auto execute_plan(ir::Plan plan, ExecCtx& exec_ctx, caf::actor_system& sys,
                  DiagHandler& dh, Notify* graceful_stop)
  -> Task<PlanCompletion> {
  auto completion = PlanCompletion::completed;
  auto id = new_pipe_id();
  if (auto observer = exec_ctx.inspection()) {
    (*observer)->start(id);
  }
  auto [push_input, pull_input, input_stats]
    = exec_ctx.make_channel<void>(ChannelId::first(id.op(plan.input_id())));
  auto [push_output, pull_output, output_stats]
    = exec_ctx.make_channel<void>(ChannelId::last(id.op(plan.output_id())));
  auto result = co_await async_try([&]() -> Task<void> {
    auto [from_control_sender_raw, from_control_receiver]
      = channel<FromControl>(16);
    auto from_control_sender
      = Option<Sender<FromControl>>{std::move(from_control_sender_raw)};
    auto [to_control_sender, to_control_receiver] = channel<ToControl>(16);
    auto driver
      = JoinSet<variant<Terminated, GracefulStopRequested, Option<ToControl>,
                        Option<OperatorMsg<void>>>>{};
    LOGV("creating pipeline queue scope");
    co_await driver.activate([&] -> Task<void> {
      driver.add([&] -> Task<Terminated> {
        co_await drive_plan(Arc<ir::Plan const>{std::move(plan)},
                            std::move(pull_input), std::move(push_output),
                            std::move(from_control_receiver),
                            std::move(to_control_sender), id, exec_ctx, sys,
                            dh);
        co_return Terminated{};
      });
      driver.add(pull_output());
      driver.add(to_control_receiver.recv());
      if (graceful_stop) {
        driver.add([graceful_stop] -> Task<GracefulStopRequested> {
          co_await graceful_stop->wait();
          co_return GracefulStopRequested{};
        });
      }
#if 0
      // TODO: We just have this right now to simulate checkpointing.
      queue.scope().spawn([&] -> Task<std::monostate> {
        while (true) {
          auto checkpoint = Checkpoint{uuid::random()};
          LOGI("injecting checkpoint {} into pipeline", checkpoint.id);
          co_await push_input(std::move(checkpoint));
          co_await folly::coro::sleep(std::chrono::seconds{1});
        }
      });
#endif
      auto terminated = false;
      while (auto next = co_await driver.next()) {
        co_await co_match(
          std::move(*next),
          [&](Terminated) -> Task<void> {
            LOGI("execute_plan got info that chain terminated");
            terminated = true;
            from_control_sender = None{};
            // If the pipeline terminated without graceful stop,
            // the Notify would block the driver forever, never completing.
            if (graceful_stop) {
              graceful_stop->notify_one();
            }
            co_return;
          },
          [&](GracefulStopRequested) -> Task<void> {
            if (terminated) {
              // This is not a real stop request: the Terminated handler
              // notifies `graceful_stop` solely to unblock the watcher task
              // so that the JoinSet can complete.
              co_return;
            }
            LOGI("execute_plan got graceful stop request");
            completion = PlanCompletion::stopped;
            if (from_control_sender) {
              co_await from_control_sender->send(GracefulStop{});
            }
          },
          [&](Option<ToControl> to_control) -> Task<void> {
            if (not to_control) {
              co_return;
            }
            switch (*to_control) {
              case ToControl::no_more_input:
                // We don't feed it any input either way.
                break;
              case ToControl::ready_for_shutdown:
                LOGE("got ready to shutdown in outermost subpipeline");
                {
                  // FIXME: We should not leave this dangling.
                  auto _input = std::move(push_input);
                  from_control_sender = None{};
                }
                break;
              case ToControl::checkpoint_begin:
              case ToControl::checkpoint_done:
                TENZIR_TODO();
            }
            driver.add(to_control_receiver.recv());
          },
          [&](Option<OperatorMsg<void>> msg) -> Task<void> {
            if (not msg) {
              co_return;
            }
            co_match(*msg, [&](Signal signal) {
              co_match(
                signal,
                [&](EndOfData) {
                  LOGI("end of data is leaving pipeline");
                },
                [&](Checkpoint checkpoint) {
                  TENZIR_UNUSED(checkpoint);
                  LOGI("checkpoint {} is leaving pipeline", checkpoint.id);
                });
            });
            driver.add(pull_output());
            co_return;
          });
      }
    });
  }());
  if (result.is_ok()) {
    co_return completion;
  }
  auto exception = std::move(result).unwrap_err();
  if (exception.is_compatible_with<panic_exception>()) {
    dh.emit(to_diagnostic(*exception.get_exception<panic_exception>()));
    co_return completion;
  }
  diagnostic::error("uncaught exception in pipeline: {}", exception.what())
    .emit(dh);
  co_return completion;
}

template <class T>
auto execute_plan_with_io(ir::Plan plan, ExecCtx& exec_ctx,
                          caf::actor_system& sys, DiagHandler& dh,
                          PipelineFeeder<T> feed_input,
                          PipelineDrainer<T> drain_output) -> Task<void> {
  auto num_ops = std::max(plan.size(), size_t{1});
  auto id = new_pipe_id();
  auto [push_input, pull_input, input_stats]
    = exec_ctx.make_channel<T>(ChannelId::first(id.op(0)));
  auto [push_output, pull_output, output_stats]
    = exec_ctx.make_channel<T>(ChannelId::last(id.op(num_ops - 1)));
  // A bounded transform has no outside controller, so we keep only the
  // receiver. The matching sender dies with the temporary tuple at the end of
  // this statement, which closes the channel; the chain's
  // `from_control_.recv()` then resolves with `None` instead of pinning the
  // chain's `JoinSet` open forever.
  auto from_ctl_recv = std::get<1>(channel<FromControl>(16));
  auto [to_ctl_send, to_ctl_recv] = channel<ToControl>(16);
  // Feeder cancellation. The chain's receiver may be dropped before the feeder
  // pushes all input (for example, a `head N` operator inside the transform
  // emits `no_more_input` after seeing N events). Because dropping a receiver
  // does not close the channel (see `Receiver` in `channel.hpp`), the feeder
  // would otherwise block on `push_input` once the buffer fills. We forward
  // that signal here to cancel the feeder.
  auto feed_cancel = folly::CancellationSource{};
  co_await async_scope([&](AsyncScope& scope) -> Task<void> {
    // Chain runner.
    scope.spawn(folly::coro::co_invoke(
      [plan = std::move(plan), pull_input = std::move(pull_input),
       push_output = std::move(push_output),
       from_ctl_recv = std::move(from_ctl_recv),
       to_ctl_send = std::move(to_ctl_send), id, &exec_ctx, &sys,
       &dh]() mutable -> Task<void> {
        co_await drive_plan(Arc<ir::Plan const>{std::move(plan)},
                            std::move(pull_input), std::move(push_output),
                            std::move(from_ctl_recv), std::move(to_ctl_send),
                            id, exec_ctx, sys, dh);
      }));
    // Feeder. Drops `push_input` on exit, closing the input channel. Honors
    // `feed_cancel` so we exit promptly if the chain stops reading upstream.
    scope.spawn(folly::coro::co_invoke(
      [&feed_input, push_input = std::move(push_input),
       token = feed_cancel.getToken()]() mutable -> Task<void> {
        co_await folly::coro::co_withCancellation(
          token, folly::coro::co_invoke([&]() mutable -> Task<void> {
            co_await feed_input(*push_input);
          }));
      }));
    // Drain control messages and react to `no_more_input` by cancelling the
    // feeder. Other control signals (e.g., shutdown readiness, checkpoint
    // bookkeeping) are not actionable for a bounded one-shot transform.
    scope.spawn(folly::coro::co_invoke([to_ctl_recv = std::move(to_ctl_recv),
                                        &feed_cancel]() mutable -> Task<void> {
      while (auto msg = co_await to_ctl_recv.recv()) {
        if (*msg == ToControl::no_more_input) {
          feed_cancel.requestCancellation();
        }
      }
    }));
    co_await drain_output(*pull_output);
    scope.cancel();
  });
}

template auto
execute_plan_with_io(ir::Plan plan, ExecCtx& exec_ctx, caf::actor_system& sys,
                     DiagHandler& dh, PipelineFeeder<table_slice> feed_input,
                     PipelineDrainer<table_slice> drain_output) -> Task<void>;

template auto
execute_plan_with_io(ir::Plan plan, ExecCtx& exec_ctx, caf::actor_system& sys,
                     DiagHandler& dh, PipelineFeeder<nova::Events> feed_input,
                     PipelineDrainer<nova::Events> drain_output) -> Task<void>;

} // namespace tenzir
