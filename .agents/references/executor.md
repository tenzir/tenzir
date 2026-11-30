# Executor

Implementing operators for pipeline execution.

## API Reference

The executor API is defined in `<tenzir/async.hpp>`. Key classes:

- `Operator<Input, Output>` - Base class for all operators
- `OperatorBase` - Provides `state()`, `snapshot()`, `await_task()`
- `OperatorOutputBase<Output>` - Provides `process_task()`, `finalize()`
- `OperatorInputOutputBase<Input, Output>` - Provides `process()`

See the docstrings in `async.hpp` for detailed invariants and usage patterns.

## Type Combinations

Events are `nova::Events`. An implementation that is not ported yet uses
`table_slice` instead; see [nova.md](../../nova.md).

| Input        | Output      | Use Case                            |
| ------------ | ----------- | ----------------------------------- |
| `void`       | events      | Source (event producer)             |
| events       | events      | Transformation                      |
| events       | `void`      | Sink (event consumer)               |
| `chunk_ptr`  | events      | Reader (parser)                     |
| `FileHandle` | events      | Reader of a seekable file           |
| events       | `chunk_ptr` | Writer (printer)                    |
| `void`       | `chunk_ptr` | Byte source                         |
| `chunk_ptr`  | `void`      | Byte sink                           |
| `chunk_ptr`  | `chunk_ptr` | Byte transformation, such as codecs |

## Guidelines

### Snapshot

When overriding `snapshot(Serde&)`, only process **mutable** state that cannot
be derived from arguments. Immutable state is restored from operator arguments
on restart.

Serialize all flags that drive the operator state machine. Omitting a flag can
restore it to a zero value and stall the pipeline.

Do not serialize dynamically large buffers. Flush them in `prepare_snapshot()`
before `snapshot()` runs. If `prepare_snapshot()` flushes all buffered state,
`snapshot()` can be a no-op.

`steady_clock::time_point` values are not portable across restarts. If incorrect
offsets after restart are acceptable, leave them out of `snapshot()` and document
why.

### State

Only override `state()` if the operator can terminate early (e.g., `head` stops
after N rows). Operators that process until end-of-stream do not need to
override `state()`.

### Graceful shutdown contract

Treat `stop()` and `finalize()` as different phases:

- `stop()` means: stop producing new external work, but keep draining work and
  input that was already accepted.
- `finalize()` means: the input stream is exhausted.

For operators with `Input != void`, graceful shutdown must not be treated as
end-of-input. The executor should call `stop()` when shutdown begins, keep
processing already accepted input, and call `finalize()` only after upstream has
signaled end-of-data.

For sources (`Input == void`), there is no upstream end-of-data signal, so a
`stop()` should probably lead to operator terminating.

### Forced shutdown

When a downstream operator such as `head` finishes early, or the pipeline is
cancelled, the executor cancels all tasks of the upstream operators and later
destroys them. It calls neither `stop()` nor `finalize()`. Settle work that
must not be lost in RAII members, such as handing unconsumed broker messages
back.

A source learns about an early downstream stop only through this control path,
which can arrive after it pushed more output. Treat pushed output as delivered;
downstream may drop it.

### Avoid Destructors

Avoid defining destructors for operators. Work that needs to be done during a
regular shutdown should be performed in `finalize()`. Work that needs to always
be, including in the case of cancellation should be handled via RAII members. If
you need to define a destructor because no RAII type is easily available, make
sure to `= delete` the copy operations and `= default` the move operations of the
operator class.

### Variant Dispatch in Coroutines

Use `co_match` instead of `match` — see `variant-access.md`.

### Message-queue coordination

Helper tasks must not mutate operator members. This in particular applies to
tasks spawned with `ctx.spawn_task()`, as well as `await_task()`, as those tasks
run concurrently with the other functions. When more than a single task needs to
be awaited on, use a bounded queue to read from in `await_task()` which is
written to by the other tasks. The messages then arrive in `process_task()`,
which is then allowed to update operator state. Similarly, communication from
`process_task()` and the other operator functions such as `process()` to
asynchronous tasks should be done via channels.

References: `accept_tcp.cpp`, `from_tcp.cpp`, `serve_tcp.cpp`, `to_tcp.cpp`.

```cpp
// Define one message per event kind the operator cares about.
struct Accepted { folly::coro::Transport client; };
struct ConnectionClosed { uint64_t conn_id; Option<std::string> error; };
using Message = variant<Accepted, ConnectionClosed>;
using MessageQueue = folly::coro::BoundedQueue<Message>;
```

- `await_task()` dequeues the next message.
- `process_task()` dispatches it with `co_match` and updates members.
- The queue provides backpressure for free.
- Use `tenzir::Mutex<T>` only for small shared helper state that must be
  touched from multiple tasks.

Use `SeriesPusher` from `tenzir/async/pusher.hpp` when an operator uses
`series_builder::yield_ready()` together with `await_task()` /
`process_task()` to drive timeout-based flushes.

For timeout-driven flushes, let `await_task()` sleep until the earliest deadline
and let `process_task()` flush expired buffers. Do not poll time while processing
each input item. Guard `duration::max()` sentinels before time arithmetic.

### Metering

A pipeline is metered where data enters and leaves it. An operator makes a
`Meter` per kind of traffic with `ctx.make_meter(kind)` in `start`, keeps it as
a member, and calls `meter.add(value)` where it measures. Every meter counts under the name of the
operator that made it, so several readers or writers on one path each count
what they handle. The types are in `<tenzir/pipeline_meters.hpp>`.

| `MeterKind`           | Meaning                                                 |
| --------------------- | ------------------------------------------------------- |
| `transport_bytes_in`  | Payload a source accepted, before decompressing it      |
| `transport_bytes_out` | Bytes a sink handed on, after printing and compressing  |
| `ingress_bytes`       | Bytes that external events were parsed from             |
| `ingress_events`      | Events that came from outside the deployment            |
| `egress_bytes`        | Bytes that events were printed as to leave              |
| `egress_events`       | Events that left the deployment                         |
| `internal_bytes_in`   | Bytes of events from within the deployment              |
| `internal_events_in`  | Events from within the deployment, such as `subscribe`  |
| `internal_bytes_out`  | Bytes of events that stay within the deployment         |
| `internal_events_out` | Events that stay within, such as `publish`, `discard`   |

| Operator                              | Meters                                             |
| ------------------------------------- | -------------------------------------------------- |
| Reader, such as `read_json`           | `ingress_bytes` on input, `ingress_events` on push |
| Writer, such as `write_json`          | `egress_events` and `egress_bytes` on push         |
| Transport, such as `from_s3`, `to_s3` | `transport_bytes_in` or `transport_bytes_out`      |
| Direct source or sink, `from_kafka`   | ingress or egress bytes and events, and the        |
|                                       | transport bytes                                    |
| Internal source or sink, `publish`    | the `internal_*` kinds                             |

- A transport is an operator that moves bytes and leaves parsing or printing
  to a subpipeline or to the operators next to it. It never meters ingress or
  egress.
- A direct source or sink parses or prints itself. It makes both an
  `ingress_bytes` and a `transport_bytes_in` meter, or an `egress_bytes` and a
  `transport_bytes_out` meter. Transport is the payload as it went over the
  wire, such as before decompression, and equals the ingress or egress bytes
  where the operator knows no other size. Internal traffic has no transport.
- Count only data. Transport leaves out control, auth, and planning traffic,
  acks, and rejected or failed requests and responses. Ingress leaves out
  data that failed to parse or that a restore skips. Count after the push or
  once the destination accepted the data; a sink's bytes are the messages it
  sends, with the framing the destination expects. A source that can receive
  the same data again counts the bytes of a batch after its push too, so that
  the second delivery counts them once. Such data comes from a broker that
  delivers unacknowledged messages again, as for `from_kafka` or
  `from_amqp`, from a client that sends an unacknowledged batch again, as for
  `accept_wef`, or from a restore that reads from a checkpoint again, as for
  `from_amazon_kinesis`. A reader counts its input as it arrives, because
  nothing sends that input again.
- Readers and writers wrap the push they are given in `IngressPush` or
  `EgressPush` from `<tenzir/metered_push.hpp>`, so that every place that
  pushes reports:

  ```cpp
  auto start(OpCtx& ctx) -> Task<void> override {
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    co_return;
  }

  auto process(chunk_ptr input, Push<nova::Events>& downstream, OpCtx& ctx)
    -> Task<void> override {
    ingress_bytes_.add(input->size());
    auto push = IngressPush{downstream, ingress_events_};
    // ... parse and `co_await push(...)` as before.
  }
  ```

  Wrap in every method that pushes, including `process_task`, `finalize`,
  and `prepare_snapshot`.

- A reader of a `FileHandle` counts the bytes it reads by wrapping the file in
  `CountingFile` from `<tenzir/counting_file.hpp>`.
- Use the real payload size where the operator has one. Where a client
  library hides it, use `nova::estimate_bytes()` from
  `<tenzir/nova/estimate.hpp>`. Do not use the `approx_*` functions, which
  measure memory and depend on how the data is stored.
- Make meters in `start`, or where `start` sets up a helper that measures,
  never per measurement. Do not snapshot them. A `Meter` is cheap to copy and
  thread-safe, so a library callback, a detached task, or a file read on
  another thread captures a copy and adds to it directly.
- Labels further identify a measurement. Pass a label of the operator, such
  as a topic, to `make_meter`, where it replaces a label with the same key.
  Pass labels that apply to a whole subpipeline, such as the peer of
  a connection, to `spawn_sub` or `plan_and_spawn_sub`. Label only by values
  with few distinct values per pipeline; label sets beyond a fixed number per
  connector count unlabelled.

### Legacy counters

Operators that existed before metering also report throughput through
`ctx.make_counter(label, direction, visibility, type)`, which feeds the legacy
node. The platform never sees these counters: it reports only what operators
meter. Keep these counters where they exist, and keep them consistent with
what the operator meters:

- Use `MetricsDirection::read` for source-side data and
  `MetricsDirection::write` for sink-side data.
- Report both bytes and events where both are meaningful. An operator that
  registers only a byte counter while it produces or consumes rows makes
  node-level event throughput read zero.
- Count events when they are pushed downstream or accepted for output, and
  bytes when they are read or written.

### Per-chunk parser flushes

If a `chunk_ptr -> table_slice` parser scans an input chunk incrementally,
accumulate a `series_builder::YieldReadyResult` for the whole chunk, merge
`yield_ready_as_table_slice(...)` into it as records become ready, and push
once after the loop.

This keeps parsing state changes local to `process()` and matches the existing
parser patterns in `read_cef`, `read_leef`, `read_xsv`, and `read_kv`.

### Blocking calls

File I/O, subprocess calls, and synchronous SDK calls must not run directly on
an executor thread. Wrap them in `co_await spawn_blocking(...)` from
`tenzir/async/blocking_executor.hpp`.

```cpp
auto bytes = co_await spawn_blocking([path = path_] {
  return blocking_file_read(path);
});
```

`spawn_blocking` expects a synchronous callable. Passing a coroutine that returns
`Task<T>` only constructs the coroutine handle on the blocking pool.

Awaiting `spawn_blocking` does not react to cancellation: the awaiting task
resumes only once the callable returns. A long blocking call therefore delays
shutdown. Give blocking calls on shutdown paths a timeout.

### Library callbacks

Libraries that invoke callbacks on their own threads may do so after the
operator unsubscribed or closed a handle. Keep callback state alive until the
library signals that the last callback returned, not until the operator is
destroyed. Reference: `from_nats.cpp`.

### Structured concurrency with `async_scope`

Use `async_scope()` for fan-out within a task. If a task spawns child tasks and
must wait for them before returning, wrap that code in `async_scope()`.

```cpp
co_await async_scope([&](AsyncScope& scope) -> Task<void> {
  while (has_more_work()) {
    scope.spawn(handle_one());
  }
});
```

References: `accept_tcp.cpp`, `serve_tcp.cpp`.

### Semaphores for capacity limits

Use `tenzir::Semaphore` for resource permits. Do not use atomics or
ad-hoc counters for permit accounting. Keep using message queues for state
coordination.

Acquire the permit before starting the operation that creates or reserves the
resource. Release permits via RAII in the task that currently owns them. If
ownership is handed back to the operator via a message, release it from the
matching operator lifecycle path.

```cpp
auto permits_ = Semaphore{limit};

auto guard = co_await permits_.acquire();
co_await start_work();
// Prefer RAII to drop the guard, or alternatively:
guard.release();
```

### Cancellation

Do not customize cancellation unless necessary. The framework will by default
cancel all tasks when the pipeline is stopped. Add custom cancellation only
when the operator needs a separate shutdown path to behave correctly. For
example, a HTTP operator that must stop accepting connections should stop the
`accept` loop with a custom `folly::CancellationSource`.

When you pass a custom token to `co_withCancellation`, merge it with the
ambient token from `co_current_cancellation_token`. Otherwise, the custom token
replaces outer pipeline or executor cancellation for that await.

```cpp
ctx.spawn_task([this]() -> Task<void> {
  auto token = folly::cancellation_token_merge(
    co_await folly::coro::co_current_cancellation_token,
    cancel_.getToken());
  co_await folly::coro::co_withCancellation(token, accept_loop());
});
```

Pass a bare custom token only when you intentionally want to shield the await
from outer cancellation. If local shutdown and outer cancellation need
different behavior, keep both tokens available so you can tell which one fired
and propagate only the outer cancellation.

Do not add a second `stop_` flag—cancellation tokens already express this.

Usually, you do not need to check for cancellation explicitly, as many async
operations implicitly do so.

Use `Notify` for one-shot wakeups. Do not use `folly::coro::Baton` directly in
operators, because it is not cancellation-aware.

Do not attempt to catch cancellation, neither as an exception nor with
`co_awaitTry`, unless truly necessary. Let cancellation propagate to the
outermost task.

For operators with multiple shutdown phases, prefer a `Lifecycle` enum over
several booleans. If `stop()` and `finalize()` share teardown work, put it in one
helper.

### Retry loops

Use `folly::coro::retryWithExponentialBackoff` for retriable async operations
such as reconnects. Do not hand-roll sleep / backoff loops.

```cpp
co_await folly::coro::retryWithExponentialBackoff(
  std::numeric_limits<uint32_t>::max(),
  std::chrono::milliseconds{100},
  std::chrono::seconds{5},
  0.0,
  []() -> Task<void> {
    co_await try_once();
  });
```

References: `from_tcp.cpp`, `to_tcp.cpp`.

## Patterns

### Streaming (head, filter)

Operators that emit output immediately use `process()`:

```cpp
auto process(table_slice input, Push<table_slice>& push, OpCtx& ctx)
  -> Task<void> override {
  co_await push(transform(input));
}
```

The executor does not deliver zero-row slices to `process()`.

### Buffering (tail, sort)

Operators that need all input before producing output buffer in `process()`
and emit in `finalize()`:

```cpp
auto process(table_slice input, Push<table_slice>& push, OpCtx& ctx)
  -> Task<void> override {
  TENZIR_UNUSED(push, ctx);
  buffer_.push_back(std::move(input));
  co_return;
}

auto finalize(Push<table_slice>& push, OpCtx& ctx)
  -> Task<FinalizeBehavior> override {
  for (auto& slice : buffer_) {
    co_await push(std::move(slice));
  }
  co_return FinalizeBehavior::done;
}
```

### Sources (from, version)

Source operators use `await_task()` + `process_task()` instead of `process()`.
The `await_task()` method awaits an external task (network I/O, timer, etc.)
and returns its result via `Any`. This is heavily implementation-specific:

```cpp
auto await_task() const -> Task<Any> override {
  // Await external work: network read, timer, file I/O, etc.
  auto data = co_await fetch_from_network();
  co_return data;
}

auto process_task(Any result, Push<table_slice>& push, OpCtx& ctx)
  -> Task<void> override {
  auto data = std::move(result).as<MyData>();
  co_await push(to_table_slice(data));
  count_ += 1;
}

auto state() -> OperatorState override {
  return count_ >= total_ ? OperatorState::done : OperatorState::unspecified;
}
```

## Cross-Executor I/O (folly EventBase)

Socket operations via folly's `AsyncSocket` / `Transport` must run on the
owning `EventBase` thread. Prefer `ctx.io_executor()` inside operators over
reaching for `folly::getGlobalIOExecutor()` directly.

### KeepAlive pattern

`ctx.io_executor()` returns a
`folly::Executor::KeepAlive<folly::IOExecutor>` for the whole I/O pool.
Scheduling work on it runs that work on some pool thread, which is not
necessarily the event base of an object created earlier. Pass the pool handle to
helpers that take it, such as `HttpPool` and `CurlSession`.

An object bound to an event base, such as a socket, transport, or pipe writer,
must only be used and destroyed on that event base. Pick the event base once
with `getEventBase()`, store a `folly::Executor::KeepAlive<folly::EventBase>`
to it as a member, and schedule every operation on it. Do not keep only a raw
`EventBase*`.

```cpp
auto* evb = ctx.io_executor()->getEventBase();
evb_ = folly::getKeepAliveToken(*evb);
writer_ = folly::AsyncPipeWriter::newWriter(
  evb, folly::NetworkSocket::fromFd(fd));
co_await folly::coro::co_withExecutor(evb_, do_io());
```

Use `co_withExecutor` to schedule each call there:

```cpp
auto n = co_await co_withExecutor(evb_, transport_->read(buf, timeout));
```

Event bases are shared by all pipelines. Keep only socket operations and small
bookkeeping on them: parse, compress, and loop on the operator's executor, and
move blocking calls to `spawn_blocking(...)`.

Do not use `co_viaIfAsync` — it only controls where the caller resumes, not
where the task executes. Do not use the deprecated `.scheduleOn()` method.

For multi-statement blocks, wrap with `co_invoke`:

```cpp
co_await co_withExecutor(evb_,
  folly::coro::co_invoke([&]() -> folly::coro::Task<folly::Unit> {
    ssl_ptr->sslConn(&cb);
    co_await cb.wait();
    co_return folly::unit;
  }));
```

## Plugin Declaration

Use `OperatorPlugin` and `Describer` to register operators; see
[operators.md](./operators.md#plugin-declaration).

## Args Pattern

Store the entire args struct as a member rather than individual fields:

```cpp
struct MyArgs {
  uint64_t count = 10;
};

class MyOperator final : public Operator<table_slice, table_slice> {
public:
  explicit MyOperator(MyArgs args) : args_{args} {}

private:
  MyArgs args_;  // Store entire struct, not individual members
};
```
