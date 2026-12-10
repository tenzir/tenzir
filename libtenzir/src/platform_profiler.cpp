// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/async/blocking_executor.hpp>
#include <tenzir/async/bounded_queue.hpp>
#include <tenzir/async/scope.hpp>
#include <tenzir/atomic.hpp>
#include <tenzir/controller/api_support.hpp>
#include <tenzir/controller/generated/api.hpp>
#include <tenzir/controller/http_transport.hpp>
#include <tenzir/detail/coding.hpp>
#include <tenzir/detail/diagnostic_source.hpp>
#include <tenzir/detail/scope_guard.hpp>
#include <tenzir/hash/sha.hpp>
#include <tenzir/logger.hpp>
#include <tenzir/os.hpp>
#include <tenzir/platform_profiler.hpp>
#include <tenzir/source.hpp>
#include <tenzir/source_frame.hpp>
#include <tenzir/time.hpp>
#include <tenzir/tunnel/platform.hpp>
#include <tenzir/unicode.hpp>
#include <tenzir/uuid.hpp>
#include <tenzir/variant.hpp>

#include <fmt/chrono.h>
#include <folly/Random.h>
#include <folly/coro/DetachOnCancel.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Timeout.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <deque>
#include <exception>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <tuple>
#include <utility>
#include <vector>

namespace tenzir {
namespace {

constexpr auto max_batch_bytes = std::size_t{256} << 10;
// The platform refuses a batch with more rows than this for any one of its
// tables: pipeline samples, connector meters (those of all pipeline samples
// together), diagnostics, run transitions, deployment samples
// and served requests each count on their own.
constexpr auto max_batch_rows = std::size_t{10'000};
constexpr auto max_diagnostic_bytes = std::size_t{16} << 10;
// How long a batch waits for the platform to take it, as it does while a
// rollout of the platform takes it down. Past it, the batch counts as dropped.
constexpr auto max_batch_age = std::chrono::minutes{2};
// The wait between attempts to deliver a batch: no shorter than the shortest
// interval at which batches are sent, so that retrying never sends faster than
// a healthy deployment can, and then every few seconds while the platform is
// down.
constexpr auto min_retry_delay = std::chrono::seconds{1};
constexpr auto max_retry_delay = std::chrono::seconds{5};
// The longest wait between attempts that the platform may ask for with
// `Retry-After`. A batch that waits longer is too old to send anyway.
constexpr auto max_retry_after = std::chrono::seconds{max_batch_age};
// How long nothing goes out after the platform refused the deployment key,
// doubling with each refusal in a row. A revoked key would otherwise cost
// requests every second, and the platform counts refused keys against the
// address that sends them, which other clients on it share. A key that changes
// in the key file lifts the wait at once.
constexpr auto min_rejected_delay = std::chrono::seconds{10};
constexpr auto max_rejected_delay
  = std::chrono::seconds{std::chrono::minutes{5}};
// How long one attempt waits for the platform to answer. One batch is in
// flight at a time, so a sender that waits for the answer slows down with the
// platform rather than adding to its load. Well past the platform's usual
// latency, which is a few hundred milliseconds even under load; the final
// flush has its own, shorter deadline.
constexpr auto request_timeout = std::chrono::seconds{10};
// Room for the batches of `max_batch_age` at the shortest batch interval of a
// second, so that an outage costs no resolution while they wait. At
// `max_batch_bytes` each, they take at most 32 MiB, though a batch is usually
// a few KiB.
constexpr auto max_pending_batches = uint32_t{128};
constexpr auto max_wire_count = uint64_t{9'007'199'254'740'991};
// Ample for a deployment the platform calls a few times a second, and bounded
// for one that something floods: past it, a request counts as dropped. The
// requests of a whole batch interval wait for its batch, so the bound grows
// with it, by about a hundred requests per second of it.
constexpr auto min_pending_requests = std::size_t{1000};
constexpr auto pending_requests_per_second = std::size_t{100};
// Distinct diagnostics of one run that wait for a batch. Repeats fold into the
// one pending with the same fingerprint, and take no room of their own.
constexpr auto max_pending_diagnostics = std::size_t{256};
constexpr auto max_pending_transitions = std::size_t{8};
// How often the process reports what it uses, whatever the batch interval. The
// platform takes the rate of CPU time between two samples at most a minute
// apart, which a batch interval of a minute would barely meet.
constexpr auto process_sample_interval = std::chrono::seconds{10};
// Process samples that wait for a batch: those of the longest batch interval
// with room to spare. Past it, the oldest goes and counts as dropped.
constexpr auto max_pending_process_samples = std::size_t{16};
// How often runs sample and batches go out until the platform says otherwise,
// and for good when it cannot, as one from before it could does not: once a
// second each.
constexpr auto default_interval = std::chrono::seconds{1};
// The longest interval the platform may ask for. Past a minute, samples would
// arrive after the platform calls their time settled.
constexpr auto max_interval = std::chrono::seconds{60};
// How long the batch loop sleeps at a time, so that it takes up an interval
// the platform changed within about this long, and records the process
// samples between batches.
constexpr auto batch_loop_tick = std::chrono::seconds{1};

// One sequence across all senders in the process, including retries.
auto next_sequence() -> uint64_t {
  static auto sequence = Atomic<uint64_t>{0};
  auto value = sequence.fetch_add(1, std::memory_order_relaxed);
  TENZIR_ASSERT(value <= max_wire_count, "telemetry sequence exhausted");
  return value;
}

auto boot() -> Uuid const& {
  static auto const value
    = Uuid::make(fmt::format("{}", uuid::random())).expect("a UUID");
  return value;
}

template <class Count>
auto count(uint64_t value) -> Count {
  return Count::make(static_cast<int64_t>(std::min(value, max_wire_count)))
    .expect("bounded telemetry count");
}

/// `nominal` scaled by a random factor around one, within `low` and `high`.
/// The jitter keeps deployments from retrying in lockstep when the platform
/// comes back.
auto jittered(std::chrono::milliseconds nominal, std::chrono::milliseconds low,
              std::chrono::milliseconds high) -> std::chrono::milliseconds {
  auto rng = folly::ThreadLocalPRNG{};
  auto factor = std::exp(std::normal_distribution<double>{0.0, 0.1}(rng));
  auto scaled = std::chrono::milliseconds{
    static_cast<std::chrono::milliseconds::rep>(nominal.count() * factor)};
  return std::clamp(scaled, low, high);
}

/// The same, within the retry delays.
auto jittered(std::chrono::milliseconds nominal) -> std::chrono::milliseconds {
  return jittered(nominal, min_retry_delay, max_retry_delay);
}

/// Seconds on the wire, which never go backwards.
auto seconds_of(duration value) -> double {
  return std::chrono::duration<double>{std::max(value, duration{})}.count();
}

auto truncate_rendered(std::string& text, size_t budget) -> void {
  if (text.size() <= budget) {
    return;
  }
  constexpr auto ellipsis = std::string_view{"…"};
  auto clipped = std::string{};
  if (budget >= ellipsis.size()) {
    auto prefix = std::string_view{text}.substr(0, budget - ellipsis.size());
    prefix.remove_suffix(unicode::count_trailing_partial_utf8(prefix));
    clipped.assign(prefix).append(ellipsis);
  }
  text.swap(clipped);
}

auto note_kind(diagnostic_note_kind value) -> std::string {
  switch (value) {
    case diagnostic_note_kind::note:
      return "note";
    case diagnostic_note_kind::usage:
      return "usage";
    case diagnostic_note_kind::hint:
      return "hint";
    case diagnostic_note_kind::docs:
      return "docs";
  }
  TENZIR_UNREACHABLE();
}

// A call-site ID is local to its SourceMap. Walk each ordered chain including
// all annotation labels, even when some locations cannot be recorded.
using DiagnosticFingerprint = sha256::result_type;

auto diagnostic_fingerprint(diagnostic const& value, SourceMap const& sources)
  -> DiagnosticFingerprint {
  auto hash = sha256{};
  hash_append(hash, value.severity, value.message, value.notes,
              value.annotations.size());
  for (auto const& annotation : value.annotations) {
    auto where = annotation.source;
    hash_append(hash, annotation.primary, annotation.text, bool(where));
    while (where) {
      auto source = sources.source(where.source_index);
      hash_append(hash, where.begin, where.end, bool(source));
      if (source) {
        hash.add(source->fingerprint());
      }
      auto const call = sources.call_site(where.callsite_index);
      hash_append(hash, bool(call));
      // Registered parents always precede their children.
      if (not call || call->callsite_index >= where.callsite_index) {
        break;
      }
      where = *call;
    }
  }
  return hash.finish();
}

/// Sends the batches of one reporter, bounded and best effort.
///
/// A batch that does not fit, or that does not arrive, counts as dropped along
/// with the drops it reported, and the next batch reports them all.
class Uplink {
public:
  struct Pending {
    std::string body;
    std::chrono::steady_clock::time_point created;
    uint64_t dropped;
  };

  /// An attempt worth repeating, no sooner than the platform asked.
  struct Retry {
    Option<std::chrono::seconds> after;
  };

  Uplink(PlatformConnection connection, Option<Box<Transport>> transport)
    : connection{std::move(connection)},
      transport{std::move(transport)},
      discover_transport{not this->transport} {
  }

  /// Whether another batch would find no room. Then what is pending waits in
  /// its own bounded queues, where samples that overflow merge and other
  /// entries count as dropped one by one, rather than in a batch that would be
  /// dropped whole as one.
  auto full() const -> bool {
    return queue.size() >= max_pending_batches;
  }

  /// Queues `batch`, which reports `lost` drops taken from `dropped`.
  auto enqueue(Batch const& batch, uint64_t lost) const -> void {
    auto body = std::string{};
    write_json(batch, body);
    if (body.size() > max_batch_bytes
        or not queue.try_enqueue(
          Pending{std::move(body), std::chrono::steady_clock::now(), lost})) {
      dropped.fetch_add(lost + 1, std::memory_order_relaxed);
    }
  }

  /// How often runs sample, as the platform last said.
  auto sample_interval() const -> std::chrono::seconds {
    return std::chrono::seconds{sample_seconds.load(std::memory_order_relaxed)};
  }

  /// How often batches go out, as the platform last said.
  auto batch_interval() const -> std::chrono::seconds {
    return std::chrono::seconds{batch_seconds.load(std::memory_order_relaxed)};
  }

  /// Reads the deployment key, off the executor.
  auto read_key() const -> Task<Option<std::string>> {
    co_return co_await folly::coro::detachOnCancel(
      spawn_blocking([path = connection.key_file] {
        return read_deployment_key(path);
      }));
  }

  /// Whether the platform refused the deployment key recently enough that
  /// nothing goes out yet. A changed key lifts the wait, so that a rotated key
  /// takes effect with the next batch.
  auto rejected() const -> Task<bool> {
    if (not rejected_until) {
      co_return false;
    }
    if (std::chrono::steady_clock::now() >= *rejected_until) {
      // The next attempt probes the key again. Its delay stays, so that
      // another refusal waits longer.
      rejected_until = None{};
      co_return false;
    }
    if (co_await read_key() != rejected_key) {
      TENZIR_VERBOSE("platform telemetry resumes with a changed key");
      accepted();
      // A transport still holds the refused key.
      if (discover_transport) {
        transport.reset();
      }
      co_return false;
    }
    co_return true;
  }

  /// Remembers that the platform refused the key, and waits longer than after
  /// the last refusal before trying again.
  auto reject(uint16_t status) const -> Task<void> {
    rejected_delay = rejected_delay == std::chrono::seconds::zero()
                       ? min_rejected_delay
                       : std::min(rejected_delay * 2, max_rejected_delay);
    auto wait
      = jittered(rejected_delay, min_rejected_delay, max_rejected_delay);
    rejected_until = std::chrono::steady_clock::now() + wait;
    // The key that was refused is the one the transport was opened with, which
    // the key file may no longer hold.
    if (transport_key) {
      rejected_key = transport_key;
    } else {
      rejected_key = co_await read_key();
    }
    TENZIR_WARN("platform telemetry rejected the deployment key with HTTP {}; "
                "pausing for {}",
                status, std::chrono::duration_cast<std::chrono::seconds>(wait));
    // Reopened with the key file's key once the wait ends. Injected transports
    // retain ownership of their own reconnection.
    if (discover_transport) {
      transport.reset();
    }
  }

  /// Forgets refusals once the platform takes a batch.
  auto accepted() const -> void {
    rejected_until = None{};
    rejected_delay = std::chrono::seconds::zero();
    rejected_key = None{};
  }

  /// Asks the platform how often to sample and send, over `sender`, before
  /// the first batch that goes over it. Nothing when it answered, which
  /// includes a platform that does not know the question, and one that answers
  /// it with something unusable: both leave the deployment at a second each,
  /// as before the platform could tell. Otherwise what sending the batch
  /// comes to: a retry when it may answer later, and a refusal when it
  /// refused the key.
  auto ask_settings(Transport& sender, DeploymentIdentity const& identity) const
    -> Task<Option<variant<bool, Retry>>> {
    auto response = co_await sender.request(HttpRequest{
      "GET", fmt::format("{}/telemetry/settings", identity.route()), ""});
    if (response.is_err()) {
      if (discover_transport
          and response.unwrap_err().kind != RequestError::Kind::timeout) {
        transport.reset();
      }
      co_return Retry{};
    }
    auto const& answer = response.unwrap();
    if (answer.status == 429 or answer.status >= 500) {
      co_return Retry{answer.retry_after};
    }
    if (answer.status == 401 or answer.status == 403) {
      co_await reject(answer.status);
      co_return false;
    }
    auto sample = default_interval;
    auto batch = default_interval;
    auto* body = try_as<std::string>(answer.body);
    if (answer.status == 200 and body) {
      auto document = api::Document::parse(*body, "TelemetrySettings");
      auto settings
        = document.is_ok()
            ? parse_telemetry_settings(document.unwrap().root())
            : Result<TelemetrySettings, ParseError>{Err{document.unwrap_err()}};
      if (settings.is_err()) {
        TENZIR_WARN("platform telemetry settings are invalid: {}",
                    settings.unwrap_err().reason);
      } else {
        auto asked_sample
          = std::chrono::seconds{settings.unwrap().sample_interval.value()};
        auto asked_batch
          = std::chrono::seconds{settings.unwrap().batch_interval.value()};
        if (asked_sample < default_interval or asked_batch > max_interval
            or asked_batch % asked_sample != std::chrono::seconds::zero()) {
          TENZIR_WARN("platform telemetry settings are invalid: a sample "
                      "every {} and a batch every {}",
                      asked_sample, asked_batch);
        } else {
          sample = asked_sample;
          batch = asked_batch;
        }
      }
    } else if (answer.status != 404) {
      // A platform from before the settings answers 404, and means a second.
      TENZIR_WARN("platform telemetry settings rejected with HTTP {}",
                  answer.status);
    }
    if (sample != sample_interval() or batch != batch_interval()) {
      TENZIR_VERBOSE("platform telemetry samples every {} and sends every {}",
                     sample, batch);
    }
    sample_seconds.store(sample.count(), std::memory_order_relaxed);
    batch_seconds.store(batch.count(), std::memory_order_relaxed);
    co_return None{};
  }

  /// Sends `pending` once: whether the platform took it (`true`), refused it
  /// for good (`false`), or may take it on another attempt.
  auto transmit(Pending const& pending) const -> Task<variant<bool, Retry>> {
    // Without a request: the batch counts as dropped, as one the platform
    // refused does.
    if (co_await rejected()) {
      co_return false;
    }
    if (not transport) {
      auto discovered = co_await discover_api_url(connection.platform_url,
                                                  {std::chrono::seconds{1},
                                                   std::chrono::seconds{2}});
      if (discovered.is_err()) {
        TENZIR_WARN("platform telemetry discovery failed");
        co_return Retry{};
      }
      auto key = co_await read_key();
      if (not key) {
        TENZIR_WARN("platform telemetry key file is unavailable or invalid");
        co_return false;
      }
      transport_key = key;
      transport
        = Box<Transport>::from_non_null(std::make_unique<BufferedHttpTransport>(
          std::move(discovered).unwrap(), std::move(*key), request_timeout));
      // A new connection, perhaps to another platform: ask it again.
      asked = false;
    }
    auto identity = co_await connection.identity();
    if (identity.is_err()) {
      TENZIR_WARN("platform telemetry could not learn the deployment's "
                  "workspace: {}",
                  std::move(identity).unwrap_err());
      co_return Retry{};
    }
    auto& sender = *transport;
    if (not asked) {
      if (auto outcome = co_await ask_settings(*sender, identity.unwrap())) {
        co_return std::move(*outcome);
      }
      asked = true;
    }
    auto response = co_await sender->request(
      HttpRequest{"POST",
                  fmt::format("{}/telemetry", identity.unwrap().route()),
                  pending.body,
                  {{"content-type", "application/json"}}});
    if (response.is_err()) {
      // Discover the platform again only when it may have moved. A timeout
      // says it is slow, and discovering it again would only add a request.
      if (discover_transport
          and response.unwrap_err().kind != RequestError::Kind::timeout) {
        transport.reset();
      }
      co_return Retry{};
    }
    auto status = response.unwrap().status;
    if (status == 204) {
      accepted();
      co_return true;
    }
    if (status == 429 or status >= 500) {
      co_return Retry{response.unwrap().retry_after};
    }
    if (status == 401 or status == 403) {
      // The batch is not retried, and nothing goes out for a while.
      co_await reject(status);
      co_return false;
    }
    TENZIR_WARN("platform telemetry rejected with HTTP {}", status);
    co_return false;
  }

  /// Retries `pending` until the platform answers for good or the batch is
  /// older than `max_batch_age`. The wait between attempts doubles from
  /// `min_retry_delay` up to `max_retry_delay`, with jitter, and lasts at least
  /// as long as the platform asks for.
  auto deliver(Pending const& pending) const -> Task<bool> {
    auto backoff = std::chrono::milliseconds{min_retry_delay};
    while (std::chrono::steady_clock::now() - pending.created
           <= max_batch_age) {
      auto outcome = co_await transmit(pending);
      if (auto* answer = try_as<bool>(outcome)) {
        co_return *answer;
      }
      auto wait = jittered(backoff);
      if (auto asked = as<Retry>(outcome).after) {
        wait = std::max(
          wait, std::chrono::milliseconds{std::min(*asked, max_retry_after)});
      }
      co_await folly::coro::sleep(wait);
      backoff
        = std::min(backoff * 2, std::chrono::milliseconds{max_retry_delay});
    }
    co_return false;
  }

  auto send() const -> Task<void> {
    while (true) {
      if (not in_flight) {
        in_flight = co_await queue.dequeue();
      }
      if (not co_await deliver(*in_flight)) {
        dropped.fetch_add(in_flight->dropped + 1, std::memory_order_relaxed);
      }
      in_flight = None{};
    }
  }

  /// Delivers what is queued, with `prepare` folding what is pending into
  /// batches as room is made.
  template <class Prepare>
  auto flush(Prepare prepare) const -> Task<void> {
    auto operation = folly::coro::co_invoke([this, &prepare]() -> Task<void> {
      // Make room before folding the final transition or drop report.
      prepare();
      auto deadline
        = std::chrono::steady_clock::now() + std::chrono::seconds{3};
      while (std::chrono::steady_clock::now() < deadline) {
        auto pending = std::exchange(in_flight, None{});
        if (not pending) {
          pending = queue.try_dequeue();
        }
        if (not pending) {
          if (dropped.load(std::memory_order_relaxed) == 0) {
            co_return;
          }
          prepare();
          continue;
        }
        auto sent = false;
        auto account = detail::scope_guard{[&]() noexcept {
          if (not sent) {
            dropped.fetch_add(pending->dropped + 1, std::memory_order_relaxed);
          }
        }};
        sent = co_await deliver(*pending);
        if (not sent) {
          // No busy loop manufacturing drop-report batches while offline.
          co_return;
        }
        prepare();
      }
      if (not queue.empty()) {
        TENZIR_WARN("platform telemetry final flush expired with {} queued "
                    "batches",
                    queue.size());
      }
    });
    try {
      co_await folly::coro::timeout(std::move(operation),
                                    std::chrono::seconds{3});
    } catch (folly::FutureTimeout const&) {
      TENZIR_WARN("platform telemetry final flush timed out");
    }
  }

  PlatformConnection connection;
  mutable BoundedQueue<Pending> queue{max_pending_batches};
  // send and flush run sequentially; cancellation leaves this batch first.
  mutable Option<Pending> in_flight;
  mutable Atomic<uint64_t> dropped{0};
  mutable Option<Box<Transport>> transport;
  // The key `transport` was opened with, unless it was injected.
  mutable Option<std::string> transport_key;
  bool discover_transport;
  // Until when nothing goes out, after the platform refused `rejected_key`,
  // and how long the last refusal made it wait. Only the sender uses them.
  mutable Option<std::chrono::steady_clock::time_point> rejected_until;
  mutable std::chrono::seconds rejected_delay{0};
  mutable Option<std::string> rejected_key;
  // Whether the platform was asked for the settings over `transport`. Only
  // the sender uses it, as it does `transport`.
  mutable bool asked = false;
  // How often runs sample and batches go out, in seconds, as the platform
  // said. Runs and the batch loop read them, the sender writes them.
  mutable Atomic<int64_t> sample_seconds{default_interval.count()};
  mutable Atomic<int64_t> batch_seconds{default_interval.count()};
};

auto add(TelemetryCount const& a, TelemetryCount const& b) -> TelemetryCount {
  return count<TelemetryCount>(static_cast<uint64_t>(a.value())
                               + static_cast<uint64_t>(b.value()));
}

auto add(TelemetrySeconds const& a, TelemetrySeconds const& b)
  -> TelemetrySeconds {
  return TelemetrySeconds::make(a.value() + b.value()).expect("finite seconds");
}

/// The count of one kind of a connector's meters.
auto count_of(ConnectorMeters& meters, MeterKind kind) -> TelemetryCount& {
  switch (kind) {
    case MeterKind::transport_bytes_in:
      return meters.transport_bytes_in;
    case MeterKind::transport_bytes_out:
      return meters.transport_bytes_out;
    case MeterKind::ingress_bytes:
      return meters.ingress_bytes;
    case MeterKind::ingress_events:
      return meters.ingress_events;
    case MeterKind::egress_bytes:
      return meters.egress_bytes;
    case MeterKind::egress_events:
      return meters.egress_events;
    case MeterKind::internal_bytes_in:
      return meters.internal_bytes_in;
    case MeterKind::internal_events_in:
      return meters.internal_events_in;
    case MeterKind::internal_bytes_out:
      return meters.internal_bytes_out;
    case MeterKind::internal_events_out:
      return meters.internal_events_out;
  }
  TENZIR_UNREACHABLE();
}

/// Whether a kind counts events, rather than bytes.
auto counts_events(MeterKind kind) -> bool {
  switch (kind) {
    case MeterKind::ingress_events:
    case MeterKind::egress_events:
    case MeterKind::internal_events_in:
    case MeterKind::internal_events_out:
      return true;
    case MeterKind::transport_bytes_in:
    case MeterKind::transport_bytes_out:
    case MeterKind::ingress_bytes:
    case MeterKind::egress_bytes:
    case MeterKind::internal_bytes_in:
    case MeterKind::internal_bytes_out:
      return false;
  }
  TENZIR_UNREACHABLE();
}

/// Adds `later` into `earlier`, as one sample would have reported both: the
/// counters and the CPU time add up over the combined interval, and the queue
/// is as `later` found it.
auto merge(PipelineSample& earlier, PipelineSample later) -> void {
  // The profiler always sends its meters.
  TENZIR_ASSERT(earlier.meters.is_some() and later.meters.is_some());
  auto& merged = *earlier.meters;
  for (auto& meters : *later.meters) {
    auto found = std::ranges::find_if(merged, [&](auto const& candidate) {
      return candidate.connector == meters.connector
             and candidate.labels == meters.labels;
    });
    if (found == merged.end()) {
      merged.push_back(std::move(meters));
      continue;
    }
    for (auto i = std::size_t{0}; i < meter_kinds; ++i) {
      auto const kind = static_cast<MeterKind>(i);
      auto& into = count_of(*found, kind);
      into = add(into, count_of(meters, kind));
    }
  }
  earlier.window = later.window;
  // Resources come all together or not at all.
  if (not later.cpu_seconds) {
    return;
  }
  if (not earlier.cpu_seconds) {
    earlier.cpu_seconds = std::move(later.cpu_seconds);
    earlier.interval_seconds = std::move(later.interval_seconds);
    earlier.queued_bytes = std::move(later.queued_bytes);
    earlier.activity = std::move(later.activity);
    return;
  }
  earlier.cpu_seconds = add(*earlier.cpu_seconds, *later.cpu_seconds);
  if (earlier.interval_seconds and later.interval_seconds) {
    earlier.interval_seconds
      = add(*earlier.interval_seconds, *later.interval_seconds);
  }
  if (earlier.activity and later.activity) {
    earlier.activity = add(*earlier.activity, *later.activity);
  }
  earlier.queued_bytes = std::move(later.queued_bytes);
}

/// What a batch takes on the wire besides its entries, at most.
auto envelope_bytes() -> std::size_t {
  static auto const value = [] {
    auto widest = count<TelemetryCount>(max_wire_count);
    auto body = std::string{};
    write_json(Batch{boot(), widest, widest, {}, {}, {}, {}, {}}, body);
    return body.size();
  }();
  return value;
}

/// A batch in the making, which takes entries for as long as it stays within
/// the platform's limits: the bytes of its body and the rows of each table.
class Draft {
public:
  auto empty() const -> bool {
    return pipelines_.empty() and diagnostics_.empty() and runs_.empty()
           and deployment_.empty() and requests_.empty();
  }

  /// Takes `sample` if it fits, and leaves it as it is otherwise.
  auto add(PipelineSample& sample) -> bool {
    auto const meters = sample.meters ? sample.meters->size() : 0;
    if (pipelines_.size() >= max_batch_rows or meters_ + meters > max_batch_rows
        or not fits(sample)) {
      return false;
    }
    meters_ += meters;
    pipelines_.push_back(std::move(sample));
    return true;
  }

  auto add(DiagnosticSample& sample) -> bool {
    return add_to(diagnostics_, sample);
  }

  auto add(RunTransition& transition) -> bool {
    return add_to(runs_, transition);
  }

  auto add(ServedRequest& request) -> bool {
    return add_to(requests_, request);
  }

  auto add(DeploymentSample& sample) -> bool {
    return add_to(deployment_, sample);
  }

  /// The batch, as the next in the process's sequence, reporting `lost`.
  auto finish(uint64_t lost) && -> Batch {
    return Batch{boot(),
                 count<TelemetryCount>(next_sequence()),
                 count<TelemetryCount>(lost),
                 std::move(pipelines_),
                 std::move(diagnostics_),
                 std::move(runs_),
                 std::move(deployment_),
                 std::move(requests_)};
  }

private:
  template <class T>
  auto add_to(std::vector<T>& entries, T& entry) -> bool {
    if (entries.size() >= max_batch_rows or not fits(entry)) {
      return false;
    }
    entries.push_back(std::move(entry));
    return true;
  }

  /// Counts `entry` against the size of the body if it fits.
  template <class T>
  auto fits(T const& entry) -> bool {
    scratch_.clear();
    write_json(entry, scratch_);
    // With the separator before it, which the first entry of an array lacks.
    auto size = scratch_.size() + 1;
    if (bytes_ + size > max_batch_bytes) {
      return false;
    }
    bytes_ += size;
    return true;
  }

  std::size_t bytes_ = envelope_bytes();
  std::size_t meters_ = 0;
  std::vector<PipelineSample> pipelines_;
  std::vector<DiagnosticSample> diagnostics_;
  std::vector<RunTransition> runs_;
  std::vector<DeploymentSample> deployment_;
  std::vector<ServedRequest> requests_;
  std::string scratch_;
};

/// Moves entries from the front of `pending` into `draft` while they fit, and
/// tells whether all of them did. One that does not fit even an empty batch
/// never will, and counts as dropped.
template <class Pending, class Front, class Pop>
auto take(Pending& pending, Draft& draft, Atomic<uint64_t>& dropped,
          Front front, Pop pop) -> bool {
  while (not pending.empty()) {
    if (not draft.add(front(pending))) {
      if (not draft.empty()) {
        return false;
      }
      dropped.fetch_add(1, std::memory_order_relaxed);
    }
    pop(pending);
  }
  return true;
}

template <class T>
auto take(std::deque<T>& pending, Draft& draft, Atomic<uint64_t>& dropped)
  -> bool {
  return take(
    pending, draft, dropped,
    [](std::deque<T>& entries) -> T& {
      return entries.front();
    },
    [](std::deque<T>& entries) {
      entries.pop_front();
    });
}

/// What one run recorded that no batch has taken yet, and the counters that
/// its samples are the differences of.
class RunReport {
public:
  RunReport(PipelineId id, TelemetryCount run)
    : id{std::move(id)}, run{std::move(run)} {
  }

  /// Records what the pipeline moved, and what the operators cost if known.
  ///
  /// With `meters`, what it moved is what the operators metered, for every
  /// connector and label set. Without, it moved nothing.
  auto sample(Option<PipelineResources> resources,
              Option<std::vector<MeterSnapshotEntry>> const& meters) const
    -> void {
    auto lock = std::scoped_lock{mutex};
    auto moved_meters = std::vector<ConnectorMeters>{};
    auto activity = uint64_t{0};
    if (meters) {
      activity = take_metered(*meters, moved_meters);
    }
    if (moved_meters.empty() and not resources) {
      return;
    }
    auto window = floor(time::clock::now(), std::chrono::milliseconds{1});
    // ClickHouse and replay cursors retain milliseconds, not finer precision.
    if (last_sample) {
      window = std::max(window, *last_sample + std::chrono::milliseconds{1});
    }
    last_sample = window;
    auto cpu = Option<TelemetrySeconds>{};
    auto interval = Option<TelemetrySeconds>{};
    auto queued = Option<TelemetryCount>{};
    auto moved = Option<TelemetryCount>{};
    if (resources) {
      moved = count<TelemetryCount>(activity);
      cpu = TelemetrySeconds::make(seconds_of(resources->cpu))
              .expect("finite CPU time");
      interval = TelemetrySeconds::make(seconds_of(resources->interval))
                   .expect("finite interval");
      queued = count<TelemetryCount>(resources->queued_bytes);
    }
    auto sample = PipelineSample{id,
                                 run,
                                 window,
                                 std::move(moved_meters),
                                 std::move(cpu),
                                 std::move(interval),
                                 std::move(queued),
                                 std::move(moved)};
    if (samples.size() < PlatformProfiler::max_pending_samples) {
      samples.push_back(std::move(sample));
    } else {
      merge(samples.back(), std::move(sample));
    }
  }

  auto repeat(DiagnosticFingerprint const& fingerprint, time now) const
    -> bool {
    auto lock = std::scoped_lock{mutex};
    auto it = diagnostics.find(fingerprint);
    if (it == diagnostics.end()) {
      return false;
    }
    add_occurrences(it->second, now, now, 1);
    return true;
  }

  /// If another thread recorded the same diagnostic while this one rendered,
  /// fold the two samples. If the run is full, the caller can drain and retry.
  auto diagnostic(DiagnosticSample& sample,
                  DiagnosticFingerprint const& fingerprint) const -> bool {
    auto lock = std::scoped_lock{mutex};
    auto found = diagnostics.find(fingerprint);
    if (found != diagnostics.end()) {
      add_occurrences(found->second, sample.first_seen, sample.last_seen,
                      sample.occurrences.value());
      return true;
    }
    if (diagnostics.size() >= max_pending_diagnostics) {
      return false;
    }
    diagnostics.emplace(fingerprint, std::move(sample));
    return true;
  }

  auto transition(RunTransition value, Atomic<uint64_t>& dropped) const
    -> void {
    auto lock = std::scoped_lock{mutex};
    if (transitions.size() >= max_pending_transitions) {
      dropped.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    transitions.push_back(std::move(value));
  }

  /// Discards what is pending, and tells how many entries that was.
  auto discard() const -> std::size_t {
    auto lock = std::scoped_lock{mutex};
    auto discarded = transitions.size() + samples.size() + diagnostics.size();
    transitions.clear();
    samples.clear();
    diagnostics.clear();
    return discarded;
  }

  /// Moves what is pending into `draft` while it fits, and tells whether all
  /// of it did. Transitions go first, being few and what the platform shows
  /// a run's state by, then the samples in their order, then the diagnostics.
  auto take(Draft& draft, Atomic<uint64_t>& dropped) const -> bool {
    auto lock = std::scoped_lock{mutex};
    return tenzir::take(transitions, draft, dropped)
           and tenzir::take(samples, draft, dropped)
           and tenzir::take(
             diagnostics, draft, dropped,
             [](auto& entries) -> DiagnosticSample& {
               return entries.begin()->second;
             },
             [](auto& entries) {
               entries.erase(entries.begin());
             });
  }

  PipelineId const id;
  TelemetryCount const run;
  /// Set once the last `PlatformProfiler` of the run is gone, after which the
  /// run records nothing more.
  mutable Atomic<bool> closed{false};

private:
  static auto add_occurrences(DiagnosticSample& pending, time first, time last,
                              int64_t occurrences) -> void {
    pending.first_seen = std::min(pending.first_seen, first);
    pending.last_seen = std::max(pending.last_seen, last);
    pending.occurrences = count<TelemetrySmallCount>(
      std::min(pending.occurrences.value() + occurrences, int64_t{UINT32_MAX}));
  }

  /// What one connector moves under one label set.
  struct MeteredFlow {
    std::string connector;
    std::vector<MetricsLabel> labels;

    friend auto operator<=>(MeteredFlow const&, MeteredFlow const&) = default;
  };

  /// One counter of a metered flow.
  struct MeterKey {
    MeteredFlow flow;
    MeterKind kind;

    friend auto operator<=>(MeterKey const&, MeterKey const&) = default;
  };

  /// The amounts of a metered flow, per kind.
  using MeteredTotals = std::array<uint64_t, meter_kinds>;

  /// Adds what the operators metered since the previous sample to `moved`,
  /// and returns the events that entered and left the pipeline.
  auto take_metered(std::span<MeterSnapshotEntry const> meters,
                    std::vector<ConnectorMeters>& moved) const -> uint64_t {
    auto current = std::map<MeterKey, uint64_t>{};
    auto growths = std::map<MeteredFlow, MeteredTotals>{};
    auto activity = uint64_t{0};
    for (auto const& entry : meters) {
      auto key = MeterKey{{entry.connector, entry.labels}, entry.kind};
      // A counter that the registry dropped is gone from the baseline, so one
      // that comes back for the same key starts from zero.
      auto before = uint64_t{0};
      if (auto found = metered_baseline.find(key);
          found != metered_baseline.end()) {
        before = found->second;
      }
      TENZIR_ASSERT(entry.value >= before);
      if (auto const growth = entry.value - before; growth != 0) {
        growths[key.flow][static_cast<std::size_t>(entry.kind)] += growth;
        if (counts_events(entry.kind)) {
          activity += growth;
        }
      }
      current.emplace(std::move(key), entry.value);
    }
    metered_baseline = std::move(current);
    for (auto const& [flow, growth] : growths) {
      auto labels = std::vector<Label>{};
      labels.reserve(flow.labels.size());
      for (auto const& label : flow.labels) {
        labels.emplace_back(std::string{label.key()},
                            std::string{label.value()});
      }
      auto const at = [&](MeterKind kind) {
        return count<TelemetryCount>(growth[static_cast<std::size_t>(kind)]);
      };
      moved.emplace_back(
        flow.connector, std::move(labels), at(MeterKind::transport_bytes_in),
        at(MeterKind::transport_bytes_out), at(MeterKind::ingress_bytes),
        at(MeterKind::ingress_events), at(MeterKind::egress_bytes),
        at(MeterKind::egress_events), at(MeterKind::internal_bytes_in),
        at(MeterKind::internal_events_in), at(MeterKind::internal_bytes_out),
        at(MeterKind::internal_events_out));
    }
    return activity;
  }

  mutable std::mutex mutex;
  // Guarded by `mutex`.
  mutable std::deque<PipelineSample> samples;
  mutable std::map<DiagnosticFingerprint, DiagnosticSample> diagnostics;
  mutable std::deque<RunTransition> transitions;
  mutable Option<time> last_sample;
  /// The value of every counter at the previous sample.
  mutable std::map<MeterKey, uint64_t> metered_baseline;
};

/// When the batch after `now` is due, with one every `interval`: half a
/// second after a multiple of it since the epoch, when the runs have sampled
/// at that boundary. A wake-up a little before the batch due at `last` does
/// not make the same boundary due twice.
auto next_batch(time now, Option<time> last, duration interval) -> time {
  auto due = floor(now, interval) + std::chrono::milliseconds{500};
  if (due <= now) {
    due += interval;
  }
  // Unless the clock went back, in which case `last` says nothing.
  if (last and due <= *last and *last - now < interval) {
    due = *last + interval;
  }
  return due;
}

} // namespace

class PlatformReporter::State {
public:
  explicit State(PlatformConnection connection, Option<Box<Transport>> transport
                                                = None{})
    : uplink{std::move(connection), std::move(transport)} {
  }

  auto add(Arc<RunReport> run) const -> void {
    auto lock = std::scoped_lock{runs_mutex};
    // An ended run stays until a batch has taken what it recorded, which waits
    // while the uplink is full. Past the bound, the oldest one goes.
    auto ended = [](Arc<RunReport> const& report) {
      return report->closed.load(std::memory_order_acquire);
    };
    if (static_cast<std::size_t>(std::ranges::count_if(runs, ended))
        >= PlatformReporter::max_ended_runs) {
      auto oldest = std::ranges::find_if(runs, ended);
      uplink.dropped.fetch_add((*oldest)->discard(), std::memory_order_relaxed);
      runs.erase(oldest);
    }
    runs.push_back(std::move(run));
  }

  /// Has the batch loop send what is pending at its next tick rather than at
  /// the next boundary, for an error the platform should show at once.
  auto urge() const -> void {
    urgent.store(true, std::memory_order_release);
  }

  auto diagnostic(RunReport const& run, DiagnosticSample sample,
                  DiagnosticFingerprint const& fingerprint) const -> void {
    while (not run.diagnostic(sample, fingerprint)) {
      if (uplink.full()) {
        uplink.dropped.fetch_add(1, std::memory_order_relaxed);
        return;
      }
      // A burst can fill the run between ticks. Queue its batches now while
      // there is room. HTTP delivery remains on the sender.
      prepare();
    }
  }

  auto request(ServedRequest served) const -> void {
    auto const bound
      = std::max(min_pending_requests,
                 pending_requests_per_second
                   * static_cast<std::size_t>(uplink.batch_interval().count()));
    auto lock = std::scoped_lock{requests_mutex};
    if (requests.size() >= bound) {
      uplink.dropped.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    requests.push_back(std::move(served));
  }

  /// Folds what is pending into batches while the uplink has room for them,
  /// splitting only where a batch would exceed the platform's limits.
  ///
  /// The runs go first, and take turns at what room there is, starting after
  /// the one that last found none, so that a run that records more than there
  /// is room for cannot keep the others waiting. What a run records is
  /// bounded, while served requests can keep coming, and would otherwise take
  /// every slot that frees up. The requests take the room that is left. A run
  /// whose last profiler is gone is forgotten once a batch has taken all it
  /// recorded.
  auto prepare() const -> void {
    auto batch_lock = std::scoped_lock{batch_mutex};
    if (uplink.full()) {
      return;
    }
    auto draft = Draft{};
    // Seals the draft as a batch, and tells whether another one has room.
    auto seal = [&] {
      auto lost = uplink.dropped.exchange(0, std::memory_order_relaxed);
      uplink.enqueue(std::exchange(draft, Draft{}).finish(lost), lost);
      return not uplink.full();
    };
    // The process samples go first, before the runs can take every slot
    // there is, which would otherwise starve them while telemetry flows. A
    // batch sealed below carries them. Those that found no room stay until a
    // batch takes them.
    record_process_sample();
    while (not take(process_samples, draft, uplink.dropped)) {
      if (not seal()) {
        return;
      }
    }
    auto pending = [&] {
      auto lock = std::scoped_lock{runs_mutex};
      return runs;
    }();
    auto drained = std::vector<RunReport const*>{};
    auto forget = [&] {
      if (drained.empty()) {
        return;
      }
      auto lock = std::scoped_lock{runs_mutex};
      std::erase_if(runs, [&](Arc<RunReport> const& run) {
        return std::ranges::contains(drained, &*run);
      });
    };
    for (auto i = std::size_t{0}; i < pending.size(); ++i) {
      auto index = (next_run + i) % pending.size();
      auto& run = pending[index];
      // Before taking, so that nothing it records after is left behind.
      auto closed = run->closed.load(std::memory_order_acquire);
      while (not run->take(draft, uplink.dropped)) {
        if (not seal()) {
          next_run = index + 1;
          forget();
          return;
        }
      }
      if (closed) {
        drained.push_back(&*run);
      }
    }
    // Whatever a batch has taken from them is sealed below in any case.
    forget();
    while (true) {
      auto taken = [&] {
        auto lock = std::scoped_lock{requests_mutex};
        return take(requests, draft, uplink.dropped);
      }();
      if (taken) {
        break;
      }
      if (not seal()) {
        return;
      }
    }
    if (not draft.empty()
        or uplink.dropped.load(std::memory_order_relaxed) > 0) {
      seal();
    }
  }

  /// Batches once every batch interval until `stop` is requested, then
  /// flushes.
  auto run(StopFlag stop) const -> Task<void> {
    // Batching and sending end together, because the flush below takes over
    // the queue and the batch in flight, which the sender must have let go of.
    std::ignore
      = co_await stop.run(async_scope([this](AsyncScope& scope) -> Task<void> {
          scope.spawn(uplink.send());
          auto last = Option<time>{};
          while (true) {
            auto interval = duration{uplink.batch_interval()};
            auto due = next_batch(time::clock::now(), last, interval);
            // Sleeps a tick at a time, so that an interval the platform
            // changed applies from its next boundary, and the process is
            // sampled between batches.
            while (true) {
              auto now = time::clock::now();
              if (now >= due) {
                break;
              }
              if (auto current = duration{uplink.batch_interval()};
                  current != interval) {
                interval = current;
                due = next_batch(now, last, interval);
                continue;
              }
              // The clock went back, and `due` is further off than any batch
              // that follows `last` can be: start over from now.
              if (due - now > 2 * interval) {
                due = next_batch(now, None{}, interval);
                continue;
              }
              auto delay = std::min(due - now, duration{batch_loop_tick});
              co_await folly::coro::sleep(
                std::chrono::duration_cast<folly::HighResDuration>(delay));
              {
                auto lock = std::scoped_lock{batch_mutex};
                record_process_sample();
              }
              // An error goes out at the next tick, so at most one batch a
              // tick goes out early, however often a run fails.
              if (urgent.exchange(false, std::memory_order_acq_rel)) {
                prepare();
              }
            }
            last = due;
            prepare();
          }
        }));
    co_await flush();
  }

  /// The last part of `run`, once its sender has let go of the queue.
  auto flush() const -> Task<void> {
    co_await uplink.flush([this] {
      prepare();
    });
  }

  Uplink uplink;

private:
  /// Keeps what the process uses for a batch, if a sample is due. Only the
  /// batch loop and `prepare` call it, one at a time.
  auto record_process_sample() const -> void {
    auto sample = process_sample();
    if (not sample) {
      return;
    }
    if (process_samples.size() >= max_pending_process_samples) {
      process_samples.pop_front();
      uplink.dropped.fetch_add(1, std::memory_order_relaxed);
    }
    process_samples.push_back(std::move(*sample));
  }

  /// What the process uses, once every `process_sample_interval`: its CPU
  /// time and uptime as running totals, which the platform takes the rate
  /// of between two samples, and the memory it has resident at the sample.
  auto process_sample() const -> Option<DeploymentSample> {
    auto now = std::chrono::steady_clock::now();
    if (last_process_sample
        and now - *last_process_sample < process_sample_interval) {
      return None{};
    }
    last_process_sample = now;
    if (not host) {
      return None{};
    }
    // What the `processes` operator reports of this process.
    auto self = Option<process>{};
    try {
      self = host->current_process();
    } catch (std::exception const&) {
      return None{};
    }
    if (not self->utime or not self->stime or not self->rsize) {
      return None{};
    }
    auto window = floor(time::clock::now(), std::chrono::milliseconds{1});
    auto uptime = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::max(window - self->startup, duration::zero()));
    return DeploymentSample{
      window,
      TelemetrySeconds::make(seconds_of(*self->utime + *self->stime))
        .expect("finite CPU time"),
      count<TelemetryCount>(*self->rsize),
      count<TelemetryCount>(static_cast<uint64_t>(uptime.count()))};
  }

  // Protects the batch cursor and process samples when a producer drains a
  // full run concurrently with the timer.
  mutable std::mutex batch_mutex;
  // The system that tells what the process uses, where there is one.
  std::unique_ptr<os> host = os::make();
  // Only `record_process_sample` uses it, which runs one at a time.
  mutable Option<std::chrono::steady_clock::time_point> last_process_sample;
  // Process samples that no batch took yet. Only the batch loop and `prepare`
  // use them, one at a time.
  mutable std::deque<DeploymentSample> process_samples;
  // Whether a run recorded an error since the batch loop last looked.
  mutable Atomic<bool> urgent{false};
  mutable std::mutex requests_mutex;
  mutable std::deque<ServedRequest> requests;
  mutable std::mutex runs_mutex;
  mutable std::vector<Arc<RunReport>> runs;
  // Only `prepare` uses it, which runs one at a time.
  mutable std::size_t next_run = 0;
};

class PlatformProfiler::State {
public:
  State(PlatformReporter reporter, Arc<RunReport> report,
        Option<std::string> source_commit)
    : reporter{std::move(reporter)},
      report{std::move(report)},
      source_commit{std::move(source_commit)} {
  }

  ~State() {
    report->closed.store(true, std::memory_order_release);
  }

  State(State const&) = delete;
  auto operator=(State const&) -> State& = delete;
  State(State&&) = delete;
  auto operator=(State&&) -> State& = delete;

  PlatformReporter reporter;
  Arc<RunReport> report;
  Option<std::string> source_commit;
};

PlatformReporter::PlatformReporter(PlatformConnection connection)
  : state_{std::in_place, std::move(connection)} {
}

PlatformReporter::PlatformReporter(PlatformConnection connection,
                                   Box<Transport> transport)
  : state_{std::in_place, std::move(connection), std::move(transport)} {
}

auto PlatformReporter::request(ServedRequest served) const -> void {
  state_->request(std::move(served));
}

auto PlatformReporter::sample_interval() const -> std::chrono::seconds {
  return state_->uplink.sample_interval();
}

auto PlatformReporter::batch_interval() const -> std::chrono::seconds {
  return state_->uplink.batch_interval();
}

auto PlatformReporter::run(StopFlag stop) const -> Task<void> {
  // Owns the state rather than referring to this handle, which may be gone by
  // the time the task runs.
  return folly::coro::co_invoke(
    [state = state_, stop = std::move(stop)]() -> Task<void> {
      co_await state->run(stop);
    });
}

PlatformProfiler::PlatformProfiler(PlatformReporter const& reporter,
                                   std::string pipeline_id, uint64_t run,
                                   Option<std::string> source_commit)
  : state_{std::in_place, reporter,
           Arc<RunReport>{std::in_place,
                          PipelineId::make(std::move(pipeline_id))
                            .expect("validated pipeline ID"),
                          count<TelemetryCount>(run)},
           std::move(source_commit)} {
  reporter.state_->add(state_->report);
}

auto PlatformProfiler::diagnostic(tenzir::diagnostic const& value,
                                  SourceMap const& sources) const -> void {
  auto& dropped = state_->reporter.state_->uplink.dropped;
  if (value.notes.size() > 32 or value.annotations.size() > 64
      or value.message.size() > max_diagnostic_bytes) {
    dropped.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  auto now = time::clock::now();
  auto const fingerprint = diagnostic_fingerprint(value, sources);
  if (state_->report->repeat(fingerprint, now)) {
    if (value.severity == tenzir::severity::error) {
      state_->reporter.state_->urge();
    }
    return;
  }
  // With the call sites of a user-defined operator, so that the text says
  // where the pipeline called it, as `tenzir` prints it.
  auto enriched = sources.enrich(value);
  auto notes = std::vector<PushTelemetryPayloadDiagnosticsNotes>{};
  auto annotations = std::vector<PushTelemetryPayloadDiagnosticsAnnotations>{};
  auto detail_bytes = value.message.size();
  for (auto const& note : value.notes) {
    detail_bytes += note.message.size();
    notes.emplace_back(note_kind(note.kind), note.message);
  }
  for (auto const& annotation : enriched.annotations) {
    if (not sources.in_pipeline(in_own_frame(annotation.source, sources))) {
      continue;
    }
    detail_bytes += annotation.text.size();
    annotations.emplace_back(annotation.primary, annotation.text,
                             count<TelemetryCount>(annotation.source.begin),
                             count<TelemetryCount>(annotation.source.end));
  }
  if (detail_bytes > max_diagnostic_bytes) {
    dropped.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  auto const budget = max_diagnostic_bytes - detail_bytes;
  auto rendered = detail::render_diagnostic_prefix(std::move(enriched), sources,
                                                   budget + 1);
  auto severity
    = value.severity == tenzir::severity::error     ? TelemetrySeverity::error
      : value.severity == tenzir::severity::warning ? TelemetrySeverity::warning
                                                    : TelemetrySeverity::note;
  auto const& report = *state_->report;
  auto sample = DiagnosticSample{report.id,
                                 report.run,
                                 now,
                                 now,
                                 count<TelemetrySmallCount>(1),
                                 detail::hexify(fingerprint),
                                 severity,
                                 value.message,
                                 std::move(rendered),
                                 std::move(notes),
                                 std::move(annotations),
                                 None{},
                                 None{}};
  if (state_->source_commit) {
    sample.recorded_source = detail::recorded_diagnostic_source(
      value, sources, *state_->source_commit);
  } else {
    sample.source_context = detail::diagnostic_excerpts(value, sources);
  }
  // A long line in the terminal rendering must not displace its warning or
  // its structured marks. The file digest covers even the undisplayed text.
  truncate_rendered(sample.rendered, budget);
  state_->reporter.state_->diagnostic(*state_->report, std::move(sample),
                                      fingerprint);
  if (severity == TelemetrySeverity::error) {
    state_->reporter.state_->urge();
  }
}

auto PlatformProfiler::sample(
  Option<PipelineResources> resources,
  Option<std::vector<MeterSnapshotEntry>> meters) const -> void {
  state_->report->sample(std::move(resources), meters);
}

auto PlatformProfiler::render_failure(tenzir::diagnostic value,
                                      SourceMap const& sources) -> std::string {
  auto text = detail::render_diagnostic_prefix(
    sources.enrich(std::move(value)), sources, max_diagnostic_bytes + 1);
  truncate_rendered(text, max_diagnostic_bytes);
  while (text.ends_with('\n')) {
    text.pop_back();
  }
  return text;
}

auto PlatformProfiler::transition(std::string state,
                                  Option<std::string> error) const -> void {
  auto& dropped = state_->reporter.state_->uplink.dropped;
  if (error and error->size() > max_diagnostic_bytes) {
    error = None{};
    dropped.fetch_add(1, std::memory_order_relaxed);
  }
  auto value = state == "running"    ? RunState::running
               : state == "finished" ? RunState::finished
               : state == "stopped"  ? RunState::stopped
                                     : RunState::failed;
  auto const& report = *state_->report;
  state_->report->transition(RunTransition{report.id, report.run,
                                           time::clock::now(), value,
                                           std::move(error)},
                             dropped);
}

auto PlatformProfiler::reporter() const -> PlatformReporter {
  return state_->reporter;
}

} // namespace tenzir
