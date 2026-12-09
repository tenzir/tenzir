//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "kafka/from_kafka.hpp"

#include <tenzir/async/mutex.hpp>
#include <tenzir/controller/generated/api.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/http.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/platform_connection.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/tql2/plugin.hpp>

#include <fmt/format.h>
#include <folly/coro/Sleep.h>
#include <librdkafka/rdkafka.h>

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace tenzir::plugins::kafka {

namespace {

struct IngestArgs {
  located<std::string> name;
};

auto describe(variant<AttachIngestEndpointError, CallError> const& error)
  -> std::string {
  return match(
    error,
    [](AttachIngestEndpointError const& declared) {
      return match(
        declared,
        [](NotFound const&) -> std::string {
          return "the endpoint does not exist, or this deployment may not "
                 "read it";
        },
        [](ServiceUnavailable const&) -> std::string {
          return "the platform cannot reach Kafka right now";
        },
        [](InternalServerError const&) -> std::string {
          return "the platform failed";
        },
        [](auto const& refused) -> std::string {
          return fmt::format("the platform refused the request: {}",
                             refused.message);
        });
    },
    [](CallError const& failed) {
      return match(
        failed,
        [](RequestError const& request) {
          return fmt::format("the platform is unreachable: {}",
                             request.message);
        },
        [](ResponseError const& response) {
          return fmt::format("the platform answered HTTP {} unexpectedly",
                             response.status);
        },
        [](ParseError const& parse) {
          return fmt::format("the platform's answer is invalid: {}",
                             parse.reason);
        });
    });
}

/// Whether asking the platform again may attach where this attempt failed,
/// because the platform or the network was out for a moment rather than
/// refusing the request.
auto is_transient(variant<AttachIngestEndpointError, CallError> const& error)
  -> bool {
  return match(
    error,
    [](AttachIngestEndpointError const& declared) {
      return is<ServiceUnavailable>(declared)
             or is<InternalServerError>(declared) or is<RateLimited>(declared);
    },
    [](CallError const& failed) {
      return match(
        failed,
        [](RequestError const&) {
          return true;
        },
        [](ResponseError const& response) {
          // A proxy or load balancer in front of a platform that restarts.
          return http::is_retryable_http_status(response.status);
        },
        [](ParseError const&) {
          return false;
        });
    });
}

/// How long the platform asked to be left alone, if it throttled the request,
/// capped so that a wrong value cannot hold the pipeline back for long.
auto throttled_for(variant<AttachIngestEndpointError, CallError> const& error)
  -> Option<std::chrono::seconds> {
  auto const* declared = try_as<AttachIngestEndpointError>(&error);
  auto const* limited = declared ? try_as<RateLimited>(declared) : nullptr;
  if (not limited) {
    return None{};
  }
  return std::chrono::seconds{
    std::clamp(limited->retry_after_seconds, int64_t{0}, int64_t{60})};
}

/// Why an attempt to attach failed.
struct AttachFailure {
  diagnostic error;
  /// Whether a later attempt may succeed.
  bool transient;
  /// How long to wait before the next attempt, if the platform said.
  Option<std::chrono::seconds> retry_after = None{};
};

/// The Kafka credentials of this deployment, per endpoint, shared by every
/// `ingest` in the process.
///
/// The platform keeps one Kafka user per endpoint and deployment and gives it
/// a new password on every attach. So all readers of an endpoint use the
/// latest password, and every attach hands it to the consumers that already
/// run.
class Attachments {
public:
  static auto instance() -> Attachments& {
    static auto attachments = Attachments{};
    return attachments;
  }

  /// Serializes the attaches to an endpoint, so that the password stored last
  /// is also the one the platform issued last. The caller must hold a reader.
  auto lock(std::string const& name) -> Task<RawMutexGuard> {
    auto* attaching = static_cast<RawMutex*>(nullptr);
    {
      auto lock = std::scoped_lock{mutex_};
      auto endpoint = endpoints_.find(name);
      TENZIR_ASSERT(endpoint != endpoints_.end());
      attaching = std::addressof(endpoint->second.attaching);
    }
    co_return co_await attaching->lock();
  }

  /// Remembers the credentials of a fresh attachment and passes them on.
  auto store(std::string const& name,
             IngestEndpointAttachment const& attachment) -> void {
    auto lock = std::scoped_lock{mutex_};
    auto& endpoint = endpoints_[name];
    endpoint.username = attachment.username;
    if (endpoint.password != attachment.password) {
      endpoint.password = attachment.password;
      for (auto* consumer : endpoint.consumers) {
        update(*consumer, endpoint);
      }
    }
  }

  auto acquire(std::string const& name) -> void {
    auto lock = std::scoped_lock{mutex_};
    ++endpoints_[name].readers;
  }

  /// Forgets the endpoint with its last reader.
  auto release(std::string const& name) -> void {
    auto lock = std::scoped_lock{mutex_};
    auto endpoint = endpoints_.find(name);
    TENZIR_ASSERT(endpoint != endpoints_.end());
    if (--endpoint->second.readers == 0) {
      endpoints_.erase(endpoint);
    }
  }

  auto watch(std::string const& name, rd_kafka_t& consumer)
    -> std::shared_ptr<void> {
    auto lock = std::scoped_lock{mutex_};
    auto& endpoint = endpoints_[name];
    endpoint.consumers.push_back(std::addressof(consumer));
    // The consumer may have been configured with a password that an attach
    // replaced since.
    update(consumer, endpoint);
    return std::shared_ptr<void>{
      std::addressof(consumer), [this, name](rd_kafka_t* consumer) {
        auto lock = std::scoped_lock{mutex_};
        auto endpoint = endpoints_.find(name);
        if (endpoint != endpoints_.end()) {
          std::erase(endpoint->second.consumers, consumer);
        }
      }};
  }

private:
  struct Endpoint {
    std::string username;
    std::string password;
    std::vector<rd_kafka_t*> consumers;
    size_t readers = 0;
    RawMutex attaching;
  };

  static auto update(rd_kafka_t& consumer, Endpoint const& endpoint) -> void {
    auto* error = rd_kafka_sasl_set_credentials(std::addressof(consumer),
                                                endpoint.username.c_str(),
                                                endpoint.password.c_str());
    if (error) {
      TENZIR_WARN("ingest: failed to update Kafka credentials: {}",
                  rd_kafka_error_string(error));
      rd_kafka_error_destroy(error);
    }
  }

  std::mutex mutex_;
  std::map<std::string, Endpoint> endpoints_;
};

/// Attaches to an ingest endpoint through the platform and reads it with the
/// credentials that come back.
class IngestConnector final : public KafkaConnector {
public:
  explicit IngestConnector(IngestArgs args) : args_{std::move(args)} {
  }

  IngestConnector(IngestConnector const&) = delete;
  auto operator=(IngestConnector const&) -> IngestConnector& = delete;
  IngestConnector(IngestConnector&&) = delete;
  auto operator=(IngestConnector&&) -> IngestConnector& = delete;

  ~IngestConnector() override {
    if (acquired_) {
      Attachments::instance().release(args_.name.inner);
    }
  }

  auto connect(OpCtx& ctx) -> Task<failure_or<Connection>> override {
    auto& attachments = Attachments::instance();
    attachments.acquire(args_.name.inner);
    acquired_ = true;
    // Every connection attaches, because a revoke deletes the Kafka user
    // that an earlier attach created, and only an attach recreates it.
    auto guard = co_await attachments.lock(args_.name.inner);
    auto attachment = co_await attach(ctx);
    if (not attachment) {
      co_return failure::promise();
    }
    attachments.store(args_.name.inner, *attachment);
    auto options = nova::Record{};
    auto brokers = std::string{};
    for (auto const& broker : attachment->brokers) {
      if (not brokers.empty()) {
        brokers += ',';
      }
      brokers += broker;
    }
    options["bootstrap.servers"] = nova::String{std::move(brokers)};
    options["security.protocol"]
      = nova::String{std::move(attachment->security_protocol)};
    options["sasl.mechanism"]
      = nova::String{std::move(attachment->sasl_mechanism)};
    options["sasl.username"] = nova::String{std::move(attachment->username)};
    options["sasl.password"] = nova::String{std::move(attachment->password)};
    options["group.id"] = nova::String{std::move(attachment->group)};
    // A new group reads only what arrives after the pipeline started, rather
    // than everything the endpoint still buffers.
    options["auto.offset.reset"] = nova::String{"latest"};
    // An ad-hoc pipeline reads in a new group every time it runs, so nothing
    // would ever resume from what it commits.
    auto pipeline = ctx.pipeline();
    co_return Connection{
      .topic = std::move(attachment->topic),
      .options = std::move(options),
      .commit_offsets = not pipeline or not pipeline->adhoc,
    };
  }

  auto watch(rd_kafka_t& consumer) -> std::shared_ptr<void> override {
    return Attachments::instance().watch(args_.name.inner, consumer);
  }

private:
  /// Attaches, asking the platform again while it is out for a moment, so
  /// that a platform that restarts does not stop the pipeline.
  auto attach(OpCtx& ctx) const -> Task<failure_or<IngestEndpointAttachment>> {
    auto platform = deployment_platform();
    if (not platform) {
      diagnostic::error("`ingest` requires a deployment connected to the "
                        "Tenzir Platform")
        .primary(args_.name)
        .emit(ctx);
      co_return failure::promise();
    }
    auto pipeline = ctx.pipeline();
    if (not pipeline) {
      diagnostic::error("`ingest` requires a pipeline that the deployment runs")
        .primary(args_.name)
        .emit(ctx);
      co_return failure::promise();
    }
    constexpr auto max_retries = uint32_t{http::default_max_retry_count};
    auto attempt = uint32_t{0};
    while (true) {
      auto attached = co_await try_attach(*platform, pipeline->id);
      if (attached.is_ok()) {
        co_return std::move(attached).unwrap();
      }
      auto failed = std::move(attached).unwrap_err();
      if (not failed.transient or attempt >= max_retries) {
        std::move(failed.error).modify().emit(ctx);
        co_return failure::promise();
      }
      auto delay = http::retry_delay_for_attempt(
        std::chrono::milliseconds{http::default_retry_delay}, attempt,
        failed.retry_after);
      ++attempt;
      diagnostic::warning(
        "{}, attempt {}/{}, retrying after {}s", failed.error.message, attempt,
        max_retries + 1,
        std::chrono::duration_cast<std::chrono::seconds>(delay).count())
        .primary(args_.name)
        .emit(ctx);
      co_await folly::coro::sleep(delay);
    }
  }

  auto try_attach(PlatformConnection const& platform,
                  std::string const& pipeline_id) const
    -> Task<Result<IngestEndpointAttachment, AttachFailure>> {
    // Discovery, reading the key, and learning the identity report only a
    // message, which does not tell an outage from a refusal, so they count as
    // outages: a refusal then costs only the delay of the retries.
    auto transport = co_await connect_platform_api(platform);
    if (transport.is_err()) {
      co_return Err{AttachFailure{
        diagnostic::error("failed to connect to the Tenzir Platform: {}",
                          std::move(transport).unwrap_err())
          .primary(args_.name)
          .done(),
        true,
      }};
    }
    auto api = std::move(transport).unwrap();
    auto identity = co_await platform.identity(*api);
    if (identity.is_err()) {
      co_return Err{AttachFailure{
        diagnostic::error("failed to learn which workspace this deployment "
                          "belongs to: {}",
                          std::move(identity).unwrap_err())
          .primary(args_.name)
          .done(),
        true,
      }};
    }
    auto deployment = identity.unwrap().path();
    // Validated when the pipeline was parsed.
    auto name = IngestEndpointName::make(args_.name.inner);
    TENZIR_ASSERT(name.is_ok());
    // Each pipeline reads in a group of its own, so that the pipelines of a
    // deployment do not split the events between them.
    auto made = IngestEndpointGroupName::make(
      fmt::format("{}/{}", deployment.deployment_id, pipeline_id));
    if (made.is_err()) {
      co_return Err{AttachFailure{
        diagnostic::error("cannot derive a consumer group from pipeline `{}`: "
                          "{}",
                          pipeline_id, std::move(made).unwrap_err().reason)
          .primary(args_.name)
          .hint("give the pipeline a shorter path")
          .done(),
        false,
      }};
    }
    auto group = std::move(made).unwrap();
    auto attached = co_await call(
      *api, AttachIngestEndpoint{
              AttachIngestEndpointPath{
                std::move(deployment.org), std::move(deployment.workspace),
                std::move(deployment.deployment_id), std::move(name).unwrap()},
              AttachIngestEndpointQuery{std::move(group)}});
    if (attached.is_err()) {
      auto error = std::move(attached).unwrap_err();
      if (auto const* declared = try_as<AttachIngestEndpointError>(&error)) {
        if (auto const* unavailable
            = try_as<IngestUnavailableError>(declared)) {
          // The cloud as well where the platform names it, as region names
          // repeat across clouds.
          auto location = unavailable->cloud
                            ? fmt::format("`{}` in `{}`", unavailable->region,
                                          *unavailable->cloud)
                            : fmt::format("`{}`", unavailable->region);
          co_return Err{AttachFailure{
            diagnostic::error("ingest endpoints are only available on "
                              "deployments that Tenzir hosts")
              .primary(args_.name)
              .note("this deployment is self-hosted or runs outside {}",
                    location)
              .hint("run the pipeline on a Tenzir-hosted deployment in {}",
                    location)
              .docs("https://tenzir.com/docs/guides/collect/"
                    "receive-events-with-ingest-endpoints")
              .done(),
            false,
          }};
        }
      }
      auto transient = is_transient(error);
      auto retry_after = throttled_for(error);
      co_return Err{AttachFailure{
        diagnostic::error("failed to attach to ingest endpoint `{}`: {}",
                          args_.name.inner, describe(error))
          .primary(args_.name)
          .done(),
        transient,
        retry_after,
      }};
    }
    co_return std::move(attached).unwrap();
  }

  IngestArgs args_;
  bool acquired_ = false;
};

/// `from_kafka` on the endpoint's topic, with the credentials of an attach.
class Ingest final : public Operator<void, nova::Events> {
public:
  explicit Ingest(IngestArgs args)
    : inner_{make_from_kafka_events([&] {
        auto result = FromKafkaArgs{};
        result.connector = std::make_shared<IngestConnector>(std::move(args));
        result._json = true;
        result.schema_name = "tenzir.ingest";
        // Only the endpoint's own `received_at` timestamp gets a type; the
        // ingested data stays as it is.
        result._infer_types = true;
        result.infer_under = "received_at";
        result.operator_name = "ingest";
        // The endpoint's cluster belongs to the platform, which meters what
        // arrives there itself.
        result.internal = true;
        return result;
      }())} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    return inner_->start(ctx);
  }

  auto snapshot(Serde& serde) -> void override {
    inner_->snapshot(serde);
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    return inner_->await_task(dh);
  }

  auto process_task(Any result, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    return inner_->process_task(std::move(result), push, ctx);
  }

  auto post_commit(OpCtx& ctx) -> Task<void> override {
    return inner_->post_commit(ctx);
  }

  auto prepare_snapshot(Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    return inner_->prepare_snapshot(push, ctx);
  }

  auto finalize(Push<nova::Events>& push, OpCtx& ctx)
    -> Task<FinalizeBehavior> override {
    return inner_->finalize(push, ctx);
  }

  auto stop(OpCtx& ctx) -> Task<void> override {
    return inner_->stop(ctx);
  }

  auto state() -> OperatorState override {
    return inner_->state();
  }

private:
  Box<Operator<void, nova::Events>> inner_;
};

class IngestPlugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "ingest";
  }

  auto deployment_only() const -> bool override {
    return true;
  }

  auto describe() const -> Description override {
    auto d = Describer<IngestArgs, Ingest>{};
    auto name = d.positional("name", &IngestArgs::name);
    d.validate([=](DescribeCtx& ctx) -> Empty {
      if (auto value = ctx.get(name)) {
        if (auto made = IngestEndpointName::make(value->inner); made.is_err()) {
          diagnostic::error("invalid ingest endpoint name: {}",
                            std::move(made).unwrap_err().reason)
            .primary(value->source)
            .emit(ctx);
        }
      }
      return {};
    });
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::kafka

TENZIR_REGISTER_PLUGIN(tenzir::plugins::kafka::IngestPlugin)
