//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2023 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "kafka/librdkafka_utils.hpp"

#include "tenzir/aws_credentials.hpp"
#include "tenzir/detail/base64.hpp"
#include "tenzir/detail/env.hpp"

#include <tenzir/concept/printable/to_string.hpp>
#include <tenzir/data.hpp>
#include <tenzir/detail/overload.hpp>
#include <tenzir/error.hpp>
#include <tenzir/logger.hpp>
#include <tenzir/nova/materialize.hpp>
#include <tenzir/time.hpp>
#include <tenzir/try.hpp>

#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/auth/AWSCredentialsProviderChain.h>
#include <aws/core/auth/SSOCredentialsProvider.h>
#include <aws/core/auth/signer/AWSAuthV4Signer.h>
#include <aws/core/http/standard/StandardHttpRequest.h>
#include <aws/identity-management/auth/STSAssumeRoleCredentialsProvider.h>
#include <aws/sts/STSClient.h>
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <fmt/format.h>

#include <atomic>
#include <chrono>
#include <string>
#include <string_view>

namespace tenzir::plugins::kafka {

namespace {

auto aws_iam_mode(Option<resolved_aws_credentials> const& creds) -> const
  char* {
  if (not creds) {
    return "none";
  }
  auto const has_explicit_creds = not creds->access_key_id.empty();
  auto const has_profile = not creds->profile.empty();
  auto const has_role = not creds->role.empty();
  if (has_explicit_creds and has_role) {
    return "explicit+assume_role";
  }
  if (has_profile and has_role) {
    return "profile+assume_role";
  }
  if (has_role) {
    return "default+assume_role";
  }
  if (has_explicit_creds) {
    return "explicit";
  }
  if (has_profile) {
    return "profile";
  }
  return "default_chain";
}

/// Callback that refreshes Kafka OAUTHBEARER tokens via AWS IAM signing.
class aws_iam_refresh_callback final
  : public RdKafka::OAuthBearerTokenRefreshCb {
public:
  /// Constructs a callback with resolved IAM option inputs.
  aws_iam_refresh_callback(aws_iam_options options,
                           Option<resolved_aws_credentials> creds,
                           diagnostic_handler& dh)
    : options_{std::move(options)}, creds_{std::move(creds)}, dh_{dh} {
  }

  /// Produces one signed token and installs it on the librdkafka handle.
  auto oauthbearer_token_refresh_cb(RdKafka::Handle* handle, std::string const&)
    -> void override {
    constexpr auto valid_for = std::chrono::seconds{900};
    // AWS SDK initialization is process-scoped in tenzir/tenzir.cpp.
    // The AWS C++ SDK does not expose a public runtime "is initialized" probe,
    // so this callback relies on that process-level initialization contract.
    TENZIR_ASSERT(creds_ and not creds_->region.empty());
    auto const& region = creds_->region;
    auto const has_explicit_creds = not creds_->access_key_id.empty();
    auto const has_profile = not creds_->profile.empty();
    auto const has_role = not creds_->role.empty();
    auto const auth_mode = aws_iam_mode(creds_);
    auto emit_credentials_unavailable = [&](std::string_view reason) -> void {
      auto const is_truthy = [](std::string_view value) {
        return value == "1" or value == "true" or value == "TRUE"
               or value == "True";
      };
      auto out
        = diagnostic::warning("failed to refresh AWS credentials for Kafka IAM")
            .primary(options_.loc.subloc(0, 1))
            .note("reason={}", reason)
            .note("aws_iam.mode={}", auth_mode)
            .note("aws_iam.region={}", region);
      if (has_profile) {
        out = std::move(out).note("aws_iam.profile={}", creds_->profile);
      }
      if (has_role) {
        out = std::move(out).note("aws_iam.assume_role={}", creds_->role);
        out = std::move(out).hint(
          "verify the role ARN exists, the source credentials can call "
          "`sts:AssumeRole`, and the role trust policy allows that principal");
      } else {
        out = std::move(out).hint(
          "verify base credentials resolve (for example with "
          "`aws sts get-caller-identity`) for the configured profile or "
          "default chain");
      }
      if (not has_explicit_creds and not has_profile) {
        if (auto disabled = detail::getenv("AWS_EC2_METADATA_DISABLED")) {
          out = std::move(out).note("AWS_EC2_METADATA_DISABLED={}", *disabled);
          if (is_truthy(*disabled)) {
            out = std::move(out).hint(
              "if you run on EC2, unset `AWS_EC2_METADATA_DISABLED` so IMDS "
              "credentials are available to the default chain");
          }
        }
        if (auto profile = detail::getenv("AWS_PROFILE")) {
          out = std::move(out).note("AWS_PROFILE={}", *profile);
        }
      }
      std::move(out).emit(dh_);
    };
    auto url
      = Aws::Http::URI{fmt::format("https://kafka.{}.amazonaws.com/", region)};
    auto request = Aws::Http::Standard::StandardHttpRequest{
      url,
      Aws::Http::HttpMethod::HTTP_GET,
    };
    auto base_provider
      = [&]() -> std::shared_ptr<Aws::Auth::AWSCredentialsProvider> {
      if (creds_ and not creds_->access_key_id.empty()) {
        return std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(
          creds_->access_key_id, creds_->secret_access_key,
          creds_->session_token);
      }
      if (creds_ and not creds_->profile.empty()) {
        class profile_provider_chain final
          : public Aws::Auth::AWSCredentialsProviderChain {
        public:
          explicit profile_provider_chain(std::string_view profile) {
            AddProvider(std::make_shared<
                        Aws::Auth::ProfileConfigFileAWSCredentialsProvider>(
              profile.data()));
            AddProvider(std::make_shared<Aws::Auth::SSOCredentialsProvider>(
              Aws::String{profile.data()}));
          }
        };
        // Support both static profiles (~/.aws/credentials) and AWS SSO
        // profiles (~/.aws/config) when `aws_iam.profile` is specified.
        return std::make_shared<profile_provider_chain>(creds_->profile);
      }
      return make_default_aws_credentials_provider_chain();
    }();

    auto const report_refresh_failure = [&](std::string reason) -> void {
      auto const err = handle->oauthbearer_set_token_failure(reason);
      if (err != RdKafka::ERR_NO_ERROR) {
        diagnostic::warning("failed to report oauth token refresh failure")
          .note("librdkafka error: {}", RdKafka::err2str(err))
          .primary(options_.loc)
          .emit(dh_);
      }
    };
    auto provider = base_provider;
    if (has_role) {
      // AssumeRole needs source credentials first. Check that stage explicitly
      // so diagnostics can point to the failing step.
      if (auto base_creds = base_provider->GetAWSCredentials();
          base_creds.IsEmpty()) {
        emit_credentials_unavailable(
          "source credentials are unavailable before `sts:AssumeRole`");
        report_refresh_failure(fmt::format("empty source AWS credentials "
                                           "before assume-role (mode={}, "
                                           "region={})",
                                           auth_mode, region));
        return;
      } else if (base_creds.IsExpired()) {
        emit_credentials_unavailable(
          "source credentials are expired before `sts:AssumeRole`");
        report_refresh_failure(fmt::format("expired source AWS credentials "
                                           "before assume-role (mode={}, "
                                           "region={})",
                                           auth_mode, region));
        return;
      }
      auto sts_config = Aws::Client::ClientConfiguration{};
      sts_config.region = region;
      auto sts_client = std::make_shared<Aws::STS::STSClient>(
        base_provider, nullptr, sts_config);
      auto session_name = creds_->session_name.empty()
                            ? std::string{"tenzir-session"}
                            : creds_->session_name;
      provider = std::make_shared<Aws::Auth::STSAssumeRoleCredentialsProvider>(
        creds_->role, session_name, creds_->external_id,
        Aws::Auth::DEFAULT_CREDS_LOAD_FREQ_SECONDS, sts_client);
    }
    if (auto creds = provider->GetAWSCredentials(); creds.IsEmpty()) {
      emit_credentials_unavailable(has_role
                                     ? "assume-role provider returned empty "
                                       "credentials"
                                     : "provider returned empty credentials");
      report_refresh_failure(fmt::format(
        "empty AWS credentials (mode={}, region={})", auth_mode, region));
      return;
    } else if (creds.IsExpired()) {
      emit_credentials_unavailable(has_role
                                     ? "assume-role provider returned expired "
                                       "credentials"
                                     : "provider returned expired credentials");
      report_refresh_failure(fmt::format(
        "expired AWS credentials (mode={}, region={})", auth_mode, region));
      return;
    }

    request.AddQueryStringParameter("Action", "kafka-cluster:Connect");
    auto signer = Aws::Client::AWSAuthV4Signer{
      provider,
      "kafka-cluster",
      region,
    };
    TENZIR_ASSERT(signer.PresignRequest(request, valid_for.count()));
    request.AddQueryStringParameter("User-Agent", "Tenzir");

    auto encoded = detail::base64::encode(request.GetURIString());
    boost::trim_right_if(encoded, [](char c) {
      return c == '=';
    });
    boost::replace_all(encoded, "+", "-");
    boost::replace_all(encoded, "/", "_");

    auto errstr = std::string{};
    auto expiration = duration_cast<std::chrono::milliseconds>(
      (time::clock::now() + valid_for).time_since_epoch());
    handle->oauthbearer_set_token(encoded, expiration.count(), "Tenzir", {},
                                  errstr);
    if (not errstr.empty()) {
      diagnostic::error("failed to set oauth token: {}", errstr).emit(dh_);
      return;
    }
  }

private:
  aws_iam_options options_;
  Option<resolved_aws_credentials> creds_;
  diagnostic_handler& dh_;
};

/// Callback that forwards librdkafka warnings/errors to diagnostics.
class error_event_callback final : public RdKafka::EventCb {
public:
  /// Constructs an event callback bound to one diagnostic sink.
  explicit error_event_callback(diagnostic_handler& dh) : dh_{dh} {
  }

  /// Reports warning/error events while preserving librdkafka severity.
  auto event_cb(RdKafka::Event& event) -> void override {
    auto severity_name = [&]() -> const char* {
      switch (event.severity()) {
        case RdKafka::Event::EVENT_SEVERITY_EMERG:
          return "emergency";
        case RdKafka::Event::EVENT_SEVERITY_ALERT:
          return "alert";
        case RdKafka::Event::EVENT_SEVERITY_CRITICAL:
          return "critical";
        case RdKafka::Event::EVENT_SEVERITY_ERROR:
          return "error";
        case RdKafka::Event::EVENT_SEVERITY_WARNING:
          return "warning";
        case RdKafka::Event::EVENT_SEVERITY_NOTICE:
          return "notice";
        case RdKafka::Event::EVENT_SEVERITY_INFO:
          return "info";
        case RdKafka::Event::EVENT_SEVERITY_DEBUG:
          return "debug";
        default:
          return "unknown";
      }
    };
    auto error_code = event.err();
    auto error_msg = event.str();
    // Only log events carry a meaningful severity. librdkafka uses syslog
    // severities, where a lower value is more severe.
    auto is_log = event.type() == RdKafka::Event::EVENT_LOG;
    if (event.type() == RdKafka::Event::EVENT_ERROR
        or (is_log
            and event.severity() <= RdKafka::Event::EVENT_SEVERITY_WARNING)) {
      diagnostic::warning("librdkafka {}: {} ({})", severity_name(),
                          error_msg.empty() ? RdKafka::err2str(error_code)
                                            : error_msg,
                          std::to_underlying(error_code))
        .severity(event.fatal() ? severity::error : severity::warning)
        .emit(dh_);
      return;
    }
    if (event.type() == RdKafka::Event::EVENT_THROTTLE) {
      TENZIR_VERBOSE("librdkafka: broker {} throttled requests for {}ms",
                     event.broker_name(), event.throttle_time());
      return;
    }
    if (not is_log) {
      return;
    }
    // Less severe log events, such as the output of the `debug` option, are
    // not diagnostics; they go to the log instead.
    if (event.severity() == RdKafka::Event::EVENT_SEVERITY_DEBUG) {
      TENZIR_DEBUG("librdkafka {}: {}", severity_name(), error_msg);
    } else {
      TENZIR_VERBOSE("librdkafka {}: {}", severity_name(), error_msg);
    }
  }

private:
  diagnostic_handler& dh_;
};

/// Callback that preserves committed offsets during partition rebalance.
class rebalance_callback final : public RdKafka::RebalanceCb {
public:
  /// Constructs a callback that uses `offset` for uncommitted partitions.
  rebalance_callback(
    int64_t offset, std::shared_ptr<Atomic<uint64_t>> assignment_generation,
    std::shared_ptr<std::mutex> assignment_mutex,
    std::shared_ptr<Atomic<AssignmentChange>> last_assignment_change,
    std::shared_ptr<Atomic<uint64_t>> revoke_generation,
    std::shared_ptr<Atomic<bool>> pause_requested,
    std::shared_ptr<committed_partition_set> committed_partitions)
    : offset_{offset},
      assignment_generation_{std::move(assignment_generation)},
      assignment_mutex_{std::move(assignment_mutex)},
      last_assignment_change_{std::move(last_assignment_change)},
      revoke_generation_{std::move(revoke_generation)},
      pause_requested_{std::move(pause_requested)},
      committed_partitions_{std::move(committed_partitions)} {
  }

  /// Handles assign/revoke events while preserving cooperative semantics.
  auto rebalance_cb(RdKafka::KafkaConsumer* consumer, RdKafka::ErrorCode err,
                    std::vector<RdKafka::TopicPartition*>& partitions)
    -> void override {
    auto guard = std::scoped_lock{*assignment_mutex_};
    if (err == RdKafka::ERR__ASSIGN_PARTITIONS) {
      apply_start_offsets(partitions);
      auto assigned = true;
      if (consumer->rebalance_protocol() == "COOPERATIVE") {
        if (auto* e = consumer->incremental_assign(partitions)) {
          auto err_guard = std::unique_ptr<RdKafka::Error>{e};
          TENZIR_ERROR("failed to assign incrementally: {}", err_guard->str());
          assigned = false;
        }
      } else {
        if (auto assign_err = consumer->assign(partitions);
            assign_err != RdKafka::ERR_NO_ERROR) {
          TENZIR_ERROR("failed to assign partitions: {}",
                       RdKafka::err2str(assign_err));
          assigned = false;
        }
      }
      if (assigned) {
        apply_requested_pause(consumer, partitions);
      }
      mark_assignment_changed(AssignmentChange::assigned);
      return;
    }
    if (err == RdKafka::ERR__REVOKE_PARTITIONS) {
      if (consumer->rebalance_protocol() == "COOPERATIVE") {
        if (auto* e = consumer->incremental_unassign(partitions)) {
          auto err_guard = std::unique_ptr<RdKafka::Error>{e};
          TENZIR_ERROR("failed to unassign incrementally: {}",
                       err_guard->str());
        }
      } else if (auto unassign_err = consumer->unassign();
                 unassign_err != RdKafka::ERR_NO_ERROR) {
        TENZIR_ERROR("failed to unassign partitions: {}",
                     RdKafka::err2str(unassign_err));
      }
      mark_assignment_changed(AssignmentChange::revoked);
      return;
    }
    TENZIR_ERROR("rebalancing error: {}", RdKafka::err2str(err));
    if (auto unassign_err = consumer->unassign();
        unassign_err != RdKafka::ERR_NO_ERROR) {
      TENZIR_ERROR("failed to unassign partitions: {}",
                   RdKafka::err2str(unassign_err));
    }
    // A failed rebalance leaves the consumer without partitions, just like a
    // revoke, and says nothing about whether the topic was read to the end.
    mark_assignment_changed(AssignmentChange::revoked);
  }

private:
  auto apply_start_offsets(std::vector<RdKafka::TopicPartition*>& partitions)
    -> void {
    if (offset_ == RdKafka::Topic::OFFSET_INVALID) {
      return;
    }
    // The user-provided offset defines where consumption starts, so it wins
    // until this run has committed its own progress for a partition. After
    // that, leaving the offset invalid makes librdkafka resume from the
    // committed offset, which preserves progress across later rebalances.
    for (auto* partition : partitions) {
      if (partition == nullptr) {
        continue;
      }
      if (offset_ == RdKafka::Topic::OFFSET_STORED or not committed_partitions_
          or not committed_partitions_->contains(partition->topic(),
                                                 partition->partition())) {
        partition->set_offset(offset_);
      }
    }
  }

  /// Brings newly assigned partitions in line with the consumer's pause state.
  ///
  /// Eager rebalancing passes the whole assignment and cooperative rebalancing
  /// only the added partitions, and either way they are exactly the ones that
  /// the consumer's own pause and resume have not covered. Under backpressure
  /// they get paused so that they cannot deliver data. Otherwise they get
  /// resumed: librdkafka keeps a pause across unassign and assign, so a
  /// partition that was revoked while paused would never fetch again.
  auto apply_requested_pause(RdKafka::KafkaConsumer* consumer,
                             std::vector<RdKafka::TopicPartition*>& partitions)
    -> void {
    if (not pause_requested_ or partitions.empty()) {
      return;
    }
    auto const paused = pause_requested_->load(std::memory_order_relaxed);
    auto error
      = paused ? consumer->pause(partitions) : consumer->resume(partitions);
    if (error == RdKafka::ERR_NO_ERROR) {
      // librdkafka reports failures per partition.
      for (auto const* partition : partitions) {
        if (partition and partition->err() != RdKafka::ERR_NO_ERROR) {
          error = partition->err();
          break;
        }
      }
    }
    if (error != RdKafka::ERR_NO_ERROR) {
      // A failed pause lets data reach the consumer's paused polls, which then
      // stop the pipeline rather than commit past it.
      TENZIR_WARN("failed to {} newly assigned partitions: {}",
                  paused ? "pause" : "resume", RdKafka::err2str(error));
      return;
    }
    if (paused) {
      TENZIR_VERBOSE("paused {} newly assigned partitions under backpressure",
                     partitions.size());
    }
  }

  auto mark_assignment_changed(AssignmentChange kind) const -> void {
    // Publish the kind before the generation: readers load the generation with
    // acquire ordering and only then read the kind, so the release below makes
    // this store visible to them.
    if (last_assignment_change_) {
      last_assignment_change_->store(kind, std::memory_order_relaxed);
    }
    if (assignment_generation_) {
      if (kind == AssignmentChange::revoked and revoke_generation_) {
        // librdkafka runs this callback on one thread at a time, so the
        // generation cannot move between this load and the increment.
        revoke_generation_->store(
          assignment_generation_->load(std::memory_order_relaxed) + 1,
          std::memory_order_release);
      }
      assignment_generation_->fetch_add(1, std::memory_order_release);
    }
  }

  int64_t offset_ = RdKafka::Topic::OFFSET_INVALID;
  std::shared_ptr<Atomic<uint64_t>> assignment_generation_;
  std::shared_ptr<std::mutex> assignment_mutex_;
  std::shared_ptr<Atomic<AssignmentChange>> last_assignment_change_;
  std::shared_ptr<Atomic<uint64_t>> revoke_generation_;
  std::shared_ptr<Atomic<bool>> pause_requested_;
  std::shared_ptr<committed_partition_set> committed_partitions_;
};

/// Converts one librdkafka conf set result into a typed `caf::error`.
auto set_conf_option(RdKafka::Conf& conf, std::string const& key,
                     std::string const& value) -> caf::error {
  auto error = std::string{};
  auto result = conf.set(key, value, error);
  switch (result) {
    case RdKafka::Conf::ConfResult::CONF_UNKNOWN:
      return caf::make_error(ec::unspecified,
                             fmt::format("unknown configuration property: {}",
                                         error));
    case RdKafka::Conf::ConfResult::CONF_INVALID:
      return caf::make_error(
        ec::unspecified, fmt::format("invalid configuration value: {}", error));
    case RdKafka::Conf::ConfResult::CONF_OK:
      return {};
  }
  TENZIR_UNREACHABLE();
}

/// Applies one typed Tenzir record to a librdkafka conf object.
auto apply_record_options(RdKafka::Conf& conf, record const& options)
  -> caf::error {
  auto stringify = detail::overload{
    [](std::string const& value) {
      return value;
    },
    [](auto const& value) {
      return to_string(value);
    },
  };
  for (auto const& [key, value] : options) {
    if (auto err = set_conf_option(conf, key, match(value, stringify)); err) {
      return err;
    }
  }
  return {};
}

/// Sets one callback pointer on a librdkafka conf object.
template <class Callback>
auto set_conf_callback(RdKafka::Conf& conf, std::string_view key,
                       Callback* callback) -> caf::error {
  auto errstr = std::string{};
  auto result = conf.set(std::string{key}, callback, errstr);
  if (result != RdKafka::Conf::ConfResult::CONF_OK) {
    return caf::make_error(ec::unspecified,
                           fmt::format("failed to set {}: {}", key, errstr));
  }
  return {};
}

/// Sets one typed option and emits a diagnostic on failure.
auto set_conf_or_emit(RdKafka::Conf& conf, std::string const& key,
                      std::string const& value, location loc,
                      diagnostic_handler& dh) -> void {
  if (auto err = set_conf_option(conf, key, value); err) {
    diagnostic::error("failed to set librdkafka option {}={}: {}", key, value,
                      err)
      .primary(loc)
      .emit(dh);
  }
}

} // namespace

auto kafka_conf_value(RdKafka::Conf const* conf, std::string_view key)
  -> std::string {
  if (conf == nullptr) {
    return "<unknown>";
  }
  auto value = std::string{};
  if (conf->get(std::string{key}, value) != RdKafka::Conf::ConfResult::CONF_OK
      or value.empty()) {
    return "<unset>";
  }
  return value;
}

auto add_kafka_connection_diagnostic_notes(diagnostic_builder out,
                                           RdKafka::Conf const* conf)
  -> diagnostic_builder {
  out = std::move(out).note("bootstrap.servers={}",
                            kafka_conf_value(conf, "bootstrap.servers"));
  out = std::move(out).note("security.protocol={}",
                            kafka_conf_value(conf, "security.protocol"));
  out = std::move(out).note("sasl.mechanism={}",
                            kafka_conf_value(conf, "sasl.mechanism"));
  out
    = std::move(out).note("client.id={}", kafka_conf_value(conf, "client.id"));
  return out;
}

auto add_kafka_aws_iam_diagnostic_notes(
  diagnostic_builder out, Option<resolved_aws_credentials> const& credentials)
  -> diagnostic_builder {
  if (not credentials) {
    return out;
  }
  auto const region = credentials->region.empty()
                        ? std::string_view{"<unset>"}
                        : std::string_view{credentials->region};
  out = std::move(out).note("aws_iam.mode={}", aws_iam_mode(credentials));
  out = std::move(out).note("aws_iam.region={}", region);
  if (not credentials->profile.empty()) {
    out = std::move(out).note("aws_iam.profile={}", credentials->profile);
  }
  if (not credentials->role.empty()) {
    out = std::move(out).note("aws_iam.assume_role={}", credentials->role);
  }
  return out;
}

auto make_consumer_configuration(record const& options,
                                 Option<aws_iam_options> aws,
                                 Option<resolved_aws_credentials> creds,
                                 int64_t offset, diagnostic_handler& dh)
  -> caf::expected<consumer_configuration> {
  auto cfg = consumer_configuration{};
  cfg.conf = std::shared_ptr<RdKafka::Conf>{
    RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL),
  };
  TENZIR_ASSERT(cfg.conf, "RdKafka::Conf::create");

  if (auto err = apply_record_options(*cfg.conf, options); err) {
    return err;
  }

  cfg.event_callback = std::make_shared<error_event_callback>(dh);
  if (auto err
      = set_conf_callback(*cfg.conf, "event_cb", cfg.event_callback.get());
      err) {
    return err;
  }

  cfg.assignment_generation = std::make_shared<Atomic<uint64_t>>(0);
  cfg.assignment_mutex = std::make_shared<std::mutex>();
  cfg.last_assignment_change
    = std::make_shared<Atomic<AssignmentChange>>(AssignmentChange::assigned);
  cfg.revoke_generation = std::make_shared<Atomic<uint64_t>>(0);
  cfg.pause_requested = std::make_shared<Atomic<bool>>(false);
  cfg.committed_partitions = std::make_shared<committed_partition_set>();
  cfg.rebalance_callback = std::make_shared<rebalance_callback>(
    offset, cfg.assignment_generation, cfg.assignment_mutex,
    cfg.last_assignment_change, cfg.revoke_generation, cfg.pause_requested,
    cfg.committed_partitions);
  if (auto err = set_conf_callback(*cfg.conf, "rebalance_cb",
                                   cfg.rebalance_callback.get());
      err) {
    return err;
  }

  if (aws) {
    cfg.oauth_callback = std::make_shared<aws_iam_refresh_callback>(
      std::move(*aws), std::move(creds), dh);
    if (auto err = set_conf_callback(*cfg.conf, "oauthbearer_token_refresh_cb",
                                     cfg.oauth_callback.get());
        err) {
      return err;
    }
    auto errstr = std::string{};
    // Prefer servicing OAUTH refresh callbacks on librdkafka's background
    // thread. This keeps metadata/bootstrap calls from depending on manual
    // `poll()` progress. We still keep poll-based servicing as a fallback.
    auto queue_result = cfg.conf->enable_sasl_queue(true, errstr);
    if (queue_result == RdKafka::Conf::ConfResult::CONF_OK) {
      cfg.oauth_sasl_queue_enabled = true;
    } else {
      cfg.oauth_background_setup_note
        = fmt::format("enable_sasl_queue(true) failed: {}",
                      errstr.empty() ? std::string{"<no detail>"} : errstr);
    }
  }

  return cfg;
}

namespace {

/// Counts each message the brokers acknowledged.
class delivery_counter final : public RdKafka::DeliveryReportCb {
public:
  delivery_counter(MetricsCounter bytes, MetricsCounter events,
                   DeliveryMeters meters)
    : bytes_{std::move(bytes)},
      events_{std::move(events)},
      meters_{std::move(meters)} {
  }

  auto dr_cb(RdKafka::Message& message) -> void override {
    if (message.err() != RdKafka::ERR_NO_ERROR) {
      return;
    }
    bytes_.add(message.len());
    events_.add(1);
    meters_.egress_events.add(1);
    meters_.egress_bytes.add(message.len());
    meters_.transport_bytes_out.add(message.len());
  }

private:
  MetricsCounter bytes_;
  MetricsCounter events_;
  DeliveryMeters meters_;
};

} // namespace

auto count_deliveries(producer_configuration& cfg, MetricsCounter bytes,
                      MetricsCounter events, DeliveryMeters meters)
  -> caf::expected<void> {
  TENZIR_ASSERT(cfg.conf);
  // Successful deliveries are what counts, so librdkafka has to report them
  // even if the user asked for error reports only. Nothing else listens.
  auto errstr = std::string{};
  if (cfg.conf->set("delivery.report.only.error", "false", errstr)
      != RdKafka::Conf::CONF_OK) {
    return caf::make_error(
      ec::unspecified,
      fmt::format("failed to set delivery.report.only.error: {}", errstr));
  }
  cfg.delivery_callback = std::make_shared<delivery_counter>(
    std::move(bytes), std::move(events), std::move(meters));
  if (auto err
      = set_conf_callback(*cfg.conf, "dr_cb", cfg.delivery_callback.get());
      err) {
    return err;
  }
  return {};
}

auto make_producer_configuration(record const& options,
                                 Option<aws_iam_options> aws,
                                 Option<resolved_aws_credentials> creds,
                                 diagnostic_handler& dh)
  -> caf::expected<producer_configuration> {
  auto cfg = producer_configuration{};
  cfg.conf = std::shared_ptr<RdKafka::Conf>{
    RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL),
  };
  TENZIR_ASSERT(cfg.conf, "RdKafka::Conf::create");

  if (auto err = apply_record_options(*cfg.conf, options); err) {
    return err;
  }

  cfg.event_callback = std::make_shared<error_event_callback>(dh);
  if (auto err
      = set_conf_callback(*cfg.conf, "event_cb", cfg.event_callback.get());
      err) {
    return err;
  }

  if (aws) {
    cfg.oauth_callback = std::make_shared<aws_iam_refresh_callback>(
      std::move(*aws), std::move(creds), dh);
    if (auto err = set_conf_callback(*cfg.conf, "oauthbearer_token_refresh_cb",
                                     cfg.oauth_callback.get());
        err) {
      return err;
    }
  }

  return cfg;
}

auto configure_conf(std::shared_ptr<RdKafka::Conf> const& conf,
                    located<nova::Record> const& options,
                    diagnostic_handler& dh) -> failure_or<void> {
  TENZIR_ASSERT(conf);
  for (auto const& [key, value] : options.inner) {
    if (auto const* secret = try_as<nova::Secret>(&value)) {
      TRY(auto str,
          nova::reveal_string(*secret, "options." + key, options.source, dh));
      set_conf_or_emit(*conf, key, str, options.source, dh);
      continue;
    }
    match(
      nova::materialize_legacy(value),
      [&](concepts::arithmetic auto const& v) {
        set_conf_or_emit(*conf, key, fmt::to_string(v), options.source, dh);
      },
      [&](std::string const& s) {
        set_conf_or_emit(*conf, key, s, options.source, dh);
      },
      [](auto const&) {
        // Validated by `evaluate_options()`.
        TENZIR_UNREACHABLE();
      });
  }
  return {};
}

auto configure_consumer(consumer_configuration& cfg,
                        located<nova::Record> const& options,
                        diagnostic_handler& dh) -> failure_or<void> {
  return configure_conf(cfg.conf, options, dh);
}

auto configure_producer(producer_configuration& cfg,
                        located<nova::Record> const& options,
                        diagnostic_handler& dh) -> failure_or<void> {
  return configure_conf(cfg.conf, options, dh);
}

} // namespace tenzir::plugins::kafka
