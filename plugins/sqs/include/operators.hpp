//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <tenzir/async.hpp>
#include <tenzir/fwd.hpp>
#include <tenzir/nova/eval.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/pipeline_metrics.hpp>
#include <tenzir/startup_argument.hpp>
#include <tenzir/tql2/ast.hpp>

#include <cstddef>
#include <memory>
#include <span>

#include "async_sqs_queue.hpp"

namespace tenzir::plugins::sqs {

using namespace std::chrono_literals;

/// The default duration to wait for messages when polling a queue.
constexpr auto default_poll_time = 3s;
static_assert(default_poll_time >= 1s and default_poll_time <= 20s);

struct FromSqsArgs {
  located<std::string> queue;
  bool keep_messages = false;
  Option<located<uint64_t>> batch_size;
  Option<located<duration>> poll_time;
  Option<located<duration>> visibility_timeout;
  Option<located<std::string>> aws_region;
  Option<StartupArgument<nova::Record>> aws_iam;
  location operator_location;
};

struct ToSqsArgs {
  located<std::string> queue;
  ast::expression message;
  Option<located<std::string>> aws_region;
  Option<StartupArgument<nova::Record>> aws_iam;
  location operator_location;
};

/// Returns the default `message=` expression used by `to_amazon_sqs`
/// (`print_ndjson(this)`).
auto default_to_amazon_sqs_message_expression() -> ast::expression;

/// Receives messages from SQS for `from_amazon_sqs`, independent of the event
/// representation.
class SqsReceiver {
public:
  auto start(FromSqsArgs const& args, OpCtx& ctx) -> Task<void>;

  /// Receives the next batch of messages as `Aws::Vector<Message>`.
  auto receive() const -> Task<Any>;

  /// Accounts for the bytes of the received `messages`.
  auto count_bytes(Aws::Vector<Aws::SQS::Model::Message> const& messages)
    -> void;

  /// Accounts for `count` emitted events.
  auto count_events(uint64_t count) -> void;

  /// Deletes `messages` from the queue, unless the messages should be kept.
  auto acknowledge(Aws::Vector<Aws::SQS::Model::Message> const& messages,
                   OpCtx& ctx) -> Task<void>;

private:
  size_t batch_size_ = 1;
  std::chrono::seconds poll_time_ = default_poll_time;
  Option<std::chrono::seconds> visibility_timeout_;
  bool keep_messages_ = false;
  std::shared_ptr<AsyncSqsQueue> queue_;
  MetricsCounter bytes_read_counter_;
  MetricsCounter events_read_counter_;
};

/// Sends messages to SQS for `to_amazon_sqs`, independent of the event
/// representation.
class SqsSender {
public:
  auto start(ToSqsArgs const& args, OpCtx& ctx) -> Task<void>;

  /// Returns whether the queue is ready to send messages.
  auto ready() const -> bool;

  /// Sends one message.
  auto send(std::span<std::byte const> bytes) -> Task<void>;

private:
  std::shared_ptr<AsyncSqsQueue> queue_;
  MetricsCounter bytes_write_counter_;
  MetricsCounter events_write_counter_;
};

class FromSqs final : public Operator<void, table_slice> {
public:
  explicit FromSqs(FromSqsArgs args);

  auto start(OpCtx& ctx) -> Task<void> override;
  auto await_task(diagnostic_handler& dh) const -> Task<Any> override;
  auto process_task(Any result, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override;

private:
  FromSqsArgs args_;
  SqsReceiver receiver_;
};

class FromSqsEvents final : public Operator<void, nova::Events> {
public:
  explicit FromSqsEvents(FromSqsArgs args);

  auto start(OpCtx& ctx) -> Task<void> override;
  auto await_task(diagnostic_handler& dh) const -> Task<Any> override;
  auto process_task(Any result, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override;

private:
  FromSqsArgs args_;
  SqsReceiver receiver_;
  Meter ingress_bytes_;
  Meter transport_bytes_in_;
  Meter ingress_events_;
};

class ToSqs final : public Operator<table_slice, void> {
public:
  explicit ToSqs(ToSqsArgs args);

  auto start(OpCtx& ctx) -> Task<void> override;
  auto process(table_slice input, OpCtx& ctx) -> Task<void> override;
  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> override;

private:
  ToSqsArgs args_;
  SqsSender sender_;
};

class ToSqsEvents final : public Operator<nova::Events, void> {
public:
  explicit ToSqsEvents(ToSqsArgs args);

  auto start(OpCtx& ctx) -> Task<void> override;
  auto process(nova::Events input, OpCtx& ctx) -> Task<void> override;
  auto finalize(OpCtx& ctx) -> Task<FinalizeBehavior> override;

private:
  ToSqsArgs args_;
  SqsSender sender_;
  Option<nova::Evaluator> message_;
  Meter egress_events_;
  Meter egress_bytes_;
  Meter transport_bytes_out_;
};

} // namespace tenzir::plugins::sqs
