//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/async/task.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/option.hpp"

#include <chrono>
#include <cstddef>
#include <memory>
#include <span>
#include <string>

namespace folly {
class EventBase;
class SSLContext;
class SocketAddress;

namespace coro {
class Transport;
} // namespace coro
} // namespace folly

namespace tenzir {

auto read_tcp_chunk(folly::coro::Transport& transport, size_t buffer_size,
                    std::chrono::milliseconds timeout)
  -> Task<Option<chunk_ptr>>;

auto connect_tcp_client(folly::EventBase* evb,
                        folly::SocketAddress const& address,
                        std::chrono::milliseconds timeout,
                        std::shared_ptr<folly::SSLContext> ssl_context = {},
                        std::string hostname = {})
  -> Task<folly::coro::Transport>;

/// Try the resolved addresses within a single connection budget. Only
/// negotiate TLS after establishing a TCP connection.
auto connect_tcp_client(folly::EventBase* evb,
                        std::span<folly::SocketAddress const> addresses,
                        std::chrono::milliseconds timeout,
                        std::shared_ptr<folly::SSLContext> ssl_context = {},
                        std::string hostname = {})
  -> Task<folly::coro::Transport>;

} // namespace tenzir
