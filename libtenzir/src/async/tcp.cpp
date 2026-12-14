//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async/tcp.hpp"

#include "tenzir/async/stream.hpp"
#include "tenzir/async/tls.hpp"

#include <folly/SocketAddress.h>
#include <folly/io/async/AsyncSocketException.h>
#include <folly/io/coro/Transport.h>

#include <algorithm>

namespace tenzir {

auto read_tcp_chunk(folly::coro::Transport& transport, size_t buffer_size,
                    std::chrono::milliseconds timeout)
  -> Task<Option<chunk_ptr>> {
  co_return co_await read_stream_chunk(transport, buffer_size, timeout);
}

auto connect_tcp_client(folly::EventBase* evb,
                        folly::SocketAddress const& address,
                        std::chrono::milliseconds timeout,
                        std::shared_ptr<folly::SSLContext> ssl_context,
                        std::string hostname) -> Task<folly::coro::Transport> {
  return connect_tcp_client(evb, std::span{&address, 1}, timeout,
                            std::move(ssl_context), std::move(hostname));
}

auto connect_tcp_client(folly::EventBase* evb,
                        std::span<folly::SocketAddress const> addresses,
                        std::chrono::milliseconds timeout,
                        std::shared_ptr<folly::SSLContext> ssl_context,
                        std::string hostname) -> Task<folly::coro::Transport> {
  TENZIR_ASSERT(not addresses.empty());
  auto const deadline = std::chrono::steady_clock::now() + timeout;
  auto transport = Option<folly::coro::Transport>{};
  while (true) {
    auto const remaining = std::chrono::ceil<std::chrono::milliseconds>(
      deadline - std::chrono::steady_clock::now());
    auto const budget = std::max(std::chrono::milliseconds{1},
                                 remaining / std::ssize(addresses));
    try {
      transport = co_await folly::coro::co_withExecutor(
        evb, folly::coro::Transport::newConnectedSocket(evb, addresses.front(),
                                                        budget));
      break;
    } catch (folly::AsyncSocketException const&) {
      if (addresses.size() == 1
          or std::chrono::steady_clock::now() >= deadline) {
        throw;
      }
      addresses = addresses.subspan(1);
    }
  }
  if (not ssl_context) {
    co_return std::move(*transport);
  }
  co_return co_await upgrade_transport_to_tls_client(
    std::move(*transport), std::move(ssl_context), std::move(hostname));
}

} // namespace tenzir
