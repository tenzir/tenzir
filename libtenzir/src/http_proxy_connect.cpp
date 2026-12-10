//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/http_proxy_connect.hpp"

#include "tenzir/concept/parseable/tenzir/ip.hpp"
#include "tenzir/concept/parseable/to.hpp"
#include "tenzir/detail/base64.hpp"
#include "tenzir/http.hpp"
#include "tenzir/http_pool.hpp"
#include "tenzir/ip.hpp"
#include "tenzir/proxy_settings.hpp"
#include "tenzir/ref.hpp"
#include "tenzir/tls_options.hpp"

#include <fmt/format.h>
#include <folly/ScopeGuard.h>
#include <folly/SocketAddress.h>
#include <folly/io/async/EventBase.h>
#include <proxygen/lib/http/HTTPHeaders.h>
#include <proxygen/lib/http/coro/client/CoroDNSResolver.h>
#include <proxygen/lib/http/coro/client/HTTPClient.h>
#include <proxygen/lib/utils/URL.h>

#include <stdexcept>

namespace tenzir {

namespace {

auto make_proxy_authorization_value(proxy_url const& proxy)
  -> Option<std::string> {
  if (not proxy.username) {
    return {};
  }
  auto credentials = fmt::format(
    "{}:{}", *proxy.username,
    proxy.password ? std::string_view{*proxy.password} : std::string_view{});
  return fmt::format("Basic {}", detail::base64::encode(credentials));
}

auto make_connect_headers(proxy_url const& proxy)
  -> proxygen::coro::HTTPCoroConnector::ProxyParameters::ConnectHeaderMap {
  auto headers
    = proxygen::coro::HTTPCoroConnector::ProxyParameters::ConnectHeaderMap{};
  if (auto authorization = make_proxy_authorization_value(proxy)) {
    headers.emplace("Proxy-Authorization", *authorization);
  }
  return headers;
}

auto format_authority(std::string_view host, uint16_t port) -> std::string {
  auto unbracketed_host = host;
  if (unbracketed_host.size() >= 2 and unbracketed_host.front() == '['
      and unbracketed_host.back() == ']') {
    unbracketed_host.remove_prefix(1);
    unbracketed_host.remove_suffix(1);
  }
  if (auto address = to<ip>(std::string{unbracketed_host});
      address and address->is_v6()) {
    return fmt::format("[{}]:{}", unbracketed_host, port);
  }
  return fmt::format("{}:{}", unbracketed_host, port);
}

} // namespace

auto open_http_proxy_session(
  folly::EventBase& evb, std::string host, uint16_t port,
  Option<proxy_url> proxy,
  std::shared_ptr<folly::SSLContext const> proxy_ssl_context,
  proxygen::coro::HTTPCoroConnector::ConnectionParams direct_conn_params,
  proxygen::coro::HTTPCoroConnector::SessionParams session_params,
  std::chrono::milliseconds connect_timeout, bool target_is_secure)
  -> folly::coro::Task<HttpProxySession> {
  direct_conn_params.serverName
    = http::tls_server_name(direct_conn_params.serverName);
  if (not proxy) {
    // Direct path: resolve the target host and connect to it.
    auto addresses = co_await proxygen::coro::CoroDNSResolver::resolveHost(
      &evb, host, connect_timeout);
    auto server_addr = std::move(addresses.primary);
    server_addr.setPort(port);
    auto session = co_await proxygen::coro::HTTPCoroConnector::connect(
      &evb, std::move(server_addr), connect_timeout,
      std::move(direct_conn_params), std::move(session_params));
    co_return HttpProxySession{
      .session = std::move(session),
      .context = {
        .target_form = HttpRequestTargetForm::origin,
        .proxy = None{},
      },
    };
  }
  // Step 1: resolve and connect to the proxy itself. When the proxy
  // URL scheme is `https`, the connection to the proxy is TLS-wrapped
  // before any CONNECT request is sent. The CONNECT tunnel then
  // double-wraps with the target's own TLS if `direct_conn_params`
  // requested it.
  // With a context of the caller's, Proxygen's default one is not built.
  auto proxy_secure = proxy->scheme == "https" and not proxy_ssl_context
                        ? proxygen::coro::HTTPClient::SecureTransportImpl::TLS
                        : proxygen::coro::HTTPClient::SecureTransportImpl::NONE;
  if (proxy_secure == proxygen::coro::HTTPClient::SecureTransportImpl::TLS) {
    http::ensure_default_ca_paths();
  }
  auto proxy_addresses = co_await proxygen::coro::CoroDNSResolver::resolveHost(
    &evb, proxy->host, connect_timeout);
  auto proxy_addr = std::move(proxy_addresses.primary);
  proxy_addr.setPort(proxy->port);
  auto proxy_conn_params
    = proxygen::coro::HTTPClient::getConnParams(proxy_secure, proxy->host);
  if (proxy->scheme == "https" and proxy_ssl_context) {
    // The caller's context, which expects the proxy's name already.
    proxy_conn_params.sslContext = std::move(proxy_ssl_context);
    proxy_conn_params.serverName = proxy->host;
  } else if (proxy_conn_params.sslContext) {
    if (not set_expected_peer_name(*proxy_conn_params.sslContext,
                                   proxy->host)) {
      co_yield folly::coro::co_error(std::runtime_error{
        fmt::format("invalid TLS server name `{}`", proxy->host)});
    }
    record_peer_verification(*proxy_conn_params.sslContext, TlsPeer::proxy);
  }
  proxy_conn_params.serverName
    = http::tls_server_name(proxy_conn_params.serverName);
  // Without a tunnel, the requests go over the session to the proxy, so it
  // takes the caller's session parameters.
  auto connected = co_await folly::coro::co_awaitTry(
    proxygen::coro::HTTPCoroConnector::connect(
      &evb, std::move(proxy_addr), connect_timeout,
      std::move(proxy_conn_params),
      target_is_secure
        ? proxygen::coro::HTTPCoroConnector::defaultSessionParams()
        : session_params));
  if (connected.hasException()) {
    // Name the proxy certificate that failed verification instead of
    // reporting a generic connection failure that callers would retry.
    if (auto error = describe_tls_verification_error(
          connected.exception(), host, std::string_view{proxy->host})) {
      co_yield folly::coro::co_error(TlsVerificationError{std::move(*error)});
    }
    co_yield folly::coro::co_error(std::move(connected.exception()));
  }
  auto proxy_session = std::move(*connected);
  if (not target_is_secure) {
    co_return HttpProxySession{
      .session = std::move(proxy_session),
      .context = {
        .target_form = HttpRequestTargetForm::absolute,
        .proxy = proxy,
      },
    };
  }
  // Step 2: CONNECT to the target through the proxy session. The resulting
  // tunnelled session owns its own transport, so the proxy session is consumed
  // (connectUnique = true).
  auto reservation = proxy_session->reserveRequest();
  if (reservation.hasException()) {
    co_yield folly::coro::co_error(std::move(reservation.exception()));
  }
  auto authority = format_authority(host, port);
  // `direct_conn_params` carries the TLS settings for the *target*;
  // pass them as-is so the CONNECT tunnel TLS-wraps the inner stream
  // when the target itself is HTTPS.
  auto session = co_await proxygen::coro::HTTPCoroConnector::proxyConnect(
    std::move(proxy_session), std::move(*reservation),
    {
      .authority = std::move(authority),
      .connectUnique = true,
      .connectHeaders = make_connect_headers(*proxy),
    },
    connect_timeout, std::move(direct_conn_params), std::move(session_params));
  co_return HttpProxySession{
    .session = std::move(session),
    .context = {
      .target_form = HttpRequestTargetForm::origin,
      .proxy = None{},
    },
  };
}

struct HttpProxyRequest::State {
  State(proxygen::coro::HTTPCoroSession& session,
        proxygen::coro::HTTPCoroSession::RequestReservation reservation,
        proxygen::coro::HTTPSessionContextPtr holder)
    : session{session},
      reservation{std::move(reservation)},
      holder{std::move(holder)} {
  }
  ~State() {
    if (holder) {
      holder->initiateDrain();
    }
  }
  Ref<proxygen::coro::HTTPCoroSession> session;
  proxygen::coro::HTTPCoroSession::RequestReservation reservation;
  proxygen::coro::HTTPSessionContextPtr holder;
};

HttpProxyRequest::HttpProxyRequest() = default;
HttpProxyRequest::~HttpProxyRequest() = default;
HttpProxyRequest::HttpProxyRequest(HttpProxyRequest&&) noexcept = default;
auto HttpProxyRequest::operator=(HttpProxyRequest&&) noexcept
  -> HttpProxyRequest& = default;

HttpProxyRequest::HttpProxyRequest(Box<State> state,
                                   HttpProxyRequestContext context)
  : state_{std::move(state)}, context_{context} {
}

auto HttpProxyRequest::target_form() const -> HttpRequestTargetForm {
  return context_.target_form;
}

auto HttpProxyRequest::proxy() const -> Option<proxy_url> {
  return context_.proxy;
}

auto HttpProxyRequest::send(proxygen::coro::HTTPSourceHolder source,
                            proxygen::coro::HTTPSourceReader reader,
                            std::chrono::milliseconds timeout)
  -> folly::coro::Task<void> {
  co_await proxygen::coro::HTTPClient::request(
    proxygen::coro::CoroSessionHandle{&state_->session.get()},
    std::move(state_->reservation), std::move(source), std::move(reader),
    timeout);
}

auto make_http_proxy_request(
  folly::EventBase& evb, std::string host, uint16_t port,
  proxygen::coro::HTTPCoroConnector::ConnectionParams direct_conn_params,
  proxygen::coro::HTTPCoroConnector::SessionParams session_params,
  std::chrono::milliseconds connect_timeout, bool target_is_secure)
  -> folly::coro::Task<HttpProxyRequest> {
  auto proxy = proxy_for_target(target_is_secure ? "https" : "http", host);
  auto connection = co_await open_http_proxy_session(
    evb, std::move(host), port, std::move(proxy), nullptr,
    std::move(direct_conn_params), std::move(session_params), connect_timeout,
    target_is_secure);
  auto& session = *connection.session.get();
  auto holder = session.acquireKeepAlive();
  auto moved_to_request = false;
  SCOPE_EXIT {
    if (not moved_to_request) {
      if (holder) {
        holder->initiateDrain();
      }
    }
  };
  auto reservation = session.reserveRequest();
  if (reservation.hasException()) {
    co_yield folly::coro::co_error(std::move(reservation.exception()));
  }
  auto state = Box<HttpProxyRequest::State>{
    std::in_place,
    session,
    std::move(*reservation),
    std::move(holder),
  };
  moved_to_request = true;
  co_return HttpProxyRequest{std::move(state), connection.context};
}

auto make_proxy_request_target(proxygen::URL const& url,
                               HttpRequestTargetForm target_form)
  -> std::string {
  if (target_form == HttpRequestTargetForm::absolute) {
    return url.getUrl();
  }
  return url.makeRelativeURL();
}

auto make_proxy_request_target(proxygen::URL const& url,
                               std::string_view origin_form,
                               HttpRequestTargetForm target_form)
  -> std::string {
  if (target_form != HttpRequestTargetForm::absolute) {
    return std::string{origin_form};
  }
  if (origin_form.empty()) {
    origin_form = "/";
  }
  if (origin_form.front() != '/') {
    return fmt::format("{}://{}/{}", url.getScheme(),
                       format_authority(url.getHost(), url.getPort()),
                       origin_form);
  }
  return fmt::format("{}://{}{}", url.getScheme(),
                     format_authority(url.getHost(), url.getPort()),
                     origin_form);
}

auto add_forward_proxy_authorization(proxygen::HTTPHeaders& headers,
                                     HttpRequestTargetForm target_form,
                                     Option<proxy_url> const& proxy) -> void {
  if (target_form != HttpRequestTargetForm::absolute or not proxy) {
    return;
  }
  if (auto authorization = make_proxy_authorization_value(*proxy)) {
    headers.set("Proxy-Authorization", *authorization);
  }
}

} // namespace tenzir
