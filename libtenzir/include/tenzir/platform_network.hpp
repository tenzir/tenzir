// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <tenzir/option.hpp>

#include <curl/curl.h>

#include <string>
#include <string_view>

namespace tenzir::curl {
class easy;
} // namespace tenzir::curl

namespace tenzir {

/// How a deployment reaches the platform: discovery, the API, the gateway
/// tunnel, the ad-hoc result stream, logs, and secrets.
///
/// A deployment takes it from the environment it was started with and from
/// nothing else, so that what a configuration sets cannot cut the deployment
/// off from the platform that would deliver a fix. Each setting is applied
/// explicitly, because libcurl and OpenSSL otherwise read the proxy and the CA
/// bundle from the environment of the moment.
///
/// It is here, rather than with the deployment, because the platform clients
/// that apply it are: platform discovery and the API transport.
struct PlatformNetwork {
  /// The proxy for `http://` URLs, if any.
  Option<std::string> http_proxy;
  /// The proxy for `https://` URLs, if any.
  Option<std::string> https_proxy;
  /// What to reach without a proxy, separated by commas, besides the loopback
  /// addresses.
  Option<std::string> no_proxy;
  /// The CA bundle that the platform's certificate is verified against.
  Option<std::string> cacert;
  /// The client certificate and its key, for a platform that asks for one.
  Option<std::string> certfile;
  Option<std::string> keyfile;
  bool skip_peer_verification = false;
  /// Such as `1.2`.
  Option<std::string> tls_min_version;
  /// An OpenSSL cipher list.
  Option<std::string> tls_ciphers;
};

/// The platform network of this process, once a deployment set it.
auto platform_network() -> Option<PlatformNetwork>;

/// Sets the platform network of this process, before anything reaches the
/// platform.
auto set_platform_network(Option<PlatformNetwork> network) -> void;

/// Prepares `handle` for a request to `url` on the platform: the proxy, what
/// bypasses it, and TLS. With a platform network set, nothing is left to the
/// environment, including the absence of a proxy. Without one, only the
/// loopback addresses bypass whatever proxy the environment names.
auto apply_platform_network(curl::easy& handle, std::string_view url) -> void;
auto apply_platform_network(CURL* handle, std::string_view url) -> void;

} // namespace tenzir
