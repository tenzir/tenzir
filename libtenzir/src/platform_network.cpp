// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/curl.hpp>
#include <tenzir/platform_network.hpp>
#include <tenzir/tls_options.hpp>

#include <fmt/format.h>

#include <mutex>
#include <string>

namespace tenzir {

namespace {

auto mutex() -> std::mutex& {
  static auto result = std::mutex{};
  return result;
}

auto stored() -> Option<PlatformNetwork>& {
  static auto result = Option<PlatformNetwork>{};
  return result;
}

/// The addresses that never go through a proxy, whatever is configured.
constexpr auto loopback = std::string_view{"localhost,127.0.0.0/8,::1"};

/// Applies the platform network with `set`, which takes a curl option and a
/// `long` or a `std::string`.
template <class Set>
auto apply(Set set, std::string_view url) -> void {
  auto network = platform_network();
  auto no_proxy = std::string{loopback};
  if (network and network->no_proxy and not network->no_proxy->empty()) {
    no_proxy += ',';
    no_proxy += *network->no_proxy;
  }
  set(CURLOPT_NOPROXY, no_proxy);
  if (not network) {
    return;
  }
  auto const secure = url.starts_with("https://") or url.starts_with("wss://");
  auto const& proxy = secure ? network->https_proxy : network->http_proxy;
  // An empty proxy is no proxy, and keeps curl from looking for one in the
  // environment.
  set(CURLOPT_PROXY, proxy ? *proxy : std::string{});
  if (network->cacert) {
    set(CURLOPT_CAINFO, *network->cacert);
    set(CURLOPT_PROXY_CAINFO, *network->cacert);
  }
  if (network->certfile) {
    set(CURLOPT_SSLCERT, *network->certfile);
  }
  if (network->keyfile) {
    set(CURLOPT_SSLKEY, *network->keyfile);
  }
  set(CURLOPT_SSL_VERIFYPEER, network->skip_peer_verification ? 0L : 1L);
  set(CURLOPT_SSL_VERIFYHOST, network->skip_peer_verification ? 0L : 2L);
  if (network->tls_min_version) {
    // Checked when the deployment read it.
    if (auto version = parse_curl_tls_version(*network->tls_min_version)) {
      set(CURLOPT_SSLVERSION, *version);
    }
  }
  if (network->tls_ciphers) {
    set(CURLOPT_SSL_CIPHER_LIST, *network->tls_ciphers);
  }
}

} // namespace

auto platform_network() -> Option<PlatformNetwork> {
  auto lock = std::scoped_lock{mutex()};
  return stored();
}

auto set_platform_network(Option<PlatformNetwork> network) -> void {
  auto lock = std::scoped_lock{mutex()};
  stored() = std::move(network);
}

auto apply_platform_network(curl::easy& handle, std::string_view url) -> void {
  apply(
    [&]<class T>(CURLoption option, T const& value) {
      if constexpr (std::same_as<T, long>) {
        std::ignore = handle.set(option, value);
      } else {
        std::ignore = handle.set(option, std::string_view{value});
      }
    },
    url);
}

auto apply_platform_network(CURL* handle, std::string_view url) -> void {
  apply(
    [&]<class T>(CURLoption option, T const& value) {
      if constexpr (std::same_as<T, long>) {
        curl_easy_setopt(handle, option, value);
      } else {
        curl_easy_setopt(handle, option, value.c_str());
      }
    },
    url);
}

} // namespace tenzir
