//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/detail/ca_bundle.hpp"

#include <openssl/x509.h>

#include <array>
#include <cstdlib>
#include <filesystem>
#include <string_view>
#include <system_error>

namespace tenzir::detail {

auto default_ca_bundle() -> Option<std::string> {
  auto is_usable = [](char const* path) -> bool {
    if (path == nullptr or *path == '\0'
        or std::string_view{path} == "/no-cert-file.crt") {
      return false;
    }
    auto ec = std::error_code{};
    return std::filesystem::is_regular_file(path, ec) and not ec;
  };
  for (auto const* candidate : std::array<char const*, 6>{
         // NOLINTNEXTLINE(concurrency-mt-unsafe)
         std::getenv("NIX_SSL_CERT_FILE"),
         X509_get_default_cert_file(),
         "/etc/ssl/certs/ca-certificates.crt",
         "/etc/ssl/certs/ca-bundle.crt",
         "/etc/pki/tls/certs/ca-bundle.crt",
         "/etc/ssl/cert.pem",
       }) {
    if (is_usable(candidate)) {
      return std::string{candidate};
    }
  }
  return None{};
}

} // namespace tenzir::detail
