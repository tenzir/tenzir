//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/arc.hpp"
#include "tenzir/option.hpp"
#include "tenzir/result.hpp"
#include "tenzir/storage/error.hpp"
#include "tenzir/storage/object_store.hpp"
#include "tenzir/storage/types.hpp"
#include "tenzir/variant.hpp"

#include <chrono>
#include <memory>
#include <string>
#include <string_view>

namespace Aws::Auth {
class AWSCredentialsProvider;
} // namespace Aws::Auth

namespace tenzir::storage {

struct S3DefaultCredentials {};
struct S3AnonymousCredentials {};

struct S3StaticCredentials {
  std::string access_key_id;
  std::string secret_access_key;
  Option<std::string> session_token = None{};
};

struct S3ProviderCredentials {
  std::shared_ptr<Aws::Auth::AWSCredentialsProvider> provider;
};

using S3Credentials = variant<S3DefaultCredentials, S3AnonymousCredentials,
                              S3StaticCredentials, S3ProviderCredentials>;

/// Plain resolved configuration for S3Client.
struct S3Config {
  Option<std::string> region = None{};
  Option<std::string> endpoint = None{};
  /// When None, defaults to path-style (false) for custom endpoints and
  /// virtual-hosted style (true) for standard AWS S3 endpoints.
  Option<bool> use_virtual_addressing = None{};
  S3Credentials credentials = S3DefaultCredentials{};
  std::chrono::milliseconds connect_timeout{std::chrono::seconds{10}};
  /// Finite upper bound applied via httpRequestTimeoutMs so a silent peer
  /// cannot pin a blocking worker indefinitely. Non-positive values fall back
  /// to 60s. Per-call CallOptions::deadline is also enforced via
  /// SetContinueRequestHandler and AsyncObjectStore timeouts.
  std::chrono::milliseconds request_timeout{std::chrono::seconds{60}};
  Option<ProxyConfig> proxy = None{};
  bool use_process_proxy = true;
  TlsConfig tls{};
  /// Probes HTTP 403 on head/get via ListObjectsV2(prefix=key, max=1) to
  /// distinguish missing keys from true access denial under prefix-scoped IAM
  /// policies.
  bool disambiguate_403_via_list = true;
  /// When None, defaults to true if endpoint is set so custom S3 stores do not
  /// reject default CRC32 trailing checksums.
  Option<bool> checksum_when_required = None{};
};

/// Service-level native AWS S3 client sharing one SDK client, credential
/// provider, and connection pool across all bucket views.
class S3Client final : public ObjectStoreClient {
public:
  static auto make(S3Config config) -> Result<Arc<S3Client const>, Error>;

  S3Client(S3Client const&) = delete;
  auto operator=(S3Client const&) -> S3Client& = delete;
  S3Client(S3Client&&) = delete;
  auto operator=(S3Client&&) -> S3Client& = delete;
  ~S3Client() override;

  auto provider() const -> Provider override;

  /// Returns a lightweight, thread-safe bucket view sharing this client.
  auto bucket(std::string name) const -> Arc<ObjectStore const> override;

  /// Copies an object across or within buckets using S3 server-side copy.
  auto copy(std::string_view src_bucket, std::string_view src_key,
            std::string_view dst_bucket, std::string_view dst_key,
            CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error> override;

private:
  struct State;

  explicit S3Client(Arc<State const> state);

  Arc<State const> state_;
};

} // namespace tenzir::storage
