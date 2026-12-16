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
#include "tenzir/time.hpp"
#include "tenzir/variant.hpp"

#include <chrono>
#include <functional>
#include <string>
#include <string_view>

namespace tenzir::storage {

struct GcsDefaultCredentials {};
struct GcsAnonymousCredentials {};

struct GcsServiceAccountJson {
  std::string json;
};

struct GcsAccessToken {
  std::string token;
  Option<time> expiration = None{};
};

/// Thread-safe callback supplying OAuth2 bearer tokens on demand.
///
/// Invoked by `google-cloud-cpp` on every GCS HTTP request, so callers must
/// cache tokens internally and only refresh near expiry. The `expiration`
/// field on the returned `GcsAccessToken` is ignored by `GcsClient`. Returning
/// an error or an empty token fails the request with
/// `ErrorKind::unauthenticated`.
struct GcsTokenProvider {
  std::function<Result<GcsAccessToken, std::string>()> fetch_token;
};

using GcsCredentials
  = variant<GcsDefaultCredentials, GcsAnonymousCredentials,
            GcsServiceAccountJson, GcsAccessToken, GcsTokenProvider>;

/// Plain resolved configuration for GcsClient.
///
/// Proxy configuration is inherited from process environment variables
/// mirrored by initialize_proxy_settings(). Disabling TLS peer verification is
/// not supported by google-cloud-cpp and is rejected at client creation time.
struct GcsConfig {
  /// Optional custom REST endpoint, e.g. http://127.0.0.1:4443.
  Option<std::string> endpoint = None{};
  Option<std::string> project_id = None{};
  GcsCredentials credentials = GcsDefaultCredentials{};
  /// Default stall timeout when CallOptions::deadline is not set.
  std::chrono::seconds default_stall_timeout{std::chrono::seconds{60}};
  TlsConfig tls{};
};

/// Service-level native Google Cloud Storage client sharing a single
/// google::cloud::storage::Client and connection pool across bucket views.
class GcsClient final : public ObjectStoreClient {
public:
  static auto make(GcsConfig config) -> Result<Arc<GcsClient const>, Error>;

  GcsClient(GcsClient const&) = delete;
  auto operator=(GcsClient const&) -> GcsClient& = delete;
  GcsClient(GcsClient&&) = delete;
  auto operator=(GcsClient&&) -> GcsClient& = delete;
  ~GcsClient() override;

  auto provider() const -> Provider override;

  /// Returns a lightweight, thread-safe bucket view sharing this client.
  auto bucket(std::string name) const -> Arc<ObjectStore const> override;

  /// Copies an object across or within buckets using GCS RewriteObject.
  auto copy(std::string_view src_bucket, std::string_view src_key,
            std::string_view dst_bucket, std::string_view dst_key,
            CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error> override;

private:
  struct State;

  explicit GcsClient(Arc<State const> state);

  Arc<State const> state_;
};

} // namespace tenzir::storage
