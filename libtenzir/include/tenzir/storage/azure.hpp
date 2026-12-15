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

#include <memory>
#include <string>
#include <string_view>

namespace Azure::Core::Credentials {
class TokenCredential;
} // namespace Azure::Core::Credentials

namespace tenzir::storage {

struct AzureDefaultCredentials {};
struct AzureAnonymousCredentials {};

struct AzureSharedKeyCredentials {
  std::string account_name;
  std::string account_key;
};

struct AzureSasTokenCredentials {
  std::string sas_token;
};

struct AzureConnectionStringCredentials {
  std::string connection_string;
};

struct AzureTokenProviderCredentials {
  std::shared_ptr<Azure::Core::Credentials::TokenCredential> credential;
};

using AzureCredentials
  = variant<AzureDefaultCredentials, AzureAnonymousCredentials,
            AzureSharedKeyCredentials, AzureSasTokenCredentials,
            AzureConnectionStringCredentials, AzureTokenProviderCredentials>;

/// Plain resolved configuration for AzureBlobClient.
struct AzureConfig {
  /// Account service URL, e.g. https://<account>.blob.core.windows.net or
  /// http://127.0.0.1:10000/devstoreaccount1. Optional when
  /// AzureConnectionStringCredentials is used.
  Option<std::string> service_url = None{};
  /// Optional storage account name used to derive service_url when unset.
  Option<std::string> account_name = None{};
  AzureCredentials credentials = AzureDefaultCredentials{};
  Option<ProxyConfig> proxy = None{};
  bool use_process_proxy = true;
  TlsConfig tls{};
};

/// Account-level native Azure Blob Storage client sharing one
/// BlobServiceClient and HTTP pipeline across container views.
class AzureBlobClient final : public ObjectStoreClient {
public:
  static auto make(AzureConfig config)
    -> Result<Arc<AzureBlobClient const>, Error>;

  AzureBlobClient(AzureBlobClient const&) = delete;
  auto operator=(AzureBlobClient const&) -> AzureBlobClient& = delete;
  AzureBlobClient(AzureBlobClient&&) = delete;
  auto operator=(AzureBlobClient&&) -> AzureBlobClient& = delete;
  ~AzureBlobClient() override;

  auto provider() const -> Provider override;

  /// Returns a lightweight, thread-safe container view sharing this client.
  auto bucket(std::string container) const -> Arc<ObjectStore const> override;

  /// Copies a block blob across or within containers.
  auto copy(std::string_view src_container, std::string_view src_key,
            std::string_view dst_container, std::string_view dst_key,
            CallOptions const& options = {}) const
    -> Result<ObjectInfo, Error> override;

private:
  struct State;

  explicit AzureBlobClient(Arc<State const> state);

  Arc<State const> state_;
};

} // namespace tenzir::storage
