//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/iceberg/types.hpp"

#include <tenzir/arc.hpp>
#include <tenzir/option.hpp>
#include <tenzir/storage/azure.hpp>
#include <tenzir/storage/gcs.hpp>
#include <tenzir/storage/object_store.hpp>
#include <tenzir/storage/retry.hpp>
#include <tenzir/storage/s3.hpp>
#include <tenzir/variant.hpp>

#include <arrow/io/type_fwd.h>
#include <iceberg/arrow/arrow_io_util.h>
#include <iceberg/file_io.h>
#include <iceberg/result.h>
#include <iceberg/storage_credential.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace Aws::Auth {
class AWSCredentialsProvider;
} // namespace Aws::Auth

namespace tenzir::plugins::iceberg::file_io {

/// Registry name of the multi-scheme `tenzir::storage`-backed FileIO.
constexpr auto object_store_file_io = std::string_view{"tenzir-object-store"};

/// Explicit S3-forced FileIO (used for `aws_iam`, `s3_endpoint`, and GCS
/// S3-interop warehouses where `gs://` locations are accessed over S3).
constexpr auto s3_file_io = std::string_view{"tenzir-object-store-s3"};

/// Catalog property carrying the side-table handle of a live AWS credentials
/// provider into both the SigV4 auth manager and `ObjectStoreFileIO`.
constexpr auto aws_credentials_handle_property
  = std::string_view{"tenzir.aws-credentials-handle"};

/// Catalog property carrying the side-table handle of a refreshing GCS token
/// provider callback into `ObjectStoreFileIO`.
constexpr auto gcs_token_provider_handle_property
  = std::string_view{"tenzir.gcs-token-provider-handle"};

/// Catalog property carrying Google service-account key JSON into the `"gcp"`
/// auth manager and `ObjectStoreFileIO`.
constexpr auto gcp_credentials_property
  = std::string_view{"gcp.credentials-json"};

enum class FileIO {
  automatic,
  s3,
};

inline auto select_file_io(CatalogConfig const& config) -> FileIO {
  auto const has_s3_properties
    = std::ranges::any_of(config.properties, [](auto const& entry) {
        return entry.first.starts_with("s3.");
      });
  if (config.use_s3_file_io or has_s3_properties
      or config.aws_credentials_provider != nullptr) {
    return FileIO::s3;
  }
  return FileIO::automatic;
}

/// Optional backend override for `ObjectStoreFileIO`.
enum class ForceBackend {
  none,
  s3,
};

using Properties = std::unordered_map<std::string, std::string>;

/// Parsed local filesystem target (`file://...` or bare local path).
struct LocalTarget {
  std::string path;
  bool has_scheme = false;
};

/// Parsed cloud object-store target with literal key preserved verbatim.
struct CloudTarget {
  storage::Provider provider = storage::Provider::s3;
  /// Azure storage account name (empty for S3 and GCS).
  std::string account;
  /// Azure service URL derived from the location URI when present.
  std::string service_url;
  /// Original URI authority host for Azure per-host properties (e.g.,
  /// `<account>.dfs.core.windows.net`).
  std::string host;
  /// Lowercased `host[:port]` when the location URI named a non-standard
  /// custom Azure host/emulator (empty for standard Azure cloud hosts and
  /// short-form `az://`/`abfs://` URIs).
  std::string custom_authority;
  /// S3/GCS bucket or Azure container.
  std::string bucket;
  /// Literal object key (percent escapes preserved).
  std::string key;
};

using ParsedLocation = variant<LocalTarget, CloudTarget>;

/// Side-table registration for live AWS credentials providers.
auto register_aws_credentials(
  std::shared_ptr<Aws::Auth::AWSCredentialsProvider> provider) -> std::string;
auto lookup_aws_credentials(std::string const& handle)
  -> std::shared_ptr<Aws::Auth::AWSCredentialsProvider>;
auto unregister_aws_credentials(std::string const& handle) -> void;

/// Side-table registration for refreshing GCS token providers.
auto register_gcs_token_provider(storage::GcsTokenProvider provider)
  -> std::string;
auto lookup_gcs_token_provider(std::string const& handle)
  -> Option<storage::GcsTokenProvider>;
auto unregister_gcs_token_provider(std::string const& handle) -> void;

/// Decodes RFC 3986 `%XX` hex escapes in `input` while leaving `+` and
/// malformed escapes literal.
auto percent_decode_path(std::string_view input) -> std::string;

/// Parses an Iceberg file location into a local or cloud target, keeping the
/// path/key literal (without percent-decoding).
auto parse_location(std::string_view location, ForceBackend force_backend
                                               = ForceBackend::none)
  -> ::iceberg::Result<ParsedLocation>;

/// Builds a `storage::S3Config` from Iceberg `s3.*` / `client.region`
/// properties and optional registered AWS credentials provider handles.
auto build_s3_config(Properties const& properties)
  -> ::iceberg::Result<storage::S3Config>;

/// Builds a `storage::GcsConfig` from Iceberg `gcs.*` / `gcp.*` properties and
/// optional registered GCS token provider handles.
auto build_gcs_config(Properties const& properties)
  -> ::iceberg::Result<storage::GcsConfig>;

/// Builds a `storage::AzureConfig` from a parsed Azure target and standard
/// Iceberg `adls.*` properties.
auto build_azure_config(CloudTarget const& target, Properties const& properties)
  -> ::iceberg::Result<storage::AzureConfig>;

/// Options controlling `ObjectStoreFileIO`.
struct ObjectStoreFileIOOptions {
  ForceBackend force_backend = ForceBackend::none;
  storage::RetryPolicy retry = storage::RetryPolicy::standard();
  /// Proactive refresh lead time before a vended credential's recorded expiry.
  std::chrono::milliseconds refresh_margin{std::chrono::seconds{60}};
  /// Minimum interval between proactive vended-credential refresh attempts
  /// while the currently installed credentials have not yet expired.
  std::chrono::milliseconds refresh_cooldown{std::chrono::seconds{10}};
  /// Optional factory hook for deterministic tests. When unset, production
  /// `tenzir::storage` clients are lazily created and cached.
  std::function<::iceberg::Result<Arc<storage::ObjectStore const>>(
    CloudTarget const&, Properties const&)>
    store_factory{};
};

/// Native `iceberg::FileIO` backed by `tenzir::storage` (`S3Client`,
/// `GcsClient`, `AzureBlobClient`) and POSIX local file I/O, with zero
/// `arrow::fs` dependency.
class ObjectStoreFileIO final
  : public ::iceberg::FileIO,
    public ::iceberg::SupportsStorageCredentials,
    public ::iceberg::arrow::SupportsArrowRandomAccessFile {
public:
  static auto
  make(Properties properties = {}, ObjectStoreFileIOOptions options = {})
    -> ::iceberg::Result<std::unique_ptr<ObjectStoreFileIO>>;

  ~ObjectStoreFileIO() override;

  ObjectStoreFileIO(ObjectStoreFileIO const&) = delete;
  auto operator=(ObjectStoreFileIO const&) -> ObjectStoreFileIO& = delete;
  ObjectStoreFileIO(ObjectStoreFileIO&&) = delete;
  auto operator=(ObjectStoreFileIO&&) -> ObjectStoreFileIO& = delete;

  // -- iceberg::FileIO --------------------------------------------------------

  auto NewInputFile(std::string file_location)
    -> ::iceberg::Result<std::unique_ptr<::iceberg::InputFile>> override;

  auto NewInputFile(std::string file_location, size_t length)
    -> ::iceberg::Result<std::unique_ptr<::iceberg::InputFile>> override;

  auto NewOutputFile(std::string file_location)
    -> ::iceberg::Result<std::unique_ptr<::iceberg::OutputFile>> override;

  // NOLINTBEGIN(custom-prefer-option): iceberg::FileIO override signature.
  auto ReadFile(std::string const& file_location, std::optional<size_t> length)
    -> ::iceberg::Result<std::string> override;
  // NOLINTEND(custom-prefer-option)

  auto WriteFile(std::string const& file_location, std::string_view content)
    -> ::iceberg::Status override;

  auto DeleteFile(std::string const& file_location)
    -> ::iceberg::Status override;

  auto DeleteFiles(std::vector<std::string> const& file_locations)
    -> ::iceberg::Status override;

  auto AsSupportsStorageCredentials()
    -> ::iceberg::SupportsStorageCredentials* override {
    return this;
  }

  // -- iceberg::SupportsStorageCredentials ------------------------------------

  auto SetStorageCredentials(
    std::vector<::iceberg::StorageCredential> const& storage_credentials)
    -> ::iceberg::Status override;

  auto credentials() const
    -> std::vector<::iceberg::StorageCredential> override;

  auto InitializeStorageCredentials(
    std::vector<::iceberg::StorageCredential> const& storage_credentials,
    std::shared_ptr<::iceberg::StorageCredentialProvider> provider)
    -> ::iceberg::Status override;

  // -- iceberg::arrow::SupportsArrowRandomAccessFile --------------------------

  // NOLINTBEGIN(custom-prefer-option, custom-prefer-none): iceberg-cpp override.
  auto OpenArrowRandomAccessFile(std::string const& path,
                                 std::optional<size_t> length = std::nullopt)
    -> ::iceberg::Result<std::shared_ptr<arrow::io::RandomAccessFile>> override;
  // NOLINTEND(custom-prefer-option, custom-prefer-none)

  /// Opens `file_location` as an `arrow::io::RandomAccessFile` backed by
  /// `tenzir::ObjectRandomAccessFile` for cloud locations (tag-pinned,
  /// retried, `ReadAsync`-capable) or `arrow::io::ReadableFile` for local
  /// locations.
  auto open_random_access_file(std::string const& file_location,
                               Option<size_t> length = None{})
    -> ::iceberg::Result<std::shared_ptr<arrow::io::RandomAccessFile>>;

private:
  struct State;

  explicit ObjectStoreFileIO(Arc<State> state);

  Arc<State> state_;
};

/// Creates an `ObjectStoreFileIO` as an `iceberg::FileIO` handle.
auto make_object_store_file_io(Properties properties = {},
                               ObjectStoreFileIOOptions options = {})
  -> ::iceberg::Result<std::unique_ptr<::iceberg::FileIO>>;

/// Registers `tenzir-object-store` (for all Iceberg schemes) and
/// `tenzir-object-store-s3` (explicit S3-forced mode) in
/// `iceberg::FileIORegistry`. Must be called after
/// `iceberg::arrow::RegisterAll()` so Tenzir's native FileIO takes precedence
/// over Arrow's local registration.
auto register_object_store_file_io() -> void;

} // namespace tenzir::plugins::iceberg::file_io
