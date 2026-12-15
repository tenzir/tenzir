//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/azure_auth.hpp"
#include "tenzir/option.hpp"
#include "tenzir/proxy_settings.hpp"
#include "tenzir/result.hpp"
#include "tenzir/storage/azure.hpp"
#include "tenzir/storage/gcs.hpp"
#include "tenzir/storage/retry.hpp"
#include "tenzir/storage/s3.hpp"

#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tenzir {

/// Returns a secret-safe representation of `url` with userinfo, query string,
/// and fragment stripped.
auto sanitize_storage_url(std::string_view url) -> std::string;

/// Splits `"<bucket>/<key>"` at the first `'/'` into `{"<bucket>", "<key>"}`.
/// Preserves any additional leading `'/'` characters in `<key>` verbatim.
/// If there is no `'/'`, returns `{path, ""}`.
auto split_bucket_and_key(std::string_view path)
  -> std::pair<std::string, std::string>;

/// Joins `bucket` and `key` into the Arrow-compatible `"<bucket>/<key>"` path
/// form (or `"<bucket>"` when `key` is empty), preserving `key` byte-for-byte
/// including any leading `'/'` characters.
auto join_bucket_and_key(std::string_view bucket, std::string_view key)
  -> std::string;

/// Returns true if `url` is an Azure Blob or ADLS Gen2 HTTPS URL
/// (`https://<account>.blob.core.windows.net/...` or
/// `https://<account>.dfs.core.windows.net/...`).
auto is_azure_https_url(std::string_view url) -> bool;

/// Result of parsing an `s3://` URI into a `storage::S3Config` plus bucket/key.
struct ParsedS3Uri {
  storage::S3Config config;
  std::string bucket;
  std::string key;
  std::string scheme = "https";
  std::string endpoint_override;
  bool has_embedded_credentials = false;
  bool has_connect_timeout = false;
  bool has_request_timeout = false;
  std::vector<std::string> warnings;

  /// Returns `"<bucket>"` or `"<bucket>/<key>"`.
  auto path() const -> std::string;
};

/// Result of parsing a `gs://` URI into a `storage::GcsConfig` plus bucket/key.
struct ParsedGcsUri {
  storage::GcsConfig config;
  std::string bucket;
  std::string key;
  std::string scheme = "https";
  std::string endpoint_override;
  Option<double> retry_limit_seconds = None{};
  std::vector<std::string> warnings;

  /// Returns `"<bucket>"` or `"<bucket>/<key>"`.
  auto path() const -> std::string;
};

/// Result of parsing an Azure Blob / ADLS Gen2 URI (`az://`, `abfs://`,
/// `abfss://`, or Azure `https://`) into a `storage::AzureConfig` plus
/// container/key.
struct ParsedAzureUri {
  storage::AzureConfig config;
  std::string account_name;
  std::string container;
  std::string key;
  std::string blob_scheme = "https";
  std::string blob_authority = ".blob.core.windows.net";
  std::string dfs_scheme = "https";
  std::string dfs_authority = ".dfs.core.windows.net";
  std::string account_blob_url;
  std::string account_dfs_url;
  Option<AzureCredentialKind> query_credential_kind = None{};
  Option<std::string> query_tenant_id = None{};
  Option<std::string> query_client_id = None{};
  Option<std::string> query_client_secret = None{};
  bool has_sas_token = false;
  std::vector<std::string> warnings;

  /// Returns `"<container>"` or `"<container>/<key>"`.
  auto path() const -> std::string;
};

/// Parses an S3 URI (`s3://[key:secret@]bucket[/path][?query]`).
/// When `prepend_scheme` is true, prepends `"s3://"` if `raw_url` does not
/// already start with `"s3://"`. Errors are secret-safe and never echo query
/// values or credentials.
auto parse_s3_uri(std::string_view raw_url, bool prepend_scheme = false)
  -> Result<ParsedS3Uri, std::string>;

/// Populates `config.endpoint` from `AWS_ENDPOINT_URL_S3` or
/// `AWS_ENDPOINT_URL` when no explicit endpoint was supplied in the URI.
auto apply_s3_env_endpoint(storage::S3Config& config) -> void;

/// Wires `proxy_for_target` and `effective_no_proxy_for_target` into
/// `config.proxy` for the effective S3 connect target.
auto apply_s3_proxy(storage::S3Config& config, std::string_view bucket,
                    proxy_settings const& proxies = get_proxy_settings())
  -> void;

/// Returns true if `bucket` satisfies AWS S3 bucket naming rules
/// (`[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]`, no adjacent periods `..`, and no URI
/// delimiters or whitespace).
auto is_valid_s3_bucket_name(std::string_view bucket) -> bool;

/// Discovers the AWS region of `bucket` via an unauthenticated `HEAD` probe
/// inspecting the `x-amz-bucket-region` response header. Validates `bucket`
/// with `is_valid_s3_bucket_name()` before building the probe URL so decoded
/// URI delimiters can never cause SSRF. Honors `tls` and `proxy`;
/// `probe_url_override` is intended for deterministic unit tests.
auto discover_s3_bucket_region(std::string_view bucket,
                               storage::TlsConfig const& tls = {},
                               Option<storage::ProxyConfig> const& proxy
                               = None{},
                               std::string_view probe_url_override = {})
  -> Option<std::string>;

/// Parses a Google Cloud Storage URI (`gs://bucket[/path][?query]`).
/// When `prepend_scheme` is true, prepends `"gs://"` if `raw_url` does not
/// already start with `"gs://"`. Errors are secret-safe.
auto parse_gcs_uri(std::string_view raw_url, bool prepend_scheme = false)
  -> Result<ParsedGcsUri, std::string>;

/// Derives a `storage::RetryPolicy` honoring `parsed.retry_limit_seconds` when
/// supplied, or `RetryPolicy::standard()` otherwise.
auto make_gcs_retry_policy(ParsedGcsUri const& parsed) -> storage::RetryPolicy;

/// Parses an Azure Blob / ADLS Gen2 URI (`az://`, `abfs://`, `abfss://`, or
/// `https://<account>.blob|dfs.core.windows.net/...`). Errors are secret-safe.
auto parse_azure_uri(std::string_view raw_url)
  -> Result<ParsedAzureUri, std::string>;

/// Wires `proxy_for_target` and `effective_no_proxy_for_target` into
/// `config.proxy` for the effective Azure service endpoint.
auto apply_azure_proxy(storage::AzureConfig& config,
                       proxy_settings const& proxies = get_proxy_settings())
  -> void;

} // namespace tenzir
