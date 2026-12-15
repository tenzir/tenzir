//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage_auth.hpp"

#include "tenzir/async/blocking_executor.hpp"
#include "tenzir/config.hpp"
#include "tenzir/detail/env.hpp"

#if TENZIR_ENABLE_AWS_CREDENTIALS
#  include "tenzir/amazon.hpp"
#  include "tenzir/aws_credentials.hpp"
#endif

#include <fmt/format.h>

namespace tenzir {

auto S3AuthArgs::resolve(OpCtx& ctx) const -> Task<failure_or<ResolvedS3Auth>> {
  auto out = ResolvedS3Auth{.anonymous = anonymous};
  if (not anonymous) {
    out.aws_iam = co_await resolve_aws_iam_auth(aws_iam, None{}, ctx);
    if (not out.aws_iam) {
      co_return failure::promise();
    }
  }
  co_return out;
}

auto apply_s3_auth(ParsedS3Uri& parsed, ResolvedS3Auth const& auth)
  -> Result<void, std::string> {
#if TENZIR_ENABLE_STORAGE_S3
  apply_s3_env_endpoint(parsed.config);
  auto creds = auth.aws_iam ? auth.aws_iam->credentials : None{};
  if (not auth.anonymous and creds and not creds->region.empty()) {
    parsed.config.region = creds->region;
  }
  // Check environment variables before probing the remote bucket region.
  if (not parsed.config.region or parsed.config.region->empty()) {
    if (auto env_region = detail::getenv("AWS_REGION");
        env_region and not env_region->empty()) {
      parsed.config.region = *env_region;
    } else if (auto env_region = detail::getenv("AWS_DEFAULT_REGION");
               env_region and not env_region->empty()) {
      parsed.config.region = *env_region;
    }
  }
#  if TENZIR_ENABLE_AWS_CREDENTIALS
  // Resolve region for profile-based credentials so named profile regions
  // propagate to both STS and the S3 client.
  if ((not parsed.config.region or parsed.config.region->empty())
      and not auth.anonymous and creds and not creds->profile.empty()) {
    auto resolved_region = amazon::resolve_region(None{}, creds);
    if (not resolved_region.empty()) {
      parsed.config.region = std::move(resolved_region);
    }
  }
#  endif
  // When talking to standard AWS S3 with no explicit or environment region,
  // auto-discover the bucket region via `HEAD` (`x-amz-bucket-region`),
  // preserving Arrow's `S3Options::FromUri` region-discovery behavior.
  if ((not parsed.config.region or parsed.config.region->empty())
      and (not parsed.config.endpoint or parsed.config.endpoint->empty())) {
    apply_s3_proxy(parsed.config, parsed.bucket);
    if (auto discovered = discover_s3_bucket_region(
          parsed.bucket, parsed.config.tls, parsed.config.proxy)) {
      parsed.config.region = std::move(*discovered);
    }
  }
  if (auth.anonymous) {
    parsed.config.credentials = storage::S3AnonymousCredentials{};
  } else if (creds or not parsed.has_embedded_credentials) {
#  if TENZIR_ENABLE_AWS_CREDENTIALS
    auto provider = make_aws_credentials_provider(creds, parsed.config.region);
    if (not provider) {
      return Err{fmt::to_string(provider.error())};
    }
    parsed.config.credentials
      = storage::S3ProviderCredentials{.provider = std::move(*provider)};
#  else
    if (creds) {
      auto const needs_sts = not creds->role.empty()
                             or not creds->profile.empty()
                             or creds->web_identity.has_value();
      if (needs_sts) {
        return Err{std::string{"AWS IAM role, profile, and web-identity "
                               "authentication require AWS STS/IAM SDK "
                               "support in this build"}};
      }
      if (not creds->access_key_id.empty()) {
        parsed.config.credentials = storage::S3StaticCredentials{
          .access_key_id = creds->access_key_id,
          .secret_access_key = creds->secret_access_key,
          .session_token = creds->session_token.empty()
                             ? Option<std::string>{None{}}
                             : Option<std::string>{creds->session_token},
        };
      } else {
        parsed.config.credentials = storage::S3DefaultCredentials{};
      }
    } else {
      parsed.config.credentials = storage::S3DefaultCredentials{};
    }
#  endif
  }
  apply_s3_proxy(parsed.config, parsed.bucket);
  return {};
#else
  TENZIR_UNUSED(parsed, auth);
  return Err{std::string{"S3 support is not enabled in this build"}};
#endif
}

auto apply_s3_auth(ParsedS3Uri& parsed, ResolvedS3Auth const& auth,
                   diagnostic_handler& dh) -> failure_or<void> {
  auto res = apply_s3_auth(parsed, auth);
  if (res.is_err()) {
    diagnostic::error("{}", res.unwrap_err()).emit(dh);
    return failure::promise();
  }
  return {};
}

auto apply_s3_auth_async(ParsedS3Uri& parsed, ResolvedS3Auth const& auth,
                         diagnostic_handler& dh) -> Task<failure_or<void>> {
  auto res = co_await spawn_blocking([&parsed, &auth] {
    return apply_s3_auth(parsed, auth);
  });
  if (res.is_err()) {
    diagnostic::error("{}", res.unwrap_err()).emit(dh);
    co_return failure::promise();
  }
  co_return {};
}

auto apply_gcs_auth(ParsedGcsUri& parsed, bool anonymous) -> void {
  if (anonymous) {
    parsed.config.credentials = storage::GcsAnonymousCredentials{};
  }
}

auto AzureStorageAuthArgs::resolve(OpCtx& ctx) const
  -> Task<failure_or<ResolvedAzureStorageAuth>> {
  auto out = ResolvedAzureStorageAuth{};
  if (account_key) {
    CO_TRY(out.account_key,
           co_await account_key->evaluate_string(ctx, "account_key"));
  }
  if (azure_auth) {
    out.azure_auth_loc = azure_auth->get_location();
    CO_TRY(auto options, co_await AzureAuthOptions::from_argument(
                           *azure_auth, ctx, auth_support, "azure_auth"));
    CO_TRY(out.azure_auth,
           resolve_azure_auth(std::move(options), std::string{storage_scope},
                              ctx.dh()));
  }
  co_return out;
}

auto apply_azure_auth(ParsedAzureUri& parsed,
                      ResolvedAzureStorageAuth const& auth)
  -> Result<void, std::string> {
  if (not auth.account_key.empty()) {
    if (parsed.account_name.empty()) {
      return Err{std::string{"Azure account key authentication requires a "
                             "storage account name in the URL or "
                             "`AZURE_STORAGE_ACCOUNT`"}};
    }
    parsed.config.credentials = storage::AzureSharedKeyCredentials{
      .account_name = parsed.account_name,
      .account_key = auth.account_key,
    };
    return {};
  }
  if (auth.azure_auth) {
    auto credential = make_azure_token_credential(*auth.azure_auth);
    if (not credential) {
      return Err{fmt::to_string(credential.error())};
    }
    parsed.config.credentials = storage::AzureTokenProviderCredentials{
      .credential = std::move(*credential),
    };
    return {};
  }
  if (parsed.query_tenant_id and parsed.query_client_id
      and parsed.query_client_secret) {
    auto resolved = ResolvedAzureAuth{
      .tenant_id = *parsed.query_tenant_id,
      .client_id = *parsed.query_client_id,
      .client_secret = *parsed.query_client_secret,
      .scope = std::string{AzureStorageAuthArgs::storage_scope},
      .authority = "https://login.microsoftonline.com",
      .web_identity = None{},
    };
    auto credential = make_azure_token_credential(resolved);
    if (not credential) {
      return Err{fmt::to_string(credential.error())};
    }
    parsed.config.credentials = storage::AzureTokenProviderCredentials{
      .credential = std::move(*credential),
    };
    return {};
  }
  if (parsed.query_credential_kind) {
    switch (*parsed.query_credential_kind) {
      case AzureCredentialKind::default_:
        parsed.config.credentials = storage::AzureDefaultCredentials{};
        return {};
      case AzureCredentialKind::anonymous:
        parsed.config.credentials = storage::AzureAnonymousCredentials{};
        return {};
      case AzureCredentialKind::cli:
      case AzureCredentialKind::environment:
      case AzureCredentialKind::workload_identity:
      case AzureCredentialKind::managed_identity: {
        auto credential = make_azure_named_credential(
          *parsed.query_credential_kind, parsed.query_client_id);
        if (not credential) {
          return Err{fmt::to_string(credential.error())};
        }
        parsed.config.credentials = storage::AzureTokenProviderCredentials{
          .credential = std::move(*credential),
        };
        return {};
      }
    }
  }
  return {};
}

auto apply_azure_auth(ParsedAzureUri& parsed,
                      ResolvedAzureStorageAuth const& auth,
                      diagnostic_handler& dh) -> failure_or<void> {
  auto res = apply_azure_auth(parsed, auth);
  if (res.is_err()) {
    auto builder = diagnostic::error("{}", res.unwrap_err());
    if (auth.azure_auth and auth.azure_auth_loc != location::unknown) {
      builder = std::move(builder).primary(auth.azure_auth_loc);
    }
    std::move(builder).emit(dh);
    return failure::promise();
  }
  return {};
}

} // namespace tenzir
