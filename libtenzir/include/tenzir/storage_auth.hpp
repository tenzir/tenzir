//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/async.hpp"
#include "tenzir/aws_iam.hpp"
#include "tenzir/azure_auth.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/location.hpp"
#include "tenzir/operator_plugin.hpp"
#include "tenzir/option.hpp"
#include "tenzir/result.hpp"
#include "tenzir/startup_argument.hpp"
#include "tenzir/storage_uri.hpp"

#include <string>

namespace tenzir {

/// Resolved S3 authentication options for storage operators.
struct ResolvedS3Auth {
  bool anonymous = false;
  Option<ResolvedAwsIamAuth> aws_iam = None{};
};

/// Shared Describer mixin for `anonymous` and `aws_iam` on S3 operators.
struct S3AuthArgs {
  bool anonymous = false;
  Option<StartupArgument<nova::Record>> aws_iam;

  /// Registers `anonymous` and `aws_iam` on `d` and returns a describe-time
  /// validator checking that they are not combined.
  template <class Args, class... Impls>
    requires std::derived_from<Args, S3AuthArgs>
  static auto describe_to(Describer<Args, Impls...>& d) {
    auto anon = d.named("anonymous", &S3AuthArgs::anonymous);
    auto aws_iam_arg = d.template named<StartupArgument<nova::Record>>(
      "aws_iam", &S3AuthArgs::aws_iam);
    return [anon, aws_iam_arg](DescribeCtx& ctx) {
      auto anon_value = ctx.get(anon).value_or(false);
      auto has_iam = ctx.get_location(aws_iam_arg).has_value();
      if (anon_value and has_iam) {
        diagnostic::error("`anonymous` cannot be used with `aws_iam`")
          .primary(*ctx.get_location(anon))
          .emit(ctx);
      }
    };
  }

  /// Resolves startup secrets and IAM options.
  auto resolve(OpCtx& ctx) const -> Task<failure_or<ResolvedS3Auth>>;
};

/// Applies resolved S3 auth, environment endpoint fallback, automatic bucket
/// region discovery (when no region or custom endpoint is set), and proxy
/// settings to `parsed.config`.
auto apply_s3_auth(ParsedS3Uri& parsed, ResolvedS3Auth const& auth)
  -> Result<void, std::string>;

/// Diagnostic-emitting wrapper around core `apply_s3_auth`.
auto apply_s3_auth(ParsedS3Uri& parsed, ResolvedS3Auth const& auth,
                   diagnostic_handler& dh) -> failure_or<void>;

/// Asynchronous diagnostic-emitting wrapper around `apply_s3_auth` that
/// offloads blocking region discovery (`discover_s3_bucket_region`) and
/// credential provider initialization to the blocking thread pool.
auto apply_s3_auth_async(ParsedS3Uri& parsed, ResolvedS3Auth const& auth,
                         diagnostic_handler& dh) -> Task<failure_or<void>>;

/// Shared Describer mixin for `anonymous` on GCS operators.
struct GcsAuthArgs {
  bool anonymous = false;

  template <class Args, class... Impls>
    requires std::derived_from<Args, GcsAuthArgs>
  static auto describe_to(Describer<Args, Impls...>& d) -> void {
    d.named("anonymous", &GcsAuthArgs::anonymous);
  }
};

/// Applies GCS auth flags to `parsed.config`.
auto apply_gcs_auth(ParsedGcsUri& parsed, bool anonymous) -> void;

/// Resolved Azure Blob Storage authentication options for storage operators.
struct ResolvedAzureStorageAuth {
  std::string account_key;
  Option<ResolvedAzureAuth> azure_auth = None{};
  location azure_auth_loc = location::unknown;
};

/// Shared Describer mixin for `account_key` and `azure_auth` on Azure Blob
/// Storage operators.
struct AzureStorageAuthArgs {
  /// The Azure Blob SDK requests the storage scope itself, so a user-supplied
  /// `azure_auth.scope` would have no effect.
  static constexpr auto auth_support = AzureAuthSupport{.scope = false};
  static constexpr auto storage_scope = "https://storage.azure.com/.default";

  Option<StartupArgument<nova::Secret>> account_key;
  Option<StartupArgument<nova::Record>> azure_auth;

  /// Registers `account_key` and `azure_auth` on `d` and returns a
  /// describe-time validator checking that they are not combined.
  template <class Args, class... Impls>
    requires std::derived_from<Args, AzureStorageAuthArgs>
  static auto describe_to(Describer<Args, Impls...>& d) {
    auto account_key_arg = d.template named<StartupArgument<nova::Secret>>(
      "account_key", &AzureStorageAuthArgs::account_key);
    auto azure_auth_arg = d.template named<StartupArgument<nova::Record>>(
      "azure_auth", &AzureStorageAuthArgs::azure_auth);
    return [account_key_arg, azure_auth_arg](DescribeCtx& ctx) {
      auto account_key_loc = ctx.get_location(account_key_arg);
      auto azure_auth_loc = ctx.get_location(azure_auth_arg);
      if (account_key_loc and azure_auth_loc) {
        diagnostic::error("`azure_auth` cannot be used with `account_key`")
          .primary(*azure_auth_loc)
          .primary(*account_key_loc)
          .emit(ctx);
      }
    };
  }

  /// Resolves startup secrets and Entra auth options.
  auto resolve(OpCtx& ctx) const -> Task<failure_or<ResolvedAzureStorageAuth>>;
};

/// Applies resolved Azure Blob Storage auth options (operator args, URI
/// client-secret tuple, explicit `credential_kind`, standalone `client_id`
/// managed identity, or SAS token) to `parsed.config`.
auto apply_azure_auth(ParsedAzureUri& parsed,
                      ResolvedAzureStorageAuth const& auth)
  -> Result<void, std::string>;

/// Diagnostic-emitting wrapper around core `apply_azure_auth`.
auto apply_azure_auth(ParsedAzureUri& parsed,
                      ResolvedAzureStorageAuth const& auth,
                      diagnostic_handler& dh) -> failure_or<void>;

} // namespace tenzir
