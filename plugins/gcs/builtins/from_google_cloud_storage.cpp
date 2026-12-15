//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/object_store_operator.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/storage/gcs.hpp>
#include <tenzir/storage_auth.hpp>
#include <tenzir/storage_diagnostics.hpp>
#include <tenzir/storage_uri.hpp>

namespace tenzir::plugins::gcs {
namespace {

struct FromGoogleCloudStorageArgs : FromObjectStoreArgs, GcsAuthArgs {};

template <class Output>
class FromGoogleCloudStorageOperator final
  : public FromObjectStoreOperator<Output> {
public:
  explicit FromGoogleCloudStorageOperator(FromGoogleCloudStorageArgs args)
    : FromObjectStoreOperator<Output>{static_cast<FromObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto open_target(OpCtx& ctx) -> Task<failure_or<SourceTarget>> override {
    CO_TRY(auto url, co_await args_.url.evaluate_string(ctx, "url"));
    auto parsed = parse_gcs_uri(url, /*prepend_scheme=*/true);
    if (parsed.is_err()) {
      diagnostic::error("failed to parse GCS URI")
        .note("{}", parsed.unwrap_err())
        .emit(ctx.dh());
      co_return failure::promise();
    }
    auto uri = std::move(parsed).unwrap();
    emit_storage_uri_warnings(uri.warnings, ctx.dh());
    apply_gcs_auth(uri, args_.anonymous);
    auto retry = make_gcs_retry_policy(uri);
    auto client = storage::GcsClient::make(std::move(uri.config));
    if (client.is_err()) {
      emit_storage_error("failed to create GCS client", client.unwrap_err(),
                         ctx.dh());
      co_return failure::promise();
    }
    auto path = uri.path();
    co_return SourceTarget{CloudSourceTarget{
      .client = std::move(client).unwrap(),
      .bucket = std::move(uri.bucket),
      .path = std::move(path),
      .retry = retry,
    }};
  }

private:
  FromGoogleCloudStorageArgs args_;
};

class FromGoogleCloudStoragePlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "from_google_cloud_storage";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromGoogleCloudStorageArgs,
                       FromGoogleCloudStorageOperator<table_slice>,
                       FromGoogleCloudStorageOperator<nova::Events>>{};
    GcsAuthArgs::describe_to(d);
    auto pipe_arg = FromObjectStoreArgs::describe_to(d);
    d.parallelizable();
    FromObjectStoreArgs::register_spawner<FromGoogleCloudStorageOperator>(
      d, pipe_arg);
    return d.without_optimize();
  }
};

} // namespace
} // namespace tenzir::plugins::gcs

TENZIR_REGISTER_PLUGIN(tenzir::plugins::gcs::FromGoogleCloudStoragePlugin)
