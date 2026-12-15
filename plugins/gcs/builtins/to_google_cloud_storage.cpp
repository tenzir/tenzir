//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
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

struct ToGoogleCloudStorageArgs : ToObjectStoreArgs, GcsAuthArgs {};

template <class Input>
class ToGoogleCloudStorageOperator final : public ToObjectStoreOperator<Input> {
public:
  explicit ToGoogleCloudStorageOperator(ToGoogleCloudStorageArgs args)
    : ToObjectStoreOperator<Input>{static_cast<ToObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto resolve_url(OpCtx& ctx) -> Task<failure_or<std::string>> override {
    CO_TRY(auto resolved, co_await args_.url.evaluate_string(ctx, "url"));
    if (not resolved.starts_with("gs://")) {
      resolved.insert(0, "gs://");
    }
    co_return std::move(resolved);
  }

  auto open_target(std::string const& url, diagnostic_handler& dh)
    -> Task<failure_or<SinkTarget>> override {
    auto parsed = parse_gcs_uri(url);
    if (parsed.is_err()) {
      diagnostic::error("failed to parse GCS URL as URI")
        .note("{}", parsed.unwrap_err())
        .emit(dh);
      co_return failure::promise();
    }
    auto uri = std::move(parsed).unwrap();
    emit_storage_uri_warnings(uri.warnings, dh);
    apply_gcs_auth(uri, args_.anonymous);
    auto retry = make_gcs_retry_policy(uri);
    auto client = storage::GcsClient::make(std::move(uri.config));
    if (client.is_err()) {
      emit_storage_error("failed to create GCS client", client.unwrap_err(),
                         dh);
      co_return failure::promise();
    }
    auto path = uri.path();
    co_return SinkTarget{CloudSinkTarget{
      .client = std::move(client).unwrap(),
      .bucket = std::move(uri.bucket),
      .path = std::move(path),
      .retry = retry,
    }};
  }

private:
  ToGoogleCloudStorageArgs args_;
};

class ToGoogleCloudStoragePlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "to_google_cloud_storage";
  }

  auto describe() const -> Description override {
    auto d = Describer<ToGoogleCloudStorageArgs,
                       ToGoogleCloudStorageOperator<table_slice>,
                       ToGoogleCloudStorageOperator<nova::Events>>{};
    GcsAuthArgs::describe_to(d);
    ToObjectStoreArgs::describe_to(d);
    return d.without_optimize();
  }
};

} // namespace
} // namespace tenzir::plugins::gcs

TENZIR_REGISTER_PLUGIN(tenzir::plugins::gcs::ToGoogleCloudStoragePlugin)
