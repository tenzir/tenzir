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
#include <tenzir/storage/azure.hpp>
#include <tenzir/storage_auth.hpp>
#include <tenzir/storage_diagnostics.hpp>
#include <tenzir/storage_uri.hpp>

namespace tenzir::plugins::abs {
namespace {

struct ToAzureBlobStorageArgs : ToObjectStoreArgs, AzureStorageAuthArgs {};

template <class Input>
class ToAzureBlobStorageOperator final : public ToObjectStoreOperator<Input> {
public:
  explicit ToAzureBlobStorageOperator(ToAzureBlobStorageArgs args)
    : ToObjectStoreOperator<Input>{static_cast<ToObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto resolve_url(OpCtx& ctx) -> Task<failure_or<std::string>> override {
    CO_TRY(auto resolved, co_await args_.url.evaluate_string(ctx, "url"));
    CO_TRY(auth_, co_await args_.resolve(ctx));
    co_return std::move(resolved);
  }

  auto open_target(std::string const& url, diagnostic_handler& dh)
    -> Task<failure_or<SinkTarget>> override {
    auto parsed = parse_azure_uri(url);
    if (parsed.is_err()) {
      diagnostic::error("failed to parse Azure Blob Storage URL as URI")
        .note("{}", parsed.unwrap_err())
        .emit(dh);
      co_return failure::promise();
    }
    auto uri = std::move(parsed).unwrap();
    emit_storage_uri_warnings(uri.warnings, dh);
    CO_TRY(apply_azure_auth(uri, auth_, dh));
    auto client = storage::AzureBlobClient::make(std::move(uri.config));
    if (client.is_err()) {
      emit_storage_error("failed to create Azure Blob Storage client",
                         client.unwrap_err(), dh);
      co_return failure::promise();
    }
    auto path = uri.path();
    co_return SinkTarget{CloudSinkTarget{
      .client = std::move(client).unwrap(),
      .bucket = std::move(uri.container),
      .path = std::move(path),
    }};
  }

private:
  ToAzureBlobStorageArgs args_;
  ResolvedAzureStorageAuth auth_;
};

class ToAzureBlobStoragePlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "to_azure_blob_storage";
  }

  auto describe() const -> Description override {
    auto d = Describer<ToAzureBlobStorageArgs,
                       ToAzureBlobStorageOperator<table_slice>,
                       ToAzureBlobStorageOperator<nova::Events>>{};
    auto auth_validator = AzureStorageAuthArgs::describe_to(d);
    ToObjectStoreArgs::describe_to(d, auth_validator);
    return d.without_optimize();
  }
};

} // namespace
} // namespace tenzir::plugins::abs

TENZIR_REGISTER_PLUGIN(tenzir::plugins::abs::ToAzureBlobStoragePlugin)
