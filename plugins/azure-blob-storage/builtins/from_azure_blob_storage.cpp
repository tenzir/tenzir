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
#include <tenzir/storage/azure.hpp>
#include <tenzir/storage_auth.hpp>
#include <tenzir/storage_diagnostics.hpp>
#include <tenzir/storage_uri.hpp>

namespace tenzir::plugins::abs {
namespace {

struct FromAzureBlobStorageArgs : FromObjectStoreArgs, AzureStorageAuthArgs {};

template <class Output>
class FromAzureBlobStorageOperator final
  : public FromObjectStoreOperator<Output> {
public:
  explicit FromAzureBlobStorageOperator(FromAzureBlobStorageArgs args)
    : FromObjectStoreOperator<Output>{static_cast<FromObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto open_target(OpCtx& ctx) -> Task<failure_or<SourceTarget>> override {
    CO_TRY(auto url, co_await args_.url.evaluate_string(ctx, "url"));
    auto parsed = parse_azure_uri(url);
    if (parsed.is_err()) {
      diagnostic::error("failed to parse Azure Blob Storage URI")
        .note("{}", parsed.unwrap_err())
        .emit(ctx.dh());
      co_return failure::promise();
    }
    auto uri = std::move(parsed).unwrap();
    emit_storage_uri_warnings(uri.warnings, ctx.dh());
    CO_TRY(auto auth, co_await args_.resolve(ctx));
    CO_TRY(apply_azure_auth(uri, auth, ctx.dh()));
    auto client = storage::AzureBlobClient::make(std::move(uri.config));
    if (client.is_err()) {
      emit_storage_error("failed to create Azure Blob Storage client",
                         client.unwrap_err(), ctx.dh());
      co_return failure::promise();
    }
    auto path = uri.path();
    co_return SourceTarget{CloudSourceTarget{
      .client = std::move(client).unwrap(),
      .bucket = std::move(uri.container),
      .path = std::move(path),
    }};
  }

private:
  FromAzureBlobStorageArgs args_;
};

class from_abs final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "from_azure_blob_storage";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromAzureBlobStorageArgs,
                       FromAzureBlobStorageOperator<table_slice>,
                       FromAzureBlobStorageOperator<nova::Events>>{};
    auto auth_validator = AzureStorageAuthArgs::describe_to(d);
    auto pipe_arg = FromObjectStoreArgs::describe_to(d, auth_validator);
    d.parallelizable();
    FromObjectStoreArgs::register_spawner<FromAzureBlobStorageOperator>(
      d, pipe_arg);
    return d.without_optimize();
  }
};

} // namespace
} // namespace tenzir::plugins::abs

TENZIR_REGISTER_PLUGIN(tenzir::plugins::abs::from_abs)
