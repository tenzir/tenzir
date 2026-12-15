//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/async/blocking_executor.hpp>
#include <tenzir/object_store_operator.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/storage/s3.hpp>
#include <tenzir/storage_auth.hpp>
#include <tenzir/storage_diagnostics.hpp>
#include <tenzir/storage_uri.hpp>

namespace tenzir::plugins::s3 {
namespace {

struct FromS3Args : FromObjectStoreArgs, S3AuthArgs {
  location operator_location = location::unknown;
};

template <class Output>
class FromS3Operator final : public FromObjectStoreOperator<Output> {
public:
  explicit FromS3Operator(FromS3Args args)
    : FromObjectStoreOperator<Output>{static_cast<FromObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto open_target(OpCtx& ctx) -> Task<failure_or<SourceTarget>> override {
    CO_TRY(auto url, co_await args_.url.evaluate_string(ctx, "url"));
    auto parsed = parse_s3_uri(url, /*prepend_scheme=*/true);
    if (parsed.is_err()) {
      diagnostic::error("failed to parse S3 URI")
        .note("{}", parsed.unwrap_err())
        .emit(ctx.dh());
      co_return failure::promise();
    }
    auto uri = std::move(parsed).unwrap();
    emit_storage_uri_warnings(uri.warnings, ctx.dh());
    CO_TRY(auto auth, co_await args_.resolve(ctx));
    CO_TRY(co_await apply_s3_auth_async(uri, auth, ctx.dh()));
    auto client = co_await spawn_blocking(
      [cfg = std::move(uri.config)]() mutable
        -> Result<Arc<storage::ObjectStoreClient const>, storage::Error> {
        auto made = storage::S3Client::make(std::move(cfg));
        if (made.is_err()) {
          return Err{std::move(made).unwrap_err()};
        }
        return Arc<storage::ObjectStoreClient const>{std::move(made).unwrap()};
      });
    if (client.is_err()) {
      emit_storage_error("failed to create S3 client", client.unwrap_err(),
                         ctx.dh());
      co_return failure::promise();
    }
    auto path = uri.path();
    co_return SourceTarget{CloudSourceTarget{
      .client = std::move(client).unwrap(),
      .bucket = std::move(uri.bucket),
      .path = std::move(path),
    }};
  }

private:
  FromS3Args args_;
};

class from_s3 final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "from_s3";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromS3Args, FromS3Operator<table_slice>,
                       FromS3Operator<nova::Events>>{};
    d.operator_location(&FromS3Args::operator_location);
    auto auth_validator = S3AuthArgs::describe_to(d);
    auto pipe_arg = FromObjectStoreArgs::describe_to(d, auth_validator);
    d.parallelizable();
    FromObjectStoreArgs::register_spawner<FromS3Operator>(d, pipe_arg);
    return d.without_optimize();
  }
};

} // namespace
} // namespace tenzir::plugins::s3

TENZIR_REGISTER_PLUGIN(tenzir::plugins::s3::from_s3)
