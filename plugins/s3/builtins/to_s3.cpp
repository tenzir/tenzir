//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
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

struct ToS3Args : ToObjectStoreArgs, S3AuthArgs {
  location operator_location = location::unknown;
};

template <class Input>
class ToS3Operator final : public ToObjectStoreOperator<Input> {
public:
  explicit ToS3Operator(ToS3Args args)
    : ToObjectStoreOperator<Input>{static_cast<ToObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto resolve_url(OpCtx& ctx) -> Task<failure_or<std::string>> override {
    CO_TRY(auto resolved, co_await args_.url.evaluate_string(ctx, "url"));
    if (not resolved.starts_with("s3://")) {
      resolved.insert(0, "s3://");
    }
    CO_TRY(auth_, co_await args_.resolve(ctx));
    co_return std::move(resolved);
  }

  auto open_target(std::string const& url, diagnostic_handler& dh)
    -> Task<failure_or<SinkTarget>> override {
    auto parsed = parse_s3_uri(url);
    if (parsed.is_err()) {
      diagnostic::error("failed to parse S3 URL as URI")
        .note("{}", parsed.unwrap_err())
        .emit(dh);
      co_return failure::promise();
    }
    auto uri = std::move(parsed).unwrap();
    emit_storage_uri_warnings(uri.warnings, dh);
    CO_TRY(co_await apply_s3_auth_async(uri, auth_, dh));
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
      emit_storage_error("failed to create S3 client", client.unwrap_err(), dh);
      co_return failure::promise();
    }
    auto path = uri.path();
    co_return SinkTarget{CloudSinkTarget{
      .client = std::move(client).unwrap(),
      .bucket = std::move(uri.bucket),
      .path = std::move(path),
    }};
  }

private:
  ToS3Args args_;
  ResolvedS3Auth auth_;
};

class ToS3Plugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "to_s3";
  }

  auto describe() const -> Description override {
    auto d = Describer<ToS3Args, ToS3Operator<table_slice>,
                       ToS3Operator<nova::Events>>{};
    d.operator_location(&ToS3Args::operator_location);
    auto auth_validator = S3AuthArgs::describe_to(d);
    ToObjectStoreArgs::describe_to(d, auth_validator);
    return d.without_optimize();
  }
};

} // namespace
} // namespace tenzir::plugins::s3

TENZIR_REGISTER_PLUGIN(tenzir::plugins::s3::ToS3Plugin)
