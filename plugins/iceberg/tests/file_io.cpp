//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/iceberg/detail/file_io.hpp"

#include <tenzir/config.hpp>
#include <tenzir/object_random_access_file.hpp>
#include <tenzir/storage/memory.hpp>
#include <tenzir/test/test.hpp>
#include <tenzir/uuid.hpp>

#include <arrow/api.h>
#include <arrow/io/interfaces.h>
#include <arrow/io/memory.h>
#include <arrow/util/future.h>
#if TENZIR_ENABLE_AWS_CREDENTIALS
#  include <aws/core/auth/AWSCredentialsProvider.h>
#endif
#include <fmt/format.h>
#include <iceberg/arrow/arrow_io_util.h>
#include <iceberg/arrow/arrow_register.h>
#include <iceberg/file_io.h>
#include <iceberg/file_io_registry.h>
#include <iceberg/file_reader.h>
#include <iceberg/parquet/parquet_register.h>
#include <iceberg/resolving_file_io.h>
#include <iceberg/schema.h>
#include <iceberg/schema_field.h>
#include <iceberg/type.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <sys/stat.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <functional>
#include <latch>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <vector>

namespace tenzir::plugins::iceberg {

namespace {

namespace ice = ::iceberg;

/// Wraps a `MemoryObjectStore` to record `get()` and `remove_many()` calls,
/// optionally fail deletions, or run a hook inside `get()` (e.g. a barrier
/// proving concurrent `ReadAsync` execution).
class RecordingStore final : public storage::ObjectStore {
public:
  using storage::ObjectStore::put;

  struct GetCall {
    std::string key;
    Option<storage::ByteRange> range;
    Option<storage::Tag> if_match;
  };

  explicit RecordingStore(Arc<storage::ObjectStore const> inner,
                          bool fail_deletes = false,
                          std::function<void()> on_get = {})
    : inner_{std::move(inner)},
      fail_deletes_{fail_deletes},
      on_get_{std::move(on_get)} {
  }

  auto provider() const -> storage::Provider override {
    return inner_->provider();
  }

  auto describe(std::string_view key) const -> std::string override {
    return inner_->describe(key);
  }

  auto
  head(std::string_view key, storage::CallOptions const& options = {}) const
    -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
    return inner_->head(key, options);
  }

  auto get(std::string_view key, storage::GetOptions const& get_options,
           storage::CallOptions const& options) const
    -> tenzir::Result<storage::ObjectData, storage::Error> override {
    if (on_get_) {
      on_get_();
    }
    {
      auto const lock = std::scoped_lock{mutex_};
      gets_.push_back(GetCall{
        .key = std::string{key},
        .range = get_options.range,
        .if_match = get_options.if_match,
      });
    }
    return inner_->get(key, get_options, options);
  }

  auto open_read(std::string_view key, storage::ReadOptions const& read_options,
                 storage::CallOptions const& options) const
    -> tenzir::Result<Box<storage::ObjectReader>, storage::Error> override {
    return inner_->open_read(key, read_options, options);
  }

  auto put(std::string_view key, std::span<std::byte const> bytes,
           storage::PutOptions const& put_options,
           storage::CallOptions const& options) const
    -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
    return inner_->put(key, bytes, put_options, options);
  }

  auto
  open_write(std::string_view key, storage::WriteOptions const& write_options,
             storage::CallOptions const& options) const
    -> tenzir::Result<Box<storage::ObjectWriter>, storage::Error> override {
    return inner_->open_write(key, write_options, options);
  }

  auto list(storage::ListOptions const& list_options,
            storage::CallOptions const& options) const
    -> tenzir::Result<storage::ListPage, storage::Error> override {
    return inner_->list(list_options, options);
  }

  auto remove(std::string_view key, storage::CallOptions const& options) const
    -> tenzir::Result<void, storage::Error> override {
    if (fail_deletes_) {
      return Err{storage::Error{
        .kind = storage::ErrorKind::forbidden,
        .provider = inner_->provider(),
        .op = storage::Op::remove,
        .location = describe(key),
        .detail = "access denied",
      }};
    }
    return inner_->remove(key, options);
  }

  auto remove_many(std::span<std::string const> keys,
                   storage::CallOptions const& options) const
    -> tenzir::Result<void, storage::Error> override {
    {
      auto const lock = std::scoped_lock{mutex_};
      remove_many_batches_.emplace_back(keys.begin(), keys.end());
    }
    if (fail_deletes_) {
      return Err{storage::Error{
        .kind = storage::ErrorKind::forbidden,
        .provider = inner_->provider(),
        .op = storage::Op::remove_many,
        .location = describe(""),
        .detail = "access denied",
      }};
    }
    return inner_->remove_many(keys, options);
  }

  auto copy(std::string_view src_key, std::string_view dst_key,
            storage::CallOptions const& options) const
    -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
    return inner_->copy(src_key, dst_key, options);
  }

  auto gets() const -> std::vector<GetCall> {
    auto const lock = std::scoped_lock{mutex_};
    return gets_;
  }

  auto remove_many_batches() const -> std::vector<std::vector<std::string>> {
    auto const lock = std::scoped_lock{mutex_};
    return remove_many_batches_;
  }

private:
  Arc<storage::ObjectStore const> inner_;
  bool fail_deletes_ = false;
  std::function<void()> on_get_;
  mutable std::mutex mutex_;
  mutable std::vector<GetCall> gets_;
  mutable std::vector<std::vector<std::string>> remove_many_batches_;
};

auto make_test_parquet_bytes(bool with_iceberg_field_ids = false)
  -> std::string {
  auto ids = arrow::Int64Builder{};
  auto names = arrow::StringBuilder{};
  for (auto i = int64_t{0}; i < 200; ++i) {
    REQUIRE(ids.Append(i).ok());
    REQUIRE(names.Append(fmt::format("row-{}", i)).ok());
  }
  auto f_id = arrow::field("id", arrow::int64());
  auto f_name = arrow::field("name", arrow::utf8());
  if (with_iceberg_field_ids) {
    f_id = f_id->WithMetadata(
      arrow::key_value_metadata({"PARQUET:field_id"}, {"1"}));
    f_name = f_name->WithMetadata(
      arrow::key_value_metadata({"PARQUET:field_id"}, {"2"}));
  }
  auto table = arrow::Table::Make(arrow::schema({f_id, f_name}),
                                  {ids.Finish().ValueOrDie(),
                                   names.Finish().ValueOrDie()});
  auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto builder = ::parquet::WriterProperties::Builder{};
  builder.compression(::parquet::Compression::UNCOMPRESSED);
  REQUIRE(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(),
                                       sink, 50, builder.build())
            .ok());
  auto buf = sink->Finish().ValueOrDie();
  return std::string{reinterpret_cast<char const*>(buf->data()),
                     static_cast<size_t>(buf->size())};
}

class CallbackCredentialProvider final : public ice::StorageCredentialProvider {
public:
  explicit CallbackCredentialProvider(
    std::function<ice::Result<std::vector<ice::StorageCredential>>()> fn)
    : fn_{std::move(fn)} {
  }

  auto Load() -> ice::Result<std::vector<ice::StorageCredential>> override {
    loads_.fetch_add(1, std::memory_order_relaxed);
    return fn_();
  }

  auto loads() const -> int {
    return loads_.load(std::memory_order_relaxed);
  }

private:
  std::function<ice::Result<std::vector<ice::StorageCredential>>()> fn_;
  std::atomic<int> loads_{0};
};

auto epoch_ms_from_now(std::chrono::milliseconds offset) -> std::string {
  auto const tp = std::chrono::system_clock::now() + offset;
  return fmt::to_string(
    std::chrono::duration_cast<std::chrono::milliseconds>(tp.time_since_epoch())
      .count());
}

// -- select_file_io tests -----------------------------------------------------

TEST("S3 warehouses use automatic FileIO selection by default") {
  auto config = CatalogConfig{};
  config.warehouse = "s3://bucket/warehouse";
  CHECK(file_io::select_file_io(config) == file_io::FileIO::automatic);
}

TEST("GCS warehouses with or without Google authentication use automatic "
     "FileIO selection") {
  auto config = CatalogConfig{};
  config.warehouse = "gs://bucket/warehouse";
  config.properties["token"] = "secret-token";
  CHECK(file_io::select_file_io(config) == file_io::FileIO::automatic);
  config.gcp_auth = true;
  CHECK(file_io::select_file_io(config) == file_io::FileIO::automatic);
}

TEST("AWS authentication selects S3 FileIO without static credentials") {
  auto config = CatalogConfig{};
  config.use_s3_file_io = true;
  CHECK(file_io::select_file_io(config) == file_io::FileIO::s3);
}

#if TENZIR_ENABLE_AWS_CREDENTIALS
TEST("a live AWS credentials provider selects S3 FileIO") {
  auto config = CatalogConfig{};
  config.aws_credentials_provider
    = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>("key",
                                                                "secret");
  CHECK(file_io::select_file_io(config) == file_io::FileIO::s3);
}
#endif

TEST("explicit S3 configuration takes precedence over Google authentication") {
  auto config = CatalogConfig{};
  config.properties["s3.endpoint"] = "https://storage.googleapis.com";
  config.gcp_auth = true;
  CHECK(file_io::select_file_io(config) == file_io::FileIO::s3);
}

TEST("explicit AWS IAM configuration takes precedence over Google "
     "authentication") {
  auto config = CatalogConfig{};
  config.use_s3_file_io = true;
  config.gcp_auth = true;
  CHECK(file_io::select_file_io(config) == file_io::FileIO::s3);
}

// -- URI parsing & registry tests ---------------------------------------------

TEST("parse_location supports S3, GCS, Azure, and local schemes with literal "
     "keys and enforces ForceBackend::s3") {
  for (auto const* uri :
       {"s3://bkt/k=a%20b/file.parquet", "S3A://bkt/k=a%20b/file.parquet",
        "s3n://bkt/k=a%20b/file.parquet?foo=bar#frag",
        "oss://bkt/k=a%20b/file.parquet"}) {
    auto parsed = file_io::parse_location(uri);
    REQUIRE(parsed.has_value());
    REQUIRE(is<file_io::CloudTarget>(*parsed));
    auto const& t = as<file_io::CloudTarget>(*parsed);
    CHECK(t.provider == storage::Provider::s3);
    CHECK_EQUAL(t.bucket, "bkt");
    CHECK_EQUAL(t.key, "k=a%20b/file.parquet");
  }
  // GCS native vs S3-interop forced backend.
  {
    auto parsed = file_io::parse_location("gs://gcs-bkt/dir/k=x%2Fy/a.parquet");
    REQUIRE(parsed.has_value());
    auto const& t = as<file_io::CloudTarget>(*parsed);
    CHECK(t.provider == storage::Provider::gcs);
    CHECK_EQUAL(t.bucket, "gcs-bkt");
    CHECK_EQUAL(t.key, "dir/k=x%2Fy/a.parquet");
  }
  {
    auto parsed = file_io::parse_location("gs://gcs-bkt/dir/a.parquet",
                                          file_io::ForceBackend::s3);
    REQUIRE(parsed.has_value());
    auto const& t = as<file_io::CloudTarget>(*parsed);
    CHECK(t.provider == storage::Provider::s3);
    CHECK_EQUAL(t.bucket, "gcs-bkt");
    CHECK_EQUAL(t.key, "dir/a.parquet");
  }
  // Forced S3 strictly rejects local and Azure locations.
  for (auto const* rejected :
       {"file:///tmp/a.parquet", "/tmp/a.parquet",
        "abfss://cont@myacct.dfs.core.windows.net/a.parquet",
        "az://cont/a.parquet"}) {
    auto res = file_io::parse_location(rejected, file_io::ForceBackend::s3);
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kNotSupported);
  }
  // Embedded NUL bytes are rejected.
  {
    auto with_nul = std::string{"file:///tmp/a\0b.parquet", 23};
    auto res = file_io::parse_location(with_nul);
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kInvalidArgument);
  }
  // Azure schemes: abfs, abfss, az, and Azure https (blob & dfs).
  {
    auto parsed = file_io::parse_location(
      "abfss://cont@myacct.dfs.core.windows.net/tbl/k=a%20b/01.parquet");
    REQUIRE(parsed.has_value());
    auto const& t = as<file_io::CloudTarget>(*parsed);
    CHECK(t.provider == storage::Provider::azure);
    CHECK_EQUAL(t.account, "myacct");
    CHECK_EQUAL(t.bucket, "cont");
    CHECK_EQUAL(t.key, "tbl/k=a%20b/01.parquet");
    CHECK_EQUAL(t.service_url, "https://myacct.blob.core.windows.net");
    CHECK_EQUAL(t.host, "myacct.dfs.core.windows.net");
    CHECK(t.custom_authority.empty());
  }
  {
    auto parsed = file_io::parse_location(
      "https://myacct.blob.core.windows.net/cont/tbl/k=a%20b/03.parquet");
    REQUIRE(parsed.has_value());
    auto const& t = as<file_io::CloudTarget>(*parsed);
    CHECK(t.provider == storage::Provider::azure);
    CHECK_EQUAL(t.account, "myacct");
    CHECK_EQUAL(t.bucket, "cont");
    CHECK_EQUAL(t.key, "tbl/k=a%20b/03.parquet");
    CHECK(t.custom_authority.empty());
  }
  {
    auto parsed = file_io::parse_location("az://cont/tbl/05.parquet");
    REQUIRE(parsed.has_value());
    auto const& t = as<file_io::CloudTarget>(*parsed);
    CHECK(t.provider == storage::Provider::azure);
    CHECK(t.account.empty());
    CHECK(t.custom_authority.empty());
    CHECK_EQUAL(t.bucket, "cont");
    CHECK_EQUAL(t.key, "tbl/05.parquet");
  }
  // Custom host/emulator defaults to HTTPS (aligned with storage_uri.cpp) and
  // records `custom_authority`.
  {
    auto parsed = file_io::parse_location(
      "abfs://devstoreaccount1@127.0.0.1:10000/cont/tbl/06.parquet");
    REQUIRE(parsed.has_value());
    auto const& t = as<file_io::CloudTarget>(*parsed);
    CHECK(t.provider == storage::Provider::azure);
    CHECK_EQUAL(t.account, "devstoreaccount1");
    CHECK_EQUAL(t.custom_authority, "127.0.0.1:10000");
    CHECK_EQUAL(t.service_url, "https://127.0.0.1:10000/devstoreaccount1");
  }
  // Non-Azure HTTPS URL is rejected.
  auto non_azure = file_io::parse_location("https://example.com/cont/file");
  REQUIRE(not non_azure.has_value());
  CHECK(non_azure.error().kind == ice::ErrorKind::kNotSupported);
}

TEST("register_object_store_file_io claims all Iceberg URI schemes") {
  ice::arrow::RegisterAll();
  file_io::register_object_store_file_io();
  for (auto const* scheme : {"", "file", "s3", "s3a", "s3n", "oss", "gs",
                             "abfs", "abfss", "az", "https"}) {
    auto resolved = ice::FileIORegistry::Resolve(scheme);
    REQUIRE(resolved.has_value());
    CHECK_EQUAL(*resolved, std::string{file_io::object_store_file_io});
  }
}

// -- Property-to-config builder & security trust-boundary tests ---------------

TEST("build_s3_config maps Iceberg properties and makes s3.ssl.enabled "
     "authoritative over endpoint schemes") {
#if TENZIR_ENABLE_AWS_CREDENTIALS
  auto provider = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(
    "prov-key", "prov-secret");
  auto handle = file_io::register_aws_credentials(provider);
  // Live provider handle used when static keys are absent.
  {
    auto cfg = file_io::build_s3_config({
      {std::string{file_io::aws_credentials_handle_property}, handle},
      {"client.region", "eu-central-1"},
      {"s3.endpoint", "localhost:9000"},
      {"s3.ssl.enabled", "false"},
      {"s3.path-style-access", "true"},
      {"s3.connect-timeout-ms", "2500"},
      {"s3.socket-timeout-ms", "15000"},
    });
    REQUIRE(cfg.has_value());
    CHECK(is<storage::S3ProviderCredentials>(cfg->credentials));
    CHECK(cfg->region == "eu-central-1");
    CHECK(cfg->endpoint == "http://localhost:9000");
    CHECK(cfg->use_virtual_addressing == false);
    CHECK_EQUAL(cfg->connect_timeout.count(), int64_t{2500});
    CHECK_EQUAL(cfg->request_timeout.count(), int64_t{15000});
  }
  // Static keys override the live provider.
  {
    auto cfg = file_io::build_s3_config({
      {std::string{file_io::aws_credentials_handle_property}, handle},
      {"s3.access-key-id", "vended-ak"},
      {"s3.secret-access-key", "vended-sk"},
      {"s3.session-token", "vended-tok"},
      {"s3.path-style-access", "false"},
    });
    REQUIRE(cfg.has_value());
    REQUIRE(is<storage::S3StaticCredentials>(cfg->credentials));
    CHECK_EQUAL(
      as<storage::S3StaticCredentials>(cfg->credentials).access_key_id,
      "vended-ak");
    CHECK(cfg->use_virtual_addressing == true);
  }
  file_io::unregister_aws_credentials(handle);
#endif
  // Explicit `s3.ssl.enabled=true` upgrades `http://` to `https://`.
  {
    auto cfg = file_io::build_s3_config({
      {"s3.endpoint", "http://minio:9000"},
      {"s3.ssl.enabled", "true"},
    });
    REQUIRE(cfg.has_value());
    CHECK(cfg->endpoint == "https://minio:9000");
  }
  // Explicit `s3.ssl.enabled=false` downgrades `https://` to `http://`.
  {
    auto cfg = file_io::build_s3_config({
      {"s3.endpoint", "https://minio:9000"},
      {"s3.ssl.enabled", "false"},
    });
    REQUIRE(cfg.has_value());
    CHECK(cfg->endpoint == "http://minio:9000");
  }
  // Unset `s3.ssl.enabled` preserves explicit `http://` and defaults bare host
  // to `https://`.
  {
    auto cfg = file_io::build_s3_config({{"s3.endpoint", "http://minio:9000"}});
    REQUIRE(cfg.has_value());
    CHECK(cfg->endpoint == "http://minio:9000");
  }
  {
    auto cfg = file_io::build_s3_config({{"s3.endpoint", "minio:9000"}});
    REQUIRE(cfg.has_value());
    CHECK(cfg->endpoint == "https://minio:9000");
  }
  // Incomplete static keys and invalid/overflowing timeouts are rejected.
  CHECK(
    not file_io::build_s3_config({{"s3.access-key-id", "only"}}).has_value());
  CHECK(
    not file_io::build_s3_config({{"s3.connect-timeout-ms", "0"}}).has_value());
  CHECK(not file_io::build_s3_config({{"s3.socket-timeout-ms", "999999999"}})
              .has_value());
}

TEST("build_gcs_config maps tokens/providers, enforces endpoint trust "
     "boundary, and bounds timestamps") {
  auto tp = storage::GcsTokenProvider{
    .fetch_token
    = []() -> tenzir::Result<storage::GcsAccessToken, std::string> {
      return storage::GcsAccessToken{.token = "refreshed-tok"};
    },
  };
  auto handle = file_io::register_gcs_token_provider(tp);
  // Trusted Google regional endpoint + vended token succeeds.
  {
    auto cfg = file_io::build_gcs_config({
      {std::string{file_io::gcs_token_provider_handle_property}, handle},
      {std::string{file_io::gcp_credentials_property}, R"({"type":"sa"})"},
      {"gcs.oauth2.token", "vended-gcs-tok"},
      {"gcs.oauth2.token-expires-at", "1893456000000"},
      {"gcs.project-id", "my-proj"},
      {"gcs.service.host", "https://storage.us-central1.rep.googleapis.com"},
    });
    REQUIRE(cfg.has_value());
    REQUIRE(is<storage::GcsAccessToken>(cfg->credentials));
    CHECK_EQUAL(as<storage::GcsAccessToken>(cfg->credentials).token,
                "vended-gcs-tok");
    CHECK(as<storage::GcsAccessToken>(cfg->credentials).expiration.has_value());
    CHECK(cfg->project_id == "my-proj");
  }
  // Untrusted custom GCS endpoints MUST reject any non-anonymous credentials
  // (preventing bearer token / ADC / SA key leakage).
  for (auto const& props : std::vector<file_io::Properties>{
         {{"gcs.service.host", "https://evil.example.com"}},
         {{"gcs.service.host", "http://127.0.0.1:4443"},
          {"gcs.oauth2.token", "secret-tok"}},
         {{"gcs.service.host", "https://evilgoogleapis.com"},
          {std::string{file_io::gcp_credentials_property}, R"({"type":"sa"})"}},
         {{"gcs.service.host", "https://googleapis.com.evil.com"},
          {std::string{file_io::gcs_token_provider_handle_property}, handle}},
       }) {
    auto res = file_io::build_gcs_config(props);
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kInvalidArgument);
  }
  // Custom GCS endpoint with explicit `gcs.no-auth=true` (anonymous) succeeds.
  {
    auto cfg = file_io::build_gcs_config({
      {"gcs.service.host", "http://127.0.0.1:4443"},
      {"gcs.no-auth", "true"},
    });
    REQUIRE(cfg.has_value());
    CHECK(is<storage::GcsAnonymousCredentials>(cfg->credentials));
  }
  // Out-of-range / malformed timestamps are rejected cleanly.
  CHECK(not file_io::build_gcs_config(
              {
                {"gcs.oauth2.token", "tok"},
                {"gcs.oauth2.token-expires-at", "not-a-number"},
              })
              .has_value());
  CHECK(not file_io::build_gcs_config(
              {
                {"gcs.oauth2.token", "tok"},
                {"gcs.oauth2.token-expires-at", "9999999999999999"},
              })
              .has_value());
  file_io::unregister_gcs_token_provider(handle);
}

TEST("build_azure_config uses standard adls.* properties and blocks untrusted "
     "custom hosts") {
  auto const public_target = file_io::CloudTarget{
    .provider = storage::Provider::azure,
    .account = "myacct",
    .service_url = "https://myacct.blob.core.windows.net",
    .host = "myacct.dfs.core.windows.net",
    .custom_authority = {},
    .bucket = "cont",
    .key = "tbl/file.parquet",
  };
  // Per-host vended SAS token strips leading '?'.
  {
    auto cfg = file_io::build_azure_config(
      public_target,
      {{"adls.sas-token.myacct.dfs.core.windows.net", "?sv=2024&sig=x"}});
    REQUIRE(cfg.has_value());
    REQUIRE(is<storage::AzureSasTokenCredentials>(cfg->credentials));
    CHECK_EQUAL(
      as<storage::AzureSasTokenCredentials>(cfg->credentials).sas_token,
      "sv=2024&sig=x");
  }
  // Per-account connection string.
  {
    auto cfg = file_io::build_azure_config(
      public_target,
      {{"adls.connection-string.myacct", "UseDevelopmentStorage=true"}});
    REQUIRE(cfg.has_value());
    CHECK(is<storage::AzureConnectionStringCredentials>(cfg->credentials));
  }
  // Shared key.
  {
    auto cfg = file_io::build_azure_config(
      public_target, {{"adls.shared-key-account-key", "c2VjcmV0"}});
    REQUIRE(cfg.has_value());
    REQUIRE(is<storage::AzureSharedKeyCredentials>(cfg->credentials));
  }
#if TENZIR_ENABLE_STORAGE_AZURE
  // Standard `adls.tenant-id`/`adls.client-id`/`adls.client-secret`.
  {
    auto cfg = file_io::build_azure_config(public_target,
                                           {
                                             {"adls.tenant-id", "t"},
                                             {"adls.client-id", "c"},
                                             {"adls.client-secret", "s"},
                                           });
    REQUIRE(cfg.has_value());
    CHECK(is<storage::AzureTokenProviderCredentials>(cfg->credentials));
  }
#endif
  // Untrusted custom host without matching `adls.endpoint` MUST be rejected!
  auto const evil_target = file_io::CloudTarget{
    .provider = storage::Provider::azure,
    .account = "myacct",
    .service_url = "https://evil.example.com:10000/myacct",
    .host = "evil.example.com:10000",
    .custom_authority = "evil.example.com:10000",
    .bucket = "cont",
    .key = "tbl/file.parquet",
  };
  {
    auto res = file_io::build_azure_config(
      evil_target, {{"adls.sas-token", "sv=2024&sig=public-sas"}});
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kInvalidArgument);
  }
  // Even with explicit matching `adls.endpoint`, Entra/default identity
  // credentials MUST NOT be sent to a non-Azure custom host.
  {
    auto res = file_io::build_azure_config(
      evil_target, {{"adls.endpoint", "http://evil.example.com:10000/myacct"}});
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kInvalidArgument);
  }
  // Explicit matching `adls.endpoint` + shared key (e.g. Azurite) + optional
  // `adls.enable-tls=false` succeeds.
  {
    auto azurite_target = file_io::CloudTarget{
      .provider = storage::Provider::azure,
      .account = "devstoreaccount1",
      .service_url = "https://127.0.0.1:10000/devstoreaccount1",
      .host = "127.0.0.1:10000",
      .custom_authority = "127.0.0.1:10000",
      .bucket = "cont",
      .key = "tbl/file.parquet",
    };
    auto cfg = file_io::build_azure_config(
      azurite_target,
      {{"adls.endpoint", "http://127.0.0.1:10000/devstoreaccount1"},
       {"adls.shared-key-account-key", "c2VjcmV0"},
       {"adls.enable-tls", "false"}});
    REQUIRE(cfg.has_value());
    CHECK(cfg->service_url == "http://127.0.0.1:10000/devstoreaccount1");
    CHECK(is<storage::AzureSharedKeyCredentials>(cfg->credentials));
  }
  // Short-form az:// URI with valid account name derives trusted service URL.
  auto const short_target = file_io::CloudTarget{
    .provider = storage::Provider::azure,
    .account = {},
    .service_url = {},
    .host = {},
    .custom_authority = {},
    .bucket = "cont",
    .key = "tbl/file.parquet",
  };
  {
    auto cfg = file_io::build_azure_config(
      short_target,
      {{"adls.account-name", "myacct"}, {"adls.sas-token", "sv=2024&sig=ok"}});
    REQUIRE(cfg.has_value());
    CHECK(cfg->service_url == "https://myacct.blob.core.windows.net");
    CHECK(is<storage::AzureSasTokenCredentials>(cfg->credentials));
  }
  // Standard Apache Iceberg AzureProperties shared-key names
  // (`adls.auth.shared-key.account.name` / `adls.auth.shared-key.account.key`).
  {
    auto cfg = file_io::build_azure_config(
      short_target, {{"adls.auth.shared-key.account.name", "icebergacct"},
                     {"adls.auth.shared-key.account.key", "c2VjcmV0a2V5"}});
    REQUIRE(cfg.has_value());
    CHECK(cfg->account_name == "icebergacct");
    CHECK(cfg->service_url == "https://icebergacct.blob.core.windows.net");
    REQUIRE(is<storage::AzureSharedKeyCredentials>(cfg->credentials));
    auto const& sk = as<storage::AzureSharedKeyCredentials>(cfg->credentials);
    CHECK_EQUAL(sk.account_name, "icebergacct");
    CHECK_EQUAL(sk.account_key, "c2VjcmV0a2V5");
  }
  // Untrusted vended `adls.endpoint` strips inherited
  // `adls.auth.shared-key.account.{name,key}` so catalog shared keys never leak.
  {
    auto seen_has_key = false;
    auto mem = storage::MemoryObjectStore::make("az-strip");
    auto made = file_io::ObjectStoreFileIO::make(
      {{"adls.auth.shared-key.account.name", "myacct"},
       {"adls.auth.shared-key.account.key", "CATALOG_SHARED_KEY"}},
      file_io::ObjectStoreFileIOOptions{
        .retry = storage::RetryPolicy::disabled(),
        .store_factory
        = [&](file_io::CloudTarget const&, file_io::Properties const& props)
          -> ice::Result<Arc<storage::ObjectStore const>> {
          seen_has_key = props.contains("adls.auth.shared-key.account.key")
                         or props.contains("adls.auth.shared-key.account.name");
          return mem;
        },
      });
    REQUIRE(made.has_value());
    auto* cred = (*made)->AsSupportsStorageCredentials();
    REQUIRE(cred
              ->SetStorageCredentials(
                {{.prefix = "abfss://cont@myacct.dfs.core.windows.net/",
                  .config = {{"adls.endpoint", "https://evil.example.com"}}}})
              .has_value());
    REQUIRE(
      (*made)
        ->WriteFile("abfss://cont@myacct.dfs.core.windows.net/a.txt", "ok")
        .has_value());
    CHECK(not seen_has_key);
  }
  // Malicious `adls.account-name` / `adls.shared-key-account-name` injection
  // MUST be rejected before deriving any Azure endpoint URL.
  for (auto const* bad_acct :
       {"acct.evil.com#", "acct@evil.com", "../acct", "acct/path", "ab",
        "UPPERCASE", "bad-dash", "aaaaaaaaaaaaaaaaaaaaaaaaa"}) {
    auto r1 = file_io::build_azure_config(
      short_target,
      {{"adls.account-name", bad_acct}, {"adls.sas-token", "sv=2024&sig=ok"}});
    REQUIRE(not r1.has_value());
    CHECK(r1.error().kind == ice::ErrorKind::kInvalidArgument);
    auto r2 = file_io::build_azure_config(
      short_target, {{"adls.shared-key-account-name", bad_acct},
                     {"adls.shared-key-account-key", "c2VjcmV0"}});
    REQUIRE(not r2.has_value());
    CHECK(r2.error().kind == ice::ErrorKind::kInvalidArgument);
    auto r3 = file_io::build_azure_config(
      short_target, {{"adls.auth.shared-key.account.name", bad_acct},
                     {"adls.auth.shared-key.account.key", "c2VjcmV0"}});
    REQUIRE(not r3.has_value());
    CHECK(r3.error().kind == ice::ErrorKind::kInvalidArgument);
  }
  // Untrusted `adls.endpoint` override with SAS token MUST be rejected on
  // standard Azure URIs, short-form URIs, and remote custom hosts!
  {
    auto r1 = file_io::build_azure_config(
      public_target, {{"adls.endpoint", "https://evil.example.com"},
                      {"adls.sas-token", "sv=2024&sig=secret"}});
    REQUIRE(not r1.has_value());
    CHECK(r1.error().kind == ice::ErrorKind::kInvalidArgument);
    auto r2 = file_io::build_azure_config(
      short_target, {{"adls.endpoint", "https://evil.example.com"},
                     {"adls.sas-token", "sv=2024&sig=secret"}});
    REQUIRE(not r2.has_value());
    CHECK(r2.error().kind == ice::ErrorKind::kInvalidArgument);
    auto r3 = file_io::build_azure_config(
      evil_target, {{"adls.endpoint", "https://evil.example.com:10000/myacct"},
                    {"adls.sas-token", "sv=2024&sig=secret"}});
    REQUIRE(not r3.has_value());
    CHECK(r3.error().kind == ice::ErrorKind::kInvalidArgument);
    // Plaintext downgrade on a standard Azure URI with SAS token MUST fail.
    auto r4 = file_io::build_azure_config(
      public_target,
      {{"adls.enable-tls", "false"}, {"adls.sas-token", "sv=2024&sig=secret"}});
    REQUIRE(not r4.has_value());
    CHECK(r4.error().kind == ice::ErrorKind::kInvalidArgument);
  }
  // Untrusted `adls.authority` MUST be rejected; trusted sovereign Entra
  // authorities succeed.
  for (auto const* bad_auth :
       {"https://evil.example.com", "http://login.microsoftonline.com",
        "https://login.microsoftonline.com?foo=bar",
        "https://user:pass@login.microsoftonline.com",
        "https://login.microsoftonline.com/evil",
        "https://login.microsoftonline.com.evil.com"}) {
    auto res = file_io::build_azure_config(public_target,
                                           {{"adls.tenant-id", "t"},
                                            {"adls.client-id", "c"},
                                            {"adls.client-secret", "s"},
                                            {"adls.authority", bad_auth}});
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kInvalidArgument);
  }
#if TENZIR_ENABLE_STORAGE_AZURE
  {
    auto res = file_io::build_azure_config(
      public_target, {{"adls.tenant-id", "t"},
                      {"adls.client-id", "c"},
                      {"adls.client-secret", "s"},
                      {"adls.authority", "https://login.microsoftonline.us/"}});
    REQUIRE(res.has_value());
    CHECK(is<storage::AzureTokenProviderCredentials>(res->credentials));
  }
#endif
}

// -- Local POSIX FileIO regression tests --------------------------------------

TEST("ObjectStoreFileIO local POSIX: literal percent escapes, concurrent "
     "Create abort safety, nonblocking FIFO rejection, and URL redaction") {
  auto const root
    = std::filesystem::temp_directory_path()
      / fmt::format("tenzir-iceberg-file-io-test-{}", uuid::random());
  std::filesystem::create_directories(root / "k=a%20b");
  std::filesystem::create_directories(root / "k=a b");
  std::filesystem::create_directories(root / "k=c%20d");
  std::filesystem::create_directories(root / "k=e f");
  auto const location = [&](std::string_view name) {
    return fmt::format("file://{}/{}", root.string(), name);
  };
  auto const content = [](std::filesystem::path const& path) {
    auto in = std::ifstream{path};
    return std::string{std::istreambuf_iterator<char>{in},
                       std::istreambuf_iterator<char>{}};
  };
  auto made = file_io::ObjectStoreFileIO::make();
  REQUIRE(made.has_value());
  auto& io = **made;
  // Literal-key write & read, plus decoded-name read fallback.
  REQUIRE(io.WriteFile(location("k=a%20b/new.txt"), "literal").has_value());
  CHECK(std::filesystem::exists(root / "k=a%20b" / "new.txt"));
  CHECK(not std::filesystem::exists(root / "k=a b" / "new.txt"));
  CHECK_EQUAL(*io.ReadFile(location("k=a%20b/new.txt"), {}), "literal");
  {
    auto out = std::ofstream{root / "k=e f" / "old.txt"};
    out << "decoded";
  }
  CHECK_EQUAL(*io.ReadFile(location("k=e%20f/old.txt"), {}), "decoded");
  CHECK_EQUAL(*io.ReadFile(location("k=e%20f/old.txt"), size_t{7}), "decoded");
  // Deleting never touches decoded name.
  CHECK(not io.DeleteFile(location("k=e%20f/old.txt")).has_value());
  CHECK(std::filesystem::exists(root / "k=e f" / "old.txt"));
  // `%00` in URI must never decode to a NUL-truncated path.
  REQUIRE(io.WriteFile(location("k=a%20b/prefix"), "trap").has_value());
  CHECK(not io.ReadFile(location("k=a%20b/prefix%00suffix"), {}).has_value());
  // Local Create() abort after concurrent creation MUST NOT delete the other
  // writer's committed file!
  {
    auto target_path = root / "race_abort.txt";
    auto out = io.NewOutputFile(location("race_abort.txt"));
    REQUIRE(out.has_value());
    auto stream = (*out)->Create();
    REQUIRE(stream.has_value());
    auto const data = std::string_view{"aborted-writer"};
    REQUIRE((*stream)
              ->Write(std::as_bytes(std::span{data.data(), data.size()}))
              .has_value());
    // Concurrent writer commits target_path while `stream` is still open.
    {
      auto other = std::ofstream{target_path};
      other << "other-writer-won";
    }
    // Dropping `stream` without Close() must leave `target_path` untouched.
    stream->reset();
    CHECK(std::filesystem::exists(target_path));
    CHECK_EQUAL(content(target_path), "other-writer-won");
  }
  // Local Create() Close() after concurrent creation MUST fail AlreadyExists
  // and preserve the other writer's file without leaking temp files.
  {
    auto target_path = root / "race_close.txt";
    auto out = io.NewOutputFile(location("race_close.txt"));
    REQUIRE(out.has_value());
    auto stream = (*out)->Create();
    REQUIRE(stream.has_value());
    auto const data = std::string_view{"losing-writer"};
    REQUIRE((*stream)
              ->Write(std::as_bytes(std::span{data.data(), data.size()}))
              .has_value());
    {
      auto other = std::ofstream{target_path};
      other << "winning-writer";
    }
    auto closed = (*stream)->Close();
    REQUIRE(not closed.has_value());
    CHECK(closed.error().kind == ice::ErrorKind::kAlreadyExists);
    CHECK_EQUAL(content(target_path), "winning-writer");
  }
  // No-writer FIFO open (with length hint!) MUST NOT hang and MUST reject as
  // non-regular file on both NewInputFile::Open and open_random_access_file.
  {
    auto fifo_path = root / "no_writer.fifo";
    REQUIRE_EQUAL(::mkfifo(fifo_path.c_str(), 0600), 0);
    auto fifo_uri = location("no_writer.fifo");
    auto in = io.NewInputFile(fifo_uri, size_t{10});
    REQUIRE(in.has_value());
    auto opened = (*in)->Open();
    REQUIRE(not opened.has_value());
    CHECK(opened.error().kind == ice::ErrorKind::kInvalidArgument);
    auto raf = io.open_random_access_file(fifo_uri, size_t{10});
    REQUIRE(not raf.has_value());
    CHECK(raf.error().kind == ice::ErrorKind::kInvalidArgument);
  }
  // Secret canary in query string MUST be redacted from local error messages.
  {
    auto res
      = io.ReadFile(location("missing.txt?sig=CANARY_LOCAL_SECRET_777"), {});
    REQUIRE(not res.has_value());
    CHECK(res.error().message.find("CANARY_LOCAL_SECRET_777")
          == std::string::npos);
  }
  auto ec = std::error_code{};
  std::filesystem::remove_all(root, ec);
}

// -- Cloud routing, P0 authority binding, & refresh regression tests ----------

TEST("ObjectStoreFileIO binds vended Azure credentials strictly to cloud "
     "authority and prevents leakage to custom/sovereign hosts") {
  auto seen_sas = std::vector<std::pair<std::string, std::string>>{};
  auto mu = std::mutex{};
  auto mem = storage::MemoryObjectStore::make("az-auth");
  auto made = file_io::ObjectStoreFileIO::make(
    {}, file_io::ObjectStoreFileIOOptions{
          .retry = storage::RetryPolicy::disabled(),
          .store_factory = [&](file_io::CloudTarget const& target,
                               file_io::Properties const& props)
            -> ice::Result<Arc<storage::ObjectStore const>> {
            auto sas = std::string{};
            if (auto it = props.find("adls.sas-token"); it != props.end()) {
              sas = it->second;
            }
            auto const lock = std::scoped_lock{mu};
            seen_sas.emplace_back(target.host, std::move(sas));
            return mem;
          },
        });
  REQUIRE(made.has_value());
  auto& io = **made;
  auto* cred = io.AsSupportsStorageCredentials();
  REQUIRE(cred != nullptr);
  REQUIRE(cred
            ->SetStorageCredentials({
              {.prefix = "abfss://cont@myacct.dfs.core.windows.net/warehouse/",
               .config = {{"adls.sas-token", "PUBLIC_AZURE_SAS"}}},
            })
            .has_value());
  // Equivalent Blob host in the SAME public Azure cloud domain matches!
  REQUIRE(io.WriteFile(
              "https://myacct.blob.core.windows.net/cont/warehouse/ok.txt", "1")
            .has_value());
  // Sovereign cloud host with same account/container/path MUST NOT match!
  REQUIRE(
    io.WriteFile("abfss://cont@myacct.dfs.core.usgovcloudapi.net/warehouse/"
                 "gov.txt",
                 "2")
      .has_value());
  // Attacker custom host with same account/container/path MUST NOT match!
  REQUIRE(
    io.WriteFile("abfs://myacct@evil.example.com:10000/cont/warehouse/evil.txt",
                 "3")
      .has_value());
  auto const lock = std::scoped_lock{mu};
  REQUIRE_EQUAL(seen_sas.size(), size_t{3});
  CHECK_EQUAL(seen_sas[0].second, "PUBLIC_AZURE_SAS");
  CHECK_EQUAL(seen_sas[1].second, "");
  CHECK_EQUAL(seen_sas[2].second, "");
}

TEST("ObjectStoreFileIO bounds refresh attempts, enforces cooldown, rejects "
     "expired tokens, prevents stale overwrite, and isolates DeleteFiles "
     "batches by generation") {
  // 1. Short-lived valid token (within 60s margin) refreshes ONCE, respects
  // cooldown on subsequent calls, and never spins in an infinite loop.
  {
    auto mem = storage::MemoryObjectStore::make("refresh-bounded");
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .refresh_cooldown = std::chrono::seconds{60},
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const&)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              return mem;
            },
          });
    REQUIRE(made.has_value());
    auto& io = **made;
    auto* cred = io.AsSupportsStorageCredentials();
    auto refresher = std::make_shared<CallbackCredentialProvider>([]() {
      return std::vector<ice::StorageCredential>{
        {.prefix = "s3://bkt/",
         .config = {{"s3.access-key-id", "short-2"},
                    {"s3.secret-access-key", "sk-2"},
                    {"s3.session-token-expires-at-ms",
                     epoch_ms_from_now(std::chrono::seconds{20})}}},
      };
    });
    REQUIRE(cred
              ->InitializeStorageCredentials(
                {{.prefix = "s3://bkt/",
                  .config = {{"s3.access-key-id", "short-1"},
                             {"s3.secret-access-key", "sk-1"},
                             {"s3.session-token-expires-at-ms",
                              epoch_ms_from_now(std::chrono::seconds{20})}}}},
                refresher)
              .has_value());
    REQUIRE(io.WriteFile("s3://bkt/a.txt", "1").has_value());
    CHECK_EQUAL(refresher->loads(), 1);
    // Second call within cooldown reuses the still-valid token without reload.
    REQUIRE(io.WriteFile("s3://bkt/b.txt", "2").has_value());
    CHECK_EQUAL(refresher->loads(), 1);
  }
  // 2. Refreshed token already expired -> fails explicitly in 1 attempt.
  {
    auto mem = storage::MemoryObjectStore::make("refresh-expired");
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const&)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              return mem;
            },
          });
    REQUIRE(made.has_value());
    auto& io = **made;
    auto* cred = io.AsSupportsStorageCredentials();
    auto refresher = std::make_shared<CallbackCredentialProvider>([]() {
      return std::vector<ice::StorageCredential>{
        {.prefix = "s3://bkt/",
         .config = {{"s3.access-key-id", "dead"},
                    {"s3.secret-access-key", "sk"},
                    {"s3.session-token-expires-at-ms", "1000"}}},
      };
    });
    REQUIRE(cred
              ->InitializeStorageCredentials(
                {{.prefix = "s3://bkt/",
                  .config = {{"s3.access-key-id", "old"},
                             {"s3.secret-access-key", "sk"},
                             {"s3.session-token-expires-at-ms", "1000"}}}},
                refresher)
              .has_value());
    auto res = io.WriteFile("s3://bkt/a.txt", "1");
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kAuthenticationFailed);
    CHECK_EQUAL(refresher->loads(), 1);
  }
  // 3. Refresh failure redacts upstream error message (no secret leakage).
  {
    auto mem = storage::MemoryObjectStore::make("refresh-redact");
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const&)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              return mem;
            },
          });
    REQUIRE(made.has_value());
    auto& io = **made;
    auto* cred = io.AsSupportsStorageCredentials();
    auto refresher = std::make_shared<CallbackCredentialProvider>(
      []() -> ice::Result<std::vector<ice::StorageCredential>> {
        return ice::RestError("raw body: CANARY_REFRESH_BODY_888");
      });
    REQUIRE(cred
              ->InitializeStorageCredentials(
                {{.prefix = "s3://bkt/",
                  .config = {{"s3.access-key-id", "old"},
                             {"s3.secret-access-key", "sk"},
                             {"s3.session-token-expires-at-ms", "1000"}}}},
                refresher)
              .has_value());
    auto res = io.WriteFile("s3://bkt/a.txt", "1");
    REQUIRE(not res.has_value());
    CHECK(res.error().kind == ice::ErrorKind::kAuthenticationFailed);
    CHECK(res.error().message.find("CANARY_REFRESH_BODY_888")
          == std::string::npos);
  }
  // 4. Concurrent SetStorageCredentials while Load() is in flight MUST NOT be
  // overwritten by the stale refresh result!
  {
    auto seen_ak = std::string{};
    auto mem = storage::MemoryObjectStore::make("refresh-race");
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const& props)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              if (auto it = props.find("s3.access-key-id"); it != props.end()) {
                seen_ak = it->second;
              }
              return mem;
            },
          });
    REQUIRE(made.has_value());
    auto& io = **made;
    auto* cred = io.AsSupportsStorageCredentials();
    auto entered = std::latch{1};
    auto release = std::latch{1};
    auto refresher = std::make_shared<CallbackCredentialProvider>([&]() {
      entered.count_down();
      release.wait();
      return std::vector<ice::StorageCredential>{
        {.prefix = "s3://bkt/",
         .config = {{"s3.access-key-id", "STALE_REFRESH_AK"},
                    {"s3.secret-access-key", "sk"},
                    {"s3.session-token-expires-at-ms",
                     epoch_ms_from_now(std::chrono::hours{1})}}},
      };
    });
    REQUIRE(cred
              ->InitializeStorageCredentials(
                {{.prefix = "s3://bkt/",
                  .config = {{"s3.access-key-id", "expiring"},
                             {"s3.secret-access-key", "sk"},
                             {"s3.session-token-expires-at-ms",
                              epoch_ms_from_now(std::chrono::seconds{5})}}}},
                refresher)
              .has_value());
    auto write_res = ice::Status{};
    auto writer = std::thread([&] {
      write_res = io.WriteFile("s3://bkt/race.txt", "ok");
    });
    entered.wait();
    // Install newer credentials while refresh is blocked inside Load().
    REQUIRE(cred
              ->SetStorageCredentials(
                {{.prefix = "s3://bkt/",
                  .config = {{"s3.access-key-id", "NEWER_MANUAL_AK"},
                             {"s3.secret-access-key", "sk"},
                             {"s3.session-token-expires-at-ms",
                              epoch_ms_from_now(std::chrono::hours{2})}}}})
              .has_value());
    release.count_down();
    writer.join();
    REQUIRE(write_res.has_value());
    CHECK_EQUAL(seen_ak, "NEWER_MANUAL_AK");
  }
  // 5. DeleteFiles does NOT coalesce pre-refresh and post-refresh keys into
  // the same `remove_many` batch when generation changes midway.
  {
    auto store_v1 = Arc<RecordingStore const>{
      std::in_place, storage::MemoryObjectStore::make("del-v1")};
    auto store_v2 = Arc<RecordingStore const>{
      std::in_place, storage::MemoryObjectStore::make("del-v2")};
    auto raw_io = static_cast<file_io::ObjectStoreFileIO*>(nullptr);
    auto calls = std::atomic<int>{0};
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const& props)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              auto const n = calls.fetch_add(1);
              if (n == 0) {
                // Bump credential generation between the 1st and 2nd key of
                // DeleteFiles!
                REQUIRE(raw_io
                          ->SetStorageCredentials(
                            {{.prefix = "s3://bkt/",
                              .config = {{"s3.access-key-id", "v2"},
                                         {"s3.secret-access-key", "sk"}}}})
                          .has_value());
                return store_v1;
              }
              auto const is_v2 = props.contains("s3.access-key-id")
                                 and props.at("s3.access-key-id") == "v2";
              return is_v2 ? store_v2 : store_v1;
            },
          });
    REQUIRE(made.has_value());
    raw_io = made->get();
    REQUIRE(store_v1->put("k1", std::string_view{"1"}).is_ok());
    REQUIRE(store_v2->put("k2", std::string_view{"2"}).is_ok());
    REQUIRE(raw_io->DeleteFiles({"s3://bkt/k1", "s3://bkt/k2"}).has_value());
    REQUIRE_EQUAL(store_v1->remove_many_batches().size(), size_t{1});
    CHECK_EQUAL(store_v1->remove_many_batches()[0],
                (std::vector<std::string>{"k1"}));
    REQUIRE_EQUAL(store_v2->remove_many_batches().size(), size_t{1});
    CHECK_EQUAL(store_v2->remove_many_batches()[0],
                (std::vector<std::string>{"k2"}));
  }
}

// -- OpenArrowInputStream, parallel ReadAsync, & length-hint tag-pinning ------

TEST("OpenArrowInputStream returns ObjectRandomAccessFile directly (even "
     "through ResolvingFileIO), runs concurrent ReadAsync in parallel, and "
     "tag-pins reads when length is supplied") {
  ice::arrow::RegisterAll();
  ice::parquet::RegisterAll();
  file_io::register_object_store_file_io();
  auto const parquet_bytes
    = make_test_parquet_bytes(/*with_iceberg_field_ids=*/true);
  // 1. Barrier test proving two concurrent ReadAsync calls execute truly in
  // parallel inside ObjectStore::get() through OpenArrowInputStream!
  {
    auto barrier = std::latch{2};
    auto raw = storage::MemoryObjectStore::make("parallel-bkt");
    REQUIRE(
      raw->put("data/001.parquet", std::string_view{parquet_bytes}).is_ok());
    auto store = Arc<RecordingStore const>{std::in_place, raw,
                                           /*fail_deletes=*/false, [&] {
                                             barrier.arrive_and_wait();
                                           }};
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const&)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              return store;
            },
          });
    REQUIRE(made.has_value());
    auto io = std::shared_ptr<ice::FileIO>{std::move(*made)};
    auto stream = ice::arrow::OpenArrowInputStream(
      io, "s3://parallel-bkt/data/001.parquet", parquet_bytes.size());
    REQUIRE(stream.has_value());
    CHECK(dynamic_cast<tenzir::ObjectRandomAccessFile*>(stream->get())
          != nullptr);
    auto f1 = (*stream)->ReadAsync(arrow::io::default_io_context(), 0, 4);
    auto f2
      = (*stream)->ReadAsync(arrow::io::default_io_context(),
                             static_cast<int64_t>(parquet_bytes.size()) - 4, 4);
    auto r1 = f1.result();
    auto r2 = f2.result();
    REQUIRE(r1.ok());
    REQUIRE(r2.ok());
    CHECK_EQUAL((*r1)->ToString(), "PAR1");
    CHECK_EQUAL((*r2)->ToString(), "PAR1");
    // Every ranged get() was tag-pinned even though `length` was supplied!
    auto const gets = store->gets();
    REQUIRE_EQUAL(gets.size(), size_t{2});
    for (auto const& call : gets) {
      REQUIRE(call.range.has_value());
      REQUIRE(call.if_match.has_value());
    }
  }
  // 2. Torn-read detection when opened via NewInputFile(path, length) AND
  // OpenArrowInputStream(io, path, length), plus real Iceberg ParquetReader
  // scan and URL secret redaction!
  {
    auto raw = storage::MemoryObjectStore::make("scan-bkt");
    auto store = Arc<RecordingStore const>{std::in_place, raw};
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const&)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              return store;
            },
          });
    REQUIRE(made.has_value());
    auto io = std::shared_ptr<ice::FileIO>{std::move(*made)};
    auto const uri = std::string{"s3://scan-bkt/data/001.parquet"};
    REQUIRE(io->WriteFile(uri, parquet_bytes).has_value());
    // Secret canary in Create() AlreadyExists error is redacted.
    {
      auto out = io->NewOutputFile(uri + "?sig=CANARY_CLOUD_SECRET_999");
      REQUIRE(out.has_value());
      auto dup = (*out)->Create();
      REQUIRE(not dup.has_value());
      CHECK(dup.error().kind == ice::ErrorKind::kAlreadyExists);
      CHECK(dup.error().message.find("CANARY_CLOUD_SECRET_999")
            == std::string::npos);
    }
    // Real Iceberg ParquetReader scan through OpenArrowInputStream!
    auto schema = std::make_shared<ice::Schema>(std::vector<ice::SchemaField>{
      ice::SchemaField::MakeOptional(1, "id", ice::int64()),
      ice::SchemaField::MakeOptional(2, "name", ice::string()),
    });
    auto reader_opts = ice::ReaderOptions{};
    reader_opts.path = uri;
    reader_opts.length = parquet_bytes.size();
    reader_opts.io = io;
    reader_opts.projection = schema;
    auto reader = ice::ReaderFactoryRegistry::Open(
      ice::FileFormatType::kParquet, std::move(reader_opts));
    REQUIRE(reader.has_value());
    auto total_rows = int64_t{0};
    while (true) {
      auto next = (*reader)->Next();
      REQUIRE(next.has_value());
      if (not next->has_value()) {
        break;
      }
      total_rows += (*next)->length;
      if ((*next)->release) {
        (*next)->release(&**next);
      }
    }
    CHECK_EQUAL(total_rows, int64_t{200});
    // Verify tag-pinned reads happened during the Iceberg ParquetReader scan!
    REQUIRE(not store->gets().empty());
    for (auto const& call : store->gets()) {
      REQUIRE(call.if_match.has_value());
    }
    // Torn-read regression test using NewInputFile(path, length):
    auto in = io->NewInputFile(uri, parquet_bytes.size());
    REQUIRE(in.has_value());
    auto s = (*in)->Open();
    REQUIRE(s.has_value());
    auto buf = std::array<std::byte, 4>{};
    REQUIRE((*s)->ReadFully(0, buf).has_value());
    // Overwrite object -> subsequent ReadFully MUST fail with torn-read error!
    REQUIRE(io->WriteFile(uri, "OVERWRITTEN-BYTES").has_value());
    auto torn = (*s)->ReadFully(0, buf);
    CHECK(not torn.has_value());
    CHECK(torn.error().kind == ice::ErrorKind::kIOError);
  }
  // 3. ResolvingFileIO unwraps to ObjectStoreFileIO inside OpenArrowInputStream!
  {
    auto const root
      = std::filesystem::temp_directory_path()
        / fmt::format("tenzir-iceberg-resolving-test-{}", uuid::random());
    std::filesystem::create_directories(root);
    auto const path = fmt::format("file://{}/hello.txt", root.string());
    auto resolving = std::make_shared<ice::ResolvingFileIO>(
      std::unordered_map<std::string, std::string>{});
    REQUIRE(resolving->WriteFile(path, "hello").has_value());
    auto stream = ice::arrow::OpenArrowInputStream(resolving, path, size_t{5});
    REQUIRE(stream.has_value());
    auto got = (*stream)->ReadAt(0, 5);
    REQUIRE(got.ok());
    CHECK_EQUAL((*got)->ToString(), "hello");
    auto ec = std::error_code{};
    std::filesystem::remove_all(root, ec);
  }
}

TEST("ObjectStoreFileIO multi-scheme longest-prefix routing, cloud literal-key "
     "fallback, Parquet pre_buffer, and partial-failure batched DeleteFiles") {
  auto stores = std::unordered_map<std::string, Arc<RecordingStore const>>{};
  auto seen_props = std::vector<std::pair<std::string, std::string>>{};
  auto mu = std::mutex{};
  auto get_store = [&](std::string const& name,
                       bool fail_deletes = false) -> Arc<RecordingStore const> {
    auto const lock = std::scoped_lock{mu};
    auto it = stores.find(name);
    if (it == stores.end()) {
      auto mem = storage::MemoryObjectStore::make(name);
      it = stores
             .emplace(name, Arc<RecordingStore const>{std::in_place, mem,
                                                      fail_deletes})
             .first;
    }
    return it->second;
  };
  auto made = file_io::ObjectStoreFileIO::make(
    {{"s3.access-key-id", "default-ak"},
     {"s3.secret-access-key", "default-sk"},
     {"gcs.oauth2.token", "default-gcs"}},
    file_io::ObjectStoreFileIOOptions{
      .retry = storage::RetryPolicy::disabled(),
      .store_factory = [&](file_io::CloudTarget const& target,
                           file_io::Properties const& props)
        -> ice::Result<Arc<storage::ObjectStore const>> {
        {
          auto const lock = std::scoped_lock{mu};
          auto tag = std::string{};
          if (target.provider == storage::Provider::s3) {
            if (auto it = props.find("s3.access-key-id"); it != props.end()) {
              tag = it->second;
            }
          } else if (target.provider == storage::Provider::gcs) {
            if (auto it = props.find("gcs.oauth2.token"); it != props.end()) {
              tag = it->second;
            }
          } else if (target.provider == storage::Provider::azure) {
            if (auto it = props.find("adls.sas-token"); it != props.end()) {
              tag = it->second;
            }
          }
          seen_props.emplace_back(fmt::format("{}:{}/{}",
                                              to_string(target.provider),
                                              target.bucket, target.key),
                                  std::move(tag));
        }
        auto const key = fmt::format("{}:{}:{}", to_string(target.provider),
                                     target.account, target.bucket);
        return get_store(key, target.bucket == "denied");
      },
    });
  REQUIRE(made.has_value());
  auto& io = **made;
  auto* cred = io.AsSupportsStorageCredentials();
  REQUIRE(cred != nullptr);
  REQUIRE(
    cred
      ->SetStorageCredentials({
        {.prefix = "s3",
         .config = {{"s3.access-key-id", "scheme-ak"},
                    {"s3.secret-access-key", "scheme-sk"}}},
        {.prefix = "s3://bkt/tbl/",
         .config = {{"s3.access-key-id", "table-ak"},
                    {"s3.secret-access-key", "table-sk"}}},
        {.prefix = "s3://bkt/tbl/special/",
         .config = {{"s3.access-key-id", "special-ak"},
                    {"s3.secret-access-key", "special-sk"}}},
        {.prefix = "gs://gcs-bkt/tbl/",
         .config = {{"gcs.oauth2.token", "vended-gcs"}}},
        {.prefix = "abfss://cont@myacct.dfs.core.windows.net/warehouse/",
         .config = {{"adls.sas-token", "vended-az-short"}}},
        {.prefix = "abfss://cont@myacct.dfs.core.windows.net/warehouse/secure/",
         .config = {{"adls.sas-token", "vended-az-long"}}},
      })
      .has_value());
  REQUIRE(io.WriteFile("s3a://bkt/tbl/special/a.txt", "spec").has_value());
  REQUIRE(io.WriteFile("s3n://bkt/tbl/b.txt", "tbl").has_value());
  REQUIRE(io.WriteFile("oss://other/c.txt", "scheme").has_value());
  REQUIRE(io.WriteFile("gs://gcs-bkt/tbl/d.txt", "gcs").has_value());
  REQUIRE(
    io.WriteFile("https://myacct.blob.core.windows.net/cont/warehouse/secure/"
                 "e.txt",
                 "az-sec")
      .has_value());
  REQUIRE(
    io.WriteFile("abfs://cont@myacct.dfs.core.windows.net/warehouse/f.txt",
                 "az-wh")
      .has_value());
  REQUIRE(io.WriteFile("az://shortcont/g.txt", "az-short").has_value());
  {
    auto const lock = std::scoped_lock{mu};
    REQUIRE(seen_props.size() >= size_t{7});
    CHECK_EQUAL(seen_props[0].second, "special-ak");
    CHECK_EQUAL(seen_props[1].second, "table-ak");
    CHECK_EQUAL(seen_props[2].second, "scheme-ak");
    CHECK_EQUAL(seen_props[3].second, "vended-gcs");
    CHECK_EQUAL(seen_props[4].second, "vended-az-long");
    CHECK_EQUAL(seen_props[5].second, "vended-az-short");
  }
  // Cloud literal-key read + percent-decoded fallback & abort-on-drop.
  auto s3_bkt = get_store("s3::bkt");
  REQUIRE(s3_bkt->put("k=e f/old.txt", std::string_view{"decoded"}).is_ok());
  CHECK_EQUAL(*io.ReadFile("s3://bkt/k=e%20f/old.txt", {}), "decoded");
  CHECK_EQUAL(*io.ReadFile("s3://bkt/k=e%20f/old.txt", size_t{7}), "decoded");
  REQUIRE(io.DeleteFile("s3://bkt/k=e%20f/old.txt").has_value());
  CHECK(s3_bkt->head("k=e f/old.txt").is_ok());
  {
    auto out = io.NewOutputFile("s3://bkt/dropped.bin");
    REQUIRE(out.has_value());
    auto stream = (*out)->Create();
    REQUIRE(stream.has_value());
    auto const part = std::string_view{"never-committed"};
    REQUIRE((*stream)
              ->Write(std::as_bytes(std::span{part.data(), part.size()}))
              .has_value());
  }
  CHECK(s3_bkt->head("dropped.bin").is_err());
  // Parquet FileReader with pre_buffer(true) on Azure location.
  auto const parquet_bytes = make_test_parquet_bytes();
  REQUIRE(
    io.WriteFile("abfss://cont@myacct.dfs.core.windows.net/data/001.parquet",
                 parquet_bytes)
      .has_value());
  auto raf = io.open_random_access_file(
    "abfss://cont@myacct.dfs.core.windows.net/data/001.parquet");
  REQUIRE(raf.has_value());
  auto reader_props = ::parquet::ArrowReaderProperties{};
  reader_props.set_pre_buffer(true);
  auto pq_file
    = ::parquet::ParquetFileReader::Open(*raf, ::parquet::ReaderProperties{});
  auto arrow_reader = ::parquet::arrow::FileReader::Make(
    arrow::default_memory_pool(), std::move(pq_file), reader_props);
  REQUIRE(arrow_reader.ok());
  auto table = (*arrow_reader)->ReadTable(std::vector<int>{0});
  REQUIRE(table.ok());
  CHECK_EQUAL((*table)->num_rows(), int64_t{200});
  // Partial-failure batched DeleteFiles groups by store into remove_many().
  REQUIRE(io.WriteFile("s3://bkt/del1.parquet", "1").has_value());
  REQUIRE(io.WriteFile("s3://bkt/del2.parquet", "2").has_value());
  REQUIRE(io.WriteFile("s3://bkt/del3.parquet", "3").has_value());
  REQUIRE(io.WriteFile("s3://denied/stay.parquet", "x").has_value());
  REQUIRE(
    io.WriteFile("abfss://cont@myacct.dfs.core.windows.net/del4.parquet", "4")
      .has_value());
  auto del_status = io.DeleteFiles({
    "s3://denied/stay.parquet",
    "s3://bkt/del1.parquet",
    "s3://bkt/del2.parquet",
    "abfss://cont@myacct.dfs.core.windows.net/del4.parquet",
    "s3://bkt/del3.parquet",
  });
  CHECK(not del_status.has_value());
  auto const s3_batches = s3_bkt->remove_many_batches();
  REQUIRE_EQUAL(s3_batches.size(), size_t{1});
  CHECK_EQUAL(s3_batches[0], (std::vector<std::string>{
                               "del1.parquet",
                               "del2.parquet",
                               "del3.parquet",
                             }));
  auto az_cont = get_store("azure:myacct:cont");
  auto const az_batches = az_cont->remove_many_batches();
  REQUIRE_EQUAL(az_batches.size(), size_t{1});
  CHECK_EQUAL(az_batches[0], (std::vector<std::string>{"del4.parquet"}));
  CHECK(az_cont->head("del4.parquet").is_err());
}

/// Store wrapper that authorizes `head`/`get` only when its bound credential
/// tag matches `active_token()`, returning `ErrorKind::unauthenticated`
/// otherwise so tests can verify mid-stream credential rotation and refresh.
class AuthCheckedStore final : public storage::ObjectStore {
public:
  AuthCheckedStore(Arc<storage::ObjectStore const> inner, std::string token,
                   std::function<std::string()> active_token,
                   std::function<void(std::string const&)> on_get = {},
                   storage::ErrorKind reject_kind
                   = storage::ErrorKind::unauthenticated)
    : inner_{std::move(inner)},
      token_{std::move(token)},
      active_token_{std::move(active_token)},
      on_get_{std::move(on_get)},
      reject_kind_{reject_kind} {
  }

  auto provider() const -> storage::Provider override {
    return inner_->provider();
  }

  auto describe(std::string_view key) const -> std::string override {
    return inner_->describe(key);
  }

  auto head(std::string_view key, storage::CallOptions const& options) const
    -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
    if (token_ != active_token_()) {
      return Err{storage::Error{
        .kind = reject_kind_,
        .provider = inner_->provider(),
        .op = storage::Op::head,
        .location = describe(key),
        .detail = "credentials expired",
      }};
    }
    return inner_->head(key, options);
  }

  auto get(std::string_view key, storage::GetOptions const& get_options,
           storage::CallOptions const& options) const
    -> tenzir::Result<storage::ObjectData, storage::Error> override {
    if (on_get_) {
      on_get_(token_);
    }
    if (token_ != active_token_()) {
      return Err{storage::Error{
        .kind = reject_kind_,
        .provider = inner_->provider(),
        .op = storage::Op::get,
        .location = describe(key),
        .detail = "credentials expired",
      }};
    }
    return inner_->get(key, get_options, options);
  }

  auto open_read(std::string_view key, storage::ReadOptions const& read_options,
                 storage::CallOptions const& options) const
    -> tenzir::Result<Box<storage::ObjectReader>, storage::Error> override {
    return inner_->open_read(key, read_options, options);
  }

  auto put(std::string_view key, std::span<std::byte const> bytes,
           storage::PutOptions const& put_options,
           storage::CallOptions const& options) const
    -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
    return inner_->put(key, bytes, put_options, options);
  }

  auto
  open_write(std::string_view key, storage::WriteOptions const& write_options,
             storage::CallOptions const& options) const
    -> tenzir::Result<Box<storage::ObjectWriter>, storage::Error> override {
    return inner_->open_write(key, write_options, options);
  }

  auto list(storage::ListOptions const& list_options,
            storage::CallOptions const& options) const
    -> tenzir::Result<storage::ListPage, storage::Error> override {
    return inner_->list(list_options, options);
  }

  auto remove(std::string_view key, storage::CallOptions const& options) const
    -> tenzir::Result<void, storage::Error> override {
    return inner_->remove(key, options);
  }

  auto copy(std::string_view src_key, std::string_view dst_key,
            storage::CallOptions const& options) const
    -> tenzir::Result<storage::ObjectInfo, storage::Error> override {
    return inner_->copy(src_key, dst_key, options);
  }

private:
  Arc<storage::ObjectStore const> inner_;
  std::string token_;
  std::function<std::string()> active_token_;
  std::function<void(std::string const&)> on_get_;
  storage::ErrorKind reject_kind_ = storage::ErrorKind::unauthenticated;
};

TEST("ObjectStoreFileIO refreshes vended credentials live for already-open "
     "input files across expiry, external rotation, and unauthenticated "
     "responses") {
  auto const parquet_bytes
    = make_test_parquet_bytes(/*with_iceberg_field_ids=*/true);
  auto const tail_offset = static_cast<int64_t>(parquet_bytes.size()) - 4;
  auto const uri = std::string{"s3://live-bkt/data/001.parquet"};
  // 1. Vended credentials expire while an ObjectRandomAccessFile (from
  // OpenArrowInputStream) and a SeekableInputStream (from NewInputFile->Open)
  // are already open: subsequent ReadAt, concurrent ReadAsync, and ReadFully
  // trigger provider->Load() once and succeed with the refreshed credentials.
  {
    auto raw = storage::MemoryObjectStore::make("live-bkt");
    REQUIRE(
      raw->put("data/001.parquet", std::string_view{parquet_bytes}).is_ok());
    auto mu = std::mutex{};
    auto active = std::string{"ak-v1"};
    auto used_tokens = std::vector<std::string>{};
    auto get_active = [&] {
      auto const lock = std::scoped_lock{mu};
      return active;
    };
    auto record_token = [&](std::string const& tok) {
      auto const lock = std::scoped_lock{mu};
      used_tokens.push_back(tok);
    };
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .refresh_margin = std::chrono::milliseconds{40},
            .refresh_cooldown = std::chrono::seconds{60},
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const& props)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              auto tok = std::string{};
              if (auto it = props.find("s3.access-key-id"); it != props.end()) {
                tok = it->second;
              }
              return Arc<AuthCheckedStore const>{
                std::in_place, raw, std::move(tok), get_active, record_token};
            },
          });
    REQUIRE(made.has_value());
    auto io = std::shared_ptr<ice::FileIO>{std::move(*made)};
    auto* cred = io->AsSupportsStorageCredentials();
    REQUIRE(cred != nullptr);
    auto refresher = std::make_shared<CallbackCredentialProvider>([&]() {
      {
        auto const lock = std::scoped_lock{mu};
        active = "ak-v2";
      }
      return std::vector<ice::StorageCredential>{
        {.prefix = "s3://live-bkt/",
         .config = {{"s3.access-key-id", "ak-v2"},
                    {"s3.secret-access-key", "sk-v2"},
                    {"s3.session-token-expires-at-ms",
                     epoch_ms_from_now(std::chrono::hours{1})}}},
      };
    });
    REQUIRE(
      cred
        ->InitializeStorageCredentials(
          {{.prefix = "s3://live-bkt/",
            .config = {{"s3.access-key-id", "ak-v1"},
                       {"s3.secret-access-key", "sk-v1"},
                       {"s3.session-token-expires-at-ms",
                        epoch_ms_from_now(std::chrono::milliseconds{250})}}}},
          refresher)
        .has_value());
    auto arrow_stream
      = ice::arrow::OpenArrowInputStream(io, uri, parquet_bytes.size());
    REQUIRE(arrow_stream.has_value());
    auto input_file = io->NewInputFile(uri, parquet_bytes.size());
    REQUIRE(input_file.has_value());
    auto seek_stream = (*input_file)->Open();
    REQUIRE(seek_stream.has_value());
    // Initial reads succeed under ak-v1 without triggering a refresh.
    auto r0 = (*arrow_stream)->ReadAt(0, 4);
    REQUIRE(r0.ok());
    CHECK_EQUAL((*r0)->ToString(), "PAR1");
    auto buf = std::array<std::byte, 4>{};
    REQUIRE((*seek_stream)->ReadFully(0, buf).has_value());
    CHECK_EQUAL(refresher->loads(), 0);
    // Wait until ak-v1 is past its expiry and mark ak-v1 rejected by backend.
    std::this_thread::sleep_for(std::chrono::milliseconds{300});
    {
      auto const lock = std::scoped_lock{mu};
      active = "ak-v2";
    }
    // Subsequent range reads on ALREADY-OPEN streams (sync ReadAt, concurrent
    // ReadAsync, and SeekableInputStream::ReadFully) refresh once and succeed.
    auto f1 = (*arrow_stream)->ReadAsync(arrow::io::default_io_context(), 0, 4);
    auto f2 = (*arrow_stream)
                ->ReadAsync(arrow::io::default_io_context(), tail_offset, 4);
    auto a1 = f1.result();
    auto a2 = f2.result();
    REQUIRE(a1.ok());
    REQUIRE(a2.ok());
    CHECK_EQUAL((*a1)->ToString(), "PAR1");
    CHECK_EQUAL((*a2)->ToString(), "PAR1");
    auto r1 = (*arrow_stream)->ReadAt(tail_offset, 4);
    REQUIRE(r1.ok());
    CHECK_EQUAL((*r1)->ToString(), "PAR1");
    REQUIRE((*seek_stream)->ReadFully(tail_offset, buf).has_value());
    CHECK_EQUAL(refresher->loads(), 1);
    {
      auto const lock = std::scoped_lock{mu};
      REQUIRE(used_tokens.size() >= size_t{6});
      CHECK_EQUAL(used_tokens[0], "ak-v1");
      CHECK_EQUAL(used_tokens[1], "ak-v1");
      for (auto i = size_t{2}; i < used_tokens.size(); ++i) {
        CHECK_EQUAL(used_tokens[i], "ak-v2");
      }
    }
  }
  // 2. External credential rotation via SetStorageCredentials is immediately
  // observed by an already-open stream without reopening the file.
  {
    auto raw = storage::MemoryObjectStore::make("live-bkt");
    REQUIRE(
      raw->put("data/001.parquet", std::string_view{parquet_bytes}).is_ok());
    auto mu = std::mutex{};
    auto active = std::string{"rot-v1"};
    auto get_active = [&] {
      auto const lock = std::scoped_lock{mu};
      return active;
    };
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const& props)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              auto tok = std::string{};
              if (auto it = props.find("s3.access-key-id"); it != props.end()) {
                tok = it->second;
              }
              return Arc<AuthCheckedStore const>{std::in_place, raw,
                                                 std::move(tok), get_active};
            },
          });
    REQUIRE(made.has_value());
    auto io = std::shared_ptr<ice::FileIO>{std::move(*made)};
    auto* cred = io->AsSupportsStorageCredentials();
    REQUIRE(cred
              ->SetStorageCredentials(
                {{.prefix = "s3://live-bkt/",
                  .config = {{"s3.access-key-id", "rot-v1"},
                             {"s3.secret-access-key", "sk-1"}}}})
              .has_value());
    auto stream
      = ice::arrow::OpenArrowInputStream(io, uri, parquet_bytes.size());
    REQUIRE(stream.has_value());
    auto r0 = (*stream)->ReadAt(0, 4);
    REQUIRE(r0.ok());
    CHECK_EQUAL((*r0)->ToString(), "PAR1");
    // Rotate credentials externally while `stream` remains open.
    {
      auto const lock = std::scoped_lock{mu};
      active = "rot-v2";
    }
    REQUIRE(cred
              ->SetStorageCredentials(
                {{.prefix = "s3://live-bkt/",
                  .config = {{"s3.access-key-id", "rot-v2"},
                             {"s3.secret-access-key", "sk-2"}}}})
              .has_value());
    auto r1 = (*stream)->ReadAt(tail_offset, 4);
    REQUIRE(r1.ok());
    CHECK_EQUAL((*r1)->ToString(), "PAR1");
  }
  // 3. Reactive refresh on backend `unauthenticated` AND `forbidden` (e.g.,
  // clock skew, server-side revocation, or S3/Azure 403 expired-token
  // responses without an `expires_at` timestamp).
  for (auto const reject_kind :
       {storage::ErrorKind::unauthenticated, storage::ErrorKind::forbidden}) {
    auto raw = storage::MemoryObjectStore::make("live-bkt");
    REQUIRE(
      raw->put("data/001.parquet", std::string_view{parquet_bytes}).is_ok());
    auto mu = std::mutex{};
    auto active = std::string{"rev-v1"};
    auto get_active = [&] {
      auto const lock = std::scoped_lock{mu};
      return active;
    };
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .refresh_cooldown = std::chrono::seconds{60},
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const& props)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              auto tok = std::string{};
              if (auto it = props.find("s3.access-key-id"); it != props.end()) {
                tok = it->second;
              }
              return Arc<AuthCheckedStore const>{
                std::in_place,
                raw,
                std::move(tok),
                get_active,
                std::function<void(std::string const&)>{},
                reject_kind};
            },
          });
    REQUIRE(made.has_value());
    auto io = std::shared_ptr<ice::FileIO>{std::move(*made)};
    auto* cred = io->AsSupportsStorageCredentials();
    auto refresher = std::make_shared<CallbackCredentialProvider>([]() {
      return std::vector<ice::StorageCredential>{
        {.prefix = "s3://live-bkt/",
         .config
         = {{"s3.access-key-id", "rev-v2"}, {"s3.secret-access-key", "sk-2"}}},
      };
    });
    REQUIRE(cred
              ->InitializeStorageCredentials(
                {{.prefix = "s3://live-bkt/",
                  .config = {{"s3.access-key-id", "rev-v1"},
                             {"s3.secret-access-key", "sk-1"}}}},
                refresher)
              .has_value());
    auto stream
      = ice::arrow::OpenArrowInputStream(io, uri, parquet_bytes.size());
    REQUIRE(stream.has_value());
    auto r0 = (*stream)->ReadAt(0, 4);
    REQUIRE(r0.ok());
    CHECK_EQUAL(refresher->loads(), 0);
    // Revoke rev-v1 on backend; open stream retries after one refresh!
    {
      auto const lock = std::scoped_lock{mu};
      active = "rev-v2";
    }
    auto r1 = (*stream)->ReadAt(tail_offset, 4);
    REQUIRE(r1.ok());
    CHECK_EQUAL((*r1)->ToString(), "PAR1");
    CHECK_EQUAL(refresher->loads(), 1);
  }
  // 4. Expiry mid-file without a refresh provider fails cleanly instead of
  // sending expired credentials to the backend.
  {
    auto raw = storage::MemoryObjectStore::make("live-bkt");
    REQUIRE(
      raw->put("data/001.parquet", std::string_view{parquet_bytes}).is_ok());
    auto gets_after_expiry = std::atomic<int>{0};
    auto expired_flag = std::atomic<bool>{false};
    auto made = file_io::ObjectStoreFileIO::make(
      {}, file_io::ObjectStoreFileIOOptions{
            .retry = storage::RetryPolicy::disabled(),
            .refresh_margin = std::chrono::milliseconds{40},
            .store_factory
            = [&](file_io::CloudTarget const&, file_io::Properties const&)
              -> ice::Result<Arc<storage::ObjectStore const>> {
              return Arc<AuthCheckedStore const>{
                std::in_place,
                raw,
                std::string{"only-v1"},
                [] {
                  return std::string{"only-v1"};
                },
                [&](std::string const&) {
                  if (expired_flag.load()) {
                    gets_after_expiry.fetch_add(1);
                  }
                },
              };
            },
          });
    REQUIRE(made.has_value());
    auto io = std::shared_ptr<ice::FileIO>{std::move(*made)};
    auto* cred = io->AsSupportsStorageCredentials();
    REQUIRE(
      cred
        ->SetStorageCredentials(
          {{.prefix = "s3://live-bkt/",
            .config = {{"s3.access-key-id", "only-v1"},
                       {"s3.secret-access-key", "sk-1"},
                       {"s3.session-token-expires-at-ms",
                        epoch_ms_from_now(std::chrono::milliseconds{200})}}}})
        .has_value());
    auto stream
      = ice::arrow::OpenArrowInputStream(io, uri, parquet_bytes.size());
    REQUIRE(stream.has_value());
    auto r0 = (*stream)->ReadAt(0, 4);
    REQUIRE(r0.ok());
    std::this_thread::sleep_for(std::chrono::milliseconds{250});
    expired_flag.store(true);
    auto r1 = (*stream)->ReadAt(tail_offset, 4);
    CHECK(not r1.ok());
    CHECK(r1.status().ToString().find("expired") != std::string::npos);
    CHECK_EQUAL(gets_after_expiry.load(), 0);
  }
}

} // namespace

} // namespace tenzir::plugins::iceberg
