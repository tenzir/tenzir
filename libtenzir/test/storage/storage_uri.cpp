//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage_uri.hpp"

#include "tenzir/config.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/proxy_settings.hpp"
#include "tenzir/source.hpp"
#include "tenzir/storage/error.hpp"
#include "tenzir/storage_auth.hpp"
#include "tenzir/storage_diagnostics.hpp"
#include "tenzir/test/test.hpp"

#include <arpa/inet.h>
#include <fmt/format.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <atomic>
#include <chrono>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>

namespace tenzir {
namespace {

TEST("S3 URI parser handles documented params, warnings, clamping, and secret "
     "redaction") {
  // Basic URI and scheme prepending.
  auto basic = parse_s3_uri("my-bucket/dir/data.json", /*prepend_scheme=*/true);
  REQUIRE(basic.is_ok());
  CHECK_EQUAL(basic.unwrap().bucket, "my-bucket");
  CHECK_EQUAL(basic.unwrap().key, "dir/data.json");
  CHECK_EQUAL(basic.unwrap().path(), "my-bucket/dir/data.json");
  CHECK(basic.unwrap().warnings.empty());
  CHECK(not basic.unwrap().has_embedded_credentials);
  // Bucket root with trailing slash.
  auto root = parse_s3_uri("s3://my-bucket/");
  REQUIRE(root.is_ok());
  CHECK_EQUAL(root.unwrap().bucket, "my-bucket");
  CHECK_EQUAL(root.unwrap().key, "");
  CHECK_EQUAL(root.unwrap().path(), "my-bucket");
  // Leading slash in object key is preserved verbatim (never aliased!).
  auto leading = parse_s3_uri("s3://my-bucket//events.json");
  REQUIRE(leading.is_ok());
  CHECK_EQUAL(leading.unwrap().bucket, "my-bucket");
  CHECK_EQUAL(leading.unwrap().key, "/events.json");
  CHECK_EQUAL(leading.unwrap().path(), "my-bucket//events.json");
  auto [sb, sk] = split_bucket_and_key(leading.unwrap().path());
  CHECK_EQUAL(sb, "my-bucket");
  CHECK_EQUAL(sk, "/events.json");
  // Documented query parameters and embedded credentials.
  auto full = parse_s3_uri(
    "s3://AKIAEXAMPLE:SUPERSECRET@my-bucket/logs/*.json"
    "?region=eu-central-1&endpoint_override=minio.example:9000&scheme=http"
    "&force_virtual_addressing=true&connect_timeout=5.5&request_timeout=45"
    "&tls_ca_file_path=/etc/ssl/ca.pem&tls_ca_dir_path=/etc/ssl/certs"
    "&tls_verify_certificates=false&allow_bucket_creation=false");
  REQUIRE(full.is_ok());
  auto const& s3 = full.unwrap();
  CHECK(s3.has_embedded_credentials);
  auto const* static_creds
    = try_as<storage::S3StaticCredentials>(s3.config.credentials);
  REQUIRE(static_creds != nullptr);
  CHECK_EQUAL(static_creds->access_key_id, "AKIAEXAMPLE");
  CHECK_EQUAL(static_creds->secret_access_key, "SUPERSECRET");
  CHECK_EQUAL(s3.config.region, Option<std::string>{"eu-central-1"});
  CHECK_EQUAL(s3.config.endpoint,
              Option<std::string>{"http://minio.example:9000"});
  CHECK_EQUAL(s3.config.use_virtual_addressing, Option<bool>{true});
  CHECK_EQUAL(s3.config.connect_timeout, std::chrono::milliseconds{5500});
  CHECK_EQUAL(s3.config.request_timeout, std::chrono::milliseconds{45000});
  CHECK_EQUAL(s3.config.tls.ca_file, Option<std::string>{"/etc/ssl/ca.pem"});
  CHECK_EQUAL(s3.config.tls.ca_path, Option<std::string>{"/etc/ssl/certs"});
  CHECK_EQUAL(s3.config.tls.verify_peer, false);
  CHECK(s3.warnings.empty());
  // `allow_bucket_creation=true`, `scheme=http` without `endpoint_override`,
  // and Arrow-only params emit clear warnings without echoing values.
  auto legacy = parse_s3_uri(
    "s3://my-bucket/a.json?allow_bucket_creation=true&scheme=http"
    "&allow_delayed_open=true&background_writes=false"
    "&allow_bucket_deletion=false&smart_defaults=TOP_SECRET_DEFAULT");
  REQUIRE(legacy.is_ok());
  CHECK_EQUAL(legacy.unwrap().scheme, "https");
  CHECK_EQUAL(legacy.unwrap().warnings.size(), size_t{6});
  for (auto const& warning : legacy.unwrap().warnings) {
    CHECK(warning.find("TOP_SECRET_DEFAULT") == std::string::npos);
  }
  // Huge finite double timeouts clamp safely without UB.
  auto huge = parse_s3_uri(
    "s3://my-bucket/k?connect_timeout=1e300&request_timeout=1e300");
  REQUIRE(huge.is_ok());
  CHECK(huge.unwrap().config.connect_timeout > std::chrono::hours{24});
  CHECK(huge.unwrap().config.request_timeout > std::chrono::hours{24});
  // Unknown parameter names the key while never echoing the secret value.
  auto bad_scheme = parse_s3_uri("s3://my-bucket?scheme=TOP_SECRET_SCHEME");
  REQUIRE(bad_scheme.is_err());
  CHECK(bad_scheme.unwrap_err().find("TOP_SECRET_SCHEME") == std::string::npos);
  auto unknown = parse_s3_uri("s3://my-bucket?bogus_opt=TOP_SECRET_VAL");
  REQUIRE(unknown.is_err());
  CHECK(unknown.unwrap_err().find("bogus_opt") != std::string::npos);
  CHECK(unknown.unwrap_err().find("TOP_SECRET_VAL") == std::string::npos);
  auto conflict = parse_s3_uri(
    "s3://my-bucket?endpoint_override=https://s3.local:9000&scheme=http");
  CHECK(conflict.is_err());
  auto malformed = parse_s3_uri("s3://my-bucket?bad=%ZZ");
  CHECK(malformed.is_err());
  // Percent-decoded URI delimiters in the bucket host are rejected at parse
  // time to prevent SSRF host injection.
  CHECK(parse_s3_uri("s3://evil.com%2f@real/key").is_err());
  CHECK(parse_s3_uri("s3://169.254.169.254%3a80%23/key").is_err());
  CHECK(parse_s3_uri("s3://evil.com%3fx=1/key").is_err());
}

TEST("is_valid_s3_bucket_name rejects invalid names and prevents SSRF before "
     "probing") {
  CHECK(is_valid_s3_bucket_name("abc"));
  CHECK(is_valid_s3_bucket_name("my-bucket.123"));
  CHECK(is_valid_s3_bucket_name(std::string(63, 'a')));
  CHECK(not is_valid_s3_bucket_name(""));
  CHECK(not is_valid_s3_bucket_name("ab"));
  CHECK(not is_valid_s3_bucket_name(std::string(64, 'a')));
  CHECK(not is_valid_s3_bucket_name("My-Bucket"));
  CHECK(not is_valid_s3_bucket_name("-leading"));
  CHECK(not is_valid_s3_bucket_name("trailing-"));
  CHECK(not is_valid_s3_bucket_name(".leading"));
  CHECK(not is_valid_s3_bucket_name("trailing."));
  CHECK(not is_valid_s3_bucket_name("double..dot"));
  CHECK(not is_valid_s3_bucket_name("evil.com@real"));
  CHECK(not is_valid_s3_bucket_name("evil.com/path"));
  CHECK(not is_valid_s3_bucket_name("evil.com:8080"));
  CHECK(not is_valid_s3_bucket_name("evil.com#frag"));
  CHECK(not is_valid_s3_bucket_name("evil.com?x=1"));
  CHECK(not is_valid_s3_bucket_name("has space"));
  // Verify invalid bucket names are rejected before any HTTP request is made.
  auto listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  REQUIRE(listen_fd >= 0);
  auto reuse = int{1};
  ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
  auto addr = sockaddr_in{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  REQUIRE_EQUAL(
    ::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  REQUIRE_EQUAL(::listen(listen_fd, 4), 0);
  auto addr_len = socklen_t{sizeof(addr)};
  REQUIRE_EQUAL(
    ::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);
  auto port = ntohs(addr.sin_port);
  auto hits = std::atomic<int>{0};
  auto stop = std::atomic<bool>{false};
  auto srv = std::thread{[&]() {
    while (not stop.load(std::memory_order_acquire)) {
      auto cfd = ::accept(listen_fd, nullptr, nullptr);
      if (cfd < 0) {
        break;
      }
      hits.fetch_add(1, std::memory_order_acq_rel);
      ::close(cfd);
    }
  }};
  auto probe_url = fmt::format("http://127.0.0.1:{}/probe", port);
  for (auto bad : std::array<std::string_view, 6>{
         "ab", "My-Bucket", "bad..bucket", "evil.com@real", "evil.com/x",
         "evil.com:80"}) {
    CHECK(
      not discover_s3_bucket_region(bad, {}, None{}, probe_url).has_value());
  }
  stop.store(true, std::memory_order_release);
  ::shutdown(listen_fd, SHUT_RDWR);
  ::close(listen_fd);
  srv.join();
  CHECK_EQUAL(hits.load(std::memory_order_acquire), 0);
}

#if TENZIR_ENABLE_STORAGE_S3
TEST("S3Client preserves leading slash object keys on the HTTP wire") {
  auto listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  REQUIRE(listen_fd >= 0);
  auto reuse = int{1};
  ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
  auto addr = sockaddr_in{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  REQUIRE_EQUAL(
    ::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  REQUIRE_EQUAL(::listen(listen_fd, 16), 0);
  auto addr_len = socklen_t{sizeof(addr)};
  REQUIRE_EQUAL(
    ::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);
  auto port = ntohs(addr.sin_port);
  auto stop = std::atomic<bool>{false};
  auto recorded = std::vector<std::string>{};
  auto srv = std::thread{[&]() {
    while (not stop.load(std::memory_order_acquire)) {
      auto cfd = ::accept(listen_fd, nullptr, nullptr);
      if (cfd < 0) {
        break;
      }
      auto buf = std::string(4096, '\0');
      auto n = ::recv(cfd, buf.data(), buf.size(), 0);
      if (n <= 0) {
        ::close(cfd);
        continue;
      }
      buf.resize(static_cast<size_t>(n));
      auto line_end = buf.find("\r\n");
      auto req_line = std::string_view{buf}.substr(0, line_end);
      auto sp1 = req_line.find(' ');
      auto sp2 = req_line.find(' ', sp1 + 1);
      auto method = std::string{req_line.substr(0, sp1)};
      auto target = std::string{req_line.substr(sp1 + 1, sp2 - sp1 - 1)};
      recorded.push_back(method + " " + target);
      auto resp = std::string{};
      if (method == "HEAD") {
        resp = "HTTP/1.1 200 OK\r\nETag: \"e1\"\r\nContent-Length: 5\r\n"
               "Connection: close\r\n\r\n";
      } else if (method == "GET") {
        auto const body = target.find("//events.json") != std::string::npos
                            ? std::string_view{"slash"}
                            : std::string_view{"plain"};
        resp = fmt::format("HTTP/1.1 200 OK\r\nETag: \"e1\"\r\nContent-Length: "
                           "{}\r\n"
                           "Connection: close\r\n\r\n{}",
                           body.size(), body);
      } else if (method == "DELETE") {
        resp = "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n"
               "Connection: close\r\n\r\n";
      } else {
        resp = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n"
               "Connection: close\r\n\r\n";
      }
      std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
      ::close(cfd);
    }
  }};
  auto cfg = storage::S3Config{
    .region = std::string{"us-east-1"},
    .endpoint = fmt::format("http://127.0.0.1:{}", port),
    .use_virtual_addressing = false,
    .credentials = storage::S3AnonymousCredentials{},
    .use_process_proxy = false,
  };
  auto client = storage::S3Client::make(std::move(cfg));
  REQUIRE(client.is_ok());
  auto store = client.unwrap()->bucket("wire-bucket");
  REQUIRE(store->head("events.json").is_ok());
  REQUIRE(store->head("/events.json").is_ok());
  auto g_plain = store->get("events.json");
  auto g_slash = store->get("/events.json");
  REQUIRE(g_plain.is_ok());
  REQUIRE(g_slash.is_ok());
  CHECK_EQUAL(g_plain.unwrap().bytes, "plain");
  CHECK_EQUAL(g_slash.unwrap().bytes, "slash");
  REQUIRE(store->remove("events.json").is_ok());
  REQUIRE(store->remove("/events.json").is_ok());
  stop.store(true, std::memory_order_release);
  ::shutdown(listen_fd, SHUT_RDWR);
  ::close(listen_fd);
  srv.join();
  REQUIRE_EQUAL(recorded.size(), size_t{6});
  CHECK_EQUAL(recorded[0], "HEAD /wire-bucket/events.json");
  CHECK_EQUAL(recorded[1], "HEAD /wire-bucket//events.json");
  CHECK_EQUAL(recorded[2], "GET /wire-bucket/events.json");
  CHECK_EQUAL(recorded[3], "GET /wire-bucket//events.json");
  CHECK_EQUAL(recorded[4], "DELETE /wire-bucket/events.json");
  CHECK_EQUAL(recorded[5], "DELETE /wire-bucket//events.json");
}
#endif

TEST("discover_s3_bucket_region extracts x-amz-bucket-region from HEAD probe") {
  auto listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  REQUIRE(listen_fd >= 0);
  auto reuse = int{1};
  ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
  auto addr = sockaddr_in{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  REQUIRE_EQUAL(
    ::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  REQUIRE_EQUAL(::listen(listen_fd, 4), 0);
  auto addr_len = socklen_t{sizeof(addr)};
  REQUIRE_EQUAL(
    ::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);
  auto port = ntohs(addr.sin_port);
  auto phase = std::atomic<int>{0};
  auto stop = std::atomic<bool>{false};
  auto srv = std::thread{[&]() {
    while (not stop.load(std::memory_order_acquire)) {
      auto cfd = ::accept(listen_fd, nullptr, nullptr);
      if (cfd < 0) {
        break;
      }
      char buf[1024];
      std::ignore = ::recv(cfd, buf, sizeof(buf), 0);
      auto const p = phase.load(std::memory_order_acquire);
      auto resp = std::string{};
      if (p == 0) {
        resp = "HTTP/1.1 301 Moved Permanently\r\n"
               "x-amz-bucket-region: eu-central-1\r\n"
               "Content-Length: 0\r\nConnection: close\r\n\r\n";
      } else if (p == 1) {
        resp = "HTTP/1.1 403 Forbidden\r\n"
               "X-Amz-Bucket-Region: ap-southeast-2\r\n"
               "Content-Length: 0\r\nConnection: close\r\n\r\n";
      } else {
        resp = "HTTP/1.1 404 Not Found\r\n"
               "Content-Length: 0\r\nConnection: close\r\n\r\n";
      }
      std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
      ::close(cfd);
    }
  }};
  auto probe_url = fmt::format("http://127.0.0.1:{}/my-bucket", port);
  auto r1 = discover_s3_bucket_region("my-bucket", {}, None{}, probe_url);
  CHECK_EQUAL(r1, Option<std::string>{"eu-central-1"});
  phase.store(1, std::memory_order_release);
  auto r2 = discover_s3_bucket_region("my-bucket", {}, None{}, probe_url);
  CHECK_EQUAL(r2, Option<std::string>{"ap-southeast-2"});
  phase.store(2, std::memory_order_release);
  auto r3 = discover_s3_bucket_region("my-bucket", {}, None{}, probe_url);
  CHECK(not r3.has_value());
  stop.store(true, std::memory_order_release);
  ::shutdown(listen_fd, SHUT_RDWR);
  ::close(listen_fd);
  srv.join();
}

TEST("apply_s3_proxy wires proxy_for_target and no_proxy") {
  auto proxies = proxy_settings{
    .http_proxy = proxy_url{.url = "http://http-proxy.internal:8080",
                            .host = "http-proxy.internal",
                            .port = 8080,
                            .scheme = "http",
                            .username = None{},
                            .password = None{}},
    .https_proxy = proxy_url{.url = "http://https-proxy.internal:8443",
                             .host = "https-proxy.internal",
                             .port = 8443,
                             .scheme = "http",
                             .username = "alice",
                             .password = "s3cr3t"},
    .no_proxy = std::string{"bypass.internal,.direct.example"},
  };
  auto aws = parse_s3_uri("s3://logs-bucket/events.json?region=us-west-2");
  REQUIRE(aws.is_ok());
  apply_s3_proxy(aws.unwrap().config, aws.unwrap().bucket, proxies);
  CHECK(not aws.unwrap().config.use_process_proxy);
  REQUIRE(aws.unwrap().config.proxy.has_value());
  CHECK_EQUAL(aws.unwrap().config.proxy->host, "https-proxy.internal");
  CHECK_EQUAL(aws.unwrap().config.proxy->port, uint16_t{8443});
  CHECK_EQUAL(aws.unwrap().config.proxy->username,
              Option<std::string>{"alice"});
  auto custom = parse_s3_uri(
    "s3://b/k?endpoint_override=minio.corp.example:9000&scheme=http");
  REQUIRE(custom.is_ok());
  apply_s3_proxy(custom.unwrap().config, custom.unwrap().bucket, proxies);
  REQUIRE(custom.unwrap().config.proxy.has_value());
  CHECK_EQUAL(custom.unwrap().config.proxy->host, "http-proxy.internal");
  CHECK_EQUAL(custom.unwrap().config.proxy->port, uint16_t{8080});
  auto bypassed = parse_s3_uri(
    "s3://b/k?endpoint_override=s3.direct.example:9000&scheme=https");
  REQUIRE(bypassed.is_ok());
  apply_s3_proxy(bypassed.unwrap().config, bypassed.unwrap().bucket, proxies);
  CHECK(not bypassed.unwrap().config.proxy.has_value());
  CHECK(not bypassed.unwrap().config.use_process_proxy);
  auto local
    = parse_s3_uri("s3://b/k?endpoint_override=127.0.0.1:4566&scheme=http");
  REQUIRE(local.is_ok());
  apply_s3_proxy(local.unwrap().config, local.unwrap().bucket, proxies);
  CHECK(not local.unwrap().config.proxy.has_value());
}

TEST("GCS URI parser handles documented params, retry budget, leading slashes, "
     "and errors") {
  auto parsed = parse_gcs_uri(
    "my-gcs-bucket/data/*.json?endpoint_override=127.0.0.1:4443&scheme=http"
    "&project_id=my-proj&retry_limit_seconds=2.5"
    "&default_bucket_location=US",
    /*prepend_scheme=*/true);
  REQUIRE(parsed.is_ok());
  auto const& gcs = parsed.unwrap();
  CHECK_EQUAL(gcs.bucket, "my-gcs-bucket");
  CHECK_EQUAL(gcs.key, "data/*.json");
  CHECK_EQUAL(gcs.path(), "my-gcs-bucket/data/*.json");
  CHECK_EQUAL(gcs.config.endpoint,
              Option<std::string>{"http://127.0.0.1:4443"});
  CHECK_EQUAL(gcs.config.project_id, Option<std::string>{"my-proj"});
  // `retry_limit_seconds` does NOT overwrite `default_stall_timeout`; it maps
  // to a bounded RetryPolicy instead.
  CHECK_EQUAL(gcs.config.default_stall_timeout, std::chrono::seconds{60});
  auto retry = make_gcs_retry_policy(gcs);
  CHECK(retry.max_retries > 0u);
  CHECK(retry.max_delay <= std::chrono::milliseconds{2500});
  CHECK_EQUAL(gcs.warnings.size(), size_t{1});
  // Exact leading-slash key preservation.
  auto leading = parse_gcs_uri("gs://my-gcs-bucket//events.json");
  REQUIRE(leading.is_ok());
  CHECK_EQUAL(leading.unwrap().key, "/events.json");
  CHECK_EQUAL(leading.unwrap().path(), "my-gcs-bucket//events.json");
  // `scheme=http` without `endpoint_override` warns and keeps HTTPS.
  auto http_no_ep = parse_gcs_uri("gs://my-gcs-bucket/a?scheme=http");
  REQUIRE(http_no_ep.is_ok());
  CHECK_EQUAL(http_no_ep.unwrap().scheme, "https");
  CHECK_EQUAL(http_no_ep.unwrap().warnings.size(), size_t{1});
  // Huge `retry_limit_seconds` clamps without UB.
  auto huge = parse_gcs_uri("gs://b/k?retry_limit_seconds=1e300");
  REQUIRE(huge.is_ok());
  CHECK(make_gcs_retry_policy(huge.unwrap()).max_retries > 0u);
  // Unknown param names the key without echoing its secret value.
  auto unknown = parse_gcs_uri("gs://bucket?bad_gcs_opt=TOP_SECRET_GCS");
  REQUIRE(unknown.is_err());
  CHECK(unknown.unwrap_err().find("bad_gcs_opt") != std::string::npos);
  CHECK(unknown.unwrap_err().find("TOP_SECRET_GCS") == std::string::npos);
}

TEST("Azure URI parser supports all five shapes, exact credential kinds, user "
     "delegation SAS, proxy, and redaction") {
  // 1. HTTPS Blob URL.
  auto blob_https
    = parse_azure_uri("https://myacct.blob.core.windows.net/mycont/a/b.json");
  REQUIRE(blob_https.is_ok());
  CHECK_EQUAL(blob_https.unwrap().account_name, "myacct");
  CHECK_EQUAL(blob_https.unwrap().container, "mycont");
  CHECK_EQUAL(blob_https.unwrap().key, "a/b.json");
  CHECK_EQUAL(blob_https.unwrap().path(), "mycont/a/b.json");
  CHECK_EQUAL(blob_https.unwrap().config.service_url,
              Option<std::string>{"https://myacct.blob.core.windows.net"});
  // 2. HTTPS ADLS Gen2 DFS URL.
  auto dfs_https
    = parse_azure_uri("https://myacct.dfs.core.windows.net/mycont/prefix");
  REQUIRE(dfs_https.is_ok());
  CHECK_EQUAL(dfs_https.unwrap().account_name, "myacct");
  CHECK_EQUAL(dfs_https.unwrap().container, "mycont");
  CHECK_EQUAL(dfs_https.unwrap().key, "prefix");
  CHECK_EQUAL(dfs_https.unwrap().account_blob_url,
              "https://myacct.blob.core.windows.net");
  CHECK_EQUAL(dfs_https.unwrap().account_dfs_url,
              "https://myacct.dfs.core.windows.net");
  // 3. ABFSS ADLS Gen2 `<container>@<account>.dfs.core.windows.net`.
  auto abfss
    = parse_azure_uri("abfss://logs@myacct.dfs.core.windows.net/2026/*.json");
  REQUIRE(abfss.is_ok());
  CHECK_EQUAL(abfss.unwrap().account_name, "myacct");
  CHECK_EQUAL(abfss.unwrap().container, "logs");
  CHECK_EQUAL(abfss.unwrap().key, "2026/*.json");
  // 4. Azurite custom host with `enable_tls=false`.
  auto azurite = parse_azure_uri(
    "abfs://devstoreaccount1@127.0.0.1:10000/test-cont/data.json"
    "?enable_tls=false&background_writes=true");
  REQUIRE(azurite.is_ok());
  CHECK_EQUAL(azurite.unwrap().account_name, "devstoreaccount1");
  CHECK_EQUAL(azurite.unwrap().container, "test-cont");
  CHECK_EQUAL(azurite.unwrap().key, "data.json");
  CHECK_EQUAL(azurite.unwrap().config.service_url,
              Option<std::string>{"http://127.0.0.1:10000/devstoreaccount1"});
  CHECK_EQUAL(azurite.unwrap().warnings.size(), size_t{1});
  // 5. Short form `az://` with sovereign authority and user-delegation SAS
  //    params (`saoid`, `suoid`, `scid`).
  auto sas = parse_azure_uri(
    "az://myacct@mycont/data.json?blob_storage_authority=.blob.core."
    "usgovcloudapi.net&sv=2021-08-06&sp=r&saoid=111&suoid=222&scid=333"
    "&sig=SUPER_SECRET_SIG");
  REQUIRE(sas.is_ok());
  CHECK(sas.unwrap().has_sas_token);
  CHECK_EQUAL(sas.unwrap().config.service_url,
              Option<std::string>{"https://"
                                  "myacct.blob.core.usgovcloudapi.net"});
  auto const* sas_creds = try_as<storage::AzureSasTokenCredentials>(
    sas.unwrap().config.credentials);
  REQUIRE(sas_creds != nullptr);
  CHECK(sas_creds->sas_token.find("saoid=111") != std::string::npos);
  CHECK(sas_creds->sas_token.find("suoid=222") != std::string::npos);
  CHECK(sas_creds->sas_token.find("scid=333") != std::string::npos);
  // Explicit `credential_kind` values bind to exact Azure Identity credentials
  // (never silently widened to `AzureDefaultCredentials`).
#if TENZIR_ENABLE_STORAGE_AZURE
  for (auto [kind_str, expected_kind] :
       std::array<std::pair<std::string_view, AzureCredentialKind>, 4>{{
         {"cli", AzureCredentialKind::cli},
         {"environment", AzureCredentialKind::environment},
         {"workload_identity", AzureCredentialKind::workload_identity},
         {"managed_identity", AzureCredentialKind::managed_identity},
       }}) {
    auto parsed = parse_azure_uri(
      fmt::format("az://myacct@mycont/data.json?credential_kind={}", kind_str));
    REQUIRE(parsed.is_ok());
    CHECK_EQUAL(parsed.unwrap().query_credential_kind,
                Option<AzureCredentialKind>{expected_kind});
    auto applied = apply_azure_auth(parsed.unwrap(), {});
    REQUIRE(applied.is_ok());
    CHECK(is<storage::AzureTokenProviderCredentials>(
      parsed.unwrap().config.credentials));
  }
  // Standalone `client_id` binds to user-assigned ManagedIdentityCredential.
  auto uami = parse_azure_uri(
    "az://myacct@mycont/"
    "data.json?client_id=00000000-0000-0000-0000-000000000001");
  REQUIRE(uami.is_ok());
  CHECK_EQUAL(
    uami.unwrap().query_credential_kind,
    Option<AzureCredentialKind>{AzureCredentialKind::managed_identity});
  REQUIRE(apply_azure_auth(uami.unwrap(), {}).is_ok());
  CHECK(is<storage::AzureTokenProviderCredentials>(
    uami.unwrap().config.credentials));
#endif
  // Conflicting credential params are rejected.
  CHECK(
    parse_azure_uri("az://myacct@mycont/k?credential_kind=cli&client_id=abc")
      .is_err());
  CHECK(parse_azure_uri("az://myacct@mycont/"
                        "k?credential_kind=anonymous&sv=2021-08-06&sig=x")
          .is_err());
  // Secret-safe error on invalid credential_kind and unknown param key.
  auto bad = parse_azure_uri(
    "az://myacct/mycont?credential_kind=TOP_SECRET_AZURE_MARKER");
  REQUIRE(bad.is_err());
  CHECK(bad.unwrap_err().find("TOP_SECRET_AZURE_MARKER") == std::string::npos);
  auto unk
    = parse_azure_uri("az://myacct/mycont?weird_az_opt=TOP_SECRET_AZ_VAL");
  REQUIRE(unk.is_err());
  CHECK(unk.unwrap_err().find("weird_az_opt") != std::string::npos);
  CHECK(unk.unwrap_err().find("TOP_SECRET_AZ_VAL") == std::string::npos);
  // Proxy resolution with no_proxy.
  auto proxies = proxy_settings{
    .http_proxy = None{},
    .https_proxy = proxy_url{.url = "http://proxy.corp:8443",
                             .host = "proxy.corp",
                             .port = 8443,
                             .scheme = "http",
                             .username = None{},
                             .password = None{}},
    .no_proxy = std::string{".blob.core.usgovcloudapi.net"},
  };
  apply_azure_proxy(blob_https.unwrap().config, proxies);
  REQUIRE(blob_https.unwrap().config.proxy.has_value());
  CHECK_EQUAL(blob_https.unwrap().config.proxy->host, "proxy.corp");
  apply_azure_proxy(sas.unwrap().config, proxies);
  CHECK(not sas.unwrap().config.proxy.has_value());
}

TEST("rendered storage diagnostics never leak literal URL credentials or SAS "
     "tokens") {
  CHECK_EQUAL(sanitize_storage_url("s3://AKIA:SECRET@mybucket/path/"
                                   "file.json?secret_key=TOP_SECRET#frag"),
              "s3://mybucket/path/file.json");
  auto source_code = std::string{
    "from_s3 \"s3://AKIA:LITERAL_URL_SECRET@mybucket/path/file.json\"\n"};
  auto source_map = SourceMap{};
  source_map.add_source(Source::new_source(source_code, "test.tql", true));
  auto rendered = std::ostringstream{};
  auto printer
    = make_diagnostic_printer(source_map, color_diagnostics::no, rendered);
  auto err = storage::Error{
    .kind = storage::ErrorKind::forbidden,
    .provider = storage::Provider::s3,
    .op = storage::Op::get,
    .location = "s3://mybucket/path/file.json",
    .http_status = 403,
    .code = "AccessDenied",
    .detail = "access denied",
  };
  emit_storage_error("failed to read object", err, *printer);
  auto warnings = std::vector<std::string>{
    "ignoring unsupported S3 URI query parameter `background_writes`"};
  emit_storage_uri_warnings(warnings, *printer);
  auto text = rendered.str();
  CHECK(text.find("failed to read object") != std::string::npos);
  CHECK(text.find("background_writes") != std::string::npos);
  CHECK(text.find("LITERAL_URL_SECRET") == std::string::npos);
}

} // namespace
} // namespace tenzir
