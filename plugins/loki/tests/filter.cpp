//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/filter.hpp"

#include "tenzir/plugins/loki/dedup.hpp"
#include "tenzir/plugins/loki/storage.hpp"

#include <tenzir/async/scope.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/storage_uri.hpp>
#include <tenzir/test/nova.hpp>
#include <tenzir/test/registry.hpp>
#include <tenzir/test/test.hpp>
#include <tenzir/tql2/parser.hpp>
#include <tenzir/tql2/registry.hpp>
#include <tenzir/tql2/resolve.hpp>

#include <arpa/inet.h>
#include <folly/CancellationToken.h>
#include <folly/coro/BlockingWait.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>

#include <atomic>
#include <chrono>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <set>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace tenzir;
using namespace tenzir::plugins::loki;

namespace {

auto parse_where_expr(std::string_view expr_src, bool resolve = true)
  -> ast::expression {
  auto dh = collecting_diagnostic_handler{};
  auto provider = session_provider::make(dh, test::builtin_registry());
  auto session = provider.as_session();
  auto parsed = parse_expression_with_location_override(
    expr_src, location::unknown, session);
  REQUIRE(parsed);
  if (resolve) {
    REQUIRE(resolve_entities(*parsed, ExternPrelude::empty(), session));
  }
  return std::move(*parsed);
}

} // namespace

TEST("extract_pushdown translates timestamp, tenant, and labels predicates") {
  auto exprs = std::vector<ast::expression>{
    parse_where_expr(
      R"(timestamp >= 2023-11-14T22:13:20.000Z and timestamp < 2023-11-14T22:14:20.000Z)"),
    parse_where_expr(R"(tenant in ["team-a", "team-b"])"),
    parse_where_expr(
      R"(labels.app == "nginx" and labels["env"] != "dev" and labels.host.match_regex("^web-[0-9]+$"))"),
    parse_where_expr(R"(line.search("error"))"),
  };
  auto constraints = extract_pushdown(exprs);
  CHECK(not constraints.impossible);
  REQUIRE(constraints.min_time_ns);
  REQUIRE(constraints.max_time_ns);
  CHECK_EQUAL(*constraints.min_time_ns, 1'700'000'000'000'000'000LL);
  CHECK_EQUAL(*constraints.max_time_ns, 1'700'000'059'999'999'999LL);
  CHECK_EQUAL(*constraints.min_time_ms(), 1'700'000'000'000LL);
  CHECK_EQUAL(*constraints.max_time_ms(), 1'700'000'060'000LL);
  CHECK(constraints.allows_tenant("team-a"));
  CHECK(constraints.allows_tenant("team-b"));
  CHECK(not constraints.allows_tenant("team-c"));
  REQUIRE_EQUAL(constraints.label_matchers.size(), size_t{3});
  CHECK_EQUAL(constraints.label_matchers[0].name, "app");
  CHECK_EQUAL(constraints.label_matchers[0].op, MatchOp::eq);
  CHECK_EQUAL(constraints.label_matchers[0].value, "nginx");
  CHECK_EQUAL(constraints.label_matchers[1].name, "env");
  CHECK_EQUAL(constraints.label_matchers[1].op, MatchOp::neq);
  CHECK_EQUAL(constraints.label_matchers[1].value, "dev");
  CHECK_EQUAL(constraints.label_matchers[2].name, "host");
  CHECK_EQUAL(constraints.label_matchers[2].op, MatchOp::regex_eq);
  CHECK(constraints.label_matchers[2].matches("web-42"));
  CHECK(not constraints.label_matchers[2].matches("api-42"));
}

TEST("extract_pushdown leaves empty-string negation and reserved labels "
     "residual") {
  // `labels.x? != ""` must NOT be pushed to Loki `x!=""` (which drops absent
  // labels, disagreeing with TQL's `null != "" == true`).
  auto exprs = std::vector<ast::expression>{
    parse_where_expr(R"(labels.missing? != "")"),
    parse_where_expr(R"(labels.missing? == "")"),
    parse_where_expr(R"(labels.__name__? == "logs")"),
    parse_where_expr(R"(labels.__loki_tenant__? == "team-a")"),
    parse_where_expr(R"(labels.host.match_regex("^web-[0-9]+$"))",
                     /*resolve=*/false),
  };
  auto constraints = extract_pushdown(exprs);
  CHECK(not constraints.impossible);
  CHECK(constraints.label_matchers.empty());
}

TEST("extract_pushdown detects contradictions and handles OR/NOT soundly") {
  auto bad_time = std::vector<ast::expression>{
    parse_where_expr(
      R"(timestamp >= 2023-11-15T00:00:00Z and timestamp < 2023-11-14T00:00:00Z)"),
  };
  CHECK(extract_pushdown(bad_time).impossible);
  auto or_tenants = std::vector<ast::expression>{
    parse_where_expr(R"(tenant == "alpha" or tenant == "beta")"),
  };
  auto c_or = extract_pushdown(or_tenants);
  CHECK(not c_or.impossible);
  CHECK(c_or.allows_tenant("alpha"));
  CHECK(c_or.allows_tenant("beta"));
  CHECK(not c_or.allows_tenant("gamma"));
  auto empty_in = std::vector<ast::expression>{
    parse_where_expr(R"(labels.app in [])"),
  };
  CHECK(extract_pushdown(empty_in).impossible);
  auto list_in = std::vector<ast::expression>{
    parse_where_expr(R"(labels.app in ["api.v1", "worker"])"),
  };
  auto c_in = extract_pushdown(list_in);
  REQUIRE_EQUAL(c_in.label_matchers.size(), size_t{1});
  CHECK(c_in.label_matchers[0].matches("api.v1"));
  CHECK(c_in.label_matchers[0].matches("worker"));
  CHECK(not c_in.label_matchers[0].matches("apiXv1"));
}

TEST("StreamDeduplicator handles ordered watermarks, interleaved streams, and "
     "byte cap") {
  auto dedup = StreamDeduplicator{};
  auto e1 = ChunkEntry{.timestamp_ns = 1000, .line = "a"};
  auto e2 = ChunkEntry{
    .timestamp_ns = 2000,
    .line = "b",
    .structured_metadata = {{"k2", "v2"}, {"k1", "v1"}},
  };
  auto e2_reordered = ChunkEntry{
    .timestamp_ns = 2000,
    .line = "b",
    .structured_metadata = {{"k1", "v1"}, {"k2", "v2"}},
  };
  auto e3 = ChunkEntry{.timestamp_ns = 3000, .line = "c"};
  // Ordered chunks with safe watermark eviction.
  dedup.begin_ordered_chunk("team-a", 1, 1000);
  CHECK_EQUAL(dedup.accept(e1).unwrap(), true);
  CHECK_EQUAL(dedup.accept(e2).unwrap(), true);
  dedup.begin_ordered_chunk("team-a", 1, 2000);
  CHECK_EQUAL(dedup.retained_count(), size_t{1});
  CHECK_EQUAL(dedup.accept(e2_reordered).unwrap(), false);
  CHECK_EQUAL(dedup.accept(e3).unwrap(), true);
  // Ordered stream switch resets previous stream.
  dedup.begin_ordered_chunk("team-a", 2, 1000);
  CHECK_EQUAL(dedup.retained_count(), size_t{0});
  CHECK_EQUAL(dedup.accept(e2).unwrap(), true);
  // Unordered / carved chunks interleaved A -> B -> A keep stream A state.
  auto unord = StreamDeduplicator{};
  unord.begin_unordered_chunk("team-a", 10);
  CHECK_EQUAL(unord.accept(e1).unwrap(), true);
  unord.begin_unordered_chunk("team-a", 20);
  CHECK_EQUAL(unord.accept(e2).unwrap(), true);
  unord.begin_unordered_chunk("team-a", 10);
  CHECK_EQUAL(unord.accept(e1).unwrap(), false);
  // Byte budget returns an error instead of silently evicting active entries.
  auto tiny = StreamDeduplicator{/*max_retained_bytes=*/64};
  tiny.begin_unordered_chunk("team-a", 1);
  auto big = ChunkEntry{.timestamp_ns = 1, .line = std::string(100, 'x')};
  CHECK(tiny.accept(big).is_err());
  // Repeated identical entries within one chunk preserve their multiplicity,
  // while cross-chunk replicas suppress duplicates up to committed count.
  auto multi = StreamDeduplicator{};
  auto rep = ChunkEntry{
    .timestamp_ns = 5000,
    .line = "retry",
    .structured_metadata = {{"k", "v"}},
  };
  // Chunk 1: 3 legitimate identical entries -> all 3 emitted.
  multi.begin_ordered_chunk("team-a", 42, 5000);
  CHECK_EQUAL(multi.accept(rep).unwrap(), true);
  CHECK_EQUAL(multi.accept(rep).unwrap(), true);
  CHECK_EQUAL(multi.accept(rep).unwrap(), true);
  // Chunk 2 (exact replica): all 3 copies suppressed.
  multi.begin_ordered_chunk("team-a", 42, 5000);
  CHECK_EQUAL(multi.accept(rep).unwrap(), false);
  CHECK_EQUAL(multi.accept(rep).unwrap(), false);
  CHECK_EQUAL(multi.accept(rep).unwrap(), false);
  // Chunk 3 (partial overlap with a 4th copy): first 3 suppressed, 4th emitted.
  multi.begin_ordered_chunk("team-a", 42, 5000);
  CHECK_EQUAL(multi.accept(rep).unwrap(), false);
  CHECK_EQUAL(multi.accept(rep).unwrap(), false);
  CHECK_EQUAL(multi.accept(rep).unwrap(), false);
  CHECK_EQUAL(multi.accept(rep).unwrap(), true);
}

TEST("millisecond view bound rounding handles positive and negative sub-ms "
     "timestamps") {
  // Positive exact and fractional nanosecond bounds.
  CHECK_EQUAL(ceil_ns_to_ms(1'000'000'000LL), int64_t{1000});
  CHECK_EQUAL(ceil_ns_to_ms(1'000'000'001LL), int64_t{1001});
  CHECK_EQUAL(ceil_ns_to_ms(1'000'999'999LL), int64_t{1001});
  CHECK_EQUAL(floor_ns_to_ms(1'000'000'000LL), int64_t{1000});
  CHECK_EQUAL(floor_ns_to_ms(1'000'999'999LL), int64_t{1000});
  CHECK_EQUAL(floor_ns_to_ms(999'999'999LL), int64_t{999});
  // Negative (pre-1970) exact and fractional nanosecond bounds.
  CHECK_EQUAL(ceil_ns_to_ms(0LL), int64_t{0});
  CHECK_EQUAL(ceil_ns_to_ms(-1LL), int64_t{0});
  CHECK_EQUAL(ceil_ns_to_ms(-999'999LL), int64_t{0});
  CHECK_EQUAL(ceil_ns_to_ms(-1'000'000LL), int64_t{-1});
  CHECK_EQUAL(ceil_ns_to_ms(-1'000'001LL), int64_t{-1});
  CHECK_EQUAL(ceil_ns_to_ms(-1'999'999LL), int64_t{-1});
  CHECK_EQUAL(ceil_ns_to_ms(-2'000'000LL), int64_t{-2});
  CHECK_EQUAL(floor_ns_to_ms(0LL), int64_t{0});
  CHECK_EQUAL(floor_ns_to_ms(-1LL), int64_t{-1});
  CHECK_EQUAL(floor_ns_to_ms(-999'999LL), int64_t{-1});
  CHECK_EQUAL(floor_ns_to_ms(-1'000'000LL), int64_t{-1});
  CHECK_EQUAL(floor_ns_to_ms(-1'000'001LL), int64_t{-2});
  CHECK_EQUAL(floor_ns_to_ms(-1'999'999LL), int64_t{-2});
  CHECK_EQUAL(floor_ns_to_ms(-2'000'000LL), int64_t{-2});
  // Extreme bounds do not overflow.
  CHECK_EQUAL(ceil_ns_to_ms(std::numeric_limits<int64_t>::max()),
              int64_t{9'223'372'036'855LL});
  CHECK_EQUAL(floor_ns_to_ms(std::numeric_limits<int64_t>::min()),
              int64_t{-9'223'372'036'855LL});
}

TEST("period table overlap checks Loki 4 24h TSDB windows") {
  // Period 19723 under 24h = 2024-01-01 (1704067200000..1704153599999).
  constexpr auto jan_2024_ms = int64_t{1'704'067'200'000LL};
  constexpr auto h24_ms = int64_t{86'400'000LL};
  CHECK_EQUAL(period_table_start_ms("index_19723"),
              Option<int64_t>{jan_2024_ms});
  CHECK(period_table_overlaps("index_19723", jan_2024_ms, jan_2024_ms + 1000));
  CHECK(period_table_overlaps("index_19723", jan_2024_ms - 1000, jan_2024_ms));
  CHECK(not period_table_overlaps("index_19723", jan_2024_ms + h24_ms,
                                  jan_2024_ms + 2 * h24_ms));
  CHECK(not period_table_overlaps("index_19723", 1'704'000'000'000LL,
                                  1'704'010'000'000LL));
}

TEST("ArchiveStorage redacts secrets, enforces containment, isolates cache, "
     "and classifies indexes") {
  // Secret values in URLs must never appear in diagnostics.
  auto bad_s3 = ArchiveStorage::open(
    "s3://bucket?secret_key=SUPER_SECRET_TOKEN&bad=%ZZ", {});
  REQUIRE(bad_s3.is_err());
  CHECK(bad_s3.unwrap_err().find("SUPER_SECRET_TOKEN") == std::string::npos);
  // Conflicting auth options are rejected cleanly.
  CHECK(ArchiveStorage::open("az://acct/cont", {.anonymous = true}).is_err());
  CHECK(ArchiveStorage::open("s3://user:SUPER_SECRET_PW@bucket/pfx",
                             {.anonymous = true})
          .is_err());
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_loki_storage_security";
  std::filesystem::remove_all(tmp);
  auto archive1 = tmp / "archive1";
  auto archive2 = tmp / "archive2";
  auto outside = tmp / "outside_secret.txt";
  auto cache_dir = tmp / "cache";
  std::filesystem::create_directories(archive1 / "index" / "index_19675"
                                      / "team-a");
  std::filesystem::create_directories(archive2 / "index" / "index_19675"
                                      / "team-a");
  {
    std::ofstream{outside} << "secret-outside";
    std::ofstream{archive1 / "index" / "index_19675" / "team-a" / "a.tsdb"}
      << "tsdb-archive-one";
    std::ofstream{archive2 / "index" / "index_19675" / "team-a" / "a.tsdb"}
      << "tsdb-archive-two";
  }
  // Cache overlapping local archive directory must be rejected.
  CHECK(
    ArchiveStorage::open(archive1.string(), {}, archive1 / "cache").is_err());
  CHECK(ArchiveStorage::open(archive1.string(), {}, archive1).is_err());
  CHECK(ArchiveStorage::open(archive1.string(), {}, tmp).is_err());
  // Two distinct archives with identical relative paths/sizes must NOT collide
  // in the same cache directory.
  auto st1 = ArchiveStorage::open(archive1.string(), {}, cache_dir);
  auto st2 = ArchiveStorage::open(archive2.string(), {}, cache_dir);
  REQUIRE(st1.is_ok());
  REQUIRE(st2.is_ok());
  auto d1 = st1.unwrap().discover({});
  auto d2 = st2.unwrap().discover({});
  REQUIRE(d1.is_ok());
  REQUIRE(d2.is_ok());
  auto w1 = std::vector<std::string>{};
  auto w2 = std::vector<std::string>{};
  auto r1
    = st1.unwrap().read_index_object(d1.unwrap().index_files[0], 1_Mi, w1);
  auto r2
    = st2.unwrap().read_index_object(d2.unwrap().index_files[0], 1_Mi, w2);
  REQUIRE(r1.is_ok());
  REQUIRE(r2.is_ok());
  CHECK(not r1.unwrap().from_cache);
  CHECK(not r2.unwrap().from_cache);
  CHECK_EQUAL(
    std::string_view(reinterpret_cast<char const*>(r1.unwrap().bytes.data()),
                     r1.unwrap().bytes.size()),
    "tsdb-archive-one");
  CHECK_EQUAL(
    std::string_view(reinterpret_cast<char const*>(r2.unwrap().bytes.data()),
                     r2.unwrap().bytes.size()),
    "tsdb-archive-two");
  // Second read hits cache and reports `from_cache == true`.
  auto r1_cached
    = st1.unwrap().read_index_object(d1.unwrap().index_files[0], 1_Mi, w1);
  REQUIRE(r1_cached.is_ok());
  CHECK(r1_cached.unwrap().from_cache);
  // Escaping symlink inside local archive must be refused.
  auto escape_link = archive1 / "escape_chunk";
  std::filesystem::create_symlink(outside, escape_link);
  CHECK(st1.unwrap().read_object(escape_link.string(), 1_Mi).is_err());
  // Time-pruned TSDB archive must still report `has_index == true` (0 files,
  // NOT indexless fallback!).
  auto future_constraints = PushdownConstraints{};
  future_constraints.min_time_ns = 2'000'000'000'000'000'000LL;
  auto pruned_d = st1.unwrap().discover(future_constraints);
  REQUIRE(pruned_d.is_ok());
  CHECK(pruned_d.unwrap().has_index);
  CHECK(pruned_d.unwrap().index_files.empty());
  // Empty stray `index/empty_dir/` must NOT disable indexless fallback.
  auto stray = tmp / "stray";
  std::filesystem::create_directories(stray / "index" / "empty_dir");
  std::ofstream{stray / "carved.bin"} << "raw";
  auto st_stray = ArchiveStorage::open(stray.string(), {});
  REQUIRE(st_stray.is_ok());
  auto d_stray = st_stray.unwrap().discover({});
  REQUIRE(d_stray.is_ok());
  CHECK(not d_stray.unwrap().has_index);
  REQUIRE_EQUAL(d_stray.unwrap().direct_chunks.size(), size_t{1});
  // Legacy BoltDB `.db` index must return a clear unsupported error, including
  // mixed legacy BoltDB + TSDB histories unless narrowed to TSDB-only periods.
  auto legacy = tmp / "legacy_boltdb";
  std::filesystem::create_directories(legacy / "index" / "index_19675");
  std::ofstream{legacy / "index" / "index_19675" / "shipper.db.gz"} << "legacy";
  auto st_legacy = ArchiveStorage::open(legacy.string(), {});
  REQUIRE(st_legacy.is_ok());
  CHECK(st_legacy.unwrap().discover({}).is_err());
  auto mixed = tmp / "mixed_legacy_tsdb";
  std::filesystem::create_directories(mixed / "index" / "index_19674");
  std::filesystem::create_directories(mixed / "index" / "index_19675"
                                      / "team-a");
  std::ofstream{mixed / "index" / "index_19674" / "shipper.db.gz"} << "legacy";
  std::ofstream{mixed / "index" / "index_19675" / "team-a" / "c.tsdb"}
    << "tsdb";
  auto st_mixed = ArchiveStorage::open(mixed.string(), {});
  REQUIRE(st_mixed.is_ok());
  auto d_mixed = st_mixed.unwrap().discover({});
  REQUIRE(d_mixed.is_err());
  CHECK(d_mixed.unwrap_err().find("mixed legacy BoltDB and TSDB")
        != std::string::npos);
  auto d_mixed_inv = st_mixed.unwrap().discover({}, /*include_all=*/true);
  REQUIRE(d_mixed_inv.is_err());
  CHECK(d_mixed_inv.unwrap_err().find("mixed legacy BoltDB and TSDB")
        != std::string::npos);
  // Narrowing strictly to TSDB-only period `index_19675` succeeds cleanly.
  auto tsdb_only_constraints = PushdownConstraints{};
  tsdb_only_constraints.min_time_ns = int64_t{19675} * 86'400'000 * 1'000'000;
  auto d_mixed_narrow = st_mixed.unwrap().discover(tsdb_only_constraints);
  REQUIRE(d_mixed_narrow.is_ok());
  CHECK(d_mixed_narrow.unwrap().has_index);
  CHECK_EQUAL(d_mixed_narrow.unwrap().index_files.size(), size_t{1});
  // Secret markers in invalid S3 `scheme` or Azure `credential_kind` must
  // never be echoed in error diagnostics.
  {
    auto s3_scheme = ArchiveStorage::open(
      "s3://mybucket?scheme=TOP_SECRET_SCHEME_MARKER", {.anonymous = true});
    REQUIRE(s3_scheme.is_err());
    CHECK(s3_scheme.unwrap_err().find("TOP_SECRET_SCHEME_MARKER")
          == std::string::npos);
    auto az_cred = ArchiveStorage::open(
      "az://myacct/mycont?credential_kind=TOP_SECRET_AZURE_MARKER", {});
    REQUIRE(az_cred.is_err());
    CHECK(az_cred.unwrap_err().find("TOP_SECRET_AZURE_MARKER")
          == std::string::npos);
  }
#ifdef TENZIR_LOKI_S3
  // Stalled cloud HTTP read must be interrupted promptly by CancellationToken
  // rather than blocking until the SDK socket timeout.
  {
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
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto srv = std::thread{[&]() {
      auto cfd = ::accept(listen_fd, nullptr, nullptr);
      if (cfd >= 0) {
        while (not stop_srv.load(std::memory_order_acquire)) {
          std::this_thread::sleep_for(std::chrono::milliseconds{10});
        }
        // Send a non-retryable HTTP 404 on teardown so AWS SDK's background
        // connection finishes immediately instead of retrying TCP reset.
        auto const resp = std::string_view{
          "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: "
          "close\r\n\r\n"};
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto url = fmt::format(
      "s3://testbucket?endpoint_override=127.0.0.1:{}&scheme=http", port);
    auto s3_st = ArchiveStorage::open(url, {.anonymous = true});
    REQUIRE(s3_st.is_ok());
    auto cs = folly::CancellationSource{};
    auto cancel_thread = std::thread{[&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds{80});
      cs.requestCancellation();
    }};
    auto t0 = std::chrono::steady_clock::now();
    auto read_res = s3_st.unwrap().read_object("testbucket/stalled.chunk", 1_Mi,
                                               cs.getToken());
    auto elapsed = std::chrono::steady_clock::now() - t0;
    cancel_thread.join();
    CHECK(read_res.is_err());
    CHECK_EQUAL(read_res.unwrap_err(), "cancelled");
    CHECK(elapsed < std::chrono::seconds{2});
    // Release the stalled server socket cleanly so Arrow's background IO thread
    // exits promptly before finalizing S3.
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
  // Remote mixed legacy BoltDB + TSDB archive over S3 must also fail closed
  // rather than silently omitting legacy periods.
  {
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
    REQUIRE_EQUAL(::listen(listen_fd, 8), 0);
    auto addr_len = socklen_t{sizeof(addr)};
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto srv = std::thread{[&]() {
      auto const all_keys = std::vector<std::string>{
        "index/index_19674/shipper.db.gz",
        "index/index_19675/team-a/compacted.tsdb",
      };
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto sp2 = sp1 == std::string_view::npos ? std::string_view::npos
                                                 : req_line.find(' ', sp1 + 1);
        auto method = sp1 == std::string_view::npos ? std::string_view{}
                                                    : req_line.substr(0, sp1);
        auto target = sp2 == std::string_view::npos
                        ? std::string_view{}
                        : req_line.substr(sp1 + 1, sp2 - sp1 - 1);
        if (method == "HEAD") {
          auto const resp
            = std::string_view{"HTTP/1.1 200 OK\r\nContent-Length: "
                               "0\r\nConnection: close\r\n\r\n"};
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        auto extract_q = [&](std::string_view key) -> std::string {
          auto q = target.find('?');
          if (q == std::string_view::npos) {
            return {};
          }
          auto qs = target.substr(q + 1);
          auto needle = fmt::format("{}=", key);
          auto pos = qs.find(needle);
          if (pos == std::string_view::npos) {
            return {};
          }
          pos += needle.size();
          auto amp = qs.find('&', pos);
          auto raw
            = qs.substr(pos, amp == std::string_view::npos ? amp : amp - pos);
          auto decoded = std::string{};
          for (auto i = size_t{0}; i < raw.size(); ++i) {
            if (raw[i] == '%' and i + 2 < raw.size() and raw[i + 1] == '2'
                and (raw[i + 2] == 'F' or raw[i + 2] == 'f')) {
              decoded.push_back('/');
              i += 2;
            } else {
              decoded.push_back(raw[i]);
            }
          }
          return decoded;
        };
        auto prefix = extract_q("prefix");
        auto delim = extract_q("delimiter");
        auto contents = std::string{};
        auto prefixes = std::set<std::string>{};
        for (auto const& k : all_keys) {
          if (not k.starts_with(prefix)) {
            continue;
          }
          auto tail = std::string_view{k}.substr(prefix.size());
          if (not delim.empty()) {
            if (auto dpos = tail.find(delim); dpos != std::string_view::npos) {
              prefixes.insert(
                fmt::format("{}{}{}", prefix, tail.substr(0, dpos), delim));
              continue;
            }
          }
          contents += fmt::format("<Contents><Key>{}</"
                                  "Key><LastModified>2023-11-14T22:13:20.000Z"
                                  "</LastModified><Size>10</Size></Contents>",
                                  k);
        }
        auto cp_xml = std::string{};
        for (auto const& p : prefixes) {
          cp_xml += fmt::format(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", p);
        }
        auto xml = fmt::format(
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>mixedbucket</Name><Prefix>{}</Prefix>"
          "<IsTruncated>false</IsTruncated>{}{}</ListBucketResult>",
          prefix, contents, cp_xml);
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto url = fmt::format(
      "s3://mixedbucket?endpoint_override=127.0.0.1:{}&scheme=http", port);
    auto s3_mixed = ArchiveStorage::open(url, {.anonymous = true});
    REQUIRE(s3_mixed.is_ok());
    auto remote_res = s3_mixed.unwrap().discover({});
    REQUIRE(remote_res.is_err());
    CHECK(remote_res.unwrap_err().find("mixed legacy BoltDB and TSDB")
          != std::string::npos);
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
  // Remote indexed discovery must enforce a cumulative byte budget across
  // period/tenant listings and retained `DiscoveredIndexFile` entries so many
  // long object paths cannot bypass `max_listing_bytes`.
  {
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
    REQUIRE_EQUAL(::listen(listen_fd, 8), 0);
    auto addr_len = socklen_t{sizeof(addr)};
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto srv = std::thread{[&]() {
      auto all_keys = std::vector<std::string>{};
      auto const long_stem = std::string(120, 'k');
      for (auto p = 19675; p < 19679; ++p) {
        for (auto f = 0; f < 3; ++f) {
          all_keys.push_back(
            fmt::format("index/index_{}/team-a/{}_{}.tsdb", p, long_stem, f));
        }
      }
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto sp2 = sp1 == std::string_view::npos ? std::string_view::npos
                                                 : req_line.find(' ', sp1 + 1);
        auto method = sp1 == std::string_view::npos ? std::string_view{}
                                                    : req_line.substr(0, sp1);
        auto target = sp2 == std::string_view::npos
                        ? std::string_view{}
                        : req_line.substr(sp1 + 1, sp2 - sp1 - 1);
        if (method == "HEAD") {
          auto const resp
            = std::string_view{"HTTP/1.1 200 OK\r\nContent-Length: "
                               "0\r\nConnection: close\r\n\r\n"};
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        auto extract_q = [&](std::string_view key) -> std::string {
          auto q = target.find('?');
          if (q == std::string_view::npos) {
            return {};
          }
          auto qs = target.substr(q + 1);
          auto needle = fmt::format("{}=", key);
          auto pos = qs.find(needle);
          if (pos == std::string_view::npos) {
            return {};
          }
          pos += needle.size();
          auto amp = qs.find('&', pos);
          auto raw
            = qs.substr(pos, amp == std::string_view::npos ? amp : amp - pos);
          auto decoded = std::string{};
          for (auto i = size_t{0}; i < raw.size(); ++i) {
            if (raw[i] == '%' and i + 2 < raw.size() and raw[i + 1] == '2'
                and (raw[i + 2] == 'F' or raw[i + 2] == 'f')) {
              decoded.push_back('/');
              i += 2;
            } else {
              decoded.push_back(raw[i]);
            }
          }
          return decoded;
        };
        auto prefix = extract_q("prefix");
        auto delim = extract_q("delimiter");
        auto contents = std::string{};
        auto prefixes = std::set<std::string>{};
        for (auto const& k : all_keys) {
          if (not k.starts_with(prefix)) {
            continue;
          }
          auto tail = std::string_view{k}.substr(prefix.size());
          if (not delim.empty()) {
            if (auto dpos = tail.find(delim); dpos != std::string_view::npos) {
              prefixes.insert(
                fmt::format("{}{}{}", prefix, tail.substr(0, dpos), delim));
              continue;
            }
          }
          contents += fmt::format("<Contents><Key>{}</"
                                  "Key><LastModified>2023-11-14T22:13:20.000Z"
                                  "</LastModified><Size>10</Size></Contents>",
                                  k);
        }
        auto cp_xml = std::string{};
        for (auto const& p : prefixes) {
          cp_xml += fmt::format(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", p);
        }
        auto xml = fmt::format(
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>budgetbucket</Name><Prefix>{}</Prefix>"
          "<IsTruncated>false</IsTruncated>{}{}</ListBucketResult>",
          prefix, contents, cp_xml);
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto url = fmt::format(
      "s3://budgetbucket?endpoint_override=127.0.0.1:{}&scheme=http", port);
    auto s3_budget = ArchiveStorage::open(url, {.anonymous = true});
    REQUIRE(s3_budget.is_ok());
    // Each individual period/tenant listing fits comfortably under 2048 bytes,
    // but cumulatively across 4 periods the retained index files exceed 2048 B.
    auto capped = s3_budget.unwrap().discover({}, false, true, {},
                                              default_max_direct_chunks,
                                              /*max_dir_entries=*/100,
                                              /*max_listing_bytes=*/2048);
    REQUIRE(capped.is_err());
    auto const& capped_err = capped.unwrap_err();
    CHECK(capped_err.find("exceeded maximum") != std::string::npos);
    // With a generous byte budget, all 12 TSDB index files are discovered.
    auto ok = s3_budget.unwrap().discover({}, false, true, {},
                                          default_max_direct_chunks,
                                          /*max_dir_entries=*/100,
                                          /*max_listing_bytes=*/64_Ki);
    REQUIRE(ok.is_ok());
    CHECK(ok.unwrap().has_index);
    CHECK_EQUAL(ok.unwrap().index_files.size(), size_t{12});
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
  // Remote discovery must reject ambiguous delete-request stores (multiple
  // recognized databases under `index/delete_requests/`) by setting
  // `delete_requests_error` and leaving `delete_requests_path` empty.
  {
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
    REQUIRE_EQUAL(::listen(listen_fd, 8), 0);
    auto addr_len = socklen_t{sizeof(addr)};
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto srv = std::thread{[&]() {
      auto const all_keys = std::vector<std::string>{
        "index/delete_requests/delete_requests.sqlite.gz",
        "index/delete_requests/delete_requests.gz",
        "index/index_19675/team-a/compacted.tsdb",
      };
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto sp2 = sp1 == std::string_view::npos ? std::string_view::npos
                                                 : req_line.find(' ', sp1 + 1);
        auto method = sp1 == std::string_view::npos ? std::string_view{}
                                                    : req_line.substr(0, sp1);
        auto target = sp2 == std::string_view::npos
                        ? std::string_view{}
                        : req_line.substr(sp1 + 1, sp2 - sp1 - 1);
        if (method == "HEAD") {
          auto const resp
            = std::string_view{"HTTP/1.1 200 OK\r\nContent-Length: "
                               "0\r\nConnection: close\r\n\r\n"};
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        auto extract_q = [&](std::string_view key) -> std::string {
          auto q = target.find('?');
          if (q == std::string_view::npos) {
            return {};
          }
          auto qs = target.substr(q + 1);
          auto needle = fmt::format("{}=", key);
          auto pos = qs.find(needle);
          if (pos == std::string_view::npos) {
            return {};
          }
          pos += needle.size();
          auto amp = qs.find('&', pos);
          auto raw
            = qs.substr(pos, amp == std::string_view::npos ? amp : amp - pos);
          auto decoded = std::string{};
          for (auto i = size_t{0}; i < raw.size(); ++i) {
            if (raw[i] == '%' and i + 2 < raw.size() and raw[i + 1] == '2'
                and (raw[i + 2] == 'F' or raw[i + 2] == 'f')) {
              decoded.push_back('/');
              i += 2;
            } else {
              decoded.push_back(raw[i]);
            }
          }
          return decoded;
        };
        auto prefix = extract_q("prefix");
        auto delim = extract_q("delimiter");
        auto contents = std::string{};
        auto prefixes = std::set<std::string>{};
        for (auto const& k : all_keys) {
          if (not k.starts_with(prefix)) {
            continue;
          }
          auto tail = std::string_view{k}.substr(prefix.size());
          if (not delim.empty()) {
            if (auto dpos = tail.find(delim); dpos != std::string_view::npos) {
              prefixes.insert(
                fmt::format("{}{}{}", prefix, tail.substr(0, dpos), delim));
              continue;
            }
          }
          contents += fmt::format("<Contents><Key>{}</"
                                  "Key><LastModified>2023-11-14T22:13:20.000Z"
                                  "</LastModified><Size>10</Size></Contents>",
                                  k);
        }
        auto cp_xml = std::string{};
        for (auto const& p : prefixes) {
          cp_xml += fmt::format(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", p);
        }
        auto xml = fmt::format(
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>ambigdr</Name><Prefix>{}</Prefix>"
          "<IsTruncated>false</IsTruncated>{}{}</ListBucketResult>",
          prefix, contents, cp_xml);
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto url = fmt::format(
      "s3://ambigdr?endpoint_override=127.0.0.1:{}&scheme=http", port);
    auto s3_ambig = ArchiveStorage::open(url, {.anonymous = true});
    REQUIRE(s3_ambig.is_ok());
    auto res = s3_ambig.unwrap().discover({}, false, /*discover_deletes=*/true);
    REQUIRE(res.is_ok());
    REQUIRE(res.unwrap().delete_requests_error.has_value());
    CHECK(res.unwrap().delete_requests_error->find("ambiguous delete-request "
                                                   "stores")
          != std::string::npos);
    CHECK(res.unwrap().delete_requests_error->find("delete_requests.gz")
          != std::string::npos);
    CHECK(res.unwrap().delete_requests_error->find("delete_requests.sqlite.gz")
          != std::string::npos);
    CHECK(not res.unwrap().delete_requests_path.has_value());
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
  // Nonexistent remote archive root (`FileType::NotFound` from Arrow
  // `GetFileInfoAsync`) must fail with a clear not-found error instead of
  // falling through into empty directory listings.
  {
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
    REQUIRE_EQUAL(::listen(listen_fd, 8), 0);
    auto addr_len = socklen_t{sizeof(addr)};
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto srv = std::thread{[&]() {
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto method = sp1 == std::string_view::npos ? std::string_view{}
                                                    : req_line.substr(0, sp1);
        if (method == "HEAD") {
          auto const resp
            = std::string_view{"HTTP/1.1 404 Not Found\r\nContent-Length: "
                               "0\r\nConnection: close\r\n\r\n"};
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        auto const xml = std::string_view{
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>missingbucket</Name><Prefix>does-not-exist/</Prefix>"
          "<IsTruncated>false</IsTruncated></ListBucketResult>"};
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto url = fmt::format("s3://missingbucket/"
                           "does-not-exist?endpoint_override=127.0.0.1:{}&"
                           "scheme=http",
                           port);
    auto s3_missing = ArchiveStorage::open(url, {.anonymous = true});
    REQUIRE(s3_missing.is_ok());
    auto missing_res = s3_missing.unwrap().discover({});
    REQUIRE(missing_res.is_err());
    CHECK(missing_res.unwrap_err().find("object or path not found")
          != std::string::npos);
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
  // Remote `index_cache` must incorporate backend ETag/version metadata so
  // same-path, same-size, same-second overwrites never serve stale cached
  // bytes, and must bypass caching when no version tag is returned.
  {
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
    REQUIRE_EQUAL(::listen(listen_fd, 8), 0);
    auto addr_len = socklen_t{sizeof(addr)};
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    // 0: v1 with ETag "v1", 1: v2 (same length, same Last-Modified) with ETag
    // "v2", 2: v3 without any ETag/version header.
    auto phase = std::atomic<int>{0};
    auto srv = std::thread{[&]() {
      auto const key = std::string{"index/index_19675/team-a/compacted.tsdb"};
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto sp2 = sp1 == std::string_view::npos ? std::string_view::npos
                                                 : req_line.find(' ', sp1 + 1);
        auto method = sp1 == std::string_view::npos ? std::string_view{}
                                                    : req_line.substr(0, sp1);
        auto target = sp2 == std::string_view::npos
                        ? std::string_view{}
                        : req_line.substr(sp1 + 1, sp2 - sp1 - 1);
        auto p = phase.load(std::memory_order_acquire);
        auto body = std::string_view{
          p == 0 ? "index-bytes-v1!!"
                 : (p == 1 ? "index-bytes-v2!!" : "index-bytes-v3!!")};
        auto etag_hdr
          = p == 0 ? std::string{"ETag: \"v1\"\r\n"}
                   : (p == 1 ? std::string{"ETag: \"v2\"\r\n"} : std::string{});
        if (method == "HEAD") {
          auto resp = std::string{};
          if (target.find("compacted.tsdb") != std::string_view::npos) {
            resp
              = fmt::format("HTTP/1.1 200 OK\r\n"
                            "Last-Modified: Tue, 14 Nov 2023 22:13:20 GMT\r\n"
                            "{}"
                            "Content-Length: {}\r\nConnection: close\r\n\r\n",
                            etag_hdr, body.size());
          } else {
            resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: "
                   "close\r\n\r\n";
          }
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        if (target.find("compacted.tsdb") != std::string_view::npos) {
          auto resp
            = fmt::format("HTTP/1.1 200 OK\r\n"
                          "Last-Modified: Tue, 14 Nov 2023 22:13:20 GMT\r\n"
                          "{}"
                          "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                          etag_hdr, body.size(), body);
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        auto extract_q = [&](std::string_view qk) -> std::string {
          auto q = target.find('?');
          if (q == std::string_view::npos) {
            return {};
          }
          auto qs = target.substr(q + 1);
          auto needle = fmt::format("{}=", qk);
          auto pos = qs.find(needle);
          if (pos == std::string_view::npos) {
            return {};
          }
          pos += needle.size();
          auto amp = qs.find('&', pos);
          auto raw
            = qs.substr(pos, amp == std::string_view::npos ? amp : amp - pos);
          auto decoded = std::string{};
          for (auto i = size_t{0}; i < raw.size(); ++i) {
            if (raw[i] == '%' and i + 2 < raw.size() and raw[i + 1] == '2'
                and (raw[i + 2] == 'F' or raw[i + 2] == 'f')) {
              decoded.push_back('/');
              i += 2;
            } else {
              decoded.push_back(raw[i]);
            }
          }
          return decoded;
        };
        auto prefix = extract_q("prefix");
        auto delim = extract_q("delimiter");
        auto contents = std::string{};
        auto prefixes = std::set<std::string>{};
        if (key.starts_with(prefix)) {
          auto tail = std::string_view{key}.substr(prefix.size());
          auto dpos = delim.empty() ? std::string_view::npos : tail.find(delim);
          if (dpos != std::string_view::npos) {
            prefixes.insert(
              fmt::format("{}{}{}", prefix, tail.substr(0, dpos), delim));
          } else {
            contents = fmt::format("<Contents><Key>{}</"
                                   "Key><LastModified>2023-11-14T22:13:20.000Z"
                                   "</LastModified><Size>{}</Size></Contents>",
                                   key, body.size());
          }
        }
        auto cp_xml = std::string{};
        for (auto const& pref : prefixes) {
          cp_xml += fmt::format(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", pref);
        }
        auto xml = fmt::format(
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>etagbucket</Name><Prefix>{}</Prefix>"
          "<IsTruncated>false</IsTruncated>{}{}</ListBucketResult>",
          prefix, contents, cp_xml);
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto cache_tmp
      = std::filesystem::temp_directory_path() / "tenzir_loki_s3_etag_cache";
    std::filesystem::remove_all(cache_tmp);
    std::filesystem::create_directories(cache_tmp);
    auto url = fmt::format(
      "s3://etagbucket?endpoint_override=127.0.0.1:{}&scheme=http", port);
    auto s3_etag = ArchiveStorage::open(url, {.anonymous = true}, cache_tmp);
    REQUIRE(s3_etag.is_ok());
    auto disc = s3_etag.unwrap().discover({});
    REQUIRE(disc.is_ok());
    REQUIRE_EQUAL(disc.unwrap().index_files.size(), size_t{1});
    auto const& idx = disc.unwrap().index_files[0];
    auto as_sv = [](std::vector<std::byte> const& b) {
      return std::string_view{reinterpret_cast<char const*>(b.data()),
                              b.size()};
    };
    auto warnings = std::vector<std::string>{};
    // Phase 0 (ETag "v1"): miss, then hit.
    auto r1 = s3_etag.unwrap().read_index_object(idx, 1_Mi, warnings);
    REQUIRE(r1.is_ok());
    CHECK(not r1.unwrap().from_cache);
    CHECK_EQUAL(as_sv(r1.unwrap().bytes), "index-bytes-v1!!");
    auto r2 = s3_etag.unwrap().read_index_object(idx, 1_Mi, warnings);
    REQUIRE(r2.is_ok());
    CHECK(r2.unwrap().from_cache);
    CHECK_EQUAL(as_sv(r2.unwrap().bytes), "index-bytes-v1!!");
    // Phase 1 (same path, same size, same Last-Modified, ETag "v2"): must miss
    // cache and fetch the overwritten v2 object.
    phase.store(1, std::memory_order_release);
    auto r3 = s3_etag.unwrap().read_index_object(idx, 1_Mi, warnings);
    REQUIRE(r3.is_ok());
    CHECK(not r3.unwrap().from_cache);
    CHECK_EQUAL(as_sv(r3.unwrap().bytes), "index-bytes-v2!!");
    // Phase 2 (no ETag/version header): must bypass caching on every read.
    phase.store(2, std::memory_order_release);
    auto r4 = s3_etag.unwrap().read_index_object(idx, 1_Mi, warnings);
    REQUIRE(r4.is_ok());
    CHECK(not r4.unwrap().from_cache);
    CHECK_EQUAL(as_sv(r4.unwrap().bytes), "index-bytes-v3!!");
    auto r5 = s3_etag.unwrap().read_index_object(idx, 1_Mi, warnings);
    REQUIRE(r5.is_ok());
    CHECK(not r5.unwrap().from_cache);
    CHECK_EQUAL(as_sv(r5.unwrap().bytes), "index-bytes-v3!!");
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
    std::filesystem::remove_all(cache_tmp);
  }
  // Early-flush & bounded-read regression for absorbed `head 1` (both with and
  // without a residual `where` filter): scanning a 3-period archive over S3
  // must emit 1 row and stop after fetching only period 1's index and chunk,
  // never fetching periods 2 and 3 while waiting for 16K rows.
  {
    auto decode_hex = [](std::string_view hex) {
      auto out = std::string{};
      out.reserve(hex.size() / 2);
      for (auto i = size_t{0}; i < hex.size(); i += 2) {
        auto val = [](char c) -> unsigned {
          return (c >= '0' and c <= '9') ? static_cast<unsigned>(c - '0')
                                         : static_cast<unsigned>(c - 'a' + 10);
        };
        out.push_back(static_cast<char>((val(hex[i]) << 4) | val(hex[i + 1])));
      }
      return out;
    };
    auto const tsdb_bytes = decode_hex(
      "baaad700040000001900000004036170700762696c6c696e6703656e760470726f64ed55"
      "238400000000000000000000360000000000003333020001020301000000140101000000"
      "020000000300a0bfabfef962c0b503a0bfabfef962e0da01020343cb825f00ed77b9f800"
      "000000080000000100000003a7692ed2000000080000000100000003a7692ed200000008"
      "0000000100000003a7692ed2000000040000000048674bc700000022000000030200006c"
      "02036170700762696c6c696e677c0203656e760470726f648c01cc7862ab000000040000"
      "000048674bc700000000000000050000000000000026000000000000006b000000000000"
      "009c000000000000006c00000000000000a800000000000000d20000018bcfe56fd00000"
      "018bcfe5dd301687f295");
    auto const chunk_bytes = decode_hex(
      "000000b2ff060000734e6150705901a00000d2854e977b2266696e6765727072696e7422"
      "3a31333130372c22757365724944223a227465616d2d62222c2266726f6d223a31373030"
      "3030303030322e302c227468726f756768223a313730303030303033302e302c226d6574"
      "726963223a7b225f5f6e616d655f5f223a226c6f6773222c22617070223a2262696c6c69"
      "6e67222c22656e76223a2270726f64227d2c22656e636f64696e67223a3132397d0a0000"
      "008a012ee56a0204ff060000734e6150705901500000aba847a780d0fcd5d5bfce972f12"
      "636861726765206f6b20757365723d70696980f8d28fddbfce972f10636861726765206f"
      "6b207075626c696380b0eda4a6c1ce972f0c696e766f6963652073656e74beae8ce70103"
      "80d0fcd5d5bfce972f80b0eda4a6c1ce972f065ede12f0700000000000000068");
    auto objects = std::map<std::string, std::string>{
      {"index/index_19675/team-b/compacted.tsdb", tsdb_bytes},
      {"index/index_19676/team-b/compacted.tsdb", tsdb_bytes},
      {"index/index_19677/team-b/compacted.tsdb", tsdb_bytes},
      {"team-b/3333/18bcfe56fd0:18bcfe5dd30:43cb825f", chunk_bytes},
    };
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
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto index_gets = std::atomic<size_t>{0};
    auto chunk_gets = std::atomic<size_t>{0};
    auto srv = std::thread{[&]() {
      auto percent_decode = [](std::string_view raw) {
        auto out = std::string{};
        for (auto i = size_t{0}; i < raw.size(); ++i) {
          if (raw[i] == '%' and i + 2 < raw.size()) {
            auto hex = [](char c) -> int {
              if (c >= '0' and c <= '9') {
                return c - '0';
              }
              if (c >= 'a' and c <= 'f') {
                return c - 'a' + 10;
              }
              if (c >= 'A' and c <= 'F') {
                return c - 'A' + 10;
              }
              return -1;
            };
            auto hi = hex(raw[i + 1]);
            auto lo = hex(raw[i + 2]);
            if (hi >= 0 and lo >= 0) {
              out.push_back(static_cast<char>((hi << 4) | lo));
              i += 2;
              continue;
            }
          }
          out.push_back(raw[i]);
        }
        return out;
      };
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto sp2 = sp1 == std::string_view::npos ? std::string_view::npos
                                                 : req_line.find(' ', sp1 + 1);
        auto method = sp1 == std::string_view::npos ? std::string_view{}
                                                    : req_line.substr(0, sp1);
        auto target = sp2 == std::string_view::npos
                        ? std::string_view{}
                        : req_line.substr(sp1 + 1, sp2 - sp1 - 1);
        auto qpos = target.find('?');
        auto path_part = target.substr(0, qpos);
        auto qs = qpos == std::string_view::npos ? std::string_view{}
                                                 : target.substr(qpos + 1);
        if (not path_part.empty() and path_part.front() == '/') {
          path_part.remove_prefix(1);
        }
        auto slash = path_part.find('/');
        auto obj_key = slash == std::string_view::npos
                         ? std::string{}
                         : percent_decode(path_part.substr(slash + 1));
        if (method == "HEAD") {
          if (obj_key.empty()) {
            auto const resp = std::string_view{
              "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: "
              "close\r\n\r\n"};
            std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          } else if (auto it = objects.find(obj_key); it != objects.end()) {
            auto resp = fmt::format("HTTP/1.1 200 OK\r\nContent-Length: "
                                    "{}\r\nConnection: "
                                    "close\r\n\r\n",
                                    it->second.size());
            std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          } else {
            auto const resp = std::string_view{
              "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: "
              "close\r\n\r\n"};
            std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          }
          ::close(cfd);
          continue;
        }
        if (obj_key.empty()) {
          auto extract_q = [&](std::string_view key) -> std::string {
            auto needle = fmt::format("{}=", key);
            auto pos = qs.find(needle);
            if (pos == std::string_view::npos) {
              return {};
            }
            pos += needle.size();
            auto amp = qs.find('&', pos);
            return percent_decode(
              qs.substr(pos, amp == std::string_view::npos ? amp : amp - pos));
          };
          auto prefix = extract_q("prefix");
          auto delim = extract_q("delimiter");
          auto contents = std::string{};
          auto prefixes = std::set<std::string>{};
          for (auto const& [k, v] : objects) {
            if (not k.starts_with(prefix)) {
              continue;
            }
            auto tail = std::string_view{k}.substr(prefix.size());
            if (not delim.empty()) {
              if (auto dpos = tail.find(delim);
                  dpos != std::string_view::npos) {
                prefixes.insert(
                  fmt::format("{}{}{}", prefix, tail.substr(0, dpos), delim));
                continue;
              }
            }
            contents += fmt::format("<Contents><Key>{}</"
                                    "Key><LastModified>2023-11-14T22:13:20.000Z"
                                    "</LastModified><Size>{}</Size></Contents>",
                                    k, v.size());
          }
          auto cp_xml = std::string{};
          for (auto const& p : prefixes) {
            cp_xml += fmt::format(
              "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", p);
          }
          auto xml = fmt::format(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
            "<ListBucketResult "
            "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            "<Name>headbucket</Name><Prefix>{}</Prefix>"
            "<IsTruncated>false</IsTruncated>{}{}</ListBucketResult>",
            prefix, contents, cp_xml);
          auto resp
            = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                          "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                          xml.size(), xml);
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        if (auto it = objects.find(obj_key); it != objects.end()) {
          if (obj_key.ends_with(".tsdb")) {
            index_gets.fetch_add(1, std::memory_order_relaxed);
          } else {
            chunk_gets.fetch_add(1, std::memory_order_relaxed);
          }
          auto resp = fmt::format("HTTP/1.1 200 OK\r\nContent-Length: "
                                  "{}\r\nConnection: "
                                  "close\r\n\r\n{}",
                                  it->second.size(), it->second);
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        } else {
          auto const resp = std::string_view{
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: "
            "close\r\n\r\n"};
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        }
        ::close(cfd);
      }
    }};
    auto const* plugin = plugins::find<OperatorPlugin>("from_loki_storage");
    REQUIRE(plugin);
    auto desc = plugin->describe();
    auto spawn_fn = static_cast<Spawn<void, nova::Events> const*>(nullptr);
    for (auto const& sp : desc.spawns) {
      if (auto const* s = try_as<Spawn<void, nova::Events>>(sp)) {
        spawn_fn = s;
        break;
      }
    }
    REQUIRE(spawn_fn != nullptr);
    REQUIRE(desc.set_plan.has_value());
    struct EarlyStopOpCtx final : test::NovaOpCtx {
      EarlyStopOpCtx(diagnostic_handler& dh, registry const& reg,
                     AsyncScope& scope)
        : test::NovaOpCtx{dh, reg}, scope_{scope} {
      }
      auto make_counter(MetricsLabel, MetricsDirection, MetricsVisibility,
                        MetricsUnit) -> MetricsCounter override {
        return MetricsCounter{};
      }
      auto spawn_task(Task<void> task) -> AsyncHandle<void> override {
        return scope_.spawn(std::move(task));
      }
      AsyncScope& scope_;
    };
    struct CountRowsPush final : Push<nova::Events> {
      size_t& rows;
      explicit CountRowsPush(size_t& r) : rows{r} {
      }
      auto operator()(nova::Events ev) -> Task<void> override {
        rows += ev.active_count();
        co_return;
      }
    };
    auto url = fmt::format(
      "s3://headbucket?endpoint_override=127.0.0.1:{}&scheme=http", port);
    for (auto with_residual : {false, true}) {
      index_gets.store(0, std::memory_order_relaxed);
      chunk_gets.store(0, std::memory_order_relaxed);
      auto dh = collecting_diagnostic_handler{};
      auto reg = registry{};
      auto args = desc.make_args();
      as<std::function<void(Any&, ast::expression)>>(desc.positional[0].setter)(
        args, ast::expression{ast::constant{url, location::unknown}});
      for (auto const& named : desc.named) {
        if (named.names[0] == "anonymous") {
          as<std::function<void(Any&, located<bool>)>>(
            named.setter)(args, located<bool>{true, location::unknown});
        } else if (named.names[0] == "deletes") {
          as<std::function<void(Any&, located<std::string>)>>(named.setter)(
            args, located<std::string>{"ignore", location::unknown});
        }
      }
      auto plan = ir::QueryPlan{};
      if (with_residual) {
        plan.push_back(ir::QueryStage{
          ir::QueryStage::Filter{
            .predicate = parse_where_expr(R"(line == "charge ok user=pii")"),
          },
        });
      }
      plan.push_back(ir::QueryStage{ir::QueryStage::Limit{.count = 1}});
      (*desc.set_plan)(args, std::move(plan));
      auto op = (*spawn_fn)(std::move(args));
      auto rows = size_t{0};
      auto push = CountRowsPush{rows};
      folly::coro::blockingWait(
        async_scope([&](AsyncScope& scope) -> Task<void> {
          auto ctx = EarlyStopOpCtx{dh, reg, scope};
          co_await op->start(ctx);
          while (op->state() != OperatorState::done) {
            auto item = co_await op->await_task(dh);
            co_await op->process_task(std::move(item), push, ctx);
          }
        }));
      CHECK_EQUAL(rows, size_t{1});
      // Must stop after period 1's index and chunk—never reading periods 2/3.
      CHECK_EQUAL(index_gets.load(std::memory_order_relaxed), size_t{1});
      CHECK_EQUAL(chunk_gets.load(std::memory_order_relaxed), size_t{1});
    }
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
#endif
  // Symlinked `index/delete_requests` directory and symlinked delete DB file
  // must record `delete_requests_error` (fail closed in `deletes="apply"`).
  {
    auto sym_dir_arch = tmp / "sym_delete_dir";
    auto external_dr = tmp / "external_dr";
    std::filesystem::create_directories(sym_dir_arch / "index");
    std::filesystem::create_directories(external_dr);
    std::filesystem::create_symlink(external_dr,
                                    sym_dir_arch / "index" / "delete_requests");
    auto st = ArchiveStorage::open(sym_dir_arch.string(), {});
    REQUIRE(st.is_ok());
    auto d = st.unwrap().discover({}, false, /*discover_deletes=*/true);
    REQUIRE(d.is_ok());
    CHECK(d.unwrap().delete_requests_error.has_value());
    CHECK(not d.unwrap().delete_requests_path.has_value());
  }
  {
    auto sym_file_arch = tmp / "sym_delete_file";
    std::filesystem::create_directories(sym_file_arch / "index"
                                        / "delete_requests");
    std::filesystem::create_symlink(outside, sym_file_arch / "index"
                                               / "delete_requests"
                                               / "delete_requests.sqlite.gz");
    auto st = ArchiveStorage::open(sym_file_arch.string(), {});
    REQUIRE(st.is_ok());
    auto d = st.unwrap().discover({}, false, /*discover_deletes=*/true);
    REQUIRE(d.is_ok());
    CHECK(d.unwrap().delete_requests_error.has_value());
    CHECK(not d.unwrap().delete_requests_path.has_value());
  }
  // Multiple recognized delete-request databases under `index/delete_requests/`
  // (e.g. SQLite + BoltDB during migration) must record `delete_requests_error`
  // and leave `delete_requests_path` empty so `deletes="apply"` fails closed.
  {
    auto ambig_arch = tmp / "ambig_delete_stores";
    auto dr_dir = ambig_arch / "index" / "delete_requests";
    std::filesystem::create_directories(dr_dir);
    std::ofstream{dr_dir / "delete_requests.sqlite.gz"} << "sqlite";
    std::ofstream{dr_dir / "delete_requests.gz"} << "bolt";
    auto st = ArchiveStorage::open(ambig_arch.string(), {});
    REQUIRE(st.is_ok());
    auto d = st.unwrap().discover({}, false, /*discover_deletes=*/true);
    REQUIRE(d.is_ok());
    REQUIRE(d.unwrap().delete_requests_error.has_value());
    CHECK(
      d.unwrap().delete_requests_error->find("ambiguous delete-request stores")
      != std::string::npos);
    CHECK(d.unwrap().delete_requests_error->find("delete_requests.gz")
          != std::string::npos);
    CHECK(d.unwrap().delete_requests_error->find("delete_requests.sqlite.gz")
          != std::string::npos);
    CHECK(not d.unwrap().delete_requests_path.has_value());
  }
  // Symlinked `cache` directory (and symlinked intermediate parent) must be
  // rejected cleanly.
  {
    auto real_target = tmp / "real_cache_target";
    std::filesystem::create_directories(real_target);
    auto sym_cache = tmp / "sym_cache";
    std::filesystem::create_symlink(real_target, sym_cache);
    CHECK(ArchiveStorage::open(archive1.string(), {}, sym_cache).is_err());
    CHECK(ArchiveStorage::open(archive1.string(), {}, sym_cache / "nested")
            .is_err());
  }
  std::filesystem::remove_all(tmp);
}

TEST("Azure cache identity, cache bypass, and checked INT64_MAX period math") {
  auto id_pub = make_azure_storage_identity(
    "https", ".blob.core.windows.net", "https://acct.blob.core.windows.net",
    "https", ".dfs.core.windows.net", "https://acct.dfs.core.windows.net",
    "acct", "loki");
  auto id_gov
    = make_azure_storage_identity("https", ".blob.core.usgovcloudapi.net",
                                  "https://acct.blob.core.usgovcloudapi.net",
                                  "https", ".dfs.core.usgovcloudapi.net",
                                  "https://acct.dfs.core.usgovcloudapi.net",
                                  "acct", "loki");
  auto id_http = make_azure_storage_identity(
    "http", "127.0.0.1:10000", "http://127.0.0.1:10000/acct", "http",
    "127.0.0.1:10000", "http://127.0.0.1:10000/acct", "acct", "loki");
  CHECK(not id_pub.empty());
  CHECK(id_pub != id_gov);
  CHECK(id_pub != id_http);
  // Missing required endpoint components yield empty identity -> cache bypass.
  CHECK(make_azure_storage_identity("https", "", "", "https", "", "", "acct",
                                    "loki")
          .empty());
  auto f = DiscoveredIndexFile{
    .period = "index_19675",
    .path = "loki/index/index_19675/a.tsdb",
    .size = 100,
    .mtime_ns = 1'700'000'000'000'000'000LL,
    .version_tag = "etag-v1",
  };
  auto k_pub = compute_index_cache_key(id_pub, f);
  auto k_gov = compute_index_cache_key(id_gov, f);
  REQUIRE(k_pub.has_value());
  REQUIRE(k_gov.has_value());
  CHECK(*k_pub != *k_gov);
  // Empty storage identity, missing mtime (`kNoTime`), missing version_tag, or
  // non-TSDB files (such as mutable `delete_requests.*`) must bypass caching.
  CHECK(not compute_index_cache_key("", f).has_value());
  auto f_nomtime = f;
  f_nomtime.mtime_ns = 0;
  CHECK(not compute_index_cache_key(id_pub, f_nomtime).has_value());
  auto f_nover = f;
  f_nover.version_tag.clear();
  CHECK(not compute_index_cache_key(id_pub, f_nover).has_value());
  auto f_del = f;
  f_del.path = "loki/index/delete_requests/delete_requests.sqlite.gz";
  CHECK(not compute_index_cache_key(id_pub, f_del).has_value());
  auto f_with_ver = f;
  f_with_ver.version_tag = "etag-v2";
  auto k_ver = compute_index_cache_key(id_pub, f_with_ver);
  REQUIRE(k_ver.has_value());
  CHECK(*k_ver != *k_pub);
  // INT64_MAX period table suffix must NOT trigger signed overflow UB.
  auto max_table = std::string_view{"index_9223372036854775807"};
  CHECK(not period_table_start_ms(max_table).has_value());
  CHECK(period_table_overlaps(max_table, int64_t{0}, int64_t{1000}));
}

TEST("multi-period StreamDeduplicator and ChunkKeyTracker retire completed "
     "periods within a small memory budget") {
  // Use a tight 768-byte budget across 3 chronological periods where total
  // unique payloads exceed 1.5 KiB; retirement after each period keeps peak
  // memory within budget while preserving cross-period boundary dedup.
  auto dedup = StreamDeduplicator{768};
  auto tracker = ChunkKeyTracker{};
  auto const p1_start_ms = int64_t{19675} * 86'400'000;
  auto const p2_start_ms = int64_t{19676} * 86'400'000;
  auto const p3_start_ms = int64_t{19677} * 86'400'000;
  auto const p1_ns = p1_start_ms * 1'000'000;
  auto const p2_ns = p2_start_ms * 1'000'000;
  auto const p3_ns = p3_start_ms * 1'000'000;
  // Period 1: non-boundary chunk + boundary-straddling chunk `[p2-1s, p2+1s]`.
  CHECK(tracker.insert("t/1/p1-only", p1_start_ms + 1000));
  CHECK(tracker.insert("t/1/p1-p2-boundary", p2_start_ms + 1000));
  dedup.begin_ordered_chunk("t", 1, p1_ns, p2_ns);
  for (auto i = 0; i < 4; ++i) {
    auto e = ChunkEntry{
      .timestamp_ns = p1_ns + i * 1'000'000'000LL,
      .line = std::string(40, static_cast<char>('a' + i)),
    };
    auto r = dedup.accept(e);
    REQUIRE(r.is_ok());
    CHECK(r.unwrap());
  }
  auto boundary_entry = ChunkEntry{
    .timestamp_ns = p2_ns + 500'000'000LL,
    .line = std::string(40, 'z'),
  };
  REQUIRE(dedup.accept(boundary_entry).is_ok());
  // Retire period 1 entries strictly before p2_ns and keys with through < p2.
  dedup.evict_before(p2_ns);
  dedup.end_period();
  tracker.retire_before(p2_start_ms);
  CHECK_EQUAL(dedup.retained_count(), size_t{1}); // Only boundary_entry stays!
  CHECK_EQUAL(tracker.size(), size_t{1});         // Only boundary key stays!
  // Period 2 (reproducing cross-period 2-stream ordering): a DIFFERENT stream
  // (`t/0`) runs FIRST in period 2 before `t/1` reappears — `t/1`'s retained
  // boundary entry MUST survive the switch into `t/0`!
  dedup.begin_ordered_chunk("t", 0, p2_ns, p3_ns);
  REQUIRE(dedup
            .accept(ChunkEntry{
              .timestamp_ns = p2_ns + 100'000'000LL,
              .line = "other-stream-first",
            })
            .is_ok());
  CHECK(not tracker.insert("t/1/p1-p2-boundary", p2_start_ms + 1000));
  CHECK(tracker.insert("t/1/p2-only", p2_start_ms + 5000));
  dedup.begin_ordered_chunk("t", 1, p2_ns, p3_ns);
  auto dup_check = dedup.accept(boundary_entry);
  REQUIRE(dup_check.is_ok());
  CHECK(not dup_check.unwrap()); // Exact boundary dedup!
  for (auto i = 0; i < 4; ++i) {
    auto e = ChunkEntry{
      .timestamp_ns = p2_ns + (i + 1) * 1'000'000'000LL,
      .line = std::string(40, static_cast<char>('e' + i)),
    };
    auto r = dedup.accept(e);
    REQUIRE(r.is_ok());
    CHECK(r.unwrap());
  }
  // Retire period 2 completely before entering period 3.
  dedup.evict_before(p3_ns);
  dedup.end_period();
  tracker.retire_before(p3_start_ms);
  CHECK_EQUAL(dedup.retained_count(), size_t{0});
  CHECK_EQUAL(dedup.retained_bytes(), size_t{0});
  CHECK_EQUAL(tracker.size(), size_t{0});
  // Period 3 (final period): also verify 2-period final switch does not drop
  // a retained stream when another stream runs first in the final period.
  auto dedup2 = StreamDeduplicator{4096};
  dedup2.begin_ordered_chunk("team-a", 0x1111, p1_ns, p2_ns);
  auto login_entry = ChunkEntry{
    .timestamp_ns = p2_ns + 5'000'000'000LL,
    .line = "POST /login 401",
  };
  REQUIRE(dedup2.accept(login_entry).is_ok());
  dedup2.evict_before(p2_ns);
  dedup2.end_period();
  // Final period (`prev_stream_watermark_ns = None{}`): stream 0x0555 runs
  // BEFORE stream 0x1111!
  dedup2.begin_ordered_chunk("team-a", 0x0555, p2_ns, None{});
  REQUIRE(dedup2
            .accept(ChunkEntry{.timestamp_ns = p2_ns + 1'000'000'000LL,
                               .line = "other"})
            .is_ok());
  dedup2.begin_ordered_chunk("team-a", 0x1111, p2_ns, None{});
  auto dup_login = dedup2.accept(login_entry);
  REQUIRE(dup_login.is_ok());
  CHECK(not dup_login.unwrap()); // Must NOT emit duplicate POST /login 401!
  // Period 3 (final period): still well within 512-byte budget!
  dedup.begin_ordered_chunk("t", 1, p3_ns, None{});
  for (auto i = 0; i < 4; ++i) {
    auto e = ChunkEntry{
      .timestamp_ns = p3_ns + i * 1'000'000'000LL,
      .line = std::string(40, static_cast<char>('m' + i)),
    };
    auto r = dedup.accept(e);
    REQUIRE(r.is_ok());
    CHECK(r.unwrap());
  }
  // Switching streams in the final period releases stream 1 completely.
  dedup.begin_ordered_chunk("t", 2, p3_ns, None{});
  CHECK_EQUAL(dedup.retained_bytes(), size_t{0});
}

TEST("from_loki_storage stop() aborts a genuinely stalled FIFO read promptly") {
  auto const* plugin = plugins::find<OperatorPlugin>("from_loki_storage");
  REQUIRE(plugin);
  auto desc = plugin->describe();
  auto spawn_fn = static_cast<Spawn<void, nova::Events> const*>(nullptr);
  for (auto const& sp : desc.spawns) {
    if (auto const* s = try_as<Spawn<void, nova::Events>>(sp)) {
      spawn_fn = s;
      break;
    }
  }
  REQUIRE(spawn_fn != nullptr);
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_loki_stop_fifo_test";
  std::filesystem::remove_all(tmp);
  std::filesystem::create_directories(tmp);
  auto fifo = tmp / "stalled_chunk.fifo";
  REQUIRE_EQUAL(::mkfifo(fifo.c_str(), 0600), 0);
  // Hold the write end open without writing any data so reads stall in poll().
  auto hold_fd = ::open(fifo.c_str(), O_RDWR | O_NONBLOCK | O_CLOEXEC);
  REQUIRE(hold_fd >= 0);
  struct SpawningOpCtx final : test::NovaOpCtx {
    SpawningOpCtx(diagnostic_handler& dh, registry const& reg,
                  AsyncScope& scope)
      : test::NovaOpCtx{dh, reg}, scope_{scope} {
    }

    auto make_counter(MetricsLabel, MetricsDirection, MetricsVisibility,
                      MetricsUnit) -> MetricsCounter override {
      return MetricsCounter{};
    }

    auto spawn_task(Task<void> task) -> AsyncHandle<void> override {
      return scope_.spawn(std::move(task));
    }

    AsyncScope& scope_;
  };
  auto dh = collecting_diagnostic_handler{};
  auto reg = registry{};
  auto args = desc.make_args();
  as<std::function<void(Any&, ast::expression)>>(desc.positional[0].setter)(
    args, ast::expression{ast::constant{fifo.string(), location::unknown}});
  auto op = (*spawn_fn)(std::move(args));
  struct DropPush final : Push<nova::Events> {
    auto operator()(nova::Events) -> Task<void> override {
      co_return;
    }
  };
  auto push = DropPush{};
  auto t0 = std::chrono::steady_clock::now();
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = SpawningOpCtx{dh, reg, scope};
    co_await op->start(ctx);
    // Give the blocking reader worker time to open the FIFO and stall in poll.
    std::this_thread::sleep_for(std::chrono::milliseconds{40});
    co_await op->stop(ctx);
    while (op->state() != OperatorState::done) {
      auto item = co_await op->await_task(dh);
      co_await op->process_task(std::move(item), push, ctx);
    }
  }));
  auto elapsed = std::chrono::steady_clock::now() - t0;
  CHECK_EQUAL(op->state(), OperatorState::done);
  CHECK(elapsed < std::chrono::seconds{2});
  ::close(hold_fd);
  std::filesystem::remove_all(tmp);
}

TEST("from_loki_storage deletes=apply fails closed on symlinked "
     "index/delete_requests") {
  auto const* plugin = plugins::find<OperatorPlugin>("from_loki_storage");
  REQUIRE(plugin);
  auto desc = plugin->describe();
  auto spawn_fn = static_cast<Spawn<void, nova::Events> const*>(nullptr);
  for (auto const& sp : desc.spawns) {
    if (auto const* s = try_as<Spawn<void, nova::Events>>(sp)) {
      spawn_fn = s;
      break;
    }
  }
  REQUIRE(spawn_fn != nullptr);
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_loki_sym_del_apply";
  std::filesystem::remove_all(tmp);
  auto archive = tmp / "archive";
  auto external = tmp / "external_del";
  std::filesystem::create_directories(archive / "index");
  std::filesystem::create_directories(external);
  std::filesystem::create_symlink(external,
                                  archive / "index" / "delete_requests");
  struct SpawningOpCtx final : test::NovaOpCtx {
    SpawningOpCtx(diagnostic_handler& dh, registry const& reg,
                  AsyncScope& scope)
      : test::NovaOpCtx{dh, reg}, scope_{scope} {
    }
    auto make_counter(MetricsLabel, MetricsDirection, MetricsVisibility,
                      MetricsUnit) -> MetricsCounter override {
      return MetricsCounter{};
    }
    auto spawn_task(Task<void> task) -> AsyncHandle<void> override {
      return scope_.spawn(std::move(task));
    }
    AsyncScope& scope_;
  };
  auto dh = collecting_diagnostic_handler{};
  auto reg = registry{};
  auto args = desc.make_args();
  as<std::function<void(Any&, ast::expression)>>(desc.positional[0].setter)(
    args, ast::expression{ast::constant{archive.string(), location::unknown}});
  for (auto const& named : desc.named) {
    if (named.names[0] == "deletes") {
      as<std::function<void(Any&, located<std::string>)>>(
        named.setter)(args, located<std::string>{"apply", location::unknown});
      break;
    }
  }
  auto op = (*spawn_fn)(std::move(args));
  auto emitted_rows = size_t{0};
  struct CountPush final : Push<nova::Events> {
    size_t& rows;
    explicit CountPush(size_t& r) : rows{r} {
    }
    auto operator()(nova::Events ev) -> Task<void> override {
      rows += ev.active_count();
      co_return;
    }
  };
  auto push = CountPush{emitted_rows};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = SpawningOpCtx{dh, reg, scope};
    co_await op->start(ctx);
    while (op->state() != OperatorState::done) {
      auto item = co_await op->await_task(dh);
      co_await op->process_task(std::move(item), push, ctx);
    }
  }));
  CHECK_EQUAL(emitted_rows, size_t{0});
  auto saw_error = false;
  for (auto const& d : std::move(dh).collect()) {
    if (d.severity == severity::error) {
      saw_error = true;
    }
  }
  CHECK(saw_error);
  std::filesystem::remove_all(tmp);
}

TEST("from_loki_storage deletes=apply fails closed on ambiguous delete-request "
     "stores") {
  auto const* plugin = plugins::find<OperatorPlugin>("from_loki_storage");
  REQUIRE(plugin);
  auto desc = plugin->describe();
  auto spawn_fn = static_cast<Spawn<void, nova::Events> const*>(nullptr);
  for (auto const& sp : desc.spawns) {
    if (auto const* s = try_as<Spawn<void, nova::Events>>(sp)) {
      spawn_fn = s;
      break;
    }
  }
  REQUIRE(spawn_fn != nullptr);
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_loki_ambig_del_apply";
  std::filesystem::remove_all(tmp);
  auto archive = tmp / "archive";
  auto dr_dir = archive / "index" / "delete_requests";
  std::filesystem::create_directories(dr_dir);
  std::ofstream{dr_dir / "delete_requests.sqlite.gz"} << "sqlite";
  std::ofstream{dr_dir / "delete_requests.gz"} << "bolt";
  struct SpawningOpCtx final : test::NovaOpCtx {
    SpawningOpCtx(diagnostic_handler& dh, registry const& reg,
                  AsyncScope& scope)
      : test::NovaOpCtx{dh, reg}, scope_{scope} {
    }
    auto make_counter(MetricsLabel, MetricsDirection, MetricsVisibility,
                      MetricsUnit) -> MetricsCounter override {
      return MetricsCounter{};
    }
    auto spawn_task(Task<void> task) -> AsyncHandle<void> override {
      return scope_.spawn(std::move(task));
    }
    AsyncScope& scope_;
  };
  auto dh = collecting_diagnostic_handler{};
  auto reg = registry{};
  auto args = desc.make_args();
  as<std::function<void(Any&, ast::expression)>>(desc.positional[0].setter)(
    args, ast::expression{ast::constant{archive.string(), location::unknown}});
  for (auto const& named : desc.named) {
    if (named.names[0] == "deletes") {
      as<std::function<void(Any&, located<std::string>)>>(
        named.setter)(args, located<std::string>{"apply", location::unknown});
      break;
    }
  }
  auto op = (*spawn_fn)(std::move(args));
  auto emitted_rows = size_t{0};
  struct CountPush final : Push<nova::Events> {
    size_t& rows;
    explicit CountPush(size_t& r) : rows{r} {
    }
    auto operator()(nova::Events ev) -> Task<void> override {
      rows += ev.active_count();
      co_return;
    }
  };
  auto push = CountPush{emitted_rows};
  folly::coro::blockingWait(async_scope([&](AsyncScope& scope) -> Task<void> {
    auto ctx = SpawningOpCtx{dh, reg, scope};
    co_await op->start(ctx);
    while (op->state() != OperatorState::done) {
      auto item = co_await op->await_task(dh);
      co_await op->process_task(std::move(item), push, ctx);
    }
  }));
  CHECK_EQUAL(emitted_rows, size_t{0});
  auto saw_ambig_error = false;
  for (auto const& d : std::move(dh).collect()) {
    if (d.severity == severity::error
        and d.message.find("ambiguous delete-request stores")
              != std::string::npos) {
      saw_ambig_error = true;
    }
  }
  CHECK(saw_ambig_error);
  std::filesystem::remove_all(tmp);
}

TEST("indexless traversal scales past >300 sibling directories without FD "
     "exhaustion, rejects `..` cache paths and symlinked `index`, and does not "
     "block on cache FIFO") {
  auto tmp = std::filesystem::temp_directory_path()
             / "tenzir_loki_wide_and_cache_test";
  std::filesystem::remove_all(tmp);
  auto wide = tmp / "wide_archive";
  for (auto i = 0; i < 320; ++i) {
    auto dir = wide / "team-a" / fmt::format("{:04x}", i);
    std::filesystem::create_directories(dir);
    std::ofstream{dir / "1:2:3"} << "x";
  }
  auto st_wide = ArchiveStorage::open(wide.string(), {});
  REQUIRE(st_wide.is_ok());
  auto d_wide = st_wide.unwrap().discover({});
  REQUIRE(d_wide.is_ok());
  CHECK(not d_wide.unwrap().has_index);
  CHECK_EQUAL(d_wide.unwrap().direct_chunks.size(), size_t{320});
  CHECK(d_wide.unwrap().warnings.empty());
  // Indexless discovery enforces explicit `max_direct_chunks` cap with a clear
  // error instead of accumulating unbounded ChunkTask entries.
  auto d_capped = st_wide.unwrap().discover({}, false, true, {},
                                            /*max_direct_chunks=*/50);
  REQUIRE(d_capped.is_err());
  CHECK(d_capped.unwrap_err().find("exceeded maximum discovered chunk limit")
        != std::string::npos);
  // `index_cache=` containing `..` components must be rejected.
  CHECK(ArchiveStorage::open(wide.string(), {}, tmp / "sub" / ".." / "cache")
          .is_err());
  // Symlinked `index` directory must fail discover() (never treated as absent).
  auto sym_idx = tmp / "sym_index_archive";
  auto ext_idx = tmp / "ext_index";
  std::filesystem::create_directories(sym_idx);
  std::filesystem::create_directories(ext_idx);
  std::filesystem::create_symlink(ext_idx, sym_idx / "index");
  auto st_sym_idx = ArchiveStorage::open(sym_idx.string(), {});
  REQUIRE(st_sym_idx.is_ok());
  CHECK(st_sym_idx.unwrap().discover({}).is_err());
  // A FIFO planted at the expected cache filename must not block open() or
  // prevent reading the real TSDB index file.
  auto arch = tmp / "fifo_cache_archive";
  auto cdir = tmp / "fifo_cache";
  std::filesystem::create_directories(arch / "index" / "index_19675"
                                      / "team-a");
  std::filesystem::create_directories(cdir);
  std::ofstream{arch / "index" / "index_19675" / "team-a" / "c.tsdb"}
    << "real-tsdb-bytes";
  auto st_fc = ArchiveStorage::open(arch.string(), {}, cdir);
  REQUIRE(st_fc.is_ok());
  auto d_fc = st_fc.unwrap().discover({});
  REQUIRE(d_fc.is_ok());
  REQUIRE_EQUAL(d_fc.unwrap().index_files.size(), size_t{1});
  auto hex = compute_index_cache_key(st_fc.unwrap().storage_identity(),
                                     d_fc.unwrap().index_files[0]);
  REQUIRE(hex.has_value());
  auto fifo_cache_path = cdir / fmt::format("{}.tsdb", *hex);
  REQUIRE_EQUAL(::mkfifo(fifo_cache_path.c_str(), 0600), 0);
  auto warnings = std::vector<std::string>{};
  auto read_res = st_fc.unwrap().read_index_object(d_fc.unwrap().index_files[0],
                                                   1_Mi, warnings);
  REQUIRE(read_res.is_ok());
  CHECK(not read_res.unwrap().from_cache);
  CHECK_EQUAL(std::string_view(
                reinterpret_cast<char const*>(read_res.unwrap().bytes.data()),
                read_res.unwrap().bytes.size()),
              "real-tsdb-bytes");
  // Corrupt TSDB cache hit must invalidate the cache file, warn, refetch from
  // origin, and heal the cache so subsequent reads succeed from cache.
  {
    auto const tsdb_hex = std::string_view{
      "baaad700040000001900000004036170700762696c6c696e6703656e760470726f64ed55"
      "238400000000000000000000360000000000003333020001020301000000140101000000"
      "020000000300a0bfabfef962c0b503a0bfabfef962e0da01020343cb825f00ed77b9f800"
      "000000080000000100000003a7692ed2000000080000000100000003a7692ed200000008"
      "0000000100000003a7692ed2000000040000000048674bc700000022000000030200006c"
      "02036170700762696c6c696e677c0203656e760470726f648c01cc7862ab000000040000"
      "000048674bc700000000000000050000000000000026000000000000006b000000000000"
      "009c000000000000006c00000000000000a800000000000000d20000018bcfe56fd00000"
      "018bcfe5dd301687f295"};
    auto tsdb_bytes = std::string{};
    tsdb_bytes.reserve(tsdb_hex.size() / 2);
    for (auto i = size_t{0}; i < tsdb_hex.size(); i += 2) {
      auto hex_val = [](char c) -> unsigned {
        if (c >= '0' and c <= '9') {
          return static_cast<unsigned>(c - '0');
        }
        return static_cast<unsigned>(c - 'a' + 10);
      };
      tsdb_bytes.push_back(static_cast<char>((hex_val(tsdb_hex[i]) << 4)
                                             | hex_val(tsdb_hex[i + 1])));
    }
    auto heal_arch = tmp / "heal_cache_archive";
    auto heal_cdir = tmp / "heal_cache";
    std::filesystem::create_directories(heal_arch / "index" / "index_19675"
                                        / "team-b");
    std::filesystem::create_directories(heal_cdir);
    {
      auto ofs = std::ofstream{
        heal_arch / "index" / "index_19675" / "team-b" / "compacted.tsdb",
        std::ios::binary,
      };
      ofs.write(tsdb_bytes.data(),
                static_cast<std::streamsize>(tsdb_bytes.size()));
    }
    auto st_heal = ArchiveStorage::open(heal_arch.string(), {}, heal_cdir);
    REQUIRE(st_heal.is_ok());
    auto d_heal = st_heal.unwrap().discover({});
    REQUIRE(d_heal.is_ok());
    REQUIRE_EQUAL(d_heal.unwrap().index_files.size(), size_t{1});
    auto const& idx_file = d_heal.unwrap().index_files[0];
    auto hkey
      = compute_index_cache_key(st_heal.unwrap().storage_identity(), idx_file);
    REQUIRE(hkey.has_value());
    // Plant same-size corrupted bytes at the cache path (bad CRC / garbage).
    auto corrupt_bytes = tsdb_bytes;
    corrupt_bytes.back() ^= 0x55;
    {
      auto ofs = std::ofstream{heal_cdir / fmt::format("{}.tsdb", *hkey),
                               std::ios::binary};
      ofs.write(corrupt_bytes.data(),
                static_cast<std::streamsize>(corrupt_bytes.size()));
    }
    auto heal_warnings = std::vector<std::string>{};
    auto first_open
      = st_heal.unwrap().open_tsdb_index(idx_file, true, 1_Mi, heal_warnings);
    REQUIRE(first_open.is_ok());
    CHECK(not first_open.unwrap().from_cache);
    CHECK_EQUAL(first_open.unwrap().external_bytes, tsdb_bytes.size());
    REQUIRE_EQUAL(heal_warnings.size(), size_t{1});
    CHECK(heal_warnings[0].find("discarding corrupt cached TSDB index")
          != std::string::npos);
    // Second call must hit the newly healed cache cleanly with zero warnings.
    auto second_warnings = std::vector<std::string>{};
    auto second_open
      = st_heal.unwrap().open_tsdb_index(idx_file, true, 1_Mi, second_warnings);
    REQUIRE(second_open.is_ok());
    CHECK(second_open.unwrap().from_cache);
    CHECK_EQUAL(second_open.unwrap().external_bytes, uint64_t{0});
    CHECK(second_warnings.empty());
  }
  std::filesystem::remove_all(tmp);
}

TEST("local directory listings enforce entry-count and byte-budget caps") {
  auto tmp
    = std::filesystem::temp_directory_path() / "tenzir_loki_list_dir_caps_test";
  std::filesystem::remove_all(tmp);
  // 1. Flat indexless archive: entry-count cap and byte-budget cap.
  {
    auto flat = tmp / "flat_indexless";
    std::filesystem::create_directories(flat);
    for (auto i = 0; i < 12; ++i) {
      auto name = fmt::format("{}_{:02d}", std::string(120, 'a'), i);
      std::ofstream{flat / name} << "x";
    }
    auto st = ArchiveStorage::open(flat.string(), {});
    REQUIRE(st.is_ok());
    auto entry_capped
      = st.unwrap().discover({}, false, true, {}, default_max_direct_chunks,
                             /*max_dir_entries=*/5, default_max_listing_bytes);
    REQUIRE(entry_capped.is_err());
    CHECK(
      entry_capped.unwrap_err().find("directory listing exceeded maximum limit")
      != std::string::npos);
    // Byte cap triggers while well below `max_dir_entries` (12 entries * >=200B
    // each exceeds a 1024-byte listing budget).
    auto byte_capped
      = st.unwrap().discover({}, false, true, {}, default_max_direct_chunks,
                             /*max_dir_entries=*/100,
                             /*max_listing_bytes=*/1024);
    REQUIRE(byte_capped.is_err());
    CHECK(byte_capped.unwrap_err().find("directory listing exceeded maximum "
                                        "memory budget")
          != std::string::npos);
    // Generous caps discover all 12 files cleanly.
    auto ok
      = st.unwrap().discover({}, false, true, {}, default_max_direct_chunks,
                             /*max_dir_entries=*/100,
                             /*max_listing_bytes=*/64_Ki);
    REQUIRE(ok.is_ok());
    CHECK_EQUAL(ok.unwrap().direct_chunks.size(), size_t{12});
  }
  // 2. Large `index/` directory exceeds entry cap and fails closed.
  {
    auto arch = tmp / "wide_index";
    for (auto i = 0; i < 8; ++i) {
      std::filesystem::create_directories(arch / "index"
                                          / fmt::format("index_{}", 19670 + i));
    }
    auto st = ArchiveStorage::open(arch.string(), {});
    REQUIRE(st.is_ok());
    auto res
      = st.unwrap().discover({}, false, true, {}, default_max_direct_chunks,
                             /*max_dir_entries=*/4, default_max_listing_bytes);
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().find("failed to list `index`") != std::string::npos);
    CHECK(res.unwrap_err().find("directory listing exceeded maximum limit")
          != std::string::npos);
  }
  // 3. Large `index/<period>/` directory exceeds entry cap and fails closed
  //    (never downgraded to a warning).
  {
    auto arch = tmp / "wide_period";
    auto period = arch / "index" / "index_19675";
    std::filesystem::create_directories(period);
    for (auto i = 0; i < 8; ++i) {
      std::ofstream{period / fmt::format("f{:02d}.tsdb", i)} << "x";
    }
    auto st = ArchiveStorage::open(arch.string(), {});
    REQUIRE(st.is_ok());
    auto res
      = st.unwrap().discover({}, false, true, {}, default_max_direct_chunks,
                             /*max_dir_entries=*/4, default_max_listing_bytes);
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().find("failed to list index period `index_19675`")
          != std::string::npos);
    CHECK(res.unwrap_err().find("directory listing exceeded maximum limit")
          != std::string::npos);
  }
  // 4. Large `index/<period>/<tenant>/` directory exceeds entry cap and fails
  //    closed (never downgraded to a warning).
  {
    auto arch = tmp / "wide_tenant";
    auto tenant_dir = arch / "index" / "index_19675" / "team-a";
    std::filesystem::create_directories(tenant_dir);
    for (auto i = 0; i < 8; ++i) {
      std::ofstream{tenant_dir / fmt::format("f{:02d}.tsdb", i)} << "x";
    }
    auto st = ArchiveStorage::open(arch.string(), {});
    REQUIRE(st.is_ok());
    auto res
      = st.unwrap().discover({}, false, true, {}, default_max_direct_chunks,
                             /*max_dir_entries=*/4, default_max_listing_bytes);
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().find("failed to list index tenant directory "
                                "`index_19675/team-a`")
          != std::string::npos);
    CHECK(res.unwrap_err().find("directory listing exceeded maximum limit")
          != std::string::npos);
  }
  // 5. Large `index/delete_requests/` directory exceeds entry cap and records
  //    `delete_requests_error` so `deletes="apply"` fails closed.
  {
    auto arch = tmp / "wide_deletes";
    auto dr_dir = arch / "index" / "delete_requests";
    std::filesystem::create_directories(dr_dir);
    for (auto i = 0; i < 8; ++i) {
      std::ofstream{dr_dir / fmt::format("extra_{:02d}", i)} << "x";
    }
    auto st = ArchiveStorage::open(arch.string(), {});
    REQUIRE(st.is_ok());
    auto res
      = st.unwrap().discover({}, false, /*discover_deletes=*/true, {},
                             default_max_direct_chunks,
                             /*max_dir_entries=*/4, default_max_listing_bytes);
    REQUIRE(res.is_ok());
    REQUIRE(res.unwrap().delete_requests_error.has_value());
    CHECK(res.unwrap().delete_requests_error->find("directory listing exceeded "
                                                   "maximum limit")
          != std::string::npos);
  }
  std::filesystem::remove_all(tmp);
}

TEST("Azure Blob and ADLS HTTPS URLs route to Azure while non-Azure HTTP(S) "
     "URLs are rejected") {
  CHECK(is_azure_https_url("https://myacct.blob.core.windows.net/mycont/"
                           "loki-archive"));
  CHECK(is_azure_https_url("https://myacct.dfs.core.windows.net/mycont/"
                           "loki-archive"));
  CHECK(not is_azure_https_url("http://myacct.blob.core.windows.net/mycont"));
  CHECK(not is_azure_https_url("https://blob.core.windows.net/mycont"));
  CHECK(not is_azure_https_url("https://a.b.blob.core.windows.net/mycont"));
  CHECK(not is_azure_https_url("https://loki.example.com/loki/api/v1/query"));
  // Non-Azure HTTP(S) URLs must fail with the object-storage message.
  auto http_err = ArchiveStorage::open("https://loki.example.com", {});
  REQUIRE(http_err.is_err());
  CHECK(http_err.unwrap_err().find("reads Loki object storage")
        != std::string::npos);
  // Azure HTTPS URLs route to Azure auth validation (e.g. `anonymous=true`
  // rejected as Azure-incompatible rather than rejected as non-Azure HTTP).
  auto az_blob_anon = ArchiveStorage::open(
    "https://myacct.blob.core.windows.net/mycont/prefix", {.anonymous = true});
  REQUIRE(az_blob_anon.is_err());
  CHECK(az_blob_anon.unwrap_err().find("reads Loki object storage")
        == std::string::npos);
  auto az_dfs_anon = ArchiveStorage::open(
    "https://myacct.dfs.core.windows.net/mycont/prefix", {.anonymous = true});
  REQUIRE(az_dfs_anon.is_err());
  CHECK(az_dfs_anon.unwrap_err().find("reads Loki object storage")
        == std::string::npos);
#ifdef TENZIR_LOKI_AZURE
  // Both Azure Blob and ADLS HTTPS URLs open with StorageBackend::azure and
  // preserve the expected container/prefix root path.
  auto az_blob
    = ArchiveStorage::open("https://myacct.blob.core.windows.net/mycont/prefix",
                           {.azure_account_key = "dGVzdGtleQ=="});
  REQUIRE(az_blob.is_ok());
  CHECK_EQUAL(az_blob.unwrap().backend(), StorageBackend::azure);
  CHECK_EQUAL(az_blob.unwrap().root_path(), "mycont/prefix");
  CHECK(az_blob.unwrap().storage_identity().starts_with("az:acct=myacct|"));
  auto az_dfs
    = ArchiveStorage::open("https://myacct.dfs.core.windows.net/mycont/prefix",
                           {.azure_account_key = "dGVzdGtleQ=="});
  REQUIRE(az_dfs.is_ok());
  CHECK_EQUAL(az_dfs.unwrap().backend(), StorageBackend::azure);
  CHECK_EQUAL(az_dfs.unwrap().root_path(), "mycont/prefix");
  CHECK(az_dfs.unwrap().storage_identity().starts_with("az:acct=myacct|"));
#endif
}

#ifdef TENZIR_LOKI_S3
TEST("Loki S3 prefix probe pages past folder-marker-only pages, guards "
     "repeated tokens, and pins index cache gets with If-Match") {
  // 1. Folder-marker-only page 1 (truncated with continuation token "p2")
  //    followed by real index object on page 2 must NOT report archive missing!
  {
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
    REQUIRE_EQUAL(::listen(listen_fd, 8), 0);
    auto addr_len = socklen_t{sizeof(addr)};
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto saw_if_match = std::atomic<bool>{false};
    auto srv = std::thread{[&]() {
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        if (req_buf.find("if-match: \"etag-p2\"") != std::string::npos
            or req_buf.find("If-Match: \"etag-p2\"") != std::string::npos) {
          saw_if_match.store(true, std::memory_order_release);
        }
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto sp2 = req_line.find(' ', sp1 + 1);
        auto method = req_line.substr(0, sp1);
        auto target = req_line.substr(sp1 + 1, sp2 - sp1 - 1);
        if (method == "HEAD") {
          auto const resp = std::string_view{
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: "
            "close\r\n\r\n"};
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        if (target.find("compacted.tsdb") != std::string_view::npos) {
          auto const body = std::string_view{"tsdb-body-v2!!!!"};
          auto resp = fmt::format(
            "HTTP/1.1 200 OK\r\nLast-Modified: Tue, 14 Nov 2023 22:13:20 "
            "GMT\r\nETag: \"etag-p2\"\r\nContent-Length: {}\r\nConnection: "
            "close\r\n\r\n{}",
            body.size(), body);
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        auto xml = std::string{};
        if (target.find("prefix=arch%2Findex%2Findex_19675%2F")
            != std::string_view::npos) {
          xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<ListBucketResult "
                "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                "<Name>markerbucket</Name><IsTruncated>false</IsTruncated>"
                "<Contents><Key>arch/index/index_19675/compacted.tsdb</Key>"
                "<LastModified>2023-11-14T22:13:20.000Z</LastModified>"
                "<ETag>\"etag-p2\"</ETag><Size>16</Size></Contents>"
                "</ListBucketResult>";
        } else if (target.find("prefix=arch%2Findex%2F")
                   != std::string_view::npos) {
          xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<ListBucketResult "
                "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                "<Name>markerbucket</Name><IsTruncated>false</IsTruncated>"
                "<CommonPrefixes><Prefix>arch/index/index_19675/</Prefix>"
                "</CommonPrefixes></ListBucketResult>";
        } else if (target.find("continuation-token=p2")
                   != std::string_view::npos) {
          // Page 2 of `prefix=arch/` returns the real common prefix!
          xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<ListBucketResult "
                "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                "<Name>markerbucket</Name><IsTruncated>false</IsTruncated>"
                "<CommonPrefixes><Prefix>arch/index/</Prefix></CommonPrefixes>"
                "</ListBucketResult>";
        } else {
          // Page 1 of `prefix=arch/` returns ONLY a 0-byte folder marker!
          xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<ListBucketResult "
                "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                "<Name>markerbucket</Name><IsTruncated>true</IsTruncated>"
                "<NextContinuationToken>p2</NextContinuationToken>"
                "<Contents><Key>arch/</Key>"
                "<LastModified>2023-11-14T22:13:20.000Z</LastModified>"
                "<Size>0</Size></Contents></ListBucketResult>";
        }
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto cache_tmp
      = std::filesystem::temp_directory_path() / "tenzir_loki_marker_probe";
    std::filesystem::remove_all(cache_tmp);
    std::filesystem::create_directories(cache_tmp);
    auto url = fmt::format("s3://markerbucket/"
                           "arch?endpoint_override=127.0.0.1:{}&scheme=http",
                           port);
    auto st = ArchiveStorage::open(url, {.anonymous = true}, cache_tmp);
    REQUIRE(st.is_ok());
    auto disc = st.unwrap().discover({});
    REQUIRE(disc.is_ok());
    CHECK(disc.unwrap().has_index);
    REQUIRE_EQUAL(disc.unwrap().index_files.size(), size_t{1});
    CHECK_EQUAL(disc.unwrap().index_files[0].version_tag, "\"etag-p2\"");
    auto warnings = std::vector<std::string>{};
    auto r = st.unwrap().read_index_object(disc.unwrap().index_files[0], 1_Mi,
                                           warnings);
    REQUIRE(r.is_ok());
    CHECK(saw_if_match.load(std::memory_order_acquire));
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
    std::filesystem::remove_all(cache_tmp);
  }
  // 2. Repeated NextContinuationToken must fail cleanly instead of hanging.
  {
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
    REQUIRE_EQUAL(::listen(listen_fd, 8), 0);
    auto addr_len = socklen_t{sizeof(addr)};
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto srv = std::thread{[&]() {
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        char buf[2048];
        std::ignore = ::recv(cfd, buf, sizeof(buf), 0);
        auto const xml = std::string_view{
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult "
          "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>loopbucket</Name><IsTruncated>true</IsTruncated>"
          "<NextContinuationToken>same-tok</NextContinuationToken>"
          "</ListBucketResult>"};
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto url = fmt::format(
      "s3://loopbucket?endpoint_override=127.0.0.1:{}&scheme=http", port);
    auto st = ArchiveStorage::open(url, {.anonymous = true});
    REQUIRE(st.is_ok());
    auto disc = st.unwrap().discover({});
    REQUIRE(disc.is_err());
    CHECK(disc.unwrap_err().find("repeated pagination token")
          != std::string::npos);
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
  // 3. Inside ScopedBlockingWorker, transient HTTP 503 responses on HEAD, LIST,
  //    and GET must be retried via retry_sync instead of failing immediately.
  {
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
    REQUIRE_EQUAL(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0);
    auto port = ntohs(addr.sin_port);
    auto stop_srv = std::atomic<bool>{false};
    auto head_attempts = std::atomic<int>{0};
    auto list_attempts = std::atomic<int>{0};
    auto get_attempts = std::atomic<int>{0};
    auto srv = std::thread{[&]() {
      while (not stop_srv.load(std::memory_order_acquire)) {
        auto cfd = ::accept(listen_fd, nullptr, nullptr);
        if (cfd < 0) {
          break;
        }
        auto req_buf = std::string(4096, '\0');
        auto n = ::recv(cfd, req_buf.data(), req_buf.size(), 0);
        if (n <= 0) {
          ::close(cfd);
          continue;
        }
        req_buf.resize(static_cast<size_t>(n));
        auto first_end = req_buf.find("\r\n");
        auto req_line = std::string_view{req_buf}.substr(0, first_end);
        auto sp1 = req_line.find(' ');
        auto sp2 = req_line.find(' ', sp1 + 1);
        auto method = req_line.substr(0, sp1);
        auto target = req_line.substr(sp1 + 1, sp2 - sp1 - 1);
        auto const send_503 = [&]() {
          auto const body
            = std::string_view{"<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                               "<Error><Code>ServiceUnavailable</Code>"
                               "<Message>Slow down</Message></Error>"};
          auto resp = fmt::format(
            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: "
            "application/xml\r\nContent-Length: {}\r\nConnection: "
            "close\r\n\r\n{}",
            body.size(), body);
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
        };
        if (method == "HEAD") {
          if (head_attempts.fetch_add(1, std::memory_order_acq_rel) == 0) {
            send_503();
            continue;
          }
          auto const resp = std::string_view{
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: "
            "close\r\n\r\n"};
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        if (target.find("chunk.bin") != std::string_view::npos) {
          if (get_attempts.fetch_add(1, std::memory_order_acq_rel) == 0) {
            send_503();
            continue;
          }
          auto const body = std::string_view{"retried-payload!"};
          auto resp = fmt::format("HTTP/1.1 200 OK\r\nETag: "
                                  "\"e-retry\"\r\nContent-Length: "
                                  "{}\r\nConnection: close\r\n\r\n{}",
                                  body.size(), body);
          std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
          ::close(cfd);
          continue;
        }
        if (list_attempts.fetch_add(1, std::memory_order_acq_rel) == 0) {
          send_503();
          continue;
        }
        auto const xml = std::string_view{
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult "
          "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>retrybucket</Name><IsTruncated>false</IsTruncated>"
          "<Contents><Key>arch/chunk.bin</Key>"
          "<LastModified>2023-11-14T22:13:20.000Z</LastModified>"
          "<ETag>\"e-retry\"</ETag><Size>16</Size></Contents>"
          "</ListBucketResult>"};
        auto resp
          = fmt::format("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n"
                        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.size(), xml);
        std::ignore = ::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
    }};
    auto url = fmt::format(
      "s3://retrybucket/arch?endpoint_override=127.0.0.1:{}&scheme=http", port);
    auto st = ArchiveStorage::open(url, {.anonymous = true});
    REQUIRE(st.is_ok());
    auto cancel_src = folly::CancellationSource{};
    {
      auto worker = ScopedBlockingWorker{};
      auto disc = st.unwrap().discover({}, false, true, cancel_src.getToken());
      REQUIRE(disc.is_ok());
      REQUIRE_EQUAL(disc.unwrap().direct_chunks.size(), size_t{1});
      auto bytes = st.unwrap().read_object(disc.unwrap().direct_chunks[0].path,
                                           1_Mi, cancel_src.getToken());
      REQUIRE(bytes.is_ok());
      CHECK_EQUAL(
        std::string_view(reinterpret_cast<char const*>(bytes.unwrap().data()),
                         bytes.unwrap().size()),
        "retried-payload!");
    }
    CHECK(head_attempts.load(std::memory_order_acquire) >= 2);
    CHECK(list_attempts.load(std::memory_order_acquire) >= 2);
    CHECK(get_attempts.load(std::memory_order_acquire) >= 2);
    stop_srv.store(true, std::memory_order_release);
    ::shutdown(listen_fd, SHUT_RDWR);
    ::close(listen_fd);
    srv.join();
  }
}
#endif
