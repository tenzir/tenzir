//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/config.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/storage/azure.hpp"
#include "tenzir/storage/detail/classify.hpp"
#include "tenzir/storage/gcs.hpp"
#include "tenzir/storage/s3.hpp"
#include "tenzir/test/test.hpp"

#include <arpa/inet.h>
#include <fmt/format.h>
#include <folly/CancellationToken.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstring>
#include <functional>
#include <map>
#include <mutex>
#include <poll.h>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

namespace tenzir::storage {
namespace {

using namespace std::chrono_literals;
using namespace si_literals;

struct HttpRequest {
  std::string method;
  std::string target;
  std::map<std::string, std::string> headers;
  std::string body;
};

struct HttpResponse {
  int status = 200;
  std::string reason = "OK";
  std::vector<std::pair<std::string, std::string>> headers = {};
  std::string body = {};
  std::chrono::milliseconds delay{0};
  std::chrono::milliseconds drip_interval{0};
};

auto to_lower_copy(std::string_view input) -> std::string {
  auto out = std::string{input};
  std::ranges::transform(out, out.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return out;
}

/// Minimal loopback HTTP/1.1 mock server for deterministic wire-level testing
/// of the native S3, GCS, and Azure C++ SDK wrappers.
///
/// Uses a self-pipe wakeup and joins the worker thread BEFORE closing the
/// listening socket to eliminate fd-reuse races on teardown.
class LoopbackHttpServer {
public:
  using Handler = std::function<HttpResponse(HttpRequest const&)>;

  explicit LoopbackHttpServer(Handler handler) : handler_{std::move(handler)} {
    auto pipe_rc = ::pipe(wakeup_fd_);
    TENZIR_ASSERT(pipe_rc == 0);
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    TENZIR_ASSERT(listen_fd_ >= 0);
    auto opt = 1;
    auto opt_rc
      = ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    TENZIR_ASSERT(opt_rc == 0);
    auto addr = sockaddr_in{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    auto bind_rc
      = ::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    TENZIR_ASSERT(bind_rc == 0);
    auto listen_rc = ::listen(listen_fd_, 32);
    TENZIR_ASSERT(listen_rc == 0);
    auto len = socklen_t{sizeof(addr)};
    auto name_rc
      = ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
    TENZIR_ASSERT(name_rc == 0);
    port_ = ntohs(addr.sin_port);
    worker_ = std::thread{[this] {
      serve();
    }};
  }

  ~LoopbackHttpServer() {
    stop_.store(true);
    auto wake = char{'x'};
    std::ignore = ::write(wakeup_fd_[1], &wake, 1);
    if (worker_.joinable()) {
      worker_.join();
    }
    if (listen_fd_ >= 0) {
      ::close(listen_fd_);
      listen_fd_ = -1;
    }
    if (wakeup_fd_[0] >= 0) {
      ::close(wakeup_fd_[0]);
      wakeup_fd_[0] = -1;
    }
    if (wakeup_fd_[1] >= 0) {
      ::close(wakeup_fd_[1]);
      wakeup_fd_[1] = -1;
    }
  }

  auto base_url() const -> std::string {
    return fmt::format("http://127.0.0.1:{}", port_);
  }

  auto recorded_requests() const -> std::vector<HttpRequest> {
    auto lock = std::scoped_lock{mutex_};
    return requests_;
  }

private:
  auto serve() -> void {
    while (not stop_.load()) {
      auto pfds = std::array<pollfd, 2>{
        pollfd{.fd = listen_fd_, .events = POLLIN, .revents = 0},
        pollfd{.fd = wakeup_fd_[0], .events = POLLIN, .revents = 0},
      };
      auto ready = ::poll(pfds.data(), pfds.size(), 100);
      if (ready <= 0 or stop_.load()) {
        continue;
      }
      if ((pfds[0].revents & POLLIN) == 0) {
        continue;
      }
      auto client = ::accept(listen_fd_, nullptr, nullptr);
      if (client < 0) {
        continue;
      }
      handle_client(client);
      ::close(client);
    }
  }

  auto read_exact(int fd, std::string& buf, size_t want) -> bool {
    auto tmp = std::array<char, 65536>{};
    while (buf.size() < want) {
      auto pfd = pollfd{.fd = fd, .events = POLLIN, .revents = 0};
      if (::poll(&pfd, 1, 2000) <= 0) {
        return false;
      }
      auto n = ::recv(fd, tmp.data(), tmp.size(), 0);
      if (n <= 0) {
        return false;
      }
      buf.append(tmp.data(), static_cast<size_t>(n));
    }
    return true;
  }

  auto handle_client(int fd) -> void {
    auto raw = std::string{};
    auto tmp = std::array<char, 8192>{};
    auto header_end = std::string::npos;
    while (header_end == std::string::npos) {
      auto pfd = pollfd{.fd = fd, .events = POLLIN, .revents = 0};
      if (::poll(&pfd, 1, 2000) <= 0) {
        return;
      }
      auto n = ::recv(fd, tmp.data(), tmp.size(), 0);
      if (n <= 0) {
        return;
      }
      raw.append(tmp.data(), static_cast<size_t>(n));
      header_end = raw.find("\r\n\r\n");
    }
    auto req = HttpRequest{};
    auto head_text = std::string_view{raw.data(), header_end};
    auto line_end = head_text.find("\r\n");
    auto request_line = head_text.substr(0, line_end);
    auto sp1 = request_line.find(' ');
    auto sp2 = request_line.find(' ', sp1 + 1);
    if (sp1 == std::string_view::npos or sp2 == std::string_view::npos) {
      return;
    }
    req.method = std::string{request_line.substr(0, sp1)};
    req.target = std::string{request_line.substr(sp1 + 1, sp2 - sp1 - 1)};
    if (auto scheme_pos = req.target.find("://");
        scheme_pos != std::string::npos) {
      auto path_pos = req.target.find('/', scheme_pos + 3);
      req.target
        = path_pos == std::string::npos ? "/" : req.target.substr(path_pos);
    }
    auto pos = line_end + 2;
    while (pos < head_text.size()) {
      auto next = head_text.find("\r\n", pos);
      auto line = next == std::string_view::npos
                    ? head_text.substr(pos)
                    : head_text.substr(pos, next - pos);
      if (auto colon = line.find(':'); colon != std::string_view::npos) {
        auto k = to_lower_copy(line.substr(0, colon));
        auto v = line.substr(colon + 1);
        while (not v.empty() and (v.front() == ' ' or v.front() == '\t')) {
          v.remove_prefix(1);
        }
        req.headers[std::move(k)] = std::string{v};
      }
      if (next == std::string_view::npos) {
        break;
      }
      pos = next + 2;
    }
    if (auto it = req.headers.find("expect");
        it != req.headers.end() and to_lower_copy(it->second).contains("100")) {
      constexpr auto cont = std::string_view{"HTTP/1.1 100 Continue\r\n\r\n"};
      std::ignore = ::send(fd, cont.data(), cont.size(), 0);
    }
    auto body_buf = raw.substr(header_end + 4);
    if (auto it = req.headers.find("content-length"); it != req.headers.end()) {
      auto content_len = static_cast<size_t>(std::stoull(it->second));
      if (not read_exact(fd, body_buf, content_len)) {
        return;
      }
      req.body = body_buf.substr(0, content_len);
    } else if (auto te = req.headers.find("transfer-encoding");
               te != req.headers.end()
               and to_lower_copy(te->second).contains("chunked")) {
      while (true) {
        while (body_buf.find("\r\n") == std::string::npos) {
          auto pfd = pollfd{.fd = fd, .events = POLLIN, .revents = 0};
          if (::poll(&pfd, 1, 2000) <= 0) {
            return;
          }
          auto n = ::recv(fd, tmp.data(), tmp.size(), 0);
          if (n <= 0) {
            return;
          }
          body_buf.append(tmp.data(), static_cast<size_t>(n));
        }
        auto crlf = body_buf.find("\r\n");
        auto sz_str = body_buf.substr(0, crlf);
        if (auto semi = sz_str.find(';'); semi != std::string::npos) {
          sz_str.resize(semi);
        }
        auto chunk_len = static_cast<size_t>(std::stoull(sz_str, nullptr, 16));
        body_buf.erase(0, crlf + 2);
        if (chunk_len == 0) {
          break;
        }
        if (not read_exact(fd, body_buf, chunk_len + 2)) {
          return;
        }
        req.body.append(body_buf.data(), chunk_len);
        body_buf.erase(0, chunk_len + 2);
      }
    }
    {
      auto lock = std::scoped_lock{mutex_};
      requests_.push_back(req);
    }
    auto resp = handler_(req);
    if (resp.delay > 0ms) {
      auto until = std::chrono::steady_clock::now() + resp.delay;
      while (std::chrono::steady_clock::now() < until and not stop_.load()) {
        auto pfd = pollfd{.fd = fd, .events = POLLIN, .revents = 0};
        if (::poll(&pfd, 1, 10) > 0 and (pfd.revents & (POLLHUP | POLLERR))) {
          return;
        }
      }
    }
    auto wire = fmt::format("HTTP/1.1 {} {}\r\n", resp.status, resp.reason);
    auto has_cl = false;
    for (auto const& [k, v] : resp.headers) {
      if (to_lower_copy(k) == "content-length") {
        has_cl = true;
      }
      fmt::format_to(std::back_inserter(wire), "{}: {}\r\n", k, v);
    }
    if (not has_cl) {
      fmt::format_to(std::back_inserter(wire), "Content-Length: {}\r\n",
                     resp.body.size());
    }
    wire.append("Connection: close\r\n\r\n");
    auto send_all = [&](std::string_view data) -> bool {
      auto sent = size_t{0};
      while (sent < data.size()) {
        auto n = ::send(fd, data.data() + sent, data.size() - sent, 0);
        if (n <= 0) {
          return false;
        }
        sent += static_cast<size_t>(n);
      }
      return true;
    };
    if (not send_all(wire) or req.method == "HEAD") {
      return;
    }
    if (resp.drip_interval > 0ms) {
      for (size_t i = 0; i < resp.body.size() and not stop_.load(); ++i) {
        if (not send_all(std::string_view{resp.body.data() + i, 1})) {
          return;
        }
        auto until = std::chrono::steady_clock::now() + resp.drip_interval;
        while (std::chrono::steady_clock::now() < until and not stop_.load()) {
          auto pfd = pollfd{.fd = fd, .events = POLLIN, .revents = 0};
          if (::poll(&pfd, 1, 10) > 0
              and (pfd.revents & (POLLHUP | POLLERR | POLLIN))) {
            return;
          }
        }
      }
    } else {
      std::ignore = send_all(resp.body);
    }
  }

  Handler handler_;
  int listen_fd_ = -1;
  int wakeup_fd_[2] = {-1, -1};
  uint16_t port_ = 0;
  std::atomic<bool> stop_{false};
  std::thread worker_;
  mutable std::mutex mutex_;
  std::vector<HttpRequest> requests_;
};

#if TENZIR_ENABLE_STORAGE_S3

TEST("S3 helper classification and Content-Range parsing") {
  auto cr = detail::parse_content_range("bytes 2-5/10");
  require(cr.has_value());
  check_eq(cr->start, uint64_t{2});
  check_eq(cr->end, uint64_t{5});
  check_eq(cr->total, uint64_t{10});
  check(not detail::parse_content_range("bytes 5-2/10").has_value());
  check(not detail::parse_content_range("bytes 0-10/10").has_value());
  check_eq(detail::parse_content_range_total("bytes 0-9/42"), uint64_t{42});
  check_eq(detail::parse_content_range_total("bytes */0"), uint64_t{0});
  check(not detail::parse_content_range_total("bytes 0-9/*").has_value());
  check(not detail::parse_content_range_total("invalid").has_value());
  // Conditional put error classification.
  check_eq(detail::classify_s3_error(412, "PreconditionFailed", Op::put,
                                     IfAbsent{}),
           ErrorKind::already_exists);
  check_eq(detail::classify_s3_error(412, "PreconditionFailed", Op::put,
                                     IfMatch{.tag = Tag{"e"}}),
           ErrorKind::precondition_failed);
  // HTTP 409 ConditionalRequestConflict MUST NOT map to already_exists!
  check_eq(detail::classify_s3_error(409, "ConditionalRequestConflict", Op::put,
                                     IfAbsent{}),
           ErrorKind::unavailable);
  // Affirmative NoSuchKey vs ambiguous/gateway 404 (including IfMatch PUT!).
  check_eq(detail::classify_s3_error(404, "NoSuchKey", Op::get),
           ErrorKind::not_found);
  check_eq(detail::classify_s3_error(404, "", Op::get), ErrorKind::backend);
  check_eq(detail::classify_s3_error(404, "", Op::remove), ErrorKind::backend);
  check_eq(detail::classify_s3_error(404, "", Op::head), ErrorKind::not_found);
  check_eq(detail::classify_s3_error(404, "NoSuchKey", Op::put,
                                     IfMatch{.tag = Tag{"e"}}),
           ErrorKind::precondition_failed);
  check_eq(detail::classify_s3_error(404, "", Op::put,
                                     IfMatch{.tag = Tag{"e"}}),
           ErrorKind::backend);
  check_eq(detail::classify_s3_error(404, "NoSuchBucket", Op::put, IfAbsent{}),
           ErrorKind::bucket_not_found);
  check_eq(detail::classify_s3_error(429, "SlowDown", Op::get),
           ErrorKind::rate_limited);
  check_eq(detail::classify_s3_error(401, "InvalidAccessKeyId", Op::get),
           ErrorKind::unauthenticated);
  // DeleteObjects per-key XML error classification (status 0 -> provider code).
  check_eq(detail::classify_s3_error(0, "InternalError", Op::remove_many),
           ErrorKind::unavailable);
  check_eq(detail::classify_s3_error(0, "ServiceUnavailable", Op::remove_many),
           ErrorKind::unavailable);
  check_eq(detail::classify_s3_error(0, "AccessDenied", Op::remove_many),
           ErrorKind::forbidden);
  check_eq(detail::classify_s3_error(0, "NotImplemented", Op::remove_many),
           ErrorKind::unsupported);
  check_eq(detail::classify_s3_error(403, "AccessDenied", Op::get),
           ErrorKind::forbidden);
  check_eq(detail::classify_s3_error(416, "InvalidRange", Op::get),
           ErrorKind::invalid_argument);
  // Single-PUT commit threshold enforces S3's 5,000,000,000-byte limit even
  // when part_size is configured up to 5 GiB.
  check(detail::s3_commit_uses_single_put(false, 0));
  check(detail::s3_commit_uses_single_put(false, 5'000'000'000));
  check(not detail::s3_commit_uses_single_put(false, 5'000'000'001));
  check(not detail::s3_commit_uses_single_put(false, uint64_t{5} << 30));
  check(not detail::s3_commit_uses_single_put(true, 0));
  check(not detail::s3_commit_uses_single_put(true, 1024));
  auto bad_static = S3Client::make(S3Config{
    .credentials
    = S3StaticCredentials{.access_key_id = "", .secret_access_key = "sk"},
  });
  require(bad_static.is_err());
  check_eq(bad_static.unwrap_err().kind, ErrorKind::invalid_argument);
  auto bad_provider = S3Client::make(S3Config{
    .credentials = S3ProviderCredentials{.provider = nullptr},
  });
  require(bad_provider.is_err());
  check_eq(bad_provider.unwrap_err().kind, ErrorKind::invalid_argument);
}

TEST("S3Client wire behavior: CopySource, streaming read, max_bytes, "
     "multipart") {
  auto list_contains_key = std::atomic<bool>{false};
  auto saw_abort_multipart = std::atomic<bool>{false};
  auto saw_complete_multipart = std::atomic<bool>{false};
  auto abort_fail_once = std::atomic<bool>{false};
  auto copy_part_fail_on = std::atomic<int>{0};
  auto copy_part_count = std::atomic<int>{0};
  auto copy_part_aborted = std::atomic<bool>{false};
  auto copy_part_completed = std::atomic<bool>{false};
  auto copy_part_saw_if_match = std::atomic<bool>{false};
  auto big_head_503 = std::atomic<bool>{false};
  auto big_head_omit_etag = std::atomic<bool>{false};
  auto big_head_mutate_metadata = std::atomic<bool>{false};
  auto big_single_copy_attempted = std::atomic<bool>{false};
  auto big_mpu_initiated = std::atomic<bool>{false};
  auto copy_part_first_range = std::string{};
  auto copy_part_last_range = std::string{};
  auto captured_copy_source = std::string{};
  auto captured_max_range = std::string{};
  auto captured_open_read_range = std::string{};
  auto captured_open_read_if_match = std::string{};
  auto capture_mu = std::mutex{};
  auto server = LoopbackHttpServer{[&](HttpRequest const& req) -> HttpResponse {
    // ListObjectsV2.
    if (req.method == "GET" and req.target.starts_with("/bkt?")
        and req.target.contains("list-type=2")) {
      if (req.target.contains("prefix=copy-head-fail-dst")) {
        return HttpResponse{.status = 403, .reason = "Forbidden"};
      }
      if (req.target.contains("prefix=forbidden-key")) {
        auto contents = list_contains_key.load()
                          ? "<Contents><Key>forbidden-key</Key><Size>3</Size>"
                            "<ETag>\"e\"</ETag></Contents>"
                          : "";
        return HttpResponse{
          .status = 200,
          .headers = {{"Content-Type", "application/xml"}},
          .body
          = fmt::format("<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                        "<ListBucketResult "
                        "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                        "<Name>bkt</Name><IsTruncated>false</IsTruncated>{}"
                        "</ListBucketResult>",
                        contents),
        };
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body
        = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          "<Name>bkt</Name><IsTruncated>true</IsTruncated>"
          "<NextContinuationToken>tok-2</NextContinuationToken>"
          "<Contents><Key>p/empty/</Key><Size>0</Size><ETag>\"d\"</ETag></"
          "Contents>"
          "<Contents><Key>p/a</Key><Size>5</Size><ETag>\"e1\"</ETag></Contents>"
          "<CommonPrefixes><Prefix>p/sub/</Prefix></CommonPrefixes>"
          "</ListBucketResult>",
      };
    }
    // Concurrent source replacement between pre-copy HEAD and CopyObject:
    // HEAD on changing-src returns stale v1 (size 10), CopyObject writes v2,
    // and post-copy HEAD on changing-dst returns true v2 (size 42, JSON).
    if (req.method == "HEAD" and req.target == "/bkt/changing-src") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"v1\""},
                    {"Content-Length", "10"},
                    {"Content-Type", "text/plain"}},
      };
    }
    if (req.method == "PUT" and req.target == "/bkt/changing-dst"
        and req.headers.contains("x-amz-copy-source")) {
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<CopyObjectResult><ETag>\"v2\"</ETag></CopyObjectResult>",
      };
    }
    if (req.method == "HEAD" and req.target == "/bkt/changing-dst") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"v2\""},
                    {"Content-Length", "42"},
                    {"Content-Type", "application/json"}},
      };
    }
    // Post-copy destination HEAD failure with matching ETag must NOT infer
    // content_type from pre-copy source HEAD; propagate with maybe_applied=true.
    if (req.method == "HEAD" and req.target == "/bkt/copy-head-fail-src") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"same-etag\""},
                    {"Content-Length", "10"},
                    {"Content-Type", "text/plain"}},
      };
    }
    if (req.method == "PUT" and req.target == "/bkt/copy-head-fail-dst"
        and req.headers.contains("x-amz-copy-source")) {
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<CopyObjectResult><ETag>\"same-etag\"</ETag>"
                "</CopyObjectResult>",
      };
    }
    if (req.method == "HEAD" and req.target == "/bkt/copy-head-fail-dst") {
      return HttpResponse{.status = 403, .reason = "Forbidden"};
    }
    // Large (> 5 GB) source object HEAD + multipart UploadPartCopy endpoints.
    if (req.method == "HEAD" and req.target == "/bkt/big-6gb") {
      if (big_head_503.load()) {
        return HttpResponse{
          .status = 503,
          .reason = "Service Unavailable",
          .headers = {{"Content-Type", "application/xml"}},
          .body = "<Error><Code>ServiceUnavailable</Code>"
                  "<Message>slow down</Message></Error>",
        };
      }
      if (big_head_omit_etag.load()) {
        return HttpResponse{
          .status = 200,
          .headers = {{"Content-Length", "5500000000"},
                      {"Content-Type", "application/octet-stream"}},
        };
      }
      auto content_type
        = (big_head_mutate_metadata.load() and copy_part_count.load() > 0)
            ? "application/json"
            : "application/octet-stream";
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"big-etag\""},
                    {"Content-Length", "5500000000"},
                    {"Content-Type", content_type}},
      };
    }
    if (req.method == "PUT" and req.target == "/bkt/big-copied"
        and req.headers.contains("x-amz-copy-source")) {
      big_single_copy_attempted.store(true);
      return HttpResponse{
        .status = 400,
        .reason = "Bad Request",
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<Error><Code>InvalidRequest</Code>"
                "<Message>source larger than 5GB</Message></Error>",
      };
    }
    if (req.method == "POST" and req.target.starts_with("/bkt/big-copied")
        and req.target.contains("uploads")) {
      big_mpu_initiated.store(true);
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<InitiateMultipartUploadResult>"
                "<Bucket>bkt</Bucket><Key>big-copied</Key>"
                "<UploadId>uid-copy</UploadId>"
                "</InitiateMultipartUploadResult>",
      };
    }
    if (req.method == "PUT" and req.target.contains("uploadId=uid-copy")) {
      auto n = copy_part_count.fetch_add(1) + 1;
      if (auto it = req.headers.find("x-amz-copy-source-if-match");
          it != req.headers.end() and it->second == "\"big-etag\"") {
        copy_part_saw_if_match.store(true);
      }
      if (auto it = req.headers.find("x-amz-copy-source-range");
          it != req.headers.end()) {
        auto lock = std::scoped_lock{capture_mu};
        if (n == 1) {
          copy_part_first_range = it->second;
        }
        copy_part_last_range = it->second;
      }
      if (copy_part_fail_on.load() == n) {
        return HttpResponse{
          .status = 412,
          .reason = "Precondition Failed",
          .headers = {{"Content-Type", "application/xml"}},
          .body = "<Error><Code>PreconditionFailed</Code>"
                  "<Message>changed</Message></Error>",
        };
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = fmt::format(
          "<CopyPartResult><ETag>\"cp-{}\"</ETag></CopyPartResult>", n),
      };
    }
    if (req.method == "DELETE" and req.target.contains("uploadId=uid-copy")) {
      copy_part_aborted.store(true);
      return HttpResponse{.status = 204, .reason = "No Content"};
    }
    if (req.method == "POST" and req.target.contains("uploadId=uid-copy")) {
      copy_part_completed.store(true);
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<CompleteMultipartUploadResult><ETag>\"big-done\"</ETag>"
                "</CompleteMultipartUploadResult>",
      };
    }
    // Multipart CreateMultipartUpload.
    if (req.method == "POST" and req.target.contains("uploads")) {
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<InitiateMultipartUploadResult>"
                "<Bucket>bkt</Bucket><Key>mp.bin</Key>"
                "<UploadId>uid-123</UploadId>"
                "</InitiateMultipartUploadResult>",
      };
    }
    if (req.method == "PUT" and req.target.contains("uploadId=uid-123")) {
      return HttpResponse{.status = 200,
                          .headers = {{"ETag", "\"part-etag\""}}};
    }
    if (req.method == "DELETE" and req.target.contains("uploadId=uid-123")) {
      if (abort_fail_once.exchange(false)) {
        return HttpResponse{
          .status = 503,
          .reason = "Service Unavailable",
          .headers = {{"Content-Type", "application/xml"}},
          .body = "<Error><Code>ServiceUnavailable</Code><Message>retry</"
                  "Message></Error>",
        };
      }
      saw_abort_multipart.store(true);
      return HttpResponse{.status = 204, .reason = "No Content"};
    }
    if (req.method == "POST" and req.target.contains("uploadId=uid-123")) {
      saw_complete_multipart.store(true);
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<CompleteMultipartUploadResult><ETag>\"done\"</ETag>"
                "</CompleteMultipartUploadResult>",
      };
    }
    // 403 disambiguation & error redaction.
    if (req.method == "GET" and req.target == "/bkt/forbidden-key") {
      return HttpResponse{
        .status = 403,
        .reason = "Forbidden",
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<Error><Code>AccessDenied</Code><Message>Denied for "
                "AKIAIOSFODNN7EXAMPLE {\"client_secret\":\"JSONSEC\"}</Message>"
                "<RequestId>RID-403</RequestId></Error>",
      };
    }
    // Ambiguous 404 (no NoSuchKey).
    if (req.method == "GET" and req.target == "/bkt/ambiguous-404") {
      return HttpResponse{
        .status = 404, .reason = "Not Found", .body = "nginx 404"};
    }
    // Conditional 409 race.
    if (req.method == "PUT" and req.target == "/bkt/race-409") {
      return HttpResponse{
        .status = 409,
        .reason = "Conflict",
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<Error><Code>ConditionalRequestConflict</Code>"
                "<Message>concurrent op</Message></Error>",
      };
    }
    // Head & ranged streaming Get on /bkt/obj (total size 10: "0123456789").
    if (req.method == "HEAD"
        and (req.target == "/bkt/obj" or req.target == "/bkt/copied"
             or req.target == "/bkt/moved")) {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"v1\""},
                    {"Content-Length", "10"},
                    {"Content-Type", "text/plain"}},
      };
    }
    if (req.method == "GET" and req.target == "/bkt/obj") {
      if (auto it = req.headers.find("if-none-match");
          it != req.headers.end() and it->second == "\"v1\"") {
        return HttpResponse{.status = 304, .reason = "Not Modified"};
      }
      if (auto r = req.headers.find("range"); r != req.headers.end()) {
        {
          auto lock = std::scoped_lock{capture_mu};
          if (req.headers.contains("if-match")) {
            captured_open_read_range = r->second;
            captured_open_read_if_match = req.headers.at("if-match");
          } else {
            captured_max_range = r->second;
          }
        }
        // Parse bytes=start-end.
        auto dash = r->second.find('-');
        auto start
          = static_cast<size_t>(std::stoull(r->second.substr(6, dash - 6)));
        auto end = static_cast<size_t>(std::stoull(r->second.substr(dash + 1)));
        auto full = std::string{"0123456789"};
        end = std::min(end, full.size() - 1);
        auto slice = full.substr(start, end - start + 1);
        return HttpResponse{
          .status = 206,
          .reason = "Partial Content",
          .headers
          = {{"ETag", "\"v1\""},
             {"Content-Range", fmt::format("bytes {}-{}/10", start, end)},
             {"Content-Type", "text/plain"}},
          .body = std::move(slice),
        };
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"v1\""}, {"Content-Type", "text/plain"}},
        .body = "0123456789",
      };
    }
    // CopyObject verifying raw-input single encoding of x-amz-copy-source.
    if (req.method == "PUT" and req.target == "/bkt/copied"
        and req.headers.contains("x-amz-copy-source")) {
      auto lock = std::scoped_lock{capture_mu};
      captured_copy_source = req.headers.at("x-amz-copy-source");
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body
        = "<CopyObjectResult><ETag>\"copy-etag\"</ETag></CopyObjectResult>",
      };
    }
    // 404 NoSuchKey XML error body larger than max_bytes must still surface
    // as not_found (never hijacked into limit_exceeded).
    if (req.method == "GET" and req.target == "/bkt/missing-bounded") {
      return HttpResponse{
        .status = 404,
        .reason = "Not Found",
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<Error><Code>NoSuchKey</Code><Message>The specified key does "
                "not exist.</Message></Error>",
      };
    }
    if (req.method == "GET" and req.target == "/bkt/short-range") {
      return HttpResponse{
        .status = 206,
        .reason = "Partial Content",
        .headers = {{"Content-Range", "bytes 2-4/10"}},
        .body = "234",
      };
    }
    // Rogue server ignoring Range header to test bounded response sink cap.
    if (req.method == "GET" and req.target == "/bkt/ignore-range") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"big\""}},
        .body = std::string(100, 'Z'),
      };
    }
    // Dripping rogue server ignoring finite Range without max_bytes: if the
    // sink were unbounded, reading 128 bytes at 10ms/byte would exceed a 400ms
    // deadline; bounded sink aborts immediately after requested range length.
    if (req.method == "GET" and req.target == "/bkt/ignore-range-drip") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"big-drip\""}},
        .body = std::string(128, 'Z'),
        .drip_interval = 10ms,
      };
    }
    // 0-byte object returning 416 on synthetic Range: bytes=0-N to test
    // condition recheck on HEAD fallback.
    if (req.method == "GET" and req.target == "/bkt/empty-zero") {
      return HttpResponse{
        .status = 416,
        .reason = "Range Not Satisfiable",
        .headers = {{"Content-Type", "application/xml"}},
        .body
        = "<Error><Code>InvalidRange</Code><Message>empty</Message></Error>",
      };
    }
    if (req.method == "HEAD" and req.target == "/bkt/empty-zero") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"empty-etag\""}, {"Content-Length", "0"}},
      };
    }
    // DeleteObjects partial batch failure with per-key InternalError inside
    // HTTP 200 XML body must classify as retryable ErrorKind::unavailable.
    if (req.method == "POST" and req.target.starts_with("/bkt?delete")) {
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"}},
        .body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<DeleteResult>"
                "<Error><Key>k2</Key><Code>InternalError</Code>"
                "<Message>transient backend error</Message></Error>"
                "</DeleteResult>",
      };
    }
    // Dripping endpoint for in-flight cancellation via SetContinueRequestHandler.
    if (req.method == "GET" and req.target == "/bkt/slow") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"slow\""}},
        .body = std::string(100, 'x'),
        .drip_interval = 25ms,
      };
    }
    return HttpResponse{.status = 404, .reason = "Not Found"};
  }};
  auto client_res = S3Client::make(S3Config{
    .region = std::string{"us-east-1"},
    .endpoint = server.base_url(),
    .credentials = S3StaticCredentials{.access_key_id = "test-ak",
                                       .secret_access_key = "test-sk"},
    .connect_timeout = 2000ms,
    .request_timeout = 5000ms,
    .use_process_proxy = false,
    .disambiguate_403_via_list = true,
  });
  require(client_res.is_ok());
  Arc<ObjectStoreClient const> client = std::move(client_res).unwrap();
  check_eq(client->provider(), Provider::s3);
  auto store = client->bucket("bkt");
  // 1. CopySource single-encoding (spaces, literal %, UTF-8) + real size!
  auto cp = store->copy("dir/file name%20caf\xc3\xa9.json", "copied");
  require(cp.is_ok());
  check_eq(cp.unwrap().size, uint64_t{10});
  {
    auto lock = std::scoped_lock{capture_mu};
    check_eq(captured_copy_source, "bkt/dir/file%20name%2520caf%C3%A9.json");
  }
  // 1a. Single-part CopyObject refreshes destination metadata so a concurrent
  // source replacement never returns stale pre-copy HEAD metadata!
  auto cp_refreshed = store->copy("changing-src", "changing-dst");
  require(cp_refreshed.is_ok());
  check_eq(cp_refreshed.unwrap().size, uint64_t{42});
  check_eq(cp_refreshed.unwrap().tag, Option<Tag>{Tag{"\"v2\""}});
  check_eq(cp_refreshed.unwrap().content_type,
           Option<std::string>{"application/json"});
  // 1a2. Post-copy destination HEAD failure propagates with maybe_applied=true
  // instead of inferring content_type from pre-copy source metadata.
  auto cp_head_fail = store->copy("copy-head-fail-src", "copy-head-fail-dst");
  require(cp_head_fail.is_err());
  check_eq(cp_head_fail.unwrap_err().kind, ErrorKind::forbidden);
  check_eq(cp_head_fail.unwrap_err().op, Op::copy);
  check(cp_head_fail.unwrap_err().maybe_applied);
  // 1b. Retryable pre-copy HEAD failure propagates instead of falling through
  // to single-part CopyObject (which S3 would reject non-retryably for >5 GB).
  big_head_503.store(true);
  big_single_copy_attempted.store(false);
  auto big_cp_503 = store->copy("big-6gb", "big-copied");
  require(big_cp_503.is_err());
  check_eq(big_cp_503.unwrap_err().kind, ErrorKind::unavailable);
  check_eq(big_cp_503.unwrap_err().op, Op::copy);
  check(big_cp_503.unwrap_err().retryable);
  check(not big_cp_503.unwrap_err().maybe_applied);
  check(not big_single_copy_attempted.load());
  big_head_503.store(false);
  // 1c. Multipart copy (> 5 GB) rejects missing source ETag before initiating
  // a multipart upload so parts can never mix across concurrent overwrites.
  big_head_omit_etag.store(true);
  big_mpu_initiated.store(false);
  auto big_cp_no_etag = store->copy("big-6gb", "big-copied");
  require(big_cp_no_etag.is_err());
  check_eq(big_cp_no_etag.unwrap_err().kind, ErrorKind::unsupported);
  check_eq(big_cp_no_etag.unwrap_err().op, Op::copy);
  check(not big_cp_no_etag.unwrap_err().maybe_applied);
  check(not big_mpu_initiated.load());
  big_head_omit_etag.store(false);
  // 1d. Objects > 5 GB transparently use multipart UploadPartCopy pinned to
  // source ETag, and abort the multipart upload if a part fails mid-copy!
  copy_part_fail_on.store(0);
  copy_part_count.store(0);
  copy_part_aborted.store(false);
  copy_part_completed.store(false);
  copy_part_saw_if_match.store(false);
  auto big_cp = store->copy("big-6gb", "big-copied");
  require(big_cp.is_ok());
  check_eq(big_cp.unwrap().size, uint64_t{5'500'000'000});
  check(copy_part_completed.load());
  check(not copy_part_aborted.load());
  check(copy_part_saw_if_match.load());
  check_eq(copy_part_count.load(), 11);
  {
    auto lock = std::scoped_lock{capture_mu};
    check_eq(copy_part_first_range, "bytes=0-536870911");
    check_eq(copy_part_last_range, "bytes=5368709120-5499999999");
  }
  copy_part_fail_on.store(2);
  copy_part_count.store(0);
  copy_part_aborted.store(false);
  copy_part_completed.store(false);
  auto big_cp_fail = store->copy("big-6gb", "big-copied");
  require(big_cp_fail.is_err());
  check_eq(big_cp_fail.unwrap_err().kind, ErrorKind::precondition_failed);
  check(copy_part_aborted.load());
  check(not copy_part_completed.load());
  // 1e. Metadata-only replacement on a >5 GB source (same ETag, changed
  // Content-Type) MUST be detected before CompleteMultipartUpload and abort!
  copy_part_fail_on.store(0);
  copy_part_count.store(0);
  copy_part_aborted.store(false);
  copy_part_completed.store(false);
  big_head_mutate_metadata.store(true);
  auto big_cp_meta_changed = store->copy("big-6gb", "big-copied");
  big_head_mutate_metadata.store(false);
  require(big_cp_meta_changed.is_err());
  check_eq(big_cp_meta_changed.unwrap_err().kind,
           ErrorKind::precondition_failed);
  check_eq(big_cp_meta_changed.unwrap_err().op, Op::copy);
  check(not big_cp_meta_changed.unwrap_err().maybe_applied);
  check_eq(copy_part_count.load(), 11);
  check(copy_part_aborted.load());
  check(not copy_part_completed.load());
  // 2. get(max_bytes) sends bounded HTTP Range on the wire & parses total size!
  auto lim = store->get("obj", GetOptions{.max_bytes = 4});
  require(lim.is_err());
  check_eq(lim.unwrap_err().kind, ErrorKind::limit_exceeded);
  {
    auto lock = std::scoped_lock{capture_mu};
    check_eq(captured_max_range, "bytes=0-4");
  }
  auto ranged = store->get(
    "obj", GetOptions{.range = ByteRange{.offset = 2, .length = 4}});
  require(ranged.is_ok());
  check_eq(ranged.unwrap().bytes, "2345");
  check_eq(ranged.unwrap().info.size, uint64_t{10});
  auto shortened
    = store->get("short-range", GetOptions{.range = ByteRange{.offset = 2}});
  require(shortened.is_err());
  check_eq(shortened.unwrap_err().kind, ErrorKind::corrupt);
  // 3. True streaming open_read uses ranged GET pinned with If-Match!
  auto reader = store->open_read("obj", ReadOptions{.offset = 3});
  require(reader.is_ok());
  check_eq(reader.unwrap()->info().size, uint64_t{10});
  auto streamed = reader.unwrap()->read_all();
  require(streamed.is_ok());
  check_eq(streamed.unwrap(), "3456789");
  {
    auto lock = std::scoped_lock{capture_mu};
    check_eq(captured_open_read_range, "bytes=3-9");
    check_eq(captured_open_read_if_match, "\"v1\"");
  }
  // 4. 409 ConditionalRequestConflict -> unavailable (NOT already_exists),
  //    ambiguous 404 -> backend (NOT not_found).
  auto race = store->put("race-409", std::string_view{"x"},
                         PutOptions{.condition = IfAbsent{}});
  require(race.is_err());
  check_eq(race.unwrap_err().kind, ErrorKind::unavailable);
  check(race.unwrap_err().retryable);
  auto amb = store->get("ambiguous-404");
  require(amb.is_err());
  check_eq(amb.unwrap_err().kind, ErrorKind::backend);
  // 5. 403 disambiguation & formatted error redaction.
  list_contains_key.store(false);
  auto g403_absent = store->get("forbidden-key");
  require(g403_absent.is_err());
  check_eq(g403_absent.unwrap_err().kind, ErrorKind::not_found);
  list_contains_key.store(true);
  auto g403_real = store->get("forbidden-key");
  require(g403_real.is_err());
  auto const& err403 = g403_real.unwrap_err();
  check_eq(err403.kind, ErrorKind::forbidden);
  for (auto const& field : {err403.code, err403.request_id, err403.detail,
                            err403.location, err403.format()}) {
    check(not field.contains("AKIAIOSFODNN7EXAMPLE"));
    check(not field.contains("JSONSEC"));
  }
  // Bounded response sink stops server ignoring Range at max_bytes, while
  // still letting AWS SDK parse XML error bodies larger than max_bytes!
  auto ignored = store->get("ignore-range", GetOptions{.max_bytes = 4});
  require(ignored.is_err());
  check_eq(ignored.unwrap_err().kind, ErrorKind::limit_exceeded);
  // Explicit offset-0 finite range MUST reject ignored-Range 200 OK without
  // Content-Range (never silently return the full object!).
  auto ignored_zero_range = store->get(
    "ignore-range", GetOptions{.range = ByteRange{.offset = 0, .length = 4}});
  require(ignored_zero_range.is_err());
  check_eq(ignored_zero_range.unwrap_err().kind, ErrorKind::corrupt);
  // Finite range without max_bytes MUST bound the response stream and abort
  // early rather than buffering the full body (would time out at 128 * 10ms).
  auto ignored_drip
    = store->get("ignore-range-drip",
                 GetOptions{.range = ByteRange{.offset = 0, .length = 4}},
                 CallOptions{.deadline = deadline_after(400ms)});
  require(ignored_drip.is_err());
  check_eq(ignored_drip.unwrap_err().kind, ErrorKind::corrupt);
  // Finite range paired with a tighter max_bytes still reports limit_exceeded.
  auto range_and_max = store->get(
    "ignore-range",
    GetOptions{.range = ByteRange{.offset = 0, .length = 10}, .max_bytes = 4});
  require(range_and_max.is_err());
  check_eq(range_and_max.unwrap_err().kind, ErrorKind::limit_exceeded);
  // Finite range without max_bytes still surfaces 404 XML error bodies > range
  // length as not_found rather than corrupt.
  auto missing_ranged
    = store->get("missing-bounded",
                 GetOptions{.range = ByteRange{.offset = 0, .length = 4}});
  require(missing_ranged.is_err());
  check_eq(missing_ranged.unwrap_err().kind, ErrorKind::not_found);
  // Valid offset-0 finite range (206 with Content-Range: bytes 0-3/10) succeeds.
  auto zero_range = store->get(
    "obj", GetOptions{.range = ByteRange{.offset = 0, .length = 4}});
  require(zero_range.is_ok());
  check_eq(zero_range.unwrap().bytes, "0123");
  check_eq(zero_range.unwrap().info.size, uint64_t{10});
  auto missing_bounded
    = store->get("missing-bounded", GetOptions{.max_bytes = 4});
  require(missing_bounded.is_err());
  check_eq(missing_bounded.unwrap_err().kind, ErrorKind::not_found);
  // 416 empty-object fallback rechecks if_none_match and if_match!
  auto empty_nm = store->get("empty-zero",
                             GetOptions{.if_none_match = Tag{"\"empty-etag\""},
                                        .max_bytes = 10});
  require(empty_nm.is_err());
  check_eq(empty_nm.unwrap_err().kind, ErrorKind::not_modified);
  auto empty_bad_match
    = store->get("empty-zero", GetOptions{.if_match = Tag{"\"wrong-etag\""},
                                          .max_bytes = 10});
  require(empty_bad_match.is_err());
  check_eq(empty_bad_match.unwrap_err().kind, ErrorKind::precondition_failed);
  // 6. List omits zero-byte directory marker p/empty/.
  auto listed
    = store->list(ListOptions{.prefix = "p/", .delimiter = std::string{"/"}});
  require(listed.is_ok());
  require_eq(listed.unwrap().objects.size(), size_t{1});
  check_eq(listed.unwrap().objects.front().key, "p/a");
  // 7. Multipart part_size clamped to 5 MiB; failed abort stays retryable on
  // drop!
  abort_fail_once.store(true);
  {
    auto w = store->open_write("mp.bin", WriteOptions{.part_size = 64});
    require(w.is_ok());
    // 6 MiB exceeds clamped 5 MiB part size and initiates multipart upload.
    auto payload = std::string(6_Mi, 'a');
    require(w.unwrap()->write(std::string_view{payload}).is_ok());
    // First explicit abort fails with 503; destructor MUST retry abort cleanly!
    auto ab = w.unwrap()->abort();
    require(ab.is_err());
    check(not saw_abort_multipart.load());
  }
  check(saw_abort_multipart.load());
  check(not saw_complete_multipart.load());
  // 7b. DeleteObjects partial batch InternalError classifies as retryable
  // unavailable (never masked by fabricated HTTP 400).
  {
    auto keys = std::vector<std::string>{"k1", "k2"};
    auto rm_batch = store->remove_many(keys);
    require(rm_batch.is_err());
    check_eq(rm_batch.unwrap_err().kind, ErrorKind::unavailable);
    check(rm_batch.unwrap_err().retryable);
    check(rm_batch.unwrap_err().maybe_applied);
  }
  // 8. In-flight cancellation via SetContinueRequestHandler.
  {
    auto src = folly::CancellationSource{};
    auto canceller = std::thread{[&] {
      std::this_thread::sleep_for(50ms);
      src.requestCancellation();
    }};
    auto started = std::chrono::steady_clock::now();
    auto res
      = store->get("slow", {}, CallOptions{.cancel_token = src.getToken()});
    canceller.join();
    auto elapsed = std::chrono::steady_clock::now() - started;
    require(res.is_err());
    check_eq(res.unwrap_err().kind, ErrorKind::cancelled);
    check(elapsed < 1000ms);
  }
}

#endif // TENZIR_ENABLE_STORAGE_S3

#if TENZIR_ENABLE_STORAGE_GCS

TEST("GCS classification and config validation") {
  check_eq(detail::classify_gcs_status(9, Op::put, IfAbsent{}),
           ErrorKind::already_exists);
  check_eq(detail::classify_gcs_status(9, Op::put, IfMatch{.tag = Tag{"1"}}),
           ErrorKind::precondition_failed);
  check_eq(detail::classify_gcs_status(5, Op::get), ErrorKind::not_found);
  check_eq(detail::classify_gcs_status(5, Op::list),
           ErrorKind::bucket_not_found);
  // verify_peer = false MUST be rejected, never silently ignored.
  auto bad_tls = GcsClient::make(GcsConfig{
    .credentials = GcsAnonymousCredentials{},
    .tls = TlsConfig{.verify_peer = false},
  });
  require(bad_tls.is_err());
  check_eq(bad_tls.unwrap_err().kind, ErrorKind::unsupported);
  auto bad_sa = GcsClient::make(
    GcsConfig{.credentials = GcsServiceAccountJson{.json = ""}});
  require(bad_sa.is_err());
  check_eq(bad_sa.unwrap_err().kind, ErrorKind::invalid_argument);
  auto bad_tp = GcsClient::make(
    GcsConfig{.credentials = GcsTokenProvider{.fetch_token = {}}});
  require(bad_tp.is_err());
  check_eq(bad_tp.unwrap_err().kind, ErrorKind::invalid_argument);
}

TEST("GcsTokenProvider refreshes bearer tokens and surfaces provider errors") {
  auto seen_auth = std::vector<std::string>{};
  auto mu = std::mutex{};
  auto server = LoopbackHttpServer{[&](HttpRequest const& req) -> HttpResponse {
    {
      auto lock = std::scoped_lock{mu};
      auto it = req.headers.find("authorization");
      seen_auth.push_back(it != req.headers.end() ? it->second : "");
    }
    return HttpResponse{
      .status = 200,
      .headers = {{"Content-Type", "application/json"}},
      .body = R"({"bucket":"bkt","name":"obj","size":"5","generation":"1"})",
    };
  }};
  auto call_count = std::atomic<int>{0};
  auto client_res = GcsClient::make(GcsConfig{
    .endpoint = server.base_url(),
    .credentials = GcsTokenProvider{
      .fetch_token = [&]() -> Result<GcsAccessToken, std::string> {
        auto const n = call_count.fetch_add(1) + 1;
        if (n == 3) {
          return Err{std::string{"token refresh failed"}};
        }
        return GcsAccessToken{.token = fmt::format("tok-{}", n)};
      },
    },
  });
  require(client_res.is_ok());
  auto bucket = client_res.unwrap()->bucket("bkt");
  auto h1 = bucket->head("obj");
  require(h1.is_ok());
  check_eq(h1.unwrap().size, uint64_t{5});
  auto h2 = bucket->head("obj");
  require(h2.is_ok());
  auto h3 = bucket->head("obj");
  require(h3.is_err());
  check_eq(h3.unwrap_err().kind, ErrorKind::unauthenticated);
  auto lock = std::scoped_lock{mu};
  require_eq(seen_auth.size(), size_t{2});
  check_eq(seen_auth[0], "Bearer tok-1");
  check_eq(seen_auth[1], "Bearer tok-2");
}

TEST("GcsClient wire behavior: Accept-Encoding gzip, list markers, copy, "
     "abort retry") {
  auto bucket_exists = std::atomic<bool>{true};
  auto saw_delete_resumable = std::atomic<bool>{false};
  auto saw_finalize_resumable = std::atomic<bool>{false};
  auto abort_fail_once = std::atomic<bool>{false};
  auto commit_fail_resumable = std::atomic<bool>{false};
  auto copy_cancel_src = Option<folly::CancellationSource>{};
  auto bucket_probe_cancel_src = Option<folly::CancellationSource>{};
  auto bucket_probe_delay_ms = std::atomic<int>{0};
  auto slow_meta_cancel_src = Option<folly::CancellationSource>{};
  auto open_read_meta_cancel_src = Option<folly::CancellationSource>{};
  auto open_read_meta_delay_ms = std::atomic<int>{0};
  auto open_read_media_requests = std::atomic<int>{0};
  auto saw_accept_gzip_get = std::atomic<bool>{false};
  auto saw_accept_gzip_open_read = std::atomic<bool>{false};
  auto flaky_gcs_attempt = std::atomic<int>{0};
  auto flaky_gcs_saw_range = std::atomic<bool>{false};
  auto flaky_gcs_saw_gen = std::atomic<bool>{false};
  auto resumable_retry_mode = std::atomic<bool>{false};
  auto resumable_chunk_fail_once = std::atomic<bool>{false};
  auto resumable_final_fail_once = std::atomic<bool>{false};
  auto resumable_chunk_puts = std::atomic<int>{0};
  auto resumable_final_puts = std::atomic<int>{0};
  auto resumable_open_cancel_src = Option<folly::CancellationSource>{};
  auto resumable_open_delay_ms = std::atomic<int>{0};
  auto resumable_restore_cancel_src = Option<folly::CancellationSource>{};
  auto resumable_restore_delay_ms = std::atomic<int>{0};
  auto resumable_chunk_cancel_src = Option<folly::CancellationSource>{};
  auto resumable_chunk_delay_ms = std::atomic<int>{0};
  auto resumable_mu = std::mutex{};
  auto resumable_uploaded = std::string{};
  auto server_url = std::string{};
  auto server = LoopbackHttpServer{[&](HttpRequest const& req) -> HttpResponse {
    if (req.method == "POST"
        and req.target.starts_with("/upload/storage/v1/b/bkt/o")
        and req.target.contains("uploadType=resumable")) {
      if (resumable_open_cancel_src) {
        resumable_open_cancel_src->requestCancellation();
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Location", server_url + "/upload-session/sess-42"}},
        .delay = std::chrono::milliseconds{resumable_open_delay_ms.load()},
      };
    }
    if (req.method == "PUT"
        and req.target.starts_with("/upload-session/sess-42")) {
      auto cr = std::string{};
      if (auto it = req.headers.find("content-range");
          it != req.headers.end()) {
        cr = it->second;
      }
      if (resumable_retry_mode.load()) {
        // Status query from RestoreResumableUploadSession: Content-Range: bytes
        // */*
        if (cr == "bytes */*") {
          if (resumable_restore_cancel_src) {
            resumable_restore_cancel_src->requestCancellation();
          }
          auto lock = std::scoped_lock{resumable_mu};
          auto hdrs = std::vector<std::pair<std::string, std::string>>{};
          if (not resumable_uploaded.empty()) {
            hdrs.emplace_back("Range",
                              fmt::format("bytes=0-{}",
                                          resumable_uploaded.size() - 1));
          }
          return HttpResponse{
            .status = 308,
            .reason = "Resume Incomplete",
            .headers = std::move(hdrs),
            .delay
            = std::chrono::milliseconds{resumable_restore_delay_ms.load()},
          };
        }
        auto const is_final = not cr.ends_with("/*");
        if (not is_final) {
          resumable_chunk_puts.fetch_add(1);
          if (resumable_chunk_fail_once.exchange(false)) {
            return HttpResponse{
              .status = 503,
              .reason = "Service Unavailable",
              .headers = {{"Content-Type", "application/json"}},
              .body = R"({"error":{"code":503,"message":"chunk retry"}})",
            };
          }
          if (resumable_chunk_cancel_src) {
            resumable_chunk_cancel_src->requestCancellation();
          }
          auto lock = std::scoped_lock{resumable_mu};
          resumable_uploaded.append(req.body);
          return HttpResponse{
            .status = 308,
            .reason = "Resume Incomplete",
            .headers = {{"Range", fmt::format("bytes=0-{}",
                                              resumable_uploaded.size() - 1)}},
            .delay = std::chrono::milliseconds{resumable_chunk_delay_ms.load()},
          };
        }
        resumable_final_puts.fetch_add(1);
        if (resumable_final_fail_once.exchange(false)) {
          return HttpResponse{
            .status = 503,
            .reason = "Service Unavailable",
            .headers = {{"Content-Type", "application/json"}},
            .body = R"({"error":{"code":503,"message":"final retry"}})",
          };
        }
        auto total_sz = size_t{0};
        {
          auto lock = std::scoped_lock{resumable_mu};
          resumable_uploaded.append(req.body);
          total_sz = resumable_uploaded.size();
        }
        return HttpResponse{
          .status = 200,
          .headers = {{"Content-Type", "application/json"}},
          .body = fmt::format(
            R"({{"name":"resumable.bin","bucket":"bkt","generation":"77","size":"{}"}})",
            total_sz),
        };
      }
      if (not cr.empty() and not cr.ends_with("/*")) {
        if (commit_fail_resumable.load()) {
          return HttpResponse{
            .status = 500,
            .reason = "Internal Server Error",
            .headers = {{"Content-Type", "application/json"}},
            .body
            = R"({"error":{"code":500,"message":"commit failed secret=GCSCANARY"}})",
          };
        }
        saw_finalize_resumable.store(true);
      }
      return HttpResponse{.status = 308, .reason = "Resume Incomplete"};
    }
    if (req.method == "DELETE"
        and req.target.starts_with("/upload-session/sess-42")) {
      if (abort_fail_once.exchange(false)) {
        return HttpResponse{.status = 503, .reason = "Service Unavailable"};
      }
      saw_delete_resumable.store(true);
      return HttpResponse{.status = 204, .reason = "No Content"};
    }
    if (req.method == "GET" and req.target.starts_with("/storage/v1/b/bkt")
        and not req.target.starts_with("/storage/v1/b/bkt/o")) {
      if (bucket_probe_cancel_src) {
        bucket_probe_cancel_src->requestCancellation();
      }
      auto delay = std::chrono::milliseconds{bucket_probe_delay_ms.load()};
      if (bucket_exists.load()) {
        return HttpResponse{
          .status = 200,
          .headers = {{"Content-Type", "application/json"}},
          .body = R"({"name":"bkt"})",
          .delay = delay,
        };
      }
      return HttpResponse{
        .status = 404,
        .reason = "Not Found",
        .headers = {{"Content-Type", "application/json"}},
        .body = R"({"error":{"code":404,"message":"Not Found"}})",
        .delay = delay,
      };
    }
    // Single-page ListObjects including a zero-byte directory marker.
    if (req.method == "GET"
        and req.target.starts_with("/storage/v1/b/bkt/o?")) {
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/json"}},
        .body
        = R"({"items":[{"name":"p/empty/","bucket":"bkt","generation":"1","size":"0"},{"name":"p/a","bucket":"bkt","generation":"2","size":"3"}],"prefixes":["p/sub/"],"nextPageToken":"gcs-tok-2"})",
      };
    }
    // RewriteObject for copy.
    if (req.method == "POST"
        and req.target.contains("/rewriteTo/b/bkt/o/moved")) {
      if (copy_cancel_src) {
        copy_cancel_src->requestCancellation();
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/json"}},
        .body
        = R"({"done":true,"resource":{"name":"moved","bucket":"bkt","generation":"99","size":"9"}})",
      };
    }
    // Slow metadata endpoint to verify direct synchronous GCS calls never
    // return success after deadline expiry or cancellation.
    if (req.method == "GET"
        and req.target.starts_with("/storage/v1/b/bkt/o/slow-meta")) {
      if (slow_meta_cancel_src) {
        slow_meta_cancel_src->requestCancellation();
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/json"}},
        .body
        = R"({"name":"slow-meta","bucket":"bkt","generation":"1","size":"3"})",
        .delay = 40ms,
      };
    }
    // Metadata/media endpoint for verifying open_read rechecks controls
    // immediately after GetObjectMetadata before offset checks or ReadObject.
    if (req.method == "GET"
        and req.target.starts_with("/storage/v1/b/bkt/o/open-read-meta")) {
      if (req.target.contains("alt=media")) {
        open_read_media_requests.fetch_add(1);
        return HttpResponse{
          .status = 200,
          .headers = {{"Content-Type", "application/octet-stream"}},
          .body = "hello-gcs",
        };
      }
      if (open_read_meta_cancel_src) {
        open_read_meta_cancel_src->requestCancellation();
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/json"}},
        .body
        = R"({"name":"open-read-meta","bucket":"bkt","generation":"7","size":"9"})",
        .delay = std::chrono::milliseconds{open_read_meta_delay_ms.load()},
      };
    }
    // Metadata & media download verifying Accept-Encoding: gzip.
    if (req.method == "GET"
        and req.target.starts_with("/storage/v1/b/bkt/o/doc")) {
      if (req.target.contains("alt=media")) {
        auto has_gzip = req.headers.contains("accept-encoding")
                        and to_lower_copy(req.headers.at("accept-encoding"))
                              .contains("gzip");
        if (req.headers.contains("range")) {
          saw_accept_gzip_open_read.store(has_gzip);
          return HttpResponse{
            .status = 206,
            .reason = "Partial Content",
            .headers = {{"Content-Type", "application/octet-stream"},
                        {"Content-Range", "bytes 2-8/9"}},
            .body = "llo-gcs",
          };
        }
        saw_accept_gzip_get.store(has_gzip);
        return HttpResponse{
          .status = 200,
          .headers = {{"Content-Type", "application/octet-stream"}},
          .body = "hello-gcs",
        };
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/json"}},
        .body = R"({"name":"doc","bucket":"bkt","generation":"42","size":"9"})",
      };
    }
    // Flaky stream: sends 256 KiB (larger than GCS SDK's initial read buffer so
    // open_read() succeeds) with Content-Length = 256 KiB + 4, then closes the
    // socket mid-stream! Attempt 1 returns 503, and attempt 2 parses the exact
    // Range: bytes=<offset>- header and delivers the remaining suffix while
    // verifying generation=42 is pinned across retries.
    if (req.method == "GET"
        and req.target.starts_with("/storage/v1/b/bkt/o/flaky-stream")) {
      static auto const full_body = std::string(256_Ki, 'A') + "TAIL";
      constexpr auto head_len = size_t{256_Ki};
      auto const total_len = full_body.size();
      if (req.target.contains("alt=media")) {
        auto n = flaky_gcs_attempt.fetch_add(1);
        if (n == 0) {
          return HttpResponse{
            .status = 200,
            .headers = {{"Content-Type", "application/octet-stream"},
                        {"Content-Length", std::to_string(total_len)}},
            .body = full_body.substr(0, head_len),
          };
        }
        if (req.target.contains("generation=42")) {
          flaky_gcs_saw_gen.store(true);
        }
        auto start = size_t{0};
        if (auto it = req.headers.find("range");
            it != req.headers.end() and it->second.starts_with("bytes=")) {
          auto dash = it->second.find('-');
          if (dash != std::string::npos and dash > 6) {
            start = static_cast<size_t>(
              std::stoull(it->second.substr(6, dash - 6)));
            if (start > 0 and start <= head_len) {
              flaky_gcs_saw_range.store(true);
            }
          }
        }
        if (n == 1) {
          return HttpResponse{
            .status = 503,
            .reason = "Service Unavailable",
            .headers = {{"Content-Type", "application/json"}},
            .body = R"({"error":{"code":503,"message":"try again"}})",
          };
        }
        return HttpResponse{
          .status = 206,
          .reason = "Partial Content",
          .headers = {{"Content-Type", "application/octet-stream"},
                      {"Content-Range", fmt::format("bytes {}-{}/{}", start,
                                                    total_len - 1, total_len)}},
          .body = full_body.substr(start),
        };
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/json"}},
        .body = fmt::format(
          R"({{"name":"flaky-stream","bucket":"bkt","generation":"42","size":"{}"}})",
          total_len),
      };
    }
    return HttpResponse{.status = 404, .reason = "Not Found"};
  }};
  server_url = server.base_url();
  auto client_res = GcsClient::make(GcsConfig{
    .endpoint = server.base_url(),
    .credentials = GcsAnonymousCredentials{},
    .default_stall_timeout = 5s,
  });
  require(client_res.is_ok());
  auto store = client_res.unwrap()->bucket("bkt");
  // Both get() and open_read() send Accept-Encoding: gzip.
  auto got = store->get("doc");
  require(got.is_ok());
  check_eq(got.unwrap().bytes, "hello-gcs");
  check(saw_accept_gzip_get.load());
  auto rdr = store->open_read("doc", ReadOptions{.offset = 2});
  require(rdr.is_ok());
  auto rest = rdr.unwrap()->read_all();
  require(rest.is_ok());
  check_eq(rest.unwrap(), "llo-gcs");
  check(saw_accept_gzip_open_read.load());
  // The fixture replies with bytes 2-8 even when we ask for bytes 1-7.
  auto wrong_slice = store->get(
    "doc", GetOptions{.range = ByteRange{.offset = 1, .length = 7}});
  require(wrong_slice.is_err());
  check_eq(wrong_slice.unwrap_err().kind, ErrorKind::corrupt);
  // Generation zero is reserved for create-only writes.
  auto zero
    = store->put("doc", "x", PutOptions{.condition = IfMatch{.tag = Tag{"0"}}});
  require(zero.is_err());
  check_eq(zero.unwrap_err().kind, ErrorKind::invalid_argument);
  // open_read at exact EOF offset (offset == size) returns empty reader.
  auto rdr_eof = store->open_read("doc", ReadOptions{.offset = 9});
  require(rdr_eof.is_ok());
  check_eq(rdr_eof.unwrap()->info().size, uint64_t{9});
  auto eof_bytes = rdr_eof.unwrap()->read_all();
  require(eof_bytes.is_ok());
  check(eof_bytes.unwrap().empty());
  // List omits zero-byte directory marker p/empty/.
  auto listed
    = store->list(ListOptions{.prefix = "p/", .delimiter = std::string{"/"}});
  require(listed.is_ok());
  require_eq(listed.unwrap().objects.size(), size_t{1});
  check_eq(listed.unwrap().objects.front().key, "p/a");
  // Copy uses RewriteObject and rechecks cancellation after rewrite completes.
  auto copied = store->copy("doc", "moved");
  require(copied.is_ok());
  check_eq(copied.unwrap().key, "moved");
  copy_cancel_src.emplace();
  auto copy_cancelled = store->copy(
    "doc", "moved", CallOptions{.cancel_token = copy_cancel_src->getToken()});
  copy_cancel_src.reset();
  require(copy_cancelled.is_err());
  check_eq(copy_cancelled.unwrap_err().kind, ErrorKind::cancelled);
  check(copy_cancelled.unwrap_err().maybe_applied);
  // Resumable abort preserves session_id_ on failure so destructor cleans up.
  abort_fail_once.store(true);
  {
    auto w = store->open_write("resumable.bin", WriteOptions{.part_size = 4});
    require(w.is_ok());
    require(w.unwrap()->write(std::string_view{"1234567890"}).is_ok());
    auto ab = w.unwrap()->abort();
    require(ab.is_err());
    check(not saw_delete_resumable.load());
  }
  check(saw_delete_resumable.load());
  check(not saw_finalize_resumable.load());
  // Failed commit (Close()) MUST keep session_id_ so destructor deletes it,
  // AND secret canaries in GCS server errors appear in zero Error fields!
  saw_delete_resumable.store(false);
  commit_fail_resumable.store(true);
  {
    auto w = store->open_write("resumable.bin", WriteOptions{.part_size = 4});
    require(w.is_ok());
    require(w.unwrap()->write(std::string_view{"1234567890"}).is_ok());
    auto cm = w.unwrap()->commit();
    require(cm.is_err());
    auto const& cerr = cm.unwrap_err();
    for (auto const& field : {cerr.code, cerr.request_id, cerr.detail,
                              cerr.location, cerr.format()}) {
      check(not field.contains("GCSCANARY"));
    }
  }
  check(saw_delete_resumable.load());
  // Mid-stream GCS failure fails immediately with retries disabled, and
  // resumes seamlessly at exact byte offset pinned to generation when
  // ReadOptions::retry is configured!
  flaky_gcs_attempt.store(0);
  {
    auto rdr_no_retry = store->open_read("flaky-stream");
    require(rdr_no_retry.is_ok());
    auto res = rdr_no_retry.unwrap()->read_all();
    require(res.is_err());
  }
  flaky_gcs_attempt.store(0);
  flaky_gcs_saw_range.store(false);
  flaky_gcs_saw_gen.store(false);
  {
    auto retry_policy = RetryPolicy{
      .max_retries = 3,
      .initial_delay = 1ms,
      .max_delay = 5ms,
      .multiplier = 2.0,
      .jitter = 0.0,
    };
    auto rdr_retry
      = store->open_read("flaky-stream", ReadOptions{.retry = retry_policy});
    require(rdr_retry.is_ok());
    auto res = rdr_retry.unwrap()->read_all();
    require(res.is_ok());
    check_eq(res.unwrap(), std::string(256_Ki, 'A') + "TAIL");
    check(flaky_gcs_saw_range.load());
    check(flaky_gcs_saw_gen.load());
    check_eq(flaky_gcs_attempt.load(), 3);
  }
  // Resumable GCS writes & unconditional commits honor WriteOptions::retry
  // across transient chunk 503 and finalization 503 via session restore,
  // while conditional resumable commits (IfAbsent) NEVER retry Close()!
  {
    auto retry_policy = RetryPolicy{
      .max_retries = 3,
      .initial_delay = 1ms,
      .max_delay = 5ms,
      .multiplier = 2.0,
      .jitter = 0.0,
    };
    resumable_retry_mode.store(true);
    resumable_chunk_fail_once.store(true);
    resumable_final_fail_once.store(true);
    resumable_final_puts.store(0);
    {
      auto lock = std::scoped_lock{resumable_mu};
      resumable_uploaded.clear();
    }
    auto expected_payload = std::string(256_Ki, 'B') + std::string(44_Ki, 'C');
    auto w
      = store->open_write("resumable.bin", WriteOptions{.part_size = 256_Ki,
                                                        .retry = retry_policy});
    require(w.is_ok());
    require(w.unwrap()->write(std::string_view{expected_payload}).is_ok());
    auto committed = w.unwrap()->commit();
    require(committed.is_ok());
    check_eq(committed.unwrap().size,
             static_cast<uint64_t>(expected_payload.size()));
    check_eq(resumable_final_puts.load(), 2);
    {
      auto lock = std::scoped_lock{resumable_mu};
      check_eq(resumable_uploaded, expected_payload);
    }
    // Conditional resumable commit (IfAbsent) must NOT retry Close() on 503.
    resumable_chunk_fail_once.store(false);
    resumable_final_fail_once.store(true);
    resumable_final_puts.store(0);
    {
      auto lock = std::scoped_lock{resumable_mu};
      resumable_uploaded.clear();
    }
    auto w_cond
      = store->open_write("resumable.bin", WriteOptions{.condition = IfAbsent{},
                                                        .part_size = 4,
                                                        .retry = retry_policy});
    require(w_cond.is_ok());
    require(w_cond.unwrap()->write(std::string_view{"1234567890"}).is_ok());
    auto cond_res = w_cond.unwrap()->commit();
    require(cond_res.is_err());
    check_eq(resumable_final_puts.load(), 1);
    resumable_retry_mode.store(false);
  }
  // Direct synchronous GCS calls never return success after deadline expiry or
  // cancellation triggered while the SDK call was in flight.
  {
    auto expired_head
      = store->head("slow-meta", CallOptions{.deadline = deadline_after(10ms)});
    require(expired_head.is_err());
    check_eq(expired_head.unwrap_err().kind, ErrorKind::timeout);
    slow_meta_cancel_src.emplace();
    auto cancelled_head = store->head(
      "slow-meta",
      CallOptions{.cancel_token = slow_meta_cancel_src->getToken()});
    slow_meta_cancel_src.reset();
    require(cancelled_head.is_err());
    check_eq(cancelled_head.unwrap_err().kind, ErrorKind::cancelled);
    // Bucket-probe fallback after NotFound must recheck cancellation and
    // deadline after GetBucketMetadata before reporting success or absence.
    bucket_exists.store(true);
    bucket_probe_cancel_src.emplace();
    auto cancelled_rm = store->remove(
      "missing-probe",
      CallOptions{.cancel_token = bucket_probe_cancel_src->getToken()});
    require(cancelled_rm.is_err());
    check_eq(cancelled_rm.unwrap_err().kind, ErrorKind::cancelled);
    bucket_probe_cancel_src.emplace();
    auto cancelled_missing_head = store->head(
      "missing-probe",
      CallOptions{.cancel_token = bucket_probe_cancel_src->getToken()});
    require(cancelled_missing_head.is_err());
    check_eq(cancelled_missing_head.unwrap_err().kind, ErrorKind::cancelled);
    bucket_exists.store(false);
    bucket_probe_cancel_src.emplace();
    auto cancelled_missing_bucket = store->head(
      "missing-probe",
      CallOptions{.cancel_token = bucket_probe_cancel_src->getToken()});
    require(cancelled_missing_bucket.is_err());
    check_eq(cancelled_missing_bucket.unwrap_err().kind, ErrorKind::cancelled);
    bucket_probe_cancel_src.reset();
    bucket_exists.store(true);
    bucket_probe_delay_ms.store(40);
    auto timed_out_rm = store->remove(
      "missing-probe", CallOptions{.deadline = deadline_after(10ms)});
    bucket_probe_delay_ms.store(0);
    require(timed_out_rm.is_err());
    check_eq(timed_out_rm.unwrap_err().kind, ErrorKind::timeout);
    // open_read MUST recheck cancellation and deadlines immediately after
    // GetObjectMetadata before offset==size, offset>size, or ReadObject.
    open_read_media_requests.store(0);
    open_read_meta_cancel_src.emplace();
    auto cancelled_eof_open = store->open_read(
      "open-read-meta", ReadOptions{.offset = 9},
      CallOptions{.cancel_token = open_read_meta_cancel_src->getToken()});
    require(cancelled_eof_open.is_err());
    check_eq(cancelled_eof_open.unwrap_err().kind, ErrorKind::cancelled);
    open_read_meta_cancel_src.emplace();
    auto cancelled_oob_open = store->open_read(
      "open-read-meta", ReadOptions{.offset = 99},
      CallOptions{.cancel_token = open_read_meta_cancel_src->getToken()});
    require(cancelled_oob_open.is_err());
    check_eq(cancelled_oob_open.unwrap_err().kind, ErrorKind::cancelled);
    open_read_meta_cancel_src.emplace();
    auto cancelled_media_open = store->open_read(
      "open-read-meta", ReadOptions{.offset = 0},
      CallOptions{.cancel_token = open_read_meta_cancel_src->getToken()});
    open_read_meta_cancel_src.reset();
    require(cancelled_media_open.is_err());
    check_eq(cancelled_media_open.unwrap_err().kind, ErrorKind::cancelled);
    check_eq(open_read_media_requests.load(), 0);
    open_read_meta_delay_ms.store(40);
    auto timed_out_eof_open
      = store->open_read("open-read-meta", ReadOptions{.offset = 9},
                         CallOptions{.deadline = deadline_after(10ms)});
    open_read_meta_delay_ms.store(0);
    require(timed_out_eof_open.is_err());
    check_eq(timed_out_eof_open.unwrap_err().kind, ErrorKind::timeout);
  }
  // Resumable writes MUST recheck cancellation and deadlines after each SDK
  // call (open_resumable_stream, flush_quanta, restore_resumable_stream, and
  // commit's tail stream write) without continuing or leaking sessions.
  {
    auto reset_resumable = [&] {
      saw_delete_resumable.store(false);
      saw_finalize_resumable.store(false);
      resumable_chunk_fail_once.store(false);
      resumable_final_fail_once.store(false);
      resumable_chunk_puts.store(0);
      resumable_final_puts.store(0);
      resumable_open_cancel_src.reset();
      resumable_open_delay_ms.store(0);
      resumable_restore_cancel_src.reset();
      resumable_restore_delay_ms.store(0);
      resumable_chunk_cancel_src.reset();
      resumable_chunk_delay_ms.store(0);
      auto lock = std::scoped_lock{resumable_mu};
      resumable_uploaded.clear();
    };
    resumable_retry_mode.store(true);
    // 1. Cancellation during open_resumable_stream stops before flush_quanta
    //    and preserves session_id_ so drop deletes the resumable session.
    reset_resumable();
    {
      auto w
        = store->open_write("resumable.bin", WriteOptions{.part_size = 256_Ki});
      require(w.is_ok());
      resumable_open_cancel_src.emplace();
      auto payload = std::string(300_Ki, 'O');
      auto wr = w.unwrap()->write(
        std::string_view{payload},
        CallOptions{.cancel_token = resumable_open_cancel_src->getToken()});
      resumable_open_cancel_src.reset();
      require(wr.is_err());
      check_eq(wr.unwrap_err().kind, ErrorKind::cancelled);
      check(wr.unwrap_err().maybe_applied);
      check_eq(resumable_chunk_puts.load(), 0);
    }
    check(saw_delete_resumable.load());
    check_eq(resumable_final_puts.load(), 0);
    // 2. Deadline expiry during open_resumable_stream returns timeout and
    //    cleans up the session on drop.
    reset_resumable();
    {
      auto w = store->open_write("resumable.bin", WriteOptions{.part_size = 4});
      require(w.is_ok());
      resumable_open_delay_ms.store(40);
      auto wr
        = w.unwrap()->write(std::string_view{"1234567890"},
                            CallOptions{.deadline = deadline_after(10ms)});
      resumable_open_delay_ms.store(0);
      require(wr.is_err());
      check_eq(wr.unwrap_err().kind, ErrorKind::timeout);
      check(wr.unwrap_err().maybe_applied);
    }
    check(saw_delete_resumable.load());
    check_eq(resumable_final_puts.load(), 0);
    // 3. Cancellation and deadline expiry during flush_quanta fail the writer
    //    and clean up the session on drop.
    reset_resumable();
    {
      auto w = store->open_write("resumable.bin", WriteOptions{.part_size = 4});
      require(w.is_ok());
      require(w.unwrap()->write(std::string_view{"12345"}).is_ok());
      resumable_chunk_cancel_src.emplace();
      auto chunk = std::string(256_Ki, 'F');
      auto wr = w.unwrap()->write(
        std::string_view{chunk},
        CallOptions{.cancel_token = resumable_chunk_cancel_src->getToken()});
      resumable_chunk_cancel_src.reset();
      require(wr.is_err());
      check_eq(wr.unwrap_err().kind, ErrorKind::cancelled);
      check(wr.unwrap_err().maybe_applied);
      auto cm = w.unwrap()->commit();
      require(cm.is_err());
      check_eq(cm.unwrap_err().kind, ErrorKind::invalid_argument);
    }
    check(saw_delete_resumable.load());
    check_eq(resumable_final_puts.load(), 0);
    reset_resumable();
    {
      auto w = store->open_write("resumable.bin", WriteOptions{.part_size = 4});
      require(w.is_ok());
      require(w.unwrap()->write(std::string_view{"12345"}).is_ok());
      resumable_chunk_delay_ms.store(40);
      auto chunk = std::string(256_Ki, 'T');
      auto wr = w.unwrap()->write(
        std::string_view{chunk}, CallOptions{.deadline = deadline_after(10ms)});
      resumable_chunk_delay_ms.store(0);
      require(wr.is_err());
      check_eq(wr.unwrap_err().kind, ErrorKind::timeout);
      check(wr.unwrap_err().maybe_applied);
    }
    check(saw_delete_resumable.load());
    check_eq(resumable_final_puts.load(), 0);
    // 4. Cancellation during restore_resumable_stream stops before retrying
    //    the chunk write and cleans up the session on drop.
    reset_resumable();
    {
      auto retry_policy = RetryPolicy{
        .max_retries = 3,
        .initial_delay = 1ms,
        .max_delay = 5ms,
        .multiplier = 2.0,
        .jitter = 0.0,
      };
      auto w = store->open_write("resumable.bin",
                                 WriteOptions{.part_size = 256_Ki,
                                              .retry = retry_policy});
      require(w.is_ok());
      resumable_chunk_fail_once.store(true);
      resumable_restore_cancel_src.emplace();
      auto payload = std::string(256_Ki + 16, 'R');
      auto wr = w.unwrap()->write(
        std::string_view{payload},
        CallOptions{.cancel_token = resumable_restore_cancel_src->getToken()});
      resumable_restore_cancel_src.reset();
      require(wr.is_err());
      check_eq(wr.unwrap_err().kind, ErrorKind::cancelled);
      check(wr.unwrap_err().maybe_applied);
      // Only the initial failed chunk PUT ran; restore cancelled before retry.
      check_eq(resumable_chunk_puts.load(), 1);
    }
    check(saw_delete_resumable.load());
    check_eq(resumable_final_puts.load(), 0);
    // 5. Cancellation during commit's tail stream_->write() stops before
    //    Close() finalizes the object and cleans up the session on drop.
    reset_resumable();
    {
      auto w
        = store->open_write("resumable.bin", WriteOptions{.part_size = 512_Ki});
      require(w.is_ok());
      auto first = std::string(512_Ki + 1, 'A');
      require(w.unwrap()->write(std::string_view{first}).is_ok());
      auto second = std::string(256_Ki, 'B');
      require(w.unwrap()->write(std::string_view{second}).is_ok());
      resumable_chunk_cancel_src.emplace();
      auto cm = w.unwrap()->commit(
        CallOptions{.cancel_token = resumable_chunk_cancel_src->getToken()});
      resumable_chunk_cancel_src.reset();
      require(cm.is_err());
      check_eq(cm.unwrap_err().kind, ErrorKind::cancelled);
      check(cm.unwrap_err().maybe_applied);
      check_eq(resumable_final_puts.load(), 0);
    }
    check(saw_delete_resumable.load());
    check_eq(resumable_final_puts.load(), 0);
    reset_resumable();
    resumable_retry_mode.store(false);
  }
}

#endif // TENZIR_ENABLE_STORAGE_GCS

#if TENZIR_ENABLE_STORAGE_AZURE

TEST("Azure error classification") {
  // Affirmative BlobNotFound vs ambiguous 404, affirmative 412 ConditionNotMet
  // vs HTTP 412 LeaseIdMissing.
  check_eq(detail::classify_azure_error(404, "ContainerNotFound", Op::get),
           ErrorKind::bucket_not_found);
  check_eq(detail::classify_azure_error(404, "BlobNotFound", Op::get),
           ErrorKind::not_found);
  check_eq(detail::classify_azure_error(404, "", Op::get), ErrorKind::backend);
  check_eq(detail::classify_azure_error(409, "BlobAlreadyExists", Op::put,
                                        IfAbsent{}),
           ErrorKind::already_exists);
  check_eq(detail::classify_azure_error(412, "ConditionNotMet", Op::put,
                                        IfAbsent{}),
           ErrorKind::already_exists);
  check_eq(detail::classify_azure_error(412, "ConditionNotMet", Op::put,
                                        IfMatch{.tag = Tag{"e"}}),
           ErrorKind::precondition_failed);
  check_eq(detail::classify_azure_error(412, "LeaseIdMissing", Op::put,
                                        IfAbsent{}),
           ErrorKind::backend);
  check_eq(detail::classify_azure_error(409, "LeaseIdMissing", Op::put,
                                        IfAbsent{}),
           ErrorKind::backend);
}

TEST("AzureBlobClient wire behavior: open_read lifetime, HNS filter, copy, "
     "no_proxy") {
  auto copy_polls = std::atomic<int>{0};
  // 0 = normal matching cid-1 + pending->success, 1 = replaced cid, 2 = missing
  // copy status
  auto copy_poll_mode = std::atomic<int>{0};
  auto flaky_az_attempt = std::atomic<int>{0};
  auto flaky_az_412 = std::atomic<bool>{false};
  auto flaky_az_saw_range = std::atomic<bool>{false};
  auto flaky_az_saw_if_match = std::atomic<bool>{false};
  auto server = LoopbackHttpServer{[&](HttpRequest const& req) -> HttpResponse {
    // ListBlobs with HNS stub + zero-byte trailing-slash marker.
    if (req.method == "GET" and req.target.contains("comp=list")) {
      return HttpResponse{
        .status = 200,
        .headers = {{"Content-Type", "application/xml"},
                    {"x-ms-request-id", "req-list-1"},
                    {"x-ms-version", "2023-11-03"}},
        .body
        = "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
          "<EnumerationResults ServiceEndpoint=\"http://127.0.0.1/acct/\" "
          "ContainerName=\"cont\">"
          "<Blobs>"
          "<Blob><Name>dir</Name>"
          "<Properties><Creation-Time>Wed, 21 Oct 2026 07:28:00 "
          "GMT</Creation-Time>"
          "<Last-Modified>Wed, 21 Oct 2026 07:28:00 GMT</Last-Modified>"
          "<Etag>\"d\"</Etag><Content-Length>0</Content-Length>"
          "<BlobType>BlockBlob</BlobType><ServerEncrypted>true</"
          "ServerEncrypted></Properties>"
          "<Metadata><hdi_isfolder>true</hdi_isfolder></Metadata>"
          "</Blob>"
          "<Blob><Name>virtual/</Name>"
          "<Properties><Creation-Time>Wed, 21 Oct 2026 07:28:00 "
          "GMT</Creation-Time>"
          "<Last-Modified>Wed, 21 Oct 2026 07:28:00 GMT</Last-Modified>"
          "<Etag>\"v\"</Etag><Content-Length>0</Content-Length>"
          "<BlobType>BlockBlob</BlobType><ServerEncrypted>true</"
          "ServerEncrypted></Properties>"
          "</Blob>"
          "<Blob><Name>dir/real.json</Name>"
          "<Properties><Creation-Time>Wed, 21 Oct 2026 07:28:00 "
          "GMT</Creation-Time>"
          "<Last-Modified>Wed, 21 Oct 2026 07:28:00 GMT</Last-Modified>"
          "<Etag>\"r1\"</Etag><Content-Length>12</Content-Length>"
          "<BlobType>BlockBlob</BlobType><ServerEncrypted>true</"
          "ServerEncrypted></Properties>"
          "</Blob>"
          "</Blobs>"
          "<NextMarker></NextMarker>"
          "</EnumerationResults>",
      };
    }
    // HEAD properties for doc & moved (copy poll returns pending once then
    // success).
    if (req.method == "HEAD" and req.target == "/acct/cont/doc") {
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"az-1\""},
                    {"Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"Date", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"x-ms-creation-time", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"x-ms-blob-type", "BlockBlob"},
                    {"x-ms-server-encrypted", "true"},
                    {"Content-Length", "11"},
                    {"Content-Type", "text/plain"},
                    {"x-ms-request-id", "req-head-1"},
                    {"x-ms-version", "2023-11-03"}},
      };
    }
    if (req.method == "HEAD" and req.target == "/acct/cont/moved") {
      auto n = copy_polls.fetch_add(1);
      auto mode = copy_poll_mode.load();
      auto headers = std::vector<std::pair<std::string, std::string>>{
        {"ETag", "\"az-moved\""},
        {"Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT"},
        {"Date", "Wed, 21 Oct 2026 07:28:00 GMT"},
        {"x-ms-creation-time", "Wed, 21 Oct 2026 07:28:00 GMT"},
        {"x-ms-blob-type", "BlockBlob"},
        {"x-ms-server-encrypted", "true"},
        {"Content-Length", "11"},
        {"x-ms-request-id", "req-poll-1"},
        {"x-ms-version", "2023-11-03"},
      };
      if (mode == 0) {
        headers.emplace_back("x-ms-copy-id", "cid-1");
        headers.emplace_back("x-ms-copy-status",
                             n == 0 ? "pending" : "success");
      } else if (mode == 1) {
        headers.emplace_back("x-ms-copy-id", "replaced-cid-999");
        headers.emplace_back("x-ms-copy-status", "success");
      } else if (mode == 2) {
        // Missing x-ms-copy-status and x-ms-copy-id (dst overwritten by PutBlob).
      }
      return HttpResponse{.status = 200, .headers = std::move(headers)};
    }
    // StartCopyFromUri for copy.
    if (req.method == "PUT" and req.target == "/acct/cont/moved"
        and req.headers.contains("x-ms-copy-source")) {
      return HttpResponse{
        .status = 202,
        .reason = "Accepted",
        .headers = {{"ETag", "\"az-moved\""},
                    {"Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"x-ms-copy-id", "cid-1"},
                    {"x-ms-copy-status", "pending"},
                    {"x-ms-request-id", "req-copy-1"},
                    {"x-ms-version", "2023-11-03"}},
      };
    }
    // Download Blob for open_read & secret-safe error test.
    if (req.method == "GET" and req.target == "/acct/cont/doc") {
      auto range_it = req.headers.find("x-ms-range");
      if (range_it == req.headers.end()) {
        range_it = req.headers.find("range");
      }
      if (range_it != req.headers.end()
          and (range_it->second.starts_with("bytes=11-")
               or range_it->second.starts_with("bytes=12-"))) {
        return HttpResponse{
          .status = 416,
          .reason = "Requested Range Not Satisfiable",
          .headers = {{"x-ms-error-code", "InvalidRange"},
                      {"Content-Range", "bytes */11"},
                      {"Content-Type", "application/xml"}},
          .body = "<Error><Code>InvalidRange</Code><Message>bad range</"
                  "Message></Error>",
        };
      }
      return HttpResponse{
        .status = 200,
        .headers = {{"ETag", "\"az-1\""},
                    {"Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"Date", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"x-ms-creation-time", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"x-ms-blob-type", "BlockBlob"},
                    {"x-ms-server-encrypted", "true"},
                    {"x-ms-request-id", "req-get-1"},
                    {"x-ms-version", "2023-11-03"},
                    {"Content-Type", "text/plain"}},
        .body = "hello-azure",
      };
    }
    if (req.method == "GET" and req.target == "/acct/cont/secret-err") {
      return HttpResponse{
        .status = 403,
        .reason = "Server failed to authenticate the request",
        .headers = {{"x-ms-error-code", "AuthorizationFailure"},
                    {"x-ms-request-id", "req-403"},
                    {"Content-Type", "application/xml"}},
        .body
        = "<Error><Code>AuthorizationFailure</Code><Message>"
          "Failed for https://acct/c/b?sig=NEVERLEAKTHIS</Message></Error>",
      };
    }
    // Flaky Azure stream: truncates after 5 bytes on attempt 0, then
    // returns either 412 ConditionNotMet (concurrent overwrite) or 503 once
    // followed by 206 Partial Content with verified Range + If-Match.
    if (req.method == "GET" and req.target == "/acct/cont/flaky-stream") {
      auto n = flaky_az_attempt.fetch_add(1);
      if (n == 0) {
        return HttpResponse{
          .status = 200,
          .headers = {{"ETag", "\"az-flaky\""},
                      {"Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT"},
                      {"Date", "Wed, 21 Oct 2026 07:28:00 GMT"},
                      {"x-ms-creation-time", "Wed, 21 Oct 2026 07:28:00 GMT"},
                      {"x-ms-blob-type", "BlockBlob"},
                      {"x-ms-server-encrypted", "true"},
                      {"x-ms-request-id", "req-flaky-0"},
                      {"x-ms-version", "2023-11-03"},
                      {"Content-Length", "11"}},
          .body = "hello",
        };
      }
      if (auto it = req.headers.find("if-match");
          it != req.headers.end() and it->second == "\"az-flaky\"") {
        flaky_az_saw_if_match.store(true);
      }
      auto range_it = req.headers.find("x-ms-range");
      if (range_it == req.headers.end()) {
        range_it = req.headers.find("range");
      }
      if (range_it != req.headers.end()
          and range_it->second.starts_with("bytes=5-")) {
        flaky_az_saw_range.store(true);
      }
      if (flaky_az_412.load()) {
        return HttpResponse{
          .status = 412,
          .reason = "Precondition Failed",
          .headers = {{"x-ms-error-code", "ConditionNotMet"},
                      {"x-ms-request-id", "req-flaky-412"},
                      {"Content-Type", "application/xml"}},
          .body = "<Error><Code>ConditionNotMet</Code><Message>changed</"
                  "Message></Error>",
        };
      }
      if (n == 1) {
        return HttpResponse{
          .status = 503,
          .reason = "Service Unavailable",
          .headers = {{"x-ms-error-code", "ServerBusy"},
                      {"x-ms-request-id", "req-flaky-503"},
                      {"Content-Type", "application/xml"}},
          .body
          = "<Error><Code>ServerBusy</Code><Message>busy</Message></Error>",
        };
      }
      return HttpResponse{
        .status = 206,
        .reason = "Partial Content",
        .headers = {{"ETag", "\"az-flaky\""},
                    {"Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"Date", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"x-ms-creation-time", "Wed, 21 Oct 2026 07:28:00 GMT"},
                    {"x-ms-blob-type", "BlockBlob"},
                    {"x-ms-server-encrypted", "true"},
                    {"x-ms-request-id", "req-flaky-2"},
                    {"x-ms-version", "2023-11-03"},
                    {"Content-Range", "bytes 5-10/11"},
                    {"Content-Length", "6"}},
        .body = "-azure",
      };
    }
    return HttpResponse{
      .status = 404,
      .reason = "Not Found",
      .headers = {{"Content-Type", "text/plain"}},
      .body = "ambiguous gateway 404",
    };
  }};
  // Configure an unreachable proxy WITH no_proxy="127.0.0.1" to prove no_proxy
  // is honored by AzureBlobClient rather than silently ignored.
  auto client_res = AzureBlobClient::make(AzureConfig{
    .service_url = server.base_url() + "/acct",
    .credentials = AzureAnonymousCredentials{},
    .proxy = ProxyConfig{
      .scheme = "http",
      .host = "127.0.0.1",
      .port = 1,
      .no_proxy = std::string{"127.0.0.1"},
    },
    .use_process_proxy = false,
  });
  require(client_res.is_ok());
  auto store = client_res.unwrap()->bucket("cont");
  // open_read keeps heap-allocated BlockBlobClient alive past return (no UAF).
  auto reader = store->open_read("doc");
  require(reader.is_ok());
  auto bytes = reader.unwrap()->read_all();
  require(bytes.is_ok());
  check_eq(bytes.unwrap(), "hello-azure");
  // The endpoint ignores ranges within the blob and returns all 11 bytes.
  auto ignored = store->get(
    "doc", GetOptions{.range = ByteRange{.offset = 0, .length = 3}});
  require(ignored.is_err());
  check_eq(ignored.unwrap_err().kind, ErrorKind::corrupt);
  auto ignored_offset = store->open_read("doc", ReadOptions{.offset = 2});
  require(ignored_offset.is_err());
  check_eq(ignored_offset.unwrap_err().kind, ErrorKind::corrupt);
  // open_read at exact EOF offset (offset == size) handles Azure 416 and
  // returns an empty reader, while offset > size fails with invalid_argument.
  auto reader_eof = store->open_read("doc", ReadOptions{.offset = 11});
  require(reader_eof.is_ok());
  check_eq(reader_eof.unwrap()->info().size, uint64_t{11});
  auto eof_bytes = reader_eof.unwrap()->read_all();
  require(eof_bytes.is_ok());
  check(eof_bytes.unwrap().empty());
  auto reader_oob = store->open_read("doc", ReadOptions{.offset = 12});
  require(reader_oob.is_err());
  check_eq(reader_oob.unwrap_err().kind, ErrorKind::invalid_argument);
  // Ambiguous 404 without BlobNotFound -> backend (NOT not_found).
  auto amb = store->get("ambiguous");
  require(amb.is_err());
  check_eq(amb.unwrap_err().kind, ErrorKind::backend);
  // Raw Azure Message with embedded SAS never leaks in ANY Error field.
  auto sec = store->get("secret-err");
  require(sec.is_err());
  auto const& aerr = sec.unwrap_err();
  check_eq(aerr.kind, ErrorKind::forbidden);
  for (auto const& field : {aerr.code, aerr.request_id, aerr.detail,
                            aerr.location, aerr.format()}) {
    check(not field.contains("NEVERLEAKTHIS"));
  }
  // List filters HNS directory stubs and zero-byte trailing-slash markers.
  auto listed = store->list({});
  require(listed.is_ok());
  require_eq(listed.unwrap().objects.size(), size_t{1});
  check_eq(listed.unwrap().objects.front().key, "dir/real.json");
  // Copy polls with matching x-ms-copy-id and rejects replaced/missing status.
  copy_poll_mode.store(0);
  auto cp = store->copy("doc", "moved");
  require(cp.is_ok());
  check(copy_polls.load() >= 2);
  // Replaced copy ID MUST fail with precondition_failed and maybe_applied=true.
  copy_poll_mode.store(1);
  auto cp_replaced = store->copy("doc", "moved");
  require(cp_replaced.is_err());
  check_eq(cp_replaced.unwrap_err().kind, ErrorKind::precondition_failed);
  check(cp_replaced.unwrap_err().maybe_applied);
  // Missing copy status/ID MUST fail with maybe_applied=true.
  copy_poll_mode.store(2);
  auto cp_missing_status = store->copy("doc", "moved");
  require(cp_missing_status.is_err());
  check(cp_missing_status.unwrap_err().maybe_applied);
  // Mid-stream Azure truncation fails with retries disabled, resumes at exact
  // offset pinned to ETag with ReadOptions::retry, and aborts on 412 mismatch!
  flaky_az_attempt.store(0);
  flaky_az_412.store(false);
  {
    auto rdr_no_retry = store->open_read("flaky-stream");
    require(rdr_no_retry.is_ok());
    auto res = rdr_no_retry.unwrap()->read_all();
    require(res.is_err());
  }
  auto az_retry = RetryPolicy{
    .max_retries = 3,
    .initial_delay = 1ms,
    .max_delay = 5ms,
    .multiplier = 2.0,
    .jitter = 0.0,
  };
  flaky_az_attempt.store(0);
  flaky_az_saw_range.store(false);
  flaky_az_saw_if_match.store(false);
  {
    auto rdr_retry
      = store->open_read("flaky-stream", ReadOptions{.retry = az_retry});
    require(rdr_retry.is_ok());
    auto res = rdr_retry.unwrap()->read_all();
    require(res.is_ok());
    check_eq(res.unwrap(), "hello-azure");
    check(flaky_az_saw_range.load());
    check(flaky_az_saw_if_match.load());
  }
  flaky_az_attempt.store(0);
  flaky_az_412.store(true);
  {
    auto rdr_changed
      = store->open_read("flaky-stream", ReadOptions{.retry = az_retry});
    require(rdr_changed.is_ok());
    auto res = rdr_changed.unwrap()->read_all();
    require(res.is_err());
    check_eq(res.unwrap_err().kind, ErrorKind::precondition_failed);
    check_eq(flaky_az_attempt.load(), 2);
  }
}

#endif // TENZIR_ENABLE_STORAGE_AZURE

} // namespace
} // namespace tenzir::storage
