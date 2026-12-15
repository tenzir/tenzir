//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/error.hpp"
#include "tenzir/test/test.hpp"

#include <fmt/format.h>

#include <string>

namespace tenzir::storage {
namespace {

TEST("provider, op, and error kind conversions and traits") {
  check_eq(to_string(Provider::memory), "memory");
  check_eq(to_string(Provider::s3), "s3");
  check_eq(to_string(Provider::gcs), "gcs");
  check_eq(to_string(Provider::azure), "azure");
  check_eq(fmt::format("{}", Provider::s3), "s3");
  check_eq(to_string(Op::head), "head");
  check_eq(to_string(Op::put), "put");
  check_eq(to_string(Op::copy), "copy");
  check_eq(fmt::format("{}", Op::commit), "commit");
  check(not is_mutating(Op::head));
  check(not is_mutating(Op::get));
  check(not is_mutating(Op::list));
  check(is_mutating(Op::put));
  check(is_mutating(Op::commit));
  check(is_mutating(Op::remove));
  check(is_mutating(Op::remove_many));
  check(is_mutating(Op::copy));
  check(is_default_retryable(ErrorKind::rate_limited));
  check(is_default_retryable(ErrorKind::timeout));
  check(is_default_retryable(ErrorKind::transport));
  check(is_default_retryable(ErrorKind::unavailable));
  check(not is_default_retryable(ErrorKind::not_found));
  check(not is_default_retryable(ErrorKind::not_modified));
  check_eq(to_string(ErrorKind::not_modified), "not_modified");
  check(not is_default_retryable(ErrorKind::bucket_not_found));
  check(not is_default_retryable(ErrorKind::already_exists));
  check(not is_default_retryable(ErrorKind::precondition_failed));
  check(not is_default_retryable(ErrorKind::unauthenticated));
  check(not is_default_retryable(ErrorKind::forbidden));
  check(not is_default_retryable(ErrorKind::cancelled));
  check(not is_default_retryable(ErrorKind::limit_exceeded));
  check(not is_default_retryable(ErrorKind::invalid_argument));
  check(not is_default_retryable(ErrorKind::unsupported));
  check(not is_default_retryable(ErrorKind::corrupt));
  check(not is_default_retryable(ErrorKind::backend));
}

TEST("sanitize_url and make_location strip credentials and secrets") {
  check_eq(detail::sanitize_url("https://"
                                "user:supersecret@acct.blob.core.windows.net/c/"
                                "b?sv=2024&sig=ABC#frag"),
           "https://acct.blob.core.windows.net/c/b");
  check_eq(detail::make_location(Provider::s3, "my-bucket", "a/b.json"),
           "s3://my-bucket/a/b.json");
  check_eq(detail::make_location(Provider::gcs, "my-bucket", "/leading"),
           "gs://my-bucket/leading");
  check_eq(detail::make_location(Provider::azure,
                                 "https://user:pass@acct.blob.core.windows.net/"
                                 "cont?sig=SECRET",
                                 "blob/path?sig=LEAKED"),
           "https://acct.blob.core.windows.net/cont/blob/path");
  // Keys containing embedded tokens are redacted in locations too.
  auto secret_loc = detail::make_location(
    Provider::s3, "bkt", "dir/AKIAIOSFODNN7EXAMPLE/token=SUPERSECRET");
  check(not secret_loc.contains("AKIAIOSFODNN7EXAMPLE"));
  check(not secret_loc.contains("SUPERSECRET"));
  auto root = detail::make_location(Provider::memory,
                                    "AWS_SECRET_ACCESS_KEY=ROOTCANARY");
  check(not root.contains("ROOTCANARY"));
}

TEST("sanitize_detail and Error::format redact JSON, header, URL, and key "
     "secrets") {
  auto raw = std::string{
    "Request to https://alice:hunter2@proxy.corp:8080/p?sig=TOPSECRET&sv=2024 "
    "failed: https://proxy.corp/p#FRAGCANARY\n"
    "AWS_SECRET_ACCESS_KEY=KEYCANARY AWS_SESSION_TOKEN=SESSIONCANARY\n"
    "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjMifQ.SIGVALUE\n"
    "{\"client_secret\": \"json secret with spaces\", "
    "\"access_token\": \"TOK_JSON_999\", \"private_key\": \"PRIVKEY_VAL\"}\n"
    "X-Amz-Security-Token=AMZTOK123 X-Amz-Signature=ABCDEF012345\n"
    "AccountKey=MYAZUREKEY== sig=RAW_SAS_SIG\n"
    "KeyId AKIAIOSFODNN7EXAMPLE and temp key ASIA1234567890ABCDEF\n"
    "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA...\n-----END RSA "
    "PRIVATE KEY-----"};
  auto clean = detail::sanitize_detail(raw, 1024);
  check(not clean.contains("hunter2"));
  check(not clean.contains("TOPSECRET"));
  check(not clean.contains("FRAGCANARY"));
  check(not clean.contains("KEYCANARY"));
  check(not clean.contains("SESSIONCANARY"));
  check(not clean.contains("SIGVALUE"));
  check(not clean.contains("json secret with spaces"));
  check(not clean.contains("TOK_JSON_999"));
  check(not clean.contains("PRIVKEY_VAL"));
  check(not clean.contains("AMZTOK123"));
  check(not clean.contains("ABCDEF012345"));
  check(not clean.contains("MYAZUREKEY"));
  check(not clean.contains("RAW_SAS_SIG"));
  check(not clean.contains("AKIAIOSFODNN7EXAMPLE"));
  check(not clean.contains("ASIA1234567890ABCDEF"));
  check(not clean.contains("MIIEowIBAAKCAQEA"));
  check(not clean.contains('\n'));
  check(clean.contains("<redacted>"));
  // Provider code allowlist rejects untrusted values; request_id requires a
  // strict opaque token without '=', ':', '?', or whitespace.
  check_eq(detail::normalize_provider_code(Provider::s3, "AccessDenied"),
           "AccessDenied");
  check_eq(detail::normalize_provider_code(Provider::s3,
                                           "AccessDenied; secret=BAD"),
           "unknown");
  check_eq(detail::normalize_provider_code(Provider::gcs, "NOT_FOUND"),
           "NOT_FOUND");
  check_eq(detail::normalize_provider_code(Provider::gcs, "token=LEAK"),
           "unknown");
  check_eq(detail::normalize_provider_code(Provider::azure, "LeaseIdMissing"),
           "LeaseIdMissing");
  check_eq(detail::normalize_provider_code(Provider::azure, "bad code"),
           "unknown");
  check_eq(detail::sanitize_request_id("REQ-123_abc.456"), "REQ-123_abc.456");
  check_eq(detail::sanitize_request_id("REQ-123\nInjected Header"), "");
  check_eq(detail::sanitize_request_id("req?sig=CANARY"), "");
  check_eq(detail::sanitize_request_id("AKIAIOSFODNN7EXAMPLE"), "");
  check_eq(detail::sanitize_request_id("eyJhbGciOiJIUzI1NiJ9."
                                       "eyJzdWIiOiIxMjMifQ.SIGVALUE"),
           "");
  // Error::format end-to-end ensures secret canaries appear nowhere.
  auto err = Error{
    .kind = ErrorKind::forbidden,
    .provider = Provider::s3,
    .op = Op::get,
    .location = "s3://bucket/path?sig=LOCSECRET",
    .http_status = 403,
    .code = "AccessDenied; secret=CODESECRET",
    .request_id = "REQ-123?token=REQSECRET",
    .detail = R"({"client_secret": "DETAIL_SECRET"})",
    .retryable = false,
    .maybe_applied = false,
  };
  auto formatted = fmt::format("{}", err);
  check(not formatted.contains("LOCSECRET"));
  check(not formatted.contains("CODESECRET"));
  check(not formatted.contains("REQSECRET"));
  check(not formatted.contains("DETAIL_SECRET"));
  check(not formatted.contains('\n'));
  check(
    formatted.contains("s3 get failed (forbidden, HTTP 403, code=unknown)"));
  check(not formatted.contains("request_id="));
}

} // namespace
} // namespace tenzir::storage
