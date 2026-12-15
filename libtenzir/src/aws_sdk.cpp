//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/aws_sdk.hpp"

#include <arrow/status.h>
#include <arrow/util/config.h>
#ifdef ARROW_S3
#  include <arrow/filesystem/s3fs.h>
#endif
#ifndef TENZIR_NO_AWS_SDK
#  include <aws/core/Aws.h>
#endif

namespace tenzir::amazon {

namespace {

// The main thread installs the guard before publishing work and removes it
// after draining the workers. No static destructor calls into the SDK.
SdkGuard* active = nullptr;

} // namespace

SdkGuard::SdkGuard() {
  TENZIR_ASSERT(not active);
  active = this;
}

SdkGuard::~SdkGuard() {
#ifdef ARROW_S3
  // Iceberg can also initialize Arrow S3 internally from a catalog URI.
  if (arrow::fs::IsS3Initialized()) {
    auto status = arrow::fs::FinalizeS3();
    TENZIR_ASSERT(status.ok(), status.ToString());
  }
#endif
  if (owner_.joinable()) {
    stop_.count_down();
    owner_.join();
  }
  active = nullptr;
}

auto ensure_sdk() -> void {
  TENZIR_ASSERT(active != nullptr);
#ifndef TENZIR_NO_AWS_SDK
  // First use may come from any worker, including a Kafka authentication
  // callback. The SDK requires InitAPI and ShutdownAPI on the same thread.
  auto& guard = *active;
  std::call_once(guard.start_, [&guard] {
    guard.owner_ = std::jthread{[&guard] {
      auto options = Aws::SDKOptions{};
      options.httpOptions.preservePathSeparators = true;
      Aws::InitAPI(options);
      guard.ready_.count_down();
      guard.stop_.wait();
      Aws::ShutdownAPI(options);
    }};
    guard.ready_.wait();
  });
#endif
}

auto ensure_s3() -> arrow::Status {
#ifdef ARROW_S3
  // Arrow requires serialized initialization. Keep the SDK alive across
  // Arrow's own InitAPI/ShutdownAPI pair for other services.
  ensure_sdk();
  static auto mutex = std::mutex{};
  auto lock = std::scoped_lock{mutex};
  return arrow::fs::EnsureS3Initialized();
#else
  return arrow::Status::NotImplemented("Arrow was built without S3 support");
#endif
}

auto ensure_s3(location source, diagnostic_handler& dh) -> failure_or<void> {
  if (auto status = ensure_s3(); not status.ok()) {
    diagnostic::error("failed to initialize Arrow S3")
      .primary(source)
      .note(status.ToStringWithoutContextLines())
      .emit(dh);
    return failure::promise();
  }
  return {};
}

} // namespace tenzir::amazon
