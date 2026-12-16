//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/aws_sdk.hpp"

#include "tenzir/detail/assert.hpp"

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

} // namespace tenzir::amazon
