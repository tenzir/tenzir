//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/diagnostics.hpp"

#include <arrow/type_fwd.h>

#include <latch>
#include <mutex>
#include <thread>

namespace tenzir::amazon {

/// Own the lazy SDK thread and Arrow S3 for the duration of one executable.
/// Construct before loading plugins and destroy after all workers have stopped.
class SdkGuard {
public:
  SdkGuard();
  ~SdkGuard();
  SdkGuard(SdkGuard const&) = delete;
  auto operator=(SdkGuard const&) -> SdkGuard& = delete;
  SdkGuard(SdkGuard&&) = delete;
  auto operator=(SdkGuard&&) -> SdkGuard& = delete;

private:
  friend auto ensure_sdk() -> void;

  std::once_flag start_;
  std::latch ready_{1};
  std::latch stop_{1};
  std::jthread owner_;
};

/// Initialize the AWS SDK once, before the first use of any AWS service.
auto ensure_sdk() -> void;

/// Initialize Arrow's S3 filesystem before constructing even anonymous options.
auto ensure_s3() -> arrow::Status;

auto ensure_s3(location source, diagnostic_handler& dh) -> failure_or<void>;

} // namespace tenzir::amazon
