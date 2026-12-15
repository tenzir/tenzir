//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "storage/conformance.hpp"
#include "tenzir/storage/memory.hpp"
#include "tenzir/test/test.hpp"

#include <folly/CancellationToken.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

namespace tenzir::storage {
namespace {

TEST("MemoryObjectStore passes conformance suite") {
  auto store = MemoryObjectStore::make("conformance");
  check_eq(store->provider(), Provider::memory);
  check_eq(store->describe("a/b"), "memory://conformance/a/b");
  test::run_object_store_conformance(*store);
}

TEST("MemoryObjectStore never reuses tags after delete and recreate") {
  auto store = MemoryObjectStore::make("tags");
  auto first = store->put("k", std::string_view{"same"});
  require(first.is_ok());
  auto t1 = *first.unwrap().tag;
  require(store->remove("k").is_ok());
  auto second = store->put("k", std::string_view{"same"});
  require(second.is_ok());
  auto t2 = *second.unwrap().tag;
  check(t1 != t2);
}

TEST("MemoryObjectStore validates all remove_many keys before deleting") {
  auto store = MemoryObjectStore::make("validate");
  require(store->put("keep", std::string_view{"val"}).is_ok());
  auto bad = std::vector<std::string>{"keep", ""};
  auto res = store->remove_many(bad);
  require(res.is_err());
  check_eq(res.unwrap_err().kind, ErrorKind::invalid_argument);
  // First key must still exist because validation happened upfront.
  check(store->head("keep").is_ok());
}

TEST("MemoryObjectStore reports only actual deletes on interruption") {
  auto store = MemoryObjectStore::make("interrupt");
  // Long common prefixes make lookup cost dominate the validation pass.
  auto prefix = std::string(4096, 'x');
  auto keys = std::vector<std::string>(2048, prefix + "missing");
  keys.front() = "first";
  keys.back() = prefix + "last";
  auto src = folly::CancellationSource{};
  src.requestCancellation();
  auto cancelled = store->remove_many(keys, {.cancel_token = src.getToken()});
  require(cancelled.is_err());
  check_eq(cancelled.unwrap_err().kind, ErrorKind::cancelled);
  check(not cancelled.unwrap_err().maybe_applied);
  // Sweep deadlines instead of assuming a fixed machine speed. Stop once
  // we observe a partial delete and verify the unprocessed tail survives.
  using namespace std::chrono_literals;
  for (auto budget = 1us; budget <= 1s; budget *= 2) {
    require(store->put(keys.front(), "a").is_ok());
    require(store->put(keys.back(), "b").is_ok());
    auto result
      = store->remove_many(keys, {.deadline = deadline_after(budget)});
    auto first_deleted = store->head(keys.front()).is_err();
    auto last_deleted = store->head(keys.back()).is_err();
    if (result.is_ok()) {
      check(first_deleted and last_deleted);
      continue;
    }
    auto const& err = result.unwrap_err();
    check_eq(err.kind, ErrorKind::timeout);
    check_eq(err.op, Op::remove_many);
    check_eq(err.maybe_applied, first_deleted);
    check(not last_deleted or first_deleted);
    if (first_deleted and not last_deleted) {
      return;
    }
  }
  fail("did not interrupt remove_many during deletion");
}

TEST("MemoryObjectStore supports concurrent conditional writers") {
  auto store = MemoryObjectStore::make("concurrent");
  constexpr auto threads = 8;
  auto winners = std::atomic<int>{0};
  auto conflicts = std::atomic<int>{0};
  auto workers = std::vector<std::thread>{};
  workers.reserve(threads);
  for (int i = 0; i < threads; ++i) {
    workers.emplace_back([&, i] {
      auto res = store->put("race", std::string{"writer-" + std::to_string(i)},
                            PutOptions{.condition = IfAbsent{}});
      if (res.is_ok()) {
        winners.fetch_add(1);
      } else if (res.unwrap_err().kind == ErrorKind::already_exists) {
        conflicts.fetch_add(1);
      }
    });
  }
  for (auto& w : workers) {
    w.join();
  }
  check_eq(winners.load(), 1);
  check_eq(conflicts.load(), threads - 1);
}

TEST("MemoryObjectStore::put checks call controls before storing payload") {
  auto store = MemoryObjectStore::make("cancel-put");
  auto src = folly::CancellationSource{};
  src.requestCancellation();
  auto cancelled = store->put("cancelled-key", std::string_view{"payload"}, {},
                              CallOptions{.cancel_token = src.getToken()});
  require(cancelled.is_err());
  check_eq(cancelled.unwrap_err().kind, ErrorKind::cancelled);
  check(not cancelled.unwrap_err().maybe_applied);
  check(store->head("cancelled-key").is_err());
  auto expired
    = store->put("expired-key", std::string_view{"payload"}, {},
                 CallOptions{.deadline = std::chrono::steady_clock::now()
                                         - std::chrono::milliseconds{1}});
  require(expired.is_err());
  check_eq(expired.unwrap_err().kind, ErrorKind::timeout);
  check(not expired.unwrap_err().maybe_applied);
  check(store->head("expired-key").is_err());
}

TEST("MemoryObjectStore::copy rechecks controls before publishing "
     "destination") {
  auto store = MemoryObjectStore::make("cancel-copy");
  auto large = std::string(16u << 20, 'X');
  auto put_res = store->put("src", std::string_view{large});
  require(put_res.is_ok());
  auto src = folly::CancellationSource{};
  src.requestCancellation();
  auto cancelled = store->copy("src", "dst-cancelled",
                               CallOptions{.cancel_token = src.getToken()});
  require(cancelled.is_err());
  check_eq(cancelled.unwrap_err().kind, ErrorKind::cancelled);
  check(not cancelled.unwrap_err().maybe_applied);
  check(store->head("dst-cancelled").is_err());
  // Tight deadline expiring before or during the 16 MiB copy MUST fail without
  // publishing the destination object.
  auto timed = store->copy(
    "src", "dst-timeout",
    CallOptions{.deadline = deadline_after(std::chrono::nanoseconds{1})});
  require(timed.is_err());
  check_eq(timed.unwrap_err().kind, ErrorKind::timeout);
  check(not timed.unwrap_err().maybe_applied);
  check(store->head("dst-timeout").is_err());
}

} // namespace
} // namespace tenzir::storage
