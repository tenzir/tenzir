//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/storage/async_object_store.hpp"
#include "tenzir/storage/detail/error.hpp"
#include "tenzir/storage/detail/retry.hpp"
#include "tenzir/storage/memory.hpp"

#include <folly/CancellationToken.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/coro/WithCancellation.h>

#ifdef CHECK
#  undef CHECK
#endif
#include "tenzir/test/test.hpp"

#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

namespace tenzir::storage {
namespace {

using namespace std::chrono_literals;

static_assert(not std::is_copy_constructible_v<AsyncObjectReader>);
static_assert(not std::is_copy_assignable_v<AsyncObjectReader>);
static_assert(std::is_move_constructible_v<AsyncObjectReader>);
static_assert(std::is_move_assignable_v<AsyncObjectReader>);
static_assert(not std::is_copy_constructible_v<AsyncObjectWriter>);
static_assert(not std::is_copy_assignable_v<AsyncObjectWriter>);
static_assert(std::is_move_constructible_v<AsyncObjectWriter>);
static_assert(std::is_move_assignable_v<AsyncObjectWriter>);

/// Minimal ObjectStore delegating open_read/open_write to test factories.
class FactoryStore final : public ObjectStore {
public:
  using ObjectStore::put;
  std::function<Box<ObjectReader>(ReadOptions const&)> make_reader;
  std::function<Box<ObjectWriter>(WriteOptions const&)> make_writer;
  std::function<ListPage(ListOptions const&)> list_page;

  auto provider() const -> Provider override {
    return Provider::memory;
  }

  auto describe(std::string_view key) const -> std::string override {
    return "mem://" + std::string{key};
  }

  auto head(std::string_view, CallOptions const&) const
    -> Result<ObjectInfo, Error> override {
    return ObjectInfo{.key = "k"};
  }

  auto get(std::string_view, GetOptions const&, CallOptions const&) const
    -> Result<ObjectData, Error> override {
    return ObjectData{.bytes = {}, .info = ObjectInfo{.key = "k"}};
  }

  auto open_read(std::string_view key, ReadOptions const& opts,
                 CallOptions const&) const
    -> Result<Box<ObjectReader>, Error> override {
    if (make_reader) {
      return make_reader(opts);
    }
    return Err{detail::make_error(ErrorKind::unsupported, Provider::memory,
                                  Op::open_read, describe(key), "unsupported")};
  }

  auto put(std::string_view, std::span<std::byte const>, PutOptions const&,
           CallOptions const&) const -> Result<ObjectInfo, Error> override {
    return ObjectInfo{.key = "k"};
  }

  auto open_write(std::string_view key, WriteOptions const& opts,
                  CallOptions const&) const
    -> Result<Box<ObjectWriter>, Error> override {
    if (make_writer) {
      return make_writer(opts);
    }
    return Err{detail::make_error(ErrorKind::unsupported, Provider::memory,
                                  Op::open_write, describe(key),
                                  "unsupported")};
  }

  auto list(ListOptions const& options, CallOptions const&) const
    -> Result<ListPage, Error> override {
    return list_page ? list_page(options) : ListPage{};
  }

  auto remove(std::string_view, CallOptions const&) const
    -> Result<void, Error> override {
    return {};
  }

  auto copy(std::string_view, std::string_view dst, CallOptions const&) const
    -> Result<ObjectInfo, Error> override {
    return ObjectInfo{.key = std::string{dst}};
  }
};

/// Test double whose calls sleep and observe CallOptions::cancel_token,
/// plus optionally fail transiently on the first N calls.
class FakeSlowStore final : public ObjectStore {
public:
  using ObjectStore::put;

  std::chrono::milliseconds delay{0};
  mutable std::atomic<int> calls{0};
  mutable std::atomic<bool> saw_cancel{false};
  int fail_first = 0;

  auto provider() const -> Provider override {
    return Provider::memory;
  }

  auto describe(std::string_view key) const -> std::string override {
    return detail::make_location(Provider::memory, "fake", key);
  }

  auto head(std::string_view key, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    return run(Op::head, key, options);
  }

  auto
  get(std::string_view key, GetOptions const&, CallOptions const& options) const
    -> Result<ObjectData, Error> override {
    TRY(auto info, run(Op::get, key, options));
    return ObjectData{.bytes = "ok", .info = std::move(info)};
  }

  auto open_read(std::string_view key, ReadOptions const&,
                 CallOptions const& options) const
    -> Result<Box<ObjectReader>, Error> override {
    TENZIR_UNUSED(options);
    return Err{detail::make_error(ErrorKind::unsupported, Provider::memory,
                                  Op::open_read, describe(key), "unsupported")};
  }

  auto put(std::string_view key, std::span<std::byte const>, PutOptions const&,
           CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    return run(Op::put, key, options);
  }

  auto open_write(std::string_view key, WriteOptions const&,
                  CallOptions const& options) const
    -> Result<Box<ObjectWriter>, Error> override {
    TENZIR_UNUSED(options);
    return Err{detail::make_error(ErrorKind::unsupported, Provider::memory,
                                  Op::open_write, describe(key),
                                  "unsupported")};
  }

  auto list(ListOptions const&, CallOptions const&) const
    -> Result<ListPage, Error> override {
    return ListPage{};
  }

  auto remove(std::string_view, CallOptions const&) const
    -> Result<void, Error> override {
    return {};
  }

  auto
  copy(std::string_view, std::string_view dst, CallOptions const& options) const
    -> Result<ObjectInfo, Error> override {
    return run(Op::copy, dst, options);
  }

private:
  auto run(Op op, std::string_view key, CallOptions const& options) const
    -> Result<ObjectInfo, Error> {
    auto n = calls.fetch_add(1) + 1;
    if (delay > 0ms) {
      auto slept = detail::cancellable_sleep(
        delay, CallOptions{.cancel_token = options.cancel_token});
      if (not slept and is_cancelled(options)) {
        saw_cancel.store(true);
        return Err{
          detail::make_cancelled_error(Provider::memory, op, describe(key))};
      }
    }
    if (n <= fail_first) {
      return Err{detail::make_error(ErrorKind::unavailable, Provider::memory,
                                    op, describe(key), "transient",
                                    is_mutating(op))};
    }
    return ObjectInfo{.key = std::string{key}, .size = 2, .tag = Tag{"v1"}};
  }
};

TEST("list_all rejects cycles of opaque page tokens") {
  auto store = FactoryStore{};
  auto calls = 0;
  store.list_page = [&](ListOptions const&) {
    ++calls;
    auto page = ListPage{};
    if (calls <= 3) {
      page.next_page_token = std::string{calls == 2 ? "b" : "a"};
    }
    return page;
  };
  auto result = store.list_all("prefix");
  require(result.is_err());
  check_eq(result.unwrap_err().kind, ErrorKind::backend);
  check_eq(calls, 3);
}

TEST("AsyncObjectStore bridges CRUD, chunk_ptr put, and concurrent ops") {
  auto async_store = AsyncObjectStore{MemoryObjectStore::make("async")};
  folly::coro::blockingWait([&]() -> Task<void> {
    auto tasks = std::vector<Task<Result<ObjectInfo, Error>>>{};
    for (int i = 0; i < 8; ++i) {
      tasks.push_back(async_store.put("item/" + std::to_string(i),
                                      "val-" + std::to_string(i),
                                      PutOptions{.condition = IfAbsent{}}));
    }
    auto results = co_await folly::coro::collectAllRange(std::move(tasks));
    for (auto const& r : results) {
      require(r.is_ok());
    }
    auto zero_copy = co_await async_store.put(
      "chunk-key", chunk::make(std::string{"chunk-bytes"}));
    require(zero_copy.is_ok());
    auto all = co_await async_store.list_all("item/");
    require(all.is_ok());
    check_eq(all.unwrap().size(), size_t{8});
    auto got = co_await async_store.get("chunk-key");
    require(got.is_ok());
    check_eq(got.unwrap().bytes, "chunk-bytes");
    auto cp = co_await async_store.copy("item/3", "copy/3");
    require(cp.is_ok());
    check((co_await async_store.head("copy/3")).is_ok());
    check((co_await async_store.remove_many({"item/0", "copy/3"})).is_ok());
    check((co_await async_store.head("copy/3")).is_err());
  }());
}

TEST("AsyncObjectStore, Reader, and Writer Tasks outlive temporary handles") {
  auto base = MemoryObjectStore::make("lifetime");
  folly::coro::blockingWait([&]() -> Task<void> {
    // Destroy temporary AsyncObjectStore BEFORE awaiting its Task.
    auto put_task = [&]() {
      auto tmp = AsyncObjectStore{base};
      return tmp.put("k", std::string{"hello-world"});
    }();
    auto put_res = co_await std::move(put_task);
    require(put_res.is_ok());
    auto get_task = [&]() {
      auto tmp = AsyncObjectStore{base};
      return tmp.get("k");
    }();
    auto get_res = co_await std::move(get_task);
    require(get_res.is_ok());
    check_eq(get_res.unwrap().bytes, "hello-world");
    // Destroy temporary AsyncObjectReader BEFORE awaiting read().
    auto opened = co_await AsyncObjectStore{base}.open_read("k");
    require(opened.is_ok());
    auto read_task = [&]() {
      auto reader = std::move(opened).unwrap();
      return reader.read(5);
    }();
    auto chunk_res = co_await std::move(read_task);
    require(chunk_res.is_ok());
    auto ch = std::move(chunk_res).unwrap();
    check_eq(std::string_view(reinterpret_cast<char const*>(ch->data()),
                              ch->size()),
             "hello");
  }());
}

TEST("AsyncObjectReader and AsyncObjectWriter stream, commit, and abort "
     "cleanly") {
  auto async_store = AsyncObjectStore{MemoryObjectStore::make("stream")};
  folly::coro::blockingWait([&]() -> Task<void> {
    // Write chunks and commit.
    auto writer_res = co_await async_store.open_write(
      "doc.txt", WriteOptions{.condition = IfAbsent{}});
    require(writer_res.is_ok());
    auto writer = std::move(writer_res).unwrap();
    require(
      (co_await writer.write(chunk::make(std::string{"alpha-"}))).is_ok());
    require((co_await writer.write(std::string{"beta-gamma"})).is_ok());
    auto committed = co_await writer.commit();
    require(committed.is_ok());
    check_eq(committed.unwrap().size, uint64_t{16});
    auto after_commit = co_await writer.write(std::string{});
    require(after_commit.is_err());
    check_eq(after_commit.unwrap_err().kind, ErrorKind::invalid_argument);
    // Stream back via AsyncObjectReader in small chunks.
    auto reader_res = co_await async_store.open_read("doc.txt");
    require(reader_res.is_ok());
    auto reader = std::move(reader_res).unwrap();
    check_eq(reader.info().size, uint64_t{16});
    auto assembled = std::string{};
    while (true) {
      auto ch = co_await reader.read(5);
      require(ch.is_ok());
      if (ch.unwrap()->size() == 0) {
        break;
      }
      assembled.append(reinterpret_cast<char const*>(ch.unwrap()->data()),
                       ch.unwrap()->size());
    }
    check_eq(assembled, "alpha-beta-gamma");
    // read_all with max_bytes limit.
    auto reader2 = co_await async_store.open_read("doc.txt");
    require(reader2.is_ok());
    auto too_big = co_await reader2.unwrap().read_all(uint64_t{5});
    require(too_big.is_err());
    check_eq(too_big.unwrap_err().kind, ErrorKind::limit_exceeded);
    // Dropping uncommitted AsyncObjectWriter MUST NOT publish object.
    {
      auto w2 = co_await async_store.open_write("uncommitted.txt");
      require(w2.is_ok());
      require((co_await w2.unwrap().write(std::string{"nope"})).is_ok());
    }
    check((co_await async_store.head("uncommitted.txt")).is_err());
  }());
}

TEST("AsyncObjectStore enforces deadline with detachOnCancel and signals "
     "worker") {
  auto fake = std::make_shared<FakeSlowStore>();
  fake->delay = 500ms;
  auto async_store
    = AsyncObjectStore{Arc<ObjectStore const>::from_non_null(fake)};
  folly::coro::blockingWait([&]() -> Task<void> {
    auto started = std::chrono::steady_clock::now();
    auto res = co_await async_store.put(
      "k", std::string{"v"}, {}, CallOptions{.deadline = deadline_after(30ms)});
    auto elapsed = std::chrono::steady_clock::now() - started;
    require(res.is_err());
    check_eq(res.unwrap_err().kind, ErrorKind::timeout);
    check(res.unwrap_err().maybe_applied);
    check(elapsed < 300ms);
    for (int i = 0; i < 20 and not fake->saw_cancel.load(); ++i) {
      std::this_thread::sleep_for(5ms);
    }
    check(fake->saw_cancel.load());
  }());
}

TEST("AsyncObjectStore distinguishes CallOptions cancel from ambient cancel") {
  auto fake = std::make_shared<FakeSlowStore>();
  fake->delay = 500ms;
  auto async_store
    = AsyncObjectStore{Arc<ObjectStore const>::from_non_null(fake)};
  folly::coro::blockingWait([&]() -> Task<void> {
    auto src = folly::CancellationSource{};
    auto canceller = std::thread{[&] {
      std::this_thread::sleep_for(25ms);
      src.requestCancellation();
    }};
    auto started = std::chrono::steady_clock::now();
    auto res = co_await async_store.head("k", CallOptions{.cancel_token
                                                          = src.getToken()});
    canceller.join();
    auto elapsed = std::chrono::steady_clock::now() - started;
    require(res.is_err());
    check_eq(res.unwrap_err().kind, ErrorKind::cancelled);
    check(elapsed < 300ms);
  }());
  auto fake2 = std::make_shared<FakeSlowStore>();
  fake2->delay = 500ms;
  auto async_store2
    = AsyncObjectStore{Arc<ObjectStore const>::from_non_null(fake2)};
  folly::coro::blockingWait([&]() -> Task<void> {
    auto src = folly::CancellationSource{};
    auto canceller = std::thread{[&] {
      std::this_thread::sleep_for(25ms);
      src.requestCancellation();
    }};
    auto tried = co_await folly::coro::co_awaitTry(
      folly::coro::co_withCancellation(src.getToken(), async_store2.head("k")));
    canceller.join();
    check(tried.template hasException<folly::OperationCancelled>());
  }());
}

TEST("AsyncObjectStore retries reads and unconditional puts, never conditional "
     "puts") {
  auto policy = RetryPolicy{
    .max_retries = 3,
    .initial_delay = 1ms,
    .max_delay = 5ms,
    .multiplier = 2.0,
    .jitter = 0.0,
  };
  folly::coro::blockingWait([&]() -> Task<void> {
    auto fake_read = std::make_shared<FakeSlowStore>();
    fake_read->fail_first = 2;
    auto store_read = AsyncObjectStore{
      Arc<ObjectStore const>::from_non_null(fake_read), policy};
    auto r = co_await store_read.get("k");
    require(r.is_ok());
    check_eq(fake_read->calls.load(), 3);
    auto fake_uncond = std::make_shared<FakeSlowStore>();
    fake_uncond->fail_first = 2;
    auto store_uncond = AsyncObjectStore{
      Arc<ObjectStore const>::from_non_null(fake_uncond), policy};
    auto p1 = co_await store_uncond.put("k", std::string{"v"});
    require(p1.is_ok());
    check_eq(fake_uncond->calls.load(), 3);
    auto fake_cond = std::make_shared<FakeSlowStore>();
    fake_cond->fail_first = 2;
    auto store_cond = AsyncObjectStore{
      Arc<ObjectStore const>::from_non_null(fake_cond), policy};
    auto p2 = co_await store_cond.put("k", std::string{"v"},
                                      PutOptions{.condition = IfAbsent{}});
    require(p2.is_err());
    check_eq(fake_cond->calls.load(), 1);
    auto fake_match = std::make_shared<FakeSlowStore>();
    fake_match->fail_first = 2;
    auto store_match = AsyncObjectStore{
      Arc<ObjectStore const>::from_non_null(fake_match), policy};
    auto p3 = co_await store_match.put("k", std::string{"v"},
                                       PutOptions{.condition
                                                  = IfMatch{.tag = Tag{"v1"}}});
    require(p3.is_err());
    check_eq(fake_match->calls.load(), 1);
  }());
}

TEST("AsyncObjectWriter and AsyncObjectReader invalidate on timeout/cancel and "
     "serialize without blocking") {
  class SlowReader final : public ObjectReader {
  public:
    auto provider() const -> Provider override {
      return Provider::memory;
    }

    auto read(std::span<std::byte> buf, CallOptions const& opts)
      -> Result<size_t, Error> override {
      if (not detail::cancellable_sleep(
            200ms, CallOptions{.cancel_token = opts.cancel_token})) {
        return Err{
          detail::make_cancelled_error(Provider::memory, Op::read, "mem://k")};
      }
      if (not buf.empty()) {
        buf[0] = std::byte{'x'};
        return size_t{1};
      }
      return size_t{0};
    }

    auto info() const -> ObjectInfo const& override {
      return info_;
    }

  private:
    ObjectInfo info_{.key = "k", .size = 10};
  };
  class SlowWriter final : public ObjectWriter {
  public:
    std::shared_ptr<std::atomic<bool>> aborted;
    std::function<void()> on_destroy;

    ~SlowWriter() override {
      if (on_destroy) {
        on_destroy();
      }
    }

    explicit SlowWriter(std::shared_ptr<std::atomic<bool>> ab)
      : aborted{std::move(ab)} {
    }

    auto provider() const -> Provider override {
      return Provider::memory;
    }

    auto write(std::span<std::byte const>, CallOptions const& opts)
      -> Result<void, Error> override {
      // A provider can finish successfully just as the caller times out.
      // The waiter, not the provider, must invalidate the writer.
      std::ignore = detail::cancellable_sleep(
        200ms, CallOptions{.cancel_token = opts.cancel_token});
      return {};
    }

    auto commit(CallOptions const&) -> Result<ObjectInfo, Error> override {
      return ObjectInfo{.key = "k", .size = 1};
    }

    auto abort(CallOptions const&) -> Result<void, Error> override {
      aborted->store(true);
      return {};
    }
  };
  folly::coro::blockingWait([&]() -> Task<void> {
    // Pre-cancelled token or already-expired deadline BEFORE I/O starts must
    // NOT invalidate AsyncObjectReader; subsequent reads still succeed!
    auto mem = MemoryObjectStore::make();
    require(mem->put("hello", std::string_view{"abcdef"}).is_ok());
    auto healthy_res = co_await AsyncObjectStore{mem}.open_read("hello");
    require(healthy_res.is_ok());
    auto healthy = std::move(healthy_res).unwrap();
    auto pre_src = folly::CancellationSource{};
    pre_src.requestCancellation();
    auto pre_cancel = co_await healthy.read(
      3, CallOptions{.cancel_token = pre_src.getToken()});
    require(pre_cancel.is_err());
    check_eq(pre_cancel.unwrap_err().kind, ErrorKind::cancelled);
    auto pre_expired = co_await healthy.read(
      3, CallOptions{.deadline = std::chrono::steady_clock::now() - 1ms});
    require(pre_expired.is_err());
    check_eq(pre_expired.unwrap_err().kind, ErrorKind::timeout);
    auto still_ok = co_await healthy.read_all();
    require(still_ok.is_ok());
    check_eq(still_ok.unwrap(), "abcdef");
    auto ab_flag = std::make_shared<std::atomic<bool>>(false);
    auto slow_factory = std::make_shared<FactoryStore>();
    slow_factory->make_reader = [](ReadOptions const&) {
      return Box<ObjectReader>::from_non_null(std::make_unique<SlowReader>());
    };
    slow_factory->make_writer = [ab_flag](WriteOptions const&) {
      return Box<ObjectWriter>::from_non_null(
        std::make_unique<SlowWriter>(ab_flag));
    };
    auto slow_store
      = AsyncObjectStore{Arc<ObjectStore const>::from_non_null(slow_factory)};
    // Cancelling a second read while waiting on the semaphore behind a slow
    // first read must NOT invalidate the reader once the first read completes!
    auto shared_slow_res = co_await slow_store.open_read("k");
    require(shared_slow_res.is_ok());
    auto shared_slow = std::move(shared_slow_res).unwrap();
    auto waiter_src = folly::CancellationSource{};
    auto waiter_canceller = std::thread{[&] {
      std::this_thread::sleep_for(30ms);
      waiter_src.requestCancellation();
    }};
    auto [first_ok, second_cancelled] = co_await folly::coro::collectAll(
      shared_slow.read(1), [&]() -> Task<Result<chunk_ptr, Error>> {
        std::this_thread::sleep_for(10ms);
        co_return co_await shared_slow.read(
          1, CallOptions{.cancel_token = waiter_src.getToken()});
      }());
    waiter_canceller.join();
    require(first_ok.is_ok());
    check_eq(first_ok.unwrap()->size(), size_t{1});
    require(second_cancelled.is_err());
    check_eq(second_cancelled.unwrap_err().kind, ErrorKind::cancelled);
    auto third_ok = co_await shared_slow.read(1);
    require(third_ok.is_ok());
    check_eq(third_ok.unwrap()->size(), size_t{1});
    // Timed-out in-flight read permanently invalidates AsyncObjectReader so
    // subsequent reads fail instead of silently skipping bytes.
    auto reader_res = co_await slow_store.open_read("k");
    require(reader_res.is_ok());
    auto reader = std::move(reader_res).unwrap();
    auto r1
      = co_await reader.read(4, CallOptions{.deadline = deadline_after(20ms)});
    require(r1.is_err());
    check_eq(r1.unwrap_err().kind, ErrorKind::timeout);
    auto r2 = co_await reader.read(4);
    require(r2.is_err());
    check_eq(r2.unwrap_err().kind, ErrorKind::backend);
    // Timed-out write permanently marks AsyncObjectWriter failed: further
    // write() and commit() fail immediately, while abort() succeeds!
    auto writer_res = co_await slow_store.open_write("k");
    require(writer_res.is_ok());
    auto writer = std::move(writer_res).unwrap();
    check_eq(writer.provider(), Provider::memory);
    auto [w1, cm] = co_await folly::coro::collectAll(
      writer.write(std::string{"abc"},
                   CallOptions{.deadline = deadline_after(20ms)}),
      writer.commit());
    require(w1.is_err());
    check_eq(w1.unwrap_err().kind, ErrorKind::timeout);
    auto w2 = co_await writer.write(std::string{"def"});
    require(w2.is_err());
    check_eq(w2.unwrap_err().kind, ErrorKind::invalid_argument);
    require(cm.is_err());
    check_eq(cm.unwrap_err().kind, ErrorKind::invalid_argument);
    auto ab = co_await writer.abort();
    require(ab.is_ok());
    check(ab_flag->load());
    // An uncommitted provider writer may perform blocking network cleanup
    // in its destructor. It must not run on the coroutine thread.
    auto destroyed = std::make_shared<std::promise<std::thread::id>>();
    auto cleanup_thread = destroyed->get_future();
    slow_factory->make_writer = [ab_flag, destroyed](WriteOptions const&) {
      auto w = std::make_unique<SlowWriter>(ab_flag);
      w->on_destroy = [destroyed] {
        destroyed->set_value(std::this_thread::get_id());
      };
      return Box<ObjectWriter>::from_non_null(std::move(w));
    };
    {
      auto dropped = co_await slow_store.open_write("dropped");
      require(dropped.is_ok());
    }
    require(cleanup_thread.wait_for(2s) == std::future_status::ready);
    check(cleanup_thread.get() != std::this_thread::get_id());
  }());
}

TEST("AsyncObjectReader retries transient chunk errors without "
     "double-retrying") {
  class FlakyReader final : public ObjectReader {
  public:
    std::shared_ptr<std::atomic<int>> calls;
    int fail_chunk1 = 0;
    int fail_chunk2 = 0;
    size_t pos = 0;
    std::string payload = "hello-world";
    ObjectInfo info_{.key = "k", .size = 11};

    explicit FlakyReader(std::shared_ptr<std::atomic<int>> c, int f1, int f2)
      : calls{std::move(c)}, fail_chunk1{f1}, fail_chunk2{f2} {
    }

    auto provider() const -> Provider override {
      return Provider::memory;
    }

    auto read(std::span<std::byte> buf, CallOptions const&)
      -> Result<size_t, Error> override {
      calls->fetch_add(1);
      if (pos == 0 and fail_chunk1-- > 0) {
        return Err{detail::make_error(ErrorKind::unavailable, Provider::memory,
                                      Op::read, "mem://k", "transient 503")};
      }
      if (pos > 0 and pos < payload.size() and fail_chunk2-- > 0) {
        return Err{detail::make_error(ErrorKind::transport, Provider::memory,
                                      Op::read, "mem://k", "reset")};
      }
      if (pos >= payload.size()) {
        return size_t{0};
      }
      auto const n
        = std::min<size_t>({buf.size(), size_t{5}, payload.size() - pos});
      std::memcpy(buf.data(), payload.data() + pos, n);
      pos += n;
      return n;
    }

    auto info() const -> ObjectInfo const& override {
      return info_;
    }
  };
  auto policy = RetryPolicy{
    .max_retries = 2,
    .initial_delay = 1ms,
    .max_delay = 5ms,
    .multiplier = 2.0,
    .jitter = 0.0,
  };
  folly::coro::blockingWait([&]() -> Task<void> {
    // AsyncObjectReader inherits policy from AsyncObjectStore when
    // ReadOptions::retry is None, and retries transient chunk errors without
    // multiplying sync retries.
    auto calls = std::make_shared<std::atomic<int>>(0);
    auto observed_sync_max_retries
      = std::make_shared<std::atomic<uint32_t>>(99);
    auto flaky_factory = std::make_shared<FactoryStore>();
    flaky_factory->make_reader
      = [calls, observed_sync_max_retries](ReadOptions const& opts) {
          observed_sync_max_retries->store(
            opts.retry.value_or(RetryPolicy::disabled()).max_retries);
          return Box<ObjectReader>::from_non_null(
            std::make_unique<FlakyReader>(calls, 2, 1));
        };
    auto retrying_store = AsyncObjectStore{
      Arc<ObjectStore const>::from_non_null(flaky_factory), policy};
    auto reader_res = co_await retrying_store.open_read("k");
    require(reader_res.is_ok());
    check_eq(observed_sync_max_retries->load(), uint32_t{0});
    auto reader = std::move(reader_res).unwrap();
    auto data = co_await reader.read_all();
    require(data.is_ok());
    check_eq(data.unwrap(), "hello-world");
    // 2 fails + 1 ok ("hello") + 1 fail + 1 ok ("-worl") + 1 ok ("d") + 1 EOF = 7
    check_eq(calls->load(), 7);
    // Exceeding max_retries fails with exact 1 + max_retries attempts.
    auto fail_calls = std::make_shared<std::atomic<int>>(0);
    flaky_factory->make_reader = [fail_calls](ReadOptions const&) {
      return Box<ObjectReader>::from_non_null(
        std::make_unique<FlakyReader>(fail_calls, 5, 0));
    };
    auto failing_res = co_await retrying_store.open_read("k");
    require(failing_res.is_ok());
    auto failing = std::move(failing_res).unwrap();
    auto res = co_await failing.read(5);
    require(res.is_err());
    check_eq(res.unwrap_err().kind, ErrorKind::unavailable);
    check_eq(fail_calls->load(), 3);
    // Explicit ReadOptions{.retry = RetryPolicy::disabled()} overrides a
    // retrying AsyncObjectStore and forces retries off!
    auto no_retry_calls = std::make_shared<std::atomic<int>>(0);
    flaky_factory->make_reader = [no_retry_calls](ReadOptions const&) {
      return Box<ObjectReader>::from_non_null(
        std::make_unique<FlakyReader>(no_retry_calls, 2, 0));
    };
    auto disabled_res = co_await retrying_store.open_read(
      "k", ReadOptions{.retry = RetryPolicy::disabled()});
    require(disabled_res.is_ok());
    auto disabled_rdr = std::move(disabled_res).unwrap();
    auto disabled_read = co_await disabled_rdr.read(5);
    require(disabled_read.is_err());
    check_eq(disabled_read.unwrap_err().kind, ErrorKind::unavailable);
    check_eq(no_retry_calls->load(), 1);
  }());
}

TEST("AsyncObjectStore::copy suppresses retries after indeterminate copy") {
  folly::coro::blockingWait([&]() -> Task<void> {
    struct FakeCopyStore final : ObjectStore {
      using ObjectStore::put;
      mutable std::atomic<int> copy_attempts{0};
      bool fail_maybe_applied = false;

      auto provider() const -> Provider override {
        return Provider::memory;
      }

      auto describe(std::string_view key) const -> std::string override {
        return "mem://" + std::string{key};
      }

      auto head(std::string_view, CallOptions const&) const
        -> Result<ObjectInfo, Error> override {
        return ObjectInfo{.key = "k"};
      }

      auto get(std::string_view, GetOptions const&, CallOptions const&) const
        -> Result<ObjectData, Error> override {
        return ObjectData{.bytes = {}, .info = ObjectInfo{.key = "k"}};
      }

      auto
      open_read(std::string_view, ReadOptions const&, CallOptions const&) const
        -> Result<Box<ObjectReader>, Error> override {
        return Err{detail::make_error(ErrorKind::unsupported, Provider::memory,
                                      Op::open_read, "mem://k", "unused")};
      }

      auto put(std::string_view, std::span<std::byte const>, PutOptions const&,
               CallOptions const&) const -> Result<ObjectInfo, Error> override {
        return ObjectInfo{.key = "k"};
      }

      auto open_write(std::string_view, WriteOptions const&,
                      CallOptions const&) const
        -> Result<Box<ObjectWriter>, Error> override {
        return Err{detail::make_error(ErrorKind::unsupported, Provider::memory,
                                      Op::open_write, "mem://k", "unused")};
      }

      auto list(ListOptions const&, CallOptions const&) const
        -> Result<ListPage, Error> override {
        return ListPage{};
      }

      auto remove(std::string_view, CallOptions const&) const
        -> Result<void, Error> override {
        return {};
      }

      auto
      copy(std::string_view, std::string_view dst, CallOptions const&) const
        -> Result<ObjectInfo, Error> override {
        auto attempt = copy_attempts.fetch_add(1);
        if (attempt == 0) {
          return Err{detail::make_error(
            ErrorKind::unavailable, Provider::memory, Op::copy, describe(dst),
            "transient copy error", fail_maybe_applied)};
        }
        return ObjectInfo{.key = std::string{dst}, .size = 10};
      }
    };
    auto policy = RetryPolicy{
      .max_retries = 3,
      .initial_delay = 1ms,
      .max_delay = 5ms,
      .multiplier = 2.0,
      .jitter = 0.0,
    };
    // Retryable failure with maybe_applied == false retries safely.
    auto safe_store = std::make_shared<FakeCopyStore>();
    safe_store->fail_maybe_applied = false;
    auto safe_async = AsyncObjectStore{
      Arc<ObjectStore const>::from_non_null(safe_store), policy};
    auto safe_res = co_await safe_async.copy("src", "dst");
    require(safe_res.is_ok());
    check_eq(safe_store->copy_attempts.load(), 2);
    // Retryable failure with maybe_applied == true MUST NOT retry.
    auto indet_store = std::make_shared<FakeCopyStore>();
    indet_store->fail_maybe_applied = true;
    auto indet_async = AsyncObjectStore{
      Arc<ObjectStore const>::from_non_null(indet_store), policy};
    auto indet_res = co_await indet_async.copy("src", "dst");
    require(indet_res.is_err());
    check_eq(indet_res.unwrap_err().kind, ErrorKind::unavailable);
    check(indet_res.unwrap_err().maybe_applied);
    check_eq(indet_store->copy_attempts.load(), 1);
  }());
}

} // namespace
} // namespace tenzir::storage
