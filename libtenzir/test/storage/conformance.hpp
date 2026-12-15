//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/storage/object_store.hpp"
#include "tenzir/test/test.hpp"

#include <folly/CancellationToken.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <limits>
#include <string>
#include <vector>

namespace tenzir::storage::test {

/// Exercises the full ObjectStore conformance contract against store.
inline auto run_object_store_conformance(ObjectStore const& store) -> void {
  // 1. Empty store behavior.
  {
    auto h = store.head("missing/key");
    REQUIRE(h.is_err());
    CHECK_EQUAL(h.unwrap_err().kind, ErrorKind::not_found);
    auto g = store.get("missing/key");
    REQUIRE(g.is_err());
    CHECK_EQUAL(g.unwrap_err().kind, ErrorKind::not_found);
    auto r = store.open_read("missing/key");
    REQUIRE(r.is_err());
    CHECK_EQUAL(r.unwrap_err().kind, ErrorKind::not_found);
    // Deleting a missing key is idempotent.
    CHECK(store.remove("missing/key").is_ok());
    auto listed = store.list({});
    REQUIRE(listed.is_ok());
    CHECK(listed.unwrap().objects.empty());
    CHECK(listed.unwrap().common_prefixes.empty());
    CHECK(not listed.unwrap().next_page_token.has_value());
  }
  // 2. Put, head, get roundtrip including empty, binary, and content_type.
  {
    auto empty_put = store.put("empty.bin", std::string_view{""});
    REQUIRE(empty_put.is_ok());
    CHECK_EQUAL(empty_put.unwrap().size, uint64_t{0});
    auto empty_get = store.get("empty.bin");
    REQUIRE(empty_get.is_ok());
    CHECK(empty_get.unwrap().bytes.empty());
    auto binary = std::string{"abc\0def\xff\x01xyz", 12};
    auto put_res = store.put(
      "dir/bin.dat", std::string_view{binary},
      PutOptions{.content_type = std::string{"application/octet-stream"}});
    REQUIRE(put_res.is_ok());
    auto put_info = std::move(put_res).unwrap();
    CHECK_EQUAL(put_info.key, "dir/bin.dat");
    CHECK_EQUAL(put_info.size, uint64_t{12});
    REQUIRE(put_info.tag.has_value());
    CHECK(not put_info.tag->value().empty());
    CHECK(put_info.content_type == std::string{"application/octet-stream"});
    auto head_res = store.head("dir/bin.dat");
    REQUIRE(head_res.is_ok());
    CHECK_EQUAL(head_res.unwrap().size, uint64_t{12});
    CHECK(head_res.unwrap().tag == put_info.tag);
    auto get_res = store.get("dir/bin.dat");
    REQUIRE(get_res.is_ok());
    CHECK_EQUAL(get_res.unwrap().bytes, binary);
    CHECK(get_res.unwrap().info.tag == put_info.tag);
  }
  // 3. Range reads, total ObjectInfo::size, conditional gets, and max_bytes.
  {
    auto put_res = store.put("range.txt", std::string_view{"0123456789"});
    REQUIRE(put_res.is_ok());
    auto tag = *put_res.unwrap().tag;
    // Middle range [2, 6) returns slice bytes and total object size = 10.
    auto mid = store.get(
      "range.txt", GetOptions{.range = ByteRange{.offset = 2, .length = 4}});
    REQUIRE(mid.is_ok());
    auto const& mid_data = mid.unwrap();
    CHECK_EQUAL(mid_data.bytes, "2345");
    CHECK_EQUAL(mid_data.info.size, uint64_t{10});
    // Open-ended range [7, EOF).
    auto tail
      = store.get("range.txt", GetOptions{.range = ByteRange{.offset = 7}});
    REQUIRE(tail.is_ok());
    CHECK_EQUAL(tail.unwrap().bytes, "789");
    CHECK_EQUAL(tail.unwrap().info.size, uint64_t{10});
    // Zero-length range.
    auto zero = store.get(
      "range.txt", GetOptions{.range = ByteRange{.offset = 3, .length = 0}});
    REQUIRE(zero.is_ok());
    CHECK(zero.unwrap().bytes.empty());
    // Out-of-bounds range.
    auto oob = store.get(
      "range.txt", GetOptions{.range = ByteRange{.offset = 20, .length = 5}});
    REQUIRE(oob.is_err());
    CHECK_EQUAL(oob.unwrap_err().kind, ErrorKind::invalid_argument);
    // if_none_match matching -> ErrorKind::not_modified.
    auto unchanged = store.get("range.txt", GetOptions{.if_none_match = tag});
    REQUIRE(unchanged.is_err());
    CHECK_EQUAL(unchanged.unwrap_err().kind, ErrorKind::not_modified);
    CHECK(not unchanged.unwrap_err().retryable);
    // if_none_match non-matching -> ObjectData.
    auto changed
      = store.get("range.txt", GetOptions{.if_none_match = Tag{"other-tag"}});
    REQUIRE(changed.is_ok());
    CHECK_EQUAL(changed.unwrap().bytes, "0123456789");
    // if_match matching & non-matching.
    auto matched = store.get("range.txt", GetOptions{.if_match = tag});
    REQUIRE(matched.is_ok());
    CHECK_EQUAL(matched.unwrap().bytes, "0123456789");
    auto mismatched
      = store.get("range.txt", GetOptions{.if_match = Tag{"stale-tag"}});
    REQUIRE(mismatched.is_err());
    CHECK_EQUAL(mismatched.unwrap_err().kind, ErrorKind::precondition_failed);
    // max_bytes exact boundary, exceeded, and UINT64_MAX overflow safety.
    auto exact = store.get("range.txt", GetOptions{.max_bytes = 10});
    REQUIRE(exact.is_ok());
    CHECK_EQUAL(exact.unwrap().bytes, "0123456789");
    auto too_big = store.get("range.txt", GetOptions{.max_bytes = 9});
    REQUIRE(too_big.is_err());
    CHECK_EQUAL(too_big.unwrap_err().kind, ErrorKind::limit_exceeded);
    auto max_u64 = store.get(
      "range.txt",
      GetOptions{.max_bytes = std::numeric_limits<uint64_t>::max()});
    REQUIRE(max_u64.is_ok());
    CHECK_EQUAL(max_u64.unwrap().bytes, "0123456789");
  }
  // 4. Streaming open_read with chunking, offset, if_match, and read_all max.
  {
    auto payload = std::string{"abcdefghijklmnopqrstuvwxyz"};
    auto put_res = store.put("stream.txt", std::string_view{payload});
    REQUIRE(put_res.is_ok());
    auto tag = *put_res.unwrap().tag;
    auto reader = store.open_read("stream.txt",
                                  ReadOptions{.offset = 5, .if_match = tag});
    REQUIRE(reader.is_ok());
    CHECK_EQUAL(reader.unwrap()->provider(), store.provider());
    auto collected = std::string{};
    auto chunk = std::array<std::byte, 4>{};
    while (true) {
      auto n = (*reader.unwrap()).read(chunk);
      REQUIRE(n.is_ok());
      if (n.unwrap() == 0) {
        break;
      }
      collected.append(reinterpret_cast<char const*>(chunk.data()), n.unwrap());
    }
    CHECK_EQUAL(collected, "fghijklmnopqrstuvwxyz");
    // Stale if_match on open_read.
    auto bad_match = store.open_read(
      "stream.txt", ReadOptions{.offset = 0, .if_match = Tag{"wrong"}});
    REQUIRE(bad_match.is_err());
    CHECK_EQUAL(bad_match.unwrap_err().kind, ErrorKind::precondition_failed);
    // read_all max_bytes check + UINT64_MAX overflow safety.
    auto reader2 = store.open_read("stream.txt");
    REQUIRE(reader2.is_ok());
    auto exceeded = reader2.unwrap()->read_all(uint64_t{10});
    REQUIRE(exceeded.is_err());
    CHECK_EQUAL(exceeded.unwrap_err().kind, ErrorKind::limit_exceeded);
    CHECK_EQUAL(exceeded.unwrap_err().provider, store.provider());
    auto reader3 = store.open_read("stream.txt");
    REQUIRE(reader3.is_ok());
    auto full
      = reader3.unwrap()->read_all(std::numeric_limits<uint64_t>::max());
    REQUIRE(full.is_ok());
    CHECK_EQUAL(full.unwrap(), payload);
  }
  // 5. Conditional puts: IfAbsent and IfMatch.
  {
    auto created = store.put("cond.txt", std::string_view{"v1"},
                             PutOptions{.condition = IfAbsent{}});
    REQUIRE(created.is_ok());
    auto t1 = *created.unwrap().tag;
    auto dup = store.put("cond.txt", std::string_view{"v2"},
                         PutOptions{.condition = IfAbsent{}});
    REQUIRE(dup.is_err());
    CHECK_EQUAL(dup.unwrap_err().kind, ErrorKind::already_exists);
    auto stale = store.put("cond.txt", std::string_view{"bad"},
                           PutOptions{.condition = IfMatch{.tag = Tag{"no"}}});
    REQUIRE(stale.is_err());
    CHECK_EQUAL(stale.unwrap_err().kind, ErrorKind::precondition_failed);
    auto updated = store.put("cond.txt", std::string_view{"v2"},
                             PutOptions{.condition = IfMatch{.tag = t1}});
    REQUIRE(updated.is_ok());
    auto t2 = *updated.unwrap().tag;
    CHECK(t2 != t1);
    auto late = store.put("cond.txt", std::string_view{"v3"},
                          PutOptions{.condition = IfMatch{.tag = t1}});
    REQUIRE(late.is_err());
    CHECK_EQUAL(late.unwrap_err().kind, ErrorKind::precondition_failed);
    auto missing_match = store.put("never-created.txt", std::string_view{"x"},
                                   PutOptions{.condition = IfMatch{.tag = t2}});
    REQUIRE(missing_match.is_err());
    CHECK_EQUAL(missing_match.unwrap_err().kind,
                ErrorKind::precondition_failed);
    auto verify = store.get("cond.txt");
    REQUIRE(verify.is_ok());
    CHECK_EQUAL(verify.unwrap().bytes, "v2");
  }
  // 6. Streaming open_write: commit, failed-writer sticky state, abort, drop.
  {
    auto writer = store.open_write(
      "written.txt", WriteOptions{.condition = IfAbsent{}, .part_size = 16});
    REQUIRE(writer.is_ok());
    auto& w = *writer.unwrap();
    CHECK_EQUAL(w.provider(), store.provider());
    CHECK(w.write(std::string_view{"hello, "}).is_ok());
    CHECK(w.write(std::string_view{"streaming "}).is_ok());
    CHECK(w.write(std::string_view{"storage world!"}).is_ok());
    auto before = store.head("written.txt");
    REQUIRE(before.is_err());
    CHECK_EQUAL(before.unwrap_err().kind, ErrorKind::not_found);
    auto committed = w.commit();
    REQUIRE(committed.is_ok());
    CHECK_EQUAL(committed.unwrap().size, uint64_t{31});
    auto got = store.get("written.txt");
    REQUIRE(got.is_ok());
    CHECK_EQUAL(got.unwrap().bytes, "hello, streaming storage world!");
    // Failed write marks writer permanently failed (only abort allowed).
    auto fail_w = store.open_write("failed-writer.txt");
    REQUIRE(fail_w.is_ok());
    auto cancel_src = folly::CancellationSource{};
    cancel_src.requestCancellation();
    auto failed = fail_w.unwrap()->write(std::string_view{"data"},
                                         CallOptions{.cancel_token
                                                     = cancel_src.getToken()});
    REQUIRE(failed.is_err());
    CHECK_EQUAL(failed.unwrap_err().kind, ErrorKind::cancelled);
    CHECK(fail_w.unwrap()->write(std::string_view{"retry"}).is_err());
    CHECK(fail_w.unwrap()->commit().is_err());
    CHECK(fail_w.unwrap()->abort().is_ok());
    // Dropping uncommitted writer MUST abort and NEVER finalize!
    {
      auto dropped_new
        = store.open_write("dropped-new.txt", WriteOptions{.part_size = 8});
      REQUIRE(dropped_new.is_ok());
      CHECK(dropped_new.unwrap()
              ->write(std::string_view{"this must never commit!"})
              .is_ok());
    }
    CHECK(store.head("dropped-new.txt").is_err());
    {
      auto dropped_overwrite
        = store.open_write("written.txt", WriteOptions{.part_size = 8});
      REQUIRE(dropped_overwrite.is_ok());
      CHECK(dropped_overwrite.unwrap()
              ->write(std::string_view{"corrupted uncommitted overwrite"})
              .is_ok());
    }
    auto preserved = store.get("written.txt");
    REQUIRE(preserved.is_ok());
    CHECK_EQUAL(preserved.unwrap().bytes, "hello, streaming storage world!");
  }
  // 7. Paged flat, delimiter listing, and empty directory-marker omission.
  {
    auto keys = std::vector<std::string>{
      "ls/a",    "ls/b",        "ls/d1/x",    "ls/d1/y",
      "ls/d2/z", "ls/d2/sub/w", "other/item",
    };
    for (auto const& k : keys) {
      REQUIRE(store.put(k, std::string_view{"x"}).is_ok());
    }
    // Zero-byte trailing-slash directory marker should be omitted by list.
    REQUIRE(store.put("ls/empty-dir/", std::string_view{""}).is_ok());
    auto flat = std::vector<std::string>{};
    auto token = Option<std::string>{None{}};
    auto pages = 0;
    while (true) {
      auto page = store.list(ListOptions{
        .prefix = "ls/",
        .max_keys = 2,
        .page_token = token,
      });
      REQUIRE(page.is_ok());
      ++pages;
      for (auto const& obj : page.unwrap().objects) {
        flat.push_back(obj.key);
      }
      if (not page.unwrap().next_page_token) {
        break;
      }
      token = page.unwrap().next_page_token;
      REQUIRE(pages < 20);
    }
    CHECK(pages >= 3);
    auto expected_flat = std::vector<std::string>{
      "ls/a", "ls/b", "ls/d1/x", "ls/d1/y", "ls/d2/sub/w", "ls/d2/z",
    };
    CHECK_EQUAL(flat, expected_flat);
    auto delim_objects = std::vector<std::string>{};
    auto delim_prefixes = std::vector<std::string>{};
    token = None{};
    pages = 0;
    while (true) {
      auto page = store.list(ListOptions{
        .prefix = "ls/",
        .delimiter = std::string{"/"},
        .max_keys = 1,
        .page_token = token,
      });
      REQUIRE(page.is_ok());
      ++pages;
      for (auto const& obj : page.unwrap().objects) {
        delim_objects.push_back(obj.key);
      }
      for (auto const& p : page.unwrap().common_prefixes) {
        delim_prefixes.push_back(p);
      }
      if (not page.unwrap().next_page_token) {
        break;
      }
      token = page.unwrap().next_page_token;
      REQUIRE(pages < 20);
    }
    CHECK_EQUAL(delim_objects, (std::vector<std::string>{"ls/a", "ls/b"}));
    CHECK_EQUAL(delim_prefixes, (std::vector<std::string>{"ls/d1/", "ls/d2/",
                                                          "ls/empty-dir/"}));
    auto all = store.list_all("ls/");
    REQUIRE(all.is_ok());
    CHECK_EQUAL(all.unwrap().size(), size_t{6});
    auto empty_page = store.list(ListOptions{.prefix = "ls/", .max_keys = 0});
    REQUIRE(empty_page.is_ok());
    CHECK(empty_page.unwrap().objects.empty());
    CHECK(not empty_page.unwrap().next_page_token.has_value());
  }
  // 8. Copy, remove, and remove_many.
  {
    REQUIRE(store.put("ops/src", std::string_view{"payload"}).is_ok());
    auto copied = store.copy("ops/src", "ops/dst");
    REQUIRE(copied.is_ok());
    CHECK_EQUAL(copied.unwrap().size, uint64_t{7});
    CHECK(store.head("ops/src").is_ok());
    auto dst_data = store.get("ops/dst");
    REQUIRE(dst_data.is_ok());
    CHECK_EQUAL(dst_data.unwrap().bytes, "payload");
    auto bad_copy = store.copy("ops/does-not-exist", "ops/x");
    REQUIRE(bad_copy.is_err());
    CHECK_EQUAL(bad_copy.unwrap_err().kind, ErrorKind::not_found);
    auto to_delete = std::vector<std::string>{
      "ops/src",
      "ops/dst",
      "ops/already-missing",
    };
    CHECK(store.remove_many(to_delete).is_ok());
    CHECK(store.head("ops/src").is_err());
    CHECK(store.head("ops/dst").is_err());
  }
  // 9. Pre-cancelled token and expired deadline are respected immediately.
  {
    auto src = folly::CancellationSource{};
    src.requestCancellation();
    auto cancelled_opts = CallOptions{.cancel_token = src.getToken()};
    auto h = store.head("range.txt", cancelled_opts);
    REQUIRE(h.is_err());
    CHECK_EQUAL(h.unwrap_err().kind, ErrorKind::cancelled);
    auto g = store.get("range.txt", {}, cancelled_opts);
    REQUIRE(g.is_err());
    CHECK_EQUAL(g.unwrap_err().kind, ErrorKind::cancelled);
    auto p = store.put("cancel.txt", std::string_view{"x"}, {}, cancelled_opts);
    REQUIRE(p.is_err());
    CHECK_EQUAL(p.unwrap_err().kind, ErrorKind::cancelled);
    auto l = store.list({}, cancelled_opts);
    REQUIRE(l.is_err());
    CHECK_EQUAL(l.unwrap_err().kind, ErrorKind::cancelled);
    auto r = store.remove("range.txt", cancelled_opts);
    REQUIRE(r.is_err());
    CHECK_EQUAL(r.unwrap_err().kind, ErrorKind::cancelled);
    auto expired_opts = CallOptions{
      .deadline
      = std::chrono::steady_clock::now() - std::chrono::milliseconds{10},
    };
    auto th = store.head("range.txt", expired_opts);
    REQUIRE(th.is_err());
    CHECK_EQUAL(th.unwrap_err().kind, ErrorKind::timeout);
    CHECK(th.unwrap_err().retryable);
    auto tp = store.put("timeout.txt", std::string_view{"x"}, {}, expired_opts);
    REQUIRE(tp.is_err());
    CHECK_EQUAL(tp.unwrap_err().kind, ErrorKind::timeout);
    CHECK(not tp.unwrap_err().maybe_applied);
  }
}

} // namespace tenzir::storage::test
