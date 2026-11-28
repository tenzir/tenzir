//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/delete_requests.hpp"

#include <tenzir/detail/narrow.hpp>
#include <tenzir/test/test.hpp>

#include <fmt/format.h>

#include <cstring>
#include <string>
#include <string_view>
#include <vector>

using namespace tenzir;
using namespace tenzir::plugins::loki;

namespace {

auto hex_to_bytes(std::string_view hex) -> std::vector<std::byte> {
  REQUIRE_EQUAL(hex.size() % 2, size_t{0});
  auto out = std::vector<std::byte>{};
  out.reserve(hex.size() / 2);
  auto nibble = [](char c) -> uint8_t {
    if (c >= '0' and c <= '9') {
      return static_cast<uint8_t>(c - '0');
    }
    if (c >= 'a' and c <= 'f') {
      return static_cast<uint8_t>(10 + c - 'a');
    }
    return static_cast<uint8_t>(10 + c - 'A');
  };
  for (auto i = size_t{0}; i < hex.size(); i += 2) {
    out.push_back(std::byte{
      static_cast<uint8_t>((nibble(hex[i]) << 4) | nibble(hex[i + 1]))});
  }
  return out;
}

auto put_le16(std::span<std::byte> dst, uint16_t v) -> void {
  dst[0] = std::byte{static_cast<uint8_t>(v & 0xffu)};
  dst[1] = std::byte{static_cast<uint8_t>((v >> 8) & 0xffu)};
}

auto put_le32(std::span<std::byte> dst, uint32_t v) -> void {
  dst[0] = std::byte{static_cast<uint8_t>(v & 0xffu)};
  dst[1] = std::byte{static_cast<uint8_t>((v >> 8) & 0xffu)};
  dst[2] = std::byte{static_cast<uint8_t>((v >> 16) & 0xffu)};
  dst[3] = std::byte{static_cast<uint8_t>((v >> 24) & 0xffu)};
}

auto put_le64(std::span<std::byte> dst, uint64_t v) -> void {
  put_le32(dst.subspan(0, 4), static_cast<uint32_t>(v & 0xffffffffu));
  put_le32(dst.subspan(4, 4), static_cast<uint32_t>(v >> 32));
}

auto fnv1a_64_test(std::span<std::byte const> data) -> uint64_t {
  auto h = uint64_t{14695981039346656037ULL};
  for (auto b : data) {
    h ^= std::to_integer<uint8_t>(b);
    h *= uint64_t{1099511628211ULL};
  }
  return h;
}

auto write_bolt_meta_page(std::span<std::byte> page, uint64_t pgid,
                          uint32_t page_size, uint64_t root_pgid,
                          uint64_t hwm_pgid, uint64_t txid) -> void {
  put_le64(page.subspan(0, 8), pgid);
  put_le16(page.subspan(8, 2), 0x04); // MetaPageFlag
  put_le16(page.subspan(10, 2), 0);
  put_le32(page.subspan(12, 4), 0);
  auto meta = page.subspan(16, 64);
  put_le32(meta.subspan(0, 4), 0xED0CDAEDu);
  put_le32(meta.subspan(4, 4), 2);
  put_le32(meta.subspan(8, 4), page_size);
  put_le32(meta.subspan(12, 4), 0);
  put_le64(meta.subspan(16, 8), root_pgid);
  put_le64(meta.subspan(24, 8), 0);
  put_le64(meta.subspan(32, 8), 0xffffffffffffffffULL);
  put_le64(meta.subspan(40, 8), hwm_pgid);
  put_le64(meta.subspan(48, 8), txid);
  put_le64(meta.subspan(56, 8), fnv1a_64_test(meta.subspan(0, 56)));
}

struct KvItem {
  std::string key;
  std::vector<std::byte> value;
  uint32_t flags = 0;
};

auto build_bolt_leaf_page(std::span<std::byte> page, uint64_t pgid,
                          std::vector<KvItem> const& items) -> size_t {
  put_le64(page.subspan(0, 8), pgid);
  put_le16(page.subspan(8, 2), 0x02); // LeafPageFlag
  put_le16(page.subspan(10, 2), detail::narrow<uint16_t>(items.size()));
  put_le32(page.subspan(12, 4), 0);
  auto data_cursor = size_t{16 + items.size() * 16};
  for (auto i = size_t{0}; i < items.size(); ++i) {
    auto elem_off = size_t{16 + i * 16};
    auto elem = page.subspan(elem_off, 16);
    put_le32(elem.subspan(0, 4), items[i].flags);
    put_le32(elem.subspan(4, 4),
             detail::narrow<uint32_t>(data_cursor - elem_off));
    put_le32(elem.subspan(8, 4), detail::narrow<uint32_t>(items[i].key.size()));
    put_le32(elem.subspan(12, 4),
             detail::narrow<uint32_t>(items[i].value.size()));
    std::memcpy(page.data() + data_cursor, items[i].key.data(),
                items[i].key.size());
    data_cursor += items[i].key.size();
    if (not items[i].value.empty()) {
      std::memcpy(page.data() + data_cursor, items[i].value.data(),
                  items[i].value.size());
      data_cursor += items[i].value.size();
    }
  }
  return data_cursor;
}

auto as_vec(std::string_view s) -> std::vector<std::byte> {
  auto const* ptr = reinterpret_cast<std::byte const*>(s.data());
  return std::vector<std::byte>{ptr, ptr + s.size()};
}

auto build_boltdb_delete_requests(bool inline_index_bucket)
  -> std::vector<std::byte> {
  constexpr auto page_size = uint32_t{4096};
  auto kvs = std::vector<KvItem>{
    // Single-shard processed request (seq 0 has no `:0` suffix).
    {.key = std::string("1\0team-a:req-single", 19),
     .value = as_vec("processed")},
    {.key = std::string("2:team-a:req-single\0", 20)
            + fmt::format("{:x}:{:x}:{:x}", 1'700'000'050'000LL,
                          1'700'000'000'000LL, 1'700'000'010'000LL),
     .value = as_vec(R"({app="nginx"})")},
    // Two-shard request: shard 0 processed, shard 1 received => merged status
    // must be "received" spanning [start0, end1].
    {.key = std::string("1\0team-b:req-sharded", 20),
     .value = as_vec("processed")},
    {.key = std::string("2:team-b:req-sharded\0", 21)
            + fmt::format("{:x}:{:x}:{:x}", 1'700'000'060'000LL,
                          1'700'000'000'000LL, 1'700'000'020'000LL),
     .value = as_vec(R"({env="prod"} |= "pii")")},
    {.key = std::string("1\0team-b:req-sharded:1", 22),
     .value = as_vec("received")},
    {.key = std::string("2:team-b:req-sharded:1\0", 23)
            + fmt::format("{:x}:{:x}:{:x}", 1'700'000'060'000LL,
                          1'700'000'020'000LL, 1'700'000'040'000LL),
     .value = as_vec(R"({env="prod"} |= "pii")")},
  };
  if (inline_index_bucket) {
    // Pages: 0 (meta txid 1), 1 (meta txid 2), 2 (root leaf with inline "index").
    auto db = std::vector<std::byte>(3 * page_size, std::byte{0});
    write_bolt_meta_page(std::span{db}.subspan(0, page_size), 0, page_size, 2,
                         3, 1);
    write_bolt_meta_page(std::span{db}.subspan(page_size, page_size), 1,
                         page_size, 2, 3, 2);
    auto inline_buf = std::vector<std::byte>(16 + 2048, std::byte{0});
    // InBucket{root=0, sequence=0} followed by inline leaf page.
    auto used = build_bolt_leaf_page(std::span{inline_buf}.subspan(16), 0, kvs);
    inline_buf.resize(16 + used);
    auto root_items = std::vector<KvItem>{
      {.key = "index", .value = std::move(inline_buf), .flags = 0x01},
    };
    build_bolt_leaf_page(std::span{db}.subspan(2 * page_size, page_size), 2,
                         root_items);
    return db;
  }
  // External B+tree for "index": root leaf (pg 2) -> branch (pg 3) -> leaves
  // (pg 4, 5).
  auto db = std::vector<std::byte>(6 * page_size, std::byte{0});
  write_bolt_meta_page(std::span{db}.subspan(0, page_size), 0, page_size, 2, 6,
                       5);
  write_bolt_meta_page(std::span{db}.subspan(page_size, page_size), 1,
                       page_size, 2, 6, 4);
  auto inbucket = std::vector<std::byte>(16, std::byte{0});
  put_le64(std::span{inbucket}.subspan(0, 8), 3); // root = page 3
  auto root_items = std::vector<KvItem>{
    {.key = "index", .value = std::move(inbucket), .flags = 0x01},
  };
  build_bolt_leaf_page(std::span{db}.subspan(2 * page_size, page_size), 2,
                       root_items);
  // Branch page 3 pointing to leaf pages 4 and 5.
  auto branch = std::span{db}.subspan(3 * page_size, page_size);
  put_le64(branch.subspan(0, 8), 3);
  put_le16(branch.subspan(8, 2), 0x01); // BranchPageFlag
  put_le16(branch.subspan(10, 2), 2);
  put_le32(branch.subspan(12, 4), 0);
  // Child 0 -> pgid 4, Child 1 -> pgid 5.
  put_le32(branch.subspan(16, 4), 32);
  put_le32(branch.subspan(20, 4), 1);
  put_le64(branch.subspan(24, 8), 4);
  put_le32(branch.subspan(32, 4), 17);
  put_le32(branch.subspan(36, 4), 1);
  put_le64(branch.subspan(40, 8), 5);
  branch[48] = std::byte{'1'};
  branch[49] = std::byte{'2'};
  auto first_half = std::vector<KvItem>{kvs.begin(), kvs.begin() + 3};
  auto second_half = std::vector<KvItem>{kvs.begin() + 3, kvs.end()};
  build_bolt_leaf_page(std::span{db}.subspan(4 * page_size, page_size), 4,
                       first_half);
  build_bolt_leaf_page(std::span{db}.subspan(5 * page_size, page_size), 5,
                       second_half);
  return db;
}

} // namespace

TEST("parse real gzipped SQLite 3 delete_requests database with overflow "
     "page") {
  // Real SQLite 3 DB (page_size=512, 3 rows including 700-byte overflow query)
  // compressed with gzip.
  auto const gz = hex_to_bytes(
    "1f8b08000000000002ffed534f6bd440147f2f7175b352e845420f0b43a0a868b57ff01870"
    "6d2314635bd714ec294e9b691bc826d99949bb655d90524f3de8c5bb9fc2af50c4835f408f"
    "f5e6598fce44b25b61d1a3a8fdc1bcf766de9b97fcde7bf3f8911f4b46b633dea1922c8001"
    "887097100065025c801170ccfe7730e0d6ebf713f84d1905408127e5e9e12a5eb29b4d3cea"
    "4aba9930ceba05135254da586c7badc02341eb9eef91ea945c6b901f882312784f02b2d65e"
    "7ed86a6f9007dec6cdca5708c6c32a606555ad75df1f7ab738a39245a1a2babc32ce9f75f2"
    "848d22860e212997a18c3b6cfc459646bff0ca4cd22414bb9447627c44ceb32d2684faf099"
    "a825ef7e6bdd0fc8ec304c55821ffcccad745dbf6d5cb4179b08711ab19ee826aaa7212d64"
    "56eec3aa84e15c6599aa0b75dd8a09b54c38027c87874afd11bc10e6e5e9a91ad46a56fdf8"
    "8afac5996c8ff1ed24db978c766636f1f8c3e737cf953cdd056d9fbcea4bbae33abdbf1efa"
    "457946c39eaa295896abb9cf97a4a926da7eaae541aea9bf255a7e9aedb374cf75d4bc44ce"
    "803c738923989a6ae9dc419d46d510adab3acddc28cd8db561ed4e5f4e1a7d9ae7ae93eec4"
    "69cf193474fff123e057fca2d439fe214c9ad378f6359996699707f346ddb4ad724a745cef"
    "1cff299cc177b6ca4a1300080000");
  auto parsed = parse_delete_requests_auto(gz, true);
  REQUIRE(parsed.is_ok());
  auto const& reqs = parsed.unwrap().requests;
  REQUIRE_EQUAL(reqs.size(), size_t{3});
  // Row 0: req-1 (team-a, 1 of 2 shards processed -> "50% Complete").
  CHECK_EQUAL(reqs[0].request_id, "req-1");
  CHECK_EQUAL(reqs[0].tenant, "team-a");
  CHECK_EQUAL(reqs[0].status, "50% Complete");
  CHECK_EQUAL(reqs[0].query, R"({app="nginx"})");
  CHECK(not reqs[0].has_line_filter);
  CHECK(reqs[0].is_exact());
  auto lbl_match = std::vector<Label>{{.name = "app", .value = "nginx"}};
  CHECK(reqs[0].matches_stream("team-a", lbl_match));
  CHECK(not reqs[0].matches_stream("team-b", lbl_match));
  CHECK(reqs[0].matches_timestamp(1'700'000'005'000'000'000LL));
  CHECK(not reqs[0].matches_timestamp(1'700'000'015'000'000'000LL));
  // Row 1: req-2 (team-a, processed, supported `|= "secret"` line filter ->
  // evaluated exactly with 0 warnings!).
  CHECK_EQUAL(reqs[1].request_id, "req-2");
  CHECK_EQUAL(reqs[1].status, "processed");
  CHECK(reqs[1].has_line_filter);
  CHECK(reqs[1].is_exact());
  CHECK(reqs[1].matches_line("token=secret value"));
  CHECK(not reqs[1].matches_line("public line"));
  CHECK(parsed.unwrap().warnings.empty());
  // Row 2: req-overflow (team-b, 700-byte overflow payload decoded intact).
  CHECK_EQUAL(reqs[2].request_id, "req-overflow");
  CHECK_EQUAL(reqs[2].tenant, "team-b");
  CHECK_EQUAL(reqs[2].status, "received");
  CHECK_EQUAL(reqs[2].query, "{tag=\"" + std::string(700, 'x') + "\"}");
}

TEST("parse BoltDB delete_requests with inline and external B+tree buckets") {
  for (auto inline_bucket : {true, false}) {
    auto db = build_boltdb_delete_requests(inline_bucket);
    auto parsed = parse_delete_requests_auto(db, true);
    REQUIRE(parsed.is_ok());
    auto const& reqs = parsed.unwrap().requests;
    REQUIRE_EQUAL(reqs.size(), size_t{2});
    // req-single (team-a, processed).
    CHECK_EQUAL(reqs[0].request_id, "req-single");
    CHECK_EQUAL(reqs[0].tenant, "team-a");
    CHECK_EQUAL(reqs[0].status, "processed");
    CHECK_EQUAL(reqs[0].start_ms, 1'700'000'000'000LL);
    CHECK_EQUAL(reqs[0].end_ms, 1'700'000'010'000LL);
    // req-sharded (team-b, 1 of 2 shards processed -> "50% Complete", end=40s).
    CHECK_EQUAL(reqs[1].request_id, "req-sharded");
    CHECK_EQUAL(reqs[1].tenant, "team-b");
    CHECK_EQUAL(reqs[1].status, "50% Complete");
    CHECK_EQUAL(reqs[1].start_ms, 1'700'000'000'000LL);
    CHECK_EQUAL(reqs[1].end_ms, 1'700'000'040'000LL);
    CHECK(reqs[1].has_line_filter);
    CHECK(reqs[1].is_exact());
    CHECK(reqs[1].matches_line("user=pii"));
    CHECK(not reqs[1].matches_line("user=anon"));
    // Corrupt both meta page checksums: verify=true fails, verify=false recovers.
    auto bad_crc = db;
    bad_crc[16 + 56] ^= std::byte{0x01};
    bad_crc[4096 + 16 + 56] ^= std::byte{0x01};
    CHECK(parse_delete_requests_boltdb(bad_crc, true).is_err());
    CHECK(parse_delete_requests_boltdb(bad_crc, false).is_ok());
  }
  // Crafted BoltDB with overflowing root_pgid must return error, not panic/UB.
  {
    auto bad = build_boltdb_delete_requests(true);
    // Set root_pgid = UINT64_MAX / 2 on both meta pages and skip checksum check.
    put_le64(std::span{bad}.subspan(16 + 16, 8),
             std::numeric_limits<uint64_t>::max() / 2);
    put_le64(std::span{bad}.subspan(4096 + 16 + 16, 8),
             std::numeric_limits<uint64_t>::max() / 2);
    CHECK(parse_delete_requests_boltdb(bad, false).is_err());
  }
  // BoltDB page whose `page_id < high_water_pgid` but
  // `page_id + overflow >= high_water_pgid` must be rejected even when the
  // backing file is large enough.
  {
    auto db = build_boltdb_delete_requests(true);
    // Append an extra zero page so file has 4 pages while meta.high_water_pgid
    // stays 3, and set page 2's overflow = 1 (extent [2, 3] >= hwm 3).
    db.resize(4 * 4096, std::byte{0});
    put_le32(std::span{db}.subspan(2 * 4096 + 12, 4), 1);
    auto res = parse_delete_requests_boltdb(db, true);
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().find("high-water") != std::string::npos);
  }
  // Incomplete BoltDB delete-request shard (status without details, or details
  // without status) must fail closed rather than silently skipping the shard.
  {
    auto const page_size = size_t{4096};
    auto to_bytes = [](std::string_view s) {
      auto v = std::vector<std::byte>(s.size());
      std::memcpy(v.data(), s.data(), s.size());
      return v;
    };
    auto build_single_kv = [&](std::vector<KvItem> const& kvs) {
      auto db = std::vector<std::byte>(3 * page_size, std::byte{0});
      write_bolt_meta_page(std::span{db}.subspan(0, page_size), 0, page_size, 2,
                           3, 1);
      write_bolt_meta_page(std::span{db}.subspan(page_size, page_size), 1,
                           page_size, 2, 3, 2);
      auto inline_buf = std::vector<std::byte>(page_size - 64, std::byte{0});
      put_le64(std::span{inline_buf}.subspan(0, 8), 0);
      put_le64(std::span{inline_buf}.subspan(8, 8), 0);
      auto leaf_sz
        = build_bolt_leaf_page(std::span{inline_buf}.subspan(16), 0, kvs);
      inline_buf.resize(16 + leaf_sz);
      auto root_kvs = std::vector<KvItem>{
        {.key = "index", .value = inline_buf, .flags = 0x01},
      };
      build_bolt_leaf_page(std::span{db}.subspan(2 * page_size, page_size), 2,
                           root_kvs);
      return db;
    };
    // Status entry only, missing `2:...` details shard.
    auto status_only = build_single_kv({
      {.key = std::string{"1\0team-a:req-orphan", 19},
       .value = to_bytes("received"),
       .flags = 0},
    });
    auto r1 = parse_delete_requests_boltdb(status_only, true);
    REQUIRE(r1.is_err());
    CHECK(r1.unwrap_err().find("incomplete") != std::string::npos);
    // Details entry only, missing `1\0...` status shard.
    auto details_only = build_single_kv({
      {.key = std::string{"2:team-a:req-orphan\0"
                          "18bcfe70000:18bcfe56800:18bcfe58f10",
                          55},
       .value = to_bytes(R"({app="nginx"})"),
       .flags = 0},
    });
    auto r2 = parse_delete_requests_boltdb(details_only, true);
    REQUIRE(r2.is_err());
    CHECK(r2.unwrap_err().find("incomplete") != std::string::npos);
  }
  // SQLite record with dense NULL columns charges per-column fixed overhead
  // before allocating the column vector.
  {
    auto const page_size = size_t{512};
    auto db = std::vector<std::byte>(page_size, std::byte{0});
    auto const magic = std::string_view{"SQLite format 3\0", 16};
    std::memcpy(db.data(), magic.data(), 16);
    db[16] = std::byte{0x02}; // page_size = 512
    db[17] = std::byte{0x00};
    // Page 1 B-tree leaf table header starts at offset 100.
    db[100] = std::byte{0x0d}; // leaf table
    db[103] = std::byte{0x00};
    db[104] = std::byte{0x01}; // 1 cell
    // Cell placed at offset 120: payload_size=120, rowid=1, header_len=120,
    // followed by 119 serial_type=0 (NULL) columns.
    db[108] = std::byte{0x00};
    db[109] = std::byte{120}; // cell pointer -> 120
    db[120] = std::byte{120}; // payload_size varint = 120
    db[121] = std::byte{1};   // rowid varint = 1
    db[122] = std::byte{120}; // record header_len varint = 120
    // Remaining 119 bytes are already 0 (serial_type = 0 = NULL).
    // 119 * (sizeof(uint64_t) + sizeof(SqliteValue)) > 1024 bytes!
    auto tight
      = parse_delete_requests_sqlite(db, /*max_uncompressed_bytes=*/1024);
    REQUIRE(tight.is_err());
    CHECK(tight.unwrap_err().find("exceeds maximum decoded size")
          != std::string::npos);
  }
  // Valid SQLite 3 database missing required `requests` table must fail closed.
  {
    auto const no_requests_gz = hex_to_bytes(
      "1f8b08000000000002ff0b0ef4c92c495548cb2fca4d2c51306660626064647050506060"
      "6060046226060400f159d0f884002383ded4d3bc2006e36106201a05d407d68c6ce2f2f2"
      "8cee25894939a9a57945a9398925a9297006937390ab6388ab4288a3938fab025c58a342"
      "c1d32f4413143728b13c0a46140000b46ebbf300040000");
    auto res = parse_delete_requests_auto(no_requests_gz, true);
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().find("missing required `requests` table")
          != std::string::npos);
  }
  // Valid BoltDB database missing required `index` bucket must fail closed.
  {
    auto const page_size = size_t{4096};
    auto db = std::vector<std::byte>(3 * page_size, std::byte{0});
    write_bolt_meta_page(std::span{db}.subspan(0, page_size), 0, page_size, 2,
                         3, 1);
    write_bolt_meta_page(std::span{db}.subspan(page_size, page_size), 1,
                         page_size, 2, 3, 2);
    auto inline_buf = std::vector<std::byte>(32, std::byte{0});
    auto root_kvs = std::vector<KvItem>{
      {.key = "unrelated", .value = inline_buf, .flags = 0x01},
    };
    build_bolt_leaf_page(std::span{db}.subspan(2 * page_size, page_size), 2,
                         root_kvs);
    auto res = parse_delete_requests_boltdb(db, true);
    REQUIRE(res.is_err());
    CHECK(res.unwrap_err().find("missing required `index` bucket")
          != std::string::npos);
  }
  // Out-of-range delete timestamp bounds (overflowing `ms * 1'000'000`) must
  // fail closed during SQLite and BoltDB request loading, and direct
  // `matches_timestamp` evaluation must preserve exact interval semantics.
  {
    auto const huge_end_sqlite_gz = hex_to_bytes(
      "1f8b08000000000002ffed524b4b0331109e6c7db4959e8b8785d08b0ad6073d0bd6ba85"
      "e25ab56ec19e96d88dedc2be9a64a12256106f9efd4d1e7af057f80f3c78d37435d44ac5"
      "b3d88f0999996f4298f9e6f4c47405c51721f389c025d00021d8c51840ba00291803c933"
      "f72dfe0d1a6c3c0c73e8553a0380017a9ca46fab6831afebe8ce16e4dca38cf662ca0557"
      "b756691865cbc05679cf34b0cae2d52c4ee03ad832ce2c7cdca81d961b2d7c60b4d63fa9"
      "9853662bbe7e244fd33415d9669408ead8b2e15a7d0a1dfa9147c7052acf0561c216ae4f"
      "a73ea381f3332942413c9b770973f8d48288856dcab9fcf44bd1be512d374d0b6fa92a39"
      "007639d954c2ac6d6a0bf98a8ec00d1cdae73d4f6a6a935884496cabc9d9dbca1be99a1e"
      "29901b098986206d86bf8d12caeacbf3905ec8a457a4cec56edc915b4cfc2241f74fcf5d"
      "b879fbc01589a29d42d071837ee13a9be8ff02d266f827584ae919b520efbdab39b70006"
      "0000");
    auto sq_res = parse_delete_requests_auto(huge_end_sqlite_gz, true);
    REQUIRE(sq_res.is_err());
    CHECK(sq_res.unwrap_err().find("out-of-range timestamp bounds")
          != std::string::npos);
    // BoltDB with end_ms = 0x7fffffffffffffff (INT64_MAX) also fails closed.
    auto const page_size = size_t{4096};
    auto to_bytes = [](std::string_view s) {
      auto v = std::vector<std::byte>(s.size());
      std::memcpy(v.data(), s.data(), s.size());
      return v;
    };
    auto db = std::vector<std::byte>(3 * page_size, std::byte{0});
    write_bolt_meta_page(std::span{db}.subspan(0, page_size), 0, page_size, 2,
                         3, 1);
    write_bolt_meta_page(std::span{db}.subspan(page_size, page_size), 1,
                         page_size, 2, 3, 2);
    auto inline_buf = std::vector<std::byte>(page_size - 64, std::byte{0});
    put_le64(std::span{inline_buf}.subspan(0, 8), 0);
    put_le64(std::span{inline_buf}.subspan(8, 8), 0);
    auto kvs = std::vector<KvItem>{
      {.key = std::string{"1\0team-a:req-huge", 17},
       .value = to_bytes("received"),
       .flags = 0},
      {.key = std::string{"2:team-a:req-huge\0"
                          "18bcfe70000:0:7fffffffffffffff",
                          48},
       .value = to_bytes(R"({app="nginx"})"),
       .flags = 0},
    };
    auto leaf_sz
      = build_bolt_leaf_page(std::span{inline_buf}.subspan(16), 0, kvs);
    inline_buf.resize(16 + leaf_sz);
    auto root_kvs = std::vector<KvItem>{
      {.key = "index", .value = inline_buf, .flags = 0x01},
    };
    build_bolt_leaf_page(std::span{db}.subspan(2 * page_size, page_size), 2,
                         root_kvs);
    auto bolt_res = parse_delete_requests_boltdb(db, true);
    REQUIRE(bolt_res.is_err());
    CHECK(bolt_res.unwrap_err().find("out-of-range timestamp bounds")
          != std::string::npos);
    // Exact interval semantics on DeleteRequest::matches_timestamp.
    auto req = DeleteRequest{
      .start_ms = 0,
      .end_ms = std::numeric_limits<int64_t>::max(),
    };
    CHECK(req.matches_timestamp(1'700'000'000'000'000'000LL));
    CHECK(not req.matches_timestamp(-1));
    auto full = DeleteRequest{
      .start_ms = std::numeric_limits<int64_t>::min(),
      .end_ms = std::numeric_limits<int64_t>::max(),
    };
    CHECK(full.matches_timestamp(std::numeric_limits<int64_t>::min()));
    CHECK(full.matches_timestamp(0));
    CHECK(full.matches_timestamp(std::numeric_limits<int64_t>::max()));
    auto after_max = DeleteRequest{
      .start_ms = std::numeric_limits<int64_t>::max(),
      .end_ms = std::numeric_limits<int64_t>::max(),
    };
    CHECK(not after_max.matches_timestamp(std::numeric_limits<int64_t>::max()));
  }
  // Inverted delete timestamp intervals (`start_ms > end_ms`) must fail closed
  // during both SQLite and BoltDB request loading.
  {
    auto const inverted_sqlite_gz = hex_to_bytes(
      "1f8b08000000000002ff0b0ef4c92c495548cb2fca4d2c51306660626064647050506060"
      "0032191898191080118859d0f884001383ded4d3bc8c3f808c3a06863ac6e3a8d24d6e8c"
      "ece2b2b28c2df125894939a945a985a5a9c525c5309ac939c8d531c45521c4d1c9c75501"
      "26aaa0c1a5000699290a21ae11210a01419ebe8e41910adeae913a50a9d2e2d4a27898bc"
      "9f3f1087faf8c024938b52134b5253e2811ef6f4c3229d9f5b90938a5000132f2e492c2a"
      "892fc9cc4dc5aa2d352f05b764497e49624e7c714662514a3156050545f9c9a9c5c5404b"
      "9114b9b8ba3986fa842818c0540103a0a812d55360194d7d26367167594686ccbc94d48a"
      "e2c21c609cc6279696e483f9f1b0908b3784b140f1ca018a015e5044329e6000a2513084"
      "81192397b4242b032b2b27873a30927533f3ca4a521373751319bbcf3fcd600091db1440"
      "64bf4075624181ad525e7a665e85522d1738febf3200d1281829808b599a139a480059e8"
      "83d800060000");
    auto sq_inv = parse_delete_requests_auto(inverted_sqlite_gz, true);
    REQUIRE(sq_inv.is_err());
    CHECK(sq_inv.unwrap_err().find("inverted timestamp bounds")
          != std::string::npos);
    // BoltDB with start_ms = 0x18bcfe5b620 > end_ms = 0x18bcfe56800.
    auto const page_size = size_t{4096};
    auto to_bytes = [](std::string_view s) {
      auto v = std::vector<std::byte>(s.size());
      std::memcpy(v.data(), s.data(), s.size());
      return v;
    };
    auto db = std::vector<std::byte>(3 * page_size, std::byte{0});
    write_bolt_meta_page(std::span{db}.subspan(0, page_size), 0, page_size, 2,
                         3, 1);
    write_bolt_meta_page(std::span{db}.subspan(page_size, page_size), 1,
                         page_size, 2, 3, 2);
    auto inline_buf = std::vector<std::byte>(page_size - 64, std::byte{0});
    put_le64(std::span{inline_buf}.subspan(0, 8), 0);
    put_le64(std::span{inline_buf}.subspan(8, 8), 0);
    auto kvs = std::vector<KvItem>{
      {.key = std::string{"1\0team-a:req-inv", 16},
       .value = to_bytes("received"),
       .flags = 0},
      {.key = std::string{"2:team-a:req-inv\0"
                          "18bcfe70000:18bcfe5b620:18bcfe56800",
                          52},
       .value = to_bytes(R"({app="nginx"})"),
       .flags = 0},
    };
    auto leaf_sz
      = build_bolt_leaf_page(std::span{inline_buf}.subspan(16), 0, kvs);
    inline_buf.resize(16 + leaf_sz);
    auto root_kvs = std::vector<KvItem>{
      {.key = "index", .value = inline_buf, .flags = 0x01},
    };
    build_bolt_leaf_page(std::span{db}.subspan(2 * page_size, page_size), 2,
                         root_kvs);
    auto bolt_inv = parse_delete_requests_boltdb(db, true);
    REQUIRE(bolt_inv.is_err());
    CHECK(bolt_inv.unwrap_err().find("inverted timestamp bounds")
          != std::string::npos);
  }
  // SQLite WAL-mode databases (header format write/read version == 2) must be
  // rejected so `deletes="apply"` fails closed instead of silently missing
  // uncheckpointed delete requests stored in a sidecar `-wal` file.
  {
    auto const page_size = size_t{512};
    auto make_wal_db = [&](uint8_t write_ver, uint8_t read_ver) {
      auto db = std::vector<std::byte>(page_size, std::byte{0});
      auto const magic = std::string_view{"SQLite format 3\0", 16};
      std::memcpy(db.data(), magic.data(), 16);
      db[16] = std::byte{0x02}; // page_size = 512
      db[17] = std::byte{0x00};
      db[18] = std::byte{write_ver};
      db[19] = std::byte{read_ver};
      return db;
    };
    auto wal_both = parse_delete_requests_sqlite(make_wal_db(2, 2));
    REQUIRE(wal_both.is_err());
    CHECK(wal_both.unwrap_err().find("WAL journal mode") != std::string::npos);
    auto wal_write = parse_delete_requests_sqlite(make_wal_db(2, 1));
    REQUIRE(wal_write.is_err());
    CHECK(wal_write.unwrap_err().find("WAL journal mode") != std::string::npos);
    auto wal_read = parse_delete_requests_sqlite(make_wal_db(1, 2));
    REQUIRE(wal_read.is_err());
    CHECK(wal_read.unwrap_err().find("WAL journal mode") != std::string::npos);
  }
}
