//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/delete_requests.hpp"

#include <tenzir/checked_math.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/variant.hpp>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cstring>
#include <limits>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace tenzir::plugins::loki {

namespace {

constexpr auto sqlite_magic = std::string_view{"SQLite format 3\0", 16};
constexpr auto sqlite_header_size = size_t{100};
constexpr auto sqlite_interior_table_page = uint8_t{0x05};
constexpr auto sqlite_leaf_table_page = uint8_t{0x0d};
constexpr auto max_btree_depth = size_t{64};
constexpr auto max_overflow_pages = size_t{1024};
constexpr auto max_visited_pages_cap = size_t{262'144};

constexpr auto boltdb_magic = uint32_t{0xED0CDAEDu};
constexpr auto boltdb_version = uint32_t{2};
constexpr auto boltdb_page_header_size = size_t{16};
constexpr auto boltdb_meta_size = size_t{64};
constexpr auto boltdb_branch_flag = uint16_t{0x01};
constexpr auto boltdb_leaf_flag = uint16_t{0x02};
constexpr auto boltdb_meta_flag = uint16_t{0x04};
constexpr auto boltdb_bucket_leaf_flag = uint32_t{0x01};
constexpr auto boltdb_inbucket_size = size_t{16};

auto to_u8(std::byte b) noexcept -> uint8_t {
  return std::to_integer<uint8_t>(b);
}

auto read_be16(std::span<std::byte const> b) noexcept -> uint16_t {
  return static_cast<uint16_t>((uint16_t{to_u8(b[0])} << 8)
                               | uint16_t{to_u8(b[1])});
}

auto read_be32(std::span<std::byte const> b) noexcept -> uint32_t {
  return (uint32_t{to_u8(b[0])} << 24) | (uint32_t{to_u8(b[1])} << 16)
         | (uint32_t{to_u8(b[2])} << 8) | uint32_t{to_u8(b[3])};
}

auto read_le16(std::span<std::byte const> b) noexcept -> uint16_t {
  return static_cast<uint16_t>(uint16_t{to_u8(b[0])}
                               | (uint16_t{to_u8(b[1])} << 8));
}

auto read_le32(std::span<std::byte const> b) noexcept -> uint32_t {
  return uint32_t{to_u8(b[0])} | (uint32_t{to_u8(b[1])} << 8)
         | (uint32_t{to_u8(b[2])} << 16) | (uint32_t{to_u8(b[3])} << 24);
}

auto read_le64(std::span<std::byte const> b) noexcept -> uint64_t {
  return uint64_t{read_le32(b)} | (uint64_t{read_le32(b.subspan(4))} << 32);
}

auto fnv1a_64(std::span<std::byte const> data) noexcept -> uint64_t {
  auto h = uint64_t{14695981039346656037ULL};
  for (auto b : data) {
    h ^= to_u8(b);
    h *= uint64_t{1099511628211ULL};
  }
  return h;
}

auto to_lower_ascii(std::string_view text) -> std::string {
  auto out = std::string{};
  out.reserve(text.size());
  for (auto c : text) {
    out.push_back(
      static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return out;
}

/// Formats delete-request progress status identically to Loki's
/// `deleteRequestStatus(processed, total)`.
auto format_delete_status(int64_t processed, int64_t total) -> std::string {
  if (processed <= 0) {
    return "received";
  }
  if (total <= 0 or processed >= total) {
    return "processed";
  }
  auto pct = static_cast<int>(
    (static_cast<double>(processed) / static_cast<double>(total)) * 100.0);
  return fmt::format("{}% Complete", pct);
}

auto compile_request_selector(DeleteRequest& req,
                              std::vector<std::string>& warnings) -> void {
  auto parsed = parse_stream_selector(req.query, true);
  if (not parsed) {
    req.parse_error = parsed.unwrap_err();
    warnings.push_back(
      fmt::format("delete request `{}` for tenant `{}` has unsupported query "
                  "`{}`: {}",
                  req.request_id, req.tenant, req.query, req.parse_error));
    return;
  }
  req.has_line_filter = parsed.unwrap().has_line_filter;
  req.has_unsupported_pipeline = parsed.unwrap().has_unsupported_pipeline;
  if (req.has_unsupported_pipeline) {
    warnings.push_back(fmt::format(
      "delete request `{}` for tenant `{}` includes an unsupported "
      "LogQL pipeline stage (`{}`); evaluating stream selector and "
      "leading line filters only",
      req.request_id, req.tenant, parsed.unwrap().trailing_pipeline));
  }
  req.selector = std::move(parsed).unwrap();
}

// -- Clean-room read-only SQLite 3 parser -------------------------------------

using SqliteValue = variant<std::monostate, int64_t, double, std::string>;

auto read_sqlite_varint(std::span<std::byte const> data, size_t& pos)
  -> Result<uint64_t, std::string> {
  auto value = uint64_t{0};
  for (auto i = size_t{0}; i < 9; ++i) {
    if (pos >= data.size()) {
      return Err{std::string{"truncated SQLite varint"}};
    }
    auto byte = to_u8(data[pos++]);
    if (i == 8) {
      value = (value << 8) | byte;
      return value;
    }
    value = (value << 7) | (byte & 0x7fu);
    if ((byte & 0x80u) == 0) {
      return value;
    }
  }
  TENZIR_UNREACHABLE();
}

auto read_signed_be_int(std::span<std::byte const> bytes) noexcept -> int64_t {
  TENZIR_ASSERT(not bytes.empty() and bytes.size() <= 8);
  auto val = uint64_t{0};
  if ((to_u8(bytes[0]) & 0x80u) != 0) {
    val = ~uint64_t{0};
  }
  for (auto b : bytes) {
    val = (val << 8) | to_u8(b);
  }
  return static_cast<int64_t>(val);
}

auto decode_sqlite_record(std::span<std::byte const> payload,
                          size_t& decoded_budget)
  -> Result<std::vector<SqliteValue>, std::string> {
  auto charge = [&](size_t bytes) -> Result<void, std::string> {
    if (bytes > decoded_budget) {
      return Err{std::string{"SQLite database exceeds maximum decoded size"}};
    }
    decoded_budget -= bytes;
    return {};
  };
  auto pos = size_t{0};
  TRY(auto header_len_u64, read_sqlite_varint(payload, pos));
  if (header_len_u64 > payload.size() or header_len_u64 < pos) {
    return Err{fmt::format("invalid SQLite record header length {} (payload "
                           "size {})",
                           header_len_u64, payload.size())};
  }
  auto header_end = detail::narrow<size_t>(header_len_u64);
  auto serial_types = std::vector<uint64_t>{};
  while (pos < header_end) {
    TRY(auto st, read_sqlite_varint(payload, pos));
    // Charge fixed per-column storage (serial_type + SqliteValue variant)
    // before allocating the values vector so dense 1-byte NULL columns cannot
    // amplify heap usage.
    TRY(charge(sizeof(uint64_t) + sizeof(SqliteValue)));
    serial_types.push_back(st);
  }
  if (pos != header_end) {
    return Err{std::string{"SQLite record header varints overran header size"}};
  }
  auto values = std::vector<SqliteValue>{};
  values.reserve(serial_types.size());
  auto body_pos = header_end;
  auto take = [&](size_t n) -> Result<std::span<std::byte const>, std::string> {
    if (n > payload.size() - body_pos) {
      return Err{std::string{"truncated SQLite record body"}};
    }
    auto slice = payload.subspan(body_pos, n);
    body_pos += n;
    return slice;
  };
  for (auto st : serial_types) {
    if (st == 0) {
      values.emplace_back(std::monostate{});
    } else if (st == 1) {
      TRY(auto s, take(1));
      values.emplace_back(read_signed_be_int(s));
    } else if (st == 2) {
      TRY(auto s, take(2));
      values.emplace_back(read_signed_be_int(s));
    } else if (st == 3) {
      TRY(auto s, take(3));
      values.emplace_back(read_signed_be_int(s));
    } else if (st == 4) {
      TRY(auto s, take(4));
      values.emplace_back(read_signed_be_int(s));
    } else if (st == 5) {
      TRY(auto s, take(6));
      values.emplace_back(read_signed_be_int(s));
    } else if (st == 6) {
      TRY(auto s, take(8));
      values.emplace_back(read_signed_be_int(s));
    } else if (st == 7) {
      TRY(auto s, take(8));
      auto bits = static_cast<uint64_t>(read_signed_be_int(s));
      auto d = double{0.0};
      std::memcpy(&d, &bits, sizeof(d));
      values.emplace_back(d);
    } else if (st == 8) {
      values.emplace_back(int64_t{0});
    } else if (st == 9) {
      values.emplace_back(int64_t{1});
    } else if (st == 10 or st == 11) {
      return Err{fmt::format("reserved SQLite serial type {}", st)};
    } else {
      auto len_u64 = (st % 2 == 0) ? ((st - 12) / 2) : ((st - 13) / 2);
      if (len_u64 > payload.size() - body_pos) {
        return Err{std::string{"SQLite record blob/text exceeds payload"}};
      }
      auto len = detail::narrow<size_t>(len_u64);
      TRY(charge(len));
      TRY(auto s, take(len));
      values.emplace_back(
        std::string{reinterpret_cast<char const*>(s.data()), s.size()});
    }
  }
  return values;
}

class SqliteReader {
public:
  static auto open(std::span<std::byte const> data, size_t max_decoded_bytes)
    -> Result<SqliteReader, std::string> {
    if (data.size() < sqlite_header_size) {
      return Err{std::string{"SQLite database too short for 100-byte header"}};
    }
    auto magic = std::string_view{reinterpret_cast<char const*>(data.data()),
                                  sqlite_magic.size()};
    if (magic != sqlite_magic) {
      return Err{std::string{"invalid SQLite 3 database header magic"}};
    }
    auto write_version = to_u8(data[18]);
    auto read_version = to_u8(data[19]);
    if (write_version == 2 or read_version == 2) {
      return Err{std::string{
        "SQLite delete-requests database uses WAL journal mode, which may "
        "omit uncheckpointed delete requests from a separate `-wal` file"}};
    }
    auto raw_page_size = read_be16(data.subspan(16, 2));
    auto page_size = raw_page_size == 1 ? size_t{65536} : size_t{raw_page_size};
    if (page_size < 512 or page_size > 65536
        or (page_size & (page_size - 1)) != 0) {
      return Err{fmt::format("invalid SQLite page size {}", page_size)};
    }
    auto reserved = size_t{to_u8(data[20])};
    if (reserved >= page_size or page_size - reserved < 480) {
      return Err{
        fmt::format("invalid SQLite reserved page space {}", reserved)};
    }
    if (data.size() < page_size) {
      return Err{std::string{"SQLite database shorter than one page"}};
    }
    return SqliteReader{data, page_size, page_size - reserved,
                        max_decoded_bytes};
  }

  auto scan_table(uint32_t root_pgno) const
    -> Result<std::vector<std::vector<SqliteValue>>, std::string> {
    auto rows = std::vector<std::vector<SqliteValue>>{};
    auto visited = std::unordered_set<uint32_t>{};
    auto max_pages
      = std::min(data_.size() / page_size_ + 1, max_visited_pages_cap);
    auto decoded_budget = max_decoded_bytes_;
    TRY(walk_page(root_pgno, 0, visited, max_pages, decoded_budget, rows));
    return rows;
  }

private:
  SqliteReader(std::span<std::byte const> data, size_t page_size,
               size_t usable_size, size_t max_decoded_bytes)
    : data_{data},
      page_size_{page_size},
      usable_size_{usable_size},
      max_decoded_bytes_{max_decoded_bytes} {
  }

  auto page_slice(uint32_t pgno) const
    -> Result<std::span<std::byte const>, std::string> {
    if (pgno == 0) {
      return Err{std::string{"invalid SQLite page number 0"}};
    }
    auto offset = checked_mul(uint64_t{pgno - 1}, uint64_t{page_size_});
    if (not offset or *offset > data_.size()
        or data_.size() - *offset < page_size_) {
      return Err{fmt::format("SQLite page {} out of bounds", pgno)};
    }
    return data_.subspan(detail::narrow<size_t>(*offset), page_size_);
  }

  auto assemble_payload(std::span<std::byte const> page, size_t cell_pos,
                        uint64_t payload_size, size_t& decoded_budget) const
    -> Result<std::vector<std::byte>, std::string> {
    if (payload_size > data_.size() or payload_size > decoded_budget) {
      return Err{fmt::format("SQLite cell payload {} exceeds allowed budget",
                             payload_size)};
    }
    decoded_budget -= detail::narrow<size_t>(payload_size);
    auto u = usable_size_;
    auto x = u - 35;
    auto m = ((u - 12) * 32 / 255) - 23;
    auto local_len = size_t{0};
    auto has_overflow = false;
    if (payload_size <= x) {
      local_len = detail::narrow<size_t>(payload_size);
    } else {
      auto k = m + detail::narrow<size_t>((payload_size - m) % (u - 4));
      local_len = k <= x ? k : m;
      has_overflow = true;
    }
    auto needed = local_len + (has_overflow ? 4 : 0);
    if (cell_pos > usable_size_ or usable_size_ - cell_pos < needed) {
      return Err{std::string{"SQLite leaf cell payload exceeds page bounds"}};
    }
    auto out = std::vector<std::byte>{};
    out.reserve(detail::narrow<size_t>(payload_size));
    auto local = page.subspan(cell_pos, local_len);
    out.insert(out.end(), local.begin(), local.end());
    if (not has_overflow) {
      return out;
    }
    auto overflow_pgno = read_be32(page.subspan(cell_pos + local_len, 4));
    auto seen_overflow = std::unordered_set<uint32_t>{};
    auto overflow_steps = size_t{0};
    while (out.size() < payload_size) {
      if (overflow_pgno == 0 or ++overflow_steps > max_overflow_pages
          or not seen_overflow.insert(overflow_pgno).second) {
        return Err{std::string{"corrupt or cyclic SQLite overflow page chain"}};
      }
      TRY(auto ov_page, page_slice(overflow_pgno));
      auto next_pgno = read_be32(ov_page.subspan(0, 4));
      auto take = std::min(detail::narrow<size_t>(payload_size) - out.size(),
                           usable_size_ - 4);
      auto chunk = ov_page.subspan(4, take);
      out.insert(out.end(), chunk.begin(), chunk.end());
      overflow_pgno = next_pgno;
    }
    return out;
  }

  auto
  walk_page(uint32_t pgno, size_t depth, std::unordered_set<uint32_t>& visited,
            size_t max_pages, size_t& decoded_budget,
            std::vector<std::vector<SqliteValue>>& rows) const
    -> Result<void, std::string> {
    if (depth > max_btree_depth) {
      return Err{std::string{"SQLite B-tree exceeds maximum depth"}};
    }
    if (visited.size() >= max_pages) {
      return Err{std::string{"SQLite B-tree exceeds maximum visited pages"}};
    }
    if (not visited.insert(pgno).second) {
      return Err{
        fmt::format("cycle detected in SQLite B-tree at page {}", pgno)};
    }
    TRY(auto page, page_slice(pgno));
    auto hdr_off = pgno == 1 ? sqlite_header_size : size_t{0};
    if (hdr_off + 8 > usable_size_) {
      return Err{std::string{"SQLite page header out of bounds"}};
    }
    auto page_type = to_u8(page[hdr_off]);
    auto cell_count = size_t{read_be16(page.subspan(hdr_off + 3, 2))};
    if (page_type == sqlite_interior_table_page) {
      if (hdr_off + 12 + cell_count * 2 > usable_size_) {
        return Err{std::string{"SQLite interior cell pointer array out of "
                               "bounds"}};
      }
      auto right_child = read_be32(page.subspan(hdr_off + 8, 4));
      auto ptr_base = hdr_off + 12;
      for (auto i = size_t{0}; i < cell_count; ++i) {
        auto cell_off = size_t{read_be16(page.subspan(ptr_base + i * 2, 2))};
        if (cell_off + 4 > usable_size_) {
          return Err{std::string{"SQLite interior cell out of bounds"}};
        }
        auto left_child = read_be32(page.subspan(cell_off, 4));
        TRY(walk_page(left_child, depth + 1, visited, max_pages, decoded_budget,
                      rows));
      }
      return walk_page(right_child, depth + 1, visited, max_pages,
                       decoded_budget, rows);
    }
    if (page_type != sqlite_leaf_table_page) {
      return Err{fmt::format(
        "unexpected SQLite table B-tree page type 0x{:02x}", page_type)};
    }
    if (hdr_off + 8 + cell_count * 2 > usable_size_) {
      return Err{std::string{"SQLite leaf cell pointer array out of bounds"}};
    }
    auto ptr_base = hdr_off + 8;
    for (auto i = size_t{0}; i < cell_count; ++i) {
      auto cell_off = size_t{read_be16(page.subspan(ptr_base + i * 2, 2))};
      if (cell_off >= usable_size_) {
        return Err{std::string{"SQLite leaf cell offset out of bounds"}};
      }
      auto pos = cell_off;
      auto usable_page = page.subspan(0, usable_size_);
      TRY(auto payload_size, read_sqlite_varint(usable_page, pos));
      TRY(auto rowid, read_sqlite_varint(usable_page, pos));
      std::ignore = rowid;
      TRY(auto payload,
          assemble_payload(page, pos, payload_size, decoded_budget));
      TRY(auto record, decode_sqlite_record(payload, decoded_budget));
      rows.push_back(std::move(record));
    }
    return {};
  }

  std::span<std::byte const> data_;
  size_t page_size_ = 0;
  size_t usable_size_ = 0;
  size_t max_decoded_bytes_ = 0;
};

auto parse_create_table_columns(std::string_view sql)
  -> std::unordered_map<std::string, size_t> {
  auto cols = std::unordered_map<std::string, size_t>{};
  auto open = sql.find('(');
  auto close = sql.rfind(')');
  if (open == std::string_view::npos or close == std::string_view::npos
      or close <= open) {
    return cols;
  }
  auto body = sql.substr(open + 1, close - open - 1);
  auto col_idx = size_t{0};
  auto depth = 0;
  auto start = size_t{0};
  auto process_item = [&](std::string_view item) {
    while (not item.empty()
           and std::isspace(static_cast<unsigned char>(item.front()))) {
      item.remove_prefix(1);
    }
    if (item.empty()) {
      return;
    }
    auto name = std::string{};
    if (item.front() == '"' or item.front() == '`' or item.front() == '[') {
      auto end_ch = item.front() == '[' ? ']' : item.front();
      auto end = item.find(end_ch, 1);
      if (end != std::string_view::npos) {
        name = to_lower_ascii(item.substr(1, end - 1));
      }
    } else {
      auto end = size_t{0};
      while (end < item.size()
             and (std::isalnum(static_cast<unsigned char>(item[end]))
                  or item[end] == '_')) {
        ++end;
      }
      name = to_lower_ascii(item.substr(0, end));
    }
    if (name.empty() or name == "primary" or name == "foreign"
        or name == "unique" or name == "check" or name == "constraint") {
      return;
    }
    cols.emplace(std::move(name), col_idx++);
  };
  for (auto i = size_t{0}; i < body.size(); ++i) {
    if (body[i] == '(') {
      ++depth;
    } else if (body[i] == ')' and depth > 0) {
      --depth;
    } else if (body[i] == ',' and depth == 0) {
      process_item(body.substr(start, i - start));
      start = i + 1;
    }
  }
  process_item(body.substr(start));
  return cols;
}

auto get_sqlite_str(std::vector<SqliteValue> const& row, size_t idx)
  -> Option<std::string> {
  if (idx >= row.size()) {
    return None{};
  }
  if (auto const* s = try_as<std::string>(row[idx])) {
    return *s;
  }
  return None{};
}

auto get_sqlite_i64(std::vector<SqliteValue> const& row, size_t idx)
  -> Option<int64_t> {
  if (idx >= row.size()) {
    return None{};
  }
  if (auto const* v = try_as<int64_t>(row[idx])) {
    return *v;
  }
  return None{};
}

// -- Clean-room read-only BoltDB parser ---------------------------------------

struct BoltMeta {
  uint32_t page_size = 0;
  uint64_t root_pgid = 0;
  uint64_t high_water_pgid = 0;
  uint64_t txid = 0;
};

auto parse_bolt_meta_at(std::span<std::byte const> data, size_t page_offset,
                        bool verify) -> Option<BoltMeta> {
  if (page_offset > data.size()
      or data.size() - page_offset
           < boltdb_page_header_size + boltdb_meta_size) {
    return None{};
  }
  auto page = data.subspan(page_offset);
  auto flags = read_le16(page.subspan(8, 2));
  if (flags != boltdb_meta_flag) {
    return None{};
  }
  auto meta = page.subspan(boltdb_page_header_size, boltdb_meta_size);
  auto magic = read_le32(meta.subspan(0, 4));
  auto version = read_le32(meta.subspan(4, 4));
  auto page_size = read_le32(meta.subspan(8, 4));
  if (magic != boltdb_magic or version != boltdb_version) {
    return None{};
  }
  if (page_size < 512 or page_size > 65536
      or (page_size & (page_size - 1)) != 0) {
    return None{};
  }
  auto stored_checksum = read_le64(meta.subspan(56, 8));
  if (verify) {
    auto actual_checksum = fnv1a_64(meta.subspan(0, 56));
    if (actual_checksum != stored_checksum) {
      return None{};
    }
  }
  return BoltMeta{
    .page_size = page_size,
    .root_pgid = read_le64(meta.subspan(16, 8)),
    .high_water_pgid = read_le64(meta.subspan(40, 8)),
    .txid = read_le64(meta.subspan(48, 8)),
  };
}

struct BoltEntry {
  std::string key;
  std::vector<std::byte> value;
  bool is_bucket = false;
};

auto bolt_page_offset(uint64_t pgid, uint32_t page_size, uint64_t hwm_pgid,
                      size_t file_size) -> Result<size_t, std::string> {
  if (hwm_pgid > 0 and pgid >= hwm_pgid) {
    return Err{
      fmt::format("BoltDB page {} exceeds high-water mark {}", pgid, hwm_pgid)};
  }
  auto off = checked_mul(pgid, uint64_t{page_size});
  if (not off or *off > file_size
      or file_size - *off < boltdb_page_header_size) {
    return Err{fmt::format("BoltDB page {} out of bounds", pgid)};
  }
  return detail::narrow<size_t>(*off);
}

auto walk_bolt_page(std::span<std::byte const> file, BoltMeta const& meta,
                    std::span<std::byte const> page, bool is_inline,
                    Option<uint64_t> expected_pgid, size_t depth,
                    std::unordered_set<uint64_t>& visited, size_t max_pages,
                    size_t& decoded_budget, std::vector<BoltEntry>& out)
  -> Result<void, std::string> {
  if (depth > max_btree_depth) {
    return Err{std::string{"BoltDB B+tree exceeds maximum depth"}};
  }
  if (page.size() < boltdb_page_header_size) {
    return Err{std::string{"BoltDB page smaller than 16-byte header"}};
  }
  auto pgid = read_le64(page.subspan(0, 8));
  auto flags = read_le16(page.subspan(8, 2));
  auto count = size_t{read_le16(page.subspan(10, 2))};
  auto overflow = uint64_t{read_le32(page.subspan(12, 4))};
  auto page_span = page;
  if (not is_inline) {
    if (expected_pgid and pgid != *expected_pgid) {
      return Err{fmt::format("BoltDB page header pgid {} does not match "
                             "expected page {}",
                             pgid, *expected_pgid)};
    }
    if (visited.size() >= max_pages) {
      return Err{std::string{"BoltDB B+tree exceeds maximum visited pages"}};
    }
    if (not visited.insert(pgid).second) {
      return Err{
        fmt::format("cycle detected in BoltDB B+tree at page {}", pgid)};
    }
    TRY(auto byte_offset, bolt_page_offset(pgid, meta.page_size,
                                           meta.high_water_pgid, file.size()));
    auto last_pgid = checked_add(pgid, overflow);
    if (not last_pgid) {
      return Err{std::string{"BoltDB page overflow extent wraps uint64"}};
    }
    if (meta.high_water_pgid > 0 and *last_pgid >= meta.high_water_pgid) {
      return Err{fmt::format("BoltDB page {} (overflow {}) exceeds high-water "
                             "mark {}",
                             pgid, overflow, meta.high_water_pgid)};
    }
    auto page_count = checked_add(overflow, uint64_t{1});
    if (not page_count) {
      return Err{std::string{"BoltDB page overflow count wraps uint64"}};
    }
    auto file_pages = uint64_t{file.size() / meta.page_size};
    if (*last_pgid >= file_pages) {
      return Err{fmt::format("BoltDB page {} (overflow {}) exceeds file page "
                             "count {}",
                             pgid, overflow, file_pages)};
    }
    auto total_len = checked_mul(*page_count, uint64_t{meta.page_size});
    if (not total_len or *total_len > file.size() - byte_offset) {
      return Err{fmt::format("BoltDB page {} (overflow {}) out of bounds", pgid,
                             overflow)};
    }
    page_span = file.subspan(byte_offset, detail::narrow<size_t>(*total_len));
  }
  if (flags == boltdb_branch_flag) {
    if (boltdb_page_header_size + count * 16 > page_span.size()) {
      return Err{std::string{"BoltDB branch elements exceed page bounds"}};
    }
    for (auto i = size_t{0}; i < count; ++i) {
      auto elem_off = boltdb_page_header_size + i * 16;
      auto child_pgid = read_le64(page_span.subspan(elem_off + 8, 8));
      TRY(auto child_off, bolt_page_offset(child_pgid, meta.page_size,
                                           meta.high_water_pgid, file.size()));
      TRY(walk_bolt_page(file, meta, file.subspan(child_off), false, child_pgid,
                         depth + 1, visited, max_pages, decoded_budget, out));
    }
    return {};
  }
  if (flags == boltdb_leaf_flag) {
    if (boltdb_page_header_size + count * 16 > page_span.size()) {
      return Err{std::string{"BoltDB leaf elements exceed page bounds"}};
    }
    for (auto i = size_t{0}; i < count; ++i) {
      auto elem_off = boltdb_page_header_size + i * 16;
      auto elem_flags = read_le32(page_span.subspan(elem_off, 4));
      auto rel_pos = uint64_t{read_le32(page_span.subspan(elem_off + 4, 4))};
      auto ksize = uint64_t{read_le32(page_span.subspan(elem_off + 8, 4))};
      auto vsize = uint64_t{read_le32(page_span.subspan(elem_off + 12, 4))};
      auto key_off = checked_add(uint64_t{elem_off}, rel_pos);
      if (not key_off or *key_off > page_span.size()
          or ksize > page_span.size() - *key_off
          or vsize > page_span.size() - *key_off - ksize) {
        return Err{std::string{"BoltDB leaf key/value exceeds page bounds"}};
      }
      auto kv_bytes = checked_add(ksize, vsize);
      if (not kv_bytes or *kv_bytes > decoded_budget) {
        return Err{std::string{"BoltDB decoded entries exceed allowed byte "
                               "budget"}};
      }
      decoded_budget -= detail::narrow<size_t>(*kv_bytes);
      auto key_slice = page_span.subspan(detail::narrow<size_t>(*key_off),
                                         detail::narrow<size_t>(ksize));
      auto val_slice
        = page_span.subspan(detail::narrow<size_t>(*key_off + ksize),
                            detail::narrow<size_t>(vsize));
      out.push_back(BoltEntry{
        .key = std::string{reinterpret_cast<char const*>(key_slice.data()),
                           key_slice.size()},
        .value = std::vector<std::byte>{val_slice.begin(), val_slice.end()},
        .is_bucket = (elem_flags & boltdb_bucket_leaf_flag) != 0,
      });
    }
    return {};
  }
  return Err{fmt::format("unexpected BoltDB page flags 0x{:04x}", flags)};
}

auto parse_hex_i64_strict(std::string_view text)
  -> Result<int64_t, std::string> {
  if (text.empty()) {
    return Err{std::string{"empty hex integer in BoltDB delete request"}};
  }
  auto value = int64_t{0};
  auto const* begin = text.data();
  auto const* end = begin + text.size();
  auto [ptr, ec] = std::from_chars(begin, end, value, 16);
  if (ec != std::errc{} or ptr != end) {
    return Err{
      fmt::format("invalid hex integer `{}` in BoltDB delete request", text)};
  }
  return value;
}

auto split_bolt_user_req_seq(std::string_view key)
  -> Result<std::tuple<std::string, std::string, int64_t>, std::string> {
  auto c1 = key.find(':');
  if (c1 == std::string_view::npos) {
    return Err{fmt::format("invalid BoltDB delete request key `{}`", key)};
  }
  auto user_id = std::string{key.substr(0, c1)};
  auto rest = key.substr(c1 + 1);
  auto c2 = rest.find(':');
  if (c2 == std::string_view::npos) {
    return std::tuple{std::move(user_id), std::string{rest}, int64_t{0}};
  }
  auto req_id = std::string{rest.substr(0, c2)};
  auto seq_str = rest.substr(c2 + 1);
  auto seq = int64_t{0};
  auto const* begin = seq_str.data();
  auto const* end = begin + seq_str.size();
  auto [ptr, ec] = std::from_chars(begin, end, seq, 10);
  if (ec != std::errc{} or ptr != end) {
    return Err{fmt::format("invalid sequence number `{}` in BoltDB delete "
                           "request key",
                           seq_str)};
  }
  return std::tuple{std::move(user_id), std::move(req_id), seq};
}

auto validate_delete_bounds_ms(std::string_view req_id, std::string_view tenant,
                               int64_t start_ms, int64_t end_ms)
  -> Result<void, std::string> {
  if (not checked_mul(start_ms, int64_t{1'000'000})
      or not checked_mul(end_ms, int64_t{1'000'000})) {
    return Err{fmt::format("delete request `{}` for tenant `{}` has "
                           "out-of-range timestamp bounds [{}, {}] ms",
                           req_id, tenant, start_ms, end_ms)};
  }
  if (start_ms > end_ms) {
    return Err{fmt::format("delete request `{}` for tenant `{}` has inverted "
                           "timestamp bounds [{}, {}] ms (`start` > `end`)",
                           req_id, tenant, start_ms, end_ms)};
  }
  return {};
}

} // namespace

auto DeleteRequest::matches_stream(std::string_view entry_tenant,
                                   std::span<Label const> stream_labels) const
  -> bool {
  if (tenant != entry_tenant or not selector) {
    return false;
  }
  return selector->matches(stream_labels);
}

auto DeleteRequest::matches_timestamp(int64_t timestamp_ns) const noexcept
  -> bool {
  // Evaluate `start_ms * 1e6 <= timestamp_ns <= end_ms * 1e6` exactly without
  // signed overflow: if `start_ms * 1e6` underflows below `INT64_MIN` it lies
  // below every `int64_t` nanosecond timestamp; if `end_ms * 1e6` overflows
  // above `INT64_MAX` it lies above every `int64_t` nanosecond timestamp.
  if (auto start_ns = checked_mul(start_ms, int64_t{1'000'000})) {
    if (timestamp_ns < *start_ns) {
      return false;
    }
  } else if (start_ms > 0) {
    return false;
  }
  if (auto end_ns = checked_mul(end_ms, int64_t{1'000'000})) {
    if (timestamp_ns > *end_ns) {
      return false;
    }
  } else if (end_ms < 0) {
    return false;
  }
  return true;
}

auto DeleteRequest::matches_line(std::string_view line) const -> bool {
  if (not selector) {
    return false;
  }
  return selector->matches_line(line);
}

auto parse_delete_requests_sqlite(std::span<std::byte const> raw_bytes,
                                  size_t max_uncompressed_bytes)
  -> Result<ParsedDeleteRequests, std::string> {
  auto decompressed = std::vector<std::byte>{};
  auto db_bytes = raw_bytes;
  if (is_gzip(raw_bytes)) {
    TRY(decompressed, decompress_gzip(raw_bytes, max_uncompressed_bytes));
    db_bytes = decompressed;
  } else if (raw_bytes.size() > max_uncompressed_bytes) {
    return Err{fmt::format("SQLite delete requests DB size {} exceeds maximum "
                           "{} bytes",
                           raw_bytes.size(), max_uncompressed_bytes)};
  }
  TRY(auto reader, SqliteReader::open(db_bytes, max_uncompressed_bytes));
  TRY(auto schema_rows, reader.scan_table(1));
  auto requests_root = Option<uint32_t>{};
  auto requests_sql = std::string{};
  for (auto const& row : schema_rows) {
    auto obj_type = get_sqlite_str(row, 0);
    auto obj_name = get_sqlite_str(row, 1);
    auto root_pg = get_sqlite_i64(row, 3);
    if (obj_type == "table" and obj_name == "requests") {
      if (not root_pg or *root_pg <= 0
          or *root_pg
               > static_cast<int64_t>(std::numeric_limits<uint32_t>::max())) {
        return Err{fmt::format("invalid SQLite root page {} for `requests` "
                               "table",
                               root_pg.value_or(0))};
      }
      requests_root = static_cast<uint32_t>(*root_pg);
      if (auto sql = get_sqlite_str(row, 4)) {
        requests_sql = *sql;
      }
      break;
    }
  }
  auto result = ParsedDeleteRequests{};
  if (not requests_root) {
    return Err{std::string{"SQLite delete-requests database is missing "
                           "required `requests` table"}};
  }
  auto cols = parse_create_table_columns(requests_sql);
  auto col = [&](std::string_view name, size_t fallback) -> size_t {
    if (auto it = cols.find(std::string{name}); it != cols.end()) {
      return it->second;
    }
    return fallback;
  };
  auto id_col = col("id", 0);
  auto user_col = col("user_id", 1);
  auto created_col = col("created_at", 2);
  auto completed_col = col("completed_at", 3);
  auto start_col = col("start_time", 4);
  auto end_col = col("end_time", 5);
  auto total_shards_col = col("total_shards", 6);
  auto processed_shards_col = col("processed_shards", 7);
  auto query_col = col("query", 8);
  TRY(auto rows, reader.scan_table(*requests_root));
  for (auto const& row : rows) {
    auto id = get_sqlite_str(row, id_col);
    auto user_id = get_sqlite_str(row, user_col);
    auto created = get_sqlite_i64(row, created_col);
    auto start_t = get_sqlite_i64(row, start_col);
    auto end_t = get_sqlite_i64(row, end_col);
    auto query = get_sqlite_str(row, query_col);
    if (not id or not user_id or not created or not start_t or not end_t
        or not query) {
      return Err{std::string{"malformed row in SQLite `requests` table"}};
    }
    TRY(validate_delete_bounds_ms(*id, *user_id, *start_t, *end_t));
    auto completed = get_sqlite_i64(row, completed_col);
    auto total_shards = get_sqlite_i64(row, total_shards_col).value_or(0);
    auto processed_shards
      = get_sqlite_i64(row, processed_shards_col).value_or(0);
    auto status = completed.has_value()
                    ? std::string{"processed"}
                    : format_delete_status(processed_shards, total_shards);
    auto req = DeleteRequest{
      .request_id = std::move(*id),
      .tenant = std::move(*user_id),
      .query = std::move(*query),
      .start_ms = *start_t,
      .end_ms = *end_t,
      .created_at_ms = *created,
      .status = std::move(status),
    };
    compile_request_selector(req, result.warnings);
    result.requests.push_back(std::move(req));
  }
  std::ranges::sort(result.requests, [](DeleteRequest const& a,
                                        DeleteRequest const& b) {
    return std::tie(a.tenant, a.created_at_ms, a.request_id)
           < std::tie(b.tenant, b.created_at_ms, b.request_id);
  });
  return result;
}

auto parse_delete_requests_boltdb(std::span<std::byte const> raw_bytes,
                                  bool verify, size_t max_uncompressed_bytes)
  -> Result<ParsedDeleteRequests, std::string> {
  auto decompressed = std::vector<std::byte>{};
  auto db_bytes = raw_bytes;
  if (is_gzip(raw_bytes)) {
    TRY(decompressed, decompress_gzip(raw_bytes, max_uncompressed_bytes));
    db_bytes = decompressed;
  } else if (raw_bytes.size() > max_uncompressed_bytes) {
    return Err{fmt::format("BoltDB delete requests DB size {} exceeds maximum "
                           "{} bytes",
                           raw_bytes.size(), max_uncompressed_bytes)};
  }
  auto meta0 = parse_bolt_meta_at(db_bytes, 0, verify);
  auto meta1 = Option<BoltMeta>{};
  if (meta0) {
    meta1 = parse_bolt_meta_at(db_bytes, meta0->page_size, verify);
  } else {
    for (auto ps : std::array<size_t, 5>{4096, 16384, 8192, 32768, 65536}) {
      if (auto m = parse_bolt_meta_at(db_bytes, ps, verify)) {
        meta1 = m;
        break;
      }
    }
  }
  auto active = Option<BoltMeta>{};
  if (meta0 and meta1) {
    active = meta1->txid > meta0->txid ? *meta1 : *meta0;
  } else if (meta0) {
    active = *meta0;
  } else if (meta1) {
    active = *meta1;
  } else {
    return Err{std::string{"no valid BoltDB meta page found"}};
  }
  TRY(auto root_off,
      bolt_page_offset(active->root_pgid, active->page_size,
                       active->high_water_pgid, db_bytes.size()));
  auto max_pages
    = std::min(db_bytes.size() / active->page_size + 1, max_visited_pages_cap);
  auto decoded_budget = max_uncompressed_bytes;
  auto root_entries = std::vector<BoltEntry>{};
  auto visited = std::unordered_set<uint64_t>{};
  TRY(walk_bolt_page(db_bytes, *active, db_bytes.subspan(root_off), false,
                     active->root_pgid, 0, visited, max_pages, decoded_budget,
                     root_entries));
  auto index_bucket = static_cast<BoltEntry const*>(nullptr);
  for (auto const& entry : root_entries) {
    if (entry.is_bucket and entry.key == "index") {
      index_bucket = &entry;
      break;
    }
  }
  auto result = ParsedDeleteRequests{};
  if (not index_bucket) {
    return Err{std::string{"BoltDB delete-requests database is missing "
                           "required `index` bucket"}};
  }
  if (index_bucket->value.size() < boltdb_inbucket_size) {
    return Err{std::string{"BoltDB `index` bucket header truncated"}};
  }
  auto sub_root_pgid
    = read_le64(std::span<std::byte const>{index_bucket->value}.subspan(0, 8));
  auto index_entries = std::vector<BoltEntry>{};
  auto sub_visited = std::unordered_set<uint64_t>{};
  if (sub_root_pgid == 0) {
    auto inline_page = std::span<std::byte const>{index_bucket->value}.subspan(
      boltdb_inbucket_size);
    TRY(walk_bolt_page(db_bytes, *active, inline_page, true, None{}, 0,
                       sub_visited, max_pages, decoded_budget, index_entries));
  } else {
    TRY(auto sub_off,
        bolt_page_offset(sub_root_pgid, active->page_size,
                         active->high_water_pgid, db_bytes.size()));
    TRY(walk_bolt_page(db_bytes, *active, db_bytes.subspan(sub_off), false,
                       sub_root_pgid, 0, sub_visited, max_pages, decoded_budget,
                       index_entries));
  }
  struct ShardInfo {
    std::string tenant;
    std::string request_id;
    std::string status;
    std::string query;
    int64_t created_at_ms = 0;
    int64_t start_ms = 0;
    int64_t end_ms = 0;
    bool has_status = false;
    bool has_details = false;
  };
  auto shards
    = std::map<std::tuple<std::string, std::string, int64_t>, ShardInfo>{};
  for (auto const& entry : index_entries) {
    if (entry.is_bucket) {
      continue;
    }
    auto sep = entry.key.find('\0');
    if (sep == std::string::npos) {
      continue;
    }
    auto hash_val = std::string_view{entry.key}.substr(0, sep);
    auto range_val = std::string_view{entry.key}.substr(sep + 1);
    auto val_str = std::string_view{
      reinterpret_cast<char const*>(entry.value.data()), entry.value.size()};
    if (hash_val == "1") {
      TRY(auto parsed_key, split_bolt_user_req_seq(range_val));
      auto& shard = shards[parsed_key];
      shard.tenant = std::get<0>(parsed_key);
      shard.request_id = std::get<1>(parsed_key);
      shard.status = std::string{val_str};
      shard.has_status = true;
    } else if (hash_val.starts_with("2:")) {
      TRY(auto parsed_key, split_bolt_user_req_seq(hash_val.substr(2)));
      auto c1 = range_val.find(':');
      auto c2 = c1 == std::string_view::npos ? std::string_view::npos
                                             : range_val.find(':', c1 + 1);
      if (c1 == std::string_view::npos or c2 == std::string_view::npos) {
        return Err{fmt::format("invalid BoltDB delete request timestamp range "
                               "`{}`",
                               range_val)};
      }
      TRY(auto created_ms, parse_hex_i64_strict(range_val.substr(0, c1)));
      TRY(auto start_ms,
          parse_hex_i64_strict(range_val.substr(c1 + 1, c2 - c1 - 1)));
      TRY(auto end_ms, parse_hex_i64_strict(range_val.substr(c2 + 1)));
      TRY(validate_delete_bounds_ms(std::get<1>(parsed_key),
                                    std::get<0>(parsed_key), start_ms, end_ms));
      auto& shard = shards[parsed_key];
      shard.tenant = std::get<0>(parsed_key);
      shard.request_id = std::get<1>(parsed_key);
      shard.created_at_ms = created_ms;
      shard.start_ms = start_ms;
      shard.end_ms = end_ms;
      shard.query = std::string{val_str};
      shard.has_details = true;
    }
  }
  struct MergedAcc {
    DeleteRequest req;
    int64_t total_shards = 0;
    int64_t processed_shards = 0;
  };
  auto merged = std::map<std::pair<std::string, std::string>, MergedAcc>{};
  for (auto const& [shard_key, shard] : shards) {
    if (not shard.has_status or not shard.has_details) {
      return Err{
        fmt::format("incomplete BoltDB delete request shard `{}/{}` "
                    "(missing {})",
                    std::get<0>(shard_key), std::get<1>(shard_key),
                    not shard.has_status ? "status entry" : "details entry")};
    }
    auto key = std::pair{shard.tenant, shard.request_id};
    auto is_proc = shard.status == "processed";
    auto [it, inserted] = merged.try_emplace(
      key, MergedAcc{
             .req = DeleteRequest{
               .request_id = shard.request_id,
               .tenant = shard.tenant,
               .query = shard.query,
               .start_ms = shard.start_ms,
               .end_ms = shard.end_ms,
               .created_at_ms = shard.created_at_ms,
             },
             .total_shards = 1,
             .processed_shards = is_proc ? 1 : 0,
           });
    if (not inserted) {
      auto& acc = it->second;
      acc.req.start_ms = std::min(acc.req.start_ms, shard.start_ms);
      acc.req.end_ms = std::max(acc.req.end_ms, shard.end_ms);
      acc.req.created_at_ms
        = std::min(acc.req.created_at_ms, shard.created_at_ms);
      acc.total_shards += 1;
      if (is_proc) {
        acc.processed_shards += 1;
      }
    }
  }
  for (auto& [_, acc] : merged) {
    acc.req.status
      = format_delete_status(acc.processed_shards, acc.total_shards);
    compile_request_selector(acc.req, result.warnings);
    result.requests.push_back(std::move(acc.req));
  }
  std::ranges::sort(result.requests, [](DeleteRequest const& a,
                                        DeleteRequest const& b) {
    return std::tie(a.tenant, a.created_at_ms, a.request_id)
           < std::tie(b.tenant, b.created_at_ms, b.request_id);
  });
  return result;
}

auto parse_delete_requests_auto(std::span<std::byte const> raw_bytes,
                                bool verify, size_t max_uncompressed_bytes)
  -> Result<ParsedDeleteRequests, std::string> {
  auto decompressed = std::vector<std::byte>{};
  auto db_bytes = raw_bytes;
  if (is_gzip(raw_bytes)) {
    TRY(decompressed, decompress_gzip(raw_bytes, max_uncompressed_bytes));
    db_bytes = decompressed;
  }
  if (db_bytes.size() >= sqlite_magic.size()) {
    auto magic = std::string_view{
      reinterpret_cast<char const*>(db_bytes.data()), sqlite_magic.size()};
    if (magic == sqlite_magic) {
      return parse_delete_requests_sqlite(db_bytes, max_uncompressed_bytes);
    }
  }
  return parse_delete_requests_boltdb(db_bytes, verify, max_uncompressed_bytes);
}

} // namespace tenzir::plugins::loki
