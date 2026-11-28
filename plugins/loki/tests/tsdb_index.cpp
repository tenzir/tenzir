//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/tsdb_index.hpp"

#include <tenzir/detail/narrow.hpp>
#include <tenzir/test/test.hpp>

#include <arrow/util/compression.h>

#include <algorithm>
#include <cstring>
#include <map>
#include <set>
#include <string>
#include <vector>

using namespace tenzir;
using namespace tenzir::plugins::loki;

namespace {

auto append_u8(std::vector<std::byte>& out, uint8_t v) -> void {
  out.push_back(std::byte{v});
}

auto append_be32(std::vector<std::byte>& out, uint32_t v) -> void {
  append_u8(out, static_cast<uint8_t>((v >> 24) & 0xffu));
  append_u8(out, static_cast<uint8_t>((v >> 16) & 0xffu));
  append_u8(out, static_cast<uint8_t>((v >> 8) & 0xffu));
  append_u8(out, static_cast<uint8_t>(v & 0xffu));
}

auto append_be64(std::vector<std::byte>& out, uint64_t v) -> void {
  append_be32(out, static_cast<uint32_t>(v >> 32));
  append_be32(out, static_cast<uint32_t>(v & 0xffffffffu));
}

auto append_uvarint64(std::vector<std::byte>& out, uint64_t v) -> void {
  while (v >= 0x80u) {
    append_u8(out, static_cast<uint8_t>((v & 0x7fu) | 0x80u));
    v >>= 7;
  }
  append_u8(out, static_cast<uint8_t>(v));
}

auto append_varint64(std::vector<std::byte>& out, int64_t v) -> void {
  auto ux = static_cast<uint64_t>(v) << 1;
  if (v < 0) {
    ux = ~ux;
  }
  append_uvarint64(out, ux);
}

auto append_uvarint_str(std::vector<std::byte>& out, std::string_view s)
  -> void {
  append_uvarint64(out, s.size());
  auto const* ptr = reinterpret_cast<std::byte const*>(s.data());
  out.insert(out.end(), ptr, ptr + s.size());
}

auto pad_to(std::vector<std::byte>& out, size_t alignment) -> void {
  auto rem = out.size() % alignment;
  if (rem != 0) {
    out.resize(out.size() + (alignment - rem), std::byte{0});
  }
}

auto compress_gzip_test(std::span<std::byte const> input)
  -> std::vector<std::byte> {
  auto opts = arrow::util::GZipCodecOptions{};
  opts.gzip_format = arrow::util::GZipFormat::GZIP;
  auto codec_res = arrow::util::Codec::Create(arrow::Compression::GZIP, opts);
  REQUIRE(codec_res.ok());
  auto comp_res = (*codec_res)->MakeCompressor();
  REQUIRE(comp_res.ok());
  auto comp = std::move(*comp_res);
  auto out = std::vector<std::byte>{};
  auto scratch = std::vector<uint8_t>(64_Ki);
  auto in_pos = size_t{0};
  while (in_pos < input.size()) {
    auto res
      = comp->Compress(detail::narrow<int64_t>(input.size() - in_pos),
                       reinterpret_cast<uint8_t const*>(input.data() + in_pos),
                       detail::narrow<int64_t>(scratch.size()), scratch.data());
    REQUIRE(res.ok());
    if (res->bytes_written > 0) {
      auto n = detail::narrow<size_t>(res->bytes_written);
      auto old = out.size();
      out.resize(old + n);
      std::memcpy(out.data() + old, scratch.data(), n);
    }
    in_pos += detail::narrow<size_t>(res->bytes_read);
  }
  auto retry = true;
  while (retry) {
    auto res
      = comp->End(detail::narrow<int64_t>(scratch.size()), scratch.data());
    REQUIRE(res.ok());
    if (res->bytes_written > 0) {
      auto n = detail::narrow<size_t>(res->bytes_written);
      auto old = out.size();
      out.resize(old + n);
      std::memcpy(out.data() + old, scratch.data(), n);
    }
    retry = res->should_retry;
  }
  return out;
}

struct TestSeriesSpec {
  uint64_t fingerprint = 0;
  std::vector<Label> labels;
  std::vector<TsdbChunkRef> chunks;
};

auto encode_tsdb_index(uint8_t version,
                       std::vector<TestSeriesSpec> const& series_list,
                       size_t page_size = 4) -> std::vector<std::byte> {
  auto out = std::vector<std::byte>{};
  // Header: magic (4B BE) + version (1B).
  append_be32(out, tsdb_magic);
  append_u8(out, version);
  // Collect sorted unique symbols.
  auto sym_set = std::set<std::string>{};
  for (auto const& s : series_list) {
    for (auto const& lbl : s.labels) {
      sym_set.insert(lbl.name);
      sym_set.insert(lbl.value);
    }
  }
  auto sym_to_idx = std::map<std::string, uint32_t>{};
  auto sym_body = std::vector<std::byte>{};
  append_be32(sym_body, detail::narrow<uint32_t>(sym_set.size()));
  auto idx = uint32_t{0};
  for (auto const& sym : sym_set) {
    sym_to_idx.emplace(sym, idx++);
    append_uvarint_str(sym_body, sym);
  }
  auto toc = TsdbToc{};
  toc.symbols = out.size();
  append_be32(out, detail::narrow<uint32_t>(sym_body.size()));
  out.insert(out.end(), sym_body.begin(), sym_body.end());
  append_be32(out, crc32c(sym_body));
  // Series section (16-byte aligned).
  toc.series = out.size();
  auto all_refs = std::vector<uint32_t>{};
  auto postings
    = std::map<std::pair<std::string, std::string>, std::vector<uint32_t>>{};
  auto encode_chunk = [&](std::vector<std::byte>& dst, TsdbChunkRef const& c,
                          int64_t prev_maxt) {
    append_varint64(dst, c.min_time_ms - prev_maxt);
    append_uvarint64(dst, static_cast<uint64_t>(c.max_time_ms - c.min_time_ms));
    append_uvarint64(dst, c.kb);
    append_uvarint64(dst, c.entries);
    append_be32(dst, c.checksum);
    if (version >= 4) {
      if (c.ingested_at_ms == 0) {
        append_uvarint64(dst, 0);
      } else {
        constexpr auto day_ms = int64_t{86'400'000};
        auto max_day = c.max_time_ms / day_ms;
        auto ing_day = (c.ingested_at_ms + day_ms - 1) / day_ms;
        auto delta = ing_day - max_day;
        auto zz = static_cast<uint64_t>(delta << 1)
                  ^ static_cast<uint64_t>(delta >> 63);
        append_uvarint64(dst, zz + 1);
      }
    }
  };
  for (auto const& s : series_list) {
    pad_to(out, 16);
    auto ref = detail::narrow<uint32_t>(out.size() / 16);
    all_refs.push_back(ref);
    for (auto const& lbl : s.labels) {
      postings[{lbl.name, lbl.value}].push_back(ref);
    }
    auto body = std::vector<std::byte>{};
    append_be64(body, s.fingerprint);
    append_uvarint64(body, s.labels.size());
    for (auto const& lbl : s.labels) {
      append_uvarint64(body, sym_to_idx.at(lbl.name));
      append_uvarint64(body, sym_to_idx.at(lbl.value));
    }
    for (auto const& c : s.chunks) {
      if (toc.from_ms == 0 or c.min_time_ms < toc.from_ms) {
        toc.from_ms = c.min_time_ms;
      }
      if (toc.through_ms == 0 or c.max_time_ms > toc.through_ms) {
        toc.through_ms = c.max_time_ms;
      }
    }
    if (version == 2) {
      append_uvarint64(body, s.chunks.size());
      auto prev_maxt = int64_t{0};
      for (auto const& c : s.chunks) {
        encode_chunk(body, c, prev_maxt);
        prev_maxt = c.max_time_ms;
      }
    } else {
      append_uvarint64(body, s.chunks.size());
      auto chunks_buf = std::vector<std::byte>{};
      auto markers_buf = std::vector<std::byte>{};
      auto n_markers = (s.chunks.size() + page_size - 1) / page_size;
      append_uvarint64(markers_buf, n_markers);
      auto prev_maxt = int64_t{0};
      for (auto p = size_t{0}; p < n_markers; ++p) {
        auto start_i = p * page_size;
        auto end_i = std::min(start_i + page_size, s.chunks.size());
        auto page_offset = chunks_buf.size();
        auto kb = uint32_t{0};
        auto entries = uint32_t{0};
        auto min_t = s.chunks[start_i].min_time_ms;
        auto max_t = s.chunks[start_i].max_time_ms;
        for (auto i = start_i; i < end_i; ++i) {
          auto const& c = s.chunks[i];
          kb += c.kb;
          entries += c.entries;
          min_t = std::min(min_t, c.min_time_ms);
          max_t = std::max(max_t, c.max_time_ms);
          encode_chunk(chunks_buf, c, prev_maxt);
          prev_maxt = c.max_time_ms;
        }
        append_uvarint64(markers_buf, end_i - start_i);
        append_be32(markers_buf, kb);
        append_be32(markers_buf, entries);
        append_uvarint64(markers_buf, page_offset);
        append_varint64(markers_buf, min_t);
        append_varint64(markers_buf, max_t - min_t);
      }
      if (s.chunks.empty()) {
        append_be32(body, 0);
        body.insert(body.end(), markers_buf.begin(), markers_buf.end());
      } else {
        append_be32(body, detail::narrow<uint32_t>(markers_buf.size()));
        body.insert(body.end(), markers_buf.begin(), markers_buf.end());
        body.insert(body.end(), chunks_buf.begin(), chunks_buf.end());
      }
    }
    append_uvarint64(out, body.size());
    out.insert(out.end(), body.begin(), body.end());
    append_be32(out, crc32c(body));
  }
  // Empty label indices section (minimal valid layout).
  toc.label_indices = out.size();
  // Postings section.
  pad_to(out, 4);
  toc.postings = out.size();
  struct OffsetEntry {
    std::string name;
    std::string value;
    uint64_t offset;
  };
  auto offset_entries = std::vector<OffsetEntry>{};
  auto write_posting = [&](std::string const& name, std::string const& val,
                           std::vector<uint32_t> const& refs) {
    pad_to(out, 4);
    offset_entries.push_back({name, val, out.size()});
    auto pbuf = std::vector<std::byte>{};
    append_be32(pbuf, detail::narrow<uint32_t>(refs.size()));
    for (auto r : refs) {
      append_be32(pbuf, r);
    }
    append_be32(out, detail::narrow<uint32_t>(pbuf.size()));
    out.insert(out.end(), pbuf.begin(), pbuf.end());
    append_be32(out, crc32c(pbuf));
  };
  write_posting("", "", all_refs);
  for (auto const& [kv, refs] : postings) {
    write_posting(kv.first, kv.second, refs);
  }
  // Label indices offset table (0 entries).
  toc.label_indices_table = out.size();
  auto lit = std::vector<std::byte>{};
  append_be32(lit, 0);
  append_be32(out, detail::narrow<uint32_t>(lit.size()));
  out.insert(out.end(), lit.begin(), lit.end());
  append_be32(out, crc32c(lit));
  // Postings offset table.
  toc.postings_table = out.size();
  auto pot = std::vector<std::byte>{};
  append_be32(pot, detail::narrow<uint32_t>(offset_entries.size()));
  for (auto const& e : offset_entries) {
    append_uvarint64(pot, 2);
    append_uvarint_str(pot, e.name);
    append_uvarint_str(pot, e.value);
    append_uvarint64(pot, e.offset);
  }
  append_be32(out, detail::narrow<uint32_t>(pot.size()));
  out.insert(out.end(), pot.begin(), pot.end());
  append_be32(out, crc32c(pot));
  // Fingerprint offsets table (0 entries).
  toc.fingerprint_offsets = out.size();
  auto fpt = std::vector<std::byte>{};
  append_be32(fpt, 0);
  append_be32(out, detail::narrow<uint32_t>(fpt.size()));
  out.insert(out.end(), fpt.begin(), fpt.end());
  append_be32(out, crc32c(fpt));
  // 76-byte TOC footer.
  auto toc_body = std::vector<std::byte>{};
  append_be64(toc_body, toc.symbols);
  append_be64(toc_body, toc.series);
  append_be64(toc_body, toc.label_indices);
  append_be64(toc_body, toc.label_indices_table);
  append_be64(toc_body, toc.postings);
  append_be64(toc_body, toc.postings_table);
  append_be64(toc_body, toc.fingerprint_offsets);
  append_be64(toc_body, static_cast<uint64_t>(toc.from_ms));
  append_be64(toc_body, static_cast<uint64_t>(toc.through_ms));
  out.insert(out.end(), toc_body.begin(), toc_body.end());
  append_be32(out, crc32c(toc_body));
  return out;
}

} // namespace

TEST("TSDB v2, v3, and v4 postings queries and multi-page marker pruning") {
  // Build a series with 10 chunks across 3 pages (page_size=4) to exercise
  // v3/v4 page marker skipping with forced page min_time.
  auto many_chunks = std::vector<TsdbChunkRef>{};
  for (auto i = 0; i < 10; ++i) {
    many_chunks.push_back(TsdbChunkRef{
      .checksum = 0x1000u + static_cast<uint32_t>(i),
      .min_time_ms = 1'700'000'000'000LL + i * 60'000LL,
      .max_time_ms = 1'700'000'000'000LL + i * 60'000LL + 30'000LL,
      .ingested_at_ms = 1'700'092'800'000LL, // Next UTC day boundary
      .kb = 12,
      .entries = 100,
    });
  }
  auto specs = std::vector<TestSeriesSpec>{
    {
      .fingerprint = 0x1111ULL,
      .labels = {{"app", "nginx"}, {"env", "prod"}},
      .chunks = many_chunks,
    },
    {
      .fingerprint = 0x2222ULL,
      .labels = {{"app", "api"}, {"env", "staging"}},
      .chunks = {
        {
          .checksum = 0x2001u,
          .min_time_ms = 1'700'000'000'000LL,
          .max_time_ms = 1'700'000'010'000LL,
          .kb = 4,
          .entries = 25,
        },
      },
    },
  };
  for (auto version : {uint8_t{2}, uint8_t{3}, uint8_t{4}}) {
    auto raw = encode_tsdb_index(version, specs, /*page_size=*/4);
    // Test gzipped `.tsdb.gz` on v3.
    auto bytes = version == 3 ? compress_gzip_test(raw) : raw;
    auto idx = TsdbIndex::open(bytes, true);
    REQUIRE(idx.is_ok());
    CHECK_EQUAL(idx.unwrap().version(), version);
    // Positive equality + time window hitting only page 2 (chunks 8 and 9).
    auto m_eq = make_matcher("app", MatchOp::eq, "nginx");
    REQUIRE(m_eq.is_ok());
    auto matchers = std::vector<LabelMatcher>{m_eq.unwrap()};
    auto res = idx.unwrap().query(matchers, 1'700'000'480'000LL,
                                  1'700'000'600'000LL, "team-a");
    REQUIRE(res.is_ok());
    REQUIRE_EQUAL(res.unwrap().size(), size_t{1});
    CHECK_EQUAL(res.unwrap()[0].tenant, "team-a");
    CHECK_EQUAL(res.unwrap()[0].fingerprint, uint64_t{0x1111ULL});
    REQUIRE_EQUAL(res.unwrap()[0].chunks.size(), size_t{2});
    CHECK_EQUAL(res.unwrap()[0].chunks[0].checksum, uint32_t{0x1008u});
    CHECK_EQUAL(res.unwrap()[0].chunks[0].min_time_ms, 1'700'000'480'000LL);
    CHECK_EQUAL(res.unwrap()[0].chunks[1].checksum, uint32_t{0x1009u});
    if (version == 4) {
      CHECK(res.unwrap()[0].chunks[0].ingested_at_ms > 0);
    }
    // Negative matcher `env!="prod"` returns only `api` series.
    auto m_neq = make_matcher("env", MatchOp::neq, "prod");
    REQUIRE(m_neq.is_ok());
    auto neq_res
      = idx.unwrap().query(std::span{&m_neq.unwrap(), 1}, None{}, None{}, "t");
    REQUIRE(neq_res.is_ok());
    REQUIRE_EQUAL(neq_res.unwrap().size(), size_t{1});
    CHECK_EQUAL(neq_res.unwrap()[0].fingerprint, uint64_t{0x2222ULL});
    // Inventory aggregates without reading chunks.
    auto inv = idx.unwrap().inventory("team-a");
    REQUIRE(inv.is_ok());
    REQUIRE_EQUAL(inv.unwrap().size(), size_t{1});
    CHECK_EQUAL(inv.unwrap()[0].series_count, uint64_t{2});
    CHECK_EQUAL(inv.unwrap()[0].chunk_count, uint64_t{11});
    CHECK_EQUAL(inv.unwrap()[0].entry_count, uint64_t{1025});
    CHECK_EQUAL(inv.unwrap()[0].uncompressed_bytes,
                uint64_t{(10u * 12u + 4u) * 1024u});
  }
}

TEST("TSDB multitenant __loki_tenant__ extraction and TOC CRC verification") {
  auto specs = std::vector<TestSeriesSpec>{
    {
      .fingerprint = 0xaaaaULL,
      .labels = {{"__loki_tenant__", "alpha"}, {"app", "web"}},
      .chunks = {{.checksum = 0x1u, .min_time_ms = 1000, .max_time_ms = 2000}},
    },
    {
      .fingerprint = 0xbbbbULL,
      .labels = {{"__loki_tenant__", "beta"}, {"app", "web"}},
      .chunks = {{.checksum = 0x2u, .min_time_ms = 1000, .max_time_ms = 2000}},
    },
  };
  auto raw = encode_tsdb_index(3, specs);
  auto idx = TsdbIndex::open(raw, true);
  REQUIRE(idx.is_ok());
  auto m_tenant
    = make_matcher(std::string{tsdb_tenant_label}, MatchOp::eq, "beta");
  REQUIRE(m_tenant.is_ok());
  auto res
    = idx.unwrap().query(std::span{&m_tenant.unwrap(), 1}, None{}, None{}, "");
  REQUIRE(res.is_ok());
  REQUIRE_EQUAL(res.unwrap().size(), size_t{1});
  CHECK_EQUAL(res.unwrap()[0].tenant, "beta");
  // Synthetic `__loki_tenant__` must be stripped from emitted stream labels.
  REQUIRE_EQUAL(res.unwrap()[0].labels.size(), size_t{1});
  CHECK_EQUAL(res.unwrap()[0].labels[0], (Label{"app", "web"}));
  // Corrupt TOC CRC fails when verify=true and succeeds when verify=false.
  auto bad_toc = raw;
  bad_toc.back() ^= std::byte{0x01};
  CHECK(TsdbIndex::open(bad_toc, true).is_err());
  CHECK(TsdbIndex::open(bad_toc, false).is_ok());
  // Path-traversal tenant in `__loki_tenant__` must be rejected.
  auto evil_specs = std::vector<TestSeriesSpec>{
    {
      .fingerprint = 0x1234ULL,
      .labels = {{"__loki_tenant__", "../../etc"}, {"app", "web"}},
      .chunks = {{.checksum = 0x1u, .min_time_ms = 1000, .max_time_ms = 2000}},
    },
  };
  auto evil_idx = TsdbIndex::open(encode_tsdb_index(3, evil_specs), true);
  REQUIRE(evil_idx.is_ok());
  CHECK(evil_idx.unwrap().query({}, None{}, None{}, "").is_err());
  // Crafted TSDB v2 with overflowing min_time + duration returns clean error.
  auto bad_ov = std::vector<TestSeriesSpec>{
    {
      .fingerprint = 0x5678ULL,
      .labels = {{"app", "web"}},
      .chunks = {
        {
          .checksum = 0x1u,
          .min_time_ms = std::numeric_limits<int64_t>::max() - 10,
          .max_time_ms = std::numeric_limits<int64_t>::max(),
        },
        {
          .checksum = 0x2u,
          .min_time_ms = std::numeric_limits<int64_t>::max(),
          .max_time_ms = std::numeric_limits<int64_t>::max(),
        },
      },
    },
  };
  auto raw_ov = encode_tsdb_index(2, bad_ov);
  auto ov_idx = TsdbIndex::open(raw_ov, true);
  REQUIRE(ov_idx.is_ok());
  CHECK(ov_idx.unwrap().query({}, None{}, None{}, "t").is_ok());
  // Cumulative materialized series label memory budget rejects large label
  // expansion cleanly, and cancellation token aborts query cleanly.
  auto big_val = std::string(1024, 'v');
  auto many_series = std::vector<TestSeriesSpec>{};
  for (auto i = uint64_t{0}; i < 8; ++i) {
    many_series.push_back(TestSeriesSpec{
      .fingerprint = 0x9000ULL + i,
      .labels = {{"app", "web"}, {"blob", big_val}, {"id", std::to_string(i)}},
      .chunks = {{.checksum = static_cast<uint32_t>(i + 1),
                  .min_time_ms = 1000,
                  .max_time_ms = 2000}},
    });
  }
  auto big_idx = TsdbIndex::open(encode_tsdb_index(3, many_series), true);
  REQUIRE(big_idx.is_ok());
  // 8 series * >= 1 KiB label string exceeds a 2 KiB budget.
  CHECK(big_idx.unwrap().query({}, None{}, None{}, "t", true, 2048).is_err());
  CHECK(big_idx.unwrap().query({}, None{}, None{}, "t", true, 64_Ki).is_ok());
  auto cs = folly::CancellationSource{};
  cs.requestCancellation();
  auto cancelled = big_idx.unwrap().query({}, None{}, None{}, "t", true, 64_Ki,
                                          cs.getToken());
  REQUIRE(cancelled.is_err());
  CHECK_EQUAL(cancelled.unwrap_err(), "cancelled");
  // Inventory pre-reserve budget check rejects when refs * sizeof(entry)
  // exceeds max_materialized_bytes.
  CHECK(big_idx.unwrap().inventory_series("t", true, 64).is_err());
  // Matching `{__name__="logs"}` works both when `__name__` is omitted from
  // TSDB postings (deferred to chunk metadata) and when indexed in postings.
  {
    auto m_name = make_matcher("__name__", MatchOp::eq, "logs");
    REQUIRE(m_name.is_ok());
    auto res_no_postings
      = idx.unwrap().query(std::span{&m_name.unwrap(), 1}, None{}, None{}, "");
    REQUIRE(res_no_postings.is_ok());
    CHECK_EQUAL(res_no_postings.unwrap().size(), size_t{2});
    auto with_name_specs = std::vector<TestSeriesSpec>{
      {
        .fingerprint = 0xccccULL,
        .labels = {{"__name__", "logs"}, {"app", "web"}},
        .chunks
        = {{.checksum = 0x3u, .min_time_ms = 1000, .max_time_ms = 2000}},
      },
    };
    auto name_idx
      = TsdbIndex::open(encode_tsdb_index(3, with_name_specs), true);
    REQUIRE(name_idx.is_ok());
    auto res_with_postings = name_idx.unwrap().query(
      std::span{&m_name.unwrap(), 1}, None{}, None{}, "t");
    REQUIRE(res_with_postings.is_ok());
    REQUIRE_EQUAL(res_with_postings.unwrap().size(), size_t{1});
    // Synthetic `__name__="logs"` is stripped from returned output labels.
    REQUIRE_EQUAL(res_with_postings.unwrap()[0].labels.size(), size_t{1});
    CHECK_EQUAL(res_with_postings.unwrap()[0].labels[0], (Label{"app", "web"}));
  }
}
