//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "loki/push.hpp"
#include "tenzir/plugins/loki/chunk.hpp"
#include "tenzir/plugins/loki/dedup.hpp"
#include "tenzir/plugins/loki/delete_requests.hpp"
#include "tenzir/plugins/loki/filter.hpp"
#include "tenzir/plugins/loki/logql.hpp"
#include "tenzir/plugins/loki/storage.hpp"
#include "tenzir/plugins/loki/tsdb_index.hpp"

#include <tenzir/any.hpp>
#include <tenzir/async.hpp>
#include <tenzir/async/blocking_executor.hpp>
#include <tenzir/async/bounded_queue.hpp>
#include <tenzir/async/scope.hpp>
#include <tenzir/aws_iam.hpp>
#include <tenzir/azure_auth.hpp>
#include <tenzir/checked_math.hpp>
#include <tenzir/co_match.hpp>
#include <tenzir/data.hpp>
#include <tenzir/defaults.hpp>
#include <tenzir/detail/assert.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/detail/scope_guard.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/nova/array_builder.hpp>
#include <tenzir/nova/eval.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/operator/optimization.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/pipeline_metrics.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/pushdown/read.hpp>
#include <tenzir/si_literals.hpp>
#include <tenzir/startup_argument.hpp>
#include <tenzir/time.hpp>
#include <tenzir/variant.hpp>

#include <fmt/format.h>
#include <folly/CancellationToken.h>
#include <folly/coro/CurrentExecutor.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace tenzir::plugins::loki {

namespace {

constexpr auto schema_logs = std::string_view{"tenzir.loki"};
constexpr auto schema_delete_requests
  = std::string_view{"tenzir.loki.delete_request"};
constexpr auto schema_inventory = std::string_view{"tenzir.loki.inventory"};
constexpr auto azure_storage_scope
  = std::string_view{"https://storage.azure.com/.default"};
constexpr auto azure_auth_support
  = AzureAuthSupport{.web_identity = true, .scope = false};

constexpr auto message_queue_capacity = uint32_t{8};
constexpr auto max_concurrent_chunks = size_t{8};
constexpr auto max_index_bytes = size_t{512_Mi};
constexpr auto max_delete_requests_bytes = size_t{256_Mi};
constexpr auto max_period_tasks = size_t{1'000'000};
constexpr auto max_period_task_bytes = size_t{256_Mi};

enum class ReadMode {
  logs,
  delete_requests,
  inventory,
};

enum class DeletesMode {
  annotate,
  apply,
  ignore,
};

auto parse_mode(std::string_view value) -> Option<ReadMode> {
  if (value == "logs") {
    return ReadMode::logs;
  }
  if (value == "delete_requests") {
    return ReadMode::delete_requests;
  }
  if (value == "inventory") {
    return ReadMode::inventory;
  }
  return None{};
}

auto parse_deletes_mode(std::string_view value) -> Option<DeletesMode> {
  if (value == "annotate") {
    return DeletesMode::annotate;
  }
  if (value == "apply") {
    return DeletesMode::apply;
  }
  if (value == "ignore") {
    return DeletesMode::ignore;
  }
  return None{};
}

/// Converts an exclusive nanosecond upper bound `end` (`timestamp < end`) into
/// an equivalent inclusive nanosecond upper bound `end - 1`, or sets
/// `empty = true` when `end == int64_t::min()`.
auto explicit_inclusive_end_ns(Option<int64_t> explicit_end_ns) noexcept
  -> std::pair<Option<int64_t>, bool> {
  if (not explicit_end_ns) {
    return {None{}, false};
  }
  if (*explicit_end_ns == std::numeric_limits<int64_t>::min()) {
    return {None{}, true};
  }
  return {*explicit_end_ns - 1, false};
}

auto parse_tenant_arg(data const& value, location source,
                      diagnostic_handler& dh)
  -> failure_or<std::unordered_set<std::string>> {
  auto out = std::unordered_set<std::string>{};
  auto check_tenant = [&](std::string const& tenant) -> failure_or<void> {
    if (not is_valid_tenant_id(tenant)) {
      diagnostic::error("invalid `tenant` value `{}`", tenant)
        .primary(source)
        .hint("tenant IDs must be 1–150 bytes of `[a-zA-Z0-9!\\-_.*'()]` and "
              "must not be `.` or `..`")
        .emit(dh);
      return failure::promise();
    }
    return {};
  };
  if (auto const* s = try_as<std::string>(value)) {
    TRY(check_tenant(*s));
    out.insert(*s);
    return out;
  }
  if (auto const* lst = try_as<list>(value)) {
    for (auto const& item : *lst) {
      auto const* s = try_as<std::string>(item);
      if (not s) {
        diagnostic::error("`tenant` list elements must be strings")
          .primary(source)
          .emit(dh);
        return failure::promise();
      }
      TRY(check_tenant(*s));
      out.insert(*s);
    }
    if (out.empty()) {
      diagnostic::error("`tenant` list must not be empty")
        .primary(source)
        .emit(dh);
      return failure::promise();
    }
    return out;
  }
  auto inferred = type::infer(value);
  diagnostic::error("expected `string` or `list<string>` for `tenant`")
    .primary(source, "got `{}`", inferred ? inferred->kind() : type_kind{})
    .emit(dh);
  return failure::promise();
}

struct FromLokiStorageArgs {
  StartupArgument<nova::Secret> url;
  Option<located<std::string>> query;
  Option<located<data>> tenant;
  Option<located<time>> start;
  Option<located<time>> end;
  Option<located<bool>> pushdown;
  Option<located<std::string>> mode;
  Option<located<std::string>> deletes;
  Option<located<bool>> deduplicate;
  bool verify_checksums = true;
  Option<located<std::string>> index_cache;
  Option<StartupArgument<nova::Record>> aws_iam;
  bool anonymous = false;
  Option<StartupArgument<nova::Secret>> account_key;
  Option<StartupArgument<nova::Record>> azure_auth;
  location operator_location = location::unknown;
  OptimizationArgs<opt::Plan, opt::Projection> optimization;
};

/// Top-level fields needed in `mode="logs"`, derived from projection + filters.
struct LogFieldSelection {
  bool timestamp = true;
  bool labels = true;
  bool line = true;
  bool structured_metadata = true;
  bool tenant = true;
  bool chunk = true;
  bool deleted_by = true;
};

auto compute_log_fields(Option<ir::OptimizeProjection> const& projection,
                        std::vector<ast::expression> const& filters)
  -> LogFieldSelection {
  auto cols = pushdown::read_projection(projection, filters);
  if (not cols) {
    return LogFieldSelection{};
  }
  auto sel = LogFieldSelection{
    .timestamp = false,
    .labels = false,
    .line = false,
    .structured_metadata = false,
    .tenant = false,
    .chunk = false,
    .deleted_by = false,
  };
  for (auto const& name : *cols) {
    if (name == "timestamp") {
      sel.timestamp = true;
    } else if (name == "labels") {
      sel.labels = true;
    } else if (name == "line") {
      sel.line = true;
    } else if (name == "structured_metadata") {
      sel.structured_metadata = true;
    } else if (name == "tenant") {
      sel.tenant = true;
    } else if (name == "chunk") {
      sel.chunk = true;
    } else if (name == "deleted_by") {
      sel.deleted_by = true;
    }
  }
  return sel;
}

struct BatchMessage {
  nova::Events events;
  /// All bytes read from the archive, including those read to plan the scan.
  uint64_t bytes = 0;
  /// The bytes of the objects that the events were read from.
  uint64_t data_bytes = 0;
};

struct BytesMessage {
  uint64_t bytes = 0;
  uint64_t data_bytes = 0;
};

struct WarningMessage {
  std::string message;
};

struct ErrorMessage {
  std::string message;
  location source = location::unknown;
  std::string hint;
};

struct DoneMessage {};

using Message = variant<BatchMessage, BytesMessage, WarningMessage,
                        ErrorMessage, DoneMessage>;
using MessageQueue = tenzir::BoundedQueue<Message, true, true>;

struct RuntimeState {
  RuntimeState() : queue{message_queue_capacity} {
  }

  auto stop() -> void {
    cancel_source.requestCancellation();
  }

  auto is_stopping() const -> bool {
    return cancel_source.isCancellationRequested();
  }

  MessageQueue queue;
  folly::CancellationSource cancel_source;
  std::atomic<uint64_t> remaining_limit{std::numeric_limits<uint64_t>::max()};
};

struct ReaderConfig {
  std::shared_ptr<ArchiveStorage> storage;
  ReadMode mode = ReadMode::logs;
  DeletesMode deletes = DeletesMode::apply;
  bool deduplicate = true;
  bool verify_checksums = true;
  bool pushdown_enabled = true;
  Option<StreamSelector> explicit_selector;
  Option<std::unordered_set<std::string>> explicit_tenants;
  Option<int64_t> explicit_start_ns;
  Option<int64_t> explicit_end_ns;
  PushdownConstraints pushed_constraints;
  LogFieldSelection log_fields;
  Option<uint64_t> limit;
  bool has_residual_filters = false;
};

struct PrecomputedChunkMeta {
  Option<time> from;
  Option<time> through;
  std::string stream_hex;
  std::string checksum_hex;
  std::string_view codec_name;
  std::string key;
};

auto make_precomputed(ChunkHeader const& header, std::string physical_key)
  -> PrecomputedChunkMeta {
  return PrecomputedChunkMeta{
    .from = header.from_time(),
    .through = header.through_time(),
    .stream_hex = header.stream_hex(),
    .checksum_hex = header.checksum_hex(),
    .codec_name = to_string(header.codec),
    .key = physical_key.empty() ? header.key_string() : std::move(physical_key),
  };
}

auto append_log_row(nova::ArrayBuilder<nova::Record>& builder,
                    LogFieldSelection const& fields, ChunkHeader const& header,
                    PrecomputedChunkMeta const& pre, ChunkEntry const& entry,
                    std::span<DeleteRequest const* const> matched_deletes)
  -> void {
  auto row = builder.record();
  if (fields.timestamp) {
    row.field("timestamp").data(entry.timestamp());
  }
  if (fields.labels) {
    auto labels_rec = row.field("labels").record();
    for (auto const& label : header.labels) {
      labels_rec.field(label.name).data(std::string_view{label.value});
    }
  }
  if (fields.line) {
    row.field("line").data(std::string_view{entry.line});
  }
  if (fields.structured_metadata) {
    if (entry.structured_metadata.empty()) {
      row.field("structured_metadata").null();
    } else {
      auto sm_rec = row.field("structured_metadata").record();
      for (auto const& label : entry.structured_metadata) {
        sm_rec.field(label.name).data(std::string_view{label.value});
      }
    }
  }
  if (fields.tenant) {
    row.field("tenant").data(std::string_view{header.tenant});
  }
  if (fields.chunk) {
    auto chunk_rec = row.field("chunk").record();
    chunk_rec.field("key").data(std::string_view{pre.key});
    chunk_rec.field("fingerprint").data(std::string_view{pre.stream_hex});
    if (pre.from) {
      chunk_rec.field("from").data(*pre.from);
    } else {
      chunk_rec.field("from").null();
    }
    if (pre.through) {
      chunk_rec.field("through").data(*pre.through);
    } else {
      chunk_rec.field("through").null();
    }
    chunk_rec.field("checksum").data(std::string_view{pre.checksum_hex});
    chunk_rec.field("version").data(int64_t{header.version});
    chunk_rec.field("codec").data(pre.codec_name);
  }
  if (fields.deleted_by) {
    if (matched_deletes.empty()) {
      row.field("deleted_by").null();
    } else {
      auto del_list = row.field("deleted_by").list();
      for (auto const* req : matched_deletes) {
        auto item = del_list.record();
        item.field("request_id").data(std::string_view{req->request_id});
        item.field("query").data(std::string_view{req->query});
        if (auto t = req->start_time()) {
          item.field("start").data(*t);
        } else {
          item.field("start").null();
        }
        if (auto t = req->end_time()) {
          item.field("end").data(*t);
        } else {
          item.field("end").null();
        }
        item.field("status").data(std::string_view{req->status});
        if (auto t = req->created_at_time()) {
          item.field("created_at").data(*t);
        } else {
          item.field("created_at").null();
        }
        item.field("exact").data(req->is_exact());
      }
    }
  }
}

auto finish_batch(nova::ArrayBuilder<nova::Record>& builder,
                  std::string_view schema) -> nova::Events {
  auto data = builder.finish();
  auto length = data.length();
  builder = nova::ArrayBuilder<nova::Record>{};
  return nova::Events{std::move(data), nova::storage::BitMap{length, true},
                      nova::Events::Meta::make_empty(length, schema)};
}

auto enqueue_msg(std::shared_ptr<RuntimeState> const& runtime, Message msg,
                 folly::CancellationToken token) -> Task<bool> {
  auto res = co_await folly::coro::co_awaitTry(folly::coro::co_withCancellation(
    token, runtime->queue.enqueue(std::move(msg))));
  co_return not res.hasException();
}

struct ChunkFetchOutcome {
  std::string physical_key;
  uint64_t raw_bytes = 0;
  bool ordered_by_from = false;
  int64_t safe_watermark_ns = std::numeric_limits<int64_t>::lowest();
  Option<DecodedChunk> chunk;
  Option<std::string> warning;
};

/// Standalone value-taking coroutine worker spawned inside `async_scope`.
/// Never captures local stack references across suspension points.
auto fetch_and_decode_chunk(std::shared_ptr<ArchiveStorage> storage,
                            ChunkTask task, DecodeOptions opts,
                            bool use_key_lookup, bool ordered_by_from,
                            int64_t safe_watermark_ns,
                            folly::CancellationToken token)
  -> Task<ChunkFetchOutcome> {
  if (task.parsed_key) {
    opts.expected_checksum = task.parsed_key->checksum;
  }
  opts.cancel_token = token;
  auto outcome = co_await spawn_blocking(
    [storage = std::move(storage), task = std::move(task), opts, use_key_lookup,
     ordered_by_from, safe_watermark_ns, token]() -> ChunkFetchOutcome {
      auto blocking_guard = ScopedBlockingWorker{};
      if (token.isCancellationRequested()) {
        return ChunkFetchOutcome{.physical_key = task.key};
      }
      auto bytes = std::vector<std::byte>{};
      auto physical_key = task.key;
      if (use_key_lookup and task.parsed_key) {
        auto res = storage->read_chunk_for_key(*task.parsed_key,
                                               opts.max_chunk_bytes, token);
        if (not res) {
          if (token.isCancellationRequested()) {
            return ChunkFetchOutcome{.physical_key = task.key};
          }
          return ChunkFetchOutcome{
            .physical_key = task.key,
            .warning = fmt::format("skipping unreadable Loki chunk `{}`: {}",
                                   task.key, res.unwrap_err()),
          };
        }
        physical_key = std::move(res.unwrap().physical_key);
        bytes = std::move(res.unwrap().bytes);
      } else {
        auto res = storage->read_object(task.path, opts.max_chunk_bytes, token);
        if (not res) {
          if (token.isCancellationRequested()) {
            return ChunkFetchOutcome{.physical_key = task.key};
          }
          return ChunkFetchOutcome{
            .physical_key = task.key,
            .warning = fmt::format("skipping unreadable Loki chunk `{}`: {}",
                                   task.key, res.unwrap_err()),
          };
        }
        bytes = std::move(res).unwrap();
      }
      auto raw_size = uint64_t{bytes.size()};
      auto decoded = decode_chunk(bytes, opts);
      if (not decoded) {
        if (token.isCancellationRequested()) {
          return ChunkFetchOutcome{.physical_key = physical_key};
        }
        return ChunkFetchOutcome{
          .physical_key = physical_key,
          .raw_bytes = raw_size,
          .warning = fmt::format("skipping corrupt Loki chunk `{}`: {}",
                                 physical_key, decoded.unwrap_err()),
        };
      }
      if (opts.verify and task.parsed_key) {
        if (auto match = verify_chunk_matches_key(decoded.unwrap().header,
                                                  *task.parsed_key);
            not match) {
          return ChunkFetchOutcome{
            .physical_key = physical_key,
            .raw_bytes = raw_size,
            .warning = fmt::format("skipping corrupt Loki chunk `{}`: {}",
                                   physical_key, match.unwrap_err()),
          };
        }
      }
      return ChunkFetchOutcome{
        .physical_key = std::move(physical_key),
        .raw_bytes = raw_size,
        .ordered_by_from = ordered_by_from,
        .safe_watermark_ns = safe_watermark_ns,
        .chunk = std::move(decoded).unwrap(),
      };
    });
  co_return outcome;
}

auto load_delete_requests(ReaderConfig const& cfg,
                          ArchiveDiscovery const& discovery,
                          std::shared_ptr<RuntimeState> const& runtime,
                          folly::CancellationToken token, uint64_t& bytes_read,
                          bool fail_closed, bool emit_warnings)
  -> Task<Option<std::vector<DeleteRequest>>> {
  if (discovery.delete_requests_error) {
    if (fail_closed) {
      co_await enqueue_msg(runtime,
                           ErrorMessage{
                             .message = *discovery.delete_requests_error,
                             .hint = "pass `deletes=\"ignore\"` to bypass "
                                     "delete-request discovery",
                           },
                           token);
      co_return None{};
    }
    co_await enqueue_msg(
      runtime, WarningMessage{*discovery.delete_requests_error}, token);
    co_return std::vector<DeleteRequest>{};
  }
  if (not discovery.delete_requests_path) {
    co_return std::vector<DeleteRequest>{};
  }
  auto path = *discovery.delete_requests_path;
  auto loaded = co_await spawn_blocking(
    [storage = cfg.storage, path, verify = cfg.verify_checksums, token]()
      -> Result<std::pair<uint64_t, ParsedDeleteRequests>, std::string> {
      auto blocking_guard = ScopedBlockingWorker{};
      TRY(auto raw,
          storage->read_object(path, max_delete_requests_bytes, token));
      auto raw_size = uint64_t{raw.size()};
      TRY(auto parsed,
          parse_delete_requests_auto(raw, verify, max_delete_requests_bytes));
      return std::pair{raw_size, std::move(parsed)};
    });
  if (not loaded) {
    if (token.isCancellationRequested()) {
      co_return None{};
    }
    auto display_path = std::filesystem::path{path}.filename().string();
    auto msg = fmt::format("failed to read Loki delete requests "
                           "`index/delete_requests/{}`: {}",
                           display_path, loaded.unwrap_err());
    if (fail_closed) {
      co_await enqueue_msg(runtime,
                           ErrorMessage{
                             .message = std::move(msg),
                             .hint = "pass `deletes=\"ignore\"` to read chunks "
                                     "without applying delete requests",
                           },
                           token);
      co_return None{};
    }
    co_await enqueue_msg(runtime, WarningMessage{std::move(msg)}, token);
    co_return std::vector<DeleteRequest>{};
  }
  bytes_read += loaded.unwrap().first;
  if (emit_warnings) {
    for (auto& warning : loaded.unwrap().second.warnings) {
      if (not co_await enqueue_msg(runtime, WarningMessage{std::move(warning)},
                                   token)) {
        co_return None{};
      }
    }
  }
  co_return std::move(loaded.unwrap().second.requests);
}

auto run_delete_requests_mode(ReaderConfig const& cfg,
                              ArchiveDiscovery const& discovery,
                              std::shared_ptr<RuntimeState> const& runtime,
                              folly::CancellationToken token) -> Task<void> {
  auto bytes_read = uint64_t{0};
  auto maybe_requests
    = co_await load_delete_requests(cfg, discovery, runtime, token, bytes_read,
                                    /*fail_closed=*/true,
                                    /*emit_warnings=*/false);
  if (not maybe_requests) {
    co_return;
  }
  auto const& requests = *maybe_requests;
  auto [inc_end_ns, empty_end] = explicit_inclusive_end_ns(cfg.explicit_end_ns);
  if (empty_end
      or (cfg.explicit_start_ns and inc_end_ns
          and *cfg.explicit_start_ns > *inc_end_ns)) {
    if (bytes_read > 0) {
      co_await enqueue_msg(
        runtime, BytesMessage{.bytes = bytes_read, .data_bytes = bytes_read},
        token);
    }
    co_return;
  }
  auto builder = nova::ArrayBuilder<nova::Record>{};
  auto const batch_size = defaults::import::nova_parser_batch_size;
  auto min_ms = cfg.explicit_start_ns
                  ? Option<int64_t>{ceil_ns_to_ms(*cfg.explicit_start_ns)}
                  : None{};
  auto max_ms
    = inc_end_ns ? Option<int64_t>{floor_ns_to_ms(*inc_end_ns)} : None{};
  for (auto const& req : requests) {
    if (cfg.explicit_tenants
        and not cfg.explicit_tenants->contains(req.tenant)) {
      continue;
    }
    if (min_ms and req.end_ms < *min_ms) {
      continue;
    }
    if (max_ms and req.start_ms > *max_ms) {
      continue;
    }
    auto row = builder.record();
    row.field("request_id").data(std::string_view{req.request_id});
    row.field("tenant").data(std::string_view{req.tenant});
    row.field("query").data(std::string_view{req.query});
    if (auto t = req.start_time()) {
      row.field("start").data(*t);
    } else {
      row.field("start").null();
    }
    if (auto t = req.end_time()) {
      row.field("end").data(*t);
    } else {
      row.field("end").null();
    }
    row.field("status").data(std::string_view{req.status});
    if (auto t = req.created_at_time()) {
      row.field("created_at").data(*t);
    } else {
      row.field("created_at").null();
    }
    row.field("exact").data(req.is_exact());
    if (static_cast<size_t>(builder.length()) >= batch_size) {
      auto const bytes = std::exchange(bytes_read, 0);
      auto msg = BatchMessage{
        .events = finish_batch(builder, schema_delete_requests),
        .bytes = bytes,
        .data_bytes = bytes,
      };
      if (not co_await enqueue_msg(runtime, std::move(msg), token)) {
        co_return;
      }
    }
  }
  if (builder.length() > 0) {
    co_await enqueue_msg(runtime,
                         BatchMessage{
                           .events
                           = finish_batch(builder, schema_delete_requests),
                           .bytes = bytes_read,
                           .data_bytes = bytes_read,
                         },
                         token);
  } else if (bytes_read > 0) {
    co_await enqueue_msg(
      runtime, BytesMessage{.bytes = bytes_read, .data_bytes = bytes_read},
      token);
  }
}

auto run_inventory_mode(ReaderConfig const& cfg,
                        ArchiveDiscovery const& discovery,
                        std::shared_ptr<RuntimeState> const& runtime,
                        folly::CancellationToken token) -> Task<void> {
  auto bytes_read = uint64_t{0};
  auto [inc_end_ns, empty_end] = explicit_inclusive_end_ns(cfg.explicit_end_ns);
  if (empty_end
      or (cfg.explicit_start_ns and inc_end_ns
          and *cfg.explicit_start_ns > *inc_end_ns)) {
    co_return;
  }
  auto maybe_requests
    = co_await load_delete_requests(cfg, discovery, runtime, token, bytes_read,
                                    /*fail_closed=*/false,
                                    /*emit_warnings=*/false);
  struct InventoryRow {
    bool initialized = false;
    std::string tenant;
    Option<std::string> period;
    Option<int64_t> min_time_ms;
    Option<int64_t> max_time_ms;
    int64_t index_files = 0;
    Option<int64_t> series;
    int64_t chunks = 0;
    Option<int64_t> entries;
    Option<int64_t> uncompressed_bytes;
    Option<int64_t> compressed_bytes;
    std::unordered_set<uint64_t> seen_series;
    std::set<std::tuple<uint64_t, int64_t, int64_t, uint32_t>> seen_chunks;
  };
  auto rows
    = std::map<std::pair<std::string, Option<std::string>>, InventoryRow>{};
  auto merge_bounds = [](InventoryRow& target, Option<int64_t> from_ms,
                         Option<int64_t> through_ms) {
    if (from_ms
        and (not target.min_time_ms or *from_ms < *target.min_time_ms)) {
      target.min_time_ms = *from_ms;
    }
    if (through_ms
        and (not target.max_time_ms or *through_ms > *target.max_time_ms)) {
      target.max_time_ms = *through_ms;
    }
  };
  if (discovery.has_index) {
    for (auto const& file : discovery.index_files) {
      if (token.isCancellationRequested()) {
        co_return;
      }
      auto loaded = co_await spawn_blocking(
        [storage = cfg.storage, file, verify = cfg.verify_checksums, token]()
          -> Result<std::tuple<uint64_t, std::vector<TsdbInventorySeries>,
                               std::vector<std::string>>,
                    std::string> {
          auto blocking_guard = ScopedBlockingWorker{};
          auto warnings = std::vector<std::string>{};
          TRY(auto opened, storage->open_tsdb_index(
                             file, verify, max_index_bytes, warnings, token));
          TRY(auto list, opened.index.inventory_series(file.default_tenant,
                                                       verify, 256_Mi, token));
          return std::tuple{opened.external_bytes, std::move(list),
                            std::move(warnings)};
        });
      if (not loaded) {
        if (token.isCancellationRequested()) {
          co_return;
        }
        co_await enqueue_msg(
          runtime,
          WarningMessage{
            fmt::format("failed to read TSDB index `{}/{}`: {}", file.period,
                        std::filesystem::path{file.path}.filename().string(),
                        loaded.unwrap_err())},
          token);
        continue;
      }
      auto& [sz, series_list, warnings] = loaded.unwrap();
      bytes_read += sz;
      for (auto& w : warnings) {
        co_await enqueue_msg(runtime, WarningMessage{std::move(w)}, token);
      }
      // Track which `(tenant, period)` rows this index file contributed to so
      // `index_files` counts distinct files per `(tenant, period)`.
      auto touched_tenants = std::unordered_set<std::string>{};
      for (auto const& s : series_list) {
        if (cfg.explicit_tenants
            and not cfg.explicit_tenants->contains(s.tenant)) {
          continue;
        }
        auto key = std::pair{s.tenant, Option<std::string>{file.period}};
        auto& acc = rows[key];
        if (not acc.initialized) {
          acc.initialized = true;
          acc.tenant = s.tenant;
          acc.period = file.period;
          acc.series = int64_t{0};
          acc.entries = int64_t{0};
          acc.uncompressed_bytes = int64_t{0};
        }
        if (touched_tenants.insert(s.tenant).second) {
          acc.index_files += 1;
        }
        if (acc.seen_series.insert(s.fingerprint).second) {
          *acc.series += 1;
        }
        for (auto const& c : s.chunks) {
          auto ckey = std::tuple{s.fingerprint, c.min_time_ms, c.max_time_ms,
                                 c.checksum};
          if (not acc.seen_chunks.insert(ckey).second) {
            continue;
          }
          acc.chunks += 1;
          *acc.entries += int64_t{c.entries};
          *acc.uncompressed_bytes += int64_t{c.kb} * 1024;
          merge_bounds(acc, c.min_time_ms, c.max_time_ms);
        }
      }
    }
  } else {
    for (auto const& task : discovery.direct_chunks) {
      auto tenant = task.parsed_key ? task.parsed_key->tenant : std::string{};
      if (cfg.explicit_tenants and not cfg.explicit_tenants->contains(tenant)) {
        continue;
      }
      auto key = std::pair{tenant, Option<std::string>{None{}}};
      auto& acc = rows[key];
      if (not acc.initialized) {
        acc.initialized = true;
        acc.tenant = tenant;
        acc.period = None{};
        acc.compressed_bytes = int64_t{0};
      }
      acc.chunks += 1;
      *acc.compressed_bytes += task.size;
      if (task.parsed_key) {
        merge_bounds(acc, task.parsed_key->from_ms,
                     task.parsed_key->through_ms);
      }
    }
  }
  auto min_ms = cfg.explicit_start_ns
                  ? Option<int64_t>{ceil_ns_to_ms(*cfg.explicit_start_ns)}
                  : None{};
  auto max_ms
    = inc_end_ns ? Option<int64_t>{floor_ns_to_ms(*inc_end_ns)} : None{};
  auto builder = nova::ArrayBuilder<nova::Record>{};
  auto const batch_size = defaults::import::nova_parser_batch_size;
  for (auto const& [_, acc] : rows) {
    if (min_ms and acc.max_time_ms and *acc.max_time_ms < *min_ms) {
      continue;
    }
    if (max_ms and acc.min_time_ms and *acc.min_time_ms > *max_ms) {
      continue;
    }
    auto row = builder.record();
    row.field("tenant").data(std::string_view{acc.tenant});
    if (acc.period) {
      row.field("period").data(std::string_view{*acc.period});
    } else {
      row.field("period").null();
    }
    if (auto t = acc.min_time_ms.and_then(ms_to_time)) {
      row.field("from").data(*t);
    } else {
      row.field("from").null();
    }
    if (auto t = acc.max_time_ms.and_then(ms_to_time)) {
      row.field("through").data(*t);
    } else {
      row.field("through").null();
    }
    row.field("index_files").data(acc.index_files);
    if (acc.series) {
      row.field("series").data(*acc.series);
    } else {
      row.field("series").null();
    }
    row.field("chunks").data(acc.chunks);
    if (acc.entries) {
      row.field("entries").data(*acc.entries);
    } else {
      row.field("entries").null();
    }
    if (acc.uncompressed_bytes) {
      row.field("uncompressed_bytes").data(*acc.uncompressed_bytes);
    } else {
      row.field("uncompressed_bytes").null();
    }
    if (acc.compressed_bytes) {
      row.field("compressed_bytes").data(*acc.compressed_bytes);
    } else {
      row.field("compressed_bytes").null();
    }
    // Count only delete requests for this tenant whose `[start, end]` overlaps
    // this inventory row's time window.
    auto dr_count = int64_t{0};
    if (maybe_requests) {
      auto row_min = acc.min_time_ms;
      auto row_max = acc.max_time_ms;
      if ((not row_min or not row_max) and acc.period) {
        if (auto pstart = period_table_start_ms(*acc.period)) {
          if (auto pend = checked_add(*pstart, int64_t{86'400'000 - 1})) {
            row_min = *pstart;
            row_max = *pend;
          }
        }
      }
      for (auto const& req : *maybe_requests) {
        if (req.tenant != acc.tenant) {
          continue;
        }
        if (row_min and req.end_ms < *row_min) {
          continue;
        }
        if (row_max and req.start_ms > *row_max) {
          continue;
        }
        dr_count += 1;
      }
    }
    row.field("delete_requests").data(dr_count);
    if (static_cast<size_t>(builder.length()) >= batch_size) {
      auto const bytes = std::exchange(bytes_read, 0);
      if (not co_await enqueue_msg(runtime,
                                   BatchMessage{
                                     .events
                                     = finish_batch(builder, schema_inventory),
                                     .bytes = bytes,
                                     .data_bytes = bytes,
                                   },
                                   token)) {
        co_return;
      }
    }
  }
  if (builder.length() > 0) {
    co_await enqueue_msg(runtime,
                         BatchMessage{
                           .events = finish_batch(builder, schema_inventory),
                           .bytes = bytes_read,
                           .data_bytes = bytes_read,
                         },
                         token);
  } else if (bytes_read > 0) {
    co_await enqueue_msg(
      runtime, BytesMessage{.bytes = bytes_read, .data_bytes = bytes_read},
      token);
  }
}

auto build_effective_constraints(ReaderConfig const& cfg)
  -> PushdownConstraints {
  auto eff = PushdownConstraints{};
  if (cfg.explicit_start_ns) {
    eff.min_time_ns = *cfg.explicit_start_ns;
  }
  auto [inc_end_ns, empty_end] = explicit_inclusive_end_ns(cfg.explicit_end_ns);
  if (empty_end) {
    eff.impossible = true;
  } else if (inc_end_ns) {
    eff.max_time_ns = *inc_end_ns;
  }
  if (eff.min_time_ns and eff.max_time_ns
      and *eff.min_time_ns > *eff.max_time_ns) {
    eff.impossible = true;
  }
  if (cfg.explicit_tenants) {
    eff.allowed_tenants = *cfg.explicit_tenants;
  }
  if (cfg.explicit_selector) {
    eff.label_matchers = cfg.explicit_selector->matchers;
  }
  if (cfg.pushdown_enabled) {
    eff.intersect_with(cfg.pushed_constraints);
  }
  return eff;
}

/// Processes a batch of `ChunkTask`s (either one TSDB period or indexless chunk
/// list) with bounded concurrency, stream-order draining, deduplication, and
/// delete-request evaluation.
///
/// `future_watermark_ns`:
/// - `None` when no subsequent periods can yield chunks for any stream in this
///   batch (single or final period, or indexless with all keys parsed):
///   switching streams retires the previous stream completely.
/// - `Option<int64_t>{W}` when later periods may revisit streams with
///   timestamps `>= W`: per-stream watermarks are clamped to `<= W`, and
///   switching streams retires only entries `< W`.
auto process_chunk_tasks(
  ReaderConfig const& cfg, PushdownConstraints const& constraints,
  std::vector<ChunkTask>& tasks, bool use_key_lookup, bool ordered_chunks,
  Option<int64_t> future_watermark_ns,
  std::vector<DeleteRequest> const& delete_requests, StreamDeduplicator& dedup,
  nova::ArrayBuilder<nova::Record>& builder, uint64_t& pending_bytes,
  uint64_t& pending_data_bytes, uint64_t& emitted_rows,
  std::shared_ptr<RuntimeState> const& runtime, folly::CancellationToken token)
  -> Task<bool> {
  if (tasks.empty()) {
    co_return true;
  }
  std::ranges::sort(tasks, [](ChunkTask const& a, ChunkTask const& b) {
    auto key_of = [](ChunkTask const& t) {
      if (t.parsed_key) {
        return std::tuple{true,
                          t.parsed_key->tenant,
                          t.parsed_key->fingerprint,
                          t.parsed_key->from_ms,
                          t.parsed_key->through_ms,
                          t.parsed_key->checksum,
                          t.path};
      }
      return std::tuple{false,      std::string{}, uint64_t{0}, int64_t{0},
                        int64_t{0}, uint32_t{0},   t.path};
    };
    return key_of(a) < key_of(b);
  });
  // Compute safe suffix-minimum `from_ns` per stream for ordered chunks,
  // clamped against `future_watermark_ns` when subsequent periods exist.
  auto watermarks = std::vector<int64_t>(
    tasks.size(), std::numeric_limits<int64_t>::lowest());
  if (ordered_chunks) {
    for (auto i = tasks.size(); i > 0; --i) {
      auto idx = i - 1;
      if (not tasks[idx].parsed_key) {
        continue;
      }
      auto from_t = ms_to_time(tasks[idx].parsed_key->from_ms);
      auto from_ns = from_t ? from_t->time_since_epoch().count()
                            : std::numeric_limits<int64_t>::lowest();
      auto wm = from_ns;
      if (idx + 1 < tasks.size() and tasks[idx + 1].parsed_key
          and tasks[idx + 1].parsed_key->tenant == tasks[idx].parsed_key->tenant
          and tasks[idx + 1].parsed_key->fingerprint
                == tasks[idx].parsed_key->fingerprint) {
        wm = std::min(wm, watermarks[idx + 1]);
      }
      if (future_watermark_ns) {
        wm = std::min(wm, *future_watermark_ns);
      }
      watermarks[idx] = wm;
    }
  }
  auto const batch_size = defaults::import::nova_parser_batch_size;
  // Use single-chunk lookahead for small absorbed `head` limits so we avoid
  // fetching extra chunks when the first chunk already satisfies the limit.
  auto const max_in_flight
    = (cfg.limit and *cfg.limit <= 64) ? size_t{1} : max_concurrent_chunks;
  auto current_batch_limit = [&]() -> size_t {
    if (not cfg.limit) {
      return batch_size;
    }
    auto rem = runtime->remaining_limit.load(std::memory_order_relaxed);
    return std::min<size_t>(batch_size,
                            static_cast<size_t>(std::max<uint64_t>(1, rem)));
  };
  auto flush_builder = [&]() -> Task<bool> {
    if (builder.length() == 0) {
      co_return true;
    }
    auto msg = BatchMessage{
      .events = finish_batch(builder, schema_logs),
      .bytes = std::exchange(pending_bytes, 0),
      .data_bytes = std::exchange(pending_data_bytes, 0),
    };
    if (not co_await enqueue_msg(runtime, std::move(msg), token)) {
      co_return false;
    }
    // Yield after flushing so downstream `process_task` / `head` can decrement
    // `remaining_` and cancel promptly before we schedule the next chunk.
    co_await folly::coro::co_reschedule_on_current_executor;
    co_return not token.isCancellationRequested();
  };
  auto decode_opts = DecodeOptions{
    .verify = cfg.verify_checksums,
    .min_time_ns = constraints.min_time_ns,
    .max_time_ns = constraints.max_time_ns,
  };
  auto ok = true;
  co_await async_scope([&](AsyncScope& scope) -> Task<void> {
    auto in_flight = std::deque<AsyncHandle<ChunkFetchOutcome>>{};
    auto next_idx = size_t{0};
    auto fill_window = [&]() {
      while (in_flight.size() < max_in_flight and next_idx < tasks.size()
             and not token.isCancellationRequested()) {
        auto idx = next_idx++;
        auto ordered = ordered_chunks and tasks[idx].parsed_key.has_value();
        in_flight.push_back(scope.spawn(fetch_and_decode_chunk(
          cfg.storage, tasks[idx], decode_opts, use_key_lookup, ordered,
          watermarks[idx], token)));
      }
    };
    fill_window();
    while (not in_flight.empty() and not token.isCancellationRequested()) {
      auto handle = std::move(in_flight.front());
      in_flight.pop_front();
      auto joined = co_await handle.try_join();
      if (not joined) {
        ok = false;
        co_return;
      }
      auto& outcome = *joined;
      pending_bytes += outcome.raw_bytes;
      if (outcome.chunk) {
        pending_data_bytes += outcome.raw_bytes;
      }
      if (outcome.warning) {
        if (not co_await enqueue_msg(
              runtime, WarningMessage{std::move(*outcome.warning)}, token)) {
          ok = false;
          co_return;
        }
        fill_window();
        continue;
      }
      if (not outcome.chunk) {
        fill_window();
        continue;
      }
      auto const& chunk = *outcome.chunk;
      auto const& header = chunk.header;
      auto const& selector_labels
        = header.all_labels.empty() ? header.labels : header.all_labels;
      if (not constraints.allows_tenant(header.tenant)) {
        fill_window();
        continue;
      }
      if (cfg.explicit_selector
          and not cfg.explicit_selector->matches(selector_labels)) {
        fill_window();
        continue;
      }
      auto label_match = true;
      for (auto const& matcher : constraints.label_matchers) {
        auto val = std::string_view{};
        for (auto const& lbl : selector_labels) {
          if (lbl.name == matcher.name) {
            val = lbl.value;
            break;
          }
        }
        if (not matcher.matches(val)) {
          label_match = false;
          break;
        }
      }
      if (not label_match) {
        fill_window();
        continue;
      }
      auto stream_deletes = std::vector<DeleteRequest const*>{};
      if (cfg.deletes != DeletesMode::ignore) {
        for (auto const& req : delete_requests) {
          if (header.from_ms <= req.end_ms and header.through_ms >= req.start_ms
              and req.matches_stream(header.tenant, selector_labels)) {
            stream_deletes.push_back(&req);
          }
        }
      }
      if (cfg.deduplicate) {
        if (outcome.ordered_by_from) {
          auto safe_wm = outcome.safe_watermark_ns;
          for (auto const& e : chunk.entries) {
            safe_wm = std::min(safe_wm, e.timestamp_ns);
          }
          dedup.begin_ordered_chunk(header.tenant, header.fingerprint, safe_wm,
                                    future_watermark_ns);
        } else {
          dedup.begin_unordered_chunk(header.tenant, header.fingerprint);
        }
      }
      auto pre = make_precomputed(header, outcome.physical_key);
      auto matched_deletes = std::vector<DeleteRequest const*>{};
      for (auto const& entry : chunk.entries) {
        if (cfg.explicit_start_ns
            and entry.timestamp_ns < *cfg.explicit_start_ns) {
          continue;
        }
        if (cfg.explicit_end_ns
            and entry.timestamp_ns >= *cfg.explicit_end_ns) {
          continue;
        }
        if (constraints.min_time_ns
            and entry.timestamp_ns < *constraints.min_time_ns) {
          continue;
        }
        if (constraints.max_time_ns
            and entry.timestamp_ns > *constraints.max_time_ns) {
          continue;
        }
        if (cfg.deduplicate) {
          auto accepted = dedup.accept(entry);
          if (not accepted) {
            co_await enqueue_msg(runtime,
                                 ErrorMessage{
                                   .message = accepted.unwrap_err(),
                                 },
                                 token);
            ok = false;
            co_return;
          }
          if (not accepted.unwrap()) {
            continue;
          }
        }
        matched_deletes.clear();
        if (not stream_deletes.empty()) {
          for (auto const* req : stream_deletes) {
            if (req->matches_timestamp(entry.timestamp_ns)
                and req->matches_line(entry.line)) {
              matched_deletes.push_back(req);
            }
          }
          if (cfg.deletes == DeletesMode::apply
              and not matched_deletes.empty()) {
            continue;
          }
        }
        append_log_row(
          builder, cfg.log_fields, header, pre, entry,
          cfg.deletes == DeletesMode::annotate
            ? std::span<DeleteRequest const* const>{matched_deletes}
            : std::span<DeleteRequest const* const>{});
        emitted_rows += 1;
        if (not cfg.has_residual_filters and cfg.limit
            and emitted_rows >= *cfg.limit) {
          std::ignore = co_await flush_builder();
          ok = false;
          co_return;
        }
        if (static_cast<size_t>(builder.length()) >= current_batch_limit()) {
          if (not co_await flush_builder()) {
            ok = false;
            co_return;
          }
        }
      }
      // Flush at chunk boundaries only when an absorbed `head` limit is active
      // so downstream `head` / residual-filter `remaining_` checks can cancel
      // promptly without hurting steady-state batch throughput.
      if (cfg.limit and builder.length() > 0) {
        if (not co_await flush_builder()) {
          ok = false;
          co_return;
        }
      }
      fill_window();
    }
  });
  co_return ok;
}

auto run_logs_mode(ReaderConfig const& cfg, ArchiveDiscovery const& discovery,
                   PushdownConstraints const& constraints,
                   std::shared_ptr<RuntimeState> const& runtime,
                   folly::CancellationToken token) -> Task<void> {
  if (discovery.single_file and cfg.deletes == DeletesMode::apply) {
    co_await enqueue_msg(
      runtime,
      ErrorMessage{
        .message = "`deletes=\"apply\"` requires a Loki archive directory to "
                   "verify `index/delete_requests/` and cannot be used with a "
                   "single standalone chunk file",
        .hint = "pass `deletes=\"ignore\"` to read a standalone chunk file "
                "without an archive delete store, or point `from_loki_storage` "
                "at the full Loki archive directory",
      },
      token);
    co_return;
  }
  auto pending_bytes = uint64_t{0};
  // Unlike `pending_bytes`, leaves out the indexes and delete requests that
  // plan the scan, and the chunks that could not be decoded.
  auto pending_data_bytes = uint64_t{0};
  auto delete_requests = std::vector<DeleteRequest>{};
  if (cfg.deletes != DeletesMode::ignore) {
    auto fail_closed = cfg.deletes == DeletesMode::apply;
    auto maybe_reqs
      = co_await load_delete_requests(cfg, discovery, runtime, token,
                                      pending_bytes, fail_closed,
                                      /*emit_warnings=*/not fail_closed);
    if (not maybe_reqs) {
      co_return;
    }
    delete_requests = std::move(*maybe_reqs);
    // In `deletes="apply"`, fail closed before emitting any rows if any
    // applicable delete request uses an unparseable or unsupported pipeline.
    // Delete requests match exact millisecond timestamps (`start_ms * 1e6 <=
    // ts_ns <= end_ms * 1e6`), so use tight inward ms bounds (`ceil` for
    // `min_time_ns`, `floor` for inclusive `max_time_ns`) to avoid false
    // rejections on sub-millisecond boundaries.
    if (cfg.deletes == DeletesMode::apply) {
      auto min_ms = constraints.min_time_ns
                      ? Option<int64_t>{ceil_ns_to_ms(*constraints.min_time_ns)}
                      : None{};
      auto max_ms
        = constraints.max_time_ns
            ? Option<int64_t>{floor_ns_to_ms(*constraints.max_time_ns)}
            : None{};
      for (auto const& req : delete_requests) {
        if (not constraints.allows_tenant(req.tenant)) {
          continue;
        }
        if (min_ms and req.end_ms < *min_ms) {
          continue;
        }
        if (max_ms and req.start_ms > *max_ms) {
          continue;
        }
        if (not req.is_exact()) {
          co_await enqueue_msg(
            runtime,
            ErrorMessage{
              .message = fmt::format("cannot apply delete request `{}` for "
                                     "tenant `{}` with unsupported LogQL "
                                     "pipeline `{}`",
                                     req.request_id, req.tenant, req.query),
              .hint = "use `deletes=\"annotate\"` to inspect potential matches "
                      "or `deletes=\"ignore\"` to bypass deletion filtering",
            },
            token);
          co_return;
        }
      }
    }
  }
  auto dedup = StreamDeduplicator{};
  auto builder = nova::ArrayBuilder<nova::Record>{};
  auto emitted_rows = uint64_t{0};
  if (discovery.has_index) {
    auto matchers = constraints.label_matchers;
    if (constraints.allowed_tenants
        and not constraints.allowed_tenants->empty()) {
      if (constraints.allowed_tenants->size() == 1) {
        if (auto m = make_matcher(std::string{tsdb_tenant_label}, MatchOp::eq,
                                  *constraints.allowed_tenants->begin())) {
          matchers.push_back(std::move(m).unwrap());
        }
      } else {
        auto pattern = std::string{};
        auto first = true;
        for (auto const& t : *constraints.allowed_tenants) {
          if (not first) {
            pattern.push_back('|');
          }
          first = false;
          pattern += re2::RE2::QuoteMeta(t);
        }
        if (auto m = make_matcher(std::string{tsdb_tenant_label},
                                  MatchOp::regex_eq, std::move(pattern))) {
          matchers.push_back(std::move(m).unwrap());
        }
      }
    }
    for (auto const& ex : constraints.excluded_tenants) {
      if (auto m
          = make_matcher(std::string{tsdb_tenant_label}, MatchOp::neq, ex)) {
        matchers.push_back(std::move(m).unwrap());
      }
    }
    // Group index files by period and sort periods chronologically so dedup
    // entries and seen chunk keys from completed periods retire cleanly.
    struct PeriodGroup {
      std::string period;
      Option<int64_t> start_ms;
      std::vector<DiscoveredIndexFile> files;
    };
    auto by_period = std::map<std::string, std::vector<DiscoveredIndexFile>>{};
    for (auto const& f : discovery.index_files) {
      by_period[f.period].push_back(f);
    }
    auto period_groups = std::vector<PeriodGroup>{};
    period_groups.reserve(by_period.size());
    for (auto& [period_name, files] : by_period) {
      auto start = period_table_start_ms(period_name);
      period_groups.push_back(PeriodGroup{
        .period = period_name,
        .start_ms = start,
        .files = std::move(files),
      });
    }
    std::ranges::sort(period_groups, [](PeriodGroup const& a,
                                        PeriodGroup const& b) {
      auto key_of = [](PeriodGroup const& g) {
        return std::tuple{g.start_ms ? 0 : 1, g.start_ms.value_or(int64_t{0}),
                          g.period};
      };
      return key_of(a) < key_of(b);
    });
    // Suffix minimum `start_ms` across all subsequent periods.
    auto suffix_future_min_ms
      = std::vector<Option<int64_t>>(period_groups.size(), None{});
    for (auto i = period_groups.size(); i > 1; --i) {
      auto prev_idx = i - 2;
      auto next_idx = i - 1;
      auto next_start = period_groups[next_idx].start_ms;
      auto tail_min = suffix_future_min_ms[next_idx];
      if (not next_start
          or (tail_min
              and *tail_min == std::numeric_limits<int64_t>::lowest())) {
        suffix_future_min_ms[prev_idx] = std::numeric_limits<int64_t>::lowest();
      } else if (tail_min) {
        suffix_future_min_ms[prev_idx] = std::min(*next_start, *tail_min);
      } else {
        suffix_future_min_ms[prev_idx] = *next_start;
      }
    }
    auto seen_keys = ChunkKeyTracker{};
    auto min_ms = constraints.min_time_ms();
    auto max_ms = constraints.max_time_ms();
    for (auto p = size_t{0}; p < period_groups.size(); ++p) {
      if (token.isCancellationRequested()) {
        co_return;
      }
      auto const& group = period_groups[p];
      auto future_min_ms = suffix_future_min_ms[p];
      auto future_min_ns = Option<int64_t>{};
      if (future_min_ms) {
        if (*future_min_ms == std::numeric_limits<int64_t>::lowest()) {
          future_min_ns = std::numeric_limits<int64_t>::lowest();
        } else if (auto t = ms_to_time(*future_min_ms)) {
          future_min_ns = t->time_since_epoch().count();
        } else {
          future_min_ns = std::numeric_limits<int64_t>::lowest();
        }
      }
      auto period_tasks = std::vector<ChunkTask>{};
      auto period_task_bytes = size_t{0};
      for (auto const& idx_file : group.files) {
        if (token.isCancellationRequested()) {
          co_return;
        }
        auto queried = co_await spawn_blocking(
          [storage = cfg.storage, idx_file, matchers, min_ms, max_ms,
           verify = cfg.verify_checksums,
           token]() -> Result<std::tuple<uint64_t, std::vector<TsdbSeries>,
                                         std::vector<std::string>>,
                              std::string> {
            auto blocking_guard = ScopedBlockingWorker{};
            auto warnings = std::vector<std::string>{};
            TRY(auto opened,
                storage->open_tsdb_index(idx_file, verify, max_index_bytes,
                                         warnings, token));
            TRY(auto series, opened.index.query(matchers, min_ms, max_ms,
                                                idx_file.default_tenant, verify,
                                                256_Mi, token));
            return std::tuple{opened.external_bytes, std::move(series),
                              std::move(warnings)};
          });
        if (not queried) {
          if (token.isCancellationRequested()) {
            co_return;
          }
          co_await enqueue_msg(
            runtime,
            WarningMessage{fmt::format(
              "failed to read TSDB index `{}/{}`: {}", idx_file.period,
              std::filesystem::path{idx_file.path}.filename().string(),
              queried.unwrap_err())},
            token);
          continue;
        }
        auto& [sz, series_list, warnings] = queried.unwrap();
        pending_bytes += sz;
        for (auto& w : warnings) {
          co_await enqueue_msg(runtime, WarningMessage{std::move(w)}, token);
        }
        for (auto const& series : series_list) {
          if (not constraints.allows_tenant(series.tenant)) {
            continue;
          }
          for (auto const& ref : series.chunks) {
            auto key_obj = ChunkKey{
              .tenant = series.tenant,
              .fingerprint = series.fingerprint,
              .from_ms = ref.min_time_ms,
              .through_ms = ref.max_time_ms,
              .checksum = ref.checksum,
            };
            auto key_str = format_chunk_key(key_obj);
            if (not seen_keys.insert(key_str, key_obj.through_ms)) {
              continue;
            }
            auto task_path = cfg.storage->join(key_str);
            auto task_cost = sizeof(ChunkTask) + task_path.size()
                             + key_str.size() + key_obj.tenant.size();
            if (period_tasks.size() >= max_period_tasks
                or task_cost > max_period_task_bytes - period_task_bytes) {
              co_await enqueue_msg(
                runtime,
                ErrorMessage{
                  .message = fmt::format(
                    "Loki index period `{}` exceeded maximum scheduled chunk "
                    "task budget ({} tasks / {} bytes)",
                    group.period, max_period_tasks, max_period_task_bytes),
                  .hint = "narrow the time range (`start`/`end`) or label "
                          "selector (`query`)",
                },
                token);
              co_return;
            }
            period_task_bytes += task_cost;
            period_tasks.push_back(ChunkTask{
              .path = std::move(task_path),
              .key = std::move(key_str),
              .parsed_key = std::move(key_obj),
              .size = int64_t{ref.kb} * 1024,
            });
          }
        }
      }
      auto ok = co_await process_chunk_tasks(
        cfg, constraints, period_tasks, /*use_key_lookup=*/true,
        /*ordered_chunks=*/true, future_min_ns, delete_requests, dedup, builder,
        pending_bytes, pending_data_bytes, emitted_rows, runtime, token);
      if (not ok) {
        co_return;
      }
      if (future_min_ns
          and *future_min_ns > std::numeric_limits<int64_t>::lowest()) {
        dedup.evict_before(*future_min_ns);
      }
      // Reset the active-stream cursor across period boundaries without
      // clearing retained entries for streams that may reappear later in the
      // next period.
      dedup.end_period();
      if (future_min_ms
          and *future_min_ms > std::numeric_limits<int64_t>::lowest()) {
        seen_keys.retire_before(*future_min_ms);
      }
    }
  } else {
    auto direct = discovery.direct_chunks;
    auto all_have_keys = std::ranges::all_of(direct, [](ChunkTask const& t) {
      return t.parsed_key.has_value();
    });
    auto ok = co_await process_chunk_tasks(
      cfg, constraints, direct, /*use_key_lookup=*/false, all_have_keys, None{},
      delete_requests, dedup, builder, pending_bytes, pending_data_bytes,
      emitted_rows, runtime, token);
    if (not ok) {
      co_return;
    }
  }
  if (builder.length() > 0 and not token.isCancellationRequested()) {
    co_await enqueue_msg(runtime,
                         BatchMessage{
                           .events = finish_batch(builder, schema_logs),
                           .bytes = pending_bytes,
                           .data_bytes = pending_data_bytes,
                         },
                         token);
  } else if (pending_bytes > 0 and not token.isCancellationRequested()) {
    co_await enqueue_msg(runtime,
                         BytesMessage{.bytes = pending_bytes,
                                      .data_bytes = pending_data_bytes},
                         token);
  }
}

auto run_reader_task(ReaderConfig cfg, std::shared_ptr<RuntimeState> runtime)
  -> Task<void> {
  // Always deliver the terminal completion sentinel regardless of cancellation,
  // error, or a full queue so `await_task()` can never deadlock.
  auto notify_done = detail::scope_guard{[&]() noexcept {
    runtime->queue.force_enqueue(DoneMessage{});
  }};
  auto token = folly::cancellation_token_merge(
    co_await folly::coro::co_current_cancellation_token,
    runtime->cancel_source.getToken());
  auto constraints = build_effective_constraints(cfg);
  if (cfg.mode == ReadMode::logs and constraints.impossible) {
    co_return;
  }
  auto include_all = cfg.mode != ReadMode::logs;
  auto discover_deletes
    = cfg.mode != ReadMode::logs or cfg.deletes != DeletesMode::ignore;
  auto discovered = co_await spawn_blocking([storage = cfg.storage, constraints,
                                             include_all, discover_deletes,
                                             token]() {
    auto blocking_guard = ScopedBlockingWorker{};
    return storage->discover(constraints, include_all, discover_deletes, token);
  });
  if (not discovered) {
    if (not token.isCancellationRequested()) {
      co_await enqueue_msg(runtime,
                           ErrorMessage{
                             .message = discovered.unwrap_err(),
                           },
                           token);
    }
    co_return;
  }
  for (auto& warning : discovered.unwrap().warnings) {
    if (not co_await enqueue_msg(runtime, WarningMessage{std::move(warning)},
                                 token)) {
      co_return;
    }
  }
  switch (cfg.mode) {
    case ReadMode::logs:
      co_await run_logs_mode(cfg, discovered.unwrap(), constraints, runtime,
                             token);
      break;
    case ReadMode::delete_requests:
      co_await run_delete_requests_mode(cfg, discovered.unwrap(), runtime,
                                        token);
      break;
    case ReadMode::inventory:
      co_await run_inventory_mode(cfg, discovered.unwrap(), runtime, token);
      break;
  }
}

auto extract_plan_filters_and_limit(std::span<ir::QueryStage const> stages)
  -> std::pair<std::vector<ast::expression>, Option<uint64_t>> {
  auto filters = std::vector<ast::expression>{};
  auto limit = Option<uint64_t>{};
  for (auto const& stage : stages) {
    match(
      stage.kind,
      [&](ir::QueryStage::Filter const& f) {
        filters.push_back(f.predicate);
      },
      [&](ir::QueryStage::Limit const& l) {
        limit = limit ? std::min(*limit, l.count) : l.count;
      },
      [](auto const&) {
        TENZIR_UNREACHABLE();
      });
  }
  return {std::move(filters), limit};
}

class FromLokiStorageEvents final : public Operator<void, nova::Events> {
public:
  explicit FromLokiStorageEvents(FromLokiStorageArgs args)
    : args_{std::move(args)}, runtime_{std::make_shared<RuntimeState>()} {
    auto [filters, limit]
      = extract_plan_filters_and_limit(args_.optimization.stages());
    filter_ = std::move(filters);
    remaining_ = limit;
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    if (remaining_ == uint64_t{0}) {
      done_ = true;
      co_return;
    }
    events_counter_
      = ctx.make_counter(MetricsLabel{"operator", "from_loki_storage"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::events);
    bytes_counter_
      = ctx.make_counter(MetricsLabel{"operator", "from_loki_storage"},
                         MetricsDirection::read, MetricsVisibility::external_,
                         MetricsUnit::bytes);
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    for (auto const& predicate : filter_) {
      auto evaluator = co_await nova::Evaluator::make(predicate, ctx);
      if (not evaluator) {
        done_ = true;
        co_return;
      }
      filters_.push_back(std::move(*evaluator));
    }
    auto url = co_await args_.url.evaluate_string(ctx, "url");
    if (not url) {
      done_ = true;
      co_return;
    }
    auto sep = url->find("://");
    auto scheme_is_http = false;
    if (sep != std::string::npos) {
      auto raw_scheme = std::string_view{*url}.substr(0, sep);
      auto lower = std::string{};
      lower.reserve(raw_scheme.size());
      for (auto ch : raw_scheme) {
        lower.push_back(
          (ch >= 'A' and ch <= 'Z') ? static_cast<char>(ch - 'A' + 'a') : ch);
      }
      scheme_is_http = (lower == "http" or lower == "https");
    }
    if (scheme_is_http and not is_azure_https_url(*url)) {
      diagnostic::error("`from_loki_storage` reads Loki object storage, not a "
                        "Loki HTTP API")
        .hint("pass an object-storage URL (`s3://`, `gs://`, `az://`, "
              "`abfs://`, Azure Blob/ADLS `https://`, or `file://`)")
        .emit(ctx.dh());
      done_ = true;
      co_return;
    }
    auto auth = StorageAuth{.anonymous = args_.anonymous};
    if (args_.aws_iam) {
      auto resolved = co_await resolve_aws_iam_auth(args_.aws_iam, None{}, ctx);
      if (not resolved) {
        done_ = true;
        co_return;
      }
      auth.aws_iam = std::move(*resolved);
    }
    if (args_.account_key) {
      auto key
        = co_await args_.account_key->evaluate_string(ctx, "account_key");
      if (not key) {
        done_ = true;
        co_return;
      }
      auth.azure_account_key = std::move(*key);
    }
    if (args_.azure_auth) {
      auto opts = co_await AzureAuthOptions::from_argument(
        *args_.azure_auth, ctx, azure_auth_support, "azure_auth");
      if (not opts) {
        done_ = true;
        co_return;
      }
      auto resolved = resolve_azure_auth(
        std::move(*opts), std::string{azure_storage_scope}, ctx.dh());
      if (not resolved) {
        done_ = true;
        co_return;
      }
      auth.azure_auth = std::move(*resolved);
    }
    auto cache_dir = Option<std::filesystem::path>{};
    if (args_.index_cache) {
      cache_dir = std::filesystem::path{args_.index_cache->inner};
    }
    auto opened = co_await spawn_blocking(
      [url = std::move(*url), auth = std::move(auth),
       cache_dir = std::move(cache_dir)]()
        -> Result<std::pair<ArchiveStorage, std::vector<std::string>>,
                  std::string> {
        auto warnings = std::vector<std::string>{};
        TRY(auto storage,
            ArchiveStorage::open(url, auth, cache_dir, &warnings));
        return std::pair{std::move(storage), std::move(warnings)};
      });
    if (not opened) {
      // Omit source excerpt on runtime URL/storage errors so inline URL
      // credentials never appear in stderr diagnostics.
      diagnostic::error("{}", opened.unwrap_err()).emit(ctx.dh());
      done_ = true;
      co_return;
    }
    for (auto const& warning : opened.unwrap().second) {
      diagnostic::warning("{}", warning).emit(ctx.dh());
    }
    auto pushdown_enabled = args_.pushdown ? args_.pushdown->inner : true;
    if (remaining_) {
      runtime_->remaining_limit.store(*remaining_, std::memory_order_relaxed);
    }
    auto deletes = args_.deletes
                     ? parse_deletes_mode(args_.deletes->inner).value()
                     : DeletesMode::apply;
    auto log_fields
      = compute_log_fields(args_.optimization.projection, filter_);
    if (deletes != DeletesMode::annotate) {
      log_fields.deleted_by = false;
    }
    auto cfg = ReaderConfig{
      .storage
      = std::make_shared<ArchiveStorage>(std::move(opened.unwrap().first)),
      .mode
      = args_.mode ? parse_mode(args_.mode->inner).value() : ReadMode::logs,
      .deletes = deletes,
      .deduplicate = args_.deduplicate ? args_.deduplicate->inner : true,
      .verify_checksums = args_.verify_checksums,
      .pushdown_enabled = pushdown_enabled,
      .log_fields = log_fields,
      .limit = remaining_,
      .has_residual_filters = not filter_.empty(),
    };
    if (args_.query) {
      auto sel = parse_stream_selector(args_.query->inner, false);
      TENZIR_ASSERT(sel.is_ok());
      cfg.explicit_selector = std::move(sel).unwrap();
    }
    if (args_.tenant) {
      auto t
        = parse_tenant_arg(args_.tenant->inner, args_.tenant->source, ctx.dh());
      TENZIR_ASSERT(t);
      cfg.explicit_tenants = std::move(*t);
    }
    if (args_.start) {
      cfg.explicit_start_ns = args_.start->inner.time_since_epoch().count();
    }
    if (args_.end) {
      cfg.explicit_end_ns = args_.end->inner.time_since_epoch().count();
    }
    if (cfg.mode == ReadMode::logs and cfg.pushdown_enabled) {
      cfg.pushed_constraints = extract_pushdown(filter_);
    }
    ctx.spawn_task(
      [cfg = std::move(cfg), runtime = runtime_]() mutable -> Task<void> {
        co_await run_reader_task(std::move(cfg), std::move(runtime));
      });
  }

  auto await_task(diagnostic_handler&) const -> Task<Any> override {
    co_return co_await runtime_->queue.dequeue();
  }

  auto process_task(Any result, Push<nova::Events>& push, OpCtx& ctx)
    -> Task<void> override {
    auto msg = std::move(result).as<Message>();
    co_await co_match(
      std::move(msg),
      [&](BatchMessage batch) -> Task<void> {
        if (done_) {
          co_return;
        }
        if (batch.bytes > 0) {
          bytes_counter_.add(batch.bytes);
        }
        ingress_bytes_.add(batch.data_bytes);
        transport_bytes_in_.add(batch.data_bytes);
        auto events = pushdown::apply_read(std::move(batch.events), filters_,
                                           remaining_, ctx.dh());
        if (remaining_) {
          runtime_->remaining_limit.store(*remaining_,
                                          std::memory_order_relaxed);
        }
        if (args_.optimization.projection) {
          events = pushdown::project(std::move(events),
                                     *args_.optimization.projection);
        }
        if (auto rows = events.active_count(); rows > 0) {
          events_counter_.add(rows);
          co_await push(std::move(events));
          ingress_events_.add(rows);
        }
        if (remaining_ == uint64_t{0}) {
          done_ = true;
          runtime_->stop();
        }
      },
      [&](BytesMessage bytes) -> Task<void> {
        if (bytes.bytes > 0) {
          bytes_counter_.add(bytes.bytes);
        }
        ingress_bytes_.add(bytes.data_bytes);
        transport_bytes_in_.add(bytes.data_bytes);
        co_return;
      },
      [&](WarningMessage warning) -> Task<void> {
        if (not done_) {
          diagnostic::warning("{}", warning.message)
            .primary(args_.operator_location)
            .emit(ctx.dh());
        }
        co_return;
      },
      [&](ErrorMessage err) -> Task<void> {
        if (not done_ and not runtime_->is_stopping()) {
          auto diag
            = diagnostic::error("{}", err.message)
                .primary(err.source ? err.source : args_.operator_location);
          if (not err.hint.empty()) {
            diag = std::move(diag).hint("{}", err.hint);
          }
          std::move(diag).emit(ctx.dh());
        }
        done_ = true;
        runtime_->stop();
        co_return;
      },
      [&](DoneMessage) -> Task<void> {
        done_ = true;
        co_return;
      });
  }

  auto stop(OpCtx&) -> Task<void> override {
    runtime_->stop();
    co_return;
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

  auto snapshot(Serde&) -> void override {
    diagnostic::error("from_loki_storage does not support checkpoints yet")
      .primary(args_.operator_location)
      .throw_();
  }

private:
  FromLokiStorageArgs args_;
  std::vector<ast::expression> filter_;
  Option<uint64_t> remaining_;
  std::vector<nova::Evaluator> filters_;
  std::shared_ptr<RuntimeState> runtime_;
  MetricsCounter events_counter_;
  MetricsCounter bytes_counter_;
  Meter ingress_bytes_;
  Meter transport_bytes_in_;
  Meter ingress_events_;
  bool done_ = false;
};

class FromLokiStoragePlugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "from_loki_storage";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromLokiStorageArgs, FromLokiStorageEvents>{};
    auto url_arg = d.positional("url", &FromLokiStorageArgs::url);
    auto query_arg = d.named("query", &FromLokiStorageArgs::query);
    auto tenant_arg
      = d.named("tenant", &FromLokiStorageArgs::tenant, "string|list<string>");
    auto start_arg = d.named("start", &FromLokiStorageArgs::start);
    auto end_arg = d.named("end", &FromLokiStorageArgs::end);
    d.named("pushdown", &FromLokiStorageArgs::pushdown);
    auto mode_arg = d.named("mode", &FromLokiStorageArgs::mode);
    auto deletes_arg = d.named("deletes", &FromLokiStorageArgs::deletes);
    auto dedup_arg = d.named("deduplicate", &FromLokiStorageArgs::deduplicate);
    d.named_optional("verify_checksums",
                     &FromLokiStorageArgs::verify_checksums);
    auto index_cache_arg
      = d.named("index_cache", &FromLokiStorageArgs::index_cache);
    auto aws_iam_arg = d.named("aws_iam", &FromLokiStorageArgs::aws_iam);
    auto anon_arg
      = d.named_optional("anonymous", &FromLokiStorageArgs::anonymous);
    auto acct_key_arg
      = d.named("account_key", &FromLokiStorageArgs::account_key);
    auto az_auth_arg = d.named("azure_auth", &FromLokiStorageArgs::azure_auth);
    d.operator_location(&FromLokiStorageArgs::operator_location);
    d.optimization(&FromLokiStorageArgs::optimization);
    // Absorb leading `where` filters and optional trailing `head` limits only
    // when `pushdown` is enabled and `mode` is `"logs"`.
    d.query_plan([](FromLokiStorageArgs const& args,
                    ir::QueryChain const& chain) -> ir::Absorption {
      if (args.pushdown and not args.pushdown->inner) {
        return ir::Absorption{.prefix = 0, .declined = "`pushdown=false`"};
      }
      if (args.mode and args.mode->inner != "logs") {
        return ir::Absorption{
          .prefix = 0,
          .declined = "pushdown only applies when `mode` is `logs`",
        };
      }
      auto prefix = size_t{0};
      auto saw_limit = false;
      for (auto const& stage : chain.stages) {
        if (is<ir::QueryStage::Filter>(stage.kind) and not saw_limit) {
          ++prefix;
          continue;
        }
        if (is<ir::QueryStage::Limit>(stage.kind)) {
          saw_limit = true;
          ++prefix;
          continue;
        }
        break;
      }
      return ir::Absorption{.prefix = prefix};
    });
    d.validate([=](DescribeCtx& ctx) -> Empty {
      if (auto u = ctx.get(url_arg)) {
        if (auto const* c = try_as<ast::constant>(u->expression())) {
          if (auto const* s = try_as<std::string>(c->value)) {
            auto sep = s->find("://");
            auto scheme_is_http = false;
            if (sep != std::string::npos) {
              auto raw_scheme = std::string_view{*s}.substr(0, sep);
              auto lower = std::string{};
              lower.reserve(raw_scheme.size());
              for (auto ch : raw_scheme) {
                lower.push_back((ch >= 'A' and ch <= 'Z')
                                  ? static_cast<char>(ch - 'A' + 'a')
                                  : ch);
              }
              scheme_is_http = (lower == "http" or lower == "https");
            }
            if (scheme_is_http and not is_azure_https_url(*s)) {
              diagnostic::error(
                "`from_loki_storage` reads Loki object storage, not a Loki "
                "HTTP API")
                .primary(ctx.operator_location())
                .hint("pass an object-storage URL (`s3://`, `gs://`, `az://`, "
                      "`abfs://`, Azure Blob/ADLS `https://`, or `file://`)")
                .emit(ctx);
              return {};
            }
          }
        }
      }
      auto resolved_mode = ReadMode::logs;
      if (auto mode = ctx.get(mode_arg)) {
        auto parsed = parse_mode(mode->inner);
        if (not parsed) {
          diagnostic::error("invalid `mode` value `{}`", mode->inner)
            .primary(mode->source)
            .hint("must be one of `logs`, `delete_requests`, or `inventory`")
            .emit(ctx);
          return {};
        }
        resolved_mode = *parsed;
      }
      if (auto del = ctx.get(deletes_arg)) {
        if (not parse_deletes_mode(del->inner)) {
          diagnostic::error("invalid `deletes` value `{}`", del->inner)
            .primary(del->source)
            .hint("must be one of `apply`, `annotate`, or `ignore`")
            .emit(ctx);
          return {};
        }
        if (resolved_mode != ReadMode::logs) {
          diagnostic::error("`deletes` is only valid when `mode` is `logs`")
            .primary(del->source)
            .emit(ctx);
          return {};
        }
      }
      if (auto dedup = ctx.get(dedup_arg);
          dedup and resolved_mode != ReadMode::logs) {
        diagnostic::error("`deduplicate` is only valid when `mode` is `logs`")
          .primary(dedup->source)
          .emit(ctx);
        return {};
      }
      if (auto q = ctx.get(query_arg)) {
        if (resolved_mode != ReadMode::logs) {
          diagnostic::error("`query` is only valid when `mode` is `logs`")
            .primary(q->source)
            .emit(ctx);
          return {};
        }
        auto parsed = parse_stream_selector(q->inner, false);
        if (not parsed) {
          diagnostic::error("invalid LogQL `query`: {}", parsed.unwrap_err())
            .primary(q->source)
            .hint("pass a LogQL stream selector such as `{app=\"nginx\"}`, "
                  "and use TQL `where` for line filtering")
            .emit(ctx);
          return {};
        }
      }
      if (auto t = ctx.get(tenant_arg)) {
        if (not parse_tenant_arg(t->inner, t->source, ctx)) {
          return {};
        }
      }
      auto parsed_start = ctx.get(start_arg);
      auto parsed_end = ctx.get(end_arg);
      if (parsed_start and parsed_end
          and parsed_start->inner > parsed_end->inner) {
        diagnostic::error("`start` must not be after `end`")
          .primary(parsed_start->source)
          .primary(parsed_end->source)
          .emit(ctx);
        return {};
      }
      if (auto c = ctx.get(index_cache_arg); c and c->inner.empty()) {
        diagnostic::error("`index_cache` directory path must not be empty")
          .primary(c->source)
          .emit(ctx);
        return {};
      }
      // Omit source excerpts on validation errors involving secret-bearing
      // auth arguments so inline credentials never appear in stderr.
      if (ctx.get_location(aws_iam_arg) and ctx.get(anon_arg).value_or(false)) {
        diagnostic::error("cannot use both `aws_iam` and `anonymous=true`")
          .emit(ctx);
        return {};
      }
      if (ctx.get_location(acct_key_arg) and ctx.get_location(az_auth_arg)) {
        diagnostic::error("cannot use both `account_key` and `azure_auth`")
          .emit(ctx);
        return {};
      }
      return {};
    });
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::loki

TENZIR_REGISTER_PLUGIN(tenzir::plugins::loki::FromLokiStoragePlugin)
