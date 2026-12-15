//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/plugins/loki/storage.hpp"

#include <tenzir/checked_math.hpp>
#include <tenzir/detail/narrow.hpp>
#include <tenzir/hash/hash.hpp>
#include <tenzir/hash/sha.hpp>
#include <tenzir/proxy_settings.hpp>
#include <tenzir/storage/async_object_store.hpp>
#include <tenzir/storage/detail/retry.hpp>
#include <tenzir/storage/error.hpp>
#include <tenzir/storage/retry.hpp>
#include <tenzir/storage/types.hpp>
#include <tenzir/storage_auth.hpp>
#include <tenzir/storage_uri.hpp>

#include <boost/url/parse.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/coro/BlockingWait.h>
#include <folly/executors/GlobalExecutor.h>

#ifdef TENZIR_LOKI_S3
#  include <tenzir/storage/s3.hpp>
#endif

#ifdef TENZIR_LOKI_GCS
#  include <tenzir/storage/gcs.hpp>
#endif

#ifdef TENZIR_LOKI_AZURE
#  include <tenzir/storage/azure.hpp>
#endif

#include <sys/stat.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <random>
#include <unistd.h>
#include <unordered_set>
#include <utility>

namespace tenzir::plugins::loki {

namespace {

thread_local bool in_blocking_worker = false;

constexpr auto default_period_ms = int64_t{86'400'000};
constexpr auto read_chunk_bytes = size_t{256_Ki};
constexpr auto poll_interval_ms = int{20};
constexpr auto default_s3_connect_timeout = std::chrono::seconds{10};
constexpr auto default_s3_request_timeout = std::chrono::seconds{30};
constexpr auto default_gcs_stall_timeout = std::chrono::seconds{30};

class UniqueFd {
public:
  UniqueFd() noexcept = default;
  explicit UniqueFd(int fd) noexcept : fd_{fd} {
  }
  ~UniqueFd() {
    reset();
  }
  UniqueFd(UniqueFd const&) = delete;
  auto operator=(UniqueFd const&) -> UniqueFd& = delete;
  UniqueFd(UniqueFd&& other) noexcept : fd_{std::exchange(other.fd_, -1)} {
  }
  auto operator=(UniqueFd&& other) noexcept -> UniqueFd& {
    if (this != &other) {
      reset();
      fd_ = std::exchange(other.fd_, -1);
    }
    return *this;
  }

  auto get() const noexcept -> int {
    return fd_;
  }
  explicit operator bool() const noexcept {
    return fd_ >= 0;
  }
  auto release() noexcept -> int {
    return std::exchange(fd_, -1);
  }
  auto reset(int new_fd = -1) noexcept -> void {
    if (fd_ >= 0) {
      ::close(fd_);
    }
    fd_ = new_fd;
  }

private:
  int fd_ = -1;
};

struct PosixErr {
  int errnum = 0;
  std::string message;
  bool limit_exceeded = false;
};

auto remaining_budget(size_t limit, size_t used) -> size_t {
  return used < limit ? limit - used : size_t{0};
}

auto is_known_delete_requests_filename(std::string_view name) -> bool {
  return name == "delete_requests.sqlite.gz" or name == "delete_requests.sqlite"
         or name == "delete_requests.gz" or name == "delete_requests";
}

void finalize_delete_requests_candidates(
  std::vector<std::pair<std::string, std::string>>& candidates,
  ArchiveDiscovery& discovery) {
  if (discovery.delete_requests_error or candidates.empty()) {
    return;
  }
  if (candidates.size() == 1) {
    discovery.delete_requests_path = std::move(candidates[0].second);
    return;
  }
  std::ranges::sort(candidates, {},
                    &std::pair<std::string, std::string>::first);
  auto names = std::vector<std::string_view>{};
  names.reserve(candidates.size());
  for (auto const& [name, _] : candidates) {
    names.push_back(name);
  }
  discovery.delete_requests_error = fmt::format(
    "ambiguous delete-request stores under `index/delete_requests/`: found "
    "multiple databases ({})",
    fmt::join(names, ", "));
}

auto strip_trailing_slashes(std::string path) -> std::string {
  while (path.size() > 1 and path.back() == '/') {
    path.pop_back();
  }
  return path;
}

auto base_name(std::string_view path) -> std::string_view {
  while (path.size() > 1 and path.back() == '/') {
    path.remove_suffix(1);
  }
  auto pos = path.rfind('/');
  if (pos == std::string_view::npos) {
    return path;
  }
  return path.substr(pos + 1);
}

auto relative_to(std::string_view root, std::string_view full)
  -> Option<std::string_view> {
  if (full == root) {
    return std::string_view{};
  }
  if (root == "/") {
    if (full.starts_with('/')) {
      return full.substr(1);
    }
    return None{};
  }
  if (full.starts_with(root) and full.size() > root.size()
      and full[root.size()] == '/') {
    auto rel = full.substr(root.size() + 1);
    while (not rel.empty() and rel.front() == '/') {
      rel.remove_prefix(1);
    }
    return rel;
  }
  return None{};
}

auto is_tsdb_filename(std::string_view name) -> bool {
  return name.ends_with(".tsdb") or name.ends_with(".tsdb.gz");
}

auto is_legacy_boltdb_filename(std::string_view name) -> bool {
  return name.ends_with(".db") or name.ends_with(".db.gz");
}

auto to_mtime_ns(Option<time> last_modified) -> int64_t {
  if (not last_modified) {
    return 0;
  }
  auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
              last_modified->time_since_epoch())
              .count();
  return ns > 0 ? ns : 0;
}

auto stat_mtime_ns(struct stat const& st) noexcept -> int64_t {
#if defined(__APPLE__)
  auto secs
    = checked_mul(int64_t{st.st_mtimespec.tv_sec}, int64_t{1'000'000'000});
  auto total
    = secs ? checked_add(*secs, int64_t{st.st_mtimespec.tv_nsec}) : None{};
  return total.value_or(0);
#else
  auto secs = checked_mul(int64_t{st.st_mtim.tv_sec}, int64_t{1'000'000'000});
  auto total = secs ? checked_add(*secs, int64_t{st.st_mtim.tv_nsec}) : None{};
  return total.value_or(0);
#endif
}

auto stat_version_tag(struct stat const& st) -> std::string {
  return fmt::format("dev:{}:ino:{}", static_cast<uint64_t>(st.st_dev),
                     static_cast<uint64_t>(st.st_ino));
}

/// Returns a safe diagnostic summary of `url` with userinfo, query string, and
/// fragment stripped.
auto sanitize_url(std::string_view url) -> std::string {
  auto scheme_pos = url.find("://");
  if (scheme_pos == std::string_view::npos) {
    return std::string{url};
  }
  auto scheme = url.substr(0, scheme_pos);
  auto rest = url.substr(scheme_pos + 3);
  if (auto q = rest.find_first_of("?#"); q != std::string_view::npos) {
    rest = rest.substr(0, q);
  }
  auto slash = rest.find('/');
  auto authority
    = slash == std::string_view::npos ? rest : rest.substr(0, slash);
  auto path
    = slash == std::string_view::npos ? std::string_view{} : rest.substr(slash);
  if (auto at = authority.rfind('@'); at != std::string_view::npos) {
    authority = authority.substr(at + 1);
  }
  return fmt::format("{}://{}{}", scheme, authority, path);
}

/// Maps a `tenzir::storage::Error` to a static, non-echoing diagnostic
/// category so query strings, credentials, or invalid URI option values can
/// never leak into stderr.
auto categorize_storage_error(storage::Error const& err) -> std::string_view {
  switch (err.kind) {
    case storage::ErrorKind::cancelled:
      return "cancelled";
    case storage::ErrorKind::not_found:
    case storage::ErrorKind::bucket_not_found:
      return "object or path not found";
    case storage::ErrorKind::forbidden:
      return "access denied";
    case storage::ErrorKind::unauthenticated:
      return "authentication failed";
    case storage::ErrorKind::timeout:
      return "request timed out";
    case storage::ErrorKind::transport:
    case storage::ErrorKind::unavailable:
    case storage::ErrorKind::rate_limited:
      return "connection failed";
    case storage::ErrorKind::limit_exceeded:
      return "memory limit exceeded";
    case storage::ErrorKind::invalid_argument:
    case storage::ErrorKind::unsupported:
      return "invalid storage configuration or request";
    case storage::ErrorKind::not_modified:
    case storage::ErrorKind::already_exists:
    case storage::ErrorKind::precondition_failed:
    case storage::ErrorKind::corrupt:
    case storage::ErrorKind::backend:
      return "storage backend error";
  }
  return "storage backend error";
}

auto string_to_bytes(std::string const& input) -> std::vector<std::byte> {
  auto out = std::vector<std::byte>(input.size());
  if (not input.empty()) {
    std::memcpy(out.data(), input.data(), input.size());
  }
  return out;
}

/// Component-wise containment check: true iff `child` equals `parent` or lies
/// strictly beneath `parent`.
auto is_path_within(std::filesystem::path const& child,
                    std::filesystem::path const& parent) -> bool {
  auto c_it = child.begin();
  auto p_it = parent.begin();
  for (; p_it != parent.end(); ++p_it, ++c_it) {
    if (c_it == child.end() or *c_it != *p_it) {
      return false;
    }
  }
  return true;
}

auto paths_overlap(std::filesystem::path const& a,
                   std::filesystem::path const& b) -> bool {
  return is_path_within(a, b) or is_path_within(b, a);
}

auto is_symlink_at(int dir_fd, char const* name) noexcept -> bool {
  struct stat st{};
  return ::fstatat(dir_fd, name, &st, AT_SYMLINK_NOFOLLOW) == 0
         and S_ISLNK(st.st_mode);
}

struct DevIno {
  dev_t dev = 0;
  ino_t ino = 0;

  auto operator==(DevIno const&) const -> bool = default;
};

auto fd_ancestor_chain(int start_fd)
  -> Result<std::vector<DevIno>, std::string> {
  auto chain = std::vector<DevIno>{};
  auto cur = UniqueFd{::fcntl(start_fd, F_DUPFD_CLOEXEC, 0)};
  if (not cur) {
    return Err{fmt::format("failed to inspect directory identity: {}",
                           std::strerror(errno))};
  }
  for (auto depth = 0; depth < 256; ++depth) {
    struct stat st{};
    if (::fstat(cur.get(), &st) != 0) {
      return Err{fmt::format("failed to stat directory ancestor: {}",
                             std::strerror(errno))};
    }
    auto id = DevIno{st.st_dev, st.st_ino};
    if (not chain.empty() and chain.back() == id) {
      break;
    }
    chain.push_back(id);
    auto parent = UniqueFd{
      ::openat(cur.get(), "..", O_RDONLY | O_DIRECTORY | O_CLOEXEC),
    };
    if (not parent) {
      break;
    }
    cur = std::move(parent);
  }
  return chain;
}

auto dir_fds_overlap(int archive_root_fd, Option<DevIno> single_file_id,
                     int cache_fd) -> Result<bool, std::string> {
  TRY(auto cache_chain, fd_ancestor_chain(cache_fd));
  if (cache_chain.empty()) {
    return Err{std::string{"failed to resolve `cache` directory identity"}};
  }
  auto cache_id = cache_chain.front();
  if (single_file_id) {
    if (cache_id == *single_file_id) {
      return true;
    }
    TRY(auto parent_chain, fd_ancestor_chain(archive_root_fd));
    return std::ranges::find(parent_chain, cache_id) != parent_chain.end();
  }
  TRY(auto root_chain, fd_ancestor_chain(archive_root_fd));
  if (root_chain.empty()) {
    return Err{std::string{"failed to resolve archive directory identity"}};
  }
  auto root_id = root_chain.front();
  if (std::ranges::find(cache_chain, root_id) != cache_chain.end()) {
    return true;
  }
  if (std::ranges::find(root_chain, cache_id) != root_chain.end()) {
    return true;
  }
  return false;
}

struct StoreListing {
  std::vector<storage::ObjectInfo> objects;
  std::vector<std::string> common_prefixes;
  size_t bytes = 0;
};

struct StoreListErr {
  std::string message;
  bool limit_exceeded = false;
  bool not_found = false;
};

auto head_cancellable(Arc<storage::ObjectStore const> const& store,
                      std::string key, folly::CancellationToken const& token)
  -> Result<storage::ObjectInfo, storage::Error> {
  if (not token.canBeCancelled() or in_blocking_worker) {
    return storage::detail::retry_sync(
      storage::RetryPolicy::standard(),
      storage::CallOptions{.cancel_token = token}, /*allow_retry=*/true,
      [&](storage::CallOptions const& opts) {
        return store->head(key, opts);
      });
  }
  auto async = storage::AsyncObjectStore{store};
  return folly::coro::blockingWait(folly::coro::co_withExecutor(
    folly::getGlobalCPUExecutor(),
    async.head(std::move(key), storage::CallOptions{.cancel_token = token})));
}

auto get_cancellable(Arc<storage::ObjectStore const> const& store,
                     std::string key, storage::GetOptions get_opts,
                     folly::CancellationToken const& token)
  -> Result<storage::ObjectData, storage::Error> {
  if (not token.canBeCancelled() or in_blocking_worker) {
    return storage::detail::retry_sync(
      storage::RetryPolicy::standard(),
      storage::CallOptions{.cancel_token = token}, /*allow_retry=*/true,
      [&](storage::CallOptions const& opts) {
        return store->get(key, get_opts, opts);
      });
  }
  auto async = storage::AsyncObjectStore{store};
  return folly::coro::blockingWait(folly::coro::co_withExecutor(
    folly::getGlobalCPUExecutor(),
    async.get(std::move(key), std::move(get_opts),
              storage::CallOptions{.cancel_token = token})));
}

auto list_cancellable(Arc<storage::ObjectStore const> const& store,
                      storage::ListOptions list_opts,
                      folly::CancellationToken const& token)
  -> Result<storage::ListPage, storage::Error> {
  if (not token.canBeCancelled() or in_blocking_worker) {
    return storage::detail::retry_sync(
      storage::RetryPolicy::standard(),
      storage::CallOptions{.cancel_token = token}, /*allow_retry=*/true,
      [&](storage::CallOptions const& opts) {
        return store->list(list_opts, opts);
      });
  }
  auto async = storage::AsyncObjectStore{store};
  return folly::coro::blockingWait(folly::coro::co_withExecutor(
    folly::getGlobalCPUExecutor(),
    async.list(std::move(list_opts),
               storage::CallOptions{.cancel_token = token})));
}

/// Checks whether at least one non-placeholder object or common prefix exists
/// beneath `prefix`, paging across pages that only contained filtered folder
/// markers / HNS stubs and guarding against repeated continuation tokens.
auto prefix_has_any_entry(Arc<storage::ObjectStore const> const& store,
                          std::string prefix,
                          folly::CancellationToken const& token)
  -> Result<bool, storage::Error> {
  auto page_token = Option<std::string>{None{}};
  auto seen_tokens = std::unordered_set<std::string>{};
  while (true) {
    auto page = list_cancellable(store,
                                 storage::ListOptions{
                                   .prefix = prefix,
                                   .delimiter = std::string{"/"},
                                   .max_keys = uint32_t{16},
                                   .page_token = page_token,
                                 },
                                 token);
    if (page.is_err()) {
      return Err{std::move(page).unwrap_err()};
    }
    auto unwrapped = std::move(page).unwrap();
    if (not unwrapped.objects.empty()
        or not unwrapped.common_prefixes.empty()) {
      return true;
    }
    if (not unwrapped.next_page_token or unwrapped.next_page_token->empty()) {
      return false;
    }
    if (not seen_tokens.insert(*unwrapped.next_page_token).second) {
      return Err{storage::Error{
        .kind = storage::ErrorKind::backend,
        .provider = store->provider(),
        .op = storage::Op::list,
        .location = store->describe(prefix),
        .detail = "object listing returned repeated pagination token",
      }};
    }
    page_token = std::move(unwrapped.next_page_token);
  }
}

auto list_store_prefix(Arc<storage::ObjectStore const> const& store,
                       std::string prefix, Option<std::string> delimiter,
                       folly::CancellationToken const& token,
                       size_t max_entries = default_max_dir_entries,
                       size_t max_bytes = default_max_listing_bytes)
  -> Result<StoreListing, StoreListErr> {
  if (token.isCancellationRequested()) {
    return Err{StoreListErr{.message = std::string{"cancelled"}}};
  }
  auto listing = StoreListing{};
  auto page_token = Option<std::string>{None{}};
  auto seen_tokens = std::unordered_set<std::string>{};
  while (true) {
    if (token.isCancellationRequested()) {
      return Err{StoreListErr{.message = std::string{"cancelled"}}};
    }
    auto page_res = list_cancellable(store,
                                     storage::ListOptions{
                                       .prefix = prefix,
                                       .delimiter = delimiter,
                                       .page_token = page_token,
                                     },
                                     token);
    if (page_res.is_err()) {
      auto const& err = page_res.unwrap_err();
      if (err.kind == storage::ErrorKind::cancelled
          or token.isCancellationRequested()) {
        return Err{StoreListErr{.message = std::string{"cancelled"}}};
      }
      return Err{StoreListErr{
        .message = std::string{categorize_storage_error(err)},
        .not_found = err.kind == storage::ErrorKind::not_found
                     or err.kind == storage::ErrorKind::bucket_not_found,
      }};
    }
    auto page = std::move(page_res).unwrap();
    auto const total_now
      = listing.objects.size() + listing.common_prefixes.size();
    auto const page_count = page.objects.size() + page.common_prefixes.size();
    if (page_count > max_entries - total_now) {
      return Err{StoreListErr{
        .message = fmt::format(
          "object listing exceeded maximum limit of {} entries", max_entries),
        .limit_exceeded = true,
      }};
    }
    for (auto const& obj : page.objects) {
      auto cost = checked_sum(std::array<size_t, 3>{
        sizeof(storage::ObjectInfo),
        obj.key.size(),
        obj.tag ? obj.tag->value().size() : size_t{0},
      });
      if (not cost or *cost > max_bytes - listing.bytes) {
        return Err{StoreListErr{
          .message = fmt::format("object listing exceeded maximum memory "
                                 "budget of {} bytes",
                                 max_bytes),
          .limit_exceeded = true,
        }};
      }
      listing.bytes += *cost;
    }
    for (auto const& cp : page.common_prefixes) {
      auto cost = checked_add(sizeof(std::string), cp.size());
      if (not cost or *cost > max_bytes - listing.bytes) {
        return Err{StoreListErr{
          .message = fmt::format("object listing exceeded maximum memory "
                                 "budget of {} bytes",
                                 max_bytes),
          .limit_exceeded = true,
        }};
      }
      listing.bytes += *cost;
    }
    listing.objects.insert(listing.objects.end(),
                           std::make_move_iterator(page.objects.begin()),
                           std::make_move_iterator(page.objects.end()));
    listing.common_prefixes.insert(
      listing.common_prefixes.end(),
      std::make_move_iterator(page.common_prefixes.begin()),
      std::make_move_iterator(page.common_prefixes.end()));
    if (not page.next_page_token or page.next_page_token->empty()) {
      break;
    }
    if (not seen_tokens.insert(*page.next_page_token).second) {
      return Err{StoreListErr{
        .message = std::string{"object listing returned repeated pagination "
                               "token"},
      }};
    }
    page_token = std::move(page.next_page_token);
  }
  return listing;
}

auto split_safe_rel_components(std::string_view rel)
  -> Result<std::vector<std::string>, PosixErr> {
  auto parts = std::vector<std::string>{};
  auto pos = size_t{0};
  while (pos < rel.size()) {
    auto slash = rel.find('/', pos);
    auto seg = slash == std::string_view::npos ? rel.substr(pos)
                                               : rel.substr(pos, slash - pos);
    if (not is_safe_path_component(seg)) {
      return Err{PosixErr{
        .errnum = EINVAL,
        .message = fmt::format("unsafe path component in `{}`", rel),
      }};
    }
    parts.emplace_back(seg);
    if (slash == std::string_view::npos) {
      break;
    }
    pos = slash + 1;
    if (pos == rel.size()) {
      break;
    }
  }
  return parts;
}

auto open_rel_dir_nofollow(int root_fd, std::string_view rel)
  -> Result<UniqueFd, PosixErr> {
  if (root_fd < 0) {
    return Err{PosixErr{.errnum = EBADF, .message = "invalid directory fd"}};
  }
  TRY(auto parts, split_safe_rel_components(rel));
  // Open `.` relative to `root_fd` so every walk gets an independent open file
  // description with its own directory cursor (never advancing `root_fd`).
  auto cur = UniqueFd{
    ::openat(root_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC),
  };
  if (not cur) {
    auto err = errno;
    return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
  }
  for (auto const& comp : parts) {
    auto next = UniqueFd{
      ::openat(cur.get(), comp.c_str(),
               O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC),
    };
    if (not next) {
      auto err = errno;
      // On Linux, `openat(..., O_DIRECTORY | O_NOFOLLOW)` can return `ENOTDIR`
      // for a symlink to a directory; inspect via `fstatat` and normalize.
      if (err == ELOOP
          or (err == ENOTDIR and is_symlink_at(cur.get(), comp.c_str()))) {
        return Err{PosixErr{
          .errnum = ELOOP,
          .message = fmt::format("refusing to follow symlink at `{}`", rel),
        }};
      }
      return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
    }
    cur = std::move(next);
  }
  return cur;
}

auto open_rel_file_nofollow(int root_fd, std::string_view rel, bool nonblock)
  -> Result<UniqueFd, PosixErr> {
  if (root_fd < 0) {
    return Err{PosixErr{.errnum = EBADF, .message = "invalid directory fd"}};
  }
  TRY(auto parts, split_safe_rel_components(rel));
  if (parts.empty()) {
    return Err{PosixErr{.errnum = EINVAL, .message = "empty relative path"}};
  }
  auto cur = UniqueFd{::fcntl(root_fd, F_DUPFD_CLOEXEC, 0)};
  if (not cur) {
    auto err = errno;
    return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
  }
  for (auto i = size_t{0}; i + 1 < parts.size(); ++i) {
    auto next = UniqueFd{
      ::openat(cur.get(), parts[i].c_str(),
               O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC),
    };
    if (not next) {
      auto err = errno;
      if (err == ELOOP
          or (err == ENOTDIR and is_symlink_at(cur.get(), parts[i].c_str()))) {
        return Err{PosixErr{
          .errnum = ELOOP,
          .message = fmt::format("refusing to follow symlink in `{}`", rel),
        }};
      }
      return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
    }
    cur = std::move(next);
  }
  auto flags = O_RDONLY | O_NOFOLLOW | O_CLOEXEC | (nonblock ? O_NONBLOCK : 0);
  auto fd = UniqueFd{::openat(cur.get(), parts.back().c_str(), flags)};
  if (not fd) {
    auto err = errno;
    if (err == ELOOP) {
      return Err{PosixErr{
        .errnum = err,
        .message = fmt::format("refusing to follow symlink at `{}`", rel),
      }};
    }
    return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
  }
  return fd;
}

struct DirEntryInfo {
  std::string name;
  bool is_dir = false;
  bool is_reg = false;
  bool is_symlink = false;
  int stat_errno = 0;
  int64_t size = 0;
  int64_t mtime_ns = 0;
  std::string version_tag;
};

struct DirListing {
  std::vector<DirEntryInfo> entries;
  size_t bytes = 0;
};

auto list_dir_fd(int dir_fd, folly::CancellationToken const& token,
                 size_t max_entries = default_max_dir_entries,
                 size_t max_bytes = default_max_listing_bytes)
  -> Result<DirListing, PosixErr> {
  if (token.isCancellationRequested()) {
    return Err{PosixErr{.errnum = ECANCELED, .message = "cancelled"}};
  }
  auto dup_fd = ::openat(dir_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dup_fd < 0) {
    auto err = errno;
    return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
  }
  auto* dir = ::fdopendir(dup_fd);
  if (dir == nullptr) {
    auto err = errno;
    ::close(dup_fd);
    return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
  }
  ::rewinddir(dir);
  struct DirCloser {
    DIR* d = nullptr;
    ~DirCloser() {
      if (d != nullptr) {
        ::closedir(d);
      }
    }
  } closer{dir};
  auto listing = DirListing{};
  while (true) {
    if (token.isCancellationRequested()) {
      return Err{PosixErr{.errnum = ECANCELED, .message = "cancelled"}};
    }
    errno = 0;
    auto* ent = ::readdir(dir);
    if (ent == nullptr) {
      if (errno != 0) {
        auto err = errno;
        return Err{PosixErr{.errnum = err, .message = std::strerror(err)}};
      }
      break;
    }
    auto name = std::string_view{ent->d_name};
    if (name == "." or name == "..") {
      continue;
    }
    if (listing.entries.size() >= max_entries) {
      return Err{PosixErr{
        .errnum = EOVERFLOW,
        .message
        = fmt::format("directory listing exceeded maximum limit of {} entries",
                      max_entries),
        .limit_exceeded = true,
      }};
    }
    auto base_cost = checked_add(sizeof(DirEntryInfo), name.size());
    if (not base_cost or *base_cost > max_bytes - listing.bytes) {
      return Err{PosixErr{
        .errnum = EOVERFLOW,
        .message = fmt::format("directory listing exceeded maximum memory "
                               "budget of {} bytes",
                               max_bytes),
        .limit_exceeded = true,
      }};
    }
    auto info = DirEntryInfo{.name = std::string{name}};
    struct stat st{};
    if (::fstatat(dir_fd, info.name.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0) {
      info.stat_errno = errno;
    } else {
      info.is_symlink = S_ISLNK(st.st_mode);
      info.is_dir = S_ISDIR(st.st_mode);
      info.is_reg = S_ISREG(st.st_mode);
      if (info.is_reg) {
        info.size = int64_t{st.st_size};
        info.mtime_ns = stat_mtime_ns(st);
        info.version_tag = stat_version_tag(st);
      }
    }
    auto entry_cost = checked_add(*base_cost, info.version_tag.size());
    if (not entry_cost or *entry_cost > max_bytes - listing.bytes) {
      return Err{PosixErr{
        .errnum = EOVERFLOW,
        .message = fmt::format("directory listing exceeded maximum memory "
                               "budget of {} bytes",
                               max_bytes),
        .limit_exceeded = true,
      }};
    }
    listing.bytes += *entry_cost;
    listing.entries.push_back(std::move(info));
  }
  std::ranges::sort(listing.entries, {}, &DirEntryInfo::name);
  return listing;
}

auto read_fd_cancellable(int fd, std::string_view label, size_t max_bytes,
                         bool allow_fifo, folly::CancellationToken const& token)
  -> Result<std::vector<std::byte>, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  struct stat st{};
  if (::fstat(fd, &st) != 0) {
    return Err{
      fmt::format("failed to stat `{}`: {}", label, std::strerror(errno))};
  }
  auto is_reg = S_ISREG(st.st_mode);
  auto is_fifo = S_ISFIFO(st.st_mode);
  if (not is_reg and not(allow_fifo and is_fifo)) {
    return Err{fmt::format("refusing to read `{}`: not a regular file", label)};
  }
  if (is_reg and st.st_size >= 0
      and static_cast<uint64_t>(st.st_size) > max_bytes) {
    return Err{fmt::format("object `{}` exceeds maximum size of {} bytes",
                           label, max_bytes)};
  }
  auto out = std::vector<std::byte>{};
  if (is_reg and st.st_size > 0) {
    out.reserve(std::min(detail::narrow<size_t>(st.st_size), max_bytes));
  }
  auto buf = std::vector<std::byte>(read_chunk_bytes);
  while (true) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto n = ::read(fd, buf.data(), buf.size());
    if (n > 0) {
      auto got = static_cast<size_t>(n);
      if (got > max_bytes - out.size()) {
        return Err{fmt::format("object `{}` exceeds maximum size of {} bytes",
                               label, max_bytes)};
      }
      out.insert(out.end(), buf.begin(), buf.begin() + n);
      continue;
    }
    if (n == 0) {
      break;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN or errno == EWOULDBLOCK) {
      struct pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLIN;
      auto pr = ::poll(&pfd, 1, poll_interval_ms);
      if (pr < 0 and errno != EINTR) {
        return Err{
          fmt::format("failed to poll `{}`: {}", label, std::strerror(errno))};
      }
      continue;
    }
    return Err{
      fmt::format("failed to read `{}`: {}", label, std::strerror(errno))};
  }
  return out;
}

/// Safely opens or creates `cache_dir` component-by-component with
/// `O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC`, rejecting symlinks at `cache_dir`
/// or any newly created intermediate directory.
auto open_cache_dir_fd(std::filesystem::path const& cache_dir)
  -> Result<UniqueFd, std::string> {
  if (cache_dir.empty()) {
    return Err{std::string{"`cache` directory path must not be empty"}};
  }
  // Reject `..` components explicitly rather than collapsing `symlink/..`
  // lexically before symlink resolution.
  for (auto const& comp : cache_dir) {
    if (comp == "..") {
      return Err{
        std::string{"`cache` directory path must not contain `..` components"}};
    }
  }
  auto ec = std::error_code{};
  auto abs = std::filesystem::absolute(cache_dir, ec);
  if (ec) {
    return Err{std::string{"cannot resolve `cache` directory path"}};
  }
  // Strip trailing empty component or `.` segments cleanly without collapsing
  // any parent traversal.
  auto cleaned = std::filesystem::path{};
  for (auto const& comp : abs) {
    if (comp == "." or (comp.empty() and not cleaned.empty())) {
      continue;
    }
    cleaned /= comp;
  }
  abs = std::move(cleaned);
  while (abs.has_relative_path() and abs.filename().empty()) {
    abs = abs.parent_path();
  }
  // Walk upward until we locate the deepest existing path component (treating
  // symlinks—including dangling ones—as existing so they are caught and
  // rejected rather than bypassed).
  auto tail = std::vector<std::string>{};
  auto cur = abs;
  while (true) {
    ec.clear();
    auto st = std::filesystem::symlink_status(cur, ec);
    if (ec and ec != std::errc::no_such_file_or_directory) {
      return Err{fmt::format("cannot inspect `cache` directory `{}`",
                             cache_dir.string())};
    }
    if (not ec
        and (std::filesystem::exists(st) or std::filesystem::is_symlink(st))) {
      if (std::filesystem::is_symlink(st)) {
        // Allow resolving OS top-level directory aliases such as `/tmp` ->
        // `/private/tmp` on macOS only when strictly an ancestor, never for
        // `cache_dir` itself or user-controlled subdirectories.
        auto is_root_alias = cur != abs and cur.has_parent_path()
                             and cur.parent_path() == cur.root_path();
        if (not is_root_alias) {
          return Err{
            std::string{"refusing to use symlink as `cache` directory"}};
        }
      } else if (not std::filesystem::is_directory(st)) {
        return Err{std::string{"`cache` path exists and is not a directory"}};
      }
      break;
    }
    auto parent = cur.parent_path();
    if (parent == cur) {
      return Err{std::string{"cannot resolve ancestor of `cache` directory"}};
    }
    auto leaf = cur.filename().string();
    if (not is_safe_path_component(leaf)) {
      return Err{std::string{"unsafe component in `cache` directory path"}};
    }
    tail.push_back(std::move(leaf));
    cur = std::move(parent);
  }
  auto canonical_anc = std::filesystem::canonical(cur, ec);
  if (ec) {
    return Err{std::string{"cannot resolve `cache` directory ancestor"}};
  }
  auto dir_fd = UniqueFd{
    ::open(canonical_anc.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC),
  };
  if (not dir_fd) {
    return Err{fmt::format("failed to open `cache` directory: {}",
                           std::strerror(errno))};
  }
  // Re-verify `cur` itself was not swapped for a symlink if it has a parent and
  // no tail components remain.
  if (tail.empty() and cur.has_parent_path() and cur != cur.parent_path()) {
    auto parent_canon = std::filesystem::canonical(cur.parent_path(), ec);
    if (not ec) {
      auto pfd = UniqueFd{
        ::open(parent_canon.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC),
      };
      if (pfd) {
        auto checked = UniqueFd{
          ::openat(pfd.get(), cur.filename().c_str(),
                   O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC),
        };
        if (not checked) {
          auto err = errno;
          if (err == ELOOP
              or (err == ENOTDIR
                  and is_symlink_at(pfd.get(), cur.filename().c_str()))) {
            return Err{
              std::string{"refusing to use symlink as `cache` directory"}};
          }
          return Err{fmt::format("failed to open `cache` directory: {}",
                                 std::strerror(err))};
        }
        dir_fd = std::move(checked);
      }
    }
  }
  std::ranges::reverse(tail);
  for (auto const& comp : tail) {
    if (::mkdirat(dir_fd.get(), comp.c_str(), 0700) != 0 and errno != EEXIST) {
      return Err{fmt::format("failed to create `cache` directory: {}",
                             std::strerror(errno))};
    }
    auto next = UniqueFd{
      ::openat(dir_fd.get(), comp.c_str(),
               O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC),
    };
    if (not next) {
      auto err = errno;
      if (err == ELOOP
          or (err == ENOTDIR and is_symlink_at(dir_fd.get(), comp.c_str()))) {
        return Err{
          std::string{"refusing to follow symlink while creating `cache` "
                      "directory"}};
      }
      return Err{fmt::format("failed to open `cache` directory: {}",
                             std::strerror(err))};
    }
    dir_fd = std::move(next);
  }
  return dir_fd;
}

auto read_cache_file_at(int cache_fd, std::string_view filename,
                        size_t max_bytes, folly::CancellationToken const& token)
  -> Option<std::vector<std::byte>> {
  if (cache_fd < 0 or not is_safe_path_component(filename)) {
    return None{};
  }
  auto name_str = std::string{filename};
  // Use `O_NONBLOCK` so a FIFO planted at the cache path cannot block open()
  // before `read_fd_cancellable` rejects non-regular files via `fstat()`.
  auto fd = UniqueFd{
    ::openat(cache_fd, name_str.c_str(),
             O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC),
  };
  if (not fd) {
    return None{};
  }
  auto res = read_fd_cancellable(fd.get(), filename, max_bytes,
                                 /*allow_fifo=*/false, token);
  if (not res) {
    return None{};
  }
  return std::move(res).unwrap();
}

auto write_cache_file_at(int cache_fd, std::string_view filename,
                         std::span<std::byte const> data) -> bool {
  static auto counter = std::atomic<uint64_t>{0};
  if (cache_fd < 0 or not is_safe_path_component(filename)) {
    return false;
  }
  auto final_name = std::string{filename};
  auto rng = std::random_device{};
  auto pid = static_cast<uint64_t>(::getpid());
  auto fd = UniqueFd{};
  auto tmp_name = std::string{};
  for (auto attempt = 0; attempt < 8; ++attempt) {
    auto seq = counter.fetch_add(1, std::memory_order_relaxed);
    auto nonce = (uint64_t{rng()} << 32) | uint64_t{rng()};
    tmp_name = fmt::format("{}.tmp.{}.{}.{:016x}", final_name, pid, seq, nonce);
    fd.reset(::openat(cache_fd, tmp_name.c_str(),
                      O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC,
                      0600));
    if (fd) {
      break;
    }
    if (errno != EEXIST) {
      return false;
    }
  }
  if (not fd) {
    return false;
  }
  auto written = size_t{0};
  while (written < data.size()) {
    auto n = ::write(fd.get(), data.data() + written, data.size() - written);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      fd.reset();
      ::unlinkat(cache_fd, tmp_name.c_str(), 0);
      return false;
    }
    written += static_cast<size_t>(n);
  }
  auto raw_fd = fd.release();
  if (::close(raw_fd) != 0) {
    ::unlinkat(cache_fd, tmp_name.c_str(), 0);
    return false;
  }
  if (::renameat(cache_fd, tmp_name.c_str(), cache_fd, final_name.c_str())
      != 0) {
    ::unlinkat(cache_fd, tmp_name.c_str(), 0);
    return false;
  }
  return true;
}

/// Extracts a `ChunkKey` and provenance relative key from a single-file path
/// by checking its last 3 segments (`<tenant>/<fp>/<tail>`), last 2 segments
/// (`<tenant>/<tail>`), or basename (`<base64>`).
auto parse_single_file_key(std::string_view full_path)
  -> std::pair<std::string, Option<ChunkKey>> {
  auto clean = full_path;
  while (clean.size() > 1 and clean.back() == '/') {
    clean.remove_suffix(1);
  }
  auto slashes = std::vector<size_t>{};
  for (auto i = size_t{0}; i < clean.size(); ++i) {
    if (clean[i] == '/') {
      slashes.push_back(i);
    }
  }
  auto try_suffix
    = [&](size_t segments) -> Option<std::pair<std::string, ChunkKey>> {
    auto candidate = std::string_view{};
    if (slashes.size() >= segments) {
      candidate = clean.substr(slashes[slashes.size() - segments] + 1);
    } else if (slashes.size() + 1 == segments) {
      candidate = clean;
    } else {
      return None{};
    }
    if (auto parsed = parse_chunk_key(candidate); parsed.is_ok()) {
      return std::pair{std::string{candidate}, std::move(parsed).unwrap()};
    }
    return None{};
  };
  for (auto segs : {size_t{3}, size_t{2}, size_t{1}}) {
    if (auto hit = try_suffix(segs)) {
      return {std::move(hit->first), std::move(hit->second)};
    }
  }
  return {std::string{base_name(clean)}, None{}};
}

auto validate_storage_auth(StorageBackend backend, std::string_view raw_url,
                           StorageAuth const& auth)
  -> Result<void, std::string> {
  if (auth.aws_iam and backend != StorageBackend::s3) {
    return Err{std::string{"`aws_iam` is only supported with `s3://` URLs"}};
  }
  if ((not auth.azure_account_key.empty() or auth.azure_auth)
      and backend != StorageBackend::azure) {
    return Err{std::string{"`account_key` and `azure_auth` are only supported "
                           "with `az://`, `abfs://`, or `abfss://` URLs"}};
  }
  if (auth.anonymous and backend == StorageBackend::azure) {
    return Err{std::string{"`anonymous=true` is not supported with Azure Blob "
                           "Storage URLs"}};
  }
  if (backend == StorageBackend::s3) {
    auto scheme_pos = raw_url.find("://");
    if (scheme_pos != std::string_view::npos) {
      auto rest = raw_url.substr(scheme_pos + 3);
      auto slash = rest.find('/');
      auto authority
        = slash == std::string_view::npos ? rest : rest.substr(0, slash);
      auto has_userinfo = authority.find('@') != std::string_view::npos;
      auto q = rest.find('?');
      auto query
        = q == std::string_view::npos ? std::string_view{} : rest.substr(q + 1);
      auto has_query_creds
        = query.find("access_key=") != std::string_view::npos
          or query.find("secret_key=") != std::string_view::npos;
      if ((has_userinfo or has_query_creds)
          and (auth.aws_iam or auth.anonymous)) {
        return Err{std::string{"cannot combine embedded S3 URI credentials "
                               "with `aws_iam` or `anonymous=true`"}};
      }
    }
  }
  return {};
}

} // namespace

struct LocalDirHandle {
  UniqueFd root_fd;
  std::string single_file_name;
  int64_t single_file_size = 0;
  bool single_file_is_fifo = false;
  UniqueFd cache_fd;
};

namespace {

auto ascii_lower(std::string_view s) -> std::string {
  auto out = std::string{};
  out.reserve(s.size());
  for (auto ch : s) {
    out.push_back((ch >= 'A' and ch <= 'Z') ? static_cast<char>(ch - 'A' + 'a')
                                            : ch);
  }
  return out;
}

auto is_http_or_https_url(std::string_view url) -> bool {
  auto sep = url.find("://");
  if (sep == std::string_view::npos) {
    return false;
  }
  auto scheme = ascii_lower(url.substr(0, sep));
  return scheme == "http" or scheme == "https";
}

} // namespace

ScopedBlockingWorker::ScopedBlockingWorker() noexcept
  : previous_{in_blocking_worker} {
  in_blocking_worker = true;
}

ScopedBlockingWorker::~ScopedBlockingWorker() noexcept {
  in_blocking_worker = previous_;
}

auto is_azure_https_url(std::string_view url) -> bool {
  return tenzir::is_azure_https_url(url);
}

auto parse_period_table_name(std::string_view name)
  -> Option<std::pair<std::string_view, int64_t>> {
  if (name.empty()) {
    return None{};
  }
  auto digit_start = name.size();
  while (digit_start > 0 and name[digit_start - 1] >= '0'
         and name[digit_start - 1] <= '9') {
    --digit_start;
  }
  if (digit_start == name.size()) {
    return None{};
  }
  auto num_str = name.substr(digit_start);
  auto period = int64_t{0};
  auto [ptr, ec]
    = std::from_chars(num_str.data(), num_str.data() + num_str.size(), period);
  if (ec != std::errc{} or ptr != num_str.data() + num_str.size()) {
    return None{};
  }
  return std::pair{name.substr(0, digit_start), period};
}

auto period_table_start_ms(std::string_view table_name) -> Option<int64_t> {
  auto parsed = parse_period_table_name(table_name);
  if (not parsed) {
    return None{};
  }
  auto [_, period_num] = *parsed;
  if (period_num < 1000) {
    return None{};
  }
  auto next_period = checked_add(period_num, int64_t{1});
  auto start_ms = checked_mul(period_num, default_period_ms);
  auto next_ms
    = next_period ? checked_mul(*next_period, default_period_ms) : None{};
  if (not start_ms or not next_ms) {
    return None{};
  }
  return *start_ms;
}

auto period_table_overlaps(std::string_view table_name, Option<int64_t> min_ms,
                           Option<int64_t> max_ms) -> bool {
  if (not min_ms and not max_ms) {
    return true;
  }
  auto start_ms = period_table_start_ms(table_name);
  if (not start_ms) {
    return true;
  }
  auto next_ms = checked_add(*start_ms, default_period_ms);
  if (not next_ms) {
    return true;
  }
  auto end_ms = *next_ms - 1;
  if (min_ms and end_ms < *min_ms) {
    return false;
  }
  if (max_ms and *start_ms > *max_ms) {
    return false;
  }
  return true;
}

auto make_azure_storage_identity(
  std::string_view blob_scheme, std::string_view blob_authority,
  std::string_view account_blob_url, std::string_view dfs_scheme,
  std::string_view dfs_authority, std::string_view account_dfs_url,
  std::string_view account_name, std::string_view path) -> std::string {
  if (account_name.empty() or blob_scheme.empty() or blob_authority.empty()
      or path.empty()) {
    return {};
  }
  return fmt::format("az:acct={}|blob={}://{}({})|dfs={}://{}({})|path={}",
                     account_name, blob_scheme, blob_authority,
                     account_blob_url, dfs_scheme, dfs_authority,
                     account_dfs_url, path);
}

auto compute_index_cache_key(std::string_view storage_identity,
                             DiscoveredIndexFile const& file)
  -> Option<std::string> {
  if (storage_identity.empty() or file.path.empty() or file.size < 0) {
    return None{};
  }
  // Cache only immutable TSDB index objects (never mutable `delete_requests.*`
  // or arbitrary files).
  if (not is_tsdb_filename(base_name(file.path))) {
    return None{};
  }
  // Require both a valid modification time and a strong backend version/inode
  // tag (POSIX dev:ino:ctime:size, S3/Azure ETag/Version-Id, or GCS
  // generation/etag) so same-path, same-size, same-second overwrites can never
  // serve a stale cached index.
  if (file.mtime_ns <= 0 or file.version_tag.empty()) {
    return None{};
  }
  auto digest = tenzir::hash<tenzir::sha256>(
    storage_identity, file.path, file.size, file.mtime_ns, file.version_tag);
  auto out = std::string{};
  out.reserve(digest.size() * 2);
  for (auto byte : digest) {
    fmt::format_to(std::back_inserter(out), "{:02x}",
                   std::to_integer<uint8_t>(byte));
  }
  return out;
}

auto ArchiveStorage::open(std::string_view url, StorageAuth const& auth,
                          Option<std::filesystem::path> cache_dir,
                          std::vector<std::string>* warnings)
  -> Result<ArchiveStorage, std::string> {
  auto is_azure_https = is_azure_https_url(url);
  if (is_http_or_https_url(url) and not is_azure_https) {
    return Err{std::string{
      "`from_loki_storage` reads Loki object storage, not a Loki HTTP API; "
      "pass an object-storage URL (`s3://`, `gs://`, `az://`, `abfs://`, "
      "Azure Blob/ADLS `https://`, or `file://`)"}};
  }
  auto safe_url = sanitize_url(url);
  auto local_handle = std::make_shared<LocalDirHandle>();
  // Local filesystem path (with or without `file://` scheme).
  if (url.find("://") == std::string_view::npos or url.starts_with("file://")) {
    TRY(validate_storage_auth(StorageBackend::local, url, auth));
    auto local_path = std::string{url};
    if (url.starts_with("file://")) {
      auto parsed_file = boost::urls::parse_uri(url);
      if (not parsed_file) {
        return Err{fmt::format("invalid `file://` URL `{}`: malformed URI "
                               "syntax",
                               safe_url)};
      }
      local_path = std::string{parsed_file->path()};
      auto host = std::string{parsed_file->host()};
      if (not host.empty() and host != "localhost") {
        local_path = "/" + host + local_path;
      }
    }
    if (local_path.empty()) {
      return Err{std::string{"Loki archive path must not be empty"}};
    }
    local_path = strip_trailing_slashes(std::move(local_path));
    auto ec = std::error_code{};
    auto canonical_root = std::filesystem::canonical(local_path, ec);
    if (ec) {
      return Err{fmt::format("Loki archive path `{}` does not exist or cannot "
                             "be resolved",
                             local_path)};
    }
    struct stat st{};
    if (::stat(canonical_root.c_str(), &st) != 0) {
      return Err{fmt::format("failed to stat Loki archive `{}`: {}", local_path,
                             std::strerror(errno))};
    }
    auto single_file_id = Option<DevIno>{};
    if (S_ISDIR(st.st_mode)) {
      local_handle->root_fd.reset(
        ::open(canonical_root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
      if (not local_handle->root_fd) {
        return Err{fmt::format("failed to open Loki archive directory `{}`: {}",
                               local_path, std::strerror(errno))};
      }
    } else if (S_ISREG(st.st_mode) or S_ISFIFO(st.st_mode)) {
      auto parent = canonical_root.parent_path();
      local_handle->root_fd.reset(
        ::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
      if (not local_handle->root_fd) {
        return Err{fmt::format("failed to open parent directory for `{}`: {}",
                               local_path, std::strerror(errno))};
      }
      local_handle->single_file_name = canonical_root.filename().string();
      local_handle->single_file_size
        = S_ISREG(st.st_mode) ? int64_t{st.st_size} : int64_t{0};
      local_handle->single_file_is_fifo = S_ISFIFO(st.st_mode);
      single_file_id = DevIno{st.st_dev, st.st_ino};
    } else {
      return Err{fmt::format("Loki archive path `{}` is neither a directory "
                             "nor a regular file",
                             local_path)};
    }
    if (cache_dir) {
      // Pre-creation overlap check avoids creating subdirectories inside a
      // local archive, followed by descriptor-level `(st_dev, st_ino)`
      // ancestor-chain verification after pinning `cache_fd`.
      for (auto const& comp : *cache_dir) {
        if (comp == "..") {
          return Err{std::string{"`cache` directory path must not contain `..` "
                                 "components"}};
        }
      }
      auto cache_ec = std::error_code{};
      auto canonical_cache
        = std::filesystem::weakly_canonical(*cache_dir, cache_ec);
      if (cache_ec) {
        return Err{fmt::format("cannot resolve `cache` directory `{}`",
                               cache_dir->string())};
      }
      if (paths_overlap(canonical_cache, canonical_root)) {
        return Err{std::string{"`cache` directory must not overlap with the "
                               "local Loki archive directory"}};
      }
      TRY(local_handle->cache_fd, open_cache_dir_fd(*cache_dir));
      TRY(auto overlaps,
          dir_fds_overlap(local_handle->root_fd.get(), single_file_id,
                          local_handle->cache_fd.get()));
      if (overlaps) {
        local_handle->cache_fd.reset();
        return Err{std::string{"`cache` directory must not overlap with the "
                               "local Loki archive directory"}};
      }
    }
    auto identity
      = fmt::format("local:dev={}:ino={}:{}", static_cast<uint64_t>(st.st_dev),
                    static_cast<uint64_t>(st.st_ino), canonical_root.string());
    return ArchiveStorage{StorageBackend::local,
                          None{},
                          std::move(local_handle),
                          {},
                          {},
                          canonical_root.string(),
                          std::move(identity)};
  }
  auto parsed_base = boost::urls::parse_uri(url);
  if (not parsed_base) {
    return Err{fmt::format("invalid Loki archive URL `{}`: malformed URI "
                           "syntax",
                           safe_url)};
  }
  auto scheme = ascii_lower(parsed_base->scheme());
  if (scheme == "s3") {
    TRY(validate_storage_auth(StorageBackend::s3, url, auth));
#ifdef TENZIR_LOKI_S3
    auto parsed = parse_s3_uri(url);
    if (parsed.is_err()) {
      return Err{fmt::format("invalid S3 archive URL `{}`: unsupported or "
                             "malformed S3 URI option",
                             safe_url)};
    }
    auto s3 = std::move(parsed).unwrap();
    if (warnings != nullptr) {
      warnings->insert(warnings->end(), s3.warnings.begin(), s3.warnings.end());
    }
    if (not s3.has_connect_timeout) {
      s3.config.connect_timeout = default_s3_connect_timeout;
    }
    if (not s3.has_request_timeout) {
      s3.config.request_timeout = default_s3_request_timeout;
    }
    auto resolved_s3 = ResolvedS3Auth{
      .anonymous = auth.anonymous,
      .aws_iam = auth.aws_iam,
    };
    if (auto applied = apply_s3_auth(s3, resolved_s3); applied.is_err()) {
      return Err{std::string{"failed to configure AWS credentials"}};
    }
    auto endpoint_for_id = s3.config.endpoint.value_or(s3.endpoint_override);
    auto region_for_id = s3.config.region.value_or(std::string{});
    auto client = storage::S3Client::make(std::move(s3.config));
    if (client.is_err()) {
      return Err{fmt::format("failed to initialize S3 storage for `{}` ({})",
                             safe_url,
                             categorize_storage_error(client.unwrap_err()))};
    }
    if (cache_dir) {
      TRY(local_handle->cache_fd, open_cache_dir_fd(*cache_dir));
    }
    auto clean_path = strip_trailing_slashes(s3.path());
    auto clean_key = strip_trailing_slashes(s3.key);
    auto identity
      = clean_path.empty()
          ? std::string{}
          : fmt::format("s3:scheme={}|endpoint={}|region={}|path={}", s3.scheme,
                        endpoint_for_id, region_for_id, clean_path);
    auto store = std::move(client).unwrap()->bucket(s3.bucket);
    return ArchiveStorage{StorageBackend::s3,      std::move(store),
                          std::move(local_handle), std::move(s3.bucket),
                          std::move(clean_key),    std::move(clean_path),
                          std::move(identity)};
#else
    return Err{std::string{"S3 support is not enabled in this build"}};
#endif
  }
  if (scheme == "gs") {
    TRY(validate_storage_auth(StorageBackend::gcs, url, auth));
#ifdef TENZIR_LOKI_GCS
    auto parsed = parse_gcs_uri(url);
    if (parsed.is_err()) {
      return Err{fmt::format("invalid GCS archive URL `{}`: unsupported or "
                             "malformed GCS URI option",
                             safe_url)};
    }
    auto gcs = std::move(parsed).unwrap();
    if (warnings != nullptr) {
      warnings->insert(warnings->end(), gcs.warnings.begin(),
                       gcs.warnings.end());
    }
    if (not gcs.retry_limit_seconds) {
      gcs.config.default_stall_timeout = default_gcs_stall_timeout;
    }
    if (auth.anonymous) {
      gcs.config.credentials = storage::GcsAnonymousCredentials{};
    }
    auto client = storage::GcsClient::make(std::move(gcs.config));
    if (client.is_err()) {
      return Err{fmt::format("failed to initialize GCS storage for `{}` ({})",
                             safe_url,
                             categorize_storage_error(client.unwrap_err()))};
    }
    if (cache_dir) {
      TRY(local_handle->cache_fd, open_cache_dir_fd(*cache_dir));
    }
    auto clean_path = strip_trailing_slashes(gcs.path());
    auto clean_key = strip_trailing_slashes(gcs.key);
    auto identity
      = clean_path.empty()
          ? std::string{}
          : fmt::format("gs:scheme={}|endpoint={}|path={}", gcs.scheme,
                        gcs.endpoint_override, clean_path);
    auto store = std::move(client).unwrap()->bucket(gcs.bucket);
    return ArchiveStorage{StorageBackend::gcs,     std::move(store),
                          std::move(local_handle), std::move(gcs.bucket),
                          std::move(clean_key),    std::move(clean_path),
                          std::move(identity)};
#else
    return Err{std::string{"Google Cloud Storage support is not enabled in "
                           "this build"}};
#endif
  }
  if (scheme == "az" or scheme == "abfs" or scheme == "abfss"
      or is_azure_https) {
    TRY(validate_storage_auth(StorageBackend::azure, url, auth));
#ifdef TENZIR_LOKI_AZURE
    auto parsed = parse_azure_uri(url);
    if (parsed.is_err()) {
      return Err{fmt::format("invalid Azure archive URL `{}`: unsupported or "
                             "malformed Azure URI option",
                             safe_url)};
    }
    auto az = std::move(parsed).unwrap();
    if (warnings != nullptr) {
      warnings->insert(warnings->end(), az.warnings.begin(), az.warnings.end());
    }
    auto resolved_az = ResolvedAzureStorageAuth{
      .account_key = auth.azure_account_key,
      .azure_auth = auth.azure_auth,
    };
    if (auto applied = apply_azure_auth(az, resolved_az); applied.is_err()) {
      return Err{not auth.azure_account_key.empty()
                   ? std::string{"failed to configure Azure account key"}
                   : std::string{"failed to configure Azure credentials"}};
    }
    auto client = storage::AzureBlobClient::make(std::move(az.config));
    if (client.is_err()) {
      return Err{fmt::format("failed to initialize Azure storage for `{}` ({})",
                             safe_url,
                             categorize_storage_error(client.unwrap_err()))};
    }
    if (cache_dir) {
      TRY(local_handle->cache_fd, open_cache_dir_fd(*cache_dir));
    }
    auto clean_path = strip_trailing_slashes(az.path());
    auto clean_key = strip_trailing_slashes(az.key);
    auto identity = make_azure_storage_identity(
      az.blob_scheme, az.blob_authority, az.account_blob_url, az.dfs_scheme,
      az.dfs_authority, az.account_dfs_url, az.account_name, clean_path);
    auto store = std::move(client).unwrap()->bucket(az.container);
    return ArchiveStorage{StorageBackend::azure,   std::move(store),
                          std::move(local_handle), std::move(az.container),
                          std::move(clean_key),    std::move(clean_path),
                          std::move(identity)};
#else
    return Err{std::string{"Azure Blob Storage support is not enabled in this "
                           "build"}};
#endif
  }
  return Err{std::string{
    "unsupported URL scheme (supported: `s3://`, `gs://`, `az://`, `abfs://`, "
    "Azure Blob/ADLS `https://`, `file://`)"}};
}

auto ArchiveStorage::join(std::string_view relative) const -> std::string {
  while (not relative.empty() and relative.front() == '/') {
    relative.remove_prefix(1);
  }
  if (relative.empty()) {
    return root_path_;
  }
  if (root_path_.empty()) {
    return std::string{relative};
  }
  if (root_path_.back() == '/') {
    return fmt::format("{}{}", root_path_, relative);
  }
  return fmt::format("{}/{}", root_path_, relative);
}

auto ArchiveStorage::join_key(std::string_view relative) const -> std::string {
  while (not relative.empty() and relative.front() == '/') {
    relative.remove_prefix(1);
  }
  if (key_prefix_.empty()) {
    return std::string{relative};
  }
  if (relative.empty()) {
    return key_prefix_;
  }
  return fmt::format("{}/{}", key_prefix_, relative);
}

auto ArchiveStorage::key_from_path(std::string_view path) const
  -> Option<std::string> {
  if (bucket_.empty()) {
    return None{};
  }
  if (path.starts_with(bucket_) and path.size() > bucket_.size()
      and path[bucket_.size()] == '/') {
    return std::string{path.substr(bucket_.size() + 1)};
  }
  return None{};
}

auto ArchiveStorage::path_from_key(std::string_view key) const -> std::string {
  return join_bucket_and_key(bucket_, key);
}

auto ArchiveStorage::discover_local(
  PushdownConstraints const& constraints, bool include_all_periods,
  bool discover_deletes, folly::CancellationToken const& token,
  size_t max_direct_chunks, size_t max_dir_entries,
  size_t max_listing_bytes) const -> Result<ArchiveDiscovery, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  if (not local_ or not local_->root_fd) {
    return Err{std::string{"local archive directory handle is not open"}};
  }
  auto discovery = ArchiveDiscovery{};
  if (not local_->single_file_name.empty()) {
    discovery.single_file = true;
    auto [key, parsed] = parse_single_file_key(root_path_);
    discovery.direct_chunks.push_back(ChunkTask{
      .path = root_path_,
      .key = std::move(key),
      .parsed_key = std::move(parsed),
      .size = local_->single_file_size,
    });
    return discovery;
  }
  auto min_ms = constraints.min_time_ms();
  auto max_ms = constraints.max_time_ms();
  // Descriptor-relative lookup of `index/` with `O_NOFOLLOW`.
  auto index_fd_res = open_rel_dir_nofollow(local_->root_fd.get(), "index");
  if (not index_fd_res) {
    auto const& err = index_fd_res.unwrap_err();
    if (err.errnum == ELOOP) {
      return Err{std::string{"refusing to follow symlink at `index`"}};
    }
    if (err.errnum != ENOENT and err.errnum != ENOTDIR) {
      return Err{fmt::format("failed to access `index`: {}", err.message)};
    }
  } else {
    auto index_fd = std::move(index_fd_res).unwrap();
    // Explicitly check `index/delete_requests` BEFORE iterating period dirs so
    // a symlinked or inaccessible delete store is never silently skipped.
    if (discover_deletes) {
      auto dr_fd_res = open_rel_dir_nofollow(index_fd.get(), "delete_requests");
      if (not dr_fd_res) {
        auto const& dr_err = dr_fd_res.unwrap_err();
        if (dr_err.errnum != ENOENT) {
          discovery.delete_requests_error
            = dr_err.errnum == ELOOP
                ? std::string{"refusing to follow symlink at "
                              "`index/delete_requests`"}
                : fmt::format("failed to access `index/delete_requests`: {}",
                              dr_err.message);
        }
      } else {
        auto dr_fd = std::move(dr_fd_res).unwrap();
        auto dr_entries
          = list_dir_fd(dr_fd.get(), token, max_dir_entries, max_listing_bytes);
        if (not dr_entries) {
          if (dr_entries.unwrap_err().errnum == ECANCELED) {
            return Err{std::string{"cancelled"}};
          }
          discovery.delete_requests_error
            = fmt::format("failed to list `index/delete_requests`: {}",
                          dr_entries.unwrap_err().message);
        } else {
          auto candidates = std::vector<std::pair<std::string, std::string>>{};
          for (auto const& f : dr_entries.unwrap().entries) {
            if (not is_known_delete_requests_filename(f.name)) {
              continue;
            }
            if (f.is_symlink) {
              discovery.delete_requests_error
                = fmt::format("refusing to follow symlink at "
                              "`index/delete_requests/{}`",
                              f.name);
              break;
            }
            if (f.stat_errno != 0 or not f.is_reg) {
              discovery.delete_requests_error
                = fmt::format("cannot read `index/delete_requests/{}`: not an "
                              "accessible regular file",
                              f.name);
              break;
            }
            candidates.emplace_back(
              f.name, join(fmt::format("index/delete_requests/{}", f.name)));
          }
          finalize_delete_requests_candidates(candidates, discovery);
        }
      }
    }
    auto period_names = std::vector<std::string>{};
    auto index_state_bytes = size_t{0};
    {
      auto index_entries = list_dir_fd(index_fd.get(), token, max_dir_entries,
                                       max_listing_bytes);
      if (not index_entries) {
        if (index_entries.unwrap_err().errnum == ECANCELED) {
          return Err{std::string{"cancelled"}};
        }
        return Err{fmt::format("failed to list `index`: {}",
                               index_entries.unwrap_err().message)};
      }
      for (auto const& entry : index_entries.unwrap().entries) {
        if (entry.name == "delete_requests") {
          continue;
        }
        if (entry.is_symlink) {
          discovery.warnings.push_back(fmt::format(
            "refusing to follow symlink at `index/{}`", entry.name));
          continue;
        }
        if (not entry.is_dir or not is_safe_path_component(entry.name)) {
          continue;
        }
        auto name_cost = checked_add(sizeof(std::string), entry.name.size());
        if (not name_cost
            or *name_cost
                 > remaining_budget(max_listing_bytes, index_state_bytes)) {
          return Err{fmt::format("failed to list `index`: directory listing "
                                 "exceeded maximum memory "
                                 "budget of {} bytes",
                                 max_listing_bytes)};
        }
        index_state_bytes += *name_cost;
        period_names.push_back(entry.name);
      }
    }
    auto push_index_file
      = [&](DiscoveredIndexFile file) -> Result<void, std::string> {
      auto cost = checked_sum(std::array<size_t, 5>{
        sizeof(DiscoveredIndexFile),
        file.period.size(),
        file.default_tenant.size(),
        file.path.size(),
        file.version_tag.size(),
      });
      if (discovery.index_files.size() >= max_dir_entries or not cost
          or *cost > remaining_budget(max_listing_bytes, index_state_bytes)) {
        return Err{fmt::format("Loki index discovery exceeded maximum limit "
                               "({} files / {} bytes)",
                               max_dir_entries, max_listing_bytes)};
      }
      index_state_bytes += *cost;
      discovery.index_files.push_back(std::move(file));
      return {};
    };
    auto saw_tsdb_files = false;
    auto saw_legacy_boltdb = false;
    auto pruned_periods = std::vector<std::string_view>{};
    auto inspect_period = [&](std::string_view period_name,
                              bool collect_files) -> Result<void, std::string> {
      auto pfd_res = open_rel_dir_nofollow(index_fd.get(), period_name);
      if (not pfd_res) {
        discovery.warnings.push_back(
          fmt::format("failed to open index period `{}`: {}", period_name,
                      pfd_res.unwrap_err().message));
        return {};
      }
      auto pfd = std::move(pfd_res).unwrap();
      auto children_res = list_dir_fd(
        pfd.get(), token,
        remaining_budget(max_dir_entries, discovery.index_files.size()),
        remaining_budget(max_listing_bytes, index_state_bytes));
      if (not children_res) {
        if (children_res.unwrap_err().errnum == ECANCELED) {
          return Err{std::string{"cancelled"}};
        }
        if (children_res.unwrap_err().limit_exceeded) {
          return Err{fmt::format("failed to list index period `{}`: {}",
                                 period_name,
                                 children_res.unwrap_err().message)};
        }
        discovery.warnings.push_back(
          fmt::format("failed to list index period `{}`: {}", period_name,
                      children_res.unwrap_err().message));
        return {};
      }
      auto children = std::move(children_res).unwrap();
      for (auto const& child : children.entries) {
        if (token.isCancellationRequested()) {
          return Err{std::string{"cancelled"}};
        }
        if (child.is_symlink) {
          discovery.warnings.push_back(
            fmt::format("refusing to follow symlink at `index/{}/{}`",
                        period_name, child.name));
          continue;
        }
        if (child.is_reg) {
          if (is_tsdb_filename(child.name)) {
            saw_tsdb_files = true;
            if (collect_files) {
              TRY(push_index_file(DiscoveredIndexFile{
                .period = std::string{period_name},
                .default_tenant = {},
                .path
                = join(fmt::format("index/{}/{}", period_name, child.name)),
                .size = child.size,
                .mtime_ns = child.mtime_ns,
                .version_tag = child.version_tag,
              }));
            }
          } else if (is_legacy_boltdb_filename(child.name)) {
            saw_legacy_boltdb = true;
          }
        } else if (child.is_dir) {
          if (not is_safe_path_component(child.name)) {
            discovery.warnings.push_back(fmt::format(
              "skipping unsafe tenant directory name `{}`", child.name));
            continue;
          }
          auto allow_this_tenant = include_all_periods or not collect_files
                                   or constraints.allows_tenant(child.name);
          if (not allow_this_tenant and saw_tsdb_files) {
            continue;
          }
          auto tfd_res = open_rel_dir_nofollow(pfd.get(), child.name);
          if (not tfd_res) {
            discovery.warnings.push_back(fmt::format(
              "failed to open index tenant directory `{}/{}`: {}", period_name,
              child.name, tfd_res.unwrap_err().message));
            continue;
          }
          auto tfd = std::move(tfd_res).unwrap();
          auto live_entries
            = checked_add(discovery.index_files.size(), children.entries.size())
                .value_or(max_dir_entries);
          auto live_bytes = checked_add(index_state_bytes, children.bytes)
                              .value_or(max_listing_bytes);
          auto tfiles_res
            = list_dir_fd(tfd.get(), token,
                          remaining_budget(max_dir_entries, live_entries),
                          remaining_budget(max_listing_bytes, live_bytes));
          if (not tfiles_res) {
            if (tfiles_res.unwrap_err().errnum == ECANCELED) {
              return Err{std::string{"cancelled"}};
            }
            if (tfiles_res.unwrap_err().limit_exceeded) {
              return Err{fmt::format(
                "failed to list index tenant directory `{}/{}`: {}",
                period_name, child.name, tfiles_res.unwrap_err().message)};
            }
            discovery.warnings.push_back(fmt::format(
              "failed to list index tenant directory `{}/{}`: {}", period_name,
              child.name, tfiles_res.unwrap_err().message));
            continue;
          }
          for (auto const& f : tfiles_res.unwrap().entries) {
            if (f.is_symlink) {
              discovery.warnings.push_back(
                fmt::format("refusing to follow symlink at `index/{}/{}/{}`",
                            period_name, child.name, f.name));
              continue;
            }
            if (not f.is_reg) {
              continue;
            }
            if (is_tsdb_filename(f.name)) {
              saw_tsdb_files = true;
              if (collect_files and allow_this_tenant) {
                TRY(push_index_file(DiscoveredIndexFile{
                  .period = std::string{period_name},
                  .default_tenant = child.name,
                  .path = join(fmt::format("index/{}/{}/{}", period_name,
                                           child.name, f.name)),
                  .size = f.size,
                  .mtime_ns = f.mtime_ns,
                  .version_tag = f.version_tag,
                }));
              }
            } else if (is_legacy_boltdb_filename(f.name)) {
              saw_legacy_boltdb = true;
            }
          }
        }
      }
      return {};
    };
    for (auto const& period_name : period_names) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (not include_all_periods
          and not period_table_overlaps(period_name, min_ms, max_ms)) {
        pruned_periods.push_back(period_name);
        continue;
      }
      TRY(inspect_period(period_name, /*collect_files=*/true));
    }
    if (not saw_tsdb_files and not saw_legacy_boltdb) {
      for (auto const& period_name : pruned_periods) {
        TRY(inspect_period(period_name, /*collect_files=*/false));
        if (saw_tsdb_files or saw_legacy_boltdb) {
          break;
        }
      }
    }
    if (saw_legacy_boltdb) {
      if (saw_tsdb_files) {
        return Err{std::string{"unsupported mixed legacy BoltDB and TSDB "
                               "indexes found under `index/`; narrow "
                               "`start`/`end` to TSDB-only periods "
                               "(`from_loki_storage` does not support legacy "
                               "BoltDB indexes)"}};
      }
      return Err{std::string{"unsupported legacy BoltDB index found under "
                             "`index/`; `from_loki_storage` supports Loki 4 "
                             "TSDB indexes or indexless chunk archives"}};
    }
    if (saw_tsdb_files) {
      discovery.has_index = true;
      std::ranges::sort(discovery.index_files, {}, &DiscoveredIndexFile::path);
      return discovery;
    }
  }
  // Indexless fallback: walk local directory tree strictly via `openat` +
  // `O_NOFOLLOW` relative to pinned `root_fd`, storing only relative directory
  // paths on the stack so peak open FDs stay O(1) regardless of archive width.
  auto stack = std::vector<std::string>{std::string{}};
  auto stack_bytes = sizeof(std::string);
  auto direct_task_bytes = size_t{0};
  while (not stack.empty()) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto prefix = std::move(stack.back());
    stack.pop_back();
    auto prefix_cost = sizeof(std::string) + prefix.size();
    stack_bytes = stack_bytes >= prefix_cost ? stack_bytes - prefix_cost : 0;
    auto dir_fd_res = open_rel_dir_nofollow(local_->root_fd.get(), prefix);
    if (not dir_fd_res) {
      discovery.warnings.push_back(
        fmt::format("failed to open `{}`: {}", prefix.empty() ? "." : prefix,
                    dir_fd_res.unwrap_err().message));
      continue;
    }
    auto dir_fd = std::move(dir_fd_res).unwrap();
    auto live_bytes
      = checked_sum(
          std::array<size_t, 3>{direct_task_bytes, stack_bytes, prefix_cost})
          .value_or(max_listing_bytes);
    auto entries_res
      = list_dir_fd(dir_fd.get(), token,
                    remaining_budget(max_dir_entries, stack.size()),
                    remaining_budget(max_listing_bytes, live_bytes));
    if (not entries_res) {
      if (entries_res.unwrap_err().errnum == ECANCELED) {
        return Err{std::string{"cancelled"}};
      }
      if (entries_res.unwrap_err().limit_exceeded) {
        return Err{fmt::format("failed to list `{}`: {}",
                               prefix.empty() ? "." : prefix,
                               entries_res.unwrap_err().message)};
      }
      discovery.warnings.push_back(
        fmt::format("failed to list `{}`: {}", prefix.empty() ? "." : prefix,
                    entries_res.unwrap_err().message));
      continue;
    }
    auto child_dirs = std::vector<std::string>{};
    auto child_dirs_bytes = size_t{0};
    for (auto const& ent : entries_res.unwrap().entries) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (ent.name.starts_with('.')) {
        continue;
      }
      auto rel
        = prefix.empty() ? ent.name : fmt::format("{}/{}", prefix, ent.name);
      if (prefix.empty() and ent.name == "index") {
        continue;
      }
      if (ent.is_symlink) {
        discovery.warnings.push_back(
          fmt::format("refusing to follow symlink at `{}`", rel));
        continue;
      }
      if (not is_safe_path_component(ent.name)) {
        discovery.warnings.push_back(
          fmt::format("skipping unsafe path component `{}`", rel));
        continue;
      }
      if (ent.is_dir) {
        auto dir_cost = checked_add(sizeof(std::string), rel.size());
        auto used_dir_bytes = checked_add(direct_task_bytes, stack_bytes);
        auto next_child_bytes
          = dir_cost ? checked_add(child_dirs_bytes, *dir_cost) : None{};
        if (stack.size() + child_dirs.size() >= max_dir_entries
            or not used_dir_bytes or not next_child_bytes
            or *next_child_bytes
                 > remaining_budget(max_listing_bytes, *used_dir_bytes)) {
          return Err{fmt::format(
            "indexless Loki archive exceeded directory traversal budget "
            "({} directories / {} bytes); narrow `tenant`, `start`, or `end`, "
            "or use a TSDB-indexed archive",
            max_dir_entries, max_listing_bytes)};
        }
        child_dirs_bytes = *next_child_bytes;
        child_dirs.push_back(std::move(rel));
        continue;
      }
      if (not ent.is_reg) {
        continue;
      }
      auto parsed = parse_chunk_key(rel);
      auto push_direct_chunk
        = [&](Option<ChunkKey> key_opt) -> Result<void, std::string> {
        auto full_path = join(rel);
        auto cost = checked_sum(std::array<size_t, 4>{
          sizeof(ChunkTask),
          full_path.size(),
          rel.size(),
          key_opt ? key_opt->tenant.size() : size_t{0},
        });
        auto used_bytes = checked_sum(std::array<size_t, 3>{
          direct_task_bytes,
          stack_bytes,
          child_dirs_bytes,
        });
        if (discovery.direct_chunks.size() >= max_direct_chunks or not cost
            or not used_bytes
            or *cost > remaining_budget(max_listing_bytes, *used_bytes)) {
          return Err{fmt::format(
            "indexless Loki archive exceeded maximum discovered chunk limit of "
            "{} objects; narrow `tenant`, `start`, or `end`, or use a "
            "TSDB-indexed archive",
            max_direct_chunks)};
        }
        direct_task_bytes += *cost;
        discovery.direct_chunks.push_back(ChunkTask{
          .path = std::move(full_path),
          .key = std::move(rel),
          .parsed_key = std::move(key_opt),
          .size = ent.size,
        });
        return {};
      };
      if (parsed) {
        auto const& key = parsed.unwrap();
        if (not include_all_periods) {
          if (not constraints.allows_tenant(key.tenant)) {
            continue;
          }
          if (min_ms and key.through_ms < *min_ms) {
            continue;
          }
          if (max_ms and key.from_ms > *max_ms) {
            continue;
          }
        }
        TRY(push_direct_chunk(std::move(parsed).unwrap()));
      } else {
        TRY(push_direct_chunk(None{}));
      }
    }
    // Push child directories in reverse so DFS visits them in ascending order.
    for (auto it = child_dirs.rbegin(); it != child_dirs.rend(); ++it) {
      stack_bytes += sizeof(std::string) + it->size();
      stack.push_back(std::move(*it));
    }
  }
  return discovery;
}

auto ArchiveStorage::discover(PushdownConstraints const& constraints,
                              bool include_all_periods, bool discover_deletes,
                              folly::CancellationToken const& token,
                              size_t max_direct_chunks, size_t max_dir_entries,
                              size_t max_listing_bytes) const
  -> Result<ArchiveDiscovery, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  if (backend_ == StorageBackend::local) {
    return discover_local(constraints, include_all_periods, discover_deletes,
                          token, max_direct_chunks, max_dir_entries,
                          max_listing_bytes);
  }
  if (not store_) {
    return Err{std::string{"object storage client is not open"}};
  }
  auto const& store = *store_;
  auto discovery = ArchiveDiscovery{};
  if (not key_prefix_.empty()) {
    auto headed = head_cancellable(store, key_prefix_, token);
    if (headed.is_ok()) {
      auto info = std::move(headed).unwrap();
      auto is_dir_stub = false;
      // Zero-byte objects can be Azure HNS directory stubs (`hdi_isfolder`) or
      // S3/GCS folder markers. Check whether children exist beneath `prefix/`
      // (or whether Azure `list` filters out `key_prefix_` as an HNS stub)
      // before treating it as a single-file archive.
      if (info.size == 0) {
        auto has_children
          = prefix_has_any_entry(store, key_prefix_ + "/", token);
        if (has_children.is_ok() and has_children.unwrap()) {
          is_dir_stub = true;
        } else if (backend_ == StorageBackend::azure) {
          auto exact_page = list_cancellable(store,
                                             storage::ListOptions{
                                               .prefix = key_prefix_,
                                               .max_keys = uint32_t{16},
                                             },
                                             token);
          if (exact_page.is_ok()) {
            auto found_file = std::ranges::any_of(
              exact_page.unwrap().objects, [&](storage::ObjectInfo const& obj) {
                return obj.key == key_prefix_;
              });
            if (not found_file) {
              is_dir_stub = true;
            }
          }
        }
      }
      if (not is_dir_stub) {
        discovery.single_file = true;
        auto [key, parsed] = parse_single_file_key(root_path_);
        discovery.direct_chunks.push_back(ChunkTask{
          .path = root_path_,
          .key = std::move(key),
          .parsed_key = std::move(parsed),
          .size = detail::narrow<int64_t>(info.size),
        });
        return discovery;
      }
    } else {
      auto const& herr = headed.unwrap_err();
      if (herr.kind == storage::ErrorKind::cancelled
          or token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (herr.kind == storage::ErrorKind::bucket_not_found) {
        return Err{std::string{"failed to inspect Loki archive (object or path "
                               "not found)"}};
      }
      if (herr.kind != storage::ErrorKind::not_found) {
        return Err{fmt::format("failed to inspect Loki archive ({})",
                               categorize_storage_error(herr))};
      }
      // Not a single object — verify at least one entry exists under prefix/,
      // paging past filtered folder-marker / HNS-stub pages.
      auto has_entry = prefix_has_any_entry(store, key_prefix_ + "/", token);
      if (has_entry.is_err()) {
        auto const& perr = has_entry.unwrap_err();
        if (perr.kind == storage::ErrorKind::cancelled
            or token.isCancellationRequested()) {
          return Err{std::string{"cancelled"}};
        }
        return Err{fmt::format("failed to inspect Loki archive ({})",
                               categorize_storage_error(perr))};
      }
      if (not has_entry.unwrap()) {
        return Err{std::string{"failed to inspect Loki archive (object or path "
                               "not found)"}};
      }
    }
  }
  auto period_prefixes = std::vector<std::string>{};
  auto index_state_bytes = size_t{0};
  auto saw_delete_requests_dir = false;
  {
    auto index_prefix = join_key("index") + "/";
    auto index_entries_res
      = list_store_prefix(store, index_prefix, std::string{"/"}, token,
                          max_dir_entries, max_listing_bytes);
    if (not index_entries_res) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      auto const& lerr = index_entries_res.unwrap_err();
      if (lerr.not_found) {
        return Err{std::string{"failed to inspect Loki archive (object or path "
                               "not found)"}};
      }
      return Err{fmt::format("failed to list `index/` ({})", lerr.message)};
    }
    auto index_entries = std::move(index_entries_res).unwrap();
    for (auto const& obj : index_entries.objects) {
      auto name = base_name(obj.key);
      if (name == "delete_requests" and discover_deletes) {
        discovery.delete_requests_error
          = std::string{"`index/delete_requests` is not a directory"};
      }
    }
    for (auto const& cp : index_entries.common_prefixes) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      auto clean_cp = strip_trailing_slashes(cp);
      auto name = base_name(clean_cp);
      if (name == "delete_requests") {
        saw_delete_requests_dir = true;
        continue;
      }
      if (not is_safe_path_component(name)) {
        continue;
      }
      auto dir_cost = checked_add(sizeof(std::string), cp.size());
      if (not dir_cost
          or *dir_cost
               > remaining_budget(max_listing_bytes, index_state_bytes)) {
        return Err{fmt::format("failed to list `index/` (object listing "
                               "exceeded maximum memory budget of {} bytes)",
                               max_listing_bytes)};
      }
      index_state_bytes += *dir_cost;
      period_prefixes.push_back(cp);
    }
  }
  if (discover_deletes and saw_delete_requests_dir
      and not discovery.delete_requests_error) {
    auto dr_prefix = join_key("index/delete_requests") + "/";
    auto dr_files = list_store_prefix(
      store, dr_prefix, std::string{"/"}, token, max_dir_entries,
      remaining_budget(max_listing_bytes, index_state_bytes));
    if (not dr_files) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      discovery.delete_requests_error
        = fmt::format("failed to list `index/delete_requests` ({})",
                      dr_files.unwrap_err().message);
    } else {
      auto candidates = std::vector<std::pair<std::string, std::string>>{};
      auto const& dr = dr_files.unwrap();
      for (auto const& cp : dr.common_prefixes) {
        auto name = base_name(cp);
        if (is_known_delete_requests_filename(name)) {
          discovery.delete_requests_error = fmt::format(
            "`index/delete_requests/{}` is not a regular object", name);
          break;
        }
      }
      if (not discovery.delete_requests_error) {
        for (auto const& f : dr.objects) {
          auto name = base_name(f.key);
          if (not is_known_delete_requests_filename(name)) {
            continue;
          }
          candidates.emplace_back(std::string{name}, path_from_key(f.key));
        }
        finalize_delete_requests_candidates(candidates, discovery);
      }
    }
  }
  auto push_index_file
    = [&](DiscoveredIndexFile file) -> Result<void, std::string> {
    auto cost = checked_sum(std::array<size_t, 5>{
      sizeof(DiscoveredIndexFile),
      file.period.size(),
      file.default_tenant.size(),
      file.path.size(),
      file.version_tag.size(),
    });
    if (discovery.index_files.size() >= max_dir_entries or not cost
        or *cost > remaining_budget(max_listing_bytes, index_state_bytes)) {
      return Err{fmt::format("Loki index discovery exceeded maximum limit "
                             "({} files / {} bytes)",
                             max_dir_entries, max_listing_bytes)};
    }
    index_state_bytes += *cost;
    discovery.index_files.push_back(std::move(file));
    return {};
  };
  std::ranges::sort(period_prefixes);
  auto min_ms = constraints.min_time_ms();
  auto max_ms = constraints.max_time_ms();
  auto saw_tsdb_files = false;
  auto saw_legacy_boltdb = false;
  auto pruned_period_indices = std::vector<size_t>{};
  auto inspect_period_dir
    = [&](std::string const& period_prefix,
          bool collect_files) -> Result<void, std::string> {
    auto period_name = std::string{base_name(period_prefix)};
    auto children_res = list_store_prefix(
      store, period_prefix, std::string{"/"}, token,
      remaining_budget(max_dir_entries, discovery.index_files.size()),
      remaining_budget(max_listing_bytes, index_state_bytes));
    if (not children_res) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (children_res.unwrap_err().limit_exceeded) {
        return Err{fmt::format("failed to list index period `{}` ({})",
                               period_name, children_res.unwrap_err().message)};
      }
      discovery.warnings.push_back(
        fmt::format("failed to list index period `{}` ({})", period_name,
                    children_res.unwrap_err().message));
      return {};
    }
    auto children = std::move(children_res).unwrap();
    for (auto const& child : children.objects) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      auto fname = base_name(child.key);
      if (is_tsdb_filename(fname)) {
        saw_tsdb_files = true;
        if (collect_files) {
          TRY(push_index_file(DiscoveredIndexFile{
            .period = period_name,
            .default_tenant = {},
            .path = path_from_key(child.key),
            .size = detail::narrow<int64_t>(child.size),
            .mtime_ns = to_mtime_ns(child.last_modified),
            .version_tag
            = child.tag ? std::string{child.tag->value()} : std::string{},
          }));
        }
      } else if (is_legacy_boltdb_filename(fname)) {
        saw_legacy_boltdb = true;
      }
    }
    auto const children_count
      = children.objects.size() + children.common_prefixes.size();
    for (auto const& tenant_prefix : children.common_prefixes) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      auto tenant = std::string{base_name(tenant_prefix)};
      if (not is_safe_path_component(tenant)) {
        discovery.warnings.push_back(
          fmt::format("skipping unsafe tenant directory name `{}`", tenant));
        continue;
      }
      auto allow_this_tenant = include_all_periods or not collect_files
                               or constraints.allows_tenant(tenant);
      if (not allow_this_tenant and saw_tsdb_files) {
        continue;
      }
      auto live_entries
        = checked_add(discovery.index_files.size(), children_count)
            .value_or(max_dir_entries);
      auto live_bytes = checked_add(index_state_bytes, children.bytes)
                          .value_or(max_listing_bytes);
      auto tfiles_res
        = list_store_prefix(store, tenant_prefix, std::string{"/"}, token,
                            remaining_budget(max_dir_entries, live_entries),
                            remaining_budget(max_listing_bytes, live_bytes));
      if (not tfiles_res) {
        if (token.isCancellationRequested()) {
          return Err{std::string{"cancelled"}};
        }
        if (tfiles_res.unwrap_err().limit_exceeded) {
          return Err{
            fmt::format("failed to list index tenant directory `{}/{}` ({})",
                        period_name, tenant, tfiles_res.unwrap_err().message)};
        }
        discovery.warnings.push_back(
          fmt::format("failed to list index tenant directory `{}/{}` ({})",
                      period_name, tenant, tfiles_res.unwrap_err().message));
        continue;
      }
      for (auto const& f : tfiles_res.unwrap().objects) {
        auto fname = base_name(f.key);
        if (is_tsdb_filename(fname)) {
          saw_tsdb_files = true;
          if (collect_files and allow_this_tenant) {
            TRY(push_index_file(DiscoveredIndexFile{
              .period = period_name,
              .default_tenant = tenant,
              .path = path_from_key(f.key),
              .size = detail::narrow<int64_t>(f.size),
              .mtime_ns = to_mtime_ns(f.last_modified),
              .version_tag
              = f.tag ? std::string{f.tag->value()} : std::string{},
            }));
          }
        } else if (is_legacy_boltdb_filename(fname)) {
          saw_legacy_boltdb = true;
        }
      }
    }
    return {};
  };
  for (auto i = size_t{0}; i < period_prefixes.size(); ++i) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto const& period_prefix = period_prefixes[i];
    auto period_name = base_name(period_prefix);
    if (not include_all_periods
        and not period_table_overlaps(period_name, min_ms, max_ms)) {
      pruned_period_indices.push_back(i);
      continue;
    }
    TRY(inspect_period_dir(period_prefix, /*collect_files=*/true));
  }
  if (not saw_tsdb_files and not saw_legacy_boltdb) {
    for (auto idx : pruned_period_indices) {
      TRY(inspect_period_dir(period_prefixes[idx], /*collect_files=*/false));
      if (saw_tsdb_files or saw_legacy_boltdb) {
        break;
      }
    }
  }
  if (saw_legacy_boltdb) {
    if (saw_tsdb_files) {
      return Err{std::string{"unsupported mixed legacy BoltDB and TSDB indexes "
                             "found under `index/`; narrow `start`/`end` to "
                             "TSDB-only periods (`from_loki_storage` does not "
                             "support legacy BoltDB indexes)"}};
    }
    return Err{std::string{"unsupported legacy BoltDB index found under "
                           "`index/`; `from_loki_storage` supports Loki 4 TSDB "
                           "indexes or indexless chunk archives"}};
  }
  if (saw_tsdb_files) {
    discovery.has_index = true;
    std::ranges::sort(discovery.index_files, {}, &DiscoveredIndexFile::path);
    return discovery;
  }
  // Stream listing pages incrementally from `store.list()`, pruning
  // non-matching objects on the fly and enforcing `max_direct_chunks` so large
  // indexless buckets cannot materialize unbounded metadata vectors.
  auto list_prefix = key_prefix_.empty() ? std::string{} : key_prefix_ + "/";
  auto page_token = Option<std::string>{None{}};
  auto seen_tokens = std::unordered_set<std::string>{};
  auto direct_task_bytes = size_t{0};
  auto const max_direct_task_bytes = max_listing_bytes;
  while (true) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto page_res = list_cancellable(store,
                                     storage::ListOptions{
                                       .prefix = list_prefix,
                                       .page_token = page_token,
                                     },
                                     token);
    if (page_res.is_err()) {
      auto const& perr = page_res.unwrap_err();
      if (perr.kind == storage::ErrorKind::cancelled
          or token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      return Err{fmt::format("failed to list Loki chunk objects ({})",
                             categorize_storage_error(perr))};
    }
    auto page = std::move(page_res).unwrap();
    for (auto const& obj : page.objects) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      auto full_path = path_from_key(obj.key);
      auto rel_opt = relative_to(root_path_, full_path);
      if (not rel_opt or rel_opt->empty() or rel_opt->starts_with("index/")
          or base_name(*rel_opt).starts_with(".")) {
        continue;
      }
      auto rel = *rel_opt;
      auto parsed = parse_chunk_key(rel);
      auto parsed_key = Option<ChunkKey>{};
      if (parsed) {
        auto const& key = parsed.unwrap();
        if (not include_all_periods) {
          if (not constraints.allows_tenant(key.tenant)) {
            continue;
          }
          if (min_ms and key.through_ms < *min_ms) {
            continue;
          }
          if (max_ms and key.from_ms > *max_ms) {
            continue;
          }
        }
        parsed_key = std::move(parsed).unwrap();
      }
      auto cost = sizeof(ChunkTask) + full_path.size() + rel.size()
                  + (parsed_key ? parsed_key->tenant.size() : size_t{0});
      if (discovery.direct_chunks.size() >= max_direct_chunks
          or cost > max_direct_task_bytes - direct_task_bytes) {
        return Err{fmt::format(
          "indexless Loki archive exceeded maximum discovered chunk limit of "
          "{} objects; narrow `tenant`, `start`, or `end`, or use a "
          "TSDB-indexed archive",
          max_direct_chunks)};
      }
      direct_task_bytes += cost;
      discovery.direct_chunks.push_back(ChunkTask{
        .path = std::move(full_path),
        .key = std::string{rel},
        .parsed_key = std::move(parsed_key),
        .size = detail::narrow<int64_t>(obj.size),
      });
    }
    if (not page.next_page_token or page.next_page_token->empty()) {
      break;
    }
    if (not seen_tokens.insert(*page.next_page_token).second) {
      return Err{std::string{"failed to list Loki chunk objects (repeated "
                             "pagination token)"}};
    }
    page_token = std::move(page.next_page_token);
  }
  return discovery;
}

auto ArchiveStorage::read_local_rel(std::string_view rel, size_t max_bytes,
                                    folly::CancellationToken const& token) const
  -> Result<std::vector<std::byte>, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  if (not local_ or not local_->root_fd) {
    return Err{std::string{"local archive directory handle is not open"}};
  }
  if (not local_->single_file_name.empty()) {
    auto fd_res
      = open_rel_file_nofollow(local_->root_fd.get(), local_->single_file_name,
                               /*nonblock=*/true);
    if (not fd_res) {
      return Err{fmt::format("failed to open `{}`: {}",
                             local_->single_file_name,
                             fd_res.unwrap_err().message)};
    }
    return read_fd_cancellable(fd_res.unwrap().get(), local_->single_file_name,
                               max_bytes,
                               /*allow_fifo=*/local_->single_file_is_fifo,
                               token);
  }
  auto fd_res = open_rel_file_nofollow(local_->root_fd.get(), rel,
                                       /*nonblock=*/true);
  if (not fd_res) {
    return Err{
      fmt::format("failed to open `{}`: {}", rel, fd_res.unwrap_err().message)};
  }
  return read_fd_cancellable(fd_res.unwrap().get(), rel, max_bytes,
                             /*allow_fifo=*/true, token);
}

auto ArchiveStorage::read_object(std::string const& path, size_t max_bytes,
                                 folly::CancellationToken const& token) const
  -> Result<std::vector<std::byte>, std::string> {
  return read_object_pinned(path, max_bytes, None{}, token);
}

auto ArchiveStorage::read_object_pinned(
  std::string const& path, size_t max_bytes, Option<storage::Tag> if_match,
  folly::CancellationToken const& token) const
  -> Result<std::vector<std::byte>, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  if (backend_ == StorageBackend::local) {
    if (local_ and not local_->single_file_name.empty()) {
      if (path != root_path_ and path != local_->single_file_name) {
        return Err{std::string{"refusing to read path outside Loki archive "
                               "root"}};
      }
      return read_local_rel(local_->single_file_name, max_bytes, token);
    }
    auto rel = relative_to(root_path_, path);
    if (not rel) {
      return Err{std::string{"refusing to read path outside Loki archive "
                             "root"}};
    }
    return read_local_rel(*rel, max_bytes, token);
  }
  if (not store_) {
    return Err{std::string{"object storage client is not open"}};
  }
  auto key = key_from_path(path);
  if (not key) {
    return Err{std::string{"refusing to read path outside Loki archive root"}};
  }
  auto res = get_cancellable(*store_, std::move(*key),
                             storage::GetOptions{
                               .if_match = std::move(if_match),
                               .max_bytes = static_cast<uint64_t>(max_bytes),
                             },
                             token);
  if (res.is_err()) {
    auto const& err = res.unwrap_err();
    if (err.kind == storage::ErrorKind::cancelled
        or token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    if (err.kind == storage::ErrorKind::limit_exceeded) {
      return Err{fmt::format("object `{}` exceeds maximum size of {} bytes",
                             base_name(path), max_bytes)};
    }
    return Err{fmt::format("failed to read `{}` ({})", base_name(path),
                           categorize_storage_error(err))};
  }
  return string_to_bytes(res.unwrap().bytes);
}

auto ArchiveStorage::read_chunk_for_key(ChunkKey const& key, size_t max_bytes,
                                        folly::CancellationToken const& token)
  const -> Result<ChunkReadResult, std::string> {
  if (not is_safe_path_component(key.tenant, /*allow_empty=*/true)) {
    return Err{
      fmt::format("refusing unsafe tenant `{}` in chunk key", key.tenant)};
  }
  auto candidates = std::vector<std::string>{};
  switch (backend_) {
    case StorageBackend::local:
      candidates = {format_chunk_key_base64_tail(key), format_chunk_key(key),
                    format_chunk_key_azure(key)};
      break;
    case StorageBackend::azure:
      candidates = {format_chunk_key_azure(key), format_chunk_key(key)};
      break;
    case StorageBackend::s3:
    case StorageBackend::gcs:
      candidates = {format_chunk_key(key), format_chunk_key_base64_tail(key)};
      break;
  }
  auto order = std::vector<size_t>{};
  auto preferred = preferred_key_style_->load(std::memory_order_relaxed);
  if (preferred >= 0 and static_cast<size_t>(preferred) < candidates.size()) {
    order.push_back(static_cast<size_t>(preferred));
  }
  for (auto i = size_t{0}; i < candidates.size(); ++i) {
    if (static_cast<int>(i) != preferred) {
      order.push_back(i);
    }
  }
  auto last_error = std::string{};
  for (auto idx : order) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto const& rel = candidates[idx];
    if (backend_ == StorageBackend::local) {
      auto fd_res = open_rel_file_nofollow(local_->root_fd.get(), rel,
                                           /*nonblock=*/true);
      if (not fd_res) {
        if (fd_res.unwrap_err().errnum == ENOENT) {
          last_error = fmt::format("chunk `{}` not found", rel);
          continue;
        }
        return Err{fmt::format("failed to open `{}`: {}", rel,
                               fd_res.unwrap_err().message)};
      }
      TRY(auto bytes, read_fd_cancellable(fd_res.unwrap().get(), rel, max_bytes,
                                          /*allow_fifo=*/false, token));
      preferred_key_style_->store(static_cast<int>(idx),
                                  std::memory_order_relaxed);
      return ChunkReadResult{
        .physical_key = rel,
        .bytes = std::move(bytes),
      };
    }
    if (not store_) {
      return Err{std::string{"object storage client is not open"}};
    }
    auto obj_key = join_key(rel);
    auto res = get_cancellable(
      *store_, std::move(obj_key),
      storage::GetOptions{.max_bytes = static_cast<uint64_t>(max_bytes)},
      token);
    if (res.is_err()) {
      auto const& err = res.unwrap_err();
      if (err.kind == storage::ErrorKind::cancelled
          or token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (err.kind == storage::ErrorKind::not_found) {
        last_error = fmt::format("chunk `{}` not found", rel);
        continue;
      }
      if (err.kind == storage::ErrorKind::limit_exceeded) {
        return Err{fmt::format("object `{}` exceeds maximum size of {} bytes",
                               rel, max_bytes)};
      }
      return Err{fmt::format("failed to read `{}` ({})", rel,
                             categorize_storage_error(err))};
    }
    preferred_key_style_->store(static_cast<int>(idx),
                                std::memory_order_relaxed);
    return ChunkReadResult{
      .physical_key = rel,
      .bytes = string_to_bytes(res.unwrap().bytes),
    };
  }
  return Err{last_error.empty()
               ? fmt::format("chunk `{}` not found", format_chunk_key(key))
               : std::move(last_error)};
}

auto ArchiveStorage::read_index_object(
  DiscoveredIndexFile const& file, size_t max_bytes,
  std::vector<std::string>& warnings,
  folly::CancellationToken const& token) const
  -> Result<IndexReadResult, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  auto cache_filename = Option<std::string>{};
  auto pinned_tag = Option<storage::Tag>{None{}};
  if (local_ and local_->cache_fd) {
    auto effective_file = file;
    if (effective_file.version_tag.empty() and backend_ != StorageBackend::local
        and store_) {
      if (auto key = key_from_path(effective_file.path)) {
        auto headed = head_cancellable(*store_, std::move(*key), token);
        if (headed.is_ok() and headed.unwrap().tag) {
          effective_file.version_tag
            = std::string{headed.unwrap().tag->value()};
        }
      }
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
    }
    if (auto hex = compute_index_cache_key(storage_identity_, effective_file)) {
      cache_filename = fmt::format("{}.tsdb", *hex);
      if (backend_ != StorageBackend::local
          and not effective_file.version_tag.empty()) {
        pinned_tag = storage::Tag{effective_file.version_tag};
      }
      if (auto cached = read_cache_file_at(local_->cache_fd.get(),
                                           *cache_filename, max_bytes, token)) {
        if (file.size >= 0
            and cached->size() != detail::narrow<size_t>(file.size)) {
          ::unlinkat(local_->cache_fd.get(), cache_filename->c_str(), 0);
          warnings.push_back(fmt::format("discarding corrupt cached Loki index "
                                         "`{}/{}` (size mismatch); "
                                         "refetching from origin",
                                         file.period, base_name(file.path)));
        } else {
          return IndexReadResult{
            .bytes = std::move(*cached),
            .from_cache = true,
          };
        }
      }
    }
  }
  TRY(auto bytes,
      read_object_pinned(file.path, max_bytes, std::move(pinned_tag), token));
  if (cache_filename
      and not write_cache_file_at(local_->cache_fd.get(), *cache_filename,
                                  bytes)) {
    warnings.push_back(fmt::format("failed to write Loki index cache file `{}`",
                                   *cache_filename));
  }
  return IndexReadResult{
    .bytes = std::move(bytes),
    .from_cache = false,
  };
}

auto ArchiveStorage::open_tsdb_index(DiscoveredIndexFile const& file,
                                     bool verify, size_t max_bytes,
                                     std::vector<std::string>& warnings,
                                     folly::CancellationToken const& token) const
  -> Result<OpenedTsdbIndex, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  auto cache_filename = Option<std::string>{};
  auto pinned_tag = Option<storage::Tag>{None{}};
  if (local_ and local_->cache_fd) {
    auto effective_file = file;
    if (effective_file.version_tag.empty() and backend_ != StorageBackend::local
        and store_) {
      if (auto key = key_from_path(effective_file.path)) {
        auto headed = head_cancellable(*store_, std::move(*key), token);
        if (headed.is_ok() and headed.unwrap().tag) {
          effective_file.version_tag
            = std::string{headed.unwrap().tag->value()};
        }
      }
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
    }
    if (auto hex = compute_index_cache_key(storage_identity_, effective_file)) {
      cache_filename = fmt::format("{}.tsdb", *hex);
      if (backend_ != StorageBackend::local
          and not effective_file.version_tag.empty()) {
        pinned_tag = storage::Tag{effective_file.version_tag};
      }
      if (auto cached = read_cache_file_at(local_->cache_fd.get(),
                                           *cache_filename, max_bytes, token)) {
        auto opened = TsdbIndex::open(*cached, verify, max_bytes);
        if (opened) {
          return OpenedTsdbIndex{
            .index = std::move(opened).unwrap(),
            .external_bytes = 0,
            .from_cache = true,
          };
        }
        // Invalidate the corrupt cache file immediately and refetch from
        // origin so a bad local cache entry never causes silently skipped data.
        ::unlinkat(local_->cache_fd.get(), cache_filename->c_str(), 0);
        warnings.push_back(fmt::format(
          "discarding corrupt cached TSDB index `{}/{}` ({}); refetching from "
          "origin",
          file.period, base_name(file.path), opened.unwrap_err()));
      }
    }
  }
  TRY(auto bytes,
      read_object_pinned(file.path, max_bytes, std::move(pinned_tag), token));
  auto ext_bytes = uint64_t{bytes.size()};
  TRY(auto index, TsdbIndex::open(bytes, verify, max_bytes));
  if (cache_filename
      and not write_cache_file_at(local_->cache_fd.get(), *cache_filename,
                                  bytes)) {
    warnings.push_back(fmt::format("failed to write Loki index cache file `{}`",
                                   *cache_filename));
  }
  return OpenedTsdbIndex{
    .index = std::move(index),
    .external_bytes = ext_bytes,
    .from_cache = false,
  };
}

} // namespace tenzir::plugins::loki
