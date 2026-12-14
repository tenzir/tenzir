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

#include <arrow/buffer.h>
#include <arrow/filesystem/localfs.h>
#include <arrow/io/interfaces.h>
#include <arrow/util/cancel.h>
#include <arrow/util/future.h>
#include <arrow/util/iterator.h>
#include <arrow/util/key_value_metadata.h>
#include <arrow/util/thread_pool.h>
#include <arrow/util/uri.h>
#include <fmt/format.h>
#include <fmt/ranges.h>

#ifdef TENZIR_LOKI_S3
#  include <tenzir/aws_credentials.hpp>
#  include <tenzir/aws_sdk.hpp>

#  include <arrow/filesystem/s3fs.h>
#endif

#ifdef TENZIR_LOKI_GCS
#  include <arrow/filesystem/gcsfs.h>
#endif

#ifdef TENZIR_LOKI_AZURE
#  include <arrow/filesystem/azurefs.h>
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
#include <utility>

namespace tenzir::plugins::loki {

namespace {

constexpr auto default_period_ms = int64_t{86'400'000};
constexpr auto read_chunk_bytes = size_t{256_Ki};
constexpr auto poll_interval_ms = int{20};
constexpr auto default_s3_connect_timeout_s = double{10.0};
constexpr auto default_s3_request_timeout_s = double{30.0};
constexpr auto default_gcs_retry_limit_s = double{30.0};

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

auto to_mtime_ns(arrow::fs::FileInfo const& info) -> int64_t {
  if (info.mtime() == arrow::fs::kNoTime) {
    return 0;
  }
  auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
              info.mtime().time_since_epoch())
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

auto is_not_found_status(arrow::Status const& st) -> bool {
  if (st.IsKeyError()) {
    return true;
  }
  auto msg = st.message();
  return msg.find("No such file") != std::string::npos
         or msg.find("does not exist") != std::string::npos
         or msg.find("NotFound") != std::string::npos
         or msg.find("NoSuchKey") != std::string::npos
         or msg.find("BlobNotFound") != std::string::npos
         or msg.find("404") != std::string::npos;
}

/// Maps an Arrow / storage SDK `Status` to a static, non-echoing diagnostic
/// category so query strings, credentials, or invalid URI option values can
/// never leak into stderr.
auto categorize_arrow_status(arrow::Status const& st) -> std::string_view {
  if (st.IsCancelled()) {
    return "cancelled";
  }
  if (is_not_found_status(st)) {
    return "object or path not found";
  }
  auto const& msg = st.message();
  if (msg.find("AccessDenied") != std::string::npos
      or msg.find("Forbidden") != std::string::npos
      or msg.find("403") != std::string::npos
      or msg.find("Permission denied") != std::string::npos) {
    return "access denied";
  }
  if (msg.find("Unauthorized") != std::string::npos
      or msg.find("InvalidAccessKeyId") != std::string::npos
      or msg.find("SignatureDoesNotMatch") != std::string::npos
      or msg.find("AuthenticationFailed") != std::string::npos
      or msg.find("401") != std::string::npos) {
    return "authentication failed";
  }
  if (msg.find("timed out") != std::string::npos
      or msg.find("Timeout") != std::string::npos
      or msg.find("TIMEOUT") != std::string::npos) {
    return "request timed out";
  }
  if (msg.find("Could not resolve") != std::string::npos
      or msg.find("Connection refused") != std::string::npos
      or msg.find("Unable to connect") != std::string::npos
      or msg.find("Couldn't connect") != std::string::npos) {
    return "connection failed";
  }
  if (st.IsInvalid()) {
    return "invalid storage configuration or request";
  }
  if (st.IsOutOfMemory() or st.IsCapacityError()) {
    return "memory limit exceeded";
  }
  if (st.IsIOError()) {
    return "storage I/O error";
  }
  return "storage backend error";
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

template <class T>
auto wait_arrow_future_raw(arrow::Future<T> fut,
                           folly::CancellationToken const& token)
  -> arrow::Result<T> {
  while (not fut.Wait(0.02)) {
    if (token.isCancellationRequested()) {
      return arrow::Status::Cancelled("cancelled");
    }
  }
  if (token.isCancellationRequested()) {
    return arrow::Status::Cancelled("cancelled");
  }
  return fut.MoveResult();
}

template <class T>
auto wait_arrow_future(arrow::Future<T> fut,
                       folly::CancellationToken const& token)
  -> Result<T, std::string> {
  auto res = wait_arrow_future_raw(std::move(fut), token);
  if (not res.ok()) {
    if (res.status().IsCancelled() or token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    return Err{std::string{categorize_arrow_status(res.status())}};
  }
  return res.MoveValueUnsafe();
}

auto read_arrow_stream_cancellable(
  arrow::fs::FileSystem& fs, std::shared_ptr<arrow::io::InputStream> stream,
  std::string_view label, size_t max_bytes,
  folly::CancellationToken const& token)
  -> Result<std::vector<std::byte>, std::string> {
  auto* executor = fs.io_context().executor();
  if (executor == nullptr) {
    executor = arrow::io::default_io_context().executor();
  }
  auto stop_token = fs.io_context().stop_token();
  auto out = std::vector<std::byte>{};
  while (true) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto submit_res = executor->Submit(
      stop_token, [stream]() -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
        return stream->Read(static_cast<int64_t>(read_chunk_bytes));
      });
    if (not submit_res.ok()) {
      if (submit_res.status().IsCancelled()
          or token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      return Err{fmt::format("failed to read `{}` ({})", label,
                             categorize_arrow_status(submit_res.status()))};
    }
    auto buf_res = wait_arrow_future_raw(submit_res.MoveValueUnsafe(), token);
    if (not buf_res.ok()) {
      if (buf_res.status().IsCancelled() or token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      return Err{fmt::format("failed to read `{}` ({})", label,
                             categorize_arrow_status(buf_res.status()))};
    }
    auto buf = buf_res.MoveValueUnsafe();
    if (not buf or buf->size() == 0) {
      break;
    }
    auto n = detail::narrow<size_t>(buf->size());
    if (n > max_bytes - out.size()) {
      return Err{fmt::format("object `{}` exceeds maximum size of {} bytes",
                             label, max_bytes)};
    }
    auto old_size = out.size();
    out.resize(old_size + n);
    std::memcpy(out.data() + old_size, buf->data(), n);
  }
  return out;
}

struct ArrowListing {
  arrow::fs::FileInfoVector entries;
  size_t bytes = 0;
};

struct ArrowListErr {
  std::string message;
  bool limit_exceeded = false;
};

auto list_arrow_selector(arrow::fs::FileSystem& fs,
                         arrow::fs::FileSelector const& sel,
                         folly::CancellationToken const& token,
                         size_t max_entries = default_max_dir_entries,
                         size_t max_bytes = default_max_listing_bytes)
  -> Result<ArrowListing, ArrowListErr> {
  if (token.isCancellationRequested()) {
    return Err{ArrowListErr{.message = std::string{"cancelled"}}};
  }
  auto gen = fs.GetFileInfoGenerator(sel);
  auto listing = ArrowListing{};
  while (true) {
    if (token.isCancellationRequested()) {
      return Err{ArrowListErr{.message = std::string{"cancelled"}}};
    }
    auto batch_res = wait_arrow_future(gen(), token);
    if (not batch_res) {
      return Err{ArrowListErr{.message = std::move(batch_res).unwrap_err()}};
    }
    auto batch = std::move(batch_res).unwrap();
    if (arrow::IsIterationEnd(batch)) {
      break;
    }
    if (batch.size() > max_entries - listing.entries.size()) {
      return Err{ArrowListErr{
        .message = fmt::format(
          "object listing exceeded maximum limit of {} entries", max_entries),
        .limit_exceeded = true,
      }};
    }
    for (auto const& info : batch) {
      auto cost = checked_add(sizeof(arrow::fs::FileInfo), info.path().size());
      if (not cost or *cost > max_bytes - listing.bytes) {
        return Err{ArrowListErr{
          .message = fmt::format("object listing exceeded maximum memory "
                                 "budget of {} bytes",
                                 max_bytes),
          .limit_exceeded = true,
        }};
      }
      listing.bytes += *cost;
    }
    listing.entries.insert(listing.entries.end(),
                           std::make_move_iterator(batch.begin()),
                           std::make_move_iterator(batch.end()));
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

auto is_azure_https_url(std::string_view url) -> bool {
  auto uri = arrow::util::Uri{};
  if (not uri.Parse(std::string{url}).ok()) {
    return false;
  }
  if (ascii_lower(uri.scheme()) != "https") {
    return false;
  }
  auto host = ascii_lower(uri.host());
  auto is_account_host = [&](std::string_view suffix) {
    if (host.size() <= suffix.size() or not host.ends_with(suffix)) {
      return false;
    }
    auto account
      = std::string_view{host}.substr(0, host.size() - suffix.size());
    return not account.empty() and account.find('.') == std::string_view::npos;
  };
  return is_account_host(".blob.core.windows.net")
         or is_account_host(".dfs.core.windows.net");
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
      auto uri = arrow::util::Uri{};
      if (auto status = uri.Parse(std::string{url}); not status.ok()) {
        return Err{fmt::format("invalid `file://` URL `{}`: malformed URI "
                               "syntax",
                               safe_url)};
      }
      local_path = uri.path();
      if (not uri.host().empty() and uri.host() != "localhost") {
        local_path = "/" + uri.host() + local_path;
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
                          nullptr,
                          nullptr,
                          std::move(local_handle),
                          canonical_root.string(),
                          std::move(identity)};
  }
  auto uri = arrow::util::Uri{};
  if (auto status = uri.Parse(std::string{url}); not status.ok()) {
    return Err{fmt::format("invalid Loki archive URL `{}`: malformed URI "
                           "syntax",
                           safe_url)};
  }
  auto scheme = uri.scheme();
  if (scheme == "s3") {
    TRY(validate_storage_auth(StorageBackend::s3, url, auth));
#ifdef TENZIR_LOKI_S3
    if (auto status = amazon::ensure_s3(); not status.ok()) {
      return Err{std::string{"failed to initialize S3 storage client"}};
    }
    auto path = std::string{};
    auto opts_res = arrow::fs::S3Options::FromUri(uri, &path);
    if (not opts_res.ok()) {
      return Err{fmt::format("invalid S3 archive URL `{}`: unsupported or "
                             "malformed S3 URI option",
                             safe_url)};
    }
    auto opts = opts_res.MoveValueUnsafe();
    if (opts.connect_timeout < 0) {
      opts.connect_timeout = default_s3_connect_timeout_s;
    }
    if (opts.request_timeout < 0) {
      opts.request_timeout = default_s3_request_timeout_s;
    }
    if (auth.anonymous) {
      opts.ConfigureAnonymousCredentials();
    } else {
      auto creds = auth.aws_iam ? auth.aws_iam->credentials : None{};
      auto region = Option<std::string>{};
      if (creds and not creds->region.empty()) {
        region = creds->region;
        opts.region = *region;
      }
      auto provider = make_aws_credentials_provider(creds, region);
      if (not provider) {
        return Err{std::string{"failed to configure AWS credentials"}};
      }
      opts.credentials_provider = std::move(*provider);
      if (creds) {
        if (not creds->access_key_id.empty() or not creds->profile.empty()) {
          opts.credentials_kind = arrow::fs::S3CredentialsKind::Explicit;
        } else if (not creds->role.empty()) {
          opts.credentials_kind = arrow::fs::S3CredentialsKind::Role;
        }
      }
    }
    auto const& ps = get_proxy_settings();
    auto proxy = opts.scheme == "http" ? ps.http_proxy : ps.https_proxy;
    auto proxy_key = opts.scheme == "http"
                       ? std::string_view{"tenzir.http-proxy"}
                       : std::string_view{"tenzir.https-proxy"};
    if (not opts.endpoint_override.empty()) {
      auto endpoint = opts.endpoint_override;
      if (endpoint.find("://") == std::string::npos) {
        endpoint = opts.scheme + "://" + endpoint;
      }
      auto endpoint_uri = arrow::util::Uri{};
      if (auto st = endpoint_uri.Parse(endpoint);
          st.ok() and not endpoint_uri.host().empty()) {
        if (auto target_proxy
            = proxy_for_target(opts.scheme, endpoint_uri.host())) {
          proxy = *target_proxy;
        } else {
          proxy.reset();
        }
      }
    }
    if (proxy) {
      if (auto proxy_opts = arrow::fs::S3ProxyOptions::FromUri(proxy->url);
          proxy_opts.ok()) {
        opts.proxy_options = proxy_opts.MoveValueUnsafe();
      } else if (warnings != nullptr) {
        warnings->push_back(
          fmt::format("`{}` is not usable for S3; running `from_loki_storage` "
                      "without a proxy",
                      proxy_key));
      }
    }
    auto stop_source = std::make_shared<arrow::StopSource>();
    auto io_ctx = arrow::io::IOContext{stop_source->token()};
    auto fs_res = arrow::fs::S3FileSystem::Make(opts, io_ctx);
    if (not fs_res.ok()) {
      return Err{fmt::format("failed to initialize S3 filesystem for `{}` ({})",
                             safe_url,
                             categorize_arrow_status(fs_res.status()))};
    }
    if (cache_dir) {
      TRY(local_handle->cache_fd, open_cache_dir_fd(*cache_dir));
    }
    auto clean_path = strip_trailing_slashes(std::move(path));
    auto identity
      = clean_path.empty()
          ? std::string{}
          : fmt::format("s3:scheme={}|endpoint={}|region={}|path={}",
                        opts.scheme, opts.endpoint_override, opts.region,
                        clean_path);
    return ArchiveStorage{StorageBackend::s3,     fs_res.MoveValueUnsafe(),
                          std::move(stop_source), std::move(local_handle),
                          std::move(clean_path),  std::move(identity)};
#else
    return Err{std::string{"S3 support is not enabled in this build"}};
#endif
  }
  if (scheme == "gs") {
    TRY(validate_storage_auth(StorageBackend::gcs, url, auth));
#ifdef TENZIR_LOKI_GCS
    auto path = std::string{};
    auto opts_res = arrow::fs::GcsOptions::FromUri(uri, &path);
    if (not opts_res.ok()) {
      return Err{fmt::format("invalid GCS archive URL `{}`: unsupported or "
                             "malformed GCS URI option",
                             safe_url)};
    }
    auto opts = opts_res.MoveValueUnsafe();
    if (not opts.retry_limit_seconds) {
      opts.retry_limit_seconds = default_gcs_retry_limit_s;
    }
    if (auth.anonymous) {
      opts.credentials = arrow::fs::GcsOptions::Anonymous().credentials;
    }
    auto stop_source = std::make_shared<arrow::StopSource>();
    auto io_ctx = arrow::io::IOContext{stop_source->token()};
    auto fs_res = arrow::fs::GcsFileSystem::Make(opts, io_ctx);
    if (not fs_res.ok()) {
      return Err{fmt::format("failed to initialize GCS filesystem for `{}` "
                             "({})",
                             safe_url,
                             categorize_arrow_status(fs_res.status()))};
    }
    if (cache_dir) {
      TRY(local_handle->cache_fd, open_cache_dir_fd(*cache_dir));
    }
    auto clean_path = strip_trailing_slashes(std::move(path));
    auto identity
      = clean_path.empty()
          ? std::string{}
          : fmt::format("gs:scheme={}|endpoint={}|path={}", opts.scheme,
                        opts.endpoint_override, clean_path);
    return ArchiveStorage{StorageBackend::gcs,    fs_res.MoveValueUnsafe(),
                          std::move(stop_source), std::move(local_handle),
                          std::move(clean_path),  std::move(identity)};
#else
    return Err{std::string{"Google Cloud Storage support is not enabled in "
                           "this build"}};
#endif
  }
  if (scheme == "az" or scheme == "abfs" or scheme == "abfss"
      or is_azure_https) {
    TRY(validate_storage_auth(StorageBackend::azure, url, auth));
#ifdef TENZIR_LOKI_AZURE
    auto path = std::string{};
    if (is_azure_https) {
      auto host = ascii_lower(uri.host());
      auto rewritten = std::string{};
      if (host.ends_with(".dfs.core.windows.net")) {
        // Arrow's `AzureOptions::FromUri` expects ADLS Gen2 DFS URIs in
        // `abfss://<container>@<account>.dfs.core.windows.net[/<path>]` form.
        auto path_str = uri.path();
        auto path_sv = std::string_view{path_str};
        while (not path_sv.empty() and path_sv.front() == '/') {
          path_sv.remove_prefix(1);
        }
        auto slash = path_sv.find('/');
        auto container = slash == std::string_view::npos
                           ? path_sv
                           : path_sv.substr(0, slash);
        auto rest = slash == std::string_view::npos ? std::string_view{}
                                                    : path_sv.substr(slash);
        auto query_pos = url.find('?');
        auto query = query_pos == std::string_view::npos
                       ? std::string_view{}
                       : url.substr(query_pos);
        if (container.empty()) {
          rewritten = fmt::format("abfss://{}{}", uri.host(), query);
        } else {
          rewritten = fmt::format("abfss://{}@{}{}{}", container, uri.host(),
                                  rest, query);
        }
      } else {
        auto colon_pos = url.find("://");
        rewritten = fmt::format("abfss{}", url.substr(colon_pos));
      }
      auto az_uri = arrow::util::Uri{};
      if (auto status = az_uri.Parse(rewritten); not status.ok()) {
        return Err{fmt::format("invalid Azure archive URL `{}`: malformed URI "
                               "syntax",
                               safe_url)};
      }
      uri = std::move(az_uri);
    }
    auto opts_res = arrow::fs::AzureOptions::FromUri(uri, &path);
    if (not opts_res.ok()) {
      return Err{fmt::format("invalid Azure archive URL `{}`: unsupported or "
                             "malformed Azure URI option",
                             safe_url)};
    }
    auto opts = opts_res.MoveValueUnsafe();
    if (not auth.azure_account_key.empty()) {
      auto st = opts.ConfigureAccountKeyCredential(auth.azure_account_key);
      if (not st.ok()) {
        return Err{std::string{"failed to configure Azure account key"}};
      }
    }
    if (auth.azure_auth) {
      auto cred = make_azure_token_credential(*auth.azure_auth);
      if (not cred) {
        return Err{std::string{"failed to configure Azure credentials"}};
      }
      if (auto st = opts.ConfigureCredential(std::move(*cred)); not st.ok()) {
        return Err{std::string{"failed to configure Azure credentials"}};
      }
    }
    auto stop_source = std::make_shared<arrow::StopSource>();
    auto io_ctx = arrow::io::IOContext{stop_source->token()};
    auto fs_res = arrow::fs::AzureFileSystem::Make(opts, io_ctx);
    if (not fs_res.ok()) {
      return Err{fmt::format("failed to initialize Azure filesystem for `{}` "
                             "({})",
                             safe_url,
                             categorize_arrow_status(fs_res.status()))};
    }
    if (cache_dir) {
      TRY(local_handle->cache_fd, open_cache_dir_fd(*cache_dir));
    }
    auto clean_path = strip_trailing_slashes(std::move(path));
    auto blob_url = opts.account_name.empty()
                      ? std::string{}
                      : opts.AccountBlobUrl(opts.account_name);
    auto dfs_url = opts.account_name.empty()
                     ? std::string{}
                     : opts.AccountDfsUrl(opts.account_name);
    auto identity = make_azure_storage_identity(
      opts.blob_storage_scheme, opts.blob_storage_authority, blob_url,
      opts.dfs_storage_scheme, opts.dfs_storage_authority, dfs_url,
      opts.account_name, clean_path);
    return ArchiveStorage{StorageBackend::azure,  fs_res.MoveValueUnsafe(),
                          std::move(stop_source), std::move(local_handle),
                          std::move(clean_path),  std::move(identity)};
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
  auto stop_cb = folly::CancellationCallback{
    token, [ss = stop_source_]() {
      if (ss) {
        ss->RequestStop(arrow::Status::Cancelled("cancelled"));
      }
    }};
  auto discovery = ArchiveDiscovery{};
  auto root_infos
    = wait_arrow_future(fs_->GetFileInfoAsync({root_path_}), token);
  if (not root_infos) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    return Err{fmt::format("failed to inspect Loki archive ({})",
                           root_infos.unwrap_err())};
  }
  if (root_infos.unwrap().empty()) {
    return Err{std::string{"failed to inspect Loki archive (object or path not "
                           "found)"}};
  }
  auto const& root_info = root_infos.unwrap().front();
  if (root_info.type() == arrow::fs::FileType::NotFound) {
    return Err{std::string{"failed to inspect Loki archive (object or path not "
                           "found)"}};
  }
  if (root_info.type() == arrow::fs::FileType::File) {
    discovery.single_file = true;
    auto [key, parsed] = parse_single_file_key(root_path_);
    discovery.direct_chunks.push_back(ChunkTask{
      .path = root_path_,
      .key = std::move(key),
      .parsed_key = std::move(parsed),
      .size = root_info.size(),
    });
    return discovery;
  }
  if (root_info.type() != arrow::fs::FileType::Directory) {
    return Err{std::string{"failed to inspect Loki archive (unsupported object "
                           "type)"}};
  }
  auto period_dirs = std::vector<arrow::fs::FileInfo>{};
  auto index_state_bytes = size_t{0};
  auto saw_delete_requests_dir = false;
  {
    auto index_root = join("index");
    auto index_sel = arrow::fs::FileSelector{};
    index_sel.base_dir = index_root;
    index_sel.allow_not_found = true;
    index_sel.recursive = false;
    auto index_entries_res = list_arrow_selector(
      *fs_, index_sel, token, max_dir_entries, max_listing_bytes);
    if (not index_entries_res) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      return Err{fmt::format("failed to list `index/` ({})",
                             index_entries_res.unwrap_err().message)};
    }
    for (auto const& entry : index_entries_res.unwrap().entries) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      auto name = base_name(entry.path());
      if (name == "delete_requests") {
        if (entry.type() == arrow::fs::FileType::Directory) {
          saw_delete_requests_dir = true;
        } else if (discover_deletes) {
          discovery.delete_requests_error
            = std::string{"`index/delete_requests` is not a directory"};
        }
        continue;
      }
      if (entry.type() != arrow::fs::FileType::Directory) {
        continue;
      }
      if (not is_safe_path_component(name)) {
        continue;
      }
      auto dir_cost
        = checked_add(sizeof(arrow::fs::FileInfo), entry.path().size());
      if (not dir_cost
          or *dir_cost
               > remaining_budget(max_listing_bytes, index_state_bytes)) {
        return Err{fmt::format("failed to list `index/` (object listing "
                               "exceeded maximum memory budget of {} bytes)",
                               max_listing_bytes)};
      }
      index_state_bytes += *dir_cost;
      period_dirs.push_back(entry);
    }
  }
  if (discover_deletes and saw_delete_requests_dir
      and not discovery.delete_requests_error) {
    auto dr_dir = join("index/delete_requests");
    auto dr_sel = arrow::fs::FileSelector{};
    dr_sel.base_dir = dr_dir;
    dr_sel.allow_not_found = false;
    dr_sel.recursive = false;
    auto dr_files = list_arrow_selector(*fs_, dr_sel, token, max_dir_entries,
                                        remaining_budget(max_listing_bytes,
                                                         index_state_bytes));
    if (not dr_files) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      discovery.delete_requests_error
        = fmt::format("failed to list `index/delete_requests` ({})",
                      dr_files.unwrap_err().message);
    } else {
      auto candidates = std::vector<std::pair<std::string, std::string>>{};
      for (auto const& f : dr_files.unwrap().entries) {
        auto name = base_name(f.path());
        if (not is_known_delete_requests_filename(name)) {
          continue;
        }
        if (f.type() != arrow::fs::FileType::File) {
          discovery.delete_requests_error = fmt::format(
            "`index/delete_requests/{}` is not a regular object", name);
          break;
        }
        candidates.emplace_back(std::string{name}, f.path());
      }
      finalize_delete_requests_candidates(candidates, discovery);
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
  std::ranges::sort(period_dirs, {}, &arrow::fs::FileInfo::path);
  auto min_ms = constraints.min_time_ms();
  auto max_ms = constraints.max_time_ms();
  auto saw_tsdb_files = false;
  auto saw_legacy_boltdb = false;
  auto pruned_period_indices = std::vector<size_t>{};
  auto inspect_period_dir
    = [&](arrow::fs::FileInfo const& period_dir,
          bool collect_files) -> Result<void, std::string> {
    auto period_name = std::string{base_name(period_dir.path())};
    auto psel = arrow::fs::FileSelector{};
    psel.base_dir = period_dir.path();
    psel.allow_not_found = true;
    psel.recursive = false;
    auto children_res = list_arrow_selector(
      *fs_, psel, token,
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
    for (auto const& child : children.entries) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (child.type() == arrow::fs::FileType::File) {
        auto fname = base_name(child.path());
        if (is_tsdb_filename(fname)) {
          saw_tsdb_files = true;
          if (collect_files) {
            TRY(push_index_file(DiscoveredIndexFile{
              .period = period_name,
              .default_tenant = {},
              .path = child.path(),
              .size = child.size(),
              .mtime_ns = to_mtime_ns(child),
            }));
          }
        } else if (is_legacy_boltdb_filename(fname)) {
          saw_legacy_boltdb = true;
        }
      } else if (child.type() == arrow::fs::FileType::Directory) {
        auto tenant = std::string{base_name(child.path())};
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
        auto tsel = arrow::fs::FileSelector{};
        tsel.base_dir = child.path();
        tsel.allow_not_found = true;
        tsel.recursive = false;
        auto live_entries
          = checked_add(discovery.index_files.size(), children.entries.size())
              .value_or(max_dir_entries);
        auto live_bytes = checked_add(index_state_bytes, children.bytes)
                            .value_or(max_listing_bytes);
        auto tfiles_res = list_arrow_selector(
          *fs_, tsel, token, remaining_budget(max_dir_entries, live_entries),
          remaining_budget(max_listing_bytes, live_bytes));
        if (not tfiles_res) {
          if (token.isCancellationRequested()) {
            return Err{std::string{"cancelled"}};
          }
          if (tfiles_res.unwrap_err().limit_exceeded) {
            return Err{fmt::format(
              "failed to list index tenant directory `{}/{}` ({})", period_name,
              tenant, tfiles_res.unwrap_err().message)};
          }
          discovery.warnings.push_back(
            fmt::format("failed to list index tenant directory `{}/{}` ({})",
                        period_name, tenant, tfiles_res.unwrap_err().message));
          continue;
        }
        for (auto const& f : tfiles_res.unwrap().entries) {
          if (f.type() != arrow::fs::FileType::File) {
            continue;
          }
          auto fname = base_name(f.path());
          if (is_tsdb_filename(fname)) {
            saw_tsdb_files = true;
            if (collect_files and allow_this_tenant) {
              TRY(push_index_file(DiscoveredIndexFile{
                .period = period_name,
                .default_tenant = tenant,
                .path = f.path(),
                .size = f.size(),
                .mtime_ns = to_mtime_ns(f),
              }));
            }
          } else if (is_legacy_boltdb_filename(fname)) {
            saw_legacy_boltdb = true;
          }
        }
      }
    }
    return {};
  };
  for (auto i = size_t{0}; i < period_dirs.size(); ++i) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto const& period_dir = period_dirs[i];
    auto period_name = base_name(period_dir.path());
    if (not include_all_periods
        and not period_table_overlaps(period_name, min_ms, max_ms)) {
      pruned_period_indices.push_back(i);
      continue;
    }
    TRY(inspect_period_dir(period_dir, /*collect_files=*/true));
  }
  if (not saw_tsdb_files and not saw_legacy_boltdb) {
    for (auto idx : pruned_period_indices) {
      TRY(inspect_period_dir(period_dirs[idx], /*collect_files=*/false));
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
  // Stream listing pages incrementally from `GetFileInfoGenerator`, pruning
  // non-matching objects on the fly and enforcing `max_direct_chunks` so large
  // indexless buckets cannot materialize unbounded FileInfo/ChunkTask vectors.
  auto all_sel = arrow::fs::FileSelector{};
  all_sel.base_dir = root_path_;
  all_sel.allow_not_found = true;
  all_sel.recursive = true;
  auto gen = fs_->GetFileInfoGenerator(all_sel);
  auto direct_task_bytes = size_t{0};
  auto const max_direct_task_bytes = max_listing_bytes;
  while (true) {
    if (token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    auto batch_res = wait_arrow_future(gen(), token);
    if (not batch_res) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      return Err{fmt::format("failed to list Loki chunk objects ({})",
                             batch_res.unwrap_err())};
    }
    auto batch = std::move(batch_res).unwrap();
    if (arrow::IsIterationEnd(batch)) {
      break;
    }
    for (auto const& obj : batch) {
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (obj.type() != arrow::fs::FileType::File) {
        continue;
      }
      auto rel_opt = relative_to(root_path_, obj.path());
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
      auto cost = sizeof(ChunkTask) + obj.path().size() + rel.size()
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
        .path = obj.path(),
        .key = std::string{rel},
        .parsed_key = std::move(parsed_key),
        .size = obj.size(),
      });
    }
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
  auto stop_cb = folly::CancellationCallback{
    token, [ss = stop_source_]() {
      if (ss) {
        ss->RequestStop(arrow::Status::Cancelled("cancelled"));
      }
    }};
  auto stream_res
    = wait_arrow_future_raw(fs_->OpenInputStreamAsync(path), token);
  if (not stream_res.ok()) {
    if (stream_res.status().IsCancelled() or token.isCancellationRequested()) {
      return Err{std::string{"cancelled"}};
    }
    return Err{fmt::format("failed to open `{}` ({})", base_name(path),
                           categorize_arrow_status(stream_res.status()))};
  }
  return read_arrow_stream_cancellable(*fs_, stream_res.MoveValueUnsafe(),
                                       base_name(path), max_bytes, token);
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
    auto stop_cb = folly::CancellationCallback{
      token, [ss = stop_source_]() {
        if (ss) {
          ss->RequestStop(arrow::Status::Cancelled("cancelled"));
        }
      }};
    auto full = join(rel);
    auto stream_res
      = wait_arrow_future_raw(fs_->OpenInputStreamAsync(full), token);
    if (not stream_res.ok()) {
      if (stream_res.status().IsCancelled()
          or token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
      if (is_not_found_status(stream_res.status())) {
        last_error = fmt::format("chunk `{}` not found", rel);
        continue;
      }
      return Err{fmt::format("failed to open `{}` ({})", rel,
                             categorize_arrow_status(stream_res.status()))};
    }
    TRY(auto out, read_arrow_stream_cancellable(
                    *fs_, stream_res.MoveValueUnsafe(), rel, max_bytes, token));
    preferred_key_style_->store(static_cast<int>(idx),
                                std::memory_order_relaxed);
    return ChunkReadResult{
      .physical_key = rel,
      .bytes = std::move(out),
    };
  }
  return Err{last_error.empty()
               ? fmt::format("chunk `{}` not found", format_chunk_key(key))
               : std::move(last_error)};
}

namespace {

auto fetch_remote_version_tag(arrow::fs::FileSystem& fs,
                              std::shared_ptr<arrow::StopSource> const& ss,
                              std::string const& path,
                              folly::CancellationToken const& token)
  -> Option<std::string> {
  if (token.isCancellationRequested()) {
    return None{};
  }
  auto stop_cb = folly::CancellationCallback{
    token, [ss]() {
      if (ss) {
        ss->RequestStop(arrow::Status::Cancelled("cancelled"));
      }
    }};
  auto file_res = wait_arrow_future_raw(fs.OpenInputFileAsync(path), token);
  if (not file_res.ok()) {
    return None{};
  }
  auto meta_res = file_res.MoveValueUnsafe()->ReadMetadata();
  if (not meta_res.ok() or not meta_res.ValueUnsafe()) {
    return None{};
  }
  auto const& kv = *meta_res.ValueUnsafe();
  auto parts = std::vector<std::string>{};
  for (int64_t i = 0; i < kv.size(); ++i) {
    auto key = ascii_lower(kv.key(i));
    auto const& val = kv.value(i);
    if (val.empty()) {
      continue;
    }
    if (key == "etag" or key == "version-id" or key == "versionid"
        or key == "generation" or key == "metageneration" or key == "md5hash"
        or key == "crc32c" or key == "content-md5") {
      parts.push_back(fmt::format("{}={}", key, val));
    }
  }
  if (parts.empty()) {
    return None{};
  }
  std::ranges::sort(parts);
  return fmt::format("{}", fmt::join(parts, "|"));
}

} // namespace

auto ArchiveStorage::read_index_object(
  DiscoveredIndexFile const& file, size_t max_bytes,
  std::vector<std::string>& warnings,
  folly::CancellationToken const& token) const
  -> Result<IndexReadResult, std::string> {
  if (token.isCancellationRequested()) {
    return Err{std::string{"cancelled"}};
  }
  auto cache_filename = Option<std::string>{};
  if (local_ and local_->cache_fd) {
    auto effective_file = file;
    if (effective_file.version_tag.empty() and backend_ != StorageBackend::local
        and fs_) {
      if (auto tag = fetch_remote_version_tag(*fs_, stop_source_,
                                              effective_file.path, token)) {
        effective_file.version_tag = std::move(*tag);
      }
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
    }
    if (auto hex = compute_index_cache_key(storage_identity_, effective_file)) {
      cache_filename = fmt::format("{}.tsdb", *hex);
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
  TRY(auto bytes, read_object(file.path, max_bytes, token));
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
  if (local_ and local_->cache_fd) {
    auto effective_file = file;
    if (effective_file.version_tag.empty() and backend_ != StorageBackend::local
        and fs_) {
      if (auto tag = fetch_remote_version_tag(*fs_, stop_source_,
                                              effective_file.path, token)) {
        effective_file.version_tag = std::move(*tag);
      }
      if (token.isCancellationRequested()) {
        return Err{std::string{"cancelled"}};
      }
    }
    if (auto hex = compute_index_cache_key(storage_identity_, effective_file)) {
      cache_filename = fmt::format("{}.tsdb", *hex);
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
  TRY(auto bytes, read_object(file.path, max_bytes, token));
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
