//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/object_store_operator.hpp"

#include "tenzir/arrow_memory_pool.hpp"
#include "tenzir/async/blocking_executor.hpp"
#include "tenzir/async/task.hpp"
#include "tenzir/chunk.hpp"
#include "tenzir/co_match.hpp"
#include "tenzir/counting_file.hpp"
#include "tenzir/detail/assert.hpp"
#include "tenzir/detail/narrow.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/fs_url_template.hpp"
#include "tenzir/glob.hpp"
#include "tenzir/nova/bitmap_iteration.hpp"
#include "tenzir/nova/eval.hpp"
#include "tenzir/nova/eval_util.hpp"
#include "tenzir/nova/materialize.hpp"
#include "tenzir/si_literals.hpp"
#include "tenzir/storage/detail/retry.hpp"
#include "tenzir/storage_diagnostics.hpp"
#include "tenzir/storage_uri.hpp"
#include "tenzir/table_slice.hpp"
#include "tenzir/tql2/eval.hpp"
#include "tenzir/tql2/set.hpp"
#include "tenzir/view3.hpp"

#include <arrow/array/array_primitive.h>
#include <arrow/io/file.h>
#include <arrow/util/bit_util.h>
#include <fmt/format.h>
#include <folly/CancellationToken.h>
#include <folly/coro/Collect.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/Sleep.h>
#include <sys/mman.h>
#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <ranges>
#include <set>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace tenzir {

using namespace si_literals;

namespace {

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

struct MmapRegion {
  void* addr = MAP_FAILED;
  size_t length = 0;

  MmapRegion(void* a, size_t n) noexcept : addr{a}, length{n} {
  }
  ~MmapRegion() {
    if (addr != MAP_FAILED and length > 0) {
      ::munmap(addr, length);
    }
  }
  MmapRegion(MmapRegion const&) = delete;
  auto operator=(MmapRegion const&) -> MmapRegion& = delete;
};

auto stat_mtime(struct stat const& st) -> time {
#if defined(__APPLE__)
  auto secs = std::chrono::seconds{st.st_mtimespec.tv_sec};
  auto nsecs = std::chrono::nanoseconds{st.st_mtimespec.tv_nsec};
#else
  auto secs = std::chrono::seconds{st.st_mtim.tv_sec};
  auto nsecs = std::chrono::nanoseconds{st.st_mtim.tv_nsec};
#endif
  return time{std::chrono::duration_cast<duration>(secs + nsecs)};
}

auto make_local_identity(struct stat const& st) -> LocalFileIdentity {
  return LocalFileIdentity{
    .dev = static_cast<uint64_t>(st.st_dev),
    .ino = static_cast<uint64_t>(st.st_ino),
    .size = S_ISREG(st.st_mode) ? int64_t{st.st_size} : int64_t{0},
    .mtime = stat_mtime(st),
  };
}

auto base_name_of(std::string_view path) -> std::string_view {
  while (path.size() > 1 and path.back() == '/') {
    path.remove_suffix(1);
  }
  auto pos = path.rfind('/');
  if (pos == std::string_view::npos) {
    return path;
  }
  return path.substr(pos + 1);
}

constexpr auto extract_root_path(glob const& glob_, std::string const& expanded)
  -> std::string {
  if (not glob_.empty()) {
    if (auto const* prefix = try_as<std::string>(glob_[0])) {
      if (glob_.size() == 1) {
        auto result = *prefix;
        if (expanded.ends_with('/') and not result.ends_with('/')) {
          result += '/';
        }
        return result;
      }
      auto const slash = prefix->rfind('/');
      if (slash != std::string::npos) {
        return prefix->substr(0, slash + 1);
      }
    }
  }
  return "/";
}

auto copy_local_file(std::string const& source, std::string const& target)
  -> Result<void, BackendError> {
  auto src = UniqueFd{::open(source.c_str(), O_RDONLY | O_CLOEXEC)};
  if (not src) {
    return Err{BackendError{.message = std::strerror(errno)}};
  }
  struct stat st{};
  if (::fstat(src.get(), &st) != 0) {
    return Err{BackendError{.message = std::strerror(errno)}};
  }
  auto const mode = static_cast<mode_t>(st.st_mode & 0777);
  auto dst = UniqueFd{
    ::open(target.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC,
           mode == 0 ? 0666 : mode),
  };
  if (not dst) {
    return Err{BackendError{.message = std::strerror(errno)}};
  }
  auto buf = std::vector<std::byte>(64_Ki);
  while (true) {
    auto n = ::read(src.get(), buf.data(), buf.size());
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return Err{BackendError{.message = std::strerror(errno)}};
    }
    if (n == 0) {
      break;
    }
    auto written = ssize_t{0};
    while (written < n) {
      auto w = ::write(dst.get(), buf.data() + written,
                       static_cast<size_t>(n - written));
      if (w < 0) {
        if (errno == EINTR) {
          continue;
        }
        return Err{BackendError{.message = std::strerror(errno)}};
      }
      written += w;
    }
  }
  auto raw_dst = dst.release();
  if (::close(raw_dst) != 0) {
    return Err{BackendError{.message = std::strerror(errno)}};
  }
  return {};
}

auto row_count(table_slice const& input) -> uint64_t {
  return input.rows();
}

auto row_count(nova::Events const& input) -> uint64_t {
  return input.active_count();
}

struct SeenTagEntry {
  std::string path;
  Option<time> mtime;
  int64_t size = 0;
  std::string tag;

  friend auto inspect(auto& f, SeenTagEntry& x) -> bool {
    return f.object(x).fields(f.field("path", x.path),
                              f.field("mtime", x.mtime),
                              f.field("size", x.size), f.field("tag", x.tag));
  }
};

} // namespace

namespace detail {

/// Clean POSIX sequential reader supporting `offset` and optional `mmap`.
class LocalFileReader {
public:
  static auto open(std::string const& path, int64_t offset, bool use_mmap)
    -> Result<std::shared_ptr<LocalFileReader>, BackendError> {
    if (offset < 0) {
      return Err{BackendError{.message = "negative file read offset"}};
    }
    // Open with O_NONBLOCK so a FIFO with no writer (e.g., TOCTOU swap or
    // explicit path) never blocks a BlockingExecutor worker indefinitely.
    auto fd = UniqueFd{::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC)};
    if (not fd) {
      return Err{BackendError{.message = std::strerror(errno)}};
    }
    struct stat st{};
    if (::fstat(fd.get(), &st) != 0) {
      return Err{BackendError{.message = std::strerror(errno)}};
    }
    if (S_ISDIR(st.st_mode)) {
      return Err{BackendError{.message = std::strerror(EISDIR)}};
    }
    if (S_ISFIFO(st.st_mode) or S_ISSOCK(st.st_mode)) {
      return Err{BackendError{
        .message = "special files such as FIFOs and sockets are not supported",
      }};
    }
    if (not S_ISREG(st.st_mode)) {
      auto const flags = ::fcntl(fd.get(), F_GETFL);
      if (flags != -1 and (flags & O_NONBLOCK) != 0) {
        std::ignore = ::fcntl(fd.get(), F_SETFL, flags & ~O_NONBLOCK);
      }
    }
    auto size_hint = Option<uint64_t>{None{}};
    auto identity = Option<LocalFileIdentity>{None{}};
    if (S_ISREG(st.st_mode)) {
      identity = make_local_identity(st);
      auto const file_size
        = st.st_size >= 0 ? static_cast<uint64_t>(st.st_size) : uint64_t{0};
      auto const start = static_cast<uint64_t>(offset);
      size_hint = start < file_size ? file_size - start : uint64_t{0};
      if (use_mmap and file_size > 0 and start < file_size) {
        auto* addr = ::mmap(nullptr, static_cast<size_t>(file_size), PROT_READ,
                            MAP_PRIVATE, fd.get(), 0);
        if (addr != MAP_FAILED) {
          auto region = Arc<MmapRegion const>{std::in_place, addr,
                                              static_cast<size_t>(file_size)};
          return std::make_shared<LocalFileReader>(
            std::move(region), static_cast<size_t>(start), identity);
        }
        // Fall back to regular POSIX read for non-mappable files.
      }
    }
    if (offset > 0) {
      if (::lseek(fd.get(), static_cast<off_t>(offset), SEEK_SET)
          == static_cast<off_t>(-1)) {
        return Err{BackendError{.message = std::strerror(errno)}};
      }
    }
    return std::make_shared<LocalFileReader>(std::move(fd), size_hint,
                                             identity);
  }

  LocalFileReader(UniqueFd fd, Option<uint64_t> size_hint,
                  Option<LocalFileIdentity> identity)
    : fd_{std::move(fd)}, size_hint_{size_hint}, identity_{identity} {
  }

  LocalFileReader(Option<Arc<MmapRegion const>> mapping, size_t offset,
                  Option<LocalFileIdentity> identity)
    : mapping_{std::move(mapping)},
      mmap_offset_{offset},
      identity_{identity},
      is_mmap_{true} {
  }

  auto identity() const noexcept -> Option<LocalFileIdentity> {
    return identity_;
  }

  auto read(size_t max_bytes) -> Result<chunk_ptr, BackendError> {
    if (max_bytes == 0) {
      return chunk::make_empty();
    }
    if (is_mmap_) {
      if (not mapping_ or mmap_offset_ >= (*mapping_)->length) {
        return chunk::make_empty();
      }
      auto const avail = (*mapping_)->length - mmap_offset_;
      auto const count = std::min(max_bytes, avail);
      auto const* ptr
        = static_cast<std::byte const*>((*mapping_)->addr) + mmap_offset_;
      mmap_offset_ += count;
      auto keep = *mapping_;
      return chunk::make(ptr, count, [keep = std::move(keep)]() noexcept {});
    }
    // Use `size_hint_` purely as an allocation-sizing hint to avoid 10 MiB
    // buffers for small regular files. Always confirm EOF via `::read() == 0`
    // (falling back to a 64 KiB probe buffer once the hint reaches 0, e.g. for
    // concurrently appended files or 0-size pseudo-files like `/proc/...`).
    constexpr auto fallback_chunk_cap = size_t{64_Ki};
    constexpr auto stream_chunk_cap = size_t{256_Ki};
    auto to_read = size_t{0};
    if (size_hint_) {
      to_read
        = *size_hint_ > 0
            ? static_cast<size_t>(std::min<uint64_t>(max_bytes, *size_hint_))
            : std::min(max_bytes, fallback_chunk_cap);
    } else {
      to_read = std::min(max_bytes, stream_chunk_cap);
    }
    auto buffer = std::make_unique_for_overwrite<std::byte[]>(to_read);
    auto total = size_t{0};
    while (total < to_read) {
      auto n = ::read(fd_.get(), buffer.get() + total, to_read - total);
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        return Err{BackendError{.message = std::strerror(errno)}};
      }
      if (n == 0) {
        break;
      }
      total += static_cast<size_t>(n);
    }
    if (total == 0) {
      if (size_hint_) {
        size_hint_ = 0;
      }
      struct stat eof_st{};
      if (::fstat(fd_.get(), &eof_st) == 0 and S_ISREG(eof_st.st_mode)) {
        identity_ = make_local_identity(eof_st);
      }
      return chunk::make_empty();
    }
    if (size_hint_) {
      *size_hint_ -= std::min(*size_hint_, uint64_t{total});
    }
    if (total == to_read) {
      auto* raw = buffer.get();
      auto owner = std::shared_ptr<std::byte[]>(std::move(buffer));
      return chunk::make(raw, total, [owner = std::move(owner)]() noexcept {});
    }
    // Short read (e.g. pipe, appended tail, or truncation): copy into an
    // exact-sized buffer so callers never retain unused over-allocated capacity.
    auto exact = std::make_unique_for_overwrite<std::byte[]>(total);
    std::memcpy(exact.get(), buffer.get(), total);
    auto* raw = exact.get();
    auto owner = std::shared_ptr<std::byte[]>(std::move(exact));
    return chunk::make(raw, total, [owner = std::move(owner)]() noexcept {});
  }

private:
  UniqueFd fd_;
  Option<uint64_t> size_hint_;
  Option<Arc<MmapRegion const>> mapping_;
  size_t mmap_offset_ = 0;
  Option<LocalFileIdentity> identity_;
  bool is_mmap_ = false;
};

auto open_local_file_reader(std::string const& path, int64_t offset,
                            bool use_mmap)
  -> Result<std::shared_ptr<LocalFileReader>, BackendError> {
  return LocalFileReader::open(path, offset, use_mmap);
}

auto read_local_file_chunk(LocalFileReader& reader, size_t max_bytes)
  -> Result<chunk_ptr, BackendError> {
  return reader.read(max_bytes);
}

/// Clean POSIX direct writer preserving live-visible writes and `append=true`.
class LocalFileWriter {
public:
  static auto open(std::string const& path, bool append)
    -> Result<std::shared_ptr<LocalFileWriter>, BackendError> {
    auto flags = O_WRONLY | O_CREAT | O_CLOEXEC | (append ? O_APPEND : O_TRUNC);
    auto fd = UniqueFd{::open(path.c_str(), flags, 0666)};
    if (not fd) {
      return Err{BackendError{.message = std::strerror(errno)}};
    }
    return std::make_shared<LocalFileWriter>(std::move(fd));
  }

  explicit LocalFileWriter(UniqueFd fd) : fd_{std::move(fd)} {
  }

  auto write(chunk_ptr const& chunk) -> Result<void, BackendError> {
    if (not chunk or chunk->size() == 0) {
      return {};
    }
    auto const* data = chunk->data();
    auto remaining = chunk->size();
    while (remaining > 0) {
      auto n = ::write(fd_.get(), data, remaining);
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        return Err{BackendError{.message = std::strerror(errno)}};
      }
      data += n;
      remaining -= static_cast<size_t>(n);
    }
    return {};
  }

  auto flush() -> Result<void, BackendError> {
    if (not fd_) {
      return {};
    }
    if (::fsync(fd_.get()) != 0) {
      auto const err = errno;
      if (err != EINVAL and err != EROFS and err != EOPNOTSUPP) {
        return Err{BackendError{.message = std::strerror(err)}};
      }
    }
    return {};
  }

  auto close() -> Result<void, BackendError> {
    if (not fd_) {
      return {};
    }
    auto raw = fd_.release();
    if (::close(raw) != 0) {
      return Err{BackendError{.message = std::strerror(errno)}};
    }
    return {};
  }

private:
  UniqueFd fd_;
};

} // namespace detail

// =============================================================================
// FromObjectStoreOperator
// =============================================================================

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::start(JobId job, OpCtx& ctx)
  -> Task<void> {
  job_ = job;
  transport_bytes_in_ = ctx.make_meter(MeterKind::transport_bytes_in);
  auto target = co_await open_target(ctx);
  if (not target) {
    co_return;
  }
  auto const& path = match(
    *target,
    [](LocalSourceTarget const& local) -> std::string const& {
      return local.path;
    },
    [](CloudSourceTarget const& cloud) -> std::string const& {
      return cloud.path;
    });
  glob_ = parse_glob(path);
  root_path_ = extract_root_path(glob_, path);
  target_ = std::move(*target);
  bytes_read_counter_
    = ctx.make_counter(MetricsLabel{"operator", "from_object_store"},
                       MetricsDirection::read, MetricsVisibility::external_,
                       MetricsUnit::bytes);
  events_read_counter_
    = ctx.make_counter(MetricsLabel{"operator", "from_object_store"},
                       MetricsDirection::read, MetricsVisibility::external_,
                       MetricsUnit::events);
  // Hand over files as a whole if the subpipeline accepts them.
  if constexpr (std::same_as<Output, nova::Events>) {
    auto ndh = null_diagnostic_handler{};
    auto output = base_args_.pipe.inner.infer_type(tag_v<FileHandle>,
                                                   base_ctx{ndh, ctx.reg()});
    file_handles_ = output.is_success() and output->is<nova::Events>();
  }
  co_await restore(ctx);
  auto ndh = null_diagnostic_handler{};
  co_await cleanup_files(base_ctx{ndh, ctx.reg()});
  resume_job(ctx);
  if (base_args_.watch or not scan_complete_) {
    spawn_scan_task(ctx);
  }
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::await_task(diagnostic_handler&) const
  -> Task<Any> {
  co_return co_await results_->dequeue();
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::process_task(Any result, Push<Output>&,
                                                   OpCtx& ctx) -> Task<void> {
  auto msg = std::move(result).as<AwaitResult>();
  co_await co_match(
    msg,
    [this, &ctx](ScanComplete& scan) -> Task<void> {
      for (auto& file : scan.files) {
        if (not owns(file.path)) {
          continue;
        }
        auto seen = SeenFile{file};
        auto inserted = current_.emplace(seen).second;
        auto already_seen = previous_.contains(seen);
        if (not already_seen and seen.tag) {
          // Legacy v0 checkpoints deserialize `previous_` entries with
          // `tag = None`. Match unchanged `(path, mtime, size)` once so watch
          // mode does not re-emit already-completed files after upgrade;
          // `current_` stores the live tagged entry and replaces `previous_`
          // when this scan finishes.
          already_seen = previous_.contains(
            SeenFile{seen.path, seen.mtime, seen.size, None{}});
        }
        if (not inserted or already_seen) {
          continue;
        }
        pending_.push_back(TrackedFile{
          .path = std::move(file.path),
          .mtime = file.mtime,
          .size = file.size,
          .tag = std::move(file.tag),
        });
      }
      scan_complete_ = true;
      // NOTE: `previous_` can grow without bounds if neither `rename` nor
      // `remove` are used with `watch`.
      std::swap(previous_, current_);
      current_.clear();
      if (not processing_) {
        start_next_job(ctx);
      }
      co_return;
    },
    [this, &ctx](FileOpen& open) -> Task<void> {
      if (not is_current_file(open.file_id)) {
        co_return;
      }
      auto& file_state = *processing_;
      if (open.stream.is_err()) {
        auto sev = is_globbing() ? severity::warning : severity::error;
        emit_backend_error(fmt::format("failed to open `{}`",
                                       file_state.file.path),
                           open.stream.unwrap_err(),
                           base_args_.url.get_location(), ctx.dh(), sev);
        skip_job(ctx);
        co_return;
      }
      file_state.stream = std::move(open.stream).unwrap();
      if (auto const* remote
          = try_as<std::shared_ptr<storage::AsyncObjectReader>>(
            *file_state.stream)) {
        auto const& info = (*remote)->info();
        file_state.file.tag = info.tag;
        file_state.file.size = detail::narrow<int64_t>(info.size);
        if (info.last_modified) {
          file_state.file.mtime = info.last_modified;
        }
      } else if (auto const* local
                 = try_as<std::shared_ptr<detail::LocalFileReader>>(
                   *file_state.stream)) {
        file_state.local_identity = (*local)->identity();
      }
      co_await spawn_job_sub(ctx);
      enqueue_read(ctx);
    },
    [this, &ctx](ReadProgress& read) -> Task<void> {
      auto sub = ctx.get_sub(read.file_id);
      if (not sub) {
        co_return;
      }
      auto& pipe = as<SubHandle<chunk_ptr>>(*sub);
      if (not is_current_file(read.file_id)) {
        co_return;
      }
      auto& file_state = *processing_;
      if (read.result.is_err()) {
        auto sev = is_globbing() ? severity::warning : severity::error;
        emit_backend_error(fmt::format("failed to read from `{}`",
                                       file_state.file.path),
                           read.result.unwrap_err(),
                           base_args_.url.get_location(), ctx.dh(), sev);
        co_await pipe.close();
        co_return;
      }
      auto chunk = std::move(read.result).unwrap();
      if (not chunk or chunk->size() == 0) {
        if (file_state.stream) {
          if (auto const* local
              = try_as<std::shared_ptr<detail::LocalFileReader>>(
                *file_state.stream)) {
            file_state.local_identity = (*local)->identity();
          }
        }
        file_state.read_ok = true;
        co_await pipe.close();
        co_return;
      }
      auto const bytes = chunk->size();
      auto push_result = co_await pipe.push(std::move(chunk));
      if (not push_result) {
        // Downstream stopped early (e.g. `head`); do not mark as fully read.
        co_await pipe.close();
        co_return;
      }
      bytes_read_counter_.add(bytes);
      transport_bytes_in_.add(detail::narrow<uint64_t>(bytes));
      file_state.file.offset += detail::narrow<int64_t>(bytes);
      enqueue_read(ctx);
    },
    [this, &ctx](HandleOpen& open) -> Task<void> {
      if (not is_current_file(open.file_id)) {
        co_return;
      }
      if (open.handle.is_err()) {
        auto sev = is_globbing() ? severity::warning : severity::error;
        emit_backend_error(fmt::format("failed to open `{}`",
                                       processing_->file.path),
                           open.handle.unwrap_err(),
                           base_args_.url.get_location(), ctx.dh(), sev);
        skip_job(ctx);
        co_return;
      }
      auto handle = std::move(open.handle).unwrap();
      processing_->file.mtime = handle.mtime;
      processing_->file.size = handle.size;
      processing_->file.tag = handle.tag;
      processing_->local_identity = open.local_identity;
      processing_->read_ok = true;
      auto& pipe = as<SubHandle<FileHandle>>(co_await spawn_job_sub(ctx));
      std::ignore = co_await pipe.push(std::move(handle));
      co_await pipe.close();
    },
    [this, &ctx](SubFinished& sub) -> Task<void> {
      if (not is_current_file(sub.file_id)) {
        co_return;
      }
      auto const should_cleanup = sub.sub_ok and processing_->read_ok;
      auto entry = CleanupEntry{
        .path = std::move(processing_->file.path),
        .tag = std::move(processing_->file.tag),
        .local = std::move(processing_->local_identity),
      };
      processing_.reset();
      start_next_job(ctx);
      if (not should_cleanup) {
        co_return;
      }
      if (ctx.checkpoint_settings()) {
        cleanup_pending_.push_back(std::move(entry));
      } else {
        co_await cleanup_file(std::move(entry), ctx);
      }
    });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::process_sub(SubKeyView key, Output slice,
                                                  Push<Output>& push,
                                                  OpCtx& ctx) -> Task<void> {
  TENZIR_UNUSED(key, ctx);
  auto const rows = [&] {
    if constexpr (std::same_as<Output, nova::Events>) {
      return slice.active_count();
    } else {
      return slice.rows();
    }
  }();
  co_await push(std::move(slice));
  events_read_counter_.add(rows);
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::finish_sub(SubKeyView key, Push<Output>&,
                                                 OpCtx&) -> Task<void> {
  results_->force_enqueue(
    SubFinished{.file_id = as<uint64_t>(key), .sub_ok = true});
  co_return;
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::finish_sub(SubKeyView key, failure,
                                                 Push<Output>&, OpCtx&)
  -> Task<void> {
  results_->force_enqueue(
    SubFinished{.file_id = as<uint64_t>(key), .sub_ok = false});
  co_return;
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::finalize(Push<Output>&, OpCtx& ctx)
  -> Task<FinalizeBehavior> {
  co_await cleanup_files(ctx);
  co_return FinalizeBehavior::done;
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::state() -> OperatorState {
  if (base_args_.watch) {
    return OperatorState::normal;
  }
  if (not scan_complete_) {
    return OperatorState::normal;
  }
  if (not pending_.empty()) {
    return OperatorState::normal;
  }
  if (processing_) {
    return OperatorState::normal;
  }
  return OperatorState::done;
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::snapshot(Serde& serde) -> void {
  // Keep the leading positional fields byte-for-byte compatible with legacy
  // `FromArrowFsOperator` snapshots (`TrackedFile` without `tag`,
  // `cleanup_pending_` as `std::vector<std::string>`, `SeenFile` without
  // `tag`). New metadata is encoded in an explicit trailing versioned block
  // read only when unread bytes remain.
  serde("scan_complete_", scan_complete_);
  serde("pending_", pending_);
  serde("processing_", processing_);
  serde("next_file_id_", next_file_id_);
  auto legacy_cleanup_paths = std::vector<std::string>{};
  if (not serde.is_loading()) {
    legacy_cleanup_paths.reserve(cleanup_pending_.size());
    for (auto const& entry : cleanup_pending_) {
      legacy_cleanup_paths.push_back(entry.path);
    }
  }
  serde("cleanup_pending_", legacy_cleanup_paths);
  if (serde.is_loading()) {
    cleanup_pending_.clear();
    cleanup_pending_.reserve(legacy_cleanup_paths.size());
    for (auto& path : legacy_cleanup_paths) {
      cleanup_pending_.push_back(CleanupEntry{.path = std::move(path)});
    }
  }
  serde("previous_", previous_);
  auto ext_version = uint32_t{1};
  if (not serde.trailing_version("ext_version", ext_version)) {
    return;
  }
  TENZIR_ASSERT(ext_version == 1);
  auto pending_tags = std::vector<Option<std::string>>{};
  auto processing_tag = Option<std::string>{None{}};
  auto previous_tags = std::vector<SeenTagEntry>{};
  auto cleanup_entries = std::vector<CleanupEntry>{};
  if (not serde.is_loading()) {
    pending_tags.reserve(pending_.size());
    for (auto const& file : pending_) {
      pending_tags.push_back(
        file.tag ? Option<std::string>{std::string{file.tag->value()}}
                 : None{});
    }
    if (processing_ and processing_->file.tag) {
      processing_tag = std::string{processing_->file.tag->value()};
    }
    previous_tags.reserve(previous_.size());
    for (auto const& file : previous_) {
      if (file.tag) {
        previous_tags.push_back(SeenTagEntry{
          .path = file.path,
          .mtime = file.mtime,
          .size = file.size,
          .tag = std::string{file.tag->value()},
        });
      }
    }
    cleanup_entries = cleanup_pending_;
  }
  serde("pending_tags_", pending_tags);
  serde("processing_tag_", processing_tag);
  serde("previous_tags_", previous_tags);
  serde("cleanup_entries_", cleanup_entries);
  if (serde.is_loading()) {
    if (pending_tags.size() == pending_.size()) {
      for (auto i = size_t{0}; i < pending_.size(); ++i) {
        if (pending_tags[i]) {
          pending_[i].tag = storage::Tag{std::move(*pending_tags[i])};
        }
      }
    }
    if (processing_ and processing_tag) {
      processing_->file.tag = storage::Tag{std::move(*processing_tag)};
    }
    if (not previous_tags.empty()) {
      auto tags_by_key = std::unordered_map<SeenFile, std::vector<std::string>,
                                            SeenFileHasher>{};
      tags_by_key.reserve(previous_tags.size());
      for (auto& st : previous_tags) {
        auto key = SeenFile{std::move(st.path), st.mtime, st.size, None{}};
        tags_by_key[std::move(key)].push_back(std::move(st.tag));
      }
      auto rebuilt = SeenFileSet{};
      rebuilt.reserve(std::max(previous_.size(), previous_tags.size()));
      for (auto entry : previous_) {
        if (auto it = tags_by_key.find(entry);
            it != tags_by_key.end() and not it->second.empty()) {
          for (auto& tag : it->second) {
            auto tagged = entry;
            tagged.tag = storage::Tag{std::move(tag)};
            rebuilt.insert(std::move(tagged));
          }
          it->second.clear();
        } else {
          rebuilt.insert(std::move(entry));
        }
      }
      previous_ = std::move(rebuilt);
    }
    if (not cleanup_entries.empty()) {
      cleanup_pending_ = std::move(cleanup_entries);
    }
  }
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::stat_path(std::string const& path) const
  -> Task<Result<Option<DiscoveredObject>, BackendError>> {
  TENZIR_ASSERT(target_);
  auto token = co_await folly::coro::co_current_cancellation_token;
  co_return co_await co_match(
    *target_,
    [&](LocalSourceTarget const&)
      -> Task<Result<Option<DiscoveredObject>, BackendError>> {
      co_return co_await spawn_blocking(
        [path]() -> Result<Option<DiscoveredObject>, BackendError> {
          struct stat st{};
          if (::stat(path.c_str(), &st) != 0) {
            if (errno == ENOENT or errno == ENOTDIR) {
              return Option<DiscoveredObject>{None{}};
            }
            return Err{BackendError{.message = std::strerror(errno)}};
          }
          if (S_ISDIR(st.st_mode)) {
            return Option<DiscoveredObject>{None{}};
          }
          return Option<DiscoveredObject>{DiscoveredObject{
            .path = path,
            .mtime = stat_mtime(st),
            .size = S_ISREG(st.st_mode) ? int64_t{st.st_size} : int64_t{0},
            .tag = None{},
          }};
        });
    },
    [&](CloudSourceTarget const& cloud)
      -> Task<Result<Option<DiscoveredObject>, BackendError>> {
      auto [bucket, key] = split_bucket_and_key(path);
      if (bucket.empty() or key.empty()) {
        co_return Option<DiscoveredObject>{None{}};
      }
      auto store
        = storage::AsyncObjectStore{cloud.client->bucket(bucket), cloud.retry};
      auto headed
        = co_await store.head(key, storage::CallOptions{.cancel_token = token});
      if (headed.is_err()) {
        auto err = std::move(headed).unwrap_err();
        if (err.kind == storage::ErrorKind::not_found
            or err.kind == storage::ErrorKind::bucket_not_found) {
          co_return Option<DiscoveredObject>{None{}};
        }
        co_return Err{BackendError{
          .message = err.format(),
          .storage_error = std::move(err),
        }};
      }
      auto info = std::move(headed).unwrap();
      co_return Option<DiscoveredObject>{DiscoveredObject{
        .path = join_bucket_and_key(bucket, info.key),
        .mtime = info.last_modified,
        .size = detail::narrow<int64_t>(info.size),
        .tag = std::move(info.tag),
      }};
    });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::open_stream_at(
  std::string const& path, int64_t offset, Option<storage::Tag> if_match) const
  -> Task<Result<SourceStream, BackendError>> {
  TENZIR_ASSERT(target_);
  auto token = co_await folly::coro::co_current_cancellation_token;
  co_return co_await co_match(
    *target_,
    [&](LocalSourceTarget const& local)
      -> Task<Result<SourceStream, BackendError>> {
      co_return co_await spawn_blocking(
        [path, offset,
         use_mmap = local.mmap]() -> Result<SourceStream, BackendError> {
          auto reader = detail::LocalFileReader::open(path, offset, use_mmap);
          if (reader.is_err()) {
            return Err{std::move(reader).unwrap_err()};
          }
          return SourceStream{std::move(reader).unwrap()};
        });
    },
    [&](CloudSourceTarget const& cloud)
      -> Task<Result<SourceStream, BackendError>> {
      auto [bucket, key] = split_bucket_and_key(path);
      auto store
        = storage::AsyncObjectStore{cloud.client->bucket(bucket), cloud.retry};
      auto read_opts = storage::ReadOptions{
        .offset = detail::narrow<uint64_t>(offset),
        .if_match = std::move(if_match),
        .retry = cloud.retry,
      };
      auto reader = co_await store.open_read(
        key, std::move(read_opts), storage::CallOptions{.cancel_token = token});
      if (reader.is_err()) {
        auto err = std::move(reader).unwrap_err();
        co_return Err{BackendError{
          .message = err.format(),
          .storage_error = std::move(err),
        }};
      }
      co_return SourceStream{
        std::make_shared<storage::AsyncObjectReader>(
          std::move(reader).unwrap()),
      };
    });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::remove_path(CleanupEntry const& entry,
                                                  diagnostic_handler& dh) const
  -> Task<void> {
  TENZIR_ASSERT(target_);
  auto token = co_await folly::coro::co_current_cancellation_token;
  co_await co_match(
    *target_,
    [&](LocalSourceTarget const&) -> Task<void> {
      enum class Outcome { removed, modified, error };
      auto res
        = co_await spawn_blocking([entry]() -> std::pair<Outcome, std::string> {
            if (entry.local) {
              struct stat st{};
              if (::stat(entry.path.c_str(), &st) != 0) {
                if (errno == ENOENT) {
                  return {Outcome::removed, {}};
                }
                return {Outcome::error, std::strerror(errno)};
              }
              if (make_local_identity(st) != *entry.local) {
                return {Outcome::modified, {}};
              }
            }
            if (::unlink(entry.path.c_str()) != 0) {
              if (errno == ENOENT) {
                return {Outcome::removed, {}};
              }
              return {Outcome::error, std::strerror(errno)};
            }
            return {Outcome::removed, {}};
          });
      if (res.first == Outcome::modified) {
        diagnostic::warning("skipping deletion of `{}` because the file was "
                            "modified after reading",
                            entry.path)
          .primary(base_args_.url.get_location())
          .emit(dh);
      } else if (res.first == Outcome::error) {
        diagnostic::warning("failed to delete `{}`", entry.path)
          .primary(base_args_.url.get_location())
          .note("{}", res.second)
          .emit(dh);
      }
    },
    [&](CloudSourceTarget const& cloud) -> Task<void> {
      auto [bucket, key] = split_bucket_and_key(entry.path);
      auto store
        = storage::AsyncObjectStore{cloud.client->bucket(bucket), cloud.retry};
      auto call_opts = storage::CallOptions{.cancel_token = token};
      if (entry.tag) {
        auto headed = co_await store.head(key, call_opts);
        if (headed.is_err()) {
          auto const& err = headed.unwrap_err();
          if (err.kind == storage::ErrorKind::not_found) {
            co_return;
          }
          emit_storage_error(
            fmt::format("failed to verify `{}` before deletion", entry.path),
            err, dh, severity::warning);
          co_return;
        }
        auto const& live_tag = headed.unwrap().tag;
        if (live_tag and *live_tag != *entry.tag) {
          diagnostic::warning("skipping deletion of `{}` because the object "
                              "was modified after reading",
                              entry.path)
            .emit(dh);
          co_return;
        }
      }
      auto removed = co_await store.remove(key, call_opts);
      if (removed.is_err()) {
        emit_storage_error(fmt::format("failed to delete `{}`", entry.path),
                           removed.unwrap_err(), dh, severity::warning);
      }
    });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::move_path(CleanupEntry const& entry,
                                                std::string const& target,
                                                diagnostic_handler& dh) const
  -> Task<Result<void, BackendError>> {
  TENZIR_ASSERT(target_);
  auto token = co_await folly::coro::co_current_cancellation_token;
  co_return co_await co_match(
    *target_,
    [&](LocalSourceTarget const&) -> Task<Result<void, BackendError>> {
      if (entry.path == target) {
        co_return {};
      }
      enum class Outcome { moved, modified, error };
      auto res = co_await spawn_blocking(
        [entry, target]() -> std::pair<Outcome, std::string> {
          if (entry.local) {
            struct stat st{};
            if (::stat(entry.path.c_str(), &st) != 0) {
              return {Outcome::error, std::strerror(errno)};
            }
            if (make_local_identity(st) != *entry.local) {
              return {Outcome::modified, {}};
            }
          }
          auto parent = std::filesystem::path{target}.parent_path();
          if (not parent.empty() and parent != ".") {
            auto ec = std::error_code{};
            std::filesystem::create_directories(parent, ec);
            if (ec) {
              return {Outcome::error, ec.message()};
            }
          }
          auto ec = std::error_code{};
          std::filesystem::rename(entry.path, target, ec);
          if (not ec) {
            return {Outcome::moved, {}};
          }
          if (ec == std::errc::cross_device_link) {
            auto copied = copy_local_file(entry.path, target);
            if (copied.is_err()) {
              return {Outcome::error, copied.unwrap_err().message};
            }
            if (entry.local) {
              struct stat st{};
              if (::stat(entry.path.c_str(), &st) != 0
                  or make_local_identity(st) != *entry.local) {
                return {Outcome::modified, {}};
              }
            }
            if (::unlink(entry.path.c_str()) != 0) {
              return {Outcome::error, std::strerror(errno)};
            }
            return {Outcome::moved, {}};
          }
          return {Outcome::error, ec.message()};
        });
      if (res.first == Outcome::modified) {
        diagnostic::warning("skipping rename of `{}` because the file was "
                            "modified after reading",
                            entry.path)
          .primary(base_args_.url.get_location())
          .emit(dh);
        co_return {};
      }
      if (res.first == Outcome::error) {
        co_return Err{BackendError{.message = std::move(res.second)}};
      }
      co_return {};
    },
    [&](CloudSourceTarget const& cloud) -> Task<Result<void, BackendError>> {
      auto clean_target = std::string_view{target};
      // Strip at most a single leading `/` (e.g. `rename=(p =>
      // f"/archive/{p}")`) without aliasing object keys that genuinely start
      // with `/`.
      if (not clean_target.empty() and clean_target.front() == '/') {
        clean_target.remove_prefix(1);
      }
      auto [src_bucket, src_key] = split_bucket_and_key(entry.path);
      auto [dst_bucket, dst_key] = split_bucket_and_key(clean_target);
      if (src_bucket.empty() or src_key.empty() or dst_bucket.empty()
          or dst_key.empty()) {
        co_return Err{BackendError{
          .message = "rename target must include both bucket and key",
        }};
      }
      if (src_bucket == dst_bucket and src_key == dst_key) {
        co_return {};
      }
      auto call_opts = storage::CallOptions{.cancel_token = token};
      if (entry.tag) {
        auto src_store = storage::AsyncObjectStore{
          cloud.client->bucket(src_bucket), cloud.retry};
        auto headed = co_await src_store.head(src_key, call_opts);
        if (headed.is_err()) {
          auto err = std::move(headed).unwrap_err();
          co_return Err{BackendError{
            .message = err.format(),
            .storage_error = std::move(err),
          }};
        }
        auto const& live_tag = headed.unwrap().tag;
        if (live_tag and *live_tag != *entry.tag) {
          diagnostic::warning("skipping rename of `{}` because the object was "
                              "modified after reading",
                              entry.path)
            .emit(dh);
          co_return {};
        }
      }
      auto copied
        = co_await [&]() -> Task<Result<storage::ObjectInfo, storage::Error>> {
        if (src_bucket == dst_bucket) {
          auto store = storage::AsyncObjectStore{
            cloud.client->bucket(src_bucket), cloud.retry};
          co_return co_await store.copy(src_key, dst_key, call_opts);
        }
        // Cross-bucket server-side copy via the shared ObjectStoreClient.
        co_return co_await storage::detail::retry_async(
          cloud.retry, call_opts, /*allow_retry=*/true,
          [client = cloud.client, src_bucket, src_key, dst_bucket,
           dst_key](storage::CallOptions const& opts)
            -> Task<Result<storage::ObjectInfo, storage::Error>> {
            co_return co_await spawn_blocking([=] {
              return client->copy(src_bucket, src_key, dst_bucket, dst_key,
                                  opts);
            });
          });
      }();
      if (copied.is_err()) {
        auto err = std::move(copied).unwrap_err();
        co_return Err{BackendError{
          .message = err.format(),
          .storage_error = std::move(err),
        }};
      }
      co_await remove_path(entry, dh);
      co_return {};
    });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::cleanup_file(CleanupEntry entry,
                                                   base_ctx ctx) const
  -> Task<void> {
  if (base_args_.remove) {
    co_await remove_path(entry, ctx);
    co_return;
  }
  if (base_args_.rename) {
    auto result = eval(*base_args_.rename, entry.path, ctx);
    auto* new_path = try_as<std::string>(result);
    if (not new_path) {
      diagnostic::warning("expected `string`, got `{}`",
                          type::infer(result).value_or(type{}).kind())
        .primary(*base_args_.rename)
        .emit(ctx);
      co_return;
    }
    auto final_path = *new_path;
    if (final_path.ends_with('/')) {
      final_path += base_name_of(entry.path);
    }
    auto moved = co_await move_path(entry, final_path, ctx);
    if (moved.is_err()) {
      emit_backend_error(fmt::format("failed to rename `{}` to `{}`",
                                     entry.path, final_path),
                         moved.unwrap_err(), base_args_.rename->get_location(),
                         ctx, severity::warning);
    }
  }
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::cleanup_files(base_ctx ctx)
  -> Task<void> {
  auto tasks = std::vector<Task<void>>{};
  tasks.reserve(cleanup_pending_.size());
  for (auto& entry : cleanup_pending_) {
    tasks.push_back(cleanup_file(std::move(entry), ctx));
  }
  co_await folly::coro::collectAllRange(std::move(tasks));
  cleanup_pending_.clear();
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::post_commit(OpCtx& ctx) -> Task<void> {
  co_await cleanup_files(ctx);
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::restore_processing(OpCtx& ctx)
  -> Task<void> {
  if (not processing_) {
    co_return;
  }
  auto& state = *processing_;
  if (state.file.path.empty()) {
    processing_.reset();
    co_return;
  }
  auto stat_res = co_await stat_path(state.file.path);
  if (stat_res.is_err() or not stat_res.unwrap()) {
    processing_.reset();
    co_return;
  }
  auto file_info = std::move(*stat_res.unwrap());
  // Prefer strong object version tags when both checkpoint and live metadata
  // carry them; otherwise fall back to `{path, mtime, size}` so legacy
  // checkpoints and local files restore identically.
  auto const resized = file_handles_ and file_info.size != state.file.size;
  auto const tag_mismatch
    = state.file.tag and file_info.tag and *file_info.tag != *state.file.tag;
  auto const mtime_mismatch = (not state.file.tag or not file_info.tag)
                              and file_info.mtime != state.file.mtime;
  if (tag_mismatch or mtime_mismatch or resized) {
    auto diag = diagnostic::warning(
      "file `{}` was modified since last checkpoint", state.file.path);
    if (not is<CloudSourceTarget>(*target_)) {
      diag = std::move(diag).primary(base_args_.url.get_location());
    }
    std::move(diag).emit(ctx);
    // A local (or tag-less legacy) byte stream can continue after an append.
    if (not file_handles_ and not tag_mismatch
        and state.file.offset < file_info.size) {
      state.file.mtime = file_info.mtime;
      state.file.size = file_info.size;
      state.file.tag = file_info.tag;
    } else {
      if (base_args_.watch) {
        pending_.push_back(TrackedFile{
          .path = state.file.path,
          .mtime = file_info.mtime,
          .size = file_info.size,
          .tag = file_info.tag,
        });
      }
      processing_.reset();
      co_return;
    }
  }
  previous_.emplace(file_info);
  if (file_handles_) {
    // `resume_job` reopens the file to hand it over again.
    state.file.tag = file_info.tag;
    co_return;
  }
  // Reopen directly at `state.file.offset` (true HTTP Range read on cloud,
  // `lseek` on local files).
  auto opened = co_await open_stream_at(state.file.path, state.file.offset,
                                        state.file.tag);
  if (opened.is_err()) {
    emit_backend_error(fmt::format("failed to open stream for `{}`",
                                   state.file.path),
                       opened.unwrap_err(), base_args_.url.get_location(),
                       ctx.dh(), severity::warning);
    processing_.reset();
    co_return;
  }
  state.stream = std::move(opened).unwrap();
  if (auto const* local
      = try_as<std::shared_ptr<detail::LocalFileReader>>(*state.stream)) {
    state.local_identity = (*local)->identity();
  }
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::restore(OpCtx& ctx) -> Task<void> {
  co_await restore_processing(ctx);
  auto restored = std::deque<TrackedFile>{};
  for (auto& file : pending_) {
    auto stat_res = co_await stat_path(file.path);
    if (stat_res.is_err() or not stat_res.unwrap()) {
      continue;
    }
    auto info = std::move(*stat_res.unwrap());
    previous_.emplace(info);
    restored.push_back(std::move(file));
  }
  pending_ = std::move(restored);
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::spawn_scan_task(OpCtx& ctx) -> void {
  TENZIR_ASSERT(target_);
  ctx.spawn_task([this, &dh = ctx.dh()]() -> Task<void> {
    auto token = co_await folly::coro::co_current_cancellation_token;
    while (true) {
      auto start = std::chrono::steady_clock::now();
      auto files = std::vector<DiscoveredObject>{};
      auto stop_scanning = false;
      co_await co_match(
        *target_,
        [&](LocalSourceTarget const&) -> Task<void> {
          struct LocalScanResult {
            enum class Kind {
              ok,
              not_found,
              is_file_not_dir,
              error,
            };
            Kind kind = Kind::ok;
            std::vector<DiscoveredObject> files = {};
            std::string error = {};
          };
          auto scan = co_await spawn_blocking(
            [root = root_path_, glob = glob_]() -> LocalScanResult {
              struct stat st{};
              if (::stat(root.c_str(), &st) != 0) {
                if (errno == ENOENT or errno == ENOTDIR) {
                  auto out = LocalScanResult{};
                  out.kind = LocalScanResult::Kind::not_found;
                  return out;
                }
                auto out = LocalScanResult{};
                out.kind = LocalScanResult::Kind::error;
                out.error = std::strerror(errno);
                return out;
              }
              if (not S_ISDIR(st.st_mode)) {
                auto obj = DiscoveredObject{
                  .path = root,
                  .mtime = stat_mtime(st),
                  .size
                  = S_ISREG(st.st_mode) ? int64_t{st.st_size} : int64_t{0},
                };
                if (matches(obj.path, glob)) {
                  auto out = LocalScanResult{};
                  out.files.push_back(std::move(obj));
                  return out;
                }
                auto out = LocalScanResult{};
                out.kind = LocalScanResult::Kind::is_file_not_dir;
                return out;
              }
              auto out = LocalScanResult{};
              auto ec = std::error_code{};
              auto it = std::filesystem::recursive_directory_iterator{
                root,
                std::filesystem::directory_options::follow_directory_symlink,
                ec,
              };
              if (ec) {
                out.kind = LocalScanResult::Kind::error;
                out.error = ec.message();
                return out;
              }
              auto end = std::filesystem::recursive_directory_iterator{};
              while (it != end) {
                auto entry_path = it->path().lexically_normal().string();
                struct stat est{};
                if (::stat(entry_path.c_str(), &est) != 0) {
                  auto const err = errno;
                  if (err != ENOENT) {
                    out.kind = LocalScanResult::Kind::error;
                    out.error = fmt::format("failed to stat `{}`: {}",
                                            entry_path, std::strerror(err));
                    return out;
                  }
                } else if (S_ISREG(est.st_mode)) {
                  out.files.push_back(DiscoveredObject{
                    .path = std::move(entry_path),
                    .mtime = stat_mtime(est),
                    .size = int64_t{est.st_size},
                  });
                }
                it.increment(ec);
                if (ec) {
                  out.kind = LocalScanResult::Kind::error;
                  out.error = ec.message();
                  return out;
                }
              }
              return out;
            });
          switch (scan.kind) {
            case LocalScanResult::Kind::ok:
              files = std::move(scan.files);
              break;
            case LocalScanResult::Kind::not_found:
              if (not base_args_.watch) {
                if (is_scan_reporter()) {
                  diagnostic::error("`{}` does not exist", root_path_)
                    .primary(base_args_.url.get_location())
                    .emit(dh);
                }
                stop_scanning = true;
              }
              break;
            case LocalScanResult::Kind::is_file_not_dir:
              if (not base_args_.watch) {
                if (is_scan_reporter()) {
                  diagnostic::error("`{}` is a file, not a directory",
                                    root_path_)
                    .primary(base_args_.url.get_location())
                    .emit(dh);
                }
                stop_scanning = true;
              }
              break;
            case LocalScanResult::Kind::error:
              if (is_scan_reporter()) {
                diagnostic::error("failed to scan `{}`", root_path_)
                  .primary(base_args_.url.get_location())
                  .note("{}", scan.error)
                  .emit(dh);
              }
              stop_scanning = true;
              break;
          }
        },
        [&](CloudSourceTarget const& cloud) -> Task<void> {
          auto [bucket, key] = split_bucket_and_key(root_path_);
          if (bucket.empty()) {
            bucket = cloud.bucket;
          }
          auto store = storage::AsyncObjectStore{cloud.client->bucket(bucket),
                                                 cloud.retry};
          auto call_opts = storage::CallOptions{.cancel_token = token};
          auto list_prefix =
            [&](
              std::string const& prefix) -> Task<Result<void, storage::Error>> {
            auto page_token = Option<std::string>{None{}};
            auto seen_tokens = std::unordered_set<std::string>{};
            while (true) {
              auto page = co_await store.list(
                storage::ListOptions{
                  .prefix = prefix,
                  .page_token = page_token,
                },
                call_opts);
              if (page.is_err()) {
                co_return Err{std::move(page).unwrap_err()};
              }
              auto unwrapped = std::move(page).unwrap();
              for (auto& obj : unwrapped.objects) {
                files.push_back(DiscoveredObject{
                  .path = join_bucket_and_key(bucket, obj.key),
                  .mtime = obj.last_modified,
                  .size = detail::narrow<int64_t>(obj.size),
                  .tag = std::move(obj.tag),
                });
              }
              if (not unwrapped.next_page_token
                  or unwrapped.next_page_token->empty()) {
                break;
              }
              if (not seen_tokens.insert(*unwrapped.next_page_token).second) {
                co_return Err{storage::Error{
                  .kind = storage::ErrorKind::backend,
                  .provider = store.provider(),
                  .op = storage::Op::list,
                  .location = store.describe(prefix),
                  .detail = "object listing returned repeated pagination token",
                }};
              }
              page_token = std::move(unwrapped.next_page_token);
            }
            co_return {};
          };
          // Single exact object path: probe with `head()` first to avoid a full
          // bucket listing.
          if (not is_globbing() and not root_path_.ends_with('/')
              and not key.empty()) {
            auto headed = co_await store.head(key, call_opts);
            if (headed.is_ok()) {
              auto info = std::move(headed).unwrap();
              files.push_back(DiscoveredObject{
                .path = join_bucket_and_key(bucket, info.key),
                .mtime = info.last_modified,
                .size = detail::narrow<int64_t>(info.size),
                .tag = std::move(info.tag),
              });
              co_return;
            }
            auto err = std::move(headed).unwrap_err();
            if (err.kind == storage::ErrorKind::bucket_not_found) {
              if (not base_args_.watch) {
                if (is_scan_reporter()) {
                  diagnostic::error("`{}` does not exist", root_path_).emit(dh);
                }
                stop_scanning = true;
              }
              co_return;
            }
            if (err.kind != storage::ErrorKind::not_found) {
              if (is_scan_reporter()) {
                emit_storage_error(
                  fmt::format("failed to scan `{}`", root_path_), err, dh);
              }
              stop_scanning = true;
              co_return;
            }
            // Key was not a file; check whether it is a directory prefix.
            auto listed = co_await list_prefix(key + "/");
            if (listed.is_err()) {
              auto lerr = std::move(listed).unwrap_err();
              if (lerr.kind == storage::ErrorKind::bucket_not_found) {
                if (not base_args_.watch) {
                  if (is_scan_reporter()) {
                    diagnostic::error("`{}` does not exist", root_path_)
                      .emit(dh);
                  }
                  stop_scanning = true;
                }
                co_return;
              }
              if (is_scan_reporter()) {
                emit_storage_error(
                  fmt::format("failed to scan `{}`", root_path_), lerr, dh);
              }
              stop_scanning = true;
              co_return;
            }
            if (files.empty() and not base_args_.watch) {
              if (is_scan_reporter()) {
                diagnostic::error("`{}` does not exist", root_path_).emit(dh);
              }
              stop_scanning = true;
            }
            co_return;
          }
          // Prefix / glob / bucket-root scan.
          auto prefix = key;
          if (not prefix.empty() and not prefix.ends_with('/')) {
            prefix.push_back('/');
          }
          auto listed = co_await list_prefix(prefix);
          if (listed.is_err()) {
            auto lerr = std::move(listed).unwrap_err();
            if (lerr.kind == storage::ErrorKind::bucket_not_found) {
              if (not base_args_.watch) {
                if (is_scan_reporter()) {
                  diagnostic::error("`{}` does not exist", root_path_).emit(dh);
                }
                stop_scanning = true;
              }
              co_return;
            }
            if (is_scan_reporter()) {
              emit_storage_error(fmt::format("failed to scan `{}`", root_path_),
                                 lerr, dh);
            }
            stop_scanning = true;
            co_return;
          }
          if (files.empty() and not key.empty() and not base_args_.watch) {
            auto probe = key;
            while (not probe.empty() and probe.back() == '/') {
              probe.pop_back();
            }
            if (not probe.empty()) {
              auto headed = co_await store.head(probe, call_opts);
              if (headed.is_ok()) {
                if (is_scan_reporter()) {
                  diagnostic::error("`{}` is a file, not a directory",
                                    root_path_)
                    .emit(dh);
                }
                stop_scanning = true;
              }
            }
          }
        });
      if (stop_scanning) {
        co_return;
      }
      auto now = time::clock::now();
      std::erase_if(files, [&](DiscoveredObject const& file) {
        if (not matches(file.path, glob_)) {
          return true;
        }
        if (base_args_.max_age and file.mtime
            and now - *file.mtime >= *base_args_.max_age) {
          return true;
        }
        return false;
      });
      co_await results_->enqueue(ScanComplete{std::move(files)});
      if (not base_args_.watch) {
        co_return;
      }
      auto elapsed = std::chrono::steady_clock::now() - start;
      auto interval = base_args_.watch->inner;
      if (elapsed < interval) {
        auto dur = std::chrono::duration_cast<folly::HighResDuration>(
          interval - elapsed);
        co_await folly::coro::sleep(dur);
      }
    }
  });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::owns(std::string_view path) const
  -> bool {
  return job_.owns(path);
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::is_scan_reporter() const -> bool {
  return job_.index == 0;
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::start_next_job(OpCtx& ctx) -> void {
  TENZIR_ASSERT(not processing_);
  if (pending_.empty()) {
    return;
  }
  processing_ = ActiveFile{.file = std::move(pending_.front())};
  processing_->file.file_id = ++next_file_id_;
  pending_.pop_front();
  if (not prepare_job(*processing_, ctx)) {
    processing_.reset();
    return;
  }
  if (file_handles_) {
    enqueue_open_handle(ctx);
    return;
  }
  enqueue_task(ctx,
               [this, file_id = processing_->file.file_id,
                path = processing_->file.path]() mutable -> Task<AwaitResult> {
                 // Initial open starts at offset 0 without an `if_match` guard
                 // so a file replaced between scan and open still reads
                 // cleanly; the reader itself pins subsequent chunks to the
                 // version observed on open.
                 auto result = co_await open_stream_at(path, 0, None{});
                 co_return FileOpen{file_id, std::move(result)};
               });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::skip_job(OpCtx& ctx) -> void {
  processing_.reset();
  start_next_job(ctx);
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::is_current_file(uint64_t file_id) const
  -> bool {
  return processing_ and processing_->file.file_id == file_id;
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::is_globbing() const -> bool {
  return glob_.size() != 1 or not is<std::string>(glob_[0]);
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::prepare_job(ActiveFile& job, OpCtx& ctx)
  -> failure_or<void> {
  auto pipe = base_args_.pipe.inner;
  pipe.bind(base_args_.file_info,
            record{{"path", job.file.path}, {"mtime", job.file.mtime}});
  auto input = file_handles_ ? element_type_tag{tag_v<FileHandle>}
                             : element_type_tag{tag_v<chunk_ptr>};
  TRY(auto plan, ir::make_plan(std::move(pipe), input, ctx));
  job.plan = std::move(plan);
  return {};
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::resume_job(OpCtx& ctx) -> void {
  if (not processing_) {
    start_next_job(ctx);
    return;
  }
  if (not prepare_job(*processing_, ctx)) {
    processing_.reset();
    return;
  }
  if (file_handles_) {
    enqueue_open_handle(ctx);
    return;
  }
  TENZIR_ASSERT(processing_->stream);
  enqueue_task(ctx,
               [file_id = processing_->file.file_id,
                stream = *processing_->stream]() mutable -> Task<AwaitResult> {
                 co_return FileOpen{file_id, std::move(stream)};
               });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::spawn_job_sub(OpCtx& ctx)
  -> Task<AnySubHandle&> {
  TENZIR_ASSERT(processing_ and processing_->plan);
  auto plan = std::move(*processing_->plan);
  processing_->plan.reset();
  co_return co_await ctx.spawn_sub(processing_->file.file_id, std::move(plan));
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::enqueue_read(OpCtx& ctx) -> void {
  TENZIR_ASSERT(processing_ and processing_->stream);
  enqueue_task(ctx,
               [file_id = processing_->file.file_id,
                stream = *processing_->stream]() mutable -> Task<AwaitResult> {
                 auto token
                   = co_await folly::coro::co_current_cancellation_token;
                 auto res = co_await co_match(
                   stream,
                   [](std::shared_ptr<detail::LocalFileReader>& local)
                     -> Task<Result<chunk_ptr, BackendError>> {
                     co_return co_await spawn_blocking([local] {
                       return local->read(read_size);
                     });
                   },
                   [&](std::shared_ptr<storage::AsyncObjectReader>& remote)
                     -> Task<Result<chunk_ptr, BackendError>> {
                     auto chunk = co_await remote->read(
                       read_size, storage::CallOptions{.cancel_token = token});
                     if (chunk.is_err()) {
                       auto err = std::move(chunk).unwrap_err();
                       co_return Err{BackendError{
                         .message = err.format(),
                         .storage_error = std::move(err),
                       }};
                     }
                     co_return std::move(chunk).unwrap();
                   });
                 co_return ReadProgress{file_id, std::move(res)};
               });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::enqueue_open_handle(OpCtx& ctx) -> void {
  TENZIR_ASSERT(processing_ and target_);
  enqueue_task(
    ctx,
    [target = *target_, path = processing_->file.path,
     file_id = processing_->file.file_id, mtime = processing_->file.mtime,
     counter = bytes_read_counter_, transport_bytes_in = transport_bytes_in_,
     checkpointing
     = ctx.checkpoint_settings().is_some()]() mutable -> Task<AwaitResult> {
      auto token = co_await folly::coro::co_current_cancellation_token;
      auto res = co_await co_match(
        target,
        [&](LocalSourceTarget const& local)
          -> Task<Result<std::pair<FileHandle, Option<LocalFileIdentity>>,
                         BackendError>> {
          co_return co_await spawn_blocking(
            [path, use_mmap = local.mmap, mtime, counter, transport_bytes_in,
             checkpointing]() mutable
              -> Result<std::pair<FileHandle, Option<LocalFileIdentity>>,
                        BackendError> {
              auto lookup = [&]() -> Result<struct stat, BackendError> {
                struct stat st{};
                if (::stat(path.c_str(), &st) != 0) {
                  return Err{BackendError{.message = std::strerror(errno)}};
                }
                if (S_ISDIR(st.st_mode)) {
                  return Err{BackendError{.message = "file vanished"}};
                }
                return st;
              };
              auto before = Option<struct stat>{None{}};
              if (checkpointing) {
                TRY(auto st, lookup());
                before = st;
              }
              auto open_file = [&]()
                -> arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> {
                if (use_mmap) {
                  auto mm = arrow::io::MemoryMappedFile::Open(
                    path, arrow::io::FileMode::READ);
                  if (mm.ok()) {
                    return mm.MoveValueUnsafe();
                  }
                }
                return arrow::io::ReadableFile::Open(path);
              };
              auto file = open_file();
              if (not file.ok()) {
                return Err{BackendError{
                  .message = file.status().ToStringWithoutContextLines(),
                }};
              }
              auto size = (*file)->GetSize();
              if (not size.ok()) {
                return Err{BackendError{
                  .message = size.status().ToStringWithoutContextLines(),
                }};
              }
              auto local_id = Option<LocalFileIdentity>{None{}};
              if (before) {
                TRY(auto after, lookup());
                if (stat_mtime(after) != stat_mtime(*before)
                    or after.st_size != before->st_size
                    or *size != after.st_size) {
                  return Err{
                    BackendError{.message = "file changed while opening"}};
                }
                mtime = stat_mtime(after);
                local_id = make_local_identity(after);
              } else if (auto after = lookup(); after.is_ok()) {
                local_id = make_local_identity(after.unwrap());
              }
              auto counting = std::make_shared<CountingFile>(
                std::move(*file),
                [counter, transport_bytes_in](uint64_t bytes) mutable {
                  counter.add(bytes);
                  transport_bytes_in.add(bytes);
                });
              return std::pair{
                FileHandle{
                  .source = LocalFileHandle{.file = std::move(counting)},
                  .path = std::move(path),
                  .mtime = mtime,
                  .size = *size,
                  .tag = None{},
                },
                local_id,
              };
            });
        },
        [&](CloudSourceTarget const& cloud)
          -> Task<Result<std::pair<FileHandle, Option<LocalFileIdentity>>,
                         BackendError>> {
          auto [bucket, key] = split_bucket_and_key(path);
          auto store = storage::AsyncObjectStore{cloud.client->bucket(bucket),
                                                 cloud.retry};
          auto headed = co_await store.head(
            key, storage::CallOptions{.cancel_token = token});
          if (headed.is_err()) {
            auto err = std::move(headed).unwrap_err();
            co_return Err{BackendError{
              .message = err.format(),
              .storage_error = std::move(err),
            }};
          }
          auto info = std::move(headed).unwrap();
          auto handle_mtime = info.last_modified;
          auto handle_size = detail::narrow<int64_t>(info.size);
          auto handle_tag = info.tag;
          co_return std::pair{
            FileHandle{
              .source = ObjectFileHandle{
                .store = store.store(),
                .info = std::move(info),
                .bytes_read_counter = counter,
                .transport_bytes_in = transport_bytes_in,
                .retry = cloud.retry,
              },
              .path = std::move(path),
              .mtime = handle_mtime,
              .size = handle_size,
              .tag = std::move(handle_tag),
            },
            Option<LocalFileIdentity>{None{}},
          };
        });
      if (res.is_err()) {
        co_return HandleOpen{file_id, Err{std::move(res).unwrap_err()}, None{}};
      }
      auto [handle, local_id] = std::move(res).unwrap();
      co_return HandleOpen{file_id, std::move(handle), local_id};
    });
}

template <class Output>
  requires concepts::one_of<Output, table_slice, nova::Events>
auto FromObjectStoreOperator<Output>::emit_backend_error(
  std::string message, BackendError const& err, location loc,
  diagnostic_handler& dh, severity sev) const -> void {
  if (err.storage_error) {
    emit_storage_error(std::move(message), *err.storage_error, dh, sev);
    return;
  }
  auto builder = diagnostic_builder{sev, std::move(message)};
  if (loc != location::unknown and not is<CloudSourceTarget>(*target_)) {
    builder = std::move(builder).primary(loc);
  }
  if (not err.message.empty()) {
    builder = std::move(builder).note("{}", err.message);
  }
  std::move(builder).emit(dh);
}

template class FromObjectStoreOperator<table_slice>;
template class FromObjectStoreOperator<nova::Events>;

// =============================================================================
// ToObjectStoreOperator
// =============================================================================

template <class Input>
auto ToObjectStoreOperator<Input>::setup_args(ToObjectStoreArgs&, OpCtx&)
  -> Task<failure_or<void>> {
  co_return {};
}

template <class Input>
auto ToObjectStoreOperator<Input>::start(OpCtx& ctx) -> Task<void> {
  transport_bytes_out_ = ctx.make_meter(MeterKind::transport_bytes_out);
  if (not co_await setup_args(base_args_, ctx)) {
    co_return;
  }
  auto resolved = co_await resolve_url(ctx);
  if (not resolved) {
    co_return;
  }
  auto tmpl
    = FsUrlTemplate::parse(std::move(*resolved), base_args_.partition_by,
                           base_args_.url.get_location(), ctx.dh());
  if (not tmpl) {
    co_return;
  }
  template_ = std::move(*tmpl);
  auto target = co_await open_target(template_.sanitized_url(), ctx.dh());
  if (not target) {
    co_return;
  }
  auto path = match(
    *target,
    [](LocalSinkTarget const& local) -> std::string {
      return local.path;
    },
    [](CloudSinkTarget const& cloud) -> std::string {
      return cloud.path;
    });
  target_ = std::move(*target);
  template_.set_path(std::move(path),
                     is<CloudSinkTarget>(*target_)
                       ? location::unknown
                       : base_args_.url.get_location(),
                     ctx.dh());
  if constexpr (std::same_as<Input, nova::Events>) {
    auto fields = template_.partition_fields();
    partition_evaluators_.reserve(fields.size());
    for (auto const& field : fields) {
      auto evaluator = co_await nova::Evaluator::make(field.inner(), ctx);
      if (not evaluator) {
        co_return;
      }
      partition_evaluators_.push_back(std::move(*evaluator));
    }
    partition_drop_ = nova::DropTree::make(fields);
  }
  if (not template_.has_uuid()) {
    if (base_args_.max_size) {
      diagnostic::warning("`max_size` has no effect without a `{{uuid}}` "
                          "placeholder in the URL")
        .primary(base_args_.max_size->source)
        .note("rotation requires `{uuid}` to produce unique filenames")
        .emit(ctx.dh());
    }
    if (base_args_.timeout) {
      diagnostic::warning("`timeout` has no effect without a `{{uuid}}` "
                          "placeholder in the URL")
        .primary(base_args_.timeout->source)
        .note("rotation requires `{uuid}` to produce unique filenames")
        .emit(ctx.dh());
    }
  }
  bytes_written_counter_
    = ctx.make_counter(MetricsLabel{"operator", "to_object_store"},
                       MetricsDirection::write, MetricsVisibility::external_,
                       MetricsUnit::bytes);
  events_written_counter_
    = ctx.make_counter(MetricsLabel{"operator", "to_object_store"},
                       MetricsDirection::write, MetricsVisibility::external_,
                       MetricsUnit::events);
}

template <class Input>
auto ToObjectStoreOperator<Input>::preprocess(Input input, OpCtx&)
  -> Task<Input> {
  co_return input;
}

template <class Input>
auto ToObjectStoreOperator<Input>::process(Input input, OpCtx& ctx)
  -> Task<void> {
  input = co_await preprocess(std::move(input), ctx);
  if (row_count(input) == 0) {
    co_return;
  }
  auto const fields = template_.partition_fields();
  auto masks = [&] {
    if constexpr (std::same_as<Input, nova::Events>) {
      auto by = std::vector<nova::Array<nova::Data>>{};
      by.reserve(partition_evaluators_.size());
      for (auto& evaluator : partition_evaluators_) {
        by.push_back(evaluator.eval(input, nova::EvalCtx{ctx.dh()}));
      }
      auto result = std::unordered_map<data, nova::storage::BitMap::Mutable>{};
      nova::storage::for_each_true(input.mask, [&](auto row) {
        auto key = list{};
        for (auto const& column : by) {
          key.push_back(nova::materialize_legacy(column.get(row)));
        }
        auto [it, inserted]
          = result.try_emplace(std::move(key), input.length());
        it->second.set(row, true);
      });
      return result;
    } else {
      auto by = std::vector<series>{};
      by.reserve(fields.size());
      for (auto const& field : fields) {
        by.emplace_back(eval(field, input, ctx));
      }
      auto const rows = detail::narrow<int64_t>(input.rows());
      auto boundaries = std::set<int64_t>{rows};
      for (auto& s : by) {
        for (auto i = int64_t{0}; i + 1 < rows; ++i) {
          if (s.at(i) != s.at(i + 1)) {
            boundaries.insert(i + 1);
          }
        }
      }
      auto masks = std::unordered_map<data, std::shared_ptr<arrow::Buffer>>{};
      auto run_start = int64_t{0};
      for (auto boundary : boundaries) {
        auto key = list{};
        key.reserve(by.size());
        for (auto& s : by) {
          key.push_back(materialize(s.at(run_start)));
        }
        auto [it, inserted] = masks.try_emplace(std::move(key));
        if (inserted) {
          it->second
            = check(arrow::AllocateEmptyBitmap(rows, arrow_memory_pool()));
        }
        arrow::bit_util::SetBitsTo(it->second->mutable_data(), run_start,
                                   boundary - run_start, true);
        run_start = boundary;
      }
      return masks;
    }
  }();
  auto without_partitions = [&] {
    if constexpr (std::same_as<Input, nova::Events>) {
      auto result = input;
      result.data = partition_drop_->apply(std::move(result.data), result.mask);
      return result;
    } else {
      return drop(input, fields, ctx);
    }
  }();
  for (auto& [key, bitmap] : masks) {
    auto sub_key = int64_t{};
    {
      auto guard = co_await state_.lock();
      auto& kts = guard->key_to_sub;
      if (auto it = kts.find(key); it == kts.end()) {
        auto plan = ir::make_plan(base_args_.pipe.inner, tag_v<Input>, ctx);
        if (not plan) {
          co_return;
        }
        sub_key = next_sub_key_++;
        auto part = Partition{};
        part.key = key;
        auto [pit, _] = guard->partitions.emplace(sub_key, std::move(part));
        ++partition_count_;
        kts.emplace(key, sub_key);
        co_await ctx.spawn_sub(sub_key, std::move(*plan));
        if (template_.has_uuid()) {
          auto cancel_token = pit->second.cancel_timeout.getToken();
          ctx.spawn_task(
            [this, sk = sub_key,
             cancel_token = std::move(cancel_token)] -> Task<void> {
              auto token = folly::cancellation_token_merge(
                co_await folly::coro::co_current_cancellation_token,
                cancel_token);
              co_await folly::coro::co_withCancellation(
                token, sleep_for(base_args_.timeout
                                   ? base_args_.timeout->inner
                                   : ToObjectStoreArgs::default_timeout));
              co_await rotate(sk);
            });
        }
      } else {
        sub_key = it->second;
      }
    }
    auto sub = ctx.get_sub(sub_key);
    if (not sub) {
      diagnostic::error("subpipeline closed unexpectedly")
        .primary(base_args_.pipe)
        .emit(ctx.dh());
      co_return;
    }
    auto slice = [&] {
      if constexpr (std::same_as<Input, nova::Events>) {
        auto result = without_partitions;
        result.mask = std::move(bitmap).finish();
        return result;
      } else {
        return filter(without_partitions,
                      arrow::BooleanArray{static_cast<int64_t>(input.rows()),
                                          bitmap});
      }
    }();
    auto const slice_rows = row_count(slice);
    auto result = co_await as<SubHandle<Input>>(*sub).push(std::move(slice));
    if (not result) {
      diagnostic::error("subpipeline closed unexpectedly")
        .primary(base_args_.pipe)
        .emit(ctx.dh());
      co_return;
    }
    events_written_counter_.add(slice_rows);
  }
}

template <class Input>
auto ToObjectStoreOperator<Input>::await_task(diagnostic_handler&) const
  -> Task<Any> {
  co_return co_await control_queue_->dequeue();
}

template <class Input>
auto ToObjectStoreOperator<Input>::process_task(Any result, OpCtx& ctx)
  -> Task<void> {
  auto msg = std::move(result).as<Message>();
  co_await co_match(msg, [&](RotateRequested& r) -> Task<void> {
    if (auto sub = ctx.get_sub(r.sub_key)) {
      co_await as<SubHandle<Input>>(*sub).close();
    }
  });
}

template <class Input>
auto ToObjectStoreOperator<Input>::process_sub(SubKeyView key, chunk_ptr chunk,
                                               OpCtx& ctx) -> Task<void> {
  auto sk = as<int64_t>(key);
  if (not chunk or chunk->size() == 0) {
    co_return;
  }
  auto part = co_await find_partition(sk);
  TENZIR_ASSERT(part, "partition must exist: inserted before spawn_sub, "
                      "erased only in finish_sub");
  if (not part->stream) {
    if (not co_await open_stream(*part, ctx.dh())) {
      co_return;
    }
  }
  auto const bytes = chunk->size();
  auto token = co_await folly::coro::co_current_cancellation_token;
  auto write_res = co_await co_match(
    *part->stream,
    [&](std::shared_ptr<detail::LocalFileWriter>& local)
      -> Task<Result<void, BackendError>> {
      co_return co_await spawn_blocking([local, chunk = std::move(chunk)] {
        return local->write(chunk);
      });
    },
    [&](std::shared_ptr<storage::AsyncObjectWriter>& remote)
      -> Task<Result<void, BackendError>> {
      auto res = co_await remote->write(
        std::move(chunk), storage::CallOptions{.cancel_token = token});
      if (res.is_err()) {
        auto err = std::move(res).unwrap_err();
        co_return Err{BackendError{
          .message = err.format(),
          .storage_error = std::move(err),
        }};
      }
      co_return {};
    });
  if (write_res.is_err()) {
    auto const& err = write_res.unwrap_err();
    if (err.storage_error) {
      emit_storage_error("failed to write to output stream", *err.storage_error,
                         ctx.dh());
    } else {
      auto diag = diagnostic::error("failed to write to output stream: {}",
                                    err.message);
      if (not is<CloudSinkTarget>(*target_)) {
        diag = std::move(diag).primary(base_args_.url.get_location());
      }
      std::move(diag).emit(ctx.dh());
    }
    co_return;
  }
  bytes_written_counter_.add(bytes);
  transport_bytes_out_.add(bytes);
  part->stream_bytes += bytes;
  auto const can_rotate = template_.has_uuid() and not part->is_rotating;
  auto const max_size = base_args_.max_size
                          ? base_args_.max_size->inner
                          : ToObjectStoreArgs::default_max_size;
  if (can_rotate and part->stream_bytes >= max_size) {
    co_await rotate(sk);
  }
}

template <class Input>
auto ToObjectStoreOperator<Input>::rotate(int64_t sk) -> Task<void> {
  auto guard = co_await state_.lock();
  auto it = guard->partitions.find(sk);
  if (it == guard->partitions.end() or it->second.is_rotating) {
    co_return;
  }
  it->second.is_rotating = true;
  if (auto kit = guard->key_to_sub.find(it->second.key);
      kit != guard->key_to_sub.end() and kit->second == sk) {
    guard->key_to_sub.erase(kit);
  }
  control_queue_->enqueue(RotateRequested{sk});
}

template <class Input>
auto ToObjectStoreOperator<Input>::finish_sub(SubKeyView key, OpCtx& ctx)
  -> Task<void> {
  auto sk = as<int64_t>(key);
  auto part = co_await find_partition(sk);
  TENZIR_ASSERT(part, "partition must exist: finish_sub is the sole eraser");
  part->cancel_timeout.requestCancellation();
  co_await close_stream(*part, ctx.dh());
  auto guard = co_await state_.lock();
  if (auto kit = guard->key_to_sub.find(part->key);
      kit != guard->key_to_sub.end() and kit->second == sk) {
    guard->key_to_sub.erase(kit);
  }
  guard->partitions.erase(sk);
  --partition_count_;
}

template <class Input>
auto ToObjectStoreOperator<Input>::state() -> OperatorState {
  if (finalized_ and partition_count_ == 0) {
    return OperatorState::done;
  }
  return OperatorState::normal;
}

template <class Input>
auto ToObjectStoreOperator<Input>::finalize(OpCtx& ctx)
  -> Task<FinalizeBehavior> {
  finalized_ = true;
  auto subs = std::vector<int64_t>{};
  {
    auto guard = co_await state_.lock();
    subs.reserve(guard->key_to_sub.size());
    for (auto& [_, sub_key] : guard->key_to_sub) {
      subs.push_back(sub_key);
    }
    guard->key_to_sub.clear();
  }
  auto close_tasks = std::vector<Task<void>>{};
  close_tasks.reserve(subs.size());
  for (auto sub_key : subs) {
    if (auto sub = ctx.get_sub(sub_key)) {
      close_tasks.push_back(as<SubHandle<Input>>(*sub).close());
    }
  }
  co_await folly::coro::collectAllRange(std::move(close_tasks));
  if (partition_count_ == 0) {
    co_return FinalizeBehavior::done;
  }
  co_return FinalizeBehavior::continue_;
}

template <class Input>
auto ToObjectStoreOperator<Input>::prepare_snapshot(OpCtx& ctx) -> Task<void> {
  auto tasks = std::vector<Task<void>>{};
  {
    auto guard = co_await state_.lock();
    tasks.reserve(guard->partitions.size());
    for (auto& [_, part] : guard->partitions) {
      if (not part.stream) {
        continue;
      }
      if (auto const* local
          = try_as<std::shared_ptr<detail::LocalFileWriter>>(*part.stream)) {
        tasks.push_back(folly::coro::co_invoke(
          [this, &ctx, writer = *local]() mutable -> Task<void> {
            auto res = co_await spawn_blocking([writer = std::move(writer)] {
              return writer->flush();
            });
            if (res.is_err()) {
              diagnostic::error("failed to flush output stream: {}",
                                res.unwrap_err().message)
                .primary(base_args_.url.get_location())
                .emit(ctx.dh());
            }
          }));
      }
    }
  }
  co_await folly::coro::collectAllRange(std::move(tasks));
}

template <class Input>
auto ToObjectStoreOperator<Input>::find_partition(int64_t sk)
  -> Task<Option<Partition&>> {
  auto guard = co_await state_.lock();
  auto it = guard->partitions.find(sk);
  if (it == guard->partitions.end()) {
    co_return None{};
  }
  co_return it->second;
}

template <class Input>
auto ToObjectStoreOperator<Input>::open_stream(Partition& part,
                                               diagnostic_handler& dh) const
  -> Task<failure_or<void>> {
  TENZIR_ASSERT(target_);
  auto path = template_.fill_path(part.key);
  auto token = co_await folly::coro::co_current_cancellation_token;
  auto res = co_await co_match(
    *target_,
    [&](LocalSinkTarget const& local) -> Task<failure_or<SinkStream>> {
      auto parent = std::filesystem::path{path}.parent_path();
      if (not parent.empty()) {
        auto dir_err
          = co_await spawn_blocking([parent]() -> Option<std::string> {
              auto ec = std::error_code{};
              std::filesystem::create_directories(parent, ec);
              if (ec) {
                return ec.message();
              }
              return None{};
            });
        if (dir_err) {
          diagnostic::error("failed to create directory `{}`: {}",
                            parent.string(), *dir_err)
            .primary(base_args_.url.get_location())
            .emit(dh);
          co_return failure::promise();
        }
      }
      auto opened = co_await spawn_blocking([path, append = local.append] {
        return detail::LocalFileWriter::open(path, append);
      });
      if (opened.is_err()) {
        diagnostic::error("failed to open output stream `{}`: {}", path,
                          opened.unwrap_err().message)
          .primary(base_args_.url.get_location())
          .emit(dh);
        co_return failure::promise();
      }
      co_return SinkStream{std::move(opened).unwrap()};
    },
    [&](CloudSinkTarget const& cloud) -> Task<failure_or<SinkStream>> {
      auto [bucket, key] = split_bucket_and_key(path);
      if (bucket.empty()) {
        bucket = cloud.bucket;
      }
      auto store
        = storage::AsyncObjectStore{cloud.client->bucket(bucket), cloud.retry};
      auto opened = co_await store.open_write(
        key, storage::WriteOptions{.retry = cloud.retry},
        storage::CallOptions{.cancel_token = token});
      if (opened.is_err()) {
        emit_storage_error(fmt::format("failed to open output stream `{}`",
                                       path),
                           opened.unwrap_err(), dh);
        co_return failure::promise();
      }
      co_return SinkStream{
        std::make_shared<storage::AsyncObjectWriter>(
          std::move(opened).unwrap()),
      };
    });
  if (not res) {
    co_return failure::promise();
  }
  part.stream = std::move(*res);
  part.stream_bytes = 0;
  part.created = time::clock::now();
  co_return {};
}

template <class Input>
auto ToObjectStoreOperator<Input>::close_stream(Partition& part,
                                                diagnostic_handler& dh) const
  -> Task<void> {
  if (not part.stream) {
    co_return;
  }
  auto stream = std::move(*part.stream);
  part.stream.reset();
  auto token = co_await folly::coro::co_current_cancellation_token;
  co_await co_match(
    stream,
    [&](std::shared_ptr<detail::LocalFileWriter>& local) -> Task<void> {
      auto res = co_await spawn_blocking([local = std::move(local)] {
        return local->close();
      });
      if (res.is_err()) {
        diagnostic::error("failed to close output stream: {}",
                          res.unwrap_err().message)
          .primary(base_args_.url.get_location())
          .emit(dh);
      }
    },
    [&](std::shared_ptr<storage::AsyncObjectWriter>& remote) -> Task<void> {
      auto res
        = co_await remote->commit(storage::CallOptions{.cancel_token = token});
      if (res.is_err()) {
        emit_storage_error("failed to close output stream", res.unwrap_err(),
                           dh);
      }
    });
}

template class ToObjectStoreOperator<table_slice>;
template class ToObjectStoreOperator<nova::Events>;

} // namespace tenzir
