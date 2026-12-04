//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/option.hpp"

#include <tenzir/arc.hpp>
#include <tenzir/async/blocking_executor.hpp>
#include <tenzir/nova/array_builder.hpp>
#include <tenzir/nova/estimate.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/pipeline.hpp>
#include <tenzir/plugin.hpp>
#include <tenzir/series_builder.hpp>
#include <tenzir/tql2/plugin.hpp>

#include <sys/stat.h>
#include <sys/types.h>

#include <filesystem>
#include <grp.h>
#include <pwd.h>
#include <unistd.h>
#include <vector>

namespace tenzir::plugins::files {

namespace {

struct files_args {
  Option<std::string> path = None{};
  bool recurse_directories = {};
  bool follow_directory_symlink = {};
  bool skip_permission_denied = {};

  friend auto inspect(auto& f, files_args& x) -> bool {
    return f.object(x).fields(
      f.field("path", x.path),
      f.field("recurse_directories", x.recurse_directories),
      f.field("follow_directory_symlink", x.follow_directory_symlink),
      f.field("skip_permission_denied", x.skip_permission_denied));
  }
};

struct FilesArgs {
  location self;
  Option<std::string> path = None{};
  bool recurse_directories = {};
  bool follow_directory_symlink = {};
  bool skip_permission_denied = {};
};

auto to_legacy_args(const FilesArgs& args) -> files_args {
  return {
    .path = args.path ? Option<std::string>{*args.path} : None{},
    .recurse_directories = args.recurse_directories,
    .follow_directory_symlink = args.follow_directory_symlink,
    .skip_permission_denied = args.skip_permission_denied,
  };
}

auto is_permission_error(std::error_code ec) -> bool {
  return ec == std::errc::permission_denied
         or ec == std::errc::operation_not_permitted;
}

auto directory_options(files_args const& args)
  -> std::filesystem::directory_options {
  auto result = std::filesystem::directory_options::none;
  if (args.follow_directory_symlink) {
    result |= std::filesystem::directory_options::follow_directory_symlink;
  }
  return result;
}

auto emit_filesystem_error(const std::filesystem::path& path,
                           std::error_code ec, diagnostic_handler& dh) -> void {
  diagnostic::error(
    "{}",
    std::filesystem::filesystem_error{"failed to list directory", path, ec}
      .what())
    .emit(dh);
}

auto emit_skipped_directory_warning(const std::filesystem::path& path,
                                    std::error_code ec, diagnostic_handler& dh)
  -> void {
  diagnostic::warning("skipping unreadable directory `{}`: {}", path,
                      ec.message())
    .emit(dh);
}

auto should_recurse_into(const std::filesystem::directory_entry& entry,
                         std::filesystem::directory_options options,
                         bool skip_permission_denied, diagnostic_handler& dh)
  -> bool {
  auto ec = std::error_code{};
  const auto follow_symlinks
    = (options & std::filesystem::directory_options::follow_directory_symlink)
      != std::filesystem::directory_options::none;
  const auto status
    = follow_symlinks ? entry.status(ec) : entry.symlink_status(ec);
  if (ec) {
    if (skip_permission_denied and is_permission_error(ec)) {
      return false;
    }
    diagnostic::warning("failed to inspect `{}`: {}", entry.path(),
                        ec.message())
      .emit(dh);
    return false;
  }
  return status.type() == std::filesystem::file_type::directory;
}

auto list_directory(std::filesystem::path path,
                    std::filesystem::directory_options options,
                    bool skip_permission_denied, diagnostic_handler& dh)
  -> generator<std::filesystem::directory_entry> {
  auto ec = std::error_code{};
  auto iterator = std::filesystem::directory_iterator{path, options, ec};
  if (ec) {
    if (skip_permission_denied and is_permission_error(ec)) {
      co_return;
    }
    emit_filesystem_error(path, ec, dh);
    co_return;
  }
  const auto end = std::filesystem::directory_iterator{};
  while (iterator != end) {
    co_yield *iterator;
    ec.clear();
    iterator.increment(ec);
    if (ec) {
      if (skip_permission_denied and is_permission_error(ec)) {
        co_return;
      }
      emit_filesystem_error(path, ec, dh);
      co_return;
    }
  }
}

auto list_directory_recursive(std::filesystem::path path,
                              std::filesystem::directory_options options,
                              bool skip_permission_denied,
                              diagnostic_handler& dh)
  -> generator<std::filesystem::directory_entry> {
  auto ec = std::error_code{};
  auto stack = std::vector<std::filesystem::directory_iterator>{};
  auto root = std::filesystem::directory_iterator{path, options, ec};
  if (ec) {
    if (skip_permission_denied and is_permission_error(ec)) {
      co_return;
    }
    emit_filesystem_error(path, ec, dh);
    co_return;
  }
  stack.push_back(std::move(root));
  const auto end = std::filesystem::directory_iterator{};
  while (not stack.empty()) {
    auto& current = stack.back();
    if (current == end) {
      stack.pop_back();
      continue;
    }
    auto entry = *current;
    ec.clear();
    current.increment(ec);
    if (ec) {
      if (skip_permission_denied and is_permission_error(ec)) {
        stack.pop_back();
        continue;
      }
      emit_filesystem_error(entry.path(), ec, dh);
      co_return;
    }
    co_yield entry;
    if (not should_recurse_into(entry, options, skip_permission_denied, dh)) {
      continue;
    }
    ec.clear();
    auto child = std::filesystem::directory_iterator{entry.path(), options, ec};
    if (ec) {
      if (is_permission_error(ec)) {
        if (not skip_permission_denied) {
          emit_skipped_directory_warning(entry.path(), ec, dh);
        }
        continue;
      }
      emit_filesystem_error(entry.path(), ec, dh);
      co_return;
    }
    stack.push_back(std::move(child));
  }
}

auto make_file_events(auto listing) -> generator<table_slice> {
  auto identity = [](auto x) {
    return x;
  };
  auto get_time = [](auto x) {
    return std::chrono::time_point_cast<duration>(
      std::chrono::file_clock::to_sys(x));
  };
  static constexpr auto max_length
    = detail::narrow_cast<int64_t>(defaults::import::table_slice_size);
  const auto file_permissions_type = type{
    "tenzir.file_permissions",
    record_type{
      {"read", bool_type{}},
      {"write", bool_type{}},
      {"execute", bool_type{}},
    },
  };
  const auto schema = type{
    "tenzir.file",
    record_type{
      {"path", string_type{}},
      {"type", string_type{}},
      {"permissions",
       record_type{
         {"owner", file_permissions_type},
         {"group", file_permissions_type},
         {"others", file_permissions_type},
       }},
      {"owner", string_type{}},
      {"group", string_type{}},
      {"file_size", uint64_type{}},
      {"hard_link_count", uint64_type{}},
      {"last_write_time", time_type{}},
    },
  };
  auto builder = series_builder{schema};
  for (const auto& entry : std::move(listing)) {
    auto status_ec = std::error_code{};
    const auto status = entry.status(status_ec);
    auto event = builder.record();
    event.field("path", entry.path().string());
    event.field("type", [&]() -> data_view2 {
      if (status_ec) {
        return {};
      }
      using std::filesystem::file_type;
      switch (status.type()) {
        case file_type::regular:
          return "regular";
        case file_type::directory:
          return "directory";
        case file_type::symlink:
          return "symlink";
        case file_type::block:
          return "block";
        case file_type::character:
          return "character";
        case file_type::fifo:
          return "fifo";
        case file_type::socket:
          return "socket";
        case file_type::unknown:
          return "unknown";
        case file_type::not_found:
          return "not_found";
        default:
          return {};
      }
    }());
    if (not status_ec) {
      using std::filesystem::perms;
      auto permissions = event.field("permissions").record();
      auto has_perm = [perms = status.permissions()](auto perm) {
        return perms::none != (perms & perm);
      };
#define X(name)                                                                \
  do {                                                                         \
    auto name = permissions.field(#name).record();                             \
    name.field("read", has_perm(perms::name##_read));                          \
    name.field("write", has_perm(perms::name##_write));                        \
    name.field("execute", has_perm(perms::name##_exec));                       \
  } while (0)
      X(owner);
      X(group);
      X(others);
#undef X
    }
    {
      struct ::stat stat_buf = {};
      const auto stat_result = ::stat(entry.path().c_str(), &stat_buf);
      if (stat_result == 0) {
        if (const auto* pwuid = getpwuid(stat_buf.st_uid)) {
          event.field("owner", pwuid->pw_name);
        }
        if (const auto* grgid = getgrgid(stat_buf.st_gid)) {
          event.field("group", grgid->gr_name);
        }
      }
    }
#define X(builder, name, transformation)                                       \
  do {                                                                         \
    auto ec = std::error_code{};                                               \
    const auto name = entry.name(ec);                                          \
    if (not ec) {                                                              \
      builder.field(#name, transformation(name));                              \
    }                                                                          \
  } while (0)
    X(event, file_size, identity);
    X(event, hard_link_count, identity);
    X(event, last_write_time, get_time);
#undef X
    if (builder.length() >= max_length) {
      co_yield builder.finish_assert_one_slice();
    }
  }
  co_yield builder.finish_assert_one_slice();
}

auto make_file_listing(files_args args, diagnostic_handler& dh)
  -> generator<Option<table_slice>> {
  try {
    auto ec = std::error_code{};
    auto path = args.path ? std::filesystem::path{*args.path}
                          : std::filesystem::current_path(ec);
    if (ec) {
      diagnostic::error("{}",
                        std::filesystem::filesystem_error{
                          "failed to determine current directory", ec}
                          .what())
        .emit(dh);
      co_yield None{};
      co_return;
    }
    const auto options = directory_options(args);
    auto slices
      = args.recurse_directories
          ? make_file_events(list_directory_recursive(
              std::move(path), options, args.skip_permission_denied, dh))
          : make_file_events(list_directory(std::move(path), options,
                                            args.skip_permission_denied, dh));
    for (auto&& slice : std::move(slices)) {
      if (slice.rows() > 0) {
        co_yield std::move(slice);
      }
    }
  } catch (const std::filesystem::filesystem_error& err) {
    diagnostic::error("{}", err.what()).emit(dh);
  }
  co_yield None{};
}

auto make_file_events_nova(files_args args, diagnostic_handler& dh)
  -> generator<Option<nova::Events>> {
  try {
    auto ec = std::error_code{};
    auto path = args.path ? std::filesystem::path{*args.path}
                          : std::filesystem::current_path(ec);
    if (ec) {
      diagnostic::error("{}",
                        std::filesystem::filesystem_error{
                          "failed to determine current directory", ec}
                          .what())
        .emit(dh);
      co_yield None{};
      co_return;
    }
    auto entries
      = args.recurse_directories
          ? list_directory_recursive(std::move(path), directory_options(args),
                                     args.skip_permission_denied, dh)
          : list_directory(std::move(path), directory_options(args),
                           args.skip_permission_denied, dh);
    auto builder = nova::ArrayBuilder<nova::Record>{};
    constexpr auto max_length
      = static_cast<nova::storage::Index>(defaults::import::table_slice_size);
    auto get_time = [](auto value) {
      return std::chrono::time_point_cast<duration>(
        std::chrono::file_clock::to_sys(value));
    };
    for (const auto& entry : std::move(entries)) {
      auto status_ec = std::error_code{};
      auto status = entry.status(status_ec);
      auto event = builder.record();
      event.field("path").data(entry.path().string());
      if (status_ec) {
        event.field("type").null();
        event.field("permissions").null();
      } else {
        using std::filesystem::file_type;
        auto type = std::string_view{};
        switch (status.type()) {
          case file_type::regular:
            type = "regular";
            break;
          case file_type::directory:
            type = "directory";
            break;
          case file_type::symlink:
            type = "symlink";
            break;
          case file_type::block:
            type = "block";
            break;
          case file_type::character:
            type = "character";
            break;
          case file_type::fifo:
            type = "fifo";
            break;
          case file_type::socket:
            type = "socket";
            break;
          case file_type::unknown:
            type = "unknown";
            break;
          case file_type::not_found:
            type = "not_found";
            break;
          default:
            break;
        }
        if (type.empty()) {
          event.field("type").null();
        } else {
          event.field("type").data(type);
        }
        using std::filesystem::perms;
        auto permissions = event.field("permissions").record();
        auto has_perm = [perms = status.permissions()](auto perm) {
          return perms::none != (perms & perm);
        };
#define X(name)                                                                \
  do {                                                                         \
    auto name = permissions.field(#name).record();                             \
    name.field("read").data(has_perm(perms::name##_read));                     \
    name.field("write").data(has_perm(perms::name##_write));                   \
    name.field("execute").data(has_perm(perms::name##_exec));                  \
  } while (0)
        X(owner);
        X(group);
        X(others);
#undef X
      }
      struct ::stat stat_buf = {};
      if (::stat(entry.path().c_str(), &stat_buf) == 0) {
        if (const auto* pwuid = getpwuid(stat_buf.st_uid)) {
          event.field("owner").data(pwuid->pw_name);
        } else {
          event.field("owner").null();
        }
        if (const auto* grgid = getgrgid(stat_buf.st_gid)) {
          event.field("group").data(grgid->gr_name);
        } else {
          event.field("group").null();
        }
      } else {
        event.field("owner").null();
        event.field("group").null();
      }
      auto error = std::error_code{};
      auto file_size = detail::narrow<nova::UInt>(entry.file_size(error));
      if (not error) {
        event.field("file_size").data(file_size);
      } else {
        event.field("file_size").null();
      }
      error.clear();
      auto hard_link_count
        = detail::narrow<nova::UInt>(entry.hard_link_count(error));
      if (not error) {
        event.field("hard_link_count").data(hard_link_count);
      } else {
        event.field("hard_link_count").null();
      }
      error.clear();
      auto last_write_time = entry.last_write_time(error);
      if (not error) {
        event.field("last_write_time").data(get_time(last_write_time));
      } else {
        event.field("last_write_time").null();
      }
      if (builder.length() >= max_length) {
        auto output = builder.finish();
        builder = nova::ArrayBuilder<nova::Record>{};
        auto rows = output.length();
        co_yield nova::Events{
          std::move(output), nova::storage::BitMap{rows, true},
          nova::Events::Meta::make_empty(rows, "tenzir.file")};
      }
    }
    if (builder.length() > 0) {
      auto output = builder.finish();
      auto rows = output.length();
      co_yield nova::Events{
        std::move(output), nova::storage::BitMap{rows, true},
        nova::Events::Meta::make_empty(rows, "tenzir.file")};
    }
  } catch (const std::filesystem::filesystem_error& err) {
    diagnostic::error("{}", err.what()).emit(dh);
  }
  co_yield None{};
}

class Files final : public Operator<void, table_slice> {
public:
  explicit Files(FilesArgs args) : args_{to_legacy_args(args)} {
  }

  auto start(OpCtx&) -> Task<void> override {
    co_return;
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    if (done_) {
      co_await wait_forever();
      TENZIR_UNREACHABLE();
    }
    if (not listing_) {
      listing_.emplace(std::in_place, make_file_listing(args_, dh));
    }
    auto listing = *listing_;
    co_return co_await spawn_blocking([listing = std::move(listing)]() mutable {
      auto result = listing->next();
      return result ? std::move(*result) : Option<table_slice>{};
    });
  }

  auto process_task(Any result, Push<table_slice>& push, OpCtx& ctx)
    -> Task<void> override {
    TENZIR_UNUSED(ctx);
    auto slice = std::move(result).as<Option<table_slice>>();
    if (slice) {
      co_await push(std::move(*slice));
    } else {
      done_ = true;
    }
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }

  auto snapshot(Serde& serde) -> void override {
    serde("done", done_);
  }

private:
  files_args args_ = {};
  mutable Option<Arc<generator<Option<table_slice>>>> listing_ = None{};
  bool done_ = false;
};

class FilesEvents final : public Operator<void, nova::Events> {
public:
  explicit FilesEvents(FilesArgs args)
    : args_{to_legacy_args(args)}, self_{args.self} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    ingress_bytes_ = ctx.make_meter(MeterKind::ingress_bytes);
    ingress_events_ = ctx.make_meter(MeterKind::ingress_events);
    if (ctx.checkpoint_settings()) {
      done_ = true;
      diagnostic::error("`files` does not support checkpointing")
        .primary(self_)
        .emit(ctx);
    }
    co_return;
  }

  auto await_task(diagnostic_handler& dh) const -> Task<Any> override {
    if (done_) {
      co_await wait_forever();
      TENZIR_UNREACHABLE();
    }
    if (not listing_) {
      listing_.emplace(std::in_place, make_file_events_nova(args_, dh));
    }
    auto listing = *listing_;
    co_return co_await spawn_blocking([listing = std::move(listing)]() mutable {
      auto result = listing->next();
      return result ? std::move(*result) : Option<nova::Events>{};
    });
  }

  auto process_task(Any result, Push<nova::Events>& push, OpCtx&)
    -> Task<void> override {
    if (auto events = std::move(result).as<Option<nova::Events>>()) {
      auto const rows = detail::narrow<uint64_t>(events->active_count());
      auto const bytes = nova::estimate_bytes(*events);
      co_await push(std::move(*events));
      ingress_events_.add(rows);
      ingress_bytes_.add(bytes);
    } else {
      done_ = true;
    }
  }

  auto state() -> OperatorState override {
    return done_ ? OperatorState::done : OperatorState::normal;
  }
  auto snapshot(Serde& serde) -> void override {
    serde("done", done_);
  }

private:
  files_args args_;
  location self_;
  mutable Option<Arc<generator<Option<nova::Events>>>> listing_ = None{};
  bool done_ = false;
  Meter ingress_bytes_;
  Meter ingress_events_;
};

class plugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "files";
  }

  auto describe() const -> Description override {
    auto d = Describer<FilesArgs, Files, FilesEvents>{};
    d.operator_location(&FilesArgs::self);
    d.positional("dir", &FilesArgs::path);
    d.named("recurse", &FilesArgs::recurse_directories);
    d.named("follow_symlinks", &FilesArgs::follow_directory_symlink);
    d.named("skip_permission_denied", &FilesArgs::skip_permission_denied);
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::files

TENZIR_REGISTER_PLUGIN(tenzir::plugins::files::plugin)
