//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2020 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/posix_filesystem.hpp"

#include "tenzir/chunk.hpp"
#include "tenzir/detail/path.hpp"
#include "tenzir/detail/weak_run_delayed.hpp"
#include "tenzir/file.hpp"
#include "tenzir/status.hpp"

#include <caf/config_value.hpp>
#include <caf/detail/set_thread_name.hpp>
#include <caf/dictionary.hpp>
#include <caf/result.hpp>
#include <caf/settings.hpp>

#include <filesystem>

namespace tenzir {

caf::expected<atom::done>
posix_filesystem_state::rename_single_file(const std::filesystem::path& from,
                                           const std::filesystem::path& to) {
  const auto from_absolute = root / from;
  const auto to_absolute = root / to;
  if (from_absolute == to_absolute) {
    return atom::done_v;
  }
  std::error_code err;
  std::filesystem::rename(from, to, err);
  if (err) {
    return caf::make_error(ec::system_error,
                           fmt::format("failed to move {} to {}: {}", from, to,
                                       err.message()));
  }
  return atom::done_v;
}

auto read_recursive(const std::filesystem::path& root, size_t& total_size)
  -> caf::expected<record> {
  constexpr size_t MAX_TOTAL_SIZE = 64 * 1024 * 1024; // 64 MiB
  auto result = record{};
  for (const auto& entry : std::filesystem::directory_iterator(root)) {
    auto name = detail::path_to_utf8(entry.path().filename());
    if (entry.is_directory()) {
      auto recursive_result = read_recursive(entry.path(), total_size);
      if (not recursive_result) {
        return recursive_result.error();
      }
      result[name] = *recursive_result;
    } else if (entry.is_regular_file()) {
      auto size = entry.file_size();
      if (size > MAX_TOTAL_SIZE - total_size) {
        return diagnostic::error("max size exceeded")
          .note("for file {}", entry.path())
          .to_error();
      }
      auto contents
        = read_file(entry.path(), {.max_bytes = MAX_TOTAL_SIZE - total_size});
      if (not contents) {
        return diagnostic::error("{}", contents.unwrap_err())
          .note("while trying to read file {}", entry.path())
          .to_error();
      }
      total_size += contents.unwrap().size();
      result[name] = blob{contents.unwrap().begin(), contents.unwrap().end()};
    }
  }
  return result;
}

filesystem_actor::behavior_type
posix_filesystem(filesystem_actor::stateful_pointer<posix_filesystem_state> self,
                 std::filesystem::path root) {
  if (self->getf(caf::local_actor::is_detached_flag)) {
    caf::detail::set_thread_name("tnz.posix-fs");
  }
  self->state().root = std::move(root);
  return {
    [self](atom::write, const std::filesystem::path& filename,
           const chunk_ptr& chk) -> caf::result<atom::ok> {
      const auto path
        = filename.is_absolute() ? filename : self->state().root / filename;
      if (chk == nullptr) {
        return caf::make_error(ec::invalid_argument,
                               fmt::format("{} tried to write a nullptr to {}",
                                           *self, path));
      }
      if (auto result = replace_file(path, as_bytes(chk)); not result) {
        return caf::make_error(ec::filesystem_error, result.unwrap_err());
      }
      return atom::ok_v;
    },
    [self](atom::read,
           const std::filesystem::path& filename) -> caf::result<chunk_ptr> {
      const auto path
        = filename.is_absolute() ? filename : self->state().root / filename;
      std::error_code err;
      if (std::filesystem::exists(path, err)) {
      } else {
        return caf::make_error(ec::no_such_file,
                               fmt::format("{} no such file: {}", *self, path));
      }
      if (auto bytes = read_file(path)) {
        return chunk::make(std::move(bytes).unwrap());
      } else {
        return caf::make_error(ec::filesystem_error, bytes.unwrap_err());
      }
    },
    [self](atom::read, atom::recursive,
           const std::vector<std::filesystem::path>& filenames)
      -> caf::result<std::vector<record>> {
      auto result = std::vector<record>{};
      for (auto const& path : filenames) {
        const auto full_path
          = path.is_absolute() ? path : self->state().root / path;
        auto err = std::error_code{};
        if (not std::filesystem::exists(full_path, err)) {
          result.emplace_back(record{});
          continue;
        }
        auto total_size = size_t{0};
        auto contents = read_recursive(full_path, total_size);
        if (not contents) {
          return diagnostic::error("failed to read directory")
            .note("trying to read {}", path)
            .note("encountered error {}", contents.error())
            .to_error();
        }
        result.push_back(std::move(*contents));
      }
      return result;
    },
    [self](atom::move, const std::filesystem::path& from,
           const std::filesystem::path& to) -> caf::result<atom::done> {
      return self->state().rename_single_file(from, to);
    },
    [self](
      atom::move,
      const std::vector<std::pair<std::filesystem::path, std::filesystem::path>>&
        files) -> caf::result<atom::done> {
      std::error_code err;
      for (const auto& [from, to] : files) {
        auto result = self->state().rename_single_file(from, to);
        if (not result) {
          return result.error();
        }
      }
      return atom::done_v;
    },
    [self](atom::mmap,
           const std::filesystem::path& filename) -> caf::result<chunk_ptr> {
      const auto path
        = filename.is_absolute() ? filename : self->state().root / filename;
      std::error_code err;
      if (std::filesystem::exists(path, err)) {
      } else {
        return caf::make_error(ec::no_such_file,
                               fmt::format("{} {}: {}", *self, path,
                                           err.message()));
      }
      return chunk::mmap(path);
    },
    [self](atom::erase,
           const std::filesystem::path& filename) -> caf::result<atom::done> {
      const auto path
        = filename.is_absolute() ? filename : self->state().root / filename;
      auto err = std::error_code{};
      if (err) {
        return caf::make_error(ec::no_such_file,
                               fmt::format("{} failed to erase {}: {}", *self,
                                           path, err.message()));
      }
      std::filesystem::remove_all(path, err);
      if (err) {
        return caf::make_error(ec::system_error,
                               fmt::format("{} failed to erase {}: {}", *self,
                                           path, err.message()));
      }
      return atom::done_v;
    },
    [](atom::status, status_verbosity, duration) -> record {
      return {};
    },
  };
}

} // namespace tenzir
