//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/detail/narrow.hpp>
#include <tenzir/detail/scope_guard.hpp>
#include <tenzir/nova/function_plugin.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/series_builder.hpp>
#include <tenzir/tql2/plugin.hpp>

#include <arrow/util/utf8.h>
#include <sys/stat.h>

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <unistd.h>

namespace tenzir::plugins::file_contents {

namespace {

auto read_contents(located<std::string> const& path, bool binary,
                   diagnostic_handler& dh) -> failure_or<blob> {
  if (path.inner.empty()) {
    diagnostic::error("`path` must not be empty").primary(path).emit(dh);
    return failure::promise();
  }
  auto const fpath = std::filesystem::path(path.inner);
  if (fpath.is_relative()) {
    diagnostic::error("`path` must be an absolute path").primary(path).emit(dh);
    return failure::promise();
  }
  // Open with `O_NONBLOCK` so opening a FIFO with no writer does not block
  // before `fstat()` rejects non-regular files.
  auto const fd = ::open(path.inner.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
  if (fd < 0) {
    if (errno == ENOENT) {
      diagnostic::error("could not get size of file `{}`", path.inner)
        .primary(path)
        .hint("check if the file exists")
        .emit(dh);
      return failure::promise();
    }
    diagnostic::error("could not open input file stream for `{}`: {}",
                      path.inner, std::strerror(errno))
      .primary(path)
      .emit(dh);
    return failure::promise();
  }
  auto close_fd = detail::scope_guard{[fd]() noexcept {
    ::close(fd);
  }};
  struct stat st{};
  if (::fstat(fd, &st) != 0) {
    diagnostic::error("could not get file info for `{}`: {}", path.inner,
                      std::strerror(errno))
      .primary(path)
      .emit(dh);
    return failure::promise();
  }
  if (not S_ISREG(st.st_mode)) {
    diagnostic::error("could not get size of file `{}`", path.inner)
      .primary(path)
      .hint("check if the file exists")
      .emit(dh);
    return failure::promise();
  }
  auto const size = int64_t{st.st_size};
  if (size == 0) {
    diagnostic::error("cannot read file `{}` of size 0", path.inner)
      .primary(path)
      .emit(dh);
    return failure::promise();
  }
  if (size > 10'000'000) {
    diagnostic::error("file `{}` is bigger than 10MB", path.inner)
      .primary(path)
      .note("`file_contents()` does not allow reading big files as a safety "
            "check")
      .emit(dh);
    return failure::promise();
  }
  auto content = blob{};
  content.resize(detail::narrow<size_t>(size));
  auto offset = size_t{0};
  while (offset < content.size()) {
    auto const n = ::read(fd, content.data() + offset, content.size() - offset);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      diagnostic::error("could not read input file stream for `{}`: {}",
                        path.inner, std::strerror(errno))
        .primary(path)
        .emit(dh);
      return failure::promise();
    }
    if (n == 0) {
      content.resize(offset);
      break;
    }
    offset += static_cast<size_t>(n);
  }
  auto const valid_utf8 = arrow::util::ValidateUTF8(
    reinterpret_cast<uint8_t const*>(content.data()),
    detail::narrow<int64_t>(content.size()));
  if (not binary and not valid_utf8) {
    diagnostic::error("file '{}' holds invalid UTF-8", path.inner)
      .primary(path)
      .hint("use `binary=true` to read contents as a `blob`")
      .emit(dh);
    return failure::promise();
  }
  return content;
}

struct FileContentsArgs {
  located<std::string> path;
  bool binary = false;
  nova::Data content;
};

struct FileContentsFunction {
  static auto eval(FileContentsArgs const& args, nova::EvalFrame frame)
    -> nova::Array<nova::Data> {
    return nova::repeat(args.content, frame.length());
  }
};

struct file_contents final : public nova::FunctionPlugin {
  auto describe() const -> nova::FunctionDescription override {
    auto d = nova::FunctionDescriber<FileContentsArgs, FileContentsFunction>{};
    d.positional("path", &FileContentsArgs::path);
    d.named("binary", &FileContentsArgs::binary);
    d.validate(
      [](FileContentsArgs& args, diagnostic_handler& dh) -> failure_or<void> {
        TRY(auto content, read_contents(args.path, args.binary, dh));
        if (args.binary) {
          args.content = std::move(content);
        } else {
          args.content = std::string{
            reinterpret_cast<char const*>(content.data()), content.size()};
        }
        return {};
      });
    return std::move(d).finish();
  }

  auto name() const -> std::string override {
    return "file_contents";
  }

  auto is_deterministic() const -> bool override {
    return false;
  }

  auto volatility() const -> Volatility override {
    return Volatility::stable;
  }

  auto make_function(function_invocation inv, session ctx) const
    -> failure_or<function_ptr> override {
    auto path = located<std::string>{};
    auto binary = Option<location>{};
    TRY(argument_parser2::function(name())
          .positional("path", path)
          .named("binary", binary)
          .parse(inv, ctx));
    TRY(auto content, read_contents(path, bool{binary}, ctx));
    return function_use::make([content = std::move(content),
                               binary](evaluator eval, session) -> series {
      if (binary) {
        auto b = series_builder{type{blob_type{}}};
        for (auto i = int64_t{0}; i < eval.length(); ++i) {
          b.data(content);
        }
        return b.finish_assert_one_array();
      }
      auto b = series_builder{type{string_type{}}};
      auto const view = std::string_view{
        reinterpret_cast<char const*>(content.data()), content.size()};
      for (auto i = int64_t{0}; i < eval.length(); ++i) {
        b.data(view);
      }
      return b.finish_assert_one_array();
    });
  }
};

} // namespace

} // namespace tenzir::plugins::file_contents

TENZIR_REGISTER_PLUGIN(tenzir::plugins::file_contents::file_contents)
