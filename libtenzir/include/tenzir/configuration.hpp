//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2016 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/fwd.hpp"

#include "tenzir/aliases.hpp"
#include "tenzir/option.hpp"

#include <caf/actor_system_config.hpp>

#include <filesystem>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir {

struct config_file {
  std::filesystem::path path;
  Option<std::string> plugin;

  auto operator==(const config_file& rhs) const -> bool = default;
  auto operator<=>(const config_file& rhs) const -> std::strong_ordering
    = default;
};

/// @returns The config dirs of the application.
/// @param cfg The actor system config to introspect.
auto config_dirs(const caf::actor_system_config& cfg)
  -> std::vector<std::filesystem::path>;

auto config_dirs(const record& cfg) -> std::vector<std::filesystem::path>;

/// @returns The loaded config files of the application.
/// @note This function is not threadsafe.
auto loaded_config_files() -> const std::vector<config_file>&;

/// Translates the name of a `TENZIR_*` environment variable into the
/// configuration key it sets, or `None{}` for any other variable.
///
/// After the `TENZIR_` prefix, `__` separates keys and `_` becomes `-`, all in
/// lowercase. Keys outside of `caf.` and `plugins.` go under `tenzir.`. For
/// example, `TENZIR_TLS__CACERT` sets `tenzir.tls.cacert`, and
/// `TENZIR_PLUGINS__KAFKA__BOOTSTRAP__SERVERS` sets
/// `plugins.kafka.bootstrap.servers`.
auto environment_config_key(std::string_view name) -> Option<std::string>;

/// @returns The duration value of the given option.
auto get_or_duration(const caf::settings& options, std::string_view key,
                     duration fallback) -> caf::expected<duration>;

/// Bundles all configuration parameters of a Tenzir system.
class configuration : public caf::actor_system_config {
public:
  // -- constructors, destructors, and assignment operators --------------------

  configuration();

  // -- modifiers --------------------------------------------------------------

  auto parse(int argc, char** argv) -> caf::error;

  // -- configuration options --------------------------------------------------

  /// The program command line, without --caf. arguments.
  std::vector<std::string> command_line = {};

  /// The configuration files to load.
  std::vector<config_file> config_files = {};

private:
  auto embed_config(const caf::settings& settings) -> caf::error;
};

} // namespace tenzir
