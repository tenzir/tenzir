//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2016 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/module.hpp"

#include "tenzir/concept/parseable/parse.hpp"
#include "tenzir/concept/parseable/tenzir/schema.hpp"
#include "tenzir/concept/parseable/to.hpp"
#include "tenzir/concept/printable/to_string.hpp"
#include "tenzir/detail/env.hpp"
#include "tenzir/detail/filter_dir.hpp"
#include "tenzir/detail/installdirs.hpp"
#include "tenzir/detail/path.hpp"
#include "tenzir/detail/settings.hpp"
#include "tenzir/detail/string.hpp"
#include "tenzir/error.hpp"
#include "tenzir/file.hpp"
#include "tenzir/logger.hpp"
#include "tenzir/modules.hpp"
#include "tenzir/plugin.hpp"
#include "tenzir/session.hpp"
#include "tenzir/source.hpp"
#include "tenzir/taxonomies.hpp"
#include "tenzir/tql2/parser.hpp"
#include "tenzir/tql2/registry.hpp"

#include <caf/actor_system_config.hpp>
#include <caf/deserializer.hpp>

#include <filesystem>
#include <iostream>
#include <string_view>

namespace tenzir {

caf::expected<module> module::merge(const module& s1, const module& s2) {
  auto result = s2;
  for (const auto& t : s1) {
    if (const auto* u = s2.find(t.name())) {
      if (t != *u and t.name() == u->name()) {
        // Type clash: cannot accommodate two types with same name.
        return caf::make_error(ec::format_error,
                               fmt::format("type clash: cannot accommodate two "
                                           "types with the same name: {}",
                                           t.name()));
      }
    } else {
      result.types_.push_back(t);
    }
  }
  return result;
}

auto module::combine(const module& s1, const module& s2) -> module {
  auto result = s1;
  for (const auto& t : s2) {
    if (auto* x = result.find(t.name())) {
      *x = t;
    } else {
      result.add(t);
    }
  }
  return result;
}

bool module::add(module::value_type t) {
  if (find(t.name()) != nullptr) {
    return false;
  }
  types_.push_back(std::move(t));
  return true;
}

module::value_type* module::find(std::string_view name) {
  for (auto& t : types_) {
    if (t.name() == name) {
      return &t;
    }
  }
  return nullptr;
}

const module::value_type* module::find(std::string_view name) const {
  for (const auto& t : types_) {
    if (t.name() == name) {
      return &t;
    }
  }
  return nullptr;
}

module::const_iterator module::begin() const {
  return types_.begin();
}

module::const_iterator module::end() const {
  return types_.end();
}

size_t module::size() const {
  return types_.size();
}

bool module::empty() const {
  return types_.empty();
}

void module::clear() {
  types_.clear();
}

bool operator==(const module& x, const module& y) {
  return x.types_ == y.types_;
}

detail::stable_set<std::filesystem::path>
get_module_dirs(const caf::actor_system_config& cfg) {
  const auto bare_mode = caf::get_or(cfg, "tenzir.bare-mode", false);
  detail::stable_set<std::filesystem::path> result;
  const auto datadir = detail::install_datadir();
  result.insert(datadir / "schema");
  for (const auto& plugin : plugins::get()) {
    auto dir = datadir / "plugin" / plugin->name() / "schema";
    auto err = std::error_code{};
    if (std::filesystem::exists(dir, err)) {
      result.insert(std::move(dir));
    }
  }
  if (not bare_mode) {
    result.insert(detail::install_configdir() / "schema");
    if (auto xdg_config_home = detail::getenv("XDG_CONFIG_HOME")) {
      result.insert(std::filesystem::path{*xdg_config_home} / "tenzir"
                    / "schema");
      result.insert(std::filesystem::path{*xdg_config_home} / "tenzir"
                    / "schema");
    } else if (auto home = detail::getenv("HOME")) {
      result.insert(std::filesystem::path{*home} / ".config" / "tenzir"
                    / "schema");
      result.insert(std::filesystem::path{*home} / ".config" / "tenzir"
                    / "schema");
    }
  }
  if (auto dirs = detail::unpack_config_list_to_vector<std::string>( //
        cfg, "tenzir.schema-dirs")) {
    for (const auto& dir : *dirs) {
      result.insert(detail::path_from_utf8(dir));
    }
  }
  return result;
}

caf::error
load_symbols(const std::filesystem::path& module_file, symbol_map& local) {
  if (module_file.empty()) {
    return caf::make_error(ec::filesystem_error, "empty path");
  }
  auto str = read_file(module_file, {.source = FileSource::stream});
  if (not str) {
    return caf::make_error(ec::filesystem_error, str.unwrap_err());
  }
  auto const& bytes = str.unwrap();
  auto text = std::string_view{
    bytes.empty() ? "" : reinterpret_cast<char const*>(bytes.data()),
    bytes.size()};
  auto p = symbol_map_parser{};
  if (not p(text, local)) {
    return caf::make_error(ec::parse_error, "failed to load symbols from",
                           detail::path_to_utf8(module_file));
  }
  return caf::none;
}

caf::expected<symbol_map>
load_symbols(const detail::stable_set<std::filesystem::path>& module_dirs,
             size_t max_recursion) {
  if (max_recursion == 0) {
    return ec::recursion_limit_reached;
  }
  symbol_map global_symbols;
  for (const auto& dir : module_dirs) {
    TENZIR_VERBOSE("loading schemas from {}", dir);
    std::error_code err{};
    if (not std::filesystem::exists(dir, err)) {
      TENZIR_DEBUG("{} skips non-existing directory: {}", __func__, dir);
      continue;
    }
    auto filter = [](const std::filesystem::path& f) {
      return f.extension() == ".schema";
    };
    auto module_files
      = detail::filter_dir(dir, std::move(filter), max_recursion);
    if (not module_files) {
      return caf::make_error(ec::filesystem_error,
                             fmt::format("failed to filter schema dir at {}: "
                                         "{}",
                                         dir, module_files.error()));
    }
    symbol_map local_symbols;
    for (const auto& f : *module_files) {
      TENZIR_DEBUG("loading schema {}", f);
      if (auto err = load_symbols(f, local_symbols); err.valid()) {
        return err;
      }
    }
    auto r = symbol_resolver{global_symbols, local_symbols, true};
    auto directory_module = r.resolve();
    if (not directory_module) {
      return caf::make_error(ec::format_error, "failed to resolve types in",
                             detail::path_to_utf8(dir),
                             directory_module.error().context());
    }
    local_symbols.merge(std::move(global_symbols));
    global_symbols = std::move(local_symbols);
    // We are doing a lazy conversion here.
    TENZIR_ASSERT(directory_module->empty());
  }
  return global_symbols;
}

auto translate_builtin_type(std::string_view name) -> Option<type> {
  using namespace std::string_view_literals;
  using p = std::pair<std::string_view, type>;
  const static auto m = std::unordered_map<std::string_view, type>{
    p{"bool"sv, bool_type{}},
    p{"int"sv, int64_type{}},
    p{"uint"sv, uint64_type{}},
    p{"float"sv, double_type{}},
    p{"duration"sv, duration_type{}},
    p{"time"sv, time_type{}},
    p{"string"sv, string_type{}},
    p{"blob"sv, blob_type{}},
    p{"ip"sv, ip_type{}},
    p{"subnet"sv, subnet_type{}},
    p{"null"sv, null_type{}},
    p{"secret"sv, secret_type{}},
  };
  const auto it = m.find(name);
  if (it != m.end()) {
    return it->second;
  }
  return None{};
}

caf::expected<symbol_map2>
load_symbols2(const detail::stable_set<std::filesystem::path>& module_dirs,
              size_t max_recursion) {
  auto res = symbol_map2{};
  if (max_recursion == 0) {
    return ec::recursion_limit_reached;
  }
  for (const auto& dir : module_dirs) {
    TENZIR_VERBOSE("loading schemas from {}", dir);
    std::error_code err{};
    if (not std::filesystem::exists(dir, err)) {
      TENZIR_DEBUG("{} skips non-existing directory: {}", __func__, dir);
      continue;
    }
    auto filter = [](const std::filesystem::path& f) {
      return f.extension() == ".tql";
    };
    auto module_files
      = detail::filter_dir(dir, std::move(filter), max_recursion);
    if (not module_files) {
      return module_files.error();
    }
    for (const auto& f : *module_files) {
      TENZIR_DEBUG("loading schema {}", f);
      auto str = read_file(f, {.source = FileSource::stream});
      if (not str) {
        return caf::make_error(ec::filesystem_error, str.unwrap_err());
      }
      auto source_map = SourceMap{};
      auto const& bytes = str.unwrap();
      auto text = std::string{
        bytes.empty() ? "" : reinterpret_cast<char const*>(bytes.data()),
        bytes.size()};
      auto source
        = Source::new_source(std::move(text), detail::path_to_utf8(f), true);
      source_map.add_source(source);
      auto dh = make_diagnostic_printer(source_map, color_diagnostics::yes,
                                        std::cerr);
      auto reg = global_registry();
      auto sp = session_provider::make(*dh, *reg);
      auto ast = parse(*source, sp.as_session());
      if (not ast) {
        return ec::silent;
      }
      auto failed = false;
      for (auto& stmt : ast->body) {
        match(
          stmt, [](ast::type_stmt&) {},
          [&dh = *dh, &failed](auto& x) {
            diagnostic::error("expected type statement").primary(x).emit(dh);
            failed = true;
          });
      }
      if (failed) {
        return ec::silent;
      }
      for (auto& stmt : ast->body) {
        auto& t = as<ast::type_stmt>(stmt);
        const auto [_, success]
          = res.try_emplace(std::move(t.name.id.name), std::move(t.type));
        if (not success) {
          diagnostic::error("type `{}` already exists", t.name.id.name)
            .primary(t.name.get_location())
            .emit(*dh);
          return ec::silent;
        }
      }
    }
  }
  auto dh = make_diagnostic_printer(color_diagnostics::yes, std::cerr);
  struct visitor {
    visitor(symbol_map2& res, diagnostic_handler& dh) : res{res}, dh{dh} {
    }

    auto validate() -> caf::expected<void> {
      for (const auto& [name, def] : res) {
        TENZIR_ASSERT(recursed.empty());
        auto t = translate_builtin_type(name);
        if (t) {
          diagnostic::error("cannot redefine builtin type `{}`", name).emit(dh);
          return ec::silent;
        }
        TRY(validate_name(name));
      }
      return {};
    }

  private:
    auto validate_name(std::string_view name) -> caf::expected<void> {
      if (checked.contains(name)) {
        return {};
      }
      auto t = translate_builtin_type(name);
      if (t) {
        return {};
      }
      auto it = res.find(name);
      if (it == res.end()) {
        diagnostic::error("could not resolve name `{}`", name).emit(dh);
        return ec::silent;
      }
      auto [_, success] = recursed.insert(name);
      if (not success) {
        diagnostic::error("found recursion in type `{}`", name).emit(dh);
        return ec::silent;
      }
      auto r = match(it->second);
      auto x = recursed.erase(name);
      TENZIR_ASSERT(x == 1);
      return r;
    }

    auto match(const ast::type_def& def) -> caf::expected<void> {
      return tenzir::match(
        def,
        [this](const ast::type_name& name) {
          return validate_name(name.id.name);
        },
        [this](const ast::record_def& def) -> caf::expected<void> {
          for (auto& field : def.fields) {
            TRY(match(field.type));
          }
          return {};
        },
        [this](const ast::list_def& def) -> caf::expected<void> {
          return match(def.type);
        });
    }
    symbol_map2& res;
    diagnostic_handler& dh;
    std::set<std::string_view> recursed;
    std::set<std::string_view> checked;
  };
  TRY((visitor{res, *dh}).validate());
  return res;
}

caf::expected<symbol_map> load_symbols(const caf::actor_system_config& cfg) {
  return load_symbols(get_module_dirs(cfg));
}

auto load_taxonomies(const caf::actor_system_config& cfg)
  -> caf::expected<taxonomies> {
  std::error_code err{};
  auto dirs = get_module_dirs(cfg);
  concepts_map concepts;
  for (const auto& dir : dirs) {
    TENZIR_DEBUG("loading taxonomies from {}", dir);
    const auto dir_exists = std::filesystem::exists(dir, err);
    if (err) {
      TENZIR_WARN("failed to open directory {}: {}", dir, err.message());
    }
    if (not dir_exists) {
      continue;
    }
    auto yamls = load_yaml_dir(dir);
    if (not yamls) {
      return yamls.error();
    }
    for (auto& [file, yaml] : *yamls) {
      TENZIR_DEBUG("extracting taxonomies from {}", file.string());
      if (auto err = convert(yaml, concepts); err.valid()) {
        return caf::make_error(ec::parse_error,
                               "failed to extract concepts from file",
                               file.string(), err.context());
      }
    }
  }
  return tenzir::taxonomies{std::move(concepts)};
}

} // namespace tenzir
