//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/package.hpp"

#include "tenzir/compile_ctx.hpp"
#include "tenzir/config.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/session.hpp"
#include "tenzir/source.hpp"
#include "tenzir/test/compile.hpp"
#include "tenzir/test/registry.hpp"
#include "tenzir/test/test.hpp"
#include "tenzir/tql2/parser.hpp"
#include "tenzir/tql2/registry.hpp"
#include "tenzir/tql2/resolve.hpp"
#include "tenzir/tql2/tokens.hpp"

#include <string>
#include <tuple>
#include <vector>

namespace tenzir {

namespace {

/// The package made of `files`, with `id` as its id.
auto load(package_files files, std::string_view id) -> package {
  auto dh = null_diagnostic_handler{};
  auto loaded = package::load(files, id, id, dh, PackageContents::entities);
  REQUIRE(loaded);
  return std::move(*loaded);
}

/// A workspace that uses the packages `ids`.
auto workspace_using(std::vector<std::string> ids) -> PackageDependencies {
  auto result = PackageDependencies{};
  for (auto& id : ids) {
    result.emplace(std::move(id), PackageDependency{});
  }
  return result;
}

/// Whether `messages` holds one that contains `part`.
auto mentions(std::vector<std::string> const& messages, std::string_view part)
  -> bool {
  return std::ranges::any_of(messages, [&](std::string const& message) {
    return message.contains(part);
  });
}

} // namespace

TEST("build_package_operator_module populates UDO source") {
  auto pkg = package{};
  pkg.id = "sourcepkg";
  pkg.name = "Source Package";
  auto op = package_operator{};
  op.tql_body = "where true";
  pkg.operators.emplace(std::vector<std::string>{"echo"}, std::move(op));
  auto dh = null_diagnostic_handler{};
  auto module
    = build_package_operator_module(pkg, dh, test::builtin_registry());
  REQUIRE(module);
  auto package_it = (*module)->defs.find("sourcepkg");
  REQUIRE(package_it != (*module)->defs.end());
  REQUIRE(package_it->second.mod != nullptr);
  auto operator_it = package_it->second.mod->defs.find("echo");
  REQUIRE(operator_it != package_it->second.mod->defs.end());
  REQUIRE(operator_it->second.op.has_value());
  auto const* udo
    = try_as<user_defined_operator>(&operator_it->second.op->inner());
  REQUIRE(udo != nullptr);
  CHECK(udo->source->index != 0);
  CHECK(udo->source->text == "where true");
  CHECK(udo->source->origin == "<packages/sourcepkg:echo>");
}

TEST("a package loads from its files") {
  auto files = package_files{
    {"package.yaml", "name: Files\n"},
    {"operators/nested/double.tql", "x = x * 2"},
    {"operators/notes.md", "not an operator"},
    {"pipelines/run.tql", "from {x: 1} | discard"},
    {"constants.tql", "let $base = 21"},
  };
  auto dh = collecting_diagnostic_handler{};
  auto loaded = package::load(files, "packages/files", "files", dh,
                              PackageContents::full);
  REQUIRE(loaded);
  CHECK(std::move(dh).collect().empty());
  // The id comes from where the files are when the manifest has none.
  CHECK_EQUAL(loaded->id, "files");
  REQUIRE_EQUAL(loaded->operators.size(), size_t{1});
  CHECK(
    loaded->operators.contains(std::vector<std::string>{"nested", "double"}));
  CHECK(loaded->pipelines.contains("run"));
  CHECK_EQUAL(loaded->lets, "let $base = 21");
  // Only entities: the pipelines stay out.
  auto entities = package::load(files, "packages/files", "files", dh,
                                PackageContents::entities);
  REQUIRE(entities);
  CHECK(entities->pipelines.empty());
  CHECK_EQUAL(entities->operators.size(), size_t{1});
}

TEST("a package declares its version and what it uses") {
  auto files = package_files{
    {"package.yaml", "name: Acme\n"
                     "version: 1.2.0\n"
                     "dependencies:\n"
                     "  base: \"^1.0\"\n"
                     "  internal: {version: \"^0.3\", git: \"https://x\"}\n"
                     "  pinned: {git: \"https://y\", rev: \"3f2a\"}\n"
                     "  tools: {path: packages/tools}\n"
                     "  any: {}\n"},
  };
  auto dh = collecting_diagnostic_handler{};
  auto loaded = package::load(files, "packages/acme", "acme", dh,
                              PackageContents::entities);
  REQUIRE(loaded);
  CHECK(std::move(dh).collect().empty());
  CHECK_EQUAL(loaded->version, Option<std::string>{"1.2.0"});
  auto const& deps = loaded->dependencies;
  REQUIRE_EQUAL(deps.size(), size_t{5});
  CHECK_EQUAL(deps.at("base").version, Option<std::string>{"^1.0"});
  CHECK_EQUAL(deps.at("internal").version, Option<std::string>{"^0.3"});
  CHECK_EQUAL(deps.at("internal").git, Option<std::string>{"https://x"});
  CHECK_EQUAL(deps.at("pinned").rev, Option<std::string>{"3f2a"});
  CHECK(not deps.at("pinned").version);
  CHECK_EQUAL(deps.at("tools").path, Option<std::string>{"packages/tools"});
  CHECK(not deps.at("any").version);
  // What it says survives a round trip through its record.
  auto again = package::parse(make_view(loaded->to_record()));
  REQUIRE(again);
  CHECK_EQUAL(again->version, loaded->version);
  CHECK_EQUAL(again->dependencies.size(), deps.size());
  CHECK_EQUAL(again->dependencies.at("internal").git,
              Option<std::string>{"https://x"});
}

TEST("a package may name what catalogs filter it by") {
  // The engine has no use for `keywords`, which supersede `categories`, and
  // takes both.
  for (auto manifest : {
         "name: A\nkeywords: [sources, mappings]\n",
         "name: A\ncategories: [sources]\n",
         "name: A\nkeywords: [sources]\ncategories: [sources]\n",
       }) {
    auto files = package_files{{"package.yaml", manifest}};
    auto dh = collecting_diagnostic_handler{};
    CHECK(package::load(files, "packages/acme", "acme", dh,
                        PackageContents::entities));
    CHECK(std::move(dh).collect().empty());
  }
}

TEST("a package states the oldest Tenzir that loads it") {
  auto load_with = [](std::string const& rest) {
    auto files = package_files{{"package.yaml", "name: A\n" + rest}};
    auto dh = collecting_diagnostic_handler{};
    auto loaded = package::load(files, "packages/acme", "acme", dh,
                                PackageContents::entities);
    auto messages = std::vector<std::string>{};
    for (auto const& diagnostic : std::move(dh).collect()) {
      messages.push_back(diagnostic.message);
      for (auto const& note : diagnostic.notes) {
        messages.push_back(note.message);
      }
    }
    return std::pair{static_cast<bool>(loaded), std::move(messages)};
  };
  auto const current
    = fmt::format("{}.{}.{}", version::major, version::minor, version::patch);
  // This Tenzir and older ones, whatever pre-release either side is.
  for (auto const& required : {
         std::string{"0.0.0"},
         std::string{"0.0.1"},
         std::string{"0.0.1-rc.1+build.5"},
         std::string{"0.0.1-alpha-1"},
         current,
         current + "-rc.1",
         current + "+build.5",
       }) {
    auto [loaded, messages]
      = load_with(fmt::format("min_tenzir_version: \"{}\"\n", required));
    CHECK(loaded);
    CHECK(messages.empty());
  }
  // A newer one, in each of its parts.
  for (auto const& required : {
         fmt::format("{}.{}.{}", version::major + 1, 0, 0),
         fmt::format("{}.{}.{}", version::major, version::minor + 1, 0),
         fmt::format("{}.{}.{}", version::major, version::minor,
                     version::patch + 1),
       }) {
    auto [loaded, messages]
      = load_with(fmt::format("min_tenzir_version: \"{}\"\n", required));
    CHECK(not loaded);
    CHECK(mentions(messages, "requires Tenzir"));
  }
  // That is what a package for a newer Tenzir fails with, not with a key
  // this one does not know, wherever the manifest states it.
  for (auto const* manifest : {
         "from_the_future: 1\nmin_tenzir_version: \"999.0.0\"\n",
         "min_tenzir_version: \"999.0.0\"\nfrom_the_future: 1\n",
       }) {
    auto [loaded, messages] = load_with(manifest);
    CHECK(not loaded);
    CHECK(mentions(messages, "requires Tenzir"));
    CHECK(not mentions(messages, "unknown key"));
  }
  // What is no version, though none of these asks for a newer Tenzir: a
  // number as YAML reads `0.1`, too few or too many parts, no value at all,
  // leading zeros, and an empty or malformed pre-release or build.
  for (auto const* required : {
         "0.1",
         "\"0.1\"",
         "\"0.1.0.0\"",
         "\"0.x.0\"",
         "\"v0.1.0\"",
         "\"\"",
         "[0, 1, 0]",
         "",
         "~",
         "null",
         "\"00.1.0\"",
         "\"0.01.0\"",
         "\"0.1.00\"",
         "\"0.0.1-\"",
         "\"0.0.1+\"",
         "\"0.0.1-rc.1+\"",
         "\"0.0.1-rc..1\"",
         "\"0.0.1-rc_1\"",
         "\"0.0.1+a+b\"",
       }) {
    auto [loaded, messages]
      = load_with(fmt::format("min_tenzir_version: {}\n", required));
    CHECK(not loaded);
    CHECK(not mentions(messages, "requires Tenzir"));
  }
}

TEST("a deployment takes a package's operators and constants from its files") {
  auto load_as = [](package_files files, PackageContents contents) {
    auto dh = null_diagnostic_handler{};
    auto loaded = package::load(files, "packages/acme", "acme", dh, contents);
    REQUIRE(loaded);
    return std::move(*loaded);
  };
  auto files = package_files{
    {"package.yaml", "name: A\n"},
    {"operators/good.tql", "where true\n"},
    {"constants.tql", "let $x = 1\n"},
  };
  auto deployed = load_as(files, PackageContents::deployment);
  CHECK_EQUAL(deployed.operators.size(), size_t{1});
  CHECK_EQUAL(deployed.lets, "let $x = 1\n");
  // The node still takes them from the manifest.
  auto manifest = package_files{
    {"package.yaml", "name: A\n"
                     "operators:\n  good:\n    definition: where true\n"
                     "lets: \"let $x = 1\"\n"},
  };
  auto installed = load_as(manifest, PackageContents::full);
  CHECK_EQUAL(installed.operators.size(), size_t{1});
  CHECK_EQUAL(installed.lets, "let $x = 1");
}

TEST("a deployment refuses a package with pipelines, contexts, config, or "
     "entities in its manifest") {
  for (auto const& [files, why] :
       std::vector<std::pair<package_files, std::string_view>>{
         {{{"package.yaml", "name: A\n"},
           {"pipelines/run.tql", "from {x: 1} | discard"}},
          "pipelines or contexts"},
         {{{"package.yaml", "name: A\npipelines:\n  run:\n    definition: "
                            "pass\n"}},
          "pipelines or contexts"},
         {{{"package.yaml", "name: A\ncontexts:\n  c:\n    type: "
                            "lookup-table\n"}},
          "pipelines or contexts"},
         {{{"package.yaml", "name: A\n"}, {"config.yaml", "inputs: {}\n"}},
          "`config.yaml` or a `config` key"},
         {{{"package.yaml", "name: A\nconfig:\n  inputs: {}\n"}},
          "`config.yaml` or a `config` key"},
         {{{"package.yaml", "name: A\noperators:\n  good:\n    "
                            "definition: where true\n"}},
          "operators in its `package.yaml`"},
         {{{"package.yaml", "name: A\nlets: \"let $x = 1\"\n"}},
          "constants in its `package.yaml`"},
       }) {
    auto dh = collecting_diagnostic_handler{};
    CHECK(not package::load(files, "packages/acme", "acme", dh,
                            PackageContents::deployment));
    auto messages = std::vector<std::string>{};
    for (auto const& diagnostic : std::move(dh).collect()) {
      messages.push_back(diagnostic.message);
    }
    CHECK(mentions(messages, why));
  }
}

TEST("a package's dependencies must be well-formed") {
  for (auto manifest : {
         "name: A\ndependencies: [base]\n",
         "name: A\ndependencies:\n  base: 1\n",
         "name: A\ndependencies:\n  base: {branch: main}\n",
         "name: A\ndependencies:\n  1base: \"^1\"\n",
       }) {
    auto files = package_files{{"package.yaml", manifest}};
    auto dh = collecting_diagnostic_handler{};
    CHECK(not package::load(files, "packages/acme", "acme", dh,
                            PackageContents::entities));
  }
}

TEST("a package's id is a name code can call it by") {
  // The tokenizer reads these as keywords or `_`, not as identifiers.
  for (auto id : {"if", "true", "self", "_", "in"}) {
    auto dh = collecting_diagnostic_handler{};
    auto named = package_files{
      {"package.yaml", fmt::format("id: \"{}\"\nname: A\n", id)}};
    CHECK(not package::load(named, "packages/acme", "acme", dh,
                            PackageContents::entities));
    auto used = package_files{
      {"package.yaml",
       fmt::format("name: A\ndependencies:\n  \"{}\": \"^1\"\n", id)}};
    CHECK(not package::load(used, "packages/acme", "acme", dh,
                            PackageContents::entities));
  }
  // Ids that only contain one are fine, and so is a hyphen.
  for (auto id : {"iff", "self_", "_x", "my-pkg"}) {
    auto dh = collecting_diagnostic_handler{};
    auto named = package_files{
      {"package.yaml", fmt::format("id: \"{}\"\nname: A\n", id)}};
    CHECK(package::load(named, "packages/acme", "acme", dh,
                        PackageContents::entities));
  }
}

TEST("a package needs its manifest") {
  auto files = package_files{{"operators/double.tql", "x = x * 2"}};
  auto dh = collecting_diagnostic_handler{};
  CHECK(not package::load(files, "packages/files", "files", dh,
                          PackageContents::entities));
  auto diagnostics = std::move(dh).collect();
  REQUIRE(not diagnostics.empty());
  CHECK_EQUAL(diagnostics.front().message, "package.yaml does not exist");
}

TEST("packages refer to each other in any order") {
  auto load = [](package_files files, std::string_view id) {
    auto dh = null_diagnostic_handler{};
    auto loaded = package::load(files, id, id, dh, PackageContents::entities);
    REQUIRE(loaded);
    return std::move(*loaded);
  };
  // `first` uses `second`, which is only added after it, and `second` refers
  // to a binding that does not exist: names resolve where they are used.
  auto packages = std::vector<package>{
    load({{"package.yaml", "name: First\n"},
          {"operators/apply.tql", "second::double"}},
         "first"),
    load({{"package.yaml", "name: Second\n"},
          {"operators/double.tql", "x = x * 2"},
          {"constants.tql", "let $base = first::$missing"}},
         "second"),
  };
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  REQUIRE(add_packages(*reg, packages, dh, nullptr,
                       PackageVisibility::all_deprecated));
  CHECK(std::move(dh).collect().empty());
  auto has_operator = [&](std::string module, std::string name) {
    auto path = entity_path{std::string{entity_pkg_packages},
                            {std::move(module), std::move(name)},
                            entity_ns::op};
    return is<entity_ref>(reg->try_get(path));
  };
  CHECK(has_operator("first", "apply"));
  CHECK(has_operator("second", "double"));
}

TEST("packages whose modules collide are not added") {
  auto make = [](std::string id) {
    auto pkg = package{};
    pkg.id = std::move(id);
    pkg.name = pkg.id;
    auto op = package_operator{};
    op.tql_body = "pass";
    pkg.operators.emplace(std::vector<std::string>{"op"}, std::move(op));
    return pkg;
  };
  auto packages = std::vector<package>{make("a-b"), make("a_b")};
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  CHECK(not add_packages(*reg, packages, dh, nullptr,
                         PackageVisibility::all_deprecated));
  // Neither was added, not even the one that came first.
  auto path = entity_path{
    std::string{entity_pkg_packages}, {"a_b", "op"}, entity_ns::op};
  CHECK(not is<entity_ref>(reg->try_get(path)));
}

TEST("a package sees only the packages it declares") {
  auto acme = load({{"package.yaml", "name: P\n"},
                    {"operators/double.tql", "x = x * 2"}},
                   "acme");
  auto tools = load({{"package.yaml", "name: P\ndependencies:\n  acme: {}\n"},
                     {"operators/twice.tql", "acme::double | acme::double"}},
                    "tools");
  auto rogue = load({{"package.yaml", "name: P\n"},
                     {"operators/sneak.tql", "acme::double"}},
                    "rogue");
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  auto declared = std::vector<package>{acme, tools};
  REQUIRE(
    add_packages(*reg, declared, dh, nullptr, PackageVisibility::declared));
  CHECK(std::move(dh).collect().empty());
  // `rogue` uses `acme` without declaring it, and fails to add rather than to
  // run, leaving the registry as it was.
  auto other = test::builtin_registry().clone();
  auto rogue_dh = collecting_diagnostic_handler{};
  auto undeclared = std::vector<package>{acme, rogue};
  CHECK(not add_packages(*other, undeclared, rogue_dh, nullptr,
                         PackageVisibility::declared));
  auto messages = std::vector<std::string>{};
  for (auto& diagnostic : std::move(rogue_dh).collect()) {
    messages.push_back(std::move(diagnostic.message));
  }
  CHECK(mentions(messages, "package `acme` is not among the dependencies"));
  auto sneak = entity_path{
    std::string{entity_pkg_packages}, {"rogue", "sneak"}, entity_ns::op};
  CHECK(not is<entity_ref>(other->try_get(sneak)));
  // Pipelines see what the workspace declares, and not what its packages do.
  auto prelude = extern_prelude(workspace_using({"tools"}));
  CHECK(
    test::compile_errors(*reg, prelude, "from {x: 1} | tools::twice | discard")
      .empty());
  CHECK(mentions(test::compile_errors(*reg, prelude,
                                      "from {x: 1} | acme::double | discard"),
                 "package `acme` is not among the dependencies"));
  // Code that a builtin writes names no package at all.
  CHECK(mentions(test::compile_errors(*reg, ExternPrelude::empty(),
                                      "from {x: 1} | tools::twice | discard"),
                 "package `tools` is not among the dependencies"));
}

TEST("a package's constants see only the packages it declares") {
  auto base = load({{"package.yaml", "name: P\n"},
                    {"constants.tql", "let $value = 21"}},
                   "base");
  auto user = load({{"package.yaml", "name: P\ndependencies:\n  base: {}\n"},
                    {"constants.tql", "let $twice = base::$value * 2"}},
                   "user");
  auto rogue = load({{"package.yaml", "name: P\n"},
                     {"constants.tql", "let $copy = base::$value"}},
                    "rogue");
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  auto declared = std::vector<package>{base, user};
  REQUIRE(
    add_packages(*reg, declared, dh, nullptr, PackageVisibility::declared));
  // `user::$twice` names `base`, which the workspace does not: it resolves
  // against what `user` may name.
  CHECK(test::compile_errors(*reg, extern_prelude(workspace_using({"user"})),
                             "from {x: user::$twice} | discard")
          .empty());
  auto other = test::builtin_registry().clone();
  auto undeclared = std::vector<package>{base, rogue};
  CHECK(not add_packages(*other, undeclared, dh, nullptr,
                         PackageVisibility::declared));
}

TEST("a declared package has to be there") {
  auto tools = load({{"package.yaml", "name: P\ndependencies:\n  acme: {}\n"},
                     {"operators/twice.tql", "pass"}},
                    "tools");
  auto packages = std::vector<package>{tools};
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  CHECK(
    not add_packages(*reg, packages, dh, nullptr, PackageVisibility::declared));
  CHECK(not require_dependencies(
    "the workspace", workspace_using({"tools", "missing"}), packages, dh));
  auto messages = std::vector<std::string>{};
  for (auto& diagnostic : std::move(dh).collect()) {
    messages.push_back(std::move(diagnostic.message));
  }
  CHECK(mentions(messages, "package `tools` uses `acme`, which is not "
                           "installed"));
  CHECK(mentions(messages, "the workspace uses `missing`, which is not "
                           "installed"));
}

TEST("packages may not use each other") {
  auto a = load({{"package.yaml", "name: P\ndependencies:\n  b: {}\n"},
                 {"operators/one.tql", "pass"}},
                "a");
  auto b = load({{"package.yaml", "name: P\ndependencies:\n  a: {}\n"},
                 {"operators/two.tql", "pass"}},
                "b");
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  auto packages = std::vector<package>{a, b};
  CHECK(
    not add_packages(*reg, packages, dh, nullptr, PackageVisibility::declared));
  auto messages = std::vector<std::string>{};
  for (auto& diagnostic : std::move(dh).collect()) {
    messages.push_back(std::move(diagnostic.message));
  }
  CHECK(mentions(messages, "packages depend on each other: `a` uses `b` uses "
                           "`a`"));
}

TEST("a package is resolved after the packages it uses") {
  // `top` comes first, but resolves only once `middle` and `bottom` have, so
  // that `middle::$value` holds what `middle` may name, `bottom` included.
  auto top = load({{"package.yaml", "name: P\ndependencies:\n  middle: {}\n"},
                   {"constants.tql", "let $value = middle::$value + 1"}},
                  "top");
  auto middle
    = load({{"package.yaml", "name: P\ndependencies:\n  bottom: {}\n"},
            {"constants.tql", "let $value = bottom::$value + 1"}},
           "middle");
  auto bottom
    = load({{"package.yaml", "name: P\n"}, {"constants.tql", "let $value = 1"}},
           "bottom");
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  auto packages = std::vector<package>{top, middle, bottom};
  REQUIRE(
    add_packages(*reg, packages, dh, nullptr, PackageVisibility::declared));
  CHECK(test::compile_errors(*reg, extern_prelude(workspace_using({"top"})),
                             "from {x: top::$value} | discard")
          .empty());
}

TEST("packages that declare nothing resolve where they are used") {
  auto broken = load({{"package.yaml", "name: P\n"},
                      {"operators/oops.tql", "does_not_exist"}},
                     "broken");
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  auto packages = std::vector<package>{broken};
  // Deprecated, but as before: a package that names what is not there adds,
  // and fails where it is used.
  REQUIRE(add_packages(*reg, packages, dh, nullptr,
                       PackageVisibility::all_deprecated));
  CHECK(mentions(test::compile_errors(*reg,
                                      ExternPrelude::all_packages_deprecated(),
                                      "from {x: 1} | broken::oops | discard"),
                 "does_not_exist"));
}

TEST("a package may not use itself") {
  // Not `self`, which TQL reads as a keyword, so no package has that id.
  auto self = load({{"package.yaml", "name: P\ndependencies:\n  loop: {}\n"},
                    {"operators/op.tql", "pass"}},
                   "loop");
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  auto packages = std::vector<package>{self};
  CHECK(
    not add_packages(*reg, packages, dh, nullptr, PackageVisibility::declared));
  auto messages = std::vector<std::string>{};
  for (auto& diagnostic : std::move(dh).collect()) {
    messages.push_back(std::move(diagnostic.message));
  }
  CHECK(mentions(messages, "package `loop` uses itself"));
}

TEST("only the package that fails is reported") {
  auto broken = load({{"package.yaml", "name: P\n"},
                      {"constants.tql", "let $value = does_not_exist()"}},
                     "broken");
  auto user = load({{"package.yaml", "name: P\ndependencies:\n  broken: {}\n"},
                    {"constants.tql", "let $copy = broken::$value"}},
                   "user");
  auto reg = test::builtin_registry().clone();
  auto dh = collecting_diagnostic_handler{};
  auto packages = std::vector<package>{user, broken};
  CHECK(
    not add_packages(*reg, packages, dh, nullptr, PackageVisibility::declared));
  for (auto& diagnostic : std::move(dh).collect()) {
    CHECK(not diagnostic.message.contains("broken::$value"));
  }
}

TEST("a dependency's version and revision are checked") {
  for (auto manifest : {
         "name: A\nversion: 1.2\n",
         "name: A\ndependencies:\n  base: 1.2\n",
         "name: A\ndependencies:\n  base: {version: 1.2}\n",
       }) {
    auto files = package_files{{"package.yaml", manifest}};
    auto dh = collecting_diagnostic_handler{};
    CHECK(not package::load(files, "packages/acme", "acme", dh,
                            PackageContents::entities));
    auto diagnostics = std::move(dh).collect();
    REQUIRE(not diagnostics.empty());
    auto hinted = std::ranges::any_of(diagnostics, [](diagnostic const& d) {
      return std::ranges::any_of(d.notes, [](diagnostic_note const& note) {
        return note.message.contains("quote it");
      });
    });
    CHECK(hinted);
  }
  auto files = package_files{
    {"package.yaml", "name: A\ndependencies:\n  base: {rev: \"3f2a\"}\n"}};
  auto dh = collecting_diagnostic_handler{};
  CHECK(not package::load(files, "packages/acme", "acme", dh,
                          PackageContents::entities));
}

} // namespace tenzir
