# Tenzir Engine

This project lives in the Tenzir monorepo. Read the
[top-level AGENTS.md](../AGENTS.md) first for repo-wide guidance, including
what to consider when making changes.

The engine executes pipelines that collect, parse, shape, enrich, and route
telemetry. The Tenzir Query Language (TQL) describes these pipelines as
data-flow programs.

## Project structure

- `.agents/` - Agent-facing reference material
- `.docs/` - Optional local clone of the `tenzir/content` repository
- `.github/` - Pull request template, labeler, and dependabot configuration
  (CI workflows live in the repo root `.github/`)
- `cmake/` - CMake build system modules and utilities
  - Various CMake modules for dependencies
  - TenzirConfig.cmake.in - CMake configuration template
  - TenzirRegisterPlugin.cmake - Plugin registration utilities
- `libtenzir/` - Core Tenzir library
  - `include/tenzir/` - Public headers
  - `src/` - Implementation files
  - `builtins/` - Built-in operators, functions, formats, connectors, and related plugins
  - `aux/` - Vendored dependencies (CAF, simdjson, etc.)
  - `fbs/` - FlatBuffer schema definitions
  - `test/` - Unit tests
- `libtenzir_test/` - Test utilities library
- `nix/` - Nix package management
  - `package.nix` - Main package definition
  - `overlay.nix` - Nix overlay for custom packages
- `plugins/` - Additional plugins outside `libtenzir/builtins`
  - Each subdirectory is a plugin (amqp, kafka, s3, etc.)
- `python/` - Python packages and tooling
- `scripts/` - Utility and maintenance scripts
  - Platform-specific installation scripts
  - Development tools and helpers
  - Analysis and debugging utilities
- `tenzir/` - Main executable
  - `tenzir.cpp` - Main entry point
  - `services/` - System service configurations
- `test/` - Integration tests and expected outputs

## Key tasks

### Set up the checkout

Use checked-in entry points instead of invoking formatter binaries from `PATH`.
Tool versions are pinned in the repo root `lefthook.yml` and `flake.nix`.

From the repo root, for non-Nix setups, install local hooks with:

```sh
# Non-Nix
npx --yes lefthook install
# Nix, via devshell
lefthook install
```

Git runs Lefthook's `pre-push` hook automatically. Only re-run hooks manually on
failure.

### Configure the build

Run all remaining commands from `engine/`. Configure a build by selecting a CMake
preset:

```sh
cmake --list-presets
cmake --preset <preset>
```

A build is configured when its directory contains `CMakeCache.txt`.

Before configuring a new build, run `scripts/build.sh --print-build-dir` to find
an existing configured build. Reuse it unless the task specifically requires a
different configuration.

### Compile the project

Compile a configured build:

```sh
scripts/build.sh
```

Pass a target only when needed:

```sh
scripts/build.sh tenzir-unit-test
```

### Run pipelines

Use `tenzir run` to execute a TQL program:

- The first argument after `run` is the pipeline definition.
- Alternatively, pass the pipeline definition as file via `-f <path>`.
- TQL files typically end with `.tql`.
- The pipeline may read stdin as data, based on the first operator.
- The pipeline may produce data on stdout, based on the last operator.

### Run integration tests

Build `tenzir` first when testing local changes:

```sh
scripts/build.sh
# Or `uvx tenzir-test` when `tenzir-test` is not in $PATH
tenzir-test --root test
```

The suite uses the local build's `tenzir run`. To test another binary, set
`TENZIR_BINARY="/path/to/tenzir run"`: a bare `tenzir` goes to the platform
CLI.

Common `tenzir-test` options:

- `--passthrough`: Stream output to the terminal (skips reference comparison)
- `--update`: Update reference outputs (check correctness before or after)
- `--debug`: Show detailed test information
- `--match`: Filter test paths with substring or glob matching

### Run unit tests

Run unit tests using the `tenzir-unit-test` binary:

```sh
tenzir-unit-test
```

### Update documentation

User-facing documentation lives in the git-ignored `.docs/` directory, which is
an optional clone of the `tenzir/content` repository.

When changing existing behavior or adding user-facing functionality, update
`.docs/website/src/content/docs/`, create a topic branch there, and open a
companion PR against `tenzir/content`.

Skip this process for internal refactorings that do not affect the user-facing
behavior.

### Add a changelog entry

Changelog entries describe the current major version. Changes that exist only
in v6 get no entry. These include changes to the `tenzir-node` command, to the
previous command interface, and to the node's services and packages.

Tenzir Node v6 releases are cut from main and carry fixed release notes instead
of a changelog. A v6-only fix ships with a v6 release dispatched with
`bump=patch`. See
[Prepare a v6 release](../tools/release/README.md#prepare-a-v6-release).

## C++ development

Read the relevant references below before writing, reviewing, or reasoning
about C++ code. Do not assume patterns from surrounding code—older code may
deviate from current conventions.

### Core principle

Evaluate expressions per series or slice first, then iterate only when row-wise
access is necessary.

### Style

Include project headers with fully scoped paths from CMake-registered `include/`
directories, including internal helper headers; do not use relative includes.

Comments in headers state a declaration's purpose and its contract, never how
its definition works. Formats, algorithms, and implementation edge cases belong
next to the code in the `.cpp`, if anywhere. Check every header comment you
write or change against this rule before you finish. See
[Comments](.agents/references/coding-conventions.md#comments).

- [coding-conventions.md](.agents/references/coding-conventions.md): Formatting, structure, and idioms
- [naming-conventions.md](.agents/references/naming-conventions.md): Naming patterns

### APIs

- [nova.md](nova.md): Columnar data model: arrays, active masks, Arrow import, and evaluators
- [data-access.md](.agents/references/data-access.md): Reading and iterating columnar data
- [data-building.md](.agents/references/data-building.md): Constructing series and table slices
- [data-conversion.md](.agents/references/data-conversion.md): Type-to-type conversion
- [variant-access.md](.agents/references/variant-access.md): Variants and match dispatch
- [error-handling.md](.agents/references/error-handling.md): TRY, check, and failure_or
- [functions.md](.agents/references/functions.md): TQL function plugins
- [operators.md](.agents/references/operators.md): TQL operator plugins and secrets
- [database-operators.md](.agents/references/database-operators.md): Common API contract for database `from_*` and `to_*` operators
- [executor.md](.agents/references/executor.md): Executor and pipeline execution
- [operator-review.md](.agents/references/operator-review.md): TQL operator review checklist

### Cancellation

Cancellation is always the fast path. A cancelled task stops promptly and does
only the cleanup that memory safety requires, such as joining what it spawned.
When an API also needs a slow, graceful stop, such as draining connections,
flushing, or publishing pending state, have it take a `StopFlag`
(`tenzir/async/stop_flag.hpp`). Do not repurpose cancellation for it.

### Rust-inspired vocabulary and helpers

Prefer these Tenzir abstractions over direct standard-library use in new code
when they model the same concept.

#### Vocabulary types

| Prefer      | Header                   | Instead of                   | Notes                                                     |
| ----------- | ------------------------ | ---------------------------- | --------------------------------------------------------- |
| `Arc<T>`    | `tenzir/arc.hpp`         | `std::shared_ptr<T>`         | Non-null, const-propagating shared ownership              |
| `Box<T>`    | `tenzir/box.hpp`         | `std::unique_ptr<T>`         | Non-null owning indirection with copy support             |
| `Option<T>` | `tenzir/option.hpp`      | `std::optional<T>`           | Optional value with reference support and monadic helpers |
| `Atomic<T>` | `tenzir/atomic.hpp`      | `std::atomic<T>`             | Copyable and movable atomic wrapper                       |
| `Ref<T>`    | `tenzir/ref.hpp`         | `std::reference_wrapper<T>`  | Non-owning reference with `->` and `*`                    |
| `Mutex<T>`  | `tenzir/async/mutex.hpp` | `std::mutex` + separate data | Async/fiber mutex guarding owned data                     |

#### Companion helpers

| Prefer           | Header              | Instead of               | Notes                                                              |
| ---------------- | ------------------- | ------------------------ | ------------------------------------------------------------------ |
| `None`           | `tenzir/option.hpp` | `std::nullopt`           | Empty `Option` tag                                                 |
| `panic(...)`     | `tenzir/panic.hpp`  | ad-hoc fatal checks      | Fails fast with formatted message, source location, and stacktrace |
| `TRY` / `CO_TRY` | `tenzir/try.hpp`    | manual error propagation | Rust `?`-style propagation for supported result types              |

### Tooling

- [nix.md](.agents/references/nix.md): Packaging and dependencies
- [external-files.md](.agents/references/external-files.md): Third-party code integration
- [utilities.md](.agents/references/utilities.md): Helpers in tenzir::detail
- [hashing.md](.agents/references/hashing.md): Hashing infrastructure
- [parser-combinators.md](.agents/references/parser-combinators.md): Parser combinator framework
- [common-types.md](.agents/references/common-types.md): Reusable types and abstractions

## Writing tests

Choose the narrowest test that exercises the behavior users rely on:

- Add an integration test under `test/tests/...` when the behavior is visible
  from TQL, packages, connectors, formats, functions, operators, or command-line
  workflows.
- Add a C++ unit test under `libtenzir/test/...` or the plugin's `tests/`
  directory when the behavior is an internal algorithm, data structure, parser
  helper, or error path that is hard to drive through TQL.
- For `from_*`, `to_*`, and external-service plugins, test against a fixture in
  `test/fixtures/...` instead of a live service.
- Use fixture assertions for reverse testing when pipeline output is not enough.
  For example, assert that a `to_*` operator sent the expected request, body,
  headers, topic, object key, or retry pattern to the fixture.
- Keep test data small and deterministic. Avoid sleeps, live network services,
  ambient credentials, wall-clock assumptions, and order-dependent assertions
  unless the behavior under test requires them.
- Use `--update` only after checking that the new reference output is correct.

Load the `tenzir-docs` skill for the complete `tenzir-test` documentation.

### Python integration tests

Do not add or extend Python integration tests: `.py` cases in any `tenzir-test`
root (`test/tests/...` or `plugins/*/test/tests/...`) and the Python helpers
they use. Use `.tql` tests and the suite and fixture features of `tenzir-test`
instead. Python unit tests, such as those in `python/`, are not affected.

The only exception is a specific test the user manually approves. Before
writing it, explain why `tenzir-test` features do not suffice and have the user
acknowledge that:

1. Python integration tests have a ballooning runtime cost.
2. This test is still necessary.
3. The existing suite or fixture features of `tenzir-test` cannot express it.

Never infer approval from the task, earlier approvals, or review feedback.
Without a user to ask, report the gap instead.
