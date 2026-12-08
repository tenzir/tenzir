//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/data.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/location.hpp"
#include "tenzir/nova/record_array.hpp"
#include "tenzir/ref.hpp"

#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

namespace tenzir::nova {

struct ConstantArgument;

} // namespace tenzir::nova

namespace tenzir::ocsf {

struct ObservableSelection {
  enum class Mode { explicit_types, defaults };

  std::vector<int64_t> types;
  Mode mode = Mode::explicit_types;
};

auto parse_ocsf_observable_types(
  Option<nova::ConstantArgument> const& selection, diagnostic_handler& dh)
  -> failure_or<ObservableSelection>;

/// The rows of a batch that share one OCSF schema.
struct ObservableGroup {
  Ref<nova::storage::BitMap const> rows;
  Ref<type const> schema;
  std::string_view version;
};

/// Appends the selected observables of every group's rows to `observables`.
/// The groups must select disjoint rows.
auto append_ocsf_observables(nova::Array<nova::Record> input,
                             std::span<ObservableGroup const> groups,
                             ObservableSelection const& selection,
                             location self, diagnostic_handler& dh)
  -> nova::Array<nova::Record>;

} // namespace tenzir::ocsf
