// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <tenzir/controller/generated/api.hpp>

namespace tenzir {

struct diagnostic;
class SourceMap;

namespace detail {

/// Plain CLI rendering for telemetry. Bound the displayed source line and
/// underline before formatting either of them.
auto render_diagnostic_prefix(diagnostic value, SourceMap const& sources,
                              std::size_t limit) -> std::string;

/// Records call sites and annotations against the immutable bytes that produced
/// them. A diagnostic without locations has empty paths. None means a known
/// location could not be recorded.
auto recorded_diagnostic_source(diagnostic const& value,
                                SourceMap const& sources, std::string commit)
  -> Option<RecordedSourceContext>;

/// Bounded excerpts for a run whose files the platform does not have.
auto diagnostic_excerpts(diagnostic const& value, SourceMap const& sources)
  -> Option<SourceContext>;

} // namespace detail
} // namespace tenzir
