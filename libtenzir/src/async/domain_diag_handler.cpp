//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async/domain_diag_handler.hpp"

#include "tenzir/detail/assert.hpp"

namespace tenzir {

DomainDiagHandler::DomainDiagHandler(DiagHandler& parent,
                                     ir::WarningPolicy warnings)
  : parent_{parent}, warnings_{warnings} {
}

auto DomainDiagHandler::emit(diagnostic diag) -> void {
  if (diag.severity == severity::warning) {
    switch (warnings_) {
      case ir::WarningPolicy::forward:
        break;
      case ir::WarningPolicy::promote:
        diag.severity = severity::error;
        break;
      case ir::WarningPolicy::suppress:
        return;
    }
  }
  parent_->emit(std::move(diag));
}

auto DomainDiagHandler::failure() -> failure_or<void> {
  return parent_->failure();
}

DomainDiagHandlers::DomainDiagHandlers(ir::Plan const& plan,
                                       DiagHandler& root) {
  TENZIR_ASSERT(not plan.domains.empty());
  TENZIR_ASSERT(not plan.domains.front().parent);
  for (auto const& domain : plan.domains) {
    // The planner appends every domain after its parent.
    if (not domain.parent) {
      TENZIR_ASSERT(handlers_.empty());
      handlers_.emplace_back(root, domain.warnings);
      continue;
    }
    // Demoting errors needs a way to stop the domain on its own, which only
    // exists for the root domain of a subpipeline.
    TENZIR_ASSERT(domain.errors == ir::ErrorPolicy::propagate);
    TENZIR_ASSERT(*domain.parent < handlers_.size());
    handlers_.emplace_back(handlers_[*domain.parent], domain.warnings);
  }
}

auto DomainDiagHandlers::operator[](size_t domain) -> DiagHandler& {
  TENZIR_ASSERT(domain < handlers_.size());
  return handlers_[domain];
}

} // namespace tenzir
