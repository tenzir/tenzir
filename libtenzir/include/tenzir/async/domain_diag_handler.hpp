//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/async/executor.hpp"
#include "tenzir/ir.hpp"
#include "tenzir/ref.hpp"

#include <deque>

namespace tenzir {

/// Applies the warning policy of one diagnostic domain and forwards the result
/// to the handler of its parent domain.
class DomainDiagHandler final : public DiagHandler {
public:
  DomainDiagHandler(DiagHandler& parent, ir::WarningPolicy warnings);

  auto emit(diagnostic diag) -> void override;

  auto failure() -> failure_or<void> override;

private:
  Ref<DiagHandler> parent_;
  ir::WarningPolicy warnings_;
};

/// The diagnostic handlers of all domains of a plan, indexed like
/// `ir::Plan::domains`. The root domain forwards to `root`.
class DomainDiagHandlers {
public:
  DomainDiagHandlers(ir::Plan const& plan, DiagHandler& root);

  DomainDiagHandlers(DomainDiagHandlers const&) = delete;
  DomainDiagHandlers& operator=(DomainDiagHandlers const&) = delete;

  /// The handler of the domain at index `domain` of `ir::Plan::domains`.
  auto operator[](size_t domain) -> DiagHandler&;

private:
  /// A deque so that handlers keep their address when later ones are added,
  /// as each one refers to its parent.
  std::deque<DomainDiagHandler> handlers_;
};

} // namespace tenzir
