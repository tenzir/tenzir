//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async/domain_diag_handler.hpp"

#include "tenzir/test/test.hpp"

#include <vector>

namespace tenzir {

namespace {

/// Records the severity of every diagnostic it receives.
class RecordingDiagHandler final : public DiagHandler {
public:
  auto emit(diagnostic diag) -> void override {
    if (diag.severity == severity::error) {
      failed = true;
    }
    severities.push_back(diag.severity);
  }

  auto failure() -> failure_or<void> override {
    if (failed) {
      return failure::promise();
    }
    return {};
  }

  std::vector<severity> severities;
  bool failed = false;
};

/// Builds a plan whose domains nest in the given order, outermost first, and
/// returns the index of the innermost one.
auto nest(ir::Plan& plan, std::vector<ir::WarningPolicy> policies) -> size_t {
  auto current = size_t{0};
  for (auto policy : policies) {
    plan.domains.push_back(ir::Domain{
      .parent = current,
      .warnings = policy,
    });
    current = plan.domains.size() - 1;
  }
  return current;
}

auto emit_both(DiagHandler& dh) -> void {
  diagnostic::warning("w").emit(dh);
  diagnostic::error("e").emit(dh);
}

} // namespace

TEST("root domain forwards everything") {
  auto plan = ir::Plan{};
  auto root = RecordingDiagHandler{};
  auto domains = DomainDiagHandlers{plan, root};
  emit_both(domains[0]);
  CHECK_EQUAL(root.severities,
              (std::vector{severity::warning, severity::error}));
  CHECK(domains[0].failure().is_error());
}

TEST("strict promotes warnings") {
  auto plan = ir::Plan{};
  auto inner = nest(plan, {ir::WarningPolicy::promote});
  auto root = RecordingDiagHandler{};
  auto domains = DomainDiagHandlers{plan, root};
  diagnostic::warning("w").emit(domains[inner]);
  CHECK_EQUAL(root.severities, std::vector{severity::error});
  CHECK(domains[inner].failure().is_error());
}

TEST("quiet suppresses warnings but not errors") {
  auto plan = ir::Plan{};
  auto inner = nest(plan, {ir::WarningPolicy::suppress});
  auto root = RecordingDiagHandler{};
  auto domains = DomainDiagHandlers{plan, root};
  emit_both(domains[inner]);
  CHECK_EQUAL(root.severities, std::vector{severity::error});
}

TEST("quiet around strict keeps promoted warnings") {
  auto plan = ir::Plan{};
  auto inner
    = nest(plan, {ir::WarningPolicy::suppress, ir::WarningPolicy::promote});
  auto root = RecordingDiagHandler{};
  auto domains = DomainDiagHandlers{plan, root};
  emit_both(domains[inner]);
  CHECK_EQUAL(root.severities, (std::vector{severity::error, severity::error}));
}

TEST("strict around quiet drops warnings") {
  auto plan = ir::Plan{};
  auto inner
    = nest(plan, {ir::WarningPolicy::promote, ir::WarningPolicy::suppress});
  auto root = RecordingDiagHandler{};
  auto domains = DomainDiagHandlers{plan, root};
  emit_both(domains[inner]);
  CHECK_EQUAL(root.severities, std::vector{severity::error});
}

TEST("sibling domains are independent") {
  auto plan = ir::Plan{};
  auto quiet = nest(plan, {ir::WarningPolicy::suppress});
  auto strict = nest(plan, {ir::WarningPolicy::promote});
  auto root = RecordingDiagHandler{};
  auto domains = DomainDiagHandlers{plan, root};
  diagnostic::warning("w").emit(domains[quiet]);
  diagnostic::warning("w").emit(domains[0]);
  diagnostic::warning("w").emit(domains[strict]);
  CHECK_EQUAL(root.severities,
              (std::vector{severity::warning, severity::error}));
}

} // namespace tenzir
