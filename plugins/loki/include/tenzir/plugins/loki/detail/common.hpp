//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/plugins/loki/chunk.hpp"
#include "tenzir/plugins/loki/push.hpp"

#include <tenzir/data.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/nova/array_builder.hpp>
#include <tenzir/nova/events.hpp>
#include <tenzir/option.hpp>
#include <tenzir/try.hpp>
#include <tenzir/type.hpp>

#include <algorithm>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tenzir::plugins::loki {

inline constexpr auto loki_logs_schema = std::string_view{"tenzir.loki"};

/// Top-level core fields shared by `tenzir.loki` events emitted by both
/// `from_loki` and `from_loki_storage`.
struct LokiCoreFields {
  bool timestamp = true;
  bool labels = true;
  bool line = true;
  bool structured_metadata = true;
  bool tenant = true;
};

/// Marks the matching core field in `fields` when `name` refers to one of the
/// five core `tenzir.loki` fields; returns true if matched.
inline auto apply_loki_core_projection(LokiCoreFields& fields,
                                       std::string_view name) noexcept -> bool {
  if (name == "timestamp") {
    fields.timestamp = true;
    return true;
  }
  if (name == "labels") {
    fields.labels = true;
    return true;
  }
  if (name == "line") {
    fields.line = true;
    return true;
  }
  if (name == "structured_metadata") {
    fields.structured_metadata = true;
    return true;
  }
  if (name == "tenant") {
    fields.tenant = true;
    return true;
  }
  return false;
}

/// Validates and extracts a `tenant=` argument (`string` or `list<string>`),
/// preserving first-seen order while deduplicating entries.
inline auto
parse_tenant_arg(data const& value, location source, diagnostic_handler& dh)
  -> failure_or<std::vector<std::string>> {
  auto out = std::vector<std::string>{};
  auto check_tenant = [&](std::string const& tenant) -> failure_or<void> {
    if (not is_valid_tenant_id(tenant)) {
      diagnostic::error("invalid `tenant` value `{}`", tenant)
        .primary(source)
        .hint("tenant IDs must be 1–150 bytes of `[a-zA-Z0-9!\\-_.*'()]` and "
              "must not be `.` or `..`")
        .emit(dh);
      return failure::promise();
    }
    return {};
  };
  if (auto const* s = try_as<std::string>(value)) {
    TRY(check_tenant(*s));
    out.push_back(*s);
    return out;
  }
  if (auto const* lst = try_as<list>(value)) {
    for (auto const& item : *lst) {
      auto const* s = try_as<std::string>(item);
      if (not s) {
        diagnostic::error("`tenant` list elements must be strings")
          .primary(source)
          .emit(dh);
        return failure::promise();
      }
      TRY(check_tenant(*s));
      if (not std::ranges::contains(out, *s)) {
        out.push_back(*s);
      }
    }
    if (out.empty()) {
      diagnostic::error("`tenant` list must not be empty")
        .primary(source)
        .emit(dh);
      return failure::promise();
    }
    return out;
  }
  auto inferred = type::infer(value);
  diagnostic::error("expected `string` or `list<string>` for `tenant`")
    .primary(source, "got `{}`", inferred ? inferred->kind() : type_kind{})
    .emit(dh);
  return failure::promise();
}

inline auto append_label_record(nova::FieldBuilder field,
                                std::span<Label const> labels) -> void {
  auto rec = field.record();
  for (auto const& label : labels) {
    rec.field(label.name).data(std::string_view{label.value});
  }
}

inline auto append_structured_metadata(nova::FieldBuilder field,
                                       std::span<Label const> metadata)
  -> void {
  if (metadata.empty()) {
    field.null();
  } else {
    append_label_record(field, metadata);
  }
}

inline auto append_optional_string(nova::FieldBuilder field,
                                   Option<std::string_view> value) -> void {
  if (value) {
    field.data(*value);
  } else {
    field.null();
  }
}

inline auto finish_loki_events(nova::ArrayBuilder<nova::Record>& builder,
                               std::string_view schema) -> nova::Events {
  auto data = builder.finish();
  auto const length = data.length();
  builder = nova::ArrayBuilder<nova::Record>{};
  return nova::Events{
    std::move(data),
    nova::storage::BitMap{length, true},
    nova::Events::Meta::make_empty(length, schema),
  };
}

} // namespace tenzir::plugins::loki
