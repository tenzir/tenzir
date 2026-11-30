//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/metered_push.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/table_slice.hpp>
#include <tenzir/tql2/ast.hpp>
#include <tenzir/tql2/eval.hpp>
#include <tenzir/view3.hpp>

#include "write_bytes.hpp"

namespace tenzir::plugins::write_chunks {

namespace {

auto emit_resolve_error(resolve_error const& err, diagnostic_handler& dh)
  -> void {
  err.reason.match([&](resolve_error::field_not_found const&) {},
                   [&](resolve_error::field_not_found_no_error const&) {},
                   [&](resolve_error::field_of_non_record const& reason) {
                     diagnostic::error("type `{}` has no field `{}`",
                                       reason.type.kind(), err.ident.name)
                       .primary(err.ident)
                       .emit(dh);
                   });
}

struct WriteChunksArgs {
  ast::field_path field;
  location operator_location;
};

template <class Input>
class WriteChunks final : public Operator<Input, chunk_ptr> {
public:
  explicit WriteChunks(WriteChunksArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    egress_events_ = ctx.make_meter(MeterKind::egress_events);
    egress_bytes_ = ctx.make_meter(MeterKind::egress_bytes);
    co_return;
  }

  auto process(Input input, Push<chunk_ptr>& downstream, OpCtx& ctx)
    -> Task<void> override {
    auto push = EgressPush{downstream, egress_bytes_};
    if constexpr (std::same_as<Input, table_slice>) {
      co_await process_arrow(std::move(input), push, ctx);
    } else {
      co_await process_nova(std::move(input), push, ctx);
    }
  }

  auto process_nova(nova::Events input, Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<void> {
    auto selected = Option<nova::MaskedArray<nova::Array<nova::Data>>>{};
    if (args_.field.path().empty()) {
      auto field = input.data.field("data");
      if (not field or input.mask.and_not(field->present).any()) {
        diagnostic::warning("expected a field named `data`")
          .primary(args_.operator_location)
          .emit(ctx);
      }
      if (field) {
        selected = nova::MaskedArray{std::move(field->data),
                                     input.mask & field->present};
      }
    } else {
      selected = write_bytes::resolve_field(input, args_.field, ctx);
    }
    if (not selected) {
      co_return;
    }
    for (auto row : nova::storage::true_bits(selected->present)) {
      auto value = selected->data.get(row);
      if (auto bytes = try_as<nova::RowView<nova::Blob>>(value)) {
        co_await push(chunk::copy(**bytes));
        egress_events_.add(1);
      } else if (not is<nova::RowView<nova::Null>>(value)) {
        diagnostic::error("field has unsupported type `{}`",
                          write_bytes::kind(value))
          .primary(args_.operator_location)
          .hint("`write_chunks` expects a field of type `blob`")
          .emit(ctx);
        co_return;
      }
    }
    co_return;
  }

  auto process_arrow(table_slice slice, Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<void> {
    Option<series> selected = select_field(slice, ctx);
    if (not selected) {
      co_return;
    }
    if (selected->type.kind().is<null_type>()) {
      co_return;
    }
    if (selected->type.kind().is<blob_type>()) {
      for (auto value : selected->values3<blob_type>()) {
        if (not value) {
          continue;
        }
        co_await push(chunk::copy(*value));
      }
      co_return;
    }
    diagnostic::error("field has unsupported type `{}`", selected->type.kind())
      .primary(args_.operator_location)
      .hint("`write_chunks` expects a field of type `blob`")
      .emit(ctx);
    co_return;
  }

private:
  auto select_field(const table_slice& slice, OpCtx& ctx) -> Option<series> {
    if (not args_.field.path().empty()) {
      auto resolved = resolve(args_.field, slice);
      if (auto* error = std::get_if<resolve_error>(&resolved)) {
        emit_resolve_error(*error, ctx);
        return None{};
      }
      return std::get<series>(std::move(resolved));
    }
    // Default: look up the "data" field.
    auto batch = to_record_batch(slice);
    auto column = batch->GetColumnByName("data");
    if (not column) {
      diagnostic::warning("expected a field named `data`")
        .primary(args_.operator_location)
        .emit(ctx);
      return None{};
    }
    auto rt = try_as<record_type>(slice.schema());
    if (not rt) {
      return None{};
    }
    auto ty = rt->field("data");
    if (not ty) {
      return None{};
    }
    return series{*ty, column};
  }

  WriteChunksArgs args_;
  Meter egress_events_;
  Meter egress_bytes_;
};

class plugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "write_chunks";
  }

  auto describe() const -> Description override {
    auto d = Describer<WriteChunksArgs, WriteChunks<table_slice>,
                       WriteChunks<nova::Events>>{};
    d.optional_positional("field", &WriteChunksArgs::field, "field");
    d.operator_location(&WriteChunksArgs::operator_location);
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::write_chunks

TENZIR_REGISTER_PLUGIN(tenzir::plugins::write_chunks::plugin)
