//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/as_bytes.hpp>
#include <tenzir/blob.hpp>
#include <tenzir/metered_push.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin/register.hpp>
#include <tenzir/tql2/ast.hpp>
#include <tenzir/tql2/eval.hpp>
#include <tenzir/view3.hpp>

#include <string_view>
#include <utility>

#include "write_bytes.hpp"

namespace tenzir::plugins::write_all {

namespace {

struct WriteAllArgs {
  ast::field_path field;
};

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

template <class Input>
class WriteAll final : public Operator<Input, chunk_ptr> {
public:
  explicit WriteAll(WriteAllArgs args) : args_{std::move(args)} {
  }

  auto start(OpCtx& ctx) -> Task<void> override {
    egress_events_ = ctx.make_meter(MeterKind::egress_events);
    egress_bytes_ = ctx.make_meter(MeterKind::egress_bytes);
    co_return;
  }

  auto process(Input input, Push<chunk_ptr>& push, OpCtx& ctx)
    -> Task<void> override {
    if constexpr (std::same_as<Input, table_slice>) {
      co_await process_arrow(std::move(input), push, ctx);
    } else {
      co_await process_nova(std::move(input), push, ctx);
    }
  }

  auto process_nova(nova::Events input, Push<chunk_ptr>&, OpCtx& ctx)
    -> Task<void> {
    auto selected = write_bytes::resolve_field(input, args_.field, ctx);
    if (not selected) {
      co_return;
    }
    // The buffer leaves as a whole when the operator finishes, so its rows
    // count as egress only then.
    for (auto row : nova::storage::true_bits(selected->present)) {
      auto value = selected->data.get(row);
      auto invalid = false;
      match(
        value, [](nova::RowView<nova::Null>) {},
        [&](nova::RowView<nova::String> text) {
          auto bytes = as_bytes(*text);
          buffer_.insert(buffer_.end(), bytes.begin(), bytes.end());
          ++pending_events_;
        },
        [&](nova::RowView<nova::Blob> bytes) {
          buffer_.insert(buffer_.end(), (*bytes).begin(), (*bytes).end());
          ++pending_events_;
        },
        [&](auto const&) {
          invalid = true;
          diagnostic::error("field has unsupported type `{}`",
                            write_bytes::kind(value))
            .primary(args_.field)
            .hint("`write_all` supports `string` and `blob` fields")
            .emit(ctx);
        });
      if (invalid) {
        co_return;
      }
    }
    co_return;
  }

  auto process_arrow(table_slice slice, Push<chunk_ptr>&, OpCtx& ctx)
    -> Task<void> {
    auto resolved = resolve(args_.field, slice);
    if (auto* error = std::get_if<resolve_error>(&resolved)) {
      emit_resolve_error(*error, ctx);
      co_return;
    }
    auto const& selected = std::get<series>(resolved);
    if (selected.type.kind().is<null_type>()) {
      co_return;
    }
    if (selected.type.kind().is<string_type>()) {
      for (auto value : selected.values3<string_type>()) {
        if (not value) {
          continue;
        }
        auto bytes = as_bytes(*value);
        buffer_.insert(buffer_.end(), bytes.begin(), bytes.end());
      }
      co_return;
    }
    if (selected.type.kind().is<blob_type>()) {
      for (auto value : selected.values3<blob_type>()) {
        if (not value) {
          continue;
        }
        buffer_.insert(buffer_.end(), value->begin(), value->end());
      }
      co_return;
    }
    diagnostic::error("field has unsupported type `{}`", selected.type.kind())
      .primary(args_.field)
      .hint("`write_all` supports `string` and `blob` fields")
      .emit(ctx);
    co_return;
  }

  auto finalize(Push<chunk_ptr>& downstream, OpCtx&)
    -> Task<FinalizeBehavior> override {
    auto push = EgressPush{downstream, egress_bytes_};
    if (buffer_.empty()) {
      co_return FinalizeBehavior::done;
    }
    co_await push(chunk::make(std::move(buffer_)));
    egress_events_.add(std::exchange(pending_events_, 0));
    co_return FinalizeBehavior::done;
  }

  auto snapshot(Serde& serde) -> void override {
    serde("buffer", buffer_);
    serde("pending_events", pending_events_);
  }

private:
  WriteAllArgs args_;
  blob buffer_;
  /// The rows in `buffer_`, which count as egress once it is pushed.
  uint64_t pending_events_ = 0;
  Meter egress_events_;
  Meter egress_bytes_;
};

class plugin final : public virtual OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "write_all";
  }

  auto describe() const -> Description override {
    auto d
      = Describer<WriteAllArgs, WriteAll<table_slice>, WriteAll<nova::Events>>{};
    auto field = d.positional("field", &WriteAllArgs::field, "field");
    d.validate([=](DescribeCtx& ctx) -> Empty {
      auto value = ctx.get(field);
      if (value and value->path().empty()) {
        diagnostic::error("cannot write all of `this`")
          .primary(*value)
          .emit(ctx);
      }
      return {};
    });
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::write_all

TENZIR_REGISTER_PLUGIN(tenzir::plugins::write_all::plugin)
