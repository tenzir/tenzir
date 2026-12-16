// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/detail/diagnostic_source.hpp>
#include <tenzir/diagnostics.hpp>
#include <tenzir/source.hpp>
#include <tenzir/source_frame.hpp>

#include <algorithm>
#include <iterator>
#include <map>
#include <vector>

namespace tenzir::detail {
namespace {

// Bound the traversal and the resulting telemetry metadata independently of
// the number and size of the source files. A sample must fit a 256 KiB batch.
constexpr auto max_spans = std::size_t{1024};
constexpr auto max_reference_bytes = std::size_t{128} << 10;

// For directly introduced sources, keep the bounded excerpt representation.
constexpr auto max_excerpt_bytes = std::size_t{4} << 10;
constexpr auto max_local_source_bytes = std::size_t{64} << 10;
constexpr auto max_local_spans = std::size_t{128};
constexpr auto max_local_call_depth = std::size_t{16};

struct LineRange {
  std::size_t first;
  std::size_t last;
  std::size_t end_byte;
  bool annotated;
};

struct SourceLines {
  Source const* source{};
  std::span<const size_t> starts;
  std::vector<LineRange> ranges;
  // Absolute source byte offset to index in SourceContext::excerpts.
  std::map<std::size_t, std::int64_t> excerpts;
};

struct CallPath {
  CallSiteId id;
  std::vector<location> calls;
  std::vector<RecordedSourceFrame> frames;
};

class ExcerptProjection {
public:
  auto build(std::vector<CallPath> const& paths,
             std::vector<Source const*> const& sources)
    -> Option<SourceContext> {
    auto remaining = max_local_source_bytes;
    for (auto* source : sources) {
      if (source->text.size() > remaining) {
        return None{};
      }
      remaining -= source->text.size();
      files_.emplace_back(source, source->line_starts());
    }
    auto spans = std::size_t{};
    for (auto const& path : paths) {
      auto calls = std::size_t{};
      for (auto const& frame : path.frames) {
        calls += frame.call.size();
        spans += frame.annotations.size() + frame.call.size();
        if (calls > max_local_call_depth or spans > max_local_spans) {
          return None{};
        }
        for (auto const& call : frame.call) {
          record(call, false);
        }
        for (auto const& mark : frame.annotations) {
          record(mark, true);
        }
      }
    }
    if (auto result = project(paths, true)) {
      return result;
    }
    // Optional neighboring lines must never displace the marked source.
    return project(paths, false);
  }

private:
  auto record(auto const& span, bool annotated) -> void {
    auto& lines = files_[span.source];
    auto const& starts = lines.starts;
    auto first = lines.source->line_at(span.begin)->index;
    auto last
      = lines.source->line_at(span.end > span.begin ? span.end - 1 : span.begin)
          ->index;
    auto end = last + 1 < starts.size() ? starts[last + 1] - 1
                                        : lines.source->text.size();
    // Keep the terminating newline when the original span includes it.
    lines.ranges.emplace_back(first, last, std::max<std::size_t>(span.end, end),
                              annotated);
  }

  auto project(std::vector<CallPath> const& paths, bool include_neighbors)
    -> Option<SourceContext> {
    auto result = SourceContext{{}, {}};
    if (not capture_excerpts(result.excerpts, include_neighbors)) {
      return None{};
    }
    auto translate = [&](auto const& span) -> SourceSpan {
      auto const& excerpts = files_[span.source].excerpts;
      auto const& [offset, index]
        = *std::prev(excerpts.upper_bound(span.begin));
      return {index, span.begin - static_cast<std::int64_t>(offset),
              span.end - static_cast<std::int64_t>(offset)};
    };
    for (auto const& path : paths) {
      auto& frames = result.paths.emplace_back();
      for (auto const& frame : path.frames) {
        auto& out = frames.emplace_back(std::vector<SourceSpan>{},
                                        std::vector<SourceAnnotation>{});
        for (auto const& call : frame.call) {
          out.call.push_back(translate(call));
        }
        for (auto const& mark : frame.annotations) {
          auto span = translate(mark);
          out.annotations.emplace_back(span.excerpt, span.begin, span.end,
                                       mark.primary, mark.text);
        }
      }
    }
    auto encoded = std::string{};
    write_json(result, encoded);
    if (encoded.size() > max_excerpt_bytes) {
      return None{};
    }
    return result;
  }

  auto capture_excerpts(std::vector<Excerpt>& excerpts, bool include_neighbors)
    -> bool {
    auto remaining = max_excerpt_bytes;
    for (auto& lines : files_) {
      lines.excerpts.clear();
      auto ranges = lines.ranges;
      if (include_neighbors) {
        for (auto& range : ranges) {
          if (not range.annotated) {
            continue;
          }
          if (range.first > 0) {
            --range.first;
          }
          auto const next = range.last + 1;
          // The empty line after a final newline adds no context.
          if (next < lines.starts.size()
              and lines.starts[next] < lines.source->text.size()) {
            range.last = next;
            range.end_byte = next + 1 < lines.starts.size()
                               ? lines.starts[next + 1] - 1
                               : lines.source->text.size();
          }
        }
      }
      std::ranges::sort(ranges, {}, &LineRange::first);
      for (auto i = std::size_t{0}; i < ranges.size();) {
        auto range = ranges[i++];
        while (i < ranges.size() and ranges[i].first <= range.last + 1) {
          range.last = std::max(range.last, ranges[i].last);
          range.end_byte = std::max(range.end_byte, ranges[i].end_byte);
          ++i;
        }
        auto const begin = lines.starts[range.first];
        auto const size = range.end_byte - begin;
        if (size + lines.source->origin.size() > remaining) {
          return false;
        }
        remaining -= size + lines.source->origin.size();
        lines.excerpts.emplace(begin,
                               static_cast<std::int64_t>(excerpts.size()));
        excerpts.emplace_back(lines.source->origin,
                              static_cast<std::int64_t>(range.first + 1),
                              lines.source->text.substr(begin, size), None{});
      }
    }
    return true;
  }

  std::vector<SourceLines> files_;
};

class Capture {
public:
  explicit Capture(SourceMap const& sources) : sources_{sources} {
  }

  auto recorded(diagnostic const& value, std::string commit)
    -> Option<RecordedSourceContext> {
    if (not collect(value)) {
      return None{};
    }
    auto result = RecordedSourceContext{std::move(commit), {}, {}};
    for (auto* file : files_) {
      result.sources.push_back(file->origin);
    }
    for (auto& path : paths_) {
      result.paths.push_back(std::move(path.frames));
    }
    auto encoded = std::string{};
    write_json(result, encoded);
    if (encoded.size() > max_reference_bytes) {
      return None{};
    }
    return result;
  }

  auto excerpts(diagnostic const& value) -> Option<SourceContext> {
    if (not collect(value)) {
      return None{};
    }
    return ExcerptProjection{}.build(paths_, files_);
  }

private:
  auto collect(diagnostic const& value) -> bool {
    for (auto const& annotation : value.annotations) {
      if (annotation.source and not add(annotation)) {
        return false;
      }
    }
    return true;
  }

  auto add(diagnostic_annotation const& annotation) -> bool {
    if (span_count_ == max_spans or annotation.text.size() > remaining_bytes_) {
      return false;
    }
    ++span_count_;
    remaining_bytes_ -= annotation.text.size();
    auto path = path_for(annotation.source.callsite_index);
    if (not path) {
      return false;
    }
    // Substitution keeps the argument's byte offsets and source file, but
    // stamps it with the callee's call site. Attach its mark to the caller
    // frame where the argument was written.
    auto own = in_own_frame(annotation.source, sources_);
    auto mark = span_of(own);
    if (not mark) {
      return false;
    }
    auto caller = std::ranges::find_if(path->calls, [&](location call) {
      return call.same_origin(own);
    });
    auto frame = static_cast<size_t>(caller - path->calls.begin());
    if (frame == path->frames.size()) {
      path->frames.emplace_back(std::vector<RecordedSourceSpan>{},
                                std::vector<RecordedSourceAnnotation>{});
    }
    path->frames[frame].annotations.emplace_back(mark->source, mark->begin,
                                                 mark->end, annotation.primary,
                                                 annotation.text);
    return true;
  }

  auto path_for(CallSiteId id) -> Option<CallPath&> {
    auto found = std::ranges::find(paths_, id, &CallPath::id);
    if (found != paths_.end()) {
      return *found;
    }
    auto& path = paths_.emplace_back(id);
    while (id != 0) {
      auto call = sources_.call_site(id);
      if (not call or call->callsite_index >= id or span_count_ == max_spans) {
        return None{};
      }
      ++span_count_;
      path.calls.push_back(*call);
      id = call->callsite_index;
    }
    std::ranges::reverse(path.calls);
    for (auto call : path.calls) {
      auto span = span_of(call);
      if (not span) {
        return None{};
      }
      path.frames.emplace_back(std::vector{*span},
                               std::vector<RecordedSourceAnnotation>{});
    }
    return path;
  }

  auto span_of(location where) -> Option<RecordedSourceSpan> {
    auto source = sources_.source(where.source_index);
    if (not source or where.begin > where.end
        or where.end > source->text.size()) {
      return None{};
    }
    auto boundary = [&](std::size_t offset) {
      return offset == source->text.size()
             or (static_cast<unsigned char>(source->text[offset]) & 0xc0)
                  != 0x80;
    };
    if (not boundary(where.begin) or not boundary(where.end)) {
      return None{};
    }
    auto same_file = [&](Source const* file) {
      return file == &*source or file->fingerprint() == source->fingerprint();
    };
    auto it = std::ranges::find_if(files_, same_file);
    auto index = static_cast<std::int64_t>(it - files_.begin());
    if (it == files_.end()) {
      if (source->origin.size() > remaining_bytes_) {
        return None{};
      }
      remaining_bytes_ -= source->origin.size();
      files_.push_back(&*source);
    }
    return RecordedSourceSpan{index, where.begin, where.end};
  }

  SourceMap const& sources_;
  std::vector<Source const*> files_;
  std::vector<CallPath> paths_;
  std::size_t span_count_{};
  std::size_t remaining_bytes_{max_reference_bytes};
};

} // namespace

auto recorded_diagnostic_source(diagnostic const& value,
                                SourceMap const& sources, std::string commit)
  -> Option<RecordedSourceContext> {
  return Capture{sources}.recorded(value, std::move(commit));
}

auto diagnostic_excerpts(diagnostic const& value, SourceMap const& sources)
  -> Option<SourceContext> {
  return Capture{sources}.excerpts(value);
}

} // namespace tenzir::detail
