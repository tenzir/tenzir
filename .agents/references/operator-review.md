# Operator review

Review TQL operators for correctness, resource handling, and executor behavior.

## General

- Does the operator use existing operator patterns for the same problem?
- Are blocking calls moved to `spawn_blocking(...)` or the correct external
  executor?
- Is backpressure bounded and explicit?
- Is snapshot state complete and bounded?
- Are argument validation errors located at the right source span?
- If the input and output types differ, does the operator meter, delegate
  metering to a subpipeline, or state why it does not meter? See Metering in
  `executor.md`.

## Shutdown behavior

- What happens when the source reaches end-of-stream?
- What happens when downstream completes early?
- What happens on cancellation, e.g when the pipeline is stopped?
- Which object owns each resource, and where is it released?

## Source operators

- In high-traffic scenarios, are buffers bounded?
- In low-traffic scenarios, can a single event wait unnecessarily long before
  delivery?
- Are external callbacks or helper tasks coordinated through queues or channels
  rather than mutating operator state directly?

## Optimizer hints

- Intermediate operators use `d.pushdown(...)` / `PushdownSpec` (or a preset)
  and bespoke `optimize()` overrides route filter splitting through
  `ir::PushdownTraits` + `ir::partition_filter` /
  `ir::partition_filter_by_substitution` / `ir::keep_all`?
- `PushdownSpec::stateless(...)` declares every input field/expression read
  (`read_fields`, `read_exprs`, or `reads_all_fields = true`), distinguishes
  `written_fields` from `produced_fields`, and uses accurate
  `OutputCardinality` / `preserves_prefix`?
- Supplied-but-unresolved arguments (e.g., inside `each`:
  `ctx.get_location(arg)` without `ctx.get(arg)`, or `not args_.is_resolved()`)
  fall back to a barrier instead of defaults or assertions?
- Bundle matches runtime capabilities; binding is separate from policy?
- Every accepted predicate enforced in order, remotely or with `filter2`?
- Pushed predicates exact for nulls, type mismatches, and `NaN`? Case-insensitive
  matching, `match_regex`, and `ip` literals against string columns are
  sanctioned approximations; see `database-operators.md`.
- SQL limit pushed only with the entire filter chain?
- Tests assert backend requests, not just output?
- Reference page documents `## Optimizations`? See `operators.md`.

## Sink operators

For sink operators, `prepare_snapshot()` must return only after all pending
events are processed. This ensures correctness when the snapshot flows upstream.
