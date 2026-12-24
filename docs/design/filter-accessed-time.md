# `accessed` time filter

The DSL gains `accessed` next to `modified`, and the timestamp value semantics are shared by both.
This note records what the field means, what a missing value does, how a backend declares it, and
which compatibility doors the change closes.

## Field semantics

`FilterInput` carries `accessed_epoch: Option<i64>`, filled from the candidate's
`TimestampMetadata.accessed`. `FilterCondition::Accessed` evaluates exactly like `Modified`, through
the same `TimeValue`:

```rust
enum TimeValue {
    RelativeDays(f64),   // 7d, 30, 0.5
    AbsoluteEpoch(i64),  // Unix seconds, UTC
}
```

Value forms, in precedence order:

1. Quoted and containing `-` or `T` → ISO 8601 (`"2024-01-01"`, `"2024-01-01T08:30:00"`). Date and
   time must be fixed width (`dddd-dd-dd`, `dd:dd:dd`); chrono's zero-elision is refused, seconds
   are limited to `00..59`.
2. All ASCII digits with at least eight significant digits after leading zeros → compact
   `YYYYMMDD`, which must be exactly eight characters. `20250115` is a date; `00000101` is not,
   and stays a relative day count.
3. Everything else is relative days: digits and a decimal point, optional `d` suffix. `12h`,
   `3days`, `-7d` and `1e3` are rejected rather than truncated to a numeric prefix.

`==` / `!=` only make sense for an absolute day, where they compare the UTC day bucket (Euclidean
division, so pre-1970 dates land in the right day). Relative days with `==` / `!=` are rejected at
parse time. `get_filter_field_definitions()` therefore exposes only `>` / `<` / `>=` / `<=` for
`modified` and `accessed`; the web field list is generated from it.

Relative conditions keep the same clock discipline as before: `should_skip` reads the clock once per
call, and `DslTraversalFilter::with_time_anchor` fixes one basis for include, exclude and all
subexpressions of a round.

## Missing values

An observation may end without an `accessed` value even on a backend that has atime: the plan may be
`InlineOnly` and the listing did not report it. The DSL treats "no value" differently per direction:

| direction | missing `modified` / `accessed` | why |
|---|---|---|
| match (whitelist) | leaf returns `LazyMatch` | a keep-biased unknown stays permissive, `Match & Lazy = Match` |
| exclude (blacklist) | leaf returns `MisMatch(Other)` | a missing value is not evidence that the entry should be dropped |

`LazyMatch` inside an `AND` would otherwise be absorbed by the other operand and silently turn a
missing timestamp into a decision. So the exclude case is decided at the leaf
(`FilterExpression::evaluate_recursive` consults `time_value_missing` before evaluating), which keeps
`AND` from swallowing it while still letting an independent `OR` branch match.

A pending observation is not a missing value: `DslTraversalFilter::required_metadata()` declares the
`Timestamps` family whenever either expression references `modified` or `accessed`, so the traversal
finishes the observation before deciding.

## Capability declaration and product-layer refusal

`MetadataCapabilities` now records per-field support through
`with_timestamp_field(TimestampField, ObservationSupport)` and
`timestamp_field_support(TimestampField)`. An undeclared field inherits the `Timestamps` family
support, so existing family-wide declarations keep their meaning and a family-level `Unsupported`
still covers every field.

S3 declares `Accessed = NotApplicable` while keeping `Timestamps = Supported`: object listings have
`Last-Modified` but no atime at all. The same inheritance would otherwise advertise fields a backend
never observes, so S3 and HDFS also declare `Created = NotApplicable` — neither can report a birth
time, and a consumer validating requested timestamps must not be told otherwise.

The product layer (deepsync `storage_factory::validate_accessed_time_support`) refuses a task whose
source declares `Accessed` as `Unsupported` or `NotApplicable` while its match/exclude expression
references `accessed`. Refusal is a `ConfigError` raised after the source is opened and before
anything is enumerated, so the task fails instead of silently degrading to "no filter". Both task
types that accept filters call it: copy (`compile_selection`, from the already-parsed expressions)
and scan (`walk_options`, for persisted and streaming scans). Only the source side is checked: the
destination's atime never feeds the DSL. The check is deliberately not run when a job is saved — a
job may be written against one source and executed against another.

## Compatibility tightening

Both repositories state that the first release carries no historical compatibility, so the following
changes are accepted rather than bridged:

- `filter_traversal` resume fingerprint rises to `data-mover DSL traversal filter v3`. Checkpoints
  written under the previous evaluation semantics (including the v2 subtree-admission gate) are
  refused with `ResumeRefusal::Mismatch` and the caller rescans from the start.
- `modified` / `accessed` no longer advertise `==` / `!=`; a client that built a relative-day equality
  from the field list would have produced a filter that could never match.
- A reference to `accessed` on a backend without atime is now a hard failure for new jobs and scans
  instead of a silently ineffective condition.
- Time values are parsed strictly. Previously a trailing unit was truncated away (`12h` meant 12 days,
  `3days` meant 3), a date could omit leading zeros (`"2024-1-1"`) or carry invalid fields, and a
  compact date longer than eight digits was cut to its first eight. All of those now fail to parse, so
  a saved filter that relied on them stops the task instead of running with a different meaning.
- `FilterInput` gains a public `accessed_epoch` field, so every literal construction must be updated;
  the workspace has no other consumers. `MetadataCapabilities` gained a private per-field array, so
  its construction and comparison surface is unchanged.

## Tests

- `crates/traversal/src/filter/tests/accessed_tests.rs`: parse accept/reject table (relative days,
  absolute dates, leading zeros, `==`/`!=` on relative days), absolute-day comparison, relative
  evaluation with a fixed anchor, and the whitelist/blacklist missing-value matrix including `AND`
  absorption and independent `OR` branches.
- `crates/traversal/src/filter.rs`: field-definition test now generates only comparison operators for
  `duration_or_date`, and each generated expression must parse.
- `crates/model/src/metadata_requirements.rs`: undeclared field inherits the family support; a
  per-field declaration overrides only that field.
- `crates/backend-s3/src/backend/metadata_tests.rs` pins the S3 declaration: `Accessed` and `Created`
  are `NotApplicable` while `Modified` stays `Supported`, so the product-layer refusal cannot be
  disarmed by silently dropping the declaration.
- `crates/backend-hdfs/src/backend/contract_tests.rs` pins the same for HDFS `Created`.
- `crates/traversal/src/filter_traversal/local_tests.rs` runs `accessed > 7d or type == dir` through
  the real Local backend and both traversal orders, so the listing's inline `accessed` reaches the
  adapter and selects exactly the file whose atime was pushed back.
- deepsync `storage_factory::tests::accessed_filter_is_rejected_when_the_source_has_no_access_time`
  covers include and exclude, the non-`accessed` pass-through, a missing expression, and a source
  that does support atime; both callers (copy and scan) route through that one helper.
- deepsync `filter_handler::time_fields_expose_duration_or_date_and_comparisons` pins the exposed
  operator list for both time fields.

## Not covered

- No test runs against a mount configured `noatime` / `relatime`, where the kernel stops updating
  atime. The DSL would then compare a stale value; it cannot detect this, and a traversal test on one
  host would not generalize to another mount.
- No real NFS or S3 walk asserts that their observation reports atime; the Local walker is the one
  covered end to end, and S3 by construction reports none.
- The `PartialMatch` / directory-pruning interaction is only exercised through the shared `modified`
  behavior; `accessed` adds no pruning logic of its own.

## Cross-repository rollout

deepsync consumes this filter through a pinned `rev`, so its side lands after this repository merges:
a `path` dependency cannot be checked out by CI, which makes the path-based manifest a local
integration setup only. The follow-up deepsync change restores the pinned revision, regenerates
`Cargo.lock`, and adds the product-layer refusal described above.
