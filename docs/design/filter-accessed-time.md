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
parse time. `get_filter_field_definitions()` exposes all six comparisons for
`modified` and `accessed`; the web field list is generated from it.

Relative conditions keep the same clock discipline as before: `should_skip` reads the clock once per
call, and `DslTraversalFilter::with_time_anchor` fixes one basis for include, exclude and all
subexpressions of a round.

For `dir_date` literals, YYMMDD (20YY), YYYYMMDD and dashed calendar dates must represent
real days. The dashed form still permits unpadded months and days such as `2024-1-1`.
The existing timestamp form also compares equality and inequality by UTC day.
For example, `1969-12-31T12:00:00` belongs to December 31. Directory names and ancestor components skip invalid calendar candidates
and keep looking for the next valid date. An undated directory or file passes the
include date test when its ancestors pass. It never matches an exclude date test.
A matching excluded directory prunes its subtree.

An include OR can prune a subtree only if **both** branches rule out all descendants.
With `path == k or accessed < 7d`, an old directory x is skipped but x/recent can still
match. Two disjoint path predicates can still prune x. In
`path == k or (accessed < 7d and path == j)`, a time mismatch on directory x must
still allow the path predicate to rule out its descendants. Directory j can contain
recent matches.

An include AND must also check for subtree constraints outside an OR. For example,
`(path == k or accessed < 7d) and dir_date <= 20240301` prunes an old directory
`20240501` even if it contains a recently accessed file. An exclude that only hides
that directory cannot override the include's pruning decision.

An exclude OR must retain a subtree exclusion from either side. In
`accessed < 7d or (path == 'logs/**' and modified < 30d)`, a recently accessed
`logs/2024` directory is hidden. A recent mtime also prunes its descendants.
A missing mtime leaves them eligible for individual checks. Both results hold
in either operand order. Files keep their short-circuit behavior.

A negated path can change below a directory. With the exclude
`accessed < 7d or path != 'k/**/keep'`, a recently accessed `k/a` stays hidden
while an old `k/a/keep` remains eligible and an old `k/a/drop` is excluded.
A suffix mismatch after `**` gives only a partial directory match in an exclude.
A disjoint fixed prefix or an independent subtree exclusion can still prune.

Every include `dir_date` checks dated parent components relative to the traversal
root. If a required observation fails, traversal reports the child failure and
still lists that directory. Its descendants must enforce the date even when the
parent was never evaluated. A sibling can also keep a subtree open without
reactivating a date branch that already rejected an ancestor. For example,
`dir_date <= 20240301 or accessed < 7d` selects only recent files beneath
`20240501`, including beneath `20240501/20240101`. A dated file name is never
treated as a directory. The adapter supplies the same relative path on resume.
For exclusions the whole expression must prove pruning on one dated ancestor.
Only its path, name, extension and directory type are known. Time and size
cannot be borrowed from the descendant. Entry-only matches never prune.
Direct `should_skip` callers that omit the path can only test the current entry.

## Checkpoints and directory access times

Listing a directory can refresh its atime. A fixed clock freezes the comparison
basis only. Blocks re-lists ancestors to rediscover pending siblings. Unordered
can discard a frontier entry when its ancestor will be listed again. Neither
checkpoint stores the old directory atime.

For example, with the exclusion `path == b and accessed < 7d`, listing an old
directory `b` can turn a later visit into a prune, losing the pending `b/old`.
An ordinary traversal keeps its normal selection and pruning behavior. If an
exclusion can use atime to prune, the DSL returns no resume key. Both enabling
checkpoints and supplying a saved checkpoint fail before listing with
`ResumeRefusal::FilterNotResumable`, even with a fixed anchor. This includes
automatic recovery in checkpoint mode. Use an ordinary scan without a checkpoint
for these rules. Restarting a scan evaluates current metadata.

Admission checks full directory matches separately from subtree exclusions.
An OR carries either independent prune. An AND requires a prune on one side
and a full match on the other. Type guards are evaluated for directories.
Globs and ranges are treated conservatively, without proving mutual exclusion.
Includes, entry-only access-time filters and `accessed < 7d or path == b` remain
resumable. Replayed entries use their current timestamps.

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
finishes the observation before deciding. When the role cannot answer the plan from the
listing, traversal checks the individual filter fields before reusing a partial timestamp value.
An authorized point lookup fills missing fields and preserves other listed times. An explicit
listed answer remains final, and `InlineOnly` never authorizes a lookup. For version histories
only the current version needs the filter fields.

## Timestamp fields and backend assignments

`TimestampMetadata` carries four independent fields: `{ accessed, modified, changed, created }`.
`changed` is POSIX `ctime` / SMB `ChangeTime` (change evidence), never a creation time; it is
observation-only. The built-in adapters use `has_read_only_fields()` to refuse it in
`Metadata::apply` and preflight the entire `apply_bound_entry` batch before any destination
mutation. CIFS maps writable `created` to `CreationTime`. Local and NFS reject it.
Local and NFS check both fields in batch order. For the first invalid timestamp they report the zero-based
`failed_index`, `completed = 0` and `write_unconfirmed = false`. This lets the planner record
the timestamp refusal and resend the other pending families in order. Unsupported binding
kinds still fail the whole batch. Timestamp preflight does not establish identity. A retry
keeps the original binding, so a replacement is refused even if all mutations were removed.

NFS listing and GETATTR require mtime whenever the observation plan requests timestamps.
Missing mtime yields a permanent protocol failure even when atime or ctime is available.
Under `InlineOnly` and `BestEffort`, the adapter also preserves any available atime
and ctime for filtering. Traversal reports the missing mtime even for filtered files.
Inventory and purge must honor that failure. Under `Required`, missing mtime fails the
family. Omitting the timestamp family still yields `NotRequested`.
An NFS listing missing requested ownership attributes reports the same permanent
protocol failure as GETATTR under `InlineOnly`. Available timestamps survive that
failure. The failure prevents source purge even for an empty directory.
When ownership itself is `BestEffort` or `Required` and the listing has no
ownership attributes, traversal leaves that family pending for a point lookup.
The lookup preserves listed timestamps. Only its final result determines the
ownership value, observation failure or required child failure. Splitting the request
preserves required timestamp checks. An ownership lookup failure still reports earlier
optional timestamp failures before the child failure. Conversely, required timestamp
validation preserves optional failures from the completed ownership lookup. A role
that rejects required metadata before returning a snapshot can still supply independent
inline failures without authorizing another lookup. Enabling I/O for timestamps alone
does not authorize an ownership lookup.

When the listing establishes a required filter dependency failure, traversal reports
that failure with its original class and transience, subject to the existing
disappearance check. A metadata NotFound triggers only a non-following stat
of the child. Only a confirmed absence counts as vanished. If the entry exists
or a child-level error prevents confirmation, ordinary traversal reports a
transient Conflict and still visits the directory. Session failures propagate.
Traversal also reports independent optional failures already available from
the listing. It skips output-only lookups,
including an optional owner lookup, in both traversal orders and with or without
controlled recovery. This also applies when another filter dependency still needs
I/O. If no required dependency has failed, pending families follow the observation
plan. Full output observation without a filter still collects independent failures.
For NFS, a listed owner or group known to be unmappable rejects required
ownership as permanent Unsupported before an ACL or xattr lookup, just as
GETATTR does. Missing ownership attributes can still require a lookup.

Consumer-completed traversal records settled inline failures before a point
lookup, filter diagnostics before queuing a child for an observation permit,
symlink metadata failures before reading the link target, and each
version’s failures before observing the next version. This applies with and
without controlled recovery.
Cancellation or an exhausted reconnect window drains those facts. A successful
retry emits each distinct failure once before the entry. Two children with the
same failure class retain separate diagnostics.

The consumer keeps a cancellation fallback for every observed failure. Only
facts that a later read or identity check might replace need a second copy
for page assembly. A final result carries its own diagnostics. When earlier
and final observations overlap, traversal compares path, version, family,
class and transience within that child. The first occurrence fixes the delivery
position even when the same failure recurs on a successful retry. New diagnostics
follow the earlier ones, before the child entry.

When the destination stores mtime, an automatic or captured copy that requests
timestamps and lacks mtime propagates any retained timestamp failure, including
its original retry classification. This applies to BestEffort too. Without such a
failure, RequireExact and AllowKnownLoss reject a nonempty partial value lacking
mtime as a permanent protocol error. An all-absent object-store observation with
no failure remains eligible. The general planner reports dropped fields without queuing an empty timestamp mutation.
An empty or change-only observation has no writable times to lose. For a timestamp target
marked `NotApplicable`, all three copy policies report `NotApplicable` with no loss or skip.

CIFS `ReadSource::describe` exposes LastWriteTime and ChangeTime from the same CREATE
response as the file ID. Listed entries use QUERY_DIRECTORY. `Namespace::stat`
projects only the entry facts and carries no inline timestamps.
During automatic transfer a mismatch on either timestamp in the subsequent bound observation
causes a source conflict before prefix reuse, even if the file ID is stable.

An mtime-only NFS observation permits copying that timestamp. Checkpoint discovery also
requires a nonempty content version for a stable file handle. A fresh bound stat that disagrees
with the descriptor on mtime or ctime causes a source conflict even if atime is absent.
Metadata observation and planning errors take precedence. Without ctime, a successfully planned
ordinary or expert copy with discovery enabled returns a permanent source `Unsupported` before preparing the destination, preserving
existing progress and the final file. Explicit `AtomicReplace` copies from zero. See the
[recovery binding rules](../architecture/storage-transfer-architecture.md).

| backend | `accessed` | `modified` | `changed` | `created` |
|---|---|---|---|---|
| Local | `atime` | `mtime` | unix `ctime` (`statx`/`stat`) | `btime` (`statx` when the filesystem reports it) |
| NFS | `atime` | `mtime` | `ctime` (`time_metadata`) | none — NFSv3 has no birth time and NFSv4 `time_create` is unused |
| S3 | none | `Last-Modified` | none | none |
| HDFS | `atime` | `mtime` | none | none |
| CIFS | `LastAccessTime` | `LastWriteTime` | `ChangeTime` | `CreationTime` |

Snapshot format `VERSION` rises to 12 to encode `changed`; v11 snapshots are refused.

## Capability declaration and startup refusal

`MetadataCapabilities` records per-field support through
`with_timestamp_field(TimestampField, ObservationSupport)` and
`timestamp_field_support(TimestampField)` for all four fields. An undeclared field inherits the
declared `Timestamps` default. When at least one field explicitly declares `Supported`,
`support(Timestamps)` returns `Supported` for admission and I/O planning. For example, a
role with an `Unsupported` default and a supported `Accessed` field may fetch atime in
`BestEffort` or `Required` mode. `InlineOnly` still forbids a lookup and an undeclared
`Modified` field still fails filter validation. An explicit `Unknown` overrides the
default for that field and fails validation. Custom roles that use the
default `Unknown` must declare support before a filter can depend on even `modified`. Field
support describes backend capability. It does not guarantee a value on each entry.

S3 declares `Accessed = NotApplicable` while keeping `Timestamps = Supported`: object listings have
`Last-Modified` but no atime at all. The same inheritance would otherwise advertise fields a backend
never observes, so S3 declares `Changed` / `Created = NotApplicable`, HDFS declares `Changed` /
`Created = NotApplicable`, NFS declares `Created = NotApplicable`, and non-unix Local declares
`Changed = NotApplicable`. A consumer validating requested timestamps must not be told otherwise.

The model owns the capability rule. Traversal and consumers share it at their respective boundaries.

- `MetadataCapabilities::validate_timestamp_fields(TimestampFields)` is the single no-I/O support
  rule: only `Supported` is sufficient, while `Unsupported`, `NotApplicable` and `Unknown` are
  refused, and it returns the first offending `TimestampField`.
- `TraversalFilter::required_timestamp_fields()` declares which individual fields `decide` reads;
  `DslTraversalFilter` derives it from `referenced_fields()` (`accessed` / `modified`). The default
  is `TimestampFields::NONE` for filters that never read timestamps; wrappers that compose another
  filter must forward its dependencies explicitly so no traversal path bypasses the check.
  Declaring any timestamp field also makes the family a dependency for admission and resume.
  The caller still chooses the observation mode.
- `configuration::validate` composes both on every `TraversalRequest` startup and returns
  `TraversalConfigurationError::UnsupportedTimestampField(field)` before any listing or metadata I/O.
  Omission of a filter dependency takes precedence. Field validation then runs before the
  required-family check, so even an unsupported timestamp family names the offending filter
  field. A required family whose effective support is `Unsupported` still reports
  `UnsupportedMetadata` when no field dependency takes precedence.

After opening the source, consumers must run
`capabilities.validate_timestamp_fields(filter.required_timestamp_fields())` **before** any
scan reset, generation creation or destination mutation that can precede traversal. Keep this
check in deepsync even though traversal checks again before listing. A rejected request must
leave prior results intact. Only the source supplies filter timestamps. Saving a job does not
establish what a later execution's source supports.

## Compatibility tightening

Both repositories state that the first release carries no historical compatibility, so the following
changes are accepted rather than bridged:

- Observation snapshots use v12 to encode `TimestampMetadata.changed`. Rebuild v11
  snapshots from the source. NFS ctime now populates `changed` and leaves `created`
  empty. Rust callers constructing timestamp literals must supply `changed`,
  using `None` when unobserved. Never write the observed change time back.
- The traversal checkpoint format stays unchanged. When upgrading from the v2-only
  DSL implementation at `d59faa7`, restart every scan with a nonempty DSL filter,
  including name-only and modified-only filters. Unfiltered scans keep the v2 key.
  The current DSL selection key uses
  `data-mover DSL traversal filter v11` for date exclusions, because v10 could
  emit descendants after an observation failure. It uses v10 if only the include contains
  `dir_date`. Older scans could lose files under an exclude or accept invalid dates.
  Otherwise it uses v7 for excludes containing a negated path
  with a suffix after `**`. Earlier versions could prune eligible descendants.
  Otherwise it uses v6 when a previous short circuit could skip a
  `path` predicate. This covers the right subtree of an include AND
  outside any OR, the right subtree of an exclude OR and the entire include when
  an exclude is present. The test is structural and independent of the data.
  Otherwise include OR retains v5. Other nonempty filters retain v4. Unfiltered
  traversal retains v2. A fingerprint mismatch returns `ResumeRefusal::Mismatch`
  and requires a fresh scan.
- A nonempty field dependency adds a four-byte mask in `TimestampField::ALL` order to the
  traversal checkpoint fingerprint. Older family-only checkpoints for these filters must be
  rescanned. The mask uses 0 for absent fields and 1 for dependencies, except that
  `InlineOnly` and `BestEffort` use 2 for accessed and changed dependencies. This
  invalidates earlier optional-field scans on all backends because partial NFS timestamps
  can now change selection. A modified-only dependency keeps its mask value of 1.
  This preserves neither a v2 filtered selection key nor a family-only fingerprint.
  Without timestamp dependencies this mask is omitted. The DSL version rule still applies.
- The field list advertises six comparisons for both `accessed` and `modified`.
  Editors must restrict equality and inequality to absolute dates.
- Upgrade both remote transfer peers together. `ExpertDestinationRequest::new`
  now takes the source session's complete `ExpertSourceOffer` as its second argument.
  Forward the opaque `content_version` unchanged. A chunk limit alone cannot identify
  the version that produced a saved prefix.
- A reference to `accessed` on a backend without atime is now a hard failure for new jobs and scans
  instead of a silently ineffective condition.
- Time values are parsed strictly. Previously a trailing unit was truncated away (`12h` meant 12 days,
  `3days` meant 3), a date could omit leading zeros (`"2024-1-1"`) or carry invalid fields, and a
  compact date longer than eight digits was cut to its first eight. All of those now fail to parse, so
  a saved filter that relied on them stops the task instead of running with a different meaning.
- `FilterInput` gains a public `accessed_epoch` field, so every literal construction must be updated;
  the workspace has no other consumers. `MetadataCapabilities` gained a private per-field array, so
  its construction and comparison surface is unchanged.
- `TraversalFilter` gains `required_timestamp_fields()` (default `TimestampFields::NONE`), so
  custom filters and wrappers that read timestamps must declare their dependencies explicitly
  (including deepsync’s `PackageFilter`). `TimestampField` gains `Changed`,
  shifting the `Created` discriminant; the enum is only an in-memory index into
  `MetadataCapabilities`, never serialized.

### Rollback

Deploy matching library and consumer builds together. After a rollback, rebuild
snapshots with the target decoder's version and restart scans with mismatched
fingerprints. Review saved expressions that use `accessed` before running an
older parser. Keep transfer progress separate from scan state. A stable source
identity alone cannot authorize progress discovery without a content version.
See the [transfer recovery requirements](../architecture/storage-transfer-architecture.md).

## Tests

- `crates/traversal/src/filter/tests/accessed_tests.rs`: parse accept/reject table (relative days,
  absolute dates, leading zeros, `==`/`!=` on relative days), absolute-day comparison, relative
  evaluation with a fixed anchor, and the whitelist/blacklist missing-value matrix including `AND`
  absorption and independent `OR` branches.
- `crates/traversal/src/filter.rs`: field-definition tests use absolute dates for equality
  and verify that relative days reject both equality operators.
- `crates/model/src/metadata_requirements.rs`: undeclared field inherits the family support; a
  per-field declaration overrides only that field; `validate_timestamp_fields` returns the first
  unsupported field.
- `crates/traversal/src/traversal/configuration.rs`: startup refusal
  (`UnsupportedTimestampField`) for an `accessed` filter on S3-like capabilities, including exclude
  and compound expressions, a `modified`-only pass-through, and a wrapping `TraversalFilter` that
  forwards `required_timestamp_fields()`.
- `crates/backend-s3/src/backend/metadata_tests.rs` pins the S3 declaration: `Accessed`, `Changed`
  and `Created` are `NotApplicable` while `Modified` stays `Supported`, so the capability refusal
  cannot be disarmed by silently dropping the declaration.
- `crates/backend-hdfs/src/backend/contract_tests.rs` pins the same for HDFS `Changed` / `Created`.
- `crates/backend-cifs/src/backend/metadata.rs` pins `ChangeTime` → `changed` independent of
  `CreationTime` → `created` (both the `observe_inline` path and the `inline_timestamps`
  conversion). The stable file ID fixture verifies that a descriptor and its bound observation
  expose different change times when only ChangeTime advances. The transfer test below verifies
  refusal before adopting the saved prefix.
- `crates/backend-cifs/src/backend/directory.rs` pins the `QUERY_DIRECTORY` listing path with
  `changed != created`, plus the `(modified, changed)` identity payload;
  `crates/backend-cifs/src/backend/source_tests.rs` pins that `namespace::describe_listed`
  forwards `changed` into `SourceDescriptor::inline_timestamps()` distinct from `created`. The real-share test
  `tests/cifs_namespace_contract.rs::real_share_namespace_verbs_roundtrip` sets a distinct
  creation time and compares the SMB listing with fresh bound observation and stat identity.
  An assertion failure triggers fixture cleanup and client close before the panic resumes.
- NFS `partial_timestamps_keep_filter_facts_and_report_missing_mtime` checks all
  eight combinations of atime, mtime and ctime across all four observation modes on listing and bound GETATTR.
  `readonly_times_are_refused_before_direct_or_bound_writes` checks refusal before
  SETATTR. Local and NFS check that a valid mode preceding the invalid timestamp in a bound
  batch stays untouched and the refusal points at the timestamp. Local covers each unsupported
  field alone and both orders of separate created and changed mutations. The directory plan tests
  check that only the unapplied mode is resent. Unix and Windows check the Local change-time
  capability against observation and verify that direct refusal preserves mtime. CIFS rejects
  one direct update combining mtime and change time.
- The [protected NFS removal contract](../../tests/lab/README.md#protected-nfs-source-removal)
  restores only mtime after a same-size rewrite. It checks identity, mtime and a changed ctime
  before expecting a conflict and verifying the rewritten source remains in place.
- `crates/transfer/src/transfer/caller_metadata_tests.rs` uses a partial source observation
  with Local data and a real destination. Missing mtime leaves the old destination intact with
  no staged file. With `AtomicReplace` the mtime-only case publishes and verifies mtime on disk.
- `crates/transfer/src/transfer/tests/partial_version.rs` interrupts a real Local transfer after
  64 KiB, rewrites the same inode at the same size, then retries with missing or empty version
  evidence. It checks unchanged and advanced mtime, read-back on and off, discovery below a
  changed threshold, retained pointer and final file, and byte equality after explicit restart.
  A fresh attempt with no pointer also fails before the first data read or write.
  Separate cases supply a nonempty version and advance only mtime or only ctime on the bound
  stat. Both cases preserve the old checkpoint and final file before any payload read or write.
  Equal timestamps cannot distinguish writes within the same filesystem clock tick.
- `crates/transfer/src/transfer/observation_tests/expert_recovery.rs` interrupts a Local
  source upload to an in-memory S3 protocol after two 8 MiB parts. It checks offer mismatches,
  missing versions, unchanged resume, and complete replacement bytes after an equal-length
  rewrite and a fresh scan. Expert always requires verification.
- `crates/traversal/src/traversal/storage/tests/metadata.rs` checks both traversal orders
  reject unknown field support before listing or observation. Checkpoint tests distinguish
  different field sets under the same filter key and bind the observation mode.
- `crates/metadata/src/metadata/skip_tests.rs` covers missing required mtime, a target that
  cannot store it, mtime alone and loss reporting without empty writes.
- `crates/traversal/src/filter_traversal/local_tests.rs` runs `accessed > 7d or type == dir` through
  the real Local backend and both traversal orders, so the listing's inline `accessed` reaches the
  adapter and selects exactly the file whose atime was pushed back. Both timestamp fields
  are tested with opposite file times across two fixed anchors. Both traversal orders reject
  a checkpoint made under the other anchor. Mixed OR scans cover old directories with recent
  children in both predicate orders. Pure path controls assert the listed and pruned counts,
  including a disjoint fixed prefix before `**` and a suffix that can still match at depth.
  Nested AND and exclude OR cases check both predicate orders and pruning counts.
  Date cases resume from each saved checkpoint and check the selected files under
  rejected and nested dated directories. Negated paths with a globstar suffix
  cover both OR orders, nested AND and resume. Only Unordered permits replay of
  entries across a checkpoint. Both orders reject affected v4 through v9
  selection keys even with the same expressions, dependencies and clock anchor.
  Each session checks its own emitted count and balanced totals, including any replay.
  Both orders also exercise pre-epoch directory timestamps with `==` and `!=`.
- The v12 CIFS golden snapshot uses four distinct times to detect field reordering.
- `traversal/recovery/controlled_listing/observation_tests.rs` exercises rejected
  filter dependencies, interrupted ownership lookups, recovery and cancellation
  with two concurrent children. It checks the event order, terminal result and
  lookup counts.
- `traversal/storage/tests/metadata/controlled_history.rs` checks 1,024 to 4,096
  failed version reads. It counts merge visits without recovery, checks delivery
  order, and cancels after the first diagnostic with recovery both on and off.
- `traversal/storage/tests/metadata/timestamp_lookup.rs` checks partial timestamp lookups
  in both traversal orders and restricts history filter lookups to the current version.
- `traversal/storage/tests/metadata/history_retry.rs` reconnects after overlapping failures
  and verifies first-seen order through normal delivery and cancellation.
- `traversal/storage/tests/metadata/interleaved_history.rs` forces alternating failures for
  two histories, checks consumer queue visits and cancels midway through delivery.
- `filter/pruning.rs` checks prefix work by counting glob matches at several depths
  and tests inherited matches when short-circuiting skips an undated component.
## Acceptance and resource costs

Run `make ci` for deterministic tests, architecture checks, features and Local contracts.
Use `make e2e-cifs` on a writable share for the listing conversion. Verify NFS partial
attributes with the protocol fixture and validate publication and mtime on a real transfer.
Record device, consumer, nightly and performance evidence for the exact candidate following
[the acceptance gates](../architecture/acceptance-gates.md). A compiled ignored test supplies
no device evidence.

For a child with no earlier failures, final diagnostics skip the page merge.
For overlapping batches, a single failure needs at most one scan. Larger
batches use a temporary hash set of borrowed keys. Each merge takes expected
linear time in the two batches and temporary space proportional to the indexed
batch. The index is discarded before processing the next child.

The DSL collects dependencies once per expression tree at construction. Startup checks at most
four fields. A bound write preflight scans at most the batch length, without adding locks or
network calls. Recovery admission checks existing descriptor fields once per transfer, without
additional source requests or per-entry storage. CIFS keeps one extra `SystemTime` per temporary
listing record. The read descriptor reuses timestamps from CREATE. Mixed OR can visit more
directories when a non-path predicate can match a child of a skipped directory.
Each evaluated include date leaf scans at most the parent path length, with no
per-directory cache or new checkpoint state. Date exclusions evaluate the rule
on each dated ancestor. Within one candidate, each path pattern reuses its
shallowest matching prefix or a recorded miss, including when checking the
candidate itself. This takes at most one inherited-prefix scan per pattern and
one temporary map entry per distinct path pattern visited on ancestors. A scan
with `**` can match up to one prefix per level, so total characters examined
can still grow quadratically with depth. Ordinary paths use borrowed slices.
Paths with empty components may need a normalized copy for inherited matches.
To decide whether to descend, the filter
may check another include AND or exclude OR operand, or the include after an
entry-only exclusion. The parser records whether each binary subtree contains
`path` or `dir_date`. Once the directory is hidden, the evaluator can skip an
entire remaining subtree without either condition in constant time. The flag
is derived once per operator and excluded from the selection key. Timestamp
dependencies still cover all branches. These checks use metadata already
available to the filter.
A v12 timestamp record uses one presence byte for `changed`, plus 16 bytes of
nanoseconds and one precision byte when present. With all other fields unchanged, this adds
1 or 18 bytes compared with v11. Within v12 the difference is 17 bytes. NFS moves ctime
from `created` to `changed`, so do not count the same value twice. On Linux x86_64 the
observed entry grew from 360 to 376 bytes. This affects simultaneously resident entries,
not every file in the namespace. Compare peak RSS, CPU, listing throughput and request counts on identical fixtures
before claiming performance parity.

## Not covered

- A Local test simulates a listing refreshing atime so it works under different
  mount policies. Neither a fixed anchor nor the DSL guarantees fresh atime on
  `noatime` or `relatime` mounts.
- No real NFS or S3 walk asserts that their observation reports atime; the Local walker is the one
  covered end to end, and S3 by construction reports none.

## Cross-repository rollout

deepsync consumes this filter through a pinned `rev`, so its side lands after this repository merges:
a `path` dependency cannot be checked out by CI, which makes the path-based manifest a local
integration setup only. The follow-up deepsync change restores the pinned revision, regenerates
`Cargo.lock`, and forwards `required_timestamp_fields()` in `PackageFilter` so the mandatory
startup capability check covers packaged walks too. Wrappers must propagate a missing
resume key. Consumers requesting checkpoints must check the effective filter's
`resume_key()` before resetting scan state or creating a generation. This is a consumer requirement. Test an
S3 source with an `accessed` filter and reset enabled, with and without packaging. Assert zero
resets, generation starts, listings and writes. Exercise a supported `modified` filter as the
positive control.

The remote transfer protocol must forward the current `ExpertSourceOffer` (including
the opaque optional content version) from source to destination. Pass it directly as the
second argument to `ExpertDestinationRequest::new`. Upgrade both peers together and test
interrupted multipart transfers across fresh scans before switching the pinned revision.
A chunk limit by itself cannot establish which content produced an existing prefix.

### Field definition acceptance for issue #214

[Issue #214](https://github.com/JayTsu-sh/data-mover-rs/issues/214) requires six
advertised operators. In deepsync's `get_filter_fields`, both `modified` and `accessed`
must expose `duration_or_date` with `==`, `!=`, `>`, `<`, `>=` and `<=`. The editor
must disable `==` and `!=` for relative days. Preserve saved absolute dates such as
`accessed == 20240301`. Reject `accessed == 7d` and `modified != 7d`.
