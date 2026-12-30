# Storage and Transfer Architecture

Status: ArchitectureReady normative specification

Decision source: data-mover-rs Wayfinder map, issues 98–107

Scope: target architecture for data-mover-rs and its contract with terrasync-rs

This document is the authority for responsibilities, interfaces, lifecycle semantics,
module dependencies, and migration disposition. Capability facts are authoritative in
`backend-capability-matrix.yaml`; directed source/destination requirements are authoritative
in `directed-transfer-matrix.yaml`; executable evidence gates are authoritative in
`acceptance-gates.md`.

## 1. Goals and invariants

The target architecture shall:

1. expose five explicit backend kinds: `Local`, `Nfs`, `Cifs`, `S3`, and `Hdfs`;
2. keep backend-specific behavior inside the owning backend adapter;
3. keep `Storage` thin and free of operation-by-operation dispatch;
4. make streaming through bounded inflight buffers the universal copy baseline;
5. preserve `FinalDestination` until verified publication;
6. resume only backend-observed reusable work and restart otherwise;
7. distinguish entry-operation failures from backend-session failures;
8. acquire ACL, xattr, and tags only when an explicit observation plan requests them;
9. keep data-mover independent of terrasync product, wire, database, and job concepts;
10. replace historical interfaces directly, without compatibility adapters or dual truths.

## 2. Responsibility contract

The dependency direction is strict:

```text
terrasync-rs ──depends on──> data-mover-rs
data-mover-rs ──must not know──> terrasync-rs
```

### data-mover-rs owns

- connected backend clients, protocol handles, caches, and negotiated facts;
- backend identity — the canonical endpoint derived from each connection config (target, see
  [ADR-0006](../adr/0006-destination-resident-recovery.md)) — capabilities, and typed
  unsupported/uncertified results;
- storage traversal and immutable observations;
- source streaming, staged writes, checkpoint validation, verification, and publication;
- per-transfer recovery state kept **at the destination**, next to the final file (ADR-0006; nothing
  is kept where data-mover runs), plus claims and cleanup;
- derived transfer identity and source version selection (`SourceVersion::{Current, Id}`);
- deterministic metadata conversion and semantic-loss reporting;
- source-only transfer QoS enforcement and neutral transfer outcomes;
- versioned observation snapshot and destination-pointer codecs.

### terrasync-rs owns

- jobs, scheduling, retries, redo, requeue, progress, and operator policy;
- database schema, query indexes, scan generations, and deletion detection;
- local worker queues and cross-process QUIC framing, paging, session indexes, and acks;
- change classification, conflict policy, metadata-loss policy, and reporting;
- tar manifests, NDX/tree synchronization, and product events;
- credential sourcing/rotation and selection of neutral data-mover policies.

terrasync persists opaque observation snapshots but does not receive recovery identities, staged
paths, upload IDs, parts, offsets, hashes, or checkpoint ranges. Its only per-job recovery input to
data-mover is `TransferPolicy`. Under ADR-0006 data-mover keeps no state where it runs either: it may run
in a non-persistent container, and a resume after a restart is found at the destination. The caller
contract that one destination key is never written by two transfers at once carries the exclusivity
that a local lease provided.

## 3. Target module tree and dependency rules

The target remains one crate with six public core modules, role-composing utilities,
and one crate-private runtime:

```text
src/
├── model/                 # neutral values, identities, observations, errors
├── storage/               # Storage identity, role interfaces, backend directories
│   └── backends/{local,nfs,cifs,s3,hdfs}/
├── traversal/             # one observation-stream interface
├── metadata/              # observation values, conversion, loss reports
├── transfer/              # request, state machine, outcomes, recovery policy
├── integrity/             # BLAKE3 evidence and independent byte-stream validation
├── probes.rs              # explicit connectivity and temporary server-clock probes
├── tar_pack.rs            # bounded archive composition over roles and transfer
└── runtime/               # crate-private inflight, task, QoS, and native planning
```

Allowed dependencies:

```text
model       -> none
storage     -> model
traversal   -> model + storage roles
metadata    -> model + storage Metadata role
integrity   -> model + storage read roles
transfer    -> model + storage roles + metadata + integrity
probes/tar  -> model + storage roles + transfer
runtime     -> model only; high-level modules may use runtime utilities
backend dir -> model + its protocol dependency + storage role definitions
```

All concrete clients and protocol owners live inside their corresponding backend directory.
`storage/factory.rs` selects a backend facade; authentication, connection setup and role
composition belong to that backend. There are no top-level `acl`, `cifs`, `hdfs`, `nfs` or `s3`
implementation modules, and the dependency guard rejects their reintroduction.

Backend implementations may share the leaf error, time, concurrency and URL-redaction helpers
and neutral constants. This does not permit dependencies on transfer, traversal, metadata
or runtime orchestration, or on another backend. Public configuration and discovery values
are exported through `storage`; backend implementation modules remain crate-private.

Windows local-file ACL operations belong to the Local backend, independently of the CIFS
wire protocol. The explicit Windows ACL utilities serve operations beyond the common
Metadata role; ordinary metadata reads and writes use the role and its confined handles.

Forbidden dependencies:

- backend directories importing one another;
- public modules importing terrasync types;
- transfer or traversal matching on backend kind to select behavior;
- runtime importing storage, traversal, metadata, transfer, or integrity;
- `Storage` containing generic operation implementations;
- public exposure of protocol handles, multipart parts, inflight chunks, or native planners.

Each backend directory exposes a facade; its protocol codecs, handles, retry rules,
checkpoint representation, and device quirks remain private. CI shall enforce these
directions and forbid product terms such as `.terrasync-part` in data-mover.

## 4. Storage construction and the thin runtime seam

`BackendKind` is closed:

```rust
pub enum BackendKind { Local, Nfs, Cifs, S3, Hdfs }
```

Callers provide a typed `BackendConfig`; backend kind is never inferred from an arbitrary
path. Construction returns a connected `Storage` instance whose only public
responsibilities are identity, diagnostics, clone lifecycle, capability description, and
role lending. The identity is the backend's canonical endpoint, derived by data-mover from its
config (ADR-0006, `src/storage/endpoint.rs`); callers never supply it.

```rust
impl Storage {
    pub fn kind(&self) -> BackendKind;
    pub fn identity(&self) -> &BackendIdentity;
    pub fn capabilities(&self) -> &BackendCapabilities;
    pub fn read_source(&self) -> Result<Arc<dyn ReadSource>, CapabilityUnavailable>;
    pub fn staged_destination(&self) -> Result<Arc<dyn StagedDestination>, CapabilityUnavailable>;
    pub fn namespace(&self) -> Result<Arc<dyn Namespace>, CapabilityUnavailable>;
    pub fn metadata(&self) -> Result<Arc<dyn Metadata>, CapabilityUnavailable>;
}
```

Each lending method returns the connected backend role after checking its capability.
Operation methods never recreate the five-backend matrix.

Capability availability is instance-specific and typed: `Supported` or
`Unsupported(reason)`. Role accessors check availability internally and return
`CapabilityUnavailable` for unsupported roles; callers supply no preflight policy.
Acceptance gates are release validation requirements, not runtime overrides.

## 5. Deep role interfaces

The following are behavioral sketches, not source-compatible signatures. Implementations
may refine lifetimes and concrete stream types without changing the stated interface.

### ReadSource

Owns source identity, stable descriptors, and bounded sequential/range streaming. It hides
protocol request sizing, handles, retries, and connection details.

```rust
trait ReadSource: Send + Sync {
    async fn describe(&self, path: &StoragePath) -> Result<SourceDescriptor, SourceFailure>;
    async fn read(&self, request: ReadRequest) -> Result<ByteStream, SourceFailure>;
}
```

`ReadRequest` includes a path, optional range, cancellation, and optional shared source QoS.
The stream is bounded and reports source-attributed failures.

### StagedDestination

Owns the entire unpublished destination lifecycle, including recovery truth.

```rust
trait StagedDestination: Send + Sync {
    async fn prepare(&self, request: PrepareRequest) -> Result<PreparedStage, DestinationFailure>;
    async fn write(&self, stage: &PreparedStage, input: ByteStream) -> Result<WriteEvidence, DestinationFailure>;
    async fn observe_checkpoint(&self, stage: &PreparedStage) -> Result<CheckpointObservation, DestinationFailure>;
    async fn verify(&self, stage: &PreparedStage, request: VerifyRequest) -> Result<VerificationEvidence, DestinationFailure>;
    async fn apply_metadata(&self, stage: &PreparedStage, mutation: MetadataMutation, cancel: CancellationToken) -> Result<(), DestinationFailure>;
    async fn publish(&self, stage: &PreparedStage, request: PublishRequest) -> Result<PublicationEvidence, DestinationFailure>;
    async fn discard(&self, stage: PreparedStage) -> Result<(), DestinationFailure>;
}
```

The adapter decides ordered versus out-of-order writes, persistence barriers, staged naming,
metadata mutation of unpublished state, and publication mechanics. Its private stage path, file
handle, or object key never leaves the backend. `FinalDestination` is never a partial-write or
metadata-mutation target.

Eligible ordinary `Checkpointed` transfers additionally preserve source-derived standard BLAKE3
evidence (H) independently of backend-proven reusable payload ranges (D). Recovery skips only
D covered by H; hash-only write-ahead intent is never payload completion. Reads may complete
out of order in bounded logical windows; adapters retain their own read/write/part geometry and
prove durability before committing D. HDFS remains an ordered append destination, and S3 reuses
only complete parts in the upload's frozen geometry. The internal hooks neither expose protocol
handles nor add request-level hash/shaping policies.

The destination pointer owns the transient hash/range envelope and publication phase. A hash-ready
pointer left after rename/Complete is reconciled and the final bytes are verified against saved H
without rereading source payload; its final is never an unpublished cleanup target. Metadata must
already have completed before ReadyToPublish. Successful publication/required verification releases
the pointer; no permanent result manifest is created. The existing one-writer-per-key contract
still applies. Unknown/corrupt new formats fail closed; legacy pointers have no no-prefix-reread
guarantee. `AtomicReplace`, `Direct`, expert ordered transport, and ineligible checkpointed stages
retain their existing behavior. See [the detailed design](../design/checkpointed-range-hash-recovery.md).

For NFS, the common adapter consumes the dialect and negotiated `rsize`/`wsize` facts from
`nfs-rs`. Mount/session concurrency, protocol request scheduling, and protocol-level retry remain
owned by `nfs-rs`; data-mover adds no second mount semaphore or blanket request retry. The adapter
only bounds transfer chunks, applies source QoS/cancellation, and invalidates cached handles for
the explicitly classified stale-handle, bad-handle, and concurrent-lookup cases. NFSv3, v4.0, and
v4.1 retain independent capability evidence and real-environment gates. `model::acl` owns the
versioned, lossless NFSv4 metadata codec and typed POSIX codec shared by negotiation, integrity,
and adapters. The NFS metadata adapter converts protocol types through those codecs; it does not
maintain a second byte format implementation.

### Namespace

Owns coherent namespace semantics: stat/list, create/delete, rename, and supported link
operations. Fine-grained semantics are typed; providing the role does not imply that every
verb exists. An unavailable operation fails preflight before remote side effects.

`Namespace::list(ListRequest)` returns a backpressured `ListingStream` of pages followed by
mandatory `ListingEnd` evidence. Pages carry children and child failures; a listing error is
separate from an individual child error. Local, NFS, CIFS, HDFS and unversioned S3 stream pages.
S3 histories are gathered per directory before keys are delivered (at most five million records).
Dropping a stream signals cancellation; producers finish in-flight operations and close handles.

Traversal calls `Namespace::list_for_traversal(request, is_root)`, which defaults to raw `list`.
S3 projects common prefixes with a one-level probe: all-zero marker histories become Directory
entries retaining the full history, any nonzero version keeps the raw trailing-slash File, and
only actual descendants add a virtual Directory alongside a content object. Raw listing/delete
semantics stay unchanged. Probes may relist a child directory and fail explicitly rather than
treating failed inspection as absence; this is not a selectable scan mode. History records on a
Directory use `ObservedEntry::history_source_path()` to read/replay the raw marker key.
The backend projection also owns omission of a current-only root marker and the single child
failure for an unrepresentable root object with content or history. Generic traversal does not
reclassify backend objects; it observes, filters, counts, and schedules the projected children.

S3 lends `stat` and `list` only: `list` of a path is one delimiter listing of the prefix `<path>/`,
so a common prefix is a directory. `capabilities().histories` is fixed at connection: enabled or
suspended versioning, or a refused versioning query, selects `ListObjectVersions`; a bucket never
versioned, an unsupported versioning API, or the NAS profile selects `ListObjectsV2`. A transient
`GetBucketVersioning` failure refuses role connection with `Connectivity` / `Transient`, as does
an HTTP 2xx response that the SDK cannot decode into a versioning answer.
A history is a property of each key returned by `list`; there is no separate traversal mode or
`Namespace::list_versions`. Mutating verbs are `Unsupported`, advertised through
`capabilities().mutations`; recursive delete and create refuse before I/O.

### Metadata

Owns backend metadata observation and application plus protocol-to-model conversion. ACL,
xattr, tags, ownership/mode, and timestamps are separate capabilities. It never performs an
implicit source refetch to fill observations omitted during scanning.

`Metadata::permissions(descriptor)` owns permission observation for the descriptor's selected
version, including independent named-principal facts. Its default handles numeric ownership
and version-bound mode-only facts; a backend without the selected version refuses it instead
of reading the current entry. Integrity compares these facts through the role without repeating
capability checks or protocol-to-permission conversion.

### NativeTransfer

This role is crate-private. Its planner receives neutral source/destination descriptors and
required guarantees and returns `Planned`, `NotApplicable`, or `Rejected`. Currently only a
conditional S3-to-S3 `CopyObject`/multipart-copy adapter may implement it. Availability is
per connected pair, not per `BackendKind::S3`. All other backends use streaming and provide
no empty native adapter. Standard S3 pairs compare an opaque affinity derived from the connected
endpoint and compatibility profile; buckets and prefixes remain protocol-owned source/destination
facts. Eligible copies bind the observed ETag/version, prepare an unpublished stage through the
ordinary destination role, and only then let the native endpoint fill that stage. S3 native copy,
including multipart copy, never participates in streaming checkpoint recovery; a failed attempt is
reissued through native operation semantics. Both forms use the ordinary BLAKE3 verification and
publication lifecycle. Native eligibility is derived entirely from the connected pair: a different
endpoint or an incompatible/non-native S3 profile selects streaming before remote mutation. A
native operation failure retains stage cleanup authority and is never silently retried through
streaming.

## 6. Observation model and traversal

### ObservedEntry

`ObservedEntry` is an immutable point-in-time storage observation:

```rust
pub struct ObservedEntry {
    identity_key: EntryIdentityKey,
    backend_kind: BackendKind,
    path: StoragePath,
    kind: EntryKind,
    size: Option<u64>,
    modified: Option<StorageTimestamp>,
    source_identity: SourceIdentity,
    metadata: MetadataObservations,
    history: Option<Box<ObjectHistory>>,
    backend_fact: PrivateBackendEntryFacts,
}
```

Neutral/common facts are available through accessors; backend facts are not inspectable by
external callers. `EntryKind` is neutral (`File`, `Directory`, `Symlink`, or another
explicitly modelled kind). A destination selects operations from neutral kind and requested
policy; it does not match backend facts to implement cross-protocol behavior. Only the
crate-private same-backend native planner may consume private backend facts.

`EntryIdentityKey` is a fixed 32-byte BLAKE3 digest of a small stable `SourceIdentity`; it
is not a content hash. Backend facts are losslessly snapshot-encoded by data-mover through a
versioned opaque codec. Terrasync stores the bytes and separate query columns, then returns
the snapshot unchanged when reconstruction is required. Reconstruction never re-queries the
backend, but it needs the endpoint the scan ran on: `ObservedEntry::decode_snapshot(bytes,
&identity)` takes it from `Storage::identity()` or `storage::endpoint_identity(&config)` offline.
`SnapshotDecodeError::BackendMismatch` for a whole generation means the endpoint moved or is
spelled differently; treat it as no previous generation. The only entry format is **DMES v12**,
including entries without history. Other versions return `UnsupportedVersion` and require a fresh
scan. Every format change increments the version byte and updates golden-byte fixtures. Under the
first-version policy in [AGENTS.md](../../AGENTS.md), historical codecs and fixtures are discarded;
only the current format is maintained ([ADR-0008](../adr/0008-streaming-traversal-and-object-history.md)).

Local observations carry optional inline `RenameEvidence` separately from runtime `dev + ino`.
Its 16 bytes encode `ino_be64 || btime_ns_i64_be`; missing or overflowing birth times produce no
candidate. Persist the namespace's `RenameContext` once per scan. Matching requires the same
dataset scope, explicit `AllowHeuristic` on both scans, a unique same-kind pair across the full
scans, and rejection of hard-link ambiguity. Content changes require independent comparison.
Candidates never authorize deletion or bypass transfer/recovery identity checks. Mounts with
unverified inode behavior (including CIFS `noserverino`) must remain candidate-only.

### Optional observations

`ObservationPlan` defaults to `Omit` for ACL, xattr, and tags. Each requested family chooses:

- `InlineOnly`: use facts already returned by the listing/stat operation;
- `BestEffort`: permit additional calls and report per-entry observation failure;
- `Required`: permit additional calls and fail that entry when unavailable.

No optional family is fetched unconditionally. Each result is explicitly `Value`,
`NotRequested`, `NotApplicable`, `Unsupported`, or `Failed`; `Value(empty)` is distinct from
absence. An omitted or failed observation cannot be lazily fetched by later metadata
application.

The Local implementation obtains ownership/mode and timestamps from the entry's existing stat
result. POSIX access/default ACL and xattr requests use separate capability-opened file-descriptor
calls and therefore run only for `BestEffort` or `Required`; ACL storage attributes are excluded
from the general xattr family. Optional metadata never follows a symlink target.
The observation plan is carried once by the traversal request and applies to every admitted entry.
A traversal may also carry an admission policy (`TraversalFilter`) and a depth bound. The policy
decides, per enumerated child, whether the entry is emitted, whether the directory is listed, and
whether the policy still applies below it; a directory that is not emitted may still be listed, and
a subtree admitted unconditionally is never consulted again. The policy is expressed as a trait, so
traversal stays independent of any expression language. When a policy reads timestamp fields, traversal
rejects an omitted dependency with `OmittedFilterMetadata` before checking backend support.
The caller selects an observation mode such as `InlineOnly`. Traversal completes the requested
observation before deciding. Available fields can coexist with an observation failure.
The [DSL](../design/filter-accessed-time.md#missing-values) permits missing time values on
include and treats them as insufficient evidence for exclusion. A missing mtime on NFS still
produces a failure event even when an optional filter can evaluate the reported atime.
All states, provenance, empty values, and failures are retained in the opaque entry snapshot.

### Object history

A versioned S3 key is one `ObservedEntry`, including a key whose latest record is a delete marker.
`history()` contains `VersionRecord`s, oldest first in server order. The original response's
interleaved versions and markers supply that order; invalid ordering falls back to timestamps and
sets `HistoryOrder::Inferred`. `current()` is absent when the latest record is a delete marker or
this is not the final segment. The key's size, content version and optional metadata describe its
current object, and its source identity is `PathScoped`; records retain their own identities.

Each record's `source()` selects `Id(id)`, `Current` for the latest null version, `Id("null")` for
an older null version, or nothing for a marker. Optional metadata is bound to each record and
observed serially within the traversal's concurrency window. A record's metadata failure stays
on that record, including under `Required`, instead of dropping the key's history.

A history longer than 100,000 records is emitted as consecutive entries with zero-based segment
numbers; only the last segment has `is_complete() == true`. Filters and counts operate once per
key before segmentation. Consumers retain a history only after receiving all its segments through
the complete segment. Cancellation may cut delivery short; resume replays from segment zero.
`largest_version()` describes the whole key on every segment, so directory-object preflight is
consistent across segments. Snapshots encode the entire segment once per `(path, segment)`,
not once for every record expanded into a database row.

### Traversal contract

A `TraversalSession` supplies `TraversalItem::Entry`, `Failure(ScanFailure)`, `DirectoryListed`
and `Checkpoint`, with separate mandatory completion evidence. EOF is insufficient: await
`TraversalOutcome::Completed` before committing a complete generation. Cancellation is a distinct
outcome; a backend session failure terminates traversal. In-flight operations finish and release
their resources rather than being aborted.

`Unordered` is the default. Workers use local depth-first stacks and steal shallow pending work.
A directory's entry precedes everything below it; different directories may interleave, while a
key's history segments remain consecutive and ordered. There are no `DirectoryListed` events.
Concurrency is bounded by `min(max_inflight_operations, 64)`, or eight for CIFS open listings.

`Blocks` emits all children of a directory in backend listing order, its `DirectoryListed`, then
recursively visits its subdirectories in raw UTF-8 name order. Children arrive page by page;
only pending subdirectories need to be retained for descent sorting. Bounded prefetch and
observation windows preserve this ordering under asynchronous completion. S3 history listings
are the exception to page-bounded backend memory: the directory's raw history is materialized
before emitting keys. Current-object S3 listings assume no ordering and deduplicate prefixes.
An empty S3 prefix root fails `NotFound` instead of proving an empty exhaustive source.

A child failure excludes that entry from deletion; an unnamed child failure excludes every known
direct child of that directory. A listing failure excludes the whole known subtree. A listing that
fails before handing over children is `Unreadable`, otherwise `Interrupted`; siblings continue.
Only `Completed` permits deletion detection, with these exclusions plus the same filter/depth
bound as the scan. A vanished child produces no item and increments `vanished`. Throttling retries
within its budget, then fails at most the affected listing or child.

`BlockCounts` (Blocks only) and `ScanTotals` satisfy
`listed == emitted + filtered + failed_children + vanished` and
`files + directories + symlinks + other == emitted`. Hidden transfer artifacts and NFS `.snapshot`
are outside `listed`; pruned/truncated directories are orthogonal. History keys count once:
`versions` counts stored versions, `delete_markers` counts markers, `bytes` counts current content,
and `all_versions_bytes` counts all stored versions (or the file's size without history).

### Scan checkpoints

`Resumable::On` emits checkpoints around its configured interval and on early termination;
`resume_from` restarts from a checkpoint only when its fingerprint matches the backend, root,
filter, observation plan, depth, order and connected history capability. The DMTC v1 decoder
rejects unknown versions. The fingerprint binds the caller's filter digest, declared field
dependencies and observation modes. Changed selection semantics invalidate affected fingerprints
even if the checkpoint layout stays the same. The checkpoint is deliberately conservative: replay is allowed, omission is not.
Blocks advances only beyond delivered blocks; Unordered records queued and active directories.
An oversized frontier disables checkpoint emission rather than recording incomplete progress.

Consumers first persist every preceding entry/failure, then the checkpoint. A restarted consumer
uses idempotent writes and deduplicates replayed keys/segments; persisting a checkpoint ahead of
its entries can lose data. The frontier retains failure exclusions needed after resume. Scan
checkpoints are separate from destination-resident transfer recovery (ADR-0006).

Terrasync projects this same stream in three ways:

- pure scan: database writes, statistics, completeness gate, generation commit, deletion;
- local copy: bounded shared work queue, without wire indexes;
- remote copy: snapshot encoding, paging, session-local `ndx`, QUIC advertisement and done.

`ndx` is ephemeral correlation, never a persistent identity.

## 7. Metadata conversion

`MetadataObservations` contains independent optional ACL, xattr, tags, uid/gid/mode, and
timestamp observations, each with observed/omitted/failed state and provenance.

Data-mover performs deterministic conversion from an observed source semantic model to the
target backend's `Metadata` request. The mapping decision is `Exact`, `Lossy(losses)`,
`RequiresExternalMapping`, or `Unsupported`. Terrasync may supply a `PrincipalMapper` for
enterprise identity mappings; data-mover never guesses across numeric IDs, names, or SIDs.
The immutable metadata plan is compiled before target side effects.
`compile_metadata_plan` consumes only the captured `MetadataObservations`, an explicit
`MetadataTarget` capability description, family policies, and an optional mapper. It never
re-reads source storage and contains no backend-name or protocol-pair switch. The resulting
`MetadataPlan` holds backend-neutral `MetadataMutation` values; transfer applies it through the
stage-owning destination once per planned family and stops on cancellation or the first storage
failure. Standalone metadata operations use the ordinary `Metadata` role with the same mutations.
The partial `MetadataApplicationReport` therefore remains distinct from the compile-time
`LossReport`.

The ordinary Local-to-Local transfer entry preserves the same baseline file metadata as the
legacy `StorageEnum` copy path: numeric ownership and mode plus modified time. Local atime is not
copied because ordinary reads can change it and it is not part of the Local preservation contract. It
captures and compiles that plan before preparing destination state, applies the mutations to the
stage before publication, and returns the application report for both `Checkpointed` and `AtomicReplace`.
`Checkpointed` synchronizes the staged metadata before its durable rename; `AtomicReplace` applies the same
metadata without adding data or directory synchronization.

The directed matrix classifies the intended preservation result of each family as:

- `Preserved`
- `Mapped`
- `DroppedWithLoss`
- `Unsupported`
- `Failed`

Actual application outcomes are `Applied`, `PreservedByNativeTransfer`, `OmittedByPolicy`,
`NotObserved`, `Unsupported`, or `Failed`. Semantic loss and operation failure are never
conflated. Data-mover returns a structured loss report; terrasync selects `RequireExact`,
`AllowKnownLoss`, `BestEffort`, or `Omit`. Destination-side metadata reads return native
observations and require no terrasync conversion. S3 prefixes are not called directories,
and hardlink topology is outside this architecture. Object tags are a first-class bounded,
redacted observation family in the entry snapshot (since schema v4); they are not encoded as
xattrs.

## 8. Transfer interfaces

Ordinary callers use one high-level operation:

```rust
pub async fn transfer(request: TransferRequest) -> Result<TransferOutcome, TransferFailure>;
```

`TransferRequest` contains neutral source/destination descriptors, `TransferIdentity`,
overwrite/publication requirements, resumability, verification policy, metadata policy,
cancellation, inflight bounds, and optional shared source QoS.

`TransferIdentity` names one logical transfer — this source file to that destination file — and is
stable across attempts; it is not a job ID and contains no backend state. data-mover derives it
(ADR-0006, C5/C6) from the source endpoint, path and version selector and the destination endpoint
and final path, so a
process with no state of its own names the same transfer; `with_identity_override` replaces it with a
caller label. The expert destination session derives it from the `ObservedEntry` it receives; the
expert source session takes none. Every execution receives a distinct attempt
identity. A `TransferOutcome` includes both identities, selected data path, prepare fact,
total and reused bytes, verification evidence — including how the copy was checked
(`TransferOutcome.verification`: the read-back method, `Pinned` or, where a store cannot pin a read,
`EtagBracketed` with its reason, and whether the store confirmed the upload's MD5; P7 §14.2 N4) —
publication guarantee, per-family metadata
results, warnings, `final_destination_changed`, and source-deletion-safety. A
`TransferFailure` includes stage, side, stable kind, operation retryability, checkpoint
disposition, `final_destination_changed`, and `source_changed`, preserving protocol causes in
its error source chain.

Expert callers such as terrasync remote transfer use a stateful session that exposes source
streaming and staged-destination commands without exposing protocol handles. High-level and
expert flows invoke the same state machine and backend role implementations. Correctness
policy becomes immutable after preflight; runtime controls cannot change guarantees.

The expert source session revalidates the advertised `ObservedEntry`, negotiates its maximum
chunk, reads the source sequentially, hashes the complete logical content, and emits only bytes
after the destination-reported durable prefix. Pass the whole `ExpertSourceSession::offer()`
to `ExpertDestinationRequest::new`. A transport must carry the opaque optional
`content_version` from this session alongside identity, size and chunk limit. Upgrade both
ends together. Size and identity must match the prepared observation before recovery.
The expert destination session independently
prepares or recovers backend-owned state after data-mover durably records its opaque identity,
before returning its write offset. A caller-owned bounded transport carries only byte chunks and
neutral source evidence between the two halves. The destination then observes its checkpoint,
verifies complete staged content, applies its precompiled metadata plan to that stage, and
publishes through the same backend roles and failure phases as the high-level operation. A metadata
failure is destination-attributed, stops at the first failed family, leaves `FinalDestination`
unchanged, and retains stage cleanup/recovery authority. Prepared destination sessions have explicit
discard ownership
for remote cancellation before payload.


For reconstructed positioned input, `ExpertDestinationSession::write_positioned` consumes a
caller-bounded `PositionedByteStream` starting at offset zero. It checks contiguous offsets,
hashes the complete logical input and advances owned Bytes views past the recovered prefix;
only the remaining bytes reach the existing destination writer. It does not publish. Its
`ExpertDestinationWrite` preserves bytes, digest and EOF facts even when the backend returns a
failure, so the application can classify a truncated stream without losing native failure or
cleanup ownership. A successful outcome still requires the existing verification/publication
step; failure cleanup follows the selected transfer policy.

Tar requests share their immutable manifest as `Arc<[E]>` (`E` borrows an `ObservedEntry`).
The archive cursor stores indices into that slice, so packaging and later manifest persistence
can retain the same list without copying a vector or cloning every observation handle. The
list remains alive until streaming finishes. Each file is described before and after payload
reading, using the same observation constraints as ordinary/expert transfers; its resolved version
and identity pin the read. Detected growth, same-size edits and a formerly empty file gaining
content fail before archive publication. These checks are not an atomic snapshot of a mutable
tree; callers removing archived sources must exclusively control them. Tar phases apply Atomic failure cleanup and preserve the original
cause, publication status and any separate cleanup failure; published finals are never rolled back.
Only an unchanged propagated source input failure is attributed to Source; an independent destination
failure retains its original attribution and publication evidence.
Headers take mode and principal facts from the observation's independent PermissionFacts when
present. Unknown facets remain unknown; only explicitly numeric principals become uid/gid, while
named principals are recorded with the unknown numeric ID. When those facts are absent, numeric
ownership metadata supplies the header. The shared set-id safety rule applies in either case.
The mode field contains only permission bits; the separate type flag carries the entry kind.

For consumers reading an existing basis, `storage::read_current_range` describes the current
object once, binds its identity and resolved version, and streams the exact ordered range.
It rejects invalid ranges, unknown sizes, short EOF and excess payload with typed read failures;
backend causes stay intact. It moves the backend buffers and creates no worker or channel, so
caller polling and the backend read window provide backpressure. It retains backend request
timeout, cancellation and drop semantics.

## 9. Transfer state machine

```text
Created -> Preflighted -> Planned
        -> Prepared(Fresh | Resumable | Restarted) -> RecoveryPersisted -> Transferring -> Verified -> MetadataApplied -> Published
        -> CommitReady                           -> Verified -> MetadataApplied -> Published
        -> AlreadyCommitted
        -> Completed | CommittedWithWarnings
```

`Cancelled` and `Failed` are structured terminal states attributed to their stage;
`FinalConflict` is a typed planning/preparation failure. Every transition emits neutral
facts but progress is not checkpoint truth. `Prepared` produces the current opaque recovery
identity; `RecoveryPersisted` means data-mover durably recorded it. Backend checkpoint
advancement remains private and never asks the caller to persist ranges, offsets, or parts.

### Preflight

Preflight resolves role availability, instance capabilities, source identity, destination
policy, metadata semantics, verification guarantees, native applicability, and requested
QoS. A capability failure is typed and precedes remote mutation.

### Staging and transfer

Local, NFS, CIFS, and HDFS source prefetch reserve shared chunk, byte and operation capacity before reading.
On the ordered path the payload reservation passes to the output queue and is released when
consumed; the operation reservation ends when the read is submitted to that queue. On the
positioned path the reservation is shared by the write-input queue and digest reordering until
both release it. A full budget prevents further source allocation,
while available capacity still permits concurrent reads. Sources without this admission interface
are polled serially with producer-owned reservations acquired before reading.

The default path reads sequentially and may write out of order through bounded inflight
buffers. Buffer count and bytes are explicit. Queued, read, or gap-separated bytes are
progress only. A staged destination remains invisible as `FinalDestination`.

Sources and staged destinations may opt into neutral positioned payload streams carrying an
absolute offset and `Bytes`. Local, NFS, and CIFS implement both roles: completed reads can reach
positioned writes without waiting for earlier reads, including mixed transfers among these
backends. HDFS sources also offer completion-ordered positioned reads, so HDFS-to-Local/NFS/CIFS
uses this same path. HDFS destinations retain ordered input and a single append writer; all
sources keep their ordered interface for this combination. Other role combinations retain the ordered stream.
The engine validates nonoverlapping coverage and computes the source digest in file order;
digest reordering and the write-input queue share each pre-read admission, so a missing prefix
cannot create an unbounded payload buffer. Payload sharing and write splitting do not copy bytes.
These destinations track acknowledged contiguous ranges independently of stage file length.
At a periodic checkpoint they drain issued writes and persist only a contiguous prefix confirmed
by their durability barrier: Local data synchronization, CIFS FLUSH, or NFS stable-write/COMMIT
and verifier validation. NFS keeps its FILE_SYNC fast path and UNSTABLE replay data; an ordinary
WRITE acknowledgement alone cannot advance a durable recovery record. Completed writes beyond
a hole cannot advance recovery. Checkpoint intervals are minimum progress triggers, not write
boundaries: a chunk need not be split at the threshold. Use `contiguous_prefix >= next_threshold`,
never equality, total acknowledged bytes, or maximum written offset. If filling a hole crosses
several thresholds, drain the issued writes and persist the actual durable contiguous prefix
once, then set the next threshold to that recorded prefix plus the interval. Do not issue one
barrier per skipped threshold. Sparse suffixes may be synchronized by the same barrier but are
not included in the recovery prefix; NFS must retain or commit their UNSTABLE receipts even
when those offsets are beyond the recorded prefix. Existing EOF eligibility rules still apply. Final coverage, digest verification when
enabled, metadata application, and publication retain their existing lifecycle requirements.

The Local streaming implementation lends both roles before source description or destination
mutation, selects the backend-neutral `Streaming` data path, and admits sequential ranges through
the shared chunk/byte/operation inflight runtime. Local range streams independently cap each
emitted chunk at 2 MiB; the caller, inflight byte budget, QoS, or remaining range may negotiate a
smaller read. The Local staged destination independently submits input pieces up to 8 MiB as one
positional write and zero-copy splits larger input pieces into writes no larger than 8 MiB. The
64 MiB automatic-checkpoint interval is an independent recovery-policy constant and does not
change when this write-task ceiling is tuned.
Completion at this stage requires a re-observed durable prefix equal to
the described source size; the staged file remains unpublished for verification and publication.

### Verification

With read-back verification enabled (the default), copy-time generic transfer computes source BLAKE3 during the initial complete sequential
read, then sequentially rereads the complete durable staged destination and compares its
BLAKE3 before publication. A destination whose staged object cannot be read before publication (S3
under ADR-0006: parts are invisible until `CompleteMultipartUpload`) declares its verification point
after publication; it rereads exactly the version it wrote and reports a mismatch or a newer current
version with `final_destination_changed`. Recovery includes reused content in the complete verification.
The Local implementation performs both passes through bounded buffers, checks cancellation
between staged reads, and returns a recoverable unpublished stage on verification failure.
Backend-native success is evidence only when the adapter declares `NativeStorageGuarantee`;
size and ETag alone are insufficient. Standalone content validation compares two byte
streams and stops on the first mismatch or read failure, cancelling the other reader.

### Publication

Publication occurs only after required verification. File publication has one behavior: replace the
final destination with the staged object. Local and rename-capable backends use atomic replacement;
other backends retain their documented reconciliation rules. The request API does not expose
`FailIfExists` or `VerifyOrSkip`, and backends do not stat or hash an existing final merely to select
a publication policy. Existing final content remains unchanged until successful publication.
Publication failures explicitly distinguish pre-commit recoverable staged state from failures
after the final path changed. Post-commit cleanup or durability failures never claim that the
stage is recoverable or that `FinalDestination` is unchanged; they retain a separate idempotent
cleanup handle for staged artifacts.

### Cancellation and failure

Cancellation stops at a safe point and normally preserves a valid checkpoint. A discard
policy deletes only staged state whose ownership is proven. Failures carry lifecycle stage,
source/destination attribution, retry safety, recoverability, and failure scope.

Required metadata is applied to backend-owned staged content before publication. A required
metadata failure leaves the final destination unchanged and returns the partial family report;
best-effort/omit behavior is already fixed in the compiled plan. Transfer never exposes a
post-publication metadata workaround, never deletes its source, and returns only a neutral
source-deletion-safety fact for terrasync policy.


The expert destination's write entry also observes cancellation while waiting for caller-owned
input. It delivers a typed Cancelled/Write/Transient input failure and ends that stream while
continuing to await the backend write, allowing owned in-flight operations to settle. This guard
does not replace backend request timeouts or claim to interrupt an already stalled protocol request.

## 10. Recovery contract

**Nothing is kept where data-mover runs** ([ADR-0006](../adr/0006-destination-resident-recovery.md)):
artifacts are named from the final file name in its parent directory, the destination holds a pointer
with the full recovery binding, and prepare decides resume or restart from what it finds there (resume
on an equal binding; otherwise clean up in place and start from zero, reporting why). The recovery
binding (v3, C5) is `TransferIdentity` (derived from source endpoint, source path, version selector,
destination endpoint and final path) plus the source path and observed identity, size, content version
and the destination. Every destination is prepared through `prepare_at_destination` (the decision
table in `src/storage/discovery.rs`, the pointer codec in `src/storage/pointer.rs`) under an
in-process lease per (destination endpoint, final path). The local recovery store that preceded it —
`<binding>.state` records and `.lock` leases under `DATA_MOVER_RECOVERY_DIR` / `XDG_STATE_HOME` /
`HOME`, its `Publishing` state, the `recover` / `RecoveryIdentity` role surface and the
`RecoveryRegistration` / `RecoveryCompletion` phases — was removed in C21.

Local namespace durability uses a shared directory-handle helper. On Windows it opens the
existing directory capability with read/write access and `FILE_FLAG_BACKUP_SEMANTICS` before
`sync_all()`; read-only directory handles cannot satisfy `FlushFileBuffers`. Publication,
checkpoints, claim cleanup and new parent directories retain real directory synchronization, and synchronization failures remain errors.

`TransferPolicy` offers `Checkpointed` (the default), `AtomicReplace`, and Local/HDFS `Direct`. Local Direct writes the final inode without staging, rename, checkpoints, or final persistence barriers; see [ADR-0003](../adr/0003-transfer-policy-direct.md). HDFS uses ordered append and close-based checkpoint barriers; see [ADR-0004](../adr/0004-hdfs-transfer-policies.md). AtomicReplace restarts from zero without
creating checkpoints; Local and NFS skip final persistence barriers but retain staging,
cancellation checks and atomic publication. Success in AtomicReplace mode does not promise crash
durability. Other protocols may retain their required persistence operations. It is the only
recovery control accepted from terrasync. Data-mover selects the effective behavior after route and
source-read planning and reports it as `EffectiveRecovery`.

For eligible multi-source-chunk streaming with `Checkpointed`, the destination looks for what an
earlier attempt left beside the final file and resumes an equal binding from the durable prefix it
re-observes, or cleans up and starts from zero; it writes its pointer at the first durable
checkpoint (at prepare for a `recoverable` stage, and for an S3 upload over the interval). Successful
publication and explicit discard remove the pointer and the stage — the pointer first, so a clean-up
that fails halfway never leaves a pointer that would resume. A pointer without its stage (probably
published before the pointer went) is deleted and the transfer restarts
(`Restarted { PointerWithoutStage }`); a corrupt pointer is cleaned up the same way. Pointers are
never interpreted by terrasync. See "Local destination-resident recovery", "NFS execution and
automatic recovery", "CIFS destination-resident recovery", "HDFS destination-resident recovery" and
"S3 destination-resident recovery" below.

A streaming transfer that fits within one effective source-read chunk uses an ephemeral stage even
under `Checkpointed`, because it has no useful intermediate checkpoint. This decision does not use
the destination write ceiling: a destination may split that one source chunk into multiple writes.
The engine arms no recovery for a native copy; the destination may turn it on itself (an S3
multipart copy once its parts reach the automatic interval, ADR-0006 C18), and the outcome then
reports what a streamed copy of the same stage would — `Checkpointed`, `SkippedBelowCheckpointThreshold`
or `Disabled`. Only a `Checkpointed` native copy that is one server-side operation (S3: one
`CopyObject` up to 64 MiB) reports `NotApplicableNative`: it has no recovery state. A `Checkpointed`
transfer to a destination that keeps no progress (`StagedDestination::resumable_at_destination`
false: an ONTAP NAS bucket, P7 §14.2) reports `UnsupportedByDestination` on every route and size,
and prepares with nothing looked for. Restart upload is an
explicit data-mover lifecycle action that discards its owned failed stage and state before starting
from zero.

A checkpoint is valid only when the backend re-observes the staged state, binds it to the
same transfer/source/destination, independently observes reusable bytes or parts, and meets
the requested verification guarantee. The destination pointer is versioned, integrity-checked
(BLAKE3 over its bytes) and validated before any destructive action.

Recovery bindings also include a source content-version observation, separate from object identity.
Local captures mtime and ctime from the same stat as its descriptor (mtime and creation time on
non-Unix platforms). NFS needs both server mtime and ctime to supply a version. CIFS takes
LastWriteTime and ChangeTime from the same CREATE response as the file ID and content version.
A stable file ID can survive an in-place edit. Atime is excluded from version comparisons.
A metadata version cannot distinguish same-size edits within one filesystem timestamp tick
when all sampled timestamps remain identical.
For an ordinary or expert `Checkpointed` transfer that can discover progress, a `StableWithinBackend`
identity requires a nonempty `content_version`. In ordinary transfers automatic metadata observation and planning
run first. Their errors, including a timeout or a missing required mtime, retain their own
classification. A bound observation contradicting the descriptor's mtime or ctime fails with
source `Conflict` before a previous prefix can be adopted. Once metadata planning succeeds,
a missing or empty version returns permanent source `Describe/Unsupported` before the destination
lease or prepare. Admission and prepare use the same discovery decision. This also
covers hash discovery below the current checkpoint creation threshold. The caller can request
`AtomicReplace` to discard owned progress and copy from zero. Transfers to destinations that
keep no progress do not require this evidence. A version change alters the recovery binding
even when read-back verification is disabled.

Local (since ADR-0006 C8) records its checkpoint in the destination pointer beside the final file,
bound to the recovery binding and transfer identity; nothing is kept where data-mover runs. Its pointer records only a contiguous prefix after the
staged file has crossed a persistence barrier. Recoverable Local writes pause input after each
backend-owned 256 MiB interval, drain inflight positional writes, verify the completed range is
contiguous, synchronize file data and length, and atomically replace the checkpoint record before
issuing later offsets. Resume rereads the complete source sequentially
for BLAKE3 but emits writes only after the re-observed durable prefix. What prepare finds decides
resume or restart (the decision table above); a restart reports its reason. Local holds its
`.data-mover-<digest>.claim` beside the final file under an exclusive OS file lock from prepare until
publication or discard. NFS (since ADR-0006 C10) has no claim and no recovery identity: it takes a
stage over by rewriting the pointer with its own nonce, and every later pointer write, the
publication and a clean-up first check that nonce (see "NFS execution and automatic recovery").
CIFS (since ADR-0006 C11) and HDFS (since C12) work the same way: no claim, no recovery identity, a
nonce-fenced pointer.

Backend mechanisms:

- Local/NFS/CIFS: persisted contiguous durable prefix; writes beyond a gap are not reusable;
- S3/DXN: objects up to the single-PUT threshold (`S3BackendConfig.single_put_threshold`, default
  8 MiB) are one `PutObject` to the final key, verified after publication, with no recovery state;
  larger ones: a multipart upload on the final key, whose contiguous prefix of service-enumerated
  parts a resume continues from, named by the nonce-fenced `.upload` pointer beside the key (see
  "S3 destination-resident recovery"); no adapter claim (the conditional PUT one relied on is
  rejected with 404 by MinIO `RELEASE.2023-03-20`) — one destination key is never written by two
  transfers at once (caller contract), plus the engine's in-process per-key guard;
- HDFS: deterministic `.stage` beside the final file, its length after forced lease recovery, and
  continuous verified tail append.

The HDFS architecture adapter is split at a protocol boundary: `storage/backends/hdfs`
owns neutral facts, traversal, range reads, staged publication, and metadata semantics,
while the existing `HDFSStorage` owns Hadoop clients, Kerberos/HA configuration, and
protocol error translation. A staged transfer writes the deterministic same-directory `.stage`
(see "HDFS destination-resident recovery"), with bounded chunks, BLAKE3 readback, and rename
publication; `Direct` writes the final path. HDFS
string owner/group, replication, block size, and mode are persisted as backend facts;
the current neutral ownership observation cannot yet expose string principals. ACL
and xattr are reported unsupported until public dependency APIs are bound, rather
than triggering unconditional scan-time calls or claiming unevidenced support.

All destinations support restart. Resume is advertised only for combinations with reliable
source positioning and validated backend checkpoint truth. Advertising CIFS resume support
requires smb-rs to pass the FAS2750 gate. Unknown staged ownership is report-only and never
deleted automatically.

## 11. Source-only transfer QoS

QoS is a shared transfer-group source-read budget. Terrasync chooses the immutable group
policy; data-mover enforces it at actual source reads. It supports soft average bandwidth,
hard ceiling, bounded peak credit/duration, source-read IOPS, fairness, and cancellation-aware
waits. Historical constructors and unevidenced hot update are removed.

During the ordered migration, the target transfer seam never calls the historical `QosManager`.
That legacy manager remains confined to the old copy/convenience surface until the post-matrix
removal ticket #150 deletes those public paths, as required by the parent migration sequence; no
adapter bridges it into `SourceQosGroup` and no new caller may depend on it.

The public seam is an immutable `SourceQosPolicy` held by a cloneable `SourceQosGroup`.
Each `TransferRequest` may join one group and receives a private per-attempt meter while all
clones contend on the same FIFO admission scheduler. `ReadRequest` carries that private budget
to the source adapter; the adapter may reduce a protocol read to the admitted sub-range and
records bytes only after the source returns them. Cancellation while queued releases the waiter
without charging an operation or payload. Neither the destination role nor verification receives
the source budget.

Rules:

- newly client-streamed payload is bandwidth-charged once at source admission;
- an actual retried source read consumes source IOPS again;
- destination writes/persist/publication are not shaped or charged;
- traversal, metadata observation, and standalone validation need separate budgets;
- resume charges only repeated/new source work; restart charges all rereads;
- internal chunks and channel operations are not IOPS.

S3 preserves its configured bounded GET size under bandwidth shaping. The source
waits for the whole request's byte budget before dispatch, with the policy's
maximum read size as the burst bound; a 10 ms bandwidth quantum must not split
one GET into many requests. This is admission pacing rather than instantaneous
socket-level shaping. QoS GET retries use single SDK attempts and re-enter the
shared admission scheduler, bounded to three attempts per range. Each attempt
reserves its byte cost and consumes one IOPS slot; returned payload statistics
count only complete successful ranges. Source identity conditions are retained
across retries. Metadata/HEAD requests remain outside the payload-read budget.

S3 native copy remains allowed with QoS enabled. Server-internal payload is not client-shaped.
Outcomes distinguish logical payload, client-streamed shaped bytes, native bytes, source read
operations, and native requests, and explicitly report native payload as unshaped. Payload route
is not a request option: an eligible connected S3 pair always uses native transfer.
The same accounting snapshot is available on `TransferFailure`, so cancellation and later-phase
failures report the source work already performed. Resume and restart create new per-attempt
meters against the shared group; every source reread required for BLAKE3 verification is charged,
while reuse of the destination durable prefix never creates destination-side QoS charges.

## 12. Failure taxonomy

`EntryOperationFailure` identifies one entry and one operation while the backend session
remains usable. It may flow to terrasync for continue/stop policy.

`BackendSessionFailure` means connectivity, authentication, configured-root access, or an
equivalent session-wide loss. It terminates the affected traversal or transfer session and
is never duplicated once per entry.

`TransferFailure` additionally records lifecycle phase, source/destination attribution,
transience, safe protocol replay, staged-state disposition, and any validated recovery
identity. A backend performs only safe protocol retries; terrasync owns job retry decisions.


`TransferFailure::cleanup_for_policy(policy)` consumes only the failed attempt's cleanup
ownership and returns the same typed failure. `Checkpointed` keeps unpublished stage state;
other policies discard it. After possible publication the operation releases only transient
artifacts through the existing publication cleanup rules and never rolls back final content.
The original phase, cause, metadata report, source QoS and uncertainty evidence survive without
cloning a separate diagnostic. A cleanup refusal is available independently through
`cleanup_failure()` and does not replace the primary cause. Callers that explicitly choose
unconditional discard or published-artifact cleanup can still use the corresponding methods.

## 13. Legacy disposition and migration

| Historical surface | Disposition |
|---|---|
| `StorageType`, path type detection | Replace with `BackendKind` and typed config |
| operation-heavy `StorageEnum` | Delete; use `Storage` as the thin identity/role-lending seam |
| `EntryEnum`, `NASEntry`, `S3Entry`, `HDFSEntry` | Replace with `ObservedEntry` and private typed facts |
| `walkdir`, `walkdir_2`, both iterators, `AsyncReceiver` | Replace with one observation stream |
| NDX/pages/tree events | Move to terrasync |
| `StorageEntryMessage`, `ErrorEvent`, `ChangeKind` | Move to terrasync |
| `copy_file`, `copy_file_resumable`, three-stage compatibility surface | Replace with `transfer` and expert session |
| `ResumeContext` | Replaced by the destination pointer beside the final file (ADR-0006) |
| `StreamHandle`, `DataChunk`, commit callbacks | Make crate-private runtime details or delete |
| `storage_resume_compat`, `hdfs_legacy_resume`, `.terrasync-part` | Delete |
| scattered metadata/copy ACL/xattr helpers | Replace with Metadata role; shared ACL codecs in model, protocol conversions private |
| whole-file byte convenience and scattered hash helpers | Delete; retain integrity module contracts |
| NFS export and S3 bucket discovery | Export narrow discovery helpers from `storage`; implementation stays in its backend |
| verified StorageGRID/DXN/NFS/HDFS/CIFS quirks | Keep inside owning backend adapter |
| tar job manifests/orchestration, DB/job retry/redo/requeue | Move to terrasync; retain bounded archive byte composition in `tar_pack` over storage roles |
| per-backend `delete_dir_all_with_progress` | Replace with one `Namespace`-role recursive delete |
| per-backend integrity comparison over the storage enum | Replace with the `integrity` module over `ReadSource` + `Metadata` |

Migration is architecture-first and coordinated:

1. implement model, role, traversal, metadata, integrity, and transfer seams;
2. migrate terrasync snapshot/database, pure-scan, local-copy, and remote-session projections;
3. run the complete acceptance package against both repositories;
4. remove all legacy surfaces in the same migration before release.

There is no deprecation phase, compatibility adapter, old wire support, dual database codec,
or interval with two authoritative state machines.

## 14. Conformance

The architecture is implementable only together with the two YAML matrices and acceptance
gates named at the top. A change to a responsibility or semantic contract changes this
document; a change to a capability/cell changes the corresponding YAML; a change to evidence
changes `acceptance-gates.md`. No document duplicates another's authority.

### Local execution and automatic recovery

The accepted decision is [ADR-0001](../adr/0001-local-transfer-execution-and-recovery.md). Ordinary Local transfers default to automatic recovery: a 64 MiB destination checkpoint interval, with eligibility requiring a file strictly larger than that interval and more than one effective source chunk, selected once before payload I/O. Checkpointed uses this rule; a checkpoint boundary reached at end of file skips the periodic checkpoint and proceeds to final synchronization and publication. Eligible fresh stages write their first destination pointer at their first durable checkpoint. Smaller multi-chunk transfers still use inflight reads and writes without checkpoints. AtomicReplace skips new checkpoints and Local final durability barriers. See [ADR-0002](../adr/0002-auto-and-quick-policy.md).

Single-source-chunk transfers bypass the producer/channel but preserve source length checks, cancellation and atomic publication; final durability follows Checkpointed or AtomicReplace. Backend write ceilings independently govern splitting and concurrent writes. `Bytes` slices retain their allocations; Local does not concatenate source fragments to fill its maximum write size. Prepared stages reuse directory capabilities within an attempt.

### NFS execution and automatic recovery

Ordinary NFS transfers use the same fixed 64 MiB Checkpointed eligibility interval, independent of
negotiated protocol chunk sizes. Checkpointed sends UNSTABLE WRITEs while retaining their verifier evidence.
It COMMITs at the first eligible recovery boundary or at EOF, so files below the threshold pay only
the final COMMIT. Eligible copies turn recovery on only after the first interval is a contiguous
committed prefix and the destination pointer recording it has been atomically replaced (ADR-0006
C10); nothing is registered where data-mover runs. Every later 64 MiB boundary replaces the pointer
after its data barrier. Resume trusts the pointer's prefix instead of the stage length and truncates
any inflight tail. Stage and pointer are the deterministic hidden siblings
`.data-mover-<digest>.{stage,pointer}` of the final file; the pointer carries a per-prepare nonce
that fences a stage another writer took over. The earlier random-name stage, `DMNCKP01` checkpoint
file, `DMNRCV03` recovery identity and claim rename were removed in C10d. NFS traversal omits the
reserved `.data-mover-` siblings.
Once recovery is active, bounded batch COMMITs may occur more frequently to release retry payloads,
but they do not advance the recorded recovery prefix. AtomicReplace uses bounded UNSTABLE WRITEs without COMMIT, then closes and atomically renames
the stage; it creates no recovery record and does not promise server-crash durability. Both modes
retain the negotiated NFS write ceiling and the common inflight backpressure.

The NFS write path distinguishes the requested stability from the server-reported commitment.
`FILE_SYNC` replies need no ordinary COMMIT and do not retain payload bytes for verifier replay.
`UNSTABLE` and `DATA_SYNC` replies retain payload bytes and count toward the bounded COMMIT batch.
All retained outcomes still pass through the backend's batch-completion primitive at recovery and
EOF boundaries so pNFS layout synchronization remains protocol-owned.

`TransferRequest::with_read_back_verification` selects `ReadBackVerification::Enabled` or `Disabled`. Outcomes carry that selection and `blake3: Option<[u8; 32]>`; `None` explicitly means destination read-back was not performed. The expert interface continues to require verified evidence.


Local destination-resident recovery (ADR-0006 C8): Local keeps nothing where data-mover runs. Its stage, pointer and claim sit beside the final file under deterministic names
(`.data-mover-<digest>.{stage,pointer,claim}`); the pointer is the checkpoint record and carries the
durable prefix; the flock'd claim is held from prepare until publication or discard. NFS moved to
the same deterministic names in C10 (stage and pointer, no claim), CIFS in C11.

CIFS destination-resident recovery (ADR-0006 C11): stage and pointer are the deterministic hidden
siblings `.data-mover-<digest>.{stage,pointer}` of the final file, and pointer updates go through the
fixed `.pointer.tmp`, written and FLUSHed, then renamed over the pointer. There is no claim file (the
smb-rs facade offers no share-mode or lease control); as on NFS, the pointer carries a per-prepare
nonce that fences a stage another writer took over. The pointer records only FLUSHed bytes; SMB
cannot shorten a file, so a resume rewrites from the recorded prefix on. Final paths holding `\`,
`:`, empty / `.` / `..` or artifact segments are refused (C11a). The earlier random-name stage
(`.data-mover-<destination-path-hash-16>-<uuid-32>.stage`), `DMCCKP01` checkpoint file,
`data-mover:cifs-recovery:v1` recovery identity and `.claim-` rename were removed in C11d; no
backend uses that naming any more.

HDFS destination-resident recovery (ADR-0006 C12): stage and pointer are the deterministic hidden
siblings `.data-mover-<digest>.{stage,pointer}` of the final file; pointer updates go through the
fixed `.pointer.tmp`, created exclusively, written and closed, then renamed over the pointer. There is
no claim file — the HDFS lease exists only while a writer has the file open and belongs to the
process — so, as on NFS and CIFS, the pointer carries a per-prepare nonce that fences a stage another
writer took over. The pointer records the last hsync'd prefix as a lower bound; a resume forces lease
recovery on the stage (which also fences the dead writer) and continues from its closed length. The
earlier random `.data-mover-<digest>.part` stage, the `hdfs-recovery-v1` recovery identity and the
`.claimed` rename were removed in C12d.

S3 destination-resident recovery (ADR-0006 C14–C19): every S3 stage writes the final key. An object
up to the single-PUT threshold is one `PutObject` (a native copy up to 64 MiB one `CopyObject`); a
larger one is a multipart upload on the final key, and a checkpointed one over the 64 MiB automatic
interval (or of unknown size) is named by the `.data-mover-<digest>.upload` pointer object beside the
key (upload id, part size, per-prepare nonce; no durable prefix — `ListParts` is the durable record). Publication completes
the upload; verification reads the object back after publication, pinned to the version or `ETag` the
write reported. The earlier temp key under `.data-mover-stage/`, copied to the final key at
publication and resumed from a local recovery identity, was removed in C19; the store-era `prepare`,
`recovery_identity` and `recover` role methods went with the local recovery store in C21.

### S3 version history migration (ADR-0006 C20)

History migration is a caller procedure built on `SourceVersion`, not a data-mover operation. To
copy one object's versions into a versioned destination bucket:

1. **Enumerate** with `StorageTraversalSource`. Versioned buckets automatically yield each key's
   `history()`, including keys currently deleted. Gather its ordered segments through
   `is_complete()`, then process `records()` oldest first. `VersionRecord::source()` chooses the
   exact object version; a delete marker has no source selector. Prefer this path over the legacy
   listing, which remains only until the P7 cleanup and has weaker ordering guarantees.
2. **Copy** each version with
   `TransferRequest::new(..).with_source_version(SourceVersion::Id(version_id))`, oldest to newest,
   **one at a time per key**, each only after the previous one succeeded. Streamed and native
   S3→S3 routes both pin the version (`GET ?versionId=`; `CopyObject` / `UploadPartCopy` with
   `?versionId=` and the bound `ETag`, C18).
3. **Record** `TransferOutcome.destination_version` per source version. Each successful transfer
   adds exactly one destination version at the final key; `None` means the destination reported no
   real version.

Semantics the procedure relies on:

- **Identity.** The selector is part of the derived `TransferIdentity`, so every version is its own
  transfer. Resubmitting the same request (same `Id`) from any process with no local state resumes
  it: a `Checkpointed` object over 64 MiB leaves a multipart upload and a `.upload` pointer on the
  final key and reports `prepare = Resumed { bytes }`; anything else (objects up to 64 MiB,
  `AtomicReplace`, `Direct`) restarts from zero. An interrupted version must
  be finished before the next one: the next version's prepare finds the pointer of another identity,
  aborts that upload and removes the pointer (`Restarted { OtherTransfer }`, or `BindingChanged`
  under a shared `with_identity_override`), and the version then lands out of order when copied
  later.
- **Order.** Destination versions are ordered by when each copy published, not by the source's
  timestamps; parallel submissions to one key scramble that order and clean up each other's
  pointers. Within one process the per-destination guard refuses the second one at prepare
  (`Conflict`, transient, "another transfer in this process is writing this destination file");
  across processes one writer per key is the caller's contract.
- **Duplicates.** Nothing is skipped as already copied: running a finished version again adds
  another destination version. A failure with `final_destination_changed` may already have created
  one.
- **Delete markers.** A marker has no content. `ReadSource::describe_version(Id(marker))`
  accepts an exact marker HEAD (including the standard 405 response only when its marker and
  version headers confirm the requested identity). The descriptor has `size=None`, no content
  version and `listing_only=true`; its one-record history is partial. `read` refuses it, even for
  an empty range. `describe(Current)` still reports absence when a marker hides the current key.
  Marker replay uses the existing namespace deletion semantics between data versions; the caller
  owns sequencing and the actual published version mapping.
- **Marker persistence.** A certified object bucket's `Namespace::persist_observed` confirms a
  selected marker with one exact-version HEAD. It preserves both historical and current records.
  For a marker descriptor whose selector is changed to `Current`, it additionally lists the exact
  key and requires the same marker to be its unique latest record. Pagination retains at most
  one current record and conflict flags plus the existing bounded continuation tracker. Every
  continuation is passed back unchanged until real stream EOF; it is opaque and cannot be
  compared with a relative key or stripped of its storage prefix. Confirmation reads the filtered
  prefix, including any neighboring names; a later page failure cannot authorize readiness.
  The outer cancellation token cancels HEAD and LIST. A null marker requires modification-time
  evidence; NAS, foreign/incomplete evidence, contradictory latest records, missing identity or
  changed current bindings fail closed. These are read-only checks, not writer exclusion locks;
  the caller must exclude concurrent writers through source deletion. SDK request timeouts and
  caller budgets still apply; this operation adds no implicit product retry window.
- **Destinations without versioning.** In a suspended or unversioned bucket every copy replaces the
  single `"null"` version, so only the last copied version remains and `destination_version` is
  `None`.
- **Not preserved.** Destination versions get new version ids and `Last-Modified` times (write
  time). `transfer` carries no tags, user metadata, content type, Object Lock retention or legal
  hold, storage class or encryption settings from the source version (the S3 destination declares
  `stores_nothing()`; see `.claude/docs/metadata-negotiation.md`). Tags reach a destination version
  only through a caller's metadata plan (`MetadataMutation::Tags`, applied after the write).

### HDFS source baseline metadata

Automatic copy observes HDFS mode and timestamps in the same stat that validates the described
source identity. A separate mode-only copy observation carries no fabricated numeric UID/GID
and leaves the existing metadata snapshot encoding unchanged. The metadata planner applies
mode to Local (Unix), NFS, and HDFS destinations while reporting owner/group loss and preserving
the destination principals. CIFS does not advertise POSIX mode conversion and reports that loss.
Compatible mtime is copied; atime and creation time remain excluded. Local mode application
uses permissions only; NFS uses a mode-only SETATTR, without reading or rewriting ownership.


The implementation is distributed across the [crate workspace](crate-workspace.md).
That document defines package ownership, feature selection and the 0.4 build migration;
the operation and persistence contracts in this architecture remain authoritative.

### Direct 稀疏补丁

`StagedDestination::supports_sparse_patch()` 默认 false；仅 Unix Local 实现。
`patch_direct(stage, input, final_size, cancel)` 只接受 Direct stage 和有序、非重叠、有界补丁，
保留未触及区间，最后调整长度，返回实际写入字节数。失败允许留下部分更新。
它不同于 `write_positioned`：后者的 Direct 生命周期从零重建文件，不能用于跳过旧区间。

调用方必须先消费所有旧 basis 引用，验证完整输入及原 basis 的版本，再开始补丁写入。
该接口不承担事务回滚或网络恢复；最终内容校验、元数据和 publication 仍使用现有角色接口。

`transfer::DirectPatchSession` 拥有完整的补丁输入生命周期：固定 basis 描述、仅暂存差异、
拒绝未完成输入、复核 basis 版本、应用补丁、读回校验、元数据及发布。
产品层只传递有界 `DirectPatchChunk`、读取 `DirectPatchProgress` 并在验证源端证据后完成会话。
调用方在 `prepare` 时传入取消令牌；会话持有子令牌，贯穿输入等待、basis 读取、补丁、校验、
元数据和发布。取消前尚未应用的补丁随会话释放，开始改写后可能留下部分更新，重试须重建
basis。正常取消等待 backend 的写入／校验返回并收尾；丢弃会话或提交 future 也会取消子令牌，
使已启动的 Local 后台校验停止，不取消父令牌及兄弟操作。backend 仍负责其原生调用的取消检查
及资源释放；单次阻塞系统调用需先返回，不能把异步 future 被丢弃等同于阻塞线程已结束。
同位置未变化提示必须来自已读取的可信 basis 字节；不能直接接受未验证的 wire 跳过指令。
Unix 输入文件创建后立即 unlink，保留的 fd 在异常或进程结束时自动回收；其他平台依能力拒绝。
接收中断不会修改原目标，应用补丁期间失败可能留下部分更新，重试必须重新生成 basis 签名。
