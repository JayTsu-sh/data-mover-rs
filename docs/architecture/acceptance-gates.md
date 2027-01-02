# Architecture Acceptance Gates

Status: normative evidence specification

Authorities: `storage-transfer-architecture.md`, `backend-capability-matrix.yaml`,
`directed-transfer-matrix.yaml`

This document defines how a claim becomes evidence. It does not redefine architecture or
capabilities.

`current-real-environment-evidence.yaml` is a machine-validated historical ledger for the
eight profiles. It records current passed, failed, and missing evidence only; it is
non-normative and cannot create a compatibility or support requirement.

The target module tree and one-way dependency rules are enforced on every pull request by
`python3 tests/validate_architecture_dependencies.py .`. The guard covers public versus
crate-private visibility, backend-facade isolation, runtime direction, backend-neutral
transfer/traversal orchestration, and product-term leakage.

## 1. Acceptance levels

### ArchitectureReady

ArchitectureReady means implementation may begin. It requires:

- the four architecture-package files exist and parse/render;
- five backend kinds and eight validation profiles agree across all files;
- the directed matrix contains exactly 64 unique ordered pairs;
- every cell has byte-transfer, recovery, native, metadata, and namespace declarations;
- interfaces, state transitions, cancellation, failure, ownership, and migration are total;
- every Required claim maps to a gate below;
- no unresolved placeholder, blank state, ambiguous support claim, or duplicate authority exists.

ArchitectureReady does not claim the target implementation passes ReleaseReady.

### ReleaseReady

ReleaseReady means the exact candidate commit may be formally released. It requires all PR,
nightly, scheduled, consumer, device, and documentation gates applicable to every formally
supported profile. There are no manual waivers, `continue-on-error` exceptions, or flaky
retry-until-green acceptance. Invalid environment evidence is rerun for the same commit or
the profile/feature is formally reclassified experimental in both matrices and documentation.

## 2. Gate result record

Every real or scheduled run emits a durable report containing:

```text
gate_id, repository, exact_commit, dependency_commits, run_id,
source_profile, destination_profile, mode, fixture_set,
started_at, completed_at, outcome, artifact_links, environment_fingerprint
```

The two repositories share profile definitions, fixture identities, and run IDs. Each owns
its orchestration and report; a data-mover pass cannot satisfy a terrasync gate.

Credentials are CI secrets only. Every run uses isolated roots, shares/prefixes/buckets,
database names, and a unique run ID, followed by cleanup in an unconditional finalizer.

## 3. PR gates

| Gate | Required evidence |
|---|---|
| `DM-COMPILE` | data-mover all targets/features used by supported profiles compile |
| `DM-FMT-CLIPPY` | rustfmt and clippy with repository deny policy |
| `DM-UNIT` | model, codecs, capabilities, state transitions, metadata conversion, QoS |
| `DM-LOCAL-CONTRACT` | Local traversal, staging, recovery, integrity, metadata, failures |
| `DM-MATRIX-SCHEMA` | both YAML files parse; profiles and all 64 unique cells complete |
| `DM-ARCH-DEPS` | target module direction and no terrasync/product terminology violation |
| `DM-SECRET-SAFETY` | configs, errors, debug output, and snapshots do not expose secrets |
| `TS-COMPILE` | terrasync workspace compiles against the exact candidate data-mover commit |
| `TS-FMT-CLIPPY` | terrasync formatting and lint policy |
| `TS-UNIT` | snapshot codec use, DB query index, local/remote projections, loss policy |
| `TS-LOCAL-SMOKE` | pure scan, local copy, and in-process control flow on Local fixtures |

PR fault tests use deterministic adapters at the same public/expert seams as real backends.
They inject every lifecycle failure without testing private protocol representations.

Namespace mutation requirements are per verb: S3 directory creation remains unsupported,
while current-key deletion and standard S3 file rename have role implementations. Recursive
S3 deletion streams current `ListObjectsV2` pages into batches of at most 100 `DeleteObjects`
keys, reports each partial failure, and retains version history. Hidden transfer artifacts and
folder markers are cleaned with their containing directory; ordinary children prevent a
single-directory deletion. Keeping the configured root still cleans its transfer artifacts.
HDFS offers explicit native subtree deletion, with a separate opt-in for deleting the configured
storage root; portable recursive deletion continues to report individual entries.

The namespace regression gate covers these distinctions, source preservation after failed
S3 copy, metadata/tag preservation for both S3 rename forms, and bounded bulk-delete requests.

S3Protocol::delete_objects also accepts existing SourceVersion selectors. Current retains the
namespace behavior above; Id (including literal null) permanently removes only that exact
version or marker. Inputs are validated before mutation, version receipts match key plus ID,
and missing/unknown/duplicate receipts cannot confirm success. SDK requests contain at most
100 selectors; a failed version batch prevents subsequent submissions and preserves every
returned entry failure. The fallback protocol uses exact single-version deletes and stops
at its first failure. This primitive does not itself authorize source cleanup, enforce current
last, or certify all target history; the purge caller owns those gates. Application adoption
requires complete partial-failure reporting and independent verification of remaining source
versions, target readiness and task/callback statistics.

Namespace::purge_observed uses the dedicated PurgeFailure error contract: the primary typed
role failure remains the standard source, an optional selector identifies its version, and
additional bounded version causes remain typed. The S3 implementation sends only old records
in batches of 100, retains the current anchor until all old batches succeed, and never converts
partial/unknown outcomes into success. Other role operations keep StorageRoleFailure and its
entry/session axes. Filesystem cleanup wraps its existing failure without changing mutation
behavior. Product callers must deliver all final causes without recounting one entry per
version; this library does not own job statistics or callbacks.


## 4. Parameterized directed matrix gates

For each `gate_key` in `directed-transfer-matrix.yaml`, the following three independent
gates are mandatory:

| Gate family | Execution |
|---|---|
| `DM-DIRECTED/<gate_key>` | data-mover high-level transfer plus expert-seam equivalence |
| `TS-SINGLE/<gate_key>` | terrasync single-process real source and destination |
| `TS-REMOTE/<gate_key>` | terrasync sender and receiver as two OS processes over real QUIC |

Every family executes the functional fixture set and asserts:

- streaming remains bounded and `FinalDestination` is unchanged before publication;
- create and overwrite (old target smaller, equal, and larger) are correct;
- copy-time BLAKE3 covers complete logical content;
- independent byte-stream validation stops at the first mismatch/read failure;
- cancellation and injected source/destination/verification/publication failures leave no
  partial final destination and return truthful staged/recovery disposition;
- valid streaming checkpoints resume from the pointer beside the final file; a missing stage,
  corrupt pointer, another transfer's pointer or a changed binding is cleaned up in place and
  restarts from zero, reporting why (`PrepareFact::Restarted`), and explicit discard/reupload
  starts from zero;
- recovery state lives only at the destination (ADR-0006): nothing is written where data-mover
  runs — `.claude/skills/_shared/resume_matrix.sh` fails when a run leaves anything in its fresh
  `HOME`; single-source-chunk streaming writes no pointer;
- entry failures and backend-session failures have different propagation;
- capability rejection happens before remote mutation;
- metadata and namespace result equals the cell declaration;
- source-only QoS is not bypassed or double-charged on client-streamed paths;
- native bytes, when used, are reported separately and explicitly unshaped.

Nightly runs all 192 parameterized gates (64 data-mover, 64 terrasync single-process, 64
terrasync two-process). Fixtures may be shared; result records may not.

## 5. Functional fixtures

With configured `chunk_size = C`, every functional cell includes:

```text
0, 1, C-1, C, C+1, 2*C+17 bytes
```

Additional fixtures:

- interruption inside an inflight/checkpoint interval and immediately after its durability
  barrier, with at least three intervals available;
- S3 object sizes on both sides of the single CopyObject/multipart-copy boundary;
- cancellation while recovery registration awaits durable acknowledgement;
- paths with spaces, Unicode, maximum supported length, and legal special characters;
- empty, deep, and wide directory trees plus an entry-level failure during traversal;
- overwrite targets smaller than, equal to, and larger than the source;
- metadata values that are preserved, mapped, dropped, unsupported, and fail to apply.

The HDFS memory gate uses 1 GiB and 24 GiB fixtures in scheduled validation.
The 100 GiB HDFS profile runs on demand with enough capacity. Functional matrix
cells use their own smaller fixtures.

## 6. Backend/profile gates

### Local

- `DM-LOCAL-CONTRACT`
- `TS-LOCAL-SINGLE`
- `TS-LOCAL-REMOTE`

The gate covers positional inflight writes, flush durability, rename/replace, ACL/xattr,
symlink, cancellation, resume, restart, and overwrite truncation.
It also exercises unified Local-to-Local preflight, neutral streaming planning, bounded source
ranges, durable unpublished completion, capability refusal before mutation, and cancellation
before prepare and during an active source read.

### NFSv3

- `DM-NFS3-CONTRACT`
- `TS-NFS3-SINGLE`
- `TS-NFS3-REMOTE`

The gate uses the public role-based storage, traversal, and transfer seams. It covers
mount/reconnect, stable-write durability, file handles, symlink observation, streaming
rename/replace, safe RPC retry, and checkpoint recovery after reconnect. Traversal checks
the mount's advertised observation capabilities. A mount advertising POSIX ACLs must
return a POSIX ACL value.
A mount advertising extended attributes must return a value, which may be an empty list.
Each unadvertised family must return typed `Unsupported`. A failed observation fails the gate.

### NFSv4.0

- `DM-NFS40-CONTRACT`
- `TS-NFS40-SINGLE`
- `TS-NFS40-REMOTE`

The gate independently covers v4.0 state/reconnect, file handles, stable writes, ACL/xattr,
rename/replace, replay safety, and recovery. ACL support is determined by the actual GETACL and
SETACL results. The DXN CI fixture on `10.128.135.141:/labenv-nfs` must pass GETACL/SETACL
with identical read-back through both raw `nfs-rs` and a fresh production role connection.
Historical `Unsupported` observations do not override current
operation results. Explicitly unsupported fixtures can select `--expect-setacl-unsupported`;
cluster-free tests independently verify typed permanent `Unsupported` mapping.
Traversal requires an NFSv4 ACL value. Named attributes must return a value when
advertised by the mount and typed `Unsupported` otherwise. NFSv3 or v4.1 evidence cannot substitute.

### NFSv4.1

- `DM-NFS41-CONTRACT`
- `TS-NFS41-SINGLE`
- `TS-NFS41-REMOTE`

The gate independently covers v4.1 sessions/state, file handles, reconnect, stable writes,
operation-result ACL behavior, rename/replace, replay safety, in-flight cancellation, restart
upload, and recovery. Traversal requires an NFSv4 ACL value. The gate requests named
attributes and requires a value when advertised by the mount and typed `Unsupported` otherwise.

### CIFS / ONTAP FAS2750

Required gate order:

1. `SMB-FAS2750-NEGOTIATE`: smb-rs parses and completes SMB 3.1.1 negotiation;
2. `DM-CIFS-CONTRACT`: data-mover validates both FAS2750 LIFs, authentication, traversal,
   sequential read, positional/out-of-order staged write, flush and re-observation,
   interruption/resume, restart, rename/replace, ACL, cancellation, and failure isolation;
3. `TS-CIFS-SINGLE` and `TS-CIFS-REMOTE`: terrasync application workflows.

Environment identity:

```text
LIFs: 10.128.61.200, 10.128.61.201
share: ontap_lisaauto_cifs
credentials: CI secret only
```

System libsmbclient is not acceptable evidence for smb-rs/data-mover capability. CIFS and
CIFS resume may enter the formal support list only after all named gates pass.
These are release validation requirements; runtime capability checks have no validation override.

### Standard-compatible S3

- `DM-S3-CONTRACT`
- `TS-S3-SINGLE`
- `TS-S3-REMOTE`

Covers range read, multipart staging/re-observation/restart, overwrite publication, tags,
delete, readback verification, and same-environment NativeTransfer planning/fallback.

### DXN S3

- `DM-DXN-CONTRACT`
- `TS-DXN-SINGLE`
- `TS-DXN-REMOTE`

Covers DXN delete checksum, verified rename/tag limitations, multipart resume/restart,
readback, native planning, and a standard-S3 isolation control proving the DXN adapter does
not alter ordinary S3 requests.

### HDFS

- `DM-HDFS-CONTRACT`
- `DM-HDFS-HA` requires a verified NameNode switch during shared maintenance or
  automated dedicated failover with restoration. Shared client disconnects alone
  do not satisfy this gate.
- `DM-HDFS-KERBEROS`
- `TS-HDFS-SINGLE`
- `TS-HDFS-REMOTE`

Covers continuous partial recovery, append/flush/re-observation, rename/replace, ACL/xattr,
HA failover, Kerberos, cancellation, memory budget, and safe retry.

### StorageGRID overlay

`DM-STORAGEGRID-REQUEST-CONTRACT` verifies that exact `x-id` removal is StorageGRID-only
and that every profile, standard included, signs a body-matching delete `Content-MD5`
(MinIO `RELEASE.2023-03-20` and Ceph RGW Octopus reject multi-object delete without it).
StorageGRID is not a ninth matrix profile yet; a shared StorageGRID 11.5.0 endpoint exists
since 2026-09-24, so promoting it is now possible. Until then the request contract remains a
ReleaseReady device overlay.

## 7. Recovery and failure gates

`DM-RECOVERY-FAULTS` and the matching terrasync modes inject:

- connection, authentication, and configured-root failure;
- traversal session loss and isolated entry permission/object failure;
- source open/read/range failure;
- destination prepare/write/persist failure, including partial out-of-order writes;
- corrupt, expired, tampered, source-mismatched, destination-mismatched, missing, and overlong
  checkpoint state;
- verification mismatch and publish/rename/complete-multipart failure;
- cancellation, process termination, reconnect, and restart;
- unavailable, corrupt, ambiguously persisted, and concurrently claimed recovery state;
- safe and unsafe protocol replay cases;
- QUIC disconnect and receiver termination/restart.

Every case asserts terminal state, failure stage and attribution, entry/session scope,
`FinalDestination`, staged-state disposition, and internal recovery-record validity. Merely
returning an error does not satisfy the gate.

## 8. Metadata and traversal gates

`DM-METADATA-MATRIX` enumerates all cell metadata declarations and verifies each
`preserved`/`mapped` result positively. `dropped_with_loss`, `unsupported`, and
`not_applicable` receive negative/preflight and loss-report tests. Application failures must
produce `failed`, never semantic loss.
The stable metadata seam must also prove that exact plans apply all requested families,
known timestamp loss is rejected or reported by policy, external principal mapping is
explicit, cancellation causes no later mutation, and a target failure returns partial outcomes.
The expert destination gate additionally proves `verify -> staged metadata -> publish` ordering,
fail-fast family application, and unchanged `FinalDestination` plus retained stage authority on
failure.

`DM-TRAVERSAL-CONTRACT` verifies bounded backpressure, cancellation, optional
`ObservationPlan` modes, no default extra ACL/xattr/tag calls, ordered result delivery as
defined by the traversal request, entry failures as items, and backend-session termination.
EOF is not completion evidence: the gate also requires a positive `TraversalCompletion`, while
session failure, cancellation, and internal producer loss remain distinct terminal outcomes.
For Local, the gate separately proves inline ownership/timestamp capture, no-call `InlineOnly`
behavior for ACL/xattr, `BestEffort` failure recording, `Required` entry failure, empty xattr
preservation, root confinement, and metadata snapshot reconstruction without backend access.

Terrasync gates additionally verify:

- lossless opaque snapshot round-trip and query-index consistency;
- no backend refetch while reconstructing a stored observation;
- scan completeness blocks deletion and generation commit after any incomplete traversal;
- local work distribution does not introduce wire/NDX identity;
- remote paging assigns session-local NDX without treating it as persistent identity;
- protocol v8 performs handshake and complete advertisement before NDX selection and rejects v7;
- remote expert transfer negotiates source/destination chunk ceilings and a backend-observed
  durable prefix without exposing recovery or backend facts;
- payload and source evidence remain ordered, connection credit is returned at each transfer
  terminal, and source QoS evidence reaches the destination unchanged;
- success, source change, cancellation, recovery registration, staged-metadata failure,
  post-publication recovery-completion failure, and mid-payload recoverable-stage ownership
  produce exactly one truthful terminal.

## 9. Integrity gates

`DM-INTEGRITY-CONTRACT` covers:

- copy-time BLAKE3 over complete logical content;
- resume/restart equivalence to fresh transfer;
- native guarantee classification and mandatory stream fallback when insufficient;
- atomic native copy remains ephemeral while checkpointed native copy waits for recovery
  registration acknowledgement before its first payload request;
- independent dual-byte-stream comparison;
- first mismatching offset and read failure cause immediate cancellation of both streams;
- size, ETag, successful write, or native call alone never proves content equivalence.

## 10. Source-only QoS gates

`DM-SOURCE-QOS/<source_profile>` runs for all eight source profiles and verifies:

- soft average bandwidth, hard ceiling, bounded peak credit/duration;
- source-read IOPS only;
- sub-chunk grants and multi-range/inflight payload;
- one shared transfer-group budget across concurrent files and absence of starvation;
- immediate cancellation while awaiting a grant;
- actual retried source reads consume source IOPS again;
- resume charges only reread/new client payload; restart charges all rereads;
- destination writes/persist/publication are not charged;
- traversal, metadata, standalone validation, chunks, and channels are not silently charged.

Every directed cell verifies client-streamed payload is shaped and counted once. S3 native
copy remains eligible: its logical/native bytes and native requests are separate, its
server-internal payload is reported unshaped, and no opaque source/destination IOPS are
invented. Streaming coverage uses a connected pair without native affinity; payload route is not
caller-configurable.

Terrasync single-process and two-process gates verify the shared limiter is applied on the
source/Sender side only and remains consistent with QUIC backpressure.

## 11. Performance gates

The pre-refactor reference is produced by
`tests/lab/run-performance-baseline.sh`. Its raw samples and JSON summary form
one evidence unit bound by `samples_sha256`; the reporter rejects mixed commit,
hardware, dataset, concurrency, requested chunk, or inflight conditions. The
nightly workflow signs both files with a Sigstore-backed GitHub artifact
attestation; a bare SHA-256 digest is not accepted as signed baseline evidence.

Before refactoring, capture a signed baseline on the same hardware, datasets, profile,
concurrency, chunk size, and inflight budget. `PERF-RELEASE` compares the exact candidate:

- large client-streamed throughput is at least 90% of baseline;
- small-file scan/copy entries per second are at least 90% of baseline;
- p95 entry scheduling latency degrades no more than 20%;
- peak buffered payload never exceeds configured inflight bytes;
- stable RSS does not grow linearly with file size;
- at identical concurrency/inflight settings, the 100 GiB RSS peak exceeds the
  conservative peak from at least six independent 1 GiB transfers by at most 10%;
- every internal channel has explicit capacity, backpressure, and cancellation.

Increasing default buffers, concurrency, or inflight capacity cannot be used to mask a
failure. HDFS additionally passes its profile memory budget and HA long-run gates.

## 12. Terrasync consumer gates

Terrasync must use the exact candidate data-mover revision and pass:

- full workspace compile, tests, formatting, and lint;
- observation snapshot/database/index round-trip;
- pure scan, complete/incomplete generation, and deletion safety;
- single-process local-copy projection for all 64 cells;
- real two-process QUIC projection for all 64 cells;
- paging, bounded backpressure, session-local index, terminal protocol, and error propagation;
- metadata policy/loss behavior, resume/restart, integrity, FinalDestination, and source QoS;
- absence of backend-fact/recovery parsing and backend-name transfer orchestration;
- enforced one-way dependency.

In-process transport tests supplement but never replace real two-process QUIC evidence.

## 13. Documentation and traceability gates

`ARCH-PACKAGE-CHECK` shall verify:

- Markdown links resolve and YAML parses;
- profile sets match and ordered cell count is exactly 64;
- every `gate_key` produces all three matrix gate families;
- every Required capability and cell maps to a gate;
- Unsupported and NotApplicable facts have a reason/semantic negative contract;
- capabilities awaiting acceptance name a gate and cannot enter the formal support list;
- the legacy-disposition table covers every inventory cluster;
- no public interface exposes terrasync products or private backend facts;
- no file contains an unresolved placeholder, blank status, or ambiguous support claim;
- superseded QoS proposals do not survive: QoS is source-only and does not disable S3 native
  copy.

The exact release candidate must have a successful nightly and scheduled report. Historical
passes, passes from another commit, and library-only evidence cannot satisfy ReleaseReady.
