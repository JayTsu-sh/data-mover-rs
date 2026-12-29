# data-mover-rs

Storage abstraction layer supporting Local, NFS, S3, HDFS, and SMB/CIFS backends.
All backends use `storage::connect_backend` and typed storage roles.
SMB/CIFS can be configured from an `smb://` URL or explicit config fields.

For replacements for the removed legacy APIs, see the
[migration inventory](docs/design/legacy-api-removal.md).

## Workspace builds

The default build includes all engines and backends. A minimal Local build uses
`--no-default-features --features backend-local,traversal,transfer,integrity`.
Use `cargo test --workspace` to run unit tests in the extracted crates.
See [crate ownership, features and 0.4 migration](docs/architecture/crate-workspace.md)
for dependency rules, recovery compatibility and extension points.

## Storage URL Formats

| Backend | URL Format |
|---------|------------|
| Local | `/path/to/dir` |
| NFS v3 | `nfs://server:port/export/path:/prefix?uid=1000&gid=1000` |
| HDFS | `hdfs://namenode:port/root` or `hdfs://nameservice/root` |
| S3 | `s3://access_key:secret_key@bucket.host:port/prefix` |
| S3 (TLS) | `s3+https://access_key:secret_key@bucket.host/prefix` |
| StorageGRID | `s3://access_key:secret_key@bucket.host:port/prefix?compat=sg` |
| DXN | `s3://access_key:secret_key@bucket.host:port/prefix?compat=dxn` |
| ONTAP S3 | `s3://access_key:secret_key@bucket.host/prefix?compat=ontap` |
| SMB/CIFS | `smb://username:password@server[:port]/share[/root]` |

Non-local URL paths accept raw UTF-8 or percent-encoded names. For example, `测试` and
`%E6%B5%8B%E8%AF%95`, `a b` and `a%20b`, or `100%` and `100%25` resolve to the same name.
Path names are decoded once at the backend boundary. Encode a literal `#` or `?` in URL paths;
S3 access and secret keys remain raw URL credential text, while SMB credentials may be encoded.
A literal `%20` in a path name is written `%2520` in its URL.

For NFS, `path-component-encoding` selects how names inside the export are
represented on that endpoint. It applies to directory entries and to components
of the optional `:/prefix`. Each source or destination URL can select `utf-8`
(the default), `gbk`, or `gb18030`. For example,
`nfs://nas/export:/资料?version=3&path-component-encoding=gbk` looks up the
prefix `资料` using GBK bytes. The export path uses the NFS mount URL's path syntax.

To copy GBK names from one NFS export to a UTF-8 NFS export, configure each URL:

```text
source      nfs://old-nas/export?version=3&path-component-encoding=gbk
destination nfs://new-nas/export?version=3&path-component-encoding=utf-8
```

A directory entry that cannot be decoded and re-encoded to the same bytes is
reported as a permanent entry failure with its raw name. Listing still returns
its valid siblings. An outgoing name the destination encoding cannot represent
is refused before the file or its staging data is created. The configured
encoding must match the name bytes served by NFS. Changing it invalidates scan
checkpoints for that endpoint. Symbolic link names use this setting, and their
stored target bytes are carried as link content.

S3 URL options (the query; leave one out for its default):

| Option | Values | Default |
|--------|--------|---------|
| `compat` | `sg`, `dxn`, `ontap` | standard S3 |
| `tls_verify` | `false` (only on `s3+https://`) | certificates verified |
| `bucket_type` | `nas` (only with `compat=ontap`; not implemented yet, refused at connect) | object bucket |

Writing a default (`compat=standard`, `tls_verify=true`, `bucket_type=object`), an unknown,
repeated or empty option, `tls_verify` on `s3://` or `bucket_type=nas` without `compat=ontap`
is a `UrlParseError`. Schemes other than `s3://` and `s3+https://`, including older
`s3+sg://`, `s3+dxn://` and `s3+hcp://` spellings, are unsupported.
Options are not part of the endpoint identity.

`s3+https://` verifies the server certificate against the system roots, which honour
`SSL_CERT_FILE` / `SSL_CERT_DIR` (trust a private CA there). For a self-signed endpoint add
`tls_verify=false`: the certificate is then not verified, and every connection logs a warning.

### S3 Timeout Environment Variables

S3 client timeouts can be configured in seconds. The values are read when an S3
client is created and apply to both bucket listing and normal data operations.
Unset, invalid, or zero values use the documented defaults.

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_CONNECT_TIMEOUT` | `10` | Connection establishment timeout in seconds |
| `S3_OPERATION_TIMEOUT` | `30` | SDK operation timeout in seconds. Cancellable multipart publication defaults to 300 s. An explicit positive value applies to both |
| `S3_READ_TIMEOUT` | `20` | Initial response timeout in seconds. Streaming single PUTs also use it for chunk handoff and the final reply |

Some gateways send HTTP 200 before merging the parts and remain silent until
the final XML. Among Complete requests, only Direct and staged publication
disable response stall detection.
The total deadline still applies. Upload protection, connection and initial
response timeouts remain in force. A cancelled or timed-out completion can
already have committed. Do not infer success from the status line or replay it
blindly. A parsed S3 error in HTTP 200 must fail the write, even when the
error omits its code and an old object matches the size and composite ETag.
After cancellation during multipart completion, Direct and staged writes allow
two seconds for cleanup. A cleanup timeout leaves the upload unconfirmed and
does not authorize deleting the final object. Same-bucket multipart rename
has no cancellation token. Its Complete request keeps the ordinary timeout
and response stall detection. Streaming single PUTs retain their own stall
checks in the transfer stage.

### Transfer concurrency

Read and write pipelines are configured independently. Every value must be an
integer in `1..=24`; an invalid value fails storage creation with a configuration
error instead of being silently ignored.

| Backend | Read default | Write default |
|---------|--------------|---------------|
| Local (example baseline; typed configuration is explicit) | `4` | `2` |
| NFS | `4` | `8` |
| SMB/CIFS | `8` | `8` |
| S3 | `2` | `4` |
| HDFS | `4` | `1` |

`DATA_MOVER_INFLIGHT=8`, `16`, or `24` sets both read and write depths.
`DATA_MOVER_READ_INFLIGHT` and `DATA_MOVER_WRITE_INFLIGHT` override each direction.
Use `DATA_MOVER_<BACKEND>_READ_INFLIGHT` or
`DATA_MOVER_<BACKEND>_WRITE_INFLIGHT` for a backend-specific override, where
`<BACKEND>` is `LOCAL`, `NFS`, `CIFS`, or `S3`. Each direction is resolved
independently: backend-specific direction, global direction, shared
`DATA_MOVER_INFLIGHT`, then protocol default. Use `TransferConcurrency::from_env`
to resolve the pair, then apply it to backend configuration. A transfer uses its source's
read window and its destination's write window independently; callers do not supply inflight limits.

The upper bound is intentional: lab measurements across the complete Local,
NFSv3, NFSv4.1, and S3 copy matrix showed that increasing inflight from 8 to 16
provided only a small aggregate throughput gain while CPU and peak memory grew
substantially. The configurable limit is now 24 for targeted single-stream measurements;
protocol defaults remain unchanged. Values above 24 are rejected rather than clamped so the effective
configuration never differs silently from what the operator requested.

Role-based callers can resolve the same environment rules with
`TransferConcurrency::from_env(BackendKind::Nfs, defaults)` and use that pair
for their backend configuration. Explicit backend concurrency overrides the environment.
The `nfs_mount_comparison` example does this for both transport paths.

These defaults are backend baselines, not universal optima. The decoupled pipeline's DXN and
StorageGRID 40/128 MiB sweeps support S3 2/4: lower CPU/RSS than 4/4, with higher throughput.
Local's example baseline is 4/2 after warm-XFS 128 MiB/1 GiB CPU/RSS measurements;
the factory still requires explicit windows. NFS 4/8 remains a compromise between FAS and
openfs; other baselines are retained pending broader workload coverage.
One-sample S3 1 GiB checks favor 4/4 slightly in throughput, so 2/4 is a resource/throughput
tradeoff, not a claim of higher throughput at every size. Historical symmetric-depth tests do not establish the
best independent read/write combination. The role-based CIFS backend defaults to 8/8 and reads
the same `DATA_MOVER_CIFS_*` variables through `TransferConcurrency::from_env`.

The source emits an ordered byte stream into a bounded four-chunk channel. A full destination
write window stops consuming input, so channel backpressure eventually stops source prefetch.
Each backend bounds its own buffers, including completed reads waiting for their predecessors
and payload retained for durability or retries. The channel bounds queued chunks, not total RSS.
Read and write chunk sizes need not match. S3 aggregates shared `Bytes` fragments into exact
multipart boundaries and replays those fragments for retries without merging payload buffers.
Native copies manage their own backend request window and do not use the payload channel.

`TransferRequest::new(source, path, destination, cancel)` and its observation constructor no
longer take `InflightLimits`; the expert source/destination constructors and `TarRequest` follow
the same rule. Local backend configuration accepts independent optional `read_chunk_bytes`
and `write_chunk_bytes`; NFS accepts an optional explicit `transfer_concurrency`. These are
backend settings shared by transfers, while each transfer retains its own bounded queues.
Default tuning and its workload limitations are documented in
[the backend defaults research](docs/research/backend-transfer-defaults.md).

### Captured metadata plans

Ordinary `TransferRequest::with_metadata_plan` accepts a compiled `MetadataPlan`
or its shared `Arc`. The transfer applies those captured values before publication
without observing source metadata again. A cloned request shares the plan's raw
values; the transfer releases its reference on success and failure. Checkpoint
recovery remains bound to the plan's values. Selecting `with_metadata_mode` later
clears the supplied plan and restores the selected mode's behavior.
New captured-plan files start with private permissions even when the plan carries
only xattrs or tags; an existing Direct file keeps its current permissions unless
the plan explicitly changes them. Backend-default automatic metadata selection is
unchanged.

This preserves the library's existing strict metadata-failure behavior: a failed
staged metadata operation does not publish that stage, while a Direct target may
already contain copied data. Supplying a plan alone does not authorize source
deletion. Real-file tests cover all three transfer policies, source-metadata refusal,
shared-plan release and a failed metadata persistence barrier.

An ordinary request can explicitly select
`with_metadata_failure_policy(MetadataFailurePolicy::PublishData)` to publish
staged data after a metadata failure classified as `Refused`, or to verify and
report data that Direct wrote at the final path before a non-cancellation metadata failure.
The result remains `Err`: `metadata_failure()` retains every failed family, and
`published_data()` exposes only the completed data publication and selected data
verification, with no successful metadata report. It cannot authorize source
deletion. Cancellation stops publication; data verification/publication/cleanup
failures remain primary and retain the metadata failure alongside them.

Data-only checkpoint publication clears the complete metadata-plan binding before
arming publication. A crash cannot make that final recover as a fully successful
copy: it is rejected until the owned incomplete recovery artifacts are released
and the caller retries. A surviving unpublished stage can still reapply the current
plan. Completed data-only publication releases its checkpoints normally. This
policy handles metadata application failures; a backend failure reported during
publication still has its own publication semantics and does not by itself prove
data completion. Expert sessions retain their strict behavior.

For an existing historical target, `MetadataPlan::apply(..., &SourceVersion::Id(...), ...)` applies captured
values to the **actual destination version ID** and `verify_published` with the same selector checks that historical version.
Its independent `expected_current_version` argument retains the current-publication
identity check; the current selector without a publication constraint uses namespace stat. `Metadata::apply_to_version` refuses unsupported adapters before any current
object mutation. S3 writes tags using `PutObjectTagging?versionId=...`; this creates no
data version and does not change another version's tags. The caller must retain the
source-to-target version mapping from transfer outcomes; source and target version
IDs are different. Missing mappings must not be repaired by silently publishing old
data over the current object. Metadata writes remain fallible and can have an unknown
result after timeout/cancellation; retry only the same explicit version and mutation.

For an already published directory, capture its stable target identity and use
`MetadataPlan::apply_bound_directory` to apply attributes to the same verified object.
The backend resolves the current name once for a successful batch and applies the
mutations through the checked object reference. Unix Local and NFS implement the
binding. Other implementations report `Unsupported` before making changes. A
definitive per-family refusal leaves later families eligible for application.
A conflict, cancellation, or uncertain write stops the batch and preserves confirmed
progress. Use `verify_published` with that identity key to verify the current directory
name and the resulting attributes. For the configured Local root, both operations
reopen its canonical path and check it against the original capability. A root
constructed from only a directory handle cannot perform this check, so it refuses
bound writes and fresh observations of the root. Local identity remains subject to inode reuse between
separately acquired references. For cancellation, signal the token and await
completion before starting a dependent operation. A syscall already submitted
can still finish.

### Bounded current-source observations

`storage::read_namespace_entry` accepts an optional `ObservationPlan`. With `None`,
it only performs stat and returns `NamespaceReadOutcome::Descriptor`, without metadata
or link calls. With `Some(plan)`, it captures the current descriptor and requested
attributes as `NamespaceReadOutcome::Observation` under one `NamespaceReadPolicy` and
cancellation token. Detection deadlines and the first-failure recovery window
cover stat, required attributes and link observation together; each retry observes
the current path again. Only the initial stat's typed NotFound returns `entry=None`.
An attribute/link NotFound stays an error, and unobserved Required attributes fail
with their family and typed reason. BestEffort still returns readable entry facts
with failed observations. Recovered failures are logged; no data read, write or
background task is added. This is a current-path observation, not an atomic
snapshot, historical inventory or authorization to remove a source.

NFS ordinary GETATTR/LOOKUP/READDIR requests exclude ACLs. The metadata role uses
the existing explicit ACL accessor only when the observation plan asks for ACLs;
an omitted ACL is not fetched implicitly and is not evidence of absent support.
This also prevents an unrelated ACL permission refusal from hiding basic file
attributes. Explicit ACL failures remain observable while payload delivery can
continue under the caller's existing metadata-failure policy.

NFS common observations retain the SDK's returned-attribute evidence. Omitted
mode, size or timestamps remain absent, while a present zero mode or epoch time
remains valid. Requested missing ownership/timestamps become failed metadata
families; omitted families remain unrequested. Missing optional metadata does not
prevent reading a file whose type, size and handle are available. Content-version
hints are absent when mtime/ctime evidence is incomplete. These facts do not
authorize source deletion; the caller still handles metadata errors and readiness.

### Publication durability

`TransferRequest` and `ExpertDestinationRequest` accept
`with_publication_durability(PublicationDurability::Required)`. This requires the
backend's final persistence barriers without enabling checkpoints or changing
Direct/Atomic visibility. `PolicyDefault` retains existing behavior; Checkpointed
still requires durable progress and publication. Ordinary Direct adds no sync calls.

Unix Local Required Direct keeps the opened inode, applies metadata through it and
coalesces data and metadata into one final `sync_all`. It then confirms the held
parent still matches the path and synchronizes the directory chain inside the
configured root, deepest first. A persistence failure returns a typed publication
failure with the specific I/O phase; it cannot return a successful outcome. Existing
staged and checkpoint behavior stays unchanged. This does not prove the durability
of endpoint-root preparation or metadata the caller writes after completion:
`CallerManaged` callers still own those steps before source cleanup. Source deletion
is an application decision, separate from this library's successful transfer result.

`Namespace::persist_observed` separately confirms an already verified destination
entry after its last mutation, including metadata-only changes and directories.
Unix Local synchronizes the entry and its directory chain, refuses stale identity
or change evidence, and never reads or republishes the file body. Every barrier
also checks and synchronizes the configured root and all its ancestors, covering a
new endpoint root or a root moved between observations. Callers must exclude
concurrent writers and root renames through source removal. Unanchored Local roles,
symlinks, Windows and other backends currently return typed Unsupported. Cancellation
is checked between blocking operations; an in-progress OS fsync cannot be preempted.
Six real-filesystem tests cover normal files/directories, later chmod, failed file
and directory sync, cancellation, inode/root replacement and symlink substitution.
No power-cut, network-mount or whole-job performance result is claimed.

Deterministic real-file tests check zero/default versus one/required final file
barrier, readonly metadata, nested parent barriers, failed file/directory barriers,
parent replacement, and explicit expert metadata durability without checkpoints.
These verify the executed barriers and failure propagation, not device power-cut
behavior or whole-job throughput/RSS. NFS/CIFS Direct and application integration
remain separate work.

### Protected NFS source removal

`Namespace::purge_observed` supports Linux-validated NFSv3/v4.1 files, symlinks
and empty directories. It extends the existing NFS deletion interface with the
original observation. The adapter freshly resolves the parent from the endpoint
prefix, looks up the leaf through that parent and checks handle, kind, file size,
mtime/ctime and captured permissions before one REMOVE/RMDIR. It never recursively
removes children, cleans hidden transfer artifacts or reissues an uncertain delete
under a new name/session identity. Directory timestamps may change through the
caller's own child cleanup; identity, permissions and emptiness still apply.

Missing original change evidence, failed metadata observations, foreign bindings,
history, markers and named-only permissions are refused. NFSv4.0 and other
unvalidated dialects remain Unsupported. In-flight cancellation and unconfirmed
mutations retain Unknown; only authoritative name absence is AlreadyAbsent.
The caller must confirm destination data, required metadata, verification and
durability first and exclude concurrent source/ancestor mutation. This is no
atomic compare-and-unlink, content checksum, ClickHouse acknowledgement or
application scheduling policy. Timestamp precision remains server-dependent.

### Failed Direct data cleanup

Ordinary `TransferRequest::with_failed_data_cleanup(FailedDataCleanup::RemoveOwned)`
opts in to retaining a dedicated cleanup handle for Direct Transfer/Verify failures.
The caller executes `failure.cleanup_for_policy(TransferPolicy::Direct)` after the
attempt has returned; writer tasks have settled before that return. This is separate
from unpublished staging/recovery. The default keeps existing Direct behavior.
Metadata failures, including explicitly published data with failed metadata, and
unknown publication/persistence failures retain the destination.

Unix Local records create-new versus existing, initial inode/change evidence and
an independent mutation intent. Cleanup checks the configured canonical root, held
parent and leaf inode without following symlinks. It removes only a newly created
or attributable changed output; unchanged/unattributed existing targets remain.
Missing output is idempotent, with parent synchronization still required. Replacement
or sync failures retain typed cleanup evidence alongside the original transfer error.
Callers must exclude concurrent writers from prepare through cleanup; this is not
an atomic compare-and-unlink primitive. Other adapters currently refuse the new role.
Eight real-file backend tests and five ordinary engine tests cover ownership, all
Local writers, replacement/root changes, source aliases, cancellation, metadata
retention and publication uncertainty. No network-mount or throughput/RSS acceptance
is claimed. Expert/generated streams do not yet expose this ordinary request option.

### Direct native S3 copy

Direct S3-to-S3 transfers use one server-side `CopyObject` when both endpoints have
matching native affinity and a regular source fits both the destination's single-PUT
threshold (8 MiB by default) and native single-copy limit. The copy completes during
data transfer, before metadata application; metadata failures can therefore report
completed data under `PublishData`. Quick verification avoids client payload GETs;
full verification still hashes the selected source and reads the published target.
This route creates no checkpoint, upload or temporary key. Larger and slash-ended
sources retain the streamed Direct route. Cancellation or an unresolved copy result
can leave the final key changed; neither proves successful publication or authorizes
source deletion. Exact final-data cleanup and task-level network recovery remain
separate caller/backend contracts. See the owned real-service runner in
[tests/lab/README.md](tests/lab/README.md).

### Archive transfer policy

`TarRequest.transfer_policy` explicitly selects `Direct` or `AtomicReplace`.
`Checkpointed` is rejected before destination preparation: generated tar streams
cannot resume within an archive. Direct archive output is supported by Unix Local
and S3; other destination adapters must implement `validate_direct_inputs` before
this generated stream can write. The destination checks every manifest input before
any data is written. Unix Local compares the opened target inode with input identities,
including hardlinks in other roots; S3 compares canonical full object locations,
including different prefixes that reach the same key. The manifest is borrowed through
an iterator, without another complete manifest buffer. Public expert sessions still
refuse Direct without this input-protection lifecycle.

Direct may expose partial final content on failure; artifact cleanup does not roll back
an already written final object. Applications own the decision to clean failed target
data through protected backend operations. Atomic archive behavior is unchanged.
The owned real-S3 publication and fault runner is documented in
[the integration lab](tests/lab/README.md).

### QoS semantics

`QosManager` limits source-side migration traffic. Payload bytes are charged
once when they are read from the source; destination writes do not charge the
same bytes again. Consequently, copying 1 GiB consumes 1 GiB of bandwidth
quota rather than 2 GiB.

```rust,ignore
// Soft average 100 MiB/s, hard peak 150 MiB/s. After 500 ms idle the
// derived credit capacity is (150 - 100) × 0.5 = 25 MiB.
let qos = QosManager::try_new_with_limits(
    "100MiB/s",
    "150MiB/s",
    std::time::Duration::from_millis(500),
    2 * 1024 * 1024,
    Some(500),
)?;

// Compatibility shorthand: soft and hard are both 8 MiB/s, with a 1 MiB
// source request cap. There is no soft burst credit in this strict form.
let strict = QosManager::try_new_with_burst("8MiB/s", 1024 * 1024, Some(500))?;
```

The soft limit is a Token Bucket refill rate. It controls long-term average
bandwidth and permits idle capacity to be used later. The hard limit is a Leaky
Bucket schedule with no accumulated hard credit and no catch-up after a missed
slot. Soft credit starts at zero and is capped at
`(hard - soft) × peak_duration`; every soft permit must still pass through the
hard schedule. `hard < soft` and a zero maximum IO size are invalid.

Hard traffic is shaped in 10 ms quanta. The actual non-streaming source request
is `min(remaining chunk, hard rate × 10 ms, max_io_bytes)`, rounded up to at
least one byte. A large storage chunk is therefore split before the real source
read. The packetized guarantee is that a measured interval cannot exceed
`hard_rate × interval` by more than one shaping quantum; application IO cannot
provide a meaningful zero-byte tolerance at an arbitrarily small time scale.

`try_new(bandwidth, peak_rate, iops)` remains as a compatibility shorthand. It
uses `bandwidth` as the soft rate, `bandwidth × peak_rate` as the hard rate and
a one-second peak duration. New callers should prefer
`try_new_with_limits` because its soft rate, hard rate and peak duration are
explicit.

Bandwidth permits and IOPS permits represent different resources. Bandwidth is
charged for payload slices; IOPS is charged once for each real source protocol
request. All clones of one `QosManager` share the same schedules and counters.
IOPS uses the same dual-rate model as bandwidth: soft IOPS accumulates bounded
idle credit, while every operation must pass through a governor GCRA hard
leaky bucket with a one-operation burst. `--qos-iops` alone remains a strict
single-rate shorthand. Add `--qos-hard-iops` and
`--qos-iops-peak-duration-ms` to configure the sustained and peak rates
explicitly; soft credit starts at zero and is capped at
`(hard_iops - soft_iops) × peak_duration`.

| Source backend | Bandwidth pacing | IOPS accounting |
|----------------|------------------|-----------------|
| Local | Split positional reads at the QoS grant | One per actual read syscall |
| NFS | Split reads below the negotiated `rsize` when required | One per NFS READ |
| SMB/CIFS | Split reads below the negotiated server maximum when required | One per SMB READ |
| HDFS | Pace reads from the open HDFS file stream | One per client read |
| S3 | Keep block-sized Range GETs and pace/slice each response `ByteStream` | One per GET/Range GET, not per in-memory slice |

For S3, a small burst therefore does not create thousands of small Range GETs.
The SDK response body is consumed incrementally; stopping body polling applies
backpressure while zero-copy `Bytes` slices are forwarded to the copy pipeline.
HTTP/TCP and SDK buffers may already contain a limited amount of in-flight data,
so the hard guarantee applies at the application stream/pipeline seam. It does
not claim that every microsecond observed at the network interface is below the
configured rate.

Very small non-zero bursts are honored, but Local/NFS/SMB/HDFS may perform many
small reads and therefore achieve less throughput when an IOPS limit is also
enabled. For S3, bandwidth slicing does not increase request IOPS.

### StorageGRID compatibility

Some StorageGRID versions reject the AWS SDK's informational `x-id` query
parameter. Select StorageGRID compatibility per endpoint with its storage URL:

```text
s3://access_key:secret_key@bucket.host:port/prefix?compat=sg
s3+https://access_key:secret_key@bucket.host/prefix?compat=sg
```

For clients created with `compat=sg`, data-mover removes the
exact `x-id` query parameter immediately before SigV4 signing. Other query
parameters and their encoded bytes are preserved. The option applies to both
bucket listing and normal S3 data operations and does not change credentials,
path-style addressing, or general checksum configuration.

Clients without `compat=sg` never remove `x-id`,
so standard S3 and StorageGRID endpoints can safely coexist in one process.
There is no environment-variable override.

Every profile, standard included, adds a body-matching, SigV4-signed
`Content-MD5` to multi-object delete requests. The AWS SDK's own checksum for
that request is `x-amz-checksum-crc32`, which older S3 implementations ignore
and then reject the request: older StorageGRID releases, MinIO
`RELEASE.2023-03-20` and Ceph RGW Octopus (DXN) all answer `MissingContentMD5`.
Every S3 implementation accepts `Content-MD5`.

### DXN compatibility

Select DXN compatibility per endpoint with `?compat=dxn` (on `s3://` or
`s3+https://`). Like every profile, DXN clients add the signed
`Content-MD5` to multi-object delete requests. Unlike StorageGRID compatibility,
DXN compatibility does not remove the AWS SDK's `x-id` query parameter.

DXN's HTTPS endpoint presents a self-signed certificate: trust its CA through
`SSL_CERT_FILE`, or add `tls_verify=false` on a trusted network.

#### Known DXN limitations

- The current DXN lab contract verifies multipart rename of a 20 MiB regular
  object with spaces, `%`, `?`, `#`, and Chinese text in both keys. It checks
  the destination data and confirms the source is gone. Earlier DXN runs
  returned `InvalidArgument` for special characters in the `UploadPartCopy`
  source key. On that error the source is retained and there is no streaming
  fallback. Verify the operation against your endpoint before relying on it.
  A directory-marker destination ending in `/` is rejected locally and leaves
  the source intact.
- DXN does not preserve the `x-amz-tagging` value supplied to
  `CreateMultipartUpload`. A multipart rename can therefore copy object data,
  content type, and user metadata while losing object tags. Callers that
  require tag preservation should not use multipart rename on DXN until a
  verified `PutObjectTagging` compatibility path is implemented.

The ArchitectureReady DXN adapter therefore reports tags as unsupported
without issuing an extra storage request. It still exposes conditional native
transfer for a connected DXN pair. Multipart recovery always re-observes the
service manifest after reconnect; callers resume from that latest durable
prefix because already-issued inflight requests may settle after an earlier
checkpoint observation.

These observations apply to DXN. Standard S3 and StorageGRID behavior is unchanged.

### Integrity-check inputs

`integrity::compare` accepts an `IntegrityRequest`. Its `source_path` and
`destination_path` can each be a `StoragePath`, `ObservedEntry`, or
`Box<ObservedEntry>`. A path compares the current entry. An observation is
revalidated against its connected storage before comparison; a stale or foreign
observation fails on that side. An observed versioned entry selects the version
that was current when it was observed.

`IntegrityRequest.plan` independently selects native ACL and xattr comparisons.
Its default omits both. Owner, group, and mode are selected automatically from
the facts each backend can supply: each comparable fact is checked, and each
unavailable or incompatible fact is reported as ignored. Permission observation is owned by
`Metadata::permissions` and remains bound to the selected version. Numeric and named
principals are never mapped implicitly. Kind, size, and modification time are
checked independently, while content depends on
`IntegrityOptions.mode`. Requesting ACLs or xattrs on a backend that cannot
report them adds an `IntegrityIgnored` fact. A DXN NFSv4 endpoint can use
`IntegrityPlan::default()` to avoid requesting its unsupported ACL and xattr
families.

Content comparison also checks each stream against its descriptor's known size.
Premature EOF or excess bytes fail with a side-attributed `Protocol` / `Read`
failure, even when both streams produce the same incomplete digest. A descriptor
without a size continues to compare the bytes through EOF. Metadata-only checks
do not read data or infer stream completeness.

### Integrity-check timestamp options

`IntegrityOptions` controls modification-time comparison.
The library defaults to `MtimePrecision::Coarsest`, which treats modification
times in the same tick of the coarser observed precision as equal. Set
`mtime_precision` to `MtimePrecision::Exact` to compare observed nanoseconds.
The default `mtime_tolerance` is `Duration::ZERO`; either precision mode also
accepts an absolute timestamp difference up to and including the configured
`Duration`.

`CopiedMetadataRequest::with_acl()` automatically carries a native ACL or maps the supported
POSIX/NFSv4 regular-file access subset. `TransferOutcome.metadata` exposes an ACL report with
omitted rights, their original locations and reasons, as well as any conservative data-denying
fallback. Source and destination numeric identities and group memberships are not verified;
cross-model results explicitly report this limitation. NFSv3 POSIX ACLs require NFSACL.
`IntegrityPlan::with_required_acl()` and `with_acl_equivalence()` independently control
strict integrity comparisons. See the [four-way validation report](docs/reports/2026-10-28-nfs-acl-four-way-validation.md).

During traversal, consume `TraversalItem::Failure` for a failed child or directory listing and
`TraversalItem::ObservationFailure` for a metadata family that could not be observed, including
failures on filtered entries and individual versions. The latter carries the path, version,
family, failure class and transience; the underlying backend diagnostic is not always retained.
After consuming the stream, call `finish()` to receive session-wide failures or cancellation.
A completed traversal can still have delivered individual failure events.

The `storage_integrity_check` example defaults to exact precision. Pass
`--mtime-auto-precision` to use the coarser observed precision, and
`--mtime-tolerance-ns` to set an inclusive tolerance in nanoseconds (default `0`).
The example checks owner/group/mode; pass `--acl` or `--xattrs` to
request those optional families. Content checks use each backend's own read
chunk and concurrency limits.

### SMB/CIFS connection

Parse an `smb://` URL before connecting. The share and root path are percent-decoded once;
the URL may include percent-encoded credentials. The default signing and guest policies can be
changed on the returned config:

```rust
use data_mover::storage::{
    BackendConfig, CifsBackendConfig, CifsGuestPolicy, CifsSigningPolicy, connect_backend,
};

let mut config = CifsBackendConfig::from_url("smb://admin:password@nas01/shared/data/2024")?;
config.signing_policy = CifsSigningPolicy::default(); // WhenRequired
config.guest_policy = CifsGuestPolicy::default();     // Deny; AllowUnsigned for guest shares
let storage = connect_backend(BackendConfig::Cifs(config)).await?;
// storage.identity().stable_id() == "smb://nas01/shared/data/2024"
```

Every connected storage's identity is its canonical endpoint, derived by data-mover — protocol,
address, share or bucket and prefix, never credentials (`nfs://…`, `smb://…`, `s3://…`, `hdfs://…`,
`file:///…`). `data_mover::storage::endpoint_identity(&config)` derives the same value without
connecting. See `docs/adr/0006-destination-resident-recovery.md`.

Credentials are NTLM only. Anonymous or guest shares need
`guest_policy: CifsGuestPolicy::AllowUnsigned`: servers map unknown or password-less users
to a guest session that cannot be signed, so `Deny` (the default) refuses it. With
`AllowUnsigned` an empty `username` sends a placeholder identity for the server's guest
mapping. `smb2_only` and the legacy `CifsStorage` path remain removed (#150).
`tests/lab/tools/cifs_mount_comparison.rs` and `tests/cifs_policy_contract.rs` read
`CIFS_REAL_SERVER`, `CIFS_REAL_SECOND_SERVER`, `CIFS_REAL_SHARE`, `CIFS_REAL_USER`,
and `CIFS_REAL_PASS`.

### Published-object persistence

`Namespace::persist_observed` supports already verified S3 data objects on object buckets.
It sends one fresh HEAD, selecting the exact version when the descriptor pins one, and checks
the endpoint binding, identity, size, ETag and any captured Last-Modified. Empty objects and
nonempty keys ending in `/` use the same contract. Publication durability comes from the
object store's completed-write contract, not from HEAD readability or an ETag being an MD5.
The call does no payload GET, PUT, COPY, tag read or mutation. It does not validate content or
metadata, and callers must exclude concurrent writers until source removal.

The existing `S3BucketCapabilities` distinguishes this contract with
`durable_object_publication`; object buckets enable it and uncertified NAS buckets refuse it.
Virtual prefixes, root descriptors, delete markers, incomplete/foreign evidence, an ignored
version selection, failed HEAD or cancellation cannot confirm persistence. Read retries and
the overall deadline belong to the caller; protocol errors keep their typed cause. This is
not a guarantee about a store's cross-region replicas, power-loss behavior or every S3 vendor.
See the [S3 consistency contract](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel)
and [HEAD semantics](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html).

### Scan network failures

Protocol clients report definite connection loss and typed deadlines. The CIFS
adapter preserves those categories as `Connectivity` and `Timeout`; uncertain
mutations retain their outcome semantics. NFS uses its short default disconnect
recovery budget without URL switches. All callers use `connect_backend` with the same
network policy. HDFS visits configured NameNodes once by default (explicit retry settings
win), then surfaces transport failures without adapter backoff. Safe non-network read,
lease and directory-handle recovery remain operation-specific. S3 returns network failures
promptly, retains service retries for safe reads/idempotent parts, and disables automatic
replay of uncertain writes. Service errors and throttling remain distinct from transport loss.

HDFS clients may set `HdfsConfig::expected_namenode_principals` to an administrator-verified
list of exact Kerberos `service/host@REALM` principals. This requires client-scoped Kerberos
credentials. The backend generates Hadoop's existing NameNode principal settings and disables
SIMPLE fallback. For HA, the generated pattern contains only the supplied exact alternatives.
The native client authenticates each newly connected NameNode against this constraint. Guarded
HA accepts the standard configured-failover and observer-read configuration; federation routers
and unknown providers are rejected. The caller must establish that the registered principals and credentials are exclusive to the intended
cluster, and must invalidate its registration when the cluster or credentials are replaced. The
constraint authenticates the NameNode service identity; it does not identify a Block Pool or
establish ownership of a path. Ordinary clients may leave this field unset.

For the selected HDFS NameService, data-mover normalizes `ObserverReadProxyProvider` to
`ConfiguredFailoverProxyProvider` in the effective client settings and emits a warning. The
upstream Observer client only synchronizes once, so later changes by another client may not
appear in observations used for source identity, publication or cleanup. Configured failover
retains HA membership, authentication and the configured retry budget. The original Hadoop
configuration and settings for other nameservices are preserved. Observer routing requires
an upstream mechanism for explicitly synchronized observations before it can be used safely
by these storage roles.

`traversal::recoverable_traversal` starts an explicitly selected wall-clock window at
first fault detection. Ordinary listing and traversal do not enable recovery implicitly;
applications choose budgets per use case (for example, three seconds for scans).
One reconnect/probe task verifies the original failed read, including its phase,
plan, identity/version and listing page, while the old
attempt drains. Consumer backpressure cannot pause this deadline. A successful
probe ends recovery before normal checkpoint rebuilding; a failed window reports
its first typed cause. Active directories can replay under the checkpoint/history
contract, and probe output is never delivered as scan output.

A listing probe may need to read its directory's earlier pages. If the original
page cannot be verified within the window, recovery fails conservatively and the
last safe checkpoint remains available. An earlier page or a different metadata
stage cannot stand in for the failed operation.

`ScanFailureSignal::source` provides the lower-level operation guard and raw first
fault signal. Native operation deadlines remain independent and exclude consumer
waits. Applications select scan deadlines and recovery windows, keep Local
traversal on its ordinary path, and persist or display the typed result.
