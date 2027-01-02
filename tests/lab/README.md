# Terrasync integration lab

The lab is shared by `nfs-rs`, `data-mover-rs`, and `terrasync-rs`.

| Role | Management | Data | Services |
|---|---|---|---|
| Controller | 10.131.9.11 | 10.10.1.11 | GitHub Actions Runner |
| Source | 10.131.9.12 | 10.10.1.12 | NFSv3, NFSv4.1, RustFS |
| Destination | 10.131.9.13 | 10.10.1.13 | NFSv3, NFSv4.1, RustFS |
| Worker | 10.131.9.14 | 10.10.1.14 | RustFS, fault injection |

Every run must call `prepare-run.sh` with a unique `nightly-*` or `release-*`
identifier and call `cleanup-run.sh` from an `always()` step. Preparation attempts
NFSv3, NFSv4.1 and the two standard S3 buckets independently. Any failure fails
the step and blocks the full matrix. Each standalone NFSv3 or NFSv4.1 contract
uses its own export result, and the standard S3 contract needs only the source
bucket. NFSv4.0 and DXN use their own fixtures and run even after preparation
fails. Cleanup still covers partial runs.

After a 60-second lock wait, final HDFS cleanup and maintenance reconciliation
have a 300-second execution limit. A further 240 seconds before forced termination
allows the shared tunnel to finish its 230-second child watchdog and teardown.
The Linux runner uses `cleanup-timeout.py` to hold the lock while the cleanup
command runs in its own process group. On timeout or cancellation the supervisor
sends TERM to the group. When the leader exits or the grace period expires,
it kills remaining group members before reaping the leader. The shared tunnel
owns teardown of its separate child group. The shared HA controller authorizes
cleanup only after the child confirms it can handle cancellation. They exchange
readiness and permission through private FIFOs with five-second read limits.
The child records its acceptance before executing cleanup. A cancellation before
acceptance means cleanup was skipped. Once accepted, the controller preserves
the completed observation and reports the cleanup result separately.
In both cases the maintenance workflow retries cleanup under
a fresh tunnel. A successful retry preserves the original failure.

The same supervisor bounds the HA controller's own cleanup
and the NFSv4.0 receipt retry with a five-second grace period. Nightly and
Release acquire the lock separately for non-HDFS cleanup even if HDFS timed out.
A successful second phase cannot clear the earlier failure.

Release validation can select a candidate different from the workflow revision.
The selected revision must provide both the HDFS launcher and the cleanup
supervisor before HDFS checks and fixture preparation can run.
Before the DXN contract, Release checks that the candidate explicitly handles
`--cleanup-only` without invoking the runner. In dedicated mode, a separate
check verifies the controller's recovery option and report fields, then calls
the candidate's report builder in memory with successful, failed and cancelled
steps, failed restoration and a mismatched workflow attempt. The report must preserve the original
step outcome. An incompatible candidate fails the affected check before the
contract or switch starts. Independent tests and cleanup retain their own
prerequisites.

Management traffic uses `10.131.9.0/20`. Test data uses `10.10.1.0/24`.
Credentials are provisioned on the self-hosted runner and must not be committed.

`python3 tests/lab/run-archive-policy-local.py` checks Direct tar output in an owned
RustFS network namespace. It uses cached Docker/Rust dependencies, `nsenter` and
`boto3`; `ARCHIVE_S3_IMAGE` can override the cached image. It independently opens
single-PUT and multipart archives, checks all payload bytes and exactly four final
versions, no staging keys/delete markers/uploads, and rejects a cross-prefix source
alias before writing. A local proxy injects write permission refusal, disconnect and
silent timeout without modifying firewall rules. The source remains intact and
subsequent normal writes succeed. The functional timeout profile is 1-second read /
2-second operation, not a production network recovery budget. Local tests additionally
check actual inode behavior, cross-root hardlink protection, and Checkpointed refusal
before target access. This does not certify NFS/CIFS generated Direct, cancellation,
unknown-write reconciliation, final-data cleanup or whole-job performance. The owned
container and volumes are removed on exit.

`python3 tests/lab/run-direct-native-local.py` checks small Direct S3-to-S3 native
copies against an owned versioned RustFS service. It verifies quick/full data paths,
failed target tags retaining data, permission refusal, persistent disconnect, silent
timeout, in-flight cancellation, recovered disconnect, and lost successful-copy
response. The proxy records CopyObject versus payload PUT/GET; independent boto3
reads require one target version per completed attempt, the complete source and no
uploads, staging keys or delete markers. Functional request timeouts are 1/2 seconds;
this does not establish a product-wide fault budget or whole-job performance.
Large-object native Direct and slash-ended source native copies are not enabled.
The container/network namespace is isolated and removed on exit; no firewall edits.

`python3 tests/lab/run-version-metadata-local.py` checks exact historical metadata
updates against an owned versioned RustFS service: two different data versions per
case, only the old version's tags updated/cleared, the current body/tags unchanged, and zero
payload GET/PUT, new versions, markers or uploads. Controlled permission refusal,
disconnect, timeout, cancellation, flash recovery and lost-response retry preserve
the same version selection. The runner independently reads both versions and tags.
It verifies the metadata API; task-level catalogue mapping and aggregate callback
semantics require separate terrasync tests. The owned container is removed on exit.

The same runner also stalls read-only verification at historical HEAD, current-version
HEAD, tags GET and the stat used by an empty metadata plan. Cancellation after 250 ms
returned typed `MetadataVerificationError::Cancelled` in 252–254 ms in the 2026-11-08
run. Independent inspection found both original bodies/tags and their two versions
unchanged; proxy records contained no payload GET or mutation. Deterministic tests
also cover an independent permission read and confirm the pending futures are dropped.
These checks establish cancellation of verification, not network detection/recovery
budgets, other protocols' handle cleanup, or whole-migration throughput/RSS targets.

`python3 tests/lab/run-source-purge-local.py` runs the exact-version source-purge contract in
an isolated local RustFS container, using a cached image (override `SOURCE_PURGE_S3_IMAGE`),
`docker`, `nsenter`, `boto3`, and cached Rust dependencies. It creates only its own bucket and
container, injects failures through a process-local proxy without changing firewall rules,
independently inspects remaining versions, and removes its container and volumes on exit.
Cases cover normal permanent deletion, read-only refusal, disconnect, silent timeout, in-flight
cancellation, a recovered disconnect and a lost deletion response followed by an exact-ID retry.
This is a storage-role contract; task-level ClickHouse/callback and other backends use their
separate integration gates.

The versioned purge route now also rejects contradictory `IsLatest` evidence: the same
version ID cannot occur as both current and historical. Both encounter orders are checked,
for data versions and delete markers; deterministic checks also cover the mutable null ID.
The private batch accumulator rejects the listing before returning any deletion candidates.
It adds no public interface, SDK change, storage request, or collection tied to total history.

The two new deterministic tests first failed because the contradictory flags were accepted.
After the fix, the S3 backend suite passed 416 tests (two ignored). The isolated versioned
runner adds four real response-rewrite cases: data/marker, current-first/history-first.
The original seven fault cases and all four new cases passed; the proxy observed zero DELETE
requests in the contradictory cases, and independent reads retained all three data versions
or all four records including the current marker, plus the unrelated sentinel. The response
rewrite preserves the real version ID and fields, changing only a duplicate record's
`IsLatest`; it is a controlled malformed-response test, not evidence of a real server defect.

The complete CI scope was run in parts: architecture/harness/minimal-feature gates passed;
strict all-target Clippy passed after extracting the new fixture assertion from a function
that exceeded its line limit. All workspace library, integration, example-test and doc-test
steps passed. Building all example binaries initially exhausted the shared task cache disk;
only completed Main-project cache libraries/tests were released, then the full example
build passed. This cache cleanup kept source, SDK libraries, fixed benchmark binaries and
unrelated work. Local E2E and the seven current-only fault cases passed, completing the same validation
scope. No application-level callback, source-key fencing, other vendor, or full-migration
performance certification is implied by these malformed-listing checks.

`python3 tests/lab/run-source-purge-local.py --version-batch` exercises the SDK implementation
of the existing S3Protocol::delete_objects after extending its input with SourceVersion.
This does not add a public entrypoint or type. Current namespace/artifact callers explicitly
select Current. At this primitive-only step source-history purge still used its serial,
current-last route; the later dedicated PurgeFailure integration is documented below. No nfs-rs change is required.

Each isolated case seeds an old null slot, an immutable data version, a delete marker and a
current data version. Only the three older IDs are submitted; independent reads require the
current payload and sentinel unchanged, no new markers or uploads. Twelve exact-version cases cover normal
success, partial denial, absent/wrong/duplicated version receipts, whole-request refusal,
disconnect, silent timeout, cancellation by dropping the caller's wait, flash recovery and lost
response recovery. The partial case performs a real upstream DeleteObjects for two siblings
and synthesizes AccessDenied for the retained third; malformed receipt cases rewrite a real
successful response. These are controlled proxy faults, not server defects. Flash/lost-response
recovery is an explicit exact-ID test retry; it does not certify application automatic retry
or a unified fault budget. Caller-wait cancellation is not a new typed protocol cancellation API.

Seven more Current cases exercise the existing quiet SDK path: normal, refusal, disconnect,
timeout, dropped caller wait, flash retry and lost response. Successful Current deletion adds
one current delete marker while preserving all four original records and the independent
sentinel. Lost Current responses are not blindly retried; the fixture confirms exactly one
marker. A transient transport classification says nothing about mutation replay safety.

The deterministic contract keeps all individual PermissionDenied results, matches shuffled
same-key versions including null, refuses ambiguous selectors and NAS version requests before
mutation, verifies 100+1 request boundaries and stops the second batch on partial failure.
A malformed batch cannot replace an already recognized denial's typed class or original code;
missing receipts remain Protocol/Unknown. Unsubmitted results identify that no later request
was sent. The old current-only 101-key regression remains covered. Oversized receipt lists cannot
amplify the additional classification state or diagnostics beyond the request batch; the SDK
response parsing allocation itself is outside this check. Remote codes use existing bounded
sanitization and never append unsafe raw code text back to diagnostics.

The final S3 backend suite passed 429 tests (three ignored); the new ignored SDK contract
was then run explicitly for all 19 cases. The original 11 exact-version source-purge cases
also passed. Under explicit 1-second read / 2-second operation settings, silent loss returned
in about 1.003 seconds; the dropped caller wait returned in about 301–302 ms including its
50 ms observation delay. A lost exact-ID response was retried against the same IDs, while
lost Current responses were not replayed. Independent checks confirmed the expected actual
remaining versions in each case, not just the Rust result. These are functional profiles,
not production-wide recovery budgets, typed cancellation or power-cut guarantees.

The full CI scope passed in 53 sequential steps covering fmt, architecture/harness gates,
minimal features, strict Clippy, workspace library/integration/example/doc tests, all example
binaries and Local E2E (Rust 1.98.1, existing binrw future-compatibility note retained).
The first pass stopped at the new real fixture's 107-line Clippy limit; extracting its result
assertion fixed that. After final receipt-bound/sanitization and mixed-selector refinements,
workspace library tests, the final 429-test backend suite and all-target strict Clippy passed.
The final 19-case run used one fixed test binary; no runtime changes followed those checks.

`--version-batch-perf` requires the same existing LAB_S3_PURGE_TEST_BINARY override pointing
to an already built private backend test binary. It times serial delete_version versus the
extended delete_objects in the same binary, with serial/bulk/bulk/serial/serial/bulk ordering.
Each case seeds a new 128-record key including a null slot and marker, submits exactly 127
older IDs, and retains the latest version and sentinel. The proxy confirms 127 serial requests
versus two bulk requests of 100 and 27 selectors, with no current-version deletion or upload.
The owned RustFS container uses one CPU / 768 MiB; both branches use Rust 1.98.1 dev debug=0,
incremental=0. Seeding and initial connection/listing are outside phase timing; whole-process
wall/RSS additionally include test/runtime/connection setup. Own builds and functional fixtures
were finished before timing.

| Pair | Serial delete phase / ms | Bulk delete phase / ms | Serial process peak / KiB | Bulk process peak / KiB |
| --- | --- | --- | --- | --- |
| 1 | 10538.232 | 250.980 | 29184 | 30912 |
| 2 | 10617.775 | 224.598 | 29376 | 30336 |
| 3 | 10682.400 | 230.613 | 29568 | 30720 |

Median phase time was 10617.775→230.613 ms; whole-process time 10.68→0.30 s, peak RSS
28.6875→30.00 MiB. This is a small same-key SDK experiment, not the guarded purge lifecycle,
ClickHouse/callback, whole-migration throughput/RSS, release, other vendors or 1000+ pagination
certification. At that measurement step the application was pinned to its prior Native revision and source
purge was still serial; this SDK measurement does not imply product-level adoption.
Raw logs/results and the fixed binary are in `/tmp/native-exact-bulk-perf/` and
`/tmp/native-exact-bulk-perf6.log`; SHA-256 is
`6e5897f390101828714e7cdf802674481b85593d735c9b04a1b47e1d53a6b4ed`.
All owned containers/volumes were removed. No SDK or new public function/type was needed;
protocol selection/receipt handling stays in the S3 adapter, source readiness/order in purge,
and job/error-count/callback policy in the application.

### Dedicated permanent-cleanup failures and protected version batches

The existing Namespace::purge_observed now returns the user-authorized PurgeFailure type.
It retains an optional exact first selector, a boxed original StorageRoleFailure as the
standard error source, and each additional (SourceVersion, StorageRoleFailure) in the bounded
batch. Listing/anchor failures do not invent a version. General entry/session role errors,
scanning, directory creation and recursive target deletion keep their existing contracts;
Local/NFS and the default filesystem route only wrap the same original error. No SDK or new
operation entrypoint is added. The explicit error-source implementation is checked by a
downcast test, not inferred from the displayed message.

S3 purge keeps at most 100 old records per batch, submits old data versions through the
existing delete_objects and deletes historical markers separately by exact version ID.
It re-lists/rechecks the current anchor between batches, never reuses a deletion-shifted page
cursor, stops after any failed batch and separately deletes the current ID last. All returned
version failures survive; a malformed result count refuses success and identifies unconfirmed
requested versions. Cancellation before submission sends no request; in-flight cancellation
returns the requested version causes with unknown outcomes. Successful sibling deletions are
not rolled back. Existing exclusivity requirements remain; this is not atomic source fencing
or an authorization to purge before the caller confirms all required target results.

The normal real fixture contains two historical markers of the same key. Before this marker
separation, the five-record fixture returned Deleted { records: 6 }: RustFS acknowledged
both marker IDs in one bulk request but retained one. An independent boto3 probe reproduced
the same result without data-mover or the fault proxy; the marker remained after two seconds
and an exact single-version delete removed it. The protected purge now sends same-key marker
mutations sequentially and rejects any reappearance of the preceding batch's confirmed IDs,
retaining the current anchor instead of inflating the deletion count. This is a backend
mechanism change, with no additional public entrypoint. The older SDK timing fixture below
contains only one marker and cannot certify this multiple-marker path.

The S3 suite passed 433 tests (three ignored); core passed 224 tests and its two adapter
contracts. Four new S3 checks cover 100 mixed typed causes, partial success, missing batch
results and cancellation timing; core checks the original error source and absence of an
invented version. Existing Local/NFS/S3 call sites and tests were migrated to the dedicated
error contract. The complete CI scope passed in 53 sequential steps on Rust 1.98.1, including
strict Clippy, features, workspace tests, all examples and Local E2E. The first front gate
stopped on two new doc-markdown backticks; they were corrected and the full scope rerun.
Existing ignored tests/future-compatibility notes are not counted as runtime passes.

The versioned owned runner now has 13 real cases: the original 11 plus a real bulk response
with two refused versions/two actually deleted siblings, and a rewritten successful response
missing one version ID. Independent reads confirm respectively three/final-current-only
records left, all failed version causes preserved, and the current record/sentinel intact.
Permission, disconnect, silent timeout, token cancellation, flash/lost-response retry and
contradictory lists also passed. The seven current-only source cases passed unchanged,
including exactly one normal HEAD and zero data GETs. Recovery in these fixtures is an
explicit test retry, not an application retry or unified-budget claim. Application adoption,
callback pagination, history-target readiness and whole-migration performance require their
separate product evidence; source/target concurrent-write exclusion still applies.

`--current-source` uses the same contract against a bucket that was never versioned.
Its observation comes from LIST (milliseconds), whereas the purge guard reads HEAD
(whole HTTP seconds). The guard compares at the coarser observed precision while
retaining identity, ETag, size and missing-time checks. Six deterministic combinations
cover matching precisions, changed seconds/milliseconds, missing time and changed
equal-size content. The original implementation fails the matching LIST/HEAD case.
All seven real fault cases passed for both current-only and versioned fixtures;
the current-only normal path issues exactly one payload HEAD and no data GET.
Recovery in this fixture is an explicit test retry, not an application retry claim.
Concurrency exclusion is still required; same-ETag changes inside a HEAD time tick
cannot be detected from that header. No new public functions or SDK changes are needed.
The final full `make ci` passed on Rust 1.98.1, including strict Clippy, architecture
and minimal-feature checks, workspace tests, examples and Local E2E. These results
are limited to the tested RustFS protocol path; they do not certify NAS buckets,
other vendors, application-level retry budgets or whole-migration throughput/RSS.

`python3 tests/lab/run-source-purge-local.py --namespace-read` reuses the isolated fixture for
`read_namespace_entry`, a bounded read-only stat with caller-selected detection/recovery
deadlines and cancellation. It covers a present path, typed absence, permission refusal,
disconnect, silent timeout, cancellation, recovered disconnect and recovered timeout.
Independent S3 inspection requires all three versions and the sentinel to remain in every
case. It proves current-path stat semantics only, not absence of historical versions or an
atomic absence-and-delete transaction. Local/NFS/CIFS/HDFS and task-level target mutation
protection require their own evidence.

`python3 tests/lab/run-source-purge-local.py --namespace-persistence` reuses that fixture for
the S3 target's existing `Namespace::persist_observed`. It captures a current descriptor and
an exact-version descriptor, then exercises normal HEAD, permission refusal, persistent loss,
silent timeout, cancellation, recovered disconnect and recovered timeout. Independent reads
require all three original versions and the sentinel in every case; proxy counters require
zero payload GETs and mutations. This is a read-only storage-role contract. It does not prove
whole-job source-removal sequencing, ClickHouse/callback behavior, other S3 vendors, NAS bucket
durability, power-cut recovery or migration throughput/RSS targets.
The fixture can run an already built external integration test with
`LAB_S3_PURGE_TEST_BINARY` and its exact `LAB_S3_PURGE_TEST_NAME`, without changing the fixture's
independent version/mutation checks. The test binary uses the existing `LAB_S3_PURGE_*`
environment to address the owned prefix and arm faults.
`python3 tests/lab/run-source-purge-local.py --marker-persistence` covers selected deletion
markers through the same public `describe_version` and `persist_observed` operations. The owned
fixture has four data versions, two markers and an unrelated sentinel per case. The original fifteen modes
cover normal exact-marker HEAD and current-binding LIST, denied reads, disconnect/stall/cancel
at both HEAD and LIST, explicit recovery after flash/stall, missing/wrong version headers,
invalid marker type, actual current replacement and actual permanent marker removal. The
2026-11-09 run passed all fifteen; observed disconnects returned in 2–5 ms, stalls in 1003–1006 ms
and cancellation in 253 ms under the 1-second read / 2-second operation test profile. Independent
version inspection and proxy counters confirmed no payload GET or mutation by the Rust
operations; only the named replacement/removal was performed by fixture control. The plain
marker descriptor cannot be read as empty data. This verifies the storage contract on RustFS,
not task source purge, other vendors or a unified network-jitter recovery budget.

The marker fixture now includes seventeen modes: `paged_normal` and `paged_disconnect`
exercise one-record real RustFS pages through the SDK, with an explicit `zz-` storage
prefix and a MinIO-shaped opaque continuation decoration. The read-only proxy obtains
actual `MaxKeys=1` pages with boto3 and round-trips decorated tokens; no new data or
version facts are invented. A later-page fault first reproduced the old wrong `Ok(())`
result in both the deterministic MemoryS3 seam and the real SDK. Confirmation now
consumes continuations unchanged until actual EOF, never comparing a token to a
relative key. The normal case confirmed six pages/five returned opaque tokens; the
faulted case surfaced typed Connectivity on page two, retained all six records and
sent no mutation. Full seventeen-mode evidence is
`/tmp/native-marker-pagination-{red,green}-real.log`; unit red/green logs have the
same prefix. This confirms marker persistence pagination, not more-than-1000-version
source enumeration or every vendor's actual pagination behavior.

`python3 tests/lab/run-source-purge-local.py --null-source` and `--null-marker`
check the mutable null slot on a real suspended RustFS bucket. Each runs an unchanged
record and a replacement after its original observation. The data replacement keeps
its bytes/ETag; the marker replacement writes data and recreates the null marker
(repeated Delete alone may be idempotently merged). The 2026-11-09 run deleted the
unchanged slots and refused both replacements before any source DELETE, with one
record and the sentinel retained and no payload GET. Comparison uses the model's
normalized absent version ID, not the literal string `"null"`. A deterministic
regression first failed with the old condition and passes for data and markers,
while immutable IDs retain their prior behavior. The fixture waits for modification
time to advance before issuing the tested request; this is no product retry/delay.
The marker-persistence suite also verifies actual ordinary transfer refusal at
Describe before destination mutation in all fifteen modes.

`python3 tests/lab/run-source-purge-local.py --source-observation` tests the composed
current-source observation against real S3. Nine modes cover success, denied tag
reads, metadata NotFound while HEAD still succeeds, disconnect, silent timeout,
cancellation, recovered disconnect/timeout, and failures alternating between stat
and observation. One-second detection and a three-second recovery window return
continuous loss in about three seconds, silent loss in about four seconds, and
cancellation in about 254 ms. Proxy counters require zero data GETs/writes and
independent inspection retains three source versions plus the sentinel per case.
This does not establish NFS/CIFS/HDFS fault behavior, atomic source metadata
snapshots or task-level source purge readiness.

For direct HDFS runs, `health-check.sh` verifies the canonical Kerberos names
before long-running tests start. On the shared cluster the TerraSync tunnel
checks NameNode, DataNode and KDC reachability before running the health check.
Both workflows record HDFS readiness before checking management hosts, NFS and
RustFS. A later failure still blocks the full matrix and fails the job. HDFS
smoke and its dependent gates can run with only HDFS ready.

`run-hdfs-smoke.sh <run-id>` exercises the HDFS dependency and backend contract.
For a Kerberized cluster, `LAB_HDFS_LOCATION` contains the percent-encoded
principal in its username, while `LAB_HDFS_CONFIG_DIR` and `LAB_HDFS_KEYTAB`
provide client-scoped configuration for that backend. The keytab must be mounted
into the process running the test and is never embedded in the URL. Stateful HDFS
cases run with one test thread to limit contention for the shared DataNodes
while creating, appending, deleting blocks and recovering leases.
When running smoke or S3 metadata tests directly in dedicated mode, use the
pinned RPC endpoint (`10.131.9.30:9000`) or the validated `hdfs-ha` configuration.
Both entry and cleanup check the storage target without requiring VM credentials
or permission to stop services. The dedicated workflow launcher still requires
the full lab configuration and explicit failover approval.
Root lifecycle cases use the selected lab's `LAB_HDFS_ADMIN_USER` within the
isolated run root. Read-only smoke coverage uses the user in `LAB_HDFS_LOCATION`.

By default, Nightly and Release check out the same pinned JayTsu-sh/deepsync-rs lab tunnel for the
functional HDFS checks against `hdfscluster`. The tunnel supplies the logical
HA address, client keytab and `LAB_HDFS_BASE_PATH=/tmp/terrasync-nightly/terrasync-lab-ci`.
Each `data-mover` run writes under `data-mover-nightly/<run-id>/hdfs` or
`data-mover-release/<run-id>/hdfs` beneath that base. The cleanup check binds
the shared base to the `hdfscluster` nameservice and validates the run ID and
directory shape before deleting the run root. When `RUN_ID` is set, lab scripts
require the same positional run ID for setup, execution, recovery and cleanup.
For a standalone retry, use the original run ID in both places or unset `RUN_ID`.
NFSv4.0 contract setup records its export and AUTH_SYS identity under the local run
directory. A retry with a different mount cannot overwrite that record. Non-HDFS cleanup checks that record, removes only `data-mover-ci/<run-id>`
through NFSv4.0 and checks that the directory is absent. A mismatch or failed
verification fails cleanup and retains the local receipt for retry.

The client connection fault gate uses the same cluster with isolated forwarding.
The manual HA maintenance workflow always observes shared NameNode switches.

For the isolated lab only, set both Actions variables `LAB_HDFS_MODE=dedicated`
and `LAB_HDFS_ALLOW_FAILOVER=true`. Defaults are `shared` and `false`.
The dedicated launcher skips the tunnel and uses the runner settings shown in
`lab.example.env`. It derives `LAB_HDFS_MEMORY_LOCATION` and `LAB_HDFS_HA_LOCATION`
from the run ID and the admin principal, and points the memory run at
`LAB_HDFS_HA_CONFIG_DIR` — the same configuration the dedicated gate validates — so a copy or
cleanup of an HA address loads the configuration that declares that nameservice.
A logical `hdfs-ha` endpoint requires both configuration directories to refer to the same
directory. Only a direct RPC endpoint may use a separate ordinary client configuration.
The preflight reads `core-site.xml` followed by `hdfs-site.xml`. Like the client,
it matches XML elements by local name regardless of namespace and trims property
names and values. Use `nn1,nn2` without spaces between IDs.
Repeated IDs and conflicting definitions of the same lab setting within one file
stop the run before any fixture or service changes.
The runner requires port 9000 for both dedicated NameNode RPC endpoints and
checks each short name or FQDN against the corresponding VM address. Fixed-IP
service restoration still checks both configured host identities if an RPC port
is missing or invalid. The switch and storage cleanup remain blocked until
both RPC ports are valid.
The storage and HTTPS capacity checks reject HA settings that replace these
addresses with reverse DNS names (`dfs.client.failover.resolve-needed.hdfs-ha=true`
and `dfs.client.failover.resolver.useFQDN.hdfs-ha` true or absent). Explicit
core/hdfs settings override YARN and MapReduce defaults per key. IP-only
resolution remains supported. Fixed-IP VM recovery does not open an HDFS client.
A name resolving to any other address blocks the run, even when the other member
is correct. Health checks, storage entry and cleanup each require at least
one member to pass both RPC and canonical Kerberos name checks. With lazy
resolution the other RPC host may be unresolved. With IP-only pre-resolution
(`resolve-needed=true`, `useFQDN=false`), every configured RPC host must
resolve before the client can try any peer. The HTTPS capacity check applies
the same requirement even after matching the active node. A direct RPC
connection requires the first NameNode. Both DataNode names remain mandatory.
Before a controlled switch the controller requires both NameNodes to pass.
The controller can still restart and restore the verified VMs by fixed IP if DNS
changes after a stop. Cleanup rechecks RPC resolution before deleting the run root.
The memory gate derives its root from its positional run ID and rejects a mismatched
launcher root before checking capacity, writing fixtures or installing cleanup. Preconfigure
trusted SSH host keys for
the hypervisor and both VMs. The controller checks VM 301 and 304, hostnames,
Hadoop configuration and active/standby roles before stopping the active
NameNode. After the last VM and RPC checks, it confirms the original roles
and live observer, then writes the recovery receipt immediately before sending
the stop command. A failed preflight cannot trigger service restoration.
The dedicated observer has a 14-minute budget including the role
checks and stop. The six-minute switch window begins after the stop completes.
The controller checks the peer and payload, starts the former active and ZKFC,
then restores and verifies the initial roles. A failed restoration blocks
subsequent switches and leaves the run's HDFS fixtures intact until recovery succeeds. After a runner interruption, use the original runner,
dedicated settings, lab lock and run ID to retry recovery.

```bash
export RUN_ID=nightly-123-1  # Replace with the interrupted run ID.
flock /tmp/terrasync-lab-tests.lock tests/lab/with-hdfs-lab.sh \
  tests/lab/run-hdfs-ha-e2e.sh "$RUN_ID" --restore-only
```

Keep the receipt in `~/.local/state/data-mover-hdfs-ha/` until recovery succeeds.
Only dedicated mode accepts `--restore-only`. This command uses the VM service
keytab and can recover without the runner's client keytab. It still validates
the run ID, HA configuration and explicit failover permission. Both recovery
paths verify the original VM before restarting it, then recheck the peer's
identity before querying roles or issuing failover. A failed check keeps the receipt.
Ordinary storage access and fixture cleanup still need the client keytab.
Unknown or extra arguments stop
the controller before it creates fixtures or changes services.

For each dedicated HA attempt, Nightly and Release upload `hdfs-ha-<run-id>`.
The `DM-HDFS-HA` report binds the candidate and locked HDFS dependency to the
two validated hosts, the observed roles and the workflow attempt. It records
the original step outcome (`step_outcome`), observation, restoration of the
original roles, fixture cleanup and the recovery retry separately. Both the
reporter and ledger validator require one Actions attempt link matching the repository and the numeric run and attempt in
`nightly-<run>-<attempt>` or `release-<run>-<attempt>`. Shared maintenance uses
`release-ha-<run>-<attempt>`. Failed restoration leaves cleanup marked as skipped. A later
successful retry cannot change the failed gate result.

For both modes the ledger rechecks each claimed pass from the recorded fields.
It requires a successful step, observation and cleanup, a switch between distinct
NameNodes, a gateway or cluster fingerprint, the HA fixture and locked HDFS revision,
and no reconciliation. Dedicated runs require successful restoration. Shared runs
require operator-managed restoration and the tunnel revision. The fingerprint
must identify the dedicated VM pair or, for shared maintenance, the pinned
hdfscluster NameNodes and one of the tunnel's two gateways. A record missing
the original step outcome cannot establish a pass.

The position-read contract `nightly_lab_reads_positional_ranges_and_common_stream` checks
external writes and deletes through a second client, including rejection of an outdated source
identity. Run it using a Hadoop configuration selecting `ObserverReadProxyProvider` to exercise
normalization to the consistent ConfiguredFailover path. The existing read and cleanup
preconditions remain in force.

For the opt-in Kerberos service identity constraint, provision an independent administrator-verified
list of exact NameNode service principals for the isolated test namespace and set
`LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS` to the comma-separated list. Run the explicitly selected
`cargo test --locked --test hdfs_native_contract guarded_lab_namenode_principal_binding -- --ignored --exact`
with the normal isolated Kerberos test run root and credentials. The case checks correct
binding, typed authentication failure for different exact principals or lists, and the test-owned sentinel.
For an isolated MiniDFS HA fixture, `MINIDFS_TEST_FAILOVER_DIR` can point to a private control
folder. The test writes `request` after the initial authenticated operations. The fixture switches
the active NameNode, stops the former active node and writes `complete`; the test then checks and
cleans the sentinel using the same storage instance. The wait is bounded at 60 seconds.
This case is excluded from ordinary nightly tests until the registered identities are available.

The `Windows native runtime` workflow runs filesystem tests on GitHub-hosted Windows,
using the native Rust MSVC target. Its `local_transfer_runtime` target covers Local
AtomicReplace/Checkpointed copy and overwrite, read-back enabled/disabled, cancellation,
and handle cleanup, alongside the existing positional-I/O and cluster-free contracts.
It runs for pull requests, manual dispatch, and `test/windows-native-*` branch pushes.
A successful cross-compile alone is not a native runtime result. This workflow does not
exercise real NFS/CIFS/HDFS servers or assert POSIX metadata support on Windows.

Regular CI also runs a native `windows-latest` compile gate for the library,
the cluster-free HDFS contract target, and all examples. This establishes
Windows build support for explicit Simple mode without silently skipping a
missing cross target. It does not claim real Windows-to-HDFS runtime support;
that requires a separately provisioned Windows lab before becoming a gate.
`tests/hdfs_upstream_contract.py` is the acceptance entry point for the hsync-enabled
`hdfs-native` Git dependency. It verifies the pinned fork revision,
prints the full `Cargo.lock`-resolved commit (and the previous commit when it
changed), then runs the cluster-free API/config/error contracts. Nightly invokes
the same entry point with `--nightly --run-id "$RUN_ID"`, which additionally
runs the complete real HDFS lab. A new resolved commit is accepted only after those contracts, bounded
streaming tests, the Windows build job, and the real lab all pass.
Both HDFS runners require a validated `nightly-*` or `release-*` identifier.
The remote root is `data-mover-{nightly|release}/<run-id>/hdfs` beneath
`/tmp/terrasync-nightly/terrasync-lab-ci` in shared mode or `/tmp` in dedicated mode.
Local smoke fixtures use `<temp-dir>/data-mover-lab/<run-id>/hdfs/<case>` in either mode.
Every remote HDFS fixture is a validated child of that root. An EXIT trap performs
idempotent exact-root cleanup. Manual runs must therefore supply their own unique safe ID, for
example `nightly-local-$(date +%s)-$$`; no shared fallback namespace exists.
`run-hdfs-s3-metadata.sh <run-id>` adds the real S3-to-HDFS metadata contract using the
standard `LAB_S3_ACCESS_KEY`, `LAB_S3_SECRET_KEY`, and `LAB_S3_BUCKET` secrets.
It creates a unique S3 prefix, exercises S3-to-HDFS and HDFS-to-S3, verifies
single-part and multipart source-mtime metadata, and removes the prefix on exit.
The runner image must preinstall `rustup`, Rust `1.95.0`, `clippy`, and
`rustfmt` for the `github-runner` account, with
`/home/github-runner/.cargo/bin` on `PATH`. Keeping these tools in the image
avoids a runtime dependency on `sh.rustup.rs`; the workflow still selects the
exact toolchain to keep builds reproducible.

`run-e2e.sh` exercises the complete directed copy matrix across Local, NFSv3,
NFSv4.1, S3, and HDFS: 5 same-protocol paths plus 20 cross-protocol paths. Every
case uses an isolated payload and independently reopens the destination to
verify its exact size and full content hash. HDFS destinations use the bounded
`storage_inspect` reader in a separate process because the runner does not
require an HDFS CLI. The script also runs the complete 5-by-5 matrix with a
`48 MiB + 137 byte` offset-derived
fixture, large enough to exceed a queue depth of eight even for 5 MiB S3
chunks. Every destination is reopened and checked for both exact size and a
full digest; `storage_copy` additionally checks capability-aware metadata,
including HDFS's millisecond timestamp boundary. A
separate payload larger than 12 MiB is copied from NFSv4.1 to NFSv4.1 so normal
copy exercises multiple negotiated read and write requests, including the
session-limited effective `wsize`.

`run-nfs3-contract.sh <run-id>` is the dedicated `DM-NFS3-CONTRACT` gate. It bypasses
the legacy storage enum and validates the public NFS role handle, protocol-neutral traversal,
POSIX ACL observation when the mount supports it, streaming overwrite publication, and
recovery of a remotely re-observed durable prefix after a fresh mount. Across all three
NFS versions, traversal requests extended attributes. An advertised family must return a
value (possibly an empty list for xattrs) on every file and directory, and an unadvertised
family must return typed `Unsupported`. Links are never followed for optional metadata and
may report `NotApplicable` or `Unsupported`. A failed observation on any entry fails the gate.

`run-nfs40-contract.sh <run-id>` is the independent `DM-NFS40-CONTRACT` gate against the
DXN `10.128.135.141:/labenv-nfs` fixture using the exact `version=4.0` selector. The runner must be
allowed by the export client allowlist. It seeds an isolated
run root through NFSv4.0, then validates the production role seam for traversal, stateful file
handles, streaming copy, source-only QoS accounting, reconnect recovery, and atomic recovery
claims. ACL operations are exercised rather than inferred from a capability bit: DXN GETACL is
observed and SETACL must succeed with identical ACL read-back, both through raw `nfs-rs` and
through a fresh production role connection. The fixture must support this round-trip;
`--expect-setacl-unsupported` is reserved for explicitly unsupported fixtures, not selected by
the nightly runner. Typed permanent `Unsupported` mapping is covered by a cluster-free
metadata-adapter test.

`run-nfs41-contract.sh <run-id>` is the independent `DM-NFS41-CONTRACT` gate across the source
and destination Linux NFS servers using exact `version=4.1` URLs. It replaces a source directory
after the role has cached its old file handle, then covers ACL operation results, traversal,
streaming integrity, in-flight cancellation, restart upload, reconnect recovery, and competing
recovery claims. Both NFSv4 fixtures require NFSv4-encoded ACL observations.

For NFSv4 cancellation, restart is a new transfer attempt on freshly connected
source and destination handles. The native client can fence session slots whose
outcome became unknown when an RPC future was dropped; the gate must not assume
that the canceled session remains reusable. A post-cancel source probe accepts
only success or a session-scoped `Connectivity` failure, never a generic entry
error. Source LOOKUP preserves native failure classification through the role's
typed lookup path rather than the legacy string wrapper.
The gate still requires exactly an unpublished, non-recoverable stage and its
explicit discard, unchanged source identity/size/mtime across reconnect, a Fresh
restart, the complete 512 KiB upload, matching BLAKE3 with read-back enabled,
and an independent read/hash of the published destination. Subsequent recovery
checks use the reconnected handles as well; reconnect does not swallow failed
cleanup, permanent errors, or content mismatches.

The nightly workflow runs this matrix three times: with protocol defaults,
strictly serial read/write pipelines, and higher read/write concurrency. Release
validation runs the defaults and higher-concurrency profiles. The integrity and
resumable-copy matrices also run with the higher-concurrency profile, so a
release cannot pass by exercising configuration parsing without exercising the
configured pipelines and verifying their final size and SHA-256 digest.

`run-inflight-benchmark.sh` measures the complete 4-by-4 directed protocol
matrix with a fixed 128 MiB payload at inflight depths 1, 2, 4, 8, and 16. It
runs each case twice in opposite depth order and records elapsed time,
throughput, user/system CPU time, process CPU percentage, and peak RSS. The
timed command includes the production copy integrity check, so the CSV reports
end-to-end copy-and-verify cost rather than an unchecked microbenchmark.

`run-local-copy-comparison.sh <run-id> [output.csv]` compares three Local-to-Local
paths on the runner's real filesystem: raw legacy `StorageEnum`, the same legacy
path plus its missing `fdatasync` durability barrier, and the role-based Local
backend with the unified staged lifecycle. It measures exact 4 KiB, 40 MiB, and
1 GiB files three times by default, rotating implementation order. All paths run
their content verification inside the timed copy; the runner additionally checks
SHA-256 and flushes each sample outside the timed interval so the next sample does
not inherit dirty-page debt. Raw legacy remains a historical reference, while the
role-based path uses an ephemeral, non-resumable stage when the payload fits the
backend-negotiated source chunk; it retains verification and atomic publication but
does not persist a checkpoint. The larger payloads retain resumable staging. The
optional `LOCAL_COPY_PERF_MAX_REGRESSION_PERCENT` guard compares Optimized against
`legacy-durable`, the baseline with matching durability. Bulk payloads use that
percentage guard; 4 KiB uses the absolute
`LOCAL_COPY_PERF_MAX_FIXED_OVERHEAD_MS` budget (5 ms by default) because staged
lifecycle setup is a fixed cost. Use
`LOCAL_COPY_PERF_PAYLOADS` for a tight subset, `LOCAL_COPY_PERF_ROOT` to select the
filesystem, and `LOCAL_COPY_PERF_REPEATS` to increase the sample count.

`run-local-write-benchmark.sh` isolates the role-based Local destination write shape from source
reads, hashing, channels, verification, and publication. Each sample opens one new scratch file,
issues full-size positional `write_at` pieces through bounded `spawn_blocking` inflight work,
records write submission and `sync_all` separately, validates syscall and short-write counts, and
then deletes that file. Defaults cover 64 KiB through 8 MiB chunks, inflight 1/2/4/8, three rounds,
and 256 MiB per sample on `/tmp` (ext4), `/work` (XFS), and `/dev/shm` (tmpfs). Override
`LOCAL_WRITE_BENCHMARK_ROOTS`, `LOCAL_WRITE_BENCHMARK_CHUNKS`,
`LOCAL_WRITE_BENCHMARK_INFLIGHT`, `LOCAL_WRITE_BENCHMARK_TOTAL_BYTES`, or
`LOCAL_WRITE_BENCHMARK_ROUNDS` for a focused confirmation. This is a destination capability
benchmark; it deliberately reuses one immutable payload so source allocation is outside the
measurement, and production inflight memory must still be budgeted as distinct upstream pieces.

`run-performance-baseline.sh` freezes the pre-refactor performance evidence.
It requires a stable `PERF_HARDWARE_ID`, records the exact Git commit, dataset,
single-file concurrency, requested 2 MiB chunk and inflight depth 8, and emits
both raw CSV samples and a SHA-256-bound JSON summary. The baseline contains
the depth-8 4-by-4 large-copy matrix plus five public-seam Local scan and copy
runs over 100 fixed small files. Its report includes throughput, entries/s,
p95 entry scheduling latency and peak RSS; mixed hardware or incomplete measurements
are rejected instead of being summarized. Nightly uploads the CSV and JSON as
one artifact and signs their SLSA provenance with GitHub artifact attestations,
so later architecture gates can compare like-for-like evidence. Verify a
downloaded baseline with `gh attestation verify performance-baseline.csv
--repo JayTsu-sh/data-mover-rs` (and repeat for the JSON file).

At this public batch seam, scan scheduling latency is the interval between
successive entry delivery events. Copy scheduling latency is the time from
admitting the fixed batch to the bounded, concurrency-one queue until each
entry starts `transfer`; copy service time remains represented in
entries/s and end-to-end elapsed time rather than being mislabeled as queueing.
Scheduling latency is deliberately null for the single-entry large-copy rows,
where throughput and elapsed time are the applicable metrics.
The self-hosted lab uploads raw evidence before the remaining HDFS gates. A
dependent GitHub-hosted job downloads those exact files and signs them, keeping
Fulcio traffic away from the lab proxy. Signing failure still fails the overall
workflow, while uploaded raw evidence remains available for diagnosis. Unsigned
evidence does not satisfy the release gate.

`run-qos-e2e.sh <run-id> [output.csv]` is the real-backend source-QoS gate for
Local, NFSv3, NFSv4.1, S3, and HDFS. It first measures each unthrottled source
and requires that baseline to exceed the configured limit by 25%; a naturally
slow backend therefore fails as inconclusive instead of producing a false QoS
pass. It then copies a `16 MiB + 137 byte` fixture at 8 MiB/s with a 64 KiB
burst, checks the hard wall-clock lower bound, independently verifies the copy,
and requires the reported source payload bytes to equal the file size exactly.
Set `QOS_LAB_PROFILE=iops` for protocol-operation shaping and
`QOS_LAB_IOPS_MODE=soft-hard` for dual-rate IOPS. Nightly and release validation
run strict bandwidth, soft/hard bandwidth, strict IOPS, and soft/hard IOPS as
four separate gates and upload their measurement CSV files.
For Local/NFS/HDFS, source IOPS must equal the number of 64 KiB real reads (257).
S3 uses an explicit 8 MiB GET/request cap (three requests for this fixture),
including at the 2 IOPS setting. Bandwidth paces each entire S3 request before
dispatch rather than shrinking GETs to a 10 ms byte allowance. Thus the request
size bounds the permitted burst; this is source admission pacing, not a claim
about instantaneous socket throughput. S3 baseline and shaped runs use the
same configured read size. Failed S3 GET attempts consume IOPS again, with at
most three attempts per range; HEAD/metadata requests use separate accounting.
The CSV preserves baseline and
limited measurements for diagnosing lab drift. The default strict case has
soft and hard rates both set to 8 MiB/s. Set `QOS_LAB_SOFT_RATE_MIB`,
`QOS_LAB_HARD_RATE_MIB`, and `QOS_LAB_PEAK_DURATION_MS` to exercise a dual-rate
soft-credit scenario; for example `8`, `12`, and `500` derive a 2 MiB credit
capacity.

`python3 tests/lab/run-local-qos.py --work-dir /work/qos-scratch --output
.scratch/qos-local-<run-id>` runs the four performance acceptance scenarios on
Local alone, without network services. Allow at least 1 GiB of scratch space.
It builds the release `local_qos_acceptance` example with `transfer`,
`backend-local` and the opt-in `qos-diagnostics` trace feature enabled. The fixed runtime has four workers. Fixtures are fully
written files on the requested filesystem; every source is hashed before timing,
so these measurements use a warm page cache. Every run checks the complete BLAKE3
digest; scratch fixtures and destination files are removed when the run ends.

Bandwidth and IOPS are exercised independently and together. Unlimited and very
high QoS runs use identical 256 MiB files and request sizes, alternate order over
three repetitions, and compare median throughput with a 98% minimum ratio.
Reasonable limits are 16/32 MiB/s and 128/256 IOPS, plus strict limits with equal
soft/hard values. The baseline must have at least 25% headroom over the hard rate.
The dual-rate cases first idle for one second to accumulate bounded credit.
They must show an initial burst, then settle below the soft ceiling. Both strict
and dual-rate cases must attain 98% of the soft rate; the source-read trace also
checks the last five seconds so initial credit cannot hide sustained underfill.

Two paths are measured: serial `ReadSource` reads record every real Local read's
completion, while public `transfer` uses eight reads/writes in flight and retains
the default verification and durability policy. Both paths also record exact QoS
admission timestamps under the shared scheduler lock. They check **every
interval between admissions**, including event left limits, against hard and
soft traffic envelopes. The hard envelope allows exactly one actual read packet,
and the soft envelope adds `(hard - soft) * peak_duration` credit. There is no
percentage tolerance on either ceiling. These are discrete application-read
guarantees, not instantaneous disk-device bandwidth or physical device IOPS.
Full-copy timings include default publication and verification, so the 98% floor
also reveals overhead outside source admission. Unlimited copy IOPS is inferred
from fixed Local read size; shaped copy IOPS is the actual QoS operation counter.
Completion traces are retained separately: IO latency variation can compress
completion spacing even when admission spacing obeys the hard limit, so completion
timestamps cannot be substituted for admission timestamps in these ceiling checks.
Diagnostic tracing is absent from normal builds and must be explicitly enabled;
its unbounded event buffer is intended only for finite acceptance workloads.

The runner saves environment details, commands, per-read traces, a measurement
CSV and individual pass/fail checks. It runs all scenarios after a failed gate,
then exits nonzero if any check failed. An IO or verification error aborts the
run and preserves the completed raw measurements. `--output` must be a fresh
directory. `python3 -m unittest discover -s tests -p test_local_qos_acceptance.py`
checks the envelope validator, including overshoots hidden by idle time and
startup bursts masking a steady rate below 98%.

The [2026-10-29 Local/XFS measurements](../../docs/reports/local-qos-20261029/measurements.csv)
and [individual acceptance results](../../docs/reports/local-qos-20261029/checks.json)
record the original 95% acceptance run on commit `2c86e68`: soft/hard envelopes and
content verification passed, while high-IOPS QoS overhead and the former 95% throughput
floor failed. Raw per-read events, exact commands, environment and the run log
are retained beside those files. No production QoS code was changed for this run.

The [historical optimized Local/XFS results](../../docs/reports/local-qos-optimized-20261029/checks.json)
passed the former 95% threshold and use exact admission traces for serial reads and eight-inflight public
transfers. The scheduler now skips already-satisfied waits, counts elapsed IO
towards the next strict-rate interval, and replenishes soft credit while waiting
for either resource. Long waits use Tokio; the final at-most-2-ms tail uses
OS sleep on a blocking worker, waking up to 200 microseconds early. The last
margin yields cooperatively so timer-return latency does not accumulate.
Initial waits of at most 8 microseconds use a bounded CPU wait to avoid a runtime
handoff costing more than the remaining interval. A separate wall-clock bound
keeps paused clocks safe; cancellation is rechecked after at most that margin.
Longer waits do not block runtime workers. Cancellation is uncharged, and a
detached blocking tail can occupy its worker until that bounded sleep finishes. Hard
intervals round up to nanoseconds and restart from the actual release time, so
late wakeups never accumulate permission for catch-up bursts. Admission tracing
is an explicit diagnostic feature and adds no trace buffer to normal builds.

`run-backend-qos.py --config <private.json> --root <isolated-local-run-root>
--binary <release-backend_qos_acceptance> --phase survey|final|stress` extends this gate
to real Local, NFSv3/v4.0/v4.1, CIFS, S3 and Kerberos HDFS sources. Build with
`cargo build --release --locked --features qos-diagnostics --example backend_qos_acceptance`.
A private JSON file contains `run_id` and `profiles`; every profile has `name`,
`env` (including `QOS_SOURCE`), optional `size_mib` and `chunk_bytes`. Endpoint
shortcuts and credentials follow `examples/support/endpoint.rs`; environment
credentials can also be inherited. Never commit the private file. Use unique
source directories/prefixes and the lab's preparation/cleanup lifecycle.

The survey phase seeds fully written 64 MiB fixtures (128 MiB for S3); the final
phase uses the same fixtures and copies each source to Local with default
verification/durability. Seeding uses verified AtomicReplace: it does not require
the source server to support recoverable checkpoint ACLs. Five baseline/high-QoS
pairs alternate order. The high case enables both bandwidth and IOPS at once,
retaining the same negotiated read cap and operation count as baseline.
Strict, dual-rate and combined cases check the 98% end-to-end floor as well as
steady source admission rates and all-interval hard/soft envelopes. Steady-rate
windows anchor at actual admissions, excluding the left event, so large GETs and
low IOPS do not create fixed-window quantization errors. Rates, request caps,
peak credit duration, baseline headroom, exact binary hash and all raw traces
are saved. High-QoS timings disable the diagnostic admission buffer and retain
production accounting; every finite limit case enables the exact trace. Each final source fixture is removed, and cleanup failures fail the gate.
Full run-root and versioned-object cleanup still belongs to the lab lifecycle.

For longer performance samples, pass `--performance-size-mib 512`; only the
baseline/high cases use that size, and finite limit cases keep their 64/128 MiB
fixtures. A profile's `performance_size_mib` overrides the common size. The
`stress` phase reads 128 MiB serially in 64 KiB requests and tests strict 128 IOPS
and soft/hard 128/256 IOPS. Use `--phase stress --measure-only` to measure its
baseline/high pairs without starting finite limit cases or removing their source.
`--baseline <survey-output>` imports those exact measurements for `final` or
`stress`; a binary SHA-256 mismatch is rejected. Performance surveys must run
serially. Independent finite limit cases may be batched after surveys, provided
the aggregate offered rate remains below measured backend capacity. Profiles
sharing a source filename must be reseeded between cleanup and the next batch.

On a capacity-constrained isolated export, `remove_old_seed: true` deletes only
the selected old fixture before seeding its replacement. Build
`cargo build --release --locked --example backend_qos_cleanup` for abandoned
transfer-artifact cleanup inside a source endpoint containing `--run-id`.
`QOS_SOURCE=... backend_qos_cleanup --run-id <run-id> --file 128.bin` also removes
that known fixture; missing fixtures are accepted. This helper does not replace
`cleanup-run.sh` or its versioned S3 and confined HDFS cleanup.

The [2026-10-30 multi-backend 98% report](../../docs/reports/qos98-backends-20261030/REPORT.md)
contains 406 passing final checks across seven real protocol profiles, earlier
failures, root causes, raw evidence and the application-admission hard-limit scope.

`run-cross-backend-qos.py --config <endpoints.private.json> --root <run-root>
--binary <backend_qos_acceptance>` adds 23 directed routes: the seven source-to-Local
regressions and all 20 off-diagonal pairs among Local, NFSv4.1, CIFS, S3 and HDFS.
The endpoint file contains `run_id`, `sources` (seven keys, each containing `env`
with `QOS_SOURCE`) and `destinations` (five keys, each containing `endpoint` with
an optional `{pair}` placeholder and credential `env`). Endpoint credentials stay
in the private file/environment and never appear in command arguments.

The `default` transfer profile retains default copy-time read-back and recovery.
Network destinations use the `cross` profile: AtomicReplace, timed payload transfer
and atomic publication, then an independent complete destination read/hash outside
that timer. AtomicReplace omits final persistence barriers on Local/NFS and does
not promise crash durability; other backends retain their protocol close/commit
requirements. These results must not be described as default durable-copy results. Its duration is saved as `verification_seconds`; integrity
failure fails the sample and retains the destination for diagnosis. This avoids
requiring protected checkpoint ACLs on the CIFS fixture and keeps independent
acceptance read-back separate from source QoS performance. QoS still shapes source
payload reads only. Both baseline and high use the same profile and request cap.

Stages `warmup`, `seed`, `survey`, and `limits` may run separately. Warmup copies and
hashes 16 MiB on every route; finite limits use 128 MiB. The survey runs five
alternating baseline/high pairs serially. Finite limits may run in four independent
processes after surveys. Shared source fixtures are explicitly retained until the
matrix lifecycle cleans the isolated run. Imported baselines bind both the binary
SHA-256, the complete endpoint/profile configuration SHA-256, repetition count,
and unmeasured idle. An explicit
`baseline-overrides.private.json` may name a route's larger-sample survey and
matching private configuration after failed short-sample measurement; preserve
both attempts and document this provenance in the report. Overrides may change only
the performance fixture size, retaining the route, copy policy and finite limits.
`--performance-idle-ms` applies the same unmeasured idle to both performance arms.
A longer sample that passes does not erase a failed short-file end-to-end result.
Native server-internal
S3 copy is outside the client source-read shaping contract.

For S3, bandwidth shaping must preserve the configured bounded GET size (up to
8 MiB) and wait between requests, rather than inflate the request count with
small GETs. Finite bandwidth and combined cases explicitly check the expected
payload request count. Report any tolerated bandwidth deviation separately from
IOPS and hard-envelope checks; record the tolerance and observation window before
relaxing a verdict. Diagnostic wire counts must distinguish source payload, target
uploads, metadata and independent acceptance read-back.

Use the lab's `prepare-run.sh` / `cleanup-run.sh` lifecycle around the matrix.
`backend_qos_cleanup --run-id <run-id> --tree` removes children recursively only
inside an endpoint whose path contains that isolated run ID, retaining the root.

The [2026-10-30 cross-backend report](../../docs/reports/qos98-cross-backends-20261030/REPORT.md)
retains every failed gate and separates source steady rates, complete-copy rates,
and longer-sample requalification. Short-file strict soft=hard checks are retained
even when dual-rate QoS or a longer file meets the 98% floor.
This supplements standard cleanup for the CIFS and NFSv4.0 fixtures.

The [high-QoS root-cause and regression report](../../docs/reports/qos-high-root-cause-20261030/REPORT.md)
documents the S3 HTTP transport reuse fix, original-size old/new controls,
independent confirmation, and remaining failed gates. It preserves the initial
matrix failures separately from subsequent controls.

For noisy remote targets, add `--performance-control --isolated-destinations
--cleanup-binary /path/to/backend_qos_cleanup` to `run-backend-qos.py` or the
cross-backend runner. Use at least three repeats; multiples of three balance the
baseline/control/high positions. The control repeats the same no-QoS workload.
Every copy uses a fresh destination prefix and all destination cleanup runs after
the profile loop, including when an exception or KeyboardInterrupt unwinds it. `config.run_id` and every
selected destination must identify the same isolated `nightly-` or `release-` run.
Baseline imports must retain both options.

The original median high/baseline 98% gate remains unchanged. Additional gates
check the A/A ratio's paired-block bootstrap interval against `[0.98, 1/0.98]`
and the high/baseline interval's lower bound against 0.98. The deterministic
4,000-draw interval is a diagnostic precision guard, not a guarantee for every
future transfer. An unrepeatable baseline remains unsuccessful and is labeled
`environment_not_repeatable`; it cannot qualify a favorable QoS point estimate.

`run-hdfs-memory-e2e.sh` is the bounded-memory acceptance gate. It generates
fully written deterministic `256 MiB + 137 byte` and `2 GiB + 137 byte`
fixtures with a 1 MiB producer buffer, then measures only the release
`storage_copy` process for Local→HDFS, HDFS→HDFS and HDFS→Local under
serial/default/high inflight profiles. A separate `storage_inspect` process
reopens and fully hashes every destination. The CSV records sizes, profile,
windows, chunk/channel/file concurrency, duration, throughput and peak RSS.
Every measured child uses exactly four Tokio runtime workers, recorded as `runtime_workers`
in the CSV. The runner overrides an inherited `TOKIO_WORKER_THREADS` value, and the validator
rejects missing or different worker counts. Runtime workers are independent of the configured
asynchronous read/write windows: the high profile still runs with read=8 and write=16.
Without this fixed runtime profile, Tokio defaults to the runner's CPU count (24 on the lab
runner), and per-thread allocator arenas make the fixed process allowance non-reproducible.
Nightly `39711328550` reached 217.3 MiB despite decreasing transfer RSS and flat verification RSS.
The gate now fixes that previously unspecified variable rather than increasing its budgets.
HDFS read-back verification reuses one opened reader across bounded chunks of at most
2 MiB. It still reads and hashes the complete file; increasing the application chunk is
not required to avoid reopening the file and refetching block locations for every range.
The budget is `(3×read + write + channel[4] + active[2]) × 2 MiB × concurrent
files + 112 MiB`; it accounts for DataNode packet storage, `hdfs-native` range
aggregation, published chunks, the copy channel and destination write window.
The fixed process allowance includes runtime/allocator headroom and is not multiplied
by file concurrency or payload size. It was increased by 16 MiB after Nightly #185
peaked at 191.86 MiB with decreasing transfer RSS and only 0.10% verification RSS
growth. Serial/default/high budgets for one file are now 132/150/204 MiB; the
within-process 10% growth limit and all sampling checks remain unchanged.
The HDFS file block size remains independently configured at 128 MiB. Each baseline
process must meet its own absolute budget. The difference between the 256 MiB and
2 GiB processes' peaks is NOT a sustained-growth measurement: independent runs can
reach different allocator high-water marks while both remain bounded. The former
72 MiB cross-process delta check caused a false positive in Nightly #191 and has
been removed, without changing any absolute budget or the same-process growth gate.
Nightly and release validation fail on either an absolute-budget violation or
sustained growth in the long-run trace below.
The full gate also fails closed unless all nine baseline profile/direction groups
contain both exact fixture sizes with their declared concurrency settings.
The same run also preloads sparse deterministic zero fixtures into HDFS, then
measures one `high` HDFS→HDFS transfer at `1 GiB + 137 bytes` and one at
`24 GiB + 137 bytes`, with identical inflight, chunk, channel and file-concurrency
settings. Set `HDFS_MEMORY_SCALE_GIB=100` for a dedicated 100 GiB run on a cluster
with enough space. The short run is a size and absolute-budget control. The long
run supplies its own steady-state reference.

Before writing fixtures, the gate checks active NameNode metrics and uses the
client's `dfs.replication` for new files. Explicit settings from `core-site.xml`
and then `hdfs-site.xml` override the native loader's defaults from `yarn-site.xml`
and then `mapred-site.xml`. For these two fallback files the native loader
reads only the first text child of each name and value. A leading XML comment
can therefore prevent an override. If none sets the value, the gate uses the
NameNode default. On `hdfscluster` both the effective replica count and
the server default must be three. The budget includes all retained HDFS source
and destination copies and keeps an 8 GiB margin per replica. The 24 GiB gate
at replication three requires about 221.25 GiB of raw space and about 73.75 GiB
free on each of three healthy DataNodes.

For a tunneled `hdfscluster` run, the capacity probe uses a separate SSH key,
`capacity_key`, and pinned `capacity_known_hosts` under
`~/.local/share/terrasync-hdfs-ci`. Set `LAB_HDFS_MEMORY_CAPACITY_SSH_DIR` to
use a different credential directory. Install `hdfs-capacity-query.sh` as a
root-owned forced command for `terrasync-hdfs-capacity` on the two SSH gateways.
Restrict the public key to the approved individual runner addresses and disable forwarding and PTY access.
The command accepts only the fixed NameNode and metric queries. The runner
tries the primary gateway first and verifies that the responder describes the
active NameNode and the correct nameservice.

For a direct HTTPS capacity check, set `LAB_HDFS_MEMORY_JMX_URLS` to
comma-separated HTTPS origins for the matching NameNodes reachable from the
runner. The active NameNode must report an RPC host and port matching the direct
target or a member of the run's HA nameservice in the client `hdfs-site.xml`.
Set `LAB_HDFS_MEMORY_JMX_CA_FILE` when using a TLS CA file for those origins.
Tunneled runs ignore both HTTPS settings.

For the long run, `hdfs_memory_sampler.py` samples only the copy child's Linux
`VmRSS` every 100 ms into `hdfs-memory.csv.samples.csv`. The example's optional
`--report-phases` markers distinguish transfer (including its policy verification)
from the subsequent independent content comparison. In EACH phase, the p90 RSS
in the 70–90% elapsed-time window may be at most 10% above the p90 in the 10–30%
window. This excludes initial warmup and final buffer release, and avoids treating
one transient allocation as sustained growth. It is a within-process steady-state
test, not a proof of absence of leaks, nor a per-byte allocation slope measurement.

Both phases must last at least five seconds, contain at least 50 samples and at
least ten samples per comparison window, with no internal sampling gap above two
seconds. Unknown/reordered phases, nonpositive RSS, missing evidence and mismatched
run/commit bindings fail closed. Each driver invocation generates a fresh
`measurement_id` shared by every report and trace row. Each trace row must
also match the long copy's exact byte count. The driver checks the inspected
size and content before recording a result. Keep both CSVs from the same
invocation together, including on retries. Older files without this binding
need a new measurement. The whole-process peak (the larger of the kernel
child high-water mark and sampled RSS) STILL must satisfy the calculated absolute
budget; short spikes are not exempt. The sampler excludes its own RSS and the
later `storage_inspect` processes, propagates copy failure, kills a timed-out child
after 90 minutes, and preserves partial traces for diagnostics.

Nightly and release validation upload BOTH CSVs, even after failure. Validate with
`python3 tests/hdfs_memory_budget.py --scale-gib 24 --trace hdfs-memory.csv.samples.csv hdfs-memory.csv`.
Use `--scale-gib 100` only for evidence from the dedicated 100 GiB run.
Old peak-only artifacts intentionally cannot pass the rebuilt growth gate: a new
real run is required. No measured result for the old peak-comparison gate is
retroactively reclassified as passing.

`run-resume-e2e.sh` exercises the complete 5-by-5 Local/NFSv3/NFSv4.1/S3/HDFS
directed matrix in independent processes. The first process writes a durable
prefix, publishes a machine-readable receiver state and is then killed with
`SIGKILL` without committing. The second process rejects a changed source,
rediscovers the remaining range from destination truth, transfers only that
range, commits, and verifies the final hash. Representative HDFS-source and
HDFS-destination cases delete the source only after verification. This covers
every source interval reader and destination resume writer. NAS destinations resume
from a `.terrasync-part` file; S3 destinations resume the server-side multipart
upload through `ListMultipartUploads` and `ListParts`; HDFS destinations accept
only a durable contiguous prefix and append its missing tail sequentially.
The interrupt probe retries below-checkpoint cancellations with the SAME bounded
time window, never an increasing one: for the 96 MiB fixture at 8 MiB/s every
attempt cancels after 10 seconds (an 80 MiB pacing window plus at most one 2 MiB
admission burst). A 14-second retry can already retain every S3 part; a fresh
process then correctly reuses the whole file, which does not prove partial reuse.
The gate still requires `0 < reused_bytes < size`, independently reopens and hashes
the result, and reports the actual reuse and prepare fact if that assertion fails.
Source streamed bytes remain diagnostic evidence, not an estimate of durable bytes.
Each interruption attempt reconnects its endpoints instead of reusing a cancelled
transport session. Before starting it, the probe rechecks source size, observation
and derived transfer identity; a changed source or unexpected read/connection error
still fails the gate rather than being silently retried.

`run-hdfs-fault-e2e.sh` exercises the real HDFS client through the shared tunnel
in `--client-faults` mode. The proxy controls only this run's NameNode and DataNode
connections. Before releasing the replica read barrier, the gate requires all
DataNode connections from the preceding write to close. It then interrupts
a newly observed replica connection and verifies unchanged
content, checks bounded failures when every path to a role is unavailable,
and cancels a read whose DataNode connections accept requests without answering.
The inspector must return exit code 1 and the expected typed scope, operation,
class and transience. After the proxy confirms a stalled connection, the inspector
cancels its read token and waits up to two seconds for that read to return Cancelled.
The inspector checks elapsed time even when a single poll overruns the timer.
The driver requires exactly one `cancel_elapsed_ms` sample at or below 2000.
SIGTERM tests process termination separately. Both cases have a 12-second process
watchdog that reaps a stuck inspector before proxy recovery. Each recovery
independently reads the 256 MiB fixture. A complete read may use the full
90-second window. Retries share the remaining time and late results fail.
For each network injection, `hdfs-fault.log` records the target, per-node and total connection
hits, milliseconds from injection to observed client exit, and milliseconds from clearing
the proxy to verified readback (including the write probe for role outages). Only hits on
the selected nodes count. For each new inspector, the harness records the counters
after injection and before launch, then requires an increase. Only the replica
interruption test counts existing connections. A missing hit or a failed check fails the run. Token cancellation
latency and final cleanup status are recorded separately. Interrupting the
controller with TERM, INT or HUP records run status 143, 130 or 129 even
when cleanup succeeds. All remote fixtures stay inside
the confined run root. A fresh tunnel can remove that root after interruption.
The client still uses its normal Kerberos identity. The fault proxy leaves the
KDC path and cluster services available for other clients.

Mutation checkpoints are process-only SIGKILL tests. The harness never releases the
barrier and makes no claim that the pending mutation encountered a network fault.
The raw append probe opens a writer and stops at the pre-write checkpoint.
After SIGKILL the harness recovers only that writer's file lease, with a
120-second RPC budget and a 125-second outer bound. Independent readback must
match the original size and digest. Append reopen attempts last at most 15 seconds each, share a 90-second deadline
and preserve the final redacted failure. The other mutation checkpoints verify
create, close, rename and permissions through independent reads.

The Nightly storage job allows 210 minutes for the full sequence, including recovery and cleanup. Individual fault deadlines remain unchanged.

Runner transport failures are separate from storage test failures. For example,
nightly #188's runner exhausted ten broker long-poll retries and canceled its
worker; its 150-minute job limit had not elapsed. On the dedicated
`vm102-data-mover-rs` runner, both `NO_PROXY` and `no_proxy` now include
`broker.actions.githubusercontent.com`, preserving the existing lab exclusions
and all other proxy settings. This is a runner service setting, not a workflow
environment override (the listener starts before workflow steps). Verify long
runs before treating this routing mitigation as a proven connectivity fix.
The dedicated service drop-in is `zz-broker-direct.conf` under
`/etc/systemd/system/actions.runner.JayTsu-sh-data-mover-rs.vm102-data-mover-rs.service.d/`.
The original `lab.conf` is unchanged. Rollback consists of removing only this
drop-in, reloading systemd, and restarting this runner while it is idle.

Use the manual **HDFS HA maintenance observation** workflow during a coordinated
maintenance window. After the step reports the active NameNode and the observer
is ready, a cluster operator performs the planned role switch. The runner polls
the existing read-only capacity identity for both NameNode states. It requires
an active/standby pair before and after the switch, continuous metadata access
through the logical nameservice, and an unchanged payload digest. The initial role sample follows observer readiness. The same client performs
a final stat after detection and the runner confirms the new role again. The observer
waits up to six minutes for the switch within a ten-minute process budget and deletes its confined fixture on
exit. The cluster operator owns service changes and any rollback.

Each maintenance attempt uploads `hdfs-ha-<run-id>` with a `DM-HDFS-HA` JSON record
for the checked-out candidate, locked hdfs-native revision, tunnel revision and actual
gateway fingerprint. It includes the observed roles, start and finish times, the workflow
attempt link, and separate step, observation, cleanup and reconciliation results. A successful
cleanup retry never changes a failed observation into a pass. Missing switch or cleanup
evidence also prevents a pass.

`run-integrity-e2e.sh` independently re-reads both the small and large complete
4-by-4 directed matrices through Local, NFSv3, NFSv4.1, and S3: four
same-backend paths plus all twelve cross-protocol paths in each matrix. It
compares traversal observations for every small-matrix pair and for the
cross-protocol negative ring, checking that observed inputs match before
corruption and report a difference afterward. Local path and observed inputs
also verify that permission comparison is opt-in. The lab bucket is not
assumed to be versioned; pinned S3 version comparisons have separate
versioned-backend unit tests. The gate checks the dedicated large NFSv4.1 fixture
using the negotiated effective read
size and proves that Quick mode does not read content. A cross-protocol negative
ring mutates each configured destination
backend in turn. Each negative case uses a `12 MiB + 123 byte` fixture and
places an equal-sized corruption at the unaligned offset `6 MiB + 17`, beyond
the default NFS, Local, and S3 read boundaries. Full must report that exact
global offset, while Quick must reject a one-byte destination size increase
without reading content. All four backends also cover empty files and missing
destinations. Local, NFSv3, and NFSv4.1 additionally cover matching
directories, file/directory type mismatches, and POSIX mtime mismatches. S3 is
excluded from directory and POSIX metadata cases because it exposes prefixes
rather than real directories and cannot faithfully represent those fields.
Timestamp coverage also proves that the example uses exact timestamp precision
with the library's default zero tolerance, that an explicit inclusive
tolerance accepts a bounded difference, and that the opt-in automatic precision
mode compares at the coarser apparent resolution.
The lab has no CIFS endpoint, so CIFS remains covered by the shared stream
contract tests until a real SMB service is added.

The self-hosted runner may provide `LAB_S3_ACCESS_KEY` and
`LAB_S3_SECRET_KEY`. When both are absent, the lab reads the active values from
`/etc/default/rustfs` over the existing root SSH channel. Bucket preparation
and cleanup load each endpoint's credentials independently. The standard S3
contract needs only the source host. The full matrix requires matching credentials
on both hosts. Missing credentials fail the affected operation while cleanup
continues on the other endpoint and NFS. Credentials stay in the test process
and must never be committed, printed, or written to artifacts.

Both S3 contract scripts put the run prefix in the storage URL. The source key
`objects/published.bin` and the native destination `copy-target/objects/published.bin`
therefore share the same cleanup scope. Cleanup attempts both multipart abort and object
deletion. Cleanup requires `GetBucketVersioning`. Only an empty
`VersioningConfiguration` confirms that a bucket has never been versioned.
Otherwise the XML must contain a single direct `Status` matching the SDK
result. For enabled or suspended buckets, cleanup also needs permission
to list and delete specific versions. It deletes versions
(including the null version) and delete markers by ID, then checks the history again.
The helper reads the next page before deleting a pagination marker. Unknown bucket
status, malformed listings and truncated final checks fail cleanup.
An explicit `Error` element invalidates the entire bucket versioning or
listing response, even when HTTP status is 200 and other entries are valid.
Any bucket or prefix echoed by the service must match the request on every page,
including empty pages. Cleanup requests the full prefix without grouping or a
start offset. The helper also checks for V1 cursors because V1 and V2 share the
`ListBucketResult` root. Each unused field (`Delimiter`, `StartAfter`, `Marker`,
`NextMarker`) may be absent or appear once as an empty root-level field.
The helper checks both bucket fields in the original XML
because the SDK can omit unmodeled fields. It compares the decoded prefix
with the request. Each entry must have one nonempty text key and, where
applicable, one text version or upload ID. For URL-encoded listings, the
helper strictly decodes percent escapes and UTF-8 in keys, prefixes and key
markers. The result must match what the SDK will use. Echoed cursors must match
the request. Only truncated pages may carry a nonempty next cursor. They must
supply a continuation token for ordinary objects or an in-prefix key marker
for versions and uploads. Tokens and IDs remain opaque. These checks apply
to empty verification pages too. When present, `KeyCount`, `MaxKeys` and
`MaxUploads` must contain only ASCII decimal digits and agree with the SDK.
`KeyCount` must equal the number of objects, including zero on an empty page.
`MaxKeys` and `MaxUploads` must be positive and match the explicit request
limit (one for empty checks).
Each page must fit its reported limit. Versions and delete markers count
together toward `MaxKeys`. Within each page, a key may occur only once in
an ordinary object listing. Version and delete marker entries share a unique
(key, version ID) identity. Multipart entries use (key, upload ID). Cleanup
rejects repeated identities before mutating any entry from that page.
Each listing keeps fixed-size cursor fingerprints for at most 1,024 pages.
If the last permitted page is truncated, cleanup fails that listing before
mutating that page, continues independent checks and allows a fresh retry.
A malformed, ambiguous or mixed-scope page cannot authorize any deletion
or abort. Listing entries, counts, scope and pagination fields must be direct
children of the response root. Keys and IDs must belong directly to their
corresponding entries. These checks also apply to the final empty listings.
If the next page fails validation or XML decoding, cleanup still processes the
previously confirmed page and runs the independent final checks.
Cleanup still tries independent upload keys and reports the failed listing.
Both individual and bulk deletion require a
final check for objects and unfinished uploads on each endpoint.
In addition to listing the run prefix, both contract scripts query the exact
keys of the publish, restart, native copy and applicable
DXN rename operations for servers that only list multipart uploads by full key.
If the standard S3 contract is interrupted before its exit trap runs, the workflow
finalizer also aborts and rechecks those three exact upload keys on the source
endpoint while cleaning the full run prefix.
After every DXN contract attempt, Nightly and Release independently run
`run-dxn-s3-contract.sh <run-id> --cleanup-only` against the DXN endpoint.
This retries deletion and aborts uploads for all four contract keys without
rerunning the tests or changing the original evidence. A failed cleanup
fails the job even if the other cleanup attempt succeeds.

Run `python3 tests/test_s3_lab_cleanup.py` with the PyYAML, boto3 and botocore
versions in `.github/workflows/ci.yml`. The response tests intercept HTTP
transport locally and use the real SDK XML parser.

`run-s3-architecture-contract.sh` is the `DM-S3-CONTRACT` gate for the
ArchitectureReady roles. It exercises multipart staging, interruption and
reconnect resume, stale-upload restart, verification, publication, tags,
cancellation, range readback, connected-pair native CopyObject into an unpublished stage,
copy-time BLAKE3 verification, and unshaped native QoS reporting. Automated request contracts fix
the 5 GiB strategy boundary, and the real gate forces multi-part `UploadPartCopy` over the contract fixture with a
5 MiB test part size while retaining the production 1 GiB part size. The gate removes
both published objects and unfinished multipart uploads on exit. A successful
legacy S3 copy run does not certify this gate: the configured service must
accept CreateMultipartUpload and the complete multipart lifecycle.

`run-dxn-s3-contract.sh` is the independent `DM-DXN-CONTRACT` gate. It uses
the `?compat=dxn` profile and requires `LAB_DXN_S3_ACCESS_KEY` plus
`LAB_DXN_S3_SECRET_KEY`; the endpoint and bucket default to the shared DXN lab
but can be overridden with `LAB_DXN_S3_ENDPOINT` and `LAB_DXN_S3_BUCKET`.
Credentials remain process-local. The gate covers multipart interruption,
service-enumerated recovery after outstanding requests settle, restart,
readback, cancellation, connected-pair route selection, the explicit tag-unsupported result, the
DXN delete checksum contract, and a standard-S3 isolation control.
The public DXN `Namespace::rename` returns `Unsupported` for regular objects.
A separate internal protocol test calls `rename_with_limits` directly to force
multipart copy and deletion of a 20 MiB object with spaces, `%`, `?`, `#` and
Chinese text in both keys. It checks destination content and source removal on
success. It also checks that a directory-marker target is rejected locally and
the source survives.
Every run writes `dxn-s3-evidence.json`, including the exact candidate SHA,
run ID, environment fingerprint, timestamps, gate ID, and outcome. Before testing,
the driver atomically publishes a failed record with a null completion time.
Only completed tests and successful cleanup permit a passing replacement.
Nightly and Release require this report even when the gate fails.

The lab does not currently contain a real StorageGRID system. Request-level
tests use a capturing Smithy connector to verify that standard S3 requests
retain the SDK-generated `x-id` and StorageGRID requests remove it from the
transmitted URI. They also verify that StorageGRID multi-object delete carries
a body-matching, SigV4-signed `Content-MD5`. Dedicated `?compat=sg` smoke cases run against the
configured S3-compatible endpoints while the main S3 matrix continues using
standard `s3://`. These checks validate profile selection, copy, rename, and
non-regression behavior, but they are not a substitute for a smoke test on the
target StorageGRID version.

### Optional FAS2750 CIFS policy contracts

`tests/cifs_policy_contract.rs` uses an explicitly configured writable share through
`CIFS_REAL_SERVER`, `CIFS_REAL_SECOND_SERVER`, `CIFS_REAL_SHARE`, `CIFS_REAL_USER`,
and `CIFS_REAL_PASS`. Run with
`cargo test --release --test cifs_policy_contract -- --ignored --nocapture`; recovery state lives
beside the final file on the share, nothing is recorded where the test runs (ADR-0006).
`CIFS_POLICY_TEST_BYTES` optionally supplies comma-separated file sizes. The test
uses unique names, exercises both policies with read-back enabled, and cleans up
its own final/stage/checkpoint files. See the [FAS2750 validation report](../../docs/reports/2026-09-16-cifs-policy-validation.md)
for tested sizes, recovery coverage and debug-runtime limitations.

The [continued high-QoS investigation](../../docs/reports/qos-followup-20261030/REPORT.md)
records original-target A/A controls, all candidate regressions, rejected optimizations,
source-only attribution, fixed-quota checks, and exact-run cleanup evidence.

### Sustained QoS qualification

The end-to-end 98% gate includes the last read, upload and publication. At strict
quota a run with ideal duration `T` only has `T / 0.98 - T` extra seconds: a
16-second run allows 0.327 seconds, less than the measured S3 publication tail.
Keep short-run results as diagnostics; they must not be relabeled as passing.
For sustained qualification, select a larger fixture and keep the quota fixed:

```bash
python3 tests/lab/run-cross-backend-qos.py \
  --config "$PRIVATE_ENDPOINT_CONFIG" --root "$ISOLATED_RUN_ROOT" \
  --binary "$QOS_BINARY" --cleanup-binary "$QOS_CLEANUP_BINARY" \
  --limit-size-mib 1024 --limit-duration-seconds 128 \
  --performance-control --isolated-destinations
```

For the single-backend runner set `profile.size_mib=1024` and pass
`--limit-duration-seconds 128`. Increasing the fixture alone would also increase
its automatically selected IOPS rate and leave the ideal test duration near
16 seconds. The explicit duration prevents that; strict cases also check their
ideal duration, and imported baselines bind this setting. A fixture with fewer
than 128 source requests cannot run for 128 seconds at the minimum 1 IOPS: choose
a larger fixture rather than hiding the failed duration check. S3 retains its
8 MiB GETs. Strict summaries include admission timing and the remaining tail;
these diagnostics never replace the end-to-end verdict. High-QoS raw ratios and
A/A precision remain separate gates.

The runner rejects unknown, duplicate or empty profile selections before creating
fixtures; an empty run cannot qualify. Isolated cleanup rejects parent path
components (including URL-encoded forms) and unsupported URL schemes. For Local,
it resolves the actual root and refuses symlinks at or below the run directory;
cleanup only starts after that validation succeeds.

## NFS Direct contract

`python3 tests/lab/run-nfs-direct-contract.py --binary <nfs_mkdir_contract> --url
<nfs-v4.1-url>` runs an already built ignored contract against a separately prepared
owned `nightly-nfs-direct-*` prefix. Build with `backend-local,backend-nfs,transfer,
integrity`. Pass `--functional` to include normal Direct transfers. Preparation,
independent server-side inspection and exact-prefix cleanup belong to the lab
lifecycle; the runner never changes exports, firewall rules or shared services.
`LAB_NFS_DIRECT_ONLY` selects one of `flash`, `disconnect`, `stall`, `cancel`,
`lost_ack` for diagnosis. The functional ignored test may also run directly with
`LAB_NFS_DIRECT_URL`, on either v3 or v4.1.

The private loopback proxy injects faults only after a real confirmed WRITE. It
checks actual fault packet counters, explicit retry and retained Local source bytes.
Cancellation here drops the role write future after 250 ms; it does not certify
whole-request or CLI cancellation. CLOSE uncertainty is reported and the harness
may reset a fixture only after independently comparing its original FH. Such a reset
is not automatic backend cleanup success. Functional coverage includes quick/full,
long-to-short overwrite, empty files, partial data failure cleanup, replacement FH
protection, writable files in read-only parents and real owner-setting refusal with
published data retained. Independent server-side reads must check payloads, owners,
permissions and absence of stage/pointer artifacts.

On Linux NFSv3/v4.1, the functional paths passed. The real v4.1 proxy run recovered
flash/lost-response cases, returned persistent disconnect in about 0.96 s, and
returned silent-loss Timeout/Unknown in about 48 s (roughly 45 s WRITE detection plus
3 s failed CLOSE). Role cancellation returned in about 252 ms. Neither these results
nor the deterministic close-budget regression certify a shared task recovery
budget, source purge, post-metadata namespace persistence, ONTAP behavior or the
whole-migration throughput/RSS target.

### Published NFS file persistence

The same owned-prefix runner accepts `--contract persistence`. Keep its adjacent
`nfs_fault_rpc.py` available when deploying the runner. It assembles bounded RPC
records, recognizes the real NFSv4 COMPOUND tag and XID, and arms failures on the
COMMIT request. Lost responses match that COMMIT's reply XID. Independent counters
must confirm all requested COMMIT triggers and the dropped reply; TCP segmentation
and multi-fragment RPC parsing have standalone tests in `test_nfs_fault_rpc.py`.

`direct::persistence::real_nfs_published_file_persistence_contract` checks regular
and empty files, mode 0444, replaced files and replaced cached ancestors, with
independent server-side payload/mode checks. Linux v3 and v4.1 passed. The v4.1
COMMIT fault run recovered flash/lost-reply cases, returned persistent disconnect
in about 0.63 s as Connectivity/Unknown, silent timeout in about 18 s as
Timeout/Unknown (including a three-second CLOSE limit), and cancelled in-flight
COMMIT about 252 ms after injection with less than 1 ms after the cancellation
signal. Sources remained intact; explicit persistence-only retries succeeded,
and all five destination payloads were independently checked. These role-level
results do not certify CLI source purge, directory/symlink persistence, pNFS DS,
shared recovery budgets, or whole-migration throughput/RSS.

### Published NFS directories and symlinks

`--contract nonfile` selects
`direct::nonfile::real_nfs_nonfile_persistence_fault_contract` and arms actual
`lookup_path` requests. The runner asserts zero file COMMITs and matches the lost
reply by XID. The functional
`direct::nonfile::real_nfs_directory_and_symlink_persistence_contract` checks
empty/readonly directories, exact restored nanosecond mtime after child creation,
broken symlinks and replacement protection on Linux v3/v4.1. Independent server
inspection checks mode, mtime, child bytes and literal link targets.

Directory/link mutations rely on NFS's synchronous namespace/SETATTR completion
contract; persistence confirmation freshly resolves and checks the full path twice.
No regular-file OPEN or COMMIT is issued for these entries. Linux v4.1 flash and
lost-reply cases recovered; disconnect returned Connectivity in about 0.32 s,
silent loss returned Timeout in about 15 s and cancellation returned in about
252 ms. A lost uncached read reply is recovered inside nfs-rs using one fresh
sequence under the same operation deadline, with no backend requery loop.
These results do not certify whole-task source purge, physical pNFS DS, NFSv4.2,
shared task recovery budgets or whole-migration performance/RSS.

### Protected NFS source removal

`--contract purge` selects `direct::purge::real_nfs_source_purge_fault_contract`
and arms the actual REMOVE. The adjacent RPC helper also recognizes NFSv3
REMOVE/RMDIR procedures. For v3, provide the server's `mountport` in the URL;
the runner creates a second private relay for that service without changing
rpcbind, exports or firewall rules. `LAB_NFS_PURGE_BACKUP_DIR` must name the
owned persistent Local backup directory. Prepare and independently inspect the
source and backup before exact-prefix cleanup.

`direct::purge::real_nfs_protected_source_purge_contract` passed Linux v3/v4.1:
ordinary files and repeated absence, equal-length rewrite with restored mtime,
leaf and cached-parent replacement (using a separate UID cache namespace),
child-then-empty-directory removal, hidden nonempty children, broken symlinks,
readonly-parent refusal and endpoint-root refusal. Independent reads verified
six backup payloads and the literal link target, confirmed deletions, and every
refused source/replacement.

Both dialects passed flash, disconnect, silent loss, cancellation and a dropped
successful REMOVE reply. V4.1 flash/lost-reply replay completed; disconnect
returned Connectivity/Unknown in 322 ms, silent loss Timeout/Unknown in 15.0 s,
and cancellation Cancelled/Unknown in 252 ms. A sixth v4.1-only synthetic
BADSESSION reply returned uncertainty with zero new EXCHANGE_ID requests.
V3 conservatively returned Connectivity/Unknown for flash/disconnect (about
1 ms) and lost reply (142 ms), Timeout/Unknown in 5.0 s and cancellation in
253 ms. In the v3 lost-reply case the source was independently confirmed absent;
the original backup remained intact. In every uncertain case a later same-name
replacement was retained when purging the old observation. The relay confirms
actual operation triggers and matches the lost reply's XID.

These are storage-role checks, not whole-CLI/database/callback, server restart,
power-cut, v4.0/v4.2/pNFS or throughput/RSS acceptance. Unknown is not proof of
source retention; destination readiness must precede the first delete request.
The role's deadlines above do not establish the application's shared recovery
budget. NFS has no atomic compare-and-unlink here; concurrent source and ancestor
mutation must be excluded by the caller.

### Metadata-plan ACL request audit

`--contract metadata-plan --test-name <prebuilt-ignored-test>` reuses the same
owned-prefix relay for an external application's source-observation contract.
It audits the actual GETATTR/LOOKUP/READDIR attribute masks, verifies zero ACL
queries before the `acl_denied` phase, and rewrites two real successful GETACL
replies into ACCESS while preserving RPC identity, the real SEQUENCE response
and PUTFH result. The bounded RPC helper's optional payload and mask/reply codecs
have nine deterministic tests. This adds no storage role or SDK API.

With SDK fdc541c, the real Linux NFSv4.1 application contract audited 118 attribute
requests: zero implicit ACL requests, three explicit ACL requests, two denied
replies. Its object-target plan uses S3 capability projection; the real data target
is NFS. Source metadata failure still delivered the complete target payload and
returned PublishedDataMetadata with the typed ACL/PermissionDenied cause, retained
the source and refused source purge. A successful selected ACL survived snapshot
roundtrip and copying. Independent server reads verified all three source/target
payloads, completed permission modes and no transfer artifacts.

The same SDK also passed the five v3/six v4.1 source-purge fault regressions,
including the session-loss guard; original backups and later same-name entries
were protected, and the metadata-plan fixtures remained intact. Silent detection
remains about 5/15 seconds, cancellation about 252 ms. These results do not certify
an actual S3 destination, complete CLI/ClickHouse/callback, server restart,
v4.0/v4.2/pNFS, power-cut durability or whole-migration throughput/RSS.

## S3 Direct failed-data cleanup

`python3 tests/lab/run-direct-data-cleanup-local.py` verifies the existing
`FailedDataCleanup::RemoveOwned` policy against isolated RustFS. Sixty cases cover
never-versioned and versioned destinations, small native copies, 12 MiB multipart
writes, and nonempty slash-ended keys using streamed PUT. The parent independently
reads source bodies/versions, old destination versions and a sentinel. RustFS uses
one mutable null version for slash-ended keys even in the version-enabled fixture;
this is checked as observed, not reported as immutable version coverage.

Confirmed write receipts authorize cleanup after data verification fails. Immutable
versions are deleted by their exact reported ID; mutable slots require fresh size
and ETag checks. No-write refusals leave preexisting output intact. Lost write
responses and inferred matching content do not grant deletion authority. Default
Keep and metadata failures retain data. Uncertified NAS output remains unsupported.
The caller still excludes concurrent writers; mutable HEAD plus DELETE is not an
atomic conditional mutation.

Permission refusal, corrupt readback, persistent disconnect, silent timeout, lost
DELETE acknowledgment and cancellation preserve typed original/cleanup causes.
Unknown DELETE outcomes remain Unknown even when independent inspection proves the
object was removed. Cancellation waits for an actual target GET before signalling
and returns Cancelled while cleanup removes only confirmed owned output. No blind
retry is added. Request timeouts are explicitly 1/2 seconds; these tests do not
establish production-wide budgets, other vendors, power-loss guarantees, application
ClickHouse/callback behavior, or whole-migration performance. All six owned containers
and namespaces are removed on exit.

Architecture review: policy and failure cleanup authorization remain in the generic
transfer engine, while receipt ownership, version checks and protocol deletion live
in the S3 staged destination. Existing role methods and VerifyRequest cancellation
are extended; no public function/type or SDK dependency is added.

On Rust 1.98.1 the full CI scope passed. The initial `make ci` passed guards,
feature isolation and strict Clippy, then exhausted local disk during batched test
linking. The remaining workspace libraries, all 46 integration targets, test-enabled
example, doctests, examples, Local E2E and final fmt were rerun as 52 sequential
steps and passed. This is completed equivalent CI scope, not an uninterrupted
`make ci` run; ignored external fixtures remain ignored except the sixty cases
explicitly executed above.

## Direct publication version receipts

The existing `run-direct-native-local.py` matrix now runs thirteen real scenarios.
A version-enabled target preseeded with an identical old body is tested with a copy
request disconnected before forwarding, a committed copy with a lost reply, and a
successful copy whose version header the private proxy removes. Independent version
and body reads require the original target version and source to remain, exactly one
target version for the uncommitted request, and two for the committed cases. Direct
returns no created-version ID in all three cases. The original ten success/metadata/
network/cancellation/recovery cases remain; a lost acknowledged response also returns
no created-version ID even when independent inspection proves the new version exists.
Normal acknowledged writes still report their version, and no client payload GET is
introduced on quick paths. The explicit recovery attempts remain test retries.

A deterministic preexisting-body regression first returned preexisting-target as this
attempt's new version and failed; the corrected Direct contract passes all thirteen
Direct unit tests. The existing ambiguous multipart test now separately checks that
Direct keeps the completed body without inventing a receipt, while retaining the
unchanged Checkpointed expectation until that separate path is addressed. Complete
CI scope passes via guards, feature matrix, strict Clippy and 52 sequential workspace/
example/Local steps; final transfer-target strict Clippy checks the revised assertion.
These results certify the tested Direct RustFS path, not AtomicReplace/Checkpointed
publication identity, application history purge or other vendors. No SDK or public API
is added, and all owned containers are removed. Application ClickHouse/callback and
normal-path resource measurements are separate acceptance gates.

## S3 publication version evidence across policies

`run-direct-native-local.py --all-policies` reuses the existing private fixture for
Direct, AtomicReplace and Checkpointed. Thirty-three real cases passed: the original
thirteen Direct cases and ten each for the other policies. Non-Direct metadata
refusal and in-flight cancellation are not included in this version-proof gate;
their existing stage/error/budget semantics are separate work. Normal acknowledgments
report a version. A failed request against an identical old object, a committed copy
with a lost reply, and a successful reply with its version header removed report no
created-version ID across all policies. Independent reads verify source and old
versions, data/tags, exact version counts and no extra quick-path payload reads.
Reconciled network failures are captured in actual warning output with their original
Connectivity cause; test retries after faults remain explicit. Retrying the non-Direct
fixture requires its existing cleanup_for_policy and releasing the failure's stage
lease first, which the fixture now does.

`python3 tests/lab/run-checkpoint-version-local.py` uses five separate isolated
RustFS containers, generated 9 MiB payloads, the existing public checkpoint roles,
and independent boto3 inspection. Each initial transfer creates exactly one upload,
two parts and one completion; reconnecting creates no new upload or data part.

| Case | Recovered created-version evidence | Independent target / root result |
| --- | --- | --- |
| Saved successful write receipt | Original version retained | One body; source roots released after verification |
| Complete forwarded, successful response lost | None; observed pin retained | One body; source roots released after verification |
| Published pointer PUT denied after data completed | None from the saved Ready state | One body; source roots released after verification |
| Reconciled completion then identical-body replacement | Conflict | Both versions and original source root retained |
| Acknowledged completion then identical-body replacement | Conflict | Both versions and original source root retained |

All original/final body bytes and the sentinel are independently read; no deletion
markers or open uploads remain. Replaced cases deliberately retain the checkpoint
root as unresolved state. The fixture destroys only its own container after those
checks. It verifies target storage-role behavior with generated source bytes, not
an application migration, external source backend, ClickHouse/callback, vendor
certification, power-cut behavior or a whole-job network budget.

The private current checkpoint record is DMS3CP02, bounded to 4 KiB and preserving
both observed version and raw write receipt. Previous/future layouts and conflicting
receipt/pin values are rejected; no compatibility reader is added. Codec regression
first reproduced losing the observed pin, and the cross-policy regression first
reproduced returning a preexisting version as newly created. Backend library tests
passed 414 with two ignored; transfer library tests passed 329 with one ignored.
Saved-ack versus Ready-only recovery tests use a versioned fixture and verify the
original receipt or its absence as well as the independent read pin and no reupload.
These results do not authorize application historical source purge by themselves.

The complete CI scope passed on Rust 1.98.1: architecture/harness/feature guards,
workspace all-targets strict Clippy, and the 52 sequential workspace-library,
integration, test-enabled-example, doctest, example-build and Local E2E steps.
Strict checks first caught new rustdoc markup and a fixture function-size limit;
the final checks passed after correcting those test/documentation issues. Ignored
external environments remain ignored outside the explicitly executed matrices.
The existing sixty Direct failed-data cleanup cases were rerun and passed after
this change. Architecture review confirms that read pins, raw write receipts and
checkpoint serialization stay in the S3 backend; application readiness and callback
policy remain outside it. No public functions/types or SDK revisions were added.

### NFS metadata cancellation (2026-11-09)

The existing `run-nfs-direct-contract.py` relay accepts `--contract metadata-cancel`.
Use a prebuilt `nfs_mkdir_contract` test binary and an exclusively prepared
`/srv/nfs/v3:/ci/nightly-nfs-direct-*` or `/srv/nfs/v4:/ci/nightly-nfs-direct-*`
URL; v3 also needs its actual `mountport`. Preparation, independent inspection
and cleanup must remain inside that exact owned prefix. No export, server or
firewall changes are required. The contract uses `Metadata::apply`'s existing
cancellation token; it adds no public library function or type.

The default family is mode and the default operation tag is `setattr`. It runs
flash disconnect, persistent disconnect, silent loss, caller cancellation after
an observed real request, and lost-response recovery. Set
`LAB_NFS_DIRECT_ONLY=cancel` for a single cancellation case and
`LAB_NFS_METADATA_FAMILY=owner|time|acl` to select another family. NFSv4.1 ACL
uses `--operation-tag setacl` or `getacl` to interrupt its write or readback.
Each case copies a real nested payload first, keeps its Local source, and retries
only the requested metadata explicitly through a fresh direct connection.

The Linux VM 104 v3/v4.1 exports passed 16 cases: five mode faults per dialect,
one owner and one timestamp cancellation per dialect, plus v4.1 ACL SET and
readback cancellation. Every cancellation returned in less than one second
(0 ms at the fixture's timer resolution). Independent guest reads confirmed
all 16 nested payloads survived and mode/owner/nanosecond mtime matched after
explicit recovery. The interrupted ACL payload was the server's existing ACL;
this does not prove a changed ACL or arbitrary xattr survived a lost response.
Deterministic tests cover cancellation during all five writable mutation
families, no follow-up xattr, correct Metadata operation, and Unknown in-flight
outcome; the pre-cancel case performs no protocol operation.

These cases exercise the backend token, not a whole product job, callback,
ClickHouse cancellation, or cross-generation execution fencing. Cancellation
cannot retract a request already accepted by a server. The v4.1 session slot
uses the pinned SDK's existing fence-on-drop behavior; no SDK change is made.
Uncancelled silent loss still took about 15 seconds on v4.1 and about 5 seconds
on v3; it is not evidence of a universal three-second network-detection bound.
Raw logs and independent checks for this run are in
`/tmp/native-nfs-metadata-cancel-real/` on the development host.

Validation for this change covered the complete `make ci` scope in sequential
steps: architecture and harness guards, minimal-feature matrix, strict all-target
Clippy, workspace library/integration/example/doc tests, compilation of every
example, and the two Local E2E test targets. The first all-example link and the
Local runner's duplicate all-example build hit the shared cache disk limit.
Compilation then passed while releasing only each completed compile-only example
executable; the unchanged Local E2E tests passed separately. This is not a claim
that one unmodified `make ci` invocation completed. Existing `binrw` future
compatibility notes remain. The final architecture review kept cancellation and
NFS outcome classification together in the metadata adapter, reused its existing
token and failure mapping, and added neither product policy nor public API.
Normal whole-migration throughput/RSS is not certified by these backend tests.

### NFS bound-root cache isolation (2026-11-09)

`direct::root_cache::real_nfs_bound_roots_isolate_directory_cache_and_metadata`
in the prebuilt `nfs_mkdir_contract` binary requires an exclusively prepared
`LAB_NFS_DIRECT_URL` prefix. It creates only `cache-a/item/body` and
`cache-b/item/body` below that prefix, connects separate storage instances rooted
at each child, and writes different modes to the same relative directory `item`.
The parent-root lookup and independent VM reads must see mode 0711 for A, 0722
for B, and the distinct original payloads `prefix A` / `prefix B`.

Before the fix, both Linux NFSv3 and v4.1 changed A to 0722 while leaving B at
0755: the test fails and independent guest stat confirms the wrong-root mutation.
`attach_root` had changed the RPC root handle without updating the existing cache
root identifier, so relative paths from different bound prefixes could collide.
The fix updates both handles during binding through the existing cache-key helper,
as root refresh already does. It adds no public function/type, per-operation RPC,
cache-wide clearing, timer, retry, or application policy. Both real protocols now
pass with independent mode and payload checks. The exact-prefix runner cleans its
own roots; no export/service/firewall is changed. Red/green raw evidence is at
`/tmp/native-nfs-prefix-cache-real/` on the development host.

The final architecture review keeps RPC and cache namespace binding together in
`NFSStorage::attach_root`, preserving shared directory handles only for instances
with the same actual bound root and endpoint identity. No nfs-rs change is needed.
The prior application migration recovery failures under ordinary timestamps and
then fixed atime are retained as separate diagnostic evidence, not counted as
passing cancellation/recovery runs; complete application revalidation follows
with this exact dependency revision. This root-isolation check alone does not
certify whole-migration performance or all storage vendors.

This isolated fix passed the complete CI scope in 53 sequential steps, including
strict all-target Clippy, architecture/harness/minimal-feature guards, workspace
and doc tests, every example build, and the four Local E2E assertions. Examples
were released only after compiler completion to bound the shared build-cache
footprint; the Local tests reused that already-passed compilation scope. All 16
real metadata network/cancellation/recovery cases were rerun on the fixed root
binding and passed with independent payload/attribute checks. The two root
isolation cases use unmodified current filesystem timestamps and distinct data;
no atime relaxation or safety-check bypass is part of the production fix.
