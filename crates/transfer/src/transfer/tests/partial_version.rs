//! A stable handle and a copyable mtime do not identify a version of the bytes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::{
    interrupt_after_hash_checkpoint, test_destination_storage_with_role, test_source_storage,
};
use crate::metadata::RefusalCause;
use crate::model::{
    FailureClass, MetadataFamily, MetadataObservation, MetadataProvenance, Operation, StoragePath,
    StorageTimestamp, TimestampMetadata, Transience,
};
use crate::storage::artifacts::{ArtifactKind, artifact_name};
use crate::storage::backends::local::{source::LocalReadSource, staged::LocalStagedDestination};
use crate::storage::{
    ByteStream, ReadRequest, ReadSource, SourceDescriptor, Storage, StorageBuilder,
    StorageRoleFailure,
};
use crate::transfer::caller_metadata_tests::SourceMetadata;
use crate::transfer::{
    ReadBackVerification, TransferPhase, TransferPolicy, TransferRequest, TransferSide, transfer,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
const CHUNK: usize = 64 * 1024;
const NAME: &str = "final.bin";
const CHECKS: [ReadBackVerification; 2] = [
    ReadBackVerification::Enabled,
    ReadBackVerification::Disabled,
];

struct DescribedSource {
    inner: Arc<dyn ReadSource>,
    descriptor: SourceDescriptor,
}

#[async_trait]
impl ReadSource for DescribedSource {
    fn maximum_read_chunk_bytes(&self) -> usize {
        self.inner.maximum_read_chunk_bytes()
    }

    async fn describe(&self, path: &StoragePath) -> Result<SourceDescriptor, StorageRoleFailure> {
        assert_eq!(*path, self.descriptor.path);
        Ok(self.descriptor.clone())
    }

    async fn read(&self, request: ReadRequest) -> Result<ByteStream, StorageRoleFailure> {
        self.inner.read(request).await
    }
}

struct Interrupted {
    _source_root: TempDir,
    target_root: TempDir,
    source: Storage,
    reader: Arc<LocalReadSource>,
    destination: Arc<LocalStagedDestination>,
    target: Storage,
    original: SourceDescriptor,
    verification: ReadBackVerification,
    modified: SystemTime,
}

impl Interrupted {
    async fn new(verification: ReadBackVerification, delta: Duration) -> TestResult<Self> {
        let source_root = tempfile::tempdir()?;
        let target_root = tempfile::tempdir()?;
        let from = source_root.path().join(NAME);
        std::fs::write(&from, vec![0x73; 3 * CHUNK])?;
        std::fs::write(target_root.path().join(NAME), b"previous target")?;
        let modified = std::fs::metadata(&from)?.modified()? + delta;
        let (source, reader) = test_source_storage(source_root.path(), "partial-source")?;
        let (target, destination) =
            test_destination_storage_with_role(target_root.path(), "partial-target")?;
        destination.set_automatic_checkpoint_interval(CHUNK as u64);
        let original = reader.describe(&StoragePath::new(NAME)?).await?;
        let request = TransferRequest::new(
            source.clone(),
            original.path.clone(),
            target.clone(),
            CancellationToken::new(),
        )
        .with_read_back_verification(verification);
        interrupt_after_hash_checkpoint(request, &reader, target_root.path()).await?;
        std::fs::write(&from, vec![0xa5; 3 * CHUNK])?;
        std::fs::File::options()
            .write(true)
            .open(&from)?
            .set_modified(modified)?;
        Ok(Self {
            _source_root: source_root,
            target_root,
            source,
            reader,
            destination,
            target,
            original,
            verification,
            modified,
        })
    }

    async fn retry(
        &self,
        descriptor: SourceDescriptor,
        times: TimestampMetadata,
    ) -> TestResult<TransferRequest> {
        let role = self.source.metadata()?;
        let mut facts = role
            .observe(
                &descriptor.path,
                role.copied_metadata_observation_plan()
                    .ok_or("missing baseline")?,
            )
            .await?;
        facts.set_timestamps(MetadataObservation::Value {
            value: times,
            provenance: MetadataProvenance::AdditionalCall,
        });
        self.request(descriptor, SourceMetadata::Captured(facts))
    }

    fn request(
        &self,
        descriptor: SourceDescriptor,
        metadata: SourceMetadata,
    ) -> TestResult<TransferRequest> {
        let source = StorageBuilder::new(
            self.source.identity().clone(),
            self.source.capabilities().clone(),
        )
        .read_source(Arc::new(DescribedSource {
            inner: self.source.read_source()?,
            descriptor,
        }))
        .metadata(Arc::new(metadata))
        .build()?;
        Ok(TransferRequest::new(
            source,
            self.original.path.clone(),
            self.target.clone(),
            CancellationToken::new(),
        )
        .with_read_back_verification(self.verification))
    }

    async fn weak_request(&self, version: Option<Bytes>) -> TestResult<TransferRequest> {
        let mut descriptor = self.reader.describe(&self.original.path).await?;
        descriptor.content_version = version;
        let mut times = descriptor.inline_timestamps.ok_or("missing times")?;
        times.accessed = None;
        times.created = None;
        times.changed = None;
        descriptor.inline_timestamps = Some(times);
        self.retry(descriptor, times).await
    }

    async fn assert_rejected(&self, request: TransferRequest, class: FailureClass) -> TestResult {
        let pointer = self
            .target_root
            .path()
            .join(artifact_name(NAME, ArtifactKind::Pointer));
        let before = std::fs::read(&pointer)?;
        let reads = self.reader.read_call_count();
        let writes = self.destination.write_completion_count();
        let failure = transfer(request).await.err().ok_or("reused stale data")?;
        assert_eq!(failure.phase(), TransferPhase::Describe);
        assert_eq!(failure.side(), TransferSide::Source);
        let role = std::error::Error::source(&failure)
            .and_then(|cause| cause.downcast_ref::<StorageRoleFailure>());
        assert!(matches!(role, Some(StorageRoleFailure::Entry(error))
            if error.operation() == Operation::Observe && error.class() == class
            && error.transience() == Transience::Permanent));
        assert_eq!(self.reader.read_call_count(), reads);
        assert_eq!(self.destination.write_completion_count(), writes);
        assert_eq!(std::fs::read(&pointer)?, before);
        assert_eq!(
            std::fs::read(self.target_root.path().join(NAME))?,
            b"previous target"
        );
        Ok(())
    }

    async fn assert_restart(&self, retry: TransferRequest) -> TestResult {
        let outcome = transfer(
            retry
                .clone()
                .with_transfer_policy(TransferPolicy::AtomicReplace),
        )
        .await?;
        assert_eq!(outcome.reused_bytes, 0);
        let to = self.target_root.path().join(NAME);
        assert_eq!(std::fs::read(&to)?, vec![0xa5; 3 * CHUNK]);
        assert_eq!(std::fs::metadata(&to)?.modified()?, self.modified);
        assert_eq!(std::fs::read_dir(self.target_root.path())?.count(), 1);
        let reads = self.reader.read_call_count();
        let writes = self.destination.write_completion_count();
        let rejected = transfer(retry)
            .await
            .err()
            .ok_or("accepted an unversioned source")?;
        assert_eq!(rejected.phase(), TransferPhase::Describe);
        assert_eq!(self.reader.read_call_count(), reads);
        assert_eq!(self.destination.write_completion_count(), writes);
        assert_eq!(std::fs::read_dir(self.target_root.path())?.count(), 1);
        Ok(())
    }
}

#[tokio::test]
async fn missing_content_version_preserves_checkpoint_and_final_until_explicit_restart()
-> TestResult {
    for verification in CHECKS {
        for delta in [Duration::ZERO, Duration::from_secs(1)] {
            let fixture = Interrupted::new(verification, delta).await?;
            for interval in [CHUNK, 4 * CHUNK] {
                fixture
                    .destination
                    .set_automatic_checkpoint_interval(interval as u64);
                for version in [None, Some(Bytes::new())] {
                    let retry = fixture.weak_request(version).await?;
                    fixture
                        .assert_rejected(retry, FailureClass::Unsupported)
                        .await?;
                }
            }
            fixture
                .assert_restart(fixture.weak_request(None).await?)
                .await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn bound_stat_change_refuses_old_prefix_even_with_nonempty_version() -> TestResult {
    for verification in CHECKS {
        let fixture = Interrupted::new(verification, Duration::ZERO).await?;
        for change_mtime in [false, true] {
            let mut descriptor = fixture.original.clone();
            let times = descriptor
                .inline_timestamps
                .as_mut()
                .ok_or("missing original times")?;
            times.accessed = None;
            let mut later = *times;
            let field = if change_mtime {
                &mut later.modified
            } else {
                &mut later.changed
            };
            let before = field.ok_or("missing original evidence")?;
            *field = Some(StorageTimestamp::new(
                before.unix_nanos() + 1_000_000_000,
                before.precision(),
            )?);
            let retry = fixture.retry(descriptor, later).await?;
            fixture
                .assert_rejected(retry, FailureClass::Conflict)
                .await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn metadata_failure_precedes_missing_recovery_evidence() -> TestResult {
    let fixture = Interrupted::new(ReadBackVerification::Enabled, Duration::ZERO).await?;
    let mut descriptor = fixture.original.clone();
    descriptor.content_version = None;
    let observations = Arc::new(AtomicUsize::new(0));
    let request = fixture.request(
        descriptor,
        SourceMetadata::Refuse(Arc::clone(&observations)),
    )?;
    let failure = transfer(request)
        .await
        .err()
        .ok_or("ignored metadata failure")?;
    assert_eq!(observations.load(Ordering::Relaxed), 1);
    assert_eq!(failure.phase(), TransferPhase::Metadata);
    assert_eq!(failure.side(), TransferSide::Source);
    Ok(())
}

#[tokio::test]
async fn missing_mtime_refusal_precedes_changed_ctime() -> TestResult {
    for verification in CHECKS {
        let fixture = Interrupted::new(verification, Duration::ZERO).await?;
        let mut descriptor = fixture.original.clone();
        let times = descriptor
            .inline_timestamps
            .as_mut()
            .ok_or("missing original times")?;
        times.accessed = None;
        let mut later = *times;
        let before = later.changed.ok_or("missing original ctime")?;
        later.modified = None;
        later.changed = Some(StorageTimestamp::new(
            before.unix_nanos() + 1_000_000_000,
            before.precision(),
        )?);
        let retry = fixture.retry(descriptor, later).await?;
        let pointer = fixture
            .target_root
            .path()
            .join(artifact_name(NAME, ArtifactKind::Pointer));
        let checkpoint = std::fs::read(&pointer)?;
        let failure = transfer(retry).await.err().ok_or("unexpected success")?;
        assert_eq!(failure.phase(), TransferPhase::Metadata);
        assert_eq!(failure.side(), TransferSide::Source);
        let refusal = failure.metadata_refusal().ok_or("lost metadata refusal")?;
        assert_eq!(refusal.family(), MetadataFamily::Timestamps);
        assert_eq!(
            refusal.cause(),
            RefusalCause::SourceObservationFailed {
                class: FailureClass::Protocol,
                transience: Transience::Permanent,
            }
        );
        assert!(!failure.final_destination_changed());
        assert_eq!(std::fs::read(&pointer)?, checkpoint);
        assert_eq!(
            std::fs::read(fixture.target_root.path().join(NAME))?,
            b"previous target"
        );
    }
    Ok(())
}
