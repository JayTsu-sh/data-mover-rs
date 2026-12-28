//! A stable handle and a copyable mtime do not identify a version of the bytes.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::{
    interrupt_after_hash_checkpoint, test_destination_storage_with_role, test_source_storage,
};
use crate::model::{FailureClass, Operation, StoragePath, Transience};
use crate::storage::artifacts::{ArtifactKind, artifact_name};
use crate::storage::{
    ByteStream, ReadRequest, ReadSource, SourceDescriptor, StorageBuilder, StorageRoleFailure,
};
use crate::transfer::caller_metadata_tests::source_with_partial_times;
use crate::transfer::{
    ReadBackVerification, TransferPhase, TransferPolicy, TransferRequest, TransferSide, transfer,
};

struct PartialSource {
    inner: Arc<dyn ReadSource>,
    version: Option<Bytes>,
}

#[async_trait]
impl ReadSource for PartialSource {
    fn maximum_read_chunk_bytes(&self) -> usize {
        self.inner.maximum_read_chunk_bytes()
    }

    async fn describe(&self, path: &StoragePath) -> Result<SourceDescriptor, StorageRoleFailure> {
        let mut descriptor = self.inner.describe(path).await?;
        descriptor.content_version = self.version.clone();
        if let Some(times) = &mut descriptor.inline_timestamps {
            times.accessed = None;
            times.changed = None;
            times.created = None;
        }
        Ok(descriptor)
    }

    async fn read(&self, request: ReadRequest) -> Result<ByteStream, StorageRoleFailure> {
        self.inner.read(request).await
    }
}

#[tokio::test]
async fn missing_content_version_preserves_checkpoint_and_final_until_explicit_restart()
-> Result<(), Box<dyn std::error::Error>> {
    for verification in [
        ReadBackVerification::Enabled,
        ReadBackVerification::Disabled,
    ] {
        check_interrupted_copy(verification, Duration::ZERO, None).await?;
        check_interrupted_copy(verification, Duration::from_secs(1), Some(Bytes::new())).await?;
    }
    Ok(())
}

async fn check_interrupted_copy(
    verification: ReadBackVerification,
    mtime_delta: Duration,
    version: Option<Bytes>,
) -> Result<(), Box<dyn std::error::Error>> {
    const CHUNK: usize = 64 * 1024;
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    let path = StoragePath::new("final.bin")?;
    let from = source_root.path().join("final.bin");
    let to = target_root.path().join("final.bin");
    std::fs::write(&from, vec![0x73; 3 * CHUNK])?;
    std::fs::write(&to, b"previous target")?;
    let mtime = std::fs::metadata(&from)?.modified()?;
    let (source, reader) = test_source_storage(source_root.path(), "partial-source")?;
    let (target, destination_role) =
        test_destination_storage_with_role(target_root.path(), "partial-target")?;
    destination_role.set_automatic_checkpoint_interval(CHUNK as u64);
    let request = |storage| {
        TransferRequest::new(
            storage,
            path.clone(),
            target.clone(),
            CancellationToken::new(),
        )
        .with_read_back_verification(verification)
    };
    interrupt_after_hash_checkpoint(request(source.clone()), &reader, target_root.path()).await?;
    let pointer = target_root
        .path()
        .join(artifact_name("final.bin", ArtifactKind::Pointer));
    let before = std::fs::read(&pointer)?;
    let writes_before = destination_role.write_completion_count();
    let replacement = vec![0xa5; 3 * CHUNK];
    std::fs::write(&from, &replacement)?;
    let file = std::fs::File::options().write(true).open(&from)?;
    let modified = mtime + mtime_delta;
    // A retry below the current creation threshold can still discover old hash state.
    if !mtime_delta.is_zero() {
        destination_role.set_automatic_checkpoint_interval(4 * CHUNK as u64);
    }
    file.set_modified(modified)?;
    let partial = source_with_partial_times(&source, &path, true).await?;
    let weak = StorageBuilder::new(source.identity().clone(), source.capabilities().clone())
        .read_source(Arc::new(PartialSource {
            inner: source.read_source()?,
            version,
        }))
        .metadata(partial.metadata()?)
        .build()?;
    let retry = request(weak);
    let reads_before = reader.read_call_count();
    let failure = transfer(retry.clone())
        .await
        .err()
        .ok_or("reused unversioned data")?;
    assert_eq!(failure.phase(), TransferPhase::Describe);
    assert_eq!(failure.side(), TransferSide::Source);
    let role = std::error::Error::source(&failure)
        .and_then(|cause| cause.downcast_ref::<StorageRoleFailure>());
    assert!(matches!(role, Some(StorageRoleFailure::Entry(error))
                if error.operation() == Operation::Observe && error.class() == FailureClass::Unsupported
                && error.transience() == Transience::Permanent));
    assert_eq!(reader.read_call_count(), reads_before);
    assert_eq!(std::fs::read(&pointer)?, before);
    assert_eq!(std::fs::read(&to)?, b"previous target");
    assert_eq!(destination_role.write_completion_count(), writes_before);
    let outcome = transfer(
        retry
            .clone()
            .with_transfer_policy(TransferPolicy::AtomicReplace),
    )
    .await?;
    assert_eq!(outcome.reused_bytes, 0);
    assert_eq!(std::fs::read(&to)?, replacement);
    assert_eq!(std::fs::metadata(&to)?.modified()?, modified);
    assert!(!pointer.exists());

    // With no prior pointer, the same source must not seed an unsafe checkpoint either.
    let reads_before = reader.read_call_count();
    let writes_before = destination_role.write_completion_count();
    let rejected = transfer(retry)
        .await
        .err()
        .ok_or("accepted an unversioned source")?;
    assert_eq!(rejected.phase(), TransferPhase::Describe);
    assert_eq!(reader.read_call_count(), reads_before);
    assert_eq!(destination_role.write_completion_count(), writes_before);
    assert_eq!(std::fs::read_dir(target_root.path())?.count(), 1);
    Ok(())
}
