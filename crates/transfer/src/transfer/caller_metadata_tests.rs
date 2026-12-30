//! 数据发布与调用方元数据阶段分离时，不得重新观察源端元数据。

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

#[cfg(unix)]
use crate::metadata::{
    AclTarget, ApplicationFailureKind, MetadataPlan, MetadataPlanRequest, MetadataPolicies,
    MetadataPolicy, MetadataTarget, OwnershipTarget, TimestampTargetCapability, ValueTarget,
    compile_metadata_plan,
};
use crate::model::{
    EntryOperationFailure, FailureClass, MetadataObservations, ObservationMode, ObservationPlan,
    Operation, StoragePath, Transience,
};
#[cfg(unix)]
use crate::storage::Storage;
#[cfg(unix)]
use crate::storage::backends::local::test_destination_storage_with_role;
use crate::storage::backends::local::{test_destination_storage, test_source_storage};
use crate::storage::{Metadata, MetadataMutation, StorageBuilder, StorageRoleFailure};
#[cfg(unix)]
use crate::transfer::{MetadataFailurePolicy, PublicationDurability, TransferPhase};
use crate::transfer::{MetadataTransferMode, TransferPolicy, TransferRequest, transfer};

pub(super) enum SourceMetadata {
    Refuse(Arc<AtomicUsize>),
    #[cfg(unix)]
    Captured(MetadataObservations),
}

#[async_trait]
impl Metadata for SourceMetadata {
    fn copied_metadata_observation_plan(&self) -> Option<ObservationPlan> {
        Some(ObservationPlan::default().with_timestamps(ObservationMode::Required))
    }

    async fn observe(
        &self,
        path: &StoragePath,
        _: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        match self {
            #[cfg(unix)]
            Self::Captured(facts) => return Ok(facts.clone()),
            Self::Refuse(reads) => reads.fetch_add(1, Ordering::Relaxed),
        };
        Err(StorageRoleFailure::Entry(
            EntryOperationFailure::new(
                path.clone(),
                Operation::Metadata,
                FailureClass::PermissionDenied,
                Transience::Permanent,
                "source metadata refused",
            )
            .unwrap(),
        ))
    }

    async fn apply(
        &self,
        _: &StoragePath,
        _: MetadataMutation,
        _: CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        unreachable!("source metadata must never be written")
    }
}

#[tokio::test]
async fn caller_managed_copy_publishes_data_without_source_metadata_calls()
-> Result<(), Box<dyn std::error::Error>> {
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    let original = test_source_storage(source_root.path(), "caller-source")?.0;
    let reads = Arc::new(AtomicUsize::new(0));
    let source = StorageBuilder::new(original.identity().clone(), original.capabilities().clone())
        .read_source(original.read_source()?)
        .metadata(Arc::new(SourceMetadata::Refuse(Arc::clone(&reads))))
        .build()?;
    let target = test_destination_storage(target_root.path(), "caller-target")?;
    let policies = [TransferPolicy::AtomicReplace, TransferPolicy::Checkpointed]
        .into_iter()
        .chain(
            target
                .staged_destination()?
                .supports_direct()
                .then_some(TransferPolicy::Direct),
        );
    for policy in policies {
        let path = format!("file-{policy:?}");
        std::fs::write(source_root.path().join(&path), b"readable data")?;
        let outcome = transfer(
            TransferRequest::new(
                source.clone(),
                StoragePath::new(&path)?,
                target.clone(),
                CancellationToken::new(),
            )
            .with_transfer_policy(policy)
            .with_metadata_mode(MetadataTransferMode::CallerManaged),
        )
        .await?;
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert!(outcome.metadata.is_none());
        assert_eq!(
            std::fs::read(target_root.path().join(Path::new(&path)))?,
            b"readable data"
        );
        assert!(source_root.path().join(&path).exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(target_root.path().join(path))?
                    .permissions()
                    .mode()
                    & 0o077,
                0
            );
        }
    }
    Ok(())
}

#[cfg(unix)]
async fn source_with_partial_times(
    original: &Storage,
    path: &StoragePath,
    has_mtime: bool,
) -> Result<Storage, Box<dyn std::error::Error>> {
    use crate::model::{MetadataObservation, MetadataProvenance};
    let role = original.metadata()?;
    let mut facts = role
        .observe(
            path,
            role.copied_metadata_observation_plan()
                .ok_or("no baseline")?,
        )
        .await?;
    let times = *facts
        .timestamps()
        .value()
        .ok_or("missing local timestamps")?;
    let mut partial = times;
    partial.changed = None;
    partial.created = None;
    if has_mtime {
        partial.accessed = None;
    } else {
        partial.modified = None;
        assert!(partial.accessed.is_some());
    }
    facts.set_timestamps(MetadataObservation::Value {
        value: partial,
        provenance: MetadataProvenance::AdditionalCall,
    });
    let source = StorageBuilder::new(original.identity().clone(), original.capabilities().clone())
        .read_source(original.read_source()?)
        .metadata(Arc::new(SourceMetadata::Captured(facts)))
        .build()?;
    Ok(source)
}

#[cfg(unix)]
#[tokio::test]
async fn automatic_copy_requires_mtime_before_publication_and_preserves_it_when_present()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::model::MetadataFamily;
    use std::time::{Duration, UNIX_EPOCH};

    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    let from = source_root.path().join("file");
    let to = target_root.path().join("file");
    std::fs::write(&from, b"source")?;
    std::fs::write(&to, b"old")?;
    let modified = UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    std::fs::File::open(&from)?.set_modified(modified)?;
    let original = test_source_storage(source_root.path(), "partial-source")?.0;
    let target = test_destination_storage(target_root.path(), "partial-target")?;
    let path = StoragePath::new("file")?;
    for has_mtime in [false, true] {
        let source = source_with_partial_times(&original, &path, has_mtime).await?;
        let result = transfer(
            TransferRequest::new(
                source,
                path.clone(),
                target.clone(),
                CancellationToken::new(),
            )
            .with_transfer_policy(TransferPolicy::AtomicReplace),
        )
        .await;
        if has_mtime {
            result?;
            assert_eq!(std::fs::read(&to)?, b"source");
            assert_eq!(std::fs::metadata(&to)?.modified()?, modified);
        } else {
            let failure = result.err().ok_or("copy accepted a missing mtime")?;
            assert_eq!(failure.phase(), TransferPhase::Metadata);
            assert_eq!(
                failure
                    .metadata_refusal()
                    .ok_or("missing refusal")?
                    .family(),
                MetadataFamily::Timestamps
            );
            assert!(failure.published_data().is_none());
            assert!(!failure.final_destination_changed());
            assert_eq!(std::fs::read(&to)?, b"old");
            assert_eq!(std::fs::read_dir(target_root.path())?.count(), 1);
        }
        assert_eq!(std::fs::read(&from)?, b"source");
    }
    Ok(())
}

#[cfg(unix)]
fn spied_source(
    original: &Storage,
    reads: &Arc<AtomicUsize>,
) -> Result<Storage, Box<dyn std::error::Error>> {
    Ok(
        StorageBuilder::new(original.identity().clone(), original.capabilities().clone())
            .read_source(original.read_source()?)
            .metadata(Arc::new(SourceMetadata::Refuse(Arc::clone(reads))))
            .build()?,
    )
}

#[cfg(unix)]
async fn capture_xattrs(
    source: &Storage,
    path: &StoragePath,
) -> Result<Arc<MetadataPlan>, Box<dyn std::error::Error>> {
    let captured = source
        .metadata()?
        .observe(
            path,
            ObservationPlan::default().with_xattrs(ObservationMode::Required),
        )
        .await?;
    Ok(Arc::new(compile_metadata_plan(&MetadataPlanRequest {
        observations: &captured,
        target: MetadataTarget {
            acl: AclTarget::NotApplicable,
            xattrs: ValueTarget::Supported,
            tags: ValueTarget::NotApplicable,
            ownership_mode: OwnershipTarget::NotApplicable,
            timestamps: TimestampTargetCapability::NotApplicable,
        },
        policies: MetadataPolicies::default().with_xattrs(MetadataPolicy::RequireExact),
        principal_mapper: None,
    })?))
}

#[cfg(unix)]
#[tokio::test]
async fn a_shared_captured_plan_applies_values_without_any_later_source_metadata_request()
-> Result<(), Box<dyn std::error::Error>> {
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    let original = test_source_storage(source_root.path(), "captured-source")?.0;
    let reads = Arc::new(AtomicUsize::new(0));
    let source = spied_source(&original, &reads)?;
    let target = test_destination_storage(target_root.path(), "captured-target")?;
    for policy in [
        TransferPolicy::AtomicReplace,
        TransferPolicy::Checkpointed,
        TransferPolicy::Direct,
    ] {
        let name = format!("captured-{policy:?}");
        let path = StoragePath::new(&name)?;
        std::fs::write(source_root.path().join(&name), b"readable payload")?;
        xattr::set(
            source_root.path().join(&name),
            "user.captured-plan",
            b"captured value",
        )?;
        let plan = capture_xattrs(&original, &path).await?;
        let request = TransferRequest::new(
            source.clone(),
            path,
            target.clone(),
            CancellationToken::new(),
        )
        .with_transfer_policy(policy)
        .with_metadata_plan(Arc::clone(&plan));
        assert_eq!(Arc::strong_count(&plan), 2);
        let outcome = transfer(request.clone()).await?;
        assert!(outcome.metadata.is_some());
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&plan), 2);
        drop(request);
        assert_eq!(Arc::strong_count(&plan), 1);
        assert_eq!(
            std::fs::read(target_root.path().join(&name))?,
            b"readable payload"
        );
        assert_eq!(
            std::fs::metadata(target_root.path().join(&name))?
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "只有 xattr 的捕获计划也必须保持新建文件的私有权限"
        );
        assert_eq!(
            xattr::get(target_root.path().join(&name), "user.captured-plan")?.as_deref(),
            Some(b"captured value".as_slice())
        );
        assert_eq!(
            std::fs::read(source_root.path().join(&name))?,
            b"readable payload"
        );
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn an_explicit_metadata_mode_replaces_a_previously_supplied_plan()
-> Result<(), Box<dyn std::error::Error>> {
    for mode in [
        MetadataTransferMode::CallerManaged,
        MetadataTransferMode::Automatic,
    ] {
        let source_root = tempfile::tempdir()?;
        let target_root = tempfile::tempdir()?;
        std::fs::write(source_root.path().join("file"), b"payload")?;
        xattr::set(
            source_root.path().join("file"),
            "user.captured-plan",
            b"captured value",
        )?;
        let path = StoragePath::new("file")?;
        let original = test_source_storage(source_root.path(), "replaced-plan-source")?.0;
        let plan = capture_xattrs(&original, &path).await?;
        let reads = Arc::new(AtomicUsize::new(0));
        let request = TransferRequest::new(
            spied_source(&original, &reads)?,
            path,
            test_destination_storage(target_root.path(), "replaced-plan-target")?,
            CancellationToken::new(),
        )
        .with_transfer_policy(TransferPolicy::Direct)
        .with_metadata_plan(Arc::clone(&plan))
        .with_metadata_mode(mode);
        assert_eq!(Arc::strong_count(&plan), 1);
        let result = transfer(request).await;
        if mode == MetadataTransferMode::CallerManaged {
            assert!(result?.metadata.is_none());
            assert_eq!(reads.load(Ordering::Relaxed), 0);
            assert_eq!(std::fs::read(target_root.path().join("file"))?, b"payload");
            assert!(xattr::get(target_root.path().join("file"), "user.captured-plan")?.is_none());
        } else {
            let failure = result
                .err()
                .ok_or("automatic metadata refusal was ignored")?;
            assert!(failure.to_string().contains("source metadata refused"));
            assert_eq!(reads.load(Ordering::Relaxed), 1);
            assert!(!target_root.path().join("file").exists());
        }
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_captured_metadata_barrier_releases_the_plan_and_preserves_source_and_old_target()
-> Result<(), Box<dyn std::error::Error>> {
    for policy in [
        MetadataFailurePolicy::StopBeforePublication,
        MetadataFailurePolicy::PublishData,
    ] {
        assert_failed_metadata_barrier_preserves_target(policy).await?;
    }
    Ok(())
}

#[cfg(unix)]
async fn assert_failed_metadata_barrier_preserves_target(
    policy: MetadataFailurePolicy,
) -> Result<(), Box<dyn std::error::Error>> {
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    std::fs::write(source_root.path().join("file"), b"source payload")?;
    xattr::set(
        source_root.path().join("file"),
        "user.captured-plan",
        b"captured value",
    )?;
    std::fs::write(target_root.path().join("file"), b"old target")?;
    let original = test_source_storage(source_root.path(), "captured-failure-source")?.0;
    let path = StoragePath::new("file")?;
    let plan = capture_xattrs(&original, &path).await?;
    let reads = Arc::new(AtomicUsize::new(0));
    let (target, role) =
        test_destination_storage_with_role(target_root.path(), "captured-failure-target")?;
    role.fail_metadata_sync();
    let result = transfer(
        TransferRequest::new(
            spied_source(&original, &reads)?,
            path,
            target,
            CancellationToken::new(),
        )
        .with_transfer_policy(TransferPolicy::Checkpointed)
        .with_publication_durability(PublicationDurability::Required)
        .with_metadata_failure_policy(policy)
        .with_metadata_plan(Arc::clone(&plan)),
    )
    .await;
    let failure = result
        .err()
        .ok_or("metadata persistence failure was accepted")?;
    assert_eq!(failure.phase(), TransferPhase::Metadata);
    let metadata = failure
        .metadata_failure()
        .ok_or("missing metadata failure")?;
    assert_eq!(metadata.kind(), ApplicationFailureKind::BatchFailed);
    assert!(failure.published_data().is_none(), "{policy:?}");
    assert!(!failure.final_destination_changed(), "{policy:?}");
    assert_eq!(Arc::strong_count(&plan), 1);
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(
        std::fs::read(source_root.path().join("file"))?,
        b"source payload"
    );
    assert_eq!(
        std::fs::read(target_root.path().join("file"))?,
        b"old target"
    );
    failure.discard_stage().await?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn a_captured_plan_without_mode_preserves_existing_direct_permissions()
-> Result<(), Box<dyn std::error::Error>> {
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    std::fs::write(source_root.path().join("file"), b"new payload")?;
    std::fs::write(target_root.path().join("file"), b"old payload")?;
    std::fs::set_permissions(
        target_root.path().join("file"),
        std::fs::Permissions::from_mode(0o640),
    )?;
    let source = test_source_storage(source_root.path(), "captured-mode-source")?.0;
    let path = StoragePath::new("file")?;
    let plan = capture_xattrs(&source, &path).await?;
    transfer(
        TransferRequest::new(
            source,
            path,
            test_destination_storage(target_root.path(), "captured-mode-target")?,
            CancellationToken::new(),
        )
        .with_transfer_policy(TransferPolicy::Direct)
        .with_metadata_plan(plan),
    )
    .await?;
    assert_eq!(
        std::fs::metadata(target_root.path().join("file"))?
            .permissions()
            .mode()
            & 0o777,
        0o640
    );
    assert_eq!(
        std::fs::read(target_root.path().join("file"))?,
        b"new payload"
    );
    assert_eq!(
        std::fs::read(source_root.path().join("file"))?,
        b"new payload"
    );
    Ok(())
}
