//! The S3 source's copy baseline: the object's own `Last-Modified`, bound to the object read.

use bytes::Bytes;

use super::*;
use crate::model::{BackendKind, SourceVersion, StorageTimestamp, TimePrecision};
use crate::storage::backends::s3::tests::MemoryS3;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

const PATH: &str = "object";
const MODIFIED_SECS: i128 = 1_700_000_000;

async fn fixture(
    last_modified: Option<StorageTimestamp>,
) -> Result<(Arc<MemoryS3>, S3Metadata<MemoryS3>)> {
    let protocol = Arc::new(MemoryS3::default());
    protocol
        .objects
        .lock()
        .await
        .insert(PATH.to_owned(), Bytes::from_static(b"payload"));
    *protocol.last_modified.lock().await = last_modified;
    let identity = BackendIdentity::new(BackendKind::S3, "source")?;
    let metadata = S3Metadata::new(protocol.clone(), identity, S3TagSupport::Supported);
    Ok((protocol, metadata))
}

fn modified() -> Result<StorageTimestamp> {
    Ok(StorageTimestamp::new(
        MODIFIED_SECS * 1_000_000_000,
        TimePrecision::Seconds,
    )?)
}

async fn described(protocol: &MemoryS3, metadata: &S3Metadata<MemoryS3>) -> Result<SourceIdentity> {
    let facts = protocol.head(PATH).await.map_err(|_| "head failed")?;
    Ok(object_identity(
        &metadata.identity,
        &StoragePath::new(PATH)?,
        &facts,
    )?)
}

#[tokio::test]
async fn a_copy_carries_the_objects_last_modified_and_nothing_else() -> Result {
    let (protocol, metadata) = fixture(Some(modified()?)).await?;
    let plan = metadata
        .copied_metadata_observation_plan()
        .ok_or("S3 declares a copy baseline")?;
    let path = StoragePath::new(PATH)?;
    let observed = metadata
        .observe_bound(&path, &described(&protocol, &metadata).await?, plan)
        .await?;
    assert_eq!(
        observed.timestamps().value(),
        Some(&TimestampMetadata {
            accessed: None,
            modified: Some(modified()?),
            changed: None,
            created: None,
        })
    );
    assert_eq!(
        observed.ownership_mode(),
        &MetadataObservation::NotApplicable,
        "an object has no owner or mode: nothing to lose"
    );
    Ok(())
}

/// A server that sends no `Last-Modified` leaves the time unknown — never the time of the copy.
#[tokio::test]
async fn a_missing_last_modified_is_unknown_not_now() -> Result {
    let (protocol, metadata) = fixture(None).await?;
    let path = StoragePath::new(PATH)?;
    let observed = metadata
        .observe_bound(
            &path,
            &described(&protocol, &metadata).await?,
            ObservationPlan::default().with_timestamps(ObservationMode::Required),
        )
        .await?;
    assert_eq!(
        observed
            .timestamps()
            .value()
            .and_then(|value| value.modified),
        None
    );
    Ok(())
}

/// An object has a modification time but neither an access nor a creation time: the DSL's
/// `accessed` condition can never be satisfied, so the declaration must say so instead of
/// inheriting `Supported`.
#[tokio::test]
async fn objects_declare_only_last_modified() -> Result {
    use crate::model::{ObservationSupport, TimestampField};
    use crate::storage::Metadata as _;

    let (_, metadata) = fixture(None).await?;
    let capabilities = metadata.observation_capabilities();
    assert_eq!(
        capabilities.timestamp_field_support(TimestampField::Accessed),
        ObservationSupport::NotApplicable
    );
    assert_eq!(
        capabilities.timestamp_field_support(TimestampField::Changed),
        ObservationSupport::NotApplicable
    );
    assert_eq!(
        capabilities.timestamp_field_support(TimestampField::Created),
        ObservationSupport::NotApplicable
    );
    assert_eq!(
        capabilities.timestamp_field_support(TimestampField::Modified),
        ObservationSupport::Supported
    );
    Ok(())
}

/// The time comes from the object that was described: once it is replaced, its time is not put
/// on the bytes that were read.
#[tokio::test]
async fn a_replaced_object_is_a_conflict() -> Result {
    let (protocol, metadata) = fixture(Some(modified()?)).await?;
    let expected = described(&protocol, &metadata).await?;
    protocol
        .objects
        .lock()
        .await
        .insert(PATH.to_owned(), Bytes::from_static(b"replaced"));
    let path = StoragePath::new(PATH)?;
    let result = metadata
        .observe_bound(
            &path,
            &expected,
            ObservationPlan::default().with_timestamps(ObservationMode::Required),
        )
        .await;
    assert!(
        matches!(&result, Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Conflict),
        "{:?}",
        result.err()
    );
    Ok(())
}

/// ACLs and extended attributes asked of S3 are unreadable, so the copy reports them skipped
/// because of the source rather than silently absent.
#[tokio::test]
async fn acls_and_xattrs_asked_for_are_unreadable() -> Result {
    let (_, metadata) = fixture(Some(modified()?)).await?;
    let observed = metadata
        .observe(
            &StoragePath::new(PATH)?,
            ObservationPlan::default()
                .with_acl(ObservationMode::BestEffort)
                .with_xattrs(ObservationMode::BestEffort),
        )
        .await?;
    assert_eq!(observed.acl(), &MetadataObservation::Unsupported);
    assert_eq!(observed.xattrs(), &MetadataObservation::Unsupported);
    assert_eq!(observed.timestamps(), &MetadataObservation::NotRequested);
    Ok(())
}

/// Only an explicit read of the times costs a HEAD; `InlineOnly` has nothing inline to give.
#[tokio::test]
async fn times_cost_a_head_only_when_asked_for() -> Result {
    let (_, metadata) = fixture(Some(modified()?)).await?;
    let path = StoragePath::new(PATH)?;
    let asked = metadata
        .observe(
            &path,
            ObservationPlan::default().with_timestamps(ObservationMode::BestEffort),
        )
        .await?;
    assert_eq!(
        asked.timestamps().value().and_then(|value| value.modified),
        Some(modified()?)
    );
    let inline = metadata
        .observe(
            &path,
            ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly),
        )
        .await?;
    assert_eq!(inline.timestamps(), &MetadataObservation::Unsupported);
    Ok(())
}

/// An object deleted after it was described is not found — the copy fails for that, not for a
/// made-up time.
#[tokio::test]
async fn an_object_deleted_after_describe_is_not_found() -> Result {
    let (protocol, metadata) = fixture(Some(modified()?)).await?;
    let expected = described(&protocol, &metadata).await?;
    protocol.objects.lock().await.remove(PATH);
    let result = metadata
        .observe_bound(
            &StoragePath::new(PATH)?,
            &expected,
            ObservationPlan::default().with_timestamps(ObservationMode::Required),
        )
        .await;
    assert!(
        matches!(&result, Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::NotFound),
        "{:?}",
        result.err()
    );
    Ok(())
}

/// The copy baseline of a pinned version is that version's: its tags are asked for by version id,
/// and a newer current version does not make it a conflict.
#[tokio::test]
async fn a_pinned_version_is_observed_as_itself() -> Result {
    let (protocol, metadata) = fixture(Some(modified()?)).await?;
    protocol
        .put_version(PATH, "v1", Bytes::from_static(b"first"))
        .await;
    let expected = described(&protocol, &metadata).await?;
    protocol
        .put_version(PATH, "v2", Bytes::from_static(b"second"))
        .await;
    let plan = ObservationPlan::default().with_tags(ObservationMode::Required);
    let path = StoragePath::new(PATH)?;
    metadata
        .observe_copy_bound_version(&path, &expected, &SourceVersion::Id("v1".into()), plan)
        .await?;
    assert_eq!(
        *protocol.tag_versions.lock().await,
        vec![Some("v1".to_string())]
    );
    // Observing the current object instead finds it replaced.
    assert!(
        metadata
            .observe_bound(&path, &expected, plan)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn tag_entry_failures_keep_their_classification_in_best_effort_and_required_modes() -> Result
{
    use super::super::S3ProtocolFailure;
    let (protocol, metadata) = fixture(None).await?;
    protocol
        .put_version(PATH, "v1", Bytes::from_static(b"payload"))
        .await;
    let expected = described(&protocol, &metadata).await?;
    let path = StoragePath::new(PATH)?;
    for (class, transience) in [
        (FailureClass::PermissionDenied, Transience::Permanent),
        (FailureClass::Throttled, Transience::Transient),
        (FailureClass::Corruption, Transience::Unknown),
    ] {
        *protocol.tag_failure.lock().await = Some((
            "v1".into(),
            S3ProtocolFailure::entry(class, transience, "specific tag read failure"),
        ));
        let observed = metadata
            .observe_copy_bound_version(
                &path,
                &expected,
                &SourceVersion::Id("v1".into()),
                ObservationPlan::default().with_tags(ObservationMode::BestEffort),
            )
            .await?;
        assert_eq!(
            observed.observations.tags(),
            &MetadataObservation::Failed { class, transience }
        );
        let result = metadata
            .observe_copy_bound_version(
                &path,
                &expected,
                &SourceVersion::Id("v1".into()),
                ObservationPlan::default().with_tags(ObservationMode::Required),
            )
            .await;
        let Err(StorageRoleFailure::Entry(failure)) = result else {
            panic!("required tags must retain an entry-scoped failure");
        };
        assert_eq!(failure.class(), class);
        assert_eq!(failure.transience(), transience);
        assert_eq!(failure.diagnostic(), "specific tag read failure");
    }
    Ok(())
}

#[tokio::test]
async fn tag_session_failures_remain_terminal_even_for_best_effort_observations() -> Result {
    use super::super::S3ProtocolFailure;
    let (protocol, metadata) = fixture(None).await?;
    protocol
        .put_version(PATH, "v1", Bytes::from_static(b"payload"))
        .await;
    let expected = described(&protocol, &metadata).await?;
    let path = StoragePath::new(PATH)?;
    for (class, transience) in [
        (FailureClass::Connectivity, Transience::Transient),
        (FailureClass::Authentication, Transience::Permanent),
    ] {
        *protocol.tag_failure.lock().await = Some((
            "v1".into(),
            S3ProtocolFailure::session(class, transience, "specific tag session failure"),
        ));
        for mode in [ObservationMode::BestEffort, ObservationMode::Required] {
            let result = metadata
                .observe_copy_bound_version(
                    &path,
                    &expected,
                    &SourceVersion::Id("v1".into()),
                    ObservationPlan::default().with_tags(mode),
                )
                .await;
            let Err(StorageRoleFailure::Session(failure)) = result else {
                panic!("session failure must terminate the observation in {mode:?} mode");
            };
            assert_eq!(failure.class(), class);
            assert_eq!(failure.transience(), transience);
            assert_eq!(failure.diagnostic(), "specific tag session failure");
        }
    }
    Ok(())
}

#[tokio::test]
async fn updating_historical_tags_does_not_publish_or_change_the_current_version() -> Result {
    let protocol = Arc::new(MemoryS3::default());
    protocol
        .put_version(PATH, "old", Bytes::from_static(b"old payload"))
        .await;
    protocol
        .put_version(PATH, "current", Bytes::from_static(b"current payload"))
        .await;
    let current = vec![ObjectTag::new("generation", "current")?];
    protocol
        .put_tags(PATH, None, &current)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let metadata = S3Metadata::new(
        protocol.clone(),
        BackendIdentity::new(BackendKind::S3, "versions")?,
        S3TagSupport::Supported,
    );
    let changed = vec![ObjectTag::new("generation", "old changed")?];
    metadata
        .apply_to_version(
            &StoragePath::new(PATH)?,
            "old",
            MetadataMutation::Tags(changed.clone()),
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(
        protocol
            .get_tags(PATH, Some("old"))
            .await
            .map_err(|e| format!("{e:?}"))?,
        changed
    );
    assert_eq!(
        protocol
            .get_tags(PATH, None)
            .await
            .map_err(|e| format!("{e:?}"))?,
        current
    );
    assert_eq!(
        protocol.objects.lock().await.get(PATH),
        Some(&Bytes::from_static(b"current payload"))
    );
    assert_eq!(protocol.versions.lock().await.len(), 2);
    assert_eq!(*protocol.puts.lock().await, 0);
    assert_eq!(*protocol.native_copies.lock().await, 0);
    for version in ["", "missing"] {
        assert!(
            metadata
                .apply_to_version(
                    &StoragePath::new(PATH)?,
                    version,
                    MetadataMutation::Tags(Vec::new()),
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
    }
    assert_eq!(
        protocol
            .get_tags(PATH, None)
            .await
            .map_err(|e| format!("{e:?}"))?,
        current
    );
    Ok(())
}

#[tokio::test]
async fn readonly_change_time_is_refused_for_current_and_versioned_objects() -> Result {
    let stamp = modified()?;
    let (protocol, metadata) = fixture(Some(stamp)).await?;
    let path = StoragePath::new(PATH)?;
    let mutation = MetadataMutation::Timestamps(TimestampMetadata {
        accessed: None,
        modified: Some(stamp),
        changed: Some(stamp),
        created: None,
    });
    for result in [
        metadata
            .apply(&path, mutation.clone(), CancellationToken::new())
            .await,
        metadata
            .apply_to_version(&path, "old", mutation, CancellationToken::new())
            .await,
    ] {
        assert!(matches!(result, Err(StorageRoleFailure::Entry(error))
            if error.class() == FailureClass::Unsupported && error.transience() == Transience::Permanent));
    }
    assert!(protocol.head_versions.lock().await.is_empty());
    assert_eq!(*protocol.last_modified.lock().await, Some(stamp));
    Ok(())
}
