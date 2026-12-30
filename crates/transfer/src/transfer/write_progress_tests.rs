use std::{
    error::Error,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};

use bytes::Bytes;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::model::{
    EntryKind, FailureClass, IdentityStrength, ObservedEntry, Operation, SourceIdentity,
    StoragePath, Transience,
};
use crate::storage::artifacts::{ArtifactKind, artifact_name};
use crate::storage::backends::local::{test_destination_storage, test_source_storage};
use crate::storage::backends::s3::{
    S3Protocol, connect, connect_at_destination,
    tests::{MemoryS3, endpoint_of},
};
use crate::storage::{
    SourceQosStats, Storage, StorageRoleFailure, WriteProgress, WriteProgressObserver,
};
use crate::transfer::{
    ExpertDestinationRequest, ExpertDestinationSession, ExpertSourceEvidence, TransferFailure,
    TransferPolicy, TransferRequest, transfer,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Events = Arc<Mutex<Vec<WriteProgress>>>;

fn observation(storage: &Storage, size: u64) -> TestResult<ObservedEntry> {
    Ok(ObservedEntry::new(
        StoragePath::new("source")?,
        EntryKind::File,
        Some(size),
        None,
        SourceIdentity::new(
            storage.identity().clone(),
            IdentityStrength::PathScoped,
            b"source",
        )?,
    )?)
}

fn observer(events: &Events, wake: Option<Arc<Notify>>) -> WriteProgressObserver {
    let events = Arc::clone(events);
    WriteProgressObserver::new(move |event| {
        events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(event);
        if matches!(event, WriteProgress::Confirmed { .. })
            && let Some(wake) = &wake
        {
            wake.notify_one();
        }
    })
}

fn evidence(observed: &ObservedEntry, payload: &[u8]) -> ExpertSourceEvidence {
    ExpertSourceEvidence {
        source_size: payload.len() as u64,
        identity_key: observed.identity_key(),
        blake3: *blake3::hash(payload).as_bytes(),
        source_qos: SourceQosStats::default(),
    }
}

#[tokio::test]
async fn local_notifies_before_input_finishes_and_distinguishes_checkpoints() -> TestResult {
    for policy in [TransferPolicy::Checkpointed, TransferPolicy::AtomicReplace] {
        let root = tempfile::tempdir()?;
        let destination = test_destination_storage(root.path(), "progress")?;
        let observed = observation(&destination, 12)?;
        let evidence = evidence(&observed, b"abcdefghijkl");
        let events = Events::default();
        let wake = Arc::new(Notify::new());
        let session = ExpertDestinationSession::prepare(
            ExpertDestinationRequest::generated(
                observed,
                3,
                destination,
                StoragePath::new("final")?,
                CancellationToken::new(),
            )
            .with_transfer_policy(policy)
            .with_write_observer(observer(&events, Some(wake.clone()))),
        )
        .await?;
        // The second input chunk cannot be supplied until the first write is confirmed.
        // A callback emitted only after the whole stream would deadlock and fail this timeout.
        let input = futures::stream::unfold((0_usize, wake), |(index, wake)| async move {
            if index == 4 {
                return None;
            }
            if index == 1 {
                wake.notified().await;
            }
            let bytes = Bytes::copy_from_slice(&b"abcdefghijkl"[index * 3..index * 3 + 3]);
            Some((Ok(bytes), (index + 1, wake)))
        });
        tokio::time::timeout(Duration::from_secs(10), session.write(Box::pin(input)))
            .await??
            .complete(evidence)
            .await?;
        let events = events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut confirmed: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                WriteProgress::Confirmed { offset, bytes } => Some((*offset, *bytes)),
                WriteProgress::Checkpoint { .. } | WriteProgress::Published { .. } => None,
            })
            .collect();
        confirmed.sort_unstable();
        assert_eq!(confirmed, vec![(0, 3), (3, 3), (6, 3), (9, 3)]);
        assert_eq!(
            events.contains(&WriteProgress::Checkpoint { durable_prefix: 12 }),
            policy == TransferPolicy::Checkpointed
        );
        assert_eq!(std::fs::read(root.path().join("final"))?, b"abcdefghijkl");
    }
    Ok(())
}

#[tokio::test]
async fn s3_single_put_reports_nothing_while_only_buffered() -> TestResult {
    let protocol = Arc::new(MemoryS3::default());
    let storage = connect(protocol.clone(), endpoint_of(&protocol), None)?;
    let observed = observation(&storage, 12)?;
    let evidence = evidence(&observed, b"abcdefghijkl");
    let events = Events::default();
    let session = ExpertDestinationSession::prepare(
        ExpertDestinationRequest::generated(
            observed,
            12,
            storage,
            StoragePath::new("final")?,
            CancellationToken::new(),
        )
        .with_write_observer(observer(&events, None)),
    )
    .await?;
    let input = futures::stream::once(async { Ok(Bytes::from_static(b"abcdefghijkl")) });
    let written = session.write(Box::pin(input)).await?;
    assert!(
        events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    );
    written.complete(evidence).await?;
    assert_eq!(
        *events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![WriteProgress::Confirmed {
            offset: 0,
            bytes: 12
        }]
    );
    assert_eq!(
        protocol.objects.lock().await.get("final"),
        Some(&Bytes::from_static(b"abcdefghijkl"))
    );
    Ok(())
}

#[tokio::test]
async fn s3_multipart_reports_parts_before_publication() -> TestResult {
    // The production threshold deliberately keeps a 9 MiB multipart upload uncheckpointed.
    // The smaller existing test seam exercises real pointer persistence without a 65 MiB body.
    for interval in [64 * 1024 * 1024, 8 * 1024 * 1024] {
        multipart_progress(interval).await?;
    }
    Ok(())
}

async fn multipart_progress(checkpoint_interval: u64) -> TestResult {
    let protocol = Arc::new(MemoryS3::default());
    let storage = connect_at_destination(
        protocol.clone(),
        endpoint_of(&protocol),
        checkpoint_interval,
    )?;
    let payload = Bytes::from(vec![7; 9 * 1024 * 1024]);
    let recoverable = payload.len() as u64 > checkpoint_interval;
    let observed = observation(&storage, payload.len() as u64)?;
    let evidence = evidence(&observed, &payload);
    let events = Events::default();
    let session = ExpertDestinationSession::prepare(
        ExpertDestinationRequest::generated(
            observed,
            1024 * 1024,
            storage,
            StoragePath::new("final")?,
            CancellationToken::new(),
        )
        .with_write_observer(observer(&events, None)),
    )
    .await?;
    assert_eq!(session.recovery_enabled(), recoverable);
    let input = futures::stream::iter(
        payload
            .chunks(1024 * 1024)
            .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
            .collect::<Vec<_>>(),
    );
    let written = session.write(Box::pin(input)).await?;
    assert!(!protocol.objects.lock().await.contains_key("final"));
    let events_before = events
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert!(events_before.contains(&WriteProgress::Confirmed {
        offset: 0,
        bytes: 8 * 1024 * 1024
    }));
    assert!(events_before.contains(&WriteProgress::Confirmed {
        offset: 8 * 1024 * 1024,
        bytes: 1024 * 1024
    }));
    assert_eq!(
        events_before.contains(&WriteProgress::Checkpoint {
            durable_prefix: 9 * 1024 * 1024
        }),
        recoverable
    );
    if !recoverable {
        assert!(
            !events_before
                .iter()
                .any(|event| matches!(event, WriteProgress::Checkpoint { .. }))
        );
    }
    // A checkpoint is backed by the persisted upload pointer and acknowledged parts; confirmed
    // bytes without the pointer are useful progress but cannot promise fresh-process recovery.
    assert_eq!(
        protocol
            .objects
            .lock()
            .await
            .contains_key(&artifact_name("final", ArtifactKind::Upload)),
        recoverable
    );
    let uploads = protocol
        .list_uploads("final")
        .await
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(uploads.len(), 1);
    let mut parts = protocol
        .list_parts("final", &uploads[0])
        .await
        .map_err(|e| format!("{e:?}"))?;
    parts.sort_unstable_by_key(|part| part.number);
    assert_eq!(
        parts
            .iter()
            .map(|part| (part.number, part.size))
            .collect::<Vec<_>>(),
        [(1, 8 * 1024 * 1024), (2, 1024 * 1024)]
    );
    written.complete(evidence).await?;
    assert_eq!(protocol.objects.lock().await.get("final"), Some(&payload));
    Ok(())
}

#[tokio::test]
async fn cancellation_wakes_a_pending_expert_input() -> TestResult {
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("final"), b"old")?;
    let destination = test_destination_storage(root.path(), "pending-cancel")?;
    let cancel = CancellationToken::new();
    let session = ExpertDestinationSession::prepare(
        ExpertDestinationRequest::generated(
            observation(&destination, 12)?,
            3,
            destination,
            StoragePath::new("final")?,
            cancel.clone(),
        )
        .with_transfer_policy(TransferPolicy::AtomicReplace),
    )
    .await?;
    let polled = Arc::new(Notify::new());
    let signal = Arc::clone(&polled);
    let input = futures::stream::poll_fn(move |_| {
        signal.notify_one();
        Poll::Pending
    });
    let writing = tokio::spawn(session.write(Box::pin(input)));
    tokio::time::timeout(Duration::from_secs(2), polled.notified())
        .await
        .map_err(|_| "expert input was never polled")?;
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(2), writing)
        .await
        .map_err(|_| "pending expert input did not cancel")??;
    let Err(failure) = result else {
        return Err("cancelled input was accepted".into());
    };
    assert_write_cancellation(&failure)?;
    let failure = failure
        .cleanup_for_policy(TransferPolicy::AtomicReplace)
        .await;
    assert!(failure.cleanup_failure().is_none());
    assert_eq!(std::fs::read(root.path().join("final"))?, b"old");
    assert_eq!(std::fs::read_dir(root.path())?.count(), 1);
    Ok(())
}

fn assert_write_cancellation(failure: &TransferFailure) -> TestResult {
    let cause = failure
        .source()
        .and_then(|cause| cause.downcast_ref::<StorageRoleFailure>())
        .ok_or("typed cancellation lost")?;
    let StorageRoleFailure::Entry(cause) = cause else {
        return Err("unexpected cancellation scope".into());
    };
    assert_eq!(cause.class(), FailureClass::Cancelled);
    assert_eq!(cause.operation(), Operation::Write);
    assert_eq!(cause.transience(), Transience::Transient);
    Ok(())
}

#[tokio::test]
async fn ordinary_transfer_reports_confirmed_destination_writes() -> TestResult {
    let source_root = tempfile::tempdir()?;
    let destination_root = tempfile::tempdir()?;
    let payload = b"progress evidence";
    tokio::fs::write(source_root.path().join("source"), payload).await?;
    let (source, _) = test_source_storage(source_root.path(), "ordinary-progress-source")?;
    let destination =
        test_destination_storage(destination_root.path(), "ordinary-progress-target")?;
    for policy in [TransferPolicy::Direct, TransferPolicy::Checkpointed] {
        let events = Events::default();
        transfer(
            TransferRequest::new(
                source.clone(),
                StoragePath::new("source")?,
                destination.clone(),
                CancellationToken::new(),
            )
            .with_transfer_policy(policy)
            .with_write_observer(observer(&events, None)),
        )
        .await?;
        assert_eq!(
            tokio::fs::read(destination_root.path().join("source")).await?,
            payload
        );
        let observed = events.lock().map_err(|error| error.to_string())?;
        assert_eq!(
            observed.last(),
            Some(&WriteProgress::Published {
                newly_written_bytes: payload.len() as u64,
            })
        );
        assert_eq!(
            observed.iter().find_map(|event| match *event {
                WriteProgress::Confirmed { offset: 0, bytes } => Some(bytes),
                _ => None,
            }),
            Some(payload.len() as u64)
        );
    }
    Ok(())
}
