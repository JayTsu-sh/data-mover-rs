//! A fresh scan of the same inode may describe different bytes.
use std::path::Path;

use futures::SinkExt;

use super::*;
use crate::model::{FailureClass, Transience};
use crate::storage::StorageRoleFailure;
use crate::storage::backends::s3::{S3ProtocolFailure, tests::identity};
use crate::transfer::{
    ExpertDestinationRequest, ExpertDestinationSession, TransferFailure, TransferOutcome,
    TransferPolicy, TransferSide,
};

const MIB: usize = 1024 * 1024;
const SIZE: usize = 24 * MIB;
const FINAL: &str = "expert-rescan";

async fn open(root: &Path) -> TestResult<(ObservedEntry, ExpertSourceSession)> {
    let (storage, _, _) = local::test_traversal_storage(root, "expert-local")?;
    let observation = (*scanned(&storage, "source").await?).clone();
    let (source, _) = local::test_source_storage(root, "expert-local")?;
    let session = ExpertSourceSession::open(ExpertSourceRequest::new(
        source,
        observation.clone(),
        CancellationToken::new(),
    ))
    .await?;
    Ok((observation, session))
}

fn request(
    protocol: &Arc<MemoryS3>,
    entry: ObservedEntry,
    source: &ExpertSourceSession,
) -> TestResult<ExpertDestinationRequest> {
    Ok(ExpertDestinationRequest::new(
        entry,
        source.offer(),
        s3::connect_at_destination(protocol.clone(), identity(), (16 * MIB) as u64)?,
        StoragePath::new(FINAL)?,
        CancellationToken::new(),
    )
    .with_transfer_policy(TransferPolicy::Checkpointed))
}

async fn send(
    source: ExpertSourceSession,
    target: ExpertDestinationSession,
) -> Result<TransferOutcome, TransferFailure> {
    let mut payload = source.stream_from(target.write_offset())?;
    let (mut sender, receiver) = futures::channel::mpsc::channel(1);
    let pump = async move {
        while let Some(chunk) = payload.next_chunk().await? {
            if sender.send(Ok(chunk)).await.is_err() {
                break;
            }
        }
        drop(sender);
        payload.finish().await
    };
    let (written, evidence) = futures::join!(target.write(Box::pin(receiver)), pump);
    written?.complete(evidence?).await
}

#[tokio::test]
async fn expert_rescan_never_publishes_a_stale_multipart_prefix() -> TestResult {
    let root = tempfile::tempdir()?;
    let path = root.path().join("source");
    let protocol = Arc::new(MemoryS3::default());
    let previous = Bytes::from_static(b"previous");
    protocol
        .objects
        .lock()
        .await
        .insert(FINAL.into(), previous.clone());
    std::fs::write(&path, vec![1; SIZE])?;
    filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(1_700_000_000, 0))?;
    let (first, source) = open(root.path()).await?;
    let key = first.identity_key();
    let destination =
        ExpertDestinationSession::prepare(request(&protocol, first, &source)?).await?;
    *protocol.part_failure.lock().await = Some((
        3,
        S3ProtocolFailure::entry(
            FailureClass::PermissionDenied,
            Transience::Permanent,
            "interrupted",
        ),
    ));
    *protocol.part_failure_waits.lock().await = true;
    let failure = send(source, destination)
        .await
        .err()
        .ok_or("expected interruption")?;
    assert_eq!(failure.phase(), TransferPhase::Transfer);
    assert!(failure.has_recoverable_stage());
    drop(failure);
    assert_eq!(protocol.objects.lock().await.get(FINAL), Some(&previous));
    *protocol.part_failure.lock().await = None;

    // Unchanged source still uses both persisted 8 MiB parts.
    let (same, source) = open(root.path()).await?;
    refuse_incomplete_offers(&protocol, &same, &source).await?;
    let resumed = ExpertDestinationSession::prepare(request(&protocol, same, &source)?).await?;
    assert_eq!(resumed.write_offset(), 16 * MIB as u64);
    drop(resumed);

    let replacement = Bytes::from(vec![2; SIZE]);
    std::fs::write(&path, &replacement)?;
    filetime::set_file_mtime(&path, filetime::FileTime::from_unix_time(1_700_000_001, 0))?;
    let (fresh, source) = open(root.path()).await?;
    assert_eq!(key, fresh.identity_key());
    let retry = ExpertDestinationSession::prepare(request(&protocol, fresh, &source)?).await?;
    assert_eq!(retry.write_offset(), 0);
    assert_eq!(protocol.objects.lock().await.get(FINAL), Some(&previous));
    let outcome = send(source, retry).await?;
    assert_eq!(outcome.reused_bytes, 0);
    assert!(protocol.objects.lock().await.get(FINAL) == Some(&replacement));
    Ok(())
}

// A rejected offer must leave the previous object and resumable upload intact.
// The caller subsequently checks the exact saved offset with an unchanged offer.
async fn refuse_incomplete_offers(
    protocol: &Arc<MemoryS3>,
    same: &ObservedEntry,
    source: &ExpertSourceSession,
) -> TestResult {
    let before = protocol.objects.lock().await.clone();
    for version in [None, Some(Bytes::new())] {
        let mut offer = source.offer();
        offer.content_version = version;
        let request = ExpertDestinationRequest::new(
            same.clone(),
            offer,
            s3::connect_at_destination(protocol.clone(), identity(), (16 * MIB) as u64)?,
            StoragePath::new(FINAL)?,
            CancellationToken::new(),
        );
        let failure = ExpertDestinationSession::prepare(request)
            .await
            .err()
            .ok_or("missing version accepted")?;
        assert_eq!(failure.side(), TransferSide::Source);
        assert_eq!(failure.phase(), TransferPhase::Describe);
        let role = Error::source(&failure).and_then(|err| err.downcast_ref::<StorageRoleFailure>());
        assert!(
            matches!(role,Some(StorageRoleFailure::Entry(e)) if e.class()==FailureClass::Unsupported)
        );
        assert!(!failure.final_destination_changed());
        assert_eq!(*protocol.objects.lock().await, before);
    }
    Ok(())
}
