use std::num::NonZeroUsize;

use data_mover::model::{ObservedEntry, StoragePath};
use data_mover::storage::{BackendConfig, LocalBackendConfig, Storage, connect_backend};
use data_mover::transfer::{
    ExpertDestinationRequest, ExpertDestinationSession, ExpertSourceRequest, ExpertSourceSession,
    TransferIdentity, TransferPolicy,
};
use tokio_util::sync::CancellationToken;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn local_storage(root: &std::path::Path) -> TestResult<Storage> {
    Ok(connect_backend(BackendConfig::Local(LocalBackendConfig {
        rename_context: None,
        read_chunk_bytes: None,
        write_chunk_bytes: None,
        root: root.to_path_buf(),
        read_concurrency: NonZeroUsize::new(2).ok_or("non-zero read concurrency")?,
        write_concurrency: NonZeroUsize::new(2).ok_or("non-zero write concurrency")?,
    }))
    .await?)
}

async fn observe(storage: &Storage, path: &str) -> TestResult<ObservedEntry> {
    let source = storage.read_source()?;
    let descriptor = source.describe(&StoragePath::new(path)?).await?;
    Ok(ObservedEntry::new(
        descriptor.path,
        descriptor.kind,
        descriptor.size,
        None,
        descriptor.source_identity,
    )?)
}

#[tokio::test]
async fn expert_source_hashes_the_whole_file_but_emits_only_after_durable_prefix() -> TestResult {
    let root = tempfile::tempdir()?;
    let payload = (0_usize..(256 * 1024 + 17))
        .map(|index| u8::try_from(index % 251).unwrap_or_else(|_| unreachable!()))
        .collect::<Vec<_>>();
    tokio::fs::write(root.path().join("payload.bin"), &payload).await?;
    let storage = local_storage(root.path()).await?;
    let observation = observe(&storage, "payload.bin").await?;
    let session = ExpertSourceSession::open(ExpertSourceRequest::new(
        storage,
        observation,
        CancellationToken::new(),
    ))
    .await?;
    let offer = session.offer();
    let durable_prefix = 64 * 1024_usize;
    let mut stream = session.stream_from(u64::try_from(durable_prefix)?)?;
    let mut emitted = Vec::new();
    while let Some(chunk) = stream.next_chunk().await? {
        assert!(chunk.len() <= offer.maximum_chunk_bytes);
        emitted.extend_from_slice(&chunk);
    }
    let evidence = stream.finish().await?;

    assert_eq!(emitted, payload[durable_prefix..]);
    assert_eq!(evidence.source_size, payload.len() as u64);
    assert_eq!(evidence.blake3, *blake3::hash(&payload).as_bytes());
    assert_eq!(evidence.identity_key, offer.identity_key);
    Ok(())
}

#[tokio::test]
async fn expert_source_and_destination_share_verified_publication_lifecycle() -> TestResult {
    let source_root = tempfile::tempdir()?;
    let destination_root = tempfile::tempdir()?;
    let payload = vec![0x5a; 256 * 1024 + 17];
    tokio::fs::write(source_root.path().join("payload.bin"), &payload).await?;
    let source_storage = local_storage(source_root.path()).await?;
    let destination_storage = local_storage(destination_root.path()).await?;
    let observation = observe(&source_storage, "payload.bin").await?;
    let identity = TransferIdentity::from_label("expert-e2e")?;
    let source = ExpertSourceSession::open(ExpertSourceRequest::new(
        source_storage,
        observation.clone(),
        CancellationToken::new(),
    ))
    .await?;
    let destination = ExpertDestinationSession::prepare(
        ExpertDestinationRequest::new(
            observation,
            source.offer(),
            destination_storage,
            StoragePath::new("published.bin")?,
            CancellationToken::new(),
        )
        .with_identity_override(identity)
        .with_transfer_policy(TransferPolicy::AtomicReplace),
    )
    .await?;
    let mut payload_stream = source.stream_from(destination.write_offset())?;
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let source_task = tokio::spawn(async move {
        while let Some(chunk) = payload_stream.next_chunk().await? {
            if tx.send(Ok(chunk)).await.is_err() {
                return Err("destination stopped consuming source payload".into());
            }
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(payload_stream.finish().await?)
    });
    let wire_stream: data_mover::storage::ByteStream =
        Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        }));

    let transferred = destination.write(wire_stream).await?;
    let source_evidence = source_task.await??;
    let outcome = transferred.complete(source_evidence).await?;

    assert_eq!(outcome.blake3, Some(*blake3::hash(&payload).as_bytes()));
    assert_eq!(
        tokio::fs::read(destination_root.path().join("published.bin")).await?,
        payload
    );
    Ok(())
}

#[tokio::test]
async fn expert_destination_checkpoints_only_multi_source_chunk_payloads() -> TestResult {
    let source_root = tempfile::tempdir()?;
    let destination_root = tempfile::tempdir()?;
    tokio::fs::write(
        source_root.path().join("large.bin"),
        vec![3; 256 * 1024 + 1],
    )
    .await?;
    tokio::fs::write(source_root.path().join("small.bin"), vec![4; 4 * 1024]).await?;
    let source_storage = local_storage(source_root.path()).await?;
    let destination_storage = local_storage(destination_root.path()).await?;

    let entry = observe(&source_storage, "large.bin").await?;
    let offer = ExpertSourceSession::open(
        ExpertSourceRequest::new(
            source_storage.clone(),
            entry.clone(),
            CancellationToken::new(),
        )
        .with_maximum_chunk_bytes(NonZeroUsize::new(64 * 1024).ok_or("chunk")?),
    )
    .await?
    .offer();
    let large = ExpertDestinationSession::prepare(
        ExpertDestinationRequest::new(
            entry,
            offer,
            destination_storage.clone(),
            StoragePath::new("large.bin")?,
            CancellationToken::new(),
        )
        .with_identity_override(TransferIdentity::from_label("expert-recoverable")?)
        .with_transfer_policy(TransferPolicy::Checkpointed),
    )
    .await?;
    assert!(large.recovery_enabled());
    large.discard().await?;

    let entry = observe(&source_storage, "small.bin").await?;
    let offer = ExpertSourceSession::open(
        ExpertSourceRequest::new(
            source_storage.clone(),
            entry.clone(),
            CancellationToken::new(),
        )
        .with_maximum_chunk_bytes(NonZeroUsize::new(64 * 1024).ok_or("chunk")?),
    )
    .await?
    .offer();
    let small = ExpertDestinationSession::prepare(
        ExpertDestinationRequest::new(
            entry,
            offer,
            destination_storage,
            StoragePath::new("small.bin")?,
            CancellationToken::new(),
        )
        .with_identity_override(TransferIdentity::from_label("expert-ephemeral")?)
        .with_transfer_policy(TransferPolicy::Checkpointed),
    )
    .await?;
    assert!(!small.recovery_enabled());
    small.discard().await?;
    Ok(())
}
