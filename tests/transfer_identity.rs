//! ADR-0006 C5 on real Local storage: the transfer identity is derived from the two endpoints and
//! paths, so independent connections — as a fresh process would make — name the same transfer, and
//! the ordinary entry and the expert destination half agree on it.

use std::num::NonZeroUsize;
use std::path::Path;

use data_mover::model::{ObservedEntry, SourceVersion, StoragePath};
use data_mover::storage::{BackendConfig, LocalBackendConfig, Storage, connect_backend};
use data_mover::transfer::{
    ExpertDestinationRequest, ExpertDestinationSession, ExpertSourceOffer, ExpertSourceRequest,
    ExpertSourceSession, TransferIdentity, TransferPhase, TransferPolicy, TransferRequest,
    transfer,
};
use tokio_util::sync::CancellationToken;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn local(root: &Path) -> TestResult<Storage> {
    Ok(connect_backend(BackendConfig::Local(LocalBackendConfig {
        rename_context: None,
        read_chunk_bytes: None,
        write_chunk_bytes: None,
        root: root.to_path_buf(),
        read_concurrency: NonZeroUsize::new(2).ok_or("non-zero")?,
        write_concurrency: NonZeroUsize::new(2).ok_or("non-zero")?,
    }))
    .await?)
}

async fn request(
    source: &Path,
    destination: &Path,
    final_path: &str,
) -> TestResult<TransferRequest> {
    Ok(TransferRequest::new(
        local(source).await?,
        StoragePath::new(final_path)?,
        local(destination).await?,
        CancellationToken::new(),
    ))
}

fn roots() -> TestResult<(tempfile::TempDir, tempfile::TempDir)> {
    let source = tempfile::tempdir()?;
    for path in [
        "in.bin",
        "out.bin",
        "other.bin",
        "derived.bin",
        "labelled.bin",
    ] {
        std::fs::write(source.path().join(path), b"payload")?;
    }
    Ok((source, tempfile::tempdir()?))
}

#[tokio::test]
async fn independent_connections_derive_one_identity() -> TestResult {
    let (source, destination) = roots()?;
    let first = request(source.path(), destination.path(), "out.bin").await?;
    let second = request(source.path(), destination.path(), "out.bin").await?;
    assert_eq!(first.identity(), second.identity());

    let source_storage = local(source.path()).await?;
    let destination_storage = local(destination.path()).await?;
    assert_eq!(
        first.identity(),
        TransferIdentity::derive(
            source_storage.identity(),
            &StoragePath::new("out.bin")?,
            &SourceVersion::Current,
            destination_storage.identity(),
            &StoragePath::new("out.bin")?,
        )
    );
    let elsewhere = request(source.path(), destination.path(), "other.bin").await?;
    assert_ne!(first.identity(), elsewhere.identity());
    Ok(())
}

/// A second root spelled through a symlink is the same endpoint: Local endpoints are realpaths.
#[cfg(unix)]
#[tokio::test]
async fn a_symlinked_spelling_of_a_root_derives_the_same_identity() -> TestResult {
    let (source, destination) = roots()?;
    let links = tempfile::tempdir()?;
    let linked = links.path().join("source");
    std::os::unix::fs::symlink(source.path(), &linked)?;
    assert_eq!(
        request(source.path(), destination.path(), "out.bin")
            .await?
            .identity(),
        request(&linked, destination.path(), "out.bin")
            .await?
            .identity()
    );
    Ok(())
}

#[tokio::test]
async fn the_outcome_reports_the_derived_identity_or_the_override() -> TestResult {
    let (source, destination) = roots()?;
    let derived = request(source.path(), destination.path(), "derived.bin").await?;
    let expected = derived.identity();
    assert_eq!(transfer(derived).await?.identity, expected);

    let label = TransferIdentity::from_label("caller-job-7")?;
    let overridden = request(source.path(), destination.path(), "labelled.bin")
        .await?
        .with_identity_override(label);
    assert_eq!(overridden.identity(), label);
    assert_eq!(transfer(overridden).await?.identity, label);
    assert_eq!(
        std::fs::read(destination.path().join("labelled.bin"))?,
        b"payload"
    );
    Ok(())
}

async fn observe(storage: &Storage, path: &str) -> TestResult<(ObservedEntry, ExpertSourceOffer)> {
    let descriptor = storage
        .read_source()?
        .describe(&StoragePath::new(path)?)
        .await?;
    let entry = ObservedEntry::new(
        descriptor.path,
        descriptor.kind,
        descriptor.size,
        None,
        descriptor.source_identity,
    )?;
    let source = ExpertSourceSession::open(
        ExpertSourceRequest::new(storage.clone(), entry.clone(), CancellationToken::new())
            .with_maximum_chunk_bytes(NonZeroUsize::new(64 * 1024).ok_or("chunk")?),
    )
    .await?;
    Ok((entry, source.offer()))
}

/// The expert destination half derives its identity from the observation it receives, so a remote
/// destination names the transfer without being told. Version evidence binds progress separately.
#[tokio::test]
async fn the_expert_destination_derives_the_same_identity_as_a_request() -> TestResult {
    let (source, destination) = roots()?;
    let (observation, offer) = observe(&local(source.path()).await?, "out.bin").await?;
    let session = ExpertDestinationSession::prepare(ExpertDestinationRequest::new(
        observation,
        offer,
        local(destination.path()).await?,
        StoragePath::new("out.bin")?,
        CancellationToken::new(),
    ))
    .await?;
    let identity = session.identity();
    session.discard().await?;
    assert_eq!(
        identity,
        request(source.path(), destination.path(), "out.bin")
            .await?
            .identity()
    );
    Ok(())
}

fn checkpointed_half(
    (observation, offer): (ObservedEntry, ExpertSourceOffer),
    destination: Storage,
) -> TestResult<ExpertDestinationRequest> {
    Ok(ExpertDestinationRequest::new(
        observation,
        offer,
        destination,
        StoragePath::new("out.bin")?,
        CancellationToken::new(),
    )
    .with_transfer_policy(TransferPolicy::Checkpointed))
}

/// Two concurrent transfers of the same pair share an identity and so a binding: while one holds
/// the destination file (the in-process lease, and Local's claim beside the file), the other is
/// refused at prepare before it writes anything, and the holder's stage is left intact.
#[tokio::test]
async fn a_concurrent_transfer_of_the_same_pair_is_refused() -> TestResult {
    let source = tempfile::tempdir()?;
    std::fs::write(source.path().join("in.bin"), vec![0x5a_u8; 1024 * 1024])?;
    let destination = tempfile::tempdir()?;
    let observation = observe(&local(source.path()).await?, "in.bin").await?;
    let held = ExpertDestinationSession::prepare(checkpointed_half(
        observation.clone(),
        local(destination.path()).await?,
    )?)
    .await?;
    let refused = ExpertDestinationSession::prepare(checkpointed_half(
        observation,
        local(destination.path()).await?,
    )?)
    .await;
    let Err(failure) = refused else {
        return Err("a second transfer of the same pair was admitted".into());
    };
    assert_eq!(failure.phase(), TransferPhase::Prepare, "{failure}");
    assert!(!failure.has_unpublished_stage());
    let artifact_suffixes = |root: &Path| -> TestResult<Vec<String>> {
        let mut suffixes = std::fs::read_dir(root)?
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<TestResult<Vec<_>>>()?
            .into_iter()
            .filter(|name| name.starts_with(".data-mover-"))
            .filter_map(|name| name.rsplit_once('.').map(|(_, suffix)| suffix.to_owned()))
            .collect::<Vec<_>>();
        suffixes.sort();
        Ok(suffixes)
    };
    // The holder's stage, pointer and claim are all still there.
    assert_eq!(
        artifact_suffixes(destination.path())?,
        ["claim", "pointer", "stage"]
    );
    held.discard().await?;
    assert_eq!(artifact_suffixes(destination.path())?, Vec::<String>::new());
    assert!(!destination.path().join("out.bin").exists());
    Ok(())
}

#[tokio::test]
async fn relative_paths_determine_identity_and_identity_overrides_still_win() -> TestResult {
    let (source, destination) = roots()?;
    let request = request(source.path(), destination.path(), "in.bin").await?;
    assert_eq!(request.final_path(), request.source_path());
    assert_eq!(
        request.identity(),
        TransferIdentity::derive(
            local(source.path()).await?.identity(),
            &StoragePath::new("in.bin")?,
            &SourceVersion::Current,
            local(destination.path()).await?.identity(),
            &StoragePath::new("in.bin")?,
        )
    );
    let expected = request.identity();
    assert_eq!(transfer(request.clone()).await?.identity, expected);
    assert_eq!(
        std::fs::read(destination.path().join("in.bin"))?,
        b"payload"
    );
    let label = TransferIdentity::from_label("explicit-root-copy")?;
    assert_eq!(request.with_identity_override(label).identity(), label);
    Ok(())
}
