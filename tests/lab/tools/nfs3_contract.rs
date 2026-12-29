use std::error::Error;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use data_mover::model::{
    AclEncoding, EntryKind, FailureClass, MetadataFamily, MetadataObservation, ObservationMode,
    ObservationPlan, ObservationSupport, OwnershipMode, StoragePath, Transience,
};
use data_mover::storage::{
    BackendConfig, ByteStream, DeleteTreeOutcome, DeleteTreeRequest, DestinationPrepareRequest,
    FinalDestination, MetadataMutation, NfsBackendConfig, PrepareFact, PrepareRequest,
    PublishRequest, ResumeMode, Storage, StorageRoleFailure, VerifyRequest, connect_backend,
    delete_tree,
};
use data_mover::transfer::{
    ReadBackVerification, SourceQosGroup, SourceQosPolicy, TransferIdentity, TransferPolicy,
    TransferRequest, transfer,
};
use data_mover::traversal::{
    StorageTraversalSource, TraversalItem, TraversalOutcome, TraversalRequest, TraversalSource,
};
use futures::stream;
use tokio_util::sync::CancellationToken;

type ContractResult<T = ()> = Result<T, Box<dyn Error>>;

#[allow(dead_code)]
#[path = "../../../examples/support/copy.rs"]
mod copy_support;

#[derive(Debug, Parser)]
#[command(about = "Run an ArchitectureReady NFS dialect contract against two real roots")]
struct Args {
    #[arg(long, value_enum, default_value_t = ContractDialect::Nfs3)]
    dialect: ContractDialect,
    #[arg(long)]
    source: String,
    #[arg(long)]
    destination: String,
    #[arg(long, requires = "seed_root")]
    seed_mount: Option<String>,
    #[arg(long, requires = "seed_mount")]
    seed_root: Option<String>,
    #[arg(long, requires = "stale_go_file")]
    stale_ready_file: Option<PathBuf>,
    #[arg(long, requires = "stale_ready_file")]
    stale_go_file: Option<PathBuf>,
    /// Require the real share to return nfs-rs `Unsupported` from SETACL.
    #[arg(long)]
    expect_setacl_unsupported: bool,
    /// Require delete/recreate to produce a distinct server-side file identity.
    #[arg(long)]
    require_stale_identity_change: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum ContractDialect {
    Nfs3,
    Nfs40,
    Nfs41,
}

async fn validate_stale_retry(
    source: &Storage,
    ready: Option<&Path>,
    go: Option<&Path>,
) -> ContractResult {
    let (Some(ready), Some(go)) = (ready, go) else {
        return Ok(());
    };
    let metadata = source.metadata()?;
    let stale_path = path("stale/fixture.bin")?;
    metadata
        .observe(
            &stale_path,
            ObservationPlan::default().with_ownership_mode(ObservationMode::InlineOnly),
        )
        .await?;
    tokio::fs::write(ready, b"ready\n").await?;
    for _ in 0..3_000 {
        if tokio::fs::try_exists(go).await? {
            metadata
                .apply(
                    &stale_path,
                    MetadataMutation::NumericOwnership(OwnershipMode {
                        uid: 0,
                        gid: 0,
                        mode: 0o644,
                    }),
                    CancellationToken::new(),
                )
                .await?;
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err("stale-handle mutation barrier timed out".into())
}

fn path(value: &str) -> ContractResult<StoragePath> {
    Ok(StoragePath::new(value)?)
}

fn nonzero(value: usize) -> ContractResult<NonZeroUsize> {
    NonZeroUsize::new(value)
        .ok_or_else(|| std::io::Error::other("contract bound must be nonzero").into())
}

async fn probe_nfs4_acl(
    mount: &dyn nfs_rs::Mount,
    file: &str,
    expect_setacl_unsupported: bool,
) -> ContractResult {
    let object = mount.lookup_path(file.as_bytes()).await?;
    let acl = mount.getacl(object.fh.clone()).await?;
    eprintln!("nfs-rs GETACL returned {} ACE(s)", acl.aces.len());
    match mount.setacl(object.fh, &acl).await {
        Err(nfs_rs::NfsError::Unsupported(detail)) if expect_setacl_unsupported => {
            eprintln!("nfs-rs SETACL returned Unsupported: {detail}");
            Ok(())
        }
        Ok(()) if !expect_setacl_unsupported => {
            let fresh = mount.lookup_path(file.as_bytes()).await?;
            let read_back = mount.getacl(fresh.fh).await?;
            assert_acl_round_trip(&acl, &read_back)?;
            eprintln!("nfs-rs SETACL succeeded; GETACL read-back matched");
            Ok(())
        }
        Err(error) => Err(format!("unexpected nfs-rs SETACL result: {error:?}").into()),
        Ok(()) => Err("nfs-rs SETACL succeeded but Unsupported was required".into()),
    }
}

fn assert_acl_round_trip<T: PartialEq>(expected: &T, actual: &T) -> ContractResult {
    if expected != actual {
        return Err("NFSv4 ACL read-back differed after successful SETACL".into());
    }
    Ok(())
}

async fn seed_nfs4_fixture(
    mount_url: &str,
    root: &str,
    expect_setacl_unsupported: bool,
) -> ContractResult {
    eprintln!("contract stage: mount fixture export");
    let mount = nfs_rs::parse_url_and_mount(mount_url).await?;
    eprintln!("contract stage: seed isolated fixture root");
    let mut prefix = String::new();
    for component in root.trim_matches('/').split('/') {
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(component);
        if mount.lookup_path(prefix.as_bytes()).await.is_err() {
            mount.mkdir_path(prefix.as_bytes(), 0o700).await?;
        }
    }
    for relative in ["dir", "stale"] {
        let directory = format!("{root}/{relative}");
        if mount.lookup_path(directory.as_bytes()).await.is_err() {
            mount.mkdir_path(directory.as_bytes(), 0o700).await?;
        }
    }
    for (relative, payload) in [
        (
            "fixture.bin",
            b"architecture-ready-nfs40-fixture".as_slice(),
        ),
        ("dir/nested.bin", b"nested".as_slice()),
        ("stale/fixture.bin", b"stale-handle-fixture".as_slice()),
    ] {
        let file = format!("{root}/{relative}");
        let _ = mount.remove_path(file.as_bytes()).await;
        let created = mount.create_path(file.as_bytes(), Some(0o600)).await?;
        let outcome = mount
            .write(created.fh.clone(), 0, Bytes::copy_from_slice(payload))
            .await?;
        if usize::try_from(outcome.count)? != payload.len() {
            return Err("NFSv4.0 fixture write was short".into());
        }
        mount
            .commit_write_batch(
                created.fh.clone(),
                0,
                outcome.count,
                std::slice::from_ref(&outcome),
            )
            .await?;
        mount.close(created.fh).await?;
    }
    let cancellation_file = format!("{root}/cancellation.bin");
    let _ = mount.remove_path(cancellation_file.as_bytes()).await;
    let created = mount
        .create_path(cancellation_file.as_bytes(), Some(0o600))
        .await?;
    let chunk = Bytes::from(vec![0x5a; 64 * 1024]);
    let mut outcomes = Vec::with_capacity(8);
    for index in 0..8_u64 {
        let offset = index * chunk.len() as u64;
        let outcome = mount
            .write(created.fh.clone(), offset, chunk.clone())
            .await?;
        if usize::try_from(outcome.count)? != chunk.len() {
            return Err("NFSv4.0 cancellation fixture write was short".into());
        }
        outcomes.push(outcome);
    }
    let fixture_size = 8 * u32::try_from(chunk.len())?;
    mount
        .commit_write_batch(created.fh.clone(), 0, fixture_size, &outcomes)
        .await?;
    mount.close(created.fh).await?;
    let link = format!("{root}/fixture.link");
    let _ = mount.remove_path(link.as_bytes()).await;
    mount.symlink_path(b"fixture.bin", link.as_bytes()).await?;
    eprintln!("contract stage: probe raw nfs-rs ACL operations");
    probe_nfs4_acl(
        mount.as_ref(),
        &format!("{root}/fixture.bin"),
        expect_setacl_unsupported,
    )
    .await?;
    mount.umount().await?;
    eprintln!("contract stage: fixture ready");
    Ok(())
}

async fn validate_nfs4_stale_retry(
    source: &Storage,
    mount_url: &str,
    root: &str,
    require_identity_change: bool,
) -> ContractResult {
    let metadata = source.metadata()?;
    let stale = path("stale/fixture.bin")?;
    metadata
        .observe(
            &stale,
            ObservationPlan::default().with_ownership_mode(ObservationMode::InlineOnly),
        )
        .await?;

    let mount = nfs_rs::parse_url_and_mount(mount_url).await?;
    let native = format!("{root}/stale/fixture.bin");
    let old = mount.lookup_path(native.as_bytes()).await?;
    mount.remove_path(native.as_bytes()).await?;
    let replacement = mount.create_path(native.as_bytes(), Some(0o600)).await?;
    let payload = Bytes::from_static(b"stale-handle-fixture");
    let outcome = mount.write(replacement.fh.clone(), 0, payload).await?;
    mount
        .commit_write_batch(
            replacement.fh.clone(),
            0,
            outcome.count,
            std::slice::from_ref(&outcome),
        )
        .await?;
    mount.close(replacement.fh).await?;
    let fresh = mount.lookup_path(native.as_bytes()).await?;
    if old.attr.as_ref().map(|attr| attr.fileid) == fresh.attr.as_ref().map(|attr| attr.fileid) {
        if require_identity_change {
            return Err("NFS stale fixture did not replace the file identity".into());
        }
        eprintln!("NFS server reused fileid; stale-handle evidence is inconclusive");
    }
    mount.umount().await?;

    metadata
        .apply(
            &stale,
            MetadataMutation::NumericOwnership(OwnershipMode {
                uid: 0,
                gid: 0,
                mode: 0o644,
            }),
            CancellationToken::new(),
        )
        .await?;
    Ok(())
}

async fn connect_nfs(url: &str, ensure_dir: bool) -> ContractResult<Storage> {
    Ok(connect_backend(BackendConfig::Nfs(NfsBackendConfig {
        transfer_concurrency: None,
        url: url.to_owned(),
        block_size: Some(64 * 1024),
        ensure_dir,
    }))
    .await?)
}

async fn connect_destination(url: &str) -> ContractResult<Storage> {
    connect_nfs(url, true).await
}

fn validate_fixture_metadata(
    kind: EntryKind,
    expected_acl: Option<AclEncoding>,
    xattr_support: ObservationSupport,
    acl: &MetadataObservation<data_mover::model::AclMetadata>,
    xattrs: &MetadataObservation<Vec<data_mover::model::ExtendedAttribute>>,
) -> ContractResult {
    if kind == EntryKind::Symlink {
        // NFS never follows a link to observe the target's optional metadata.
        if matches!(
            acl,
            MetadataObservation::NotApplicable | MetadataObservation::Unsupported
        ) && matches!(
            xattrs,
            MetadataObservation::NotApplicable | MetadataObservation::Unsupported
        ) {
            return Ok(());
        }
        return Err(format!("unexpected NFS symlink metadata: {acl:?}, {xattrs:?}").into());
    }
    let acl_matches = match (expected_acl, acl) {
        (None, MetadataObservation::Unsupported) => true,
        (Some(expected), MetadataObservation::Value { value, .. }) => value.encoding() == expected,
        _ => false,
    };
    if !acl_matches {
        return Err(format!("NFS ACL observation did not match {expected_acl:?}: {acl:?}").into());
    }
    if !matches!(
        (xattr_support, xattrs),
        (
            ObservationSupport::Unsupported,
            MetadataObservation::Unsupported
        ) | (
            ObservationSupport::Supported,
            MetadataObservation::Value { .. }
        )
    ) {
        return Err(
            format!("NFS xattr observation did not match {xattr_support:?}: {xattrs:?}").into(),
        );
    }
    Ok(())
}

async fn validate_traversal(source: &Storage, dialect: ContractDialect) -> ContractResult {
    let mut traversal_completed = Vec::new();
    let traversal = StorageTraversalSource::new(source)?;
    let capabilities = source.metadata()?.observation_capabilities();
    let acl_support = capabilities.support(MetadataFamily::Acl);
    let xattr_support = capabilities.support(MetadataFamily::Xattrs);
    eprintln!("traversal {dialect:?}: ACL={acl_support:?}, xattrs={xattr_support:?}");
    let expected_acl = match dialect {
        ContractDialect::Nfs3 if acl_support == ObservationSupport::Unsupported => None,
        ContractDialect::Nfs3 => Some(AclEncoding::Posix),
        ContractDialect::Nfs40 | ContractDialect::Nfs41 => Some(AclEncoding::NfsV4),
    };
    let mut session = traversal.traverse(
        TraversalRequest::new(StoragePath::root())
            .max_inflight_operations(nonzero(4)?)
            .observation_plan(
                ObservationPlan::default()
                    .with_acl(ObservationMode::BestEffort)
                    .with_xattrs(ObservationMode::BestEffort)
                    .with_ownership_mode(ObservationMode::InlineOnly)
                    .with_timestamps(ObservationMode::InlineOnly),
            )
            .cancel(CancellationToken::new()),
    );
    let mut saw_fixture = false;
    let mut saw_link = false;
    while let Some(item) = session.next_item(&mut traversal_completed).await {
        // Directory events are ordering evidence, not entries.
        if matches!(item, TraversalItem::DirectoryListed(_)) {
            continue;
        }
        let TraversalItem::Entry(entry) = item else {
            return Err(format!("fixture traversal returned a failure: {item:?}").into());
        };
        saw_fixture |= entry.path().as_str() == "fixture.bin";
        saw_link |= entry.path().as_str() == "fixture.link" && entry.symlink_target().is_some();
        validate_fixture_metadata(
            entry.kind(),
            expected_acl,
            xattr_support,
            entry.metadata().acl(),
            entry.metadata().xattrs(),
        )
        .map_err(|error| format!("{}: {error}", entry.path().as_str()))?;
    }
    assert!(matches!(
        session.finish().await?,
        TraversalOutcome::Completed(_)
    ));
    assert!(
        saw_fixture && saw_link,
        "expected file and symlink in traversal: saw_fixture={saw_fixture}, saw_link={saw_link}"
    );
    Ok(())
}

fn assert_acl_set_result<T>(
    result: Result<T, StorageRoleFailure>,
    expect_unsupported: bool,
) -> ContractResult {
    match (result, expect_unsupported) {
        (Err(StorageRoleFailure::Entry(error)), true)
            if error.class() == FailureClass::Unsupported
                && error.transience() == Transience::Permanent =>
        {
            Ok(())
        }
        (Ok(_), false) => Ok(()),
        (Ok(_), true) => Err("NFSv4 SETACL succeeded but Unsupported was required".into()),
        (Err(error), _) => Err(format!("unexpected NFSv4 ACL result: {error:?}").into()),
    }
}

async fn read_fixture_acl(source: &Storage) -> ContractResult<data_mover::model::AclMetadata> {
    let observed = source
        .metadata()?
        .observe(
            &path("fixture.bin")?,
            ObservationPlan::default().with_acl(ObservationMode::Required),
        )
        .await;
    match observed {
        Ok(observations) => match observations.acl() {
            MetadataObservation::Value { value, .. } => Ok(value.clone()),
            other => Err(format!("unexpected GETACL observation: {other:?}").into()),
        },
        Err(error) => Err(format!("unexpected GETACL failure: {error:?}").into()),
    }
}

async fn validate_acl(
    source: &Storage,
    source_url: &str,
    dialect: ContractDialect,
    expect_setacl_unsupported: bool,
) -> ContractResult {
    if dialect == ContractDialect::Nfs3 {
        return Ok(());
    }
    let acl_to_set = read_fixture_acl(source).await?;
    assert_acl_set_result(
        source
            .metadata()?
            .apply(
                &path("fixture.bin")?,
                MetadataMutation::Acl(acl_to_set.clone()),
                CancellationToken::new(),
            )
            .await,
        expect_setacl_unsupported,
    )?;
    if !expect_setacl_unsupported {
        let fresh = connect_nfs(source_url, false).await?;
        assert_acl_round_trip(&acl_to_set, &read_fixture_acl(&fresh).await?)?;
        eprintln!("production SETACL succeeded; fresh-connection GETACL read-back matched");
    }
    Ok(())
}

async fn validate_streaming_copy(source: &Storage, destination: &Storage) -> ContractResult {
    let outcome = transfer(
        TransferRequest::new(
            source.clone(),
            path("fixture.bin")?,
            destination.clone(),
            CancellationToken::new(),
        )
        .with_identity_override(TransferIdentity::from_label("nfs3-contract-stream-copy")?)
        .with_source_qos(SourceQosGroup::new(SourceQosPolicy::new(
            Some((1024 * 1024, 1024 * 1024, Duration::ZERO)),
            64 * 1024,
            Some((100, 100, Duration::ZERO)),
        )?)),
    )
    .await?;
    assert!(outcome.transferred_bytes > 0);
    assert_eq!(
        outcome.source_qos.client_streamed_shaped_bytes,
        outcome.transferred_bytes
    );
    assert!(outcome.source_qos.source_read_operations > 0);
    Ok(())
}

fn assert_cancelled_session_result(result: Result<(), StorageRoleFailure>) -> ContractResult {
    match result {
        Ok(()) => Ok(()),
        Err(StorageRoleFailure::Session(failure))
            if failure.class() == FailureClass::Connectivity =>
        {
            eprintln!("cancelled source session requires a fresh connection");
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

async fn validate_cancel_and_restart(
    source: &Storage,
    destination: &Storage,
    source_url: &str,
    destination_url: &str,
) -> ContractResult<(Storage, Storage)> {
    let source_path = path("cancellation.bin")?;
    let original = copy_support::observe(source, &source_path).await?;
    let cancel = CancellationToken::new();
    let request = TransferRequest::new(
        source.clone(),
        path("cancellation.bin")?,
        destination.clone(),
        cancel.clone(),
    )
    .with_identity_override(TransferIdentity::from_label("nfs-contract-cancel")?)
    .with_source_qos(SourceQosGroup::new(SourceQosPolicy::new(
        Some((64 * 1024, 64 * 1024, Duration::ZERO)),
        64 * 1024,
        None,
    )?));
    let task = tokio::spawn(transfer(request));
    tokio::time::sleep(Duration::from_millis(250)).await;
    cancel.cancel();
    let result = task.await?;
    let Err(failure) = result else {
        return Err("in-flight cancellation unexpectedly succeeded".into());
    };
    // 512 KiB is below the automatic checkpoint interval (ADR-0001): the cancelled attempt keeps
    // its unpublished stage for an explicit discard, but has no checkpoint to resume from.
    if !failure.has_unpublished_stage() || failure.has_recoverable_stage() {
        return Err("in-flight cancellation did not keep exactly an unpublished stage".into());
    }
    failure.discard_stage().await?;

    // Cancellation may fence NFSv4.1 slots whose remote outcome is unknown.
    // A lost session is not an entry's protocol failure; unrelated errors still fail.
    assert_cancelled_session_result(
        source
            .read_source()?
            .describe(&source_path)
            .await
            .map(|_| ()),
    )?;
    // Restart is a new attempt, not replay on a potentially fenced old session.
    let source = connect_nfs(source_url, false).await?;
    let destination = connect_nfs(destination_url, true).await?;
    let reconnected = copy_support::observe(&source, &source_path).await?;
    if original.encode_snapshot() != reconnected.encode_snapshot() {
        return Err("cancellation source changed across reconnect".into());
    }
    let outcome = transfer(
        TransferRequest::new(
            source.clone(),
            path("cancellation.bin")?,
            destination.clone(),
            CancellationToken::new(),
        )
        .with_identity_override(TransferIdentity::from_label("nfs-contract-restart")?)
        .with_transfer_policy(TransferPolicy::Checkpointed),
    )
    .await?;
    if outcome.transferred_bytes != 8 * 64 * 1024 {
        return Err("restart upload did not publish the complete source".into());
    }
    let expected_hash = blake3::hash(&vec![0x5a; 8 * 64 * 1024]);
    if outcome.blake3 != Some(*expected_hash.as_bytes())
        || outcome.read_back != ReadBackVerification::Enabled
    {
        return Err("restart upload did not verify the complete fixture content".into());
    }
    if copy_support::hash(&destination, &source_path).await?
        != (8 * 64 * 1024, expected_hash.to_hex().to_string())
    {
        return Err("restart destination failed independent content verification".into());
    }
    // The discard removed the cancelled stage, so the restart found nothing to clean.
    if outcome.prepare != PrepareFact::Fresh {
        return Err(format!("restart upload found leftovers: {:?}", outcome.prepare).into());
    }
    Ok((source, destination))
}

/// Recovery kept at the destination (ADR-0006): a stage and its pointer survive the connection
/// that wrote them; a new connection resumes from the pointer's durable prefix, and a second one
/// that resumes the same stage takes it over, so the first can no longer publish.
async fn validate_recovery(source: &Storage, destination: Storage, url: &str) -> ContractResult {
    let descriptor = source
        .read_source()?
        .describe(&path("fixture.bin")?)
        .await?;
    let request = || -> Result<DestinationPrepareRequest, Box<dyn Error>> {
        Ok(DestinationPrepareRequest::new(
            PrepareRequest {
                final_destination: FinalDestination::new(path("recovered.bin")?),
                source: descriptor.clone(),
                recovery_binding: [42; 32],
            },
            [43; 32],
        )
        .with_resume(ResumeMode::Discover)
        .with_recoverable(true))
    };
    let destination_role = destination.staged_destination()?;
    let stage = destination_role.prepare_at_destination(request()?).await?;
    assert_eq!(stage.prepare_fact(), PrepareFact::Fresh);
    let payload = b"nfs3 durable recovery contract";
    let partial: ByteStream = Box::pin(stream::iter([Ok(Bytes::copy_from_slice(&payload[..11]))]));
    destination_role.write(&stage, partial).await?;
    drop(stage);
    drop(destination_role);
    drop(destination);

    let first = connect_destination(url).await?;
    let first_role = first.staged_destination()?;
    let held = first_role.prepare_at_destination(request()?).await?;
    assert_eq!(held.prepare_fact(), PrepareFact::Resumed { bytes: 11 });
    let second = connect_destination(url).await?;
    let second_role = second.staged_destination()?;
    let recovered = second_role.prepare_at_destination(request()?).await?;
    assert_eq!(recovered.prepare_fact(), PrepareFact::Resumed { bytes: 11 });

    let hash = *blake3::hash(payload).as_bytes();
    let publication = |expected_blake3| PublishRequest {
        expected_size: payload.len() as u64,
        expected_blake3,
        cancel: CancellationToken::new(),
    };
    let refused = first_role
        .publish(&held, publication(Some(hash)))
        .await
        .err()
        .ok_or("a stage another connection took over must not publish")?;
    assert!(
        matches!(
            &refused.error,
            StorageRoleFailure::Entry(error) if error.class() == FailureClass::Conflict
        ),
        "unexpected refusal of the taken-over stage: {refused:?}"
    );
    assert!(!refused.final_destination_changed);
    first_role.discard(held).await?;

    let remainder: ByteStream =
        Box::pin(stream::iter([Ok(Bytes::copy_from_slice(&payload[11..]))]));
    second_role.write(&recovered, remainder).await?;
    second_role
        .verify(
            &recovered,
            VerifyRequest {
                expected_size: payload.len() as u64,
                expected_blake3: hash,
                cancel: CancellationToken::new(),
                published: None,
            },
        )
        .await?;
    second_role
        .publish(&recovered, publication(Some(hash)))
        .await
        .map_err(|failure| failure.error)?;
    Ok(())
}

fn nfs40_run_path(run: &str) -> Option<StoragePath> {
    let suffix = run
        .strip_prefix("nightly-")
        .or_else(|| run.strip_prefix("release-"))?;
    if !(1..=80).contains(&suffix.len())
        || suffix.contains("..")
        || !suffix
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    {
        return None;
    }
    StoragePath::new(format!("data-mover-ci/{run}")).ok()
}

async fn cleanup_nfs40(mount: &str, run: &str) -> ContractResult {
    let root = nfs40_run_path(run).ok_or("invalid NFSv4.0 cleanup scope")?;
    let storage = connect_backend(BackendConfig::Nfs(NfsBackendConfig {
        url: mount.to_owned(),
        block_size: None,
        ensure_dir: false,
        transfer_concurrency: None,
    }))
    .await?;
    let namespace = storage.namespace()?;
    match namespace.stat(&root, false).await {
        Err(StorageRoleFailure::Entry(e)) if e.class() == FailureClass::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
        Ok(entry) if entry.kind == EntryKind::Directory => {}
        Ok(_) => return Err("NFSv4.0 cleanup incomplete".into()),
    }
    let limit = NonZeroUsize::new(4).ok_or("invalid NFSv4.0 cleanup scope")?;
    let mut session = delete_tree(
        &storage,
        DeleteTreeRequest {
            root: root.clone(),
            delete_root: true,
            max_inflight_operations: limit,
            max_buffered_items: limit,
            cancel: CancellationToken::new(),
        },
    )?;
    while session.next_item().await.is_some() {}
    if !matches!(session.finish().await?, DeleteTreeOutcome::Completed(done) if done.entry_failures == 0)
    {
        return Err("NFSv4.0 cleanup incomplete".into());
    }
    match namespace.stat(&root, false).await {
        Err(StorageRoleFailure::Entry(e)) if e.class() == FailureClass::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err("NFSv4.0 cleanup incomplete".into()),
    }
}

#[test]
fn cleanup_only_accepts_one_confined_nfs40_run() {
    for invalid in [
        "",
        "nightly-",
        "other-1",
        "release-../peer",
        "nightly-a/b",
        "nightly-a..b",
    ] {
        assert!(nfs40_run_path(invalid).is_none());
    }
    assert_eq!(
        nfs40_run_path("nightly-123-1")
            .as_ref()
            .map(StoragePath::as_str),
        Some("data-mover-ci/nightly-123-1")
    );
}

#[tokio::main]
async fn main() -> ContractResult {
    if let [command, mount, run] = std::env::args().skip(1).collect::<Vec<_>>().as_slice()
        && command == "--delete-nfs40-run"
    {
        return cleanup_nfs40(mount, run).await;
    }
    let args = Args::parse();
    if let (Some(mount), Some(root)) = (&args.seed_mount, &args.seed_root) {
        seed_nfs4_fixture(mount, root, args.expect_setacl_unsupported).await?;
    }
    eprintln!("contract stage: connect production role handles");
    let mut source = connect_nfs(&args.source, false).await?;
    let mut destination = connect_nfs(&args.destination, true).await?;
    validate_stale_retry(
        &source,
        args.stale_ready_file.as_deref(),
        args.stale_go_file.as_deref(),
    )
    .await?;
    if args.dialect != ContractDialect::Nfs3 && args.stale_ready_file.is_none() {
        let mount = args
            .seed_mount
            .as_deref()
            .ok_or("NFSv4 contract requires --seed-mount")?;
        let root = args
            .seed_root
            .as_deref()
            .ok_or("NFSv4 contract requires --seed-root")?;
        validate_nfs4_stale_retry(&source, mount, root, args.require_stale_identity_change).await?;
    }
    eprintln!("contract stage: traversal and metadata");
    validate_traversal(&source, args.dialect).await?;
    validate_acl(
        &source,
        &args.source,
        args.dialect,
        args.expect_setacl_unsupported,
    )
    .await?;
    eprintln!("contract stage: streaming transfer");
    validate_streaming_copy(&source, &destination).await?;
    if args.dialect != ContractDialect::Nfs3 {
        eprintln!("contract stage: cancellation and restart upload");
        (source, destination) = Box::pin(validate_cancel_and_restart(
            &source,
            &destination,
            &args.source,
            &args.destination,
        ))
        .await?;
    }
    eprintln!("contract stage: durable recovery");
    validate_recovery(&source, destination, &args.destination).await?;
    println!(
        "{} passed",
        match args.dialect {
            ContractDialect::Nfs3 => "DM-NFS3-CONTRACT",
            ContractDialect::Nfs40 => "DM-NFS40-CONTRACT",
            ContractDialect::Nfs41 => "DM-NFS41-CONTRACT",
        }
    );
    Ok(())
}

#[cfg(test)]
mod cancellation_contract_tests {
    use super::*;
    use data_mover::model::{BackendSessionFailure, EntryOperationFailure, Operation};

    #[test]
    fn cancellation_probe_accepts_only_session_scoped_connectivity() -> ContractResult {
        assert!(assert_cancelled_session_result(Ok(())).is_ok());
        let session = StorageRoleFailure::Session(BackendSessionFailure::new(
            Operation::Observe,
            FailureClass::Connectivity,
            Transience::Unknown,
            "fenced session requires reconnect",
        )?);
        assert!(assert_cancelled_session_result(Err(session)).is_ok());
        for class in [
            FailureClass::Protocol,
            FailureClass::PermissionDenied,
            FailureClass::NotFound,
            FailureClass::Connectivity,
        ] {
            let entry = StorageRoleFailure::Entry(EntryOperationFailure::new(
                path("cancellation.bin")?,
                Operation::Observe,
                class,
                Transience::Unknown,
                "unexpected entry failure must not be hidden by reconnect",
            )?);
            assert!(assert_cancelled_session_result(Err(entry)).is_err());
        }
        let authentication = StorageRoleFailure::Session(BackendSessionFailure::new(
            Operation::Observe,
            FailureClass::Authentication,
            Transience::Permanent,
            "authentication failure must not be hidden by reconnect",
        )?);
        assert!(assert_cancelled_session_result(Err(authentication)).is_err());
        Ok(())
    }
}

#[cfg(test)]
mod acl_contract_tests {
    use super::*;

    #[test]
    fn optional_metadata_still_requires_the_advertised_observations() -> ContractResult {
        use MetadataObservation::{Failed, Unsupported, Value};
        use data_mover::model::{AclMetadata, MetadataProvenance};

        let provenance = MetadataProvenance::AdditionalCall;
        let posix = Value {
            value: AclMetadata::new(AclEncoding::Posix, vec![1])?,
            provenance,
        };
        let empty = Value {
            value: Vec::new(),
            provenance,
        };
        let failed = Failed {
            class: FailureClass::PermissionDenied,
            transience: Transience::Permanent,
        };
        let supported = ObservationSupport::Supported;
        let unsupported = ObservationSupport::Unsupported;
        validate_fixture_metadata(
            EntryKind::File,
            None,
            unsupported,
            &Unsupported,
            &Unsupported,
        )?;
        validate_fixture_metadata(
            EntryKind::File,
            Some(AclEncoding::Posix),
            supported,
            &posix,
            &empty,
        )?;
        assert!(
            validate_fixture_metadata(
                EntryKind::File,
                Some(AclEncoding::NfsV4),
                supported,
                &posix,
                &empty
            )
            .is_err()
        );
        assert!(
            validate_fixture_metadata(EntryKind::File, None, supported, &Unsupported, &Unsupported)
                .is_err()
        );
        assert!(
            validate_fixture_metadata(EntryKind::File, None, unsupported, &Unsupported, &failed)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn traversal_rejects_failed_metadata_on_every_entry_kind() -> ContractResult {
        use MetadataObservation::{Failed, NotApplicable, Unsupported};

        let unsupported = ObservationSupport::Unsupported;
        validate_fixture_metadata(
            EntryKind::Symlink,
            None,
            unsupported,
            &NotApplicable,
            &NotApplicable,
        )?;
        for kind in [EntryKind::File, EntryKind::Directory, EntryKind::Symlink] {
            let failed_acl = Failed {
                class: FailureClass::PermissionDenied,
                transience: Transience::Permanent,
            };
            let failed_xattrs = Failed {
                class: FailureClass::Timeout,
                transience: Transience::Transient,
            };
            assert!(
                validate_fixture_metadata(kind, None, unsupported, &failed_acl, &Unsupported)
                    .is_err()
            );
            assert!(
                validate_fixture_metadata(kind, None, unsupported, &Unsupported, &failed_xattrs)
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn acl_read_back_rejects_changed_or_missing_aces() {
        let expected = nfs_rs::Acl {
            aces: vec![nfs_rs::NfsAce {
                ace_type: nfs_rs::AceType::AccessAllowed,
                flags: nfs_rs::AceFlags(0),
                access_mask: nfs_rs::AceMask(1),
                who: "OWNER@".to_owned(),
            }],
        };
        assert!(assert_acl_round_trip(&expected, &expected).is_ok());
        let mut changed = expected.clone();
        changed.aces[0].access_mask = nfs_rs::AceMask(2);
        assert!(assert_acl_round_trip(&expected, &changed).is_err());
        assert!(assert_acl_round_trip(&expected, &nfs_rs::Acl::default()).is_err());
    }

    #[test]
    fn acl_success_does_not_satisfy_an_unsupported_expectation() {
        assert!(assert_acl_set_result(Ok(()), false).is_ok());
        assert!(assert_acl_set_result(Ok(()), true).is_err());
    }
}
