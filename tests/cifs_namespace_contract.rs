//! Optional real SMB namespace-role contract, confined to unique entry names.
mod common;

use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, resume_unwind};

use data_mover::model::{
    EntryKind, FailureClass, IdentityStrength, ObservationMode, ObservationPlan, StoragePath,
    StorageTimestamp, TimePrecision, TimestampMetadata,
};
use data_mover::storage::{
    BackendConfig, CifsBackendConfig, CifsGuestPolicy, CifsSigningPolicy, CollectLimits,
    ListRequest, ListedChild, ListingPage, Metadata, MetadataMutation, Namespace, SourceDescriptor,
    Storage, StorageRoleFailure, collect_listing, connect_backend,
};
use futures::{FutureExt as _, StreamExt as _};
use tokio_util::sync::CancellationToken;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an explicitly configured writable CIFS share"]
async fn real_share_namespace_verbs_roundtrip() -> Result {
    common::init_tracing();
    let server = std::env::var("CIFS_REAL_SERVER")?;
    let share_name = std::env::var("CIFS_REAL_SHARE")?;
    let client = smb_client();
    let share = client
        .connect_share(
            &smb_domain::ShareTarget::new(&server, &share_name)?,
            smb_domain::Credentials::ntlm(raw_username()?, std::env::var("CIFS_REAL_PASS")?),
        )
        .await?;
    let storage = connect_remote(&server, &share_name).await?;
    let namespace = storage.namespace()?;
    let dir = format!("dm-cifs-ns-{}", uuid::Uuid::new_v4().simple());
    with_cleanup(
        async {
            exercise(
                namespace.as_ref(),
                storage.metadata()?.as_ref(),
                &share,
                &dir,
            )
            .await
        },
        async {
            let result = cleanup(namespace.as_ref(), &dir).await;
            let _ = client.close().await;
            result
        },
    )
    .await
}

// Preserve the original assertion failure after releasing the real share's fixtures.
async fn with_cleanup(
    exercise: impl Future<Output = Result>,
    cleanup: impl Future<Output = Result>,
) -> Result {
    let result = AssertUnwindSafe(exercise).catch_unwind().await;
    let cleaned = cleanup.await;
    match result {
        Ok(outcome) => outcome.and(cleaned),
        Err(payload) => resume_unwind(payload),
    }
}

#[tokio::test]
async fn namespace_cleanup_runs_before_an_assertion_is_rethrown() {
    let mut cleaned = false;
    let run = with_cleanup(async { panic!("listing mismatch") }, async {
        cleaned = true;
        Ok(())
    });
    let failure = AssertUnwindSafe(run).catch_unwind().await;
    assert!(cleaned);
    assert!(
        matches!(failure, Err(payload) if payload.downcast_ref::<&str>() == Some(&"listing mismatch"))
    );
}

/// A root's identity must survive its first publication and reject a replacement,
/// even when the empty root supplies no usable directory-listing record.
#[tokio::test]
#[ignore = "requires a writable CIFS share with native file IDs"]
async fn real_share_empty_root_binding_survives_publication() -> Result {
    common::init_tracing();
    let server = std::env::var("CIFS_REAL_SERVER")?;
    let share = std::env::var("CIFS_REAL_SHARE")?;
    let parent = connect_remote(&server, &share).await?;
    let namespace = parent.namespace()?;
    let dir = format!("dm-cifs-root-{}", uuid::Uuid::new_v4().simple());
    let root = path(&dir)?;
    namespace.create_directory(&root).await?;
    let result = exercise_root_binding(namespace.as_ref(), &server, &share, &dir).await;
    let cleanup_original = cleanup(namespace.as_ref(), &dir).await;
    let cleanup_held = cleanup(namespace.as_ref(), &format!("{dir}-held")).await;
    result?;
    cleanup_original?;
    cleanup_held
}

async fn exercise_root_binding(
    parent: &dyn Namespace,
    server: &str,
    share: &str,
    dir: &str,
) -> Result {
    let storage = connect_remote_root(server, share, Some(dir.to_owned())).await?;
    let root = StoragePath::root();
    let namespace = storage.namespace()?;
    let before = namespace.stat(&root, false).await?;
    storage
        .metadata()?
        .observe_bound(&root, &before.source_identity, ObservationPlan::default())
        .await?;
    let child = path("published")?;
    namespace.create_directory(&child).await?;
    let current = namespace.stat(&root, false).await?;
    if current.source_identity != before.source_identity {
        return Err("root binding changed within the original session".into());
    }
    let listed = entries(namespace.as_ref(), "").await?;
    if listed.len() != 1
        || listed[0].source_identity != namespace.stat(&child, false).await?.source_identity
    {
        return Err("list and stat disagree on child identity in the original session".into());
    }
    let reopened = connect_remote_root(server, share, Some(dir.to_owned())).await?;
    let after = reopened.namespace()?.stat(&root, false).await?;
    if before.source_identity != after.source_identity
        || before.source_identity.strength() != IdentityStrength::StableWithinBackend
    {
        return Err(format!(
            "root binding changed after publication: {:?} -> {:?}",
            before.source_identity.strength(),
            after.source_identity.strength()
        )
        .into());
    }
    reopened
        .metadata()?
        .observe_bound(&root, &before.source_identity, ObservationPlan::default())
        .await?;
    let listed = entries(reopened.namespace()?.as_ref(), "").await?;
    let child_stat = reopened.namespace()?.stat(&child, false).await?;
    if listed.len() != 1 || listed[0].source_identity != child_stat.source_identity {
        return Err("list and stat disagree on published child identity".into());
    }
    parent
        .rename(&path(dir)?, &path(&format!("{dir}-held"))?)
        .await?;
    parent.create_directory(&path(dir)?).await?;
    let replacement = connect_remote_root(server, share, Some(dir.to_owned())).await?;
    let replacement_stat = replacement.namespace()?.stat(&root, false).await?;
    if replacement_stat.source_identity == before.source_identity {
        return Err("replaced root retained the original identity".into());
    }
    expect_class(
        replacement
            .metadata()?
            .observe_bound(&root, &before.source_identity, ObservationPlan::default())
            .await,
        FailureClass::Conflict,
        "replacement root metadata binding",
    )?;
    Ok(())
}

/// A listing parked on its open directory handle — its consumer holds a page while the rest of the
/// directory waits on the server — still reads to its end after `CIFS_PARKED_IDLE_SECS` idle
/// (default 2; P7 C9 measures 1800), naming every child once, and the session serves the next
/// request. The directory is wider than one `QUERY_DIRECTORY` answer, so resuming needs the
/// server to honour the parked handle. Then twenty listings of it are dropped after their first
/// page, each followed by a request on the same session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an explicitly configured writable CIFS share"]
async fn real_share_parked_listing_resumes_after_idle() -> Result {
    common::init_tracing();
    let server = std::env::var("CIFS_REAL_SERVER")?;
    let share_name = std::env::var("CIFS_REAL_SHARE")?;
    let idle = std::env::var("CIFS_PARKED_IDLE_SECS")
        .ok()
        .filter(|value| !value.is_empty())
        .map_or(Ok(2), |value| value.parse::<u64>())?;
    let client = smb_client();
    let share = client
        .connect_share(
            &smb_domain::ShareTarget::new(&server, &share_name)?,
            smb_domain::Credentials::ntlm(raw_username()?, std::env::var("CIFS_REAL_PASS")?),
        )
        .await?;
    let storage = connect_remote(&server, &share_name).await?;
    let namespace = storage.namespace()?;
    let dir = format!("dm-cifs-parked-{}", uuid::Uuid::new_v4().simple());
    let result = exercise_parked(namespace.as_ref(), &share, &dir, idle).await;
    let cleanup = cleanup(namespace.as_ref(), &dir).await;
    let _ = client.close().await;
    result?;
    cleanup
}

/// Children of the parked directory: more than one `QUERY_DIRECTORY` answer holds.
const PARKED_CHILDREN: usize = 1500;

async fn exercise_parked(
    namespace: &dyn Namespace,
    share: &smb_domain::Share,
    dir: &str,
    idle: u64,
) -> Result {
    namespace.create_directory(&path(dir)?).await?;
    let names: Vec<String> = (0..PARKED_CHILDREN)
        .map(|index| format!("q{index:04}.bin"))
        .collect();
    for name in &names {
        create_empty_file(share, &format!("{dir}/{name}")).await?;
    }
    let hint = NonZeroUsize::new(16).ok_or("zero page size")?;
    let request = ListRequest::new(path(dir)?, CancellationToken::new()).with_page_hint(hint);
    let mut stream = namespace.list(request);
    let mut listed: Vec<String> = Vec::with_capacity(PARKED_CHILDREN);
    let first = stream.next().await.ok_or("the listing ended at once")??;
    listed.extend(first.children.iter().map(|child| child.name().to_owned()));
    eprintln!("[parked] first page of {}; idle {idle} s", listed.len());
    tokio::time::sleep(std::time::Duration::from_secs(idle)).await;
    let resumed = std::time::Instant::now();
    while let Some(page) = stream.next().await {
        let page = page.map_err(|failure| format!("the parked listing failed: {failure:?}"))?;
        if !page.failures.is_empty() {
            return Err(format!("children failed: {:?}", page.failures).into());
        }
        listed.extend(page.children.iter().map(|child| child.name().to_owned()));
    }
    eprintln!(
        "[parked] resumed: {} children in {} ms",
        listed.len(),
        resumed.elapsed().as_millis()
    );
    listed.sort_unstable();
    if listed != names {
        return Err(format!(
            "{} children listed, not each of {} once",
            listed.len(),
            names.len()
        )
        .into());
    }
    // Dropped part way, with the handle open and the next `QUERY_DIRECTORY` possibly in flight:
    // the producer closes the handle, and the session serves the next request every time.
    for _ in 0..20 {
        let request = ListRequest::new(path(dir)?, CancellationToken::new()).with_page_hint(hint);
        let mut stream = namespace.list(request);
        let first = stream.next().await.ok_or("the listing ended at once")??;
        if first.children.len() != 16 {
            return Err(format!("a first page of {} children", first.children.len()).into());
        }
        drop(stream);
        namespace.stat(&path(dir)?, false).await?;
    }
    for name in &names {
        namespace.delete(&path(&format!("{dir}/{name}"))?).await?;
    }
    namespace.delete(&path(dir)?).await?;
    Ok(())
}

async fn exercise(
    namespace: &dyn Namespace,
    metadata: &dyn Metadata,
    share: &smb_domain::Share,
    dir: &str,
) -> Result {
    let a = format!("{dir}/a.bin");
    let b = format!("{dir}/b.bin");
    let c = format!("{dir}/c.bin");
    exercise_directory(namespace, dir).await?;
    create_empty_file(share, &a).await?;
    exercise_listing(namespace, metadata, dir, &a).await?;
    exercise_rename(namespace, &a, &b).await?;
    create_empty_file(share, &c).await?;
    exercise_rename(namespace, &b, &c).await?;
    exercise_refusals(namespace, dir).await?;
    exercise_paging(namespace, share, dir).await?;
    exercise_delete(namespace, dir, &c).await
}

async fn exercise_directory(namespace: &dyn Namespace, dir: &str) -> Result {
    namespace.create_directory(&path(dir)?).await?;
    let stat = namespace.stat(&path(dir)?, false).await?;
    assert_eq!(
        stat.kind,
        EntryKind::Directory,
        "created directory stats as a directory"
    );
    assert_eq!(stat.path.as_str(), dir);
    expect_class(
        namespace.create_directory(&path(dir)?).await,
        FailureClass::Conflict,
        "second create_directory on an existing directory",
    )
}

async fn exercise_listing(
    namespace: &dyn Namespace,
    metadata: &dyn Metadata,
    dir: &str,
    file: &str,
) -> Result {
    // Give the fixture a known birth time distinct from the server-managed ChangeTime.
    let created =
        StorageTimestamp::new(1_600_000_000_000_000_000, TimePrecision::HundredNanoseconds)?;
    metadata
        .apply(
            &path(file)?,
            MetadataMutation::Timestamps(TimestampMetadata {
                accessed: None,
                modified: None,
                changed: None,
                created: Some(created),
            }),
            CancellationToken::new(),
        )
        .await?;
    let listed = entries(namespace, dir).await?;
    assert_eq!(listed.len(), 1, "list returns exactly the one fixture file");
    assert_eq!(listed[0].path.as_str(), file);
    assert_eq!(listed[0].kind, EntryKind::File);
    assert_eq!(listed[0].size, Some(0));
    let inline = listed[0]
        .inline_timestamps()
        .ok_or("missing directory timestamps")?;
    let observed = metadata
        .observe_bound(
            &path(file)?,
            &listed[0].source_identity,
            ObservationPlan::default().with_timestamps(ObservationMode::Required),
        )
        .await?;
    let fresh = observed
        .timestamps()
        .value()
        .ok_or("missing file timestamps")?;
    assert_eq!(inline.created, Some(created));
    assert_eq!(fresh.created, inline.created);
    assert_ne!(inline.changed.ok_or("missing ChangeTime")?, created);
    assert_eq!(fresh.changed, inline.changed);
    // A transfer validates a traversal observation against a fresh describe, so the identity a
    // listing produces has to equal the identity stat produces for the same unchanged entry.
    let stat = namespace.stat(&path(file)?, false).await?;
    assert_eq!(
        listed[0].source_identity.identity_key(),
        stat.source_identity.identity_key(),
        "list and stat must agree on identity for an unchanged entry"
    );
    // The server must have answered with a file id on both paths — the wide directory class
    // for list and the QFid create context for stat — or rename detection silently degrades to
    // path joins. Print which one we got so a real-server run leaves evidence either way.
    println!(
        "[identity] strength={:?} (list) / {:?} (stat)",
        listed[0].source_identity.strength(),
        stat.source_identity.strength()
    );
    // The connect-time probe turns file ids off on *both* paths when either half is missing, so a
    // PathScoped result here does not say which half failed: look for the connect-time warn
    // ("file id available on only one path" / "nothing to judge" / "probe failed") to tell
    // them apart.
    assert_eq!(
        listed[0].source_identity.strength(),
        IdentityStrength::StableWithinBackend,
        "session is not using file ids (see the connect-time identity-probe warning): the wide \
         directory class or the QFid create context was unavailable"
    );
    assert_eq!(
        stat.source_identity.strength(),
        IdentityStrength::StableWithinBackend,
        "session is not using file ids (see the connect-time identity-probe warning)"
    );
    let directory = namespace.stat(&path(dir)?, false).await?;
    assert_eq!(directory.kind, EntryKind::Directory);
    Ok(())
}

/// Rename moves `from` onto `to`, replacing an existing destination like the NFS and HDFS roles.
async fn exercise_rename(namespace: &dyn Namespace, from: &str, to: &str) -> Result {
    let before = namespace.stat(&path(from)?, false).await?;
    namespace.rename(&path(from)?, &path(to)?).await?;
    let after = namespace.stat(&path(to)?, false).await?;
    assert_eq!(
        before.source_identity.identity_key(),
        after.source_identity.identity_key(),
        "a rename must not change the identity — this is the property rename detection relies on"
    );
    expect_class(
        namespace.stat(&path(from)?, false).await,
        FailureClass::NotFound,
        "stat of the renamed-away source",
    )?;
    assert_eq!(
        namespace.stat(&path(to)?, false).await?.kind,
        EntryKind::File
    );
    Ok(())
}

async fn exercise_refusals(namespace: &dyn Namespace, dir: &str) -> Result {
    let moved = format!("{dir}-moved");
    namespace.rename(&path(dir)?, &path(&moved)?).await?;
    expect_class(
        namespace.stat(&path(dir)?, false).await,
        FailureClass::NotFound,
        "stat of the renamed-away directory",
    )?;
    namespace.rename(&path(&moved)?, &path(dir)?).await?;
    assert_eq!(
        namespace.stat(&path(dir)?, false).await?.kind,
        EntryKind::Directory,
        "directory renamed back keeps its kind"
    );
    expect_class(
        namespace.read_link(&path(dir)?).await,
        FailureClass::Unsupported,
        "read_link",
    )
}

/// A listing arrives in pages of at most the requested size, naming each child once; a listing
/// dropped after its first page leaves nothing open that would keep the directory from being
/// deleted.
async fn exercise_paging(
    namespace: &dyn Namespace,
    share: &smb_domain::Share,
    dir: &str,
) -> Result {
    let paged = format!("{dir}/paged");
    namespace.create_directory(&path(&paged)?).await?;
    let names: Vec<String> = (0..5).map(|index| format!("p{index}.bin")).collect();
    for name in &names {
        create_empty_file(share, &format!("{paged}/{name}")).await?;
    }
    let two = NonZeroUsize::new(2).ok_or("zero page size")?;
    let request = ListRequest::new(path(&paged)?, CancellationToken::new()).with_page_hint(two);
    let delivered: Vec<ListingPage> = namespace
        .list(request)
        .map(|page| page.map_err(|error| error.to_string()))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<std::result::Result<_, _>>()?;
    let sizes: Vec<usize> = delivered.iter().map(|page| page.children.len()).collect();
    assert_eq!(sizes, [2, 2, 1], "pages of at most the hint");
    let mut listed: Vec<&str> = delivered
        .iter()
        .flat_map(|page| page.children.iter().map(ListedChild::name))
        .collect();
    listed.sort_unstable();
    assert_eq!(listed, names);

    let request = ListRequest::new(path(&paged)?, CancellationToken::new()).with_page_hint(two);
    let mut stream = namespace.list(request);
    let first = stream.next().await.ok_or("the listing ended at once")??;
    assert_eq!(first.children.len(), 2);
    drop(stream);
    for name in &names {
        namespace.delete(&path(&format!("{paged}/{name}"))?).await?;
    }
    namespace.delete(&path(&paged)?).await?;
    expect_class(
        namespace.stat(&path(&paged)?, false).await,
        FailureClass::NotFound,
        "stat of the deleted paged directory",
    )
}

async fn exercise_delete(namespace: &dyn Namespace, dir: &str, file: &str) -> Result {
    namespace.delete(&path(file)?).await?;
    expect_class(
        namespace.delete(&path(file)?).await,
        FailureClass::NotFound,
        "delete of an already-deleted file",
    )?;
    namespace.delete(&path(dir)?).await?;
    expect_class(
        namespace.stat(&path(dir)?, false).await,
        FailureClass::NotFound,
        "stat of the deleted directory",
    )
}

async fn cleanup(namespace: &dyn Namespace, dir: &str) -> Result {
    // A partial listing still names every child it could describe: delete those, one level of
    // subdirectories included.
    for sub in [format!("{dir}/paged"), dir.to_owned()] {
        let Ok(children) = entries(namespace, &sub).await else {
            continue;
        };
        for entry in children {
            let _ = namespace.delete(&entry.path).await;
        }
        let _ = namespace.delete(&path(&sub)?).await;
    }
    let _ = namespace.delete(&path(&format!("{dir}-moved"))?).await;
    Ok(())
}

async fn connect_remote(server: &str, share: &str) -> Result<Storage> {
    connect_remote_root(server, share, None).await
}

async fn connect_remote_root(server: &str, share: &str, root: Option<String>) -> Result<Storage> {
    Ok(connect_backend(BackendConfig::Cifs(CifsBackendConfig {
        signing_policy: CifsSigningPolicy::default(),
        guest_policy: guest_policy(),
        server: server.to_owned(),
        share: share.to_owned(),
        root,
        ensure_dir: false,
        username: std::env::var("CIFS_REAL_USER")?,
        password: std::env::var("CIFS_REAL_PASS")?,
    }))
    .await?)
}

async fn create_empty_file(share: &smb_domain::Share, path: &str) -> Result {
    let file = share
        .open_file(
            &smb_domain::SharePath::new(path.replace('/', "\\"))?,
            smb_domain::FileOpenOptions::create_new(),
        )
        .await?;
    match file.close().await? {
        smb_domain::CloseOutcome::Confirmed | smb_domain::CloseOutcome::AlreadyClosed => Ok(()),
        smb_domain::CloseOutcome::OutcomeUnknown => Err("SMB close outcome unknown".into()),
    }
}

fn path(value: &str) -> Result<StoragePath> {
    Ok(StoragePath::new(value)?)
}

/// Every child of `dir` a whole listing describes, with full paths; a child it could not
/// describe fails the call.
async fn entries(namespace: &dyn Namespace, dir: &str) -> Result<Vec<SourceDescriptor>> {
    let directory = path(dir)?;
    let request = ListRequest::new(directory.clone(), CancellationToken::new());
    let page = collect_listing(namespace.list(request), CollectLimits::UNBOUNDED).await?;
    let (entries, failures) = page.into_descriptors(&directory);
    if failures.is_empty() {
        Ok(entries)
    } else {
        Err(format!("children could not be described: {failures:?}").into())
    }
}

fn class(failure: &StorageRoleFailure) -> FailureClass {
    match failure {
        StorageRoleFailure::Entry(failure) => failure.class(),
        StorageRoleFailure::Session(failure) => failure.class(),
    }
}

fn expect_class<T: std::fmt::Debug>(
    outcome: std::result::Result<T, StorageRoleFailure>,
    expected: FailureClass,
    what: &str,
) -> Result {
    match outcome {
        Err(failure) if class(&failure) == expected => Ok(()),
        Err(failure) => Err(format!(
            "{what}: expected {expected:?}, got {:?} ({failure:?})",
            class(&failure)
        )
        .into()),
        Ok(result) => Err(format!("{what}: expected {expected:?}, got {result:?}").into()),
    }
}

/// `CIFS_REAL_GUEST_POLICY=allow-unsigned` opts the real-share tests into guest sessions.
fn guest_policy() -> CifsGuestPolicy {
    if std::env::var("CIFS_REAL_GUEST_POLICY").is_ok_and(|value| value == "allow-unsigned") {
        CifsGuestPolicy::AllowUnsigned
    } else {
        CifsGuestPolicy::Deny
    }
}

fn smb_client() -> smb_domain::Client {
    smb_domain::Client::with_policies(
        smb_domain::SigningPolicy::WhenRequired,
        match guest_policy() {
            CifsGuestPolicy::AllowUnsigned => smb_domain::GuestPolicy::AllowUnsigned,
            CifsGuestPolicy::Deny => smb_domain::GuestPolicy::Deny,
        },
    )
}

/// Raw smb-domain connections in these tests mirror the factory: an empty username under
/// `allow-unsigned` becomes the placeholder identity that reaches the server's guest mapping.
fn raw_username() -> std::result::Result<String, std::env::VarError> {
    std::env::var("CIFS_REAL_USER").map(|user| raw_username_of(&user))
}

fn raw_username_of(user: &str) -> String {
    if user.is_empty() && guest_policy() == CifsGuestPolicy::AllowUnsigned {
        "anonymous".to_owned()
    } else {
        user.to_owned()
    }
}
