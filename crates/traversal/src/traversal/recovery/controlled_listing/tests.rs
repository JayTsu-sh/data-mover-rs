use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use parking_lot::RwLock;
use tokio::sync::watch;

use super::*;
use crate::model::{
    BackendIdentity, MetadataCapabilities, MetadataObservations, ObservationMode, ObservationPlan,
    SourceIdentity, SymlinkTarget, SymlinkTargetEncoding,
};
use crate::storage::backends::local::test_identity;
use crate::storage::{
    BackendCapabilities, CapabilityAvailability, DescentHint, Metadata, MetadataMutation,
    SourceDescriptor, Storage, StorageBuilder, UnsupportedReason,
};
use crate::traversal::recovery::RecoveryCounters;
use crate::traversal::{
    RemoteScanFailureKind, ScanFailureSignal, TraversalItem, TraversalOutcome,
    TraversalRecoveryPolicy, TraversalRecoveryResume, TraversalRecoveryState, TraversalRequest,
    TraversalTerminalFailure, recoverable_traversal,
};

struct Fixture {
    capabilities: RwLock<MetadataCapabilities>,
    on_list: RwLock<Option<MetadataCapabilities>>,
    observation: RwLock<Option<Result<MetadataObservations, StorageRoleFailure>>>,
    pages: Vec<Result<ListingPage, StorageRoleFailure>>,
    replace_after: Option<usize>,
    replace_child: AtomicBool,
    fail_inline: AtomicBool,
    mixed: AtomicBool,
    deny_acl: AtomicBool,
    reset_post_stat: AtomicBool,
    slow_link: AtomicBool,
    stall: AtomicBool,
    link_metadata: AtomicUsize,
    missing: AtomicBool,
    stats: AtomicUsize,
    fresh_stats: AtomicUsize,
    listings: AtomicUsize,
    hints: AtomicUsize,
}

#[async_trait]
impl Namespace for Fixture {
    async fn stat(
        &self,
        path: &StoragePath,
        fresh: bool,
    ) -> Result<SourceDescriptor, StorageRoleFailure> {
        if fresh {
            self.fresh_stats.fetch_add(1, Ordering::Relaxed);
            if self.stall.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            if self.missing.load(Ordering::Relaxed) {
                return Err(StorageRoleFailure::Entry(
                    EntryOperationFailure::new(
                        path.clone(),
                        Operation::Traverse,
                        FailureClass::NotFound,
                        Transience::Permanent,
                        "gone after reconnect",
                    )
                    .unwrap(),
                ));
            }
        }
        let count = self.stats.fetch_add(1, Ordering::Relaxed);
        if count == 1 && self.reset_post_stat.swap(false, Ordering::Relaxed) {
            return Err(network_failure());
        }
        let token = if self.replace_after.is_some_and(|limit| count >= limit)
            || (!path.as_str().is_empty() && self.replace_child.load(Ordering::Relaxed))
        {
            "replacement"
        } else if path.as_str().is_empty() {
            "root"
        } else {
            path.as_str()
        };
        Ok(SourceDescriptor::new(
            path.clone(),
            if path.as_str() == "link" {
                EntryKind::Symlink
            } else if path.as_str() == "file" {
                EntryKind::File
            } else {
                EntryKind::Directory
            },
            None,
            source(token),
        ))
    }

    async fn read_link(&self, _: &StoragePath) -> Result<SymlinkTarget, StorageRoleFailure> {
        if self.slow_link.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(800)).await;
        }
        Ok(SymlinkTarget::new(SymlinkTargetEncoding::UnixBytes, b"target".to_vec()).unwrap())
    }

    fn list(&self, request: ListRequest) -> ListingStream {
        self.listings.fetch_add(1, Ordering::Relaxed);
        if let Some(next) = self.on_list.write().take() {
            *self.capabilities.write() = next;
        }
        if self.stall.load(Ordering::Relaxed) {
            return ListingStream::from_producer(request.path, |_| async {
                tokio::time::sleep(Duration::from_secs(5)).await;
            });
        }
        if request.descent_hint.is_some() {
            self.hints.fetch_add(1, Ordering::Relaxed);
        }
        let pages = if request.path.as_str().is_empty() {
            self.pages.clone()
        } else {
            Vec::new()
        };
        ListingStream::from_pages(request.path, pages)
    }
}

#[async_trait]
impl Metadata for Fixture {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        *self.capabilities.read()
    }

    fn observe_listed(
        &self,
        descriptor: &SourceDescriptor,
        _: ObservationPlan,
    ) -> Option<Result<MetadataObservations, StorageRoleFailure>> {
        if self.observation.read().is_some() {
            return None;
        }
        if descriptor.path.as_str() == "other" {
            return Some(Err(network_failure()));
        }
        if descriptor.path.as_str() == "unsupported" {
            return Some(Err(StorageRoleFailure::Entry(
                EntryOperationFailure::new(
                    descriptor.path.clone(),
                    Operation::Observe,
                    FailureClass::Unsupported,
                    Transience::Permanent,
                    "unsupported metadata",
                )
                .unwrap(),
            )));
        }
        if descriptor.path.as_str() == "link" {
            self.link_metadata.fetch_add(1, Ordering::Relaxed);
            if self.fail_inline.load(Ordering::Relaxed) {
                return Some(Err(StorageRoleFailure::Entry(
                    EntryOperationFailure::new(
                        descriptor.path.clone(),
                        Operation::Observe,
                        FailureClass::NotFound,
                        Transience::Permanent,
                        "missing xattr",
                    )
                    .unwrap(),
                )));
            }
            if self.slow_link.load(Ordering::Relaxed) {
                return Some(Ok(crate::model::MetadataObservationParts {
                    acl: crate::model::MetadataObservation::Failed {
                        class: FailureClass::PermissionDenied,
                        transience: Transience::Permanent,
                    },
                    ..Default::default()
                }
                .build()
                .unwrap()));
            }
            return Some(Ok(MetadataObservations::default()));
        }
        (descriptor.path.as_str() == "file").then(|| {
            if self.deny_acl.swap(false, Ordering::Relaxed) {
                return Ok(crate::model::MetadataObservationParts {
                    acl: crate::model::MetadataObservation::Failed {
                        class: FailureClass::PermissionDenied,
                        transience: Transience::Permanent,
                    },
                    ..Default::default()
                }
                .build()
                .unwrap());
            }
            if self.mixed.load(Ordering::Relaxed) {
                Ok(crate::model::MetadataObservationParts {
                    acl: crate::model::MetadataObservation::Failed {
                        class: FailureClass::PermissionDenied,
                        transience: Transience::Permanent,
                    },
                    xattrs: crate::model::MetadataObservation::Failed {
                        class: FailureClass::Unsupported,
                        transience: Transience::Permanent,
                    },
                    timestamps: crate::model::MetadataObservation::Failed {
                        class: FailureClass::Timeout,
                        transience: Transience::Transient,
                    },
                    ..Default::default()
                }
                .build()
                .unwrap())
            } else if self.fail_inline.swap(false, Ordering::Relaxed) {
                Err(network_failure())
            } else {
                Ok(MetadataObservations::default())
            }
        })
    }

    async fn observe(
        &self,
        _: &StoragePath,
        _: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        self.observation
            .read()
            .clone()
            .unwrap_or_else(|| Ok(MetadataObservations::default()))
    }

    async fn apply(
        &self,
        _: &StoragePath,
        _: MetadataMutation,
        _: CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        unreachable!("listing recovery does not change metadata")
    }
}

fn backend() -> BackendIdentity {
    test_identity("controlled-listing-test")
}

fn source(token: &str) -> SourceIdentity {
    SourceIdentity::new(backend(), IdentityStrength::StableWithinBackend, token).unwrap()
}

fn fixture(
    pages: Vec<Result<ListingPage, StorageRoleFailure>>,
    replace_after: Option<usize>,
) -> (Storage, Arc<Fixture>) {
    fixture_with_capabilities(pages, replace_after, MetadataCapabilities::default())
}

fn fixture_with_capabilities(
    pages: Vec<Result<ListingPage, StorageRoleFailure>>,
    replace_after: Option<usize>,
    capabilities: MetadataCapabilities,
) -> (Storage, Arc<Fixture>) {
    let fixture = Arc::new(Fixture {
        capabilities: RwLock::new(capabilities),
        on_list: RwLock::new(None),
        observation: RwLock::new(None),
        pages,
        replace_after,
        replace_child: AtomicBool::new(false),
        fail_inline: AtomicBool::new(false),
        mixed: AtomicBool::new(false),
        deny_acl: AtomicBool::new(false),
        reset_post_stat: AtomicBool::new(false),
        slow_link: AtomicBool::new(false),
        stall: AtomicBool::new(false),
        link_metadata: AtomicUsize::new(0),
        missing: AtomicBool::new(false),
        stats: AtomicUsize::new(0),
        fresh_stats: AtomicUsize::new(0),
        listings: AtomicUsize::new(0),
        hints: AtomicUsize::new(0),
    });
    let no =
        CapabilityAvailability::Unsupported(UnsupportedReason::new("listing fixture").unwrap());
    let storage = StorageBuilder::new(
        backend(),
        BackendCapabilities::new(
            no.clone(),
            no,
            CapabilityAvailability::Supported,
            CapabilityAvailability::Supported,
        ),
    )
    .namespace(fixture.clone())
    .metadata(fixture.clone())
    .build()
    .unwrap();
    (storage, fixture)
}

fn page(names: &[&str]) -> ListingPage {
    ListingPage::new(
        names
            .iter()
            .map(|name| ListedChild::new(*name, EntryKind::File, Some(1), source(name)).unwrap())
            .collect(),
        Vec::new(),
        0,
    )
}

fn network_failure() -> StorageRoleFailure {
    StorageRoleFailure::Session(
        BackendSessionFailure::new(
            Operation::Traverse,
            FailureClass::Connectivity,
            Transience::Transient,
            "listing fixture reset",
        )
        .unwrap(),
    )
}

fn setup(
    initial: &Storage,
    reconnected: Storage,
) -> (ControlledListing, ScanFailureSignal, Arc<RecoveryCounters>) {
    let policy = policy();
    let (state, _) = watch::channel(TraversalRecoveryState::Running { recoveries: 0 });
    let mut failure = ScanFailureSignal::new(initial.kind(), policy.operation_timeout);
    failure.native_limit = Some(Arc::new(tokio::sync::Semaphore::new(1)));
    let counters = Arc::new(RecoveryCounters::default());
    let cancel = CancellationToken::new();
    let connection = Connection::new(
        initial,
        policy,
        Arc::new(move || {
            let reconnected = reconnected.clone();
            Box::pin(async move { Ok(reconnected) })
        }),
        state,
        failure.clone(),
        counters.clone(),
        cancel.clone(),
    )
    .unwrap();
    let origin = DirectoryOrigin::new(connection.lease().generation(), &source("root"));
    let request = ListRequest::new(StoragePath::root(), cancel)
        .with_descent_hint(Some(DescentHint::copied_from(b"initial lease hint")));
    (
        ControlledListing::new(connection, request, false, origin),
        failure,
        counters,
    )
}

fn names((page, _): (ListingPage, LeaseGeneration)) -> Vec<String> {
    page.children
        .iter()
        .map(|child| child.name().to_owned())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn reconnect_verifies_a_rebatched_prefix_before_delivering_its_suffix_once() {
    let (initial, before) = fixture(
        vec![Ok(page(&["a"])), Ok(page(&["b"])), Err(network_failure())],
        None,
    );
    let (reconnected, after) = fixture(vec![Ok(page(&["a", "b", "c"])), Ok(page(&["d"]))], None);
    let (mut listing, failure, counters) = setup(&initial, reconnected);

    for wanted in ["a", "b", "c", "d"] {
        assert_eq!(names(listing.next().await.unwrap().unwrap()), [wanted]);
    }
    assert!(listing.next().await.unwrap().is_none());
    assert!(listing.next().await.unwrap().is_none());
    assert!(failure.failure().is_none());
    assert_eq!(counters.snapshot().reconnect_attempts, 1);
    assert_eq!(counters.snapshot().successful_recoveries, 1);
    assert_eq!(before.stats.load(Ordering::Relaxed), 0);
    assert_eq!(before.hints.load(Ordering::Relaxed), 1);
    assert_eq!(after.stats.load(Ordering::Relaxed), 2);
    assert_eq!(after.hints.load(Ordering::Relaxed), 0);
    assert_eq!(after.listings.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn a_changed_or_shorter_prefix_cannot_release_a_suffix() {
    for replaced in [vec![Ok(page(&["x", "b", "c"]))], vec![Ok(page(&["a"]))]] {
        let (initial, _) = fixture(vec![Ok(page(&["a", "b"])), Err(network_failure())], None);
        let (reconnected, _) = fixture(replaced, None);
        let (mut listing, failure, counters) = setup(&initial, reconnected);

        assert_eq!(names(listing.next().await.unwrap().unwrap()), ["a", "b"]);
        assert!(
            matches!(listing.next().await, Err(StorageRoleFailure::Entry(error))
            if error.class() == FailureClass::Conflict)
        );
        listing.connection.publish_terminal();
        assert!(failure.failure().is_some());
        assert_eq!(counters.snapshot().successful_recoveries, 0);
        assert!(listing.next().await.unwrap().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn replacement_during_replay_is_detected_before_forwarding_a_page() {
    let (initial, _) = fixture(vec![Ok(page(&["a"])), Err(network_failure())], None);
    let (reconnected, after) = fixture(vec![Ok(page(&["a", "b"]))], Some(1));
    let (mut listing, failure, counters) = setup(&initial, reconnected);

    assert_eq!(names(listing.next().await.unwrap().unwrap()), ["a"]);
    assert!(
        matches!(listing.next().await, Err(StorageRoleFailure::Entry(error))
        if error.class() == FailureClass::Conflict)
    );
    listing.connection.publish_terminal();
    assert!(failure.failure().is_some());
    assert_eq!(after.stats.load(Ordering::Relaxed), 2);
    assert_eq!(counters.snapshot().successful_recoveries, 0);
}

#[tokio::test]
async fn pre_cancelled_read_never_starts_native_work() {
    let cancel = CancellationToken::new();
    let started = Arc::new(AtomicUsize::new(0));
    let read = started.clone();
    cancel.cancel();
    let (storage, _) = fixture(vec![], None);
    let (listing, _, _) = setup(&storage, storage.clone());
    let result = timed_read(
        async move {
            read.fetch_add(1, Ordering::Relaxed);
            Ok(())
        },
        &StoragePath::root(),
        Operation::Traverse,
        &cancel,
        &listing.connection,
        None,
    )
    .await;

    assert!(matches!(result, Err(StorageRoleFailure::Entry(error))
        if error.class() == FailureClass::Cancelled));
    tokio::task::yield_now().await;
    assert_eq!(started.load(Ordering::Relaxed), 0);
}

fn policy() -> TraversalRecoveryPolicy {
    TraversalRecoveryPolicy {
        resume: TraversalRecoveryResume::RestartRoot,
        operation_timeout: Some(Duration::from_millis(500)),
        recovery_window: Duration::from_secs(3),
    }
}

fn page_with_directory(files: &[&str]) -> ListingPage {
    let mut root = page(files);
    root.children.insert(
        0,
        ListedChild::new("dir", EntryKind::Directory, None, source("dir")).unwrap(),
    );
    root
}

#[tokio::test(start_paused = true)]
async fn inline_source_failure_retries_unpublished_observation_and_checks_identity_after_reading() {
    for replaced in [false, true] {
        let (initial, before) = fixture(vec![Ok(page(&["file"]))], None);
        before.fail_inline.store(true, Ordering::Relaxed);
        let (reconnected, after) = fixture(vec![], replaced.then_some(1));
        let mut request = TraversalRequest::new(StoragePath::root())
            .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
        request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
        let (mut session, status) = recoverable_traversal(
            &initial,
            request,
            policy(),
            Arc::new(move || {
                let reconnected = reconnected.clone();
                Box::pin(async move { Ok(reconnected) })
            }),
        )
        .unwrap();

        let mut files = 0;
        let mut feedback = Vec::new();
        while let Some(item) = session.next_item(&mut feedback).await {
            match item {
                TraversalItem::ConsumerEntry(stage) => {
                    assert_eq!(stage.1.path().as_str(), "file");
                    files += 1;
                    feedback.push((stage.0, true));
                }
                TraversalItem::Failure(failure) if replaced => {
                    assert_eq!(failure.path.as_str(), "file");
                }
                item => panic!("unexpected observation event: {item:?}"),
            }
        }
        let terminal = session.finish().await;
        assert_eq!(after.fresh_stats.load(Ordering::Relaxed), 2);
        assert_eq!(after.listings.load(Ordering::Relaxed), 0);
        assert_eq!(status.counters().network_faults, 1);
        if replaced {
            assert_eq!(files, 0);
            assert!(matches!(
                terminal, Err(TraversalTerminalFailure::ConsumerSource(error))
                    if error.class() == FailureClass::Conflict
            ));
            assert!(matches!(
                status.failure_signal().failure(),
                Some(failure) if failure.kind == RemoteScanFailureKind::ConnectionLost
            ));
        } else {
            assert_eq!(files, 1);
            assert!(
                matches!(terminal, Ok(TraversalOutcome::Completed(info)) if info.totals.files == 1)
            );
            assert_eq!(status.counters().successful_recoveries, 1);
            assert!(status.failure_signal().failure().is_none());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn controlled_session_recovers_after_output_without_replaying_phases_or_counts() {
    let (initial, before) = fixture(
        vec![
            Ok(page_with_directory(&["a"])),
            Ok(page(&["b"])),
            Err(network_failure()),
        ],
        None,
    );
    let (reconnected, after) = fixture(vec![Ok(page_with_directory(&["a", "b", "c"]))], None);
    let mut request = TraversalRequest::new(StoragePath::root());
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    request.consumer_max_inflight = NonZeroUsize::new(4).unwrap();

    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let reconnected = reconnected.clone();
            Box::pin(async move { Ok(reconnected) })
        }),
    )
    .unwrap();
    let mut feedback = Vec::new();
    let mut files = Vec::new();
    let mut prepared = None;
    let mut finalized = None;
    while let Some(item) = session.next_item(&mut feedback).await {
        match item {
            TraversalItem::ConsumerEntry(stage) => {
                if stage.1.kind() == EntryKind::Directory {
                    assert_eq!(stage.1.path().as_str(), "dir");
                    assert!(
                        prepared.replace(stage.0).is_none(),
                        "directory prepared twice"
                    );
                } else {
                    assert_eq!(stage.1.kind(), EntryKind::File);
                    files.push(stage.1.path().as_str().to_owned());
                }
                feedback.push((stage.0, true));
            }
            TraversalItem::SubtreeReady(stage) => {
                assert_eq!(stage.1.path().as_str(), "dir");
                assert_ne!(Some(stage.0), prepared);
                assert!(prepared.is_some(), "directory finalized before preparation");
                assert!(
                    finalized.replace(stage.0).is_none(),
                    "directory finalized twice"
                );
                feedback.push((stage.0, true));
            }
            unexpected => panic!("unexpected recovery event: {unexpected:?}"),
        }
    }

    let TraversalOutcome::Completed(result) = session.finish().await.unwrap() else {
        panic!("controlled session did not finish after source recovery");
    };
    files.sort();
    assert_eq!(files, ["a", "b", "c"]);
    assert!(finalized.is_some());
    assert_eq!(result.totals.listed, 4);
    assert_eq!(result.totals.emitted, 4);
    assert_eq!(result.totals.files, 3);
    assert_eq!(result.totals.directories, 1);
    assert_eq!(result.totals.listing_failures, 0);
    assert_eq!(status.counters().network_faults, 1);
    assert_eq!(status.counters().reconnect_attempts, 1);
    assert_eq!(status.counters().successful_recoveries, 1);
    assert!(status.failure_signal().failure().is_none());
    assert_eq!(before.stats.load(Ordering::Relaxed), 1);
    assert_eq!(before.fresh_stats.load(Ordering::Relaxed), 0);
    assert_eq!(after.stats.load(Ordering::Relaxed), 2);
    assert_eq!(after.fresh_stats.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn delayed_directory_from_an_old_connection_refuses_replacement_only_when_opened() {
    let (initial, _) = fixture(
        vec![Ok(page_with_directory(&["a"])), Err(network_failure())],
        None,
    );
    let mut restarted = page_with_directory(&["a", "b"]);
    restarted.children.push(
        ListedChild::new("new", EntryKind::Directory, None, source("new"))
            .unwrap()
            .with_descent_hint(DescentHint::copied_from(b"current connection")),
    );
    let (reconnected, after) = fixture(vec![Ok(restarted)], None);
    after.replace_child.store(true, Ordering::Relaxed);
    let mut request = TraversalRequest::new(StoragePath::root());
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    request.consumer_max_inflight = NonZeroUsize::new(4).unwrap();
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let reconnected = reconnected.clone();
            Box::pin(async move { Ok(reconnected) })
        }),
    )
    .unwrap();

    let mut feedback = Vec::new();
    let mut held = None;
    loop {
        match session.next_item(&mut feedback).await.unwrap() {
            TraversalItem::ConsumerEntry(stage) if stage.1.path().as_str() == "dir" => {
                assert!(held.replace(stage.0).is_none());
            }
            TraversalItem::ConsumerEntry(stage) => feedback.push((stage.0, true)),
            TraversalItem::SubtreeReady(stage) => {
                assert_eq!(stage.1.path().as_str(), "new");
                feedback.push((stage.0, true));
                break;
            }
            unexpected => panic!("unexpected subtree event: {unexpected:?}"),
        }
    }

    // Only the root replay required fresh verification. The new directory used its own
    // connection's descent hint and finalized while the older directory was still pending.
    assert_eq!(status.counters().successful_recoveries, 1);
    assert_eq!(after.fresh_stats.load(Ordering::Relaxed), 2);
    assert_eq!(after.listings.load(Ordering::Relaxed), 2);
    assert_eq!(after.hints.load(Ordering::Relaxed), 1);

    feedback.push((held.unwrap(), true));
    while let Some(item) = session.next_item(&mut feedback).await {
        assert!(matches!(item, TraversalItem::Failure(failure)
            if failure.path.as_str() == "dir"));
    }
    let outcome = session.finish().await;
    assert!(matches!(
        outcome,
        Err(TraversalTerminalFailure::ConsumerSource(error))
            if error.class() == FailureClass::Conflict
    ));
    assert_eq!(after.fresh_stats.load(Ordering::Relaxed), 3);
    assert_eq!(after.listings.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn missing_last_child_during_verification_cannot_complete() {
    let (initial, before) = fixture(vec![Ok(page(&["file"])), Ok(page(&["later"]))], None);
    before.fail_inline.store(true, Ordering::Relaxed);
    let (new, after) = fixture(vec![], None);
    after.missing.store(true, Ordering::Relaxed);
    let mut request = TraversalRequest::new(StoragePath::root())
        .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let storage = new.clone();
            Box::pin(async move { Ok(storage) })
        }),
    )
    .unwrap();
    while let Some(item) = session.next_item(&mut Vec::new()).await {
        assert!(matches!(item, TraversalItem::Failure(_)));
    }
    assert!(
        matches!(session.finish().await, Err(TraversalTerminalFailure::ConsumerSource(f)) if f.class()==FailureClass::NotFound)
    );
    assert!(status.failure_signal().failure().is_some());
}

#[tokio::test(start_paused = true)]
async fn mixed_listing_errors_cannot_be_erased_by_a_clean_replay() {
    let mut mixed = page(&[]);
    for (name, class) in [
        ("reset", FailureClass::Connectivity),
        ("denied", FailureClass::PermissionDenied),
    ] {
        let error = EntryOperationFailure::new(
            StoragePath::new(name).unwrap(),
            Operation::Traverse,
            class,
            Transience::Permanent,
            "fixture child",
        )
        .unwrap();
        mixed.push_failure(crate::storage::listing::ChildFailure::from_failure(
            &StoragePath::root(),
            error,
        ));
    }
    let (initial, _) = fixture(vec![Ok(mixed.clone())], None);
    let (new, _) = fixture(vec![], None);
    let (mut listing, signal, counters) = setup(&initial, new);
    let (retained, _) = listing.next().await.unwrap().unwrap();
    assert_eq!(retained.failures.len(), 2);
    listing.connection.publish_terminal();
    assert!(
        signal.failure().is_some(),
        "initial page lost the first network failure"
    );
    assert_eq!(counters.snapshot().reconnect_attempts, 0);
    let (initial, _) = fixture(vec![Err(network_failure())], None);
    let (new, _) = fixture(vec![Ok(mixed)], None);
    let (mut listing, signal, counters) = setup(&initial, new);
    assert!(
        matches!(listing.next().await,Err(StorageRoleFailure::Entry(f)) if f.class()==FailureClass::PermissionDenied)
    );
    listing.connection.publish_terminal();
    assert!(signal.failure().is_some());
    assert_eq!(counters.snapshot().successful_recoveries, 0);
}

#[tokio::test(start_paused = true)]
async fn replay_page_must_fit_before_discarding_an_already_delivered_prefix() {
    let names: Vec<_> = (0..256)
        .map(|i| format!("{i:03}{}", "a".repeat(120)))
        .collect();
    let all: Vec<_> = names.iter().map(String::as_str).collect();
    let mut pages: Vec<_> = all.chunks(2).map(|chunk| Ok(page(chunk))).collect();
    pages.push(Err(network_failure()));
    let (initial, _) = fixture(pages, None);
    let (new, _) = fixture(vec![Ok(page(&all))], None);
    let mut request = TraversalRequest::new(StoragePath::root());
    request.consumer_completion_budget = NonZeroUsize::new(32768);
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let storage = new.clone();
            Box::pin(async move { Ok(storage) })
        }),
    )
    .unwrap();
    let mut feedback = Vec::new();
    let mut count = 0;
    while let Some(item) = session.next_item(&mut feedback).await {
        if let TraversalItem::ConsumerEntry(stage) = item {
            count += 1;
            feedback.push((stage.0, true));
        }
    }
    assert_eq!(count, all.len());
    assert_eq!(status.counters().reconnect_attempts, 1);
    assert!(matches!(
        session.finish().await,
        Err(TraversalTerminalFailure::ConsumerCompletionBudgetExceeded { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn a_metadata_timeout_does_not_hide_an_independent_permission_failure() {
    let (initial, before) = fixture(vec![Ok(page(&["file"]))], None);
    before.mixed.store(true, Ordering::Relaxed);
    let mut request = TraversalRequest::new(StoragePath::root()).observation_plan(
        ObservationPlan::default()
            .with_acl(ObservationMode::BestEffort)
            .with_xattrs(ObservationMode::BestEffort)
            .with_timestamps(ObservationMode::BestEffort),
    );
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(|| Box::pin(async { Ok(fixture(vec![], None).0) })),
    )
    .unwrap();
    let mut families = Vec::new();
    while let Some(item) = session.next_item(&mut Vec::new()).await {
        let TraversalItem::ObservationFailure(fact) = item else {
            panic!("unexpected {item:?}")
        };
        assert_eq!(fact.path.as_str(), "file");
        families.push(fact.family);
    }
    assert_eq!(
        families,
        [
            crate::model::MetadataFamily::Acl,
            crate::model::MetadataFamily::Xattrs
        ]
    );
    assert!(
        matches!(session.finish().await,Err(TraversalTerminalFailure::Session(reason)) if reason.class()==FailureClass::PermissionDenied)
    );
    assert_eq!(status.counters().reconnect_attempts, 0);
    assert_eq!(
        status.failure_signal().failure().unwrap().kind,
        RemoteScanFailureKind::OperationTimedOut
    );
}

#[path = "capability_tests.rs"]
mod capability_tests;

#[path = "session_tests.rs"]
mod session_tests;
