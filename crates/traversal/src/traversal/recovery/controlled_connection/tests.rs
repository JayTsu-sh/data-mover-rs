use std::future::pending;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use tokio::sync::Notify;

use super::*;
use crate::model::{BackendIdentity, MetadataObservations, ObservationPlan, StoragePath};
use crate::storage::backends::local::test_identity;
use crate::storage::{
    BackendCapabilities, CapabilityAvailability, ListRequest, ListingStream, Metadata,
    MetadataMutation, Namespace, SourceDescriptor, StorageBuilder, UnsupportedReason,
};
use crate::traversal::{RemoteScanFailureKind, TraversalRecoveryCounters, TraversalRecoveryResume};

struct Fixture(&'static [u8]);

#[async_trait]
impl Namespace for Fixture {
    async fn stat(&self, _: &StoragePath, _: bool) -> Result<SourceDescriptor, StorageRoleFailure> {
        unreachable!("the connection coordinator does not read paths")
    }

    fn list(&self, _: ListRequest) -> ListingStream {
        unreachable!("the connection coordinator does not read listings")
    }

    fn listing_resume_key(&self) -> &[u8] {
        self.0
    }
}

#[async_trait]
impl Metadata for Fixture {
    async fn observe(
        &self,
        _: &StoragePath,
        _: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        unreachable!("the connection coordinator does not observe metadata")
    }

    async fn apply(
        &self,
        _: &StoragePath,
        _: MetadataMutation,
        _: CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        unreachable!("the connection coordinator never writes metadata")
    }
}

fn identity() -> BackendIdentity {
    test_identity("controlled-recovery-fixture")
}

fn storage(listing: &'static [u8]) -> Storage {
    let roles = Arc::new(Fixture(listing));
    let no = CapabilityAvailability::Unsupported(UnsupportedReason::new("scan fixture").unwrap());
    StorageBuilder::new(
        identity(),
        BackendCapabilities::new(
            no.clone(),
            no,
            CapabilityAvailability::Supported,
            CapabilityAvailability::Supported,
        ),
    )
    .namespace(roles.clone())
    .metadata(roles)
    .build()
    .unwrap()
}

fn fault(path: &str, diagnostic: &'static str) -> RemoteScanFailure {
    RemoteScanFailure {
        backend: identity().kind(),
        operation: Operation::Traverse,
        path: StoragePath::new(path).unwrap(),
        kind: RemoteScanFailureKind::ConnectionLost,
        operation_timeout: Duration::from_millis(100),
        source: Some(StorageRoleFailure::Session(
            BackendSessionFailure::new(
                Operation::Traverse,
                FailureClass::Connectivity,
                Transience::Transient,
                diagnostic,
            )
            .unwrap(),
        )),
    }
}

fn fixture(reconnect: TraversalReconnect) -> Connection {
    let (sender, _) = watch::channel(TraversalRecoveryState::Running { recoveries: 0 });
    Connection::new(
        &storage(b"original"),
        TraversalRecoveryPolicy {
            resume: TraversalRecoveryResume::RestartRoot,
            operation_timeout: Some(Duration::from_millis(100)),
            recovery_window: Duration::from_millis(80),
        },
        reconnect,
        sender,
        ScanFailureSignal::new(identity().kind(), Some(Duration::from_millis(100))),
        Arc::new(RecoveryCounters::default()),
        CancellationToken::new(),
    )
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn concurrent_failed_reads_share_reconnect_and_wait_for_both_verifications() {
    let connection = fixture(Arc::new(|| Box::pin(async { Ok(storage(b"original")) })));
    let previous = connection.lease();
    let (one, two) = tokio::join!(
        connection.retry(&previous, fault("first", "first fault")),
        connection.retry(&previous, fault("second", "second fault")),
    );
    let (one, two) = (one.unwrap(), two.unwrap());
    assert_eq!(one.deadline, two.deadline);
    assert_ne!(previous.generation(), one.lease.generation());
    assert!(one.lease.same_generation(&two.lease));
    connection.verified(&two).unwrap();
    assert!(matches!(
        *connection.0.status.borrow(),
        TraversalRecoveryState::Recovering { .. }
    ));
    connection.verified(&one).unwrap();
    assert!(matches!(
        *connection.0.status.borrow(),
        TraversalRecoveryState::Running { recoveries: 1 }
    ));
    let stale = connection
        .retry(&previous, fault("stale", "from the retired connection"))
        .await
        .unwrap();
    assert!(stale.lease.same_generation(&one.lease));
    assert_eq!(stale.deadline, one.deadline);
    connection.verified(&stale).unwrap();
    assert_eq!(
        connection.0.counters.snapshot(),
        TraversalRecoveryCounters {
            network_faults: 1,
            reconnect_attempts: 1,
            successful_recoveries: 1,
        }
    );
    assert!(connection.0.failure.failure().is_none());
    let next = connection
        .retry(&stale.lease, fault("latest", "a later fault"))
        .await
        .unwrap();
    assert!(next.deadline > one.deadline);
    connection.verified(&next).unwrap();
    let counters = connection.0.counters.snapshot();
    assert_eq!(counters.network_faults, 2);
    assert_eq!(counters.successful_recoveries, 2);
}

#[tokio::test(start_paused = true)]
async fn subsequent_reconnect_during_verification_cannot_extend_the_first_window() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let connection = fixture(Arc::new(move || {
        let attempt = attempts.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            if attempt == 0 {
                Ok(storage(b"original"))
            } else {
                pending().await
            }
        })
    }));
    let started = Instant::now();
    let retry = connection
        .retry(&connection.lease(), fault("first", "original failure"))
        .await
        .unwrap();
    sleep(Duration::from_millis(27)).await;
    let failed = connection
        .again(&retry, fault("retry", "replacement failure"))
        .await;
    assert_eq!(Instant::now() - started, Duration::from_millis(80));
    assert!(
        matches!(failed, Err(StorageRoleFailure::Session(error)) if error.diagnostic() == "original failure")
    );
    assert!(connection.0.failure.failure().is_none());
    connection.publish_terminal();
    assert_eq!(
        connection.0.failure.failure().unwrap().path.as_str(),
        "first"
    );
    assert_eq!(
        connection.0.counters.snapshot(),
        TraversalRecoveryCounters {
            network_faults: 1,
            reconnect_attempts: 2,
            successful_recoveries: 0,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn cancellation_of_waiters_does_not_publish_a_network_terminal_or_install_late_roles() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let connection = fixture(Arc::new({
        let (started, release) = (started.clone(), release.clone());
        move || {
            let (started, release) = (started.clone(), release.clone());
            Box::pin(async move {
                started.notify_one();
                release.notified().await;
                Ok(storage(b"original"))
            })
        }
    }));
    let previous = connection.lease();
    let first = connection.retry(&previous, fault("first", "first fault"));
    let second = connection.retry(&previous, fault("second", "second fault"));
    let abort = async {
        started.notified().await;
        connection.cancel().cancel();
        release.notify_one();
    };
    let (first, second, ()) = tokio::join!(first, second, abort);
    assert!(
        matches!(first, Err(StorageRoleFailure::Session(error)) if error.class() == FailureClass::Cancelled)
    );
    assert!(
        matches!(second, Err(StorageRoleFailure::Session(error)) if error.class() == FailureClass::Cancelled)
    );
    assert!(connection.lease().same_generation(&previous));
    assert!(connection.0.failure.failure().is_none());
    assert_eq!(connection.0.counters.snapshot().reconnect_attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn changed_listing_semantics_or_auth_refusal_end_recovery_on_first_attempt() {
    let connectors: [(TraversalReconnect, FailureClass); 2] = [
        (
            Arc::new(|| Box::pin(async { Ok(storage(b"other")) })),
            FailureClass::Conflict,
        ),
        (
            Arc::new(|| {
                Box::pin(async {
                    let cause = BackendSessionFailure::new(
                        Operation::Connect,
                        FailureClass::Authentication,
                        Transience::Permanent,
                        "fixture refused credentials",
                    )
                    .unwrap();
                    Err(BackendConnectError::from_roles(identity().kind(), &cause))
                })
            }),
            FailureClass::Authentication,
        ),
    ];
    for (reconnect, class) in connectors {
        let connection = fixture(reconnect);
        let failed = connection
            .retry(&connection.lease(), fault("first", "original failure"))
            .await;
        assert!(
            matches!(failed, Err(StorageRoleFailure::Session(error)) if error.class() == class)
        );
        assert!(connection.0.failure.failure().is_none());
        assert!(matches!(&connection.0.state.lock().terminal, Some(terminal)
            if matches!(&terminal.reason, StorageRoleFailure::Session(error) if error.class() == class)));
        connection.publish_terminal();
        assert_eq!(
            connection.0.failure.failure().unwrap().path.as_str(),
            "first"
        );
        assert_eq!(connection.0.counters.snapshot().reconnect_attempts, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_abandoned_original_read_does_not_count_as_verified() {
    let connection = fixture(Arc::new(|| Box::pin(async { Ok(storage(b"original")) })));
    let previous = connection.lease();
    let (first, second) = tokio::join!(
        connection.retry(&previous, fault("first", "original failure")),
        connection.retry(&previous, fault("second", "other read failed")),
    );
    drop(first.unwrap());
    let second = second.unwrap();
    connection.verified(&second).unwrap();
    assert_eq!(connection.0.counters.snapshot().successful_recoveries, 0);
    assert_eq!(
        connection.0.state.lock().active.as_ref().unwrap().pending,
        0
    );
    assert!(connection.0.failure.failure().is_none());
}

#[tokio::test(start_paused = true)]
async fn verification_cannot_publish_recovery_at_or_after_the_deadline() {
    let connection = fixture(Arc::new(|| Box::pin(async { Ok(storage(b"original")) })));
    let retry = connection
        .retry(&connection.lease(), fault("first", "original failure"))
        .await
        .unwrap();
    sleep_until(retry.deadline).await;
    assert!(
        matches!(connection.verified(&retry), Err(StorageRoleFailure::Session(error)) if error.diagnostic() == "original failure")
    );
    assert_eq!(connection.0.counters.snapshot().successful_recoveries, 0);
}

#[tokio::test(start_paused = true)]
async fn delayed_old_generation_failure_cannot_open_a_fresh_window() {
    let connection = fixture(Arc::new(|| Box::pin(async { Ok(storage(b"original")) })));
    let previous = connection.lease();
    let initial = connection
        .retry(&previous, fault("first", "original failure"))
        .await
        .unwrap();
    connection.verified(&initial).unwrap();
    sleep_until(initial.deadline + Duration::from_millis(1)).await;
    let elapsed = Instant::now();
    let result = connection
        .retry(&previous, fault("parked", "old stream reported late"))
        .await;
    assert_eq!(Instant::now(), elapsed);
    assert!(
        matches!(result, Err(StorageRoleFailure::Session(error)) if error.diagnostic() == "original failure")
    );
    assert_eq!(
        connection.0.counters.snapshot(),
        TraversalRecoveryCounters {
            network_faults: 1,
            reconnect_attempts: 1,
            successful_recoveries: 1,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn replacement_fault_while_catching_up_keeps_the_original_deadline() {
    let connection = fixture(Arc::new(|| Box::pin(async { Ok(storage(b"original")) })));
    let previous = connection.lease();
    let initial = connection
        .retry(&previous, fault("first", "original failure"))
        .await
        .unwrap();
    connection.verified(&initial).unwrap();
    let catch_up = connection
        .retry(&previous, fault("parked", "old stream reported late"))
        .await
        .unwrap();
    let replacement = connection
        .again(&catch_up, fault("parked", "catch-up read failed"))
        .await
        .unwrap();
    assert_eq!(replacement.deadline, initial.deadline);
    assert_ne!(replacement.lease.generation(), catch_up.lease.generation());
    connection.verified(&replacement).unwrap();
    assert_eq!(
        connection.0.counters.snapshot(),
        TraversalRecoveryCounters {
            network_faults: 1,
            reconnect_attempts: 2,
            successful_recoveries: 1,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn detached_reconnect_keeps_the_gate_until_native_cleanup_completes() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let attempts = Arc::new(AtomicUsize::new(0));
    let connection = fixture(Arc::new({
        let (started, release, attempts) = (started.clone(), release.clone(), attempts.clone());
        move || {
            let (started, release) = (started.clone(), release.clone());
            let attempt = attempts.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                if attempt == 0 {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(storage(b"original"))
            })
        }
    }));
    let previous = connection.lease();
    let mut first = Box::pin(connection.retry(&previous, fault("first", "original")));
    tokio::select! {
        () = started.notified() => {},
        _ = &mut first => panic!("first reconnect finished before fixture released it"),
    }
    drop(first);
    let later = connection.retry(&previous, fault("second", "another read"));
    let clean_up = async {
        sleep(Duration::from_millis(26)).await;
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        release.notify_one();
    };
    let (result, ()) = tokio::join!(later, clean_up);
    assert!(result.is_ok());
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn unclassified_reconnect_failure_is_not_a_retry_authorization() {
    let connection = fixture(Arc::new(|| {
        Box::pin(async {
            Err(BackendConnectError::new(
                identity().kind(),
                "unclassified refusal",
            ))
        })
    }));
    let result = connection
        .retry(&connection.lease(), fault("a", "lost"))
        .await;
    assert!(result.is_err());
    assert_eq!(connection.0.counters.snapshot().reconnect_attempts, 1);
}
