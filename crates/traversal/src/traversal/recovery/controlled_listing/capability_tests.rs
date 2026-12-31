//! Exercise ordinary and consumer-completed recovery with the same connected roles.
use super::*;
use crate::DslTraversalFilter;
use crate::model::{
    MetadataFamily, MetadataRequirements, ObservationSupport, TimestampField, TimestampFields,
};
use crate::traversal::{
    RemoteScanFailure, TraversalCandidate, TraversalConfigurationError, TraversalDecision,
    TraversalFilter, TraversalOrder, TraversalReconnect, TraversalRecoveryCounters,
};

fn reconnect(storage: Storage) -> TraversalReconnect {
    Arc::new(move || {
        let next = storage.clone();
        Box::pin(async move { Ok(next) })
    })
}

fn supported() -> MetadataCapabilities {
    MetadataCapabilities::default().with(MetadataFamily::Timestamps, ObservationSupport::Supported)
}

fn modified_request() -> TraversalRequest {
    TraversalRequest::new(StoragePath::root())
        .filter(Arc::new(
            DslTraversalFilter::parse(Some("modified < 7d"), None).unwrap(),
        ))
        .observation_plan(ObservationPlan::default().with_timestamps(ObservationMode::InlineOnly))
}

#[tokio::test(start_paused = true)]
async fn reconnect_refuses_missing_fields_before_probing_or_reporting_success() {
    for resume in [
        TraversalRecoveryResume::RestartRoot,
        TraversalRecoveryResume::Checkpoint,
    ] {
        for support in [
            ObservationSupport::Unknown,
            ObservationSupport::Unsupported,
            ObservationSupport::NotApplicable,
        ] {
            let (initial, _) =
                fixture_with_capabilities(vec![Err(network_failure())], None, supported());
            let caps = supported().with_timestamp_field(TimestampField::Modified, support);
            let (new, after) = fixture_with_capabilities(vec![], None, caps);
            let request = modified_request().order(TraversalOrder::Blocks);
            let (mut session, status) = recoverable_traversal(
                &initial,
                request,
                TraversalRecoveryPolicy { resume, ..policy() },
                reconnect(new),
            )
            .unwrap();
            let mut resumed = 0;
            while let Some(item) = session.next_item(&mut Vec::new()).await {
                if matches!(item, TraversalItem::Resumed(_)) {
                    resumed += 1;
                }
            }
            assert_eq!(
                session.finish().await,
                Err(TraversalTerminalFailure::Configuration(
                    TraversalConfigurationError::UnsupportedTimestampField(
                        TimestampField::Modified
                    )
                ))
            );
            assert_eq!((after.listings.load(Ordering::Relaxed), resumed), (0, 0));
            assert_eq!(after.stats.load(Ordering::Relaxed), 0);
            assert_eq!(
                status.counters(),
                TraversalRecoveryCounters {
                    network_faults: 1,
                    reconnect_attempts: 1,
                    successful_recoveries: 0,
                }
            );
            assert!(status.failure_signal().failure().is_none());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn controlled_reconnect_compares_effective_time_support() {
    let explicit =
        supported().with_timestamp_field(TimestampField::Modified, ObservationSupport::Supported);
    for (before, after) in [(supported(), explicit), (explicit, supported())] {
        let (initial, _) = fixture_with_capabilities(vec![Err(network_failure())], None, before);
        let (new, roles) = fixture_with_capabilities(vec![], None, after);
        let mut request = modified_request();
        request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
        let (mut session, status) =
            recoverable_traversal(&initial, request, policy(), reconnect(new)).unwrap();
        assert!(session.next_item(&mut Vec::new()).await.is_none());
        let result = session.finish().await;
        assert!(
            matches!(result, Ok(TraversalOutcome::Completed(_))),
            "{result:?}"
        );
        assert_eq!(roles.listings.load(Ordering::Relaxed), 1);
        assert_eq!(status.counters().successful_recoveries, 1);
        assert!(status.failure_signal().failure().is_none());
    }
}

// A second reset must not let a later connection reuse the previous admission.
#[tokio::test(start_paused = true)]
async fn every_probe_checks_all_fields_before_reading_the_failed_page() {
    #[derive(Debug)]
    struct NeedsAccessAndModification;
    impl TraversalFilter for NeedsAccessAndModification {
        fn required_metadata(&self) -> MetadataRequirements {
            MetadataRequirements::NONE
        }
        fn required_timestamp_fields(&self) -> TimestampFields {
            TimestampFields::MODIFIED.with(TimestampField::Accessed)
        }
        fn decide(&self, _: &TraversalCandidate<'_>) -> TraversalDecision {
            unreachable!("all listings fail before delivering a candidate")
        }
    }

    let (initial, _) = fixture_with_capabilities(vec![Err(network_failure())], None, supported());
    let (broken, first) =
        fixture_with_capabilities(vec![Err(network_failure())], None, supported());
    let caps =
        supported().with_timestamp_field(TimestampField::Accessed, ObservationSupport::Unknown);
    let (rejected, second) = fixture_with_capabilities(vec![Err(network_failure())], None, caps);
    let calls = AtomicUsize::new(0);
    let request = TraversalRequest::new(StoragePath::root())
        .filter(Arc::new(NeedsAccessAndModification))
        .observation_plan(ObservationPlan::default().with_timestamps(ObservationMode::Required));
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let next = if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                broken.clone()
            } else {
                rejected.clone()
            };
            Box::pin(async move { Ok(next) })
        }),
    )
    .unwrap();
    assert!(session.next_item(&mut Vec::new()).await.is_none());
    assert_eq!(
        session.finish().await,
        Err(TraversalTerminalFailure::Configuration(
            TraversalConfigurationError::UnsupportedTimestampField(TimestampField::Accessed)
        ))
    );
    assert_eq!(first.listings.load(Ordering::Relaxed), 1);
    assert_eq!(second.listings.load(Ordering::Relaxed), 0);
    assert_eq!(
        status.counters(),
        TraversalRecoveryCounters {
            network_faults: 1,
            reconnect_attempts: 2,
            successful_recoveries: 0,
        }
    );
    assert!(status.failure_signal().failure().is_none());
}

#[tokio::test(start_paused = true)]
async fn controlled_reconnect_still_rejects_changed_effective_capabilities() {
    let stale =
        supported().with_timestamp_field(TimestampField::Modified, ObservationSupport::Unknown);
    let degraded = MetadataCapabilities::default()
        .with_timestamp_field(TimestampField::Accessed, ObservationSupport::Supported)
        .with_timestamp_field(TimestampField::Created, ObservationSupport::Supported);
    let acl = supported().with(MetadataFamily::Acl, ObservationSupport::Supported);
    // A disconnected role can change its cached answers before reconnect returns.
    for (invalidated, replacement) in [
        (
            supported(),
            supported().with_timestamp_field(TimestampField::Accessed, ObservationSupport::Unknown),
        ),
        (
            supported(),
            supported()
                .with_timestamp_field(TimestampField::Modified, ObservationSupport::Unsupported),
        ),
        (supported(), acl),
        (stale, degraded),
        (stale, stale),
        (acl, acl),
    ] {
        let (initial, old) =
            fixture_with_capabilities(vec![Err(network_failure())], None, supported());
        let (new, roles) = fixture_with_capabilities(vec![], None, replacement);
        let mut request = modified_request();
        request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
        let (mut session, status) = recoverable_traversal(
            &initial,
            request,
            policy(),
            Arc::new(move || {
                *old.capabilities.write() = invalidated;
                let next = new.clone();
                Box::pin(async move { Ok(next) })
            }),
        )
        .unwrap();
        assert!(session.next_item(&mut Vec::new()).await.is_none());
        let result = session.finish().await;
        assert!(
            matches!(&result, Err(TraversalTerminalFailure::Session(f)) if f.class()==FailureClass::Conflict),
            "{result:?}"
        );
        assert_eq!(roles.stats.load(Ordering::Relaxed), 0);
        assert_eq!(roles.listings.load(Ordering::Relaxed), 0);
        assert_eq!(status.counters().successful_recoveries, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn ordinary_recovery_accepts_changes_outside_the_filter_and_preserves_reporting() {
    let (initial, _) = fixture_with_capabilities(vec![Err(network_failure())], None, supported());
    let caps =
        supported().with_timestamp_field(TimestampField::Accessed, ObservationSupport::Unknown);
    let (new, roles) = fixture_with_capabilities(vec![], None, caps);
    let (mut session, status) =
        recoverable_traversal(&initial, modified_request(), policy(), reconnect(new)).unwrap();
    assert!(matches!(
        session.next_item(&mut Vec::new()).await,
        Some(TraversalItem::Resumed(_))
    ));
    assert!(session.next_item(&mut Vec::new()).await.is_none());
    assert!(matches!(
        session.finish().await,
        Ok(TraversalOutcome::Completed(_))
    ));
    assert_eq!(roles.listings.load(Ordering::Relaxed), 2); // probe, then replay
    assert_eq!(status.counters().successful_recoveries, 1);
    assert!(status.failure_signal().failure().is_none());
}

#[tokio::test(start_paused = true)]
async fn metadata_probe_cannot_run_on_a_rejected_connection() {
    // "file" fails once and may already be queued by the original attempt
    // when its full observation succeeds. "other" fails every inline read.
    for name in ["file", "other"] {
        let (initial, before) =
            fixture_with_capabilities(vec![Ok(page(&[name]))], None, supported());
        before.fail_inline.store(true, Ordering::Relaxed);
        let (new, after) = fixture(vec![], None);
        let (mut session, status) =
            recoverable_traversal(&initial, modified_request(), policy(), reconnect(new)).unwrap();
        let mut entries = Vec::new();
        while let Some(item) = session.next_item(&mut Vec::new()).await {
            match item {
                TraversalItem::Resumed(_) => panic!("rejected connection was installed"),
                TraversalItem::Entry(entry) => entries.push(entry.path().as_str().to_owned()),
                _ => {}
            }
        }
        assert!(
            entries.is_empty() || (name == "file" && entries == ["file"]),
            "{entries:?}"
        );
        assert_eq!(
            session.finish().await,
            Err(TraversalTerminalFailure::Configuration(
                TraversalConfigurationError::UnsupportedTimestampField(TimestampField::Modified)
            ))
        );
        assert_eq!(after.stats.load(Ordering::Relaxed), 0);
        assert_eq!(after.listings.load(Ordering::Relaxed), 0);
        assert_eq!(status.counters().successful_recoveries, 0);
        assert!(status.failure_signal().failure().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn controlled_recovery_keeps_the_admission_across_repeated_disconnects() {
    let (initial, old) = fixture_with_capabilities(vec![Err(network_failure())], None, supported());
    let explicit =
        supported().with_timestamp_field(TimestampField::Modified, ObservationSupport::Supported);
    let (middle, intermediate) =
        fixture_with_capabilities(vec![Err(network_failure())], None, explicit);
    let (last, roles) = fixture_with_capabilities(vec![], None, supported());
    let mut request = modified_request();
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let calls = AtomicUsize::new(0);
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let next = if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                *old.capabilities.write() = MetadataCapabilities::default();
                middle.clone()
            } else {
                *intermediate.capabilities.write() = MetadataCapabilities::default();
                last.clone()
            };
            Box::pin(async move { Ok(next) })
        }),
    )
    .unwrap();
    assert!(session.next_item(&mut Vec::new()).await.is_none());
    let result = session.finish().await;
    assert!(
        matches!(result, Ok(TraversalOutcome::Completed(_))),
        "{result:?}"
    );
    assert_eq!(roles.listings.load(Ordering::Relaxed), 1);
    assert_eq!(status.counters().reconnect_attempts, 2);
    assert_eq!(status.counters().successful_recoveries, 1);
    assert!(status.failure_signal().failure().is_none());
}

#[tokio::test(start_paused = true)]
async fn concurrent_and_late_failures_share_the_original_capability_conflict() {
    let changed =
        supported().with_timestamp_field(TimestampField::Accessed, ObservationSupport::Unknown);
    let (initial, old) = fixture_with_capabilities(vec![], None, supported());
    let (new, _) = fixture_with_capabilities(vec![], None, changed);
    let (listing, _, counters) = setup(&initial, new);
    let connection = listing.connection;
    let lease = connection.lease();
    let fault = RemoteScanFailure {
        backend: initial.kind(),
        operation: Operation::Traverse,
        path: StoragePath::root(),
        kind: RemoteScanFailureKind::ConnectionLost,
        operation_timeout: Duration::from_millis(500),
        source: Some(network_failure()),
    };
    *old.capabilities.write() = changed;
    let (first, second) = tokio::join!(
        connection.retry(&lease, fault.clone()),
        connection.retry(&lease, fault.clone()),
    );
    let late = connection.retry(&lease, fault).await;
    for result in [first, second, late] {
        assert!(
            matches!(result, Err(StorageRoleFailure::Session(f)) if f.class() == FailureClass::Conflict)
        );
    }
    assert_eq!(lease.generation(), connection.lease().generation());
    assert_eq!(
        counters.snapshot(),
        TraversalRecoveryCounters {
            network_faults: 1,
            reconnect_attempts: 1,
            successful_recoveries: 0,
        }
    );
}
