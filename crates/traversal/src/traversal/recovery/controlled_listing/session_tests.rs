use super::*;
#[tokio::test(start_paused = true)]
async fn cancellation_during_reconnect_does_not_invent_a_listing_error() {
    let (initial, _) = fixture(vec![Err(network_failure())], None);
    let mut request = TraversalRequest::new(StoragePath::root());
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let cancel = request.cancel.clone();
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            cancel.cancel();
            Box::pin(pending())
        }),
    )
    .unwrap();
    assert!(session.next_item(&mut Vec::new()).await.is_none());
    assert!(matches!(
        session.finish().await,
        Ok(TraversalOutcome::Cancelled)
    ));
    assert!(status.failure_signal().failure().is_none());
}

#[tokio::test(start_paused = true)]
async fn link_retry_keeps_metadata_and_waits_for_native_operation_slot() {
    let link = ListedChild::new("link", EntryKind::Symlink, None, source("link")).unwrap();
    let (initial, before) = fixture(vec![Ok(ListingPage::new(vec![link], vec![], 0))], None);
    before.slow_link.store(true, Ordering::Relaxed);
    let (new, after) = fixture(vec![], None);
    let mut request = TraversalRequest::new(StoragePath::root())
        .max_inflight_operations(NonZeroUsize::MIN)
        .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let start = Instant::now();
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let new = new.clone();
            Box::pin(async move { Ok(new) })
        }),
    )
    .unwrap();
    let mut feedback = Vec::new();
    let mut entries = 0;
    let mut failures = 0;
    while let Some(item) = session.next_item(&mut feedback).await {
        match item {
            TraversalItem::ConsumerEntry(stage) => {
                entries += 1;
                feedback.push((stage.0, true));
            }
            TraversalItem::ObservationFailure(_) => failures += 1,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(matches!(
        session.finish().await,
        Ok(TraversalOutcome::Completed(_))
    ));
    assert_eq!(status.counters().successful_recoveries, 1);
    assert_eq!((entries, failures), (1, 1));
    assert_eq!(after.link_metadata.load(Ordering::Relaxed), 0);
    assert!(start.elapsed() >= Duration::from_millis(800));
}

#[derive(Debug)]
struct NeedsAcl;

impl crate::traversal::TraversalFilter for NeedsAcl {
    fn required_metadata(&self) -> crate::model::MetadataRequirements {
        crate::model::MetadataRequirements::NONE.with(crate::model::MetadataFamily::Acl)
    }
    fn decide(
        &self,
        candidate: &crate::traversal::TraversalCandidate<'_>,
    ) -> crate::traversal::TraversalDecision {
        crate::traversal::TraversalDecision::unfiltered(candidate.kind)
    }
}

#[tokio::test(start_paused = true)]
async fn listing_diagnostic_survives_filter_dependency_reconnect() {
    for with_error in [false, true] {
        let mut raw = page(&["file"]);
        if with_error {
            let denied = EntryOperationFailure::new(
                StoragePath::new("denied").unwrap(),
                Operation::Traverse,
                FailureClass::PermissionDenied,
                Transience::Permanent,
                "fixture denied",
            )
            .unwrap();
            raw.push_failure(crate::storage::listing::ChildFailure::from_failure(
                &StoragePath::root(),
                denied,
            ));
        }
        let (initial, before) = fixture(vec![Ok(raw)], None);
        before.fail_inline.store(true, Ordering::Relaxed);
        let mut request = TraversalRequest::new(StoragePath::root())
            .filter(Arc::new(NeedsAcl))
            .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
        request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
        let cancel = request.cancel.clone();
        let (mut session, _) = recoverable_traversal(
            &initial,
            request,
            policy(),
            Arc::new(move || {
                cancel.cancel();
                Box::pin(pending())
            }),
        )
        .unwrap();
        let mut denied = 0;
        while let Some(item) = session.next_item(&mut Vec::new()).await {
            if matches!(item,TraversalItem::Failure(f) if f.path.as_str()=="denied") {
                denied += 1;
            }
        }
        if !with_error {
            assert_eq!(denied, 0);
            assert!(matches!(
                session.finish().await,
                Ok(TraversalOutcome::Cancelled)
            ));
            continue;
        }
        assert_eq!(denied, 1);
        assert!(
            matches!(session.finish().await,Err(TraversalTerminalFailure::ConsumerSource(f)) if f.class()==FailureClass::PermissionDenied)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn missing_link_attribute_is_not_a_missing_link() {
    let link = ListedChild::new("link", EntryKind::Symlink, None, source("link")).unwrap();
    let (initial, before) = fixture(vec![Ok(ListingPage::new(vec![link], vec![], 0))], None);
    before.fail_inline.store(true, Ordering::Relaxed);
    let mut request = TraversalRequest::new(StoragePath::root())
        .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let (mut session, _) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(|| Box::pin(pending())),
    )
    .unwrap();
    while let Some(item) = session.next_item(&mut Vec::new()).await {
        assert!(matches!(item, TraversalItem::Failure(_)));
    }
    assert!(
        matches!(session.finish().await,Err(TraversalTerminalFailure::ConsumerSource(f)) if f.class()==FailureClass::Conflict)
    );
}

#[tokio::test(start_paused = true)]
async fn cancelled_link_retry_drains_prior_acl_once() {
    let link = ListedChild::new("link", EntryKind::Symlink, None, source("link")).unwrap();
    let (initial, before) = fixture(vec![Ok(ListingPage::new(vec![link], vec![], 0))], None);
    before.slow_link.store(true, Ordering::Relaxed);
    let mut request = TraversalRequest::new(StoragePath::root())
        .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let cancel = request.cancel.clone();
    let waiting = Arc::new(tokio::sync::Notify::new());
    let started = waiting.clone();
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            started.notify_one();
            Box::pin(pending())
        }),
    )
    .unwrap();
    waiting.notified().await;
    cancel.cancel();
    assert!(matches!(
        session.next_item(&mut Vec::new()).await,
        Some(TraversalItem::ObservationFailure(_))
    ));
    assert!(session.next_item(&mut Vec::new()).await.is_none());
    assert!(matches!(
        session.finish().await,
        Ok(TraversalOutcome::Cancelled)
    ));
    assert!(status.failure_signal().failure().is_none());
}

#[tokio::test(start_paused = true)]
async fn inline_filter_error_drains_child_once() {
    let (initial, _) = fixture(vec![Ok(page(&["unsupported"]))], None);
    let mut request = TraversalRequest::new(StoragePath::root())
        .filter(Arc::new(NeedsAcl))
        .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let (mut session, _) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(|| Box::pin(pending())),
    )
    .unwrap();
    assert!(
        matches!(session.next_item(&mut Vec::new()).await, Some(TraversalItem::Failure(f)) if f.path.as_str()=="unsupported")
    );
    assert!(session.next_item(&mut Vec::new()).await.is_none());
    assert!(
        matches!(session.finish().await,Err(TraversalTerminalFailure::ConsumerSource(f)) if f.class()==FailureClass::Unsupported)
    );
}

#[tokio::test(start_paused = true)]
async fn concurrent_waiters_emit_shared_conflict_once() {
    let (initial, before) = fixture(vec![Ok(page(&["file", "other"]))], None);
    before.fail_inline.store(true, Ordering::Relaxed);
    let (new, after) = fixture(vec![], None);
    after.replace_child.store(true, Ordering::Relaxed);
    let mut request = TraversalRequest::new(StoragePath::root())
        .max_inflight_operations(NonZeroUsize::new(2).unwrap())
        .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let new = new.clone();
            Box::pin(async move {
                tokio::task::yield_now().await;
                Ok(new)
            })
        }),
    )
    .unwrap();
    let mut failures = Vec::new();
    while let Some(item) = session.next_item(&mut Vec::new()).await {
        match item {
            TraversalItem::Failure(f) => failures.push(f.path),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(
        matches!(session.finish().await,Err(TraversalTerminalFailure::ConsumerSource(f)) if f.class()==FailureClass::Conflict)
    );
    assert_eq!(status.counters().network_faults, 1);
    assert_eq!(failures.len(), 1, "{failures:?}");
}

#[tokio::test(start_paused = true)]
async fn refused_replay_drains_all_children_without_releasing_entries() {
    let (initial, _) = fixture(vec![Err(network_failure())], None);
    let mut replay = page(&["file"]);
    for (name, class) in [
        ("gone", FailureClass::NotFound),
        ("denied-a", FailureClass::PermissionDenied),
        ("denied-b", FailureClass::PermissionDenied),
    ] {
        let error = EntryOperationFailure::new(
            StoragePath::new(name).unwrap(),
            Operation::Traverse,
            class,
            Transience::Permanent,
            "fixture denied",
        )
        .unwrap();
        replay.push_failure(crate::storage::listing::ChildFailure::from_failure(
            &StoragePath::root(),
            error,
        ));
    }
    let (new, _) = fixture(vec![Ok(replay)], None);
    let mut request = TraversalRequest::new(StoragePath::root());
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let cancel = request.cancel.clone();
    let (mut session, status) = recoverable_traversal(
        &initial,
        request,
        policy(),
        Arc::new(move || {
            let new = new.clone();
            Box::pin(async move { Ok(new) })
        }),
    )
    .unwrap();
    let mut paths = Vec::new();
    while let Some(item) = session.next_item(&mut Vec::new()).await {
        match item {
            TraversalItem::Failure(f) => paths.push(f.path.as_str().to_owned()),
            other => panic!("unexpected {other:?}"),
        }
        cancel.cancel();
    }
    assert_eq!(paths, ["denied-a", "denied-b"]);
    assert!(
        matches!(session.finish().await, Err(TraversalTerminalFailure::ConsumerSource(f)) if f.path().as_str()=="denied-a")
    );
    assert!(status.failure_signal().failure().is_some());
    assert_eq!(status.counters().successful_recoveries, 0);
}

#[tokio::test(start_paused = true)]
async fn recovered_acl_is_retained_once_even_when_post_stat_refuses_the_file() {
    for filtered in [false, true] {
        for (replaced, reset) in [(false, false), (true, false), (false, true)] {
            let (initial, before) = fixture(vec![Ok(page(&["file"]))], None);
            before.fail_inline.store(true, Ordering::Relaxed);
            let (new, after) = fixture(vec![], replaced.then_some(1));
            after.deny_acl.store(true, Ordering::Relaxed);
            after.reset_post_stat.store(reset, Ordering::Relaxed);
            let mut request = TraversalRequest::new(StoragePath::root())
                .observation_plan(ObservationPlan::default().with_acl(ObservationMode::BestEffort));
            if filtered {
                request = request.filter(Arc::new(NeedsAcl));
            }
            request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
            let (mut session, _) = recoverable_traversal(
                &initial,
                request,
                policy(),
                Arc::new(move || {
                    let new = new.clone();
                    Box::pin(async move { Ok(new) })
                }),
            )
            .unwrap();
            let mut feedback = Vec::new();
            let (mut acl, mut entries, mut conflicts) = (0, 0, 0);
            while let Some(item) = session.next_item(&mut feedback).await {
                match item {
                    TraversalItem::ObservationFailure(f)
                        if f.class == FailureClass::PermissionDenied =>
                    {
                        acl += 1;
                    }
                    TraversalItem::Failure(f) if f.failure.class() == FailureClass::Conflict => {
                        conflicts += 1;
                    }
                    TraversalItem::ConsumerEntry(stage) => {
                        assert_eq!(acl, 1, "diagnostics must precede the file");
                        entries += 1;
                        feedback.push((stage.0, true));
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
            let terminal = session.finish().await;
            assert!(!after.reset_post_stat.load(Ordering::Relaxed));
            if replaced {
                assert!(
                    matches!(terminal, Err(TraversalTerminalFailure::ConsumerSource(f)) if f.class()==FailureClass::Conflict)
                );
                assert_eq!((acl, entries, conflicts), (1, 0, 1), "filtered={filtered}");
            } else {
                assert!(matches!(terminal, Ok(TraversalOutcome::Completed(_))));
                assert_eq!((acl, entries, conflicts), (1, 1, 0), "filtered={filtered}");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn newer_lease_first_page_registers_failures_before_post_stat() {
    for class in [FailureClass::PermissionDenied, FailureClass::Connectivity] {
        let (initial, _) = fixture(vec![], None);
        let mut raw = page(&["file"]);
        let denied = EntryOperationFailure::new(
            StoragePath::new("denied").unwrap(),
            Operation::Traverse,
            class,
            Transience::Permanent,
            "denied child",
        )
        .unwrap();
        raw.push_failure(crate::storage::listing::ChildFailure::from_failure(
            &StoragePath::root(),
            denied.clone(),
        ));
        if class == FailureClass::Connectivity {
            let second = EntryOperationFailure::new(
                StoragePath::new("other").unwrap(),
                Operation::Traverse,
                FailureClass::Timeout,
                Transience::Transient,
                "second failure",
            )
            .unwrap();
            raw.push_failure(crate::storage::listing::ChildFailure::from_failure(
                &StoragePath::root(),
                second,
            ));
        }
        let (new, _) = fixture(vec![Ok(raw)], Some(1));
        let (mut listing, _, _) = setup(&initial, new);
        let previous = listing.connection.lease();
        let fault = listing.retryable(&previous, network_failure()).unwrap();
        let retry = listing.connection.retry(&previous, fault).await.unwrap();
        listing.connection.verified(&retry).unwrap();
        let mut registered = None;
        let result = listing
            .next_accounted(&mut |_, cause| {
                registered = cause.cloned();
                true
            })
            .await;
        assert_eq!(registered, Some(denied));
        assert!(result.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn stalled_page_and_replay_stats_hold_the_native_slot_until_cleanup() {
    for stalled_listing in [true, false] {
        let (initial, before) = fixture(vec![Err(network_failure())], None);
        before.stall.store(stalled_listing, Ordering::Relaxed);
        let (new, after) = fixture(vec![], None);
        after.stall.store(true, Ordering::Relaxed);
        let mut request =
            TraversalRequest::new(StoragePath::root()).max_inflight_operations(NonZeroUsize::MIN);
        request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
        let start = Instant::now();
        let (mut session, status) = recoverable_traversal(
            &initial,
            request,
            policy(),
            Arc::new(move || {
                let new = new.clone();
                Box::pin(async move { Ok(new) })
            }),
        )
        .unwrap();
        while let Some(item) = session.next_item(&mut Vec::new()).await {
            assert!(matches!(item, TraversalItem::Failure(_)));
        }
        assert!(session.finish().await.is_err());
        assert!(status.failure_signal().failure().is_some());
        assert!(start.elapsed() < Duration::from_secs(5));
        assert_eq!(
            after.fresh_stats.load(Ordering::Relaxed),
            usize::from(!stalled_listing)
        );
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            after.fresh_stats.load(Ordering::Relaxed),
            usize::from(!stalled_listing)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn admission_wait_is_outside_the_native_timeout_but_inside_recovery() {
    let (initial, _) = fixture(vec![], None);
    let (listing, _, _) = setup(&initial, initial.clone());
    let gate = listing
        .connection
        .read_guard(&initial)
        .native_limit
        .unwrap();
    for limited in [false, true] {
        let permit = gate.clone().acquire_owned().await.unwrap();
        let deadline = limited.then(|| Instant::now() + Duration::from_millis(250));
        let started = Arc::new(AtomicBool::new(false));
        let read = started.clone();
        let work = async move {
            read.store(true, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(())
        };
        let cancel = CancellationToken::new();
        let path = StoragePath::root();
        let (result, ()) = tokio::join!(
            timed_read(
                work,
                &path,
                Operation::Traverse,
                &cancel,
                &listing.connection,
                deadline
            ),
            async move {
                tokio::time::sleep(Duration::from_millis(400)).await;
                drop(permit);
            }
        );
        assert_eq!(result.is_ok(), !limited);
        assert_eq!(started.load(Ordering::Relaxed), !limited);
    }
}
