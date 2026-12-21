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
