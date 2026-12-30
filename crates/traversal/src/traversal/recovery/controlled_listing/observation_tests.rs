//! Independent failures must survive filter admission, I/O and reconnection.
use tokio::sync::Barrier;

use super::*;
use crate::DslTraversalFilter;
use crate::model::{
    MetadataCapabilities, MetadataFamily as F, MetadataObservation as O, MetadataObservationParts,
    MetadataRequirements, ObservationMode as M, ObservationSupport, TimestampFields,
};
use crate::traversal::{
    StorageTraversalSource, TraversalCandidate, TraversalDecision, TraversalFilter, TraversalSource,
};

enum Owner {
    Complete,
    Disconnected(M),
    Unmapped,
    Pending(Arc<Barrier>),
}

struct PartialListing {
    calls: AtomicUsize,
    owner: Owner,
}

#[async_trait]
impl Metadata for PartialListing {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default()
            .with(F::Timestamps, ObservationSupport::Supported)
            .with(F::OwnershipMode, ObservationSupport::Supported)
            .with(F::Acl, ObservationSupport::Supported)
    }

    fn observe_listed(
        &self,
        descriptor: &SourceDescriptor,
        plan: ObservationPlan,
    ) -> Option<Result<MetadataObservations, StorageRoleFailure>> {
        if plan.ownership_mode() == M::Required && matches!(self.owner, Owner::Unmapped) {
            return Some(Err(StorageRoleFailure::Entry(
                EntryOperationFailure::new(
                    descriptor.path.clone(),
                    Operation::Observe,
                    FailureClass::Unsupported,
                    Transience::Permanent,
                    "cannot map owner",
                )
                .unwrap(),
            )));
        }
        if plan.ownership_mode().permits_io() {
            return None;
        }
        let mut parts = MetadataObservationParts::default();
        if plan.timestamps() != M::Omit {
            parts.timestamps = O::Failed {
                class: FailureClass::Protocol,
                transience: Transience::Permanent,
            };
        }
        if plan.ownership_mode() != M::Omit {
            parts.ownership_mode = O::Failed {
                class: FailureClass::Protocol,
                transience: Transience::Permanent,
            };
        }
        Some(Ok(parts.build().unwrap()))
    }

    async fn observe(
        &self,
        _: &StoragePath,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        assert_eq!(
            plan,
            ObservationPlan::default().with_ownership_mode(match self.owner {
                Owner::Disconnected(mode) => mode,
                _ => M::Required,
            })
        );
        self.calls.fetch_add(1, Ordering::Relaxed);
        match &self.owner {
            Owner::Disconnected(_) => return Err(network_failure()),
            Owner::Pending(ready) => {
                ready.wait().await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Owner::Complete => {}
            Owner::Unmapped => panic!("a listed rejection must not start a lookup"),
        }
        Ok(MetadataObservationParts {
            ownership_mode: O::NotApplicable,
            ..Default::default()
        }
        .build()
        .unwrap())
    }

    async fn apply(
        &self,
        _: &StoragePath,
        _: MetadataMutation,
        _: CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        unreachable!("no writes during traversal")
    }
}

fn partial(owner: Owner) -> (Storage, Arc<PartialListing>) {
    let (_, namespace) = fixture(vec![Ok(page(&["file"]))], None);
    let role = Arc::new(PartialListing {
        calls: AtomicUsize::new(0),
        owner,
    });
    (with_metadata(namespace, role.clone()), role)
}

fn request(times: M, owner: M) -> TraversalRequest {
    let mut request = TraversalRequest::new(StoragePath::root()).observation_plan(
        ObservationPlan::default()
            .with_timestamps(times)
            .with_ownership_mode(owner),
    );
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    request
}

fn check(item: Option<TraversalItem>, family: F) {
    let Some(TraversalItem::ObservationFailure(failure)) = item else {
        panic!("expected {family:?}, got {item:?}");
    };
    assert_eq!(failure.path.as_str(), "file");
    assert_eq!(failure.family, family);
    assert_eq!(
        (failure.class, failure.transience),
        (FailureClass::Protocol, Transience::Permanent)
    );
}

#[tokio::test(start_paused = true)]
async fn required_filter_failure_preserves_independent_inline_diagnostics() {
    for expression in [
        "accessed > 7d",
        "modified < 7d",
        "modified < 7d or accessed > 7d",
    ] {
        for recover in [false, true] {
            let (initial, role) = partial(Owner::Complete);
            let request = request(M::Required, M::InlineOnly).filter(Arc::new(
                DslTraversalFilter::parse(Some(expression), None).unwrap(),
            ));
            let mut session = if recover {
                recoverable_traversal(
                    &initial,
                    request,
                    policy(),
                    Arc::new(|| panic!("no reconnect")),
                )
                .unwrap()
                .0
            } else {
                StorageTraversalSource::new(&initial)
                    .unwrap()
                    .traverse(request)
            };
            let mut feedback = Vec::new();
            check(session.next_item(&mut feedback).await, F::OwnershipMode);
            assert!(
                matches!(session.next_item(&mut feedback).await, Some(TraversalItem::Failure(f)) if f.failure.class() == FailureClass::Protocol)
            );
            assert!(session.next_item(&mut feedback).await.is_none());
            assert!(
                matches!(session.finish().await, Err(TraversalTerminalFailure::ConsumerSource(error)) if error.class()==FailureClass::Protocol)
            );
            assert_eq!(role.calls.load(Ordering::Relaxed), 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn rejected_time_filter_skips_pending_dependencies_and_output_lookups() {
    for expression in ["modified < 7d", "accessed < 7d"] {
        let time = DslTraversalFilter::parse(Some(expression), None).unwrap();
        let both = Arc::new(TimeAndOwner(time.required_timestamp_fields()));
        check_rejected_time(Arc::new(time), M::BestEffort, M::Omit).await;
        for owner in [M::BestEffort, M::Required] {
            check_rejected_time(both.clone(), owner, M::Omit).await;
            check_rejected_time(both.clone(), owner, M::BestEffort).await;
        }
    }
}

#[derive(Debug)]
struct TimeAndOwner(TimestampFields);

impl TraversalFilter for TimeAndOwner {
    fn required_metadata(&self) -> MetadataRequirements {
        MetadataRequirements::NONE
            .with(F::Timestamps)
            .with(F::OwnershipMode)
    }

    fn required_timestamp_fields(&self) -> TimestampFields {
        self.0
    }

    fn decide(&self, _: &TraversalCandidate<'_>) -> TraversalDecision {
        panic!("a rejected time dependency must prevent filter evaluation")
    }
}

async fn check_rejected_time(filter: Arc<dyn TraversalFilter>, owner: M, acl: M) {
    use crate::traversal::TraversalOrder::{Blocks, Unordered};

    for (order, controlled, recover) in [
        (Unordered, true, false),
        (Unordered, true, true),
        (Blocks, false, false),
        (Unordered, false, false),
    ] {
        let (initial, role) = partial(Owner::Disconnected(owner));
        let mut request = request(M::Required, owner)
            .order(order)
            .filter(filter.clone());
        request.observation_plan = request.observation_plan.with_acl(acl);
        if !controlled {
            request.consumer_completion_budget = None;
        }
        let mut session = if recover {
            recoverable_traversal(
                &initial,
                request,
                policy(),
                Arc::new(|| panic!("no reconnect")),
            )
            .unwrap()
            .0
        } else {
            StorageTraversalSource::new(&initial)
                .unwrap()
                .traverse(request)
        };
        let mut feedback = Vec::new();
        let first = session.next_item(&mut feedback).await;
        assert_eq!(
            role.calls.load(Ordering::Relaxed),
            0,
            "{order:?} {controlled} {recover}"
        );
        assert!(matches!(first, Some(TraversalItem::Failure(f))
                if f.failure.class() == FailureClass::Protocol && f.failure.transience() == Transience::Permanent));
        if order == Blocks {
            assert!(matches!(session.next_item(&mut feedback).await,
                    Some(TraversalItem::DirectoryListed(dir)) if dir.path == StoragePath::root()));
        }
        assert!(session.next_item(&mut feedback).await.is_none());
        let outcome = session.finish().await;
        if controlled {
            assert!(
                matches!(outcome, Err(TraversalTerminalFailure::ConsumerSource(error))
                    if error.class() == FailureClass::Protocol && error.transience() == Transience::Permanent)
            );
        } else {
            assert!(matches!(outcome, Ok(TraversalOutcome::Completed(done))
                    if done.totals.failed_children == 1 && done.totals.emitted == 0));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn owner_reconnect_retains_one_inline_failure_on_timeout_cancel_and_retry() {
    for (cancel, retry) in [(false, false), (true, false), (false, true)] {
        let (initial, before) = partial(Owner::Disconnected(M::Required));
        let (next, after) = partial(Owner::Complete);
        let request = request(M::BestEffort, M::Required);
        let token = request.cancel.clone();
        let (mut session, status) = recoverable_traversal(
            &initial,
            request,
            policy(),
            Arc::new(move || {
                if cancel {
                    token.cancel();
                }
                if retry {
                    let next = next.clone();
                    Box::pin(async move { Ok(next) })
                } else {
                    Box::pin(pending())
                }
            }),
        )
        .unwrap();
        let mut feedback = Vec::new();
        check(session.next_item(&mut feedback).await, F::Timestamps);
        if retry {
            let Some(TraversalItem::ConsumerEntry(entry)) = session.next_item(&mut feedback).await
            else {
                panic!("missing entry")
            };
            feedback.push((entry.0, true));
        }
        assert!(session.next_item(&mut feedback).await.is_none());
        let outcome = session.finish().await;
        if retry {
            assert!(
                matches!(outcome, Ok(TraversalOutcome::Completed(_))),
                "{outcome:?}"
            );
        } else if cancel {
            assert!(
                matches!(outcome, Ok(TraversalOutcome::Cancelled)),
                "{outcome:?}"
            );
        } else {
            assert!(
                matches!(&outcome, Err(TraversalTerminalFailure::Session(e)) if e.class()==FailureClass::Connectivity),
                "{outcome:?}"
            );
        }
        assert_eq!(before.calls.load(Ordering::Relaxed), 1);
        assert_eq!(after.calls.load(Ordering::Relaxed), usize::from(retry));
        assert_eq!(status.counters().successful_recoveries, u64::from(retry));
    }
}

#[derive(Debug)]
struct NeedsOwner;

impl TraversalFilter for NeedsOwner {
    fn required_metadata(&self) -> MetadataRequirements {
        MetadataRequirements::NONE.with(F::OwnershipMode)
    }

    fn decide(&self, _: &TraversalCandidate<'_>) -> TraversalDecision {
        panic!("required ownership was rejected")
    }
}

#[tokio::test(start_paused = true)]
async fn rejected_owner_dependency_recovers_only_requested_time_failures() {
    for times in [M::Omit, M::InlineOnly, M::BestEffort] {
        let (initial, role) = partial(Owner::Unmapped);
        let request = request(times, M::Required).filter(Arc::new(NeedsOwner));
        let (mut session, _) = recoverable_traversal(
            &initial,
            request,
            policy(),
            Arc::new(|| panic!("no reconnect")),
        )
        .unwrap();
        let mut feedback = Vec::new();
        if times != M::Omit {
            check(session.next_item(&mut feedback).await, F::Timestamps);
        }
        assert!(
            matches!(session.next_item(&mut feedback).await, Some(TraversalItem::Failure(f))
            if f.failure.class() == FailureClass::Unsupported)
        );
        assert!(session.next_item(&mut feedback).await.is_none());
        assert!(matches!(
            session.finish().await,
            Err(TraversalTerminalFailure::ConsumerSource(_))
        ));
        assert_eq!(role.calls.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_during_two_lookups_drains_each_child_once() {
    for recover in [false, true] {
        let ready = Arc::new(Barrier::new(3));
        let (_, role) = partial(Owner::Pending(ready.clone()));
        let (_, namespace) = fixture(vec![Ok(page(&["a", "b"]))], None);
        let initial = with_metadata(namespace, role.clone());
        let request = request(M::BestEffort, M::Required)
            .max_inflight_operations(NonZeroUsize::new(4).unwrap());
        let cancel = request.cancel.clone();
        let mut session = if recover {
            recoverable_traversal(
                &initial,
                request,
                policy(),
                Arc::new(|| panic!("no reconnect")),
            )
            .unwrap()
            .0
        } else {
            StorageTraversalSource::new(&initial)
                .unwrap()
                .traverse(request)
        };
        tokio::time::timeout(Duration::from_millis(250), ready.wait())
            .await
            .unwrap();
        cancel.cancel();
        let mut paths = Vec::new();
        while let Some(item) = session.next_item(&mut Vec::new()).await {
            let TraversalItem::ObservationFailure(f) = item else {
                panic!("{item:?}")
            };
            assert_eq!((f.family, f.class), (F::Timestamps, FailureClass::Protocol));
            paths.push(f.path.as_str().to_owned());
        }
        paths.sort();
        assert_eq!(paths, ["a", "b"]);
        assert!(matches!(
            session.finish().await,
            Ok(TraversalOutcome::Cancelled)
        ));
        assert_eq!(role.calls.load(Ordering::Relaxed), 2);
    }
}
