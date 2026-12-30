//! A long object history must not cause a full bundle scan per diagnostic.
use std::time::Duration;

use super::*;
use crate::storage::{
    BackendCapabilities, CapabilityAvailability, StorageBuilder, UnsupportedReason,
};
use crate::traversal::{TraversalRecoveryPolicy, TraversalRecoveryResume, recoverable_traversal};

struct Versions(usize);

#[async_trait]
impl Namespace for Versions {
    async fn stat(
        &self,
        path: &StoragePath,
        _: bool,
    ) -> Result<SourceDescriptor, StorageRoleFailure> {
        let mut root = descriptor("root", EntryKind::Directory);
        root.path = path.clone();
        Ok(root)
    }

    fn list(&self, request: ListRequest) -> ListingStream {
        history_entries(
            &request.path,
            (0..self.0).map(|i| (format!("v{i:05}"), i + 1 == self.0, times().modified)),
        )
    }
}

#[tokio::test]
async fn controlled_history_delivers_version_failures_once_with_linear_merge_work() {
    for n in [1024, 2048, 4096] {
        check_history(n, false, false).await;
    }
}

#[tokio::test]
async fn cancelling_during_history_delivery_drains_only_undelivered_failures() {
    check_history(1024, false, true).await;
    check_history(1024, true, true).await;
}

#[tokio::test]
async fn restart_root_merges_facts_from_before_identity_verification_once() {
    check_history(4096, true, false).await;
}

pub(super) fn recovering(
    source: &StorageTraversalSource,
    request: TraversalRequest,
) -> TraversalSession {
    let no = CapabilityAvailability::Unsupported(
        UnsupportedReason::new("history fixture").unwrap_or_else(|error| panic!("{error}")),
    );
    let storage = StorageBuilder::new(
        source.identity.clone(),
        BackendCapabilities::new(
            no.clone(),
            no,
            CapabilityAvailability::Supported,
            CapabilityAvailability::Supported,
        ),
    )
    .namespace(source.namespace.clone())
    .metadata(source.metadata.clone())
    .build()
    .unwrap_or_else(|error| panic!("{error}"));
    let policy = TraversalRecoveryPolicy {
        resume: TraversalRecoveryResume::RestartRoot,
        operation_timeout: None,
        recovery_window: Duration::from_secs(3),
    };
    recoverable_traversal(
        &storage,
        request,
        policy,
        Arc::new(|| panic!("no reconnect")),
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .0
}

async fn check_history(n: usize, recover: bool, cancel: bool) {
    let fixture = fixture(true, S::Supported, Reply::Failed, None);
    let mut source =
        StorageTraversalSource::with_roles(Arc::new(Versions(n)), fixture.source.metadata.clone());
    let visits = Arc::new(AtomicUsize::new(0));
    source.probe.diagnostic_visits = Some(visits.clone());
    let mut request = TraversalRequest::new(StoragePath::root())
        .order(TraversalOrder::Unordered)
        .latest_metadata_only(false)
        .observation_plan(ObservationPlan::default().with_tags(M::BestEffort));
    request.consumer_completion_budget = NonZeroUsize::new(128 * 1024 * 1024);
    let token = request.cancel.clone();
    let mut session = if recover {
        recovering(&source, request)
    } else {
        source.traverse(request)
    };
    let mut feedback = Vec::new();
    for i in 0..n {
        let Some(TraversalItem::ObservationFailure(f)) = session.next_item(&mut feedback).await
        else {
            panic!("missing diagnostic {i}");
        };
        if cancel && i == 0 {
            token.cancel();
        }
        assert_eq!(f.version, SourceVersion::Id(format!("v{i:05}")));
        assert_eq!(
            (f.family, f.class),
            (F::Tags, FailureClass::PermissionDenied)
        );
    }
    if !recover {
        assert_eq!(
            visits.load(Ordering::Relaxed),
            0,
            "final diagnostics re-entered the page merge"
        );
    }
    if cancel {
        assert!(session.next_item(&mut feedback).await.is_none());
        assert!(matches!(
            session.finish().await,
            Ok(TraversalOutcome::Cancelled)
        ));
        return;
    }
    let Some(TraversalItem::ConsumerEntry(work)) = session.next_item(&mut feedback).await else {
        panic!("expected one entry after {n} diagnostics");
    };
    feedback.push((work.0, true));
    assert!(session.next_item(&mut feedback).await.is_none());
    assert!(
        matches!(session.finish().await, Ok(TraversalOutcome::Completed(done))
            if done.totals.emitted == 1 && done.totals.failed_children == 0)
    );
}
