//! Preserve settled diagnostics across cancellation and recovery with linear history merges.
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

struct PausedRead {
    links: &'static [&'static str],
    history: bool,
    ready: tokio_util::sync::CancellationToken,
}
#[async_trait]
impl Namespace for PausedRead {
    async fn stat(
        &self,
        path: &StoragePath,
        _: bool,
    ) -> Result<SourceDescriptor, StorageRoleFailure> {
        let mut root = descriptor("root", EntryKind::Directory);
        root.path = path.clone();
        Ok(root)
    }
    fn list(&self, req: ListRequest) -> ListingStream {
        if self.history {
            return Versions(2).list(req);
        }
        let children = self
            .links
            .iter()
            .map(|name| {
                let mut link = descriptor(name, EntryKind::Symlink);
                link.inline_timestamps = Some(TimestampMetadata {
                    accessed: times().modified,
                    modified: None,
                    ..times()
                });
                link
            })
            .collect();
        entries(&req.path, children)
    }
    async fn read_link(&self, _: &StoragePath) -> Result<SymlinkTarget, StorageRoleFailure> {
        self.ready.cancel();
        std::future::pending().await
    }
}
#[async_trait]
impl Metadata for PausedRead {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default()
            .with(F::Tags, S::Supported)
            .with(F::Timestamps, S::Supported)
    }
    fn observe_listed(
        &self,
        child: &SourceDescriptor,
        plan: ObservationPlan,
    ) -> Option<Result<MetadataObservations, StorageRoleFailure>> {
        if self.history {
            return None;
        }
        let mut facts = crate::model::MetadataObservationParts::default();
        if plan.timestamps() != M::Omit {
            facts.timestamps = MetadataObservation::Value {
                value: child.inline_timestamps?,
                provenance: MetadataProvenance::Inline,
            };
            facts.retain_failure_summary(crate::model::MetadataObservationFailure {
                family: F::Timestamps,
                class: FailureClass::Protocol,
                transience: Transience::Permanent,
            });
        }
        Some(Ok(facts.build().unwrap_or_else(|e| panic!("{e}"))))
    }
    async fn observe_copy_bound_version(
        &self,
        _: &StoragePath,
        _: &SourceIdentity,
        version: &SourceVersion,
        _: ObservationPlan,
    ) -> Result<CopiedMetadataObservation, StorageRoleFailure> {
        if version.version_id() == Some("v00001") {
            self.ready.cancel();
            return std::future::pending().await;
        }
        let facts = crate::model::MetadataObservationParts {
            tags: MetadataObservation::Failed {
                class: FailureClass::PermissionDenied,
                transience: Transience::Permanent,
            },
            ..Default::default()
        };
        Ok(CopiedMetadataObservation {
            observations: facts.build().unwrap_or_else(|e| panic!("{e}")),
            mode_without_ownership: None,
            owner_names_unmapped: false,
        })
    }
    async fn observe(
        &self,
        _: &StoragePath,
        _: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        unreachable!()
    }
    async fn apply(
        &self,
        _: &StoragePath,
        _: MetadataMutation,
        _: tokio_util::sync::CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        unreachable!()
    }
}

#[tokio::test]
async fn cancelling_during_read_link_preserves_the_known_timestamp_failure() {
    for recover in [false, true] {
        cancel_during_read(false, recover, &["link"]).await;
    }
}

#[tokio::test]
async fn cancelling_during_read_of_next_version_preserves_earlier_failures() {
    for recover in [false, true] {
        cancel_during_read(true, recover, &[]).await;
    }
}

#[tokio::test]
async fn cancelling_with_one_permit_drains_already_filtered_queued_links() {
    for recover in [false, true] {
        cancel_during_read(false, recover, &["a", "b"]).await;
    }
}

async fn cancel_during_read(history: bool, recover: bool, links: &'static [&'static str]) {
    let role = Arc::new(PausedRead {
        links,
        history,
        ready: tokio_util::sync::CancellationToken::new(),
    });
    let source = StorageTraversalSource::with_roles(role.clone(), role.clone());
    let mut request = TraversalRequest::new(StoragePath::root())
        .order(TraversalOrder::Unordered)
        .latest_metadata_only(false);
    let (children, version, family, class) = if history {
        request = request.observation_plan(ObservationPlan::default().with_tags(M::BestEffort));
        (
            &["file"][..],
            SourceVersion::Id("v00000".to_owned()),
            F::Tags,
            FailureClass::PermissionDenied,
        )
    } else {
        request = request
            .max_inflight_operations(NonZeroUsize::MIN)
            .observation_plan(ObservationPlan::default().with_timestamps(M::BestEffort))
            .filter(Arc::new(
                crate::DslTraversalFilter::parse(Some("accessed > 7d"), None)
                    .unwrap_or_else(|e| panic!("{e}"))
                    .with_time_anchor(30 * 86400),
            ));
        (
            links,
            SourceVersion::Current,
            F::Timestamps,
            FailureClass::Protocol,
        )
    };
    request.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
    let cancel = request.cancel.clone();
    let mut session = if recover {
        recovering(&source, request)
    } else {
        source.traverse(request)
    };
    tokio::time::timeout(Duration::from_secs(3), role.ready.cancelled())
        .await
        .unwrap_or_else(|_| panic!("did not reach next read"));
    cancel.cancel();
    let mut feedback = Vec::new();
    for &child in children {
        let item = session.next_item(&mut feedback).await;
        let Some(TraversalItem::ObservationFailure(failure)) = item else {
            panic!("expected pending diagnostic, got {item:?}, recover={recover}")
        };
        assert_eq!(failure.path.as_str(), child);
        assert_eq!(failure.version, version);
        assert_eq!(
            (failure.family, failure.class, failure.transience),
            (family, class, Transience::Permanent)
        );
    }
    assert!(session.next_item(&mut feedback).await.is_none());
    assert!(matches!(
        session.finish().await,
        Ok(TraversalOutcome::Cancelled)
    ));
}
