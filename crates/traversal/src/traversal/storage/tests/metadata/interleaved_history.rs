//! The two version streams register alternately but publish in child order.
use super::*;

struct PairHistory {
    n: usize,
    permits: [tokio::sync::Semaphore; 2],
}

#[async_trait]
impl Namespace for PairHistory {
    async fn stat(&self, p: &StoragePath, _: bool) -> Result<SourceDescriptor, StorageRoleFailure> {
        let mut root = descriptor("root", EntryKind::Directory);
        root.path = p.clone();
        Ok(root)
    }
    fn list(&self, req: ListRequest) -> ListingStream {
        let children = ["left", "right"].map(|name| {
            history_child(
                name,
                (0..self.n).map(|i| (format!("v{i:05}"), i + 1 == self.n, times().modified)),
            )
        });
        entries(&req.path, Vec::from(children))
    }
}
#[async_trait]
impl Metadata for PairHistory {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default().with(F::Tags, S::Supported)
    }
    async fn observe_copy_bound_version(
        &self,
        path: &StoragePath,
        _: &SourceIdentity,
        _: &SourceVersion,
        _: ObservationPlan,
    ) -> Result<CopiedMetadataObservation, StorageRoleFailure> {
        let index = usize::from(path.as_str() == "right");
        self.permits[index]
            .acquire()
            .await
            .unwrap_or_else(|e| panic!("{e}"))
            .forget();
        self.permits[1 - index].add_permits(1);
        let tags = MetadataObservation::Failed {
            class: FailureClass::PermissionDenied,
            transience: Transience::Permanent,
        };
        let p = crate::model::MetadataObservationParts {
            tags,
            ..Default::default()
        };
        Ok(CopiedMetadataObservation {
            observations: p.build().unwrap_or_else(|e| panic!("{e}")),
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
async fn interleaved_version_diagnostics_have_linear_delivery_work() {
    for n in [512, 1024, 2048, 4096] {
        tokio::time::timeout(std::time::Duration::from_secs(20), deliver(n, false))
            .await
            .unwrap_or_else(|_| panic!("stalled at {n} versions"));
    }
}

#[tokio::test]
async fn cancelling_interleaved_histories_drains_only_pending_versions_in_registration_order() {
    tokio::time::timeout(std::time::Duration::from_secs(10), deliver(512, true))
        .await
        .unwrap_or_else(|_| panic!("stalled during cancellation"));
}

async fn deliver(n: usize, cancel: bool) {
    let role = Arc::new(PairHistory {
        n,
        permits: [
            tokio::sync::Semaphore::new(1),
            tokio::sync::Semaphore::new(0),
        ],
    });
    let source = StorageTraversalSource::with_roles(role.clone(), role);
    let mut req = TraversalRequest::new(StoragePath::root())
        .order(TraversalOrder::Unordered)
        .max_inflight_operations(NonZeroUsize::new(2).unwrap_or_else(|| unreachable!()))
        .latest_metadata_only(false)
        .observation_plan(ObservationPlan::default().with_tags(M::BestEffort));
    req.consumer_completion_budget = NonZeroUsize::new(128 * 1024 * 1024);
    let token = req.cancel.clone();
    let mut session = source.traverse(req);
    let consumer = session
        .consumer
        .clone()
        .unwrap_or_else(|| panic!("missing consumer"));
    let mut feedback = vec![];
    for name in ["left", "right"] {
        for i in 0..n {
            check_next(session.next_item(&mut feedback).await, name, i);
            if cancel && name == "left" && i == n / 2 {
                token.cancel();
                for j in 0..n {
                    if j > i {
                        check_next(session.next_item(&mut feedback).await, "left", j);
                    }
                    check_next(session.next_item(&mut feedback).await, "right", j);
                }
                assert!(session.next_item(&mut feedback).await.is_none());
                assert!(matches!(
                    session.finish().await,
                    Ok(TraversalOutcome::Cancelled)
                ));
                return;
            }
        }
        let Some(TraversalItem::ConsumerEntry(work)) = session.next_item(&mut feedback).await
        else {
            panic!("missing {name}")
        };
        assert_eq!(work.1.path().as_str(), name);
        feedback.push((work.0, true));
    }
    assert!(session.next_item(&mut feedback).await.is_none());
    assert!(
        matches!(session.finish().await,Ok(TraversalOutcome::Completed(done)) if done.totals.emitted==2 && done.totals.failed_children==0)
    );
    let visits = consumer.delivery_visits();
    assert!(
        (2 * n..=12 * n).contains(&visits),
        "{visits} queue visits for {} deliveries",
        2 * n
    );
}

fn check_next(item: Option<TraversalItem>, name: &str, i: usize) {
    let Some(TraversalItem::ObservationFailure(f)) = item else {
        panic!("missing {name}/{i}")
    };
    assert_eq!(f.path.as_str(), name);
    assert_eq!(f.version, SourceVersion::Id(format!("v{i:05}")));
    assert_eq!(
        (f.family, f.class),
        (F::Tags, FailureClass::PermissionDenied)
    );
}
