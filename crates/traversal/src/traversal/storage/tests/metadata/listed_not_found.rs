//! A missing metadata field cannot prove a listed directory has disappeared.
use super::*;

#[derive(Debug)]
struct OwnerAndTags;
impl TraversalFilter for OwnerAndTags {
    fn required_metadata(&self) -> MetadataRequirements {
        MetadataRequirements::NONE
            .with(F::Tags)
            .with(F::OwnershipMode)
    }
    fn decide(&self, candidate: &TraversalCandidate<'_>) -> TraversalDecision {
        TraversalDecision::unfiltered(candidate.kind)
    }
}

#[derive(Default)]
struct MissingTag {
    stat_failure: Option<FailureClass>,
    stats: AtomicUsize,
    lists: AtomicUsize,
    lookups: AtomicUsize,
}

#[async_trait]
impl Namespace for MissingTag {
    async fn stat(
        &self,
        path: &StoragePath,
        fresh: bool,
    ) -> Result<SourceDescriptor, StorageRoleFailure> {
        if path.as_str() == "dir" {
            assert!(!fresh);
            self.stats.fetch_add(1, Ordering::Relaxed);
            if let Some(class) = self.stat_failure {
                return Err(StorageRoleFailure::Entry(entry_failure(path, class)));
            }
        }
        let mut directory = descriptor("dir", EntryKind::Directory);
        directory.path = path.clone();
        Ok(directory)
    }
    fn list(&self, req: ListRequest) -> ListingStream {
        let children = if req.path.as_str().is_empty() {
            vec![descriptor("dir", EntryKind::Directory)]
        } else {
            self.lists.fetch_add(1, Ordering::Relaxed);
            vec![descriptor("dir/ok", EntryKind::File)]
        };
        entries(&req.path, children)
    }
}
#[async_trait]
impl Metadata for MissingTag {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default()
            .with(F::OwnershipMode, S::Supported)
            .with(F::Tags, S::Supported)
    }
    fn observe_listed(
        &self,
        child: &SourceDescriptor,
        plan: ObservationPlan,
    ) -> Option<Result<MetadataObservations, StorageRoleFailure>> {
        if plan.ownership_mode().permits_io() {
            return None;
        }
        let mut facts = crate::model::MetadataObservationParts::default();
        if plan.tags() != M::Omit {
            facts.tags = if child.path.as_str() == "dir" {
                MetadataObservation::Failed {
                    class: FailureClass::NotFound,
                    transience: Transience::Permanent,
                }
            } else {
                MetadataObservation::Value {
                    value: vec![],
                    provenance: MetadataProvenance::Inline,
                }
            };
        }
        Some(Ok(facts.build().unwrap_or_else(|e| panic!("{e}"))))
    }
    async fn observe(
        &self,
        path: &StoragePath,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        if path.as_str() == "dir" {
            self.lookups.fetch_add(1, Ordering::Relaxed);
        }
        assert_eq!(
            plan,
            ObservationPlan::default().with_ownership_mode(M::BestEffort)
        );
        let mut facts = MetadataObservations::default();
        facts.set_ownership_mode(fetched_owner(Reply::Value));
        Ok(facts)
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

fn request(order: TraversalOrder) -> TraversalRequest {
    TraversalRequest::new(StoragePath::root())
        .order(order)
        .filter(Arc::new(OwnerAndTags))
        .observation_plan(
            ObservationPlan::default()
                .with_tags(M::Required)
                .with_ownership_mode(M::BestEffort),
        )
}

#[tokio::test]
async fn listed_not_found_checks_the_directory_before_pruning() {
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for stat_failure in [
            None,
            Some(FailureClass::PermissionDenied),
            Some(FailureClass::NotFound),
        ] {
            let tree = Arc::new(MissingTag {
                stat_failure,
                ..Default::default()
            });
            let source = StorageTraversalSource::with_roles(tree.clone(), tree.clone());
            let (items, outcome) = run(&source, request(order)).await;
            let Ok(TraversalOutcome::Completed(done)) = outcome else {
                panic!("{outcome:?}")
            };
            let gone = stat_failure == Some(FailureClass::NotFound);
            assert_eq!(tree.stats.load(Ordering::Relaxed), 1);
            assert_eq!(tree.lookups.load(Ordering::Relaxed), 0);
            assert_eq!(tree.lists.load(Ordering::Relaxed), usize::from(!gone));
            assert_eq!(done.totals.vanished, u64::from(gone));
            assert_eq!(done.totals.failed_children, u64::from(!gone));
            assert_eq!(done.totals.emitted, u64::from(!gone));
            assert_eq!(
                items.iter().any(
                    |item| matches!(item, TraversalItem::Entry(e) if e.path().as_str()=="dir/ok")
                ),
                !gone
            );
            let conflict = items.iter().any(|item| {
                matches!(item, TraversalItem::Failure(f)
                if f.failure.class() == FailureClass::Conflict
                && f.failure.transience() == Transience::Transient)
            });
            assert_eq!(conflict, !gone);
        }
    }
}

#[tokio::test]
async fn controlled_listed_not_found_uses_the_same_confirmation() {
    for recover in [false, true] {
        for gone in [false, true] {
            let tree = Arc::new(MissingTag {
                stat_failure: gone.then_some(FailureClass::NotFound),
                ..Default::default()
            });
            let source = StorageTraversalSource::with_roles(tree.clone(), tree.clone());
            let mut req = request(TraversalOrder::Unordered);
            req.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
            let mut session = if recover {
                controlled_history::recovering(&source, req)
            } else {
                source.traverse(req)
            };
            let mut items = Vec::new();
            while let Some(item) = session.next_item(&mut vec![]).await {
                assert!(
                    matches!(&item, TraversalItem::Failure(f) if f.failure.class()==FailureClass::Conflict)
                );
                items.push(item);
            }
            let outcome = session.finish().await;
            assert_eq!(tree.stats.load(Ordering::Relaxed), 1);
            assert_eq!(tree.lookups.load(Ordering::Relaxed), 0);
            assert_eq!(items.len(), usize::from(!gone));
            if gone {
                assert!(
                    matches!(outcome, Ok(TraversalOutcome::Completed(done)) if done.totals.vanished == 1)
                );
            } else {
                assert!(
                    matches!(outcome, Err(TraversalTerminalFailure::ConsumerSource(f)) if f.class()==FailureClass::Conflict)
                );
            }
        }
    }
}
