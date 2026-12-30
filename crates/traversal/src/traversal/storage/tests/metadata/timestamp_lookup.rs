//! A partial listing must not settle a filter whose field a point read can supply.
use super::*;
use crate::model::TimestampField;

#[derive(Default)]
struct PartialTimes(AtomicUsize);

#[async_trait]
impl Namespace for PartialTimes {
    fn list(&self, request: ListRequest) -> ListingStream {
        let children = [
            ("none", false, false),
            ("mtime", false, true),
            ("atime", true, false),
            ("both", true, true),
        ]
        .map(|(name, accessed, modified)| {
            let mut child = descriptor(name, EntryKind::File);
            if accessed || modified {
                child.inline_timestamps = Some(TimestampMetadata {
                    accessed: accessed.then_some(times().modified).flatten(),
                    modified: modified.then_some(times().modified).flatten(),
                    ..times()
                });
            }
            child
        });
        entries(&request.path, Vec::from(children))
    }
}

#[async_trait]
impl Metadata for PartialTimes {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default()
            .with(F::Timestamps, S::Supported)
            .with_timestamp_field(TimestampField::Accessed, S::Supported)
    }
    fn observe_listed(
        &self,
        child: &SourceDescriptor,
        plan: ObservationPlan,
    ) -> Option<Result<MetadataObservations, StorageRoleFailure>> {
        if plan.timestamps().permits_io() {
            return None;
        }
        Some(Ok(
            child.inline_observations(plan, self.observation_capabilities())
        ))
    }
    async fn observe(
        &self,
        path: &StoragePath,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        assert!(plan.timestamps().permits_io());
        assert!(matches!(path.as_str(), "none" | "mtime" | "file"));
        self.0.fetch_add(1, Ordering::Relaxed);
        let mut facts = MetadataObservations::default();
        facts.set_timestamps(MetadataObservation::Value {
            value: TimestampMetadata {
                accessed: times().modified,
                modified: None,
                ..times()
            },
            provenance: MetadataProvenance::AdditionalCall,
        });
        Ok(facts)
    }
    async fn observe_copy_bound_version(
        &self,
        _: &StoragePath,
        _: &SourceIdentity,
        version: &SourceVersion,
        plan: ObservationPlan,
    ) -> Result<CopiedMetadataObservation, StorageRoleFailure> {
        assert_eq!(version.version_id(), Some("current"));
        Ok(CopiedMetadataObservation {
            observations: self.observe(&path("file"), plan).await?,
            mode_without_ownership: None,
            owner_names_unmapped: false,
        })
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
async fn accessed_filter_fetches_only_missing_fields() -> Result<(), Box<dyn std::error::Error>> {
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        for mode in [M::InlineOnly, M::BestEffort, M::Required] {
            for recent in [true, false] {
                let role = Arc::new(PartialTimes::default());
                let source = StorageTraversalSource::with_roles(role.clone(), role.clone());
                let expr = if recent {
                    "accessed < 7d"
                } else {
                    "accessed > 7d"
                };
                let filter = crate::DslTraversalFilter::parse(Some(expr), None)?
                    .with_time_anchor(30 * 86400);
                let request = TraversalRequest::new(StoragePath::root())
                    .order(order)
                    .filter(Arc::new(filter))
                    .observation_plan(ObservationPlan::default().with_timestamps(mode));
                let (items, outcome) = run(&source, request).await;
                let Ok(TraversalOutcome::Completed(done)) = outcome else {
                    panic!("{outcome:?}")
                };
                assert_eq!(done.totals.failed_children, 0);
                let mut paths = Vec::new();
                for item in &items {
                    if let TraversalItem::Entry(entry) = item {
                        paths.push(entry.path().as_str());
                        if entry.path().as_str() == "mtime" && mode.permits_io() {
                            let Some(value) = entry.metadata().timestamps().value() else {
                                panic!("missing timestamps")
                            };
                            assert_eq!(value.modified, times().modified);
                            assert_eq!(value.accessed, times().modified);
                        }
                    }
                }
                paths.sort_unstable();
                let expected = match (recent, mode.permits_io()) {
                    (true, true) => vec![],
                    (true, false) => vec!["mtime", "none"],
                    (false, _) => vec!["atime", "both", "mtime", "none"],
                };
                assert_eq!(paths, expected, "{order:?} {mode:?} {expr}");
                assert_eq!(
                    role.0.load(Ordering::Relaxed),
                    if mode.permits_io() { 2 } else { 0 }
                );
            }
        }
    }
    Ok(())
}

struct DatedHistory;

#[async_trait]
impl Namespace for DatedHistory {
    fn list(&self, request: ListRequest) -> ListingStream {
        history_entries(
            &request.path,
            [
                ("old".to_owned(), false, times().modified),
                ("current".to_owned(), true, times().modified),
            ],
        )
    }
}

#[tokio::test]
async fn accessed_filter_looks_up_only_the_current_version()
-> Result<(), Box<dyn std::error::Error>> {
    for order in [TraversalOrder::Blocks, TraversalOrder::Unordered] {
        let role = Arc::new(PartialTimes::default());
        let source = StorageTraversalSource::with_roles(Arc::new(DatedHistory), role.clone());
        let filter = crate::DslTraversalFilter::parse(Some("accessed < 7d"), None)?
            .with_time_anchor(30 * 86400);
        let request = TraversalRequest::new(StoragePath::root())
            .order(order)
            .latest_metadata_only(false)
            .filter(Arc::new(filter))
            .observation_plan(ObservationPlan::default().with_timestamps(M::BestEffort));
        let (_, outcome) = run(&source, request).await;
        assert!(
            matches!(outcome,Ok(TraversalOutcome::Completed(done)) if done.totals.filtered == 1 && done.totals.emitted == 0)
        );
        assert_eq!(role.0.load(Ordering::Relaxed), 1);
    }
    Ok(())
}
