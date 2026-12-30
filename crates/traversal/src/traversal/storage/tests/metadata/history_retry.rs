//! Two versions fail before disconnect. Only the first fails again after reconnect.
use super::*;
use crate::storage::{
    BackendCapabilities, CapabilityAvailability, Storage, StorageBuilder, UnsupportedReason,
};
use crate::traversal::{TraversalRecoveryPolicy, TraversalRecoveryResume, recoverable_traversal};
use std::time::Duration;
struct RetryVersions {
    reconnected: bool,
}
#[async_trait]
impl Namespace for RetryVersions {
    async fn stat(
        &self,
        path: &StoragePath,
        _: bool,
    ) -> Result<SourceDescriptor, StorageRoleFailure> {
        if path.as_str() == "file" {
            return Ok(descriptor("file", EntryKind::File));
        }
        let mut root = descriptor("root", EntryKind::Directory);
        root.path = path.clone();
        Ok(root)
    }
    fn list(&self, req: ListRequest) -> ListingStream {
        history_entries(
            &req.path,
            (1..=3).map(|i| (format!("v{i}"), i == 3, times().modified)),
        )
    }
}
#[async_trait]
impl Metadata for RetryVersions {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default().with(F::Tags, S::Supported)
    }
    async fn observe_copy_bound_version(
        &self,
        _: &StoragePath,
        _: &SourceIdentity,
        v: &SourceVersion,
        _: ObservationPlan,
    ) -> Result<CopiedMetadataObservation, StorageRoleFailure> {
        let id = v.version_id().unwrap_or_else(|| panic!("missing version"));

        if !self.reconnected && id == "v3" {
            return Err(StorageRoleFailure::Session(
                crate::model::BackendSessionFailure::new(
                    Operation::Observe,
                    FailureClass::Connectivity,
                    Transience::Transient,
                    "disconnect on v3",
                )
                .unwrap_or_else(|e| panic!("{e:?}")),
            ));
        }
        let tags = if !self.reconnected || id == "v1" {
            MetadataObservation::Failed {
                class: FailureClass::PermissionDenied,
                transience: Transience::Permanent,
            }
        } else {
            MetadataObservation::Value {
                value: Vec::new(),
                provenance: MetadataProvenance::AdditionalCall,
            }
        };
        let p = crate::model::MetadataObservationParts {
            tags,
            ..Default::default()
        };
        Ok(CopiedMetadataObservation {
            observations: p.build().unwrap_or_else(|e| panic!("{e:?}")),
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
fn storage(retry: bool) -> Storage {
    let no = CapabilityAvailability::Unsupported(
        UnsupportedReason::new("test").unwrap_or_else(|e| panic!("{e:?}")),
    );
    let role = Arc::new(RetryVersions { reconnected: retry });
    StorageBuilder::new(
        BackendIdentity::new(Kind::Nfs, "traversal-test").unwrap_or_else(|e| panic!("{e:?}")),
        BackendCapabilities::new(
            no.clone(),
            no,
            CapabilityAvailability::Supported,
            CapabilityAvailability::Supported,
        ),
    )
    .namespace(role.clone())
    .metadata(role)
    .build()
    .unwrap_or_else(|e| panic!("{e:?}"))
}
#[tokio::test]
async fn reconnect_preserves_first_seen_order_for_overlapping_version_failures() {
    for cancel in [false, true] {
        let mut req = TraversalRequest::new(StoragePath::root())
            .order(TraversalOrder::Unordered)
            .latest_metadata_only(false)
            .observation_plan(ObservationPlan::default().with_tags(M::BestEffort));
        req.consumer_completion_budget = NonZeroUsize::new(1024 * 1024);
        let policy = TraversalRecoveryPolicy {
            resume: TraversalRecoveryResume::RestartRoot,
            operation_timeout: None,
            recovery_window: Duration::from_secs(3),
        };
        let token = req.cancel.clone();
        let (mut session, status) = recoverable_traversal(
            &storage(false),
            req,
            policy,
            Arc::new(|| Box::pin(async { Ok(storage(true)) })),
        )
        .unwrap_or_else(|e| panic!("{e:?}"));
        let mut got = vec![];
        let mut feedback = vec![];
        while let Some(item) = session.next_item(&mut feedback).await {
            match item {
                TraversalItem::ObservationFailure(f) => {
                    got.push(
                        f.version
                            .version_id()
                            .unwrap_or_else(|| panic!("missing version"))
                            .to_owned(),
                    );
                    if cancel && got.len() == 1 {
                        token.cancel();
                    }
                }
                TraversalItem::ConsumerEntry(work) => {
                    feedback.push((work.0, true));
                    got.push("entry".to_owned());
                }
                _ => panic!("unexpected {item:?}"),
            }
        }
        let out = session.finish().await;

        assert_eq!(status.counters().successful_recoveries, 1);
        if cancel {
            assert!(matches!(out, Ok(TraversalOutcome::Cancelled)));
            assert_eq!(got, ["v1", "v2"]);
        } else {
            assert!(matches!(out, Ok(TraversalOutcome::Completed(_))));
            assert_eq!(got, ["v1", "v2", "entry"]);
        }
    }
}
