use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::acl;
use super::super::namespace::{NfsNamespaceObservation, descriptor, purge};
use super::super::source::role_failure;
use super::*;
use crate::model::{
    BackendIdentity, BackendKind, EntryKind, FailureClass, ObservedEntry, TimestampField,
    TimestampFields, Transience,
};

#[path = "metadata_cancel_tests.rs"]
mod metadata_cancel_tests;

#[path = "native_acl_tests.rs"]
mod native_acl_tests;

#[path = "permission_tests.rs"]
mod permission_tests;

#[derive(Default)]
struct CancellingProtocol {
    missing_times: TimestampFields,
    cancel: tokio_util::sync::CancellationToken,
    sets: AtomicUsize,
    xattrs_supported: bool,
    /// The server named an owner and group nfs-rs could not map (`nfs::owner_id` → `None`).
    owner_unmapped: bool,
}

fn xattr_removal_adapter(supported: bool) -> (NfsMetadataAdapter, Arc<CancellingProtocol>) {
    let protocol = Arc::new(CancellingProtocol {
        xattrs_supported: supported,
        ..CancellingProtocol::default()
    });
    let identity = crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "xattr")
        .unwrap_or_else(|error| panic!("{error}"));
    (
        NfsMetadataAdapter::new(protocol.clone(), identity),
        protocol,
    )
}

/// NFS 没有出生时间：ctime 只作为变更证据（`changed`），`created` 必须声明为不适用。
#[test]
fn capabilities_declare_no_creation_time() {
    use crate::model::{ObservationSupport, TimestampField};
    use crate::storage::Metadata as _;

    let (adapter, _) = xattr_removal_adapter(true);
    let capabilities = adapter.observation_capabilities();
    assert_eq!(
        capabilities.timestamp_field_support(TimestampField::Created),
        ObservationSupport::NotApplicable
    );
    for field in [
        TimestampField::Accessed,
        TimestampField::Modified,
        TimestampField::Changed,
    ] {
        assert_eq!(
            capabilities.timestamp_field_support(field),
            ObservationSupport::Supported
        );
    }
}

#[tokio::test]
async fn remove_xattr_preserves_protocol_success_and_refusal_classes() {
    let (adapter, protocol) = xattr_removal_adapter(true);
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    adapter
        .remove_xattr(&path, b"user.existing")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    for (name, class) in [
        (&b"user.denied"[..], FailureClass::PermissionDenied),
        (&b"user.missing"[..], FailureClass::NotFound),
    ] {
        assert!(matches!(adapter.remove_xattr(&path, name).await,
            Err(StorageRoleFailure::Entry(error)) if error.class() == class));
    }
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn remove_xattr_rejects_unsupported_or_invalid_names_before_io() {
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    let (adapter, protocol) = xattr_removal_adapter(false);
    assert!(
        matches!(adapter.remove_xattr(&path, b"user.existing").await,
        Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Unsupported)
    );
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 0);
    let (adapter, protocol) = xattr_removal_adapter(true);
    for name in [&b""[..], &b"user.\0bad"[..], &[0xff][..]] {
        assert!(matches!(adapter.remove_xattr(&path, name).await,
            Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::InvalidInput));
    }
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 0);
}

#[async_trait]
impl NfsMetadataProtocol for CancellingProtocol {
    async fn stat(&self, _path: &StoragePath) -> Result<NfsMetadataInline, NfsProtocolFailure> {
        self.sets.fetch_add(1, Ordering::SeqCst);
        Ok(NfsMetadataInline {
            file_handle: bytes::Bytes::from_static(b"source-handle"),
            symlink: false,
            ownership_available: true,
            uid: (!self.owner_unmapped).then_some(12345),
            gid: (!self.owner_unmapped).then_some(12346),
            mode: Some(0o640),
            atime: (!self.missing_times.contains(TimestampField::Accessed))
                .then_some(1_700_000_000_123_456_789),
            mtime: (!self.missing_times.contains(TimestampField::Modified))
                .then_some(1_700_000_001_123_456_789),
            ctime: (!self.missing_times.contains(TimestampField::Changed))
                .then_some(1_700_000_002_123_456_789),
        })
    }
    fn supports_acl(&self) -> bool {
        true
    }
    fn supports_xattrs(&self) -> bool {
        self.xattrs_supported
    }
    async fn get_acl(&self, _path: &StoragePath) -> Result<nfs_rs::Acl, NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }
    async fn get_xattrs(
        &self,
        _path: &StoragePath,
    ) -> Result<Vec<ExtendedAttribute>, NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }
    async fn set_acl(
        &self,
        _path: &StoragePath,
        _acl: &nfs_rs::Acl,
    ) -> Result<(), NfsProtocolFailure> {
        self.sets.fetch_add(1, Ordering::SeqCst);
        Err(super::super::protocol::classify_error(
            nfs_rs::NfsError::Unsupported("SETACL unavailable for this request".to_owned()),
        ))
    }
    async fn set_xattr(
        &self,
        _path: &StoragePath,
        _value: &ExtendedAttribute,
    ) -> Result<(), NfsProtocolFailure> {
        self.sets.fetch_add(1, Ordering::SeqCst);
        self.cancel.cancel();
        Ok(())
    }
    async fn remove_xattr(
        &self,
        _path: &StoragePath,
        name: &str,
    ) -> Result<(), NfsProtocolFailure> {
        self.sets.fetch_add(1, Ordering::SeqCst);
        match name {
            "user.existing" => Ok(()),
            "user.denied" => Err(NfsProtocolFailure::new(
                FailureClass::PermissionDenied,
                Transience::Permanent,
            )),
            _ => Err(NfsProtocolFailure::new(
                FailureClass::NotFound,
                Transience::Permanent,
            )),
        }
    }
    async fn set_numeric_ownership(
        &self,
        _path: &StoragePath,
        _value: OwnershipMode,
    ) -> Result<(), NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }
    async fn set_mode(&self, _path: &StoragePath, mode: u32) -> Result<(), NfsProtocolFailure> {
        // Any unexpected stat first increments `sets`, making this assertion fail.
        self.sets
            .compare_exchange(0, mode as usize, Ordering::SeqCst, Ordering::SeqCst)
            .map_err(|_| NfsProtocolFailure::protocol())?;
        Ok(())
    }
    async fn set_timestamps(
        &self,
        _path: &StoragePath,
        _value: TimestampMetadata,
    ) -> Result<(), NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }
}

/// Application goes on past a refusal only while it is entry-scoped: a session-scoped failure
/// ends every write after it, so application stops there. A server refusing SETACL therefore
/// has to stay entry-scoped, or the families after it would never be applied or reported.
/// This pins the class-to-scope step (only a lost connection is session-scoped); the status to
/// class step is `classify_error`'s.
#[tokio::test]
async fn a_refused_setacl_stays_entry_scoped_and_only_a_lost_connection_does_not() {
    let protocol = Arc::new(CancellingProtocol::default());
    let identity = crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "dest")
        .unwrap_or_else(|error| panic!("{error}"));
    let adapter = NfsMetadataAdapter::new(protocol.clone(), identity);
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    let acl = acl::encode(&nfs_rs::Acl::default()).unwrap_or_else(|error| panic!("{error:?}"));
    let refused = adapter
        .apply(
            &path,
            MetadataMutation::Acl(acl),
            tokio_util::sync::CancellationToken::new(),
        )
        .await;
    assert!(
        matches!(&refused, Err(StorageRoleFailure::Entry(error))
            if error.class() == FailureClass::Unsupported
                && error.transience() == Transience::Permanent),
        "{refused:?}"
    );
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 1);
    for class in [
        FailureClass::Protocol,
        FailureClass::PermissionDenied,
        FailureClass::Unsupported,
        FailureClass::InvalidInput,
    ] {
        let failure = NfsProtocolFailure::new(class, Transience::Permanent);
        assert!(matches!(
            role_failure(&path, crate::model::Operation::Metadata, failure),
            StorageRoleFailure::Entry(_)
        ));
    }
    let lost = NfsProtocolFailure::new(FailureClass::Connectivity, Transience::Transient);
    assert!(matches!(
        role_failure(&path, crate::model::Operation::Metadata, lost),
        StorageRoleFailure::Session(_)
    ));
}

fn unmapped_owner_adapter() -> (NfsMetadataAdapter, crate::model::SourceIdentity) {
    let protocol = Arc::new(CancellingProtocol {
        owner_unmapped: true,
        ..CancellingProtocol::default()
    });
    let identity = crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "source")
        .unwrap_or_else(|error| panic!("{error}"));
    let expected = crate::model::SourceIdentity::new(
        identity.clone(),
        crate::model::IdentityStrength::StableWithinBackend,
        b"source-handle",
    )
    .unwrap_or_else(|error| panic!("{error}"));
    (NfsMetadataAdapter::new(protocol, identity), expected)
}

/// An owner nfs-rs could not map used to be reported as uid 0 whenever ownership was not
/// `Required` (`unwrap_or_default`): root, made up.
#[tokio::test]
async fn an_unmapped_owner_is_never_reported_as_an_id() {
    let (adapter, _) = unmapped_owner_adapter();
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    for mode in [ObservationMode::InlineOnly, ObservationMode::BestEffort] {
        let observations = adapter
            .observe(&path, ObservationPlan::default().with_ownership_mode(mode))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            matches!(
                observations.ownership_mode(),
                MetadataObservation::Unsupported
            ),
            "{mode:?}: {:?}",
            observations.ownership_mode()
        );
    }
}

/// A copy whose owner cannot be mapped carries the mode and records owner and group as
/// dropped — the same path as a mode-only source — instead of failing or writing nobody.
#[tokio::test]
async fn an_unmapped_owner_is_copied_as_mode_only() {
    let (adapter, expected) = unmapped_owner_adapter();
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    let plan = adapter
        .copied_metadata_observation_plan()
        .unwrap_or_else(|| panic!("metadata observation plan must be present"));
    let copied = adapter
        .observe_copy_bound(&path, &expected, plan)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(copied.mode_without_ownership, Some(0o640));
    assert!(copied.owner_names_unmapped);
    assert!(matches!(
        copied.observations.ownership_mode(),
        MetadataObservation::NotRequested
    ));
}

#[tokio::test]
async fn automatic_metadata_is_bound_to_the_described_handle() {
    let protocol = Arc::new(CancellingProtocol {
        xattrs_supported: true,
        ..CancellingProtocol::default()
    });
    let identity = crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "source")
        .unwrap_or_else(|error| panic!("{error}"));
    let adapter = NfsMetadataAdapter::new(protocol.clone(), identity.clone());
    let plan = adapter
        .copied_metadata_observation_plan()
        .unwrap_or_else(|| panic!("metadata observation plan must be present"));
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    for (handle, matches) in [
        (b"source-handle".as_slice(), true),
        (b"replaced-handle".as_slice(), false),
    ] {
        let expected = crate::model::SourceIdentity::new(
            identity.clone(),
            crate::model::IdentityStrength::StableWithinBackend,
            handle,
        )
        .unwrap_or_else(|error| panic!("{error}"));
        let result = adapter.observe_bound(&path, &expected, plan).await;
        if matches {
            let observations = result.unwrap_or_else(|error| panic!("{error}"));
            assert!(
                matches!(observations.ownership_mode(), MetadataObservation::Value { value, .. } if *value == OwnershipMode { uid: 12345, gid: 12346, mode: 0o640 })
            );
            assert!(
                matches!(observations.timestamps(), MetadataObservation::Value { value, .. } if value.modified.is_some_and(|modified| modified.unix_nanos() == 1_700_000_001_123_456_789))
            );
            assert!(matches!(
                observations.acl(),
                MetadataObservation::NotRequested
            ));
            assert!(matches!(
                observations.xattrs(),
                MetadataObservation::NotRequested
            ));
        } else {
            assert!(
                matches!(result, Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Conflict)
            );
        }
    }
    // One stat supplies both the handle and baseline attributes; no extra identity RPC.
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn automatic_metadata_does_not_substitute_root_for_unknown_ownership() {
    let protocol = Arc::new(CancellingProtocol {
        xattrs_supported: true,
        ..CancellingProtocol::default()
    });
    let identity = crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "source")
        .unwrap_or_else(|error| panic!("{error}"));
    let adapter = NfsMetadataAdapter::new(protocol.clone(), identity);
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    for missing_uid in [true, false] {
        let mut entry = protocol
            .stat(&path)
            .await
            .unwrap_or_else(|_| panic!("stat failed"));
        if missing_uid {
            entry.uid = None;
        } else {
            entry.gid = None;
        }
        let result = adapter
            .observe_entry(
                &path,
                adapter
                    .copied_metadata_observation_plan()
                    .unwrap_or_else(|| panic!("metadata observation plan must be present")),
                entry,
            )
            .await;
        assert!(
            matches!(result, Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Unsupported)
        );
    }
}

#[tokio::test]
async fn modes_avoid_unrequested_or_unsupported_storage_calls() {
    for (mode, supported, expected) in [
        (
            ObservationMode::Omit,
            true,
            MetadataObservation::NotRequested,
        ),
        (
            ObservationMode::InlineOnly,
            true,
            MetadataObservation::NotRequested,
        ),
        (
            ObservationMode::Required,
            false,
            MetadataObservation::Unsupported,
        ),
    ] {
        let calls = AtomicUsize::new(0);
        let result = observe_optional(&StoragePath::root(), mode, supported, || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok::<_, super::super::source::NfsProtocolFailure>(7_u8)
        })
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(result, expected);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn optional_failure_policy_preserves_entry_scope() {
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    let failure = super::super::source::NfsProtocolFailure::new(
        FailureClass::PermissionDenied,
        Transience::Permanent,
    );
    let observed = observe_optional(&path, ObservationMode::BestEffort, true, || async {
        Err::<u8, _>(failure.clone())
    })
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        observed,
        MetadataObservation::Failed {
            class: FailureClass::PermissionDenied,
            ..
        }
    ));

    let required = observe_optional(&path, ObservationMode::Required, true, || async {
        Err::<u8, _>(failure)
    })
    .await;
    assert!(matches!(required, Err(StorageRoleFailure::Entry(error)) if error.path() == &path));
}

#[tokio::test]
async fn xattr_apply_stops_before_the_next_remote_mutation_after_cancel() {
    let cancel = tokio_util::sync::CancellationToken::new();
    let protocol = Arc::new(CancellingProtocol {
        cancel: cancel.clone(),
        xattrs_supported: true,
        ..CancellingProtocol::default()
    });
    let adapter = NfsMetadataAdapter::new(
        protocol.clone(),
        crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "metadata-test")
            .unwrap_or_else(|error| panic!("{error}")),
    );
    let values = vec![
        ExtendedAttribute::new(b"one".to_vec(), b"1".to_vec())
            .unwrap_or_else(|error| panic!("{error}")),
        ExtendedAttribute::new(b"two".to_vec(), b"2".to_vec())
            .unwrap_or_else(|error| panic!("{error}")),
    ];
    let result = adapter
        .apply(
            &StoragePath::new("file").unwrap_or_else(|error| panic!("{error}")),
            MetadataMutation::Xattrs(values),
            cancel,
        )
        .await;
    assert!(result.is_err());
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn mode_only_apply_never_observes_or_rewrites_numeric_ownership()
-> Result<(), Box<dyn std::error::Error>> {
    let protocol = Arc::new(CancellingProtocol::default());
    let adapter = NfsMetadataAdapter::new(
        protocol.clone(),
        crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "mode-only")?,
    );
    let path = StoragePath::new("file")?;
    adapter
        .apply(
            &path,
            MetadataMutation::Mode(0o640),
            tokio_util::sync::CancellationToken::new(),
        )
        .await?;
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 0o640);
    let cancel = tokio_util::sync::CancellationToken::new();
    cancel.cancel();
    let result = adapter
        .apply(&path, MetadataMutation::Mode(0o600), cancel)
        .await;
    assert!(
        matches!(result, Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Cancelled)
    );
    assert_eq!(protocol.sets.load(Ordering::SeqCst), 0o640);
    Ok(())
}

/// Every plan, answered from a listed child's READDIRPLUS attributes, is exactly what a GETATTR
/// of the same attributes gives — values, provenance and the `Required`-ownership refusal — and
/// a known owner refusal takes precedence over any outstanding ACL or xattr read.
#[tokio::test]
async fn a_listed_child_is_observed_exactly_as_a_getattr_would() {
    let path = StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
    let mut answered = 0;
    for (owner_unmapped, xattrs_supported) in [(false, false), (false, true), (true, true)] {
        let protocol = Arc::new(CancellingProtocol {
            xattrs_supported,
            owner_unmapped,
            ..CancellingProtocol::default()
        });
        let identity = crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "src")
            .unwrap_or_else(|error| panic!("{error}"));
        let adapter = NfsMetadataAdapter::new(Arc::clone(&protocol) as _, identity.clone());
        let listed = listed_like_stat(&protocol, &path, identity).await;
        for plan in ObservationPlan::every() {
            let wants = |mode, supported| {
                supported
                    && matches!(
                        mode,
                        ObservationMode::BestEffort | ObservationMode::Required
                    )
            };
            let rejected = owner_unmapped && plan.ownership_mode() == ObservationMode::Required;
            let needs_call =
                !rejected && (wants(plan.acl(), true) || wants(plan.xattrs(), xattrs_supported));
            match adapter.observe_listed(&listed, plan) {
                Some(from_listing) => {
                    assert!(!needs_call, "{plan:?} answered without its call");
                    if rejected {
                        assert!(
                            matches!(&from_listing, Err(StorageRoleFailure::Entry(error))
                            if error.class() == FailureClass::Unsupported
                            && error.transience() == Transience::Permanent)
                        );
                    }
                    let from_getattr = adapter.observe(&path, plan).await;
                    assert_eq!(
                        format!("{from_listing:?}"),
                        format!("{from_getattr:?}"),
                        "{plan:?} unmapped={owner_unmapped}"
                    );
                    answered += 1;
                }
                None => assert!(needs_call, "{plan:?} declined without a reason"),
            }
        }
    }
    assert!(answered > 300, "{answered}");
}

/// The descriptor an NFS listing builds from the attributes the fake's GETATTR returns.
async fn listed_like_stat(
    protocol: &CancellingProtocol,
    path: &StoragePath,
    identity: crate::model::BackendIdentity,
) -> SourceDescriptor {
    let attrs = protocol
        .stat(path)
        .await
        .unwrap_or_else(|_| panic!("the fake's GETATTR always answers"));
    let source_identity = crate::model::SourceIdentity::new(
        identity,
        crate::model::IdentityStrength::StableWithinBackend,
        &attrs.file_handle,
    )
    .unwrap_or_else(|error| panic!("{error}"));
    let mut listed = SourceDescriptor::new(
        path.clone(),
        crate::model::EntryKind::File,
        Some(1),
        source_identity,
    )
    .with_inline_timestamps(TimestampMetadata {
        accessed: attrs.atime.and_then(timestamp),
        modified: attrs.mtime.and_then(timestamp),
        changed: attrs.ctime.and_then(timestamp),
        created: None,
    });
    listed.inline_ownership = Some(inline_ownership(
        attrs.uid,
        attrs.gid,
        attrs.mode.unwrap_or_else(|| panic!("fixture mode")),
    ));
    listed
}

fn missing_facts(mode: ObservationMode) -> MetadataObservations {
    observations(
        &StoragePath::new("file").unwrap_or_else(|error| panic!("{error}")),
        ObservationPlan::default()
            .with_timestamps(mode)
            .with_ownership_mode(mode),
        None,
        TimestampMetadata {
            accessed: None,
            modified: None,
            changed: None,
            created: None,
        },
        (
            MetadataObservation::NotRequested,
            MetadataObservation::NotRequested,
        ),
    )
    .unwrap_or_else(|error| panic!("{error}"))
}

#[test]
fn missing_metadata_is_failed_only_when_the_plan_requests_it() {
    for mode in [
        ObservationMode::InlineOnly,
        ObservationMode::BestEffort,
        ObservationMode::Required,
    ] {
        let facts = missing_facts(mode);
        assert!(matches!(
            facts.timestamps(),
            MetadataObservation::Failed {
                class: FailureClass::Protocol,
                transience: Transience::Permanent
            }
        ));
        assert!(matches!(
            facts.ownership_mode(),
            MetadataObservation::Failed {
                class: FailureClass::Protocol,
                transience: Transience::Permanent
            }
        ));
        assert_eq!(facts.failures().count(), 2);
    }
    let facts = missing_facts(ObservationMode::Omit);
    assert!(matches!(
        facts.timestamps(),
        MetadataObservation::NotRequested
    ));
    assert!(matches!(
        facts.ownership_mode(),
        MetadataObservation::NotRequested
    ));
    assert_eq!(facts.failures().count(), 0);
}

#[tokio::test]
async fn partial_timestamps_keep_filter_facts_and_report_missing_mtime()
-> Result<(), Box<dyn std::error::Error>> {
    let path = StoragePath::new("file")?;
    let identity = crate::model::BackendIdentity::new(crate::model::BackendKind::Nfs, "partial")?;
    let optional = [
        TimestampFields::NONE,
        TimestampFields::ACCESSED,
        TimestampFields::CHANGED,
        TimestampFields::ACCESSED.with(TimestampField::Changed),
    ];
    for missing_times in optional
        .into_iter()
        .flat_map(|fields| [fields, fields.with(TimestampField::Modified)])
    {
        let protocol = Arc::new(CancellingProtocol {
            missing_times,
            ..CancellingProtocol::default()
        });
        let adapter = NfsMetadataAdapter::new(protocol.clone(), identity.clone());
        let listed = listed_like_stat(&protocol, &path, identity.clone()).await;
        let times = listed.inline_timestamps().ok_or("missing fixture times")?;
        let failed = MetadataObservation::Failed {
            class: FailureClass::Protocol,
            transience: Transience::Permanent,
        };
        let available = MetadataObservation::Value {
            value: times,
            provenance: MetadataProvenance::Inline,
        };
        let required = if times.modified.is_none() {
            &failed
        } else {
            &available
        };
        let bound = adapter
            .observe_copy_bound(
                &path,
                &listed.source_identity,
                adapter
                    .copied_metadata_observation_plan()
                    .ok_or("missing copy plan")?,
            )
            .await?;
        assert_eq!(bound.observations.timestamps(), required);
        for mode in [
            ObservationMode::Omit,
            ObservationMode::InlineOnly,
            ObservationMode::BestEffort,
            ObservationMode::Required,
        ] {
            let plan = ObservationPlan::default().with_timestamps(mode);
            let expected = match mode {
                ObservationMode::Omit => &MetadataObservation::NotRequested,
                ObservationMode::Required => required,
                _ if times.accessed.is_none() && times.changed.is_none() => required,
                _ => &available,
            };
            let inline = adapter
                .observe_listed(&listed, plan)
                .ok_or("unexpected I/O")??;
            let stat = adapter.observe(&path, plan).await?;
            let bound_stat = adapter
                .observe_bound(&path, &listed.source_identity, plan)
                .await?;
            let mut no_owner = listed.clone();
            no_owner.inline_ownership = None;
            let missing_owner = adapter
                .observe_listed(
                    &no_owner,
                    plan.with_ownership_mode(ObservationMode::InlineOnly),
                )
                .ok_or("missing owner bypassed NFS timestamp validation")??;
            assert_eq!(
                missing_owner.ownership_mode(),
                missing_facts(ObservationMode::InlineOnly).ownership_mode()
            );
            for facts in [&inline, &stat, &bound_stat, &missing_owner] {
                assert_eq!(
                    facts.timestamps(),
                    expected,
                    "{mode:?} missing {missing_times:?}"
                );
                let failure = facts.failures().find(|f| f.family == F::Timestamps);
                assert_eq!(
                    failure.map(|f| (f.class, f.transience)),
                    (mode != ObservationMode::Omit && times.modified.is_none())
                        .then_some((FailureClass::Protocol, Transience::Permanent))
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn missing_mode_blocks_purge_for_both_listed_and_stat_observations()
-> Result<(), Box<dyn std::error::Error>> {
    let protocol = Arc::new(CancellingProtocol::default());
    let id = BackendIdentity::new(BackendKind::Nfs, "missing-mode")?;
    let adapter = NfsMetadataAdapter::new(protocol.clone(), id.clone());
    let path = StoragePath::new("dir")?;
    let mut attrs = protocol.stat(&path).await.map_err(|_| "fixture stat")?;
    attrs.mode = None;
    attrs.ownership_available = false;
    let current = directory_without_mode(&path, &attrs);
    let listed = descriptor(&id, path.clone(), &current)?;
    let plan = ObservationPlan::default()
        .with_ownership_mode(ObservationMode::InlineOnly)
        .with_timestamps(ObservationMode::InlineOnly);
    let inline = adapter
        .observe_listed(&listed, plan)
        .ok_or("unexpected I/O")??;
    let stat = adapter.observe_entry(&path, plan, attrs).await?;
    assert_eq!(inline.ownership_mode(), stat.ownership_mode());
    assert_eq!(inline.timestamps(), stat.timestamps());
    let entry = ObservedEntry::new(
        path,
        EntryKind::Directory,
        None,
        current.timestamps.and_then(|t| t.modified),
        listed.source_identity.clone(),
    )?
    .with_permissions(listed.permissions.clone())?;
    for facts in [inline, stat] {
        assert_eq!(facts.failures().count(), 1);
        let result = purge::verify_current(&entry.clone().with_metadata(facts), &current);
        assert!(matches!(result, Err(err) if err.class == FailureClass::Unsupported));
    }
    Ok(())
}

#[tokio::test]
async fn only_owner_io_can_fill_an_absent_listed_owner() -> Result<(), Box<dyn std::error::Error>> {
    let protocol = Arc::new(CancellingProtocol::default());
    let id = BackendIdentity::new(BackendKind::Nfs, "missing-owner")?;
    let adapter = NfsMetadataAdapter::new(protocol.clone(), id.clone());
    let mut listed = listed_like_stat(&protocol, &StoragePath::new("file")?, id).await;
    listed.inline_ownership = None;
    for plan in ObservationPlan::every().filter(|p| {
        p.acl() == ObservationMode::Omit
            && p.xattrs() == ObservationMode::Omit
            && p.tags() == ObservationMode::Omit
    }) {
        let answer = adapter.observe_listed(&listed, plan);
        if plan.ownership_mode().permits_io() {
            assert!(answer.is_none(), "{plan:?}");
            let fetched = adapter.observe(&listed.path, plan).await?;
            assert!(fetched.ownership_mode().value().is_some());
        } else {
            let facts = answer.ok_or("unrelated time mode triggered owner stat")??;
            assert_eq!(
                facts.ownership_mode(),
                missing_facts(plan.ownership_mode()).ownership_mode()
            );
        }
    }
    Ok(())
}

fn directory_without_mode(
    path: &StoragePath,
    attrs: &NfsMetadataInline,
) -> NfsNamespaceObservation {
    NfsNamespaceObservation {
        path: path.clone(),
        kind: EntryKind::Directory,
        size: None,
        file_handle: attrs.file_handle.clone(),
        mode: None,
        uid: attrs.uid,
        gid: attrs.gid,
        ownership: None,
        timestamps: Some(TimestampMetadata {
            accessed: attrs.atime.and_then(timestamp),
            modified: attrs.mtime.and_then(timestamp),
            changed: attrs.ctime.and_then(timestamp),
            created: None,
        }),
    }
}
