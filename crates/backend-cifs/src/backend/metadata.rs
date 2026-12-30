use std::error::Error as StdError;
use std::fmt;
use std::io::Cursor;
use std::sync::Arc;

use async_trait::async_trait;
use binrw::{BinRead as _, BinWrite as _};
use tokio_util::sync::CancellationToken;

use super::source::{
    CifsSourceFacts, classified_failure, classify, descriptor_from_facts, entry_failure,
    smb_error_class,
};
use crate::model::{
    AclEncoding, AclMetadata, BackendIdentity, FailureClass, MetadataCapabilities,
    MetadataFamily as F, MetadataObservation, MetadataObservations, MetadataProvenance,
    ObservationMode, ObservationPlan, ObservationSupport as S, Operation, StoragePath,
    StorageTimestamp, TimePrecision, TimestampMetadata,
};
use crate::storage::{Metadata, MetadataMutation, StorageRoleFailure};

#[derive(Clone)]
pub(super) struct CifsInlineMetadata {
    pub(super) facts: CifsSourceFacts,
    pub(super) accessed: std::time::SystemTime,
    pub(super) modified: std::time::SystemTime,
    pub(super) changed: std::time::SystemTime,
    pub(super) created: std::time::SystemTime,
    /// `FILE_ATTRIBUTE_READONLY`, when the operation that produced this record carried it.
    ///
    /// Both `QUERY_DIRECTORY` records and the `CREATE` response snapshot carry the attribute,
    /// so `list` and `metadata` fill it. It stays optional for protocols whose records omit it,
    /// so an unknown attribute is never reported as a writable entry.
    pub(super) readonly: Option<bool>,
    /// `FILE_ATTRIBUTE_REPARSE_POINT` (symbolic link, junction, …) as the record reported it;
    /// `false` when it carried no attributes. A recursive delete never descends into one.
    pub(super) reparse_point: bool,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum TimestampWriteFailure {
    #[error("timestamps SET_INFO was refused or skipped: {0}")]
    Unchanged(#[source] smb_domain::Error),
    #[error("timestamps SET_INFO failed: {0}")]
    Set(#[source] smb_domain::Error),
    #[error("timestamps CLOSE failed: {error}")]
    Close {
        #[source]
        error: smb_domain::Error,
        set_error: Option<Box<smb_domain::Error>>,
    },
}

pub(super) enum MetadataWriteFailure {
    Refused(StorageRoleFailure),
    Unconfirmed(StorageRoleFailure),
}

impl MetadataWriteFailure {
    fn into_error(self) -> StorageRoleFailure {
        match self {
            Self::Refused(error) | Self::Unconfirmed(error) => error,
        }
    }
}

#[async_trait]
pub(super) trait CifsMetadataWriter: Send + Sync {
    async fn apply_checked(
        &self,
        path: &StoragePath,
        mutation: MetadataMutation,
        cancel: CancellationToken,
        checkpoint_payload: Option<&StoragePath>,
    ) -> Result<(), MetadataWriteFailure>;
}

#[async_trait]
pub(super) trait CifsMetadataProtocol: Send + Sync {
    async fn metadata(&self, path: &StoragePath) -> smb_domain::Result<CifsInlineMetadata>;
    async fn set_timestamps(
        &self,
        path: &StoragePath,
        value: TimestampMetadata,
        cancel: &CancellationToken,
    ) -> Result<(), TimestampWriteFailure>;
    async fn get_acl(
        &self,
        path: &StoragePath,
    ) -> smb_domain::Result<smb_domain::SecurityDescriptor>;
    async fn set_acl(
        &self,
        path: &StoragePath,
        descriptor: smb_domain::SecurityDescriptor,
    ) -> smb_domain::Result<()>;
}

pub(super) struct CifsMetadata {
    protocol: Arc<dyn CifsMetadataProtocol>,
    identity: BackendIdentity,
}

impl CifsMetadata {
    pub(super) fn new<P>(protocol: Arc<P>, identity: BackendIdentity) -> Self
    where
        P: CifsMetadataProtocol + 'static,
    {
        Self { protocol, identity }
    }
}

impl CifsMetadata {
    async fn apply_acl(
        &self,
        path: &StoragePath,
        value: &AclMetadata,
    ) -> Result<(), StorageRoleFailure> {
        let source = decode_acl(path, value)?;
        let target = self
            .protocol
            .get_acl(path)
            .await
            .map_err(|error| classify(path, Operation::Metadata, &error))?;
        let Some(expected) = merge_dacl(&source, target) else {
            return Ok(());
        };
        self.set_verified_acl(path, expected).await
    }

    async fn set_verified_acl(
        &self,
        path: &StoragePath,
        expected: smb_domain::SecurityDescriptor,
    ) -> Result<(), StorageRoleFailure> {
        self.protocol
            .set_acl(path, expected.clone())
            .await
            .map_err(|error| classify(path, Operation::Metadata, &error))?;
        let actual = self
            .protocol
            .get_acl(path)
            .await
            .map_err(|error| classify(path, Operation::Metadata, &error))?;
        verify_acl_readback(path, &expected, &actual)
    }

    async fn observe_inline(
        &self,
        path: &StoragePath,
        plan: ObservationPlan,
        inline: CifsInlineMetadata,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        let acl = observe_acl(self.protocol.as_ref(), path, plan.acl()).await?;
        let timestamps = match plan.timestamps() {
            ObservationMode::Omit => MetadataObservation::NotRequested,
            _ => MetadataObservation::Value {
                value: inline_timestamps(&inline),
                provenance: MetadataProvenance::Inline,
            },
        };
        MetadataObservations::new(
            acl,
            cannot_read(plan.xattrs()),
            not_applicable(plan.tags()),
            not_applicable(plan.ownership_mode()),
            timestamps,
        )
        .map_err(|_| entry_failure(path, Operation::Metadata, FailureClass::Protocol))
    }
}

#[async_trait]
impl Metadata for CifsMetadata {
    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default()
            .with(F::Acl, S::Supported)
            .with(F::Xattrs, S::Unsupported)
            .with(F::Tags, S::NotApplicable)
            .with(F::OwnershipMode, S::NotApplicable)
            .with(F::Timestamps, S::Supported)
    }

    fn copied_metadata_observation_plan(&self) -> Option<ObservationPlan> {
        Some(
            ObservationPlan::default()
                .with_ownership_mode(ObservationMode::InlineOnly)
                .with_timestamps(ObservationMode::Required),
        )
    }

    async fn observe_bound(
        &self,
        path: &StoragePath,
        expected: &crate::model::SourceIdentity,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        let inline = self
            .protocol
            .metadata(path)
            .await
            .map_err(|error| classify(path, Operation::Observe, &error))?;
        let observed =
            descriptor_from_facts(&self.identity, path, &inline.facts, Operation::Observe)?;
        if observed.source_identity != *expected {
            return Err(entry_failure(
                path,
                Operation::Observe,
                FailureClass::Conflict,
            ));
        }
        self.observe_inline(path, plan, inline).await
    }

    async fn observe(
        &self,
        path: &StoragePath,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        let inline = self
            .protocol
            .metadata(path)
            .await
            .map_err(|error| classify(path, Operation::Observe, &error))?;
        self.observe_inline(path, plan, inline).await
    }

    async fn apply(
        &self,
        path: &StoragePath,
        mutation: MetadataMutation,
        cancel: CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        self.apply_mutation(path, mutation, cancel)
            .await
            .map_err(MetadataWriteFailure::into_error)
    }
}

#[async_trait]
impl CifsMetadataWriter for CifsMetadata {
    async fn apply_checked(
        &self,
        path: &StoragePath,
        mutation: MetadataMutation,
        cancel: CancellationToken,
        checkpoint_payload: Option<&StoragePath>,
    ) -> Result<(), MetadataWriteFailure> {
        if let Some(payload) = checkpoint_payload {
            if cancel.is_cancelled() {
                return Err(MetadataWriteFailure::Refused(entry_failure(
                    path,
                    Operation::Metadata,
                    FailureClass::Cancelled,
                )));
            }
            let MetadataMutation::Acl(value) = mutation else {
                return Err(MetadataWriteFailure::Refused(entry_failure(
                    path,
                    Operation::Metadata,
                    FailureClass::InvalidInput,
                )));
            };
            let source = decode_acl(path, &value).map_err(MetadataWriteFailure::Refused)?;
            let current = self.protocol.get_acl(payload).await.map_err(|error| {
                MetadataWriteFailure::Refused(classify(payload, Operation::Metadata, &error))
            })?;
            // Use the payload's inherited ACL to predict its resulting access.
            // The pointer stays protected throughout the metadata update.
            let mut expected = merge_dacl(&source, current.clone()).unwrap_or(current);
            super::checkpoint_acl::freeze_dacl(&mut expected);
            return self
                .set_verified_acl(path, expected)
                .await
                .map_err(MetadataWriteFailure::Unconfirmed);
        }
        self.apply_mutation(path, mutation, cancel).await
    }
}

impl CifsMetadata {
    async fn apply_mutation(
        &self,
        path: &StoragePath,
        mutation: MetadataMutation,
        cancel: CancellationToken,
    ) -> Result<(), MetadataWriteFailure> {
        if cancel.is_cancelled() {
            return Err(MetadataWriteFailure::Refused(entry_failure(
                path,
                Operation::Metadata,
                FailureClass::Cancelled,
            )));
        }
        if mutation.has_read_only_fields() {
            return Err(MetadataWriteFailure::Refused(entry_failure(
                path,
                Operation::Metadata,
                FailureClass::Unsupported,
            )));
        }
        match mutation {
            MetadataMutation::Timestamps(value) => self
                .protocol
                .set_timestamps(path, value, &cancel)
                .await
                .map_err(|failure| classify_timestamp_failure(path, failure)),
            MetadataMutation::Acl(value) => self
                .apply_acl(path, &value)
                .await
                .map_err(MetadataWriteFailure::Refused),
            _ => Err(MetadataWriteFailure::Refused(entry_failure(
                path,
                Operation::Metadata,
                FailureClass::Unsupported,
            ))),
        }
    }
}

#[derive(Debug)]
struct TimestampWriteDiagnostic(TimestampWriteFailure);

impl fmt::Display for TimestampWriteDiagnostic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match &self.0 {
            TimestampWriteFailure::Close {
                set_error: Some(cause),
                ..
            } => format!(
                "CIFS Metadata {} (previous SET_INFO error: {cause})",
                self.0
            ),
            _ => format!("CIFS Metadata {}", self.0),
        };
        formatter.write_str(&text.replace('\0', "\\0"))
    }
}

impl StdError for TimestampWriteDiagnostic {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.0)
    }
}

fn classify_timestamp_failure(
    path: &StoragePath,
    failure: TimestampWriteFailure,
) -> MetadataWriteFailure {
    let error = match &failure {
        TimestampWriteFailure::Unchanged(error) | TimestampWriteFailure::Set(error) => error,
        // Preserve the original SET classification when both operations failed.
        // The unresolved CLOSE still stops a staged batch.
        TimestampWriteFailure::Close { error, set_error } => set_error.as_deref().unwrap_or(error),
    };
    let (class, transience) = smb_error_class(error, Operation::Metadata);
    let refused = matches!(failure, TimestampWriteFailure::Unchanged(_));
    let role = classified_failure(
        path,
        Operation::Metadata,
        class,
        transience,
        TimestampWriteDiagnostic(failure),
    );
    if refused {
        MetadataWriteFailure::Refused(role)
    } else {
        MetadataWriteFailure::Unconfirmed(role)
    }
}

/// Keeps only explicit DACL entries plus the inheritance-protection bit, mirroring the
/// Windows `storage::windows_acl::copy_acl` contract: inherited ACEs belong to the destination tree.
fn explicit_dacl(mut descriptor: smb_domain::SecurityDescriptor) -> smb_domain::SecurityDescriptor {
    if let Some(dacl) = descriptor.dacl.as_mut() {
        dacl.ace.retain(|ace| !ace.ace_flags.inherited());
    }
    descriptor
}

/// Builds the descriptor to apply: source explicit ACEs first, then the target's inherited
/// ACEs (canonical order) unless the source DACL is protected, since `SE_DACL_PROTECTED`
/// means the object stops inheriting. Stale explicit ACEs on the target are dropped so
/// the result mirrors the source. Returns `None` when there is nothing to apply: the
/// source has a NULL DACL (no ACL information, everyone-allowed on NTFS), or the target
/// already matches (no explicit ACEs on either side and the same protection bit), so an
/// unchanged file costs no `SET_INFO`.
fn merge_dacl(
    source: &smb_domain::SecurityDescriptor,
    mut target: smb_domain::SecurityDescriptor,
) -> Option<smb_domain::SecurityDescriptor> {
    source.dacl.as_ref()?;
    let source_protected = source.control.dacl_protected();
    let explicit: Vec<_> = source
        .dacl
        .iter()
        .flat_map(|dacl| dacl.ace.iter())
        .filter(|ace| !ace.ace_flags.inherited())
        .cloned()
        .collect();
    // A protected empty DACL clears inherited ACEs too. A NULL DACL never matches empty.
    let target_matches_empty = target.dacl.as_ref().is_some_and(|dacl| {
        dacl.ace
            .iter()
            .all(|ace| !source_protected && ace.ace_flags.inherited())
    });
    if source_protected == target.control.dacl_protected()
        && target.control.dacl_present()
        && explicit.is_empty()
        && target_matches_empty
    {
        return None;
    }
    let revision = source
        .dacl
        .as_ref()
        .or(target.dacl.as_ref())
        .map_or(smb_domain::protocol::AclRevision::Nt4, |dacl| {
            dacl.acl_revision
        });
    let mut ace = explicit;
    match target.dacl.take() {
        Some(dacl) if !source_protected => {
            ace.extend(dacl.ace.into_iter().filter(|ace| ace.ace_flags.inherited()));
        }
        _ => {}
    }
    target.dacl = Some(smb_domain::protocol::ACL {
        acl_revision: revision,
        ace,
    });
    target.control = target
        .control
        .with_dacl_present(true)
        .with_dacl_protected(source_protected);
    Some(target)
}

/// Verifies supported DACL fields immediately after SET, before any rename or later mutation.
/// ACL revision and unrelated owner/group descriptor fields do not change access semantics.
fn verify_acl_readback(
    path: &StoragePath,
    expected: &smb_domain::SecurityDescriptor,
    actual: &smb_domain::SecurityDescriptor,
) -> Result<(), StorageRoleFailure> {
    let mismatch = if expected.control.dacl_protected() != actual.control.dacl_protected() {
        "DACL protection differs"
    } else if expected.control.dacl_present() != actual.control.dacl_present() {
        "DACL presence differs"
    } else if expected.dacl.as_ref().map(|acl| &acl.ace) != actual.dacl.as_ref().map(|acl| &acl.ace)
    {
        "DACL ACE contents, order, or NULL state differs"
    } else {
        return Ok(());
    };
    Err(super::source::entry_failure_with_transience(
        path,
        Operation::Metadata,
        FailureClass::Protocol,
        crate::model::Transience::Permanent,
        &format!("CIFS ACL SET readback mismatch: {mismatch}"),
    ))
}

fn decode_acl(
    path: &StoragePath,
    value: &AclMetadata,
) -> Result<smb_domain::SecurityDescriptor, StorageRoleFailure> {
    if value.encoding() != AclEncoding::WindowsSecurityDescriptor {
        return Err(entry_failure(
            path,
            Operation::Metadata,
            FailureClass::InvalidInput,
        ));
    }
    let bytes = value
        .access()
        .ok_or_else(|| entry_failure(path, Operation::Metadata, FailureClass::InvalidInput))?;
    smb_domain::SecurityDescriptor::read_le(&mut Cursor::new(bytes))
        .map_err(|_| entry_failure(path, Operation::Metadata, FailureClass::InvalidInput))
}

async fn observe_acl(
    protocol: &dyn CifsMetadataProtocol,
    path: &StoragePath,
    mode: ObservationMode,
) -> Result<MetadataObservation<AclMetadata>, StorageRoleFailure> {
    if matches!(mode, ObservationMode::Omit | ObservationMode::InlineOnly) {
        return Ok(MetadataObservation::NotRequested);
    }
    match protocol.get_acl(path).await {
        Ok(descriptor) => {
            let mut output = Cursor::new(Vec::new());
            explicit_dacl(descriptor)
                .write_le(&mut output)
                .map_err(|_| entry_failure(path, Operation::Observe, FailureClass::Protocol))?;
            let value =
                AclMetadata::new(AclEncoding::WindowsSecurityDescriptor, output.into_inner())
                    .map_err(|_| entry_failure(path, Operation::Observe, FailureClass::Protocol))?;
            Ok(MetadataObservation::Value {
                value,
                provenance: MetadataProvenance::AdditionalCall,
            })
        }
        Err(error) => match classify(path, Operation::Observe, &error) {
            StorageRoleFailure::Entry(error) if mode == ObservationMode::BestEffort => {
                Ok(MetadataObservation::Failed {
                    class: error.class(),
                    transience: error.transience(),
                })
            }
            failure => Err(failure),
        },
    }
}

/// A family this adapter cannot read at all — extended attributes: SMB carries them, but the
/// smb-rs domain API exposes no EA query (upstream request S2). Saying `NotApplicable` instead
/// would claim the file has none, and a copy that asked for them would drop them without a reason.
fn cannot_read<T>(mode: ObservationMode) -> MetadataObservation<T> {
    if mode == ObservationMode::Omit {
        MetadataObservation::NotRequested
    } else {
        MetadataObservation::Unsupported
    }
}

fn not_applicable<T>(mode: ObservationMode) -> MetadataObservation<T> {
    if mode == ObservationMode::Omit {
        MetadataObservation::NotRequested
    } else {
        MetadataObservation::NotApplicable
    }
}

/// The four timestamps of one inline observation, preserving SMB `ChangeTime` as `changed`.
pub(super) fn inline_timestamps(inline: &CifsInlineMetadata) -> TimestampMetadata {
    TimestampMetadata {
        accessed: timestamp(inline.accessed),
        modified: timestamp(inline.modified),
        // SMB ChangeTime is POSIX-like ctime (metadata change), not a creation time.
        changed: timestamp(inline.changed),
        created: timestamp(inline.created),
    }
}

pub(super) fn timestamp(value: std::time::SystemTime) -> Option<StorageTimestamp> {
    let nanos = match value.duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => i128::try_from(duration.as_nanos()).ok()?,
        Err(error) => -i128::try_from(error.duration().as_nanos()).ok()?,
    };
    StorageTimestamp::new(nanos, TimePrecision::HundredNanoseconds).ok()
}

pub(super) fn timestamp_update(
    value: TimestampMetadata,
) -> smb_domain::Result<smb_domain::MetadataUpdate> {
    Ok(smb_domain::MetadataUpdate {
        accessed: system_time(value.accessed)?,
        written: system_time(value.modified)?,
        created: system_time(value.created)?,
    })
}

fn system_time(
    value: Option<StorageTimestamp>,
) -> smb_domain::Result<Option<std::time::SystemTime>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let nanos = value.unix_nanos();
    let magnitude = nanos.unsigned_abs();
    let seconds = u64::try_from(magnitude / 1_000_000_000)
        .map_err(|_| smb_domain::Error::InvalidArgument("timestamp is out of range".into()))?;
    let fraction = u32::try_from(magnitude % 1_000_000_000)
        .map_err(|_| smb_domain::Error::InvalidArgument("invalid timestamp fraction".into()))?;
    let duration = std::time::Duration::new(seconds, fraction);
    let time = if nanos < 0 {
        std::time::UNIX_EPOCH.checked_sub(duration)
    } else {
        std::time::UNIX_EPOCH.checked_add(duration)
    };
    time.map(Some)
        .ok_or_else(|| smb_domain::Error::InvalidArgument("timestamp is out of range".into()))
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use smb_domain::error::NetworkFailure;

    use crate::backend::source::{CifsReadCursor, CifsReadSource, CifsSourceProtocol};
    use crate::model::{BackendKind, IdentityStrength};
    use crate::storage::ReadSource;

    use super::*;

    #[derive(Default)]
    struct ProbeProtocol {
        network_metadata: bool,
        network_acl: bool,
        acl_calls: AtomicUsize,
        file_id: Option<u64>,
        change_time: std::time::Duration,
        sets: std::sync::Mutex<Vec<TimestampMetadata>>,
    }

    #[async_trait]
    impl CifsSourceProtocol for ProbeProtocol {
        async fn describe(&self, path: &StoragePath) -> smb_domain::Result<CifsInlineMetadata> {
            let mut first = self.metadata(path).await?;
            first.changed = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1);
            first.facts.identity = bytes::Bytes::from_static(b"earlier-version");
            Ok(first)
        }

        async fn open(
            &self,
            _path: &StoragePath,
        ) -> smb_domain::Result<(Box<dyn CifsReadCursor>, CifsSourceFacts)> {
            panic!("metadata observation must not open a read cursor")
        }
    }

    #[async_trait]
    impl CifsMetadataProtocol for ProbeProtocol {
        async fn metadata(&self, _path: &StoragePath) -> smb_domain::Result<CifsInlineMetadata> {
            if self.network_metadata {
                return Err(smb_domain::Error::NetworkOutcomeUnknown(
                    NetworkFailure::ConnectionLost,
                ));
            }
            Ok(CifsInlineMetadata {
                facts: CifsSourceFacts {
                    kind: crate::model::EntryKind::File,
                    size: 4,
                    identity: bytes::Bytes::from_static(b"source-version"),
                    file_id: self.file_id,
                    maximum_read_chunk: 1024,
                },
                accessed: std::time::UNIX_EPOCH,
                modified: std::time::UNIX_EPOCH,
                changed: std::time::UNIX_EPOCH + self.change_time,
                created: std::time::UNIX_EPOCH,
                readonly: None,
                reparse_point: false,
            })
        }

        async fn set_timestamps(
            &self,
            _path: &StoragePath,
            value: TimestampMetadata,
            _cancel: &CancellationToken,
        ) -> Result<(), TimestampWriteFailure> {
            self.sets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(value);
            Ok(())
        }

        async fn get_acl(
            &self,
            _path: &StoragePath,
        ) -> smb_domain::Result<smb_domain::SecurityDescriptor> {
            self.acl_calls.fetch_add(1, Ordering::SeqCst);
            if self.network_acl {
                return Err(smb_domain::Error::NetworkOutcomeUnknown(
                    NetworkFailure::ConnectionLost,
                ));
            }
            Err(smb_domain::Error::InvalidMessage(
                "scripted ACL failure".into(),
            ))
        }

        async fn set_acl(
            &self,
            _path: &StoragePath,
            _descriptor: smb_domain::SecurityDescriptor,
        ) -> smb_domain::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn server_cancellation_and_unconfirmed_close_keep_both_native_causes()
    -> Result<(), Box<dyn StdError>> {
        let cancelled = smb_domain::protocol::Status::Cancelled as u32;
        let path = StoragePath::new("stage")?;
        let failure = classify_timestamp_failure(
            &path,
            TimestampWriteFailure::Close {
                error: smb_domain::Error::OutcomeUnknown,
                set_error: Some(Box::new(smb_domain::Error::UnexpectedMessageStatus(
                    cancelled,
                ))),
            },
        );
        let MetadataWriteFailure::Unconfirmed(StorageRoleFailure::Entry(error)) = failure else {
            panic!("expected an unconfirmed entry failure");
        };
        assert_eq!(error.class(), FailureClass::Cancelled);
        let cause = error
            .source()
            .and_then(|cause| cause.downcast_ref::<TimestampWriteFailure>());
        assert!(matches!(
            cause,
            Some(TimestampWriteFailure::Close {
                error: smb_domain::Error::OutcomeUnknown,
                set_error: Some(set_error),
            }) if matches!(**set_error, smb_domain::Error::UnexpectedMessageStatus(code)
                            if code == cancelled)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn metadata_and_optional_acl_observations_propagate_network_loss()
    -> Result<(), Box<dyn StdError>> {
        for acl_fault in [false, true] {
            let protocol = Arc::new(ProbeProtocol {
                network_metadata: !acl_fault,
                network_acl: acl_fault,
                ..ProbeProtocol::default()
            });
            let identity = BackendIdentity::new(BackendKind::Cifs, "network-fixture")?;
            let path = StoragePath::new("source")?;
            let facts = ProbeProtocol::default().metadata(&path).await?.facts;
            let expected = descriptor_from_facts(&identity, &path, &facts, Operation::Observe)?
                .source_identity;
            let adapter = CifsMetadata::new(protocol, identity);
            let plan = ObservationPlan::default().with_acl(ObservationMode::BestEffort);
            for bound in [false, true] {
                let result = if bound {
                    adapter.observe_bound(&path, &expected, plan).await
                } else {
                    adapter.observe(&path, plan).await
                };
                assert!(matches!(result, Err(StorageRoleFailure::Session(error))
                    if error.class() == FailureClass::Connectivity));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn stable_file_id_keeps_both_change_times_for_the_transfer_check()
    -> Result<(), Box<dyn StdError>> {
        let protocol = Arc::new(ProbeProtocol {
            file_id: Some(42),
            change_time: std::time::Duration::from_secs(2),
            ..ProbeProtocol::default()
        });
        let identity = BackendIdentity::new(BackendKind::Cifs, "test")?;
        let source = CifsReadSource::new(Arc::clone(&protocol), identity.clone());
        let adapter = CifsMetadata::new(protocol, identity);
        let path = StoragePath::new("source")?;
        let descriptor = source.describe(&path).await?;
        assert_eq!(
            descriptor.source_identity.strength(),
            IdentityStrength::StableWithinBackend
        );
        let before = descriptor
            .inline_timestamps
            .ok_or("missing CREATE timestamps")?;
        let plan = adapter
            .copied_metadata_observation_plan()
            .ok_or("missing plan")?;
        let observed = adapter
            .observe_bound(&path, &descriptor.source_identity, plan)
            .await?;
        let after = observed
            .timestamps()
            .value()
            .ok_or("missing bound timestamps")?;
        assert_eq!(before.modified, timestamp(std::time::UNIX_EPOCH));
        assert_eq!(after.modified, before.modified);
        assert_eq!(
            before.changed.map(StorageTimestamp::unix_nanos),
            Some(1_000_000_000)
        );
        assert_eq!(
            after.changed.map(StorageTimestamp::unix_nanos),
            Some(2_000_000_000)
        );
        Ok(())
    }

    #[tokio::test]
    async fn copied_timestamps_are_bound_to_the_observed_source_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let protocol = Arc::new(ProbeProtocol::default());
        let identity = BackendIdentity::new(crate::model::BackendKind::Cifs, "test")?;
        let adapter = CifsMetadata::new(protocol.clone(), identity.clone());
        let path = StoragePath::new("source")?;
        let mut inline = protocol.metadata(&path).await?;
        let plan = adapter
            .copied_metadata_observation_plan()
            .ok_or("missing plan")?;
        let descriptor =
            descriptor_from_facts(&identity, &path, &inline.facts, Operation::Metadata)?;
        let observed = adapter
            .observe_bound(&path, &descriptor.source_identity, plan)
            .await?;
        assert!(matches!(
            observed.timestamps(),
            MetadataObservation::Value { .. }
        ));
        assert_eq!(
            observed.ownership_mode(),
            &MetadataObservation::NotApplicable
        );
        assert_eq!(protocol.acl_calls.load(Ordering::SeqCst), 0);
        inline.facts.identity = bytes::Bytes::from_static(b"different-version");
        let changed = descriptor_from_facts(&identity, &path, &inline.facts, Operation::Metadata)?;
        assert!(
            matches!(adapter.observe_bound(&path, &changed.source_identity, plan).await,
            Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Conflict)
        );
        Ok(())
    }

    #[tokio::test]
    async fn mtime_only_application_and_cancellation_preserve_unrequested_fields()
    -> Result<(), Box<dyn std::error::Error>> {
        let protocol = Arc::new(ProbeProtocol::default());
        let adapter = CifsMetadata::new(
            protocol.clone(),
            BackendIdentity::new(crate::model::BackendKind::Cifs, "test")?,
        );
        let path = StoragePath::new("target")?;
        let value = TimestampMetadata {
            accessed: None,
            modified: Some(StorageTimestamp::new(
                1_700_000_001_123_456_700,
                TimePrecision::HundredNanoseconds,
            )?),
            changed: None,
            created: None,
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        adapter
            .apply(&path, MetadataMutation::Timestamps(value), cancel.clone())
            .await?;
        let readonly = TimestampMetadata {
            changed: value.modified,
            ..value
        };
        assert!(
            matches!(adapter.apply(&path, MetadataMutation::Timestamps(readonly), cancel.clone()).await,
            Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Unsupported)
        );
        let update = timestamp_update(value)?;
        assert_eq!(update.accessed, None);
        assert_eq!(update.created, None);
        assert_eq!(update.written.and_then(timestamp), value.modified);
        cancel.cancel();
        assert!(
            matches!(adapter.apply(&path, MetadataMutation::Timestamps(value), cancel).await,
            Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Cancelled && error.transience() == crate::model::Transience::Transient)
        );
        assert_eq!(
            *protocol
                .sets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            vec![value]
        );
        Ok(())
    }

    #[test]
    fn timestamp_conversion_handles_pre_epoch_and_rejects_overflow()
    -> Result<(), Box<dyn std::error::Error>> {
        let before = StorageTimestamp::new(-100, TimePrecision::HundredNanoseconds)?;
        assert_eq!(system_time(Some(before))?.and_then(timestamp), Some(before));
        assert!(
            system_time(Some(StorageTimestamp::new(
                i128::MAX,
                TimePrecision::Nanoseconds
            )?))
            .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn xattrs_asked_for_are_unreadable_not_absent() -> Result<(), Box<dyn std::error::Error>>
    {
        let metadata = CifsMetadata::new(
            Arc::new(ProbeProtocol::default()),
            BackendIdentity::new(crate::model::BackendKind::Cifs, "test")?,
        );
        let path = StoragePath::new("file")?;
        let omitted = metadata.observe(&path, ObservationPlan::default()).await?;
        assert_eq!(omitted.xattrs(), &MetadataObservation::NotRequested);
        for mode in [ObservationMode::BestEffort, ObservationMode::Required] {
            let asked = metadata
                .observe(&path, ObservationPlan::default().with_xattrs(mode))
                .await?;
            assert_eq!(
                asked.xattrs(),
                &MetadataObservation::Unsupported,
                "{mode:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn acl_requires_explicit_additional_call_mode() -> Result<(), Box<dyn std::error::Error>>
    {
        let protocol = Arc::new(ProbeProtocol::default());
        let metadata = CifsMetadata::new(
            Arc::clone(&protocol),
            BackendIdentity::new(crate::model::BackendKind::Cifs, "test")?,
        );
        let path = StoragePath::new("file")?;

        for plan in [
            ObservationPlan::default(),
            ObservationPlan::default().with_acl(ObservationMode::InlineOnly),
        ] {
            let observed = metadata.observe(&path, plan).await?;
            assert_eq!(observed.acl(), &MetadataObservation::NotRequested);
        }
        assert_eq!(protocol.acl_calls.load(Ordering::SeqCst), 0);

        let observed = metadata
            .observe(
                &path,
                ObservationPlan::default().with_acl(ObservationMode::BestEffort),
            )
            .await?;
        assert!(matches!(
            observed.acl(),
            MetadataObservation::Failed {
                class: FailureClass::Protocol,
                ..
            }
        ));
        assert_eq!(protocol.acl_calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn change_time_is_observed_as_changed_not_created() -> Result<(), Box<dyn StdError>> {
        let change_time = std::time::Duration::from_secs(1_700_000_000);
        let protocol = Arc::new(ProbeProtocol {
            change_time,
            ..ProbeProtocol::default()
        });
        let adapter = CifsMetadata::new(
            Arc::clone(&protocol),
            BackendIdentity::new(crate::model::BackendKind::Cifs, "test")?,
        );
        assert_eq!(
            adapter
                .observation_capabilities()
                .timestamp_field_support(crate::model::TimestampField::Changed),
            crate::model::ObservationSupport::Supported
        );
        let path = StoragePath::new("file")?;
        let inline = protocol.metadata(&path).await?;
        let observed = adapter
            .observe_inline(
                &path,
                ObservationPlan::default().with_timestamps(ObservationMode::Required),
                inline,
            )
            .await?;
        let times = observed
            .timestamps()
            .value()
            .ok_or("timestamps were requested")?;
        assert_eq!(
            times.changed,
            timestamp(std::time::UNIX_EPOCH + change_time)
        );
        assert_eq!(times.created, timestamp(std::time::UNIX_EPOCH));
        assert_ne!(times.changed, times.created);
        Ok(())
    }
}

#[cfg(test)]
#[path = "metadata_acl_tests.rs"]
mod acl_tests;

#[cfg(test)]
#[path = "metadata_acl_readback_tests.rs"]
mod acl_readback_tests;
