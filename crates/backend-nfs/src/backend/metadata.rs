use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::acl;
use super::namespace::inline_ownership;
use super::source::NfsProtocolFailure;
use crate::model::acl::equivalent_native;
use crate::model::{
    AclEncoding, AclMetadata, EntryIdentityKey, EntryKind, ExtendedAttribute, FailureClass,
    IdentityStrength, MetadataCapabilities, MetadataFamily as F, MetadataObservation,
    MetadataObservations, MetadataProvenance, ObservationMode, ObservationPlan,
    ObservationSupport as S, Operation, OwnershipMode, SourceIdentity, SourceVersion, StoragePath,
    StorageTimestamp, TimePrecision, TimestampField as T, TimestampMetadata, Transience,
};
use crate::storage::{
    CopiedMetadataObservation, InlineOwnership, Metadata, MetadataBatchFailure, MetadataMutation,
    PermissionFacts, PrincipalIdentity, SourceDescriptor, StorageRoleFailure,
};

pub(crate) struct NfsMetadataAdapter {
    protocol: Arc<dyn NfsMetadataProtocol>,
    identity: crate::model::BackendIdentity,
}

pub struct NfsMetadataInline {
    pub(crate) file_handle: bytes::Bytes,
    pub(crate) symlink: bool,
    pub(crate) ownership_available: bool,
    pub(crate) uid: Option<u32>,
    pub(crate) gid: Option<u32>,
    pub(crate) mode: Option<u32>,
    pub(crate) atime: Option<i64>,
    pub(crate) mtime: Option<i64>,
    pub(crate) ctime: Option<i64>,
}

#[async_trait]
pub trait NfsMetadataProtocol: Send + Sync {
    async fn stat(&self, path: &StoragePath) -> Result<NfsMetadataInline, NfsProtocolFailure>;

    fn supports_bound_metadata(&self, _kind: EntryKind) -> bool {
        false
    }

    /// Resolves the current name through the configured root and checks the requested type without following the final link.
    async fn resolve_bound_entry(
        &self,
        _kind: EntryKind,
        _path: &StoragePath,
    ) -> Result<Bytes, NfsProtocolFailure> {
        Err(bound_entry_unsupported())
    }

    /// Applies one mutation to the resolved FH. A retry must not look it up by name.
    async fn apply_to_bound_entry(
        &self,
        _kind: EntryKind,
        _file_handle: &Bytes,
        _mutation: MetadataMutation,
        _cancel: &CancellationToken,
    ) -> Result<(), NfsProtocolFailure> {
        Err(bound_entry_unsupported())
    }
    fn supports_acl(&self) -> bool;
    fn acl_encoding(&self) -> Option<AclEncoding> {
        self.supports_acl().then_some(AclEncoding::NfsV4)
    }
    async fn get_native_acl(&self, path: &StoragePath) -> Result<AclMetadata, NfsProtocolFailure> {
        let value = self.get_acl(path).await?;
        acl::encode(&value).map_err(|_| NfsProtocolFailure::protocol())
    }
    async fn set_native_acl(
        &self,
        path: &StoragePath,
        value: &AclMetadata,
    ) -> Result<(), NfsProtocolFailure> {
        let value = acl::decode(value).map_err(|_| {
            NfsProtocolFailure::new(FailureClass::InvalidInput, Transience::Permanent)
        })?;
        self.set_acl(path, &value).await
    }
    fn supports_xattrs(&self) -> bool;
    async fn get_acl(&self, path: &StoragePath) -> Result<nfs_rs::Acl, NfsProtocolFailure>;
    async fn get_xattrs(
        &self,
        path: &StoragePath,
    ) -> Result<Vec<ExtendedAttribute>, NfsProtocolFailure>;
    async fn set_acl(
        &self,
        path: &StoragePath,
        acl: &nfs_rs::Acl,
    ) -> Result<(), NfsProtocolFailure>;
    async fn set_xattr(
        &self,
        path: &StoragePath,
        value: &ExtendedAttribute,
    ) -> Result<(), NfsProtocolFailure>;
    async fn set_numeric_ownership(
        &self,
        path: &StoragePath,
        value: OwnershipMode,
    ) -> Result<(), NfsProtocolFailure>;
    async fn remove_xattr(
        &self,
        _path: &StoragePath,
        _name: &str,
    ) -> Result<(), NfsProtocolFailure> {
        Err(NfsProtocolFailure::new(
            crate::model::FailureClass::Unsupported,
            crate::model::Transience::Permanent,
        ))
    }
    /// Change permission bits without synthesizing or rewriting numeric ownership.
    async fn set_mode(&self, path: &StoragePath, mode: u32) -> Result<(), NfsProtocolFailure> {
        let _ = (path, mode);
        Err(NfsProtocolFailure::new(
            crate::model::FailureClass::Unsupported,
            crate::model::Transience::Permanent,
        ))
    }
    async fn set_timestamps(
        &self,
        path: &StoragePath,
        value: TimestampMetadata,
    ) -> Result<(), NfsProtocolFailure>;
}

impl NfsMetadataAdapter {
    pub(crate) fn new(
        protocol: Arc<dyn NfsMetadataProtocol>,
        identity: crate::model::BackendIdentity,
    ) -> Self {
        Self { protocol, identity }
    }

    async fn resolve_expected_entry(
        &self,
        kind: EntryKind,
        path: &StoragePath,
        expected: EntryIdentityKey,
        cancel: &CancellationToken,
    ) -> Result<Bytes, StorageRoleFailure> {
        let failure = |error| super::source::role_failure(path, Operation::Metadata, error);
        let file_handle = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(NfsProtocolFailure::new(
                FailureClass::Cancelled, Transience::Transient,
            )),
            result = self.protocol.resolve_bound_entry(kind, path) => result,
        }
        .map_err(failure)?;
        let identity = SourceIdentity::new(
            self.identity.clone(),
            IdentityStrength::StableWithinBackend,
            &file_handle,
        )
        .map_err(|_| failure(NfsProtocolFailure::protocol()))?;
        if identity.identity_key() != expected {
            return Err(failure(NfsProtocolFailure::new(
                FailureClass::Conflict,
                Transience::Permanent,
            )));
        }
        Ok(file_handle)
    }

    /// A successful SET is insufficient: servers may rewrite or drop ACL entries.
    async fn apply_acl(
        &self,
        path: &StoragePath,
        value: &AclMetadata,
    ) -> Result<(), NfsProtocolFailure> {
        let Some(encoding) = self.protocol.acl_encoding() else {
            return Err(NfsProtocolFailure::new(
                FailureClass::Unsupported,
                Transience::Permanent,
            ));
        };
        if value.encoding() != encoding {
            return Err(NfsProtocolFailure::new(
                FailureClass::InvalidInput,
                Transience::Permanent,
            ));
        }
        equivalent_native(value, value).map_err(|_| {
            NfsProtocolFailure::new(FailureClass::InvalidInput, Transience::Permanent)
        })?;
        let value = self.materialize_acl(path, value).await?;
        self.protocol.set_native_acl(path, &value).await?;
        let actual = self.protocol.get_native_acl(path).await?;
        if !equivalent_native(&value, &actual).map_err(|_| NfsProtocolFailure::protocol())? {
            return Err(NfsProtocolFailure::protocol().with_status("ACL_READBACK_MISMATCH"));
        }
        Ok(())
    }

    /// POSIX xattrs can report absence for a basic ACL; NFSACL SET needs explicit mode entries.
    async fn materialize_acl(
        &self,
        path: &StoragePath,
        value: &AclMetadata,
    ) -> Result<AclMetadata, NfsProtocolFailure> {
        if value.encoding() != AclEncoding::Posix {
            return Ok(value.clone());
        }
        let mut acl = acl::decode_posix(value).map_err(|_| NfsProtocolFailure::protocol())?;
        if !acl.access.is_empty() {
            return Ok(value.clone());
        }
        acl.access = acl::posix_from_mode(
            self.protocol
                .stat(path)
                .await?
                .mode
                .ok_or_else(|| missing("mode"))?,
        );
        acl::encode_posix(&acl).map_err(|_| NfsProtocolFailure::protocol())
    }

    async fn observe_entry(
        &self,
        path: &StoragePath,
        plan: ObservationPlan,
        entry: NfsMetadataInline,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        let owner = entry
            .ownership_available
            .then_some(entry.mode)
            .flatten()
            .map(|mode| inline_ownership(entry.uid, entry.gid, mode));
        refuse_unmapped(path, plan, owner)?;
        let (acl, xattrs) = self
            .observe_optional_families(path, plan, entry.symlink)
            .await?;
        let timestamps = TimestampMetadata {
            accessed: entry.atime.and_then(timestamp),
            modified: entry.mtime.and_then(timestamp),
            changed: entry.ctime.and_then(timestamp),
            created: None,
        };
        observations(path, plan, owner, timestamps, (acl, xattrs))
    }

    /// ACL and xattrs: never for a symlink, otherwise one extra call each when asked for and the
    /// mount negotiated them.
    async fn observe_optional_families(
        &self,
        path: &StoragePath,
        plan: ObservationPlan,
        symlink: bool,
    ) -> Result<
        (
            MetadataObservation<crate::model::AclMetadata>,
            MetadataObservation<Vec<ExtendedAttribute>>,
        ),
        StorageRoleFailure,
    > {
        if symlink {
            return Ok((
                optional_not_applicable(plan.acl()),
                optional_not_applicable(plan.xattrs()),
            ));
        }
        let acl = observe_optional(path, plan.acl(), self.protocol.supports_acl(), || async {
            self.protocol.get_native_acl(path).await
        })
        .await?;
        let xattrs = observe_optional(
            path,
            plan.xattrs(),
            self.protocol.supports_xattrs(),
            || async { self.protocol.get_xattrs(path).await },
        )
        .await?;
        Ok((acl, xattrs))
    }

    /// One stat of `path`, refused unless it is still the object `expected` describes.
    async fn bound_entry(
        &self,
        path: &StoragePath,
        expected: &crate::model::SourceIdentity,
    ) -> Result<NfsMetadataInline, StorageRoleFailure> {
        let entry = self.protocol.stat(path).await.map_err(|error| {
            super::source::role_failure(path, crate::model::Operation::Metadata, error)
        })?;
        let observed = crate::model::SourceIdentity::new(
            self.identity.clone(),
            crate::model::IdentityStrength::StableWithinBackend,
            &entry.file_handle,
        )
        .map_err(|_| {
            super::source::entry_failure(
                path,
                crate::model::Operation::Metadata,
                crate::model::FailureClass::Protocol,
                crate::model::Transience::Permanent,
            )
        })?;
        if observed != *expected {
            return Err(super::source::entry_failure(
                path,
                crate::model::Operation::Metadata,
                crate::model::FailureClass::Conflict,
                crate::model::Transience::Permanent,
            ));
        }
        Ok(entry)
    }
}

/// A plan that requires ownership cannot be met by an owner or group that maps to no number.
fn refuse_unmapped(
    path: &StoragePath,
    plan: ObservationPlan,
    owner: Option<InlineOwnership>,
) -> Result<(), StorageRoleFailure> {
    if plan.ownership_mode() == ObservationMode::Required
        && owner == Some(InlineOwnership::Unmapped)
    {
        return Err(unsupported(path));
    }
    Ok(())
}

type OptionalFamilies = (
    MetadataObservation<crate::model::AclMetadata>,
    MetadataObservation<Vec<ExtendedAttribute>>,
);

/// Everything one attribute set says under `plan`, whether it came from a GETATTR or from the
/// READDIRPLUS entry that listed the child: both go through here, so they cannot disagree.
fn observations(
    path: &StoragePath,
    plan: ObservationPlan,
    owner: Option<InlineOwnership>,
    timestamps: TimestampMetadata,
    (acl, xattrs): OptionalFamilies,
) -> Result<MetadataObservations, StorageRoleFailure> {
    // An owner or group the server named and nfs-rs could not map has no number to report, and
    // one made up would be written as the owner (see `nfs::owner_id`).
    let ownership = match owner {
        Some(InlineOwnership::Known(value)) => inline(plan.ownership_mode(), value),
        Some(InlineOwnership::Unmapped) => unmapped(plan.ownership_mode()),
        None => absent(plan.ownership_mode()),
    };
    let mut facts = MetadataObservations::new(
        acl,
        xattrs,
        optional_not_applicable(plan.tags()),
        ownership,
        if timestamps.modified.is_some() {
            inline(plan.timestamps(), timestamps)
        } else {
            absent(plan.timestamps())
        },
    )
    .map_err(|_| {
        super::source::entry_failure(
            path,
            crate::model::Operation::Metadata,
            crate::model::FailureClass::Protocol,
            crate::model::Transience::Permanent,
        )
    })?;
    // Keep the protocol failure visible to inventories and purge checks.
    // Optional filters can still use the actual atime or change evidence.
    if matches!(
        plan.timestamps(),
        ObservationMode::InlineOnly | ObservationMode::BestEffort
    ) && timestamps.modified.is_none()
        && (timestamps.accessed.is_some() || timestamps.changed.is_some())
    {
        facts.retain_failure(F::Timestamps);
        facts.set_timestamps(inline(plan.timestamps(), timestamps));
    }
    Ok(facts)
}

/// ACL or xattrs of a listed child when answering takes no call: what
/// [`NfsMetadataAdapter::observe_optional_families`] reports without reaching the server.
fn listed_optional<T>(
    mode: ObservationMode,
    symlink: bool,
    supported: bool,
) -> Option<MetadataObservation<T>> {
    if symlink {
        return Some(optional_not_applicable(mode));
    }
    match mode {
        ObservationMode::Omit | ObservationMode::InlineOnly => {
            Some(MetadataObservation::NotRequested)
        }
        ObservationMode::BestEffort | ObservationMode::Required if !supported => {
            Some(MetadataObservation::Unsupported)
        }
        ObservationMode::BestEffort | ObservationMode::Required => None,
    }
}

// SETATTR can only set atime and mtime.
pub(super) const fn nfs_timestamps_supported(times: &TimestampMetadata) -> bool {
    times.created.is_none() && !times.has_read_only_fields()
}

fn unsupported_timestamp_write(mutation: &MetadataMutation) -> bool {
    matches!(mutation, MetadataMutation::Timestamps(times)
        if !nfs_timestamps_supported(times))
}

#[async_trait]
impl Metadata for NfsMetadataAdapter {
    async fn permissions(
        &self,
        descriptor: &SourceDescriptor,
    ) -> Result<PermissionFacts, StorageRoleFailure> {
        if !matches!(descriptor.version(), SourceVersion::Current) {
            return Err(unsupported(&descriptor.path));
        }
        if let Some(facts) = descriptor.permissions.as_deref() {
            return Ok(facts.clone());
        }
        if let Some(InlineOwnership::Known(value)) = descriptor.inline_ownership {
            return Ok(PermissionFacts {
                owner: Some(PrincipalIdentity::Numeric(value.uid)),
                group: Some(PrincipalIdentity::Numeric(value.gid)),
                mode: Some(value.mode & 0o7777),
            });
        }
        let entry = self
            .bound_entry(&descriptor.path, &descriptor.source_identity)
            .await?;
        Ok(PermissionFacts {
            owner: entry.uid.map(PrincipalIdentity::Numeric),
            group: entry.gid.map(PrincipalIdentity::Numeric),
            mode: entry.mode.map(|mode| mode & 0o7777),
        })
    }

    fn observation_capabilities(&self) -> MetadataCapabilities {
        MetadataCapabilities::default()
            .with(
                F::Acl,
                if self.protocol.supports_acl() {
                    S::Supported
                } else {
                    S::Unsupported
                },
            )
            .with(
                F::Xattrs,
                if self.protocol.supports_xattrs() {
                    S::Supported
                } else {
                    S::Unsupported
                },
            )
            .with(F::Tags, S::NotApplicable)
            .with(F::OwnershipMode, S::Supported)
            .with(F::Timestamps, S::Supported)
            // NFS 没有出生时间：ctime 只作为变更证据（`changed`），`created` 永远为空，
            // 不能继承族级 Supported。
            .with_timestamp_field(T::Created, S::NotApplicable)
    }

    async fn remove_xattr(
        &self,
        path: &StoragePath,
        name: &[u8],
    ) -> Result<(), StorageRoleFailure> {
        if !self.protocol.supports_xattrs() {
            return Err(unsupported(path));
        }
        let invalid = || {
            super::source::entry_failure(
                path,
                crate::model::Operation::Metadata,
                crate::model::FailureClass::InvalidInput,
                crate::model::Transience::Permanent,
            )
        };
        if name.is_empty() || name.contains(&0) || name.len() > crate::model::MAX_MODEL_FIELD_BYTES
        {
            return Err(invalid());
        }
        let name = std::str::from_utf8(name).map_err(|_| invalid())?;
        self.protocol
            .remove_xattr(path, name)
            .await
            .map_err(|failure| {
                super::source::role_failure(path, crate::model::Operation::Metadata, failure)
            })
    }

    /// READDIRPLUS carries the same attributes a GETATTR would return (`NFSv4` asks for the same
    /// bitmap in both), so ownership and timestamps of a listed child need no second round
    /// trip; only an ACL or xattrs the plan really wants do.
    fn observe_listed(
        &self,
        descriptor: &SourceDescriptor,
        plan: ObservationPlan,
    ) -> Option<Result<MetadataObservations, StorageRoleFailure>> {
        // Match GETATTR: a known owner refusal is final even if other families need I/O.
        let path = &descriptor.path;
        let owner = descriptor.inline_ownership;
        if let Err(failure) = refuse_unmapped(path, plan, owner) {
            return Some(Err(failure));
        }
        let symlink = descriptor.kind == EntryKind::Symlink;
        let acl = listed_optional(plan.acl(), symlink, self.protocol.supports_acl())?;
        let xattrs = listed_optional(plan.xattrs(), symlink, self.protocol.supports_xattrs())?;
        let timestamps = descriptor.inline_timestamps?;
        if owner.is_none() && plan.ownership_mode().permits_io() {
            return None;
        }
        // Preserve missing attributes as protocol failures, just like GETATTR.
        Some(observations(path, plan, owner, timestamps, (acl, xattrs)))
    }

    fn copied_metadata_observation_plan(&self) -> Option<ObservationPlan> {
        Some(
            ObservationPlan::default()
                .with_ownership_mode(ObservationMode::Required)
                .with_timestamps(ObservationMode::Required),
        )
    }

    async fn observe_bound(
        &self,
        path: &StoragePath,
        expected: &crate::model::SourceIdentity,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        let entry = self.bound_entry(path, expected).await?;
        self.observe_entry(path, plan, entry).await
    }

    /// An owner or group nfs-rs could not map is copied the way a mode-only source is: the mode is
    /// carried, and owner and group are recorded as dropped — never as a made-up id, and never as a
    /// failure, because the destination can still take everything else.
    async fn observe_copy_bound(
        &self,
        path: &StoragePath,
        expected: &crate::model::SourceIdentity,
        plan: ObservationPlan,
    ) -> Result<CopiedMetadataObservation, StorageRoleFailure> {
        let entry = self.bound_entry(path, expected).await?;
        let mode_without_ownership = (entry.ownership_available
            && (entry.uid.is_none() || entry.gid.is_none()))
        .then_some(entry.mode)
        .flatten()
        .map(|mode| mode & 0o7777);
        let plan = if mode_without_ownership.is_some() {
            plan.with_ownership_mode(ObservationMode::Omit)
        } else {
            plan
        };
        Ok(CopiedMetadataObservation {
            observations: self.observe_entry(path, plan, entry).await?,
            owner_names_unmapped: mode_without_ownership.is_some(),
            mode_without_ownership,
        })
    }

    async fn observe(
        &self,
        path: &StoragePath,
        plan: ObservationPlan,
    ) -> Result<MetadataObservations, StorageRoleFailure> {
        let entry = self.protocol.stat(path).await.map_err(|error| {
            super::source::role_failure(path, crate::model::Operation::Metadata, error)
        })?;
        self.observe_entry(path, plan, entry).await
    }

    fn supports_bound_metadata(&self, kind: EntryKind) -> bool {
        self.protocol.supports_bound_metadata(kind)
    }

    async fn apply_bound_entry(
        &self,
        kind: EntryKind,
        path: &StoragePath,
        expected: EntryIdentityKey,
        mutations: Vec<MetadataMutation>,
        cancel: CancellationToken,
    ) -> Result<(), MetadataBatchFailure> {
        let total = mutations.len();
        if !self.supports_bound_metadata(kind) {
            return Err(MetadataBatchFailure::whole_batch(
                total,
                0,
                (!cancel.is_cancelled()).then(|| unsupported(path)),
            ));
        }
        if let Some(failed_index) = mutations.iter().position(unsupported_timestamp_write) {
            return Err(MetadataBatchFailure {
                failed_index,
                completed: 0,
                write_unconfirmed: false,
                error: (!cancel.is_cancelled()).then(|| unsupported(path)),
            });
        }
        let file_handle = self
            .resolve_expected_entry(kind, path, expected, &cancel)
            .await
            .map_err(|error| MetadataBatchFailure::whole_batch(total, 0, Some(error)))?;
        for (index, mutation) in mutations.into_iter().enumerate() {
            if cancel.is_cancelled() {
                return Err(MetadataBatchFailure {
                    failed_index: index,
                    completed: index,
                    write_unconfirmed: false,
                    error: None,
                });
            }
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(NfsProtocolFailure::new(
                    FailureClass::Cancelled, Transience::Unknown,
                ).with_status("NFS bound metadata cancelled in flight; write result is unconfirmed")),
                result = self.protocol.apply_to_bound_entry(kind, &file_handle, mutation, &cancel) => result,
            };
            if let Err(error) = result {
                return Err(MetadataBatchFailure {
                    failed_index: index,
                    completed: index,
                    write_unconfirmed: error.transience == Transience::Unknown,
                    error: Some(super::source::role_failure(
                        path,
                        Operation::Metadata,
                        error,
                    )),
                });
            }
        }
        Ok(())
    }

    async fn apply(
        &self,
        path: &StoragePath,
        mutation: MetadataMutation,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        let cancelled = |transience, status| {
            super::source::role_failure(
                path,
                Operation::Metadata,
                NfsProtocolFailure::new(FailureClass::Cancelled, transience).with_status(status),
            )
        };
        if cancel.is_cancelled() {
            return Err(cancelled(
                Transience::Transient,
                "NFS metadata cancelled before starting",
            ));
        }
        if unsupported_timestamp_write(&mutation) {
            return Err(unsupported(path));
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(cancelled(Transience::Unknown,
                "NFS metadata cancelled in flight; metadata write is unconfirmed")),
            result = async {
                let result = match mutation {
                    MetadataMutation::Acl(value) => self.apply_acl(path, &value).await,
                    MetadataMutation::Xattrs(values) => {
                        if !self.protocol.supports_xattrs() {
                            return Err(unsupported(path));
                        }
                        for value in values {
                            if cancel.is_cancelled() {
                                return Err(cancelled(Transience::Unknown,
                                    "NFS metadata cancelled before next xattr; metadata update is incomplete"));
                            }
                            self.protocol.set_xattr(path, &value).await.map_err(|error| {
                                super::source::role_failure(path, Operation::Metadata, error)
                            })?;
                        }
                        return Ok(());
                    }
                    MetadataMutation::NumericOwnership(value) => {
                        self.protocol.set_numeric_ownership(path, value).await
                    }
                    MetadataMutation::Mode(mode) => self.protocol.set_mode(path, mode).await,
                    MetadataMutation::Timestamps(value) => self.protocol.set_timestamps(path, value).await,
                    MetadataMutation::Tags(_) | MetadataMutation::MappedOwnership(_) => {
                        return Err(unsupported(path));
                    }
                };
                result.map_err(|error| super::source::role_failure(path, Operation::Metadata, error))
            } => result,
        }
    }
}

fn bound_entry_unsupported() -> NfsProtocolFailure {
    NfsProtocolFailure::new(FailureClass::Unsupported, Transience::Permanent)
}

fn unsupported(path: &StoragePath) -> StorageRoleFailure {
    super::source::entry_failure(
        path,
        crate::model::Operation::Metadata,
        crate::model::FailureClass::Unsupported,
        crate::model::Transience::Permanent,
    )
}

pub(crate) fn timestamp(value: i64) -> Option<StorageTimestamp> {
    StorageTimestamp::new(i128::from(value), TimePrecision::Nanoseconds).ok()
}

fn absent<T>(mode: ObservationMode) -> MetadataObservation<T> {
    if mode == ObservationMode::Omit {
        MetadataObservation::NotRequested
    } else {
        MetadataObservation::Failed {
            class: FailureClass::Protocol,
            transience: Transience::Permanent,
        }
    }
}

fn missing(field: &str) -> NfsProtocolFailure {
    NfsProtocolFailure::protocol().with_status(format!("NFS response omitted {field}"))
}

fn inline<T>(mode: ObservationMode, value: T) -> MetadataObservation<T> {
    match mode {
        ObservationMode::Omit => MetadataObservation::NotRequested,
        ObservationMode::InlineOnly | ObservationMode::BestEffort | ObservationMode::Required => {
            MetadataObservation::Value {
                value,
                provenance: MetadataProvenance::Inline,
            }
        }
    }
}

/// No value to give: the observation says so instead of carrying a made-up one.
fn unmapped<T>(mode: ObservationMode) -> MetadataObservation<T> {
    if mode == ObservationMode::Omit {
        MetadataObservation::NotRequested
    } else {
        MetadataObservation::Unsupported
    }
}

fn optional_not_applicable<T>(mode: ObservationMode) -> MetadataObservation<T> {
    if mode == ObservationMode::Omit {
        MetadataObservation::NotRequested
    } else {
        MetadataObservation::NotApplicable
    }
}

async fn observe_optional<T, F, Fut>(
    path: &StoragePath,
    mode: ObservationMode,
    supported: bool,
    operation: F,
) -> Result<MetadataObservation<T>, StorageRoleFailure>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, super::source::NfsProtocolFailure>>,
{
    if mode == ObservationMode::Omit {
        return Ok(MetadataObservation::NotRequested);
    }
    if mode == ObservationMode::InlineOnly {
        return Ok(MetadataObservation::NotRequested);
    }
    if !supported {
        return Ok(MetadataObservation::Unsupported);
    }
    match operation().await {
        Ok(value) => Ok(MetadataObservation::Value {
            value,
            provenance: MetadataProvenance::AdditionalCall,
        }),
        Err(error) if mode == ObservationMode::BestEffort => Ok(MetadataObservation::Failed {
            class: error.class,
            transience: error.transience,
        }),
        Err(error) => Err(super::source::entry_scoped(
            path,
            crate::model::Operation::Metadata,
            error,
        )),
    }
}

#[cfg(test)]
#[path = "metadata_tests.rs"]
mod tests;
