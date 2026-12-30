use std::{fmt, sync::Arc};

use tokio_util::sync::CancellationToken;

use crate::metadata::MetadataPlan;
use crate::model::{
    EntryKind, ObservedEntry, SourceIdentity, SourceVersion, StoragePath, StorageTimestamp,
};
use crate::storage::{FailedDataCleanup, SourceQosGroup, Storage, WriteProgressObserver};

use super::TransferIdentity;

/// Failure to construct a transfer-domain value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferValueError(&'static str);

impl TransferValueError {
    pub(crate) const fn new(message: &'static str) -> Self {
        Self(message)
    }
}

impl fmt::Display for TransferValueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for TransferValueError {}

/// Selects target write visibility, recovery behavior, and publication durability.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TransferPolicy {
    /// Use destination-selected checkpoints and retain final durability barriers.
    /// Single-source-chunk and below-threshold transfers may omit checkpoints.
    /// When ordinary or expert transfers can discover prior progress, a stable backend file identity
    /// requires a nonempty content version, even below the checkpoint creation threshold.
    #[default]
    Checkpointed,
    /// Restart interrupted transfers from zero without creating checkpoints.
    /// Local and NFS retain staging and atomic publication, but omit final persistence
    /// barriers: successful completion does not guarantee crash durability.
    /// Other destinations may retain persistence required by their protocol.
    AtomicReplace,
    /// Write the final path directly, without staging, rename, or checkpoints.
    /// Failure may leave partial content. Requires destination `supports_direct()` capability.
    /// HDFS recreates the target and completes its writer; Local writes the existing inode.
    Direct,
}

/// 发布持久性独立于写入可见性及续传；调用方删除源端前可显式要求持久化。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PublicationDurability {
    /// 保持所选传输策略的默认保证，不增加同步调用。
    #[default]
    PolicyDefault,
    /// 成功前完成数据、已应用元数据及发布目录项所需的持久化屏障。
    Required,
}

impl PublicationDurability {
    pub(crate) fn required(self, policy: TransferPolicy) -> bool {
        self == Self::Required || policy == TransferPolicy::Checkpointed
    }
}

/// Whether copied content is independently read back before publication.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadBackVerification {
    #[default]
    Enabled,
    Disabled,
}

/// Which layer applies copied metadata. Caller-managed transfers publish data only; the caller
/// must apply and verify its captured metadata before treating the entry as ready or deleting it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MetadataTransferMode {
    #[default]
    Automatic,
    /// 调用方另行应用元数据；新建文件使用私有权限，直到调用方确认最终权限。
    CallerManaged,
}

/// 已复制数据遇到元数据应用错误时的发布策略；两种策略都返回失败并保留错误。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MetadataFailurePolicy {
    /// 保持严格顺序，元数据失败时不继续发布暂存内容。
    #[default]
    StopBeforePublication,
    /// 元数据失败归类为 `Refused` 时继续校验和发布暂存内容。
    /// Direct 已写入最终位置，非取消错误下仍可校验并返回单独的数据完成事实。
    /// 这不能证明元数据成功，也不能授权删除源端。
    PublishData,
}

impl MetadataTransferMode {
    pub(crate) const fn private_creation(self, carries_mode: bool) -> bool {
        matches!(self, Self::CallerManaged) || carries_mode
    }
}

/// Immutable inputs for one transfer attempt.
#[derive(Clone)]
pub struct TransferRequest {
    identity_override: Option<TransferIdentity>,
    input: SourceInput,
    pub(crate) source: Storage,
    pub(crate) destination: Storage,
    pub(crate) cancel: CancellationToken,
    pub(crate) transfer_policy: TransferPolicy,
    pub(crate) publication_durability: PublicationDurability,
    pub(crate) source_qos: Option<SourceQosGroup>,
    pub(crate) write_observer: Option<WriteProgressObserver>,
    pub(crate) read_back: ReadBackVerification,
    pub(crate) copied_metadata: CopiedMetadataRequest,
    pub(crate) metadata_mode: MetadataTransferMode,
    pub(crate) metadata_plan: Option<Arc<MetadataPlan>>,
    pub(crate) metadata_failure_policy: MetadataFailurePolicy,
    pub(crate) failed_data_cleanup: FailedDataCleanup,
}

/// One source selection, optionally constrained by an observation. An observed selection
/// takes its path directly from the entry, so the two cannot disagree.
#[derive(Clone)]
enum SourceInput {
    Path {
        path: StoragePath,
        version: SourceVersion,
    },
    Observed {
        source: ObservedSource,
        version_override: Option<SourceVersion>,
    },
}

#[derive(Clone)]
pub(super) struct ObservedSource {
    entry: Arc<ObservedEntry>,
    version_index: Option<usize>,
    directory_marker: bool,
    path_override: Option<StoragePath>,
    pub(super) version: SourceVersion,
}
impl ObservedSource {
    pub(super) fn new(
        source: &Storage,
        observation: Arc<ObservedEntry>,
        version_index: Option<usize>,
        allow_marker: bool,
    ) -> Result<Self, TransferValueError> {
        let directory_marker = version_index.is_none()
            && allow_marker
            && observation.directory_marker_object().is_some();
        let entry = observed_entry(&observation, directory_marker);
        let (identity, version) = if let Some(index) = version_index {
            let record = entry
                .history()
                .and_then(|history| history.records().get(index))
                .ok_or(TransferValueError("invalid observed history index"))?;
            (
                record.identity(),
                record
                    .source()
                    .ok_or(TransferValueError("delete markers are not readable"))?,
            )
        } else {
            if entry.kind() != EntryKind::File {
                return Err(TransferValueError("an observed transfer requires a file"));
            }
            (
                entry.source_identity(),
                entry.source_version().ok_or(TransferValueError(
                    "observation does not identify a current object",
                ))?,
            )
        };
        if identity.backend() != source.identity() {
            return Err(TransferValueError(
                "observation belongs to another source storage",
            ));
        }
        let path_override = if version_index.is_some() && entry.kind() == EntryKind::Directory {
            Some(
                entry
                    .history_source_path()
                    .map_err(|_| TransferValueError("invalid observed history path"))?
                    .ok_or(TransferValueError("observed directory has no history"))?,
            )
        } else {
            None
        };
        Ok(Self {
            entry: observation,
            version_index,
            directory_marker,
            path_override,
            version,
        })
    }
    pub(super) fn path(&self) -> &StoragePath {
        self.path_override
            .as_ref()
            .unwrap_or_else(|| observed_entry(&self.entry, self.directory_marker).path())
    }
    pub(super) fn constraint(&self) -> Option<ObservationConstraint<'_>> {
        let entry = observed_entry(&self.entry, self.directory_marker);
        let mut constraint = ObservationConstraint::from_entry(entry);
        constraint.path = self.path();
        if let Some(index) = self.version_index {
            let record = entry.history()?.records().get(index)?;
            constraint.identity = record.identity();
            constraint.kind = EntryKind::File;
            constraint.size = record.size();
            constraint.modified = record.modified();
        }
        Some(constraint)
    }
}

/// The borrowed facts checked before any destination preparation.
#[derive(Clone, Copy)]
pub(super) struct ObservationConstraint<'a> {
    pub(super) path: &'a StoragePath,
    pub(super) identity: &'a SourceIdentity,
    pub(super) kind: EntryKind,
    pub(super) size: Option<u64>,
    pub(super) modified: Option<StorageTimestamp>,
}
impl<'a> ObservationConstraint<'a> {
    pub(super) fn from_entry(entry: &'a ObservedEntry) -> Self {
        Self {
            path: entry.path(),
            identity: entry.source_identity(),
            kind: entry.kind(),
            size: entry.size(),
            modified: entry.modified(),
        }
    }
}

fn observed_entry(entry: &ObservedEntry, directory_marker: bool) -> &ObservedEntry {
    if directory_marker {
        entry.directory_marker_object().unwrap_or(entry)
    } else {
        entry
    }
}

/// The optional metadata features a copy should carry, beyond the baseline — the "should" of a
/// copy, which the calling application decides (typically from its command line).
///
/// Only the optional features appear here. Ownership, mode and mtime are carried by every copy
/// and cannot be turned off — **what is absent from this type is what is mandatory**. xattrs are
/// one feature, never selected attribute by attribute. Object tags are always copied for S3 to
/// S3 transfers and are not applicable to other backend pairs, so they are not caller-configured.
///
/// Asking for a feature is not a guarantee it is carried: whether it *can* be is decided inside
/// data-mover, by the source's ability to read it and the destination's ability to store it,
/// and comes out as one of
/// - **exact** — carried as is;
/// - **lossy** — carried with a named loss (a coarser precision), recorded in the report;
/// - **cannot** — not read, not written, and the reason recorded in the report. This is never a
///   failure: what the user asked for that the storage cannot do is the caller's to judge.
///
/// ACL requests on regular files automatically project across supported ACL models and report
/// omitted permissions or an explicit deny-all fallback. Other entry kinds retain compatible
/// native ACLs and report incompatible ones as skipped.
///
/// A feature both ends can handle is then carried for real: a read that fails, or a write the
/// destination refuses, fails the transfer — after every other family has been applied, with
/// every reason listed.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CopiedMetadataRequest {
    acl: bool,
    xattrs: bool,
}

impl CopiedMetadataRequest {
    /// Copies the access control list, automatically projecting regular-file permissions.
    /// Uncopied ACL meanings and conservative fallback are recorded in the metadata report.
    #[must_use]
    pub const fn with_acl(mut self) -> Self {
        self.acl = true;
        self
    }

    /// Asks for extended attributes.
    #[must_use]
    pub const fn with_xattrs(mut self) -> Self {
        self.xattrs = true;
        self
    }

    #[must_use]
    pub const fn acl(self) -> bool {
        self.acl
    }

    #[must_use]
    pub const fn xattrs(self) -> bool {
        self.xattrs
    }

    /// Whether no optional feature is asked for, which is the default.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        !self.acl && !self.xattrs
    }
}

impl TransferRequest {
    /// Creates one transfer attempt preserving the source path relative to each storage's root.
    /// Each backend applies its own configured root/prefix.
    ///
    /// Its [`TransferIdentity`] is derived from the two endpoints and paths, so any process
    /// building the same request — with no state of its own — names the same transfer.
    #[must_use]
    pub fn new(
        source: Storage,
        source_path: StoragePath,
        destination: Storage,
        cancel: CancellationToken,
    ) -> Self {
        Self::from_input(
            source,
            SourceInput::Path {
                path: source_path,
                version: SourceVersion::Current,
            },
            destination,
            cancel,
        )
    }

    fn from_input(
        source: Storage,
        input: SourceInput,
        destination: Storage,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            identity_override: None,
            input,
            source,
            destination,
            cancel,
            transfer_policy: TransferPolicy::default(),
            publication_durability: PublicationDurability::default(),
            source_qos: None,
            write_observer: None,
            read_back: ReadBackVerification::default(),
            copied_metadata: CopiedMetadataRequest::default(),
            metadata_mode: MetadataTransferMode::Automatic,
            metadata_plan: None,
            metadata_failure_policy: MetadataFailurePolicy::default(),
            failed_data_cleanup: FailedDataCleanup::default(),
        }
    }

    /// Copies the file advertised by an observation to the same relative path at the destination,
    /// revalidating it before destination writes. Each backend applies its own root/prefix.
    /// A history selects the observed current object's version, even if a newer version is
    /// written later. Without a history, the current object must still match the observation.
    /// This copies one object, not every version of a history. Validation checks the backend's
    /// identity, size, and modification time when both observations provide it; it does not
    /// turn an observation into a content snapshot.
    /// A real unversioned directory marker is unwrapped to its original File observation when
    /// the destination holds directory objects. Virtual directories are never synthesized into
    /// objects; versioned marker directories use history replay at `history_source_path()`.
    /// 观察值可以按值传入或通过 Arc 共享；历史记录索引为 None 时选择观察到的当前对象。
    /// 克隆请求只共享观察数据，不复制整份版本历史。
    ///
    /// # Errors
    /// 拒绝其他 backend 的观察、不合法索引、所选删除标记和不可读条目。
    /// 未指定记录索引时，历史必须标识观察到的当前对象；显式索引可以选择历史对象。
    pub fn from_observation(
        source: Storage,
        observation: impl Into<Arc<ObservedEntry>>,
        version_index: Option<usize>,
        destination: Storage,
        cancel: CancellationToken,
    ) -> Result<Self, TransferValueError> {
        let observed = ObservedSource::new(
            &source,
            observation.into(),
            version_index,
            destination.holds_directory_objects(),
        )?;
        Ok(Self::from_input(
            source,
            SourceInput::Observed {
                source: observed,
                version_override: None,
            },
            destination,
            cancel,
        ))
    }

    /// Names the transfer with a caller-chosen identity instead of the derived one. The binding
    /// still covers both paths and the destination, but an interrupted transfer is only resumed
    /// by a request carrying the same override.
    #[must_use]
    pub const fn with_identity_override(mut self, identity: TransferIdentity) -> Self {
        self.identity_override = Some(identity);
        self
    }

    /// Copies one stored version of the source instead of the current one (`SourceVersion::Id`,
    /// S3 only: any other source fails at preflight, before the destination is touched). The
    /// selector is part of the derived identity, so each version is its own transfer; an identity
    /// override stays as given, whichever of the two is called first. For an observed request,
    /// selecting a different version is refused at preflight: its observation cannot describe
    /// another version. Use a path request to select an arbitrary historical version.
    #[must_use]
    pub fn with_source_version(mut self, version: SourceVersion) -> Self {
        match &mut self.input {
            SourceInput::Path {
                version: selected, ..
            } => *selected = version,
            SourceInput::Observed {
                source,
                version_override,
            } => {
                *version_override = (version != source.version).then_some(version);
            }
        }
        self
    }

    /// The source path, taken from the observation when one was supplied.
    #[must_use]
    pub fn source_path(&self) -> &StoragePath {
        match &self.input {
            SourceInput::Path { path, .. } => path,
            SourceInput::Observed { source, .. } => source.path(),
        }
    }

    /// The destination-relative path, always equal to the source-relative path. The destination
    /// backend applies its own configured root/prefix when accessing this path.
    #[must_use]
    pub fn final_path(&self) -> &StoragePath {
        self.source_path()
    }

    /// The source version this request copies.
    #[must_use]
    pub const fn source_version(&self) -> &SourceVersion {
        match &self.input {
            SourceInput::Path { version, .. } => version,
            SourceInput::Observed {
                source,
                version_override,
            } => match version_override {
                Some(selected) => selected,
                None => &source.version,
            },
        }
    }

    pub(super) fn source_observation(&self) -> Option<ObservationConstraint<'_>> {
        match &self.input {
            SourceInput::Observed { source, .. } => source.constraint(),
            SourceInput::Path { .. } => None,
        }
    }

    pub(super) const fn observation_selector_matches(&self) -> bool {
        !matches!(
            self.input,
            SourceInput::Observed {
                version_override: Some(_),
                ..
            }
        )
    }

    /// The identity this request transfers under: derived from its current selection, or overridden.
    #[must_use]
    pub fn identity(&self) -> TransferIdentity {
        self.identity_override.unwrap_or_else(|| {
            TransferIdentity::derive(
                self.source.identity(),
                self.source_path(),
                self.source_version(),
                self.destination.identity(),
                self.final_path(),
            )
        })
    }

    /// Asks the copy to carry optional metadata families. Left alone, a transfer carries the
    /// baseline only.
    #[must_use]
    pub const fn with_copied_metadata(mut self, request: CopiedMetadataRequest) -> Self {
        self.copied_metadata = request;
        self
    }

    /// Selects independent data publication and caller-owned metadata application. In
    /// `CallerManaged` mode no source metadata is fetched and `outcome.metadata` is `None`.
    /// Any explicitly selected mode clears a previously captured metadata plan.
    #[must_use]
    pub fn with_metadata_mode(mut self, mode: MetadataTransferMode) -> Self {
        self.metadata_mode = mode;
        self.metadata_plan = None;
        self
    }

    /// 使用扫描时已捕获并编译的计划，发布前执行，不再次查询源元数据。
    /// 后续显式选择元数据模式会清除此计划；计划通过 Arc 共享，不复制原值。
    /// 新建目标从私有权限开始，没有 mode 的计划也不会扩大访问权限。
    #[must_use]
    pub fn with_metadata_plan(mut self, plan: impl Into<Arc<MetadataPlan>>) -> Self {
        self.metadata_mode = MetadataTransferMode::Automatic;
        self.metadata_plan = Some(plan.into());
        self
    }

    pub(crate) fn private_creation(&self, carries_mode: bool) -> bool {
        self.metadata_plan.is_some() || self.metadata_mode.private_creation(carries_mode)
    }

    /// 选择元数据失败后的发布策略，见 [`MetadataFailurePolicy::PublishData`]。
    #[must_use]
    pub const fn with_metadata_failure_policy(mut self, policy: MetadataFailurePolicy) -> Self {
        self.metadata_failure_policy = policy;
        self
    }

    /// 选择 Direct 数据失败时的显式清理权限；清理由 `failure.cleanup_for_policy` 执行。
    /// 元数据错误与未知发布失败保留目标，不受此选项影响。
    #[must_use]
    pub const fn with_failed_data_cleanup(mut self, cleanup: FailedDataCleanup) -> Self {
        self.failed_data_cleanup = cleanup;
        self
    }

    /// Selects the job-level transfer policy. Route-specific details remain inside data-mover.
    #[must_use]
    pub const fn with_transfer_policy(mut self, policy: TransferPolicy) -> Self {
        self.transfer_policy = policy;
        self
    }

    /// 显式要求最终发布持久化，不启用续传或改变目标写入方式。
    #[must_use]
    pub const fn with_publication_durability(mut self, durability: PublicationDurability) -> Self {
        self.publication_durability = durability;
        self
    }

    /// Observes destination write, checkpoint and publication evidence as it is confirmed.
    ///
    /// Confirmed ranges can be out of order or repeated. Reuse discovered during prepare
    /// does not produce newly confirmed writes. A backend may confirm a single operation
    /// only after the whole operation completes. A publication event can precede read-back
    /// verification and checkpoint cleanup. The observer does not control transfer,
    /// recovery or publication, and must return promptly without panicking.
    #[must_use]
    pub fn with_write_observer(mut self, observer: WriteProgressObserver) -> Self {
        self.write_observer = Some(observer);
        self
    }

    /// Selects destination read-back verification independently of the transfer policy.
    #[must_use]
    pub const fn with_read_back_verification(mut self, policy: ReadBackVerification) -> Self {
        self.read_back = policy;
        self
    }

    pub(crate) fn needs_source_digest(&self) -> bool {
        self.read_back == ReadBackVerification::Enabled
    }

    pub(crate) fn copies_tags(&self) -> bool {
        self.source.copies_tags_to(&self.destination)
    }

    /// Joins this attempt to one immutable shared source-read `QoS` group.
    #[must_use]
    pub fn with_source_qos(mut self, group: SourceQosGroup) -> Self {
        self.source_qos = Some(group);
        self
    }
}
