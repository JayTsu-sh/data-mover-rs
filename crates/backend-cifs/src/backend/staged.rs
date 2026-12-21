use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::at_destination::Fence;
use super::metadata::{CifsMetadataWriter, MetadataWriteFailure};
use super::source::{classify, entry_failure};
use crate::model::{BackendIdentity, FailureClass, Operation, StoragePath};
use crate::storage::artifacts::is_artifact_path;
use crate::storage::{
    ByteStream, CheckpointObservation, MetadataBatchFailure, MetadataMutation, PreparedStage,
    PublicationDisposition, PublicationEvidence, PublicationFailure, PublishRequest,
    StagedDestination, StorageRoleFailure, VerificationEvidence, VerifyRequest, WriteEvidence,
};

const VERIFY_CHUNK: u32 = 1024 * 1024;

#[async_trait]
pub(super) trait CifsStageFile: Send + Sync {
    fn maximum_read_chunk(&self) -> u32;
    fn maximum_write_chunk(&self) -> u32;
    async fn read_at(&self, offset: u64, count: u32) -> smb_domain::Result<Bytes>;
    async fn write_all_at(&self, offset: u64, bytes: Bytes) -> smb_domain::Result<()>;
    async fn flush(&self) -> smb_domain::Result<()>;
    async fn close(self: Box<Self>) -> smb_domain::Result<()>;
}

#[async_trait]
pub(super) trait CifsStagedProtocol: Send + Sync {
    async fn create_empty(&self, path: &StoragePath) -> smb_domain::Result<()>;
    async fn open(&self, path: &StoragePath) -> smb_domain::Result<Box<dyn CifsStageFile>>;
    /// A recovered final may already have metadata that denies writes.
    async fn open_read(&self, path: &StoragePath) -> smb_domain::Result<Box<dyn CifsStageFile>> {
        self.open(path).await
    }
    /// Copy and verify the payload DACL before a v2 pointer receives source fragments.
    async fn protect_checkpoint(
        &self,
        _pointer: &StoragePath,
        _payload: &StoragePath,
    ) -> smb_domain::Result<()> {
        Err(smb_domain::Error::UnsupportedOperation(
            "checkpoint DACL protection is unavailable".into(),
        ))
    }
    async fn size(&self, path: &StoragePath) -> smb_domain::Result<u64>;
    /// Whether `path` is a regular file (not a directory or reparse point), and its size. The
    /// default treats whatever `size` answers for as a file.
    async fn stat(&self, path: &StoragePath) -> smb_domain::Result<(bool, u64)> {
        self.size(path).await.map(|size| (true, size))
    }
    async fn rename(
        &self,
        from: &StoragePath,
        to: &StoragePath,
        replace: bool,
    ) -> smb_domain::Result<()>;
    async fn delete(&self, path: &StoragePath) -> smb_domain::Result<()>;
}

pub(super) struct CifsStageState {
    pub(super) published: AtomicBool,
    /// The stage's pointer's nonce and transfer identity (ADR-0006).
    pub(super) fence: Fence,
}

pub(super) fn state(stage: &PreparedStage) -> Result<&CifsStageState, StorageRoleFailure> {
    stage
        .backend_state()
        .as_ref()
        .and_then(|v| v.downcast_ref::<CifsStageState>())
        .ok_or_else(|| {
            entry_failure(
                stage.final_destination().path(),
                Operation::Observe,
                FailureClass::Internal,
            )
        })
}

pub(super) struct CifsStagedDestination {
    pub(super) protocol: Arc<dyn CifsStagedProtocol>,
    identity: BackendIdentity,
    owned: Mutex<HashSet<Bytes>>,
    metadata: Option<Arc<dyn CifsMetadataWriter>>,
    pub(super) write_inflight: usize,
}

pub(super) enum StageMetadataFailure {
    // A lost checkpoint fence applies to all mutations, including those not yet attempted.
    CheckpointFence(StorageRoleFailure),
    // Preserve the per-mutation result through preparation and the mutation itself.
    BeforePersistence(StorageRoleFailure),
    UnconfirmedMutation(StorageRoleFailure),
    // The mutation ran, but the stage or its checkpoint could not be confirmed.
    Persistence(StorageRoleFailure),
}

impl From<MetadataWriteFailure> for StageMetadataFailure {
    fn from(failure: MetadataWriteFailure) -> Self {
        match failure {
            MetadataWriteFailure::Refused(error) => Self::BeforePersistence(error),
            MetadataWriteFailure::Unconfirmed(error) => Self::UnconfirmedMutation(error),
        }
    }
}

impl CifsStagedDestination {
    pub(super) fn new<P>(protocol: Arc<P>, identity: BackendIdentity) -> Self
    where
        P: CifsStagedProtocol + 'static,
    {
        Self {
            protocol,
            identity,
            owned: Mutex::new(HashSet::new()),
            metadata: None,
            write_inflight: 8,
        }
    }

    pub(super) fn with_write_inflight(mut self, depth: std::num::NonZeroUsize) -> Self {
        self.write_inflight = depth.get();
        self
    }

    pub(super) fn with_metadata(mut self, metadata: Arc<dyn CifsMetadataWriter>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub(super) const fn identity(&self) -> &BackendIdentity {
        &self.identity
    }

    pub(super) fn stage_path(
        &self,
        stage: &PreparedStage,
    ) -> Result<StoragePath, StorageRoleFailure> {
        stage.validate_owner(&self.identity).map_err(|_| {
            entry_failure(
                stage.final_destination().path(),
                Operation::Write,
                FailureClass::Conflict,
            )
        })?;
        if !self
            .owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(stage.token())
        {
            return Err(entry_failure(
                stage.final_destination().path(),
                Operation::Write,
                FailureClass::Conflict,
            ));
        }
        super::at_destination::stage_path(stage)
    }

    pub(super) fn claim(&self, token: Bytes) {
        self.owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(token);
    }

    pub(super) fn release(&self, token: &Bytes) {
        self.owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(token);
    }

    async fn apply_stage_metadata(
        &self,
        stage: &PreparedStage,
        mutation: MetadataMutation,
        cancel: CancellationToken,
    ) -> Result<(), StageMetadataFailure> {
        let path = self
            .stage_path(stage)
            .map_err(StageMetadataFailure::BeforePersistence)?;
        // Metadata preceded the rename whose checkpoint this recovery is reconciling.
        if stage.recovered_publication().is_some() {
            return Ok(());
        }
        let metadata = self.metadata.as_ref().ok_or_else(|| {
            StageMetadataFailure::BeforePersistence(entry_failure(
                stage.final_destination().path(),
                Operation::Metadata,
                FailureClass::Unsupported,
            ))
        })?;
        let checkpoint_acl =
            stage.checkpoint_enabled() && matches!(&mutation, MetadataMutation::Acl(_));
        if checkpoint_acl {
            super::checkpoint_acl::before_payload_acl(
                self,
                stage,
                metadata.as_ref(),
                &mutation,
                cancel.clone(),
            )
            .await?;
        }
        metadata
            .apply_checked(&path, mutation, cancel.clone(), None)
            .await?;
        if checkpoint_acl {
            super::checkpoint_acl::refresh(self, stage, &path)
                .await
                .map_err(StageMetadataFailure::Persistence)?;
        }
        if stage.durable_publication() {
            self.persist_stage_metadata(&path, &cancel)
                .await
                .map_err(StageMetadataFailure::Persistence)?;
        }
        Ok(())
    }

    async fn persist_stage_metadata(
        &self,
        path: &StoragePath,
        cancel: &CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        if cancel.is_cancelled() {
            return Err(entry_failure(
                path,
                Operation::Metadata,
                FailureClass::Cancelled,
            ));
        }
        let file = self
            .protocol
            .open(path)
            .await
            .map_err(|error| classify(path, Operation::Metadata, &error))?;
        let flushed = file.flush().await;
        let closed = file.close().await;
        flushed.map_err(|error| classify(path, Operation::Metadata, &error))?;
        closed.map_err(|error| classify(path, Operation::Metadata, &error))
    }

    async fn hash(
        &self,
        path: &StoragePath,
        expected_size: u64,
        cancel: &tokio_util::sync::CancellationToken,
        readonly: bool,
    ) -> Result<[u8; 32], StorageRoleFailure> {
        let opened = if readonly {
            self.protocol.open_read(path).await
        } else {
            self.protocol.open(path).await
        };
        let file = opened.map_err(|error| classify(path, Operation::Verify, &error))?;
        let mut offset = 0;
        let mut hasher = blake3::Hasher::new();
        while offset < expected_size {
            if cancel.is_cancelled() {
                let _ = file.close().await;
                return Err(entry_failure(
                    path,
                    Operation::Verify,
                    FailureClass::Cancelled,
                ));
            }
            let count = u32::try_from(expected_size - offset)
                .unwrap_or(u32::MAX)
                .min(VERIFY_CHUNK)
                .min(file.maximum_read_chunk());
            if count == 0 {
                let _ = file.close().await;
                return Err(entry_failure(
                    path,
                    Operation::Verify,
                    FailureClass::Protocol,
                ));
            }
            let bytes = match file.read_at(offset, count).await {
                Ok(bytes) => bytes,
                Err(error) => {
                    let failure = classify(path, Operation::Verify, &error);
                    let _ = file.close().await;
                    return Err(failure);
                }
            };
            if bytes.len() != count as usize {
                let _ = file.close().await;
                return Err(entry_failure(
                    path,
                    Operation::Verify,
                    FailureClass::Corruption,
                ));
            }
            hasher.update(&bytes);
            offset += bytes.len() as u64;
        }
        file.close()
            .await
            .map_err(|error| classify(path, Operation::Verify, &error))?;
        Ok(*hasher.finalize().as_bytes())
    }

    async fn reconcile_rename(
        &self,
        stage: &PreparedStage,
        request: &PublishRequest,
        stage_path: &StoragePath,
        rename_error: &smb_domain::Error,
    ) -> Result<PublicationEvidence, PublicationFailure> {
        let final_path = stage.final_destination().path();
        let stage_observation = self.protocol.size(stage_path).await;
        let committed = matches!(stage_observation, Err(ref error) if is_not_found(error))
            && self
                .protocol
                .size(final_path)
                .await
                .is_ok_and(|size| size == request.expected_size)
            && match request.expected_blake3 {
                Some(expected) => self
                    .hash(final_path, request.expected_size, &request.cancel, false)
                    .await
                    .is_ok_and(|hash| hash == expected),
                None => true,
            };
        if committed {
            state(stage)
                .map_err(publication_unchanged)?
                .published
                .store(true, Ordering::Release);
            super::at_destination::finish_publication(self, stage)
                .await
                .map_err(|error| PublicationFailure {
                    error,
                    final_destination_changed: true,
                })?;
            return Ok(published(final_path));
        }
        Err(PublicationFailure {
            error: classify(final_path, Operation::Publish, rename_error),
            final_destination_changed: stage_observation.is_err(),
        })
    }
}

#[async_trait]
impl StagedDestination for CifsStagedDestination {
    fn supports_hash_checkpoint(&self) -> bool {
        true
    }

    async fn persist_hash_checkpoint(
        &self,
        stage: &PreparedStage,
    ) -> Result<(), StorageRoleFailure> {
        self.stage_path(stage)?;
        if stage.checkpoint_enabled() {
            super::at_destination::write_pointer(self, stage, stage.checkpoint_prefix(), false)
                .await?;
            stage.set_recovery_enabled(true);
        }
        Ok(())
    }

    async fn release_hash_checkpoint(
        &self,
        stage: &PreparedStage,
    ) -> Result<(), StorageRoleFailure> {
        super::at_destination::release_hash_checkpoint(self, stage).await
    }
    fn copied_metadata_target(&self) -> Option<crate::storage::CopiedMetadataTarget> {
        self.metadata
            .as_ref()
            .map(|_| crate::storage::CopiedMetadataTarget {
                timestamps: crate::storage::CopiedTimestampTarget::Stored(
                    crate::model::TimePrecision::HundredNanoseconds,
                ),
                ownership: crate::storage::CopiedOwnershipTarget::Unsupported,
                // `metadata::decode` accepts only this encoding, so anything else has to be
                // refused as a mapping problem rather than written wrong.
                acl: crate::storage::CopiedAclTarget::Encoding(
                    crate::model::AclEncoding::WindowsSecurityDescriptor,
                ),
                xattrs: crate::storage::CopiedValueTarget::Unsupported,
                tags: crate::storage::CopiedValueTarget::Unsupported,
            })
    }

    fn automatic_checkpoint_interval_bytes(&self) -> Option<u64> {
        Some(64 * 1024 * 1024)
    }

    async fn prepare_at_destination(
        &self,
        request: crate::storage::DestinationPrepareRequest,
    ) -> Result<PreparedStage, StorageRoleFailure> {
        super::at_destination::prepare(self, request).await
    }

    async fn write(
        &self,
        stage: &PreparedStage,
        input: ByteStream,
    ) -> Result<WriteEvidence, StorageRoleFailure> {
        let path = self.stage_path(stage)?;
        let file = self.protocol.open(&path).await.map_err(|error| {
            classify(stage.final_destination().path(), Operation::Write, &error)
        })?;
        let result = super::writer::write(self, stage, file.as_ref(), input).await;
        let close = file.close().await;
        let offset = result?;
        close.map_err(|error| {
            classify(stage.final_destination().path(), Operation::Write, &error)
        })?;
        Ok(WriteEvidence {
            persisted_bytes: offset,
        })
    }

    fn supports_positioned_write(&self) -> bool {
        true
    }

    async fn write_positioned(
        &self,
        stage: &PreparedStage,
        input: crate::storage::PositionedByteStream,
    ) -> Result<WriteEvidence, StorageRoleFailure> {
        let path = self.stage_path(stage)?;
        let file = self.protocol.open(&path).await.map_err(|error| {
            classify(stage.final_destination().path(), Operation::Write, &error)
        })?;
        let result = super::positioned_writer::write(self, stage, file.as_ref(), input).await;
        let close = file.close().await;
        let offset = result?;
        close.map_err(|error| {
            classify(stage.final_destination().path(), Operation::Write, &error)
        })?;
        Ok(WriteEvidence {
            persisted_bytes: offset,
        })
    }

    async fn observe_checkpoint(
        &self,
        stage: &PreparedStage,
    ) -> Result<CheckpointObservation, StorageRoleFailure> {
        let path = self.stage_path(stage)?;
        let durable_prefix = if stage.recovery_enabled() {
            super::at_destination::reobserve(self, stage).await?
        } else {
            self.protocol
                .size(&path)
                .await
                .map_err(|e| classify(&path, Operation::Observe, &e))?
        };
        Ok(CheckpointObservation { durable_prefix })
    }

    async fn verify(
        &self,
        stage: &PreparedStage,
        request: VerifyRequest,
    ) -> Result<VerificationEvidence, StorageRoleFailure> {
        let path = self.stage_path(stage)?;
        let path = if stage.recovered_publication().is_some() {
            super::at_destination::before_publication(self, stage).await?;
            stage.final_destination().path().clone()
        } else {
            path
        };
        let size = self.protocol.size(&path).await.map_err(|error| {
            classify(stage.final_destination().path(), Operation::Verify, &error)
        })?;
        if size != request.expected_size {
            return Err(entry_failure(
                stage.final_destination().path(),
                Operation::Verify,
                FailureClass::Corruption,
            ));
        }
        let hash = self
            .hash(
                &path,
                size,
                &request.cancel,
                stage.recovered_publication().is_some(),
            )
            .await?;
        if stage.recovered_publication().is_some()
            && self.protocol.size(&path).await.map_err(|error| {
                classify(stage.final_destination().path(), Operation::Verify, &error)
            })? != size
        {
            return Err(entry_failure(
                &path,
                Operation::Verify,
                FailureClass::Corruption,
            ));
        }
        if hash != request.expected_blake3 {
            return Err(entry_failure(
                stage.final_destination().path(),
                Operation::Verify,
                FailureClass::Corruption,
            ));
        }
        Ok(VerificationEvidence {
            verified_bytes: size,
            blake3: hash,
        })
    }

    async fn apply_metadata(
        &self,
        stage: &PreparedStage,
        mutation: MetadataMutation,
        cancel: CancellationToken,
    ) -> Result<(), StorageRoleFailure> {
        self.apply_stage_metadata(stage, mutation, cancel)
            .await
            .map_err(|failure| match failure {
                StageMetadataFailure::CheckpointFence(error)
                | StageMetadataFailure::BeforePersistence(error)
                | StageMetadataFailure::UnconfirmedMutation(error)
                | StageMetadataFailure::Persistence(error) => error,
            })
    }

    async fn apply_metadata_batch(
        &self,
        stage: &PreparedStage,
        mutations: Vec<MetadataMutation>,
        cancel: CancellationToken,
    ) -> Result<(), MetadataBatchFailure> {
        let len = mutations.len();
        for (completed, mutation) in mutations.into_iter().enumerate() {
            if cancel.is_cancelled() {
                return Err(MetadataBatchFailure {
                    failed_index: completed,
                    completed,
                    write_unconfirmed: false,
                    error: None,
                });
            }
            match self
                .apply_stage_metadata(stage, mutation, cancel.clone())
                .await
            {
                Ok(()) => {}
                Err(StageMetadataFailure::CheckpointFence(error)) => {
                    return Err(MetadataBatchFailure::whole_batch(
                        len,
                        completed,
                        Some(error),
                    ));
                }
                Err(StageMetadataFailure::BeforePersistence(error)) => {
                    return Err(MetadataBatchFailure {
                        failed_index: completed,
                        completed,
                        write_unconfirmed: false,
                        error: Some(error),
                    });
                }
                Err(StageMetadataFailure::UnconfirmedMutation(error)) => {
                    return Err(MetadataBatchFailure {
                        failed_index: completed,
                        completed,
                        write_unconfirmed: true,
                        error: Some(error),
                    });
                }
                Err(StageMetadataFailure::Persistence(error)) => {
                    return Err(MetadataBatchFailure::whole_batch(
                        len,
                        completed + 1,
                        Some(error),
                    ));
                }
            }
        }
        Ok(())
    }

    async fn publish(
        &self,
        stage: &PreparedStage,
        request: PublishRequest,
    ) -> Result<PublicationEvidence, PublicationFailure> {
        let path = self.stage_path(stage).map_err(publication_unchanged)?;
        if request.cancel.is_cancelled() {
            return Err(publication_unchanged(entry_failure(
                stage.final_destination().path(),
                Operation::Publish,
                FailureClass::Cancelled,
            )));
        }
        super::at_destination::before_publication(self, stage)
            .await
            .map_err(publication_unchanged)?;
        if let Some(evidence) = &stage.recovered_publication() {
            return Ok(evidence.clone());
        }
        let rename = self
            .protocol
            .rename(&path, stage.final_destination().path(), true)
            .await;
        if let Err(error) = rename {
            return self.reconcile_rename(stage, &request, &path, &error).await;
        }
        state(stage)
            .map_err(publication_unchanged)?
            .published
            .store(true, Ordering::Release);
        super::at_destination::finish_publication(self, stage)
            .await
            .map_err(|error| PublicationFailure {
                error,
                final_destination_changed: true,
            })?;
        Ok(published(stage.final_destination().path()))
    }

    async fn discard(&self, stage: PreparedStage) -> Result<(), StorageRoleFailure> {
        stage.validate_owner(&self.identity).map_err(|_| {
            entry_failure(
                stage.final_destination().path(),
                Operation::Namespace,
                FailureClass::Conflict,
            )
        })?;
        super::at_destination::discard(self, &stage).await
    }
}

/// A final path the share can hold under exactly that name. `/` is the only separator data-mover
/// gives a CIFS path: a `\` would add a directory level on the server (and put the artifacts
/// named after the file somewhere else), and a `:` would name an alternate data stream. Empty, `.`
/// and `..` segments and any transfer-artifact segment are refused too.
pub(super) fn validate_final(path: &StoragePath) -> Result<(), StorageRoleFailure> {
    let text = path.as_str();
    if text.is_empty()
        || text
            .split('/')
            .any(|part| matches!(part, "" | "." | "..") || part.contains(['\\', ':']))
        || is_artifact_path(text)
    {
        return Err(entry_failure(
            path,
            Operation::Prepare,
            FailureClass::InvalidInput,
        ));
    }
    Ok(())
}

fn publication_unchanged(error: StorageRoleFailure) -> PublicationFailure {
    PublicationFailure {
        error,
        final_destination_changed: false,
    }
}

fn published(path: &StoragePath) -> PublicationEvidence {
    PublicationEvidence::new(path.clone(), PublicationDisposition::Published, None)
}

pub(super) fn is_not_found(error: &smb_domain::Error) -> bool {
    matches!(
        classify(&StoragePath::root(), Operation::Observe, error),
        StorageRoleFailure::Entry(error) if error.class() == FailureClass::NotFound
    )
}
