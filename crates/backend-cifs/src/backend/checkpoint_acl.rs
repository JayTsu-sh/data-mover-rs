//! CIFS has no POSIX 0600 or security descriptor on `FileOpenOptions::create_new`.
//! A v2 temporary inherits the staging directory ACL while empty. Before any source
//! fragments are written, its DACL is replaced with the payload DACL, protected from
//! additional inheritance, and read back. Failure refuses the checkpoint. This needs
//! `READ_CONTROL`/`WRITE_DAC`; servers unable to preserve that DACL are unsupported for
//! hash checkpoints. Legacy pointers do not issue these security operations.
//! Payload ACL tightening is applied to the retained pointer first. The two files
//! cannot change ACL atomically; callers still require exclusive ownership of the key.

use super::{
    at_destination,
    metadata::{CifsMetadataProtocol, CifsMetadataWriter},
};
use super::{
    source::classify,
    staged::{CifsStagedDestination, StageMetadataFailure},
};
use crate::model::{Operation, StoragePath};
use crate::storage::artifacts::ArtifactKind;
use crate::storage::{MetadataMutation, PreparedStage, StorageRoleFailure};

pub(super) async fn copy<P: CifsMetadataProtocol + ?Sized>(
    protocol: &P,
    pointer: &StoragePath,
    payload: &StoragePath,
) -> smb_domain::Result<()> {
    let mut expected = CifsMetadataProtocol::get_acl(protocol, payload).await?;
    freeze_dacl(&mut expected);
    CifsMetadataProtocol::set_acl(protocol, pointer, expected.clone()).await?;
    let actual = CifsMetadataProtocol::get_acl(protocol, pointer).await?;
    if !actual.control.dacl_protected()
        || actual.control.dacl_present() != expected.control.dacl_present()
        || actual.dacl != expected.dacl
    {
        return Err(smb_domain::Error::UnsupportedOperation(
            "server did not preserve the protected checkpoint DACL".into(),
        ));
    }
    Ok(())
}

/// Preserve the existing trustees, masks and ACE order while stopping inheritance.
/// A previously inherited grant becomes explicit when the DACL is protected.
pub(super) fn freeze_dacl(descriptor: &mut smb_domain::SecurityDescriptor) {
    if let Some(dacl) = descriptor.dacl.as_mut() {
        for ace in &mut dacl.ace {
            ace.ace_flags = ace.ace_flags.with_inherited(false);
        }
    }
    descriptor.control = descriptor.control.with_dacl_protected(true);
}

pub(super) async fn before_payload_acl(
    adapter: &CifsStagedDestination,
    stage: &PreparedStage,
    metadata: &dyn CifsMetadataWriter,
    mutation: &MetadataMutation,
    cancel: tokio_util::sync::CancellationToken,
) -> Result<(), StageMetadataFailure> {
    let _guard = stage.checkpoint_guard().await;
    at_destination::before_publication(adapter, stage)
        .await
        .map_err(StageMetadataFailure::CheckpointFence)?;
    let pointer = at_destination::artifact_path(
        stage.final_destination().path(),
        ArtifactKind::Pointer,
        false,
    )
    .map_err(StageMetadataFailure::CheckpointFence)?;
    let payload = adapter
        .stage_path(stage)
        .map_err(StageMetadataFailure::CheckpointFence)?;
    metadata
        .apply_checked(&pointer, mutation.clone(), cancel, Some(&payload))
        .await?;
    Ok(())
}

pub(super) async fn refresh(
    adapter: &CifsStagedDestination,
    stage: &PreparedStage,
    payload: &StoragePath,
) -> Result<(), StorageRoleFailure> {
    let _guard = stage.checkpoint_guard().await;
    at_destination::before_publication(adapter, stage).await?;
    let pointer = at_destination::artifact_path(
        stage.final_destination().path(),
        ArtifactKind::Pointer,
        false,
    )?;
    adapter
        .protocol
        .protect_checkpoint(&pointer, payload)
        .await
        .map_err(|error| {
            classify(
                stage.final_destination().path(),
                Operation::Metadata,
                &error,
            )
        })
}

#[cfg(test)]
#[path = "checkpoint_acl_tests.rs"]
mod tests;
