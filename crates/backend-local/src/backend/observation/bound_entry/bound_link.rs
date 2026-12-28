//! 通过已验证的 `O_PATH` 链接句柄修改属性，绝不按路径重开或跟随链接。
use cap_std::fs::{Dir, File};
use rustix::fs::{AtFlags, Gid, Timestamps, Uid, chownat, utimensat};
use tokio_util::sync::CancellationToken;

use super::{metadata_failure, metadata_io_failure, source_identity};
use crate::backend::namespace::{link_timestamp, open_metadata_link};
use crate::backend::staged::local_timestamps_supported;
use crate::model::{BackendIdentity, EntryIdentityKey, FailureClass, StoragePath};
use crate::storage::{MetadataBatchFailure, MetadataMutation, StorageRoleFailure};

pub(super) fn apply(
    root: &Dir,
    backend: &BackendIdentity,
    path: &StoragePath,
    expected: EntryIdentityKey,
    mutations: &[MetadataMutation],
    cancel: &CancellationToken,
) -> Result<(), MetadataBatchFailure> {
    let whole = |error| MetadataBatchFailure::whole_batch(mutations.len(), 0, Some(error));
    let link = open_metadata_link(root, path).map_err(whole)?;
    let metadata = link
        .metadata()
        .map_err(|e| whole(metadata_io_failure(path, &e, false)))?;
    if !metadata.file_type().is_symlink()
        || source_identity(backend, path, &metadata)
            .map_err(whole)?
            .identity_key()
            != expected
    {
        return Err(whole(metadata_failure(path, FailureClass::Conflict)));
    }
    for (index, mutation) in mutations.iter().enumerate() {
        let failure = |error| MetadataBatchFailure {
            failed_index: index,
            completed: index,
            write_unconfirmed: false,
            error,
        };
        if cancel.is_cancelled() {
            return Err(failure(None));
        }
        write(&link, path, mutation).map_err(|e| failure(Some(e)))?;
    }
    Ok(())
}

fn write(
    link: &File,
    path: &StoragePath,
    mutation: &MetadataMutation,
) -> Result<(), StorageRoleFailure> {
    let flags = AtFlags::EMPTY_PATH | AtFlags::SYMLINK_NOFOLLOW;
    let invalid = || metadata_failure(path, FailureClass::InvalidInput);
    match mutation {
        MetadataMutation::Timestamps(value) if local_timestamps_supported(value) => {
            let times = Timestamps {
                last_access: link_timestamp(value.accessed).map_err(|_| invalid())?,
                last_modification: link_timestamp(value.modified).map_err(|_| invalid())?,
            };
            utimensat(link, "", &times, flags)
        }
        // Linux 普通软链接权限固定为 0777，拒绝无法实现的权限变化。
        MetadataMutation::NumericOwnership(value) if value.mode == 0o777 => {
            if value.uid == u32::MAX || value.gid == u32::MAX {
                return Err(invalid());
            }
            chownat(
                link,
                "",
                Some(Uid::from_raw(value.uid)),
                Some(Gid::from_raw(value.gid)),
                flags,
            )
        }
        _ => return Err(metadata_failure(path, FailureClass::Unsupported)),
    }
    .map_err(|error| metadata_io_failure(path, &error.into(), false))
}
