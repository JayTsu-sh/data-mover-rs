//! 暂存目标的路径校验和同级产物路径构造。

use std::path::{Component, PathBuf};

use super::failure;
use crate::model::{FailureClass, Operation, StoragePath, Transience};
use crate::storage::StorageRoleFailure;
use crate::storage::artifacts::is_artifact_native;
use crate::storage::backends::nfs::source::{NfsProtocolFailure, role_failure};
use crate::storage::endpoint::NfsPathEncoding;

pub(in crate::backend) fn checked_final(
    path: &StoragePath,
    encoding: NfsPathEncoding,
) -> Result<(), StorageRoleFailure> {
    let native = PathBuf::from(path.as_str());
    if path.as_str().is_empty()
        || native.is_absolute()
        || native.components().any(|part| {
            matches!(
                part,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
        || is_artifact_native(&native)
    {
        return Err(failure(
            path,
            FailureClass::InvalidInput,
            Transience::Permanent,
        ));
    }
    if matches!(encoding, NfsPathEncoding::Utf8) {
        return Ok(());
    }
    for component in native.components() {
        if let Component::Normal(name) = component {
            let name = name
                .to_str()
                .ok_or_else(|| failure(path, FailureClass::InvalidInput, Transience::Permanent))?;
            encoding.encode(name).map_err(|error| {
                let failure =
                    NfsProtocolFailure::new(FailureClass::InvalidInput, Transience::Permanent)
                        .with_status(format!("{}: {error}", encoding.name()));
                role_failure(path, Operation::Prepare, failure)
            })?;
        }
    }
    Ok(())
}

pub(in crate::backend) fn sibling_path(
    final_path: &StoragePath,
    name: &str,
) -> Result<StoragePath, StorageRoleFailure> {
    let final_native = PathBuf::from(final_path.as_str());
    let parent = final_native
        .parent()
        .unwrap_or_else(|| std::path::Path::new(""));
    StoragePath::new(parent.join(name).to_string_lossy()).map_err(|_| {
        failure(
            final_path,
            FailureClass::InvalidInput,
            Transience::Permanent,
        )
    })
}
