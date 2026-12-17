//! NFS adapter facade.

mod acl;
mod at_destination;
mod client;
pub mod common;
mod connectivity;
#[cfg(test)]
mod create_dir_tests;
#[cfg(test)]
mod direct_tests;
mod listing;
#[cfg(any(test, feature = "test-support"))]
pub mod listing_fake;
mod listing_resume;
#[allow(dead_code)]
pub mod metadata;
#[allow(dead_code)]
pub mod namespace;
pub mod protocol;
#[allow(dead_code)]
pub mod source;
#[allow(dead_code)]
pub mod staged;

use std::sync::Arc;

use crate::model::{BackendIdentity, BackendKind};
use crate::storage::endpoint::NfsPathEncoding;
use crate::storage::{BackendCapabilities, CapabilityAvailability, Storage};

pub use client::list_exports;

pub async fn connect_backend(
    config: crate::storage::NfsBackendConfig,
) -> Result<Storage, crate::storage::BackendConnectError> {
    client::create_nfs_role_storage(
        &config.url,
        config.block_size,
        config.ensure_dir,
        config.transfer_concurrency,
    )
    .await
    .map_err(|error| {
        crate::storage::BackendConnectError::from_roles(BackendKind::Nfs, error.as_ref())
    })
}

fn connect<P>(
    protocol: Arc<P>,
    identity: BackendIdentity,
    path_encoding: NfsPathEncoding,
) -> Result<Storage, Box<dyn std::error::Error>>
where
    P: source::NfsSourceProtocol
        + staged::NfsStagedProtocol
        + namespace::NfsNamespaceProtocol
        + metadata::NfsMetadataProtocol
        + common::NfsFactsProvider
        + 'static,
{
    validate_identity(&identity)?;
    protocol.instance_facts()?;
    let capabilities = capabilities();
    let source = Arc::new(source::NfsReadSourceAdapter::new(
        protocol.clone(),
        identity.clone(),
    ));
    let metadata: Arc<dyn crate::storage::Metadata> = Arc::new(metadata::NfsMetadataAdapter::new(
        protocol.clone(),
        identity.clone(),
    ));
    let destination = Arc::new(
        staged::NfsStagedDestinationAdapter::new(protocol.clone(), identity.clone())
            .with_metadata(Arc::clone(&metadata))
            .with_path_encoding(path_encoding),
    );
    let namespace = Arc::new(namespace::NfsNamespaceAdapter::new(
        protocol.clone(),
        identity.clone(),
        Some(protocol.clone()),
        path_encoding,
    ));
    drop(protocol);
    Ok(Storage::connected(
        identity,
        capabilities,
        Some(source),
        Some(destination),
        Some(namespace),
        Some(metadata),
        None,
    )?)
}

fn validate_identity(identity: &BackendIdentity) -> Result<(), NfsConnectError> {
    if identity.kind() == BackendKind::Nfs {
        Ok(())
    } else {
        Err(NfsConnectError)
    }
}

#[derive(Clone, Copy, Debug)]
struct NfsConnectError;

impl std::fmt::Display for NfsConnectError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("NFS roles require an NFS backend identity")
    }
}

impl std::error::Error for NfsConnectError {}

fn capabilities() -> BackendCapabilities {
    BackendCapabilities::new(
        CapabilityAvailability::Supported,
        CapabilityAvailability::Supported,
        CapabilityAvailability::Supported,
        CapabilityAvailability::Supported,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{Capability, CapabilityAvailability};

    #[test]
    fn certified_nfs_roles_are_supported() {
        let values = capabilities();
        assert_eq!(
            values.availability(Capability::ReadSource),
            &CapabilityAvailability::Supported,
        );
    }

    #[test]
    fn nfs_roles_reject_a_non_nfs_identity() {
        let identity = BackendIdentity::new(BackendKind::Local, "wrong-kind")
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(validate_identity(&identity).is_err());
    }
}
