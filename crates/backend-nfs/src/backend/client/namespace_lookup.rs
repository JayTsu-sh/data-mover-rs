//! Current-name LOOKUPs; the normal cache-backed path does not enter this module.
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use bytes::Bytes;
use nfs_rs::{Attr, NfsError, ObjRes};

use super::{
    FType3, NFSStorage, NfsProtocolFailure, invalidate_subtree_cache, reconcile_namespace_cache,
};
use crate::model::{FailureClass, StoragePath, Transience};
use crate::storage::backends::nfs::protocol::classify_error;

/// Only the three SDK operations used by the production strong lookup.
#[async_trait]
pub(super) trait Calls: Send + Sync {
    async fn root(&self, path: &str) -> nfs_rs::Result<ObjRes>;
    async fn child(&self, parent: Bytes, name: &str) -> nfs_rs::Result<ObjRes>;
    async fn attrs(&self, handle: Bytes) -> nfs_rs::Result<Attr>;
}

#[async_trait]
impl Calls for NFSStorage {
    async fn root(&self, path: &str) -> nfs_rs::Result<ObjRes> {
        let mut encoded = Vec::new();
        for (index, name) in path.split('/').enumerate() {
            if index != 0 {
                encoded.push(b'/');
            }
            encoded.extend_from_slice(&self.encode_name(name)?);
        }
        self.mount.lookup_path(&encoded).await
    }
    async fn child(&self, parent: Bytes, name: &str) -> nfs_rs::Result<ObjRes> {
        self.mount.lookup(parent, &self.encode_name(name)?).await
    }
    async fn attrs(&self, handle: Bytes) -> nfs_rs::Result<Attr> {
        self.mount.getattr(handle).await
    }
}

/// One caller-owned deadline/cancellation window surrounds this entire operation. This is a
/// current-name observation, not a lock against an external rename after any LOOKUP.
pub(super) async fn lookup<C: Calls + ?Sized>(
    calls: &C,
    root: &str,
    bound: &Bytes,
    scope: &Bytes,
    path: &StoragePath,
) -> Result<(Bytes, Attr), NfsProtocolFailure> {
    let object = lookup_object(calls, root, bound, scope, Path::new(path.as_str()), true).await?;
    let attrs = object.attr.ok_or_else(NfsProtocolFailure::protocol)?;
    Ok((object.fh, attrs))
}

/// Resolve a mutation parent by name without fetching optional attributes on its ancestors.
pub(super) async fn lookup_handle<C: Calls + ?Sized>(
    calls: &C,
    root: &str,
    bound: &Bytes,
    scope: &Bytes,
    path: &Path,
) -> Result<Bytes, NfsProtocolFailure> {
    Ok(lookup_object(calls, root, bound, scope, path, false)
        .await?
        .fh)
}

async fn lookup_object<C: Calls + ?Sized>(
    calls: &C,
    root: &str,
    bound: &Bytes,
    scope: &Bytes,
    path: &Path,
    observe_attrs: bool,
) -> Result<ObjRes, NfsProtocolFailure> {
    let root_components = NFSStorage::collect_components(Path::new(root))
        .map_err(|_| NfsProtocolFailure::protocol())?;
    let canonical_root = root_components.join("/");
    let canonical_root = if canonical_root.is_empty() {
        "/"
    } else {
        &canonical_root
    };
    let mut object = calls
        .root(canonical_root)
        .await
        .map_err(|error| failed_root_lookup(error, scope))?;
    check_root(bound, scope, &object.fh)?;
    // Deliberately start from the original held root; the guard never rebinds it. Do not
    // shortcut through GLOBAL_CACHE: every ancestor must be confirmed by this observation.
    let mut parent = bound.clone();
    let mut relative = PathBuf::new();
    let components =
        NFSStorage::collect_components(path).map_err(|_| NfsProtocolFailure::protocol())?;
    for name in components {
        relative.push(&name);
        object = calls
            .child(parent, &name)
            .await
            .map_err(|error| failed_lookup(error, scope, relative.clone()))?;
        parent = object.fh.clone();
        if !observe_attrs {
            continue;
        }
        if object.attr.is_none() {
            object.attr = Some(
                calls
                    .attrs(object.fh.clone())
                    .await
                    .map_err(|error| failed_lookup(error, scope, relative.clone()))?,
            );
        }
        let directory = object
            .attr
            .as_ref()
            .is_some_and(|attrs| attrs.type_ == FType3::NF3DIR as u32);
        reconcile_namespace_cache(
            relative.clone(),
            scope.clone(),
            bound,
            &object.fh,
            directory,
        );
    }
    if observe_attrs && object.attr.is_none() {
        object.attr = Some(
            calls
                .attrs(object.fh.clone())
                .await
                .map_err(|error| failed_root_lookup(error, scope))?,
        );
    }
    Ok(object)
}

pub(super) fn check_root(
    bound: &Bytes,
    scope: &Bytes,
    observed: &Bytes,
) -> Result<(), NfsProtocolFailure> {
    if reconcile_namespace_cache(PathBuf::new(), scope.clone(), bound, observed, true) {
        Ok(())
    } else {
        Err(NfsProtocolFailure::new(
            FailureClass::Conflict,
            Transience::Permanent,
        ))
    }
}

pub(super) fn failed_root_lookup(error: NfsError, scope: &Bytes) -> NfsProtocolFailure {
    failed_lookup(error, scope, PathBuf::new())
}

fn failed_lookup(error: NfsError, scope: &Bytes, relative: PathBuf) -> NfsProtocolFailure {
    let mut failure = classify_error(error);
    if failure.class == FailureClass::NotFound {
        let root = relative.as_os_str().is_empty();
        invalidate_subtree_cache(relative, scope.clone());
        if root {
            // A missing configured root is a lost binding, never absence of a child.
            failure.class = FailureClass::Conflict;
            failure.transience = Transience::Permanent;
        }
    }
    failure
}
