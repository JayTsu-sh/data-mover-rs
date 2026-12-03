//! The NFS role listing (P7 C7): READDIRPLUS read one reply at a time and handed to the listing's
//! pages as it arrives, each entry turned into what the Namespace role lists. Each reply is asked
//! for from a cookie the listing holds (nfs-rs `Mount::readdirplus_page`, P7 C7c), so a listing
//! can continue after a failure from the last reply it took whole.
//!
//! Nothing here caches a handle. Before C7 the listing put every listed subdirectory's handle into
//! the process-wide handle cache so the descent could skip a LOOKUP; the descent now carries the
//! handle itself as the child's descent hint (`storage::backends::nfs::listing`), and the cache held
//! about 625 B per directory of a whole tree (P7 §12.7).

use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use bytes::Bytes;
use futures::{Stream, StreamExt, stream};
use nfs_rs::{
    DirectoryCookie, Mount, NFSVersion, Nfs3ErrorCode, Nfs4ErrorCode, NfsError, RecoveryAction,
};
use tracing::info;

use super::{
    FType3, NFSStorage, attributes, attrs_timestamps, classify_role_error, invalidate_path_cache,
    is_nfs_noent, is_retryable_with_invalidation, owners_are_strings, valid_native_component,
};
use crate::model::{EntryKind, FailureClass, StoragePath, without_unowned_set_id};
use crate::storage::artifacts::is_artifact_name;
use crate::storage::backends::nfs::namespace::{
    NfsListedChild, NfsListingPages, NfsNamespaceObservation, NfsReadEnd, NfsReadFailure,
    NfsRestart, NfsUndescribedChild, inline_ownership, undescribed_child, unnamed_child,
};
use crate::storage::backends::nfs::protocol::classify_error;
use crate::storage::backends::nfs::source::NfsProtocolFailure;
use crate::storage::endpoint::NfsPathEncoding;
use crate::storage::listing::child_path;

/// One READDIRPLUS entry of a role listing, described straight from the reply: what the
/// Namespace role lists, or why the entry cannot be described. `NFSv3`'s optional attributes and
/// handle have already been completed by [`complete_v3_child`] when possible.
///
/// The child's path is the listing contract's spelling ([`child_path`]) — the one the listing would
/// otherwise respell a joined native path into — and nothing else is built per entry: no legacy
/// `NASEntry`, no native path, no extension (P7 §12.6 O2; what they cost at fifty million
/// entries is what kept the traversal's CPU above the legacy walker's). The ownership, mode and
/// timestamps are exactly what `NASEntry::from_nfs_attrs` gave: set-id bits stripped for an owner
/// that does not map to a number, owner strings mapped by `owner_id`.
pub(super) fn listed_child(
    directory: &StoragePath,
    native: &Path,
    name: &str,
    attr: Option<nfs_rs::Attr>,
    handle: Bytes,
    owners_are_strings: bool,
) -> NfsListedChild {
    let undescribed = |reason| undescribed_child(directory, &native.join(name), reason);
    let Some(attrs) = attr else {
        return Err(undescribed("the server omitted its attributes"));
    };
    // An empty handle is what `post_op_fh3::FALSE` (v3) or a v4 entry whose attributes lack
    // `FATTR4_FILEHANDLE` leaves: no identity can be built from it.
    if handle.is_empty() {
        return Err(undescribed("the server returned no file handle"));
    }
    if !valid_native_component(name) {
        return Err(undescribed("its name cannot be spelled"));
    }
    let Ok(path) = child_path(directory, name) else {
        return Err(undescribed("its name cannot be spelled"));
    };
    Ok(observation(path, handle, &attrs, owners_are_strings))
}

/// What one READDIRPLUS entry's attributes say, as the Namespace role lists it.
fn observation(
    path: StoragePath,
    file_handle: Bytes,
    attrs: &nfs_rs::Attr,
    owners_are_strings: bool,
) -> NfsNamespaceObservation {
    let is_dir = attrs.type_ == FType3::NF3DIR as u32;
    let kind = if attrs.type_ == FType3::NF3LNK as u32 {
        EntryKind::Symlink
    } else if is_dir {
        EntryKind::Directory
    } else {
        EntryKind::File
    };
    let uid = attributes::uid(attrs, owners_are_strings);
    let gid = attributes::gid(attrs, owners_are_strings);
    // The mode every legacy consumer applies: set-id bits of an owner that does not map stripped.
    // Then the ownership is `Unmapped` and carries no mode at all.
    let mode = without_unowned_set_id(attrs.file_mode, uid.is_some(), gid.is_some(), is_dir);
    NfsNamespaceObservation {
        uid,
        gid,
        path,
        kind,
        size: (kind == EntryKind::File && attributes::present(attrs, 4)).then_some(attrs.filesize),
        file_handle,
        timestamps: Some(attrs_timestamps(attrs)),
        mode: attributes::present(attrs, 33).then_some(mode),
        ownership: attributes::ownership_available(attrs).then(|| inline_ownership(uid, gid, mode)),
    }
}

impl NFSStorage {
    /// The handle of the directory `path` names, through the directory handle cache.
    pub(super) async fn role_directory_handle(
        &self,
        path: &StoragePath,
    ) -> std::result::Result<Bytes, NfsProtocolFailure> {
        // Keep the original LOOKUP error; the legacy adapter erases its native
        // connection/timeout class into StorageError::NfsError(String).
        Ok(self.role_lookup_fh(Path::new(path.as_str())).await?.fh)
    }

    /// Reads the directory `handle` with READDIRPLUS from `from` into `pages` (see
    /// `NfsNamespaceProtocol::read_directory`), one reply at a time: the next is asked for only
    /// once the entries of the last one have been taken, so the read runs no further ahead than
    /// `pages`, and never while `pages` says to stop.
    pub(super) async fn read_role_directory(
        &self,
        path: &StoragePath,
        handle: Bytes,
        from: DirectoryCookie,
        pages: &mut dyn NfsListingPages,
    ) -> std::result::Result<NfsReadEnd, NfsReadFailure> {
        let mount = Arc::clone(&self.mount);
        let mount: &dyn Mount = mount.as_ref().as_ref();
        let lookup = MountChildLookup {
            mount,
            directory: handle.clone(),
        };
        let mut position = from;
        loop {
            if pages.stopping() {
                return Ok(NfsReadEnd::Stopped);
            }
            let page = mount
                .readdirplus_page(handle.clone(), position)
                .await
                .map_err(read_failure)?;
            let entries = stream::iter(page.entries.into_iter().map(Ok));
            let end = drain_readdirplus(
                path,
                entries,
                pages,
                self.version(),
                &lookup,
                self.path_encoding,
            )
            .await?;
            if end == NfsReadEnd::Stopped {
                return Ok(end);
            }
            // An empty last reply repeats the cookie it was asked with: look at the end first.
            if page.eof {
                return Ok(NfsReadEnd::Complete);
            }
            if !pages.reached(page.next) {
                return Ok(NfsReadEnd::Repeated);
            }
            position = page.next;
        }
    }

    /// Forgets the cached handles of `path` and its ancestors, refreshing the root handle first
    /// when it is the one that went stale.
    pub(super) async fn forget_role_directory(
        &self,
        path: &StoragePath,
    ) -> Result<(), NfsProtocolFailure> {
        let stale_generation = self.refresh_generation.load(Ordering::Acquire);
        self.maybe_refresh_root_fh(stale_generation).await?;
        let components =
            Self::collect_components(Path::new(path.as_str())).map_err(classify_role_error)?;
        invalidate_path_cache(&components, &self.get_root_fh());
        Ok(())
    }
}

/// The name ONTAP gives a volume's snapshot directory over NFS.
const SNAPSHOT_DIRECTORY: &[u8] = b".snapshot";

/// LOOKUP and GETATTR of a child of the directory being read, for READDIRPLUS entries that
/// need their optional attributes or handle completed (see [`complete_v3_child`]).
#[async_trait]
pub(super) trait ChildLookup: Sync {
    /// LOOKUP of the child `name` of the directory being read.
    async fn lookup(&self, name: &[u8]) -> nfs_rs::Result<nfs_rs::ObjRes>;
    /// GETATTR of `handle`.
    async fn getattr(&self, handle: Bytes) -> nfs_rs::Result<nfs_rs::Attr>;
}

/// [`ChildLookup`] on a mount, in the directory `directory`.
struct MountChildLookup<'a> {
    mount: &'a dyn Mount,
    directory: Bytes,
}

#[async_trait]
impl ChildLookup for MountChildLookup<'_> {
    async fn lookup(&self, name: &[u8]) -> nfs_rs::Result<nfs_rs::ObjRes> {
        self.mount.lookup(self.directory.clone(), name).await
    }

    async fn getattr(&self, handle: Bytes) -> nfs_rs::Result<nfs_rs::Attr> {
        self.mount.getattr(handle).await
    }
}

/// What the listing makes of a READDIRPLUS entry before describing it.
enum Examined {
    /// Describe it as it is (or as looked up).
    Child,
    /// ONTAP's snapshot directory: hidden, not a child.
    Hidden,
    /// Looking it up failed: a child failure with the lookup's class.
    Failed(NfsUndescribedChild),
    /// Looking it up failed in a way that ends the read (see [`lookup_failed`]).
    Abort(NfsReadFailure),
}

/// Looks again at an `NFSv3` entry named `.snapshot` that READDIRPLUS listed without attributes
/// (P7 C7b, user decision 2026-09-26). ONTAP 9.19.1 lists its snapshot directory so in a volume's
/// root (handle, no `post_op_attr`); its `NFSv4` READDIR leaves it out, and it reserves the name
/// (MKDIR `.snapshot` answers `EXIST` in any directory). One LOOKUP (and a GETATTR when that reply
/// carries no attributes) settles it:
/// - a directory → hidden like a transfer artifact (counted in `internal_hidden`, logged, not
///   descended into), so v3 lists what v4 lists and the traversal stays out of the snapshots;
/// - anything else → an ordinary child described by what the lookup returned;
/// - the lookup failed → a failure of that child with the lookup's own class (`NOENT` is
///   `NotFound`: it vanished), or the end of the read when the failure is the session's, a busy
///   server's or the directory handle's ([`lookup_failed`]).
///
/// Ordinary `NFSv3` entries need both attributes and a handle to be described. With a listed
/// handle, GETATTR completes missing attributes in one request; without one, LOOKUP uses the
/// directory being read, never a path resolved from the export root (MR !58). A LOOKUP may see
/// a replacement, so both the handle and attributes come from that observation. Complete
/// entries and `NFSv4` entries need no extra request. Unspellable names are never looked up.
async fn complete_v3_child(
    directory: &StoragePath,
    entry: &mut nfs_rs::ReaddirplusEntry,
    name: &str,
    raw_name: &[u8],
    version: NFSVersion,
    lookup: &dyn ChildLookup,
) -> Examined {
    if !matches!(version, NFSVersion::NFSv3) || (entry.attr.is_some() && !entry.handle.is_empty()) {
        return Examined::Child;
    }
    let child = Path::new(directory.as_str()).join(name);
    if !valid_native_component(name) || child_path(directory, name).is_err() {
        return Examined::Failed(undescribed_child(
            directory,
            &child,
            "its name cannot be spelled",
        ));
    }
    let snapshot = raw_name == SNAPSHOT_DIRECTORY && entry.attr.is_none();
    let completed = if snapshot || entry.handle.is_empty() {
        looked_up(lookup, raw_name).await
    } else {
        lookup
            .getattr(entry.handle.clone())
            .await
            .map(|attr| (entry.handle.clone(), attr))
            .map_err(|error| (error, false))
    };
    match completed {
        Ok((_, attr)) if snapshot && attr.type_ == FType3::NF3DIR as u32 => {
            info!(
                path = %child.display(),
                "NFSv3 listed .snapshot without attributes and it is a directory (presumably ONTAP's snapshot directory); hidden, not traversed"
            );
            Examined::Hidden
        }
        Ok((handle, attr)) => {
            entry.attr = Some(attr);
            // A copy: the LOOKUP reply is not kept alive by the listing.
            entry.handle = Bytes::copy_from_slice(&handle);
            Examined::Child
        }
        Err(failed) => lookup_failed(directory, &child, failed),
    }
}

/// A failed LOOKUP (`true`: sent with the directory's handle) or GETATTR (`false`) of a child.
type LookupFailure = (NfsError, bool);

/// The handle and attributes of `name` in the directory being read: its LOOKUP, and a
/// GETATTR of the handle it returned when that reply carries no attributes.
async fn looked_up(
    lookup: &dyn ChildLookup,
    name: &[u8],
) -> std::result::Result<(Bytes, nfs_rs::Attr), LookupFailure> {
    let found = lookup.lookup(name).await.map_err(|error| (error, true))?;
    if found.fh.is_empty() {
        return Err((
            NfsError::Xdr("NFSv3 LOOKUP returned an empty file handle".into()),
            false,
        ));
    }
    match found.attr {
        Some(attr) => Ok((found.fh, attr)),
        None => match lookup.getattr(found.fh.clone()).await {
            Ok(attr) => Ok((found.fh, attr)),
            Err(error) => Err((error, false)),
        },
    }
}

/// What a failed look at the child `child` of `directory` makes of it. A failure that says more
/// about the read than about the child ends the read as a READDIRPLUS failure would, so the
/// listing retries, backs off or fails as it does for those: the session is gone
/// (`Connectivity`), the server is busy (`Throttled`), or the LOOKUP's handle — the directory's —
/// no longer names it. Anything else (`NOENT`: it vanished; `ACCES`; a stale child handle) is
/// that child's failure, with its own class and status.
fn lookup_failed(directory: &StoragePath, child: &Path, failed: LookupFailure) -> Examined {
    let (error, of_directory) = failed;
    // A LOOKUP's `NOENT` is the child's absence; only for READDIRPLUS does it mean the directory.
    let stale_directory = of_directory && !is_nfs_noent(server_error(&error));
    let failure = read_failure(error);
    if matches!(
        failure.failure.class,
        FailureClass::Connectivity | FailureClass::Timeout | FailureClass::Throttled
    ) || (stale_directory && failure.restart == NfsRestart::Relookup)
    {
        return Examined::Abort(failure);
    }
    let mut undescribed = undescribed_child(
        directory,
        child,
        "the server omitted attributes or a file handle and completing the entry failed",
    );
    undescribed.failure = failure.failure;
    Examined::Failed(undescribed)
}

/// Hands every READDIRPLUS entry of `entries` (the directory `directory`, read over `version`)
/// to `pages` in the order the server sent it, until `entries` ends (`Complete`) or `pages` says
/// to stop. It asks `pages` before taking every entry, so a stopped listing sends no further
/// READDIRPLUS request (an entry already taken may still cost the LOOKUP / GETATTR of
/// [`complete_v3_child`], which resolves children in `directory`), and skips an entry `pages` has
/// already taken ([`NfsListingPages::first_sight`]) before looking at it.
pub(super) async fn drain_readdirplus<S>(
    directory: &StoragePath,
    mut entries: S,
    pages: &mut dyn NfsListingPages,
    version: NFSVersion,
    lookup: &dyn ChildLookup,
    encoding: NfsPathEncoding,
) -> std::result::Result<NfsReadEnd, NfsReadFailure>
where
    S: Stream<Item = nfs_rs::Result<nfs_rs::ReaddirplusEntry>> + Unpin + Send,
{
    let native = PathBuf::from(directory.as_str());
    let owners_are_strings = owners_are_strings(version);
    loop {
        if pages.stopping() {
            return Ok(NfsReadEnd::Stopped);
        }
        let Some(next) = entries.next().await else {
            return Ok(NfsReadEnd::Complete);
        };
        let mut entry = next.map_err(read_failure)?;
        if !pages.first_sight(entry.fileid, &entry.file_name) {
            continue;
        }
        let file_name = std::mem::take(&mut entry.file_name);
        let listed = if let Some(name) = encoding.decode(&file_name) {
            let name = name.as_ref();
            if is_artifact_name(OsStr::new(name)) {
                pages.hide();
                continue;
            }
            match complete_v3_child(directory, &mut entry, name, &file_name, version, lookup).await
            {
                Examined::Child => listed_child(
                    directory,
                    &native,
                    name,
                    entry.attr,
                    entry.handle,
                    owners_are_strings,
                ),
                Examined::Hidden => {
                    pages.hide();
                    continue;
                }
                Examined::Failed(failed) => Err(failed),
                Examined::Abort(failure) => return Err(failure),
            }
        } else {
            Err(unnamed_child(directory, &file_name))
        };
        if pages.push(listed) && !pages.hand_over().await {
            return Ok(NfsReadEnd::Stopped);
        }
    }
}

/// A READDIRPLUS failure, with what reading the directory anew could do about it.
fn read_failure(error: NfsError) -> NfsReadFailure {
    let restart = restart_for(&error);
    NfsReadFailure {
        failure: classify_error(error),
        restart,
    }
}

/// The server's own error, looking through the recovery wrapper nfs-rs puts around it.
fn server_error(error: &NfsError) -> &NfsError {
    match error {
        NfsError::OperationOutcome(outcome) => server_error(&outcome.source),
        other => other,
    }
}

/// Protocol recovery may resend a safe read; transport failures surface after nfs-rs's budget.
fn restart_for(error: &NfsError) -> NfsRestart {
    // Replay safety is not connection health. Once nfs-rs reports a dead connection,
    // return it to traversal so the caller can choose checkpoint recovery immediately.
    if error.is_connection_lost() || error.transport_error_kind() == Some(ErrorKind::TimedOut) {
        return NfsRestart::Never;
    }
    if let Some(outcome) = error.operation_outcome() {
        if matches!(outcome.recovery, RecoveryAction::Retry) {
            return NfsRestart::Resend;
        }
        return restart_for_status(server_error(error));
    }
    restart_for_status(error)
}

/// What reading anew could do about the server's status.
fn restart_for_status(error: &NfsError) -> NfsRestart {
    match error {
        // The cookie or its verifier was rejected: only a read from the start can go on.
        error if error.is_bad_directory_cookie() => NfsRestart::FromStart,
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_FHEXPIRED) => NfsRestart::Relookup,
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_DELAY | Nfs4ErrorCode::NFS4ERR_GRACE)
        | NfsError::Nfs3(Nfs3ErrorCode::NFS3ERR_JUKEBOX) => NfsRestart::Backoff,
        error if is_retryable_with_invalidation(error) => NfsRestart::Relookup,
        _ => NfsRestart::Never,
    }
}

#[cfg(test)]
#[path = "role_listing_tests.rs"]
mod tests;
