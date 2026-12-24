//! An in-memory NFS server for the role listing's tests: a tree of directories served as
//! READDIRPLUS replies of a fixed number of entries, with every request counted.
//!
//! Handles are `fh:<path>` plus a generation. [`FakeNfs::replace`] gives a directory a new handle,
//! so the one listings handed out before goes stale, as it does on a server when the directory is
//! removed and made again. The `n`-th child (from 0) has fileid `n + 1` and cookie `n + 1`; a read
//! from cookie `c` starts at child `c`, unless the directory's [`Cookies`] say the server does
//! something else with it. Not a protocol mock: it serves the protocol trait the NFS client
//! implements, the seam the listing's producer is written against.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use nfs_rs::DirectoryCookie;
use tokio::sync::Semaphore;
use tokio::task::yield_now;

use super::namespace::{
    NfsListedChild, NfsListingPages, NfsNamespaceAdapter, NfsNamespaceObservation,
    NfsNamespaceProtocol, NfsReadEnd, NfsReadFailure, NfsRestart, NfsUndescribedChild,
};
use super::source::NfsProtocolFailure;
use crate::model::{
    BackendIdentity, BackendKind, EntryKind, FailureClass, StoragePath, TimestampMetadata,
    Transience,
};
use crate::storage::endpoint::NfsPathEncoding;

/// A READDIRPLUS read of `path` that fails once `after` of its children have been read.
#[derive(Clone)]
pub struct Fault {
    pub path: String,
    pub after: usize,
    pub failure: NfsReadFailure,
    /// How many reads fail this way; later ones read the directory normally.
    pub times: usize,
}

/// What the server does with a cookie other than the directory's start.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Cookies {
    /// Continues after it.
    #[default]
    Honours,
    /// Ignores it and sends the directory from its start, without saying so.
    Restarts,
    /// Rejects it, as ONTAP rejects a stale verifier (`NfsRestart::FromStart`).
    Rejects,
    /// Answers it with an empty end of directory, as ONTAP and DXN-2 answer a cookie they do
    /// not know.
    Forgets,
    /// Continues after it, but from its second reply on hands back the cookie its first reply
    /// ended at: the cookies loop.
    Loops,
}

/// The verifier every reply carries.
pub const VERIFIER: [u8; 8] = *b"fakeverf";

/// See the [module docs](self).
#[derive(Default)]
pub struct FakeNfs {
    per_reply: usize,
    directories: HashMap<String, Vec<(String, EntryKind)>>,
    handles: Mutex<HashMap<String, Bytes>>,
    generation: AtomicUsize,
    faults: Mutex<Vec<Fault>>,
    gate: Option<Arc<Semaphore>>,
    /// Directories whose parent's listing hands out a handle that no longer names them.
    listed_stale: Vec<String>,
    /// Names the read hides instead of handing over, as the `NFSv3` reader hides ONTAP's
    /// snapshot directory (P7 C7b).
    hidden_names: Vec<String>,
    /// Names whose READDIRPLUS attributes cannot be described: child failures, not read errors.
    omitted_names: Vec<String>,
    /// Fail after `first_sight` but before taking the entry, like a failed snapshot LOOKUP.
    fault_after_sight: bool,
    /// What the server does with a cookie, by directory (default [`Cookies::Honours`]).
    cookies: HashMap<String, Cookies>,
    /// `directory_handle` calls: one per path resolution, whatever LOOKUPs it would cost.
    pub lookups: AtomicUsize,
    /// READDIRPLUS requests sent.
    pub replies: AtomicUsize,
    /// Children read out of replies and pushed.
    pub read: AtomicUsize,
    /// `forget_directory` calls.
    pub forgets: AtomicUsize,
    /// Reads started, and reads that have returned (or were dropped).
    pub reads_started: AtomicUsize,
    pub reads_ended: AtomicUsize,
    /// The handle each read was given, by path.
    pub read_with: Mutex<Vec<(String, Bytes)>>,
    /// The cookie each read started from, in order.
    pub read_from: Mutex<Vec<u64>>,
}

pub fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl FakeNfs {
    /// A server whose READDIRPLUS replies hold `per_reply` entries each.
    #[must_use]
    pub fn new(per_reply: usize) -> Self {
        Self {
            per_reply,
            ..Self::default()
        }
    }

    /// Adds directory `path` (and nothing above it) with these children; a child that is itself
    /// a directory must be added too to be listed.
    #[must_use]
    pub fn directory(mut self, path: &str, children: Vec<(String, EntryKind)>) -> Self {
        self.directories.insert(path.to_owned(), children);
        self
    }

    /// Adds a flat directory of `files` files named `f00000`….
    #[must_use]
    pub fn flat(self, path: &str, files: usize) -> Self {
        let children = (0..files)
            .map(|index| (format!("f{index:05}"), EntryKind::File))
            .collect();
        self.directory(path, children)
    }

    /// Makes every reply wait for one permit of `gate`.
    #[must_use]
    pub fn gated(mut self, gate: Arc<Semaphore>) -> Self {
        self.gate = Some(gate);
        self
    }

    /// Makes every read hide a child named `name` (`NfsListingPages::hide`) instead of handing
    /// it over.
    #[must_use]
    pub fn hiding(mut self, name: &str) -> Self {
        self.hidden_names.push(name.to_owned());
        self
    }

    #[must_use]
    pub fn omitting(mut self, name: &str) -> Self {
        self.omitted_names.push(name.to_owned());
        self
    }

    #[must_use]
    pub fn faulting_after_sight(mut self) -> Self {
        self.fault_after_sight = true;
        self
    }

    /// Makes the server treat cookies in directory `path` as `cookies` says.
    #[must_use]
    pub fn cookies(mut self, path: &str, cookies: Cookies) -> Self {
        self.cookies.insert(path.to_owned(), cookies);
        self
    }

    /// Makes the listing of `path`'s parent hand out a stale handle for it.
    #[must_use]
    pub fn listed_stale(mut self, path: &str) -> Self {
        self.listed_stale.push(path.to_owned());
        self
    }

    pub fn fault(&self, fault: Fault) {
        locked(&self.faults).push(fault);
    }

    /// Gives `path` a new handle: the one handed out before no longer names it.
    pub fn replace(&self, path: &str) {
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        locked(&self.handles).insert(
            path.to_owned(),
            Bytes::from(format!("fh:{path}#{generation}")),
        );
    }

    /// The handle that names `path` now.
    pub fn handle(&self, path: &str) -> Bytes {
        locked(&self.handles)
            .entry(path.to_owned())
            .or_insert_with(|| Bytes::from(format!("fh:{path}")))
            .clone()
    }

    pub fn count(counter: &AtomicUsize) -> usize {
        counter.load(Ordering::SeqCst)
    }

    pub fn namespace(self: &Arc<Self>) -> NfsNamespaceAdapter {
        self.namespace_named("nfs-listing-fake")
    }

    /// A namespace over this server under the endpoint identity `name`.
    pub fn namespace_named(self: &Arc<Self>, name: &str) -> NfsNamespaceAdapter {
        let identity =
            BackendIdentity::new(BackendKind::Nfs, name).unwrap_or_else(|error| panic!("{error}"));
        NfsNamespaceAdapter::new(
            Arc::clone(self) as Arc<dyn NfsNamespaceProtocol>,
            identity,
            None,
            NfsPathEncoding::Utf8,
        )
    }

    fn named_by(&self, handle: &Bytes) -> Option<String> {
        self.directories
            .keys()
            .find(|path| self.handle(path) == *handle)
            .cloned()
    }

    fn take_fault(&self, path: &str) -> Option<Fault> {
        let mut faults = locked(&self.faults);
        let index = faults
            .iter()
            .position(|fault| fault.path == path && fault.times > 0)?;
        faults[index].times -= 1;
        Some(faults[index].clone())
    }

    fn child(&self, directory: &str, name: &str, kind: EntryKind) -> NfsNamespaceObservation {
        let path = if directory.is_empty() {
            name.to_owned()
        } else {
            format!("{directory}/{name}")
        };
        let file_handle = if self.listed_stale.contains(&path) {
            Bytes::from(format!("fh:{path}#stale"))
        } else {
            self.handle(&path)
        };
        NfsNamespaceObservation {
            uid: None,
            gid: None,
            file_handle,
            path: StoragePath::new(path).unwrap_or_else(|error| panic!("{error}")),
            kind,
            size: (kind == EntryKind::File).then_some(1),
            timestamps: Some(TimestampMetadata {
                accessed: None,
                modified: None,
                changed: None,
                created: None,
            }),
            mode: None,
            ownership: None,
        }
    }

    fn listed_child(&self, directory: &str, name: &str, kind: EntryKind) -> NfsListedChild {
        let child = self.child(directory, name, kind);
        if self.omitted_names.iter().any(|omitted| omitted == name) {
            Err(NfsUndescribedChild {
                path: child.path,
                failure: NfsProtocolFailure::protocol(),
                reason: "the server omitted its attributes",
                raw_name: None,
            })
        } else {
            Ok(child)
        }
    }
}

/// The failure of a read given a handle that no longer names a directory.
#[must_use]
pub fn stale() -> NfsReadFailure {
    NfsReadFailure {
        failure: NfsProtocolFailure::new(FailureClass::Protocol, Transience::Unknown),
        restart: NfsRestart::Relookup,
    }
}

/// The cookie (and fileid) after the first `children` children.
fn cookie_of(children: usize) -> u64 {
    u64::try_from(children).unwrap_or(u64::MAX)
}

/// The failure of a read from a cookie the server rejects.
#[must_use]
pub fn bad_cookie() -> NfsReadFailure {
    NfsReadFailure {
        failure: NfsProtocolFailure::new(FailureClass::Protocol, Transience::Unknown),
        restart: NfsRestart::FromStart,
    }
}

/// Counts a read as ended however it ends, dropped included.
struct Ended<'a>(&'a AtomicUsize);

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl NfsNamespaceProtocol for FakeNfs {
    async fn stat(
        &self,
        _path: &StoragePath,
        _fresh: bool,
    ) -> Result<NfsNamespaceObservation, NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }

    async fn directory_handle(&self, path: &StoragePath) -> Result<Bytes, NfsProtocolFailure> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        if self.directories.contains_key(path.as_str()) {
            Ok(self.handle(path.as_str()))
        } else {
            Err(NfsProtocolFailure::new(
                FailureClass::NotFound,
                Transience::Permanent,
            ))
        }
    }

    async fn read_directory(
        &self,
        path: &StoragePath,
        handle: Bytes,
        from: DirectoryCookie,
        pages: &mut dyn NfsListingPages,
    ) -> Result<NfsReadEnd, NfsReadFailure> {
        self.reads_started.fetch_add(1, Ordering::SeqCst);
        let _ended = Ended(&self.reads_ended);
        locked(&self.read_with).push((path.as_str().to_owned(), handle.clone()));
        locked(&self.read_from).push(from.cookie);
        let directory = self.named_by(&handle).ok_or_else(stale)?;
        assert_eq!(
            directory,
            path.as_str(),
            "the handle names another directory"
        );
        let children = &self.directories[&directory];
        let cookies = self.cookies.get(&directory).copied().unwrap_or_default();
        let first = match cookies {
            _ if from.cookie == 0 => 0,
            Cookies::Honours | Cookies::Loops => usize::try_from(from.cookie).unwrap_or(usize::MAX),
            Cookies::Restarts => 0,
            Cookies::Rejects => return Err(bad_cookie()),
            Cookies::Forgets => return Ok(NfsReadEnd::Complete),
        };
        let fault = self.take_fault(&directory);
        let per_reply = self.per_reply.max(1);
        let mut start = first.min(children.len());
        loop {
            let end = (start + per_reply).min(children.len());
            if pages.stopping() {
                return Ok(NfsReadEnd::Stopped);
            }
            if let Some(gate) = &self.gate
                && let Ok(permit) = gate.acquire().await
            {
                permit.forget();
            }
            // A reply is a round trip: never a tight loop that starves the other tasks.
            yield_now().await;
            self.replies.fetch_add(1, Ordering::SeqCst);
            for (index, (name, kind)) in children.iter().enumerate().take(end).skip(start) {
                if let Some(fault) = &fault
                    && fault.after == index
                    && !self.fault_after_sight
                {
                    return Err(fault.failure.clone());
                }
                if pages.stopping() {
                    return Ok(NfsReadEnd::Stopped);
                }
                self.read.fetch_add(1, Ordering::SeqCst);
                if !pages.first_sight(cookie_of(index + 1), name.as_bytes()) {
                    continue;
                }
                if let Some(fault) = &fault
                    && fault.after == index
                    && self.fault_after_sight
                {
                    return Err(fault.failure.clone());
                }
                if self.hidden_names.contains(name) {
                    pages.hide();
                    continue;
                }
                if pages.push(self.listed_child(&directory, name, *kind))
                    && !pages.hand_over().await
                {
                    return Ok(NfsReadEnd::Stopped);
                }
            }
            if end == children.len() {
                break;
            }
            let next = if cookies == Cookies::Loops && start > first {
                (first + per_reply).min(children.len())
            } else {
                end
            };
            let cookie = DirectoryCookie {
                cookie: cookie_of(next),
                verifier: VERIFIER,
            };
            if !pages.reached(cookie) {
                return Ok(NfsReadEnd::Repeated);
            }
            start = next;
        }
        match fault {
            Some(fault) if fault.after >= children.len() => Err(fault.failure),
            _ => Ok(NfsReadEnd::Complete),
        }
    }

    async fn forget_directory(&self, _path: &StoragePath) -> Result<(), NfsProtocolFailure> {
        self.forgets.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn read_link(&self, _path: &StoragePath) -> Result<Bytes, NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }

    async fn create_directory(&self, _path: &StoragePath) -> Result<(), NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }

    async fn delete(
        &self,
        _path: &StoragePath,
        _kind: EntryKind,
        expected: Option<&crate::model::ObservedEntry>,
    ) -> Result<(), NfsProtocolFailure> {
        if expected.is_some() {
            return Err(NfsProtocolFailure::new(
                crate::model::FailureClass::Unsupported,
                crate::model::Transience::Permanent,
            ));
        }

        Err(NfsProtocolFailure::protocol())
    }

    async fn rename(
        &self,
        _from: &StoragePath,
        _to: &StoragePath,
    ) -> Result<(), NfsProtocolFailure> {
        Err(NfsProtocolFailure::protocol())
    }
}
