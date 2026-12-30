use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;

use super::listing_fake::MemoryDirectory;
use super::metadata::CifsInlineMetadata;
use super::namespace::{
    CifsDirectory, CifsListedChild, CifsNamespace, CifsNamespaceProtocol, CifsUnspelled,
};
use super::protocol::{CifsRootError, RootProtocol, ensure_root, identity_bytes, root_prefixes};
use super::source::CifsSourceFacts;
use crate::model::{BackendIdentity, BackendKind, EntryKind, FailureClass, StoragePath};
use crate::storage::listing::testing::{Perform as _, Verb, listed};
use crate::storage::{Namespace, SourceDescriptor, StorageRoleFailure};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

const STATUS_OBJECT_NAME_NOT_FOUND: u32 = 0xC000_0034;
const STATUS_OBJECT_NAME_COLLISION: u32 = 0xC000_0035;
const STATUS_DIRECTORY_NOT_EMPTY: u32 = 0xC000_0101;

struct RecordingProtocol {
    calls: Mutex<Vec<String>>,
    fail_status: Option<u32>,
}

impl RecordingProtocol {
    fn new(fail_status: Option<u32>) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            fail_status,
        })
    }

    fn record(&self, call: String) -> smb_domain::Result<()> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
        match self.fail_status {
            Some(status) => Err(smb_domain::Error::UnexpectedMessageStatus(status)),
            None => Ok(()),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl CifsNamespaceProtocol for RecordingProtocol {
    async fn stat(&self, path: &StoragePath) -> smb_domain::Result<CifsSourceFacts> {
        self.record(format!("stat {}", path.as_str()))?;
        Ok(CifsSourceFacts {
            kind: if path.as_str().starts_with("file") {
                EntryKind::File
            } else {
                EntryKind::Directory
            },
            size: 7,
            identity: Bytes::from_static(b"stat-identity"),
            file_id: None,
            maximum_read_chunk: 4,
        })
    }

    async fn open_directory(
        &self,
        path: &StoragePath,
    ) -> smb_domain::Result<Box<dyn CifsDirectory>> {
        self.record(format!("list {}", path.as_str()))?;
        Ok(MemoryDirectory::boxed(Vec::new()))
    }

    async fn create_directory(&self, path: &StoragePath) -> smb_domain::Result<()> {
        self.record(format!("mkdir {}", path.as_str()))
    }

    async fn remove(&self, path: &StoragePath) -> smb_domain::Result<()> {
        self.record(format!("remove {}", path.as_str()))
    }

    async fn rename_entry(&self, from: &StoragePath, to: &StoragePath) -> smb_domain::Result<()> {
        self.record(format!("rename {} -> {}", from.as_str(), to.as_str()))
    }
}

fn namespace(protocol: &Arc<RecordingProtocol>) -> Result<CifsNamespace> {
    Ok(CifsNamespace::new(
        Arc::clone(protocol),
        BackendIdentity::new(BackendKind::Cifs, "cifs-namespace-test")?,
    ))
}

fn path(value: &str) -> Result<StoragePath> {
    Ok(StoragePath::new(value)?)
}

fn class(failure: &StorageRoleFailure) -> FailureClass {
    match failure {
        StorageRoleFailure::Entry(failure) => failure.class(),
        StorageRoleFailure::Session(failure) => failure.class(),
    }
}

fn failure_class<T: std::fmt::Debug>(
    outcome: std::result::Result<T, StorageRoleFailure>,
) -> Result<FailureClass> {
    match outcome {
        Err(failure) => Ok(class(&failure)),
        Ok(result) => Err(format!("expected a failure, got {result:?}").into()),
    }
}

#[tokio::test]
async fn stat_returns_one_descriptor_for_the_requested_path() -> Result {
    let protocol = RecordingProtocol::new(None);
    let entry = namespace(&protocol)?
        .stat(&path("file.bin")?, false)
        .await?;
    let entries = [entry];
    assert_eq!(entries[0].path.as_str(), "file.bin");
    assert_eq!(entries[0].kind, EntryKind::File);
    assert_eq!(entries[0].size, Some(7));
    assert_eq!(protocol.calls(), vec!["stat file.bin"]);
    Ok(())
}

#[tokio::test]
async fn mutating_verbs_complete_and_forward_paths() -> Result {
    let protocol = RecordingProtocol::new(None);
    let namespace = namespace(&protocol)?;
    for request in [
        Verb::CreateDirectory(path("a/b")?),
        Verb::Rename {
            from: path("a/b/x.bin")?,
            to: path("a/b/y.bin")?,
        },
        Verb::Delete(path("a/b/y.bin")?),
        Verb::Delete(path("a/b")?),
    ] {
        namespace.perform(request).await?;
    }
    assert_eq!(
        protocol.calls(),
        vec![
            "mkdir a/b",
            "rename a/b/x.bin -> a/b/y.bin",
            "remove a/b/y.bin",
            "remove a/b",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn read_link_is_a_typed_unsupported_refusal_without_protocol_calls() -> Result {
    let protocol = RecordingProtocol::new(None);
    let outcome = namespace(&protocol)?
        .perform(Verb::ReadLink(path("link")?))
        .await;
    assert_eq!(failure_class(outcome)?, FailureClass::Unsupported);
    assert_eq!(protocol.calls(), [] as [String; 0]);
    Ok(())
}

#[tokio::test]
async fn object_name_not_found_maps_to_not_found_for_stat_and_delete() -> Result {
    let protocol = RecordingProtocol::new(Some(STATUS_OBJECT_NAME_NOT_FOUND));
    let namespace = namespace(&protocol)?;
    for request in [Verb::Stat(path("missing")?), Verb::Delete(path("missing")?)] {
        let outcome = namespace.perform(request).await;
        assert_eq!(failure_class(outcome)?, FailureClass::NotFound);
    }
    Ok(())
}

#[tokio::test]
async fn name_collision_on_create_directory_maps_to_conflict() -> Result {
    let protocol = RecordingProtocol::new(Some(STATUS_OBJECT_NAME_COLLISION));
    let outcome = namespace(&protocol)?
        .perform(Verb::CreateDirectory(path("exists")?))
        .await;
    assert_eq!(failure_class(outcome)?, FailureClass::Conflict);
    Ok(())
}

#[tokio::test]
async fn deleting_a_populated_directory_maps_to_conflict() -> Result {
    let protocol = RecordingProtocol::new(Some(STATUS_DIRECTORY_NOT_EMPTY));
    let outcome = namespace(&protocol)?
        .perform(Verb::Delete(path("populated")?))
        .await;
    assert_eq!(failure_class(outcome)?, FailureClass::Conflict);
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// ensure_root walk over an in-memory share
// ---------------------------------------------------------------------------------------------

struct MemoryShare {
    entries: Mutex<Vec<(String, EntryKind)>>,
    calls: Mutex<Vec<String>>,
    collide_once: Mutex<Option<String>>,
}

impl MemoryShare {
    fn new(existing: &[(&str, EntryKind)]) -> Self {
        Self {
            entries: Mutex::new(
                existing
                    .iter()
                    .map(|(path, kind)| ((*path).to_owned(), *kind))
                    .collect(),
            ),
            calls: Mutex::new(Vec::new()),
            collide_once: Mutex::new(None),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, call: String) {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
    }
}

#[async_trait]
impl RootProtocol for MemoryShare {
    async fn kind(&self, share_path: &str) -> smb_domain::Result<Option<EntryKind>> {
        self.record(format!("kind {share_path}"));
        Ok(self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(path, _)| path == share_path)
            .map(|(_, kind)| *kind))
    }

    async fn create_directory(&self, share_path: &str) -> smb_domain::Result<()> {
        self.record(format!("mkdir {share_path}"));
        let collide = self
            .collide_once
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take_if(|pending| pending == share_path);
        if collide.is_some() {
            // Another client created it first.
            self.entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((share_path.to_owned(), EntryKind::Directory));
            return Err(smb_domain::Error::UnexpectedMessageStatus(
                STATUS_OBJECT_NAME_COLLISION,
            ));
        }
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((share_path.to_owned(), EntryKind::Directory));
        Ok(())
    }
}

#[test]
fn root_prefixes_normalise_separators_and_drop_empty_components() {
    assert_eq!(root_prefixes("a/b/c"), ["a", "a\\b", "a\\b\\c"]);
    assert_eq!(root_prefixes("/a//b\\c/"), ["a", "a\\b", "a\\b\\c"]);
    assert_eq!(root_prefixes(""), [] as [String; 0]);
    assert_eq!(root_prefixes("///"), [] as [String; 0]);
}

#[tokio::test]
async fn ensure_root_costs_one_probe_when_the_root_exists() -> Result {
    let share = MemoryShare::new(&[("a\\b", EntryKind::Directory)]);
    ensure_root(&share, "a/b").await?;
    assert_eq!(share.calls(), ["kind a\\b"]);
    Ok(())
}

#[tokio::test]
async fn ensure_root_creates_only_the_missing_components() -> Result {
    let share = MemoryShare::new(&[("a", EntryKind::Directory)]);
    ensure_root(&share, "a/b/c").await?;
    assert_eq!(
        share.calls(),
        [
            "kind a\\b\\c",
            "kind a",
            "kind a\\b",
            "mkdir a\\b",
            "kind a\\b\\c",
            "mkdir a\\b\\c"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn ensure_root_accepts_a_lost_creation_race() -> Result {
    let share = MemoryShare::new(&[]);
    *share
        .collide_once
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("a".to_owned());
    ensure_root(&share, "a").await?;
    assert_eq!(share.calls(), ["kind a", "kind a", "mkdir a", "kind a"]);
    Ok(())
}

#[tokio::test]
async fn ensure_root_rejects_a_file_in_the_path_without_creating_anything() -> Result {
    let share = MemoryShare::new(&[("a", EntryKind::File)]);
    let Err(error) = ensure_root(&share, "a/b").await else {
        return Err("a file component must be rejected".into());
    };
    assert!(matches!(error, CifsRootError::NotADirectory(ref component) if component == "a"));
    assert!(share.calls().iter().all(|call| !call.starts_with("mkdir")));
    Ok(())
}

#[tokio::test]
async fn ensure_root_with_an_empty_root_is_a_no_op() -> Result {
    let share = MemoryShare::new(&[]);
    ensure_root(&share, "").await?;
    assert_eq!(share.calls(), [] as [String; 0]);
    Ok(())
}

#[test]
fn identity_bytes_track_content_change_and_ignore_directory_length() {
    let base = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let later = base + std::time::Duration::from_secs(1);
    let file = identity_bytes(EntryKind::File, 10, base, base);
    assert_eq!(file, identity_bytes(EntryKind::File, 10, base, base));
    assert_ne!(file, identity_bytes(EntryKind::File, 11, base, base));
    assert_ne!(file, identity_bytes(EntryKind::File, 10, later, base));
    assert_ne!(file, identity_bytes(EntryKind::File, 10, base, later));
    assert_eq!(
        identity_bytes(EntryKind::Directory, 0, base, base),
        identity_bytes(EntryKind::Directory, 4096, base, base),
        "listing reports 0 while a directory handle reports index allocation"
    );
}

/// Listing protocol whose records carry the read-only attribute, as `QUERY_DIRECTORY` does.
struct ListingProtocol {
    entries: Vec<(String, EntryKind, Option<bool>)>,
    /// The entry whose record carries identity bytes too large for any source identity: a child
    /// the listing cannot describe.
    undescribable: Option<&'static str>,
}

#[async_trait]
impl CifsNamespaceProtocol for ListingProtocol {
    async fn stat(&self, _path: &StoragePath) -> smb_domain::Result<CifsSourceFacts> {
        Ok(CifsSourceFacts {
            kind: EntryKind::File,
            size: 7,
            identity: Bytes::from_static(b"stat-identity"),
            file_id: None,
            maximum_read_chunk: 4,
        })
    }

    async fn open_directory(
        &self,
        path: &StoragePath,
    ) -> smb_domain::Result<Box<dyn CifsDirectory>> {
        let stamp = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        self.entries
            .iter()
            .map(|(name, kind, readonly)| {
                // As the SMB protocol reports a name smb-rs decoded lossily.
                if name.contains(char::REPLACEMENT_CHARACTER) {
                    return Ok(Err(CifsUnspelled { name: name.clone() }));
                }
                let child = StoragePath::new(format!("{}/{name}", path.as_str()))
                    .map_err(|_| smb_domain::Error::InvalidArgument("invalid path".into()))?;
                let identity = if self.undescribable == Some(name.as_str()) {
                    Bytes::from(vec![0_u8; 16 * 1024 * 1024 + 1])
                } else {
                    Bytes::from_static(b"listed")
                };
                Ok(Ok((
                    child,
                    CifsInlineMetadata {
                        facts: CifsSourceFacts {
                            kind: *kind,
                            size: 3,
                            identity,
                            file_id: None,
                            maximum_read_chunk: u32::MAX,
                        },
                        accessed: stamp,
                        modified: stamp,
                        changed: stamp,
                        created: stamp,
                        readonly: *readonly,
                        reparse_point: false,
                    },
                )))
            })
            .collect::<smb_domain::Result<Vec<CifsListedChild>>>()
            .map(MemoryDirectory::boxed)
    }

    async fn create_directory(&self, _path: &StoragePath) -> smb_domain::Result<()> {
        Ok(())
    }

    async fn remove(&self, _path: &StoragePath) -> smb_domain::Result<()> {
        Ok(())
    }

    async fn rename_entry(&self, _from: &StoragePath, _to: &StoragePath) -> smb_domain::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn listing_derives_mode_from_the_read_only_attribute_per_entry() -> Result {
    let protocol = Arc::new(ListingProtocol {
        entries: vec![
            ("locked.bin".to_owned(), EntryKind::File, Some(true)),
            ("plain.bin".to_owned(), EntryKind::File, Some(false)),
            ("locked.dir".to_owned(), EntryKind::Directory, Some(true)),
            ("plain.dir".to_owned(), EntryKind::Directory, Some(false)),
            ("unknown.bin".to_owned(), EntryKind::File, None),
        ],
        undescribable: None,
    });
    let namespace = CifsNamespace::new(
        protocol,
        BackendIdentity::new(BackendKind::Cifs, "cifs-readonly-test")?,
    );
    let (entries, failures) = listed(&namespace, &path("dir")?).await?;
    assert!(failures.is_empty(), "{failures:?}");
    let observed: Vec<Option<u32>> = entries.iter().map(SourceDescriptor::inline_mode).collect();
    assert_eq!(
        observed,
        vec![Some(0o444), Some(0o644), Some(0o555), Some(0o755), None,],
        "a record without the attribute stays None instead of claiming the entry is writable"
    );
    Ok(())
}

/// A child that cannot be described is an entry failure at its own path; the listing itself
/// succeeded, so its siblings are still delivered (traversal reports the block `Partial`), and
/// a transfer artifact stays hidden either way.
#[tokio::test]
async fn an_undescribable_child_fails_alone() -> Result {
    let protocol = Arc::new(ListingProtocol {
        entries: vec![
            ("before.bin".to_owned(), EntryKind::File, Some(false)),
            ("bad.bin".to_owned(), EntryKind::File, Some(false)),
            ("after.dir".to_owned(), EntryKind::Directory, Some(false)),
            (".data-mover-x.part".to_owned(), EntryKind::File, None),
            ("lossy\u{FFFD}.bin".to_owned(), EntryKind::File, None),
        ],
        undescribable: Some("bad.bin"),
    });
    let namespace = CifsNamespace::new(
        protocol,
        BackendIdentity::new(BackendKind::Cifs, "cifs-undescribable-test")?,
    );
    let (entries, failures) = listed(&namespace, &path("dir")?).await?;
    let listed: Vec<&str> = entries.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(listed, ["dir/before.bin", "dir/after.dir"]);
    assert_eq!(failures.len(), 2);
    // A name no path can spell is a failure at the directory, carrying the name as sent (P7 C3):
    // never a lossy path that names nothing, and never the whole directory's failure.
    assert_eq!(failures[1].path().as_str(), "dir");
    assert_eq!(failures[1].class(), FailureClass::Unsupported);
    assert!(
        failures[1].diagnostic().contains("lossy"),
        "{}",
        failures[1].diagnostic()
    );
    assert!(failures[1].identity().is_some());
    assert_eq!(failures[0].path().as_str(), "dir/bad.bin");
    assert_eq!(failures[0].class(), FailureClass::Protocol);
    assert!(failures[0].diagnostic().contains("could not describe"));
    assert_eq!(
        failures[0].transience(),
        crate::model::Transience::Permanent
    );
    Ok(())
}

#[tokio::test]
async fn stat_never_claims_permission_bits() -> Result {
    let protocol = RecordingProtocol::new(None);
    let entry = namespace(&protocol)?
        .stat(&path("file.bin")?, false)
        .await?;
    assert_eq!(
        entry.inline_mode(),
        None,
        "a metadata open carries no attribute bits, so stat must not invent permission bits"
    );
    Ok(())
}

/// An in-memory share: `remove` refuses a directory that still has children, as SMB does.
struct TreeProtocol {
    entries: Mutex<std::collections::BTreeMap<String, EntryKind>>,
    /// Entries listed with the reparse-point attribute.
    reparse: Vec<String>,
    /// Entries that disappear on their own just before `remove` reaches them.
    vanishing: Vec<String>,
}

impl TreeProtocol {
    fn new(entries: &[(&str, EntryKind)]) -> Arc<Self> {
        Self::with(entries, &[], &[])
    }

    fn with(entries: &[(&str, EntryKind)], reparse: &[&str], vanishing: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(
                entries
                    .iter()
                    .map(|(path, kind)| ((*path).to_owned(), *kind))
                    .collect(),
            ),
            reparse: reparse.iter().map(|path| (*path).to_owned()).collect(),
            vanishing: vanishing.iter().map(|path| (*path).to_owned()).collect(),
        })
    }

    fn paths(&self) -> Vec<String> {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }

    fn children(&self, parent: &str) -> Vec<(String, EntryKind)> {
        let prefix = if parent.is_empty() {
            String::new()
        } else {
            format!("{parent}/")
        };
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(path, _)| {
                path.strip_prefix(&prefix)
                    .is_some_and(|rest| !rest.is_empty() && !rest.contains('/'))
            })
            .map(|(path, kind)| (path.clone(), *kind))
            .collect()
    }
}

#[async_trait]
impl CifsNamespaceProtocol for TreeProtocol {
    async fn stat(&self, _path: &StoragePath) -> smb_domain::Result<CifsSourceFacts> {
        Err(smb_domain::Error::UnexpectedMessageStatus(
            STATUS_OBJECT_NAME_NOT_FOUND,
        ))
    }

    async fn open_directory(
        &self,
        path: &StoragePath,
    ) -> smb_domain::Result<Box<dyn CifsDirectory>> {
        let stamp = std::time::UNIX_EPOCH;
        self.children(path.as_str())
            .into_iter()
            .map(|(child, kind)| {
                let reparse_point = self.reparse.contains(&child);
                let child = StoragePath::new(child)
                    .map_err(|_| smb_domain::Error::InvalidArgument("invalid path".into()))?;
                Ok((
                    child,
                    CifsInlineMetadata {
                        facts: CifsSourceFacts {
                            kind,
                            size: 0,
                            identity: Bytes::from_static(b"tree"),
                            file_id: None,
                            maximum_read_chunk: u32::MAX,
                        },
                        accessed: stamp,
                        modified: stamp,
                        changed: stamp,
                        created: stamp,
                        readonly: None,
                        reparse_point,
                    },
                ))
            })
            .collect::<smb_domain::Result<Vec<_>>>()
            .map(|listed| MemoryDirectory::boxed(listed.into_iter().map(Ok).collect()))
    }

    async fn create_directory(&self, _path: &StoragePath) -> smb_domain::Result<()> {
        Ok(())
    }

    async fn remove(&self, path: &StoragePath) -> smb_domain::Result<()> {
        if self.vanishing.iter().any(|gone| gone == path.as_str()) {
            self.entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(path.as_str());
            return Err(smb_domain::Error::UnexpectedMessageStatus(
                STATUS_OBJECT_NAME_NOT_FOUND,
            ));
        }
        if !self.children(path.as_str()).is_empty() {
            return Err(smb_domain::Error::UnexpectedMessageStatus(
                STATUS_DIRECTORY_NOT_EMPTY,
            ));
        }
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path.as_str());
        Ok(())
    }

    async fn rename_entry(&self, _from: &StoragePath, _to: &StoragePath) -> smb_domain::Result<()> {
        Ok(())
    }
}

fn tree_namespace(protocol: &Arc<TreeProtocol>) -> Result<CifsNamespace> {
    Ok(CifsNamespace::new(
        Arc::clone(protocol),
        BackendIdentity::new(BackendKind::Cifs, "smb://h/s")?,
    ))
}

/// ADR-0006 C3b: artifacts are hidden from `List` and unaddressable by any verb.
#[tokio::test]
async fn artifacts_are_hidden_from_listing_and_refused_by_every_verb() -> Result {
    let protocol = TreeProtocol::new(&[
        ("dir", EntryKind::Directory),
        ("dir/a.txt", EntryKind::File),
        ("dir/.data-mover-0123.stage", EntryKind::File),
        ("dir/.data-mover-staging", EntryKind::Directory),
    ]);
    let namespace = tree_namespace(&protocol)?;
    let (entries, failures) = listed(&namespace, &path("dir")?).await?;
    assert!(failures.is_empty(), "{failures:?}");
    let names = entries
        .iter()
        .map(|entry| entry.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["dir/a.txt"]);
    for request in [
        Verb::Stat(path("dir/.data-mover-0123.stage")?),
        Verb::Delete(path("dir/.data-mover-0123.stage")?),
        Verb::List(path("dir/.data-mover-staging")?),
        Verb::Rename {
            from: path("dir/a.txt")?,
            to: path("dir/.data-mover-x.stage")?,
        },
    ] {
        assert_eq!(
            failure_class(namespace.perform(request).await)?,
            FailureClass::InvalidInput
        );
    }
    assert_eq!(protocol.paths().len(), 4, "a refused verb touches nothing");
    Ok(())
}

/// A directory only artifacts keep non-empty is emptied of them and deleted; one with a visible
/// entry keeps the conflict and every artifact beside it.
#[tokio::test]
async fn deleting_a_directory_sweeps_only_artifact_only_contents() -> Result {
    let protocol = TreeProtocol::new(&[
        ("gone", EntryKind::Directory),
        ("gone/.data-mover-0123.stage", EntryKind::File),
        ("gone/.data-mover-staging", EntryKind::Directory),
        ("gone/.data-mover-staging/old", EntryKind::Directory),
        ("gone/.data-mover-staging/old/part", EntryKind::File),
        ("kept", EntryKind::Directory),
        ("kept/visible.txt", EntryKind::File),
        ("kept/.data-mover-0123.stage", EntryKind::File),
    ]);
    let namespace = tree_namespace(&protocol)?;
    namespace.perform(Verb::Delete(path("gone")?)).await?;
    assert_eq!(
        failure_class(namespace.perform(Verb::Delete(path("kept")?)).await)?,
        FailureClass::Conflict
    );
    assert_eq!(
        protocol.paths(),
        vec!["kept", "kept/.data-mover-0123.stage", "kept/visible.txt"]
    );
    Ok(())
}

/// A link or junction among the artifacts is never descended into: the delete keeps its conflict
/// and removes nothing, at the top level or deeper.
#[tokio::test]
async fn a_reparse_point_among_artifacts_stops_the_sweep() -> Result {
    for reparse in ["dir/.data-mover-link", "dir/.data-mover-staging/inner"] {
        let entries = [
            ("dir", EntryKind::Directory),
            ("dir/.data-mover-0123.stage", EntryKind::File),
            ("dir/.data-mover-link", EntryKind::Directory),
            ("dir/.data-mover-staging", EntryKind::Directory),
            ("dir/.data-mover-staging/inner", EntryKind::Directory),
        ];
        let protocol = TreeProtocol::with(&entries, &[reparse], &[]);
        let outcome = tree_namespace(&protocol)?
            .perform(Verb::Delete(path("dir")?))
            .await;
        assert_eq!(failure_class(outcome)?, FailureClass::Conflict, "{reparse}");
        assert_eq!(
            protocol.paths().len(),
            entries.len(),
            "{reparse}: nothing removed"
        );
    }
    Ok(())
}

/// A stage that disappears mid-sweep (its writer published) does not fail the delete, and the
/// final remove still decides: the directory really is gone.
#[tokio::test]
async fn an_artifact_vanishing_mid_sweep_is_not_an_error() -> Result {
    let protocol = TreeProtocol::with(
        &[
            ("dir", EntryKind::Directory),
            ("dir/.data-mover-0123.stage", EntryKind::File),
            ("dir/.data-mover-0123.stage.checkpoint", EntryKind::File),
        ],
        &[],
        &["dir/.data-mover-0123.stage"],
    );
    tree_namespace(&protocol)?
        .perform(Verb::Delete(path("dir")?))
        .await?;
    assert_eq!(protocol.paths(), [] as [String; 0]);
    Ok(())
}
