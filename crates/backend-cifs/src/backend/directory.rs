//! An open smb-rs directory handle as the listing reads it (P7 C9).

use std::time::SystemTime;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt as _, TryStreamExt as _, future};

use super::metadata::CifsInlineMetadata;
use super::namespace::{CifsDirectory, CifsListedChild, CifsUnspelled};
use super::protocol::{close_directory, identity_bytes};
use super::source::CifsSourceFacts;
use crate::model::{EntryKind, StoragePath};

/// One open directory, with the path it was opened at (its children are spelled under it) and
/// whether this session's identities use file ids.
pub(super) struct DomainDirectory {
    directory: smb_domain::Directory,
    path: StoragePath,
    use_file_ids: bool,
}

/// Facts carried by one `QUERY_DIRECTORY` record, kept separate from `smb_domain::DirectoryEntry`
/// so the timestamp mapping is directly testable without a live SMB connection.
struct ListingFacts {
    kind: EntryKind,
    size: u64,
    accessed: SystemTime,
    modified: SystemTime,
    changed: SystemTime,
    created: SystemTime,
    readonly: bool,
    reparse_point: bool,
    file_id: Option<u64>,
}

impl ListingFacts {
    fn inline_metadata(self, use_file_ids: bool) -> CifsInlineMetadata {
        CifsInlineMetadata {
            facts: CifsSourceFacts {
                kind: self.kind,
                size: self.size,
                identity: identity_bytes(self.kind, self.size, self.modified, self.changed),
                file_id: self.file_id.filter(|_| use_file_ids),
                maximum_read_chunk: u32::MAX,
            },
            accessed: self.accessed,
            modified: self.modified,
            changed: self.changed,
            created: self.created,
            readonly: Some(self.readonly),
            reparse_point: self.reparse_point,
        }
    }
}

impl DomainDirectory {
    pub(super) const fn new(
        directory: smb_domain::Directory,
        path: StoragePath,
        use_file_ids: bool,
    ) -> Self {
        Self {
            directory,
            path,
            use_file_ids,
        }
    }

    /// One `QUERY_DIRECTORY` record as a listed child.
    fn listed(&self, entry: &smb_domain::DirectoryEntry) -> CifsListedChild {
        let child = CifsUnspelled::spell(&self.path, entry.name())?;
        // Reparse points stay `File`: the facade cannot read link targets, and `Symlink` would
        // route traversal into an unsupported `ReadLink`.
        let kind = if entry.is_directory() {
            EntryKind::Directory
        } else {
            EntryKind::File
        };
        Ok((
            child,
            ListingFacts {
                kind,
                size: entry.len(),
                accessed: entry.accessed(),
                modified: entry.written(),
                changed: entry.changed(),
                created: entry.created(),
                readonly: entry.is_readonly(),
                reparse_point: entry.is_reparse_point(),
                file_id: entry.file_id(),
            }
            .inline_metadata(self.use_file_ids),
        ))
    }
}

#[async_trait]
impl CifsDirectory for DomainDirectory {
    fn entries(&self) -> BoxStream<'_, smb_domain::Result<CifsListedChild>> {
        self.directory
            .entries("*")
            .try_filter(|entry| future::ready(!matches!(entry.name(), "." | "..")))
            .map_ok(|entry| self.listed(&entry))
            .boxed()
    }

    async fn close(self: Box<Self>) -> smb_domain::Result<()> {
        close_directory(self.directory).await
    }
}

#[cfg(test)]
mod tests {
    // `smb_domain::DirectoryEntry` has private fields and no public constructor, so the
    // `entry.changed()` -> `ListingFacts.changed` wiring in `DomainDirectory::listed` needs
    // verification by a real-device CIFS contract test rather than by a unit fixture.
    use super::super::metadata::{inline_timestamps, timestamp};
    use super::*;

    #[test]
    fn change_time_is_kept_distinct_from_creation_time_in_listing() {
        let stamp = |secs| std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs);
        let accessed = stamp(1_700_000_100);
        let modified = stamp(1_700_000_200);
        let changed = stamp(1_700_000_300);
        let created = stamp(1_700_000_000);
        let inline = ListingFacts {
            kind: EntryKind::File,
            size: 42,
            accessed,
            modified,
            changed,
            created,
            readonly: true,
            reparse_point: false,
            file_id: Some(7),
        }
        .inline_metadata(true);

        assert_eq!(inline.accessed, accessed);
        assert_eq!(inline.modified, modified);
        assert_eq!(inline.changed, changed);
        assert_eq!(inline.created, created);
        assert_ne!(inline.changed, inline.created);
        assert_eq!(
            inline.facts.identity,
            identity_bytes(EntryKind::File, 42, modified, changed)
        );
        assert_eq!(inline.facts.file_id, Some(7));
        assert_eq!(inline.readonly, Some(true));

        let times = inline_timestamps(&inline);
        assert_eq!(times.accessed, timestamp(accessed));
        assert_eq!(times.modified, timestamp(modified));
        assert_eq!(times.changed, timestamp(changed));
        assert_eq!(times.created, timestamp(created));
        assert_ne!(times.changed, times.created);
    }
}
