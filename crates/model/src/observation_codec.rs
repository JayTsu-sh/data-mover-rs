//! The entry snapshot codec: `ObservedEntry` to and from its opaque, versioned bytes.
//!
//! **One format** (the first-version policy in `AGENTS.md`, ADR-0008): a snapshot starts with
//! the magic `DMES` and a version byte, and only the current
//! version is read — any other is `UnsupportedVersion`, never misread. **Any** change to the
//! layout, even one added field, bumps [`VERSION`] and the golden bytes of
//! `snapshot_format_tests`, so old and new bytes never share a version number.
//!
//! ```text
//! "DMES" | version u8 | backend kind u8 | path | kind u8 | symlink target | size | modified |
//! identity strength u8 | endpoint fingerprint [4] | identity bytes | 2 | metadata |
//! backend facts | history section (history_codec) | rename evidence | permissions | marker section |
//! identity key [32]
//! ```
//! The marker section is `0`, or `1` followed by one leaf entry in this same format. A leaf's
//! marker section must be `0`: decoding never recurses. Its path, kind, size and backend must
//! satisfy [`ObservedEntry::with_directory_marker_object`].
//!
//! The backend identity is not stored — every entry of one scan shares it, and the caller supplies
//! it when decoding; the 4-byte endpoint fingerprint tells a wrong endpoint from a corrupted key.

use bytes::Bytes;

use super::history_codec;
use super::{
    BackendIdentity, BackendKind, EntryIdentityKey, EntryKind, EntrySnapshot, IdentityStrength,
    MAX_MODEL_FIELD_BYTES, MetadataObservations, ObservedEntry, PrivateBackendEntryFacts,
    SnapshotDecodeError, SourceIdentity, StoragePath, StorageTimestamp, SymlinkTarget,
    SymlinkTargetEncoding, VersionRecord,
};
use crate::model::metadata_observation;
use crate::model::{HistoryOrder, RenameEvidence, RenameScheme, SpecialFileKind, TimePrecision};

const MAGIC: &[u8; 4] = b"DMES";
/// The current format: v12 adds the POSIX change time (`changed`) to the timestamp record; v11
/// retains backend-confirmed permissions independently of numeric ownership.
/// Bump on **any** layout change and update the golden bytes.
pub(super) const VERSION: u8 = 12;

impl PrivateBackendEntryFacts {
    fn encode(&self, output: &mut Vec<u8>) {
        let (tag, bytes) = match self {
            Self::None => (0, &[][..]),
            Self::Local(bytes) => (1, bytes.as_ref()),
            Self::Nfs(bytes) => (2, bytes.as_ref()),
            Self::Cifs(bytes) => (3, bytes.as_ref()),
            Self::S3(bytes) => (4, bytes.as_ref()),
            Self::Hdfs(bytes) => (5, bytes.as_ref()),
        };
        output.push(tag);
        put_bytes(output, bytes);
    }
}

impl ObservedEntry {
    pub(super) fn encode(&self) -> EntrySnapshot {
        let mut output = Vec::new();
        self.encode_fields(&mut output, None);
        match self.marker.as_deref() {
            Some(marker) => {
                output.push(1);
                marker.encode_fields(&mut output, None);
                output.push(0); // A marker is a leaf, never another container.
                output.extend_from_slice(marker.identity_key.as_bytes());
            }
            None => output.push(0),
        }
        output.extend_from_slice(self.identity_key.as_bytes());
        EntrySnapshot(output)
    }

    pub(super) fn encode_version(
        &self,
        record: &VersionRecord,
        order: HistoryOrder,
    ) -> EntrySnapshot {
        let mut output = Vec::new();
        self.encode_fields(&mut output, Some((record, order)));
        output.push(0);
        output.extend_from_slice(record.identity().identity_key().as_bytes());
        EntrySnapshot(output)
    }

    /// Fields shared by an outer entry and its nonrecursive marker leaf, before their marker
    /// tag and identity key.
    fn encode_fields(
        &self,
        output: &mut Vec<u8>,
        selected: Option<(&VersionRecord, HistoryOrder)>,
    ) {
        let identity = selected.map_or(&self.source_identity, |(record, _)| record.identity());
        let empty_metadata = MetadataObservations::default();
        let metadata = selected.map_or(&self.metadata, |(record, _)| {
            record.metadata().unwrap_or(&empty_metadata)
        });
        output.extend_from_slice(MAGIC);
        output.push(VERSION);
        output.push(backend_tag(self.backend_kind));
        put_bytes(output, self.path.as_str().as_bytes());
        encode_kind(output, self.kind);
        match &self.symlink_target {
            Some(target) => {
                output.push(1);
                output.push(match target.encoding() {
                    SymlinkTargetEncoding::UnixBytes => 0,
                    SymlinkTargetEncoding::WindowsWide => 1,
                });
                put_bytes(output, target.as_bytes());
            }
            None => output.push(0),
        }
        encode_size(
            output,
            selected.map_or(self.size, |(record, _)| record.size()),
        );
        encode_time(
            output,
            selected.map_or(self.modified, |(record, _)| record.modified()),
        );
        output.push(identity.strength.tag());
        output.extend_from_slice(&endpoint_fingerprint(&identity.backend));
        put_bytes(output, identity.stable_bytes.as_slice());
        output.push(2);
        metadata_observation::encode(metadata, output);
        if let Some((record, order)) = selected {
            PrivateBackendEntryFacts::None.encode(output);
            history_codec::encode_single(output, record, order);
            output.push(0);
            encode_permissions(output, None);
            return;
        }
        self.backend_fact.encode(output);
        history_codec::encode(output, self.history.as_deref());
        match self.rename_evidence {
            Some(evidence) => {
                output.push(evidence.scheme().tag());
                output.extend_from_slice(evidence.as_bytes());
            }
            None => output.push(0),
        }
        encode_permissions(output, self.permissions.as_deref());
    }
}

pub(crate) struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}
impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }
    fn take(&mut self, len: usize) -> Result<&'a [u8], SnapshotDecodeError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or(SnapshotDecodeError::FieldTooLarge)?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or(SnapshotDecodeError::Truncated)?;
        self.offset = end;
        Ok(value)
    }
    pub(crate) fn byte(&mut self) -> Result<u8, SnapshotDecodeError> {
        Ok(self.take(1)?[0])
    }
    pub(crate) fn u32(&mut self) -> Result<u32, SnapshotDecodeError> {
        let mut value = [0; 4];
        value.copy_from_slice(self.take(4)?);
        Ok(u32::from_le_bytes(value))
    }
    pub(crate) fn u64(&mut self) -> Result<u64, SnapshotDecodeError> {
        let mut value = [0; 8];
        value.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(value))
    }
    pub(crate) fn bytes(&mut self) -> Result<&'a [u8], SnapshotDecodeError> {
        let len = self.u32()? as usize;
        if len > MAX_MODEL_FIELD_BYTES {
            return Err(SnapshotDecodeError::FieldTooLarge);
        }
        self.take(len)
    }
}

pub(super) fn decode_snapshot(
    bytes: &[u8],
    backend: &BackendIdentity,
) -> Result<ObservedEntry, SnapshotDecodeError> {
    let mut cursor = Cursor::new(bytes);
    let mut entry = decode_fields(&mut cursor, backend)?;
    let marker = match cursor.byte()? {
        0 => None,
        1 => Some(Box::new(decode_marker_leaf(&mut cursor, backend)?)),
        _ => return Err(SnapshotDecodeError::Malformed),
    };
    entry.identity_key = decode_identity_key(&mut cursor, &entry.source_identity)?;
    if cursor.offset != bytes.len() {
        return Err(SnapshotDecodeError::TrailingData);
    }
    entry
        .with_directory_marker_object(marker)
        .map_err(|_| SnapshotDecodeError::Malformed)
}

/// Reads only a leaf: a nested marker tag fails before any nested entry is decoded.
fn decode_marker_leaf(
    cursor: &mut Cursor<'_>,
    backend: &BackendIdentity,
) -> Result<ObservedEntry, SnapshotDecodeError> {
    let mut marker = decode_fields(cursor, backend)?;
    if cursor.byte()? != 0 {
        return Err(SnapshotDecodeError::Malformed);
    }
    marker.identity_key = decode_identity_key(cursor, &marker.source_identity)?;
    Ok(marker)
}

fn decode_fields(
    cursor: &mut Cursor<'_>,
    backend: &BackendIdentity,
) -> Result<ObservedEntry, SnapshotDecodeError> {
    if cursor.take(4)? != MAGIC {
        return Err(SnapshotDecodeError::InvalidMagic);
    }
    if cursor.byte()? != VERSION {
        return Err(SnapshotDecodeError::UnsupportedVersion);
    }
    let backend_kind = backend_from_tag(cursor.byte()?).ok_or(SnapshotDecodeError::Malformed)?;
    let path = std::str::from_utf8(cursor.bytes()?).map_err(|_| SnapshotDecodeError::Malformed)?;
    let path = StoragePath::new(path).map_err(|_| SnapshotDecodeError::Malformed)?;
    let kind = decode_kind(cursor)?;
    let symlink_target = decode_symlink_target(cursor, kind)?;
    let size = decode_size(cursor)?;
    let modified = decode_time(cursor)?;
    let source_identity = decode_source_identity(cursor, backend_kind, backend)?;
    let schema_version = cursor.byte()?;
    if schema_version != 2 {
        return Err(SnapshotDecodeError::Malformed);
    }
    let metadata = metadata_observation::decode(cursor)?;
    let backend_fact = decode_facts(cursor, backend_kind)?;
    let history = history_codec::decode(cursor, backend)?;
    let rename_evidence = decode_rename_evidence(cursor)?;
    let permissions = decode_permissions(cursor)?;
    Ok(ObservedEntry {
        identity_key: source_identity.identity_key(),
        backend_kind,
        path,
        kind,
        size,
        modified,
        symlink_target,
        source_identity,
        rename_evidence,
        metadata,
        permissions,
        backend_fact,
        history,
        marker: None,
    })
}

fn decode_rename_evidence(
    cursor: &mut Cursor<'_>,
) -> Result<Option<RenameEvidence>, SnapshotDecodeError> {
    let tag = cursor.byte()?;
    if tag == 0 {
        return Ok(None);
    }
    let scheme = RenameScheme::from_tag(tag).ok_or(SnapshotDecodeError::Malformed)?;
    let mut bytes = [0; 16];
    bytes.copy_from_slice(cursor.take(16)?);
    Ok(Some(RenameEvidence::from_encoded(scheme, bytes)))
}

/// The stored identity key must match the key `source_identity` derives. The caller checks
/// framing: a leaf ends here, while the outer entry must also exhaust the input.
fn decode_identity_key(
    cursor: &mut Cursor<'_>,
    source_identity: &SourceIdentity,
) -> Result<EntryIdentityKey, SnapshotDecodeError> {
    let mut encoded_key = [0; 32];
    encoded_key.copy_from_slice(cursor.take(32)?);
    let identity_key = source_identity.identity_key();
    if encoded_key != *identity_key.as_bytes() {
        return Err(SnapshotDecodeError::IdentityMismatch);
    }
    Ok(identity_key)
}

/// The source identity of a snapshot: strength, the caller's backend (checked by kind and endpoint
/// fingerprint), and stable bytes.
fn decode_source_identity(
    cursor: &mut Cursor<'_>,
    backend_kind: BackendKind,
    backend: &BackendIdentity,
) -> Result<SourceIdentity, SnapshotDecodeError> {
    let strength =
        IdentityStrength::from_tag(cursor.byte()?).ok_or(SnapshotDecodeError::Malformed)?;
    if backend.kind() != backend_kind || cursor.take(4)? != endpoint_fingerprint(backend) {
        return Err(SnapshotDecodeError::BackendMismatch);
    }
    SourceIdentity::new(backend.clone(), strength, cursor.bytes()?)
        .map_err(|_| SnapshotDecodeError::Malformed)
}

/// Four bytes of the endpoint's hash: enough to tell a wrong endpoint from a corrupted key, which
/// the 32-byte identity key check then decides for the rest (a wrong endpoint sharing the four
/// bytes, 1 in 2^32, is reported as `IdentityMismatch`).
fn endpoint_fingerprint(backend: &BackendIdentity) -> [u8; 4] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"data-mover/endpoint-fingerprint/v1\0");
    hasher.update(backend.stable_id().as_bytes());
    let hash = hasher.finalize();
    let mut fingerprint = [0; 4];
    fingerprint.copy_from_slice(&hash.as_bytes()[..4]);
    fingerprint
}

fn decode_symlink_target(
    cursor: &mut Cursor<'_>,
    kind: EntryKind,
) -> Result<Option<SymlinkTarget>, SnapshotDecodeError> {
    match cursor.byte()? {
        0 if kind != EntryKind::Symlink => Ok(None),
        1 if kind == EntryKind::Symlink => {
            let encoding = match cursor.byte()? {
                0 => SymlinkTargetEncoding::UnixBytes,
                1 => SymlinkTargetEncoding::WindowsWide,
                _ => return Err(SnapshotDecodeError::Malformed),
            };
            SymlinkTarget::new(encoding, cursor.bytes()?.to_vec())
                .map(Some)
                .map_err(|_| SnapshotDecodeError::Malformed)
        }
        _ => Err(SnapshotDecodeError::Malformed),
    }
}

pub(crate) fn put_bytes(output: &mut Vec<u8>, bytes: &[u8]) {
    let Ok(len) = u32::try_from(bytes.len()) else {
        unreachable!("model field invariant limits encoded lengths");
    };
    output.extend_from_slice(&len.to_le_bytes());
    output.extend_from_slice(bytes);
}
pub(super) const fn backend_tag(kind: BackendKind) -> u8 {
    match kind {
        BackendKind::Local => 0,
        BackendKind::Nfs => 1,
        BackendKind::Cifs => 2,
        BackendKind::S3 => 3,
        BackendKind::Hdfs => 4,
    }
}
const fn backend_from_tag(tag: u8) -> Option<BackendKind> {
    match tag {
        0 => Some(BackendKind::Local),
        1 => Some(BackendKind::Nfs),
        2 => Some(BackendKind::Cifs),
        3 => Some(BackendKind::S3),
        4 => Some(BackendKind::Hdfs),
        _ => None,
    }
}
fn encode_kind(output: &mut Vec<u8>, kind: EntryKind) {
    let tag = match kind {
        EntryKind::File => 0,
        EntryKind::Directory => 1,
        EntryKind::Symlink => 2,
        EntryKind::Special(SpecialFileKind::BlockDevice) => 3,
        EntryKind::Special(SpecialFileKind::CharacterDevice) => 4,
        EntryKind::Special(SpecialFileKind::Fifo) => 5,
        EntryKind::Special(SpecialFileKind::Socket) => 6,
    };
    output.push(tag);
}
fn decode_kind(cursor: &mut Cursor<'_>) -> Result<EntryKind, SnapshotDecodeError> {
    match cursor.byte()? {
        0 => Ok(EntryKind::File),
        1 => Ok(EntryKind::Directory),
        2 => Ok(EntryKind::Symlink),
        3 => Ok(EntryKind::Special(SpecialFileKind::BlockDevice)),
        4 => Ok(EntryKind::Special(SpecialFileKind::CharacterDevice)),
        5 => Ok(EntryKind::Special(SpecialFileKind::Fifo)),
        6 => Ok(EntryKind::Special(SpecialFileKind::Socket)),
        _ => Err(SnapshotDecodeError::Malformed),
    }
}
fn encode_size(output: &mut Vec<u8>, size: Option<u64>) {
    match size {
        Some(value) => {
            output.push(1);
            output.extend_from_slice(&value.to_le_bytes());
        }
        None => output.push(0),
    }
}
fn decode_size(cursor: &mut Cursor<'_>) -> Result<Option<u64>, SnapshotDecodeError> {
    match cursor.byte()? {
        0 => Ok(None),
        1 => {
            let mut value = [0; 8];
            value.copy_from_slice(cursor.take(8)?);
            Ok(Some(u64::from_le_bytes(value)))
        }
        _ => Err(SnapshotDecodeError::Malformed),
    }
}
pub(crate) fn encode_time(output: &mut Vec<u8>, time: Option<StorageTimestamp>) {
    match time {
        Some(value) => {
            output.push(1);
            output.extend_from_slice(&value.unix_nanos().to_le_bytes());
            output.push(match value.precision() {
                TimePrecision::Seconds => 0,
                TimePrecision::Milliseconds => 1,
                TimePrecision::Microseconds => 2,
                TimePrecision::Nanoseconds => 3,
                TimePrecision::HundredNanoseconds => 4,
            });
        }
        None => output.push(0),
    }
}
pub(crate) fn decode_time(
    cursor: &mut Cursor<'_>,
) -> Result<Option<StorageTimestamp>, SnapshotDecodeError> {
    match cursor.byte()? {
        0 => Ok(None),
        1 => {
            let mut value = [0; 16];
            value.copy_from_slice(cursor.take(16)?);
            let precision = match cursor.byte()? {
                0 => TimePrecision::Seconds,
                1 => TimePrecision::Milliseconds,
                2 => TimePrecision::Microseconds,
                3 => TimePrecision::Nanoseconds,
                4 => TimePrecision::HundredNanoseconds,
                _ => return Err(SnapshotDecodeError::Malformed),
            };
            StorageTimestamp::new(i128::from_le_bytes(value), precision)
                .map(Some)
                .map_err(|_| SnapshotDecodeError::Malformed)
        }
        _ => Err(SnapshotDecodeError::Malformed),
    }
}
fn decode_facts(
    cursor: &mut Cursor<'_>,
    kind: BackendKind,
) -> Result<PrivateBackendEntryFacts, SnapshotDecodeError> {
    let tag = cursor.byte()?;
    let bytes = Bytes::copy_from_slice(cursor.bytes()?);
    match (tag, kind) {
        (0, _) if bytes.is_empty() => Ok(PrivateBackendEntryFacts::None),
        (1, BackendKind::Local) => Ok(PrivateBackendEntryFacts::Local(bytes)),
        (2, BackendKind::Nfs) => Ok(PrivateBackendEntryFacts::Nfs(bytes)),
        (3, BackendKind::Cifs) => Ok(PrivateBackendEntryFacts::Cifs(bytes)),
        (4, BackendKind::S3) => Ok(PrivateBackendEntryFacts::S3(bytes)),
        (5, BackendKind::Hdfs) => Ok(PrivateBackendEntryFacts::Hdfs(bytes)),
        _ => Err(SnapshotDecodeError::Malformed),
    }
}

fn encode_permissions(output: &mut Vec<u8>, facts: Option<&crate::PermissionFacts>) {
    let Some(facts) = facts else {
        output.push(0);
        return;
    };
    output.push(1);
    for principal in [&facts.owner, &facts.group] {
        match principal {
            None => output.push(0),
            Some(crate::PrincipalIdentity::Numeric(id)) => {
                output.push(1);
                output.extend_from_slice(&id.to_le_bytes());
            }
            Some(crate::PrincipalIdentity::Named(name)) => {
                output.push(2);
                put_bytes(output, name.as_bytes());
            }
        }
    }
    match facts.mode {
        None => output.push(0),
        Some(mode) => {
            output.push(1);
            output.extend_from_slice(&mode.to_le_bytes());
        }
    }
}
fn decode_permissions(
    cursor: &mut Cursor<'_>,
) -> Result<Option<Box<crate::PermissionFacts>>, SnapshotDecodeError> {
    fn principal(
        cursor: &mut Cursor<'_>,
    ) -> Result<Option<crate::PrincipalIdentity>, SnapshotDecodeError> {
        Ok(match cursor.byte()? {
            0 => None,
            1 => Some(crate::PrincipalIdentity::Numeric(cursor.u32()?)),
            2 => Some(crate::PrincipalIdentity::Named(
                std::str::from_utf8(cursor.bytes()?)
                    .map_err(|_| SnapshotDecodeError::Malformed)?
                    .to_owned(),
            )),
            _ => return Err(SnapshotDecodeError::Malformed),
        })
    }
    match cursor.byte()? {
        0 => return Ok(None),
        1 => {}
        _ => return Err(SnapshotDecodeError::Malformed),
    }
    let owner = principal(cursor)?;
    let group = principal(cursor)?;
    let mode = match cursor.byte()? {
        0 => None,
        1 => Some(cursor.u32()?),
        _ => return Err(SnapshotDecodeError::Malformed),
    };
    let facts = crate::PermissionFacts { owner, group, mode };
    facts
        .validate()
        .map_err(|_| SnapshotDecodeError::Malformed)?;
    Ok(Some(Box::new(facts)))
}
