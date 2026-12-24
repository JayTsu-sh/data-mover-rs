//! `NFSv3` loopback fixture exercising mount, attachment, and stale-handle recovery.
#![allow(clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{error::Error, io};

use bytes::{Buf, BufMut, Bytes};
use futures::TryStreamExt;
use nfs_rs::{Nfs3ErrorCode, NfsError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use super::{GLOBAL_CACHE, NFSStorage, classify_role_error, create_nfs_role_storage};
use crate::model::{
    EntryKind, FailureClass, IdentityStrength, MetadataObservation, MetadataObservations,
    MetadataProvenance, ObservedEntry, SourceIdentity, SourceVersion, StoragePath,
    StorageTimestamp, TimePrecision, TimestampMetadata, Transience,
};
use crate::storage::{ListRequest, PurgeOutcome, ReadRequest, StorageRoleFailure};

const NFS_PROGRAM: u32 = 100_003;
const MOUNT_PROGRAM: u32 = 100_005;
const ACL_PROGRAM: u32 = 100_227;
const EXPORT: &[u8] = b"export";
const ORIGINAL: &[u8] = b"original";
const REPLACEMENT: &[u8] = b"replacement";
const NESTED: &[u8] = b"nested-parent";
const LINKED_FILE: &[u8] = b"linked-file";
const GBK_ROOT: &[u8] = b"\xd7\xca\xc1\xcf"; // 资料
const GBK_FILE: &[u8] = b"\xb2\xe2\xca\xd4"; // 测试
const INVALID_NAME: &[u8] = b"bad\xffname";

#[derive(Clone, Copy)]
enum RootReply {
    Same,
    Replaced,
    Missing,
}

struct Server {
    next_root: RootReply,
    stale_leaf: AtomicBool,
    lookups: Mutex<Vec<(Bytes, Bytes)>>,
    removals: Mutex<Vec<(Bytes, Bytes)>>,
}

async fn start_server(next_root: RootReply) -> (String, Arc<Server>, JoinHandle<io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = Arc::new(Server {
        next_root,
        stale_leaf: AtomicBool::new(true),
        lookups: Mutex::new(Vec::new()),
        removals: Mutex::new(Vec::new()),
    });
    let serving = Arc::clone(&server);
    let task = tokio::spawn(async move { serving.serve(listener).await });
    let url = format!(
        "nfs://127.0.0.1:{port}/export:configured?version=3&mountport={port}&noresvport=true"
    );
    (url, server, task)
}

fn opaque(output: &mut Vec<u8>, value: &[u8]) {
    output.put_u32(u32::try_from(value.len()).unwrap());
    output.extend_from_slice(value);
    output.resize(output.len().next_multiple_of(4), 0);
}

fn take_opaque(input: &mut Bytes) -> Bytes {
    let length = input.get_u32() as usize;
    input.split_to(length.next_multiple_of(4)).slice(..length)
}

fn lookup_ok(handle: &[u8], file_type: u32) -> Vec<u8> {
    let mut payload = 0u32.to_be_bytes().to_vec();
    opaque(&mut payload, handle);
    payload.put_u32(1); // Object attributes.
    payload.put_u32(file_type);
    payload.extend_from_slice(&[0; 80]); // Remaining fattr3 fields.
    payload.put_u32(0); // Parent attributes are optional.
    payload
}

fn lookup_error(status: u32) -> Vec<u8> {
    let mut payload = status.to_be_bytes().to_vec();
    payload.put_u32(0);
    payload
}

impl Server {
    fn lookup(&self, mut args: Bytes) -> Vec<u8> {
        let parent = take_opaque(&mut args);
        let name = take_opaque(&mut args);
        assert!(args.is_empty());
        let mut lookups = self.lookups.lock().unwrap();
        lookups.push((parent.clone(), name.clone()));
        match (parent.as_ref(), name.as_ref()) {
            (EXPORT, b"configured" | GBK_ROOT) => match self.next_root {
                _ if lookups.len() == 1 => lookup_ok(ORIGINAL, 2),
                RootReply::Same => lookup_ok(ORIGINAL, 2),
                RootReply::Replaced => lookup_ok(REPLACEMENT, 2),
                RootReply::Missing => lookup_error(2), // NFS3ERR_NOENT.
            },
            (ORIGINAL, b"leaf") if self.stale_leaf.swap(false, Ordering::AcqRel) => {
                lookup_error(70) // NFS3ERR_STALE.
            }
            (ORIGINAL, b"leaf") => lookup_ok(b"leaf", 1),
            (REPLACEMENT, b"leaf") => lookup_ok(b"unrelated-leaf", 1),
            (ORIGINAL, b"nested") => {
                let mut payload = 0u32.to_be_bytes().to_vec();
                opaque(&mut payload, NESTED);
                payload.extend_from_slice(&[0; 8]); // No object or parent attributes.
                payload
            }
            (ORIGINAL, GBK_FILE) | (ORIGINAL | REPLACEMENT | NESTED, b"purge") => {
                lookup_ok(LINKED_FILE, 1)
            }
            (ORIGINAL, b"absent") => lookup_error(2),
            (ORIGINAL, b"denied") => lookup_error(13), // NFS3ERR_ACCES.
            _ => panic!("unexpected LOOKUP {parent:?}/{name:?}"),
        }
    }

    async fn serve(&self, listener: TcpListener) -> io::Result<()> {
        let (mut stream, _) = listener.accept().await?;
        loop {
            let marker = stream.read_u32().await?;
            assert_eq!(marker >> 31, 1);
            let length = (marker & 0x7fff_ffff) as usize;
            assert!((24..=4096).contains(&length));
            let mut record = vec![0; length];
            stream.read_exact(&mut record).await?;
            let mut request = Bytes::from(record);
            let xid = request.get_u32();
            assert_eq!(request.get_u32(), 0); // CALL.
            assert_eq!(request.get_u32(), 2); // ONC RPC version.
            let program = request.get_u32();
            assert_eq!(request.get_u32(), 3); // Program version.
            let procedure = request.get_u32();
            for _ in 0..2 {
                request.advance(4); // Auth flavor.
                take_opaque(&mut request);
            }
            let payload = match (program, procedure) {
                (MOUNT_PROGRAM, 1) => {
                    let mut payload = 0u32.to_be_bytes().to_vec();
                    opaque(&mut payload, EXPORT);
                    payload.put_u32(0); // No listed auth flavors.
                    payload
                }
                (NFS_PROGRAM, 19) => {
                    let mut payload = Vec::new();
                    for word in [0, 0, 4096, 4096, 4096, 4096, 4096, 4096, 4096] {
                        payload.put_u32(word);
                    }
                    payload.put_u64(u64::MAX);
                    payload.extend_from_slice(&[0; 12]); // Time delta and properties.
                    payload
                }
                (ACL_PROGRAM, 0) | (MOUNT_PROGRAM, 3) => Vec::new(), // NFSACL NULL, MOUNT UMNT.
                (NFS_PROGRAM, 3) => self.lookup(request),
                (NFS_PROGRAM, 17) => encoded_directory(request),
                (NFS_PROGRAM, 12) => {
                    let parent = take_opaque(&mut request);
                    let name = take_opaque(&mut request);
                    assert!(request.is_empty());
                    self.removals.lock().unwrap().push((parent, name));
                    vec![0; 12] // NFS3_OK, absent pre-op and post-op directory attributes.
                }
                _ => panic!("unexpected RPC program {program} procedure {procedure}"),
            };
            let mut reply = Vec::new();
            for word in [xid, 1, 0, 0, 0, 0] {
                reply.put_u32(word);
            }
            reply.extend_from_slice(&payload);
            stream
                .write_u32(0x8000_0000 | u32::try_from(reply.len()).unwrap())
                .await?;
            stream.write_all(&reply).await?;
            if (program, procedure) == (MOUNT_PROGRAM, 3) {
                return Ok(());
            }
        }
    }
}

fn encoded_directory(mut request: Bytes) -> Vec<u8> {
    assert_eq!(take_opaque(&mut request).as_ref(), ORIGINAL);
    let mut reply = vec![0; 16]; // NFS3_OK, no directory attributes, zero cookie verifier.
    for (fileid, name, handle) in [(1, GBK_FILE, LINKED_FILE), (2, INVALID_NAME, b"bad")] {
        reply.put_u32(1);
        reply.put_u64(fileid);
        opaque(&mut reply, name);
        reply.put_u64(fileid);
        reply.put_u32(1); // Entry attributes present.
        reply.put_u32(1); // NF3REG.
        reply.extend_from_slice(&[0; 80]);
        reply.put_u32(1); // Entry file handle present.
        opaque(&mut reply, handle);
    }
    reply.put_u32(0); // No next entry.
    reply.put_u32(1); // EOF.
    reply
}

#[tokio::test]
async fn gbk_listing_preserves_raw_failures_and_uses_original_bytes_for_lookup_and_delete() {
    timeout(Duration::from_secs(5), async {
        let (url, server, task) = start_server(RootReply::Same).await;
        let url = url.replace(":configured", ":资料") + "&path-component-encoding=gbk";
        let storage = create_nfs_role_storage(&url, None, false, None)
            .await
            .unwrap();
        let namespace = storage.namespace().unwrap();
        assert_eq!(namespace.listing_resume_key(), b"gbk");
        let mut listing = namespace.list(ListRequest::new(
            StoragePath::root(),
            CancellationToken::new(),
        ));
        let page = listing.try_next().await.unwrap().unwrap();
        assert_eq!(page.children.len(), 1);
        assert_eq!(page.children[0].name(), "测试");
        assert_eq!(page.failures.len(), 1);
        assert_eq!(page.failures[0].raw_name.as_deref(), Some(INVALID_NAME));
        assert_eq!(page.failures[0].failure.transience(), Transience::Permanent);
        assert!(listing.try_next().await.unwrap().is_none());
        drop(listing);

        let path = StoragePath::new("测试").unwrap();
        namespace.stat(&path, true).await.unwrap();
        assert!(
            namespace
                .stat(&StoragePath::new("😀").unwrap(), true)
                .await
                .is_err()
        );
        namespace.delete(&path).await.unwrap();
        drop(namespace);
        drop(storage);
        task.await.unwrap().unwrap();
        assert!(
            server
                .lookups
                .lock()
                .unwrap()
                .iter()
                .any(|(parent, name)| { parent.as_ref() == ORIGINAL && name.as_ref() == GBK_FILE })
        );
        assert_eq!(
            server.removals.lock().unwrap().as_slice(),
            &[(Bytes::from_static(ORIGINAL), Bytes::from_static(GBK_FILE))]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stale_lookup_keeps_the_configured_root_binding() {
    for next_root in [RootReply::Same, RootReply::Replaced, RootReply::Missing] {
        timeout(Duration::from_secs(5), async {
            let (url, server, task) = start_server(next_root).await;
            let (storage, prefix) = NFSStorage::mount_and_build(&url, None, None).await.unwrap();
            let storage = storage.attach_root(prefix, false).await.unwrap();
            let clone = storage.clone();
            let scope = storage.get_root_fh();
            let cached = (PathBuf::from("cached"), scope.clone());
            let neighbor = (PathBuf::from("cached"), Bytes::from_static(b"other-scope"));
            NFSStorage::cache_directory(cached.clone(), &Bytes::from_static(b"cached"));
            NFSStorage::cache_directory(neighbor.clone(), &Bytes::from_static(b"neighbor"));

            let ordinary = storage.role_lookup_fh(Path::new("leaf")).await;
            let fresh = clone
                .role_lookup_with_attrs(&StoragePath::new("leaf").unwrap(), true)
                .await;
            match next_root {
                RootReply::Same => {
                    assert_eq!(
                        ordinary
                            .unwrap_or_else(|error| panic!("{:?}", error.class))
                            .fh,
                        b"leaf"[..]
                    );
                    assert_eq!(
                        fresh.unwrap_or_else(|error| panic!("{:?}", error.class)).0,
                        b"leaf"[..]
                    );
                    assert!(GLOBAL_CACHE.get(&cached).is_some());
                    assert_eq!(storage.refresh_generation.load(Ordering::Acquire), 1);
                    let lookup_count = server.lookups.lock().unwrap().len();
                    assert!(clone.maybe_refresh_root_fh(0).await.is_ok());
                    assert_eq!(server.lookups.lock().unwrap().len(), lookup_count);
                }
                RootReply::Replaced | RootReply::Missing => {
                    let (Err(ordinary), Err(fresh)) = (ordinary, fresh) else {
                        panic!("stale and fresh lookups must refuse a changed root");
                    };
                    server.stale_leaf.store(true, Ordering::Release);
                    let legacy = storage.lookup_fh(Path::new("leaf")).await.unwrap_err();
                    for error in [ordinary, fresh, classify_role_error(legacy)] {
                        assert_eq!(error.class, FailureClass::Conflict);
                        assert_eq!(error.transience, Transience::Permanent);
                        if matches!(next_root, RootReply::Missing) {
                            assert!(matches!(
                                error.cause.as_deref(),
                                Some(NfsError::Nfs3(Nfs3ErrorCode::NFS3ERR_NOENT))
                            ));
                        }
                    }
                    assert_eq!(storage.refresh_generation.load(Ordering::Acquire), 0);
                    assert!(GLOBAL_CACHE.get(&cached).is_none());
                    assert!(
                        server
                            .lookups
                            .lock()
                            .unwrap()
                            .iter()
                            .all(|(parent, _)| parent.as_ref() != REPLACEMENT)
                    );
                }
            }
            assert_eq!(storage.rpc_root_fh(), ORIGINAL);
            assert_eq!(clone.get_root_fh(), scope);
            assert!(GLOBAL_CACHE.get(&neighbor).is_some());
            GLOBAL_CACHE.invalidate(&neighbor);
            drop(clone);
            drop(storage);
            task.await.unwrap().unwrap();
        })
        .await
        .unwrap_or_else(|error| panic!("NFSv3 root refresh fixture timed out: {error}"));
    }
}

#[tokio::test]
async fn protected_purge_refuses_a_changed_root_before_removing_a_matching_handle() {
    for (next_root, path) in [
        (RootReply::Same, "purge"),
        (RootReply::Same, "测试"),
        (RootReply::Same, "nested/purge"),
        (RootReply::Same, "absent"),
        (RootReply::Replaced, "purge"),
        (RootReply::Missing, "purge"),
    ] {
        timeout(Duration::from_secs(5), async {
            let (url, server, task) = start_server(next_root).await;
            let url = if path == "测试" {
                url + "&path-component-encoding=gbk"
            } else {
                url
            };
            let storage = create_nfs_role_storage(&url, None, false, None)
                .await
                .unwrap();
            let namespace = storage.namespace().unwrap();
            let identity = SourceIdentity::new(
                storage.identity().clone(),
                IdentityStrength::StableWithinBackend,
                LINKED_FILE,
            )
            .unwrap();
            let time = Some(StorageTimestamp::new(0, TimePrecision::Nanoseconds).unwrap());
            let mut metadata = MetadataObservations::default();
            metadata.set_timestamps(MetadataObservation::Value {
                value: TimestampMetadata {
                    accessed: time,
                    modified: time,
                    changed: time,
                    created: None,
                },
                provenance: MetadataProvenance::Inline,
            });
            let entry = ObservedEntry::new(
                StoragePath::new(path).unwrap(),
                EntryKind::File,
                Some(0),
                time,
                identity,
            )
            .unwrap()
            .with_metadata(metadata);
            let result = namespace.purge_observed(&entry, CancellationToken::new()).await;
            drop(namespace);
            drop(storage);
            task.await.unwrap().unwrap();
            let removals = server.removals.lock().unwrap();

            match (next_root, path) {
                (RootReply::Same, "purge" | "nested/purge" | "测试") => {
                    let parent = if path == "nested/purge" { NESTED } else { ORIGINAL };
                    let name = if path == "测试" { GBK_FILE } else { b"purge" };
                    assert!(matches!(result, Ok(PurgeOutcome::Deleted { records: 1 })));
                    assert_eq!(
                        removals.as_slice(),
                        &[(Bytes::from_static(parent), Bytes::from_static(name))]
                    );
                }
                (RootReply::Same, _) => {
                    assert!(matches!(result, Ok(PurgeOutcome::AlreadyAbsent)));
                    assert!(removals.is_empty());
                }
                (RootReply::Replaced | RootReply::Missing, _) => {
                    assert!(
                        matches!(result, Err(ref error) if matches!(error.source.as_ref(), StorageRoleFailure::Entry(failure)
                            if failure.class() == FailureClass::Conflict && failure.transience() == Transience::Permanent)),
                        "purge must refuse a changed root: {result:?}"
                    );
                    assert!(removals.is_empty());
                }
            }
        })
        .await
        .unwrap_or_else(|error| panic!("NFSv3 purge fixture timed out: {error}"));
    }
}

#[tokio::test]
async fn read_role_retains_sdk_open_refusal() {
    timeout(Duration::from_secs(5), async {
        let (url, _, task) = start_server(RootReply::Same).await;
        let storage = create_nfs_role_storage(&url, None, false, None)
            .await
            .unwrap();
        let role = storage.read_source().unwrap();
        let request = ReadRequest {
            path: StoragePath::new("denied").unwrap(),
            range: Some(0..1),
            expected_source: None,
            maximum_chunk_bytes: 1,
            read_inflight: 1,
            read_budget: None,
            cancel: CancellationToken::new(),
            source_qos: None,
            version: SourceVersion::Current,
        };
        let Err(error @ StorageRoleFailure::Entry(_)) = role.read(request).await else {
            panic!("read must report the NFS opening refusal");
        };
        let sdk = std::iter::successors(error.source(), |&error| error.source())
            .find_map(|source| source.downcast_ref::<NfsError>());
        assert!(matches!(
            sdk,
            Some(NfsError::Nfs3(Nfs3ErrorCode::NFS3ERR_ACCES))
        ));
        let StorageRoleFailure::Entry(failure) = error else {
            unreachable!("the refusal is entry-scoped");
        };
        assert_eq!(failure.class(), FailureClass::PermissionDenied);
        drop(role);
        drop(storage);
        task.await.unwrap().unwrap();
    })
    .await
    .unwrap_or_else(|error| panic!("NFSv3 read fixture timed out: {error}"));
}
