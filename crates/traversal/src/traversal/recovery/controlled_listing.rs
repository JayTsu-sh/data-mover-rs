//! Reopen a failed directory without replaying work already handed to the consumer.

use std::future::{Future, pending};
use std::sync::Arc;
use std::time::Duration;

use blake3::Hasher;
use futures::StreamExt as _;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::controlled_connection::{Connection, Lease, LeaseGeneration, Retry};
use crate::model::{
    BackendKind, BackendSessionFailure, EntryIdentityKey, EntryKind, EntryOperationFailure,
    FailureClass, IdentityStrength, Operation, PrincipalIdentity, SourceIdentity, StoragePath,
    StorageTimestamp, Transience,
};
use crate::storage::listing::cancelled;
use crate::storage::{
    InlineOwnership, ListRequest, ListedChild, ListingPage, ListingStream, Namespace,
    StorageRoleFailure,
};
use crate::traversal::RemoteScanFailure;
use crate::traversal::scan::{RetainedOperation, network_kind};

/// Comparable evidence and the connection that originally reported the directory.
#[derive(Clone, Debug)]
pub(in crate::traversal) struct DirectoryOrigin {
    generation: LeaseGeneration,
    identity: Option<EntryIdentityKey>,
}

impl DirectoryOrigin {
    pub(in crate::traversal) fn new(
        generation: LeaseGeneration,
        identity: &SourceIdentity,
    ) -> Self {
        Self {
            generation,
            identity: (identity.strength() == IdentityStrength::StableWithinBackend)
                .then(|| identity.identity_key()),
        }
    }
}

pub(in crate::traversal) struct ControlledListing {
    connection: Connection,
    request: ListRequest,
    root_object: bool,
    origin: DirectoryOrigin,
    position: Position,
    prefix: Prefix,
}

type AccountPage<'a> = dyn FnMut(&ListingPage, Option<&EntryOperationFailure>) -> bool + Send + 'a;

impl ControlledListing {
    pub(in crate::traversal) fn new(
        connection: Connection,
        request: ListRequest,
        root_object: bool,
        origin: DirectoryOrigin,
    ) -> Self {
        Self {
            connection,
            request,
            root_object,
            origin,
            position: Position::Unopened,
            prefix: Prefix::default(),
        }
    }

    #[cfg(test)]
    async fn next(&mut self) -> Result<Option<(ListingPage, LeaseGeneration)>, StorageRoleFailure> {
        self.next_accounted(&mut |_, _| true).await
    }

    pub(in crate::traversal) async fn next_accounted(
        &mut self,
        account: &mut AccountPage<'_>,
    ) -> Result<Option<(ListingPage, LeaseGeneration)>, StorageRoleFailure> {
        let (lease, result) = match std::mem::replace(&mut self.position, Position::Ended) {
            Position::Open(attempt) => {
                let lease = attempt.lease.clone();
                let result = self
                    .read_page(account, &attempt, None, false)
                    .await
                    .map(|page| (attempt, page));
                (lease, result)
            }
            Position::Ended => return Ok(None),
            Position::Unopened => {
                let lease = self.connection.lease();
                let result = self.first_page(account, &lease).await;
                (lease, result)
            }
        };
        let (attempt, page) = match result {
            Ok(read) => read,
            Err(error) => {
                let failure = self.retryable(&lease, error)?;
                let Some(expected) = self.origin.identity.filter(|_| !self.prefix.unverifiable)
                else {
                    return Err(self.connection.reject(&lease, failure, None));
                };
                self.recover(account, &lease, failure, expected).await?
            }
        };
        Ok(page.map(|page| {
            if self.origin.identity.is_some() {
                self.prefix.record(&page);
            }
            let generation = attempt.lease.generation();
            self.position = Position::Open(attempt);
            (page, generation)
        }))
    }

    async fn first_page(
        &self,
        account: &mut AccountPage<'_>,
        lease: &Lease,
    ) -> Result<(Attempt, Option<ListingPage>), StorageRoleFailure> {
        let mut request = self.request.clone();
        let expected = if lease.generation() == self.origin.generation {
            None
        } else {
            let expected = self.origin.identity.ok_or_else(|| {
                self.refusal("directory cannot be identified across listing connections")
            })?;
            self.verify_directory(lease, expected, None).await?;
            request = request.with_descent_hint(None);
            Some(expected)
        };
        let attempt = self.open(lease.clone(), request)?;
        let page = self
            .read_page(account, &attempt, None, expected.is_some())
            .await?;
        if let Some(expected) = expected {
            self.verify_directory(lease, expected, None).await?;
        }
        Ok((attempt, page))
    }

    fn open(&self, lease: Lease, request: ListRequest) -> Result<Attempt, StorageRoleFailure> {
        let namespace = self.namespace(&lease)?;
        let cancel = request.cancel.child_token();
        let stream = namespace.list_for_traversal(
            ListRequest {
                cancel: cancel.clone(),
                ..request
            },
            self.root_object,
        );
        Ok(Attempt {
            lease,
            stream: Arc::new(Mutex::new(stream)),
            _stop: cancel.drop_guard(),
        })
    }

    fn namespace(&self, lease: &Lease) -> Result<Arc<dyn Namespace>, StorageRoleFailure> {
        lease
            .storage
            .namespace()
            .map_err(|_| self.refusal("directory recovery requires the namespace role"))
    }

    async fn recover(
        &self,
        account: &mut AccountPage<'_>,
        failed: &Lease,
        failure: RemoteScanFailure,
        expected: EntryIdentityKey,
    ) -> Result<(Attempt, Option<ListingPage>), StorageRoleFailure> {
        let mut retry = tokio::select! {
            biased;
            () = self.request.cancel.cancelled() => return Err(cancelled(&self.request.path)),
            result = self.connection.retry(failed, failure) => result?,
        };
        loop {
            match self.replay(account, &retry, expected).await {
                Ok(recovered) => {
                    self.connection.verified(&retry)?;
                    return Ok(recovered);
                }
                Err(error) => match self.retryable(&retry.lease, error) {
                    Ok(failure) => {
                        retry = tokio::select! {
                            biased;
                            () = self.request.cancel.cancelled() =>
                                return Err(cancelled(&self.request.path)),
                            result = self.connection.again(&retry, failure) => result?,
                        };
                    }
                    Err(error) => {
                        if self.request.cancel.is_cancelled() {
                            return Err(cancelled(&self.request.path));
                        }
                        return Err(self.connection.refuse(&retry, error));
                    }
                },
            }
        }
    }

    async fn replay(
        &self,
        account: &mut AccountPage<'_>,
        retry: &Retry,
        expected: EntryIdentityKey,
    ) -> Result<(Attempt, Option<ListingPage>), StorageRoleFailure> {
        self.verify_directory(&retry.lease, expected, Some(retry.deadline))
            .await?;
        // This hint came from the previous connection and need not survive a remount.
        let request = self.request.clone().with_descent_hint(None);
        let attempt = self.open(retry.lease.clone(), request)?;
        let deadline = Some(retry.deadline);
        let page = self.read_after_prefix(account, &attempt, deadline).await?;
        self.verify_directory(&retry.lease, expected, Some(retry.deadline))
            .await?;
        Ok((attempt, page))
    }

    async fn read_after_prefix(
        &self,
        account: &mut AccountPage<'_>,
        attempt: &Attempt,
        deadline: Option<Instant>,
    ) -> Result<Option<ListingPage>, StorageRoleFailure> {
        let mut replay = Prefix::default();
        while replay.children < self.prefix.children || replay.hidden < self.prefix.hidden {
            let mut page = self
                .read_page(account, attempt, deadline, true)
                .await?
                .ok_or_else(|| {
                    self.refusal("directory ended before the previously delivered prefix")
                })?;
            let count = page
                .children
                .len()
                .min(self.prefix.children - replay.children);
            let split = count < page.children.len();
            if !page.failures.is_empty()
                || u64::from(page.internal_hidden) > self.prefix.hidden - replay.hidden
                || (split && page.internal_hidden != 0)
            {
                return Err(self.refusal("directory prefix cannot be verified across its pages"));
            }
            replay.record_children(&page.children[..count], page.internal_hidden);
            if replay.unverifiable {
                return Err(
                    self.refusal("directory prefix child no longer has comparable evidence")
                );
            }
            if split {
                self.verify_prefix(&replay)?;
                page.children.drain(..count);
                return Ok(Some(page));
            }
        }
        self.verify_prefix(&replay)?;
        // Consume the original failed read, including an authoritative EOF if reached.
        self.read_page(account, attempt, deadline, true).await
    }

    fn verify_prefix(&self, replay: &Prefix) -> Result<(), StorageRoleFailure> {
        if *replay == self.prefix {
            Ok(())
        } else {
            Err(self.refusal("directory children differ from the previously delivered prefix"))
        }
    }

    async fn verify_directory(
        &self,
        lease: &Lease,
        expected: EntryIdentityKey,
        deadline: Option<Instant>,
    ) -> Result<(), StorageRoleFailure> {
        let namespace = self.namespace(lease)?;
        let path = self.request.path.clone();
        let descriptor = timed_read(
            async move { namespace.stat(&path, true).await },
            &self.request.path,
            Operation::Traverse,
            &self.request.cancel,
            self.connection.operation_timeout(),
            deadline,
        )
        .await?;
        if descriptor.path == self.request.path
            && descriptor.kind == EntryKind::Directory
            && descriptor.source_identity.strength() == IdentityStrength::StableWithinBackend
            && descriptor.source_identity.identity_key() == expected
        {
            Ok(())
        } else {
            Err(self.refusal("directory identity changed while reopening its listing"))
        }
    }

    async fn read_page(
        &self,
        account: &mut AccountPage<'_>,
        attempt: &Attempt,
        deadline: Option<Instant>,
        verifying: bool,
    ) -> Result<Option<ListingPage>, StorageRoleFailure> {
        let page = attempt.stream.clone();
        let result = timed_read(
            async move { page.lock().await.next().await.transpose() },
            &self.request.path,
            Operation::Traverse,
            &self.request.cancel,
            self.connection.operation_timeout(),
            deadline,
        )
        .await?;
        // Account the complete native page before trimming the verified prefix,
        // including a page that is fully discarded or held across a fresh stat.
        let Some(page) = result.as_ref() else {
            return Ok(None);
        };
        let network = page
            .failures
            .iter()
            .find(|item| network_kind(item.failure.class()).is_some())
            .map(|item| &item.failure);
        let reject_multiple = deadline.is_none() && page.failures.len() > 1;
        let rejected = if verifying {
            page.failures
                .iter()
                .find(|item| !item.is_vanished() && network_kind(item.failure.class()).is_none())
                .map(|item| &item.failure)
                .or(if reject_multiple { network } else { None })
        } else {
            None
        };
        // A rejected page never reaches admission. Commit child diagnostics
        // before any post-listing verification can suspend or discard the page.
        if !account(page, rejected) {
            return Err(self.refusal("listing exceeds the consumer page budget"));
        }
        if let Some(failure) = rejected {
            let cause = StorageRoleFailure::Entry(failure.clone());
            if deadline.is_none()
                && let Some(error) = network
            {
                let fault =
                    self.retryable(&attempt.lease, StorageRoleFailure::Entry(error.clone()))?;
                self.connection
                    .reject(&attempt.lease, fault, Some(cause.clone()));
            }
            return Err(cause);
        }
        if let Some(failure) = network {
            let error = StorageRoleFailure::Entry(failure.clone());
            if reject_multiple {
                // Keep the complete diagnostic page. Replaying it could erase independent errors.
                let network = self.retryable(&attempt.lease, error.clone())?;
                self.connection.reject(&attempt.lease, network, Some(error));
                return Ok(result);
            }
            return Err(error);
        }
        Ok(result)
    }

    fn retryable(
        &self,
        lease: &Lease,
        error: StorageRoleFailure,
    ) -> Result<RemoteScanFailure, StorageRoleFailure> {
        retryable(
            error,
            lease.storage.kind(),
            Operation::Traverse,
            &self.request.path,
            self.connection.operation_timeout(),
        )
    }

    fn refusal(&self, diagnostic: &str) -> StorageRoleFailure {
        StorageRoleFailure::Entry(
            EntryOperationFailure::new(
                self.request.path.clone(),
                Operation::Traverse,
                FailureClass::Conflict,
                Transience::Permanent,
                diagnostic,
            )
            .unwrap_or_else(|_| unreachable!("static directory recovery diagnostic")),
        )
    }
}

enum Position {
    Unopened,
    Open(Attempt),
    Ended,
}

struct Attempt {
    lease: Lease,
    stream: Arc<Mutex<ListingStream>>,
    _stop: DropGuard,
}

pub(in crate::traversal) async fn timed_read<T: Send + 'static>(
    work: impl Future<Output = Result<T, StorageRoleFailure>> + Send + 'static,
    path: &StoragePath,
    operation: Operation,
    cancel: &CancellationToken,
    operation_timeout: Option<Duration>,
    deadline: Option<Instant>,
) -> Result<T, StorageRoleFailure> {
    let native = operation_timeout.and_then(|limit| Instant::now().checked_add(limit));
    let cutoff = match (native, deadline) {
        (Some(native), Some(deadline)) => Some(native.min(deadline)),
        (native, deadline) => native.or(deadline),
    };
    // Construct the retained task only if the native branch is actually polled.
    let mut retained = None;
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(cancelled(path)),
        () = async {
            if let Some(cutoff) = cutoff {
                sleep_until(cutoff).await;
            } else {
                pending::<()>().await;
            }
        } => Err(StorageRoleFailure::Session(
            BackendSessionFailure::new(
                operation, FailureClass::Timeout, Transience::Transient,
                "controlled traversal read exceeded its deadline",
            )
            .unwrap_or_else(|_| unreachable!("static read deadline diagnostic"))
        )),
        value = async { retained.insert(RetainedOperation::new(work)).wait().await } => value,
    }
}

fn retryable(
    error: StorageRoleFailure,
    backend: BackendKind,
    operation: Operation,
    path: &StoragePath,
    limit: Option<Duration>,
) -> Result<RemoteScanFailure, StorageRoleFailure> {
    let class = match &error {
        StorageRoleFailure::Session(error) => error.class(),
        StorageRoleFailure::Entry(error) => error.class(),
    };
    match network_kind(class) {
        Some(kind) => Ok(RemoteScanFailure {
            backend,
            operation,
            path: path.clone(),
            kind,
            operation_timeout: limit.unwrap_or_default(),
            source: Some(error),
        }),
        None => Err(error),
    }
}

/// Fixed memory per directory. Native batching may change after reconnect.
#[derive(Debug, Default, Eq, PartialEq)]
struct Prefix {
    digest: [u8; 32],
    children: usize,
    hidden: u64,
    unverifiable: bool,
}

impl Prefix {
    fn record(&mut self, page: &ListingPage) {
        if !page.failures.is_empty() {
            self.unverifiable = true;
        }
        self.record_children(&page.children, page.internal_hidden);
    }

    fn record_children(&mut self, children: &[ListedChild], hidden: u32) {
        if self.unverifiable {
            return;
        }
        for child in children {
            if !supported_child(child) {
                self.unverifiable = true;
                return;
            }
            let mut digest = Hasher::new();
            digest.update(b"data-mover/controlled-directory-prefix/v1");
            digest.update(&self.digest);
            record_child(&mut digest, child);
            self.digest = *digest.finalize().as_bytes();
        }
        self.children += children.len();
        self.hidden += u64::from(hidden);
    }
}

fn supported_child(child: &ListedChild) -> bool {
    child.source_identity.strength() != IdentityStrength::PathScoped
        && !child.listing.listing_only
        && child.listing.history.is_none()
        && child.listing.directory_marker.is_none()
}

fn record_child(digest: &mut Hasher, child: &ListedChild) {
    bytes(digest, child.name().as_bytes());
    let kind = match child.kind {
        EntryKind::File => 0,
        EntryKind::Directory => 1,
        EntryKind::Symlink => 2,
        EntryKind::Special(kind) => 3 + kind as u8,
    };
    digest.update(&[kind]);
    digest.update(child.source_identity.identity_key().as_bytes());
    optional(digest, child.size, |digest, size| {
        digest.update(&size.to_le_bytes());
    });
    optional(digest, child.version.version_id(), |digest, value| {
        bytes(digest, value.as_bytes());
    });
    optional(digest, child.content_version.as_deref(), bytes);
    optional(digest, child.backend_fact.as_deref(), bytes);
    // Access time can change solely because the consumer read the source.
    let times = child.inline_timestamps();
    optional(digest, times.and_then(|value| value.modified), timestamp);
    optional(digest, times.and_then(|value| value.created), timestamp);
    optional(digest, child.inline_mode(), mode);
    optional(digest, child.inline_ownership, |digest, owner| {
        if let InlineOwnership::Known(owner) = owner {
            digest.update(&[1]);
            digest.update(&owner.uid.to_le_bytes());
            digest.update(&owner.gid.to_le_bytes());
            mode(digest, owner.mode);
        } else {
            digest.update(&[0]);
        }
    });
    optional(
        digest,
        child.permissions.as_deref(),
        |digest, permissions| {
            optional(digest, permissions.owner.as_ref(), principal);
            optional(digest, permissions.group.as_ref(), principal);
            optional(digest, permissions.mode, mode);
        },
    );
    optional(digest, child.rename_evidence, |digest, evidence| {
        digest.update(&[evidence.scheme() as u8]);
        digest.update(evidence.as_bytes());
    });
}

fn optional<T>(digest: &mut Hasher, value: Option<T>, encode: impl FnOnce(&mut Hasher, T)) {
    if let Some(value) = value {
        digest.update(&[1]);
        encode(digest, value);
    } else {
        digest.update(&[0]);
    }
}

fn bytes(digest: &mut Hasher, value: &[u8]) {
    digest.update(&(value.len() as u64).to_le_bytes());
    digest.update(value);
}

fn timestamp(digest: &mut Hasher, value: StorageTimestamp) {
    digest.update(&value.unix_nanos().to_le_bytes());
    digest.update(&[value.precision() as u8]);
}

fn mode(digest: &mut Hasher, value: u32) {
    digest.update(&value.to_le_bytes());
}

fn principal(digest: &mut Hasher, value: &PrincipalIdentity) {
    match value {
        PrincipalIdentity::Numeric(value) => {
            digest.update(&[0]);
            digest.update(&value.to_le_bytes());
        }
        PrincipalIdentity::Named(name) => {
            digest.update(&[1]);
            bytes(digest, name.as_bytes());
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
