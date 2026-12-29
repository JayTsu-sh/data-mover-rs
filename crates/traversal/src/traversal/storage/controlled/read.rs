//! Retry an unpublished source observation against the same entry on a fresh connection.

use std::future::Future;
use tokio::sync::OnceCell;

use tokio_util::sync::CancellationToken;

use super::super::observe::{
    ConsumerObservation, LinkSnapshot, ObservationError, dependency_without_io, listed_failures,
    observe, observe_entry,
};
use super::super::output::metadata_failures;
use super::super::{Shared, StorageTraversalSource, entry_failure};
use super::diagnostics::ChildFacts;
use crate::model::{
    EntryKind, FailureClass, IdentityStrength, MetadataObservations, ObservedEntry, StoragePath,
};
use crate::storage::{Namespace, SourceDescriptor, StorageRoleFailure};
use crate::traversal::ScanFailureSignal;
use crate::traversal::recovery::controlled_connection::{Connection, LeaseGeneration, Retry};

pub(super) async fn root_stat(
    connection: &Connection,
    path: &StoragePath,
    cancel: &CancellationToken,
) -> Result<(SourceDescriptor, LeaseGeneration), StorageRoleFailure> {
    run(
        connection,
        path,
        None,
        cancel,
        |error| error,
        |source| async move { source.namespace.stat(path, false).await },
    )
    .await
}

pub(in crate::traversal::storage) async fn observation(
    connection: &Connection,
    shared: &Shared,
    descriptor: SourceDescriptor,
    origin: Option<&LeaseGeneration>,
    facts: ChildFacts<'_>,
) -> Result<ObservedEntry, ObservationError> {
    let consumer = facts.consumer;
    let cancel = &consumer.stopped;
    let state = ConsumerObservation {
        requirements: shared.policy.requirements,
        facts,
    };
    // Link data and metadata are separate reads. A failed read_link must not
    // overwrite an already observed ACL or ask the metadata role a second time.
    let snapshot = LinkSnapshot {
        metadata: OnceCell::new(),
        register: &|failures| facts.record(failures),
    };
    let mut result = run(
        connection,
        &descriptor.path,
        Some((&descriptor, origin, facts)),
        cancel,
        |error: &ObservationError| &error.failure,
        |source| {
            let metadata = &snapshot;
            let plan = shared.policy.observation_plan_for(&descriptor);
            let descriptor = descriptor.clone();
            async move {
                if descriptor.kind == EntryKind::Symlink {
                    return observe_entry(
                        source.namespace.as_ref(),
                        source.metadata.as_ref(),
                        descriptor,
                        plan,
                        Some(state),
                        Some(metadata),
                    )
                    .await;
                }
                observe(
                    source.namespace.as_ref(),
                    source.metadata.as_ref(),
                    descriptor,
                    plan,
                    shared.request.latest_metadata_only,
                    cancel,
                    Some(state),
                )
                .await
                .inspect(|entry| {
                    // A fresh stat can suspend or reject this entry. Commit only
                    // its diagnostic facts here, leaving publication behind verify.
                    facts.record(super::super::output::observation_failures(entry));
                })
            }
        },
    )
    .await
    .map(|(entry, _)| entry);
    if let (Err(error), Some(snapshot)) = (&mut result, snapshot.metadata.get())
        && error.observations.is_empty()
    {
        error.observations = metadata_failures(&descriptor.path, descriptor.version(), snapshot);
    }
    if let Err(error) = &result
        && matches!(&error.failure, StorageRoleFailure::Entry(f) if f.class()==FailureClass::NotFound)
        && origin.is_some_and(|generation| *generation != connection.lease().generation())
    {
        // A new lease has to prove identity. A missing object here is not a
        // routine disappearance on the original listing connection.
        consumer.record_failure(super::source_failure(error.failure.clone()));
    }
    if let Err(error) = &result {
        super::diagnostics::record_observation(facts, Err(error));
    }
    result
}

pub(in crate::traversal::storage) async fn dependencies(
    connection: &Connection,
    shared: &Shared,
    descriptor: &SourceDescriptor,
    origin: &LeaseGeneration,
    facts: ChildFacts<'_>,
) -> Result<Option<MetadataObservations>, StorageRoleFailure> {
    let plan = shared
        .policy
        .observation_plan
        .only(shared.policy.requirements);
    run(
        connection,
        &descriptor.path,
        Some((descriptor, Some(origin), facts)),
        &facts.consumer.stopped,
        |error| error,
        |source| async move {
            let data = dependency_without_io(source.metadata.as_ref(), plan, descriptor)
                .transpose()
                .map_err(|error| {
                    facts.record(error.observations);
                    if matches!(error.failure, StorageRoleFailure::Entry(_)) {
                        facts.record(listed_failures(
                            source.metadata.as_ref(),
                            descriptor,
                            shared.policy.observation_plan_for(descriptor),
                            plan,
                        ));
                    }
                    error.failure
                })?;
            if let Some(values) = &data {
                facts.record(metadata_failures(
                    &descriptor.path,
                    descriptor.version(),
                    values,
                ));
            }
            Ok(data)
        },
    )
    .await
    .map(|(data, _)| data)
}

async fn run<T, E, F, Read>(
    connection: &Connection,
    path: &StoragePath,
    expected: Option<(&SourceDescriptor, Option<&LeaseGeneration>, ChildFacts<'_>)>,
    cancel: &CancellationToken,
    cause: impl Fn(&E) -> &StorageRoleFailure,
    read: F,
) -> Result<(T, LeaseGeneration), E>
where
    E: From<StorageRoleFailure>,
    F: Fn(StorageTraversalSource) -> Read,
    Read: Future<Output = Result<T, E>>,
{
    let mut lease = connection.lease();
    let mut retry: Option<Retry> = None;
    loop {
        let (source, guard) = ScanFailureSignal::guarded_source(
            &lease.storage,
            connection.read_guard(&lease.storage),
        )
        .map_err(|_| StorageRoleFailure::Entry(entry_failure(path, FailureClass::Unsupported)))?;
        let attempt = async {
            if let Some((expected, _, _)) = expected.filter(|(_, origin, _)| {
                retry.is_some()
                    || origin.is_some_and(|generation| *generation != lease.generation())
            }) {
                let namespace = source.namespace.clone();
                verify(namespace.as_ref(), expected).await?;
                let result = read(source).await?;
                verify(namespace.as_ref(), expected).await?;
                return Ok(result);
            }
            read(source).await
        };
        let outcome = tokio::select! {
            biased;
            () = cancel.cancelled() =>
                return Err(StorageRoleFailure::Entry(entry_failure(path, FailureClass::Cancelled)).into()),
            result = async {
                match &retry {
                    Some(retry) => tokio::time::timeout_at(retry.deadline, attempt).await.ok(),
                    None => Some(attempt.await),
                }
            } => result,
        };
        if let Some(failure) = guard.failure() {
            if let Some((reason, diagnostics)) = guard.mixed_metadata_failure() {
                if let Some((_, _, facts)) = expected {
                    facts.record(diagnostics);
                }
                let terminal = match &retry {
                    Some(active) => connection.refuse(active, reason),
                    None => connection.reject(&lease, failure, Some(reason)),
                };
                return Err(terminal.into());
            }
            if expected.is_some_and(|(entry, _, _)| {
                entry.source_identity.strength() != IdentityStrength::StableWithinBackend
            }) {
                return Err(connection.reject(&lease, failure, None).into());
            }
            let next = tokio::select! {
                biased;
                () = cancel.cancelled() =>
                    return Err(StorageRoleFailure::Entry(entry_failure(path, FailureClass::Cancelled)).into()),
                retry = async {
                    match &retry {
                        Some(previous) => connection.again(previous, failure).await,
                        None => connection.retry(&lease, failure).await,
                    }
                } => retry?,
            };
            lease = next.lease.clone();
            retry = Some(next);
            continue;
        }
        return match (outcome, &retry) {
            (Some(Ok(value)), Some(retry)) => {
                connection.verified(retry)?;
                Ok((value, lease.generation()))
            }
            (Some(result), None) => result.map(|value| (value, lease.generation())),
            (Some(Err(error)), Some(retry)) => {
                connection.refuse(retry, cause(&error).clone());
                Err(error)
            }
            (None, Some(retry)) => Err(connection.terminal(retry).into()),
            (None, None) => {
                Err(StorageRoleFailure::Entry(entry_failure(path, FailureClass::Timeout)).into())
            }
        };
    }
}

async fn verify(
    namespace: &dyn Namespace,
    expected: &SourceDescriptor,
) -> Result<(), StorageRoleFailure> {
    let path = &expected.path;
    let current = namespace.stat(path, true).await?;
    if expected.source_identity.strength() != IdentityStrength::StableWithinBackend
        || current.path != *path
        || current.kind != expected.kind
        || current.source_identity != expected.source_identity
        || (current.kind == EntryKind::File
            && expected.content_version.is_some()
            && current.content_version != expected.content_version)
    {
        return Err(StorageRoleFailure::Entry(entry_failure(
            path,
            FailureClass::Conflict,
        )));
    }
    Ok(())
}
