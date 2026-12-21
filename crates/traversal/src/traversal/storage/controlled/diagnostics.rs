//! Register controlled observation facts before the session can seal its diagnostic ledger.
use super::super::observe::ObservationError;
use super::super::output::observation_failures;
use crate::model::{FailureClass, ObservedEntry};
use crate::storage::StorageRoleFailure;
use crate::traversal::consumer::ConsumerState;
use crate::traversal::{ScanFailure, TraversalItem, TraversalTerminalFailure};

/// Commit a returned cause before cancellation can win the page aggregation select.
pub(in crate::traversal::storage) fn record_observation(
    consumer: &ConsumerState,
    result: Result<&ObservedEntry, &ObservationError>,
) {
    let Err(error) = result else {
        if let Ok(entry) = result {
            consumer.record_observation(
                observation_failures(entry)
                    .into_iter()
                    .map(|failure| TraversalItem::ObservationFailure(Box::new(failure)))
                    .collect(),
                None,
            );
        }
        return;
    };
    let diagnostics: Vec<_> = error
        .observations
        .iter()
        .cloned()
        .map(|failure| TraversalItem::ObservationFailure(Box::new(failure)))
        .collect();
    record_role_failure(consumer, &error.failure, diagnostics);
}

pub(in crate::traversal::storage) fn record_role_failure(
    consumer: &ConsumerState,
    failure: &StorageRoleFailure,
    mut diagnostics: Vec<TraversalItem>,
) {
    let terminal = match failure {
        StorageRoleFailure::Entry(failure)
            if !matches!(
                failure.class(),
                FailureClass::NotFound | FailureClass::Cancelled
            ) =>
        {
            diagnostics.push(TraversalItem::Failure(Box::new(ScanFailure::child(
                failure.clone(),
            ))));
            Some(TraversalTerminalFailure::ConsumerSource(Box::new(
                failure.clone(),
            )))
        }
        StorageRoleFailure::Session(failure) if failure.class() != FailureClass::Cancelled => {
            Some(TraversalTerminalFailure::Session(failure.clone()))
        }
        _ => None,
    };
    consumer.record_observation(diagnostics, terminal);
}
