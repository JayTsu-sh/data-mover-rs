//! Register controlled observation facts before the session can seal its diagnostic ledger.
use super::super::observe::ObservationError;
use super::super::output::observation_failures;
use crate::model::{FailureClass, ObservedEntry};
use crate::storage::StorageRoleFailure;
use crate::traversal::consumer::ConsumerState;
use crate::traversal::{ObservationFailure, ScanFailure, TraversalItem, TraversalTerminalFailure};

/// One page only. Position identifies a child across its filter read, full
/// observation and retries. Never merge identical facts from separate jobs.
#[derive(Default)]
pub(in crate::traversal::storage) struct PageFacts(
    parking_lot::Mutex<std::collections::HashMap<usize, Vec<ObservationFailure>>>,
);

#[derive(Clone, Copy)]
pub(in crate::traversal::storage) struct ChildFacts<'a> {
    page: &'a PageFacts,
    place: usize,
    pub(super) consumer: &'a ConsumerState,
}

impl PageFacts {
    pub(in crate::traversal::storage) fn child<'a>(
        &'a self,
        place: usize,
        consumer: &'a ConsumerState,
    ) -> ChildFacts<'a> {
        ChildFacts {
            page: self,
            place,
            consumer,
        }
    }
    pub(super) fn take(&self, place: usize) -> Vec<ObservationFailure> {
        self.0.lock().remove(&place).unwrap_or_default()
    }
}

impl ChildFacts<'_> {
    pub(in crate::traversal::storage) fn record(self, failures: Vec<ObservationFailure>) {
        record_metadata(self.consumer, self.unregistered(failures));
    }

    fn unregistered(self, mut failures: Vec<ObservationFailure>) -> Vec<ObservationFailure> {
        if failures.is_empty() {
            return failures;
        }
        let mut page = self.page.0.lock();
        let pending = page.entry(self.place).or_default();
        failures.retain(|failure| !pending.contains(failure));
        pending.extend(failures.iter().cloned());
        failures
    }
}

pub(super) fn record_metadata(consumer: &ConsumerState, failures: Vec<ObservationFailure>) {
    if !failures.is_empty() {
        consumer.record_observation(
            failures
                .into_iter()
                .map(|failure| TraversalItem::ObservationFailure(Box::new(failure)))
                .collect(),
            None,
        );
    }
}

/// Commit a returned cause before cancellation can win the page aggregation select.
pub(in crate::traversal::storage) fn record_observation(
    facts: ChildFacts<'_>,
    result: Result<&ObservedEntry, &ObservationError>,
) {
    match result {
        Ok(entry) => facts.record(observation_failures(entry)),
        Err(error) => {
            record_role_failure(
                facts.consumer,
                &error.failure,
                facts.unregistered(error.observations.clone()),
            );
        }
    }
}

pub(in crate::traversal::storage) fn record_role_failure(
    consumer: &ConsumerState,
    failure: &StorageRoleFailure,
    observations: Vec<ObservationFailure>,
) {
    let mut diagnostics: Vec<_> = observations
        .into_iter()
        .map(|failure| TraversalItem::ObservationFailure(Box::new(failure)))
        .collect();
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
