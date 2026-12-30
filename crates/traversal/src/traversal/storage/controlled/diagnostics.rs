//! Register controlled observation facts before the session can seal its diagnostic ledger.
use std::collections::HashSet;

use super::super::observe::ObservationError;
use super::super::output::observation_failures;
use crate::model::{FailureClass, MetadataFamily, ObservedEntry, SourceVersion, StoragePath};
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
    /// These facts can disappear on a later successful read. Keep a page copy
    /// for publication as well as the consumer's cancellation fallback.
    pub(in crate::traversal::storage) fn record(self, mut failures: Vec<ObservationFailure>) {
        if failures.is_empty() {
            return;
        }
        {
            let mut page = self.page.0.lock();
            let pending = page.entry(self.place).or_default();
            retain_new(&mut failures, pending.iter());
            pending.extend(failures.iter().cloned());
        }
        record_metadata(self.consumer, failures);
    }

    /// Each record in one pass contributes its own ordered batch. Only earlier
    /// reads of this child (including an abandoned attempt) can overlap it.
    /// Index those once, without scanning the growing prefix for each version.
    pub(in crate::traversal::storage) fn history(self) -> impl Fn(Vec<ObservationFailure>) {
        let key = |f: &ObservationFailure| {
            (
                f.path.clone(),
                f.version.clone(),
                f.family,
                f.class as u8,
                f.transience as u8,
            )
        };
        let prior: HashSet<_> = self
            .page
            .0
            .lock()
            .get(&self.place)
            .into_iter()
            .flatten()
            .map(key)
            .collect();
        move |mut failures| {
            if !prior.is_empty() {
                failures.retain(|f| !prior.contains(&key(f)));
            }
            if failures.is_empty() {
                return;
            }
            self.page
                .0
                .lock()
                .entry(self.place)
                .or_default()
                .extend(failures.iter().cloned());
            record_metadata(self.consumer, failures);
        }
    }

    /// The final result already owns its publication copy. Register only the
    /// cancellation fallback, excluding facts registered during earlier reads.
    fn unregistered(self, mut failures: Vec<ObservationFailure>) -> Vec<ObservationFailure> {
        if !failures.is_empty()
            && let Some(pending) = self.page.0.lock().get_mut(&self.place)
        {
            // The usual complete history already owns this exact prefix.
            // Neither registration nor page assembly needs a second merge.
            if *pending == failures {
                pending.clear();
                failures.clear();
            } else {
                retain_new(&mut failures, pending.iter());
            }
        }
        failures
    }
}

/// Keep the original order. A retry can overlap an entire version history,
/// so index the borrowed facts once per merge, scoped to this child.
pub(super) fn retain_new<'a>(
    failures: &mut Vec<ObservationFailure>,
    mut known: impl Iterator<Item = &'a ObservationFailure>,
) {
    fn key(f: &ObservationFailure) -> (&StoragePath, &SourceVersion, MetadataFamily, u8, u8) {
        (
            &f.path,
            &f.version,
            f.family,
            f.class as u8,
            f.transience as u8,
        )
    }
    if let [only] = failures.as_slice() {
        if known.any(|fact| fact == only) {
            failures.clear();
        }
        return;
    }
    let seen: HashSet<_> = known.map(key).collect();
    if !seen.is_empty() {
        failures.retain(|fact| !seen.contains(&key(fact)));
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
        Ok(entry) => record_metadata(
            facts.consumer,
            facts.unregistered(observation_failures(entry)),
        ),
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

#[test]
fn history_retry_registers_only_new_facts_and_keeps_the_previous_attempt() {
    use crate::model::Transience;
    use std::num::NonZeroUsize;

    let consumer = ConsumerState::new(
        NonZeroUsize::MIN,
        1,
        &tokio_util::sync::CancellationToken::new(),
    );
    let page = PageFacts::default();
    let child = page.child(0, &consumer);
    let failure = |version: &str, class| ObservationFailure {
        path: StoragePath::new("key").unwrap_or_else(|e| panic!("{e}")),
        family: MetadataFamily::Tags,
        version: SourceVersion::Id(version.to_owned()),
        class,
        transience: Transience::Permanent,
    };
    let earlier = failure("old", FailureClass::PermissionDenied);
    let changed = failure("old", FailureClass::Protocol);
    let later = failure("new", FailureClass::PermissionDenied);
    let first = child.history();
    first(vec![earlier.clone()]);
    let retry = child.history();
    retry(vec![earlier.clone(), changed.clone()]);
    retry(vec![later.clone()]);
    let expected = [earlier, changed, later];
    assert_eq!(page.take(0), expected);
    for fact in expected {
        assert_eq!(
            consumer.next_diagnostic(),
            Some(TraversalItem::ObservationFailure(Box::new(fact)))
        );
    }
    assert!(consumer.next_diagnostic().is_none());
}
