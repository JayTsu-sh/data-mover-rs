//! Reuse ordinary page admission, observations, filtering, diagnostics and counts.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use tokio::sync::Semaphore;

use super::super::observe::{Listed, ObservationError, Pending};
use super::super::output::{ChildItem, tally_child};
use super::super::stream::{self, Batch, Child, Page, Slot};
use super::super::unordered::page_io;
use super::super::{Deferred, DirectoryWork, Shared, decide_listed, immediate_decision, resolve};
use super::Node;
use super::diagnostics::PageFacts;
use super::resources::{self, Held, PageCharge};
use crate::model::{EntryKind, ObservationPlan, ObservedEntry};
use crate::storage::ListingPage;
use crate::traversal::consumer::ConsumerState;
use crate::traversal::recovery::controlled_connection::LeaseGeneration;
use crate::traversal::{ScanFailure, TraversalItem, TraversalTerminalFailure};

/// A single child's facts and work are published without another child's prefix in between.
pub(super) enum Bundle {
    One(Option<TraversalItem>),
    Many(VecDeque<TraversalItem>),
}

impl Bundle {
    pub(super) fn iter(&self) -> impl Iterator<Item = &TraversalItem> {
        let (one, many) = match self {
            Self::One(item) => (item.as_ref(), None),
            Self::Many(items) => (None, Some(items)),
        };
        one.into_iter()
            .chain(many.into_iter().flat_map(|items| items.iter()))
    }
    pub(super) fn pop(&mut self) -> Option<TraversalItem> {
        match self {
            Self::One(item) => item.take(),
            Self::Many(items) => items.pop_front(),
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }
    pub(super) fn entries(&self) -> usize {
        self.iter()
            .filter(|item| matches!(item, TraversalItem::Entry(_)))
            .count()
    }
    pub(super) fn entry(&self) -> Option<&ObservedEntry> {
        self.iter().find_map(|item| {
            if let TraversalItem::Entry(entry) = item {
                Some(&**entry)
            } else {
                None
            }
        })
    }
    fn bytes(&self) -> usize {
        let storage = match self {
            Self::One(_) => 0,
            Self::Many(items) => items
                .capacity()
                .saturating_mul(std::mem::size_of::<TraversalItem>()),
        };
        self.iter()
            .map(resources::item_bytes)
            .fold(storage, usize::saturating_add)
    }
}

#[derive(Default)]
pub(super) struct Prepared {
    pub(super) items: VecDeque<Held<Bundle>>,
    pub(super) below: Vec<Held<DirectoryWork>>,
    pub(super) statistics: Option<Held<TraversalItem>>,
    pub(super) terminal: Option<TraversalTerminalFailure>,
    _storage: Option<PageCharge>,
}

#[derive(Default)]
struct Draft {
    below: Vec<DirectoryWork>,
    terminal: Option<TraversalTerminalFailure>,
}

enum Settled {
    Filtered(Vec<crate::traversal::ObservationFailure>),
    Observed(
        Result<Box<ObservedEntry>, ObservationError>,
        Option<Deferred>,
        EntryKind,
    ),
    Pending(Option<Deferred>, EntryKind),
}

pub(super) async fn prepare(
    shared: &Arc<Shared>,
    budget: &Arc<Semaphore>,
    consumer: &Arc<ConsumerState>,
    node: &mut Node,
    raw: ListingPage,
    generation: Option<&LeaseGeneration>,
    charge: PageCharge,
) -> Result<Prepared, TraversalTerminalFailure> {
    let pending = Arc::new(PageFacts::default());
    let raw_bytes = resources::page_bytes(&raw);
    let Page {
        batch: Batch {
            failures,
            children,
            statistics,
        },
        slots,
        facts,
    } = admit_page(shared, &node.work, raw, generation, consumer, &pending).await?;
    facts.count_into(&mut node.counts);
    if let Some(counts) = node.statistics.as_mut() {
        counts.page(statistics);
    }
    let mut preparation = Preparation::new(shared, node, slots);
    for failure in failures {
        preparation.failure(failure);
    }
    let initial = preparation.bytes(&children).max(raw_bytes);
    // No extra observation starts until the acquired page and all inline facts fit.
    // Acquisition/inline preparation are a documented transient, not an allocator cap.
    node_next_credit(&mut preparation, initial);
    charge.resize(initial)?;
    let settled = observe(
        shared,
        budget,
        children,
        preparation.prepared.terminal.as_ref(),
        page_io::ControlledObservation {
            consumer: Arc::clone(consumer),
            charge: charge.clone(),
            generation: generation.cloned(),
            facts: Arc::clone(&pending),
        },
    )
    .await?;
    for (place, child) in settled.into_iter().enumerate() {
        let before = preparation.items.len();
        preparation.child(child, consumer)?;
        let mut prior = pending.take(place);
        if prior.is_empty() {
            continue;
        }
        // If a later read succeeded, the final observation no longer carries
        // the earlier failure. Keep it in the same bundle, before the entry.
        if let Some(bundle) = preparation.items.get_mut(before) {
            let current = bundle.iter().filter_map(|item| {
                #[cfg(test)]
                if let Some(visits) = &shared.probe.diagnostic_visits {
                    visits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                match item {
                    TraversalItem::ObservationFailure(failure) => Some(failure.as_ref()),
                    _ => None,
                }
            });
            super::diagnostics::retain_new(&mut prior, current);
            if !prior.is_empty() {
                let mut items: VecDeque<_> = prior
                    .into_iter()
                    .map(|fact| TraversalItem::ObservationFailure(Box::new(fact)))
                    .collect();
                while let Some(item) = bundle.pop() {
                    items.push_back(item);
                }
                *bundle = Bundle::Many(items);
            }
        } else {
            preparation.count(ChildItem::ObservationFailures(prior), None, None);
        }
    }
    node_next_credit(&mut preparation, charge.bytes());
    preparation.finish(charge)
}

fn node_next_credit(preparation: &mut Preparation<'_>, bytes: usize) {
    preparation.node.next_page_credit = preparation.node.next_page_credit.max(bytes);
}

struct Preparation<'a> {
    shared: &'a Shared,
    node: &'a mut Node,
    prepared: Draft,
    hints: HashMap<u64, Option<crate::storage::DescentHint>>,
    items: Vec<Bundle>,
}

impl<'a> Preparation<'a> {
    fn new(shared: &'a Shared, node: &'a mut Node, slots: Vec<Slot>) -> Self {
        let mut result = Self {
            shared,
            node,
            prepared: Draft::default(),
            hints: HashMap::new(),
            items: Vec::new(),
        };
        for slot in slots {
            match slot {
                Slot::Descend(work) => result.prepared.below.push(work),
                Slot::Pending { ticket, hint, .. } => {
                    result.hints.insert(ticket, hint);
                }
            }
        }
        result
    }

    fn failure(&mut self, failure: crate::model::EntryOperationFailure) {
        self.prepared.terminal.get_or_insert_with(|| {
            TraversalTerminalFailure::ConsumerSource(Box::new(failure.clone()))
        });
        self.count(
            ChildItem::Item(TraversalItem::Failure(Box::new(
                crate::traversal::ScanFailure::child(failure),
            ))),
            None,
            None,
        );
    }

    fn child(
        &mut self,
        child: Settled,
        consumer: &ConsumerState,
    ) -> Result<(), TraversalTerminalFailure> {
        let (result, deferred, kind) = match child {
            Settled::Filtered(failures) => {
                self.count(ChildItem::ObservationFailures(failures), None, None);
                return Ok(());
            }
            Settled::Observed(result, deferred, kind) => (result, deferred, kind),
            Settled::Pending(_, _) => return Err(TraversalTerminalFailure::Internal),
        };
        // A role's Cancelled result with no caller cancellation still becomes a child
        // ScanFailure below. It was deliberately not a fatal signal in page_io; retain
        // this newly resolved fact before the actor seals its failure cutoff.
        if !consumer.stopped.is_cancelled()
            && let Err(error) = &result
            && let crate::storage::StorageRoleFailure::Entry(failure) = &error.failure
            && failure.class() == crate::model::FailureClass::Cancelled
        {
            consumer.record_observation(
                vec![TraversalItem::Failure(Box::new(
                    crate::traversal::ScanFailure::child(failure.clone()),
                ))],
                None,
            );
        }
        match resolve(self.shared, result, deferred.as_ref()) {
            Ok(resolved) => self.resolved(resolved, deferred, kind),
            Err(error) => {
                self.prepared.terminal.get_or_insert(error.terminal);
                self.items.push(Bundle::Many(
                    error
                        .observations
                        .into_iter()
                        .map(|failure| TraversalItem::ObservationFailure(Box::new(failure)))
                        .collect(),
                ));
            }
        }
        Ok(())
    }

    fn resolved(
        &mut self,
        resolved: super::super::Resolved,
        deferred: Option<Deferred>,
        kind: EntryKind,
    ) {
        if let ChildItem::Item(TraversalItem::Failure(failure))
        | ChildItem::ObservedFailure { failure, .. } = &resolved.item
        {
            self.prepared.terminal.get_or_insert_with(|| {
                TraversalTerminalFailure::ConsumerSource(Box::new(failure.failure.clone()))
            });
        }
        if let Some(work) = resolved.below {
            let hint = deferred
                .and_then(|value| value.ticket)
                .and_then(|ticket| self.hints.remove(&ticket).flatten());
            self.prepared.below.push(work.with_hint(hint));
        }
        self.count(resolved.item, Some(kind), resolved.descent);
    }

    fn count(
        &mut self,
        item: ChildItem,
        kind: Option<EntryKind>,
        descent: Option<super::super::output::ChildDescent>,
    ) {
        if let Some(counts) = self.node.statistics.as_mut() {
            counts.child(&item, kind, descent);
        }
        let tallied = tally_child(
            &mut self.node.counts,
            item,
            descent,
            self.shared.probe.history_segment(),
        );
        match tallied {
            super::super::output::Tallied::Nothing => {}
            super::super::output::Tallied::One(item) => self.items.push(Bundle::One(Some(item))),
            super::super::output::Tallied::Many(items) => {
                self.items.push(Bundle::Many(items.into()));
            }
        }
    }

    fn bytes(&self, children: &VecDeque<Child>) -> usize {
        let storage = self
            .items
            .capacity()
            .saturating_mul(std::mem::size_of::<Bundle>())
            .saturating_add(
                self.prepared
                    .below
                    .capacity()
                    .saturating_mul(std::mem::size_of::<DirectoryWork>()),
            )
            .saturating_add(self.hints.capacity().saturating_mul(
                2 * std::mem::size_of::<(u64, Option<crate::storage::DescentHint>)>(),
            ))
            .saturating_add(
                children
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Child>()),
            )
            .saturating_add(children.len().saturating_mul(
                std::mem::size_of::<Settled>() + std::mem::size_of::<(usize, Box<Pending>)>(),
            ));
        let items = self.items.iter().map(Bundle::bytes);
        let below = self.prepared.below.iter().map(resources::work_bytes);
        let children = children.iter().map(|child| match child {
            Child::Filtered(failures) => failures
                .iter()
                .map(resources::observation_failure_bytes)
                .fold(0, usize::saturating_add),
            Child::Observe {
                listed: Listed::Observed(Ok(entry)),
                ..
            } => resources::entry_bytes(entry),
            Child::Observe {
                listed: Listed::Observed(Err(error)),
                ..
            } => resources::observation_error_bytes(error),
            Child::Observe {
                listed: Listed::Unobserved(entry),
                ..
            } => resources::descriptor_bytes(&entry.descriptor)
                .saturating_add(std::mem::size_of_val(&entry.rejection))
                .saturating_add(
                    entry
                        .rejection
                        .as_deref()
                        .map_or(0, resources::observation_error_bytes),
                ),
        });
        items
            .chain(below)
            .chain(children)
            .fold(storage, usize::saturating_add)
            .saturating_add(
                self.prepared
                    .terminal
                    .as_ref()
                    .map_or(0, resources::terminal_bytes),
            )
            .saturating_add(
                self.hints
                    .values()
                    .map(|hint| hint.as_ref().map_or(0, |hint| hint.as_bytes().len()))
                    .fold(0, usize::saturating_add),
            )
    }

    fn finish(self, charge: PageCharge) -> Result<Prepared, TraversalTerminalFailure> {
        let statistics = self
            .node
            .statistics
            .as_mut()
            .map(|counts| counts.snapshot(&self.node.work.path));
        let mut items = VecDeque::with_capacity(self.items.len());
        let mut below = Vec::with_capacity(self.prepared.below.len());
        let fixed = items
            .capacity()
            .saturating_mul(std::mem::size_of::<Held<Bundle>>())
            .saturating_add(
                below
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Held<DirectoryWork>>()),
            );
        let fixed = fixed.saturating_add(
            self.prepared
                .terminal
                .as_ref()
                .map_or(0, resources::terminal_bytes),
        );
        let payload = self
            .items
            .iter()
            .map(Bundle::bytes)
            .chain(self.prepared.below.iter().map(resources::work_bytes))
            .chain(statistics.iter().map(resources::item_bytes))
            .fold(fixed, usize::saturating_add);
        charge.resize(payload)?;
        for bundle in self.items {
            let bytes = bundle.bytes();
            items.push_back(charge.take(bundle, bytes)?);
        }
        for work in self.prepared.below {
            let bytes = resources::work_bytes(&work);
            below.push(charge.take(work, bytes)?);
        }
        let statistics = statistics
            .map(|item| {
                let bytes = resources::item_bytes(&item);
                charge.take(item, bytes)
            })
            .transpose()?;
        Ok(Prepared {
            items,
            below,
            statistics,
            terminal: self.prepared.terminal,
            _storage: Some(charge),
        })
    }
}

async fn observe(
    shared: &Arc<Shared>,
    budget: &Arc<Semaphore>,
    children: VecDeque<Child>,
    known_failure: Option<&TraversalTerminalFailure>,
    controlled: page_io::ControlledObservation,
) -> Result<Vec<Settled>, TraversalTerminalFailure> {
    if let Some(failure) = known_failure {
        controlled.consumer.record_failure(failure.clone());
    }
    let mut settled = Vec::with_capacity(children.len());
    let mut jobs = Vec::new();
    for (place, child) in children.into_iter().enumerate() {
        match child {
            Child::Filtered(failures) => settled.push(Settled::Filtered(failures)),
            Child::Observe {
                listed: Listed::Observed(result),
                deferred,
                kind,
            } => settled.push(Settled::Observed(result, deferred, kind)),
            Child::Observe {
                listed: Listed::Unobserved(pending),
                deferred,
                kind,
            } => {
                if known_failure.is_some() {
                    continue;
                }
                settled.push(Settled::Pending(deferred, kind));
                jobs.push((place, pending));
            }
        }
    }
    if jobs.is_empty() {
        return Ok(settled);
    }
    let expected = jobs.len();
    let halt = controlled.consumer.stopped.clone();
    let done = page_io::observe_page(shared, budget, &halt, jobs, Some(controlled))
        .await?
        .ok_or(TraversalTerminalFailure::Internal)?;
    if done.len() != expected {
        return Err(TraversalTerminalFailure::Internal);
    }
    for (place, result) in done {
        let slot = settled
            .get_mut(place)
            .ok_or(TraversalTerminalFailure::Internal)?;
        let Settled::Pending(deferred, kind) = slot else {
            return Err(TraversalTerminalFailure::Internal);
        };
        *slot = Settled::Observed(result, deferred.take(), *kind);
    }
    Ok(settled)
}

// Record each fact before the next dependency can suspend for a reconnect.
// Delivery retires the registered copy. Cancellation drains just the pending facts.
async fn admit_page(
    shared: &Shared,
    work: &DirectoryWork,
    raw: ListingPage,
    generation: Option<&LeaseGeneration>,
    consumer: &ConsumerState,
    pending: &PageFacts,
) -> Result<Page, TraversalTerminalFailure> {
    let (mut page, entries) = stream::page_parts(work, raw);
    for failure in &page.batch.failures {
        consumer.record_observation(
            vec![TraversalItem::Failure(Box::new(ScanFailure::child(
                failure.clone(),
            )))],
            Some(TraversalTerminalFailure::ConsumerSource(Box::new(
                failure.clone(),
            ))),
        );
    }
    let needs_metadata = work.filter_children
        && shared
            .policy
            .observation_plan
            .only(shared.policy.requirements)
            != ObservationPlan::default();
    for (descriptor, hint) in entries {
        let index = page.batch.children.len();
        let child_facts = pending.child(index, consumer);
        let decision = match (&shared.controlled_recovery, generation) {
            (Some(connection), Some(origin)) if needs_metadata => {
                super::read::dependencies(connection, shared, &descriptor, origin, child_facts)
                    .await
                    .inspect_err(|error| {
                        super::diagnostics::record_role_failure(consumer, error, Vec::new());
                    })
                    .map_err(super::source_failure)?
                    .map(|data| {
                        data.map(|metadata| decide_listed(shared, work, &descriptor, metadata))
                    })
            }
            _ => {
                let decision = immediate_decision(shared, work, &descriptor);
                // The filter has already seen these facts. A queued child may
                // never acquire an observation permit before cancellation.
                if let Ok(Some((_, metadata))) = &decision {
                    child_facts.record(super::super::output::metadata_failures(
                        &descriptor.path,
                        descriptor.version(),
                        metadata,
                    ));
                }
                decision
            }
        };
        stream::prepare_child(
            shared, work, descriptor, hint, generation, decision, &mut page,
        );
        match page.batch.children.get(index) {
            Some(Child::Filtered(failures)) => child_facts.record(failures.clone()),
            Some(child) => register_child(child_facts, child),
            None => {
                let prior = pending.take(index);
                if !prior.is_empty() {
                    page.batch.children.push_back(Child::Filtered(prior));
                }
            }
        }
    }
    Ok(page)
}

fn register_child(facts: super::diagnostics::ChildFacts<'_>, child: &Child) {
    let Child::Observe { listed, .. } = child else {
        return;
    };
    match listed {
        Listed::Observed(result) => {
            super::diagnostics::record_observation(facts, result.as_ref().map(Box::as_ref));
        }
        Listed::Unobserved(pending) => {
            if let Some(error) = &pending.rejection {
                facts.record(error.observations.clone());
            }
        }
    }
}
