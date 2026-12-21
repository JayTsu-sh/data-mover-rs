//! One page at a time per node; existing listing and observation lifetimes remain owned.
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::Semaphore;

use super::super::Shared;
use super::super::stream::{self, Arrival};
use super::arena::Key;
use super::resources::PageCharge;
use super::{ListingState, Node, source_failure};
use crate::model::FailureClass;
use crate::storage::StorageRoleFailure;
use crate::traversal::consumer::ConsumerState;
use crate::traversal::{ScanFailure, TraversalItem, TraversalTerminalFailure};

pub(super) struct Read {
    pub(super) key: Key,
    pub(super) node: Box<Node>,
    pub(super) eof: bool,
    pub(super) result: Result<(), TraversalTerminalFailure>,
}

pub(super) fn page(
    key: Key,
    mut node: Box<Node>,
    shared: Arc<Shared>,
    budget: Arc<Semaphore>,
    consumer: Arc<ConsumerState>,
    charge: PageCharge,
) -> BoxFuture<'static, Read> {
    async move {
        let result = async {
            let next = match &mut node.boundary {
                ListingState::Listing(stream) => tokio::select! {
                    biased;
                    () = consumer.stopped.cancelled() => return Ok(false),
                    next = stream.next() => next.transpose().map(|page| page.map(|page| (page, None))),
                },
                ListingState::Recovering(stream) => {
                    let mut rejected = None;
                    let next = stream.next_accounted(&mut |page, cause| {
                        if let Err(error) = charge.resize(super::resources::page_bytes(page)) {
                            consumer.record_failure(error);
                            return false;
                        }
                        if let Some(cause) = cause {
                            let terminal = TraversalTerminalFailure::ConsumerSource(Box::new(cause.clone()));
                            let diagnostics = page.failures.iter()
                                .filter(|child| !child.is_vanished())
                                .map(|child| TraversalItem::Failure(Box::new(ScanFailure::child(child.failure.clone()))))
                                .collect();
                            consumer.record_observation(diagnostics, Some(terminal.clone()));
                            rejected = Some(terminal);
                        }
                        true
                    }).await;
                    // The failure belongs to the children, not to the directory listing.
                    if let Some(terminal) = rejected {
                        return Err(terminal);
                    }
                    next.map(|page| page.map(|(page, generation)| (page, Some(generation))))
                }
                ListingState::PolicyBoundary => return Ok(true),
            };
            match next {
                Ok(Some((page, generation))) => {
                    node.page =
                        super::page::prepare(&shared, &budget, &consumer, &mut node, page, generation.as_ref(), charge)
                            .await?;
                    Ok(false)
                }
                Err(failure) if consumer.stopped.is_cancelled() && match &failure {
                    StorageRoleFailure::Entry(error) => error.class() == FailureClass::Cancelled,
                    StorageRoleFailure::Session(error) => error.class() == FailureClass::Cancelled,
                } => Ok(false),
                Err(failure) => Err(record_listing_failure(&consumer, &node, failure)),
                Ok(None) => {
                    node.boundary = ListingState::PolicyBoundary;
                    Ok(true)
                }
            }
        }
        .await;
        let (eof, result) = match result {
            Ok(eof) => (eof, Ok(())),
            Err(error) => (false, Err(error)),
        };
        Read {
            key,
            node,
            eof,
            result,
        }
    }
    .boxed()
}

fn record_listing_failure(
    consumer: &ConsumerState,
    node: &Node,
    failure: StorageRoleFailure,
) -> TraversalTerminalFailure {
    let (error, diagnostics) = match stream::failed(&node.work.path, failure) {
        Arrival::Failed(failure) => {
            let error = source_failure(StorageRoleFailure::Entry(failure.clone()));
            let item = TraversalItem::Failure(Box::new(ScanFailure::listing(
                node.work.path.clone(),
                failure,
                node.counts.listed,
            )));
            (error, vec![item])
        }
        Arrival::Terminal(error) => (error, Vec::new()),
        _ => (TraversalTerminalFailure::Internal, Vec::new()),
    };
    consumer.record_observation(diagnostics, Some(error.clone()));
    error
}
