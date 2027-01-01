//! One bounded reconnect/target probe runs alongside safe draining of the old attempt.
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{oneshot, watch};
use tokio::time::sleep;
use tokio_util::task::AbortOnDropHandle;

use super::{Ready, RecoveryCounters, TraversalReconnect, TraversalRecoveryState};
use crate::storage::Storage;
use crate::traversal::scan::{RecoveryBudget, RecoveryTarget, RetainedOperation};
use crate::traversal::{RemoteScanFailure, ScanFailureSignal, TraversalRequest};

pub(super) struct Probe {
    pub(super) result: oneshot::Receiver<Option<Ready>>,
    _task: AbortOnDropHandle<()>,
}

pub(super) struct ProbeContext {
    pub(super) counters: Arc<RecoveryCounters>,
    pub(super) first: RemoteScanFailure,
    pub(super) target: Option<RecoveryTarget>,
    pub(super) budget: RecoveryBudget,
    pub(super) operation_timeout: Option<Duration>,
    pub(super) reconnect: TraversalReconnect,
    pub(super) request: TraversalRequest,
    pub(super) state: watch::Sender<TraversalRecoveryState>,
    pub(super) failure: ScanFailureSignal,
    pub(super) recoveries: u64,
}

impl ProbeContext {
    pub(super) fn spawn(self) -> Probe {
        let (send, result) = oneshot::channel();
        let task = tokio::spawn(async move {
            let ready = self.run().await;
            if ready.is_some() && !self.budget.is_exhausted() {
                self.counters.recovered();
                self.budget.complete();
                self.state.send_replace(TraversalRecoveryState::Running {
                    recoveries: self.recoveries,
                });
                let _ = send.send(ready);
            } else {
                self.budget.exhaust();
                if !self.request.cancel.is_cancelled() && self.budget.refusal().is_none() {
                    self.failure.publish_failure(self.first.clone());
                    self.state.send_replace(TraversalRecoveryState::Failed {
                        failure: self.first.clone(),
                    });
                }
                let _ = send.send(None);
            }
        });
        Probe {
            result,
            _task: AbortOnDropHandle::new(task),
        }
    }

    async fn run(&self) -> Option<Ready> {
        let mut attempt = 0_u64;
        loop {
            attempt = attempt.saturating_add(1);
            self.state.send_replace(TraversalRecoveryState::Recovering {
                first_failure: self.first.clone(),
                attempt,
            });
            tokio::select! {
                biased;
                () = self.request.cancel.cancelled() => return None,
                () = self.budget.exhausted() => return None,
                () = sleep(Duration::from_millis(25)) => {},
            }
            self.counters.attempt();
            self.state.send_modify(|_| {});
            let mut connect = RetainedOperation::new((self.reconnect)());
            let storage = tokio::select! {
                biased;
                () = self.request.cancel.cancelled() => return None,
                () = self.budget.exhausted() => return None,
                result = connect.wait() => result,
            };
            let Ok(storage) = storage else { continue };
            let Ok((source, guard)) = ScanFailureSignal::source(&storage, self.operation_timeout)
            else {
                continue;
            };
            // Never probe an inadmissible connection. The probe itself may update the
            // role's capability cache, so seal the replay policy before publishing success.
            let admit = || {
                source
                    .validate_metadata(&self.request)
                    .inspect_err(|error| self.budget.refuse(*error))
                    .ok()
            };
            admit()?;
            if self.verify(&storage, &guard).await {
                let admission = admit()?;
                return Some(Ready {
                    source,
                    signal: guard,
                    admission,
                });
            }
        }
    }

    async fn verify(&self, storage: &Storage, guard: &ScanFailureSignal) -> bool {
        let Some(target) = self.target.clone() else {
            return false;
        };
        guard.watch_recovery(target.clone(), self.budget.clone());
        let verified = tokio::select! {
            biased;
            () = self.request.cancel.cancelled() => return false,
            () = self.budget.exhausted() => return false,
            result = target.probe(storage, guard, self.request.cancel.child_token()) => result,
        };
        verified && guard.failure().is_none() && !self.budget.is_exhausted()
    }
}
