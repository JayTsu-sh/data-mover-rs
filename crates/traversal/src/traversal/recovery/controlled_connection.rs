//! The reconnect window belongs to the traversal, not to each parked listing or read.

use std::sync::{
    Arc, OnceLock, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;
use std::{fmt, future::Future};

use parking_lot::Mutex;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, watch};
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::CancellationToken;

use super::{
    RecoveryCounters, TraversalReconnect, TraversalRecoveryPolicy, TraversalRecoveryState,
    final_failure,
};
use crate::model::{
    BackendSessionFailure, FailureClass, MetadataCapabilities, MetadataFamily, Operation,
    TimestampField, Transience,
};
use crate::storage::{BackendConnectError, CapabilityUnavailable, Storage, StorageRoleFailure};
use crate::traversal::scan::RetainedOperation;
use crate::traversal::{RemoteScanFailure, ScanFailureSignal};

const RECONNECT_DELAY: Duration = Duration::from_millis(25);

#[derive(Clone)]
pub(in crate::traversal) struct LeaseGeneration(Arc<Generation>);

struct Generation {
    retired_by: OnceLock<Arc<Window>>,
}

impl fmt::Debug for LeaseGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LeaseGeneration")
            .finish_non_exhaustive()
    }
}

impl PartialEq for LeaseGeneration {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for LeaseGeneration {}

#[derive(Clone)]
pub(in crate::traversal) struct Lease {
    pub(in crate::traversal) storage: Arc<Storage>,
    generation: LeaseGeneration,
}

impl Lease {
    fn new(storage: Storage) -> Self {
        Self {
            storage: Arc::new(storage),
            generation: LeaseGeneration(Arc::new(Generation {
                retired_by: OnceLock::new(),
            })),
        }
    }

    pub(in crate::traversal) fn generation(&self) -> LeaseGeneration {
        self.generation.clone()
    }

    fn same_generation(&self, other: &Self) -> bool {
        self.generation == other.generation
    }
}

pub(in crate::traversal) struct Retry {
    pub(in crate::traversal) lease: Lease,
    pub(in crate::traversal) deadline: Instant,
    window: Arc<Window>,
    // A retry on a connection already recovered by another operation has no reservation.
    pending: Option<Arc<Verification>>,
}

struct Verification {
    shared: Weak<Shared>,
    window: Arc<Window>,
    pending: AtomicBool,
}

impl Drop for Verification {
    fn drop(&mut self) {
        if self.pending.load(Ordering::Relaxed)
            && let Some(shared) = self.shared.upgrade()
            && let Some(active) = shared.state.lock().active.as_mut()
            && Arc::ptr_eq(&active.window, &self.window)
        {
            active.pending -= 1;
            active.abandoned = true;
        }
    }
}

struct Window {
    first: RemoteScanFailure,
    deadline: Instant,
    attempts: AtomicU64,
    recovered: AtomicBool,
}

impl Window {
    fn failure(&self) -> StorageRoleFailure {
        StorageRoleFailure::Session(final_failure(&self.first))
    }
}

struct Active {
    window: Arc<Window>,
    pending: usize,
    abandoned: bool,
    verified: Option<LeaseGeneration>,
}

impl Active {
    fn new(window: Arc<Window>) -> Self {
        Self {
            window,
            pending: 0,
            abandoned: false,
            verified: None,
        }
    }

    fn reserve(&mut self, shared: &Arc<Shared>) -> Arc<Verification> {
        self.pending += 1;
        Arc::new(Verification {
            shared: Arc::downgrade(shared),
            window: self.window.clone(),
            pending: AtomicBool::new(true),
        })
    }
}

struct Terminal {
    first: RemoteScanFailure,
    reason: StorageRoleFailure,
}

struct State {
    connection: Lease,
    active: Option<Active>,
    terminal: Option<Terminal>,
}

struct Shared {
    // A disconnected role can invalidate its capability cache. All generations
    // must match the snapshot used to admit this session, including retries.
    initial_metadata: MetadataCapabilities,
    policy: TraversalRecoveryPolicy,
    reconnect: TraversalReconnect,
    status: watch::Sender<TraversalRecoveryState>,
    failure: ScanFailureSignal,
    counters: Arc<RecoveryCounters>,
    cancel: CancellationToken,
    ended: CancellationToken,
    state: Mutex<State>,
    connecting: Arc<AsyncMutex<()>>,
}

#[derive(Clone)]
pub(in crate::traversal) struct Connection(Arc<Shared>);

impl Connection {
    pub(super) fn new(
        initial: &Storage,
        policy: TraversalRecoveryPolicy,
        reconnect: TraversalReconnect,
        status: watch::Sender<TraversalRecoveryState>,
        failure: ScanFailureSignal,
        counters: Arc<RecoveryCounters>,
        cancel: CancellationToken,
    ) -> Result<Self, CapabilityUnavailable> {
        Ok(Self(Arc::new(Shared {
            initial_metadata: initial.metadata()?.observation_capabilities(),
            policy,
            reconnect,
            status,
            failure,
            counters,
            cancel,
            ended: CancellationToken::new(),
            state: Mutex::new(State {
                connection: Lease::new(initial.clone()),
                active: None,
                terminal: None,
            }),
            connecting: Arc::new(AsyncMutex::new(())),
        })))
    }

    pub(in crate::traversal) fn initial_metadata(&self) -> MetadataCapabilities {
        self.0.initial_metadata
    }

    pub(in crate::traversal) fn lease(&self) -> Lease {
        self.0.state.lock().connection.clone()
    }

    pub(in crate::traversal) fn read_guard(&self, storage: &Storage) -> ScanFailureSignal {
        let mut guard = ScanFailureSignal::new(storage.kind(), self.operation_timeout());
        guard.native_limit.clone_from(&self.0.failure.native_limit);
        guard
    }

    pub(super) async fn retained_read<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Option<T> {
        self.0.failure.retained_read(work).await
    }

    pub(in crate::traversal) fn operation_timeout(&self) -> Option<Duration> {
        self.0.policy.operation_timeout
    }

    pub(in crate::traversal) fn cancel(&self) -> &CancellationToken {
        &self.0.cancel
    }

    pub(in crate::traversal) async fn retry(
        &self,
        lease: &Lease,
        failure: RemoteScanFailure,
    ) -> Result<Retry, StorageRoleFailure> {
        let started = Instant::now();
        let retry = self.join(lease, failure, started)?;
        self.replace(retry).await
    }

    pub(in crate::traversal) async fn again(
        &self,
        retry: &Retry,
        _failure: RemoteScanFailure,
    ) -> Result<Retry, StorageRoleFailure> {
        let mut next = Retry {
            lease: retry.lease.clone(),
            deadline: retry.deadline,
            window: retry.window.clone(),
            pending: retry.pending.clone(),
        };
        if next.pending.is_none() {
            self.reserve_replacement(&mut next)?;
        }
        self.replace(next).await
    }

    fn reserve_replacement(&self, retry: &mut Retry) -> Result<(), StorageRoleFailure> {
        let mut state = self.0.state.lock();
        self.check_retry(&mut state, retry)?;
        if !retry.lease.same_generation(&state.connection) {
            return Ok(());
        }
        // A late read of an old generation can adopt a newer connection, but must use
        // the original window even if replay itself encounters another network error.
        let active = state
            .active
            .get_or_insert_with(|| Active::new(retry.window.clone()));
        retry.deadline = retry.deadline.min(active.window.deadline);
        retry.pending = Some(active.reserve(&self.0));
        Ok(())
    }

    fn join(
        &self,
        lease: &Lease,
        first: RemoteScanFailure,
        started: Instant,
    ) -> Result<Retry, StorageRoleFailure> {
        let mut state = self.0.state.lock();
        check(&state, self.cancel())?;
        let retired = lease.generation.0.retired_by.get();
        if state.active.is_none() && retired.is_none() {
            self.0.counters.fault();
            self.0
                .status
                .send_replace(TraversalRecoveryState::Recovering {
                    first_failure: first.clone(),
                    attempt: 0,
                });
            state.active = Some(Active::new(Arc::new(self.window(first, started))));
        }
        let (window, pending) = match (state.active.as_mut(), retired) {
            (Some(active), None) => (active.window.clone(), Some(active.reserve(&self.0))),
            (Some(active), Some(window)) if Arc::ptr_eq(&active.window, window) => {
                (window.clone(), Some(active.reserve(&self.0)))
            }
            (_, Some(window)) => (window.clone(), None),
            (None, None) => {
                return Err(session_failure(
                    FailureClass::Internal,
                    "missing recovery window",
                ));
            }
        };
        Ok(Retry {
            lease: lease.clone(),
            deadline: window.deadline,
            window,
            pending,
        })
    }

    fn window(&self, first: RemoteScanFailure, started: Instant) -> Window {
        Window {
            first,
            deadline: started
                .checked_add(self.0.policy.recovery_window)
                .unwrap_or(started),
            attempts: AtomicU64::new(0),
            recovered: AtomicBool::new(false),
        }
    }

    async fn replace(&self, mut retry: Retry) -> Result<Retry, StorageRoleFailure> {
        let current = self.current_for(&retry)?;
        if !retry.lease.same_generation(&current) {
            retry.lease = current;
            return Ok(retry);
        }
        let connect = self
            .wait(&retry, self.0.connecting.clone().lock_owned())
            .await?;
        let current = self.current_for(&retry)?;
        retry.lease = if retry.lease.same_generation(&current) {
            self.reconnect(&retry, connect).await?
        } else {
            current
        };
        Ok(retry)
    }

    async fn reconnect(
        &self,
        retry: &Retry,
        mut guard: OwnedMutexGuard<()>,
    ) -> Result<Lease, StorageRoleFailure> {
        loop {
            self.wait(retry, sleep(RECONNECT_DELAY)).await?;
            self.register_attempt(retry)?;
            let connect = (self.0.reconnect)();
            // If this caller is dropped, the detached native reconnect retains the gate
            // until its cleanup completes. Other readers cannot begin another one meanwhile.
            let mut operation = RetainedOperation::new(async move { (connect.await, guard) });
            let (result, returned_guard) = self.wait(retry, operation.wait()).await?;
            guard = returned_guard;
            match result {
                Ok(storage)
                    if same_storage(&retry.lease.storage, &storage, self.0.initial_metadata) =>
                {
                    return self.install(retry, storage);
                }
                Ok(_) => {
                    let error = session_failure(
                        FailureClass::Conflict,
                        "reconnected storage does not have the original traversal identity and capabilities",
                    );
                    return Err(self.fail(&retry.window, error));
                }
                Err(error) => {
                    if let Some(error) = permanent_connect_failure(&error) {
                        return Err(self.fail(&retry.window, error));
                    }
                }
            }
        }
    }

    fn install(&self, retry: &Retry, storage: Storage) -> Result<Lease, StorageRoleFailure> {
        let mut state = self.0.state.lock();
        self.check_retry(&mut state, retry)?;
        let window = state
            .active
            .as_ref()
            .map_or_else(|| retry.window.clone(), |active| active.window.clone());
        let _ = state.connection.generation.0.retired_by.set(window);
        let lease = Lease::new(storage);
        state.connection = lease.clone();
        Ok(lease)
    }

    fn register_attempt(&self, retry: &Retry) -> Result<(), StorageRoleFailure> {
        let mut state = self.0.state.lock();
        self.check_retry(&mut state, retry)?;
        if let Some(active) = &state.active {
            let attempt = active
                .window
                .attempts
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            self.0.counters.attempt();
            self.0
                .status
                .send_replace(TraversalRecoveryState::Recovering {
                    first_failure: active.window.first.clone(),
                    attempt,
                });
            Ok(())
        } else {
            Err(self.fail_locked(&mut state, &retry.window, retry.window.failure()))
        }
    }

    fn current_for(&self, retry: &Retry) -> Result<Lease, StorageRoleFailure> {
        let mut state = self.0.state.lock();
        self.check_retry(&mut state, retry)?;
        Ok(state.connection.clone())
    }

    fn check_retry(&self, state: &mut State, retry: &Retry) -> Result<(), StorageRoleFailure> {
        check(state, self.cancel())?;
        if Instant::now() >= retry.deadline {
            return Err(self.fail_locked(state, &retry.window, retry.window.failure()));
        }
        Ok(())
    }

    async fn wait<T>(
        &self,
        retry: &Retry,
        work: impl Future<Output = T>,
    ) -> Result<T, StorageRoleFailure> {
        tokio::select! {
            biased;
            () = self.cancel().cancelled() => Err(cancelled()),
            () = self.0.ended.cancelled() => Err(self.terminal(retry)),
            () = sleep_until(retry.deadline) => Err(self.terminal(retry)),
            result = work => Ok(result),
        }
    }

    pub(in crate::traversal) fn verified(&self, retry: &Retry) -> Result<(), StorageRoleFailure> {
        let mut state = self.0.state.lock();
        self.check_retry(&mut state, retry)?;
        let current = retry.lease.same_generation(&state.connection);
        if let Some(active) = state.active.as_mut()
            && let Some(verification) = &retry.pending
            && Arc::ptr_eq(&active.window, &verification.window)
        {
            if verification.pending.swap(false, Ordering::Relaxed) {
                active.pending -= 1;
            }
            if current {
                active.verified = Some(retry.lease.generation());
            }
        }
        if state.active.as_ref().is_some_and(|active| {
            active.pending == 0
                && !active.abandoned
                && active
                    .verified
                    .as_ref()
                    .is_some_and(|generation| generation == &state.connection.generation)
        }) && let Some(active) = state.active.take()
        {
            if !active.window.recovered.swap(true, Ordering::Relaxed) {
                self.0.counters.recovered();
            }
            self.0.status.send_replace(TraversalRecoveryState::Running {
                recoveries: self.0.counters.snapshot().successful_recoveries,
            });
        }
        Ok(())
    }

    pub(in crate::traversal) fn terminal(&self, retry: &Retry) -> StorageRoleFailure {
        self.fail(&retry.window, retry.window.failure())
    }

    pub(in crate::traversal) fn refuse(
        &self,
        retry: &Retry,
        reason: StorageRoleFailure,
    ) -> StorageRoleFailure {
        self.fail(&retry.window, reason)
    }

    pub(in crate::traversal) fn publish_terminal(&self) -> Option<StorageRoleFailure> {
        if let Some(terminal) = &self.0.state.lock().terminal {
            self.0.failure.publish_failure(terminal.first.clone());
            self.0.status.send_replace(TraversalRecoveryState::Failed {
                failure: terminal.first.clone(),
            });
            return Some(terminal.reason.clone());
        }
        None
    }

    pub(in crate::traversal) fn reject(
        &self,
        lease: &Lease,
        failure: RemoteScanFailure,
        reason: Option<StorageRoleFailure>,
    ) -> StorageRoleFailure {
        match self.join(lease, failure, Instant::now()) {
            Ok(retry) => match reason {
                Some(error) => self.refuse(&retry, error),
                None => self.terminal(&retry),
            },
            Err(error) => error,
        }
    }

    fn fail(&self, window: &Window, error: StorageRoleFailure) -> StorageRoleFailure {
        let mut state = self.0.state.lock();
        self.fail_locked(&mut state, window, error)
    }

    fn fail_locked(
        &self,
        state: &mut State,
        window: &Window,
        error: StorageRoleFailure,
    ) -> StorageRoleFailure {
        if let Err(err) = check(state, self.cancel()) {
            return err;
        }
        state.terminal = Some(Terminal {
            first: window.first.clone(),
            reason: error.clone(),
        });
        state.active = None;
        self.0.ended.cancel();
        error
    }
}

fn check(state: &State, cancel: &CancellationToken) -> Result<(), StorageRoleFailure> {
    if cancel.is_cancelled() {
        return Err(cancelled());
    }
    state
        .terminal
        .as_ref()
        .map_or(Ok(()), |terminal| Err(terminal.reason.clone()))
}

fn cancelled() -> StorageRoleFailure {
    session_failure(
        FailureClass::Cancelled,
        "controlled traversal cancelled during recovery",
    )
}

fn session_failure(class: FailureClass, diagnostic: &'static str) -> StorageRoleFailure {
    StorageRoleFailure::Session(
        BackendSessionFailure::new(
            Operation::Traverse,
            class,
            Transience::Permanent,
            diagnostic,
        )
        .unwrap_or_else(|_| unreachable!("static controlled recovery diagnostic")),
    )
}

fn permanent_connect_failure(error: &BackendConnectError) -> Option<StorageRoleFailure> {
    if error.is_not_compiled() {
        return Some(session_failure(
            FailureClass::Unsupported,
            "reconnect backend is unavailable",
        ));
    }
    if error.session_failure().is_none() {
        return Some(session_failure(
            FailureClass::Protocol,
            "backend reconnect returned no retry classification",
        ));
    }
    error
        .session_failure()
        .filter(|cause| {
            !matches!(
                cause.class(),
                FailureClass::Connectivity | FailureClass::Timeout | FailureClass::Throttled
            ) || cause.transience() == Transience::Permanent
        })
        .cloned()
        .map(StorageRoleFailure::Session)
}

fn same_storage(initial: &Storage, other: &Storage, before: MetadataCapabilities) -> bool {
    if initial.identity() != other.identity() {
        return false;
    }
    let (Ok(initial_ns), Ok(other_ns)) = (initial.namespace(), other.namespace()) else {
        return false;
    };
    let Ok(other_meta) = other.metadata() else {
        return false;
    };
    // Compare what the roles can observe. A field may inherit the same support
    // that the replacement role declares explicitly (or vice versa).
    let after = other_meta.observation_capabilities();
    initial_ns.capabilities() == other_ns.capabilities()
        && initial_ns.listing_resume_key() == other_ns.listing_resume_key()
        && initial_ns.parked_listing_limit() == other_ns.parked_listing_limit()
        && initial_ns.rename_context() == other_ns.rename_context()
        && MetadataFamily::ALL
            .into_iter()
            .all(|family| before.support(family) == after.support(family))
        && TimestampField::ALL.into_iter().all(|field| {
            before.timestamp_field_support(field) == after.timestamp_field_support(field)
        })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
