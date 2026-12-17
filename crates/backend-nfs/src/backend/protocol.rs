use std::io::ErrorKind;
use std::sync::Arc;

use nfs_rs::{Nfs4ErrorCode, NfsError};

use super::source::NfsProtocolFailure;
use crate::model::{FailureClass, NfsVersion, Transience};

pub fn dialect(version: nfs_rs::NFSVersion) -> Result<NfsVersion, NfsDialectError> {
    match version {
        nfs_rs::NFSVersion::NFSv3 => Ok(NfsVersion::V3),
        nfs_rs::NFSVersion::NFSv4p0 => Ok(NfsVersion::V4_0),
        nfs_rs::NFSVersion::NFSv4p1 => Ok(NfsVersion::V4_1),
        #[allow(deprecated)]
        nfs_rs::NFSVersion::NFSv4 | nfs_rs::NFSVersion::NFSv4p2 | nfs_rs::NFSVersion::Unknown => {
            Err(NfsDialectError)
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NfsDialectError;

pub fn classify_error(error: nfs_rs::NfsError) -> NfsProtocolFailure {
    let mut failure = classify_failure(&error);
    failure.cause = Some(Arc::new(error));
    failure
}

fn classify_failure(error: &NfsError) -> NfsProtocolFailure {
    if error.is_server_busy() {
        return with_server_status(
            NfsProtocolFailure::new(FailureClass::Throttled, Transience::Transient),
            error,
        );
    }
    if let Some(outcome) = error.operation_outcome() {
        let (class, transience) = match outcome.recovery {
            // The request got no authoritative answer. `Retry`: nfs-rs certifies sending it
            // again safe on the session it has; `Remount`: the session must be replaced.
            // `role_failure` promotes both Connectivity failures to session scope (the role
            // listing keeps a `Retry` after its first page to that listing, P7 C7).
            nfs_rs::RecoveryAction::Retry | nfs_rs::RecoveryAction::Remount => {
                let class = recovery_failure_class(error);
                (class, Transience::Transient)
            }
            // Reopen remains entry-scoped because the mounted session is usable.
            nfs_rs::RecoveryAction::Reopen => (FailureClass::Protocol, Transience::Transient),
            // A replay-sensitive mutation may already have taken effect. Do not label it
            // transient: the recovery path must observe the staged object before resuming.
            nfs_rs::RecoveryAction::VerifyThenResume => {
                (FailureClass::Protocol, Transience::Unknown)
            }
            nfs_rs::RecoveryAction::DoNotRetry => (FailureClass::Protocol, Transience::Permanent),
        };
        return with_server_status(NfsProtocolFailure::new(class, transience), error);
    }
    if let Some((class, transience)) = refused_by_state(error) {
        return with_server_status(NfsProtocolFailure::new(class, transience), error);
    }
    let (class, transience) = match error {
        nfs_rs::NfsError::Unsupported(_) => (FailureClass::Unsupported, Transience::Permanent),
        value if value.is_not_found() => (FailureClass::NotFound, Transience::Permanent),
        // A read-only export refuses every mutation the same way whatever the entry's mode: the
        // taxonomy has no read-only class, and the refusal is as permanent as `ACCES`.
        // RFC 1813 §5.2.1 defines separate MOUNT statuses.
        NfsError::Mount(
            nfs_rs::Nfs3MountErrorCode::MNT3ERR_PERM | nfs_rs::Nfs3MountErrorCode::MNT3ERR_ACCES,
        )
        | nfs_rs::NfsError::Nfs3(
            nfs_rs::Nfs3ErrorCode::NFS3ERR_ACCES
            | nfs_rs::Nfs3ErrorCode::NFS3ERR_PERM
            | nfs_rs::Nfs3ErrorCode::NFS3ERR_ROFS,
        )
        | nfs_rs::NfsError::Nfs4(
            nfs_rs::Nfs4ErrorCode::NFS4ERR_ACCESS
            | nfs_rs::Nfs4ErrorCode::NFS4ERR_PERM
            | nfs_rs::Nfs4ErrorCode::NFS4ERR_ROFS,
        ) => (FailureClass::PermissionDenied, Transience::Permanent),
        nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_NOSPC)
        | nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_NOSPC) => {
            (FailureClass::Capacity, Transience::Permanent)
        }
        nfs_rs::NfsError::InvalidInput(_) => (FailureClass::InvalidInput, Transience::Permanent),
        nfs_rs::NfsError::Io(io) if io.kind() == ErrorKind::PermissionDenied => {
            (FailureClass::PermissionDenied, Transience::Permanent)
        }
        nfs_rs::NfsError::Io(io) if io.kind() == ErrorKind::NotFound => {
            (FailureClass::NotFound, Transience::Permanent)
        }
        nfs_rs::NfsError::Io(io) if io.kind() == ErrorKind::TimedOut => {
            (FailureClass::Timeout, Transience::Transient)
        }
        value if value.is_connection_lost() => (FailureClass::Connectivity, Transience::Transient),
        nfs_rs::NfsError::Io(_) | nfs_rs::NfsError::Rpc(_) => {
            (FailureClass::Protocol, Transience::Unknown)
        }
        _ => (FailureClass::Protocol, Transience::Unknown),
    };
    with_server_status(NfsProtocolFailure::new(class, transience), error)
}

/// 修改或持久化结果未知时保留网络原因，不能将 Unknown 升级为成功。
pub(super) fn classify_mutation_error(error: NfsError) -> NfsProtocolFailure {
    let cause = recovery_failure_class(&error);
    let mut failure = classify_error(error);
    if failure.transience == Transience::Unknown
        && matches!(cause, FailureClass::Connectivity | FailureClass::Timeout)
    {
        failure.class = cause;
    }
    failure
}

/// Recovery guidance describes safe replay, while this class comes from the cause.
fn recovery_failure_class(error: &NfsError) -> FailureClass {
    if error.transport_error_kind() == Some(ErrorKind::TimedOut) {
        return FailureClass::Timeout;
    }
    if error.is_connection_lost() {
        return FailureClass::Connectivity;
    }
    match error {
        NfsError::OperationOutcome(outcome) => recovery_failure_class(&outcome.source),
        NfsError::Nfs4(
            Nfs4ErrorCode::NFS4ERR_BADSESSION
            | Nfs4ErrorCode::NFS4ERR_DEADSESSION
            | Nfs4ErrorCode::NFS4ERR_STALE_CLIENTID
            | Nfs4ErrorCode::NFS4ERR_EXPIRED,
        ) => FailureClass::Connectivity,
        _ => FailureClass::Protocol,
    }
}

/// Server statuses that refuse a request for the state it meets or the name it carries — the
/// same request cannot succeed until that changes (2026-09-27; before, `Protocol` / Unknown).
fn refused_by_state(error: &nfs_rs::NfsError) -> Option<(FailureClass, Transience)> {
    let classified = match error {
        // Existing state in the way: a non-empty directory a rename would replace, a name that
        // exists where it must not, a directory where a file must be or the reverse. The same
        // request cannot succeed until someone changes that state.
        nfs_rs::NfsError::Nfs3(
            nfs_rs::Nfs3ErrorCode::NFS3ERR_NOTEMPTY
            | nfs_rs::Nfs3ErrorCode::NFS3ERR_EXIST
            | nfs_rs::Nfs3ErrorCode::NFS3ERR_ISDIR
            | nfs_rs::Nfs3ErrorCode::NFS3ERR_NOTDIR,
        )
        | nfs_rs::NfsError::Nfs4(
            nfs_rs::Nfs4ErrorCode::NFS4ERR_NOTEMPTY
            | nfs_rs::Nfs4ErrorCode::NFS4ERR_EXIST
            | nfs_rs::Nfs4ErrorCode::NFS4ERR_ISDIR
            | nfs_rs::Nfs4ErrorCode::NFS4ERR_NOTDIR,
        ) => (FailureClass::Conflict, Transience::Permanent),
        // An NFSv4 rename or remove of a file another client holds open (like CIFS
        // `STATUS_SHARING_VIOLATION`): the holder will let go.
        nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_FILE_OPEN) => {
            (FailureClass::Conflict, Transience::Transient)
        }
        // A rename across file systems (an export spanning volumes, a snapshot): never possible.
        nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_XDEV)
        | nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_XDEV) => {
            (FailureClass::Unsupported, Transience::Permanent)
        }
        // A name or argument the server refuses (a rename into its own subtree is `INVAL`).
        nfs_rs::NfsError::Nfs3(
            nfs_rs::Nfs3ErrorCode::NFS3ERR_INVAL | nfs_rs::Nfs3ErrorCode::NFS3ERR_NAMETOOLONG,
        )
        | nfs_rs::NfsError::Nfs4(
            nfs_rs::Nfs4ErrorCode::NFS4ERR_INVAL
            | nfs_rs::Nfs4ErrorCode::NFS4ERR_NAMETOOLONG
            | nfs_rs::Nfs4ErrorCode::NFS4ERR_BADNAME,
        ) => (FailureClass::InvalidInput, Transience::Permanent),
        nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_DQUOT)
        | nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_DQUOT) => {
            (FailureClass::Capacity, Transience::Permanent)
        }
        _ => return None,
    };
    Some(classified)
}

/// Names the NFS status the server answered with, looking through the recovery wrapper nfs-rs
/// puts around it. Transport and client-side failures have none.
fn with_server_status(failure: NfsProtocolFailure, error: &nfs_rs::NfsError) -> NfsProtocolFailure {
    match error {
        NfsError::Mount(code) => failure.with_status(code),
        nfs_rs::NfsError::Nfs3(code) => failure.with_status(code),
        nfs_rs::NfsError::Nfs4(code) => failure.with_status(code),
        nfs_rs::NfsError::OperationOutcome(outcome) => with_server_status(failure, &outcome.source),
        nfs_rs::NfsError::ServerBusy(busy) => with_server_status(failure, &busy.source),
        _ => failure,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nfs_rs::{
        NFSVersion, Nfs3ErrorCode, RecoveryAction, RequestContext, RetryExhaustion, ServerBusyError,
    };

    use super::super::source::role_failure;
    use super::*;

    #[test]
    fn mount_refusal_is_permanent_and_keeps_the_server_status() {
        use nfs_rs::Nfs3MountErrorCode::{MNT3ERR_ACCES, MNT3ERR_PERM};

        for (code, name) in [
            (MNT3ERR_PERM, "MNT3ERR_PERM"),
            (MNT3ERR_ACCES, "MNT3ERR_ACCES"),
        ] {
            let failure = classify_error(NfsError::Mount(code));
            assert_eq!(failure.class, FailureClass::PermissionDenied);
            assert_eq!(failure.transience, Transience::Permanent);
            assert!(
                matches!(failure.cause.as_deref(), Some(NfsError::Mount(original)) if format!("{original:?}") == name)
            );
            assert!(failure.status.as_deref().is_some_and(|s| s.contains(name)));
        }
    }

    #[test]
    fn retry_guidance_is_not_network_evidence_for_malformed_replies() {
        for recovery in [RecoveryAction::Retry, RecoveryAction::Remount] {
            let failure = classify_error(wrapped(
                recovery,
                NfsError::Rpc("malformed response".into()),
            ));
            assert_eq!(failure.class, FailureClass::Protocol);
            assert_eq!(failure.transience, Transience::Transient);
        }
    }

    #[test]
    fn exhausted_server_busy_retains_its_class_and_original_status() {
        let busy = NfsError::ServerBusy(Box::new(ServerBusyError {
            context: RequestContext {
                operation: "readdir".into(),
                protocol: NFSVersion::NFSv3,
                request_id: None,
            },
            retries: 16,
            elapsed: Duration::from_mins(1),
            reason: RetryExhaustion::Deadline,
            source: Box::new(NfsError::Nfs3(Nfs3ErrorCode::NFS3ERR_JUKEBOX)),
        }));
        let failure = classify_error(busy);
        assert!(matches!(
            failure.cause.as_deref(),
            Some(NfsError::ServerBusy(_))
        ));
        assert_eq!(failure.class, FailureClass::Throttled);
        assert!(
            failure
                .status
                .as_deref()
                .unwrap_or_default()
                .contains("NFS3ERR_JUKEBOX")
        );
    }

    #[test]
    fn exact_dialects_are_distinct_and_ambiguous_v4_is_rejected() {
        assert_eq!(dialect(nfs_rs::NFSVersion::NFSv4p0), Ok(NfsVersion::V4_0));
        #[allow(deprecated)]
        let ambiguous = dialect(nfs_rs::NFSVersion::NFSv4);
        assert_eq!(ambiguous, Err(NfsDialectError));
    }

    #[test]
    fn role_errors_preserve_actionable_taxonomy() {
        for (error, class, transience) in [
            (
                nfs_rs::NfsError::Unsupported("ACL unavailable".to_owned()),
                FailureClass::Unsupported,
                Transience::Permanent,
            ),
            (
                nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_ACCESS),
                FailureClass::PermissionDenied,
                Transience::Permanent,
            ),
            // A refused MKDIR: the role's one-level create reaches these unwrapped.
            (
                nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_ACCES),
                FailureClass::PermissionDenied,
                Transience::Permanent,
            ),
            (
                nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_PERM),
                FailureClass::PermissionDenied,
                Transience::Permanent,
            ),
            // A read-only export (no read-only class in the taxonomy).
            (
                nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_ROFS),
                FailureClass::PermissionDenied,
                Transience::Permanent,
            ),
            (
                nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_ROFS),
                FailureClass::PermissionDenied,
                Transience::Permanent,
            ),
            // A busy server is throttling, not a protocol fault (P7 §8).
            (
                nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_DELAY),
                FailureClass::Throttled,
                Transience::Transient,
            ),
            (
                nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_JUKEBOX),
                FailureClass::Throttled,
                Transience::Transient,
            ),
            // A restarted server recovering its state: come back later, as for DELAY.
            (
                nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_GRACE),
                FailureClass::Throttled,
                Transience::Transient,
            ),
            (
                nfs_rs::NfsError::Rpc("malformed reply".to_owned()),
                FailureClass::Protocol,
                Transience::Unknown,
            ),
            // A refused chown: the metadata role's SETATTR reaches this arm unwrapped.
            (
                nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_PERM),
                FailureClass::PermissionDenied,
                Transience::Permanent,
            ),
            // The recovery wrapper decides the class before the status inside it does.
            (
                wrapped(
                    nfs_rs::RecoveryAction::DoNotRetry,
                    nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_PERM),
                ),
                FailureClass::Protocol,
                Transience::Permanent,
            ),
            (
                nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_NOENT),
                FailureClass::NotFound,
                Transience::Permanent,
            ),
            (
                nfs_rs::NfsError::Io(std::io::Error::new(
                    ErrorKind::ConnectionReset,
                    "connection reset",
                )),
                FailureClass::Connectivity,
                Transience::Transient,
            ),
        ] {
            let failure = classify_error(error);
            assert!(failure.cause.is_some());
            assert_eq!(failure.class, class);
            assert_eq!(failure.transience, transience);
        }
    }

    /// A refused RENAME and the like: state in the way, another file system, a bad name, a
    /// quota — permanent (`FILE_OPEN` aside), naming the status; before, `Protocol` / Unknown.
    #[test]
    fn refusals_for_the_state_met_are_classified() {
        let v3 = nfs_rs::NfsError::Nfs3;
        let v4 = nfs_rs::NfsError::Nfs4;
        let permanent = |class| (class, Transience::Permanent);
        for (error, expected) in [
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_NOTEMPTY),
                permanent(FailureClass::Conflict),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_NOTEMPTY),
                permanent(FailureClass::Conflict),
            ),
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_EXIST),
                permanent(FailureClass::Conflict),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_EXIST),
                permanent(FailureClass::Conflict),
            ),
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_ISDIR),
                permanent(FailureClass::Conflict),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_ISDIR),
                permanent(FailureClass::Conflict),
            ),
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_NOTDIR),
                permanent(FailureClass::Conflict),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_NOTDIR),
                permanent(FailureClass::Conflict),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_FILE_OPEN),
                (FailureClass::Conflict, Transience::Transient),
            ),
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_XDEV),
                permanent(FailureClass::Unsupported),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_XDEV),
                permanent(FailureClass::Unsupported),
            ),
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_INVAL),
                permanent(FailureClass::InvalidInput),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_INVAL),
                permanent(FailureClass::InvalidInput),
            ),
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_NAMETOOLONG),
                permanent(FailureClass::InvalidInput),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_NAMETOOLONG),
                permanent(FailureClass::InvalidInput),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_BADNAME),
                permanent(FailureClass::InvalidInput),
            ),
            (
                v3(nfs_rs::Nfs3ErrorCode::NFS3ERR_DQUOT),
                permanent(FailureClass::Capacity),
            ),
            (
                v4(nfs_rs::Nfs4ErrorCode::NFS4ERR_DQUOT),
                permanent(FailureClass::Capacity),
            ),
        ] {
            let failure = classify_error(error);
            assert_eq!((failure.class, failure.transience), expected);
            assert!(
                failure
                    .status
                    .as_deref()
                    .is_some_and(|status| status.contains("ERR_"))
            );
        }
    }

    fn outcome_error(
        outcome: nfs_rs::OperationOutcome,
        operation_class: nfs_rs::OperationClass,
        recovery: nfs_rs::RecoveryAction,
    ) -> nfs_rs::NfsError {
        nfs_rs::NfsError::OperationOutcome(Box::new(nfs_rs::OperationOutcomeError::new(
            outcome,
            operation_class,
            recovery,
            nfs_rs::RequestContext {
                operation: "test".to_owned(),
                protocol: nfs_rs::NFSVersion::NFSv4p1,
                request_id: None,
            },
            nfs_rs::NfsError::Io(std::io::Error::new(ErrorKind::TimedOut, "test timeout")),
        )))
    }

    fn wrapped(recovery: nfs_rs::RecoveryAction, source: nfs_rs::NfsError) -> nfs_rs::NfsError {
        nfs_rs::NfsError::OperationOutcome(Box::new(nfs_rs::OperationOutcomeError::new(
            nfs_rs::OperationOutcome::DefiniteFailure,
            nfs_rs::OperationClass::ReplaySensitive,
            recovery,
            nfs_rs::RequestContext {
                operation: "test".to_owned(),
                protocol: nfs_rs::NFSVersion::NFSv4p1,
                request_id: None,
            },
            source,
        )))
    }

    #[test]
    fn classify_error_keeps_the_nfs_status_name() {
        for (error, status) in [
            (
                nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_BADOWNER),
                Some("NFS4ERR_BADOWNER (bad owner)"),
            ),
            (
                nfs_rs::NfsError::Nfs3(nfs_rs::Nfs3ErrorCode::NFS3ERR_PERM),
                Some("NFS3ERR_PERM (permission denied)"),
            ),
            (
                wrapped(
                    nfs_rs::RecoveryAction::DoNotRetry,
                    nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_PERM),
                ),
                Some("NFS4ERR_PERM (permission denied)"),
            ),
            (
                nfs_rs::NfsError::Io(std::io::Error::new(
                    ErrorKind::ConnectionReset,
                    "connection reset",
                )),
                None,
            ),
        ] {
            assert_eq!(classify_error(error).status.as_deref(), status);
        }
    }

    #[test]
    fn a_refused_write_names_the_nfs_status() {
        let path = crate::model::StoragePath::new("file").unwrap_or_else(|error| panic!("{error}"));
        let refused = classify_error(nfs_rs::NfsError::Nfs4(
            nfs_rs::Nfs4ErrorCode::NFS4ERR_BADOWNER,
        ));
        let crate::storage::StorageRoleFailure::Entry(error) =
            role_failure(&path, crate::model::Operation::Metadata, refused)
        else {
            panic!("a refused write is entry-scoped");
        };
        assert_eq!(
            error.diagnostic(),
            "NFS role failed: NFS4ERR_BADOWNER (bad owner)"
        );

        let lost = classify_error(wrapped(
            nfs_rs::RecoveryAction::Remount,
            nfs_rs::NfsError::Nfs4(nfs_rs::Nfs4ErrorCode::NFS4ERR_BADSESSION),
        ));
        let crate::storage::StorageRoleFailure::Session(error) =
            role_failure(&path, crate::model::Operation::Metadata, lost)
        else {
            panic!("a lost session is session-scoped");
        };
        assert!(
            error
                .diagnostic()
                .starts_with("NFS session failed: NFS4ERR_BADSESSION ("),
            "{}",
            error.diagnostic()
        );
    }

    #[test]
    fn persistence_keeps_network_causes_without_granting_retry_safety() {
        let failure = classify_mutation_error(outcome_error(
            nfs_rs::OperationOutcome::Uncertain,
            nfs_rs::OperationClass::ReplaySensitive,
            nfs_rs::RecoveryAction::VerifyThenResume,
        ));
        assert_eq!(failure.class, FailureClass::Timeout);
        assert_eq!(failure.transience, Transience::Unknown);
        assert!(matches!(
            failure.cause.as_deref(),
            Some(NfsError::OperationOutcome(_))
        ));
        let failure = classify_mutation_error(NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_ACCESS));
        assert_eq!(failure.class, FailureClass::PermissionDenied);
        assert_eq!(failure.transience, Transience::Permanent);
    }

    #[test]
    fn wrapped_readlink_decode_keeps_detail_without_a_server_status() {
        let failed = classify_error(wrapped(
            RecoveryAction::DoNotRetry,
            NfsError::Xdr("READLINK target is not UTF-8".into()),
        ));
        assert_eq!(failed.class, FailureClass::Protocol);
        assert_eq!(failed.transience, Transience::Permanent);
        assert!(failed.status.is_none());
        assert!(matches!(
            failed.cause.as_deref(),
            Some(NfsError::OperationOutcome(_))
        ));
        let path = crate::model::StoragePath::new("link").unwrap_or_else(|error| panic!("{error}"));
        let crate::storage::StorageRoleFailure::Entry(error) =
            role_failure(&path, crate::model::Operation::Observe, failed)
        else {
            panic!("READLINK decode error remains entry scoped");
        };
        assert!(error.diagnostic().contains("READLINK target is not UTF-8"));
    }

    #[test]
    fn structured_outcomes_preserve_retry_and_verification_safety() {
        for (error, class, transience) in [
            (
                outcome_error(
                    nfs_rs::OperationOutcome::SafeToRetry,
                    nfs_rs::OperationClass::ReadOnly,
                    nfs_rs::RecoveryAction::Retry,
                ),
                FailureClass::Timeout,
                Transience::Transient,
            ),
            (
                outcome_error(
                    nfs_rs::OperationOutcome::Uncertain,
                    nfs_rs::OperationClass::ReplaySensitive,
                    nfs_rs::RecoveryAction::VerifyThenResume,
                ),
                FailureClass::Protocol,
                Transience::Unknown,
            ),
            (
                outcome_error(
                    nfs_rs::OperationOutcome::Uncertain,
                    nfs_rs::OperationClass::SessionControl,
                    nfs_rs::RecoveryAction::Remount,
                ),
                FailureClass::Timeout,
                Transience::Transient,
            ),
            (
                outcome_error(
                    nfs_rs::OperationOutcome::DefiniteFailure,
                    nfs_rs::OperationClass::ReplaySensitive,
                    nfs_rs::RecoveryAction::DoNotRetry,
                ),
                FailureClass::Protocol,
                Transience::Permanent,
            ),
        ] {
            let failure = classify_error(error);
            assert_eq!(failure.class, class);
            assert_eq!(failure.transience, transience);
        }
    }
}
