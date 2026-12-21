//! `Direct` writes to S3 (ADR-0006 C14c): the object appears at its final key inside `write`.
//!
//! A source of known size up to the single-PUT threshold T — or a directory object up to 5 GiB (P7
//! D13) — is buffered and sent as one `PutObject` at the end of `write`. On a bucket without
//! multipart uploads (an ONTAP NAS bucket, P7 §14.2) a larger one is one streamed `PutObject`
//! committing inside `write` ([`streaming`](super::streaming)). Anything else larger, or of
//! unknown size, is a multipart upload on the final key that `write` begins, fills (every part
//! with `Content-MD5`) and completes — checking the composite `ETag` when one can be computed —
//! and aborts on any failure, so a failed `Direct` write leaves no upload behind. The upload is
//! begun inside `write`, not at prepare: a transfer that fails before writing leaves nothing
//! either. Publication has nothing left to do, verification reads the final object back pinned to
//! what the write created, and discard never deletes the final key.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::super::source::{cancelled, classified_entry, entry, role_failure};
use super::super::{S3Protocol, S3ProtocolFailure, S3WriteFacts, composite_etag};
use super::completion::{
    CompletionFailure, cancel_cleanup_deadline, classify_completion, cleanup_until,
    completed_object,
};
use super::direct_cleanup::DirectCleanup;
use super::parts::{PartTarget, UploadedParts};
use super::{S3StagedDestination, cleanup_result, limits, planned_part_size, single, streaming};
use crate::model::{BackendKind, FailureClass, Operation, StoragePath, Transience};
use crate::storage::{
    ByteStream, PrepareRequest, PreparedStage, PublicationDisposition, PublicationEvidence,
    PublicationFailure, SourceDescriptor, StorageRoleFailure, VerificationEvidence, VerifyRequest,
    WriteEvidence,
};

/// The upload-id half of a multipart `Direct` stage's token; a real upload id is printable.
const DIRECT_MARKER: &str = "\u{1}direct";

/// A multipart `Direct` write to the final key.
pub(super) struct DirectUpload {
    cancel: CancellationToken,
    part_size: usize,
    /// The source's size, when known: a different byte count is never completed, since a
    /// `Direct` completion replaces the final object irreversibly.
    expected_size: Option<u64>,
    state: Mutex<DirectState>,
    cleanup: DirectCleanup,
}

#[derive(Default)]
struct DirectState {
    cleanup_deadline: Option<Instant>,
    /// The upload `write` began and has neither completed nor aborted.
    open: Option<String>,
    /// The completed object: its bytes and what the completion reported.
    written: Option<(u64, S3WriteFacts)>,
}

impl DirectUpload {
    fn lock(&self) -> MutexGuard<'_, DirectState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn upload_of(stage: &PreparedStage) -> Option<&DirectUpload> {
    stage
        .backend_state()
        .as_deref()?
        .downcast_ref::<DirectUpload>()
}

pub(super) fn cleanup_authority(stage: &PreparedStage) -> Option<&DirectCleanup> {
    if let Some(single) = single::of(stage) {
        return Some(&single.cleanup);
    }
    if let Some(streamed) = streaming::of(stage) {
        return Some(&streamed.cleanup);
    }
    upload_of(stage).map(|upload| &upload.cleanup)
}

/// What the write that made the object reported, once it is written.
fn written_facts(stage: &PreparedStage) -> Option<S3WriteFacts> {
    if let Some(streamed) = streaming::of(stage) {
        return streamed.published();
    }
    match single::of(stage) {
        Some(single) => single.published(),
        None => upload_of(stage)?
            .lock()
            .written
            .clone()
            .map(|(_, facts)| facts),
    }
}

fn not_written(path: &StoragePath, operation: Operation) -> StorageRoleFailure {
    entry(path, operation, "the S3 Direct object was not written")
}

impl<P: S3Protocol + 'static> S3StagedDestination<P> {
    pub(super) fn check_direct_inputs(
        &self,
        stage: &PreparedStage,
        inputs: Box<dyn Iterator<Item = SourceDescriptor> + Send + '_>,
    ) -> Result<(), StorageRoleFailure> {
        self.validate(stage)?;
        let path = stage.final_destination().path();
        let target = format!("{}/{path}", self.identity.stable_id());
        for source in inputs {
            let backend = source.source_identity.backend();
            if backend.kind() == BackendKind::S3
                && format!("{}/{}", backend.stable_id(), source.path) == target
            {
                return Err(classified_entry(
                    path,
                    Operation::Prepare,
                    FailureClass::Conflict,
                    Transience::Permanent,
                    "Direct archive would replace one of its source objects",
                ));
            }
        }
        Ok(())
    }
    /// A `Direct` stage: a single stage for a known size up to T, and for a directory object one
    /// request carries (P7 D13); on a bucket without multipart uploads, one streamed `PutObject`
    /// committing inside `write` (P7 §14.2); otherwise a multipart one whose upload `write`
    /// begins. None keeps recovery state.
    pub(super) async fn prepare_direct_stage(
        &self,
        request: PrepareRequest,
        cancel: &CancellationToken,
    ) -> Result<PreparedStage, StorageRoleFailure> {
        let path = request.final_destination.path().clone();
        if cancel.is_cancelled() {
            return Err(cancelled(&path, Operation::Prepare));
        }
        limits::refuse(
            self.protocol.bucket_capabilities(),
            &path,
            request.source.size,
        )?;
        if request.source.source_identity.backend() == &self.identity && request.source.path == path
        {
            return Err(classified_entry(
                &path,
                Operation::Prepare,
                FailureClass::Conflict,
                Transience::Permanent,
                "a Direct write cannot replace its own S3 source",
            ));
        }
        // No `previous` for a Direct stage: its failures report the final key changed anyway.
        let mut stage = if let Some(size) = self.single_put_size(&path, request.source.size)? {
            self.prepare_single(request, size, None)
        } else if let Some(size) = self.streamed_size(&path, request.source.size) {
            self.prepare_streaming(request, size, true).await?
        } else {
            self.direct_upload_stage(request, cancel)?
        };
        stage.set_direct(true);
        stage.set_durable_publication(false);
        Ok(stage)
    }

    /// A multipart `Direct` stage: `write` begins, fills and completes the upload.
    fn direct_upload_stage(
        &self,
        request: PrepareRequest,
        cancel: &CancellationToken,
    ) -> Result<PreparedStage, StorageRoleFailure> {
        let path = request.final_destination.path();
        limits::refuse_multipart(self.protocol.bucket_capabilities(), path)?;
        let part_size = planned_part_size(request.source.size, path)?;
        let token = Self::encode_token(path.as_str(), DIRECT_MARKER);
        let expected_size = request.source.size;
        let mut stage = PreparedStage::new(
            self.identity.clone(),
            request.final_destination,
            token,
            request.recovery_binding,
            0,
            None,
        )
        .disable_recovery();
        stage.set_backend_state(Some(Arc::new(DirectUpload {
            cancel: cancel.clone(),
            part_size,
            expected_size,
            state: Mutex::new(DirectState::default()),
            cleanup: DirectCleanup::default(),
        })));
        Ok(stage)
    }

    /// Writes the whole object at its final key.
    pub(super) async fn write_direct(
        &self,
        stage: &PreparedStage,
        input: ByteStream,
    ) -> Result<WriteEvidence, StorageRoleFailure> {
        let path = stage.final_destination().path();
        if let Some(streamed) = streaming::of(stage) {
            return streaming::write(self, stage, streamed, input).await;
        }
        if let Some(single) = single::of(stage) {
            let written = single::write(stage, single, input).await?;
            single::send(self, path, single, single.expected_size())
                .await
                .map_err(|failure| failure.error)?;
            stage.confirmed_write(0, written.persisted_bytes);
            return Ok(written);
        }
        let upload = upload_of(stage).ok_or_else(|| not_written(path, Operation::Write))?;
        if upload.lock().written.is_some() {
            return Err(entry(
                path,
                Operation::Write,
                "S3 object is already written",
            ));
        }
        let upload_id = self.begin_direct_upload(path, upload).await?;
        match self
            .fill_direct_upload(stage, upload, &upload_id, input)
            .await
        {
            Ok(evidence) => Ok(evidence),
            Err(error) => {
                if upload.cancel.is_cancelled() {
                    upload.lock().cleanup_deadline = Some(cancel_cleanup_deadline());
                }
                self.abort_direct_upload(stage).await;
                Err(error)
            }
        }
    }

    /// Aborts the uploads an earlier writer left on the final key (none can be live: one key is
    /// never written by two transfers at once), then begins this one.
    async fn begin_direct_upload(
        &self,
        path: &StoragePath,
        upload: &DirectUpload,
    ) -> Result<String, StorageRoleFailure> {
        match self.protocol.list_uploads(path.as_str()).await {
            Ok(orphans) => {
                for orphan in orphans {
                    let aborted = self.protocol.abort_multipart(path.as_str(), &orphan).await;
                    if let Err(error) = cleanup_result(path, aborted) {
                        tracing::warn!(path = %path.as_str(), ?error, "could not abort an orphan S3 upload");
                    }
                }
            }
            Err(error) => {
                tracing::warn!(path = %path.as_str(), ?error, "could not list orphan S3 uploads");
            }
        }
        let upload_id = self
            .protocol
            .begin_multipart(path.as_str())
            .await
            .map_err(|failure| role_failure(path, Operation::Write, failure))?;
        upload.lock().open = Some(upload_id.clone());
        Ok(upload_id)
    }

    async fn fill_direct_upload(
        &self,
        stage: &PreparedStage,
        upload: &DirectUpload,
        upload_id: &str,
        input: ByteStream,
    ) -> Result<WriteEvidence, StorageRoleFailure> {
        let path = stage.final_destination().path();
        let target = PartTarget {
            stage: Some(stage),
            path,
            key: path.as_str(),
            upload_id,
            part_size: upload.part_size,
            max_inflight: self.protocol.write_concurrency().max(1),
            checkpoint: None,
        };
        let sent = self.upload_parts(&target, Vec::new(), input).await?;
        let size = sent.bytes;
        if upload
            .expected_size
            .is_some_and(|expected| expected != size)
        {
            return Err(classified_entry(
                path,
                Operation::Write,
                FailureClass::InvalidInput,
                Transience::Permanent,
                "the S3 Direct input differs from the source's size",
            ));
        }
        // write 没有单独的取消参数。取消后沿用失败清理，未确认的写入不能授权删除目标。
        if upload.cancel.is_cancelled() {
            return Err(cancelled(path, Operation::Write));
        }
        let facts = tokio::select! {
            biased;
            result = self.complete_direct(path, upload, upload_id, &sent, size) => result?,
            () = upload.cancel.cancelled() => return Err(cancelled(path, Operation::Write)),
        };
        let mut upload_state = upload.lock();
        upload_state.open = None;
        upload_state.written = Some((size, facts));
        Ok(WriteEvidence {
            persisted_bytes: size,
        })
    }

    /// Completes the upload. When every part came back with its MD5 as `ETag` and the object's
    /// `ETag` has the multipart form, it must be the composite of the parts (a store that
    /// encrypts with KMS reports other part `ETag`s, one that reports another object `ETag` form
    /// computes no comparable composite: neither is checked). A failed completion — a lost reply, or the retry of a
    /// completion that already committed answered `NoSuchUpload` — counts as completed when the
    /// final object has our size and that composite `ETag` (see [`Self::settle_direct_completion`]).
    async fn complete_direct(
        &self,
        path: &StoragePath,
        upload: &DirectUpload,
        upload_id: &str,
        sent: &UploadedParts,
        size: u64,
    ) -> Result<S3WriteFacts, StorageRoleFailure> {
        let etags: Vec<String> = sent.parts.iter().map(|part| part.1.clone()).collect();
        let expected = composite_etag(&etags);
        upload.cleanup.attempted();
        let facts = match self
            .protocol
            .complete_multipart(path.as_str(), upload_id, &sent.parts)
            .await
        {
            Ok(facts) => {
                upload
                    .cleanup
                    .confirmed(size, &facts, self.protocol.versioning_enabled());
                facts
            }
            Err(failure) => match classify_completion(&failure) {
                CompletionFailure::Refused => {
                    upload.cleanup.refused();
                    return Err(role_failure(path, Operation::Write, failure));
                }
                CompletionFailure::Reported => {
                    return Err(role_failure(path, Operation::Write, failure));
                }
                CompletionFailure::Uncertain => {
                    self.settle_direct_completion(
                        path,
                        upload_id,
                        size,
                        expected.as_deref(),
                        failure,
                    )
                    .await?
                }
            },
        };
        match expected {
            Some(expected)
                if sent.md5_etags
                    && is_composite(&facts.etag)
                    && !single::same_etag(&facts.etag, &expected) =>
            {
                Err(classified_entry(
                    path,
                    Operation::Write,
                    FailureClass::Corruption,
                    Transience::Permanent,
                    "the completed S3 object's ETag is not the composite of its parts",
                ))
            }
            _ => Ok(facts),
        }
    }

    /// 先终止仍在的 upload，再按期望内容核对最终对象。
    /// `NoSuchUpload` 允许观察最新版本作读取锚点，但也可能来自先前中止；不产生创建回执。
    async fn settle_direct_completion(
        &self,
        path: &StoragePath,
        upload_id: &str,
        size: u64,
        expected: Option<&str>,
        failure: S3ProtocolFailure,
    ) -> Result<S3WriteFacts, StorageRoleFailure> {
        let aborted = self
            .protocol
            .abort_multipart(path.as_str(), upload_id)
            .await;
        let gone = matches!(
            &aborted,
            Err(S3ProtocolFailure::Entry {
                class: FailureClass::NotFound,
                ..
            })
        );
        if let Err(error) = cleanup_result(path, aborted) {
            tracing::warn!(path = %path.as_str(), ?error, "could not abort a failed Direct S3 upload");
        }
        let found = match expected {
            Some(expected) => completed_object(&*self.protocol, path, size, expected, gone).await,
            None => None,
        };
        if found.is_some() {
            tracing::warn!(path = %path.as_str(), ?failure, "S3 Direct completion response unconfirmed; matching data reconciled without a created-version receipt");
        }
        found.ok_or_else(|| role_failure(path, Operation::Write, failure))
    }

    /// Aborts the stage's open upload, if any, trying twice. The engine keeps no failed `Direct`
    /// stage to discard later, so an upload whose abort fails both times is left to the next
    /// `Direct` write of the key (which aborts the uploads it finds there) or to the bucket's
    /// lifecycle rule; it is logged.
    async fn abort_direct_upload(&self, stage: &PreparedStage) {
        for attempt in 1..=2 {
            match self.discard_direct(stage).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(path = %stage.final_destination().path().as_str(), attempt, ?error, "could not abort a Direct S3 upload");
                }
            }
        }
    }

    /// Discards a `Direct` stage: aborts an upload still open, never deletes the final key.
    pub(super) async fn discard_direct(
        &self,
        stage: &PreparedStage,
    ) -> Result<(), StorageRoleFailure> {
        let path = stage.final_destination().path();
        if let Some(streamed) = streaming::of(stage) {
            streamed.abandon();
            return Ok(());
        }
        let Some(upload) = upload_of(stage) else {
            return Ok(());
        };
        let Some(upload_id) = upload.lock().open.clone() else {
            return Ok(());
        };
        let deadline = upload.lock().cleanup_deadline;
        cleanup_until(path, deadline, async {
            let aborted = self
                .protocol
                .abort_multipart(path.as_str(), &upload_id)
                .await;
            cleanup_result(path, aborted)
        })
        .await?;
        upload.lock().open = None;
        Ok(())
    }

    /// The bytes the object holds once written.
    pub(super) fn direct_durable_bytes(stage: &PreparedStage) -> u64 {
        if let Some(streamed) = streaming::of(stage) {
            return streamed.published().map_or(0, |_| streamed.written_len());
        }
        match single::of(stage) {
            Some(single) => single.durable_len(),
            None => upload_of(stage)
                .and_then(|upload| upload.lock().written.as_ref().map(|written| written.0))
                .unwrap_or(0),
        }
    }

    /// Publication of a `Direct` object: `write` already made it visible.
    pub(super) fn publish_direct(
        &self,
        stage: &PreparedStage,
    ) -> Result<PublicationEvidence, PublicationFailure> {
        let path = stage.final_destination().path();
        let unchanged = |error| PublicationFailure {
            error,
            final_destination_changed: false,
        };
        self.validate(stage).map_err(unchanged)?;
        written_facts(stage).ok_or_else(|| unchanged(not_written(path, Operation::Publish)))?;
        let version = cleanup_authority(stage).and_then(DirectCleanup::publication_version);
        Ok(PublicationEvidence::new(
            path.clone(),
            PublicationDisposition::Published,
            version,
        ))
    }

    /// Reads the `Direct` object back, pinned to what its write created.
    pub(super) async fn verify_direct(
        &self,
        stage: &PreparedStage,
        request: &VerifyRequest,
    ) -> Result<VerificationEvidence, StorageRoleFailure> {
        let path = stage.final_destination().path();
        self.validate(stage)?;
        let facts = written_facts(stage).ok_or_else(|| not_written(path, Operation::Verify))?;
        single::verify_written(self, path, facts, request).await
    }
}

/// Whether `etag` has the multipart form `"<hex>-<parts>"`.
pub(super) fn is_composite(etag: &str) -> bool {
    etag.trim_matches('"')
        .rsplit_once('-')
        .is_some_and(|(_, count)| {
            !count.is_empty() && count.bytes().all(|digit| digit.is_ascii_digit())
        })
}

#[cfg(test)]
#[path = "direct_tests.rs"]
mod tests;
