//! Multipart requests of the role protocol (ADR-0006 C15a): parts carry `Content-MD5`, a
//! completion reports what it wrote, and the uploads in progress on one key can be listed.

use std::error::Error;
use std::time::Duration;

use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{Builder, StalledStreamProtectionConfig};
use aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadError;
use aws_sdk_s3::operation::list_multipart_uploads::ListMultipartUploadsOutput;
use aws_sdk_s3::types::CompletedMultipartUpload;

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::ErrorMetadata;

use super::hints;
use super::{
    CompletedPart, ProvideErrorMetadata, S3ProtocolFailure, S3Result, S3Storage, S3WriteFacts,
    s3_role_entry, s3_role_remote_failure,
};
use crate::model::{FailureClass, Transience};

/// Where the next page of a truncated `ListMultipartUploads` starts: (key marker, upload id
/// marker).
type UploadsMarker = (Option<String>, Option<String>);

fn complete_failure(
    error: &SdkError<CompleteMultipartUploadError, HttpResponse>,
) -> S3ProtocolFailure {
    let failure = classify_sdk!(error, "S3 CompleteMultipartUpload request failed");
    // SDK 将已解析的 Error 和成功正文的解码错误都包装为 ServiceError。
    // 前者以 ErrorMetadata 为原因（Code 可缺失），后者仍须核验发布结果。
    let reported = error
        .as_service_error()
        .and_then(Error::source)
        .is_some_and(<dyn Error>::is::<ErrorMetadata>);
    if reported
        && error
            .raw_response()
            .is_some_and(|r| r.status().as_u16() == 200)
    {
        embedded_failure(failure)
    } else {
        failure
    }
}

// HTTP 200 中已解析的错误 XML 是本次合并的失败回复。不能像断连一样用旧对象消除此错误。
// 保留已知的拒绝类型。正文里的 NoSuchUpload 也不能当作事后查询得到的 404。
fn embedded_failure(failure: S3ProtocolFailure) -> S3ProtocolFailure {
    match failure {
        S3ProtocolFailure::Session {
            class: FailureClass::Authentication,
            ..
        } => failure,
        S3ProtocolFailure::Session {
            class,
            transience,
            diagnostic,
        } => S3ProtocolFailure::entry(class, transience, diagnostic),
        S3ProtocolFailure::Entry {
            class: FailureClass::NotFound,
            diagnostic,
            ..
        } => S3ProtocolFailure::entry(FailureClass::Protocol, Transience::Unknown, diagnostic),
        other @ S3ProtocolFailure::Entry { .. } => other,
    }
}

pub(super) enum CompletionMode {
    Publication,
    Rename,
}

impl S3Storage {
    // 网关可能先回 200，再静默合并分片。只放宽此请求的正文等待，最终结果仍由 SDK 解析。
    fn complete_config(&self) -> Builder {
        let client = self.client.config();
        let timeout = client
            .timeout_config()
            .map_or_else(TimeoutConfig::builder, TimeoutConfig::to_builder)
            .operation_timeout(self.complete_timeout)
            .build();
        // SDK 运行时默认宽限期是 5 秒，直接使用 enabled() 构造器则会变成 20 秒。
        let protection = client.stalled_stream_protection().cloned().map_or_else(
            || StalledStreamProtectionConfig::enabled().grace_period(Duration::from_secs(5)),
            Into::into,
        );
        Builder::default()
            .timeout_config(timeout)
            .stalled_stream_protection(protection.download_enabled(false).build())
    }

    pub(super) async fn role_upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        bytes: crate::storage::backends::s3::S3Body,
        content_md5_base64: &str,
    ) -> S3Result<String> {
        self.client
            .upload_part()
            .bucket(&self.bucket_name)
            .key(self.build_full_key(key))
            .upload_id(upload_id)
            .part_number(part_number)
            .content_md5(content_md5_base64)
            .content_length(
                i64::try_from(bytes.len())
                    .map_err(|_| S3ProtocolFailure::protocol("S3 part exceeds address space"))?,
            )
            .body(bytes.into_stream())
            .send()
            .await
            .map_err(|error| classify_sdk!(error, "S3 UploadPart request failed"))?
            .e_tag()
            .map(str::to_string)
            .ok_or_else(|| {
                s3_role_entry(
                    FailureClass::Corruption,
                    "S3 UploadPart response omitted ETag",
                )
            })
    }

    pub(super) async fn role_complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[(i32, String)],
        mode: CompletionMode,
    ) -> S3Result<S3WriteFacts> {
        // The request that stores the object: never on a directory object (P7 D13), even for an
        // upload this process did not begin.
        if self.build_full_key(key).ends_with('/') {
            return Err(s3_role_entry(
                FailureClass::Unsupported,
                "an S3 directory object (a key ending in '/') is never a multipart upload",
            ));
        }
        let completed: Vec<CompletedPart> = parts
            .iter()
            .map(|(number, etag)| {
                CompletedPart::builder()
                    .part_number(*number)
                    .e_tag(etag)
                    .build()
            })
            .collect();
        let upload = CompletedMultipartUpload::builder()
            .set_parts(Some(completed))
            .build();
        let request = self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket_name)
            .key(self.build_full_key(key))
            .upload_id(upload_id)
            .multipart_upload(upload)
            .customize();
        let response = match mode {
            CompletionMode::Publication => request.config_override(self.complete_config()),
            // 同桶改名没有取消令牌，保持普通操作的停滞保护与总时限。
            CompletionMode::Rename => request,
        }
        .send()
        .await
        .map_err(|error| complete_failure(&error))?;
        // The object was written; only the response is malformed.
        let etag = response.e_tag().ok_or_else(|| {
            S3ProtocolFailure::protocol("S3 CompleteMultipartUpload response omitted ETag")
        })?;
        Ok(self.write_facts(etag, response.version_id()))
    }

    /// `ListMultipartUploads` with the key as prefix, keeping only uploads on exactly that key.
    pub(super) async fn role_list_uploads(&self, key: &str) -> S3Result<Vec<String>> {
        let full_key = self.build_full_key(key);
        let mut marker: UploadsMarker = (None, None);
        let mut uploads = Vec::new();
        loop {
            let response = self
                .client
                .list_multipart_uploads()
                .bucket(&self.bucket_name)
                .prefix(&full_key)
                .set_key_marker(marker.0.clone())
                .set_upload_id_marker(marker.1.clone())
                .send()
                .await
                .map_err(|error| {
                    hints::denied_listing(
                        self.options,
                        classify_sdk!(error, "S3 ListMultipartUploads request failed"),
                    )
                })?;
            uploads.extend(uploads_on_key(&response, &full_key));
            let Some(next) = next_uploads_marker(&response, &marker)? else {
                return Ok(uploads);
            };
            marker = next;
        }
    }
}

/// The upload ids of `response` whose key is exactly `full_key`.
fn uploads_on_key(response: &ListMultipartUploadsOutput, full_key: &str) -> Vec<String> {
    response
        .uploads()
        .iter()
        .filter(|upload| upload.key() == Some(full_key))
        .filter_map(|upload| upload.upload_id().map(str::to_string))
        .collect()
}

fn next_uploads_marker(
    response: &ListMultipartUploadsOutput,
    previous: &UploadsMarker,
) -> S3Result<Option<UploadsMarker>> {
    if response.is_truncated() != Some(true) {
        return Ok(None);
    }
    let next = (
        response.next_key_marker().map(str::to_string),
        response.next_upload_id_marker().map(str::to_string),
    );
    if next.0.is_none() || &next == previous {
        return Err(S3ProtocolFailure::protocol(
            "S3 ListMultipartUploads continuation marker did not advance",
        ));
    }
    Ok(Some(next))
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3::types::MultipartUpload;

    use super::*;

    #[test]
    #[allow(clippy::unwrap_used)]
    fn complete_only_relaxes_response_stalls_and_total_duration() {
        let mut storage = crate::backend::client::tests::make_test_storage(None);
        let client = storage
            .client
            .config()
            .to_builder()
            .timeout_config(
                crate::backend::client::s3_timeout_config_from_values(
                    Some("9"),
                    Some("31"),
                    Some("17"),
                )
                .ordinary,
            )
            .stalled_stream_protection(
                StalledStreamProtectionConfig::enabled()
                    .grace_period(Duration::from_secs(7))
                    .build(),
            )
            .build();
        storage.client = aws_sdk_s3::Client::from_conf(client);
        storage.complete_timeout = Duration::from_secs(91);
        let config = storage.complete_config().build();
        let timeouts = config.timeout_config().unwrap();
        assert_eq!(timeouts.operation_timeout(), Some(Duration::from_secs(91)));
        assert_eq!(timeouts.connect_timeout(), Some(Duration::from_secs(9)));
        assert_eq!(timeouts.read_timeout(), Some(Duration::from_secs(17)));
        let protection = config.stalled_stream_protection().unwrap();
        assert!(protection.upload_enabled());
        assert!(!protection.download_enabled());
        assert_eq!(protection.grace_period(), Duration::from_secs(7));
        let original = storage.client.config();
        assert!(
            original
                .stalled_stream_protection()
                .unwrap()
                .download_enabled()
        );
        assert_eq!(
            original.timeout_config().unwrap().operation_timeout(),
            Some(Duration::from_secs(31))
        );
    }

    /// A part list the upload does not hold, or out of order, is a permanent `Conflict` of the
    /// entry; a part below the minimum size a permanent `Corruption` — whatever the status.
    #[test]
    fn completion_refusals_concern_the_entry() {
        for (code, class) in [
            ("InvalidPart", FailureClass::Conflict),
            ("InvalidPartOrder", FailureClass::Conflict),
            ("EntityTooSmall", FailureClass::Corruption),
        ] {
            for (status, status_text) in [(Some(400), "400"), (None, "unknown")] {
                assert_eq!(
                    s3_role_remote_failure(status, Some(code), "complete"),
                    S3ProtocolFailure::entry(
                        class,
                        Transience::Permanent,
                        format!("complete (HTTP={status_text}, code={code})")
                    ),
                    "{code} {status:?}"
                );
            }
        }
    }

    fn listing(keys: &[(&str, &str)], truncated: bool) -> ListMultipartUploadsOutput {
        let uploads = keys
            .iter()
            .map(|(key, id)| MultipartUpload::builder().key(*key).upload_id(*id).build())
            .collect();
        let builder = ListMultipartUploadsOutput::builder()
            .set_uploads(Some(uploads))
            .is_truncated(truncated);
        if truncated {
            builder
                .next_key_marker("k")
                .next_upload_id_marker("u")
                .build()
        } else {
            builder.build()
        }
    }

    /// A prefix listing (AWS, Ceph, `StorageGRID`) also returns longer keys; only the exact key's
    /// uploads count.
    #[test]
    fn only_uploads_on_the_exact_key_are_kept() {
        let response = listing(
            &[("p/a", "1"), ("p/a.bak", "2"), ("p/a/b", "3"), ("p/a", "4")],
            false,
        );
        assert_eq!(uploads_on_key(&response, "p/a"), ["1", "4"]);
    }

    #[test]
    fn a_truncated_listing_must_advance() {
        let start = (None, None);
        assert_eq!(next_uploads_marker(&listing(&[], false), &start), Ok(None));
        let next = next_uploads_marker(&listing(&[], true), &start);
        assert_eq!(next, Ok(Some((Some("k".into()), Some("u".into())))));
        let repeated = (Some("k".to_string()), Some("u".to_string()));
        assert!(next_uploads_marker(&listing(&[], true), &repeated).is_err());
    }
}
