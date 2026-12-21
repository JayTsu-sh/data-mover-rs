//! Exercise the role through the SDK using virtual time, including the response body.
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use aws_sdk_s3::Client;
use aws_smithy_runtime_api::client::http::{
    HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::http::StatusCode;
use aws_smithy_types::body::SdkBody;
use bytes::Bytes;
use http_body::{Body, Frame};
use tokio::time::{Instant, Sleep, sleep};

use super::{
    S3Compatibility, S3Storage, build_s3_config, s3_timeout_config_from_values,
    tests::make_test_storage,
};
use crate::backend::{S3Protocol, S3ProtocolFailure};
use crate::model::FailureClass;

struct DelayedBody {
    ready: Pin<Box<Sleep>>,
    xml: Option<Bytes>,
}

impl Body for DelayedBody {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        std::task::ready!(self.ready.as_mut().poll(cx));
        Poll::Ready(self.xml.take().map(|xml| Ok(Frame::data(xml))))
    }
}

#[derive(Clone, Debug)]
struct Gateway(Arc<AtomicUsize>);

impl HttpConnector for Gateway {
    fn call(&self, req: HttpRequest) -> HttpConnectorFuture {
        self.0.fetch_add(1, Ordering::Relaxed);
        let key = req
            .uri()
            .split('?')
            .next()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap();
        let success =
            "<CompleteMultipartUploadResult><ETag>abc</ETag></CompleteMultipartUploadResult>";
        let (delay, xml) = match key {
            "empty" => (0, ""),
            "whitespace" => (0, "  \n"),
            "truncated" => (0, "<CompleteMultipartUploadResult><ET"),
            "no-code" => (0, "<Error><Message>merge failed</Message></Error>"),
            "error" => (
                0,
                "<Error><Code>InternalError</Code><Message>failed</Message></Error>",
            ),
            "fast" => (0, success),
            "silent" => (590, success),
            "over-budget" => (1200, success),
            "slow" => (70, success),
            _ => (44, success),
        };
        let body = SdkBody::from_body_1_x(DelayedBody {
            ready: Box::pin(sleep(Duration::from_secs(delay))),
            xml: Some(Bytes::from_static(xml.as_bytes())),
        });
        let mut response = HttpResponse::new(StatusCode::try_from(200).unwrap(), body);
        response
            .headers_mut()
            .insert("content-type", "text/event-stream");
        HttpConnectorFuture::ready(Ok(response))
    }
}

fn gateway() -> (S3Storage, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    (with_gateway(Gateway(calls.clone())), calls)
}

fn with_gateway(gateway: impl HttpConnector + Clone + 'static) -> S3Storage {
    let mut storage = make_test_storage(None);
    let sdk = super::SdkConfig::builder()
        .behavior_version(super::BehaviorVersion::latest())
        .credentials_provider(super::SharedCredentialsProvider::new(
            super::Credentials::new("test", "test", None, None, "mock"),
        ))
        .region(super::Region::new("us-east-1"))
        .endpoint_url("http://test.invalid")
        .timeout_config(s3_timeout_config_from_values(None, None, None).ordinary)
        .http_client(http_client_fn(move |_, _| {
            SharedHttpConnector::new(gateway.clone())
        }))
        .build();
    storage.client = Client::from_conf(build_s3_config(&sdk, S3Compatibility::Standard));
    storage
}

#[tokio::test(start_paused = true)]
async fn complete_waits_for_xml_without_relaxing_other_requests() {
    let (storage, calls) = gateway();
    let parts = [(1, "part".to_owned())];
    let start = Instant::now();
    let (fast, normal, slow, ()) = tokio::join!(
        storage.complete_multipart("fast", "id", &parts),
        storage.complete_multipart("normal", "id", &parts),
        storage.complete_multipart("slow", "id", &parts),
        async {
            let result = storage
                .client
                .list_objects_v2()
                .bucket("bucket")
                .send()
                .await;
            assert!(result.is_err());
            assert!(start.elapsed() < Duration::from_secs(31));
        }
    );
    for result in [fast, normal, slow] {
        assert_eq!(result.unwrap().etag, "abc");
    }
    assert_eq!(calls.load(Ordering::Relaxed), 4);
    assert!(start.elapsed() >= Duration::from_secs(70));
}

#[test]
fn publication_wait_budget_matches_effective_complete_timeout() {
    let (mut storage, _) = gateway();
    assert_eq!(
        storage.publication_wait_budget(),
        Some(Duration::from_secs(600))
    );
    storage.complete_timeout = s3_timeout_config_from_values(None, Some("75"), None).complete;
    assert_eq!(
        storage.publication_wait_budget(),
        Some(Duration::from_secs(75))
    );
    let destination = crate::backend::staged::S3StagedDestination::new(
        Arc::new(storage),
        crate::backend::tests::identity(),
    )
    .with_single_put_threshold(Some(1024));
    use crate::storage::StagedDestination;
    assert_eq!(destination.publication_wait_budget(1024), None);
    assert_eq!(
        destination.publication_wait_budget(1025),
        Some(Duration::from_secs(75))
    );
}

#[tokio::test(start_paused = true)]
async fn complete_default_allows_a_near_ten_minute_silent_merge() {
    let (storage, calls) = gateway();
    let parts = [(1, "part".to_owned())];
    let start = Instant::now();
    let result = storage
        .complete_multipart("silent", "id", &parts)
        .await
        .unwrap();
    assert_eq!(result.etag, "abc");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!((590..592).contains(&start.elapsed().as_secs()));
}

#[tokio::test(start_paused = true)]
async fn complete_timeout_is_not_replayed() {
    let (storage, calls) = gateway();
    let parts = [(1, "part".to_owned())];
    let start = Instant::now();
    let failure = storage
        .complete_multipart("over-budget", "id", &parts)
        .await
        .unwrap_err();
    assert!(
        matches!(
            failure,
            S3ProtocolFailure::Session {
                class: FailureClass::Timeout,
                ..
            }
        ),
        "{failure:?}"
    );
    assert!((600..602).contains(&start.elapsed().as_secs()));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn explicit_short_complete_timeout_is_preserved() {
    let (mut storage, calls) = gateway();
    storage.complete_timeout = s3_timeout_config_from_values(None, Some("60"), None).complete;
    let start = Instant::now();
    let result = storage
        .complete_multipart("silent", "id", &[(1, "part".to_owned())])
        .await;
    assert!(matches!(
        result,
        Err(S3ProtocolFailure::Session {
            class: FailureClass::Timeout,
            ..
        })
    ));
    assert!((60..62).contains(&start.elapsed().as_secs()));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

// SDK 以系统时钟取吞吐样本，暂停 Tokio 时间无法验证实际的停滞保护。
#[tokio::test]
async fn get_and_put_still_detect_stalled_responses_before_the_operation_timeout() {
    let (storage, calls) = gateway();
    let start = Instant::now();
    let (read, write) = tokio::join!(
        async {
            storage
                .client
                .get_object()
                .bucket("bucket")
                .key("slow")
                .send()
                .await
                .unwrap()
                .body
                .collect()
                .await
        },
        storage
            .client
            .put_object()
            .bucket("bucket")
            .key("slow")
            .send()
    );
    assert!(read.is_err());
    assert!(write.is_err());
    assert!(
        start.elapsed() < Duration::from_secs(20),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn a_missing_success_body_remains_an_uncertain_completion() {
    let (storage, calls) = gateway();
    for key in ["empty", "whitespace", "truncated"] {
        let failure = storage
            .complete_multipart(key, "id", &[(1, "part".to_owned())])
            .await
            .unwrap_err();
        assert!(
            matches!(
                failure,
                S3ProtocolFailure::Session {
                    class: FailureClass::Protocol,
                    ..
                }
            ),
            "{key}: {failure:?}"
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

pub(in crate::backend) async fn embedded_error(key: &str) -> S3ProtocolFailure {
    let (storage, calls) = gateway();
    let parts = [(1, "part".to_owned())];
    let failure = storage
        .complete_multipart(key, "id", &parts)
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(
        matches!(
            &failure,
            S3ProtocolFailure::Entry { class: FailureClass::Protocol, diagnostic, .. }
            if key == "no-code" || diagnostic.contains("code=InternalError")
        ),
        "{failure:?}"
    );
    failure
}

#[derive(Clone, Debug, Default)]
struct RenameGateway {
    completions: Arc<AtomicUsize>,
    aborts: Arc<AtomicUsize>,
    deletes: Arc<AtomicUsize>,
}

impl HttpConnector for RenameGateway {
    fn call(&self, req: HttpRequest) -> HttpConnectorFuture {
        let body = match req.method() {
            "HEAD" => "",
            "GET" => "<Tagging><TagSet/></Tagging>",
            "POST" if req.uri().contains("uploadId=") => {
                return Gateway(self.completions.clone()).call(req);
            }
            "POST" => {
                "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>"
            }
            "PUT" => "<CopyPartResult><ETag>part</ETag></CopyPartResult>",
            "DELETE" => {
                let counter = if req.uri().contains("uploadId=") {
                    &self.aborts
                } else {
                    &self.deletes
                };
                counter.fetch_add(1, Ordering::Relaxed);
                ""
            }
            other => panic!("unexpected method {other}"),
        };
        let mut res = HttpResponse::new(StatusCode::try_from(200).unwrap(), SdkBody::from(body));
        if req.method() == "HEAD" {
            res.headers_mut().insert("content-length", "10");
            res.headers_mut().insert("etag", "\"source\"");
        }
        HttpConnectorFuture::ready(Ok(res))
    }
}

#[tokio::test(start_paused = true)]
async fn multipart_rename_retains_ordinary_deadline_and_preserves_source() {
    let gateway = RenameGateway::default();
    let storage = with_gateway(gateway.clone());
    let start = Instant::now();
    let result = super::role_protocol::rename::rename_with_limits(
        &storage,
        "from",
        "slow",
        1,
        5 * 1024 * 1024,
    )
    .await;
    assert_eq!(gateway.completions.load(Ordering::Relaxed), 1, "{result:?}");
    assert!(result.is_err(), "{result:?}");
    assert!(start.elapsed() < Duration::from_secs(31));
    assert_eq!(gateway.aborts.load(Ordering::Relaxed), 1);
    assert_eq!(gateway.deletes.load(Ordering::Relaxed), 0);
}
