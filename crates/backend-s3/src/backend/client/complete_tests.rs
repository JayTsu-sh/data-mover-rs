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
        let delay = match key {
            "fast" | "error" => 0,
            "silent" => 600,
            "slow" => 70,
            _ => 44,
        };
        let xml = if key == "error" {
            "<Error><Code>InternalError</Code><Message>failed</Message></Error>"
        } else {
            "<CompleteMultipartUploadResult><ETag>abc</ETag></CompleteMultipartUploadResult>"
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
    let mut storage = make_test_storage(None);
    let calls = Arc::new(AtomicUsize::new(0));
    let gateway = Gateway(calls.clone());
    let sdk = super::SdkConfig::builder()
        .behavior_version(super::BehaviorVersion::latest())
        .credentials_provider(super::SharedCredentialsProvider::new(
            super::Credentials::new("test", "test", None, None, "mock"),
        ))
        .region(super::Region::new("us-east-1"))
        .endpoint_url("http://test.invalid")
        .timeout_config(s3_timeout_config_from_values(None, None, None))
        .http_client(http_client_fn(move |_, _| {
            SharedHttpConnector::new(gateway.clone())
        }))
        .build();
    storage.client = Client::from_conf(build_s3_config(&sdk, S3Compatibility::Standard));
    (storage, calls)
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

#[tokio::test(start_paused = true)]
async fn complete_timeout_is_not_replayed() {
    let (storage, calls) = gateway();
    let parts = [(1, "part".to_owned())];
    let start = Instant::now();
    let failure = storage
        .complete_multipart("silent", "id", &parts)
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
    assert!((300..302).contains(&start.elapsed().as_secs()));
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

pub(in crate::backend) async fn embedded_error() -> S3ProtocolFailure {
    let (storage, calls) = gateway();
    let parts = [(1, "part".to_owned())];
    let failure = storage
        .complete_multipart("error", "id", &parts)
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(
        matches!(
            &failure,
            S3ProtocolFailure::Entry { class: FailureClass::Protocol, diagnostic, .. }
            if diagnostic.contains("code=InternalError")
        ),
        "{failure:?}"
    );
    failure
}
