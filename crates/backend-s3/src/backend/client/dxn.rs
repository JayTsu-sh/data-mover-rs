use aws_sdk_s3::config::Builder;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::Intercept;
use aws_smithy_runtime_api::client::interceptors::context::BeforeTransmitInterceptorContextMut;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::config_bag::ConfigBag;

/// Register only the compatibility required by DXN endpoints.
pub(super) fn configure(builder: Builder) -> Builder {
    builder.interceptor(DxnCompatibilityInterceptor)
}

#[derive(Debug)]
struct DxnCompatibilityInterceptor;

impl Intercept for DxnCompatibilityInterceptor {
    fn name(&self) -> &'static str {
        "DxnCompatibilityInterceptor"
    }

    fn modify_before_signing(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        super::delete_objects_md5::add_content_md5(context.request_mut())
    }
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3::operation::head_object::HeadObjectError;

    use super::super::role_protocol::rename::rename_with_limits;
    use super::super::{S3Compatibility, S3Storage, tests::make_test_storage};
    use crate::AssertTestValue;
    use crate::model::{FailureClass, StoragePath, Transience};
    use crate::storage::StorageRoleFailure;
    use crate::storage::backends::s3::S3ProtocolFailure;

    const SIZE: usize = 20 * 1024 * 1024;
    async fn seed(storage: &S3Storage, source: &str) {
        storage
            .client
            .put_object()
            .bucket(&storage.bucket_name)
            .key(storage.build_full_key(source))
            .body(aws_sdk_s3::primitives::ByteStream::from(vec![0x2d; SIZE]))
            .send()
            .await
            .assert_value("seed DXN multipart rename source");
    }

    async fn assert_payload(storage: &S3Storage, path: &str) {
        let body = storage
            .client
            .get_object()
            .bucket(&storage.bucket_name)
            .key(storage.build_full_key(path))
            .send()
            .await
            .assert_value("read DXN rename payload")
            .body
            .collect()
            .await
            .assert_value("collect DXN rename payload")
            .into_bytes();
        assert_eq!(body.len(), SIZE);
        assert!(body.iter().all(|byte| *byte == 0x2d));
    }

    async fn assert_absent(storage: &S3Storage, path: &str) {
        let result = storage
            .client
            .head_object()
            .bucket(&storage.bucket_name)
            .key(storage.build_full_key(path))
            .send()
            .await;
        assert!(
            matches!(result, Err(error) if error.as_service_error().is_some_and(HeadObjectError::is_not_found))
        );
    }

    #[tokio::test]
    async fn dxn_namespace_rejects_regular_object_rename() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut client = make_test_storage(None);
        client.options.compat = S3Compatibility::Dxn;
        let storage = client.architecture_storage_with_single_put_threshold(
            crate::backend::single_put_threshold(None)?,
        )?;
        let namespace = storage.namespace()?;
        assert!(namespace.capabilities().rename.is_err());
        let source = StoragePath::new("source.bin")?;
        let destination = StoragePath::new("destination.bin")?;
        assert!(matches!(
            namespace.rename(&source, &destination).await,
            Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Unsupported
        ));
        Ok(())
    }

    #[tokio::test]
    async fn multipart_rename_limit_preserves_source_when_lab_is_configured() {
        let Ok(url) = std::env::var("LAB_DXN_S3_ARCHITECTURE_URL") else {
            eprintln!("skip: LAB_DXN_S3_ARCHITECTURE_URL is not configured");
            return;
        };
        let storage = S3Storage::new(&url, None)
            .await
            .assert_value("connect to DXN rename test storage");
        let key = std::env::var("LAB_DXN_S3_ARCHITECTURE_KEY")
            .assert_value("DXN rename requires the lab runner's scoped object key");
        assert!(
            key.rsplit_once('/')
                .is_some_and(|(parent, _)| !parent.is_empty())
        );
        let source = format!("{key}.rename limit source %?# 中文.bin");
        let destination = format!("{key}.rename limit destination %?# 中文.bin");
        seed(&storage, &source).await;
        // Exercise the deterministic unsupported directory-marker case first.
        let marker = format!("{destination}/");
        let single_max = 8 * 1024 * 1024;
        let part_size = 5 * 1024 * 1024;
        assert!(matches!(
            rename_with_limits(&storage, &source, &marker, single_max, part_size).await,
            Err(S3ProtocolFailure::Entry {
                class: FailureClass::Unsupported,
                transience: Transience::Permanent,
                ..
            })
        ));
        assert_payload(&storage, &source).await;
        assert_absent(&storage, &marker).await;

        // Force the internal multipart path. This bypasses the public DXN namespace guard.
        rename_with_limits(&storage, &source, &destination, single_max, part_size)
            .await
            .assert_value("DXN multipart rename");
        assert_payload(&storage, &destination).await;
        assert_absent(&storage, &source).await;
        storage
            .client
            .delete_object()
            .bucket(&storage.bucket_name)
            .key(storage.build_full_key(&destination))
            .send()
            .await
            .assert_value("clean DXN rename destination");
    }
}
