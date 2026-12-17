use std::path::Path;

use thiserror::Error;

use super::{EndpointError, NfsPathEncoding, split_nfs_root};
use crate::error::StorageError;
use crate::model::BackendKind;
use crate::storage::config::{s3::parse_s3_url, s3_options::S3BucketType};

/// A root configuration that cannot supply path limits.
#[derive(Debug, Error)]
pub enum PathLimitsError {
    #[error("{0}")]
    Endpoint(#[from] EndpointError),
    #[error("{0}")]
    Storage(#[from] StorageError),
}

/// Offline encoding and length checks for slash-separated relative names.
/// This does not verify path safety, server capabilities or access permissions.
#[derive(Debug)]
pub struct PathLimits(Limits);

#[derive(Debug)]
enum Limits {
    Cifs,
    Local(usize),
    Nfs(NfsPathEncoding),
    S3 { prefix_len: usize, nas: bool },
    Unrestricted,
}

impl PathLimits {
    /// Compile once per root, without retaining credentials or opening storage.
    ///
    /// # Errors
    /// Returns the underlying configuration error if limits cannot be derived.
    pub fn new(kind: BackendKind, root: &str) -> Result<Self, PathLimitsError> {
        Ok(Self(match kind {
            BackendKind::Cifs => Limits::Cifs,
            BackendKind::S3 => {
                let parsed = parse_s3_url(root)?;
                let nas = parsed.options.bucket_type == S3BucketType::Nas;
                if nas
                    && parsed.prefix.split_terminator('/').any(|part| {
                        matches!(part, "" | "." | "..") || part.contains('\0') || part.len() > 255
                    })
                {
                    return Err(EndpointError("NAS 桶前缀含无效分量或分量超过 255 字节").into());
                }
                // S3 解析器已解码前缀并为非空前缀补齐斜杠。
                Limits::S3 {
                    prefix_len: parsed.prefix.len(),
                    nas,
                }
            }
            BackendKind::Nfs => {
                let rest = root.split_once("://").map_or(root, |(_, rest)| rest);
                let (_, _, _, query) = split_nfs_root(rest);
                Limits::Nfs(NfsPathEncoding::from_query(query)?)
            }
            BackendKind::Local if cfg!(target_os = "linux") => {
                Limits::Local(Path::new(root).join("").as_os_str().len())
            }
            BackendKind::Local | BackendKind::Hdfs => Limits::Unrestricted,
        }))
    }

    /// Check one relative name synchronously. No I/O, retries or cancellation points.
    ///
    /// # Errors
    /// Returns a permanent endpoint error for an unrepresentable name.
    pub fn validate(&self, name: &str) -> Result<(), EndpointError> {
        match self.0 {
            Limits::Cifs
                if name.split('/').any(|part| {
                    part.contains(['\\', ':']) || part.encode_utf16().count() > 255
                }) =>
            {
                Err(EndpointError(
                    "SMB 路径分量含反斜杠、冒号或超过 255 个 UTF-16 单元",
                ))
            }
            Limits::S3 { prefix_len, .. } if prefix_len + name.len() > 1024 => {
                Err(EndpointError("对象键超过 1024 字节"))
            }
            Limits::S3 { nas: true, .. } if name.split('/').any(|part| part.len() > 255) => {
                Err(EndpointError("NAS 桶路径分量超过 255 字节"))
            }
            Limits::Nfs(encoding) => name
                .split('/')
                .try_for_each(|part| encoding.encode(part).map(drop)),
            Limits::Local(_) if name.split('/').any(|part| part.len() > 255) => {
                Err(EndpointError("本地路径分量超过 255 字节"))
            }
            Limits::Local(prefix) if prefix + name.len() >= 4096 => {
                Err(EndpointError("本地完整路径超过 4095 字节"))
            }
            _ => Ok(()),
        }
    }
}
