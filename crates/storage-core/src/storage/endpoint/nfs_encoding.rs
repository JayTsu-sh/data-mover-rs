//! NFS 路径分量的字节表示，由端点标识和 NFS 适配器共同使用。

use std::borrow::Cow;
use std::str;

use encoding_rs::{Encoding, GB18030, GBK};
use url::form_urlencoded;

use super::EndpointError;

pub const PATH_COMPONENT_ENCODING: &str = "path-component-encoding";

#[derive(Clone, Copy, Debug, Default)]
pub enum NfsPathEncoding {
    #[default]
    Utf8,
    Gbk,
    Gb18030,
}

impl NfsPathEncoding {
    pub fn from_query(query: &str) -> Result<Self, EndpointError> {
        let query = query.split_once('#').map_or(query, |(query, _)| query);
        let mut values = form_urlencoded::parse(query.as_bytes())
            .filter_map(|(name, value)| (name == PATH_COMPONENT_ENCODING).then_some(value));
        let Some(value) = values.next() else {
            return Ok(Self::Utf8);
        };
        if values.next().is_some() {
            return Err(EndpointError("duplicate NFS path-component-encoding"));
        }
        if value.eq_ignore_ascii_case("utf-8") {
            Ok(Self::Utf8)
        } else if value.eq_ignore_ascii_case("gbk") {
            Ok(Self::Gbk)
        } else if value.eq_ignore_ascii_case("gb18030") {
            Ok(Self::Gb18030)
        } else {
            Err(EndpointError(
                "NFS path-component-encoding must be utf-8, gbk or gb18030",
            ))
        }
    }

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Utf8 => "utf-8",
            Self::Gbk => "gbk",
            Self::Gb18030 => "gb18030",
        }
    }

    fn legacy(self) -> Option<&'static Encoding> {
        match self {
            Self::Utf8 => None,
            Self::Gbk => Some(GBK),
            Self::Gb18030 => Some(GB18030),
        }
    }

    /// 将名称转为可按同一编码还原的字节。
    pub fn encode(self, name: &str) -> Result<Cow<'_, [u8]>, EndpointError> {
        let Some(codec) = self.legacy() else {
            return Ok(Cow::Borrowed(name.as_bytes()));
        };
        let (bytes, _, replaced) = codec.encode(name);
        if !replaced
            && codec
                .decode_without_bom_handling_and_without_replacement(&bytes)
                .as_deref()
                == Some(name)
        {
            Ok(bytes)
        } else {
            Err(EndpointError(
                "NFS path component cannot be encoded losslessly",
            ))
        }
    }

    /// 仅返回可以重新编码为原始字节的名称，避免查找或删除另一条目录项。
    pub fn decode(self, raw: &[u8]) -> Option<Cow<'_, str>> {
        let Some(codec) = self.legacy() else {
            return str::from_utf8(raw).ok().map(Cow::Borrowed);
        };
        let name = codec.decode_without_bom_handling_and_without_replacement(raw)?;
        let (encoded, _, replaced) = codec.encode(&name);
        (!replaced && encoded.as_ref() == raw).then_some(name)
    }
}
