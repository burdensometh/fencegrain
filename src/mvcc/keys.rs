use crate::codec::{Decoder, Encoder};
use crate::{Error, Result};
use std::borrow::Borrow;
use std::fmt;
use std::str::FromStr;

const MAX_TENANT_BYTES: usize = 64;
pub(crate) const MAX_KEY_BYTES: usize = 1024;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Tenant(String);

impl Tenant {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.is_empty() || value.len() > MAX_TENANT_BYTES {
            return Err(Error::input("tenant length must be between 1 and 64 bytes"));
        }
        if !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(Error::input("tenant must use letters, digits, dots, underscores or hyphens"));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let bytes = decoder.blob(MAX_TENANT_BYTES, "tenant")?;
        let text = std::str::from_utf8(bytes)
            .map_err(|_| decoder.error("tenant is not UTF-8"))?;
        Self::new(text).map_err(|error| decoder.error(error.to_string()))
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.blob(self.0.as_bytes())
    }
}

impl fmt::Display for Tenant {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(&self.0)
    }
}

impl FromStr for Tenant {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::new(value)
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Key(String);

impl Key {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_key_text(&value, false)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let bytes = decoder.blob(MAX_KEY_BYTES, "key")?;
        let text = std::str::from_utf8(bytes)
            .map_err(|_| decoder.error("key is not UTF-8"))?;
        Self::new(text).map_err(|error| decoder.error(error.to_string()))
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.blob(self.0.as_bytes())
    }
}

pub(crate) fn validate_key_text(value: &str, allow_empty: bool) -> Result<()> {
    if (value.is_empty() && !allow_empty) || value.len() > MAX_KEY_BYTES {
        return Err(Error::input("invalid key length"));
    }
    if value.chars().any(char::is_control) {
        return Err(Error::input("keys cannot contain control characters"));
    }
    Ok(())
}

impl Borrow<str> for Key {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for Key {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(&self.0)
    }
}

impl FromStr for Key {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::new(value)
    }
}

pub(crate) fn decode_identity(decoder: &mut Decoder<'_>) -> Result<(Tenant, Key)> {
    let tenant = Tenant::decode(decoder)?;
    let key = Key::decode(decoder)?;
    Ok((tenant, key))
}

pub(crate) fn encode_identity(encoder: &mut Encoder, tenant: &Tenant, key: &Key) -> Result<()> {
    tenant.encode(encoder)?;
    key.encode(encoder)
}
