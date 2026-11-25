use crate::{Error, Result};
use std::fmt;
use std::str::FromStr;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Fault {
    #[default]
    None,
    WalPartial,
    WalSynced,
    SstPartial,
    BeforeManifest,
    AfterManifest,
    ManifestPartial,
}

impl Fault {
    pub fn exit_code(self) -> Option<i32> {
        match self {
            Self::None => None,
            Self::WalPartial => Some(81),
            Self::WalSynced => Some(82),
            Self::SstPartial => Some(83),
            Self::BeforeManifest => Some(84),
            Self::AfterManifest => Some(85),
            Self::ManifestPartial => Some(86),
        }
    }

    pub(crate) fn stop(self) -> ! {
        let code = self.exit_code().expect("exit requested at a named fault");
        eprintln!("FENCEGRAIN fault={self} exit={code}");
        std::process::exit(code)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(match self {
            Self::None => "none",
            Self::WalPartial => "wal-partial",
            Self::WalSynced => "wal-synced",
            Self::SstPartial => "sst-partial",
            Self::BeforeManifest => "before-manifest",
            Self::AfterManifest => "after-manifest",
            Self::ManifestPartial => "manifest-partial",
        })
    }
}

impl FromStr for Fault {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        match input {
            "none" => Ok(Self::None),
            "wal-partial" => Ok(Self::WalPartial),
            "wal-synced" => Ok(Self::WalSynced),
            "sst-partial" => Ok(Self::SstPartial),
            "before-manifest" => Ok(Self::BeforeManifest),
            "after-manifest" => Ok(Self::AfterManifest),
            "manifest-partial" => Ok(Self::ManifestPartial),
            _ => Err(Error::input(format!("unknown fault point: {input}"))),
        }
    }
}
