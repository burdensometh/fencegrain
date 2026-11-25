use std::error;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Input(String),
    Limit(String),
    Conflict(String),
    Missing(String),
    Busy(PathBuf),
    Corrupt {
        path: PathBuf,
        offset: u64,
        detail: String,
    },
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    Unavailable(String),
}

impl Error {
    pub(crate) fn input(detail: impl Into<String>) -> Self {
        Self::Input(detail.into())
    }

    pub(crate) fn limit(detail: impl Into<String>) -> Self {
        Self::Limit(detail.into())
    }

    pub(crate) fn missing(detail: impl Into<String>) -> Self {
        Self::Missing(detail.into())
    }

    pub(crate) fn corrupt(path: &Path, offset: u64, detail: impl Into<String>) -> Self {
        Self::Corrupt {
            path: path.to_path_buf(),
            offset,
            detail: detail.into(),
        }
    }

    pub(crate) fn io(operation: &'static str, path: &Path, source: io::Error) -> Self {
        Self::Io {
            operation,
            path: path.to_path_buf(),
            source,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Input(_) => "INPUT",
            Self::Limit(_) => "LIMIT",
            Self::Conflict(_) => "CONFLICT",
            Self::Missing(_) => "MISSING",
            Self::Busy(_) => "BUSY",
            Self::Corrupt { .. } => "CORRUPT",
            Self::Io { .. } => "IO",
            Self::Unavailable(_) => "UNAVAILABLE",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(detail)
            | Self::Limit(detail)
            | Self::Conflict(detail)
            | Self::Missing(detail)
            | Self::Unavailable(detail) => output.write_str(detail),
            Self::Busy(path) => write!(output, "database is already locked: {}", path.display()),
            Self::Corrupt {
                path,
                offset,
                detail,
            } => write!(output, "{} at byte {}: {}", path.display(), offset, detail),
            Self::Io {
                operation,
                path,
                source,
            } => write!(output, "{} {}: {}", operation, path.display(), source),
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}
