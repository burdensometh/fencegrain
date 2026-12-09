use crate::{Error, Result};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

pub(crate) const LOCK_NAME: &str = "lock.fg";

pub(crate) fn is_regular(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(Error::corrupt(path, 0, "expected a regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(Error::io("stat", path, error)),
    }
}

pub(crate) fn remove_optional(path: &Path) -> Result<bool> {
    if !is_regular(path)? {
        return Ok(false);
    }
    fs::remove_file(path).map_err(|error| Error::io("remove managed file", path, error))?;
    Ok(true)
}

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    let directory = File::open(path).map_err(|error| Error::io("open directory", path, error))?;
    directory
        .sync_all()
        .map_err(|error| Error::io("sync directory", path, error))
}

pub(crate) struct RootLock {
    _file: File,
    path: PathBuf,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockMode {
    Shared,
    Exclusive,
}

impl RootLock {
    pub(crate) fn acquire(path: &Path, initialize: bool) -> Result<Self> {
        Self::acquire_with(path, initialize, LockMode::Exclusive)
    }

    pub(crate) fn acquire_with(path: &Path, initialize: bool, mode: LockMode) -> Result<Self> {
        if initialize {
            fs::create_dir_all(path)
                .map_err(|error| Error::io("create data directory", path, error))?;
        }
        let root = path
            .canonicalize()
            .map_err(|error| Error::io("resolve data directory", path, error))?;
        if !root.is_dir() {
            return Err(Error::input("database path is not a directory"));
        }
        let lock_path = root.join(LOCK_NAME);
        if !is_regular(&lock_path)? && !initialize {
            return Err(Error::missing("database lock file does not exist"));
        }
        let mut options = OpenOptions::new();
        options.read(true);
        if initialize {
            options.write(true).create(true).truncate(false);
        }
        let file = options
            .open(&lock_path)
            .map_err(|error| Error::io("open lock directory entry", &lock_path, error))?;
        let attempt = match mode {
            LockMode::Shared => file.try_lock_shared(),
            LockMode::Exclusive => file.try_lock(),
        };
        match attempt {
            Ok(()) => Ok(Self {
                _file: file,
                path: root,
            }),
            Err(TryLockError::WouldBlock) => Err(Error::Busy(root)),
            Err(TryLockError::Error(error)) => Err(Error::io("lock database", &lock_path, error)),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}
