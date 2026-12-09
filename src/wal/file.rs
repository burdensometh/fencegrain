use super::entry::{encode_base, encode_entry, Entry, WAL_NAME, WAL_TEMP_NAME};
use super::{LogScan, Progress, TailShape};
use crate::recovery::files::{is_regular, remove_optional, sync_dir};
use crate::{Error, Fault, Result};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

pub(crate) struct Log {
    file: File,
    path: PathBuf,
    size: u64,
}

impl Log {
    pub(crate) fn initialize(root: &Path, progress: Progress) -> Result<Self> {
        let path = root.join(WAL_NAME);
        if is_regular(&path)? {
            return Err(Error::Conflict("WAL already exists".into()));
        }
        Self::install(root, progress)
    }

    pub(crate) fn open_repaired(
        path: PathBuf,
        scan: &LogScan,
        trim_half_frame: bool,
    ) -> Result<Self> {
        let file = OpenOptions::new()
            .append(true)
            .open(&path)
            .map_err(|error| Error::io("open WAL for append", &path, error))?;
        if scan.partial_bytes != 0 {
            if !trim_half_frame || scan.tail_shape != TailShape::HalfFrame {
                return Err(Error::corrupt(
                    &path,
                    scan.valid_bytes,
                    "WAL has an incomplete tail that was not approved for repair",
                ));
            }
            file.set_len(scan.valid_bytes)
                .map_err(|error| Error::io("trim short WAL tail", &path, error))?;
            file.sync_all()
                .map_err(|error| Error::io("sync trimmed WAL", &path, error))?;
        }
        Ok(Self {
            file,
            path,
            size: scan.valid_bytes,
        })
    }

    pub(crate) fn append(&mut self, lsn: u64, entry: &Entry, fault: Fault) -> Result<()> {
        let bytes = encode_entry(lsn, entry)?;
        if fault == Fault::WalPartial {
            self.file
                .write_all(&bytes[..bytes.len() / 2])
                .map_err(|error| Error::io("write partial WAL frame", &self.path, error))?;
            self.sync()?;
            fault.stop();
        }
        self.file
            .write_all(&bytes)
            .map_err(|error| Error::io("append WAL", &self.path, error))?;
        self.sync()?;
        if fault == Fault::WalSynced {
            fault.stop();
        }
        self.size += bytes.len() as u64;
        Ok(())
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.size
    }

    pub(crate) fn rotate(&mut self, root: &Path, progress: Progress) -> Result<()> {
        let next = Self::install(root, progress)?;
        *self = next;
        Ok(())
    }

    fn install(root: &Path, progress: Progress) -> Result<Self> {
        let temporary = root.join(WAL_TEMP_NAME);
        let path = root.join(WAL_NAME);
        let base = encode_base(progress)?;
        remove_optional(&temporary)?;
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(&temporary)
            .map_err(|error| Error::io("create next WAL", &temporary, error))?;
        file.write_all(&base)
            .map_err(|error| Error::io("write WAL base", &temporary, error))?;
        file.sync_all()
            .map_err(|error| Error::io("sync WAL base", &temporary, error))?;
        fs::rename(&temporary, &path)
            .map_err(|error| Error::io("publish next WAL", &path, error))?;
        sync_dir(root)?;
        Ok(Self {
            file,
            path,
            size: base.len() as u64,
        })
    }

    fn sync(&self) -> Result<()> {
        self.file
            .sync_all()
            .map_err(|error| Error::io("sync WAL", &self.path, error))
    }
}
