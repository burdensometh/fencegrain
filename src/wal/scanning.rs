use super::entry::{decode_base, decode_entry, Entry, WAL_FORMAT};
use super::{EventWindow, Progress};
use crate::codec::FrameRead;
use crate::{Error, Result};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;

#[derive(Debug)]
pub(crate) struct LogScan {
    pub(crate) final_progress: Progress,
    pub(crate) covered_records: u64,
    pub(crate) replayed_transactions: u64,
    pub(crate) replayed_clocks: u64,
    /// True when any purge record is encoded in this WAL, whether covered by
    /// the manifest or replayed. A covered purge means the log was not
    /// rotated after the checkpoint that erased the key, so the frame may
    /// still physically encode values that must not survive.
    pub(crate) purges_seen: bool,
    pub(crate) valid_bytes: u64,
    pub(crate) physical_bytes: u64,
    pub(crate) partial_bytes: u64,
}

struct Cursor {
    current: Progress,
    checkpoint: Progress,
    reached_checkpoint: bool,
    covered_records: u64,
    replayed_transactions: u64,
    replayed_clocks: u64,
    purges_seen: bool,
}

impl Cursor {
    fn start(base: Progress, checkpoint: Progress, path: &Path) -> Result<Self> {
        if base.lsn > checkpoint.lsn {
            return Err(Error::corrupt(path, 0, "WAL base is newer than the manifest"));
        }
        if base.generation > checkpoint.generation || base.moment > checkpoint.moment {
            return Err(Error::corrupt(path, 0, "WAL base disagrees with manifest bounds"));
        }
        let at_checkpoint = base.lsn == checkpoint.lsn;
        if at_checkpoint && base != checkpoint {
            return Err(Error::corrupt(path, 0, "WAL base disagrees with manifest coordinate"));
        }
        Ok(Self {
            current: base,
            checkpoint,
            reached_checkpoint: at_checkpoint,
            covered_records: 0,
            replayed_transactions: 0,
            replayed_clocks: 0,
            purges_seen: false,
        })
    }

    fn visit<F>(
        &mut self,
        path: &Path,
        start: u64,
        end: u64,
        lsn: u64,
        entry: Entry,
        trace: &mut Option<EventWindow>,
        replay: &mut F,
    ) -> Result<()>
    where
        F: FnMut(Entry),
    {
        let next = self
            .current
            .advance(&entry)
            .map_err(|error| Error::corrupt(path, start, error.to_string()))?;
        if next.lsn != lsn {
            return Err(Error::corrupt(path, start, "discontinuous log sequence"));
        }
        let covered = next.lsn <= self.checkpoint.lsn;
        if matches!(&entry, Entry::Purge(_)) {
            self.purges_seen = true;
        }
        if let Some(trace) = trace {
            trace.observe(next, &entry, start, end, covered);
        }

        if covered {
            self.covered_records += 1;
            if next.lsn == self.checkpoint.lsn {
                if next != self.checkpoint {
                    return Err(Error::corrupt(path, start, "covered WAL disagrees with manifest"));
                }
                self.reached_checkpoint = true;
            }
        } else {
            match &entry {
                Entry::Clock(_) => self.replayed_clocks += 1,
                Entry::Transaction(_) | Entry::Purge(_) => self.replayed_transactions += 1,
            }
            replay(entry);
        }
        self.current = next;
        Ok(())
    }

    fn report(
        self,
        path: &Path,
        valid_bytes: u64,
        physical_bytes: u64,
        partial: bool,
    ) -> Result<LogScan> {
        if !self.reached_checkpoint {
            return Err(Error::corrupt(path, valid_bytes, "WAL ends before manifest coordinate"));
        }
        if physical_bytes < valid_bytes || (!partial && physical_bytes != valid_bytes) {
            return Err(Error::corrupt(path, valid_bytes, "WAL size changed during verification"));
        }
        Ok(LogScan {
            final_progress: self.current,
            covered_records: self.covered_records,
            replayed_transactions: self.replayed_transactions,
            replayed_clocks: self.replayed_clocks,
            purges_seen: self.purges_seen,
            valid_bytes,
            physical_bytes,
            partial_bytes: physical_bytes - valid_bytes,
        })
    }
}

pub(crate) fn read_log<F>(
    path: &Path,
    checkpoint: Progress,
    trace: &mut Option<EventWindow>,
    mut replay: F,
) -> Result<LogScan>
where
    F: FnMut(Entry),
{
    let file = File::open(path).map_err(|error| Error::io("open WAL", path, error))?;
    let physical_bytes = file
        .metadata()
        .map_err(|error| Error::io("stat WAL", path, error))?
        .len();
    let mut reader = BufReader::new(file);
    let mut offset = 0;
    let base = match WAL_FORMAT.read(&mut reader, path, &mut offset)? {
        FrameRead::Full(frame) => decode_base(frame, path)?,
        _ => return Err(Error::corrupt(path, 0, "missing complete WAL base")),
    };
    let mut cursor = Cursor::start(base, checkpoint, path)?;
    loop {
        let start = offset;
        match WAL_FORMAT.read(&mut reader, path, &mut offset)? {
            FrameRead::Full(frame) => {
                let (lsn, entry) = decode_entry(frame, path)?;
                cursor.visit(path, start, offset, lsn, entry, trace, &mut replay)?;
            }
            FrameRead::End => return cursor.report(path, offset, physical_bytes, false),
            FrameRead::Partial => return cursor.report(path, offset, physical_bytes, true),
        }
    }
}
