use super::entry::{decode_base, decode_entry, Entry, WAL_FORMAT};
use super::{EventWindow, Progress};
use crate::codec::FrameRead;
use crate::{Error, Generation, Moment, Result, Tenant};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;

/// Shape of the physical WAL suffix that follows the last complete frame.
///
/// `FrameRead::Partial` is only ever returned for a strict prefix of the next
/// frame (short header, short payload or short trailer), so `HalfFrame` is an
/// interrupted write that a confirmed repair may trim. A complete frame whose
/// checksum is wrong, or trailing bytes that do not begin with the frame magic,
/// surface as `Error::Corrupt` instead and are never treated as a half write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TailShape {
    Clean,
    HalfFrame,
}

/// Summary of the last committed batch still present in the valid prefix.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LastBatch {
    pub(crate) lsn: u64,
    pub(crate) generation: Generation,
    pub(crate) time: Moment,
    pub(crate) tenant: Tenant,
    pub(crate) mutations: usize,
}

#[derive(Debug)]
pub(crate) struct LogScan {
    pub(crate) final_progress: Progress,
    pub(crate) covered_records: u64,
    pub(crate) replayed_transactions: u64,
    pub(crate) replayed_clocks: u64,
    pub(crate) valid_bytes: u64,
    pub(crate) physical_bytes: u64,
    pub(crate) partial_bytes: u64,
    pub(crate) last_batch: Option<LastBatch>,
    pub(crate) tail_shape: TailShape,
}

struct Cursor {
    current: Progress,
    checkpoint: Progress,
    reached_checkpoint: bool,
    covered_records: u64,
    replayed_transactions: u64,
    replayed_clocks: u64,
    last_batch: Option<LastBatch>,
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
            last_batch: None,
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
        if let Some(trace) = trace {
            trace.observe(next, &entry, start, end, covered);
        }
        let batch = match &entry {
            Entry::Transaction(commit) => Some(LastBatch {
                lsn: next.lsn,
                generation: commit.generation,
                time: commit.time,
                tenant: commit.tenant().clone(),
                mutations: commit.len(),
            }),
            Entry::Clock(_) => None,
        };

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
                Entry::Transaction(_) => self.replayed_transactions += 1,
            }
            replay(entry);
        }
        if let Some(batch) = batch {
            self.last_batch = Some(batch);
        }
        self.current = next;
        Ok(())
    }

    fn report(
        self,
        path: &Path,
        valid_bytes: u64,
        physical_bytes: u64,
        shape: TailShape,
    ) -> Result<LogScan> {
        if !self.reached_checkpoint {
            return Err(Error::corrupt(path, valid_bytes, "WAL ends before manifest coordinate"));
        }
        let partial = shape != TailShape::Clean;
        if physical_bytes < valid_bytes || (!partial && physical_bytes != valid_bytes) {
            return Err(Error::corrupt(path, valid_bytes, "WAL size changed during verification"));
        }
        Ok(LogScan {
            final_progress: self.current,
            covered_records: self.covered_records,
            replayed_transactions: self.replayed_transactions,
            replayed_clocks: self.replayed_clocks,
            valid_bytes,
            physical_bytes,
            partial_bytes: physical_bytes - valid_bytes,
            last_batch: self.last_batch,
            tail_shape: shape,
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
            FrameRead::End => return cursor.report(path, offset, physical_bytes, TailShape::Clean),
            FrameRead::Partial => {
                return cursor.report(path, start, physical_bytes, TailShape::HalfFrame)
            }
        }
    }
}
