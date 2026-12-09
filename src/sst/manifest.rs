use super::{SegmentMeta, MAX_SEGMENTS};
use crate::codec::{Decoder, Encoder, Frame, FrameRead, Framing};
use crate::mvcc::Ledger;
use crate::recovery::files::{is_regular, sync_dir};
use crate::wal::Progress;
use crate::{Error, Fault, Generation, Moment, Result};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::Path;

const MANIFEST_FORMAT: Framing = Framing::new(*b"FGMAN001", 16 * 1024 * 1024);
const ROOT_TAG: u32 = 1;
pub(crate) const MANIFEST_NAME: &str = "manifest.fg";
pub(crate) const MANIFEST_TEMP_NAME: &str = "manifest.next";

#[derive(Clone, Debug, Default)]
pub(crate) struct Manifest {
    pub(crate) epoch: u64,
    pub(crate) progress: Progress,
    pub(crate) segments: Vec<SegmentMeta>,
    pub(crate) ledger: Ledger,
}

impl Manifest {
    pub(crate) fn next_epoch(&self) -> Result<u64> {
        self.epoch
            .checked_add(1)
            .ok_or_else(|| Error::limit("manifest epochs exhausted"))
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.segments.iter().map(|meta| meta.physical_bytes).sum()
    }

    pub(crate) fn rows(&self) -> u64 {
        self.segments.iter().map(SegmentMeta::rows).sum()
    }

    fn validate(&self) -> Result<()> {
        if self.epoch == 0 || self.segments.len() > MAX_SEGMENTS {
            return Err(Error::input("invalid manifest epoch or segment count"));
        }
        let mut previous: Option<&SegmentMeta> = None;
        let mut finished_runs_max = Generation::ZERO;
        let mut current_run_max = Generation::ZERO;
        let mut total_bytes = 0u64;
        let mut total_rows = 0u64;
        for segment in &self.segments {
            if segment.id.epoch > self.epoch || segment.stats.max_generation > self.progress.generation {
                return Err(Error::input("segment exceeds manifest bounds"));
            }

            if let Some(last) = previous {
                if segment.id.epoch == last.id.epoch {
                    if segment.id.part != last.id.part + 1 || segment.stats.first <= last.stats.last {
                        return Err(Error::input("overlapping or discontinuous parts of one sorted run"));
                    }
                } else {
                    if segment.id.epoch < last.id.epoch || segment.id.part != 0 {
                        return Err(Error::input("manifest runs are unsorted"));
                    }
                    finished_runs_max = current_run_max;
                }
            } else if segment.id.part != 0 {
                return Err(Error::input("first part of a manifest run must be zero"));
            }
            if segment.stats.min_generation <= finished_runs_max {
                return Err(Error::input("generation ranges overlap across sorted runs"));
            }

            current_run_max = current_run_max.max(segment.stats.max_generation);
            total_bytes = total_bytes
                .checked_add(segment.physical_bytes)
                .ok_or_else(|| Error::limit("manifest bytes exceed integer range"))?;
            total_rows = total_rows
                .checked_add(segment.stats.rows)
                .ok_or_else(|| Error::limit("manifest rows exceed integer range"))?;
            previous = Some(segment);
        }
        self.ledger
            .check_bounds(self.progress.generation, self.progress.moment)?;
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut encoder = Encoder::new();
        encoder.u64(self.epoch);
        encoder.u64(self.progress.lsn);
        encoder.u64(self.progress.generation.number());
        encoder.u64(self.progress.moment.ticks());
        encoder.u32(self.segments.len() as u32);
        for segment in &self.segments {
            segment.encode(&mut encoder)?;
        }
        self.ledger.encode(&mut encoder)?;
        MANIFEST_FORMAT.encode(ROOT_TAG, &encoder.finish())
    }

    fn decode(frame: Frame, path: &Path) -> Result<Self> {
        let mut decoder = Decoder::new(&frame.payload, path, frame.offset);
        if frame.tag != ROOT_TAG {
            return Err(decoder.error("invalid manifest record kind"));
        }
        let epoch = decoder.u64()?;
        let lsn = decoder.u64()?;
        let generation = Generation::from_number(decoder.u64()?);
        let moment = Moment::from_ticks(decoder.u64()?);
        let progress = Progress::new(lsn, generation, moment)
            .map_err(|error| decoder.error(error.to_string()))?;
        let count = decoder.count(MAX_SEGMENTS, "manifest segment count")?;
        let mut segments = Vec::with_capacity(count);
        for _ in 0..count {
            segments.push(SegmentMeta::decode(&mut decoder)?);
        }
        // Manifests written before request tickets existed end after the
        // segment list; a trailing section is the receipt ledger.
        let ledger = if decoder.remaining() == 0 {
            Ledger::default()
        } else {
            Ledger::decode(&mut decoder)?
        };
        let manifest = Self {
            epoch,
            progress,
            segments,
            ledger,
        };
        manifest.validate().map_err(|error| decoder.error(error.to_string()))?;
        decoder.finish()?;
        Ok(manifest)
    }
}

pub(crate) fn read_manifest(root: &Path) -> Result<Manifest> {
    let path = root.join(MANIFEST_NAME);
    if !is_regular(&path)? {
        return Ok(Manifest::default());
    }
    let file = File::open(&path).map_err(|error| Error::io("open manifest", &path, error))?;
    let mut input = BufReader::new(file);
    let mut offset = 0;
    let frame = match MANIFEST_FORMAT.read(&mut input, &path, &mut offset)? {
        FrameRead::Full(frame) => frame,
        _ => return Err(Error::corrupt(&path, 0, "manifest is incomplete")),
    };
    let manifest = Manifest::decode(frame, &path)?;
    match MANIFEST_FORMAT.read(&mut input, &path, &mut offset)? {
        FrameRead::End => Ok(manifest),
        _ => Err(Error::corrupt(&path, offset, "trailing data in manifest")),
    }
}

pub(crate) fn write_manifest(root: &Path, manifest: &Manifest, fault: Fault) -> Result<()> {
    let bytes = manifest.encode()?;
    let path = root.join(MANIFEST_NAME);
    let temporary = root.join(MANIFEST_TEMP_NAME);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .map_err(|error| Error::io("create candidate manifest", &temporary, error))?;
    let written = if fault == Fault::ManifestPartial {
        &bytes[..bytes.len() / 2]
    } else {
        &bytes
    };
    file.write_all(written)
        .map_err(|error| Error::io("write candidate manifest", &temporary, error))?;
    file.sync_all()
        .map_err(|error| Error::io("sync candidate manifest", &temporary, error))?;
    if fault == Fault::ManifestPartial {
        fault.stop();
    }
    fs::rename(&temporary, &path)
        .map_err(|error| Error::io("publish candidate manifest", &path, error))?;
    sync_dir(root)
}
