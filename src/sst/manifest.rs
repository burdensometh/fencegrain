use super::{SegmentMeta, MAX_SEGMENTS};
use crate::codec::{Decoder, Encoder, Frame, FrameRead, Framing};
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
        // A manifest is an ordered restoration stream.  Two consecutive segments
        // are safely ordered when either their row-position intervals are
        // strictly disjoint (a sorted run's parts, including inline replacements
        // that occupy the same key interval), or the newer segment's generations
        // are all above every generation seen so far (a new generation band, as
        // produced by flushes and by the trailing tail of a compaction).
        // Segment-preserving compaction may interleave verbatim old segments
        // (still carrying their original epoch/part ids) with freshly written
        // replacements, so epoch monotonicity alone is no longer required.
        let mut seen_ids = std::collections::BTreeSet::new();
        let mut previous: Option<&SegmentMeta> = None;
        let mut max_generation_seen = Generation::ZERO;
        let mut total_bytes = 0u64;
        let mut total_rows = 0u64;
        for segment in &self.segments {
            if segment.id.epoch > self.epoch || segment.stats.max_generation > self.progress.generation {
                return Err(Error::input("segment exceeds manifest bounds"));
            }
            if !seen_ids.insert(segment.id) {
                return Err(Error::input("duplicate segment identity in manifest"));
            }

            if let Some(last) = previous {
                let interval_chain = last.stats.last < segment.stats.first;
                let generation_band = segment.stats.min_generation > max_generation_seen;
                if !interval_chain && !generation_band {
                    return Err(Error::input(
                        "manifest segment order cannot be restored in generation order",
                    ));
                }
            }

            max_generation_seen = max_generation_seen.max(segment.stats.max_generation);
            total_bytes = total_bytes
                .checked_add(segment.physical_bytes)
                .ok_or_else(|| Error::limit("manifest bytes exceed integer range"))?;
            total_rows = total_rows
                .checked_add(segment.stats.rows)
                .ok_or_else(|| Error::limit("manifest rows exceed integer range"))?;
            previous = Some(segment);
        }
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
        let manifest = Self {
            epoch,
            progress,
            segments,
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
