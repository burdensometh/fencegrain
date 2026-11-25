use super::Manifest;
use crate::{Generation, Key, Moment, Tenant, View};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentInfo {
    pub file: String,
    pub part: u32,
    pub rows: u64,
    pub physical_bytes: u64,
    pub payload_bytes: u64,
    pub tombstones: u64,
    pub first_key: (Tenant, Key),
    pub last_key: (Tenant, Key),
    pub first_generation: Generation,
    pub last_generation: Generation,
    pub expiration_range: Option<(Moment, Moment)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SortedRun {
    pub epoch: u64,
    pub segments: Vec<SegmentInfo>,
    pub rows: u64,
    pub bytes: u64,
    pub payload_bytes: u64,
    pub first_generation: Generation,
    pub last_generation: Generation,
}

impl SortedRun {
    fn new(epoch: u64, segment: SegmentInfo) -> Self {
        Self {
            epoch,
            rows: segment.rows,
            bytes: segment.physical_bytes,
            payload_bytes: segment.payload_bytes,
            first_generation: segment.first_generation,
            last_generation: segment.last_generation,
            segments: vec![segment],
        }
    }

    fn add(&mut self, segment: SegmentInfo) {
        self.rows += segment.rows;
        self.bytes += segment.physical_bytes;
        self.payload_bytes += segment.payload_bytes;
        self.first_generation = self.first_generation.min(segment.first_generation);
        self.last_generation = self.last_generation.max(segment.last_generation);
        self.segments.push(segment);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointInfo {
    pub epoch: u64,
    pub lsn: u64,
    pub view: View,
    pub runs: Vec<SortedRun>,
}

impl Manifest {
    pub(crate) fn describe(&self) -> CheckpointInfo {
        let mut runs: Vec<SortedRun> = Vec::new();
        for segment in &self.segments {
            let stats = &segment.stats;
            let info = SegmentInfo {
                file: segment.id.file_name(),
                part: segment.id.part,
                rows: stats.rows,
                physical_bytes: segment.physical_bytes,
                payload_bytes: stats.value_bytes,
                tombstones: stats.tombstones,
                first_key: stats.first.key_identity(),
                last_key: stats.last.key_identity(),
                first_generation: stats.min_generation,
                last_generation: stats.max_generation,
                expiration_range: stats.earliest_expiry.zip(stats.latest_expiry),
            };
            if let Some(run) = runs.last_mut().filter(|run| run.epoch == segment.id.epoch) {
                run.add(info);
            } else {
                runs.push(SortedRun::new(segment.id.epoch, info));
            }
        }
        CheckpointInfo {
            epoch: self.epoch,
            lsn: self.progress.lsn,
            view: self.progress.view(),
            runs,
        }
    }
}
