use super::files::RootLock;
use super::inventory::{clear_abandoned, inventory, DiskReport};
use super::verify::{verify, RecoveryReport};
use crate::compact::build_segment_layout;
use crate::mvcc::Index;
use crate::sst::{
    read_segment_rows, write_manifest, write_run, Manifest, SegmentMeta, MAX_SEGMENTS,
};
use crate::wal::{Entry, Log, Progress, WAL_NAME};
use crate::{Error, Fault, Result};
use std::path::Path;

pub(crate) struct Recovered {
    pub(crate) catalog: Catalog,
    pub(crate) index: Index,
    pub(crate) report: RecoveryReport,
    pub(crate) progress: Progress,
}

pub(crate) struct Catalog {
    root: RootLock,
    manifest: Manifest,
    log: Log,
    segment_target: usize,
}

/// Physical accounting for one segment-preserving compaction publication.
pub(crate) struct SegmentCompaction {
    pub(crate) disk: DiskReport,
    pub(crate) segments_before: usize,
    pub(crate) segments_after: usize,
    pub(crate) reused_segments: usize,
    pub(crate) rewritten_slots: usize,
    pub(crate) written_segments: usize,
    pub(crate) bytes_reused: u64,
    pub(crate) bytes_written: u64,
}

impl Catalog {
    pub(crate) fn open(path: &Path, segment_target: usize) -> Result<Recovered> {
        let root = RootLock::acquire(path, true)?;
        let mut verified = verify(root.path(), true)?;
        let progress = verified.final_progress();
        let log = match &verified.log_scan {
            Some(scan) => Log::open_repaired(root.path().join(WAL_NAME), scan)?,
            None => Log::initialize(root.path(), progress)?,
        };
        let (count, bytes) = clear_abandoned(root.path(), &verified.disk)?;
        if verified.manifest.epoch == 0 && progress == Progress::default() {
            verified.manifest.epoch = 1;
            write_manifest(root.path(), &verified.manifest, Fault::None)?;
        }
        let mut report = verified.report();
        report.removed_artifacts = count;
        report.removed_bytes = bytes;
        report.disk = inventory(root.path(), &verified.manifest)?;
        Ok(Recovered {
            catalog: Self {
                root,
                manifest: verified.manifest,
                log,
                segment_target,
            },
            index: verified.index,
            report,
            progress,
        })
    }

    pub(crate) fn append(&mut self, lsn: u64, entry: &Entry, fault: Fault) -> Result<()> {
        self.log.append(lsn, entry, fault)
    }

    pub(crate) fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub(crate) fn wal_bytes(&self) -> u64 {
        self.log.bytes()
    }

    pub(crate) fn inventory(&self) -> Result<DiskReport> {
        inventory(self.root.path(), &self.manifest)
    }

    pub(crate) fn ensure_flush_capacity(&self, progress: Progress) -> Result<()> {
        if self.manifest.segments.len() == MAX_SEGMENTS
            && progress.generation > self.manifest.progress.generation
        {
            return Err(Error::limit("compaction required before writing another run"));
        }
        Ok(())
    }

    /// Persist a committed tail as a new sorted run appended to the manifest.
    pub(crate) fn append_run(
        &mut self,
        index: &Index,
        progress: Progress,
        fault: Fault,
    ) -> Result<DiskReport> {
        let epoch = self.manifest.next_epoch()?;
        let root = self.root.path();
        let mut tables = self.manifest.segments.clone();
        let inherited = self.manifest.progress.generation;
        let rows = index.rows().filter(|(_, _, version)| version.generation > inherited);
        let run = write_run(
            root,
            epoch,
            0,
            self.segment_target,
            MAX_SEGMENTS - tables.len(),
            rows,
            fault,
        )?;
        tables.extend(run);
        let next = Manifest {
            epoch,
            progress,
            segments: tables,
        };
        if fault == Fault::BeforeManifest {
            fault.stop();
        }
        write_manifest(root, &next, fault)?;
        if fault == Fault::AfterManifest {
            fault.stop();
        }
        self.log.rotate(root, progress)?;
        let report = inventory(root, &next)?;
        let (count, _) = clear_abandoned(root, &report)?;
        self.manifest = next;
        if count == 0 {
            return Ok(report);
        }
        self.inventory()
    }

    /// Publish a segment-preserving compaction.
    ///
    /// Every published segment whose rows survive in `planned` exactly is
    /// referenced by its original identity and never touched on disk.  Only
    /// the slots whose rows are dropped, shadowed or otherwise changed are
    /// rewritten into fresh segment files under the new manifest epoch.  The
    /// publication order is the old slot order with replacement files inserted
    /// in place, so recovery restores the planned history in generation order.
    /// All new artifacts are fsynced and the new manifest is atomically renamed
    /// before any old managed file is removed; a crash at any fault point (or a
    /// real process exit) therefore leaves a fully recoverable root.
    pub(crate) fn compact_segments(
        &mut self,
        planned: &Index,
        progress: Progress,
        fault: Fault,
    ) -> Result<SegmentCompaction> {
        let root = self.root.path();
        let epoch = self.manifest.next_epoch()?;
        let current: Vec<SegmentMeta> = self.manifest.segments.clone();

        let mut rows_by_slot = Vec::with_capacity(current.len());
        for meta in &current {
            rows_by_slot.push(read_segment_rows(root, meta)?);
        }
        let layout = build_segment_layout(planned, &current, &rows_by_slot)?;

        let mut next_segments: Vec<SegmentMeta> = Vec::with_capacity(current.len());
        let mut part_cursor: u32 = 0;
        let mut written_segments = 0usize;
        let mut bytes_written = 0u64;
        let mut reused_segments = 0usize;
        let mut bytes_reused = 0u64;
        let mut rewritten_slots = 0usize;

        for (slot, meta) in current.iter().enumerate() {
            if layout.reuse[slot] {
                next_segments.push(meta.clone());
                reused_segments += 1;
                bytes_reused = bytes_reused.saturating_add(meta.physical_bytes);
                continue;
            }
            rewritten_slots += 1;
            let piece = layout
                .pieces
                .iter()
                .find(|piece| piece.slot == slot)
                .expect("rewrite slot has a piece");
            let budget = MAX_SEGMENTS.saturating_sub(part_cursor as usize);
            let metas = write_run(
                root,
                epoch,
                part_cursor,
                self.segment_target,
                budget,
                piece.rows.iter().map(|(tenant, key, version)| (tenant, key, version)),
                fault,
            )?;
            part_cursor = part_cursor.saturating_add(metas.len() as u32);
            written_segments += metas.len();
            for written in &metas {
                bytes_written = bytes_written.saturating_add(written.physical_bytes);
            }
            next_segments.extend(metas);
        }

        if !layout.tail.is_empty() {
            let budget = MAX_SEGMENTS.saturating_sub(part_cursor as usize);
            let metas = write_run(
                root,
                epoch,
                part_cursor,
                self.segment_target,
                budget,
                layout.tail.iter().map(|(tenant, key, version)| (tenant, key, version)),
                fault,
            )?;
            written_segments += metas.len();
            for written in &metas {
                bytes_written = bytes_written.saturating_add(written.physical_bytes);
            }
            next_segments.extend(metas);
        }

        if next_segments.len() > MAX_SEGMENTS {
            return Err(Error::limit("segment limit reached after compaction"));
        }

        let next = Manifest {
            epoch,
            progress,
            segments: next_segments,
        };
        if fault == Fault::BeforeManifest {
            fault.stop();
        }
        write_manifest(root, &next, fault)?;
        if fault == Fault::AfterManifest {
            fault.stop();
        }
        self.log.rotate(root, progress)?;
        let report = inventory(root, &next)?;
        let (count, _) = clear_abandoned(root, &report)?;
        self.manifest = next;
        let disk = if count == 0 {
            report
        } else {
            self.inventory()?
        };
        Ok(SegmentCompaction {
            disk,
            segments_before: current.len(),
            segments_after: self.manifest.segments.len(),
            reused_segments,
            rewritten_slots,
            written_segments,
            bytes_reused,
            bytes_written,
        })
    }

    /// Dry-run the segment layout decisions for PREVIEW without writing or
    /// publishing anything.
    pub(crate) fn preview_segments(&self, planned: &Index) -> Result<SegmentPreview> {
        let root = self.root.path();
        let current = self.manifest.segments.clone();
        let mut rows_by_slot = Vec::with_capacity(current.len());
        for meta in &current {
            rows_by_slot.push(read_segment_rows(root, meta)?);
        }
        let layout = build_segment_layout(planned, &current, &rows_by_slot)?;
        let mut estimated_written = 0u64;
        let mut would_write_segments = 0usize;
        for piece in &layout.pieces {
            if piece.rows.is_empty() {
                continue;
            }
            would_write_segments += 1;
            estimated_written = estimated_written
                .saturating_add(crate::sst::measure_rows_bytes(
                    piece.rows.iter().map(|(t, k, v)| (t, k, v)),
                )?);
        }
        if !layout.tail.is_empty() {
            would_write_segments += 1;
            estimated_written = estimated_written.saturating_add(
                crate::sst::measure_rows_bytes(layout.tail.iter().map(|(t, k, v)| (t, k, v)))?,
            );
        }
        Ok(SegmentPreview {
            segments_total: layout.segments_total,
            segments_reused: layout.segments_reused,
            rewritten_slots: layout.segments_rewritten,
            would_write_segments,
            bytes_reused: layout.bytes_reused,
            estimated_written,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SegmentPreview {
    pub(crate) segments_total: usize,
    pub(crate) segments_reused: usize,
    pub(crate) rewritten_slots: usize,
    pub(crate) would_write_segments: usize,
    pub(crate) bytes_reused: u64,
    pub(crate) estimated_written: u64,
}
