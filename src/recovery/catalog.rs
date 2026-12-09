use super::files::RootLock;
use super::inventory::{clear_abandoned, inventory, DiskReport};
use super::verify::{verify, RecoveryReport};
use crate::mvcc::Index;
use crate::sst::{write_manifest, write_run, Manifest, MAX_SEGMENTS};
use crate::wal::{Entry, Log, Progress, WAL_NAME};
use crate::{Error, Fault, Result};
use std::path::Path;

pub(crate) struct Recovered {
    pub(crate) catalog: Catalog,
    pub(crate) index: Index,
    pub(crate) report: RecoveryReport,
    pub(crate) progress: Progress,
}

#[derive(Clone, Copy)]
pub(crate) enum Checkpoint {
    AppendRun,
    ReplaceRuns,
}

pub(crate) struct Catalog {
    root: RootLock,
    manifest: Manifest,
    log: Log,
    segment_target: usize,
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

        let mut catalog = Self {
            root,
            manifest: verified.manifest,
            log,
            segment_target,
        };
        // Two cases still need a final replacement run before serving:
        // a purge replayed beyond the checkpoint whose replacement run never
        // published, and a published replacement whose WAL rotation never
        // happened. In both, a live log frame can still encode erased values.
        let log_has_purge = verified
            .log_scan
            .as_ref()
            .is_some_and(|scan| scan.purges_seen);
        if verified.pending_purge || log_has_purge {
            catalog
                .checkpoint(Checkpoint::ReplaceRuns, &verified.index, progress, Fault::None)
                .map_err(|error| {
                    Error::corrupt(
                        &path.join(WAL_NAME),
                        progress.lsn,
                        format!("could not finish a durable purge: {error}"),
                    )
                })?;
        }
        report.disk = inventory(catalog.root.path(), &catalog.manifest)?;
        Ok(Recovered {
            catalog,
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

    pub(crate) fn checkpoint(
        &mut self,
        mode: Checkpoint,
        index: &Index,
        progress: Progress,
        fault: Fault,
    ) -> Result<DiskReport> {
        let epoch = self.manifest.next_epoch()?;
        let root = self.root.path();
        let mut tables = match mode {
            Checkpoint::AppendRun => self.manifest.segments.clone(),
            Checkpoint::ReplaceRuns => Vec::new(),
        };
        let inherited = self.manifest.progress.generation;
        let rows = index.rows().filter(|(_, _, version)| match mode {
            Checkpoint::AppendRun => version.generation > inherited,
            Checkpoint::ReplaceRuns => true,
        });
        let run = write_run(
            root,
            epoch,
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
}
