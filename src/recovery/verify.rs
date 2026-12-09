use super::files::{is_regular, RootLock};
use super::inventory::{inventory, DiskReport};
use crate::mvcc::Index;
use crate::sst::{read_manifest, restore_tables, Manifest, MANIFEST_TEMP_NAME};
use crate::wal::{read_log, Entry, EventWindow, LogPage, LogScan, Progress, WAL_NAME, WAL_TEMP_NAME};
use crate::{Error, Result, View};
use std::path::Path;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryReport {
    pub checkpoint_epoch: u64,
    pub checkpoint_lsn: u64,
    pub checkpoint_view: View,
    pub recovered_lsn: u64,
    pub recovered_view: View,
    pub covered_records: u64,
    pub replayed_transactions: u64,
    pub replayed_clocks: u64,
    pub valid_log_bytes: u64,
    pub observed_log_bytes: u64,
    pub partial_tail_bytes: u64,
    pub removed_artifacts: usize,
    pub removed_bytes: u64,
    pub disk: DiskReport,
}

pub(super) struct Verified {
    pub(super) manifest: Manifest,
    pub(super) index: Index,
    pub(super) disk: DiskReport,
    pub(super) log_scan: Option<LogScan>,
    /// True when a purge record was replayed from the WAL beyond the
    /// checkpoint. Its values are already gone from the index, but they can
    /// still be encoded in older live tables and log frames until a
    /// replacement run is published.
    pub(super) pending_purge: bool,
}

impl Verified {
    pub(super) fn final_progress(&self) -> Progress {
        self.log_scan
            .as_ref()
            .map_or(self.manifest.progress, |scan| scan.final_progress)
    }

    pub(super) fn report(&self) -> RecoveryReport {
        let scan = self.log_scan.as_ref();
        let final_progress = self.final_progress();
        RecoveryReport {
            checkpoint_epoch: self.manifest.epoch,
            checkpoint_lsn: self.manifest.progress.lsn,
            checkpoint_view: self.manifest.progress.view(),
            recovered_lsn: final_progress.lsn,
            recovered_view: final_progress.view(),
            covered_records: scan.map_or(0, |scan| scan.covered_records),
            replayed_transactions: scan.map_or(0, |scan| scan.replayed_transactions),
            replayed_clocks: scan.map_or(0, |scan| scan.replayed_clocks),
            valid_log_bytes: scan.map_or(0, |scan| scan.valid_bytes),
            observed_log_bytes: scan.map_or(0, |scan| scan.physical_bytes),
            partial_tail_bytes: scan.map_or(0, |scan| scan.partial_bytes),
            removed_artifacts: 0,
            removed_bytes: 0,
            disk: self.disk.clone(),
        }
    }
}

pub(super) fn verify(root: &Path, allow_initialization: bool) -> Result<Verified> {
    verify_with_trace(root, allow_initialization, &mut None)
}

fn verify_with_trace(
    root: &Path,
    allow_initialization: bool,
    trace: &mut Option<EventWindow>,
) -> Result<Verified> {
    let manifest = read_manifest(root)?;
    let disk = inventory(root, &manifest)?;
    let mut index = restore_tables(root, &manifest)?;
    let path = root.join(WAL_NAME);
    let mut pending_purge = false;
    let log_scan = if is_regular(&path)? {
        Some(read_log(&path, manifest.progress, trace, |entry| match entry {
            Entry::Transaction(commit) => index.apply(commit),
            Entry::Purge(purge) => {
                index.purge(&purge.tenant, &purge.key);
                pending_purge = true;
            }
            Entry::Clock(_) => {}
        })?)
    } else if allow_initialization
        && manifest.epoch == 0
        && disk.obsolete_files.is_empty()
        && disk.staging_files.iter().all(|file| file.name == WAL_TEMP_NAME)
    {
        None
    } else {
        let detail = if disk.staging_files.iter().any(|file| file.name == MANIFEST_TEMP_NAME) {
            "WAL is missing while a candidate manifest exists"
        } else {
            "WAL is missing"
        };
        return Err(Error::corrupt(&path, 0, detail));
    };
    Ok(Verified {
        manifest,
        index,
        disk,
        log_scan,
        pending_purge,
    })
}

pub(crate) fn inspect(path: &Path) -> Result<RecoveryReport> {
    inspect_index(path, |report, _| report)
}

pub(crate) fn inspect_index<T>(
    path: &Path,
    collect: impl FnOnce(RecoveryReport, &Index) -> T,
) -> Result<T> {
    let root = RootLock::acquire(path, false)?;
    let verified = verify(root.path(), false)?;
    Ok(collect(verified.report(), &verified.index))
}

pub(crate) fn inspect_timeline(
    path: &Path,
    after: u64,
    limit: usize,
) -> Result<(RecoveryReport, LogPage)> {
    let window = EventWindow::new(after, limit)?;
    let root = RootLock::acquire(path, false)?;
    let mut trace = Some(window);
    let verified = verify_with_trace(root.path(), false, &mut trace)?;
    let page = trace.expect("timeline window is retained by scanner").finish();
    Ok((verified.report(), page))
}
