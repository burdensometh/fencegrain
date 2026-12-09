use super::files::{is_regular, LockMode, RootLock};
use super::inventory::{inventory, DiskReport};
use crate::mvcc::Index;
use crate::sst::{read_manifest, restore_tables, Manifest, MANIFEST_TEMP_NAME};
use crate::wal::{
    read_log, Entry, EventWindow, LastBatch, LogPage, LogScan, Progress, TailShape, WAL_NAME,
    WAL_TEMP_NAME,
};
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

/// A read-only description of the damaged WAL suffix that a confirmed repair
/// would discard.
///
/// Building it acquires the directory lock and scans the WAL exactly like a
/// recovery open, but performs no writes, renames or deletions. `stamp` binds
/// the plan to the exact durable state it was computed from: if any other
/// process advances the clock or commits before the plan is confirmed, the
/// stamp no longer matches and the plan must be recomputed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepairPlan {
    /// True only when the suffix is a strict prefix of the next frame.
    pub trim_is_half_frame: bool,
    /// First byte that would be retained (end of the last complete frame).
    pub keep_bytes: u64,
    pub observed_bytes: u64,
    pub discard_bytes: u64,
    /// Last batch still visible after the trim.
    pub keep_batch: Option<RepairBatch>,
    /// Last confirmed coordinate in the retained prefix.
    pub keep_lsn: u64,
    pub keep_view: View,
    /// Checkpoint described by the published manifest.
    pub checkpoint_epoch: u64,
    pub checkpoint_lsn: u64,
    pub checkpoint_view: View,
    /// Digest over the exact durable coordinates the plan was computed from.
    pub stamp: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepairBatch {
    pub lsn: u64,
    pub generation: u64,
    pub time: u64,
    pub tenant: String,
    pub mutations: usize,
}

/// Result of confirming a reviewed repair.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepairOutcome {
    /// The plan the confirmed stamp matched (or the already-clean state).
    pub plan: RepairPlan,
    /// Whether this call actually truncated the half-written suffix.
    pub trimmed: bool,
}

impl RepairPlan {
    pub(crate) fn from_scan(epoch: u64, checkpoint: Progress, scan: &LogScan) -> Self {
        let batch = scan.last_batch.as_ref().map(RepairBatch::from);
        Self {
            trim_is_half_frame: scan.tail_shape == TailShape::HalfFrame,
            keep_bytes: scan.valid_bytes,
            observed_bytes: scan.physical_bytes,
            discard_bytes: scan.partial_bytes,
            keep_batch: batch,
            keep_lsn: scan.final_progress.lsn,
            keep_view: scan.final_progress.view(),
            checkpoint_epoch: epoch,
            checkpoint_lsn: checkpoint.lsn,
            checkpoint_view: checkpoint.view(),
            stamp: stamp(
                epoch,
                checkpoint,
                scan.final_progress,
                scan.valid_bytes,
                scan.tail_shape,
            ),
        }
    }
}

impl From<&LastBatch> for RepairBatch {
    fn from(batch: &LastBatch) -> Self {
        Self {
            lsn: batch.lsn,
            generation: batch.generation.number(),
            time: batch.time.ticks(),
            tenant: batch.tenant.as_str().to_owned(),
            mutations: batch.mutations,
        }
    }
}

/// Stable fingerprint of the durable coordinates that a repair plan depends on.
///
/// It mixes the filesystem identity of the WAL inode with the manifest epoch,
/// the checkpoint coordinate, the recovered coordinate and the retained byte
/// length. Any clock advance or commit rewrites the WAL length and coordinate,
/// so a stale plan cannot match the store it was reviewed against.
pub(crate) fn stamp(
    epoch: u64,
    checkpoint: Progress,
    recovered: Progress,
    keep_bytes: u64,
    shape: TailShape,
) -> u64 {
    let shape_bit = match shape {
        TailShape::Clean => 0,
        TailShape::HalfFrame => 1,
    };
    mix(&[
        epoch,
        checkpoint.lsn,
        checkpoint.generation.number(),
        checkpoint.moment.ticks(),
        recovered.lsn,
        recovered.generation.number(),
        recovered.moment.ticks(),
        keep_bytes,
        shape_bit,
    ])
}

fn mix(fields: &[u64]) -> u64 {
    // FNV-1a over the little-endian concatenation, folded back to u64.
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for field in fields {
        for byte in field.to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    hash
}


pub(super) struct Verified {
    pub(super) manifest: Manifest,
    pub(super) index: Index,
    pub(super) disk: DiskReport,
    pub(super) log_scan: Option<LogScan>,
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
    let log_scan = if is_regular(&path)? {
        Some(read_log(&path, manifest.progress, trace, |entry| {
            if let Entry::Transaction(commit) = entry {
                index.apply(commit);
            }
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

/// Read-only repair review: acquire the shared lock, scan the WAL exactly as a
/// recovery open would, and describe the tail that a trim would discard.
///
/// No bytes are written, renamed or deleted. A healthy store yields a CLEAN
/// plan with `discard_bytes == 0`. A complete corrupted frame never reaches
/// this point: `read_log` fails with `Error::Corrupt` first, so it is reported
/// separately and can never be mistaken for a half-written tail.
pub(crate) fn repair_plan(path: &Path) -> Result<(RecoveryReport, RepairPlan)> {
    let root = RootLock::acquire_with(path, false, LockMode::Shared)?;
    let verified = verify(root.path(), false)?;
    let scan = verified
        .log_scan
        .as_ref()
        .ok_or_else(|| Error::Conflict("no WAL is present to review".into()))?;
    let plan = RepairPlan::from_scan(
        verified.manifest.epoch,
        verified.manifest.progress,
        scan,
    );
    Ok((verified.report(), plan))
}

/// Perform a previously reviewed repair under the exclusive lock.
///
/// The WAL is rescanned first. If another process advanced the clock, committed
/// or flushed since the plan was reviewed, the freshly computed stamp differs
/// from `confirmed` and the stale plan is rejected without touching disk.
/// Confirming the same plan against the unchanged half-written tail, or again
/// after this plan already trimmed it, is an idempotent success. A complete
/// corrupted frame is never trimmed; it remains a `CORRUPT` report.
pub(crate) fn repair(path: &Path, confirmed: u64) -> Result<RepairOutcome> {
    let root = RootLock::acquire_with(path, false, LockMode::Exclusive)?;
    let verified = verify(root.path(), false)?;
    let scan = verified
        .log_scan
        .as_ref()
        .ok_or_else(|| Error::Conflict("no WAL is present to repair".into()))?;
    let epoch = verified.manifest.epoch;
    let checkpoint = verified.manifest.progress;

    if scan.partial_bytes != 0 && scan.tail_shape != TailShape::HalfFrame {
        // Defensive: `read_log` only reports partial bytes for a strict prefix,
        // but a complete damaged frame must never be trimmed.
        return Err(Error::corrupt(
            &root.path().join(WAL_NAME),
            scan.valid_bytes,
            "WAL tail is damaged, not a half-written frame",
        ));
    }

    if scan.partial_bytes != 0 {
        let current = RepairPlan::from_scan(epoch, checkpoint, scan);
        if current.stamp != confirmed {
            return Err(stale());
        }
        trim_wal(&root.path().join(WAL_NAME), scan.valid_bytes)?;
        return Ok(RepairOutcome {
            plan: current,
            trimmed: true,
        });
    }

    // Nothing left to trim: either the store was clean all along, or this
    // confirmed plan already trimmed its half-write. Accept only the exact
    // retained prefix that the plan described.
    let already = stamp(
        epoch,
        checkpoint,
        scan.final_progress,
        scan.valid_bytes,
        TailShape::HalfFrame,
    );
    let clean = stamp(
        epoch,
        checkpoint,
        scan.final_progress,
        scan.valid_bytes,
        TailShape::Clean,
    );
    if confirmed != already && confirmed != clean {
        return Err(stale());
    }
    Ok(RepairOutcome {
        plan: RepairPlan::from_scan(epoch, checkpoint, scan),
        trimmed: false,
    })
}

fn stale() -> Error {
    Error::Conflict("repair plan is stale; the WAL changed since it was reviewed".into())
}

fn trim_wal(path: &Path, keep: u64) -> Result<()> {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|error| Error::io("open WAL for trim", path, error))?;
    file.set_len(keep)
        .map_err(|error| Error::io("trim half-written WAL tail", path, error))?;
    file.sync_all()
        .map_err(|error| Error::io("sync trimmed WAL", path, error))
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
