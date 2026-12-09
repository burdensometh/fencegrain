use super::files::RootLock;
use super::inventory::{clear_abandoned, inventory, DiskReport};
use super::verify::{verify, RecoveryReport};
use crate::expiry::{
    reconcile, CursorStore, ExpiryDraft, ExpiryEvent, ExpiryLog, ExpiryPage,
};
use crate::mvcc::Index;
use crate::sst::{write_manifest, write_run, Manifest, MAX_SEGMENTS};
use crate::wal::{read_clock_steps, Entry, Log, Progress, WAL_NAME};
use crate::{Error, Fault, Moment, Result, Tenant, View};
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
    expiry: ExpiryLog,
    cursors: CursorStore,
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
        // Open the durable expiry stream and finish production interrupted
        // between the durable clock record and its event records.
        let mut expiry = ExpiryLog::open(root.path())?;
        let clock_steps = read_clock_steps(&root.path().join(WAL_NAME))?;
        let expiry_recovered = reconcile(&verified.index, &mut expiry, &clock_steps)?;
        let cursors = CursorStore::open(root.path())?;

        let mut report = verified.report();
        report.removed_artifacts = count;
        report.removed_bytes = bytes;
        report.expiry_events = expiry.len();
        report.expiry_recovered = expiry_recovered;
        report.disk = inventory(root.path(), &verified.manifest)?;
        Ok(Recovered {
            catalog: Self {
                root,
                manifest: verified.manifest,
                log,
                expiry,
                cursors,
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

    /// Record the expiry events produced by one durable clock transition.
    pub(crate) fn record_expiry(
        &mut self,
        drafts: &[ExpiryDraft],
        lsn: u64,
        observed: Moment,
    ) -> Result<usize> {
        let mut recorded = 0;
        for draft in drafts {
            self.expiry.record(draft, lsn, observed)?;
            recorded += 1;
        }
        Ok(recorded)
    }

    pub(crate) fn expiry_page(
        &self,
        tenant: &Tenant,
        after: u64,
        limit: usize,
        view: View,
        lsn: u64,
    ) -> Result<ExpiryPage> {
        self.expiry.page(tenant, after, limit, view, lsn)
    }

    pub(crate) fn expiry_page_all(
        &self,
        after: u64,
        limit: usize,
        view: View,
        lsn: u64,
    ) -> Result<ExpiryPage> {
        self.expiry.page_all(after, limit, view, lsn)
    }

    pub(crate) fn expiry_len(&self) -> u64 {
        self.expiry.len()
    }

    pub(crate) fn expiry_event(&self, seq: u64) -> Option<&ExpiryEvent> {
        self.expiry.event(seq)
    }

    pub(crate) fn cursor_get(&self, consumer: &str, tenant: &Tenant) -> u64 {
        self.cursors.get(consumer, tenant)
    }

    pub(crate) fn cursor_entries(&self) -> Vec<(String, Tenant, u64)> {
        self.cursors.entries()
    }

    /// Persist a consumer acknowledgement, validating that the cursor is a real
    /// event sequence belonging to the tenant so an over-advancing ack can
    /// never skip future events.
    pub(crate) fn cursor_ack(
        &mut self,
        consumer: &str,
        tenant: Tenant,
        seq: u64,
    ) -> Result<u64> {
        if seq != 0 {
            let event = self
                .expiry
                .event(seq)
                .ok_or_else(|| Error::input("acknowledged cursor is beyond the expiry event log"))?;
            if event.tenant != tenant {
                return Err(Error::input(
                    "acknowledged cursor does not belong to this tenant",
                ));
            }
        }
        self.cursors.ack(self.root.path(), consumer, tenant, seq)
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
