use crate::compact;
use crate::mvcc::{ExpiryWindow, Index, IndexStats, Pins, ScanPage, ScanRange};
use crate::recovery::{self, Catalog, Checkpoint, Recovered};
use crate::time::{Fence, Observation};
use crate::wal::{Entry, Progress, Purge};
use crate::{
    Batch, CheckpointInfo, Comparison, DiskReport, Error, ExpirySchedule, Fault, Generation, Key,
    LogPage, Moment, ReadRow, ReclaimReport, RecoveryReport, Result, SnapshotId, Tenant, TenantUsage,
    View,
};
use std::path::Path;
use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

const DEFAULT_SEGMENT_TARGET: usize = 2 * 1024 * 1024;
const MIN_SEGMENT_TARGET: usize = 64 * 1024;
const MAX_SEGMENT_TARGET: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub segment_target_bytes: usize,
    pub fault: Fault,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            segment_target_bytes: DEFAULT_SEGMENT_TARGET,
            fault: Fault::None,
        }
    }
}

impl Options {
    pub fn validate(self) -> Result<()> {
        if !(MIN_SEGMENT_TARGET..=MAX_SEGMENT_TARGET).contains(&self.segment_target_bytes) {
            return Err(Error::input("segment target must be from 64 KiB to 64 MiB"));
        }
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct Page {
    pub view: View,
    pub rows: Vec<ReadRow>,
    pub next: Option<Key>,
    pub examined: usize,
}

impl Page {
    fn at(view: View, page: ScanPage) -> Self {
        Self {
            view,
            rows: page.rows,
            next: page.next,
            examined: page.examined,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PurgeReport {
    /// Commit generation assigned to the purge. It becomes the new visible
    /// generation.
    pub generation: Option<Generation>,
    /// Versions deleted from the in-memory index and from future checkpoints.
    pub versions_removed: usize,
    /// Number of snapshots that could have observed a removed value.
    pub invalidated_snapshots: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoreStatus {
    pub view: View,
    pub lsn: u64,
    pub checkpoint_epoch: u64,
    pub checkpoint_lsn: u64,
    pub checkpoint_view: View,
    pub pins: usize,
    pub tenants: usize,
    pub keys: usize,
    pub versions: usize,
    pub tombstones: usize,
    pub value_bytes: u64,
    pub table_bytes: u64,
    pub table_rows: u64,
    pub table_files: usize,
    pub wal_bytes: u64,
}

struct State {
    index: Index,
    pins: Pins,
    progress: Progress,
    unavailable: bool,
}

impl State {
    fn view(&self) -> View {
        Fence::from_durable(self.progress.moment).view(self.progress.generation)
    }

    fn check_health(&self) -> Result<()> {
        if self.unavailable {
            return Err(Error::Unavailable(
                "persistence result uncertain, reopen database to recover".into(),
            ));
        }
        Ok(())
    }
}

pub struct Engine {
    disk: Mutex<Catalog>,
    state: RwLock<State>,
    startup: RecoveryReport,
    fault: Fault,
}

impl Engine {
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self> {
        options.validate()?;
        let Recovered {
            catalog,
            index,
            report,
            progress,
        } = Catalog::open(path.as_ref(), options.segment_target_bytes)?;
        Ok(Self {
            disk: Mutex::new(catalog),
            state: RwLock::new(State {
                index,
                pins: Pins::default(),
                progress,
                unavailable: false,
            }),
            startup: report,
            fault: options.fault,
        })
    }

    pub fn inspect(path: impl AsRef<Path>) -> Result<RecoveryReport> {
        recovery::inspect(path.as_ref())
    }

    pub fn inspect_get(
        path: impl AsRef<Path>,
        tenant: &Tenant,
        key: &Key,
    ) -> Result<(RecoveryReport, Option<ReadRow>)> {
        recovery::inspect_index(path.as_ref(), |report, index| {
            let row = index.get(tenant, key, report.recovered_view);
            (report, row)
        })
    }

    pub fn inspect_scan(
        path: impl AsRef<Path>,
        tenant: &Tenant,
        prefix: &str,
        after: Option<&Key>,
        limit: usize,
    ) -> Result<(RecoveryReport, Page)> {
        let range = ScanRange::new(prefix, after, limit)?;
        recovery::inspect_index(path.as_ref(), |report, index| {
            let view = report.recovered_view;
            let page = Page::at(view, index.scan(tenant, range, view));
            (report, page)
        })
    }

    pub fn inspect_timeline(
        path: impl AsRef<Path>,
        after: u64,
        limit: usize,
    ) -> Result<(RecoveryReport, LogPage)> {
        recovery::inspect_timeline(path.as_ref(), after, limit)
    }

    pub fn startup_report(&self) -> &RecoveryReport {
        &self.startup
    }

    fn read_state(&self) -> Result<RwLockReadGuard<'_, State>> {
        let state = self
            .state
            .read()
            .map_err(|_| Error::Unavailable("state reader lost synchronization".into()))?;
        state.check_health()?;
        Ok(state)
    }

    fn write_state(&self) -> Result<RwLockWriteGuard<'_, State>> {
        let state = self
            .state
            .write()
            .map_err(|_| Error::Unavailable("state writer lost synchronization".into()))?;
        state.check_health()?;
        Ok(state)
    }

    fn lock_disk(&self) -> Result<MutexGuard<'_, Catalog>> {
        self.disk
            .lock()
            .map_err(|_| Error::Unavailable("disk writer lost synchronization".into()))
    }

    fn mark_uncertain(&self, error: Error) -> Error {
        if let Ok(mut state) = self.state.write() {
            state.unavailable = true;
        }
        error
    }

    pub fn get(&self, tenant: &Tenant, key: &Key) -> Result<(View, Option<ReadRow>)> {
        let state = self.read_state()?;
        let view = state.view();
        Ok((view, state.index.get(tenant, key, view)))
    }

    pub fn scan(
        &self,
        tenant: &Tenant,
        prefix: &str,
        after: Option<&Key>,
        limit: usize,
    ) -> Result<Page> {
        let range = ScanRange::new(prefix, after, limit)?;
        let state = self.read_state()?;
        let view = state.view();
        Ok(Page::at(view, state.index.scan(tenant, range, view)))
    }

    pub fn snapshot(&self, tenant: Tenant) -> Result<(SnapshotId, View)> {
        let mut state = self.write_state()?;
        let view = state.view();
        let id = state.pins.create(tenant, view)?;
        Ok((id, view))
    }

    pub fn get_at_observation(
        &self,
        tenant: &Tenant,
        key: &Key,
        observed: Moment,
    ) -> Result<(View, Option<ReadRow>)> {
        let mut disk = self.lock_disk()?;
        self.advance_under(&mut disk, observed)?;
        self.get(tenant, key)
    }

    pub fn snapshot_at_observation(
        &self,
        tenant: Tenant,
        observed: Moment,
    ) -> Result<(SnapshotId, View)> {
        let mut disk = self.lock_disk()?;
        self.advance_under(&mut disk, observed)?;
        self.snapshot(tenant)
    }

    pub fn snapshot_get(&self, id: SnapshotId, key: &Key) -> Result<(View, Option<ReadRow>)> {
        let state = self.read_state()?;
        state.pins.check_readable(id, key)?;
        let (tenant, view) = state.pins.lookup(id)?;
        Ok((view, state.index.get(tenant, key, view)))
    }

    pub fn snapshot_scan(
        &self,
        id: SnapshotId,
        prefix: &str,
        after: Option<&Key>,
        limit: usize,
    ) -> Result<Page> {
        let range = ScanRange::new(prefix, after, limit)?;
        let state = self.read_state()?;
        let (tenant, view) = state.pins.lookup(id)?;
        Ok(Page::at(view, state.index.scan(tenant, range, view)))
    }

    pub fn release(&self, id: SnapshotId) -> Result<bool> {
        let mut state = self
            .state
            .write()
            .map_err(|_| Error::Unavailable("cannot release stored snapshot".into()))?;
        Ok(state.pins.release(id))
    }

    pub fn compare(
        &self,
        before: SnapshotId,
        after: SnapshotId,
        prefix: &str,
        continuation: Option<&Key>,
        limit: usize,
    ) -> Result<Comparison> {
        let range = ScanRange::new(prefix, continuation, limit)?;
        let state = self.read_state()?;
        let (tenant, first) = state.pins.lookup(before)?;
        let (other, second) = state.pins.lookup(after)?;
        if tenant != other {
            return Err(Error::Conflict("comparison requires two snapshots of the same tenant".into()));
        }
        Ok(state.index.compare(tenant, range, first, second))
    }

    pub fn expiry_schedule(
        &self,
        tenant: &Tenant,
        prefix: &str,
        through: Moment,
        width: u64,
    ) -> Result<ExpirySchedule> {
        let state = self.read_state()?;
        let view = state.view();
        let window = ExpiryWindow::new(view, prefix, through, width)?;
        Ok(state.index.expiry_schedule(tenant, window, view))
    }

    pub fn advance(&self, observed: Moment) -> Result<View> {
        let mut disk = self.lock_disk()?;
        self.advance_under(&mut disk, observed)
    }

    fn advance_under(&self, disk: &mut Catalog, observed: Moment) -> Result<View> {
        let previous = self.read_state()?.progress;
        let mut fence = Fence::from_durable(previous.moment);
        let observation = fence.observe(observed);
        if let Observation::Held(_) = observation {
            return Ok(fence.view(previous.generation));
        }
        fence.accept_advance(observation.moment())?;
        let entry = Entry::Clock(fence.durable());
        let next = previous.advance(&entry)?;
        disk.append(next.lsn, &entry, self.fault)
            .map_err(|error| self.mark_uncertain(error))?;
        self.write_state()?.progress = next;
        Ok(next.view())
    }

    pub fn commit(&self, batch: Batch) -> Result<Generation> {
        let mut disk = self.lock_disk()?;
        let previous = self.read_state()?.progress;
        let fence = Fence::from_durable(previous.moment);
        let generation = previous.generation.checked_successor()?;
        let commit = batch.into_commit(generation, fence.durable())?;
        fence.check_commit(commit.time)?;
        let entry = Entry::Transaction(commit);
        let next = previous.advance(&entry)?;
        disk.append(next.lsn, &entry, self.fault)
            .map_err(|error| self.mark_uncertain(error))?;
        let mut state = self.write_state()?;
        if let Entry::Transaction(commit) = entry {
            state.index.apply(commit);
        }
        state.progress = next;
        Ok(generation)
    }

    /// Durably erases every version of one tenant key.
    ///
    /// The purge is written to the WAL as its own generation-bearing record,
    /// then published as a replacement run built from the pruned index and
    /// the WAL is rotated away in the same checkpoint. After this call the
    /// purged values no longer exist in any live table or WAL frame, so an
    /// offline `inspect` or cold open cannot recover them.
    ///
    /// Every read view that could project one of the erased values is retired
    /// for that key only: a snapshot pinned before the purge answers
    /// `ERR MISSING` for the key, while the same handle and every later view
    /// still serve the tenant's other keys, and other tenants keep their full
    /// history.
    pub fn purge(&self, tenant: &Tenant, key: &Key) -> Result<PurgeReport> {
        let mut disk = self.lock_disk()?;
        let state = self.read_state()?;
        let previous = state.progress;
        let generation = previous.generation.checked_successor()?;
        let entry = Entry::Purge(Purge {
            generation,
            tenant: tenant.clone(),
            key: key.clone(),
        });
        let next = previous.advance(&entry)?;
        disk.append(next.lsn, &entry, self.fault)
            .map_err(|error| self.mark_uncertain(error))?;
        let mut pruned = state.index.clone();
        drop(state);

        // Swap the in-memory coordinate and purge record in one guarded step
        // so a concurrent reader sees either the quiescent pre-purge state or
        // a state where the key is already gone, never a mixture. A snapshot
        // is retired only when its own view could project a removed value; a
        // history made of tombstones, or one taken before the value was ever
        // written, leaves the handle fully usable.
        let (versions_removed, invalidated_snapshots) = {
            let mut state = self.write_state()?;
            let retired: Vec<SnapshotId> = state
                .pins
                .tenant_views(tenant)
                .into_iter()
                .filter(|(_, view)| state.index.get(tenant, key, *view).is_some())
                .map(|(id, _)| id)
                .collect();
            for id in &retired {
                state.pins.mark_stale(*id, key);
            }
            let versions_removed = pruned.purge(tenant, key);
            state.index = pruned.clone();
            state.progress = next;
            (versions_removed, retired.len())
        };

        // A replacement run carries every surviving version; once published,
        // the WAL is rotated to a base at the purge coordinate so no earlier
        // frame can still encode the purged values.
        disk.checkpoint(Checkpoint::ReplaceRuns, &pruned, next, self.fault)
            .map_err(|error| self.mark_uncertain(error))?;

        Ok(PurgeReport {
            generation: Some(generation),
            versions_removed,
            invalidated_snapshots,
        })
    }

    pub fn flush(&self) -> Result<DiskReport> {
        let mut disk = self.lock_disk()?;
        let state = self.read_state()?;
        let progress = state.progress;
        if progress == disk.manifest().progress {
            return disk.inventory();
        }
        disk.ensure_flush_capacity(progress)?;
        let index = state.index.clone();
        drop(state);
        disk.checkpoint(Checkpoint::AppendRun, &index, progress, self.fault)
            .map_err(|error| self.mark_uncertain(error))
    }

    pub fn compact_preview(&self) -> Result<ReclaimReport> {
        let disk = self.lock_disk()?;
        let state = self.read_state()?;
        let mut plan = compact::plan(&state.index, &state.pins, state.view());
        plan.report.physical_before = disk.inventory()?;
        Ok(plan.report)
    }

    pub fn compact(&self) -> Result<ReclaimReport> {
        let mut disk = self.lock_disk()?;
        let state = self.read_state()?;
        let progress = state.progress;
        let mut plan = compact::plan(&state.index, &state.pins, state.view());
        drop(state);
        plan.report.physical_before = disk.inventory()?;
        if progress.lsn == 0 && disk.manifest().epoch == 0 {
            plan.report.physical_after = plan.report.physical_before.clone();
            return Ok(plan.report);
        }
        let report = disk
            .checkpoint(Checkpoint::ReplaceRuns, &plan.index, progress, self.fault)
            .map_err(|error| self.mark_uncertain(error))?;
        self.write_state()?.index = plan.index;
        plan.report.published_epoch = disk.manifest().epoch;
        plan.report.physical_after = report;
        Ok(plan.report)
    }

    pub fn disk_report(&self) -> Result<DiskReport> {
        let disk = self.lock_disk()?;
        drop(self.read_state()?);
        disk.inventory()
    }

    pub fn status(&self) -> Result<StoreStatus> {
        let disk = self.lock_disk()?;
        let state = self.read_state()?;
        let IndexStats {
            tenants,
            keys,
            versions,
            tombstones,
            value_bytes,
        } = state.index.stats();
        let manifest = disk.manifest();
        Ok(StoreStatus {
            view: state.view(),
            lsn: state.progress.lsn,
            checkpoint_epoch: manifest.epoch,
            checkpoint_lsn: manifest.progress.lsn,
            checkpoint_view: manifest.progress.view(),
            pins: state.pins.count(),
            tenants,
            keys,
            versions,
            tombstones,
            value_bytes,
            table_bytes: manifest.bytes(),
            table_rows: manifest.rows(),
            table_files: manifest.segments.len(),
            wal_bytes: disk.wal_bytes(),
        })
    }

    pub fn checkpoint_info(&self) -> Result<CheckpointInfo> {
        let disk = self.lock_disk()?;
        drop(self.read_state()?);
        Ok(disk.manifest().describe())
    }

    pub fn tenant_usage(&self, tenant: &Tenant) -> Result<TenantUsage> {
        let state = self.read_state()?;
        Ok(state.index.usage(tenant, state.view()))
    }
}
