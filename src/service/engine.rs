use crate::compact;
use crate::mvcc::{ExpiryWindow, Index, IndexStats, Pins, ScanPage, ScanRange};
use crate::recovery::{self, Catalog, Checkpoint, Recovered};
use crate::time::{Fence, Observation};
use crate::wal::{Entry, Progress};
use crate::{
    Batch, CheckpointInfo, Comparison, DiskReport, Error, ExpiryEvent, ExpiryPage, ExpirySchedule,
    Fault, Generation, Key, LogPage, Moment, ReadRow, ReclaimReport, RecoveryReport, Result,
    SnapshotId, Tenant, TenantUsage, View,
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

    // ----- Durable expiry event stream -----

    /// Read one page of genuinely expired events for one tenant whose global
    /// sequence is strictly greater than `after`. `after == 0` reads from the
    /// beginning of the durable log. The returned `next` is the cursor for the
    /// following page. Events are ordered by expiry moment (and sequence).
    pub fn expiry_feed(
        &self,
        tenant: &Tenant,
        after: u64,
        limit: usize,
    ) -> Result<ExpiryPage> {
        let (view, lsn) = self.cut_coordinate()?;
        let disk = self.lock_disk()?;
        disk.expiry_page(tenant, after, limit, view, lsn)
    }

    /// Cross-tenant expiry page, in global sequence order (administrative
    /// reads and the offline CLI).
    pub fn expiry_feed_all(&self, after: u64, limit: usize) -> Result<ExpiryPage> {
        let (view, lsn) = self.cut_coordinate()?;
        let disk = self.lock_disk()?;
        disk.expiry_page_all(after, limit, view, lsn)
    }

    /// Alias for [`Engine::expiry_feed`].
    pub fn expiry_events(
        &self,
        tenant: &Tenant,
        after: u64,
        limit: usize,
    ) -> Result<ExpiryPage> {
        self.expiry_feed(tenant, after, limit)
    }

    /// Stream-style alias for [`Engine::expiry_feed`].
    pub fn expiry_stream(
        &self,
        tenant: &Tenant,
        after: u64,
        limit: usize,
    ) -> Result<ExpiryPage> {
        self.expiry_feed(tenant, after, limit)
    }

    /// Fetch one event by its global sequence number.
    pub fn expiry_event(&self, seq: u64) -> Result<Option<ExpiryEvent>> {
        let disk = self.lock_disk()?;
        Ok(disk.expiry_event(seq).cloned())
    }

    /// Total number of durable expiry events across all tenants.
    pub fn expiry_event_count(&self) -> Result<u64> {
        let disk = self.lock_disk()?;
        Ok(disk.expiry_len())
    }

    /// Persist the acknowledged cursor for the store-wide default consumer of
    /// `tenant`. Returns the resulting monotonic cursor.
    pub fn expiry_ack(&self, tenant: &Tenant, seq: u64) -> Result<u64> {
        let mut disk = self.lock_disk()?;
        disk.cursor_ack(crate::expiry::DEFAULT_CONSUMER, tenant.clone(), seq)
    }

    /// Last acknowledged cursor of the default consumer for `tenant`.
    pub fn expiry_cursor(&self, tenant: &Tenant) -> Result<u64> {
        let disk = self.lock_disk()?;
        Ok(disk.cursor_get(crate::expiry::DEFAULT_CONSUMER, tenant))
    }

    /// Last acknowledged cursor of a named subscription for `tenant`.
    pub fn subscription_cursor(&self, name: &str, tenant: &Tenant) -> Result<u64> {
        crate::expiry::validate_consumer_name(name)?;
        let disk = self.lock_disk()?;
        Ok(disk.cursor_get(name, tenant))
    }

    /// Persist an acknowledgement for a named subscription.
    pub fn subscription_ack(
        &self,
        name: &str,
        tenant: &Tenant,
        seq: u64,
    ) -> Result<u64> {
        crate::expiry::validate_consumer_name(name)?;
        let mut disk = self.lock_disk()?;
        disk.cursor_ack(name, tenant.clone(), seq)
    }

    /// Read one page from a named subscription's persisted acknowledged
    /// cursor. The cursor is not advanced until [`Engine::subscription_ack`].
    pub fn subscription_poll(
        &self,
        name: &str,
        tenant: &Tenant,
        limit: usize,
    ) -> Result<ExpiryPage> {
        crate::expiry::validate_consumer_name(name)?;
        let (view, lsn) = self.cut_coordinate()?;
        let disk = self.lock_disk()?;
        let after = disk.cursor_get(name, tenant);
        disk.expiry_page(tenant, after, limit, view, lsn)
    }

    /// All persisted subscription cursors.
    pub fn expiry_cursors(&self) -> Result<Vec<(String, Tenant, u64)>> {
        let disk = self.lock_disk()?;
        Ok(disk.cursor_entries())
    }

    fn cut_coordinate(&self) -> Result<(View, u64)> {
        let state = self.read_state()?;
        Ok((state.view(), state.progress.lsn))
    }

    pub fn advance(&self, observed: Moment) -> Result<View> {
        let mut disk = self.lock_disk()?;
        self.advance_under(&mut disk, observed)
    }

    fn advance_under(&self, disk: &mut Catalog, observed: Moment) -> Result<View> {
        let previous = {
            let state = self.read_state()?;
            state.progress
        };
        let mut fence = Fence::from_durable(previous.moment);
        let observation = fence.observe(observed);
        if let Observation::Held(_) = observation {
            return Ok(fence.view(previous.generation));
        }
        fence.accept_advance(observation.moment())?;
        let new_moment = fence.durable();
        let entry = Entry::Clock(new_moment);
        let next = previous.advance(&entry)?;
        disk.append(next.lsn, &entry, self.fault)
            .map_err(|error| self.mark_uncertain(error))?;
        // The clock record is durable. Derive the expiry events due in this
        // exact transition from the index cut before progress is published.
        // The disk lock serializes commits and compaction, so the index cannot
        // change underneath this read.
        let drafts = {
            let state = self.read_state()?;
            crate::expiry::due_events(
                &state.index,
                previous.moment,
                new_moment,
                previous.generation,
            )
        };
        disk.record_expiry(&drafts, next.lsn, new_moment)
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
