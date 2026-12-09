use super::protocol::{Command, Reply};
use super::Engine;
use crate::{Batch, Error, Generation, Guard, Key, Moment, Mutation, Result, SnapshotId, Tenant};
use std::collections::BTreeSet;
use std::sync::Arc;

const MAX_SESSION_PINS: usize = 64;

pub(super) struct Session {
    engine: Arc<Engine>,
    pins: BTreeSet<SnapshotId>,
    pending: Option<Batch>,
}

impl Session {
    pub(super) fn new(engine: Arc<Engine>) -> Self {
        Self {
            engine,
            pins: BTreeSet::new(),
            pending: None,
        }
    }

    pub(super) fn run(&mut self, command: Command) -> Result<Reply> {
        match command {
            Command::Ping => Ok(Reply::Pong),
            Command::Quit => Ok(Reply::Bye),
            Command::Advance(time) => self.engine.advance(time).map(Reply::Clock),
            Command::Get(tenant, key) => {
                let (view, row) = self.engine.get(&tenant, &key)?;
                Ok(Reply::Read(view, row))
            }
            Command::ObserveGet(tenant, key, observed) => {
                let (view, row) = self.engine.get_at_observation(&tenant, &key, observed)?;
                Ok(Reply::Read(view, row))
            }
            Command::Range(tenant, request) => self
                .engine
                .scan(&tenant, &request.prefix, request.after.as_ref(), request.limit)
                .map(Reply::Page),
            Command::Snapshot(tenant) => self.pin(tenant, None),
            Command::ObserveSnapshot(tenant, observed) => self.pin(tenant, Some(observed)),
            Command::SnapshotGet(id, key) => {
                self.check_pin(id)?;
                let (view, row) = self.engine.snapshot_get(id, &key)?;
                Ok(Reply::Read(view, row))
            }
            Command::SnapshotRange(id, request) => {
                self.check_pin(id)?;
                self.engine
                    .snapshot_scan(id, &request.prefix, request.after.as_ref(), request.limit)
                    .map(Reply::Page)
            }
            Command::Compare(before, after, request) => {
                self.check_pin(before)?;
                self.check_pin(after)?;
                self.engine
                    .compare(before, after, &request.prefix, request.after.as_ref(), request.limit)
                    .map(Reply::Compared)
            }
            Command::Expiry(tenant, prefix, through, width) => self
                .engine
                .expiry_schedule(&tenant, &prefix, through, width)
                .map(Reply::Expiry),
            Command::Release(id) => {
                self.check_pin(id)?;
                self.engine.release(id)?;
                self.pins.remove(&id);
                Ok(Reply::Released)
            }
            Command::Write(tenant, mutation) => self.immediate_write(tenant, mutation),
            Command::Begin(tenant) => self.begin(tenant),
            Command::Stage(mutation) => self.stage(mutation),
            Command::Guard(key, generation) => self.stage_guard(key, generation),
            Command::Commit => self.commit(),
            Command::Abort => {
                let dropped = self
                    .pending
                    .take()
                    .map_or(0, |batch| batch.len());
                Ok(Reply::Aborted(dropped))
            }
            Command::Status => self.engine.status().map(Reply::Status),
            Command::Flush => self.engine.flush().map(Reply::Flushed),
            Command::Preview => self.engine.compact_preview().map(Reply::Previewed),
            Command::Compact => self.engine.compact().map(Reply::Compacted),
            Command::Files => self.engine.disk_report().map(Reply::Files),
            Command::Runs => self.engine.checkpoint_info().map(Reply::Runs),
            Command::Usage(tenant) => self.engine.tenant_usage(&tenant).map(Reply::Usage),
            Command::Startup => Ok(Reply::Recovery(self.engine.startup_report().clone())),
        }
    }

    fn check_pin(&self, id: SnapshotId) -> Result<()> {
        if !self.pins.contains(&id) {
            return Err(Error::missing("snapshot does not belong to this connection"));
        }
        Ok(())
    }

    fn pin(&mut self, tenant: Tenant, observed: Option<Moment>) -> Result<Reply> {
        if self.pins.len() == MAX_SESSION_PINS {
            return Err(Error::limit("too many snapshots on this connection"));
        }
        let (id, view) = match observed {
            Some(moment) => self.engine.snapshot_at_observation(tenant, moment)?,
            None => self.engine.snapshot(tenant)?,
        };
        self.pins.insert(id);
        Ok(Reply::Pinned(id, view))
    }

    fn immediate_write(&self, tenant: Tenant, mutation: Mutation) -> Result<Reply> {
        if self.pending.is_some() {
            return Err(Error::Conflict(
                "finish the pending transaction before a standalone write".into(),
            ));
        }
        let mut batch = Batch::new(tenant);
        batch.add(mutation)?;
        self.engine.commit(&batch).map(Reply::Committed)
    }

    fn begin(&mut self, tenant: Tenant) -> Result<Reply> {
        if self.pending.is_some() {
            return Err(Error::Conflict("transaction already active".into()));
        }
        self.pending = Some(Batch::new(tenant));
        Ok(Reply::Begun)
    }

    fn stage(&mut self, mutation: Mutation) -> Result<Reply> {
        let batch = self
            .pending
            .as_mut()
            .ok_or_else(|| Error::Conflict("begin a transaction before staging".into()))?;
        batch.add(mutation)?;
        Ok(Reply::Staged(batch.len()))
    }

    fn stage_guard(&mut self, key: Key, generation: Generation) -> Result<Reply> {
        let batch = self
            .pending
            .as_mut()
            .ok_or_else(|| Error::Conflict("begin a transaction before guarding".into()))?;
        let guard = if generation == Generation::ZERO {
            Guard::absent(key)
        } else {
            Guard::version(key, generation)?
        };
        batch.guard(guard)?;
        Ok(Reply::Guarded(batch.guard_count()))
    }

    fn commit(&mut self) -> Result<Reply> {
        let Some(batch) = self.pending.take() else {
            return Err(Error::Conflict(
                "no pending transaction on this connection".into(),
            ));
        };
        let guarded = batch.guard_count() != 0;
        let result = if guarded {
            self.engine.commit_guarded(&batch)
        } else {
            self.engine.commit(&batch)
        };
        match result {
            Ok(generation) => {
                self.pending = None;
                Ok(Reply::Committed(generation))
            }
            Err(error) => {
                // A rejected guarded batch stays fully staged, including its
                // predicates, so the worker can re-read the keys and retry. The
                // engine evaluates guards before any WAL append, so a rejection
                // spends no LSN or generation and leaves nothing on disk.
                self.pending = Some(batch);
                Err(error)
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        for id in &self.pins {
            let _ = self.engine.release(*id);
        }
    }
}
