use super::{Key, Tenant};
use crate::{Error, Result, View};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

const MAX_PINS: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SnapshotId(u64);

impl SnapshotId {
    pub fn number(self) -> u64 {
        self.0
    }
}

impl FromStr for SnapshotId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Error::input("snapshot id must be an unsigned integer"));
        }
        let id = value.parse().map_err(|_| Error::input("invalid snapshot id"))?;
        if id == 0 {
            return Err(Error::input("snapshot id must be positive"));
        }
        Ok(Self(id))
    }
}

impl fmt::Display for SnapshotId {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(output)
    }
}

pub(crate) struct Pin {
    tenant: Tenant,
    view: View,
}

#[derive(Default)]
pub(crate) struct Pins {
    live: BTreeMap<SnapshotId, Pin>,
    issued: u64,
    /// Keys a live snapshot lost to a purge. Each entry names a snapshot that
    /// could still project a value erased by that purge, so the handle is
    /// retired for those keys only. Other keys of the tenant and other
    /// tenants keep reading through the same handle.
    stale: BTreeMap<SnapshotId, BTreeSet<Key>>,
}

impl Pins {
    pub(crate) fn create(&mut self, tenant: Tenant, view: View) -> Result<SnapshotId> {
        if self.live.len() == MAX_PINS {
            return Err(Error::limit("too many active snapshots"));
        }
        let number = self
            .issued
            .checked_add(1)
            .ok_or_else(|| Error::limit("snapshot ids exhausted"))?;
        let id = SnapshotId(number);
        self.live.insert(id, Pin { tenant, view });
        self.issued = number;
        Ok(id)
    }

    pub(crate) fn lookup(&self, id: SnapshotId) -> Result<(&Tenant, View)> {
        self.live
            .get(&id)
            .map(|pin| (&pin.tenant, pin.view))
            .ok_or_else(|| Error::missing("snapshot is no longer available"))
    }

    /// Every live snapshot of one tenant and the view it pinned.
    pub(crate) fn tenant_views(&self, tenant: &Tenant) -> Vec<(SnapshotId, View)> {
        self.live
            .iter()
            .filter(|(_, pin)| &pin.tenant == tenant)
            .map(|(id, pin)| (*id, pin.view))
            .collect()
    }

    /// Ensures a snapshot still owns its read view of one key.
    pub(crate) fn check_readable(&self, id: SnapshotId, key: &Key) -> Result<()> {
        if self.stale.get(&id).is_some_and(|keys| keys.contains(key)) {
            return Err(Error::missing("snapshot was invalidated by a purge"));
        }
        Ok(())
    }

    /// Retires one snapshot for one key after a purge erased a value that the
    /// snapshot's view could still project.
    pub(crate) fn mark_stale(&mut self, id: SnapshotId, key: &Key) {
        self.stale.entry(id).or_default().insert(key.clone());
    }

    pub(crate) fn release(&mut self, id: SnapshotId) -> bool {
        self.stale.remove(&id);
        self.live.remove(&id).is_some()
    }

    pub(crate) fn count(&self) -> usize {
        self.live.len()
    }

    pub(crate) fn by_tenant(&self) -> BTreeMap<&Tenant, Vec<View>> {
        let mut groups: BTreeMap<&Tenant, Vec<View>> = BTreeMap::new();
        for pin in self.live.values() {
            groups.entry(&pin.tenant).or_default().push(pin.view);
        }
        for pins in groups.values_mut() {
            pins.sort_unstable_by_key(|view| (view.generation, view.moment));
            pins.dedup();
        }
        groups
    }
}
