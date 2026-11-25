use super::Tenant;
use crate::{Error, Result, View};
use std::collections::BTreeMap;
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

    pub(crate) fn release(&mut self, id: SnapshotId) -> bool {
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
