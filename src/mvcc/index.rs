use super::keys::validate_key_text;
use super::{Commit, Key, ReadRow, Tenant, Version};
use crate::{Error, Generation, Result, View};
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};

const SCAN_MAX_ROWS: usize = 512;
pub(super) const SCAN_MAX_VALUE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, Default)]
pub(crate) struct History {
    versions: Vec<Version>,
}

impl History {
    pub(crate) fn from_sorted(versions: Vec<Version>) -> Self {
        Self { versions }
    }

    pub(crate) fn versions(&self) -> &[Version] {
        &self.versions
    }

    pub(crate) fn selection(&self, view: View) -> Option<usize> {
        self.versions
            .partition_point(|version| view.includes(version.generation))
            .checked_sub(1)
    }

    pub(crate) fn visible(&self, key: &Key, view: View) -> Option<ReadRow> {
        self.selection(view)
            .and_then(|index| self.versions[index].as_row(key, view))
    }

    fn append(&mut self, version: Version) {
        debug_assert!(self
            .versions
            .last()
            .is_none_or(|previous| previous.generation < version.generation));
        self.versions.push(version);
    }

    fn restore(&mut self, version: Version) -> Result<()> {
        if let Some(previous) = self.versions.last() {
            if previous.generation >= version.generation {
                return Err(Error::input("duplicate or decreasing generation in history"));
            }
            if previous.base_time > version.base_time {
                return Err(Error::input("time moves backwards across versions"));
            }
        }
        self.append(version);
        Ok(())
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct IndexStats {
    pub(crate) tenants: usize,
    pub(crate) keys: usize,
    pub(crate) versions: usize,
    pub(crate) tombstones: usize,
    pub(crate) value_bytes: u64,
}

#[derive(Clone, Default)]
pub(crate) struct Index {
    by_tenant: BTreeMap<Tenant, BTreeMap<Key, History>>,
}

pub(crate) struct ScanRange<'a> {
    pub(super) prefix: &'a str,
    pub(super) after: Option<&'a Key>,
    pub(super) limit: usize,
}

impl<'a> ScanRange<'a> {
    pub(crate) fn new(prefix: &'a str, after: Option<&'a Key>, limit: usize) -> Result<Self> {
        validate_key_text(prefix, true)?;
        if limit == 0 || limit > SCAN_MAX_ROWS {
            return Err(Error::input("scan row limit must be between 1 and 512"));
        }
        Ok(Self {
            prefix,
            after,
            limit,
        })
    }
}

pub(crate) struct ScanPage {
    pub(crate) rows: Vec<ReadRow>,
    pub(crate) next: Option<Key>,
    pub(crate) examined: usize,
}

impl Index {
    pub(crate) fn apply(&mut self, commit: Commit) {
        let (tenant, versions) = commit.into_versions();
        let keys = self.by_tenant.entry(tenant).or_default();
        for (key, version) in versions {
            keys.entry(key).or_default().append(version);
        }
    }

    pub(crate) fn restore(&mut self, tenant: Tenant, key: Key, version: Version) -> Result<()> {
        self.by_tenant
            .entry(tenant)
            .or_default()
            .entry(key)
            .or_default()
            .restore(version)
    }

    pub(crate) fn add_history(&mut self, tenant: Tenant, key: Key, history: History) {
        debug_assert!(!history.versions.is_empty());
        let previous = self.by_tenant.entry(tenant).or_default().insert(key, history);
        debug_assert!(previous.is_none());
    }

    /// Removes every version of one tenant key and returns the dropped history.
    ///
    /// The whole chain, including tombstones and shadow records, disappears so
    /// that no earlier value can be re-exposed by an older view.
    fn remove_key(&mut self, tenant: &Tenant, key: &Key) -> Option<History> {
        let keys = self.by_tenant.get_mut(tenant)?;
        let removed = keys.remove(key)?;
        if keys.is_empty() {
            self.by_tenant.remove(tenant);
        }
        Some(removed)
    }

    /// Applies a durable purge: the tenant key is dropped along with every
    /// version it ever held. Returns the number of versions removed.
    pub(crate) fn purge(&mut self, tenant: &Tenant, key: &Key) -> usize {
        self.remove_key(tenant, key)
            .map_or(0, |history| history.versions().len())
    }

    pub(crate) fn histories(&self) -> impl Iterator<Item = (&Tenant, &Key, &History)> {
        self.by_tenant
            .iter()
            .flat_map(|(tenant, keys)| keys.iter().map(move |(key, chain)| (tenant, key, chain)))
    }

    pub(crate) fn rows(&self) -> impl Iterator<Item = (&Tenant, &Key, &Version)> {
        self.histories().flat_map(|(tenant, key, chain)| {
            chain.versions().iter().map(move |version| (tenant, key, version))
        })
    }

    pub(crate) fn get(&self, tenant: &Tenant, key: &Key, view: View) -> Option<ReadRow> {
        self.by_tenant.get(tenant)?.get(key)?.visible(key, view)
    }

    pub(super) fn in_range<'a>(
        &'a self,
        tenant: &Tenant,
        range: &ScanRange<'a>,
    ) -> impl Iterator<Item = (&'a Key, &'a History)> + 'a {
        let lower = match range.after {
            Some(after) if after.as_str() >= range.prefix => Excluded(after.as_str()),
            _ => Included(range.prefix),
        };
        let prefix = range.prefix;
        self.by_tenant
            .get(tenant)
            .into_iter()
            .flat_map(move |keys| keys.range::<str, _>((lower, Unbounded)))
            .take_while(move |(key, _)| key.as_str().starts_with(prefix))
    }

    pub(crate) fn scan(&self, tenant: &Tenant, range: ScanRange<'_>, view: View) -> ScanPage {
        let mut page = ScanPage {
            rows: Vec::new(),
            next: None,
            examined: 0,
        };
        let mut value_bytes = 0;
        for (key, history) in self.in_range(tenant, &range) {
            page.examined += 1;
            let Some(row) = history.visible(key, view) else {
                continue;
            };
            if page.rows.len() == range.limit
                || value_bytes + row.value.len() > SCAN_MAX_VALUE_BYTES
            {
                page.next = page.rows.last().map(|last| last.key.clone());
                break;
            }
            value_bytes += row.value.len();
            page.rows.push(row);
        }
        page
    }

    pub(crate) fn stats(&self) -> IndexStats {
        let mut counts = IndexStats {
            tenants: self.by_tenant.len(),
            ..IndexStats::default()
        };
        for (_, _, history) in self.histories() {
            counts.keys += 1;
            counts.versions += history.versions().len();
            for version in history.versions() {
                counts.value_bytes += version.content.value_bytes() as u64;
                if version.content.is_tombstone() {
                    counts.tombstones += 1;
                }
            }
        }
        counts
    }

    pub(crate) fn validate_generation(
        &self,
        boundary: View,
    ) -> Result<()> {
        let mut transactions = BTreeMap::new();
        for (tenant, _, version) in self.rows() {
            if version.generation > boundary.generation || version.base_time > boundary.moment {
                return Err(Error::input("table row exceeds manifest coordinate"));
            }
            let identity = (tenant, version.base_time);
            if let Some(previous) = transactions.insert(version.generation, identity) {
                if previous != identity {
                    return Err(Error::input("rows in one generation disagree on tenant or time"));
                }
            }
        }
        let mut previous = Generation::ZERO;
        let mut previous_time = crate::Moment::ZERO;
        for (generation, (_, time)) in transactions {
            if generation <= previous || time < previous_time {
                return Err(Error::input("table generations disagree with commit time ordering"));
            }
            previous = generation;
            previous_time = time;
        }
        Ok(())
    }
}
