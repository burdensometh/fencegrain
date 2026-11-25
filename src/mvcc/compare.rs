use super::index::{ScanRange, SCAN_MAX_VALUE_BYTES};
use super::{Index, Key, ReadRow, Tenant};
use crate::View;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ViewChange {
    pub key: Key,
    pub before: Option<ReadRow>,
    pub after: Option<ReadRow>,
}

impl ViewChange {
    fn value_bytes(&self) -> usize {
        let size = |row: &Option<ReadRow>| row.as_ref().map_or(0, |row| row.value.len());
        size(&self.before) + size(&self.after)
    }

    pub fn kind(&self) -> &'static str {
        match (&self.before, &self.after) {
            (None, Some(_)) => "ADDED",
            (Some(_), None) => "REMOVED",
            (Some(_), Some(_)) => "CHANGED",
            (None, None) => "UNCHANGED",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Comparison {
    pub before: View,
    pub after: View,
    pub changes: Vec<ViewChange>,
    pub next: Option<Key>,
    pub examined: usize,
}

impl Index {
    pub(crate) fn compare(
        &self,
        tenant: &Tenant,
        range: ScanRange<'_>,
        before: View,
        after: View,
    ) -> Comparison {
        let mut comparison = Comparison {
            before,
            after,
            changes: Vec::new(),
            next: None,
            examined: 0,
        };
        if before == after {
            return comparison;
        }
        let mut value_bytes = 0;
        for (key, history) in self.in_range(tenant, &range) {
            comparison.examined += 1;
            let previous = history.visible(key, before);
            let current = history.visible(key, after);
            if previous == current {
                continue;
            }
            let change = ViewChange {
                key: key.clone(),
                before: previous,
                after: current,
            };
            if comparison.changes.len() == range.limit
                || value_bytes + change.value_bytes() > SCAN_MAX_VALUE_BYTES
            {
                comparison.next = comparison.changes.last().map(|last| last.key.clone());
                break;
            }
            value_bytes += change.value_bytes();
            comparison.changes.push(change);
        }
        comparison
    }
}
