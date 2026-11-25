use crate::mvcc::{History, Index, Pins, Version};
use crate::{DiskReport, View};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReclaimReport {
    pub keys_before: usize,
    pub keys_after: usize,
    pub versions_before: usize,
    pub versions_after: usize,
    pub payload_bytes_before: u64,
    pub payload_bytes_after: u64,
    pub versions_selected_by_pins: usize,
    pub payload_dropped_at_expiry: u64,
    pub cut_evaluations: usize,
    pub physical_before: DiskReport,
    pub physical_after: DiskReport,
    pub published_epoch: u64,
}

impl ReclaimReport {
    pub fn reclaimed_bytes(&self) -> u64 {
        self.physical_before
            .managed_bytes()
            .saturating_sub(self.physical_after.managed_bytes())
    }

    pub fn payload_bytes_removed(&self) -> u64 {
        self.payload_bytes_before
            .saturating_sub(self.payload_bytes_after)
    }
}

pub(crate) struct Plan {
    pub(crate) index: Index,
    pub(crate) report: ReclaimReport,
}

#[derive(Clone, Copy, Default)]
struct Keep {
    pinned: bool,
    live: bool,
}

fn classify(
    history: &History,
    current: View,
    protected: &[View],
    report: &mut ReclaimReport,
) -> BTreeMap<usize, Keep> {
    let mut selected = BTreeMap::<usize, Keep>::new();
    for (view, pinned) in protected.iter().copied().map(|view| (view, true))
        .chain(std::iter::once((current, false)))
    {
        report.cut_evaluations += 1;
        let Some(index) = history.selection(view) else {
            continue;
        };
        let entry = selected.entry(index).or_default();
        entry.pinned |= pinned;
        let version = &history.versions()[index];
        entry.live |= version.base_time <= view.moment && version.content.is_live(view.moment);
    }
    selected
}

fn keep_history(
    history: &History,
    current: View,
    protected: &[View],
    report: &mut ReclaimReport,
) -> Option<History> {
    let selected = classify(history, current, protected, report);
    let mut versions = Vec::with_capacity(selected.len());
    for (index, keep) in selected {
        let version = &history.versions()[index];
        if keep.pinned {
            report.versions_selected_by_pins += 1;
        }
        if keep.live {
            report.payload_bytes_after += version.content.value_bytes() as u64;
            versions.push(version.clone());
            continue;
        }
        report.payload_dropped_at_expiry += version.content.value_bytes() as u64;
        if !versions.is_empty() {
            versions.push(Version::shadow(version));
        }
    }
    if versions.is_empty() {
        return None;
    }
    report.keys_after += 1;
    report.versions_after += versions.len();
    Some(History::from_sorted(versions))
}

pub(crate) fn plan(index: &Index, pins: &Pins, current: View) -> Plan {
    let grouped = pins.by_tenant();
    let mut report = ReclaimReport::default();
    let mut next = Index::default();
    for (tenant, key, history) in index.histories() {
        let protected = grouped.get(tenant).map_or(&[][..], Vec::as_slice);
        report.keys_before += 1;
        report.versions_before += history.versions().len();
        report.payload_bytes_before += history
            .versions()
            .iter()
            .map(|version| version.content.value_bytes() as u64)
            .sum::<u64>();
        if let Some(kept) = keep_history(history, current, protected, &mut report) {
            next.add_history(tenant.clone(), key.clone(), kept);
        }
    }
    Plan {
        index: next,
        report,
    }
}
