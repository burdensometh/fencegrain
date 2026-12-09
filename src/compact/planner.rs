use crate::mvcc::{History, Index, Pins, Version};
use crate::sst::SegmentMeta;
use crate::{DiskReport, Error, Generation, Key, Tenant, View};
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
    // Segment-preserving (incremental) compaction accounting.  A segment whose
    // rows survive exactly as published is referenced verbatim; only the slots
    // whose contents change are rewritten into fresh segment files.
    pub segments_total: usize,
    pub segments_after: usize,
    pub segments_reused: usize,
    pub reused_segments: usize,
    pub segments_rewritten: usize,
    pub rewritten_segments: usize,
    pub segments_written: usize,
    pub written_segments: usize,
    pub bytes_reused: u64,
    pub reused_bytes: u64,
    pub bytes_written: u64,
    pub written_bytes: u64,
    pub bytes_rewritten: u64,
    pub write_bytes: u64,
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

    /// Physical table bytes left untouched by this compaction.
    pub fn reused_table_bytes(&self) -> u64 {
        self.bytes_reused
    }

    /// Physical bytes actually handed to the writer for new segment files.
    pub fn written_table_bytes(&self) -> u64 {
        self.bytes_written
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

/// Identity of one stored row: tenant, key and the committing generation.
pub(crate) type RowId = (Tenant, Key, Generation);

pub(crate) type SegmentRow = (Tenant, Key, Version);

/// Replacement rows for one old manifest slot that cannot be reused verbatim.
#[derive(Debug)]
pub(crate) struct RewritePiece {
    pub(crate) slot: usize,
    /// Planned rows (in stored sorted order) that replace this slot's rows.
    /// Empty means the whole slot is reclaimed and no file is published.
    pub(crate) rows: Vec<SegmentRow>,
}

/// The ordered, segment-preserving layout for a compaction publication.
///
/// Slot `i` of the previous manifest is either kept as its original
/// [`SegmentMeta`] (its file is never touched) or replaced by [`RewritePiece`]
/// output written under fresh segment identities.  Planned rows that belong to
/// no published segment (the durable WAL tail newer than the checkpoint) form
/// the trailing `tail` run.
#[derive(Debug, Default)]
pub(crate) struct SegmentLayout {
    pub(crate) reuse: Vec<bool>,
    pub(crate) pieces: Vec<RewritePiece>,
    pub(crate) tail: Vec<SegmentRow>,
    pub(crate) segments_total: usize,
    pub(crate) segments_reused: usize,
    pub(crate) segments_rewritten: usize,
    pub(crate) bytes_reused: u64,
}

fn row_id(tenant: &Tenant, key: &Key, version: &Version) -> RowId {
    (tenant.clone(), key.clone(), version.generation)
}

/// Match every published segment against the planned index and derive the
/// minimal set of segment rewrites needed to make the new manifest restore to
/// `planned` exactly.
pub(crate) fn build_segment_layout(
    planned: &Index,
    segments: &[SegmentMeta],
    rows_by_slot: &[Vec<SegmentRow>],
) -> Result<SegmentLayout, Error> {
    let mut planned_by_id: BTreeMap<RowId, &Version> = BTreeMap::new();
    for (tenant, key, version) in planned.rows() {
        let id = row_id(tenant, key, version);
        if planned_by_id.insert(id, version).is_some() {
            return Err(Error::Conflict(
                "compaction plan contains duplicate row identities".into(),
            ));
        }
    }

    let mut owned = BTreeMap::<RowId, usize>::new();
    for (slot, rows) in rows_by_slot.iter().enumerate() {
        for (tenant, key, version) in rows {
            let id = row_id(tenant, key, version);
            if owned.insert(id, slot).is_some() {
                return Err(Error::Conflict(
                    "published segments contain duplicate row identities".into(),
                ));
            }
        }
    }

    let mut layout = SegmentLayout {
        reuse: vec![false; segments.len()],
        segments_total: segments.len(),
        ..SegmentLayout::default()
    };

    for (slot, (meta, rows)) in segments.iter().zip(rows_by_slot.iter()).enumerate() {
        let unchanged = rows.iter().all(|(tenant, key, version)| {
            planned_by_id
                .get(&row_id(tenant, key, version))
                .is_some_and(|planned_version| *planned_version == version)
        });
        if unchanged {
            layout.reuse[slot] = true;
            layout.segments_reused += 1;
            layout.bytes_reused = layout
                .bytes_reused
                .checked_add(meta.physical_bytes)
                .ok_or_else(|| Error::limit("reused segment bytes overflow"))?;
            continue;
        }

        layout.segments_rewritten += 1;
        let mut replacement = Vec::with_capacity(rows.len());
        for (tenant, key, version) in rows {
            let id = row_id(tenant, key, version);
            if let Some(planned_version) = planned_by_id.get(&id) {
                replacement.push((tenant.clone(), key.clone(), (*planned_version).clone()));
            }
        }
        layout.pieces.push(RewritePiece {
            slot,
            rows: replacement,
        });
    }

    for (tenant, key, version) in planned.rows() {
        let id = row_id(tenant, key, version);
        if !owned.contains_key(&id) {
            layout.tail.push((tenant.clone(), key.clone(), version.clone()));
        }
    }

    Ok(layout)
}
