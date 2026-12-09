use super::files::{remove_optional, sync_dir, LOCK_NAME};
use crate::expiry::{CURSOR_TEMP_NAME, CURSORS_NAME, EXPIRY_NAME};
use crate::sst::{Manifest, SegmentId, MANIFEST_NAME, MANIFEST_TEMP_NAME};
use crate::wal::{WAL_NAME, WAL_TEMP_NAME};
use crate::{Error, Result};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiskArtifact {
    pub name: String,
    pub bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DiskReport {
    pub wal_bytes: u64,
    pub manifest_bytes: u64,
    pub table_bytes: u64,
    pub obsolete_bytes: u64,
    pub staging_bytes: u64,
    pub expiry_bytes: u64,
    pub cursor_bytes: u64,
    pub table_files: Vec<DiskArtifact>,
    pub obsolete_files: Vec<DiskArtifact>,
    pub staging_files: Vec<DiskArtifact>,
    pub unmanaged_entries: usize,
}

impl DiskReport {
    pub fn live_bytes(&self) -> u64 {
        self.wal_bytes
            .saturating_add(self.manifest_bytes)
            .saturating_add(self.table_bytes)
            .saturating_add(self.expiry_bytes)
            .saturating_add(self.cursor_bytes)
    }

    pub fn managed_bytes(&self) -> u64 {
        self.live_bytes()
            .saturating_add(self.obsolete_bytes)
            .saturating_add(self.staging_bytes)
    }
}

enum Kind {
    Lock,
    Manifest,
    Wal,
    Referenced,
    Obsolete,
    Staging,
    Expiry,
    Cursors,
    Other,
}

fn classify(file: &str, references: &BTreeSet<SegmentId>) -> Kind {
    match file {
        LOCK_NAME => Kind::Lock,
        MANIFEST_NAME => Kind::Manifest,
        WAL_NAME => Kind::Wal,
        EXPIRY_NAME => Kind::Expiry,
        CURSORS_NAME => Kind::Cursors,
        MANIFEST_TEMP_NAME | WAL_TEMP_NAME | CURSOR_TEMP_NAME => Kind::Staging,
        _ => match SegmentId::from_file_name(file) {
            Some((_, true)) => Kind::Staging,
            Some((id, false)) if references.contains(&id) => Kind::Referenced,
            Some((_, false)) => Kind::Obsolete,
            None => Kind::Other,
        },
    }
}

fn add_bytes(sum: &mut u64, size: u64) -> Result<()> {
    *sum = sum
        .checked_add(size)
        .ok_or_else(|| Error::limit("data directory byte count exceeds integer range"))?;
    Ok(())
}

pub(super) fn inventory(root: &Path, manifest: &Manifest) -> Result<DiskReport> {
    let references: BTreeSet<_> = manifest.segments.iter().map(|segment| segment.id).collect();
    let directory = fs::read_dir(root).map_err(|error| Error::io("list database", root, error))?;
    let mut report = DiskReport::default();
    for entry in directory {
        let entry = entry.map_err(|error| Error::io("read directory entry", root, error))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            report.unmanaged_entries += 1;
            continue;
        };
        let kind = classify(name, &references);
        if matches!(kind, Kind::Other) {
            report.unmanaged_entries += 1;
            continue;
        }
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| Error::io("stat managed file", &path, error))?;
        if !metadata.is_file() {
            return Err(Error::corrupt(&path, 0, "managed name is not a regular file"));
        }
        let bytes = metadata.len();
        let artifact = || DiskArtifact {
            name: name.to_owned(),
            bytes,
        };
        match kind {
            Kind::Lock => {}
            Kind::Manifest => report.manifest_bytes = bytes,
            Kind::Wal => report.wal_bytes = bytes,
            Kind::Expiry => report.expiry_bytes = bytes,
            Kind::Cursors => report.cursor_bytes = bytes,
            Kind::Referenced => {
                add_bytes(&mut report.table_bytes, bytes)?;
                report.table_files.push(artifact());
            }
            Kind::Obsolete => {
                add_bytes(&mut report.obsolete_bytes, bytes)?;
                report.obsolete_files.push(artifact());
            }
            Kind::Staging => {
                add_bytes(&mut report.staging_bytes, bytes)?;
                report.staging_files.push(artifact());
            }
            Kind::Other => unreachable!(),
        }
    }
    for files in [&mut report.table_files, &mut report.obsolete_files, &mut report.staging_files] {
        files.sort_unstable_by(|left, right| left.name.cmp(&right.name));
    }
    if report.table_files.len() != manifest.segments.len() || report.table_bytes != manifest.bytes() {
        return Err(Error::corrupt(root, 0, "directory differs from live segment inventory"));
    }
    Ok(report)
}

pub(super) fn clear_abandoned(root: &Path, report: &DiskReport) -> Result<(usize, u64)> {
    let mut count = 0;
    let mut bytes = 0;
    for artifact in report.obsolete_files.iter().chain(&report.staging_files) {
        if remove_optional(&root.join(&artifact.name))? {
            count += 1;
            add_bytes(&mut bytes, artifact.bytes)?;
        }
    }
    if count > 0 {
        sync_dir(root)?;
    }
    Ok((count, bytes))
}
