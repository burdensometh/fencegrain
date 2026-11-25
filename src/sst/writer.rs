use super::descriptor::TableStats;
use super::segment::{encode_footer, encode_header, encode_row};
use super::{SegmentId, SegmentMeta, MAX_SEGMENTS};
use crate::mvcc::Version;
use crate::recovery::files::{is_regular, sync_dir};
use crate::{Error, Fault, Key, Result, Tenant};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

struct SegmentWriter {
    id: SegmentId,
    file: BufWriter<File>,
    temporary: PathBuf,
    final_path: PathBuf,
    stats: Option<TableStats>,
    physical_bytes: u64,
}

impl SegmentWriter {
    fn open(root: &Path, id: SegmentId) -> Result<Self> {
        let temporary = root.join(id.temporary_name());
        let final_path = root.join(id.file_name());
        if is_regular(&final_path)? {
            return Err(Error::Conflict(format!("segment {id} is already present")));
        }
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(|error| Error::io("create segment", &temporary, error))?;
        let mut writer = Self {
            id,
            file: BufWriter::new(file),
            temporary,
            final_path,
            stats: None,
            physical_bytes: 0,
        };
        writer.write(&encode_header(id)?)?;
        Ok(writer)
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.file.write_all(bytes)
            .map_err(|error| Error::io("write segment", &self.temporary, error))?;
        self.physical_bytes += bytes.len() as u64;
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        self.file
            .flush()
            .map_err(|error| Error::io("flush segment", &self.temporary, error))?;
        self.file
            .get_ref()
            .sync_all()
            .map_err(|error| Error::io("sync segment", &self.temporary, error))
    }

    fn add(&mut self, tenant: &Tenant, key: &Key, version: &Version, fault: Fault) -> Result<()> {
        let bytes = encode_row(tenant, key, version)?;
        if fault == Fault::SstPartial {
            self.write(&bytes[..bytes.len() / 2])?;
            self.sync()?;
            fault.stop();
        }
        if let Some(stats) = &mut self.stats {
            stats.append(tenant, key, version)?;
        } else {
            self.stats = Some(TableStats::start(tenant, key, version));
        }
        self.write(&bytes)
    }

    fn finish(mut self) -> Result<SegmentMeta> {
        let stats = self
            .stats
            .take()
            .ok_or_else(|| Error::input("cannot publish an empty segment"))?;
        self.write(&encode_footer(&stats)?)?;
        self.sync()?;
        fs::rename(&self.temporary, &self.final_path)
            .map_err(|error| Error::io("stage segment", &self.final_path, error))?;
        Ok(SegmentMeta {
            id: self.id,
            physical_bytes: self.physical_bytes,
            stats,
        })
    }
}

pub(crate) fn write_run<'a>(
    root: &Path,
    epoch: u64,
    target_bytes: usize,
    maximum_parts: usize,
    rows: impl Iterator<Item = (&'a Tenant, &'a Key, &'a Version)>,
    fault: Fault,
) -> Result<Vec<SegmentMeta>> {
    let allowed = maximum_parts.min(MAX_SEGMENTS);
    let mut completed = Vec::new();
    let mut writer: Option<SegmentWriter> = None;
    for (tenant, key, version) in rows {
        let charge = 32 + tenant.as_str().len() + key.as_str().len() + version.estimated_bytes();
        if let Some(current) = &writer {
            let after_add = current.physical_bytes.saturating_add(charge as u64);
            if after_add > target_bytes as u64 && completed.len() + 1 < allowed {
                completed.push(writer.take().expect("writer is open").finish()?);
            }
        }
        if writer.is_none() {
            if completed.len() == allowed {
                return Err(Error::limit("segment limit reached, compact to free run slots"));
            }
            let id = SegmentId {
                epoch,
                part: completed.len() as u32,
            };
            writer = Some(SegmentWriter::open(root, id)?);
        }
        writer
            .as_mut()
            .expect("writer was opened above")
            .add(tenant, key, version, fault)?;
    }
    if let Some(writer) = writer {
        completed.push(writer.finish()?);
        sync_dir(root)?;
    }
    Ok(completed)
}
