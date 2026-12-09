use super::descriptor::TableStats;
use super::{Manifest, SegmentId, SegmentMeta};
use crate::codec::{Decoder, Encoder, Frame, FrameRead, Framing};
use crate::mvcc::{
    decode_identity, decode_version, encode_identity, encode_version, Index, Version, MAX_KEY_BYTES,
};
use crate::recovery::files::is_regular;
use crate::{Error, Key, Result, Tenant, MAX_VALUE_BYTES};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;

const HEADER: u32 = 1;
const ROW: u32 = 2;
const FOOTER: u32 = 3;
const TABLE_FORMAT: Framing =
    Framing::new(*b"FGSST001", MAX_VALUE_BYTES + (2 * MAX_KEY_BYTES) + 1024);

pub(super) fn encode_header(id: SegmentId) -> Result<Vec<u8>> {
    let mut output = Encoder::new();
    id.encode(&mut output);
    TABLE_FORMAT.encode(HEADER, &output.finish())
}

pub(super) fn encode_row(tenant: &Tenant, key: &Key, version: &Version) -> Result<Vec<u8>> {
    let mut output = Encoder::new();
    encode_identity(&mut output, tenant, key)?;
    encode_version(&mut output, version)?;
    TABLE_FORMAT.encode(ROW, &output.finish())
}

pub(super) fn encode_footer(stats: &TableStats) -> Result<Vec<u8>> {
    let mut output = Encoder::new();
    stats.encode(&mut output)?;
    TABLE_FORMAT.encode(FOOTER, &output.finish())
}

fn decode_header(frame: Frame, path: &Path, id: SegmentId) -> Result<()> {
    let mut input = Decoder::new(&frame.payload, path, frame.offset);
    if frame.tag != HEADER || SegmentId::decode(&mut input)? != id {
        return Err(input.error("segment identity disagrees with manifest"));
    }
    input.finish()
}

fn decode_row(frame: &Frame, path: &Path) -> Result<(Tenant, Key, Version)> {
    let mut input = Decoder::new(&frame.payload, path, frame.offset);
    let (tenant, key) = decode_identity(&mut input)?;
    let version = decode_version(&mut input)?;
    input.finish()?;
    Ok((tenant, key, version))
}

fn decode_footer(frame: &Frame, path: &Path) -> Result<TableStats> {
    let mut input = Decoder::new(&frame.payload, path, frame.offset);
    let stats = TableStats::decode(&mut input)?;
    input.finish()?;
    Ok(stats)
}

fn restore_segment(path: &Path, meta: &SegmentMeta, index: &mut Index) -> Result<()> {
    if !is_regular(path)? {
        return Err(Error::corrupt(path, 0, "referenced segment is missing"));
    }
    let file = File::open(path).map_err(|error| Error::io("open table", path, error))?;
    let file_bytes = file
        .metadata()
        .map_err(|error| Error::io("stat table", path, error))?
        .len();
    if file_bytes != meta.physical_bytes {
        return Err(Error::corrupt(path, 0, "segment size disagrees with manifest"));
    }
    let mut source = BufReader::new(file);
    let mut offset = 0;
    match TABLE_FORMAT.read(&mut source, path, &mut offset)? {
        FrameRead::Full(frame) => decode_header(frame, path, meta.id)?,
        _ => return Err(Error::corrupt(path, 0, "missing complete segment header")),
    }
    let mut stats: Option<TableStats> = None;
    loop {
        let start = offset;
        let frame = match TABLE_FORMAT.read(&mut source, path, &mut offset)? {
            FrameRead::Full(frame) => frame,
            _ => return Err(Error::corrupt(path, start, "missing complete segment footer")),
        };
        match frame.tag {
            ROW => {
                let (tenant, key, version) = decode_row(&frame, path)?;
                if let Some(current) = &mut stats {
                    current
                        .append(&tenant, &key, &version)
                        .map_err(|error| Error::corrupt(path, start, error.to_string()))?;
                } else {
                    stats = Some(TableStats::start(&tenant, &key, &version));
                }
                index
                    .restore(tenant, key, version)
                    .map_err(|error| Error::corrupt(path, start, error.to_string()))?;
            }
            FOOTER => {
                let expected = decode_footer(&frame, path)?;
                if offset != file_bytes || expected != meta.stats || stats.as_ref() != Some(&expected) {
                    return Err(Error::corrupt(path, start, "segment footer or row summary mismatch"));
                }
                return Ok(());
            }
            _ => return Err(Error::corrupt(path, start, "unexpected segment frame kind")),
        }
    }
}

pub(crate) fn restore_tables(root: &Path, manifest: &Manifest) -> Result<Index> {
    let mut index = Index::default();
    for segment in &manifest.segments {
        let path = root.join(segment.id.file_name());
        restore_segment(&path, segment, &mut index)?;
    }
    index
        .validate_generation(manifest.progress.view())
        .map_err(|error| Error::corrupt(&root.join(super::MANIFEST_NAME), 0, error.to_string()))?;
    Ok(index)
}

/// Read every row of a published segment while re-running the same header,
/// frame checksum, row ordering and footer summary validation as recovery.
/// Used by segment-preserving compaction to decide which files can be reused.
pub(crate) fn read_segment_rows(
    root: &Path,
    meta: &SegmentMeta,
) -> Result<Vec<(Tenant, Key, Version)>> {
    let path = root.join(meta.id.file_name());
    if !is_regular(&path)? {
        return Err(Error::corrupt(&path, 0, "referenced segment is missing"));
    }
    let file = File::open(&path).map_err(|error| Error::io("open table", &path, error))?;
    let file_bytes = file
        .metadata()
        .map_err(|error| Error::io("stat table", &path, error))?
        .len();
    if file_bytes != meta.physical_bytes {
        return Err(Error::corrupt(&path, 0, "segment size disagrees with manifest"));
    }
    let mut source = BufReader::new(file);
    let mut offset = 0;
    match TABLE_FORMAT.read(&mut source, &path, &mut offset)? {
        FrameRead::Full(frame) => decode_header(frame, &path, meta.id)?,
        _ => return Err(Error::corrupt(&path, 0, "missing complete segment header")),
    }
    let mut rows = Vec::new();
    let mut stats: Option<TableStats> = None;
    loop {
        let start = offset;
        let frame = match TABLE_FORMAT.read(&mut source, &path, &mut offset)? {
            FrameRead::Full(frame) => frame,
            _ => return Err(Error::corrupt(&path, start, "missing complete segment footer")),
        };
        match frame.tag {
            ROW => {
                let (tenant, key, version) = decode_row(&frame, &path)?;
                if let Some(current) = &mut stats {
                    current
                        .append(&tenant, &key, &version)
                        .map_err(|error| Error::corrupt(&path, start, error.to_string()))?;
                } else {
                    stats = Some(TableStats::start(&tenant, &key, &version));
                }
                rows.push((tenant, key, version));
            }
            FOOTER => {
                let expected = decode_footer(&frame, &path)?;
                if offset != file_bytes || expected != meta.stats || stats.as_ref() != Some(&expected)
                {
                    return Err(Error::corrupt(
                        &path,
                        start,
                        "segment footer or row summary mismatch",
                    ));
                }
                return Ok(rows);
            }
            _ => return Err(Error::corrupt(&path, start, "unexpected segment frame kind")),
        }
    }
}
