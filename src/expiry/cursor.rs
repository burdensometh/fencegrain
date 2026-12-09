use crate::codec::{Decoder, Encoder, Frame, FrameRead, Framing};
use crate::recovery::files::{is_regular, remove_optional, sync_dir};
use crate::{Error, Result, Tenant};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::Path;

pub(crate) use super::event_log::{CURSORS_NAME, CURSOR_TEMP_NAME};

const CURSOR_FORMAT: Framing = Framing::new(*b"FGCURS01", 16 * 1024 * 1024);
const ROOT_TAG: u32 = 1;
const MAX_CONSUMER_BYTES: usize = 64;
const MAX_CURSOR_ENTRIES: usize = 4096;

/// Consumer name used by the per-tenant `EXPIRYACK`/`EXPIRYCURSOR` commands
/// when no named subscription is given.
pub const DEFAULT_CONSUMER: &str = "default";

/// Validate a downstream subscription/consumer name.
pub fn validate_consumer_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_CONSUMER_BYTES {
        return Err(Error::input(
            "subscription name must be between 1 and 64 bytes",
        ));
    }
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(Error::input(
            "subscription name must use letters, digits, dots, underscores or hyphens",
        ));
    }
    Ok(())
}

type CursorKey = (String, Tenant);

/// Durable acknowledged positions for named tenant subscriptions.
///
/// The whole map is published atomically through a temp file + rename +
/// directory sync, mirroring the manifest lifecycle. An acknowledgement is
/// monotonic: an older position never moves a cursor backwards.
pub(crate) struct CursorStore {
    entries: BTreeMap<CursorKey, u64>,
}

impl CursorStore {
    pub(crate) fn open(root: &Path) -> Result<Self> {
        let path = root.join(CURSORS_NAME);
        if !is_regular(&path)? {
            return Ok(Self {
                entries: BTreeMap::new(),
            });
        }
        let file = File::open(&path).map_err(|error| Error::io("open cursors", &path, error))?;
        let mut reader = BufReader::new(file);
        let mut offset = 0;
        let frame = match CURSOR_FORMAT.read(&mut reader, &path, &mut offset)? {
            FrameRead::Full(frame) => frame,
            _ => return Err(Error::corrupt(&path, 0, "cursors file is incomplete")),
        };
        let entries = decode(frame, &path)?;
        match CURSOR_FORMAT.read(&mut reader, &path, &mut offset)? {
            FrameRead::End => Ok(Self { entries }),
            _ => Err(Error::corrupt(&path, offset, "trailing data in cursors file")),
        }
    }

    pub(crate) fn get(&self, consumer: &str, tenant: &Tenant) -> u64 {
        self.entries
            .get(&(consumer.to_owned(), tenant.clone()))
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn entries(&self) -> Vec<(String, Tenant, u64)> {
        self.entries
            .iter()
            .map(|((name, tenant), seq)| (name.clone(), tenant.clone(), *seq))
            .collect()
    }

    /// Persist `seq` as the acknowledged position for `(consumer, tenant)`.
    /// Returns the resulting (monotonic) cursor.
    pub(crate) fn ack(
        &mut self,
        root: &Path,
        consumer: &str,
        tenant: Tenant,
        seq: u64,
    ) -> Result<u64> {
        validate_consumer_name(consumer)?;
        let key = (consumer.to_owned(), tenant.clone());
        let current = self.entries.get(&key).copied().unwrap_or(0);
        let next = current.max(seq);
        if next == current && self.entries.contains_key(&key) {
            return Ok(current);
        }
        self.entries.insert(key, next);
        self.publish(root)?;
        Ok(next)
    }

    fn publish(&self, root: &Path) -> Result<()> {
        let path = root.join(CURSORS_NAME);
        let temporary = root.join(CURSOR_TEMP_NAME);
        let bytes = encode(&self.entries)?;
        remove_optional(&temporary)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(|error| Error::io("create candidate cursors", &temporary, error))?;
        file.write_all(&bytes)
            .map_err(|error| Error::io("write cursors", &temporary, error))?;
        file.sync_all()
            .map_err(|error| Error::io("sync candidate cursors", &temporary, error))?;
        std::fs::rename(&temporary, &path)
            .map_err(|error| Error::io("publish cursors", &path, error))?;
        sync_dir(root)?;
        Ok(())
    }
}

fn encode(entries: &BTreeMap<CursorKey, u64>) -> Result<Vec<u8>> {
    let mut encoder = Encoder::new();
    encoder.u32(entries.len() as u32);
    for ((consumer, tenant), seq) in entries {
        encoder.blob(consumer.as_bytes())?;
        tenant.encode(&mut encoder)?;
        encoder.u64(*seq);
    }
    Ok(CURSOR_FORMAT.encode(ROOT_TAG, &encoder.finish())?)
}

fn decode(frame: Frame, path: &Path) -> Result<BTreeMap<CursorKey, u64>> {
    if frame.tag != ROOT_TAG {
        return Err(Error::corrupt(path, frame.offset, "invalid cursors record kind"));
    }
    let mut decoder = Decoder::new(&frame.payload, path, frame.offset);
    let count = decoder.count(MAX_CURSOR_ENTRIES, "cursor entries")?;
    let mut entries = BTreeMap::new();
    for _ in 0..count {
        let name_bytes = decoder.blob(MAX_CONSUMER_BYTES, "subscription name")?;
        let name = std::str::from_utf8(name_bytes)
            .map_err(|_| decoder.error("subscription name is not UTF-8"))?
            .to_owned();
        validate_consumer_name(&name).map_err(|error| decoder.error(error.to_string()))?;
        let tenant = Tenant::decode(&mut decoder)?;
        let seq = decoder.u64()?;
        if entries.insert((name, tenant), seq).is_some() {
            return Err(decoder.error("duplicate cursor entry"));
        }
    }
    decoder.finish()?;
    Ok(entries)
}
