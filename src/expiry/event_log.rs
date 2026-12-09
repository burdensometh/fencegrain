use super::{EventIdentity, ExpiryEvent, ExpiryPage, MAX_EXPIRY_PAGE_BYTES};
use crate::codec::{Decoder, Encoder, Frame, FrameRead, Framing};
use crate::recovery::files::is_regular;
use crate::{Error, Generation, Key, Moment, Result, Tenant, View, MAX_VALUE_BYTES};
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) const EXPIRY_NAME: &str = "expiry.fg";
pub(crate) const CURSORS_NAME: &str = "cursors.fg";
pub(crate) const CURSOR_TEMP_NAME: &str = "cursors.next";

const EXPIRY_FORMAT: Framing =
    Framing::new(*b"FGEXP001", MAX_VALUE_BYTES + 2 * crate::mvcc::MAX_KEY_BYTES + 1024);
const EVENT_TAG: u32 = 1;

/// Append-only, checksummed log of every expiry event ever produced. Frames
/// are individual events so a torn tail after a crash trims at most one event
/// and recovery can deduplicate by version identity.
pub(crate) struct ExpiryLog {
    file: File,
    path: PathBuf,
    size: u64,
    events: Vec<ExpiryEvent>,
    identities: BTreeSet<EventIdentity>,
    next_seq: u64,
}

impl ExpiryLog {
    /// Open the log, repairing a torn partial tail the same way the WAL is
    /// repaired on a normal open. A complete but corrupted frame stops open.
    pub(crate) fn open(root: &Path) -> Result<Self> {
        let path = root.join(EXPIRY_NAME);
        let (events, valid_bytes, physical_bytes) = scan(&path)?;
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&path)
            .map_err(|error| Error::io("open expiry log", &path, error))?;
        if physical_bytes > valid_bytes {
            file.set_len(valid_bytes)
                .map_err(|error| Error::io("trim partial expiry tail", &path, error))?;
            file.sync_all()
                .map_err(|error| Error::io("sync trimmed expiry log", &path, error))?;
        }
        let mut identities = BTreeSet::new();
        for event in &events {
            if !identities.insert(event.identity()) {
                return Err(Error::corrupt(
                    &path,
                    0,
                    "duplicate expiry event identity in log",
                ));
            }
        }
        let next_seq = events.last().map_or(1, |event| event.seq + 1);
        if events
            .iter()
            .enumerate()
            .any(|(index, event)| event.seq != (index as u64 + 1))
        {
            return Err(Error::corrupt(&path, 0, "expiry event sequences are not contiguous"));
        }
        Ok(Self {
            file,
            path,
            size: valid_bytes,
            events,
            identities,
            next_seq,
        })
    }

    /// Read-only scan for offline inspection; never trims or creates.
    pub(crate) fn inspect_count(root: &Path) -> Result<u64> {
        let path = root.join(EXPIRY_NAME);
        if !is_regular(&path)? {
            return Ok(0);
        }
        let (events, _, _) = scan(&path)?;
        Ok(events.len() as u64)
    }

    pub(crate) fn len(&self) -> u64 {
        self.events.len() as u64
    }

    pub(crate) fn event(&self, seq: u64) -> Option<&ExpiryEvent> {
        self.events.iter().find(|event| event.seq == seq)
    }

    pub(crate) fn has_identity(&self, identity: &EventIdentity) -> bool {
        self.identities.contains(identity)
    }

    /// Append one event for a draft produced by the clock transition at `lsn`
    /// ending at `observed`. The global sequence is assigned here.
    pub(crate) fn record(
        &mut self,
        draft: &super::ExpiryDraft,
        lsn: u64,
        observed: Moment,
    ) -> Result<ExpiryEvent> {
        if self.identities.contains(&draft.identity()) {
            // Defensive: production is idempotent; recovery uses the same check
            // before calling, and live transitions never repeat an identity.
            return Err(Error::Conflict(format!(
                "expiry event for {}:{} generation {} already recorded",
                draft.tenant, draft.key, draft.generation
            )));
        }
        let seq = self.next_seq;
        let event = ExpiryEvent {
            seq,
            tenant: draft.tenant.clone(),
            key: draft.key.clone(),
            deadline: draft.deadline,
            generation: draft.generation,
            committed_at: draft.committed_at,
            observed_at: observed,
            lsn,
            value: Arc::clone(&draft.value),
        };
        let bytes = encode_event(&event)?;
        self.file
            .write_all(&bytes)
            .map_err(|error| Error::io("append expiry event", &self.path, error))?;
        self.file
            .sync_all()
            .map_err(|error| Error::io("sync expiry event", &self.path, error))?;
        self.size += bytes.len() as u64;
        self.next_seq = seq.checked_add(1).ok_or_else(|| Error::limit("expiry sequence exhausted"))?;
        self.identities.insert(event.identity());
        self.events.push(event.clone());
        Ok(event)
    }

    /// Tenant-scoped page with global-sequence cursor semantics.
    pub(crate) fn page(
        &self,
        tenant: &Tenant,
        after: u64,
        limit: usize,
        view: View,
        lsn: u64,
    ) -> Result<ExpiryPage> {
        super::validate_limit(limit)?;
        let mut events = Vec::new();
        let mut next = after;
        let mut value_bytes = 0usize;
        for event in &self.events {
            if event.seq <= after || &event.tenant != tenant {
                continue;
            }
            if events.len() == limit
                || value_bytes.saturating_add(event.value.len()) > MAX_EXPIRY_PAGE_BYTES
            {
                break;
            }
            value_bytes += event.value.len();
            next = event.seq;
            events.push(event.clone());
        }
        Ok(ExpiryPage::new(Some(tenant.clone()), after, next, view, lsn, events))
    }

    /// Cross-tenant page (used by the offline CLI).
    pub(crate) fn page_all(
        &self,
        after: u64,
        limit: usize,
        view: View,
        lsn: u64,
    ) -> Result<ExpiryPage> {
        super::validate_limit(limit)?;
        let mut events = Vec::new();
        let mut next = after;
        let mut value_bytes = 0usize;
        for event in &self.events {
            if event.seq <= after {
                continue;
            }
            if events.len() == limit
                || value_bytes.saturating_add(event.value.len()) > MAX_EXPIRY_PAGE_BYTES
            {
                break;
            }
            value_bytes += event.value.len();
            next = event.seq;
            events.push(event.clone());
        }
        Ok(ExpiryPage::new(None, after, next, view, lsn, events))
    }
}

fn scan(path: &Path) -> Result<(Vec<ExpiryEvent>, u64, u64)> {
    if !is_regular(path)? {
        return Ok((Vec::new(), 0, 0));
    }
    let file = File::open(path).map_err(|error| Error::io("open expiry log", path, error))?;
    let physical_bytes = file
        .metadata()
        .map_err(|error| Error::io("stat expiry log", path, error))?
        .len();
    let mut reader = BufReader::new(file);
    let mut offset = 0u64;
    let mut events = Vec::new();
    loop {
        let start = offset;
        match EXPIRY_FORMAT.read(&mut reader, path, &mut offset)? {
            FrameRead::Full(frame) => {
                let event = decode_event(frame, path)?;
                if event.seq != events.len() as u64 + 1 {
                    return Err(Error::corrupt(path, start, "expiry event sequence is not contiguous"));
                }
                events.push(event);
            }
            FrameRead::End => return Ok((events, offset, physical_bytes)),
            FrameRead::Partial => return Ok((events, offset, physical_bytes)),
        }
    }
}

fn encode_event(event: &ExpiryEvent) -> Result<Vec<u8>> {
    let mut encoder = Encoder::new();
    encoder.u64(event.seq);
    encoder.u64(event.lsn);
    encoder.u64(event.deadline.ticks());
    encoder.u64(event.generation.number());
    encoder.u64(event.committed_at.ticks());
    encoder.u64(event.observed_at.ticks());
    event.tenant.encode(&mut encoder)?;
    event.key.encode(&mut encoder)?;
    encoder.blob(&event.value)?;
    EXPIRY_FORMAT.encode(EVENT_TAG, &encoder.finish())
}

fn decode_event(frame: Frame, path: &Path) -> Result<ExpiryEvent> {
    if frame.tag != EVENT_TAG {
        return Err(Error::corrupt(path, frame.offset, "unexpected expiry log frame kind"));
    }
    let mut decoder = Decoder::new(&frame.payload, path, frame.offset);
    let seq = decoder.u64()?;
    let lsn = decoder.u64()?;
    let deadline = Moment::from_ticks(decoder.u64()?);
    let generation = Generation::from_number(decoder.u64()?);
    if generation == Generation::ZERO {
        return Err(decoder.error("expiry event has zero generation"));
    }
    let committed_at = Moment::from_ticks(decoder.u64()?);
    let observed_at = Moment::from_ticks(decoder.u64()?);
    let tenant = Tenant::decode(&mut decoder)?;
    let key = Key::decode(&mut decoder)?;
    let value = Arc::from(decoder.blob(MAX_VALUE_BYTES, "expiry value")?);
    decoder.finish()?;
    Ok(ExpiryEvent {
        seq,
        tenant,
        key,
        deadline,
        generation,
        committed_at,
        observed_at,
        lsn,
        value,
    })
}
