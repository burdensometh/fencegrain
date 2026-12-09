use super::{Batch, Commit, Content, Key, Tenant};
use crate::codec::{Decoder, Encoder};
use crate::{Deadline, Error, Generation, Moment, Result};
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

pub const MAX_TICKET_BYTES: usize = 256;
const MAX_RECEIPTS: usize = 1 << 20;
const MAX_RECEIPT_ROWS: usize = super::batch::MAX_MUTATIONS;

/// A request ticket scopes an idempotent commit to one tenant. The same
/// ticket string is independent across tenants.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Ticket(String);

impl Ticket {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.is_empty() || value.len() > MAX_TICKET_BYTES {
            return Err(Error::input(format!(
                "ticket length must be between 1 and {MAX_TICKET_BYTES} bytes"
            )));
        }
        if value.chars().any(char::is_control) {
            return Err(Error::input("ticket cannot contain control characters"));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.blob(self.0.as_bytes())
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let bytes = decoder.blob(MAX_TICKET_BYTES, "ticket")?;
        let text = std::str::from_utf8(bytes).map_err(|_| decoder.error("ticket is not UTF-8"))?;
        Self::new(text).map_err(|error| decoder.error(error.to_string()))
    }
}

impl fmt::Display for Ticket {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(&self.0)
    }
}

impl FromStr for Ticket {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::new(value)
    }
}

/// FNV-1a over the value bytes, widened to 128 bits. Receipts keep this
/// fingerprint instead of the value so a retried batch can be compared
/// without storing a second copy of every payload.
fn fingerprint(value: &[u8]) -> u128 {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
    let mut hash = OFFSET;
    for byte in value {
        hash ^= u128::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptRow {
    pub key: Key,
    /// `Some` for a put with its absolute deadline, `None` for a deletion.
    pub deadline: Option<Deadline>,
    pub(crate) fingerprint: u128,
}

impl ReceiptRow {
    fn from_mutation(key: &Key, content: &Content) -> Self {
        match content {
            Content::Put { deadline, value } => Self {
                key: key.clone(),
                deadline: Some(*deadline),
                fingerprint: fingerprint(value),
            },
            Content::Removed => Self {
                key: key.clone(),
                deadline: None,
                fingerprint: 0,
            },
        }
    }

    fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        self.key.encode(encoder)?;
        match self.deadline {
            None => encoder.u8(0),
            Some(Deadline::Never) => encoder.u8(1),
            Some(Deadline::At(moment)) => {
                encoder.u8(2);
                encoder.u64(moment.ticks());
            }
        }
        encoder.raw(&self.fingerprint.to_le_bytes());
        Ok(())
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let key = Key::decode(decoder)?;
        let deadline = match decoder.u8()? {
            0 => None,
            1 => Some(Deadline::Never),
            2 => Some(Deadline::At(Moment::from_ticks(decoder.u64()?))),
            _ => return Err(decoder.error("invalid receipt row kind")),
        };
        let raw = decoder.raw(16)?;
        let fingerprint = u128::from_le_bytes(raw.try_into().expect("sixteen bytes"));
        Ok(Self {
            key,
            deadline,
            fingerprint,
        })
    }
}

/// The durable record of one ticketed commit: the generation it landed at,
/// the commit time, and a per-key summary of the committed batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub generation: Generation,
    pub committed_at: Moment,
    pub rows: Vec<ReceiptRow>,
}

impl Receipt {
    pub(crate) fn from_commit(commit: &Commit) -> Self {
        Self {
            generation: commit.generation,
            committed_at: commit.time,
            rows: commit
                .mutations()
                .map(|(key, content)| ReceiptRow::from_mutation(key, content))
                .collect(),
        }
    }

    /// A retry is the same request only when the whole batch matches: keys,
    /// deadlines, values, and deletions, in key order.
    pub(crate) fn matches(&self, batch: &Batch) -> bool {
        let rows: Vec<ReceiptRow> = batch
            .mutations()
            .map(|(key, content)| ReceiptRow::from_mutation(key, content))
            .collect();
        self.rows == rows
    }

    fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.u64(self.generation.number());
        encoder.u64(self.committed_at.ticks());
        encoder.u32(self.rows.len() as u32);
        for row in &self.rows {
            row.encode(encoder)?;
        }
        Ok(())
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let generation = Generation::from_number(decoder.u64()?);
        let committed_at = Moment::from_ticks(decoder.u64()?);
        if generation == Generation::ZERO {
            return Err(decoder.error("receipt cannot have a zero generation"));
        }
        let count = decoder.count(MAX_RECEIPT_ROWS, "receipt row count")?;
        let mut rows: Vec<ReceiptRow> = Vec::with_capacity(count);
        for _ in 0..count {
            let row = ReceiptRow::decode(decoder)?;
            if let Some(previous) = rows.last() {
                if previous.key >= row.key {
                    return Err(decoder.error("receipt rows are duplicated or unsorted"));
                }
            }
            rows.push(row);
        }
        if rows.is_empty() {
            return Err(decoder.error("receipt cannot describe an empty commit"));
        }
        Ok(Self {
            generation,
            committed_at,
            rows,
        })
    }
}

/// The tenant-scoped ledger of committed request tickets. Rebuilt at open
/// from the manifest and the uncovered WAL tail, and carried into the
/// manifest at every checkpoint so receipts survive WAL rotation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Ledger {
    records: BTreeMap<(Tenant, Ticket), Receipt>,
}

impl Ledger {
    pub(crate) fn lookup(&self, tenant: &Tenant, ticket: &Ticket) -> Option<&Receipt> {
        self.records.get(&(tenant.clone(), ticket.clone()))
    }

    pub(crate) fn record(&mut self, tenant: Tenant, ticket: Ticket, receipt: Receipt) {
        let previous = self.records.insert((tenant, ticket), receipt);
        debug_assert!(previous.is_none(), "one ticket recorded with two receipts");
    }

    pub(crate) fn len(&self) -> usize {
        self.records.len()
    }

    pub(crate) fn check_bounds(&self, boundary: Generation, moment: Moment) -> Result<()> {
        for receipt in self.records.values() {
            if receipt.generation > boundary || receipt.committed_at > moment {
                return Err(Error::input("receipt exceeds manifest coordinate"));
            }
        }
        Ok(())
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        let count = u32::try_from(self.records.len())
            .map_err(|_| Error::limit("receipt count exceeds encoding range"))?;
        encoder.u32(count);
        for ((tenant, ticket), receipt) in &self.records {
            tenant.encode(encoder)?;
            ticket.encode(encoder)?;
            receipt.encode(encoder)?;
        }
        Ok(())
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let count = decoder.count(MAX_RECEIPTS, "manifest receipt count")?;
        let mut records = BTreeMap::new();
        let mut previous: Option<(Tenant, Ticket)> = None;
        for _ in 0..count {
            let tenant = Tenant::decode(decoder)?;
            let ticket = Ticket::decode(decoder)?;
            let identity = (tenant, ticket);
            if previous.as_ref() >= Some(&identity) {
                return Err(decoder.error("manifest receipts are duplicated or unsorted"));
            }
            let receipt = Receipt::decode(decoder)?;
            records.insert(identity.clone(), receipt);
            previous = Some(identity);
        }
        Ok(Self { records })
    }
}
