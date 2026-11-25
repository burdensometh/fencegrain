use crate::codec::{Decoder, Encoder};
use crate::mvcc::{decode_identity, encode_identity, Version};
use crate::{Error, Generation, Key, Moment, Result, Tenant};
use std::fmt;

pub(crate) const MAX_SEGMENTS: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct SegmentId {
    pub(crate) epoch: u64,
    pub(crate) part: u32,
}

impl SegmentId {
    pub(crate) fn file_name(self) -> String {
        format!("table-{:016x}-{:08x}.fg", self.epoch, self.part)
    }

    pub(crate) fn temporary_name(self) -> String {
        format!("table-{:016x}-{:08x}.part", self.epoch, self.part)
    }

    pub(crate) fn from_file_name(name: &str) -> Option<(Self, bool)> {
        let source = name.strip_prefix("table-")?;
        let (identity, suffix) = source.split_once('.')?;
        let temporary = match suffix {
            "fg" => false,
            "part" => true,
            _ => return None,
        };
        let (epoch, part) = identity.split_once('-')?;
        if epoch.len() != 16 || part.len() != 8 {
            return None;
        }
        let id = Self {
            epoch: u64::from_str_radix(epoch, 16).ok()?,
            part: u32::from_str_radix(part, 16).ok()?,
        };
        let expected = if temporary {
            id.temporary_name()
        } else {
            id.file_name()
        };
        (id.epoch != 0 && name == expected).then_some((id, temporary))
    }

    pub(super) fn encode(self, output: &mut Encoder) {
        output.u64(self.epoch);
        output.u32(self.part);
    }

    pub(super) fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let id = Self {
            epoch: input.u64()?,
            part: input.u32()?,
        };
        if id.epoch == 0 || id.part as usize >= MAX_SEGMENTS {
            return Err(input.error("invalid segment identity"));
        }
        Ok(id)
    }
}

impl fmt::Display for SegmentId {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(&self.file_name())
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct RowPosition {
    tenant: Tenant,
    key: Key,
    generation: Generation,
}

impl RowPosition {
    pub(super) fn key_identity(&self) -> (Tenant, Key) {
        (self.tenant.clone(), self.key.clone())
    }

    pub(super) fn new(tenant: &Tenant, key: &Key, generation: Generation) -> Self {
        Self {
            tenant: tenant.clone(),
            key: key.clone(),
            generation,
        }
    }

    fn encode(&self, output: &mut Encoder) -> Result<()> {
        encode_identity(output, &self.tenant, &self.key)?;
        output.u64(self.generation.number());
        Ok(())
    }

    fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let (tenant, key) = decode_identity(input)?;
        let generation = Generation::from_number(input.u64()?);
        if generation == Generation::ZERO {
            return Err(input.error("segment position cannot have a zero generation"));
        }
        Ok(Self {
            tenant,
            key,
            generation,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct TableStats {
    pub(super) first: RowPosition,
    pub(super) last: RowPosition,
    pub(super) rows: u64,
    pub(super) value_bytes: u64,
    pub(super) tombstones: u64,
    pub(super) min_generation: Generation,
    pub(super) max_generation: Generation,
    pub(super) earliest_expiry: Option<Moment>,
    pub(super) latest_expiry: Option<Moment>,
}

impl TableStats {
    pub(super) fn start(tenant: &Tenant, key: &Key, value: &Version) -> Self {
        let expiry = value.content.deadline();
        let place = RowPosition::new(tenant, key, value.generation);
        Self {
            first: place.clone(),
            last: place,
            rows: 1,
            value_bytes: value.content.value_bytes() as u64,
            tombstones: value.content.is_tombstone() as u64,
            min_generation: value.generation,
            max_generation: value.generation,
            earliest_expiry: expiry,
            latest_expiry: expiry,
        }
    }

    pub(super) fn append(&mut self, tenant: &Tenant, key: &Key, version: &Version) -> Result<()> {
        let position = RowPosition::new(tenant, key, version.generation);
        if position <= self.last {
            return Err(Error::input("segment rows are duplicated or unsorted"));
        }
        self.last = position;
        self.rows += 1;
        self.value_bytes += version.content.value_bytes() as u64;
        self.tombstones += version.content.is_tombstone() as u64;
        self.min_generation = self.min_generation.min(version.generation);
        self.max_generation = self.max_generation.max(version.generation);
        if let Some(deadline) = version.content.deadline() {
            self.earliest_expiry = Some(self.earliest_expiry.map_or(deadline, |old| old.min(deadline)));
            self.latest_expiry = Some(self.latest_expiry.map_or(deadline, |old| old.max(deadline)));
        }
        Ok(())
    }

    pub(super) fn encode(&self, output: &mut Encoder) -> Result<()> {
        self.first.encode(output)?;
        self.last.encode(output)?;
        output.u64(self.rows);
        output.u64(self.value_bytes);
        output.u64(self.tombstones);
        output.u64(self.min_generation.number());
        output.u64(self.max_generation.number());
        match (self.earliest_expiry, self.latest_expiry) {
            (Some(start), Some(end)) => {
                output.u8(1);
                output.u64(start.ticks());
                output.u64(end.ticks());
            }
            _ => output.u8(0),
        }
        Ok(())
    }

    pub(super) fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let first = RowPosition::decode(input)?;
        let last = RowPosition::decode(input)?;
        let rows = input.u64()?;
        let value_bytes = input.u64()?;
        let tombstones = input.u64()?;
        let min_generation = Generation::from_number(input.u64()?);
        let max_generation = Generation::from_number(input.u64()?);
        let (earliest_expiry, latest_expiry) = match input.u8()? {
            0 => (None, None),
            1 => {
                let earliest = Moment::from_ticks(input.u64()?);
                let latest = Moment::from_ticks(input.u64()?);
                if earliest > latest {
                    return Err(input.error("expiry extrema are reversed"));
                }
                (Some(earliest), Some(latest))
            }
            _ => return Err(input.error("invalid expiry extrema flag")),
        };
        if first > last || rows == 0 || tombstones > rows || min_generation == Generation::ZERO
            || min_generation > max_generation
        {
            return Err(input.error("invalid segment bounds"));
        }
        for generation in [first.generation, last.generation] {
            if generation < min_generation || generation > max_generation {
                return Err(input.error("segment endpoints exceed generation bounds"));
            }
        }
        Ok(Self {
            first,
            last,
            rows,
            value_bytes,
            tombstones,
            min_generation,
            max_generation,
            earliest_expiry,
            latest_expiry,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SegmentMeta {
    pub(crate) id: SegmentId,
    pub(crate) physical_bytes: u64,
    pub(super) stats: TableStats,
}

impl SegmentMeta {
    pub(super) fn encode(&self, output: &mut Encoder) -> Result<()> {
        self.id.encode(output);
        output.u64(self.physical_bytes);
        self.stats.encode(output)
    }

    pub(super) fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let id = SegmentId::decode(input)?;
        let physical_bytes = input.u64()?;
        let stats = TableStats::decode(input)?;
        if physical_bytes < stats.value_bytes || physical_bytes == 0 {
            return Err(input.error("impossible physical segment size"));
        }
        Ok(Self {
            id,
            physical_bytes,
            stats,
        })
    }

    pub(crate) fn rows(&self) -> u64 {
        self.stats.rows
    }
}
