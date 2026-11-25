use crate::codec::{Decoder, Encoder};
use crate::{Deadline, Generation, Key, Moment, Result, View};
use std::sync::Arc;

pub const MAX_VALUE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadRow {
    pub key: Key,
    pub generation: Generation,
    pub committed_at: Moment,
    pub deadline: Deadline,
    pub value: Arc<[u8]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Content {
    Put { deadline: Deadline, value: Arc<[u8]> },
    Removed,
}

impl Content {
    pub(crate) fn value_bytes(&self) -> usize {
        match self {
            Self::Put { value, .. } => value.len(),
            Self::Removed => 0,
        }
    }

    pub(crate) fn is_tombstone(&self) -> bool {
        matches!(self, Self::Removed)
    }

    pub(crate) fn is_live(&self, now: Moment) -> bool {
        match self {
            Self::Put { deadline, .. } => deadline.is_live(now),
            Self::Removed => false,
        }
    }

    pub(crate) fn deadline(&self) -> Option<Moment> {
        match self {
            Self::Put {
                deadline: Deadline::At(moment),
                ..
            } => Some(*moment),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Version {
    pub(crate) generation: Generation,
    pub(crate) base_time: Moment,
    pub(crate) content: Content,
}

impl Version {
    pub(crate) fn shadow(version: &Self) -> Self {
        Self {
            generation: version.generation,
            base_time: version.base_time,
            content: Content::Removed,
        }
    }

    pub(crate) fn as_row(&self, key: &Key, view: View) -> Option<ReadRow> {
        if !view.includes(self.generation) || self.base_time > view.moment {
            return None;
        }
        let Content::Put { deadline, value } = &self.content else {
            return None;
        };
        if !deadline.is_live(view.moment) {
            return None;
        }
        Some(ReadRow {
            key: key.clone(),
            generation: self.generation,
            committed_at: self.base_time,
            deadline: *deadline,
            value: Arc::clone(value),
        })
    }

    pub(crate) fn estimated_bytes(&self) -> usize {
        30 + self.content.value_bytes()
    }
}

pub(crate) fn encode_content(encoder: &mut Encoder, content: &Content) -> Result<()> {
    match content {
        Content::Removed => encoder.u8(0),
        Content::Put { deadline, value } => {
            match deadline {
                Deadline::Never => encoder.u8(1),
                Deadline::At(moment) => {
                    encoder.u8(2);
                    encoder.u64(moment.ticks());
                }
            }
            encoder.blob(value)?;
        }
    }
    Ok(())
}

pub(crate) fn decode_content(decoder: &mut Decoder<'_>) -> Result<Content> {
    let deadline = match decoder.u8()? {
        0 => return Ok(Content::Removed),
        1 => Deadline::Never,
        2 => Deadline::At(Moment::from_ticks(decoder.u64()?)),
        _ => return Err(decoder.error("invalid value kind")),
    };
    let value = Arc::from(decoder.blob(MAX_VALUE_BYTES, "value")?);
    Ok(Content::Put { deadline, value })
}

pub(crate) fn encode_version(encoder: &mut Encoder, version: &Version) -> Result<()> {
    encoder.u64(version.generation.number());
    encoder.u64(version.base_time.ticks());
    encode_content(encoder, &version.content)
}

pub(crate) fn decode_version(decoder: &mut Decoder<'_>) -> Result<Version> {
    let generation = Generation::from_number(decoder.u64()?);
    if generation == Generation::ZERO {
        return Err(decoder.error("a stored version cannot have generation zero"));
    }
    Ok(Version {
        generation,
        base_time: Moment::from_ticks(decoder.u64()?),
        content: decode_content(decoder)?,
    })
}
