use super::progress::Progress;
use crate::codec::{Decoder, Encoder, Frame, Framing};
use crate::mvcc::{decode_commit, encode_commit, Commit, Ticket, MAX_BATCH_BYTES, MAX_TICKET_BYTES};
use crate::{Generation, Moment, Result};
use std::path::Path;

pub(crate) const WAL_NAME: &str = "wal.fg";
pub(crate) const WAL_TEMP_NAME: &str = "wal.next";
pub(super) const WAL_FORMAT: Framing = Framing::new(
    *b"FGWAL001",
    MAX_BATCH_BYTES + MAX_TICKET_BYTES + 512,
);
const ROOT: u32 = 1;
const CLOCK: u32 = 2;
const TRANSACTION: u32 = 3;

pub(crate) enum Entry {
    Clock(Moment),
    Transaction(Commit, Option<Ticket>),
}

pub(super) fn encode_base(progress: Progress) -> Result<Vec<u8>> {
    let mut encoder = Encoder::new();
    encoder.u64(progress.lsn);
    encoder.u64(progress.generation.number());
    encoder.u64(progress.moment.ticks());
    WAL_FORMAT.encode(ROOT, &encoder.finish())
}

pub(super) fn decode_base(frame: Frame, path: &Path) -> Result<Progress> {
    let mut decoder = Decoder::new(&frame.payload, path, frame.offset);
    if frame.tag != ROOT {
        return Err(decoder.error("expected a WAL base record"));
    }
    let lsn = decoder.u64()?;
    let generation = Generation::from_number(decoder.u64()?);
    let moment = Moment::from_ticks(decoder.u64()?);
    let progress = Progress::new(lsn, generation, moment)
        .map_err(|error| decoder.error(error.to_string()))?;
    decoder.finish()?;
    Ok(progress)
}

pub(super) fn encode_entry(lsn: u64, entry: &Entry) -> Result<Vec<u8>> {
    let mut encoder = Encoder::new();
    encoder.u64(lsn);
    let tag = match entry {
        Entry::Clock(moment) => {
            encoder.u64(moment.ticks());
            CLOCK
        }
        Entry::Transaction(commit, ticket) => {
            encode_commit(&mut encoder, commit)?;
            if let Some(ticket) = ticket {
                ticket.encode(&mut encoder)?;
            }
            TRANSACTION
        }
    };
    WAL_FORMAT.encode(tag, &encoder.finish())
}

pub(super) fn decode_entry(frame: Frame, path: &Path) -> Result<(u64, Entry)> {
    let mut decoder = Decoder::new(&frame.payload, path, frame.offset);
    let lsn = decoder.u64()?;
    let entry = match frame.tag {
        CLOCK => Entry::Clock(Moment::from_ticks(decoder.u64()?)),
        TRANSACTION => {
            let commit = decode_commit(&mut decoder)?;
            // Entries written before request tickets existed end after the
            // commit; a trailing blob is the ticket of an idempotent commit.
            let ticket = if decoder.remaining() == 0 {
                None
            } else {
                Some(Ticket::decode(&mut decoder)?)
            };
            Entry::Transaction(commit, ticket)
        }
        _ => return Err(decoder.error("invalid WAL entry kind")),
    };
    decoder.finish()?;
    Ok((lsn, entry))
}
