use super::entry::Entry;
use crate::{Error, Generation, Moment, Result, View};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Progress {
    pub(crate) lsn: u64,
    pub(crate) generation: Generation,
    pub(crate) moment: Moment,
}

impl Progress {
    pub(crate) fn new(lsn: u64, generation: Generation, moment: Moment) -> Result<Self> {
        if generation.number() > lsn {
            return Err(Error::input("commit generation exceeds log sequence"));
        }
        if lsn == 0 && moment != Moment::ZERO {
            return Err(Error::input("a zero log sequence must have zero time"));
        }
        if (lsn == generation.number()) != (moment == Moment::ZERO) {
            return Err(Error::input("clock coordinate disagrees with WAL record counts"));
        }
        Ok(Self {
            lsn,
            generation,
            moment,
        })
    }

    pub(crate) fn view(self) -> View {
        View {
            generation: self.generation,
            moment: self.moment,
        }
    }

    pub(crate) fn advance(self, entry: &Entry) -> Result<Self> {
        let lsn = self
            .lsn
            .checked_add(1)
            .ok_or_else(|| Error::limit("log sequence exhausted"))?;
        match entry {
            Entry::Clock(observed) if *observed > self.moment => Ok(Self {
                lsn,
                moment: *observed,
                ..self
            }),
            Entry::Clock(_) => Err(Error::input("WAL clock record does not advance time")),
            Entry::Transaction(commit) => {
                if commit.generation != self.generation.checked_successor()? {
                    return Err(Error::input("transaction generations are not contiguous"));
                }
                if commit.time != self.moment {
                    return Err(Error::input("transaction time differs from WAL clock"));
                }
                Ok(Self {
                    lsn,
                    generation: commit.generation,
                    ..self
                })
            }
            Entry::Purge(purge) => {
                // A purge is a committed, generation-bearing change: it moves
                // the visible coordinate even though it stores no value.
                if purge.generation != self.generation.checked_successor()? {
                    return Err(Error::input("purge generations are not contiguous"));
                }
                Ok(Self {
                    lsn,
                    generation: purge.generation,
                    ..self
                })
            }
        }
    }
}
