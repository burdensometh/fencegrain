use super::{Generation, Moment, View};
use crate::{Error, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Observation {
    Held(Moment),
    Advance(Moment),
}

impl Observation {
    pub(crate) fn moment(self) -> Moment {
        match self {
            Self::Held(moment) | Self::Advance(moment) => moment,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Fence {
    durable: Moment,
}

impl Fence {
    pub(crate) fn from_durable(durable: Moment) -> Self {
        Self { durable }
    }

    pub(crate) fn durable(self) -> Moment {
        self.durable
    }

    pub(crate) fn observe(self, proposed: Moment) -> Observation {
        if proposed <= self.durable {
            Observation::Held(self.durable)
        } else {
            Observation::Advance(proposed)
        }
    }

    pub(crate) fn accept_advance(&mut self, durable: Moment) -> Result<()> {
        if durable <= self.durable {
            return Err(Error::input(format!(
                "clock advance {durable} must exceed persisted time {}",
                self.durable
            )));
        }
        self.durable = durable;
        Ok(())
    }

    pub(crate) fn check_commit(self, authored_at: Moment) -> Result<()> {
        if authored_at != self.durable {
            return Err(Error::input(format!(
                "commit time {authored_at} differs from persisted time {}",
                self.durable
            )));
        }
        Ok(())
    }

    pub(crate) fn view(self, generation: Generation) -> View {
        View {
            generation,
            moment: self.durable,
        }
    }
}
