use crate::{Error, Result};
use std::fmt;
use std::str::FromStr;

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct Moment(u64);

impl Moment {
    pub const ZERO: Self = Self(0);

    pub const fn from_ticks(ticks: u64) -> Self {
        Self(ticks)
    }

    pub const fn ticks(self) -> u64 {
        self.0
    }
}

impl FromStr for Moment {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        parse_unsigned(value, "logical time").map(Self)
    }
}

impl fmt::Display for Moment {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(output)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct Generation(u64);

impl Generation {
    pub const ZERO: Self = Self(0);

    pub const fn from_number(number: u64) -> Self {
        Self(number)
    }

    pub const fn number(self) -> u64 {
        self.0
    }

    pub(crate) fn checked_successor(self) -> Result<Self> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or_else(|| Error::limit("commit generations exhausted"))
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(output)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Deadline {
    #[default]
    Never,
    At(Moment),
}

impl Deadline {
    pub fn is_live(self, observed: Moment) -> bool {
        match self {
            Self::Never => true,
            Self::At(end) => observed < end,
        }
    }
}

impl FromStr for Deadline {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        if input == "-" {
            return Ok(Self::Never);
        }
        input.parse().map(Self::At)
    }
}

impl fmt::Display for Deadline {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Never => output.write_str("-"),
            Self::At(moment) => moment.fmt(output),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct View {
    pub generation: Generation,
    pub moment: Moment,
}

impl View {
    pub(crate) fn includes(self, generation: Generation) -> bool {
        generation <= self.generation
    }
}

fn parse_unsigned(value: &str, field: &str) -> Result<u64> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::input(format!("{field} must be an unsigned decimal integer")));
    }
    value
        .parse()
        .map_err(|_| Error::input(format!("{field} exceeds the supported range")))
}
