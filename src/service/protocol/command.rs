use super::token;
use crate::{Error, Key, Moment, Mutation, Result, SnapshotId, Tenant};
use std::str::{FromStr, SplitAsciiWhitespace};

pub(in crate::service) enum Command {
    Ping,
    Quit,
    Advance(Moment),
    Get(Tenant, Key),
    ObserveGet(Tenant, Key, Moment),
    Range(Tenant, RangeRequest),
    Snapshot(Tenant),
    ObserveSnapshot(Tenant, Moment),
    SnapshotGet(SnapshotId, Key),
    SnapshotRange(SnapshotId, RangeRequest),
    Compare(SnapshotId, SnapshotId, RangeRequest),
    Expiry(Tenant, String, Moment, u64),
    /// Stateless cursor pull of actual expiry events.
    ExpiryFeed(Tenant, u64, usize),
    /// Persist the default per-tenant acknowledged cursor.
    ExpiryAck(Tenant, u64),
    ExpiryCursor(Tenant),
    /// Open/describe a named tenant subscription.
    SubscriptionOpen(String, Tenant),
    /// Page from a named subscription's persisted cursor.
    SubscriptionPoll(String, Tenant, usize),
    /// Acknowledge a named subscription position.
    SubscriptionAck(String, Tenant, u64),
    /// Read a named subscription's persisted cursor.
    SubscriptionCursor(String, Tenant),
    Release(SnapshotId),
    Write(Tenant, Mutation),
    Begin(Tenant),
    Stage(Mutation),
    Commit,
    Abort,
    Status,
    Flush,
    Preview,
    Compact,
    Files,
    Runs,
    Usage(Tenant),
    Startup,
}

pub(in crate::service) struct RangeRequest {
    pub(in crate::service) prefix: String,
    pub(in crate::service) after: Option<Key>,
    pub(in crate::service) limit: usize,
}

struct Arguments<'a> {
    remaining: SplitAsciiWhitespace<'a>,
}

impl<'a> Arguments<'a> {
    fn next(&mut self, field: &str) -> Result<&'a str> {
        self.remaining
            .next()
            .ok_or_else(|| Error::input(format!("missing argument: {field}")))
    }

    fn parse<T: FromStr<Err = Error>>(&mut self, field: &str) -> Result<T> {
        self.next(field)?.parse()
    }

    fn key(&mut self) -> Result<Key> {
        token::key(self.next("key")?)
    }

    fn put(&mut self) -> Result<Mutation> {
        let key = self.key()?;
        let deadline = self.parse("absolute deadline")?;
        let value = token::value(self.next("hex value")?)?;
        Mutation::put(key, value, deadline)
    }

    fn range(&mut self) -> Result<RangeRequest> {
        let prefix = self.prefix()?;
        let after = match self.next("continuation key or '-'")? {
            "-" => None,
            value => Some(token::key(value)?),
        };
        let limit = self.unsigned("scan limit")?;
        Ok(RangeRequest { prefix, after, limit })
    }

    fn prefix(&mut self) -> Result<String> {
        match self.next("prefix or '-'")? {
            "-" => Ok(String::new()),
            value => token::key_text(value),
        }
    }

    fn unsigned<T: FromStr>(&mut self, field: &str) -> Result<T> {
        let number = self.next(field)?;
        if !number.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Error::input(format!("{field} must be an unsigned integer")));
        }
        number
            .parse()
            .map_err(|_| Error::input(format!("{field} exceeds the supported range")))
    }

    fn cursor(&mut self, field: &str) -> Result<u64> {
        match self.next(field)? {
            "-" => Ok(0),
            value => {
                if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(Error::input(format!("{field} must be an unsigned cursor or '-'")));
                }
                value
                    .parse()
                    .map_err(|_| Error::input(format!("{field} exceeds the supported range")))
            }
        }
    }

    fn name(&mut self, field: &str) -> Result<String> {
        let name = self.next(field)?;
        crate::expiry::validate_consumer_name(name)?;
        Ok(name.to_owned())
    }

    fn finish(mut self, command: Command) -> Result<Command> {
        if self.remaining.next().is_some() {
            return Err(Error::input("too many command arguments"));
        }
        Ok(command)
    }
}

pub(in crate::service) fn parse_command(line: &str) -> Result<Option<Command>> {
    let line = line.trim_ascii();
    if line.is_empty() || line.starts_with('#') {
        return Ok(None);
    }
    let mut args = Arguments {
        remaining: line.split_ascii_whitespace(),
    };
    let command = match args.next("command")? {
        "PING" => Command::Ping,
        "QUIT" => Command::Quit,
        "ADVANCE" => Command::Advance(args.parse("clock observation")?),
        "GET" => Command::Get(args.parse("tenant")?, args.key()?),
        "OGET" => Command::ObserveGet(
            args.parse("tenant")?, args.key()?, args.parse("clock observation")?,
        ),
        "SCAN" => Command::Range(args.parse("tenant")?, args.range()?),
        "SNAP" => Command::Snapshot(args.parse("tenant")?),
        "OSNAP" => Command::ObserveSnapshot(args.parse("tenant")?, args.parse("clock observation")?),
        "SGET" => Command::SnapshotGet(args.parse("snapshot id")?, args.key()?),
        "SSCAN" => Command::SnapshotRange(args.parse("snapshot id")?, args.range()?),
        "DIFF" => Command::Compare(
            args.parse("before snapshot")?, args.parse("after snapshot")?, args.range()?,
        ),
        "EXPIRY" => Command::Expiry(
            args.parse("tenant")?, args.prefix()?, args.parse("through")?, args.unsigned("bucket width")?,
        ),
        "EXPIREFEED"
        | "EXPIRY-FEED"
        | "EXPIRYFEED"
        | "EXPIRYEVENT"
        | "EXPIRY-EVENT"
        | "EXPIRYEVENTS"
        | "EXPIRY-EVENTS"
        | "EXPIRYSTREAM"
        | "EXPIRY-STREAM"
        | "EXPIREEVENTS"
        | "EXPIRE-EVENTS"
        | "EXPIRESTREAM"
        | "EXPIRE-STREAM"
        | "EXPIRE" => Command::ExpiryFeed(
            args.parse("tenant")?,
            args.cursor("cursor")?,
            args.unsigned("event limit")?,
        ),
        "EXPIRYACK" => Command::ExpiryAck(args.parse("tenant")?, args.unsigned("ack cursor")?),
        "EXPIRYCURSOR" => Command::ExpiryCursor(args.parse("tenant")?),
        "EXPIRESUB" | "EXPIRYSUB" => {
            Command::SubscriptionOpen(args.name("subscription name")?, args.parse("tenant")?)
        }
        "EXPIREPOLL" | "EXPIRYPOLL" => Command::SubscriptionPoll(
            args.name("subscription name")?,
            args.parse("tenant")?,
            args.unsigned("event limit")?,
        ),
        "EXPIREACK" | "EXPIRYSUBACK" => Command::SubscriptionAck(
            args.name("subscription name")?,
            args.parse("tenant")?,
            args.unsigned("ack cursor")?,
        ),
        "EXPIRECURSOR" | "EXPIRYSUBCURSOR" => Command::SubscriptionCursor(
            args.name("subscription name")?,
            args.parse("tenant")?,
        ),
        "DROP" => Command::Release(args.parse("snapshot id")?),
        "PUT" => Command::Write(args.parse("tenant")?, args.put()?),
        "DEL" => Command::Write(args.parse("tenant")?, Mutation::delete(args.key()?)),
        "BEGIN" => Command::Begin(args.parse("tenant")?),
        "SET" => Command::Stage(args.put()?),
        "DELETE" => Command::Stage(Mutation::delete(args.key()?)),
        "COMMIT" => Command::Commit,
        "ABORT" => Command::Abort,
        "STATUS" => Command::Status,
        "FLUSH" => Command::Flush,
        "PREVIEW" => Command::Preview,
        "COMPACT" => Command::Compact,
        "FILES" => Command::Files,
        "RUNS" => Command::Runs,
        "USAGE" => Command::Usage(args.parse("tenant")?),
        "STARTUP" => Command::Startup,
        _ => return Err(Error::input("unknown command")),
    };
    args.finish(command).map(Some)
}
