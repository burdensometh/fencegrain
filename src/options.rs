use fencegrain::service::{Options, ServerOptions};
use fencegrain::{Error, Key, Tenant};
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

pub(crate) const HELP: &str = "\
Fencegrain tenant history store

Usage
  fencegrain console DIR [--strict] [--segment-bytes N] [--fault POINT]
  fencegrain serve DIR [--bind IP:PORT] [--max-clients N] [--timeout SECONDS]
                       [--segment-bytes N] [--fault POINT]
  fencegrain inspect DIR [--files | --read TENANT KEY | --scan TENANT PREFIX AFTER N
                                  | --timeline AFTER_LSN N]
  fencegrain expiry DIR [--tenant TENANT] [--after SEQ] [--limit N] [--cursors]
  fencegrain send IP:PORT [--strict] [--timeout SECONDS]

The console and client read one wire command per line on stdin.
The server binds a loopback address and prints LISTEN with the actual endpoint.
Inspect verifies an offline directory without repairing it.
Expiry prints the durable, actually-expired event stream and subscription cursors.
";

pub(crate) enum Usage {
    Help,
    Version,
    Action(Action),
}

pub(crate) enum Action {
    Console {
        root: PathBuf,
        engine: Options,
        strict: bool,
    },
    Serve {
        root: PathBuf,
        engine: Options,
        server: ServerOptions,
    },
    Inspect {
        root: PathBuf,
        selection: InspectSelection,
    },
    Expiry {
        root: PathBuf,
        tenant: Option<Tenant>,
        after: u64,
        limit: usize,
        cursors: bool,
    },
    Send {
        address: SocketAddr,
        timeout: Duration,
        strict: bool,
    },
}

pub(crate) enum InspectSelection {
    Report,
    Files,
    Read {
        tenant: Tenant,
        key: Key,
    },
    Scan {
        tenant: Tenant,
        prefix: String,
        after: Option<Key>,
        limit: usize,
    },
    Timeline {
        after: u64,
        limit: usize,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Console,
    Serve,
    Send,
}

struct Flags {
    engine: Options,
    server: ServerOptions,
    timeout: Duration,
    strict: bool,
}

impl Default for Flags {
    fn default() -> Self {
        Self {
            engine: Options::default(),
            server: ServerOptions::default(),
            timeout: Duration::from_secs(60),
            strict: false,
        }
    }
}

fn input(detail: impl Into<String>) -> Error {
    Error::Input(detail.into())
}

fn next_text(all: &mut impl Iterator<Item = OsString>, field: &str) -> Result<String, Error> {
    all.next()
        .ok_or_else(|| input(format!("missing {field}")))?
        .into_string()
        .map_err(|_| input(format!("{field} requires UTF-8")))
}

fn directory(all: &mut impl Iterator<Item = OsString>) -> Result<PathBuf, Error> {
    let directory = all.next().ok_or_else(|| input("missing data directory"))?;
    if directory.is_empty() {
        return Err(input("data directory is empty"));
    }
    Ok(PathBuf::from(directory))
}

fn number<T: std::str::FromStr>(
    all: &mut impl Iterator<Item = OsString>,
    field: &str,
) -> Result<T, Error> {
    let value = next_text(all, field)?;
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(input(format!("{field} must be an unsigned number")));
    }
    value
        .parse()
        .map_err(|_| input(format!("{field} exceeds the supported range")))
}

fn address(all: &mut impl Iterator<Item = OsString>) -> Result<SocketAddr, Error> {
    next_text(all, "loopback address")?
        .parse()
        .map_err(|_| input("address must contain a numeric IP and a port"))
}

fn flags(all: &mut impl Iterator<Item = OsString>, mode: Mode) -> Result<Flags, Error> {
    let mut output = Flags::default();
    let mut seen = BTreeSet::new();
    while let Some(flag) = all.next() {
        let flag = flag.into_string().map_err(|_| input("option requires UTF-8"))?;
        if !seen.insert(flag.clone()) {
            return Err(input(format!("duplicate option: {flag}")));
        }
        match flag.as_str() {
            "--strict" if mode != Mode::Serve => output.strict = true,
            "--segment-bytes" if mode != Mode::Send => {
                output.engine.segment_target_bytes = number(all, "segment bytes")?;
            }
            "--fault" if mode != Mode::Send => {
                output.engine.fault = next_text(all, "fault point")?.parse()?;
            }
            "--bind" if mode == Mode::Serve => output.server.address = address(all)?,
            "--max-clients" if mode == Mode::Serve => {
                output.server.maximum_clients = number(all, "maximum clients")?;
            }
            "--timeout" if mode != Mode::Console => {
                let seconds = number(all, "timeout seconds")?;
                if seconds == 0 {
                    return Err(input("timeout must be positive"));
                }
                output.timeout = Duration::from_secs(seconds);
                output.server.idle_timeout = output.timeout;
            }
            _ => return Err(input(format!("unknown option: {flag}"))),
        }
    }
    Ok(output)
}

fn no_more(all: &mut impl Iterator<Item = OsString>) -> Result<(), Error> {
    if all.next().is_some() {
        return Err(input("unexpected positional argument"));
    }
    Ok(())
}

fn inspection(all: &mut impl Iterator<Item = OsString>) -> Result<InspectSelection, Error> {
    let Some(option) = all.next() else {
        return Ok(InspectSelection::Report);
    };
    let selection = match option.to_str() {
        Some("--files") => InspectSelection::Files,
        Some("--read") => InspectSelection::Read {
            tenant: next_text(all, "tenant")?.parse()?,
            key: next_text(all, "key")?.parse()?,
        },
        Some("--scan") => {
            let tenant = next_text(all, "tenant")?.parse()?;
            let prefix = match next_text(all, "prefix")? {
                value if value == "-" => String::new(),
                value => value,
            };
            let after = match next_text(all, "continuation")? {
                value if value == "-" => None,
                value => Some(value.parse()?),
            };
            InspectSelection::Scan {
                tenant,
                prefix,
                after,
                limit: number(all, "row limit")?,
            }
        }
        Some("--timeline") => InspectSelection::Timeline {
            after: number(all, "last sequence number")?,
            limit: number(all, "record limit")?,
        },
        _ => return Err(input("invalid inspection option")),
    };
    no_more(all)?;
    Ok(selection)
}

fn expiry_command(all: &mut impl Iterator<Item = OsString>) -> Result<Action, Error> {
    let root = directory(all)?;
    let mut tenant: Option<Tenant> = None;
    let mut after = 0u64;
    let mut limit = 64usize;
    let mut cursors = false;
    let mut seen = BTreeSet::new();
    while let Some(flag) = all.next() {
        let flag = flag.into_string().map_err(|_| input("option requires UTF-8"))?;
        if !seen.insert(flag.clone()) {
            return Err(input(format!("duplicate option: {flag}")));
        }
        match flag.as_str() {
            "--tenant" => tenant = Some(next_text(all, "tenant")?.parse()?),
            "--after" => after = number(all, "after sequence")?,
            "--limit" => limit = number(all, "event limit")?,
            "--cursors" => cursors = true,
            _ => return Err(input(format!("unknown option: {flag}"))),
        }
    }
    if limit == 0 || limit > fencegrain::EXPIRY_FEED_MAX_LIMIT {
        return Err(input("event limit must be between 1 and 512"));
    }
    Ok(Action::Expiry {
        root,
        tenant,
        after,
        limit,
        cursors,
    })
}

pub(crate) fn parse(mut all: impl Iterator<Item = OsString>) -> Result<Usage, Error> {
    let Some(command) = all.next() else {
        return Ok(Usage::Help);
    };
    let command = command
        .into_string()
        .map_err(|_| input("command must be UTF-8"))?;
    let action = match command.as_str() {
        "--help" | "-h" | "help" => {
            no_more(&mut all)?;
            return Ok(Usage::Help);
        }
        "--version" | "-V" => {
            no_more(&mut all)?;
            return Ok(Usage::Version);
        }
        "console" => {
            let root = directory(&mut all)?;
            let flags = flags(&mut all, Mode::Console)?;
            Action::Console {
                root,
                engine: flags.engine,
                strict: flags.strict,
            }
        }
        "serve" => {
            let root = directory(&mut all)?;
            let flags = flags(&mut all, Mode::Serve)?;
            Action::Serve {
                root,
                engine: flags.engine,
                server: flags.server,
            }
        }
        "inspect" => {
            let root = directory(&mut all)?;
            let selection = inspection(&mut all)?;
            Action::Inspect { root, selection }
        }
        "expiry" | "expire" => expiry_command(&mut all)?,
        "send" => {
            let address = address(&mut all)?;
            let flags = flags(&mut all, Mode::Send)?;
            Action::Send {
                address,
                timeout: flags.timeout,
                strict: flags.strict,
            }
        }
        _ => return Err(input(format!("unknown command: {command}"))),
    };
    Ok(Usage::Action(action))
}
