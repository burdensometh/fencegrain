use super::protocol::{parse_command, write_error, MAX_REPLY_LINE, MAX_REQUEST_BYTES};
use super::session::Session;
use super::Engine;
use crate::{Error, Result};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const MAX_FILE_REPLY: usize = 16384;
const MAX_PAGE_REPLY: usize = 512;

enum Line {
    End,
    Text(String),
    Rejected(Error),
}

fn bounded_line<R: BufRead>(input: &mut R, limit: usize) -> io::Result<Line> {
    let mut saved = Vec::new();
    let mut oversize = false;
    let mut received = false;
    loop {
        let buffer = match input.fill_buf() {
            Ok(buffer) => buffer,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if buffer.is_empty() {
            if !received {
                return Ok(Line::End);
            }
            break;
        }
        received = true;
        let end = buffer.iter().position(|&byte| byte == b'\n');
        let data = end.unwrap_or(buffer.len());
        if !oversize {
            if saved.len().saturating_add(data) > limit {
                oversize = true;
                saved.clear();
            } else {
                saved.extend_from_slice(&buffer[..data]);
            }
        }
        let used = data + end.is_some() as usize;
        input.consume(used);
        if end.is_some() {
            break;
        }
    }
    if oversize {
        return Ok(Line::Rejected(Error::limit("input line exceeds protocol limit")));
    }
    if saved.last() == Some(&b'\r') {
        saved.pop();
    }
    match String::from_utf8(saved) {
        Ok(text) => Ok(Line::Text(text)),
        Err(_) => Ok(Line::Rejected(Error::input("input line is not UTF-8"))),
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CommandCounts {
    pub accepted: u64,
    pub rejected: u64,
}

pub fn run_console<R: BufRead, W: Write>(
    engine: Arc<Engine>,
    mut input: R,
    mut output: W,
) -> io::Result<CommandCounts> {
    let mut session = Session::new(engine);
    let mut counts = CommandCounts::default();
    loop {
        let command = match bounded_line(&mut input, MAX_REQUEST_BYTES)? {
            Line::End => return Ok(counts),
            Line::Rejected(error) => Err(error),
            Line::Text(line) => match parse_command(&line) {
                Ok(None) => continue,
                Ok(Some(command)) => session.run(command),
                Err(error) => Err(error),
            },
        };
        let bye = match command {
            Ok(reply) => {
                reply.write(&mut output)?;
                counts.accepted += 1;
                reply.is_bye()
            }
            Err(error) => {
                write_error(&mut output, &error)?;
                counts.rejected += 1;
                false
            }
        };
        output.flush()?;
        if bye {
            return Ok(counts);
        }
    }
}

enum ReplyBoundary {
    One,
    Rows(usize, &'static str),
    Rejected,
    Quit,
}

fn response_boundary(line: &str) -> Result<ReplyBoundary> {
    let mut tokens = line.split_ascii_whitespace();
    match (tokens.next(), tokens.next()) {
        (Some("ERR"), Some(_)) => Ok(ReplyBoundary::Rejected),
        (Some("OK"), Some("BYE")) => Ok(ReplyBoundary::Quit),
        (Some("OK"), Some("SCAN")) => {
            let count = count_field(tokens.nth(2), "scan response count", MAX_PAGE_REPLY)?;
            Ok(ReplyBoundary::Rows(count, "ROW "))
        }
        (Some("OK"), Some("FILES")) => {
            let count = count_field(tokens.next(), "file response count", MAX_FILE_REPLY)?;
            Ok(ReplyBoundary::Rows(count, "FILE "))
        }
        (Some("OK"), Some("RUNS")) => {
            let count = count_field(tokens.next(), "run response count", MAX_FILE_REPLY)?;
            Ok(ReplyBoundary::Rows(count, "RUN "))
        }
        (Some("OK"), Some("DIFF")) => {
            let count = count_field(tokens.next(), "diff response count", MAX_PAGE_REPLY * 3)?;
            Ok(ReplyBoundary::Rows(count, "DELTA "))
        }
        (Some("OK"), Some("EXPIRY")) => {
            let count = count_field(tokens.next(), "expiry response count", 256)?;
            Ok(ReplyBoundary::Rows(count, "BUCKET "))
        }
        (Some("OK"), Some("EXPIREFEED")) | (Some("OK"), Some("EXPIREPOLL")) => {
            let count = count_field(tokens.next(), "expiry event count", MAX_PAGE_REPLY)?;
            Ok(ReplyBoundary::Rows(count, "EVENT "))
        }
        (Some("OK"), Some(_)) => Ok(ReplyBoundary::One),
        _ => Err(Error::input("malformed server response header")),
    }
}

fn count_field(raw: Option<&str>, label: &str, limit: usize) -> Result<usize> {
    let Some(value) = raw else {
        return Err(Error::input(format!("{label} missing")));
    };
    let count: usize = value
        .parse()
        .map_err(|_| Error::input(format!("{label} is not numeric")))?;
    if count > limit {
        return Err(Error::limit(format!("{label} exceeds protocol limit")));
    }
    Ok(count)
}

fn peer_line<R: BufRead>(input: &mut R) -> Result<String> {
    match bounded_line(input, MAX_REPLY_LINE)
        .map_err(|error| Error::io("read response", Path::new("tcp"), error))?
    {
        Line::End => Err(Error::Unavailable("peer closed before completing reply".into())),
        Line::Text(text) => Ok(text),
        Line::Rejected(error) => Err(error),
    }
}

pub fn exchange<R: BufRead, W: Write>(
    address: SocketAddr,
    timeout: Duration,
    mut input: R,
    mut output: W,
) -> Result<CommandCounts> {
    if !address.ip().is_loopback() {
        return Err(Error::input("client address must be loopback"));
    }
    if timeout.is_zero() {
        return Err(Error::input("client timeout must be positive"));
    }
    let stream = TcpStream::connect_timeout(&address, timeout)
        .map_err(|error| Error::io("connect", Path::new("tcp"), error))?;
    stream
        .set_read_timeout(Some(timeout))
        .and_then(|()| stream.set_write_timeout(Some(timeout)))
        .map_err(|error| Error::io("set peer timeouts", Path::new("tcp"), error))?;
    let mut from_peer = BufReader::new(&stream);
    let mut to_peer = BufWriter::new(&stream);
    let mut counts = CommandCounts::default();
    loop {
        let request = match bounded_line(&mut input, MAX_REQUEST_BYTES)
            .map_err(|error| Error::io("read request", Path::new("stdin"), error))?
        {
            Line::End => return Ok(counts),
            Line::Text(line) => line,
            Line::Rejected(error) => return Err(error),
        };
        let text = request.trim_ascii();
        if text.is_empty() || text.starts_with('#') {
            continue;
        }
        writeln!(&mut to_peer, "{text}")
            .and_then(|()| to_peer.flush())
            .map_err(|error| Error::io("write request", Path::new("tcp"), error))?;
        let line = peer_line(&mut from_peer)?;
        let boundary = response_boundary(&line)?;
        writeln!(&mut output, "{line}")
            .map_err(|error| Error::io("write response", Path::new("stdout"), error))?;
        let mut finished = false;
        match boundary {
            ReplyBoundary::One => counts.accepted += 1,
            ReplyBoundary::Rejected => counts.rejected += 1,
            ReplyBoundary::Quit => {
                counts.accepted += 1;
                finished = true;
            }
            ReplyBoundary::Rows(count, prefix) => {
                for _ in 0..count {
                    let row = peer_line(&mut from_peer)?;
                    if !row.starts_with(prefix) {
                        return Err(Error::input(format!("multiline reply expected {prefix}entry")));
                    }
                    writeln!(&mut output, "{row}")
                        .map_err(|error| Error::io("write response row", Path::new("stdout"), error))?;
                }
                counts.accepted += 1;
            }
        }
        output
            .flush()
            .map_err(|error| Error::io("flush response", Path::new("stdout"), error))?;
        if finished {
            return Ok(counts);
        }
    }
}
