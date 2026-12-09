use crate::mvcc::MAX_KEY_BYTES;
use crate::{Error, Key, Result, Ticket, MAX_VALUE_BYTES};
use std::io::{self, Write};

const HEX: &[u8; 16] = b"0123456789abcdef";

fn nybble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn byte_pair(pair: &[u8]) -> Option<u8> {
    Some((nybble(*pair.first()?)? << 4) | nybble(*pair.get(1)?)?)
}

pub(super) fn key(input: &str) -> Result<Key> {
    Key::new(key_text(input)?)
}

pub(super) fn ticket(input: &str) -> Result<Ticket> {
    Ticket::new(key_text(input)?)
}

pub(super) fn key_text(input: &str) -> Result<String> {
    if input.len() > MAX_KEY_BYTES * 3 {
        return Err(Error::limit("escaped key is too long"));
    }
    let bytes = input.as_bytes();
    let mut output = Vec::with_capacity(bytes.len().min(MAX_KEY_BYTES));
    let mut position = 0;
    while position < bytes.len() {
        if output.len() == MAX_KEY_BYTES {
            return Err(Error::limit("decoded key is too long"));
        }
        let byte = bytes[position];
        if byte == b'%' {
            let decoded = byte_pair(&bytes[position + 1..])
                .ok_or_else(|| Error::input("invalid key escape"))?;
            output.push(decoded);
            position += 3;
        } else {
            output.push(byte);
            position += 1;
        }
    }
    String::from_utf8(output).map_err(|_| Error::input("escaped key is not UTF-8"))
}

pub(super) fn value(input: &str) -> Result<Vec<u8>> {
    if input == "-" {
        return Ok(Vec::new());
    }
    if input.len() > MAX_VALUE_BYTES * 2 {
        return Err(Error::limit("encoded value exceeds 1 MiB"));
    }
    if input.is_empty() || input.len() % 2 != 0 {
        return Err(Error::input("value must be pairs of hex digits or '-'"));
    }
    input
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| byte_pair(pair).ok_or_else(|| Error::input("value contains a non-hex digit")))
        .collect()
}

pub(super) fn escaped(input: &str) -> String {
    if input == "-" {
        return "%2d".to_owned();
    }
    let mut output = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'/' | b'~') {
            output.push(char::from(byte));
        } else {
            output.push('%');
            output.push(char::from(HEX[(byte >> 4) as usize]));
            output.push(char::from(HEX[(byte & 15) as usize]));
        }
    }
    output
}

pub(super) fn write_value<W: Write>(output: &mut W, bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() {
        return output.write_all(b"-");
    }
    let mut expanded = [0; 8192];
    for chunk in bytes.chunks(expanded.len() / 2) {
        for (index, byte) in chunk.iter().copied().enumerate() {
            expanded[index * 2] = HEX[(byte >> 4) as usize];
            expanded[index * 2 + 1] = HEX[(byte & 15) as usize];
        }
        output.write_all(&expanded[..chunk.len() * 2])?;
    }
    Ok(())
}
