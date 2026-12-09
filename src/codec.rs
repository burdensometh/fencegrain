use crate::{Error, Result};
use std::io::{self, Read};
use std::path::Path;

pub(crate) const HEADER_LEN: usize = 20;
const TRAILER_LEN: usize = 4;
const CRC_TABLE: [u32; 256] = crc_table();

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut entry = index as u32;
        let mut bit = 0;
        while bit < 8 {
            let carry = entry & 1;
            entry >>= 1;
            if carry != 0 {
                entry ^= 0xedb8_8320;
            }
            bit += 1;
        }
        table[index] = entry;
        index += 1;
    }
    table
}

pub(crate) struct Checksum(u32);

impl Checksum {
    pub(crate) fn new() -> Self {
        Self(u32::MAX)
    }

    pub(crate) fn update(&mut self, bytes: &[u8]) {
        for byte in bytes {
            let index = ((self.0 ^ u32::from(*byte)) & 0xff) as usize;
            self.0 = (self.0 >> 8) ^ CRC_TABLE[index];
        }
    }

    pub(crate) fn finish(self) -> u32 {
        !self.0
    }
}

fn checksum(bytes: &[u8]) -> u32 {
    let mut checksum = Checksum::new();
    checksum.update(bytes);
    checksum.finish()
}

pub(crate) fn read_some<R: Read>(reader: &mut R, bytes: &mut [u8]) -> io::Result<usize> {
    let mut received = 0;
    while received < bytes.len() {
        match reader.read(&mut bytes[received..]) {
            Ok(0) => break,
            Ok(count) => received += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(received)
}

pub(crate) struct Encoder {
    buffer: Vec<u8>,
}

impl Encoder {
    pub(crate) fn new() -> Self {
        Self { buffer: Vec::new() }
    }

    pub(crate) fn u8(&mut self, value: u8) {
        self.buffer.push(value);
    }

    pub(crate) fn u32(&mut self, value: u32) {
        self.raw(&value.to_le_bytes());
    }

    pub(crate) fn u64(&mut self, value: u64) {
        self.raw(&value.to_le_bytes());
    }

    pub(crate) fn raw(&mut self, value: &[u8]) {
        self.buffer.extend_from_slice(value);
    }

    pub(crate) fn blob(&mut self, value: &[u8]) -> Result<()> {
        let size = u32::try_from(value.len()).map_err(|_| Error::limit("encoded field too large"))?;
        self.u32(size);
        self.raw(value);
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<u8> {
        self.buffer
    }
}

pub(crate) struct Decoder<'a> {
    payload: &'a [u8],
    path: &'a Path,
    offset: u64,
    cursor: usize,
}

impl<'a> Decoder<'a> {
    pub(crate) fn new(payload: &'a [u8], path: &'a Path, offset: u64) -> Self {
        Self {
            payload,
            path,
            offset,
            cursor: 0,
        }
    }

    pub(crate) fn error(&self, detail: impl Into<String>) -> Error {
        Error::corrupt(self.path, self.offset.saturating_add(self.cursor as u64), detail)
    }

    pub(crate) fn remaining(&self) -> usize {
        self.payload.len() - self.cursor
    }

    pub(crate) fn raw(&mut self, size: usize) -> Result<&'a [u8]> {
        let end = self
            .cursor
            .checked_add(size)
            .ok_or_else(|| self.error("encoded field length overflow"))?;
        let bytes = self
            .payload
            .get(self.cursor..end)
            .ok_or_else(|| self.error("encoded field extends past record"))?;
        self.cursor = end;
        Ok(bytes)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.raw(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        let raw = self.raw(4)?;
        Ok(u32::from_le_bytes(raw.try_into().expect("four bytes")))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        let raw = self.raw(8)?;
        Ok(u64::from_le_bytes(raw.try_into().expect("eight bytes")))
    }

    pub(crate) fn count(&mut self, maximum: usize, field: &str) -> Result<usize> {
        let size = self.u32()? as usize;
        if size > maximum {
            return Err(self.error(format!("{field} exceeds {maximum}")));
        }
        Ok(size)
    }

    pub(crate) fn blob(&mut self, maximum: usize, field: &str) -> Result<&'a [u8]> {
        let size = self.count(maximum, field)?;
        self.raw(size)
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.cursor == self.payload.len() {
            return Ok(());
        }
        Err(self.error("trailing bytes in encoded record"))
    }
}

pub(crate) struct Frame {
    pub(crate) tag: u32,
    pub(crate) payload: Vec<u8>,
    pub(crate) offset: u64,
}

pub(crate) enum FrameRead {
    End,
    Partial,
    Full(Frame),
}

#[derive(Clone, Copy)]
pub(crate) struct Framing {
    magic: [u8; 8],
    max_payload: usize,
}

impl Framing {
    pub(crate) const fn new(magic: [u8; 8], max_payload: usize) -> Self {
        Self { magic, max_payload }
    }

    pub(crate) fn encode(self, tag: u32, payload: &[u8]) -> Result<Vec<u8>> {
        if payload.len() > self.max_payload {
            return Err(Error::limit("frame payload exceeds format limit"));
        }
        let length = u32::try_from(payload.len()).map_err(|_| Error::limit("frame too large"))?;
        let mut bytes = Vec::with_capacity(HEADER_LEN + payload.len() + TRAILER_LEN);
        bytes.extend_from_slice(&self.magic);
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes.extend_from_slice(&tag.to_le_bytes());
        let header_crc = checksum(&bytes);
        bytes.extend_from_slice(&header_crc.to_le_bytes());
        bytes.extend_from_slice(payload);
        let payload_crc = checksum(payload);
        bytes.extend_from_slice(&payload_crc.to_le_bytes());
        Ok(bytes)
    }

    pub(crate) fn read<R: Read>(
        self,
        reader: &mut R,
        path: &Path,
        offset: &mut u64,
    ) -> Result<FrameRead> {
        let start = *offset;
        let mut header = [0; HEADER_LEN];
        let header_size =
            read_some(reader, &mut header).map_err(|error| Error::io("read header", path, error))?;
        if header_size == 0 {
            return Ok(FrameRead::End);
        }
        let magic_size = self.magic.len().min(header_size);
        if header[..magic_size] != self.magic[..magic_size] {
            return Err(Error::corrupt(path, start, "frame magic mismatch"));
        }
        if header_size < HEADER_LEN {
            return Ok(FrameRead::Partial);
        }
        let stored_header_crc = u32::from_le_bytes(header[16..20].try_into().expect("fixed header"));
        if checksum(&header[..16]) != stored_header_crc {
            return Err(Error::corrupt(path, start, "header checksum mismatch"));
        }
        let size = u32::from_le_bytes(header[8..12].try_into().expect("fixed header")) as usize;
        if size > self.max_payload {
            return Err(Error::corrupt(path, start, "frame exceeds format limit"));
        }
        let tag = u32::from_le_bytes(header[12..16].try_into().expect("fixed header"));
        let mut payload = vec![0; size];
        let payload_size =
            read_some(reader, &mut payload).map_err(|error| Error::io("read payload", path, error))?;
        if payload_size < size {
            return Ok(FrameRead::Partial);
        }
        let mut trailer = [0; TRAILER_LEN];
        let trailer_size =
            read_some(reader, &mut trailer).map_err(|error| Error::io("read trailer", path, error))?;
        if trailer_size < TRAILER_LEN {
            return Ok(FrameRead::Partial);
        }
        if checksum(&payload) != u32::from_le_bytes(trailer) {
            return Err(Error::corrupt(path, start, "payload checksum mismatch"));
        }
        *offset = start
            .checked_add((HEADER_LEN + size + TRAILER_LEN) as u64)
            .ok_or_else(|| Error::corrupt(path, start, "frame offset overflow"))?;
        Ok(FrameRead::Full(Frame {
            tag,
            payload,
            offset: start + HEADER_LEN as u64,
        }))
    }
}
