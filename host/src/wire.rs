//! Type-tagged binary wire codec matching `platform/Wire.roc` (inspired by Joy).
//! Every value carries a 1-byte type tag so any Rust <-> Roc FFI schema drift
//! returns a pinpoint error (`WireError::Mismatch`) rather than silent corruption.

use std::fmt;

const TAG_U8: u8 = 1;
const TAG_U32: u8 = 3;
const TAG_U64: u8 = 4;
const TAG_BOOL: u8 = 7;
const TAG_BYTES: u8 = 8;
const TAG_STR: u8 = 9;

fn tag_name(t: u8) -> &'static str {
    match t {
        TAG_U8 => "u8",
        TAG_U32 => "u32",
        TAG_U64 => "u64",
        TAG_BOOL => "bool",
        TAG_BYTES => "bytes",
        TAG_STR => "str",
        _ => "unknown",
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum WireError {
    Ended,
    Mismatch {
        value: usize,
        wanted: &'static str,
        found: &'static str,
    },
    InvalidUtf8,
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WireError::Ended => write!(f, "wire payload ended unexpectedly"),
            WireError::Mismatch {
                value,
                wanted,
                found,
            } => write!(
                f,
                "wire type mismatch at value #{value}: expected {wanted}, found {found}"
            ),
            WireError::InvalidUtf8 => write!(f, "wire string contained invalid UTF-8"),
        }
    }
}

impl std::error::Error for WireError {}

pub struct WireWriter {
    buf: Vec<u8>,
}

impl WireWriter {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(128),
        }
    }

    pub fn u8(&mut self, v: u8) -> &mut Self {
        self.buf.push(TAG_U8);
        self.buf.push(v);
        self
    }

    #[allow(dead_code)]
    pub fn bool(&mut self, v: bool) -> &mut Self {
        self.buf.push(TAG_BOOL);
        self.buf.push(u8::from(v));
        self
    }

    #[allow(dead_code)]
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.push(TAG_U32);
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    #[allow(dead_code)]
    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.buf.push(TAG_U64);
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    #[allow(dead_code)]
    pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
        let len: u32 = b.len().try_into().expect("wire bytes exceed u32::MAX");
        self.buf.push(TAG_BYTES);
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.buf.extend_from_slice(b);
        self
    }

    pub fn str(&mut self, s: &str) -> &mut Self {
        let b = s.as_bytes();
        let len: u32 = b.len().try_into().expect("wire str exceeds u32::MAX");
        self.buf.push(TAG_STR);
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.buf.extend_from_slice(b);
        self
    }

    pub fn finish(self) -> Vec<u8> {
        self.buf
    }
}

pub struct WireReader<'a> {
    buf: &'a [u8],
    at: usize,
    read: usize,
}

impl<'a> WireReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self {
            buf,
            at: 0,
            read: 0,
        }
    }

    fn expect_tag(&mut self, wanted: u8) -> Result<(), WireError> {
        let found = *self.buf.get(self.at).ok_or(WireError::Ended)?;
        self.at += 1;
        self.read += 1;
        if found == wanted {
            Ok(())
        } else {
            Err(WireError::Mismatch {
                value: self.read,
                wanted: tag_name(wanted),
                found: tag_name(found),
            })
        }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        let end = self.at.checked_add(n).ok_or(WireError::Ended)?;
        if end > self.buf.len() {
            return Err(WireError::Ended);
        }
        let slice = &self.buf[self.at..end];
        self.at = end;
        Ok(slice)
    }

    pub fn u8(&mut self) -> Result<u8, WireError> {
        self.expect_tag(TAG_U8)?;
        Ok(self.take(1)?[0])
    }

    #[allow(dead_code)]
    pub fn bool(&mut self) -> Result<bool, WireError> {
        self.expect_tag(TAG_BOOL)?;
        Ok(self.take(1)?[0] != 0)
    }

    pub fn u32(&mut self) -> Result<u32, WireError> {
        self.expect_tag(TAG_U32)?;
        let bytes: [u8; 4] = self.take(4)?.try_into().unwrap();
        Ok(u32::from_le_bytes(bytes))
    }

    #[allow(dead_code)]
    pub fn u64(&mut self) -> Result<u64, WireError> {
        self.expect_tag(TAG_U64)?;
        let bytes: [u8; 8] = self.take(8)?.try_into().unwrap();
        Ok(u64::from_le_bytes(bytes))
    }

    #[allow(dead_code)]
    pub fn bytes(&mut self) -> Result<&'a [u8], WireError> {
        self.expect_tag(TAG_BYTES)?;
        let len_bytes: [u8; 4] = self.take(4)?.try_into().unwrap();
        let len = u32::from_le_bytes(len_bytes) as usize;
        self.take(len)
    }

    pub fn str(&mut self) -> Result<String, WireError> {
        self.expect_tag(TAG_STR)?;
        let len_bytes: [u8; 4] = self.take(4)?.try_into().unwrap();
        let len = u32::from_le_bytes(len_bytes) as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| WireError::InvalidUtf8)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_roundtrip_and_mismatch_diagnostics() {
        let mut w = WireWriter::new();
        w.u8(2).u32(987_654).bool(true).str("<div id=\"x\">ok</div>");
        let bytes = w.finish();

        let mut r = WireReader::new(&bytes);
        assert_eq!(r.u8().unwrap(), 2);
        assert_eq!(r.u32().unwrap(), 987_654);
        assert!(r.bool().unwrap());
        assert_eq!(r.str().unwrap(), "<div id=\"x\">ok</div>");
        assert_eq!(r.u8(), Err(WireError::Ended));

        let mut r_bad = WireReader::new(&bytes);
        assert_eq!(
            r_bad.str(),
            Err(WireError::Mismatch {
                value: 1,
                wanted: "str",
                found: "u8"
            })
        );
    }
}
