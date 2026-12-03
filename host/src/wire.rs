//! Type-tagged binary wire codec matching `platform/Wire.roc`.
//! Every value carries a 1-byte type tag so any Rust <-> Roc FFI schema drift
//! returns a pinpoint error (`WireError::Mismatch`) rather than silent corruption.

use thiserror::Error;

#[repr(u8)]
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum WireTag {
    U8 = 1,
    U32 = 3,
    U64 = 4,
    Bool = 7,
    Bytes = 8,
    Str = 9,
}

impl WireTag {
    const fn name(self) -> &'static str {
        match self {
            Self::U8 => "u8",
            Self::U32 => "u32",
            Self::U64 => "u64",
            Self::Bool => "bool",
            Self::Bytes => "bytes",
            Self::Str => "str",
        }
    }

    const fn name_from_byte(raw: u8) -> &'static str {
        match raw {
            1 => Self::U8.name(),
            3 => Self::U32.name(),
            4 => Self::U64.name(),
            7 => Self::Bool.name(),
            8 => Self::Bytes.name(),
            9 => Self::Str.name(),
            _ => "unknown",
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum WireError {
    #[error("wire payload ended unexpectedly")]
    Ended,
    #[error("wire type mismatch at value #{value}: expected {wanted}, found {found}")]
    Mismatch {
        value: usize,
        wanted: &'static str,
        found: &'static str,
    },
    #[error("wire string contained invalid UTF-8")]
    InvalidUtf8,
}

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
        self.buf.push(WireTag::U8 as u8);
        self.buf.push(v);
        self
    }

    #[allow(dead_code)]
    pub fn bool(&mut self, v: bool) -> &mut Self {
        self.buf.push(WireTag::Bool as u8);
        self.buf.push(u8::from(v));
        self
    }

    #[allow(dead_code)]
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.push(WireTag::U32 as u8);
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    #[allow(dead_code)]
    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.buf.push(WireTag::U64 as u8);
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }

    #[allow(dead_code)]
    pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
        let len: u32 = b.len().try_into().expect("wire bytes exceed u32::MAX");
        self.buf.push(WireTag::Bytes as u8);
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.buf.extend_from_slice(b);
        self
    }

    pub fn str(&mut self, s: &str) -> &mut Self {
        let b = s.as_bytes();
        let len: u32 = b.len().try_into().expect("wire str exceeds u32::MAX");
        self.buf.push(WireTag::Str as u8);
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.buf.extend_from_slice(b);
        self
    }

    pub fn finish(self) -> Vec<u8> {
        self.buf
    }
}

/// Zero-copy slice-splitting reader over a tagged binary wire payload.
pub struct WireReader<'a> {
    rest: &'a [u8],
    read: usize,
}

impl<'a> WireReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { rest: buf, read: 0 }
    }

    fn take_byte(&mut self) -> Result<u8, WireError> {
        let (&first, tail) = self.rest.split_first().ok_or(WireError::Ended)?;
        self.rest = tail;
        Ok(first)
    }

    fn take_chunk<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let (&chunk, tail) = self.rest.split_first_chunk::<N>().ok_or(WireError::Ended)?;
        self.rest = tail;
        Ok(chunk)
    }

    fn take_slice(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        let (head, tail) = self.rest.split_at_checked(n).ok_or(WireError::Ended)?;
        self.rest = tail;
        Ok(head)
    }

    fn expect_tag(&mut self, wanted: WireTag) -> Result<(), WireError> {
        let found = self.take_byte()?;
        self.read += 1;
        if found == wanted as u8 {
            Ok(())
        } else {
            Err(WireError::Mismatch {
                value: self.read,
                wanted: wanted.name(),
                found: WireTag::name_from_byte(found),
            })
        }
    }

    pub fn u8(&mut self) -> Result<u8, WireError> {
        self.expect_tag(WireTag::U8)?;
        self.take_byte()
    }

    #[allow(dead_code)]
    pub fn bool(&mut self) -> Result<bool, WireError> {
        self.expect_tag(WireTag::Bool)?;
        Ok(self.take_byte()? != 0)
    }

    pub fn u32(&mut self) -> Result<u32, WireError> {
        self.expect_tag(WireTag::U32)?;
        Ok(u32::from_le_bytes(self.take_chunk::<4>()?))
    }

    #[allow(dead_code)]
    pub fn u64(&mut self) -> Result<u64, WireError> {
        self.expect_tag(WireTag::U64)?;
        Ok(u64::from_le_bytes(self.take_chunk::<8>()?))
    }

    #[allow(dead_code)]
    pub fn bytes(&mut self) -> Result<&'a [u8], WireError> {
        self.expect_tag(WireTag::Bytes)?;
        let len = u32::from_le_bytes(self.take_chunk::<4>()?) as usize;
        self.take_slice(len)
    }

    pub fn str(&mut self) -> Result<String, WireError> {
        self.expect_tag(WireTag::Str)?;
        let len = u32::from_le_bytes(self.take_chunk::<4>()?) as usize;
        let bytes = self.take_slice(len)?;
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
        w.u8(2)
            .u32(987_654)
            .u64(123_456_789_012)
            .bool(true)
            .bytes(&[0xDE, 0xAD])
            .str("<div id=\"x\">ok</div>");
        let bytes = w.finish();

        let mut r = WireReader::new(&bytes);
        assert_eq!(r.u8().unwrap(), 2);
        assert_eq!(r.u32().unwrap(), 987_654);
        assert_eq!(r.u64().unwrap(), 123_456_789_012);
        assert!(r.bool().unwrap());
        assert_eq!(r.bytes().unwrap(), &[0xDE, 0xAD]);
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
