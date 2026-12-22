use std::fmt;

use model::MAX_PAYLOAD_LEN;

use crate::types::{EntityKind, TaskKind};

pub const FORMAT_VERSION: u8 = 4;

pub const MAX_ACCEPTS: usize = 255;

const KIND_ENTITY: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entity {
    pub kind: EntityKind,
    pub version: u64,
    pub live: bool,
    pub lifetime_ms: u64,
    pub accepts: Vec<TaskKind>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooLarge;

impl fmt::Display for TooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the message does not fit one mesh payload ({MAX_PAYLOAD_LEN} bytes) or lists more than {MAX_ACCEPTS} accepted kinds"
        )
    }
}

impl std::error::Error for TooLarge {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    Oversize,
    Truncated,
    TrailingBytes,
    UnknownVersion(u8),
    UnknownKind(u8),
    Invalid(&'static str),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::Oversize => write!(f, "longer than {MAX_PAYLOAD_LEN} bytes"),
            DecodeError::Truncated => f.write_str("truncated"),
            DecodeError::TrailingBytes => f.write_str("trailing bytes"),
            DecodeError::UnknownVersion(v) => write!(f, "unknown format version {v}"),
            DecodeError::UnknownKind(k) => write!(f, "unknown message kind {k}"),
            DecodeError::Invalid(field) => write!(f, "invalid {field}"),
        }
    }
}

impl std::error::Error for DecodeError {}

impl Entity {
    pub fn encode(&self) -> Result<Vec<u8>, TooLarge> {
        let mut w = Writer(vec![FORMAT_VERSION]);
        w.u8(KIND_ENTITY);
        w.u64(self.kind.as_raw());
        w.u64(self.version);
        w.u8(u8::from(self.live));
        w.u64(self.lifetime_ms);
        w.u8(u8::try_from(self.accepts.len()).map_err(|_| TooLarge)?);
        for kind in &self.accepts {
            w.u64(kind.as_raw());
        }
        w.bytes(&self.body)?;
        if w.0.len() > MAX_PAYLOAD_LEN {
            return Err(TooLarge);
        }
        Ok(w.0)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        if bytes.len() > MAX_PAYLOAD_LEN {
            return Err(DecodeError::Oversize);
        }
        let mut r = Reader(bytes);
        let version = r.u8()?;
        if version != FORMAT_VERSION {
            return Err(DecodeError::UnknownVersion(version));
        }
        let tag = r.u8()?;
        if tag != KIND_ENTITY {
            return Err(DecodeError::UnknownKind(tag));
        }
        let kind = EntityKind::from_raw(r.u64()?);
        let version = r.u64()?;
        let live = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(DecodeError::Invalid("live flag")),
        };
        let lifetime_ms = r.u64()?;
        let count = r.u8()?;
        let accepts = (0..count)
            .map(|_| r.u64().map(TaskKind::from_raw))
            .collect::<Result<Vec<_>, _>>()?;
        let body = r.bytes()?;
        if !r.0.is_empty() {
            return Err(DecodeError::TrailingBytes);
        }
        Ok(Self {
            kind,
            version,
            live,
            lifetime_ms,
            accepts,
            body,
        })
    }
}

struct Writer(Vec<u8>);

impl Writer {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }

    fn u16(&mut self, v: u16) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }

    fn bytes(&mut self, bytes: &[u8]) -> Result<(), TooLarge> {
        self.u16(u16::try_from(bytes.len()).map_err(|_| TooLarge)?);
        self.0.extend_from_slice(bytes);
        Ok(())
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let (head, tail) = self
            .0
            .split_first_chunk::<N>()
            .ok_or(DecodeError::Truncated)?;
        self.0 = tail;
        Ok(*head)
    }

    fn u8(&mut self) -> Result<u8, DecodeError> {
        self.array::<1>().map(u8::from_be_bytes)
    }

    fn u16(&mut self) -> Result<u16, DecodeError> {
        self.array().map(u16::from_be_bytes)
    }

    fn u64(&mut self) -> Result<u64, DecodeError> {
        self.array().map(u64::from_be_bytes)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let (head, tail) = self.0.split_at_checked(len).ok_or(DecodeError::Truncated)?;
        self.0 = tail;
        Ok(head)
    }

    fn bytes(&mut self) -> Result<Vec<u8>, DecodeError> {
        let len = self.u16()?;
        self.take(usize::from(len)).map(<[u8]>::to_vec)
    }
}
