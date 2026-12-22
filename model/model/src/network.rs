use std::fmt;

use crate::CapacityError;

pub const MAX_NETWORK_NAME_LEN: usize = 15;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NetworkName {
    padded: [u8; MAX_NETWORK_NAME_LEN],
}

impl NetworkName {
    pub const DEFAULT: Self = Self {
        padded: *b"default\0\0\0\0\0\0\0\0",
    };

    pub fn new(name: &str) -> Result<Self, NetworkNameError> {
        let mut padded = [0; MAX_NETWORK_NAME_LEN];
        let room = padded
            .get_mut(..name.len())
            .filter(|room| !room.is_empty())
            .ok_or_else(|| {
                NetworkNameError::Length(CapacityError::out_of_range(
                    "network name",
                    name.len(),
                    1,
                    MAX_NETWORK_NAME_LEN,
                ))
            })?;
        if !name
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-'))
        {
            return Err(NetworkNameError::Character);
        }
        room.copy_from_slice(name.as_bytes());
        Ok(Self { padded })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.padded
            .split(|byte| *byte == 0)
            .next()
            .and_then(|name| std::str::from_utf8(name).ok())
            .unwrap_or_default()
    }
}

impl Default for NetworkName {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl fmt::Display for NetworkName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for NetworkName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NetworkName({self})")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetworkNameError {
    Length(CapacityError),
    Character,
}

impl fmt::Display for NetworkNameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Length(error) => error.fmt(f),
            Self::Character => f.write_str("a network name has only a-z, 0-9 and -"),
        }
    }
}

impl std::error::Error for NetworkNameError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Length(error) => Some(error),
            Self::Character => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cost(u16);

impl Cost {
    pub const DEFAULT: Self = Self(10);
    pub const MAX: Self = Self(1_000);

    pub fn new(raw: u16) -> Result<Self, CapacityError> {
        if raw == 0 || raw > Self::MAX.0 {
            return Err(CapacityError::out_of_range(
                "cost",
                usize::from(raw),
                1,
                usize::from(Self::MAX.0),
            ));
        }
        Ok(Self(raw))
    }

    #[must_use]
    pub const fn as_raw(self) -> u16 {
        self.0
    }
}

impl Default for Cost {
    fn default() -> Self {
        Self::DEFAULT
    }
}
