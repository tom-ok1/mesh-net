use crate::ResponseToken;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResponseScope(u64);

impl ResponseScope {
    #[must_use]
    pub fn from_raw(raw: u64) -> Self {
        Self(raw)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct ReplyHandle {
    token: ResponseToken,
    deadline_ms: u64,
}

impl ReplyHandle {
    #[must_use]
    pub fn new(token: ResponseToken, deadline_ms: u64) -> Self {
        Self { token, deadline_ms }
    }
    #[must_use]
    pub fn token(&self) -> ResponseToken {
        self.token
    }
    #[must_use]
    pub fn into_token(self) -> ResponseToken {
        self.token
    }
    #[must_use]
    pub fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyError {
    Expired,
    Unavailable,
    PayloadTooLarge,
}

impl fmt::Display for ReplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Expired => "request expired",
            Self::Unavailable => "reply unavailable",
            Self::PayloadTooLarge => "reply payload too large",
        })
    }
}

impl std::error::Error for ReplyError {}
