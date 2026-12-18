use crate::ResponseToken;
use std::{fmt, sync::Arc};

#[derive(Debug)]
pub struct ReplyHandle {
    token: ResponseToken,
    identity: Arc<()>,
}

impl ReplyHandle {
    #[must_use]
    pub fn token(&self) -> ResponseToken {
        self.token
    }
}

#[derive(Debug)]
pub struct ReplyGrant {
    scope: u64,
    identity: Arc<()>,
}

impl ReplyGrant {
    #[must_use]
    pub fn issue(token: ResponseToken, scope: u64) -> (Self, ReplyHandle) {
        let identity = Arc::new(());
        (
            Self {
                scope,
                identity: Arc::clone(&identity),
            },
            ReplyHandle { token, identity },
        )
    }

    #[must_use]
    pub fn permits(&self, handle: &ReplyHandle) -> bool {
        Arc::ptr_eq(&self.identity, &handle.identity)
    }

    #[must_use]
    pub fn scope(&self) -> u64 {
        self.scope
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
