use crate::ResponseToken;
use std::{
    fmt,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug, Clone, Default)]
pub struct ResponseScope(Arc<AtomicBool>);

impl ResponseScope {
    pub fn revoke(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn revoked(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
pub struct ReplyHandle {
    token: ResponseToken,
    deadline_ms: u64,
    identity: Arc<OnceLock<ResponseScope>>,
}

impl PartialEq for ReplyHandle {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.identity, &other.identity)
    }
}
impl Eq for ReplyHandle {}

impl ReplyHandle {
    #[must_use]
    pub fn token(&self) -> ResponseToken {
        self.token
    }
    #[must_use]
    pub fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }
    #[must_use]
    pub fn is_revoked(&self) -> bool {
        self.identity.get().is_some_and(ResponseScope::revoked)
    }

    pub fn attach(&mut self, scope: &ResponseScope) -> Result<(), ReplyError> {
        self.identity
            .set(scope.clone())
            .map_err(|_| ReplyError::Unavailable)
    }
}

#[derive(Debug)]
pub struct ReplyGrant(Arc<OnceLock<ResponseScope>>);

impl ReplyGrant {
    #[must_use]
    pub fn issue(token: ResponseToken, deadline_ms: u64) -> (Self, ReplyHandle) {
        let identity = Arc::new(OnceLock::new());
        (
            Self(identity.clone()),
            ReplyHandle {
                token,
                deadline_ms,
                identity,
            },
        )
    }
    #[must_use]
    pub fn issued(&self, handle: &ReplyHandle) -> bool {
        Arc::ptr_eq(&self.0, &handle.identity)
    }
    #[must_use]
    pub fn belongs_to(&self, scope: &ResponseScope) -> bool {
        self.0.get().is_some_and(|s| Arc::ptr_eq(&s.0, &scope.0))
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
