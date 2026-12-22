use std::fmt;

pub const LINK_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
pub const LINK_PUBLISH_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    pub hello_interval_ms: u64,
    pub dead_interval_ms: u64,
    pub lsa_refresh_ms: u64,
    pub lsa_lifetime_ms: u32,
    pub hop_decrement_ms: u32,
    pub lsa_holddown_ms: u64,
    pub default_ttl: u8,
    pub link_message_bytes: usize,
    pub link_publish_bytes: usize,
    pub fast_contacts: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            hello_interval_ms: 1_000,
            dead_interval_ms: 4_000,
            lsa_refresh_ms: 30_000,
            lsa_lifetime_ms: 120_000,
            hop_decrement_ms: 100,
            lsa_holddown_ms: 1_000,
            default_ttl: 64,
            link_message_bytes: LINK_MESSAGE_BYTES,
            link_publish_bytes: LINK_PUBLISH_BYTES,
            fast_contacts: false,
        }
    }
}

impl Config {
    pub(crate) fn heartbeat_ms(&self) -> u64 {
        let base = self.hello_interval_ms;
        if self.fast_contacts {
            base.div_ceil(10).max(50).min(base)
        } else {
            base
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let checks = [
            (
                self.hello_interval_ms > 0,
                "hello_interval_ms must be positive",
            ),
            (
                self.dead_interval_ms > self.hello_interval_ms,
                "dead_interval_ms must exceed hello_interval_ms",
            ),
            (self.lsa_refresh_ms > 0, "lsa_refresh_ms must be positive"),
            (
                self.lsa_refresh_ms < u64::from(self.lsa_lifetime_ms),
                "lsa_refresh_ms must be shorter than lsa_lifetime_ms",
            ),
            (
                self.hop_decrement_ms > 0,
                "hop_decrement_ms must be positive",
            ),
            (self.default_ttl > 0, "default_ttl must be positive"),
            (
                self.link_message_bytes > 0,
                "link_message_bytes must be positive",
            ),
            (
                self.link_publish_bytes > 0,
                "link_publish_bytes must be positive",
            ),
            (
                self.lsa_holddown_ms < self.lsa_refresh_ms,
                "lsa_holddown_ms must be shorter than lsa_refresh_ms",
            ),
            (
                self.lsa_refresh_ms
                    .saturating_add(u64::from(self.default_ttl) * u64::from(self.hop_decrement_ms))
                    < u64::from(self.lsa_lifetime_ms),
                "lsa_refresh_ms + default_ttl * hop_decrement_ms must be shorter than lsa_lifetime_ms, \
                 or LSAs expire before a refresh crosses the network",
            ),
        ];
        match checks.into_iter().find(|(ok, _)| !ok) {
            Some((_, reason)) => Err(ConfigError { reason }),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    reason: &'static str,
}

impl ConfigError {
    #[must_use]
    pub fn reason(&self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid config: {}", self.reason)
    }
}

impl std::error::Error for ConfigError {}
