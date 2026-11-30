use std::fmt;

/// The default of [`Config::link_message_bytes`]: 4 MiB (docs/adr/0026, S7).
pub const LINK_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
/// The default of [`Config::link_publish_bytes`]: 1 MiB (docs/adr/0026, S8).
pub const LINK_PUBLISH_BYTES: usize = 1024 * 1024;

/// Protocol timing and relay parameters.
///
/// ```
/// use messaging_proto::Config;
///
/// let fast = Config { hello_interval_ms: 100, dead_interval_ms: 400, ..Config::default() };
/// assert!(fast.validate().is_ok());
///
/// let broken = Config { lsa_refresh_ms: 200_000, ..Config::default() };
/// assert!(broken.validate().is_err());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// How often each link sends a Hello.
    pub hello_interval_ms: u64,
    /// How long a link may go without a frame from its peer, a Hello or any other,
    /// before it is closed and its adjacency is down.
    pub dead_interval_ms: u64,
    /// How often a node re-originates its LSA even if nothing changed.
    pub lsa_refresh_ms: u64,
    /// The lifetime a freshly originated LSA carries.
    pub lsa_lifetime_ms: u32,
    /// Subtracted from an LSA's remaining lifetime on every hop.
    pub hop_decrement_ms: u32,
    /// The shortest time between two LSA originations caused by adjacency changes.
    /// Changes inside this window are coalesced into one origination at its end, so
    /// many links coming up together do not flood one LSA each.
    pub lsa_holddown_ms: u64,
    /// The ttl of Data frames this node originates. Also the largest network diameter,
    /// in hops, that LSAs are guaranteed to reach before expiring.
    pub default_ttl: u8,
    /// The most bytes the requests, responses and notifications waiting for one link
    /// may add up to, as encoded frames. A link they pass it on is ended
    /// (docs/adr/0026, S7).
    pub link_message_bytes: usize,
    /// The most bytes the publishes waiting for one link may add up to, as encoded
    /// frames. To hold one more, the publish that waited longest is dropped
    /// (docs/adr/0026, S8).
    pub link_publish_bytes: usize,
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
        }
    }
}

impl Config {
    /// Checks that the parameters can work together.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] naming the first violated constraint: intervals must be
    /// positive, the limits of a link positive, the dead interval longer than the Hello interval, the hold-down shorter
    /// than the refresh interval, and the refresh
    /// interval shorter than the LSA lifetime, with room for an LSA to cross
    /// `default_ttl` hops of `hop_decrement_ms` each before the next refresh arrives.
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

/// A [`Config`] whose parameters cannot work together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    reason: &'static str,
}

impl ConfigError {
    /// The violated constraint.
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
