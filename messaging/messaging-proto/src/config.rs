use std::fmt;

use messaging_wire::Cost;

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
    /// How often a link of [`Config::link_profile`] sends a Hello, and how long a
    /// request for an LSA keeps another for the same origin from being sent toward
    /// the same peer (docs/adr/0030, P2). A link keeps the timing of its own
    /// [`LinkProfile`].
    pub hello_interval_ms: u64,
    /// How long a link of [`Config::link_profile`] may go without a frame from its
    /// peer, a Hello or any other, before it is closed.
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
    /// The ttl of the Data, Publish and LSA request frames this node originates: the
    /// most hops a frame crosses. A route is the path of least cost, which may have
    /// more hops than the shortest (docs/adr/0048), so this must be at least the hops
    /// of the longest least-cost path of the mesh, not only its diameter. Also the
    /// most hops, at [`Config::hop_decrement_ms`] each, an LSA is guaranteed to cross
    /// before it expires.
    pub default_ttl: u8,
    /// The most bytes the requests, responses and notifications waiting for one peer
    /// may add up to, as encoded frames. Every link to a peer they pass it on is
    /// ended (docs/adr/0026, S7; docs/adr/0048). Also the most bytes of frames that
    /// arrived from one peer and are held until what it sent earlier on another link
    /// has arrived: past it, the links they wait for are ended.
    pub link_message_bytes: usize,
    /// The most bytes the publishes waiting for one peer may add up to, as encoded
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
    /// The profile of a link of `cost` with this configuration's Hello and dead
    /// intervals, or [`ConfigError`] if they cannot work together.
    ///
    /// # Errors
    ///
    /// As [`LinkProfile::new`].
    pub fn link_profile(&self, cost: Cost) -> Result<LinkProfile, ConfigError> {
        LinkProfile::new(cost, self.hello_interval_ms, self.dead_interval_ms)
    }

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

/// What a link declares of itself (docs/adr/0048): its cost, the lower the better,
/// how often it sends a Hello and how long it may go without a frame from its peer
/// before it ends. A node takes one with each link in
/// [`Node::link_up`](crate::Node::link_up); every link keeps its own timing, and an
/// adjacency costs what its active link costs.
///
/// ```
/// use messaging_proto::LinkProfile;
/// use messaging_wire::Cost;
///
/// let radio = LinkProfile::new(Cost::of_rate(9_600), 5_000, 20_000)?;
/// assert_eq!(
///     (radio.cost().get(), radio.hello_interval_ms(), radio.dead_interval_ms()),
///     (16_384, 5_000, 20_000)
/// );
/// assert!(LinkProfile::new(Cost::MIN, 1_000, 1_000).is_err());
/// assert!(LinkProfile::new(Cost::MIN, 0, 1_000).is_err());
/// # Ok::<(), messaging_proto::ConfigError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkProfile {
    cost: Cost,
    hello_interval_ms: u64,
    dead_interval_ms: u64,
}

impl Default for LinkProfile {
    /// [`Cost::MIN`], and the Hello and dead intervals of [`Config::default`].
    fn default() -> Self {
        let config = Config::default();
        Self {
            cost: Cost::MIN,
            hello_interval_ms: config.hello_interval_ms,
            dead_interval_ms: config.dead_interval_ms,
        }
    }
}

impl LinkProfile {
    /// A profile of `cost`, a Hello every `hello_interval_ms` and an end after
    /// `dead_interval_ms` without a frame.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] if the Hello interval is not positive or the dead interval is
    /// not longer than it.
    pub fn new(
        cost: Cost,
        hello_interval_ms: u64,
        dead_interval_ms: u64,
    ) -> Result<Self, ConfigError> {
        if hello_interval_ms == 0 {
            return Err(ConfigError {
                reason: "hello_interval_ms must be positive",
            });
        }
        if dead_interval_ms <= hello_interval_ms {
            return Err(ConfigError {
                reason: "dead_interval_ms must exceed hello_interval_ms",
            });
        }
        Ok(Self {
            cost,
            hello_interval_ms,
            dead_interval_ms,
        })
    }

    /// What a link of this profile costs.
    #[must_use]
    pub const fn cost(self) -> Cost {
        self.cost
    }

    /// How often a link of this profile sends a Hello.
    #[must_use]
    pub const fn hello_interval_ms(self) -> u64 {
        self.hello_interval_ms
    }

    /// How long a link of this profile may go without a frame from its peer.
    #[must_use]
    pub const fn dead_interval_ms(self) -> u64 {
        self.dead_interval_ms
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
