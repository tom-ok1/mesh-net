//! A running mesh node, built from its configuration: the embeddable composition of
//! docs/adr/0005-flooding-and-application-contract.md, whose `publish` reaches the
//! nodes that subscribe to its topic (docs/adr/0013-publish-to-subscribers.md).
//!
//! This is the only crate that names a concrete link (QUIC) and beacon (IPv6
//! link-local multicast, docs/adr/0007).
//! A process embeds it: it owns the started node, a `Box<dyn` [`Messaging`]`>`, calls
//! it, and awaits [`Messaging::next`] in its own loop
//! (docs/adr/0017-owned-messaging-node.md, docs/adr/0022-model-layer.md).
//! Besides publishing, a node sends requests, which it retries until they are
//! answered or reach their deadline, notifications and responses, and orders what
//! arrives on the channels it opened (docs/adr/0021). Each start of a node is a new
//! run, so its peers see it restarted. coordination-node is such an embedder.
//!
//! [`start`] builds a node over QUIC. [`start_with`] and [`start_with_static`] build
//! the same node over raw channels the embedder supplies (docs/adr/0009): the embedder
//! moves bytes, and the node authenticates and encrypts every link itself with the
//! same TLS 1.3 as over QUIC, so the embedder never handles keys. Each is the short
//! form of a [`Builder`] with one bearer; a [`Builder`] gives a node several, each
//! with raw channels, static addresses and a beacon of its own (docs/adr/0048).
//!
//! A node joins one mesh: it is given the mesh's id, the public key of the mesh's
//! issuer and the member records the issuer signed, its own among them
//! (docs/adr/0044). It is the member whose record holds its key.
//!
//! ```no_run
//! use messaging_node::{Issuer, MeshId, NodeConfig, NodeId, Topic, public_key};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let issuer = Issuer::from_seed([9; 32]);
//! let mesh = MeshId::from_bytes([1; 16]);
//! let (seed, peer) = ([7; 32], [8; 32]);
//! let members = vec![
//!     issuer.issue(mesh, NodeId::from_raw(1), public_key(seed), 1)?,
//!     issuer.issue(mesh, NodeId::from_raw(2), public_key(peer), 1)?,
//! ];
//! let config = NodeConfig::new(seed, "[::]:7300".parse()?, mesh, issuer.public_key(), members);
//! let mut node = messaging_node::start(config)?.node;
//! node.subscribe("drone**".parse()?)?;
//! node.publish(Topic::new(b"drone-a".to_vec())?, b"hello".to_vec())?;
//! let event = node.next().await?;
//! # drop(event);
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::net::SocketAddr;

use messaging_identity::{Membership, NodeKey};
use messaging_link::{Beacon, Bearer, NoBeacon, TransportBearer};
use messaging_link_quinn::{BeaconConfig, LinkLocalBeacon, QuinnConfig, QuinnTransport};
use messaging_link_tls::Secured;
use messaging_proto::{Discovery as NeighbourDiscovery, Node, Run, Time};
use messaging_runtime::{LinkRuntime, random_run, wall_clock_ms};

pub use messaging_identity::{Issuer, MembershipError, NotAMemberError, public_key};
pub use messaging_link::{
    Beacon as LinkBeacon, BeaconEvent, Interface, LinkError, LinkErrorKind, LinkProfile,
    LinkReceiver, LinkSender, MAX_MESSAGE_LEN, RawTransport,
};
pub use messaging_link_quinn::{
    DEFAULT_PORT as DEFAULT_BEACON_PORT, DEFAULT_SEND_WINDOW, InterfaceSelection,
};
pub use messaging_proto::{
    Config, DiscoveryConfig, MAX_OPEN_CHANNELS, MAX_PENDING_BYTES, MAX_PENDING_REQUESTS,
};
pub use messaging_runtime::{Notice, Notices, RuntimeConfig};
pub use messaging_wire::{HexError, MemberRecord, MeshId, RecordTextError};
pub use model::{
    ChannelId, Cost, Counters, Event, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Messaging,
    NextEvent, NodeId, PathCost, Pattern, RequestError, RequestId, ResponseToken, RuntimeError,
    Status, Topic,
};

/// How a node finds its neighbours besides the static `dial` list.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Discovery {
    /// Only static dials and inbound links.
    Off,
    /// Announce on, and listen to, the IPv6 link-local group on `interfaces`, on UDP
    /// port `port` (docs/adr/0007).
    LinkLocal {
        /// The interfaces to discover on.
        interfaces: InterfaceSelection,
        /// The UDP port of the announcement group; [`DEFAULT_BEACON_PORT`] by default.
        port: u16,
    },
}

/// Everything needed to start a node. Build it with [`NodeConfig::new`] and adjust
/// the public fields.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NodeConfig {
    /// The 32-byte Ed25519 secret seed of this node's key.
    pub seed: [u8; 32],
    /// The QUIC listen address, normally `[::]:port` (dual-stack). With discovery, its
    /// port is announced with each interface's link-local address.
    pub listen: SocketAddr,
    /// The mesh this node joins (docs/adr/0044).
    pub mesh: MeshId,
    /// The public key of the mesh's issuer, which signs every member record.
    pub issuer: [u8; 32],
    /// The member records of the mesh, this node's own among them. For one node the
    /// record of the highest revision counts.
    pub members: Vec<MemberRecord>,
    /// Addresses to keep a link to regardless of discovery.
    pub dial: Vec<SocketAddr>,
    /// Neighbour discovery; every non-loopback interface on [`DEFAULT_BEACON_PORT`]
    /// by default.
    pub discovery: Discovery,
    /// Discovery timing and the neighbour limit (10 by default).
    pub neighbours: DiscoveryConfig,
    /// Protocol timing.
    pub protocol: Config,
    /// Runtime tuning.
    pub runtime: RuntimeConfig,
    /// The most bytes each QUIC link may hold unacknowledged, [`DEFAULT_SEND_WINDOW`]
    /// by default (docs/adr/0026, L17); below it a link holds what its congestion
    /// window follows (docs/adr/0039). A small value bounds how stale a message can get
    /// inside a link, and costs throughput on a fast path with a long delay.
    pub link_send_window: u64,
}

impl NodeConfig {
    /// A node with the given key and listen address, a member of `mesh` by the
    /// records `members` that `issuer` signed, discovering on every non-loopback
    /// interface with default timing and no static dials.
    #[must_use]
    pub fn new(
        seed: [u8; 32],
        listen: SocketAddr,
        mesh: MeshId,
        issuer: [u8; 32],
        members: Vec<MemberRecord>,
    ) -> Self {
        Self {
            seed,
            listen,
            mesh,
            issuer,
            members,
            dial: Vec::new(),
            discovery: Discovery::LinkLocal {
                interfaces: InterfaceSelection::All,
                port: DEFAULT_BEACON_PORT,
            },
            neighbours: DiscoveryConfig::default(),
            protocol: Config::default(),
            runtime: RuntimeConfig::default(),
            link_send_window: DEFAULT_SEND_WINDOW,
        }
    }
}

/// A started node: own `node`, call it, and await [`Messaging::next`] for as long as
/// it should run.
#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    /// This node's id.
    pub node_id: NodeId,
    /// The address the QUIC listener is bound to (useful with port 0).
    pub local_addr: SocketAddr,
    /// The node, whatever its link.
    pub node: Box<dyn Messaging>,
    /// Things the node reports about itself, such as a link refused at the neighbour
    /// limit.
    pub notices: Notices,
}

/// Why [`start`] failed: a bad key or configuration, or a socket that could not be bound.
#[derive(Debug)]
pub struct StartError {
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl StartError {
    fn new(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self {
            source: source.into(),
        }
    }
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "could not start the mesh node: {}", self.source)
    }
}

impl std::error::Error for StartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Builds the node: binds the QUIC listener, opens the announcement socket if
/// discovery is on, and reads the wall clock once for the start time that both publish
/// seqs and announcement seqs count from (ADR 0004, ADR 0005). Must be called inside a
/// tokio runtime; nothing is sent until [`Messaging::next`] is awaited, and
/// interfaces are joined from then on.
///
/// # Errors
///
/// Returns [`StartError`] if a member record cannot be held ([`MembershipError`]),
/// no record holds this node's key ([`NotAMemberError`]), the configuration is
/// invalid, or a socket cannot be bound.
pub fn start(config: NodeConfig) -> Result<Started, StartError> {
    let quic = QuicBearer {
        listen: config.listen,
        dial: config.dial,
        discovery: config.discovery,
        send_window: config.link_send_window,
    };
    let mut link = LinkConfig::new(config.seed, config.mesh, config.issuer, config.members);
    link.neighbours = config.neighbours;
    link.protocol = config.protocol;
    link.runtime = config.runtime;
    let node = Builder::new(link)?.quic(quic)?.start()?;
    let local_addr = node
        .local_addrs
        .first()
        .copied()
        .ok_or_else(|| StartError::new("the QUIC bearer reported no address"))?;
    Ok(Started {
        node_id: node.node_id,
        local_addr,
        node: node.node,
        notices: node.notices,
    })
}

/// A QUIC bearer for a [`Builder`]: a listener on `listen`, links kept to `dial`, and
/// neighbours found as `discovery` says, over IPv6 link-local announcements
/// (docs/adr/0007). Build it with [`QuicBearer::new`] and adjust the public fields.
///
/// ```
/// use messaging_node::{Discovery, QuicBearer};
///
/// let mut quic = QuicBearer::new("127.0.0.1:0".parse()?);
/// quic.discovery = Discovery::Off;
/// assert!(quic.dial.is_empty());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct QuicBearer {
    /// The QUIC listen address, normally `[::]:port` (dual-stack). With discovery, its
    /// port is announced with each interface's link-local address.
    pub listen: SocketAddr,
    /// Addresses to keep a link to regardless of discovery.
    pub dial: Vec<SocketAddr>,
    /// Neighbour discovery on this bearer; every non-loopback interface on
    /// [`DEFAULT_BEACON_PORT`] by default.
    pub discovery: Discovery,
    /// The most bytes each QUIC link may hold unacknowledged, [`DEFAULT_SEND_WINDOW`]
    /// by default (docs/adr/0026, L17; docs/adr/0039).
    pub send_window: u64,
}

impl QuicBearer {
    /// A bearer listening on `listen`, discovering on every non-loopback interface,
    /// with no static dials.
    #[must_use]
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            dial: Vec::new(),
            discovery: Discovery::LinkLocal {
                interfaces: InterfaceSelection::All,
                port: DEFAULT_BEACON_PORT,
            },
            send_window: DEFAULT_SEND_WINDOW,
        }
    }
}

/// Everything a node over raw channels needs besides its bearers: its key, its mesh
/// and its tuning. Build it with [`LinkConfig::new`] and adjust the public fields;
/// each bearer brings its own static addresses.
///
/// ```
/// use messaging_node::{Issuer, LinkConfig, MeshId, NodeId, public_key};
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let mesh = MeshId::from_bytes([1; 16]);
/// let me = issuer.issue(mesh, NodeId::from_raw(1), public_key([7; 32]), 1)?;
/// let config = LinkConfig::new([7; 32], mesh, issuer.public_key(), vec![me]);
/// assert_eq!(config.protocol, messaging_node::Config::default());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LinkConfig {
    /// The 32-byte Ed25519 secret seed of this node's key. Only the node uses it; the
    /// raw channels never see it.
    pub seed: [u8; 32],
    /// The mesh this node joins (docs/adr/0044).
    pub mesh: MeshId,
    /// The public key of the mesh's issuer, which signs every member record.
    pub issuer: [u8; 32],
    /// The member records of the mesh, this node's own among them. For one node the
    /// record of the highest revision counts.
    pub members: Vec<MemberRecord>,
    /// Discovery timing and the neighbour limit (10 by default). Unused by a node none
    /// of whose bearers has a beacon.
    pub neighbours: DiscoveryConfig,
    /// Protocol timing.
    pub protocol: Config,
    /// Runtime tuning.
    pub runtime: RuntimeConfig,
}

impl LinkConfig {
    /// A node with the given key, a member of `mesh` by the records `members` that
    /// `issuer` signed, with default timing.
    #[must_use]
    pub fn new(seed: [u8; 32], mesh: MeshId, issuer: [u8; 32], members: Vec<MemberRecord>) -> Self {
        Self {
            seed,
            mesh,
            issuer,
            members,
            neighbours: DiscoveryConfig::default(),
            protocol: Config::default(),
            runtime: RuntimeConfig::default(),
        }
    }
}

/// A node started by a [`Builder`], [`start_with`] or [`start_with_static`]: like
/// [`Started`], with the address of each QUIC bearer it has.
#[derive(Debug)]
#[non_exhaustive]
pub struct StartedWith {
    /// This node's id.
    pub node_id: NodeId,
    /// The address each QUIC bearer of [`Builder::quic`] is bound to, in the order
    /// they were added (useful with port 0); empty for a node without one.
    pub local_addrs: Vec<SocketAddr>,
    /// The node, whatever its links.
    pub node: Box<dyn Messaging>,
    /// Things the node reports about itself.
    pub notices: Notices,
}

/// Builds a node over one or more bearers of raw channels the embedder supplies
/// (docs/adr/0009, docs/adr/0048). Each bearer is a [`RawTransport`], the static
/// addresses of its own kind to keep a link to, and, if it is to find neighbours, a
/// beacon of the same kind. Every channel is secured by a TLS 1.3 session with this
/// node's key before it becomes a link, so the embedder never handles keys.
///
/// A builder also takes QUIC bearers, [`Builder::quic`], which it binds itself.
///
/// Links to one peer over several bearers are one adjacency: the peer is a neighbour
/// while any of them is up, and nothing sent to it arrives twice (docs/adr/0019, L12).
/// Of its two-way links the one of least cost carries the traffic, and when it ends
/// the next carries what still waits (docs/adr/0048). A bearer's links cost
/// [`Cost::MIN`] and take their timing from [`LinkConfig::protocol`], unless
/// [`Builder::cost`] or [`Builder::profile`] gave it another just before it was
/// added. An adjacency costs what its active link costs, every node's LSA lists that
/// cost, and routes and delivery trees follow the paths of least cost.
///
/// The raw transports must carry messages of at most [`MAX_MESSAGE_LEN`] bytes in
/// order or fail, and must fail rather than wait forever on a silent peer
/// ([`RawTransport`]). A beacon reports every interface with
/// [`BeaconEvent::InterfaceUp`] before any datagram on it, never reports where a
/// datagram came from, and never waits on a timer itself: the runtime calls
/// [`LinkBeacon::rescan`]. Announcements are signed, so a beacon needs no keys either.
/// Two bearers may number their interfaces alike.
///
/// ```no_run
/// use messaging_node::{Builder, LinkBeacon, LinkConfig, RawTransport};
///
/// # fn demo<Q: RawTransport, R: RawTransport, B: LinkBeacon<Addr = R::Addr>>(
/// #     wired: Q, radio: R, beacon: B, config: LinkConfig, peer: Q::Addr,
/// # ) -> Result<(), messaging_node::StartError> {
/// let mut node = Builder::new(config)?
///     .bearer(wired, vec![peer])?
///     .bearer_with_beacon(radio, beacon, Vec::new())?
///     .start()?
///     .node;
/// let running = node.next();
/// # drop(running);
/// # Ok(())
/// # }
/// ```
pub struct Builder {
    settings: Settings,
    bearers: Vec<Box<dyn Bearer>>,
    discovering: bool,
    profile: Option<LinkProfile>,
    local_addrs: Vec<SocketAddr>,
}

impl fmt::Debug for Builder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("bearers", &self.bearers.len())
            .field("discovering", &self.discovering)
            .field("profile", &self.profile)
            .field("local_addrs", &self.local_addrs)
            .finish_non_exhaustive()
    }
}

impl Builder {
    /// A node of `config` with no bearer yet.
    ///
    /// # Errors
    ///
    /// Returns [`StartError`] if a member record cannot be held or no record holds
    /// this node's key.
    pub fn new(config: LinkConfig) -> Result<Self, StartError> {
        let trusted = membership(config.seed, config.mesh, config.issuer, config.members)?;
        Ok(Self {
            settings: Settings {
                seed: config.seed,
                trusted,
                neighbours: config.neighbours,
                protocol: config.protocol,
                runtime: config.runtime,
            },
            bearers: Vec::new(),
            discovering: false,
            profile: None,
            local_addrs: Vec::new(),
        })
    }

    /// Gives the next bearer added `profile`: the cost of its links and their Hello
    /// and dead intervals (docs/adr/0048). Only that bearer: the one after it has the
    /// default again. Checked when the node starts.
    #[must_use]
    pub fn profile(mut self, profile: LinkProfile) -> Self {
        self.profile = Some(profile);
        self
    }

    /// Gives the next bearer added links of `cost`, with the Hello and dead intervals
    /// of [`LinkConfig::protocol`] (docs/adr/0048): a coarse step by the order of
    /// magnitude of the bearer's nominal rate, as [`Cost::of_rate`] gives it. Only
    /// that bearer, as [`Builder::profile`], which it replaces.
    ///
    /// ```no_run
    /// use messaging_node::{Builder, Cost, LinkConfig, RawTransport};
    ///
    /// # fn demo<Q: RawTransport, R: RawTransport>(
    /// #     wired: Q, radio: R, config: LinkConfig, peer: Q::Addr, far: R::Addr,
    /// # ) -> Result<(), messaging_node::StartError> {
    /// let started = Builder::new(config)?
    ///     .cost(Cost::of_rate(1_000_000_000))
    ///     .bearer(wired, vec![peer])?
    ///     .cost(Cost::of_rate(9_600))
    ///     .bearer(radio, vec![far])?
    ///     .start()?;
    /// # drop(started);
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn cost(mut self, cost: Cost) -> Self {
        let profile = LinkProfile {
            cost: cost.into(),
            ..profile_of(&self.settings.protocol)
        };
        self.profile = Some(profile);
        self
    }

    /// Adds a QUIC bearer: binds its listener and, with discovery, its announcement
    /// socket. The address it is bound to is in [`StartedWith::local_addrs`]. Must be
    /// called inside a tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`StartError`] if a socket cannot be bound.
    pub fn quic(mut self, bearer: QuicBearer) -> Result<Self, StartError> {
        let mut link = QuinnConfig::default();
        link.send_window = bearer.send_window;
        let transport = QuinnTransport::bind_with(
            bearer.listen,
            self.settings.seed,
            &self.settings.trusted,
            link,
        )
        .map_err(StartError::new)?;
        let local_addr = transport.local_addr().map_err(StartError::new)?;
        let profile = self.next_profile();
        let added: Box<dyn Bearer> = match bearer.discovery {
            Discovery::Off => Box::new(TransportBearer::new(
                transport,
                NoBeacon::default(),
                bearer.dial,
                profile,
            )),
            Discovery::LinkLocal { interfaces, port } => {
                let beacon = LinkLocalBeacon::bind(BeaconConfig {
                    interfaces,
                    port,
                    quic_port: local_addr.port(),
                })
                .map_err(StartError::new)?;
                self.discovering = true;
                Box::new(TransportBearer::new(
                    transport,
                    beacon,
                    bearer.dial,
                    profile,
                ))
            }
        };
        self.bearers.push(added);
        self.local_addrs.push(local_addr);
        Ok(self)
    }

    fn next_profile(&mut self) -> LinkProfile {
        self.profile
            .take()
            .unwrap_or_else(|| profile_of(&self.settings.protocol))
    }

    /// Adds a bearer over `raw` that keeps a link to each of `dial` and accepts the
    /// links others dial, and finds no neighbours.
    ///
    /// # Errors
    ///
    /// Returns [`StartError`] if the TLS configuration of its links cannot be built.
    pub fn bearer<R: RawTransport>(self, raw: R, dial: Vec<R::Addr>) -> Result<Self, StartError> {
        self.add(raw, NoBeacon::default(), dial, false)
    }

    /// Adds a bearer over `raw` that also announces this node, and finds neighbours,
    /// on the interfaces of `beacon`. A node with such a bearer has discovery and its
    /// neighbour limit.
    ///
    /// # Errors
    ///
    /// Returns [`StartError`] if the TLS configuration of its links cannot be built.
    pub fn bearer_with_beacon<R, B>(
        self,
        raw: R,
        beacon: B,
        dial: Vec<R::Addr>,
    ) -> Result<Self, StartError>
    where
        R: RawTransport,
        B: Beacon<Addr = R::Addr>,
    {
        self.add(raw, beacon, dial, true)
    }

    fn add<R, B>(
        mut self,
        raw: R,
        beacon: B,
        dial: Vec<R::Addr>,
        discovers: bool,
    ) -> Result<Self, StartError>
    where
        R: RawTransport,
        B: Beacon<Addr = R::Addr>,
    {
        let transport = Secured::new(raw, self.settings.seed, &self.settings.trusted)
            .map_err(StartError::new)?;
        let profile = self.next_profile();
        let bearer = TransportBearer::new(transport, beacon, dial, profile);
        self.bearers.push(Box::new(bearer));
        self.discovering |= discovers;
        Ok(self)
    }

    /// Builds the node over its bearers. Must be called inside a tokio runtime;
    /// nothing is sent until [`Messaging::next`] is awaited.
    ///
    /// # Errors
    ///
    /// Returns [`StartError`] if the node has no bearer, the configuration is invalid
    /// or the OS has no randomness for its run.
    pub fn start(self) -> Result<StartedWith, StartError> {
        if self.bearers.is_empty() {
            return Err(StartError::new("a node needs at least one bearer"));
        }
        compose(
            self.settings,
            self.bearers,
            self.discovering,
            self.local_addrs,
        )
    }
}

/// Builds the node [`start`] builds with discovery, over raw channels and a beacon the
/// embedder supplies (docs/adr/0009): the short form of a [`Builder`] with one bearer,
/// [`Builder::bearer_with_beacon`] with no static address.
///
/// # Errors
///
/// Returns [`StartError`] if a member record cannot be held, no record holds this
/// node's key, or the configuration is invalid.
///
/// ```no_run
/// use messaging_node::{LinkBeacon, LinkConfig, RawTransport, start_with};
///
/// # fn demo<R: RawTransport, B: LinkBeacon<Addr = R::Addr>>(raw: R, beacon: B, config: LinkConfig) -> Result<(), messaging_node::StartError> {
/// let mut node = start_with(config, raw, beacon)?.node;
/// let running = node.next();
/// # drop(running);
/// # Ok(())
/// # }
/// ```
pub fn start_with<R, B>(config: LinkConfig, raw: R, beacon: B) -> Result<StartedWith, StartError>
where
    R: RawTransport,
    B: Beacon<Addr = R::Addr>,
{
    Builder::new(config)?
        .bearer_with_beacon(raw, beacon, Vec::new())?
        .start()
}

/// Builds the node [`start`] builds with [`Discovery::Off`]: links only to `dial` and
/// to whoever dials it, over raw channels the embedder supplies, secured as in
/// [`start_with`]. The short form of a [`Builder`] with one [`Builder::bearer`].
///
/// # Errors
///
/// Returns [`StartError`] if a member record cannot be held, no record holds this
/// node's key, or the configuration is invalid.
///
/// ```no_run
/// use messaging_node::{LinkConfig, RawTransport, start_with_static};
///
/// # fn demo<R: RawTransport>(raw: R, config: LinkConfig, addr: R::Addr) -> Result<(), messaging_node::StartError> {
/// let node = start_with_static(config, raw, vec![addr])?;
/// # drop(node);
/// # Ok(())
/// # }
/// ```
pub fn start_with_static<R: RawTransport>(
    config: LinkConfig,
    raw: R,
    dial: Vec<R::Addr>,
) -> Result<StartedWith, StartError> {
    Builder::new(config)?.bearer(raw, dial)?.start()
}

struct Settings {
    seed: [u8; 32],
    trusted: Membership,
    neighbours: DiscoveryConfig,
    protocol: Config,
    runtime: RuntimeConfig,
}

/// The profile of a bearer whose links follow the node's protocol timing.
fn profile_of(protocol: &Config) -> LinkProfile {
    LinkProfile {
        cost: Cost::MIN.into(),
        hello_interval_ms: protocol.hello_interval_ms,
        dead_interval_ms: protocol.dead_interval_ms,
    }
}

fn membership(
    seed: [u8; 32],
    mesh: MeshId,
    issuer: [u8; 32],
    members: Vec<MemberRecord>,
) -> Result<Membership, StartError> {
    let members = Membership::new(issuer, mesh, members).map_err(StartError::new)?;
    NodeKey::new(seed, &members).map_err(StartError::new)?;
    Ok(members)
}

fn compose(
    settings: Settings,
    bearers: Vec<Box<dyn Bearer>>,
    discovering: bool,
    local_addrs: Vec<SocketAddr>,
) -> Result<StartedWith, StartError> {
    let key = NodeKey::new(settings.seed, &settings.trusted).map_err(StartError::new)?;
    let me = key.node_id();
    let started = wall_clock_ms();
    let run = Run::from_raw(random_run().map_err(StartError::new)?);
    let node = Node::new(
        key,
        settings.trusted.clone(),
        settings.protocol,
        started,
        run,
        Time::ZERO,
    )
    .map_err(StartError::new)?;
    let mut runtime = if discovering {
        let rng_seed = started ^ u64::from(me.as_raw());
        let discovery = NeighbourDiscovery::new(
            NodeKey::new(settings.seed, &settings.trusted).map_err(StartError::new)?,
            settings.trusted,
            settings.neighbours,
            started,
            rng_seed,
            Time::ZERO,
        )
        .map_err(StartError::new)?;
        LinkRuntime::with_discovery(node, discovery, settings.runtime)
    } else {
        LinkRuntime::new(node, settings.runtime)
    };
    for bearer in bearers {
        runtime.add_bearer(bearer).map_err(StartError::new)?;
    }
    let notices = runtime
        .take_notices()
        .ok_or_else(|| StartError::new("notices were already taken"))?;
    Ok(StartedWith {
        node_id: me,
        local_addrs,
        node: Box::new(runtime),
        notices,
    })
}
