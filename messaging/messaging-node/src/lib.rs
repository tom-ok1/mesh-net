//! A running mesh node, built from its configuration: the embeddable composition of
//! docs/adr/0005-flooding-and-application-contract.md, whose `publish` reaches the
//! nodes that subscribe to its topic (docs/adr/0013-publish-to-subscribers.md).
//!
//! This is the only crate that names a concrete link (QUIC) and beacon (IPv6
//! link-local multicast, docs/adr/0007).
//! `meshd` is a thin binary over it; another process embeds it the same way and talks
//! to the mesh through [`MessagingHandle`] and [`Deliveries`].
//!
//! [`start`] builds a node over QUIC. [`start_with`] and [`start_with_static`] build
//! the same node over raw channels the embedder supplies (docs/adr/0009): the embedder
//! moves bytes, and the node authenticates and encrypts every link itself with the
//! same TLS 1.3 as over QUIC, so the embedder never handles keys.
//!
//! ```no_run
//! use messaging_node::{NodeConfig, Topic, node_id};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let seed = [7; 32];
//! let peer = node_id([8; 32]);
//! let config = NodeConfig::new(seed, "[::]:7300".parse()?, vec![peer]);
//! let node = messaging_node::start(config)?;
//! let (handle, mut deliveries) = (node.handle.clone(), node.deliveries);
//! let running = node.runner.run();
//! handle.subscribe("drone**".parse()?).await?;
//! handle.publish(Topic::new(b"drone-a".to_vec())?, b"hello".to_vec()).await?;
//! # drop((running, deliveries.next()));
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{Beacon, NoBeacon, Transport};
use messaging_link_quinn::{BeaconConfig, LinkLocalBeacon, QuinnTransport};
use messaging_link_tls::Secured;
use messaging_proto::{Discovery as NeighbourDiscovery, Node, Time};
use messaging_runtime::{Runtime, wall_clock_ms};

pub use messaging_link::{
    Beacon as LinkBeacon, BeaconEvent, Interface, LinkError, LinkErrorKind, LinkReceiver,
    LinkSender, MAX_MESSAGE_LEN, RawTransport,
};
pub use messaging_link_quinn::{DEFAULT_PORT as DEFAULT_BEACON_PORT, InterfaceSelection};
pub use messaging_proto::{Config, DiscoveryConfig};
pub use messaging_runtime::{
    Deliveries, Delivery, HandleError, MessagingHandle, Notice, Notices, Pattern, RuntimeConfig,
    RuntimeError, Source, Status, Topic,
};
pub use messaging_wire::{MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, NodeId};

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
    /// The other trusted nodes. This node's own id is always trusted.
    pub trust: Vec<NodeId>,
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
}

impl NodeConfig {
    /// A node with the given key, listen address and trusted peers, discovering on
    /// every non-loopback interface with default timing and no static dials.
    #[must_use]
    pub fn new(seed: [u8; 32], listen: SocketAddr, trust: Vec<NodeId>) -> Self {
        Self {
            seed,
            listen,
            trust,
            dial: Vec::new(),
            discovery: Discovery::LinkLocal {
                interfaces: InterfaceSelection::All,
                port: DEFAULT_BEACON_PORT,
            },
            neighbours: DiscoveryConfig::default(),
            protocol: Config::default(),
            runtime: RuntimeConfig::default(),
        }
    }
}

/// The id of the node whose key has this seed.
///
/// ```
/// assert_eq!(messaging_node::node_id([1; 32]), messaging_node::node_id([1; 32]));
/// assert_ne!(messaging_node::node_id([1; 32]), messaging_node::node_id([2; 32]));
/// ```
#[must_use]
pub fn node_id(seed: [u8; 32]) -> NodeId {
    NodeKey::from_seed(seed).node_id()
}

/// A started node: talk to it through `handle` and `deliveries`, and keep
/// `runner.run()` polled (await or spawn it) for as long as it should run.
#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    /// This node's id.
    pub node_id: NodeId,
    /// The address the QUIC listener is bound to (useful with port 0).
    pub local_addr: SocketAddr,
    /// Sends, publishes, subscribes and asks for status. Cheap to clone; the node stops once every
    /// clone is dropped.
    pub handle: MessagingHandle,
    /// Payloads delivered to this node.
    pub deliveries: Deliveries,
    /// Things the node reports about itself, such as a link refused at the neighbour
    /// limit.
    pub notices: Notices,
    /// Drives the node.
    pub runner: Runner,
}

/// The parts of one started node that a layer above the messaging layer takes over
/// as a whole (docs/adr/0012). Only [`Started::into_parts`] and
/// [`StartedWith::into_parts`] make one, so its handle, deliveries and runner always
/// belong to the node `node_id` names.
#[derive(Debug)]
#[non_exhaustive]
pub struct MessagingParts {
    /// This node's id.
    pub node_id: NodeId,
    /// Sends, publishes and asks for status.
    pub handle: MessagingHandle,
    /// Payloads delivered to this node.
    pub deliveries: Deliveries,
    /// Drives the node.
    pub runner: Runner,
}

impl Started {
    /// Splits the node into the parts a layer above takes over, and its notices,
    /// which stay with the caller. Read `local_addr` first if it is needed.
    #[must_use]
    pub fn into_parts(self) -> (MessagingParts, Notices) {
        let parts = MessagingParts {
            node_id: self.node_id,
            handle: self.handle,
            deliveries: self.deliveries,
            runner: self.runner,
        };
        (parts, self.notices)
    }
}

impl StartedWith {
    /// Splits the node into the parts a layer above takes over, and its notices,
    /// which stay with the caller.
    #[must_use]
    pub fn into_parts(self) -> (MessagingParts, Notices) {
        let parts = MessagingParts {
            node_id: self.node_id,
            handle: self.handle,
            deliveries: self.deliveries,
            runner: self.runner,
        };
        (parts, self.notices)
    }
}

/// Drives a started node; see [`Runner::run`]. It does not name the node's link, so
/// nodes over QUIC and over an embedder's channels are driven the same way.
pub struct Runner(Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>>);

impl fmt::Debug for Runner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Runner")
    }
}

impl Runner {
    /// Runs the node until every [`MessagingHandle`] is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if a supervised task panicked, which is a bug.
    pub async fn run(self) -> Result<(), RuntimeError> {
        self.0.await
    }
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
/// tokio runtime; nothing is sent until [`Runner::run`] is polled, and interfaces are
/// joined from then on.
///
/// # Errors
///
/// Returns [`StartError`] if a trusted id is not a usable key, the configuration is
/// invalid, or a socket cannot be bound.
pub fn start(config: NodeConfig) -> Result<Started, StartError> {
    let trusted = trust_list(config.seed, &config.trust)?;
    let transport =
        QuinnTransport::bind(config.listen, config.seed, &trusted).map_err(StartError::new)?;
    let local_addr = transport.local_addr().map_err(StartError::new)?;
    let settings = Settings {
        seed: config.seed,
        trusted,
        dial: config.dial,
        neighbours: config.neighbours,
        protocol: config.protocol,
        runtime: config.runtime,
    };
    let node = match config.discovery {
        Discovery::Off => compose::<_, LinkLocalBeacon>(settings, transport, None)?,
        Discovery::LinkLocal { interfaces, port } => {
            let beacon = LinkLocalBeacon::bind(BeaconConfig {
                interfaces,
                port,
                quic_port: local_addr.port(),
            })
            .map_err(StartError::new)?;
            compose(settings, transport, Some(beacon))?
        }
    };
    Ok(Started {
        node_id: node.node_id,
        local_addr,
        handle: node.handle,
        deliveries: node.deliveries,
        notices: node.notices,
        runner: node.runner,
    })
}

/// Everything [`start_with`] and [`start_with_static`] need besides the raw channels.
/// Build it with [`LinkConfig::new`] and adjust the public fields.
///
/// ```
/// use messaging_node::{LinkConfig, node_id};
///
/// let config = LinkConfig::<u16>::new([7; 32], vec![node_id([8; 32])]);
/// assert!(config.dial.is_empty());
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LinkConfig<A> {
    /// The 32-byte Ed25519 secret seed of this node's key. Only the node uses it; the
    /// raw channels never see it.
    pub seed: [u8; 32],
    /// The other trusted nodes. This node's own id is always trusted.
    pub trust: Vec<NodeId>,
    /// Addresses of the raw transport's own kind to keep a link to regardless of
    /// discovery.
    pub dial: Vec<A>,
    /// Discovery timing and the neighbour limit (10 by default). Unused by
    /// [`start_with_static`].
    pub neighbours: DiscoveryConfig,
    /// Protocol timing.
    pub protocol: Config,
    /// Runtime tuning.
    pub runtime: RuntimeConfig,
}

impl<A> LinkConfig<A> {
    /// A node with the given key and trusted peers, default timing and no static dials.
    #[must_use]
    pub fn new(seed: [u8; 32], trust: Vec<NodeId>) -> Self {
        Self {
            seed,
            trust,
            dial: Vec::new(),
            neighbours: DiscoveryConfig::default(),
            protocol: Config::default(),
            runtime: RuntimeConfig::default(),
        }
    }
}

/// A node started by [`start_with`] or [`start_with_static`]: like [`Started`], without
/// a QUIC address.
#[derive(Debug)]
#[non_exhaustive]
pub struct StartedWith {
    /// This node's id.
    pub node_id: NodeId,
    /// Sends, publishes, subscribes and asks for status. Cheap to clone; the node stops once every
    /// clone is dropped.
    pub handle: MessagingHandle,
    /// Payloads delivered to this node.
    pub deliveries: Deliveries,
    /// Things the node reports about itself.
    pub notices: Notices,
    /// Drives the node.
    pub runner: Runner,
}

/// Builds the node [`start`] builds with discovery, over raw channels and a beacon the
/// embedder supplies (docs/adr/0009). Every channel is secured by a TLS 1.3 session
/// with this node's key before it becomes a link, so the embedder never handles keys.
/// Must be called inside a tokio runtime; nothing is sent until [`Runner::run`] is
/// polled.
///
/// The raw transport must carry messages of at most [`MAX_MESSAGE_LEN`] bytes in
/// order or fail, and must fail rather than wait forever on a silent peer
/// ([`RawTransport`]). The beacon reports every interface with
/// [`BeaconEvent::InterfaceUp`] before any datagram on it, never reports where a
/// datagram came from, and never waits on a timer itself: the runtime calls
/// [`LinkBeacon::rescan`]. Announcements are signed, so the beacon needs no keys either.
///
/// # Errors
///
/// Returns [`StartError`] if a trusted id is not a usable key or the configuration is
/// invalid.
///
/// ```no_run
/// use messaging_node::{LinkBeacon, LinkConfig, RawTransport, start_with};
///
/// # fn demo<R: RawTransport, B: LinkBeacon<Addr = R::Addr>>(raw: R, beacon: B, peer: messaging_node::NodeId) -> Result<(), messaging_node::StartError> {
/// let node = start_with(LinkConfig::new([7; 32], vec![peer]), raw, beacon)?;
/// let running = node.runner.run();
/// # drop(running);
/// # Ok(())
/// # }
/// ```
pub fn start_with<R, B>(
    config: LinkConfig<R::Addr>,
    raw: R,
    beacon: B,
) -> Result<StartedWith, StartError>
where
    R: RawTransport,
    B: Beacon<Addr = R::Addr>,
{
    let (settings, transport) = secure(config, raw)?;
    compose(settings, transport, Some(beacon))
}

/// Builds the node [`start`] builds with [`Discovery::Off`]: links only to `dial` and
/// to whoever dials it, over raw channels the embedder supplies, secured as in
/// [`start_with`].
///
/// # Errors
///
/// Returns [`StartError`] if a trusted id is not a usable key or the configuration is
/// invalid.
///
/// ```no_run
/// use messaging_node::{LinkConfig, RawTransport, start_with_static};
///
/// # fn demo<R: RawTransport>(raw: R, peer: messaging_node::NodeId, addr: R::Addr) -> Result<(), messaging_node::StartError> {
/// let mut config = LinkConfig::new([7; 32], vec![peer]);
/// config.dial.push(addr);
/// let node = start_with_static(config, raw)?;
/// # drop(node);
/// # Ok(())
/// # }
/// ```
pub fn start_with_static<R: RawTransport>(
    config: LinkConfig<R::Addr>,
    raw: R,
) -> Result<StartedWith, StartError> {
    let (settings, transport) = secure(config, raw)?;
    compose::<_, NoBeacon<R::Addr>>(settings, transport, None)
}

struct Settings<A> {
    seed: [u8; 32],
    trusted: TrustedKeys,
    dial: Vec<A>,
    neighbours: DiscoveryConfig,
    protocol: Config,
    runtime: RuntimeConfig,
}

fn trust_list(seed: [u8; 32], trust: &[NodeId]) -> Result<TrustedKeys, StartError> {
    let me = NodeKey::from_seed(seed).node_id();
    TrustedKeys::new(trust.iter().copied().chain([me])).map_err(StartError::new)
}

fn secure<R: RawTransport>(
    config: LinkConfig<R::Addr>,
    raw: R,
) -> Result<(Settings<R::Addr>, Secured<R>), StartError> {
    let trusted = trust_list(config.seed, &config.trust)?;
    let transport = Secured::new(raw, config.seed, &trusted).map_err(StartError::new)?;
    let settings = Settings {
        seed: config.seed,
        trusted,
        dial: config.dial,
        neighbours: config.neighbours,
        protocol: config.protocol,
        runtime: config.runtime,
    };
    Ok((settings, transport))
}

fn compose<T, B>(
    settings: Settings<T::Addr>,
    transport: T,
    beacon: Option<B>,
) -> Result<StartedWith, StartError>
where
    T: Transport,
    B: Beacon<Addr = T::Addr>,
{
    let key = NodeKey::from_seed(settings.seed);
    let me = key.node_id();
    let started = wall_clock_ms();
    let node = Node::new(
        key,
        settings.trusted.clone(),
        settings.protocol,
        started,
        Time::ZERO,
    )
    .map_err(StartError::new)?;
    let (mut runtime_notices, handle, deliveries, runner) = match beacon {
        None => {
            let (mut runtime, handle, deliveries) =
                Runtime::new(node, transport, settings.dial, settings.runtime);
            let notices = runtime.take_notices();
            (notices, handle, deliveries, Runner(Box::pin(runtime.run())))
        }
        Some(beacon) => {
            let rng_seed =
                started ^ u64::from_be_bytes(*me.as_bytes().first_chunk().unwrap_or(&[0; 8]));
            let discovery = NeighbourDiscovery::new(
                NodeKey::from_seed(settings.seed),
                settings.trusted,
                settings.neighbours,
                started,
                rng_seed,
                Time::ZERO,
            )
            .map_err(StartError::new)?;
            let (mut runtime, handle, deliveries) = Runtime::with_discovery(
                node,
                transport,
                settings.dial,
                discovery,
                beacon,
                settings.runtime,
            );
            let notices = runtime.take_notices();
            (notices, handle, deliveries, Runner(Box::pin(runtime.run())))
        }
    };
    let notices = runtime_notices
        .take()
        .ok_or_else(|| StartError::new("notices were already taken"))?;
    Ok(StartedWith {
        node_id: me,
        handle,
        deliveries,
        notices,
        runner,
    })
}
