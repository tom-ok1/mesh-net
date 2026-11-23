//! A running mesh node, built from its configuration: the embeddable composition of
//! docs/adr/0005-flooding-and-application-contract.md.
//!
//! This is the only crate that names a concrete link (QUIC) and beacon (IPv6
//! link-local multicast, docs/adr/0007).
//! `meshd` is a thin binary over it; another process embeds it the same way and talks
//! to the mesh through [`MeshHandle`] and [`Deliveries`].
//!
//! [`start`] builds a node over QUIC. [`start_with`] builds the same node over a link
//! and beacon the embedder implements against the mesh-link contract
//! (docs/adr/0008); the contract and what such a link must guarantee are documented
//! on [`start_with`].
//!
//! ```no_run
//! use mesh_node::{NodeConfig, Topic, node_id};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let seed = [7; 32];
//! let peer = node_id([8; 32]);
//! let config = NodeConfig::new(seed, "[::]:7300".parse()?, vec![peer]);
//! let node = mesh_node::start(config)?;
//! let (handle, mut deliveries) = (node.handle.clone(), node.deliveries);
//! let running = node.runner.run();
//! handle.publish(Topic::from_raw(1), b"hello".to_vec()).await?;
//! # drop((running, deliveries.next()));
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;

use mesh_link::{Beacon, Transport};
use mesh_link_quinn::{BeaconConfig, LinkLocalBeacon, QuinnTransport};
use mesh_proto::{Discovery as NeighbourDiscovery, Node, Time};
use mesh_runtime::{Runtime, wall_clock_ms};

pub use mesh_identity::{
    InvalidKeyError, LinkTranscript, NodeKey, TrustedKeys, VerifyError, VerifyErrorKind,
};
pub use mesh_link::{
    Beacon as LinkBeacon, BeaconEvent, Interface, Link, LinkError, LinkErrorKind, LinkReceiver,
    LinkSender, MAX_MESSAGE_LEN, NoBeacon, PeerKey, Transport as LinkTransport,
};
pub use mesh_link_quinn::{DEFAULT_PORT as DEFAULT_BEACON_PORT, InterfaceSelection};
pub use mesh_proto::{Config, DiscoveryConfig};
pub use mesh_runtime::{
    Addressed, Deliveries, Delivery, HandleError, MeshHandle, Notice, Notices, RuntimeConfig,
    RuntimeError, Status, Topic,
};
pub use mesh_wire::{MAX_PAYLOAD_LEN, NodeId, Signature};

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
/// assert_eq!(mesh_node::node_id([1; 32]), mesh_node::node_id([1; 32]));
/// assert_ne!(mesh_node::node_id([1; 32]), mesh_node::node_id([2; 32]));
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
    /// Sends, publishes and asks for status. Cheap to clone; the node stops once every
    /// clone is dropped.
    pub handle: MeshHandle,
    /// Payloads delivered to this node.
    pub deliveries: Deliveries,
    /// Things the node reports about itself, such as a link refused at the neighbour
    /// limit.
    pub notices: Notices,
    /// Drives the node.
    pub runner: Runner,
}

/// Drives a started node; see [`Runner::run`]. It does not name the node's link, so
/// nodes over QUIC and over an embedder's link are driven the same way.
pub struct Runner(Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>>);

impl fmt::Debug for Runner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Runner")
    }
}

impl Runner {
    fn static_links<T: Transport>(runtime: Runtime<T>) -> Self {
        Self(Box::pin(runtime.run()))
    }

    fn discovering<T: Transport, B: Beacon<Addr = T::Addr>>(runtime: Runtime<T, B>) -> Self {
        Self(Box::pin(runtime.run()))
    }

    /// Runs the node until every [`MeshHandle`] is dropped.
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
/// discovery is on, and reads the wall clock once for the start time that both flood
/// seqs and announcement seqs count from (ADR 0004, ADR 0005). Must be called inside a
/// tokio runtime; nothing is sent until [`Runner::run`] is polled, and interfaces are
/// joined from then on.
///
/// # Errors
///
/// Returns [`StartError`] if a trusted id is not a usable key, the configuration is
/// invalid, or a socket cannot be bound.
pub fn start(config: NodeConfig) -> Result<Started, StartError> {
    let key = NodeKey::from_seed(config.seed);
    let me = key.node_id();
    let trusted =
        TrustedKeys::new(config.trust.iter().copied().chain([me])).map_err(StartError::new)?;
    let transport =
        QuinnTransport::bind(config.listen, config.seed, &trusted).map_err(StartError::new)?;
    let local_addr = transport.local_addr().map_err(StartError::new)?;
    let started = wall_clock_ms();
    let node = Node::new(key, trusted.clone(), config.protocol, started, Time::ZERO)
        .map_err(StartError::new)?;
    let (runner, handle, deliveries, notices) = match config.discovery {
        Discovery::Off => {
            let (mut runtime, handle, deliveries) =
                Runtime::new(node, transport, config.dial, config.runtime);
            let notices = runtime.take_notices();
            (Runner::static_links(runtime), handle, deliveries, notices)
        }
        Discovery::LinkLocal { interfaces, port } => {
            let beacon = LinkLocalBeacon::bind(BeaconConfig {
                interfaces,
                port,
                quic_port: local_addr.port(),
            })
            .map_err(StartError::new)?;
            let rng_seed =
                started ^ u64::from_be_bytes(*me.as_bytes().first_chunk().unwrap_or(&[0; 8]));
            let discovery = NeighbourDiscovery::new(
                NodeKey::from_seed(config.seed),
                trusted,
                config.neighbours,
                started,
                rng_seed,
                Time::ZERO,
            )
            .map_err(StartError::new)?;
            let (mut runtime, handle, deliveries) = Runtime::with_discovery(
                node,
                transport,
                config.dial,
                discovery,
                beacon,
                config.runtime,
            );
            let notices = runtime.take_notices();
            (Runner::discovering(runtime), handle, deliveries, notices)
        }
    };
    let notices = notices.ok_or_else(|| StartError::new("notices were already taken"))?;
    Ok(Started {
        node_id: me,
        local_addr,
        handle,
        deliveries,
        notices,
        runner,
    })
}

/// Everything [`start_with`] needs besides the link and beacon. Build it with
/// [`LinkConfig::new`] and adjust the public fields.
///
/// ```
/// use mesh_node::{LinkConfig, node_id};
///
/// let config = LinkConfig::<u16>::new([7; 32], vec![node_id([8; 32])]);
/// assert!(config.dial.is_empty());
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LinkConfig<A> {
    /// The 32-byte Ed25519 secret seed of this node's key; the link must authenticate
    /// this node with the same key.
    pub seed: [u8; 32],
    /// The other trusted nodes. This node's own id is always trusted. The link must
    /// refuse every peer outside this list.
    pub trust: Vec<NodeId>,
    /// Addresses of the link's own kind to keep a link to regardless of discovery.
    pub dial: Vec<A>,
    /// Discovery timing and the neighbour limit (10 by default).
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

/// A node started by [`start_with`]: like [`Started`], without a QUIC address.
#[derive(Debug)]
#[non_exhaustive]
pub struct StartedWith {
    /// This node's id.
    pub node_id: NodeId,
    /// Sends, publishes and asks for status. Cheap to clone; the node stops once every
    /// clone is dropped.
    pub handle: MeshHandle,
    /// Payloads delivered to this node.
    pub deliveries: Deliveries,
    /// Things the node reports about itself.
    pub notices: Notices,
    /// Drives the node.
    pub runner: Runner,
}

/// Builds a node over a link and beacon the embedder implements (docs/adr/0008), the
/// same node [`start`] builds over QUIC. Pass [`NoBeacon`] for a node that links only
/// to `dial` and to whoever dials it. Must be called inside a tokio runtime; nothing
/// is sent until [`Runner::run`] is polled.
///
/// The link is trusted with the mesh's authentication, so it must keep the mesh-link
/// contract (docs/adr/0002, docs/adr/0008):
///
/// - A [`Link`] is reported only for a peer that proved it holds the key of
///   [`Link::peer`] and is in the trust list. A link without built-in authentication
///   exchanges fresh nonces and checks [`NodeKey::sign_link_proof`] with
///   [`TrustedKeys::verify_link_proof`], and returns [`LinkErrorKind::Untrusted`]
///   otherwise.
/// - Messages up to [`MAX_MESSAGE_LEN`] arrive in order, unchanged and once, or the
///   link fails; any error ends the link. A link that silently stops delivering is
///   allowed and is found by the dead interval.
/// - A beacon reports every interface with [`BeaconEvent::InterfaceUp`] before any
///   datagram on it, never reports where a datagram came from, and never waits on a
///   timer itself: the runtime calls [`LinkBeacon::rescan`].
///
/// # Errors
///
/// Returns [`StartError`] if a trusted id is not a usable key or the configuration is
/// invalid.
///
/// ```no_run
/// use mesh_node::{LinkConfig, NoBeacon, LinkTransport, start_with};
///
/// # async fn demo<T: LinkTransport>(transport: T, peer: mesh_node::NodeId) -> Result<(), mesh_node::StartError> {
/// let config = LinkConfig::new([7; 32], vec![peer]);
/// let node = start_with(config, transport, NoBeacon::default())?;
/// let running = node.runner.run();
/// # drop(running);
/// # Ok(())
/// # }
/// ```
pub fn start_with<T, B>(
    config: LinkConfig<T::Addr>,
    transport: T,
    beacon: B,
) -> Result<StartedWith, StartError>
where
    T: Transport,
    B: Beacon<Addr = T::Addr>,
{
    let key = NodeKey::from_seed(config.seed);
    let me = key.node_id();
    let trusted =
        TrustedKeys::new(config.trust.iter().copied().chain([me])).map_err(StartError::new)?;
    let started = wall_clock_ms();
    let node = Node::new(key, trusted.clone(), config.protocol, started, Time::ZERO)
        .map_err(StartError::new)?;
    let rng_seed = started ^ u64::from_be_bytes(*me.as_bytes().first_chunk().unwrap_or(&[0; 8]));
    let discovery = NeighbourDiscovery::new(
        NodeKey::from_seed(config.seed),
        trusted,
        config.neighbours,
        started,
        rng_seed,
        Time::ZERO,
    )
    .map_err(StartError::new)?;
    let (mut runtime, handle, deliveries) = Runtime::with_discovery(
        node,
        transport,
        config.dial,
        discovery,
        beacon,
        config.runtime,
    );
    let notices = runtime
        .take_notices()
        .ok_or_else(|| StartError::new("notices were already taken"))?;
    Ok(StartedWith {
        node_id: me,
        handle,
        deliveries,
        notices,
        runner: Runner::discovering(runtime),
    })
}
