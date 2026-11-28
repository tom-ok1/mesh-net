//! A running mesh node, built from its configuration: the embeddable composition of
//! docs/adr/0005-flooding-and-application-contract.md, whose `publish` reaches the
//! nodes that subscribe to its topic (docs/adr/0013-publish-to-subscribers.md).
//!
//! This is the only crate that names a concrete link (QUIC) and beacon (IPv6
//! link-local multicast, docs/adr/0007).
//! A process embeds it: it owns the [`MessagingNode`], calls it, and awaits
//! [`MessagingNode::next`] in its own loop (docs/adr/0017-owned-messaging-node.md).
//! Besides publishing, a node sends requests, which it retries until they are
//! answered or reach their deadline, notifications and responses, and orders what
//! arrives on the channels it opened (docs/adr/0021). Each start of a node is a new
//! run, so its peers see it restarted. coordination-node is such an embedder.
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
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{Beacon, NoBeacon, Transport};
use messaging_link_quinn::{BeaconConfig, LinkLocalBeacon, QuinnTransport};
use messaging_link_tls::Secured;
use messaging_proto::{Discovery as NeighbourDiscovery, Node, Run, Time};
use messaging_runtime::{LinkRuntime, Runtime, random_run, wall_clock_ms};

pub use messaging_link::{
    Beacon as LinkBeacon, BeaconEvent, Interface, LinkError, LinkErrorKind, LinkReceiver,
    LinkSender, MAX_MESSAGE_LEN, RawTransport,
};
pub use messaging_link_quinn::{DEFAULT_PORT as DEFAULT_BEACON_PORT, InterfaceSelection};
pub use messaging_proto::{Config, DiscoveryConfig};
pub use messaging_runtime::{
    ChannelId, Counters, Event, MAX_OPEN_CHANNELS, MAX_PENDING_BYTES, MAX_PENDING_REQUESTS, Notice,
    Notices, Pattern, RequestError, RequestId, ResponseToken, RuntimeConfig, RuntimeError, Source,
    Status, Topic,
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

/// One running messaging node, over QUIC or over an embedder's channels: the type
/// does not name the link. Whoever uses the node owns this value, asks it with
/// [`MessagingNode::request`], [`MessagingNode::notify`], [`MessagingNode::respond`],
/// [`MessagingNode::open_channel`], [`MessagingNode::close_channel`],
/// [`MessagingNode::send`], [`MessagingNode::publish`], [`MessagingNode::subscribe`],
/// [`MessagingNode::unsubscribe`] and [`MessagingNode::status`], which return at once,
/// and awaits [`MessagingNode::next`] in its own loop
/// (docs/adr/0017-owned-messaging-node.md). The node stops when it is dropped.
pub struct MessagingNode {
    runtime: Box<dyn Runtime>,
}

impl fmt::Debug for MessagingNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessagingNode")
            .field("node_id", &self.runtime.node_id())
            .finish_non_exhaustive()
    }
}

impl MessagingNode {
    fn new(runtime: impl Runtime + 'static) -> Self {
        Self {
            runtime: Box::new(runtime),
        }
    }

    /// This node.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.runtime.node_id()
    }

    /// Sends `payload` towards `dst` over the mesh, as a notification that names no
    /// channel: it arrives as [`Event::Notification`] (docs/adr/0021).
    ///
    /// # Errors
    ///
    /// [`RequestError::NoRoute`] if `dst` is unreachable right now, or
    /// [`RequestError::PayloadTooLarge`].
    pub fn send(&mut self, dst: NodeId, payload: Vec<u8>) -> Result<(), RequestError> {
        self.runtime.send(dst, payload)
    }

    /// Sends `payload` to `dst` as a request, on `channel` if one is named, and
    /// returns its id (docs/adr/0021). The request ends exactly once, and
    /// [`MessagingNode::next`] says how: [`Event::Answered`], or [`Event::TimedOut`]
    /// at the latest `deadline` from now, counted in whole milliseconds. Without a
    /// route it waits for one; with one it is sent now and again, doubling the wait,
    /// until it ends. Whatever answers it may see several copies, and answers each.
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`] if `dst` is outside the trust list,
    /// [`RequestError::ChannelNotOpen`] if `channel` is not open toward `dst`, or
    /// [`RequestError::PayloadTooLarge`]. Never [`RequestError::NoRoute`].
    pub fn request(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<RequestId, RequestError> {
        self.runtime.request(dst, channel, payload, deadline)
    }

    /// Sends `payload` to `dst` once as a notification, on `channel` if one is
    /// named: it arrives as [`Event::Notification`] (docs/adr/0021). On a channel,
    /// the receiver drops it if it has not opened the channel or has handed over
    /// something newer from this node on it.
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`], [`RequestError::ChannelNotOpen`],
    /// [`RequestError::NoRoute`] if `dst` is unreachable right now, or
    /// [`RequestError::PayloadTooLarge`].
    pub fn notify(
        &mut self,
        dst: NodeId,
        channel: Option<ChannelId>,
        payload: Vec<u8>,
    ) -> Result<(), RequestError> {
        self.runtime.notify(dst, channel, payload)
    }

    /// Answers the copy of a request that `token`, from [`Event::Request`], names,
    /// once, to the sender it claims (docs/adr/0021).
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`], [`RequestError::NoRoute`] if the sender is
    /// unreachable right now, or [`RequestError::PayloadTooLarge`].
    pub fn respond(&mut self, token: ResponseToken, payload: Vec<u8>) -> Result<(), RequestError> {
        self.runtime.respond(token, payload)
    }

    /// Opens `channel` toward `peer`: what arrives on it from `peer` is handed over
    /// in order and older messages are dropped, and requests and notifications can
    /// be sent on it (docs/adr/0021). Opening an open channel changes nothing.
    ///
    /// # Errors
    ///
    /// [`RequestError::NotFound`], or [`RequestError::TooManyChannels`] if
    /// [`MAX_OPEN_CHANNELS`] are open already.
    pub fn open_channel(&mut self, peer: NodeId, channel: ChannelId) -> Result<(), RequestError> {
        self.runtime.open_channel(peer, channel)
    }

    /// Closes `channel` toward `peer`, if open, and forgets what was handed over on
    /// it. Requests sent on it keep running.
    pub fn close_channel(&mut self, peer: NodeId, channel: &ChannelId) {
        self.runtime.close_channel(peer, channel);
    }

    /// Publishes `payload` on `topic` to every node that subscribes to it, has a path
    /// from this one, and whose subscription the nodes on that path have learned
    /// (docs/adr/0013). It is not delivered to this node, and it succeeds even when
    /// nobody subscribes; [`Status::publishes_without_subscriber`] counts those.
    ///
    /// # Errors
    ///
    /// [`RequestError::PayloadTooLarge`].
    pub fn publish(&mut self, topic: Topic, payload: Vec<u8>) -> Result<(), RequestError> {
        self.runtime.publish(topic, payload)
    }

    /// Subscribes this node to `pattern`: publishes on topics it matches are
    /// delivered here once this node's LSA has reached the nodes on the way, up to
    /// one LSA hold-down after this call. The held patterns are a set.
    ///
    /// # Errors
    ///
    /// [`RequestError::TooManySubscriptions`] if `pattern` is new and the node already
    /// holds [`MAX_SUBSCRIPTIONS`] patterns.
    pub fn subscribe(&mut self, pattern: Pattern) -> Result<(), RequestError> {
        self.runtime.subscribe(pattern)
    }

    /// Stops holding `pattern`, if held. Publishes it alone matched stop being
    /// delivered at once and stop being sent here once the LSA has spread.
    pub fn unsubscribe(&mut self, pattern: &Pattern) {
        self.runtime.unsubscribe(pattern);
    }

    /// The node's current view of the mesh.
    #[must_use]
    pub fn status(&self) -> Status {
        self.runtime.status()
    }

    /// Drives the node until it has an [`Event`] for its owner (docs/adr/0021): a
    /// request, a notification, or a publish on a topic one of its patterns matches;
    /// how one of its own requests ended; or a node that became unreachable,
    /// reachable, or restarted. Links are accepted and dialed, what they read is
    /// handled, and the protocol's timers, retries and deadlines included, fire only
    /// while this is awaited, so the owner calls it again as soon as it has dealt
    /// with the event; work that takes long belongs in another task.
    /// It may be dropped at any await and called again; no event is lost by that.
    /// Must be awaited inside a tokio runtime, and the requests called from the same
    /// one.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError`] if a supervised task panicked, which is a bug.
    pub async fn next(&mut self) -> Result<Event, RuntimeError> {
        self.runtime.next().await
    }
}

/// A started node: own `node`, call it, and await [`MessagingNode::next`] for as long
/// as it should run.
#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    /// This node's id.
    pub node_id: NodeId,
    /// The address the QUIC listener is bound to (useful with port 0).
    pub local_addr: SocketAddr,
    /// The node.
    pub node: MessagingNode,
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
/// tokio runtime; nothing is sent until [`MessagingNode::next`] is awaited, and
/// interfaces are joined from then on.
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
        node: node.node,
        notices: node.notices,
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
    /// The node.
    pub node: MessagingNode,
    /// Things the node reports about itself.
    pub notices: Notices,
}

/// Builds the node [`start`] builds with discovery, over raw channels and a beacon the
/// embedder supplies (docs/adr/0009). Every channel is secured by a TLS 1.3 session
/// with this node's key before it becomes a link, so the embedder never handles keys.
/// Must be called inside a tokio runtime; nothing is sent until
/// [`MessagingNode::next`] is awaited.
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
/// let mut node = start_with(LinkConfig::new([7; 32], vec![peer]), raw, beacon)?.node;
/// let running = node.next();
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
    let (mut runtime_notices, node) = match beacon {
        None => {
            let mut runtime = LinkRuntime::new(node, transport, settings.dial, settings.runtime);
            (runtime.take_notices(), MessagingNode::new(runtime))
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
            let mut runtime = LinkRuntime::with_discovery(
                node,
                transport,
                settings.dial,
                discovery,
                beacon,
                settings.runtime,
            );
            (runtime.take_notices(), MessagingNode::new(runtime))
        }
    };
    let notices = runtime_notices
        .take()
        .ok_or_else(|| StartError::new("notices were already taken"))?;
    Ok(StartedWith {
        node_id: me,
        node,
        notices,
    })
}
