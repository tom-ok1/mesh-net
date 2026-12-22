mod attached;
mod networks;

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroU64;

use messaging_identity::{Membership, NodeKey};
use messaging_link::{Beacon, Transport};
use messaging_link_quinn::{QuinnConfig, QuinnTransport};
use messaging_link_tls::Secured;
use messaging_proto::{Core, CoreConfig, Run, Time};
use messaging_runtime::{LinkRuntime, random_run, wall_clock_ms};

use attached::Attached as AlwaysAttached;

pub use messaging_identity::{Issuer, public_key};
pub use messaging_link::{
    AttachmentId, Beacon as LinkBeacon, BeaconEvent, Lane, LaneSender, LinkError, LinkErrorKind,
    LinkReceiver, MAX_MESSAGE_LEN, RawTransport,
};
pub use messaging_link_quinn::{
    AddressRange, AddressRangeError, Attached, Attachment, DEFAULT_PORT as DEFAULT_BEACON_PORT,
    DEFAULT_SEND_WINDOW, Discovery, Host, Interface, InterfaceAddress, InterfacePattern,
    InterfacePatternError, Over, ThisHost, addresses,
};
pub use messaging_proto::{Config, MAX_OPEN_CHANNELS, PeeringConfig, Topology};
pub use messaging_runtime::{Notice, Notices, RuntimeConfig};
pub use messaging_wire::{HexError, MemberRecord, MeshId, RecordTextError};
pub use model::{
    CandidateSource, CandidateState, ChannelId, Cost, Counters, DialFailure, Event, LinkInfo,
    LinkOrigin, LinkSample, LinkStateRecord, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN,
    Messaging, NetworkName, NetworkNameError, NextEvent, NodeId, Pattern, PeerCandidate,
    RequestError, RequestId, ResponseToken, Route, RuntimeError, Status, Topic,
};
pub use networks::{ListedNetwork, Networks, NetworksError};

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MeshConfig {
    pub seed: [u8; 32],
    pub mesh: MeshId,
    pub issuer: [u8; 32],
    pub members: Vec<MemberRecord>,
    pub neighbours: PeeringConfig,
    pub protocol: Config,
    pub runtime: RuntimeConfig,
}

impl MeshConfig {
    #[must_use]
    pub fn new(seed: [u8; 32], mesh: MeshId, issuer: [u8; 32], members: Vec<MemberRecord>) -> Self {
        Self {
            seed,
            mesh,
            issuer,
            members,
            neighbours: PeeringConfig::default(),
            protocol: Config::default(),
            runtime: RuntimeConfig::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuicConfig {
    pub listen: SocketAddr,
    pub networks: Networks,
    pub send_window: NonZeroU64,
}

impl QuicConfig {
    #[must_use]
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            networks: Networks::Unlisted {
                discovery: Discovery::LINK_LOCAL,
                seeds: Vec::new(),
            },
            send_window: DEFAULT_SEND_WINDOW,
        }
    }

    #[must_use]
    pub fn dialing(listen: SocketAddr, seeds: Vec<SocketAddr>) -> Self {
        let mut config = Self::new(listen);
        config.networks = Networks::Unlisted {
            discovery: Discovery::None,
            seeds,
        };
        config
    }

    pub fn validate(&self) -> Result<(), NetworksError> {
        self.networks.validate(self.listen)
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    pub node_id: NodeId,
    pub node: Box<dyn Messaging>,
    pub notices: Notices,
}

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

pub fn start(config: &MeshConfig, quic: QuicConfig) -> Result<(Started, SocketAddr), StartError> {
    start_on_host(config, quic, ThisHost)
}

pub fn start_on_host(
    config: &MeshConfig,
    quic: QuicConfig,
    host: impl Host,
) -> Result<(Started, SocketAddr), StartError> {
    quic.validate().map_err(StartError::new)?;
    let trusted = membership(config)?;
    let mut link = QuinnConfig::default();
    link.send_window = quic.send_window;
    let (coverage, costs, seeds) = quic.networks.split();
    let (transport, attachments) =
        QuinnTransport::attached(quic.listen, config.seed, &trusted, &link, coverage, host)
            .map_err(StartError::new)?;
    let local_addr = transport.local_addr().map_err(StartError::new)?;
    let started = compose(config, trusted, costs, transport, seeds, attachments)?;
    Ok((started, local_addr))
}

pub fn start_with<R, B>(
    config: &MeshConfig,
    dial: Vec<R::Addr>,
    raw: R,
    beacon: B,
) -> Result<Started, StartError>
where
    R: RawTransport,
    B: Beacon<Addr = R::Addr>,
{
    let trusted = membership(config)?;
    let transport = Secured::new(raw, config.seed, &trusted).map_err(StartError::new)?;
    let dial = dial
        .into_iter()
        .map(|addr| (NetworkName::DEFAULT, addr))
        .collect();
    compose(config, trusted, BTreeMap::new(), transport, dial, beacon)
}

pub fn start_with_static<R: RawTransport>(
    config: &MeshConfig,
    dial: Vec<R::Addr>,
    raw: R,
) -> Result<Started, StartError> {
    start_with(config, dial, raw, AlwaysAttached::new())
}

fn membership(config: &MeshConfig) -> Result<Membership, StartError> {
    let members = Membership::new(config.issuer, config.mesh, config.members.iter().copied())
        .map_err(StartError::new)?;
    NodeKey::new(config.seed, &members).map_err(StartError::new)?;
    Ok(members)
}

fn compose<T, B>(
    config: &MeshConfig,
    trusted: Membership,
    networks: BTreeMap<NetworkName, Cost>,
    transport: T,
    dial: Vec<(NetworkName, T::Addr)>,
    beacon: B,
) -> Result<Started, StartError>
where
    T: Transport,
    B: Beacon<Addr = T::Addr>,
{
    let key = NodeKey::new(config.seed, &trusted).map_err(StartError::new)?;
    let me = key.node_id();
    let core = Core::new(
        CoreConfig {
            key,
            members: trusted,
            protocol: config.protocol,
            peering: config.neighbours,
            networks,
            started_ms: wall_clock_ms(),
            run: Run::from_raw(random_run().map_err(StartError::new)?),
            rng_seed: u64::from(me.as_raw()),
        },
        Time::ZERO,
    )
    .map_err(StartError::new)?;
    let (runtime, notices) = LinkRuntime::new(core, transport, beacon, dial, config.runtime);
    Ok(Started {
        node_id: me,
        node: Box::new(runtime),
        notices,
    })
}
