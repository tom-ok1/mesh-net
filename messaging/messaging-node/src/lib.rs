use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroU64;

use messaging_identity::{Membership, NodeKey};
use messaging_link::{Beacon, NoBeacon, Transport};
use messaging_link_quinn::{BeaconConfig, LinkLocalBeacon, QuinnConfig, QuinnTransport};
use messaging_link_tls::Secured;
use messaging_proto::{Core, CoreConfig, Run, Time};
use messaging_runtime::{LinkRuntime, random_run, wall_clock_ms};

pub use messaging_identity::{Issuer, public_key};
pub use messaging_link::{
    AttachmentId, Beacon as LinkBeacon, BeaconEvent, Lane, LaneSender, LinkError, LinkErrorKind,
    LinkReceiver, MAX_MESSAGE_LEN, Preference, RawTransport,
};
pub use messaging_link_quinn::{
    DEFAULT_PORT as DEFAULT_BEACON_PORT, DEFAULT_SEND_WINDOW, InterfaceSelection,
};
pub use messaging_proto::{Config, MAX_OPEN_CHANNELS, PeeringConfig, Topology};
pub use messaging_runtime::{Notice, Notices, RuntimeConfig};
pub use messaging_wire::{HexError, MemberRecord, MeshId, RecordTextError};
pub use model::{
    CandidateSource, CandidateState, ChannelId, Counters, DialFailure, Event, LinkInfo, LinkOrigin,
    LinkSample, LinkStateRecord, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Messaging,
    NextEvent, NodeId, Pattern, PeerCandidate, RequestError, RequestId, ResponseToken, Route,
    RuntimeError, Status, Topic,
};

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Discovery {
    Off,
    LinkLocal {
        interfaces: InterfaceSelection,
        port: u16,
    },
}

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
pub struct QuicConfig<D = Discovery> {
    pub listen: SocketAddr,
    pub dial: Vec<SocketAddr>,
    pub discovery: D,
    pub send_window: NonZeroU64,
    pub interface_preference: BTreeMap<String, Preference>,
}

impl QuicConfig {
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
            interface_preference: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_beacon<F, B, E>(self, beacon_at: F) -> QuicConfig<F>
    where
        F: FnOnce(SocketAddr) -> Result<B, E>,
    {
        QuicConfig {
            listen: self.listen,
            dial: self.dial,
            discovery: beacon_at,
            send_window: self.send_window,
            interface_preference: self.interface_preference,
        }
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
    match quic.discovery.clone() {
        Discovery::Off => start_quic_with(
            config,
            quic.with_beacon(|_| Ok::<_, StartError>(NoBeacon::default())),
        ),
        Discovery::LinkLocal { interfaces, port } => {
            let interface_preference = quic.interface_preference.clone();
            start_quic_with(
                config,
                quic.with_beacon(|local_addr| {
                    LinkLocalBeacon::bind(BeaconConfig {
                        interfaces,
                        port,
                        quic_port: local_addr.port(),
                        interface_preference,
                    })
                }),
            )
        }
    }
}

pub fn start_quic_with<F, B, E>(
    config: &MeshConfig,
    quic: QuicConfig<F>,
) -> Result<(Started, SocketAddr), StartError>
where
    F: FnOnce(SocketAddr) -> Result<B, E>,
    B: Beacon<Addr = SocketAddr>,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let trusted = membership(config)?;
    let mut link = QuinnConfig::default();
    link.send_window = quic.send_window;
    link.interface_preference = quic.interface_preference;
    let transport = QuinnTransport::bind_with(quic.listen, config.seed, &trusted, link)
        .map_err(StartError::new)?;
    let local_addr = transport.local_addr().map_err(StartError::new)?;
    let beacon = (quic.discovery)(local_addr).map_err(StartError::new)?;
    let started = compose(config, trusted, transport, quic.dial, beacon)?;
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
    compose(config, trusted, transport, dial, beacon)
}

pub fn start_with_static<R: RawTransport>(
    config: &MeshConfig,
    dial: Vec<R::Addr>,
    raw: R,
) -> Result<Started, StartError> {
    start_with(config, dial, raw, NoBeacon::default())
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
    transport: T,
    dial: Vec<T::Addr>,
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
