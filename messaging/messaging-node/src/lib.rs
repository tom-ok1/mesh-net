use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;

use messaging_identity::{Membership, NodeKey};
use messaging_link::{Beacon, NoBeacon, Transport};
use messaging_link_quinn::{BeaconConfig, LinkLocalBeacon, QuinnConfig, QuinnTransport};
use messaging_link_tls::Secured;
use messaging_proto::{Core, CoreConfig, Run, Time};
use messaging_runtime::{LinkRuntime, random_run, wall_clock_ms};

pub use messaging_identity::{Issuer, MembershipError, NotAMemberError, public_key};
pub use messaging_link::{
    Attachment, Beacon as LinkBeacon, BeaconEvent, Lane, LaneSender, LinkError, LinkErrorKind,
    LinkReceiver, LinkSender, MAX_MESSAGE_LEN, Preference, RawTransport,
};
pub use messaging_link_quinn::{
    DEFAULT_PORT as DEFAULT_BEACON_PORT, DEFAULT_SEND_WINDOW, InterfaceSelection,
};
pub use messaging_proto::{
    Config, MAX_OPEN_CHANNELS, MAX_PENDING_BYTES, MAX_PENDING_REQUESTS, PeeringConfig,
};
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
pub struct NodeConfig {
    pub seed: [u8; 32],
    pub listen: SocketAddr,
    pub mesh: MeshId,
    pub issuer: [u8; 32],
    pub members: Vec<MemberRecord>,
    pub dial: Vec<SocketAddr>,
    pub discovery: Discovery,
    pub neighbours: PeeringConfig,
    pub protocol: Config,
    pub runtime: RuntimeConfig,
    pub link_send_window: u64,
    pub interface_preference: BTreeMap<String, Preference>,
}

impl NodeConfig {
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
            neighbours: PeeringConfig::default(),
            protocol: Config::default(),
            runtime: RuntimeConfig::default(),
            link_send_window: DEFAULT_SEND_WINDOW,
            interface_preference: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    pub node_id: NodeId,
    pub local_addr: SocketAddr,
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

pub fn start(config: NodeConfig) -> Result<Started, StartError> {
    let trusted = membership(config.seed, config.mesh, config.issuer, config.members)?;
    let mut link = QuinnConfig::default();
    link.send_window = config.link_send_window;
    link.interface_preference = config.interface_preference.clone();
    let transport = QuinnTransport::bind_with(config.listen, config.seed, &trusted, link)
        .map_err(StartError::new)?;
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
                interface_preference: config.interface_preference,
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

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LinkConfig<A> {
    pub seed: [u8; 32],
    pub mesh: MeshId,
    pub issuer: [u8; 32],
    pub members: Vec<MemberRecord>,
    pub dial: Vec<A>,
    pub neighbours: PeeringConfig,
    pub protocol: Config,
    pub runtime: RuntimeConfig,
    pub link_send_window: u64,
}

impl<A> LinkConfig<A> {
    #[must_use]
    pub fn new(seed: [u8; 32], mesh: MeshId, issuer: [u8; 32], members: Vec<MemberRecord>) -> Self {
        Self {
            seed,
            mesh,
            issuer,
            members,
            dial: Vec::new(),
            neighbours: PeeringConfig::default(),
            protocol: Config::default(),
            runtime: RuntimeConfig::default(),
            link_send_window: DEFAULT_SEND_WINDOW,
        }
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub struct StartedWith {
    pub node_id: NodeId,
    pub node: Box<dyn Messaging>,
    pub notices: Notices,
}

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

pub fn start_with_static<R: RawTransport>(
    config: LinkConfig<R::Addr>,
    raw: R,
) -> Result<StartedWith, StartError> {
    let (settings, transport) = secure(config, raw)?;
    compose::<_, NoBeacon<R::Addr>>(settings, transport, None)
}

struct Settings<A> {
    seed: [u8; 32],
    trusted: Membership,
    dial: Vec<A>,
    neighbours: PeeringConfig,
    protocol: Config,
    runtime: RuntimeConfig,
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

fn secure<R: RawTransport>(
    config: LinkConfig<R::Addr>,
    raw: R,
) -> Result<(Settings<R::Addr>, Secured<R>), StartError> {
    let trusted = membership(config.seed, config.mesh, config.issuer, config.members)?;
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
    let key = NodeKey::new(settings.seed, &settings.trusted).map_err(StartError::new)?;
    let me = key.node_id();
    let core = Core::new(
        CoreConfig {
            key,
            members: settings.trusted,
            protocol: settings.protocol,
            peering: settings.neighbours,
            started_ms: wall_clock_ms(),
            run: Run::from_raw(random_run().map_err(StartError::new)?),
            rng_seed: u64::from(me.as_raw()),
        },
        Time::ZERO,
    )
    .map_err(StartError::new)?;
    let (mut runtime_notices, node): (Option<Notices>, Box<dyn Messaging>) = match beacon {
        None => {
            let mut runtime = LinkRuntime::new(core, transport, settings.dial, settings.runtime);
            (runtime.take_notices(), Box::new(runtime))
        }
        Some(beacon) => {
            let mut runtime =
                LinkRuntime::with_beacon(core, transport, settings.dial, beacon, settings.runtime);
            (runtime.take_notices(), Box::new(runtime))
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
