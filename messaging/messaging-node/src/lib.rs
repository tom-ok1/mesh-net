use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroU64;

use messaging_identity::{Membership, NodeKey};
use messaging_link::{Beacon, NoBeacon, Transport};
use messaging_link_quinn::{
    BeaconConfig, LinkLocalBeacon, QuinnConfig, QuinnTransport, SetupError,
};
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
pub use messaging_runtime::{Notice, Notices, Responder, Response, Responses, RuntimeConfig};
pub use messaging_wire::{HexError, MemberRecord, MeshId, RecordTextError};
pub use model::{
    CandidateSource, CandidateState, ChannelId, Counters, DialFailure, IncomingEvent as Event,
    LinkInfo, LinkOrigin, LinkSample, LinkStateRecord, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS,
    MAX_TOPIC_LEN, Messaging, NextEvent, NodeId, Pattern, PeerCandidate, ReplyError, ReplyHandle,
    RequestError, RequestId, ResponseScope, Route, RuntimeError, Status, Topic,
};

#[derive(Clone)]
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

impl fmt::Debug for MeshConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            seed: _,
            mesh,
            issuer,
            members,
            neighbours,
            protocol,
            runtime,
        } = self;
        f.debug_struct("MeshConfig")
            .field("mesh", mesh)
            .field("issuer", issuer)
            .field("members", members)
            .field("neighbours", neighbours)
            .field("protocol", protocol)
            .field("runtime", runtime)
            .finish_non_exhaustive()
    }
}

pub trait LinkSetup: sealed::Sealed {
    type Transport: Transport;
    type Bound;

    fn bind(
        self,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<(Self::Transport, Self::Bound), StartError>;
}

type Addr<L> = <<L as LinkSetup>::Transport as Transport>::Addr;

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::QuicConfig {}
    impl<R: super::RawTransport> Sealed for super::Raw<R> {}
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuicConfig {
    pub listen: SocketAddr,
    pub send_window: NonZeroU64,
    pub interface_preference: BTreeMap<String, Preference>,
}

impl QuicConfig {
    #[must_use]
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            send_window: DEFAULT_SEND_WINDOW,
            interface_preference: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub struct QuicBound {
    pub local_addr: SocketAddr,
    pub interface_preference: BTreeMap<String, Preference>,
}

impl LinkSetup for QuicConfig {
    type Transport = QuinnTransport;
    type Bound = QuicBound;

    fn bind(
        self,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<(QuinnTransport, QuicBound), StartError> {
        let mut link = QuinnConfig::default();
        link.send_window = self.send_window;
        link.interface_preference = self.interface_preference.clone();
        let transport =
            QuinnTransport::bind_with(self.listen, seed, members, link).map_err(StartError::new)?;
        let bound = QuicBound {
            local_addr: transport.local_addr().map_err(StartError::new)?,
            interface_preference: self.interface_preference,
        };
        Ok((transport, bound))
    }
}

#[derive(Debug, Clone)]
pub struct Raw<R>(pub R);

impl<R: RawTransport> LinkSetup for Raw<R> {
    type Transport = Secured<R>;
    type Bound = ();

    fn bind(self, seed: [u8; 32], members: &Membership) -> Result<(Secured<R>, ()), StartError> {
        let transport = Secured::new(self.0, seed, members).map_err(StartError::new)?;
        Ok((transport, ()))
    }
}

pub fn no_beacon<L, A>(_bound: &L) -> Result<NoBeacon<A>, Infallible> {
    Ok(NoBeacon::default())
}

pub fn link_local(
    interfaces: InterfaceSelection,
    port: u16,
) -> impl FnOnce(&QuicBound) -> Result<LinkLocalBeacon, SetupError> {
    move |bound| {
        LinkLocalBeacon::bind(BeaconConfig {
            interfaces,
            port,
            quic_port: bound.local_addr.port(),
            interface_preference: bound.interface_preference.clone(),
        })
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub struct Started<B> {
    pub node_id: NodeId,
    pub bound: B,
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

pub fn start<L, F, B, E>(
    config: &MeshConfig,
    link: L,
    dial: Vec<Addr<L>>,
    beacon: F,
) -> Result<Started<L::Bound>, StartError>
where
    L: LinkSetup,
    F: FnOnce(&L::Bound) -> Result<B, E>,
    B: Beacon<Addr = Addr<L>>,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let members = Membership::new(config.issuer, config.mesh, config.members.iter().copied())
        .map_err(StartError::new)?;
    let key = NodeKey::new(config.seed, &members).map_err(StartError::new)?;
    let (transport, bound) = link.bind(config.seed, &members)?;
    let beacon = beacon(&bound).map_err(StartError::new)?;
    let me = key.node_id();
    let core = Core::new(
        CoreConfig {
            key,
            members,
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
        bound,
        node: Box::new(runtime),
        notices,
    })
}
