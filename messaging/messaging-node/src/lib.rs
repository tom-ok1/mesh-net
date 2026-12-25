mod seeds;

use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroU64;

use messaging_identity::{Membership, NodeKey};
use messaging_link::{Beacon, NoBeacon, Transport};
use messaging_link_quinn::{
    Attachments, Listening, QuicAddr, QuinnConfig, QuinnTransport, SetupError,
};
use messaging_link_tls::Secured;
use messaging_proto::{Core, CoreConfig, Run, Time};
use messaging_runtime::{LinkRuntime, random_run, wall_clock_ms};

pub use messaging_identity::{Issuer, public_key};
pub use messaging_link::{
    AttachmentId, Beacon as LinkBeacon, BeaconEvent, Lane, LaneSender, LinkError, LinkErrorKind,
    LinkReceiver, MAX_MESSAGE_LEN, RawTransport,
};
pub use messaging_link_quinn::{
    Attached, Attachment, Closes, DEFAULT_PORT as DEFAULT_BEACON_PORT, DEFAULT_SEND_WINDOW,
    Discovery, Host, Interface, InterfaceAddress, InterfacePattern, InterfacePatternError,
    InterfaceRule, Sockets, ThisHost, Unheard, Unheld, addresses, attach,
};
pub use messaging_proto::{Config, MAX_OPEN_CHANNELS, PeeringConfig, Topology};
pub use messaging_runtime::{Notice, Notices, Responder, Response, Responses, RuntimeConfig};
pub use messaging_wire::{HexError, MemberRecord, MeshId, RecordTextError};
pub use model::{
    CandidateSource, CandidateState, CapacityError, ChannelId, Cost, Counters, DialFailure,
    ExtraCost, IncomingEvent as Event, LinkInfo, LinkOrigin, LinkSample, LinkStateRecord,
    MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Messaging, NextEvent, NodeId, Pattern,
    PeerCandidate, ReplyError, ReplyHandle, RequestError, RequestId, ResponseScope, Route,
    RuntimeError, StatedAttachment, StatedLink, Status, Topic,
};
pub use seeds::UndialableSeed;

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
    type Seed;

    fn dialed(&self, seeds: Vec<Self::Seed>) -> Result<Vec<Addr<Self>>, StartError>;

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
    impl<H: super::Host> Sealed for super::QuicOn<H> {}
    impl<R: super::RawTransport> Sealed for super::Raw<R> {}
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuicConfig {
    pub listen: SocketAddr,
    pub interfaces: Vec<InterfaceRule>,
    pub send_window: NonZeroU64,
}

impl QuicConfig {
    #[must_use]
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            interfaces: Vec::new(),
            send_window: DEFAULT_SEND_WINDOW,
        }
    }

    #[must_use]
    pub fn on<H: Host>(self, host: H) -> QuicOn<H> {
        QuicOn { config: self, host }
    }

    pub fn validate(&self, seeds: &[SocketAddr]) -> Result<(), UndialableSeed> {
        seeds::dialable(seeds, self.listen)
    }
}

#[derive(Debug, Clone)]
pub struct QuicOn<H> {
    config: QuicConfig,
    host: H,
}

#[derive(Debug)]
#[non_exhaustive]
pub struct QuicBound {
    pub local_addr: SocketAddr,
    pub sockets: Sockets,
    listening: Listening,
}

impl LinkSetup for QuicConfig {
    type Transport = QuinnTransport;
    type Bound = QuicBound;
    type Seed = SocketAddr;

    fn dialed(&self, seeds: Vec<SocketAddr>) -> Result<Vec<QuicAddr>, StartError> {
        self.validate(&seeds).map_err(StartError::new)?;
        Ok(seeds.into_iter().map(QuicAddr::from).collect())
    }

    fn bind(
        self,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<(QuinnTransport, QuicBound), StartError> {
        self.on(ThisHost).bind(seed, members)
    }
}

impl<H: Host> LinkSetup for QuicOn<H> {
    type Transport = QuinnTransport;
    type Bound = QuicBound;
    type Seed = SocketAddr;

    fn dialed(&self, seeds: Vec<SocketAddr>) -> Result<Vec<QuicAddr>, StartError> {
        self.config.dialed(seeds)
    }

    fn bind(
        self,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<(QuinnTransport, QuicBound), StartError> {
        let QuicConfig {
            listen,
            interfaces,
            send_window,
        } = self.config;
        let mut link = QuinnConfig::default();
        link.send_window = send_window;
        let (transport, listening) =
            QuinnTransport::listening(listen, seed, members, &link, interfaces, self.host)
                .map_err(StartError::new)?;
        let bound = QuicBound {
            local_addr: transport.local_addr(),
            sockets: listening.sockets(),
            listening,
        };
        Ok((transport, bound))
    }
}

#[derive(Debug, Clone)]
pub struct Raw<R>(pub R);

impl<R: RawTransport> LinkSetup for Raw<R> {
    type Transport = Secured<R>;
    type Bound = ();
    type Seed = R::Addr;

    fn dialed(&self, seeds: Vec<R::Addr>) -> Result<Vec<R::Addr>, StartError> {
        Ok(seeds)
    }

    fn bind(self, seed: [u8; 32], members: &Membership) -> Result<(Secured<R>, ()), StartError> {
        let transport = Secured::new(self.0, seed, members).map_err(StartError::new)?;
        Ok((transport, ()))
    }
}

pub trait Undiscovered<A>: Sized {
    type Beacon: Beacon<Addr = A>;

    fn undiscovered(&self) -> Result<Self::Beacon, SetupError>;
}

impl Undiscovered<QuicAddr> for QuicBound {
    type Beacon = Attachments;

    fn undiscovered(&self) -> Result<Attachments, SetupError> {
        self.listening.discovered(Discovery::None)
    }
}

impl<A: Clone + fmt::Debug + Send + Sync + 'static> Undiscovered<A> for () {
    type Beacon = NoBeacon<A>;

    fn undiscovered(&self) -> Result<NoBeacon<A>, SetupError> {
        Ok(NoBeacon::default())
    }
}

pub fn no_beacon<B: Undiscovered<A>, A>(bound: &B) -> Result<B::Beacon, SetupError> {
    bound.undiscovered()
}

pub fn link_local(port: u16) -> impl FnOnce(&QuicBound) -> Result<Attachments, SetupError> {
    discovered(Discovery::LinkLocal { port })
}

pub fn discovered(by: Discovery) -> impl FnOnce(&QuicBound) -> Result<Attachments, SetupError> {
    move |bound: &QuicBound| bound.listening.discovered(by)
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
    seeds: Vec<L::Seed>,
    beacon: F,
) -> Result<Started<L::Bound>, StartError>
where
    L: LinkSetup,
    F: FnOnce(&L::Bound) -> Result<B, E>,
    B: Beacon<Addr = Addr<L>>,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let seeds = link.dialed(seeds)?;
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
    let (runtime, notices) = LinkRuntime::new(core, transport, beacon, seeds, config.runtime);
    Ok(Started {
        node_id: me,
        bound,
        node: Box::new(runtime),
        notices,
    })
}
