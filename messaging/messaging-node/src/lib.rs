mod networks;

use std::collections::BTreeMap;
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
    AddressRange, AddressRangeError, Attached, Attachment, DEFAULT_PORT as DEFAULT_BEACON_PORT,
    DEFAULT_SEND_WINDOW, Discovery, Host, Interface, InterfaceAddress, InterfacePattern,
    InterfacePatternError, Over, ThisHost, Unheard, addresses,
};
pub use messaging_proto::{Config, MAX_OPEN_CHANNELS, PeeringConfig, Topology};
pub use messaging_runtime::{Notice, Notices, RuntimeConfig};
pub use messaging_wire::{HexError, MemberRecord, MeshId, RecordTextError};
pub use model::{
    CandidateSource, CandidateState, ChannelId, Cost, Counters, DialFailure, Event, LinkInfo,
    LinkOrigin, LinkSample, LinkStateRecord, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN,
    Messaging, NetworkName, NetworkNameError, NextEvent, NodeId, Pattern, PeerCandidate,
    RequestError, RequestId, ResponseToken, Route, RuntimeError, StatedNetwork, Status, Topic,
};
pub use networks::{ListedNetwork, Networks, NetworksError, Seed};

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

pub trait LinkSetup: sealed::Sealed {
    type Transport: Transport;
    type Bound;
    type Seed;

    fn plan(&self, dial: Vec<Self::Seed>) -> Result<Plan<Addr<Self>>, StartError>;

    fn bind(
        self,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<(Self::Transport, Self::Bound), StartError>;
}

#[derive(Debug)]
pub struct Plan<A> {
    costs: BTreeMap<NetworkName, Cost>,
    dial: Vec<(NetworkName, A)>,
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
    pub networks: Networks,
    pub send_window: NonZeroU64,
}

impl QuicConfig {
    #[must_use]
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            networks: Networks::Unlisted,
            send_window: DEFAULT_SEND_WINDOW,
        }
    }

    #[must_use]
    pub fn on<H: Host>(self, host: H) -> QuicOn<H> {
        QuicOn { config: self, host }
    }

    pub fn validate(&self, dial: &[Seed]) -> Result<(), NetworksError> {
        self.networks.validate(self.listen, dial)
    }

    #[must_use]
    pub fn unheard(&self, by: impl Fn(NetworkName) -> Discovery) -> Option<Unheard> {
        Unheard::on(&self.networks.clone().coverage(), self.listen, by)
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
    listening: Listening,
}

impl LinkSetup for QuicConfig {
    type Transport = QuinnTransport;
    type Bound = QuicBound;
    type Seed = Seed;

    fn plan(&self, dial: Vec<Seed>) -> Result<Plan<QuicAddr>, StartError> {
        self.validate(&dial).map_err(StartError::new)?;
        Ok(Plan {
            costs: self.networks.costs(),
            dial: dial.into_iter().map(Seed::on_its_network).collect(),
        })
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
    type Seed = Seed;

    fn plan(&self, dial: Vec<Seed>) -> Result<Plan<QuicAddr>, StartError> {
        self.config.plan(dial)
    }

    fn bind(
        self,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<(QuinnTransport, QuicBound), StartError> {
        let QuicConfig {
            listen,
            networks,
            send_window,
        } = self.config;
        let mut link = QuinnConfig::default();
        link.send_window = send_window;
        let coverage = networks.coverage();
        let (transport, listening) =
            QuinnTransport::listening(listen, seed, members, &link, coverage, self.host)
                .map_err(StartError::new)?;
        let bound = QuicBound {
            local_addr: transport.local_addr().map_err(StartError::new)?,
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

    fn plan(&self, dial: Vec<R::Addr>) -> Result<Plan<R::Addr>, StartError> {
        let on_default = |addr| (NetworkName::DEFAULT, addr);
        Ok(Plan {
            costs: BTreeMap::new(),
            dial: dial.into_iter().map(on_default).collect(),
        })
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
        self.listening.discovered(|_| Discovery::None)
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
    discovered(move |_| Discovery::LinkLocal { port })
}

pub fn discovered(
    by: impl Fn(NetworkName) -> Discovery,
) -> impl FnOnce(&QuicBound) -> Result<Attachments, SetupError> {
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
    dial: Vec<L::Seed>,
    beacon: F,
) -> Result<Started<L::Bound>, StartError>
where
    L: LinkSetup,
    F: FnOnce(&L::Bound) -> Result<B, E>,
    B: Beacon<Addr = Addr<L>>,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let Plan { costs, dial } = link.plan(dial)?;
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
            networks: costs,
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
