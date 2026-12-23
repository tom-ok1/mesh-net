use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use messaging_link::{AttachmentId, Beacon, BeaconEvent, LinkError, NetworkName};

use crate::beacon::DEFAULT_PORT;
use crate::interfaces::{AddressRange, InterfacePattern};

const MOST_NETWORKS: usize = 16;

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Network {
    pub name: NetworkName,
    pub interfaces: Vec<InterfacePattern>,
    pub addresses: Vec<AddressRange>,
}

impl Network {
    #[must_use]
    pub fn new(name: NetworkName) -> Self {
        Self {
            name,
            interfaces: Vec::new(),
            addresses: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Coverage {
    AnyInterface,
    Networks(Vec<Network>),
}

impl Coverage {
    pub(crate) fn discovered(
        &self,
        by: impl Fn(NetworkName) -> Discovery,
    ) -> BTreeMap<NetworkName, Discovery> {
        match self {
            Self::AnyInterface => {
                BTreeMap::from([(NetworkName::DEFAULT, by(NetworkName::DEFAULT))])
            }
            Self::Networks(networks) => networks.iter().map(|on| (on.name, by(on.name))).collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Discovery {
    None,
    LinkLocal { port: u16 },
    Custom(MakeBeacon),
}

impl Default for Discovery {
    fn default() -> Self {
        Self::LINK_LOCAL
    }
}

impl Discovery {
    pub const LINK_LOCAL: Self = Self::LinkLocal { port: DEFAULT_PORT };

    #[must_use]
    pub fn custom<F, B, E>(make: F) -> Self
    where
        F: Fn(&Attached) -> Result<B, E> + Send + Sync + 'static,
        B: Beacon<Addr = SocketAddr>,
        E: Into<BoxError>,
    {
        Self::Custom(MakeBeacon(Arc::new(move |on| match make(on) {
            Ok(beacon) => Ok(Arc::new(beacon)),
            Err(error) => Err(error.into()),
        })))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Attached {
    pub attachment: AttachmentId,
    pub interface: String,
    pub network: NetworkName,
    pub addrs: Vec<SocketAddr>,
}

type Make = dyn Fn(&Attached) -> Result<Arc<dyn AnyBeacon>, BoxError> + Send + Sync;

#[derive(Clone)]
pub struct MakeBeacon(Arc<Make>);

impl MakeBeacon {
    pub(crate) fn make(&self, on: &Attached) -> Result<Arc<dyn AnyBeacon>, BoxError> {
        (self.0)(on)
    }
}

impl fmt::Debug for MakeBeacon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MakeBeacon")
    }
}

impl PartialEq for MakeBeacon {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for MakeBeacon {}

type Asked<'a, T> = Pin<Box<dyn Future<Output = Result<T, LinkError>> + Send + 'a>>;

pub(crate) trait AnyBeacon: Send + Sync {
    fn addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr>;
    fn announce(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Asked<'_, ()>;
    fn look(&self) -> Asked<'_, ()>;
    fn hear(&self) -> Asked<'_, BeaconEvent>;
}

impl<B: Beacon<Addr = SocketAddr>> AnyBeacon for B {
    fn addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        self.decode_addr(attachment, bytes)
    }

    fn announce(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Asked<'_, ()> {
        Box::pin(self.send(attachment, datagram))
    }

    fn look(&self) -> Asked<'_, ()> {
        Box::pin(self.rescan())
    }

    fn hear(&self) -> Asked<'_, BeaconEvent> {
        Box::pin(self.recv())
    }
}

pub(crate) fn takes_ipv4_alone(listen: SocketAddr) -> bool {
    listen.ip().to_canonical().is_ipv4()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unheard {
    listen: SocketAddr,
    networks: Vec<NetworkName>,
}

impl Unheard {
    #[must_use]
    pub fn on(
        coverage: &Coverage,
        listen: SocketAddr,
        by: impl Fn(NetworkName) -> Discovery,
    ) -> Option<Self> {
        Self::among(listen, &coverage.discovered(by))
    }

    pub(crate) fn among(
        listen: SocketAddr,
        discovery: &BTreeMap<NetworkName, Discovery>,
    ) -> Option<Self> {
        let networks: Vec<NetworkName> = discovery
            .iter()
            .filter(|(_, how)| matches!(how, Discovery::LinkLocal { .. }))
            .map(|(network, _)| *network)
            .collect();
        (takes_ipv4_alone(listen) && !networks.is_empty()).then_some(Self { listen, networks })
    }

    #[must_use]
    pub fn networks(&self) -> &[NetworkName] {
        &self.networks
    }
}

impl fmt::Display for Unheard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.networks.iter().map(NetworkName::as_str).collect();
        write!(
            f,
            "no node is found by link-local discovery on {}: it needs IPv6, and the node listens \
             on {}, IPv4 alone. Either listen on [::]:{}, which takes IPv4 as well, or turn discovery \
             off there and give the address of a node",
            names.join(", "),
            self.listen,
            self.listen.port()
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworksError {
    reason: String,
}

impl NetworksError {
    fn new(reason: impl fmt::Display) -> Self {
        Self {
            reason: reason.to_string(),
        }
    }
}

impl fmt::Display for NetworksError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl Error for NetworksError {}

pub fn validate_networks(networks: &[Network], listen: SocketAddr) -> Result<(), NetworksError> {
    if !listen.ip().is_unspecified() {
        return Err(NetworksError::new(format_args!(
            "with a list of networks each interface gets a socket of its own: listen on every \
             address, [::]:{port}, or 0.0.0.0:{port} for IPv4 alone, not on {listen}",
            port = listen.port()
        )));
    }
    if networks.is_empty() {
        return Err(NetworksError::new("the list of networks is empty"));
    }
    if networks.len() > MOST_NETWORKS {
        return Err(NetworksError::new(format_args!(
            "{} networks are listed, and a mesh has at most {MOST_NETWORKS}",
            networks.len()
        )));
    }
    let mut names = BTreeSet::new();
    for (place, network) in networks.iter().enumerate() {
        let name = network.name;
        if !names.insert(name) {
            return Err(NetworksError::new(format_args!(
                "two networks are named {name}"
            )));
        }
        if network.interfaces.is_empty() && network.addresses.is_empty() {
            return Err(NetworksError::new(format_args!(
                "the network {name} has neither interfaces nor addresses, so no node is on it"
            )));
        }
        if takes_ipv4_alone(listen) && is_found_by_ipv6_alone(network) {
            return Err(NetworksError::new(format_args!(
                "the network {name} has IPv6 addresses alone, and the node listens on {listen}, \
                 IPv4 alone, so no node is on it: listen on [::]:{}",
                listen.port()
            )));
        }
        for other in networks.iter().take(place) {
            both_claim(other, network)?;
        }
    }
    Ok(())
}

fn is_found_by_ipv6_alone(network: &Network) -> bool {
    network.interfaces.is_empty() && !network.addresses.iter().any(AddressRange::is_ipv4)
}

fn both_claim(one: &Network, other: &Network) -> Result<(), NetworksError> {
    let (first, second) = (one.name, other.name);
    let pattern = one
        .interfaces
        .iter()
        .find(|pattern| other.interfaces.contains(pattern));
    if let Some(pattern) = pattern {
        return Err(NetworksError::new(format_args!(
            "the interfaces {pattern} are on two networks, {first} and {second}: an interface \
             belongs to one"
        )));
    }
    let shared = one.addresses.iter().find_map(|range| {
        let overlapping = other.addresses.iter().find(|held| range.overlaps(held))?;
        Some((range, overlapping))
    });
    match shared {
        Some((range, overlapping)) => Err(NetworksError::new(format_args!(
            "the addresses {range} of the network {first} and {overlapping} of the network \
             {second} overlap: an address belongs to one"
        ))),
        None => Ok(()),
    }
}
